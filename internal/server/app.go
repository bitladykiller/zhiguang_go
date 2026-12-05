// Package server 是 HTTP 应用的顶层容器与启动入口。
// 它持有 Gin 路由引擎、全局配置和后台 Runner 集合，
// 通过统一的 Run() 方法启动服务和所有后台 goroutine。
package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
)

// BackgroundRunner 表示会伴随 HTTP 服务一起启动的长生命周期后台任务。
//
// 接口设计：
//   - Start(ctx) 会以 goroutine 方式并发启动，不阻塞 HTTP 服务主 goroutine。
//   - 当 ctx 被取消时（服务关闭），Runner 应自行清理并退出。
//   - 当前的后台 Runner 包括：
//   - canal.Bridge：Canal binlog → Kafka 的桥接器
//   - search.OutboxConsumer：搜索索引异步同步消费者
//   - relation.OutboxConsumer：关系事件异步同步消费者
type BackgroundRunner interface {
	Start(ctx context.Context)
}

// CleanupFunc 定义应用退出时需要执行的资源清理函数。
//
// 约定：
//   - cleanup 在所有后台 runner 接收到 cancel 并开始退出后执行。
//   - cleanup 不应 panic；若返回错误，会被收集并作为 Run 的返回值之一。
type CleanupFunc func(ctx context.Context) error

// App 是顶层应用容器。
// 它持有 Gin 路由、全局配置以及统一的 Run() 启动入口。
type App struct {
	router     *gin.Engine
	config     *config.Config
	logger     *zap.Logger
	background []BackgroundRunner
	cleanup    []CleanupFunc
	// registry 汇总被监督的后台任务，供 /health/runners 上报存活状态。
	registry *runnerRegistry
}

// NewApp 创建一个新的应用实例。
func NewApp(router *gin.Engine, cfg *config.Config, logger *zap.Logger, background ...BackgroundRunner) *App {
	return &App{
		router:     router,
		config:     cfg,
		logger:     logger,
		background: background,
		registry:   &runnerRegistry{},
	}
}

// AddCleanup 注册应用关闭阶段需要执行的资源清理函数。
func (a *App) AddCleanup(cleanup ...CleanupFunc) {
	a.cleanup = append(a.cleanup, cleanup...)
}

// Run 启动 HTTP 服务，并一直阻塞到服务退出。
func (a *App) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return a.run(ctx)
}

const (
	shutdownTimeoutHTTP    = 5 * time.Second
	shutdownTimeoutRunners = 8 * time.Second
	shutdownTimeoutCleanup = 2 * time.Second
	shutdownTotalBuffer    = 500 * time.Millisecond
)

// run 在给定的生命周期上下文中启动 HTTP 服务和后台任务。
//
// 该函数拆出来是为了让单元测试可以直接传入可控 context，而不依赖真实操作系统信号。
func (a *App) run(parent context.Context) error {
	rootCtx, cancel := context.WithCancel(parent)
	defer cancel()

	addr := fmt.Sprintf(":%d", a.config.Server.Port)
	httpServer := &http.Server{
		Addr:    addr,
		Handler: a.router,
	}

	// 每个后台任务都交给监督器托管：捕获 panic、带退避自动重启、并上报存活状态。
	// 详见 supervisedRunner 的注释——此前的「recover 后 goroutine 直接结束」
	// 会让任务静默死亡且无任何对外信号。
	var runnerWG sync.WaitGroup
	for _, runner := range a.background {
		if runner == nil {
			continue
		}
		sr := newSupervisedRunner(runner, a.logger)
		a.registry.runners = append(a.registry.runners, sr)

		runnerWG.Add(1)
		go func(s *supervisedRunner) {
			defer runnerWG.Done()
			s.Run(rootCtx)
		}(sr)
	}

	serverErrCh := make(chan error, 1)
	go func() {
		err := httpServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
			return
		}
		serverErrCh <- nil
	}()

	a.logger.Info("starting zhiguang server",
		zap.String("addr", addr),
		zap.String("mode", a.config.Server.Mode),
	)

	var listenErr error
	serverErrConsumed := false

	select {
	case <-rootCtx.Done():
	case listenErr = <-serverErrCh:
		serverErrConsumed = true
		if listenErr != nil {
			cancel()
		}
	}

	cancel()
	shutdownBase := context.WithoutCancel(parent)

	// 第一阶段: 停止接受新 HTTP 请求（优雅关闭）
	shutdownHTTPCtx, shutdownHTTPCancel := context.WithTimeout(shutdownBase, shutdownTimeoutHTTP)
	shutdownErr := httpServer.Shutdown(shutdownHTTPCtx)
	shutdownHTTPCancel()
	if shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) {
		a.logger.Warn("http server shutdown failed", zap.Error(shutdownErr))
	}

	if !serverErrConsumed {
		listenErr = <-serverErrCh
	}

	// 第二阶段: 等待后台 runner 完成积压工作
	runnersCtx, runnersCancel := context.WithTimeout(shutdownBase, shutdownTimeoutRunners)
	a.waitBackgroundRunners(runnersCtx, &runnerWG)
	runnersCancel()

	// 第三阶段: 执行资源清理函数
	cleanupCtx, cleanupCancel := context.WithTimeout(shutdownBase, shutdownTimeoutCleanup)
	cleanupErr := a.runCleanup(cleanupCtx)
	cleanupCancel()

	return a.aggregateErrors(listenErr, cleanupErr)
}

func (a *App) waitBackgroundRunners(ctx context.Context, wg *sync.WaitGroup) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
	}()
	select {
	case <-done:
	case <-ctx.Done():
		a.logger.Warn("background runners did not exit before shutdown timeout")
	}
}

func (a *App) runCleanup(ctx context.Context) error {
	var errs []error
	for _, cleanup := range a.cleanup {
		if cleanup == nil {
			continue
		}
		if err := cleanup(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (a *App) aggregateErrors(listenErr error, cleanupErr error) error {
	var combined []error
	if listenErr != nil {
		combined = append(combined, listenErr)
	}
	if cleanupErr != nil {
		combined = append(combined, cleanupErr)
	}
	return errors.Join(combined...)
}

// RunnerStates 返回后台任务的存活状态快照。
//
// 实现 RunnerReporter，供 HealthChecker 注入后在 /health/runners 上报。
// 注意：只有在 run() 启动后 registry 才会被填充，启动前返回空列表。
func (a *App) RunnerStates() []RunnerState {
	if a == nil || a.registry == nil {
		return nil
	}
	return a.registry.RunnerStates()
}
