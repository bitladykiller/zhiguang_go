package server

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/contextutil"
)

// 重启退避参数：首次失败后等待 restartBackoffBase，随后指数增长到 restartBackoffMax 封顶。
const (
	restartBackoffBase = 1 * time.Second
	restartBackoffMax  = 30 * time.Second
)

// RunnerState 描述一个后台任务当前的运行状态。
type RunnerState struct {
	Name string `json:"name"`
	// Running 表示该任务当前是否正在运行（而非处于退避等待或已彻底退出）。
	Running bool `json:"running"`
	// Restarts 是该任务自进程启动以来被重启的次数。持续增长说明它在反复崩溃。
	Restarts int `json:"restarts"`
	// LastError 是最近一次异常退出的原因（panic 信息或“提前返回”说明）。
	LastError string `json:"last_error,omitempty"`
	// LastExitUnix 是最近一次异常退出的时间戳（秒）；从未异常退出时为 0。
	LastExitUnix int64 `json:"last_exit_unix,omitempty"`
}

// supervisedRunner 为一个 BackgroundRunner 提供崩溃恢复与状态上报。
//
// WHY 需要这一层：
//
//	后台任务此前是「go 一个 goroutine + defer recover 打日志」。
//	recover 之后 goroutine 直接结束，任务**不会重启，也没有任何对外信号**。
//	以 canal.Bridge 为例，它的 rollbackOrPanic 特意用 panic 表达
//	「必须重启进程以重置 Canal 位点」，但这个 panic 被上层 recover 吃掉了：
//	进程不重启、桥接器静默死亡、binlog 投影停止，
//	而 HTTP 服务照常 200，健康探针也只探 DB/Redis，完全发现不了。
//	结果是 ES 与关系数据慢慢变陈旧，只留下一行 ERROR 日志。
//
//	监督器把「崩溃」变成可恢复、可观测的事件：
//	自动带退避重启（应对瞬时故障），并把重启次数与最近错误暴露到 /health/runners
//	（应对持续故障——反复重启会被监控看见）。
type supervisedRunner struct {
	name   string
	runner BackgroundRunner
	logger *zap.Logger

	mu    sync.RWMutex
	state RunnerState
}

// newSupervisedRunner 包装一个后台任务。
func newSupervisedRunner(runner BackgroundRunner, logger *zap.Logger) *supervisedRunner {
	name := runnerName(runner)
	return &supervisedRunner{
		name:   name,
		runner: runner,
		logger: logger,
		state:  RunnerState{Name: name},
	}
}

// runnerName 推断后台任务的可读名称。
// 优先使用其 String() 实现（如 FanoutConsumer 会带上 topic），否则退回具体类型名。
func runnerName(runner BackgroundRunner) string {
	if s, ok := runner.(fmt.Stringer); ok {
		if name := s.String(); name != "" {
			return name
		}
	}
	return fmt.Sprintf("%T", runner)
}

// Run 阻塞运行被监督的任务，直到 ctx 取消。
//
// 任务在 ctx 未取消的情况下返回或 panic，都视为异常退出并触发退避重启。
func (s *supervisedRunner) Run(ctx context.Context) {
	backoff := restartBackoffBase

	for {
		if ctx.Err() != nil {
			s.markStopped()
			return
		}

		s.markRunning()
		reason := s.runOnce(ctx)

		if ctx.Err() != nil {
			// 正常停机路径：不算异常退出。
			s.markStopped()
			return
		}

		s.markCrashed(reason)
		s.logger.Error("background runner exited unexpectedly, restarting",
			zap.String("runner", s.name),
			zap.String("reason", reason),
			zap.Int("restarts", s.Snapshot().Restarts),
			zap.Duration("backoff", backoff),
		)

		if !contextutil.Sleep(ctx, backoff) {
			s.markStopped()
			return
		}
		if backoff *= 2; backoff > restartBackoffMax {
			backoff = restartBackoffMax
		}
	}
}

// runOnce 执行一次 Start，捕获 panic 并返回异常退出原因（正常退出返回空串）。
func (s *supervisedRunner) runOnce(ctx context.Context) (reason string) {
	defer func() {
		if rec := recover(); rec != nil {
			reason = fmt.Sprintf("panic: %v", rec)
			s.logger.Error("background runner panicked",
				zap.String("runner", s.name),
				zap.Any("panic", rec),
				zap.Stack("stack"),
			)
		}
	}()

	s.runner.Start(ctx)

	if ctx.Err() == nil {
		// Start 的契约是阻塞至生命周期结束；提前返回意味着任务已停止工作。
		return "Start returned before the lifecycle context was canceled"
	}
	return ""
}

func (s *supervisedRunner) markRunning() {
	s.mu.Lock()
	s.state.Running = true
	s.mu.Unlock()
}

func (s *supervisedRunner) markStopped() {
	s.mu.Lock()
	s.state.Running = false
	s.mu.Unlock()
}

func (s *supervisedRunner) markCrashed(reason string) {
	s.mu.Lock()
	s.state.Running = false
	s.state.Restarts++
	s.state.LastError = reason
	s.state.LastExitUnix = time.Now().Unix()
	s.mu.Unlock()
}

// Snapshot 返回当前状态的副本，供健康检查读取。
func (s *supervisedRunner) Snapshot() RunnerState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// RunnerReporter 暴露后台任务状态，供健康检查端点使用。
type RunnerReporter interface {
	RunnerStates() []RunnerState
}

// runnerRegistry 汇总所有被监督的后台任务。
type runnerRegistry struct {
	runners []*supervisedRunner
}

// RunnerStates 返回全部后台任务的状态快照。
func (r *runnerRegistry) RunnerStates() []RunnerState {
	if r == nil {
		return nil
	}
	states := make([]RunnerState, 0, len(r.runners))
	for _, sr := range r.runners {
		states = append(states, sr.Snapshot())
	}
	return states
}
