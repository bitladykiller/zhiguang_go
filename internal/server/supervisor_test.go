package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// panicRunner 在前 n 次运行时 panic，之后正常阻塞。
type panicRunner struct {
	panicsLeft atomic.Int32
	starts     atomic.Int32
}

func (p *panicRunner) Start(ctx context.Context) {
	p.starts.Add(1)
	if p.panicsLeft.Add(-1) >= 0 {
		panic("boom")
	}
	<-ctx.Done()
}

func (p *panicRunner) String() string { return "panic-runner" }

// earlyReturnRunner 立刻返回，模拟「Start 提前退出」。
type earlyReturnRunner struct{ starts atomic.Int32 }

func (e *earlyReturnRunner) Start(context.Context) { e.starts.Add(1) }

// blockingRunner 正常阻塞到 ctx 结束。
type blockingRunner struct{ started atomic.Bool }

func (b *blockingRunner) Start(ctx context.Context) {
	b.started.Store(true)
	<-ctx.Done()
}

// TestSupervisedRunner_RestartsAfterPanic 验证 panic 后自动重启而非静默死亡。
//
// 此前的实现是「go goroutine + defer recover 打日志」，recover 之后 goroutine 直接结束，
// 任务不会重启也没有任何对外信号——canal bridge 挂掉后 binlog 投影会静默停止。
func TestSupervisedRunner_RestartsAfterPanic(t *testing.T) {
	r := &panicRunner{}
	r.panicsLeft.Store(2) // 前两次 panic，第三次正常阻塞

	sr := newSupervisedRunner(r, zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() { sr.Run(ctx); close(done) }()

	deadline := time.After(15 * time.Second)
	for r.starts.Load() < 3 {
		select {
		case <-deadline:
			t.Fatalf("runner restarted only %d times, want 3", r.starts.Load())
		case <-time.After(20 * time.Millisecond):
		}
	}

	state := sr.Snapshot()
	if state.Restarts < 2 {
		t.Errorf("Restarts = %d, want >= 2", state.Restarts)
	}
	if !strings.Contains(state.LastError, "panic") {
		t.Errorf("LastError = %q, want it to mention the panic", state.LastError)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop after context cancellation")
	}
}

// TestSupervisedRunner_RestartsOnEarlyReturn 验证 Start 提前返回也算异常。
//
// BackgroundRunner 的契约是「Start 阻塞至生命周期结束」，
// 提前返回意味着该任务已经停止工作，必须被当作故障处理。
func TestSupervisedRunner_RestartsOnEarlyReturn(t *testing.T) {
	r := &earlyReturnRunner{}
	sr := newSupervisedRunner(r, zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go sr.Run(ctx)

	deadline := time.After(10 * time.Second)
	for r.starts.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("runner started only %d times, want >= 2", r.starts.Load())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if got := sr.Snapshot().LastError; !strings.Contains(got, "Start returned") {
		t.Errorf("LastError = %q, want it to describe the early return", got)
	}
}

// TestSupervisedRunner_NormalShutdownIsNotACrash 验证正常停机不计入重启。
func TestSupervisedRunner_NormalShutdownIsNotACrash(t *testing.T) {
	r := &blockingRunner{}
	sr := newSupervisedRunner(r, zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() { sr.Run(ctx); close(done) }()

	for !r.started.Load() {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done

	state := sr.Snapshot()
	if state.Restarts != 0 {
		t.Errorf("Restarts = %d, want 0 for a clean shutdown", state.Restarts)
	}
	if state.Running {
		t.Error("Running should be false after shutdown")
	}
}

// TestRunnerName_PrefersStringer 验证名称优先取 String()。
func TestRunnerName_PrefersStringer(t *testing.T) {
	if got := runnerName(&panicRunner{}); got != "panic-runner" {
		t.Errorf("runnerName = %q, want %q", got, "panic-runner")
	}
	if got := runnerName(&blockingRunner{}); !strings.Contains(got, "blockingRunner") {
		t.Errorf("runnerName = %q, want it to fall back to the type name", got)
	}
}

// stubReporter 返回固定的 runner 状态。
type stubReporter struct{ states []RunnerState }

func (s *stubReporter) RunnerStates() []RunnerState { return s.states }

// TestHealthRunnersEndpoint 验证后台链路状态端点的语义。
func TestHealthRunnersEndpoint(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name       string
		reporter   RunnerReporter
		wantStatus int
		wantLabel  string
	}{
		{"未注入来源", nil, http.StatusOK, `"ok"`},
		{"全部存活", &stubReporter{states: []RunnerState{{Name: "a", Running: true}}}, http.StatusOK, `"ok"`},
		{"存在死亡任务", &stubReporter{states: []RunnerState{
			{Name: "a", Running: true},
			{Name: "b", Running: false, Restarts: 3, LastError: "panic: boom"},
		}}, http.StatusServiceUnavailable, `"degraded"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHealthChecker(nil, nil)
			if tt.reporter != nil {
				h.SetRunnerReporter(tt.reporter)
			}
			r := gin.New()
			h.RegisterRoutes(&r.RouterGroup)

			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/runners", nil))

			if w.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (body=%s)", w.Code, tt.wantStatus, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), tt.wantLabel) {
				t.Errorf("body = %s, want it to contain %s", w.Body.String(), tt.wantLabel)
			}
		})
	}
}

// TestHealthEndpointsIgnoreRunnerState 验证存活/就绪探针不受后台链路影响。
//
// 就绪探针失败会让编排系统摘掉流量；异步投影故障时 HTTP 接口其实完好，
// 摘流量只会放大故障，因此后台状态必须与这两个探针解耦。
func TestHealthEndpointsIgnoreRunnerState(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewHealthChecker(nil, nil)
	h.SetRunnerReporter(&stubReporter{states: []RunnerState{{Name: "dead", Running: false}}})
	r := gin.New()
	h.RegisterRoutes(&r.RouterGroup)

	for _, path := range []string{"/health", "/health/ready"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Errorf("%s = %d, want 200 even when a background runner is down", path, w.Code)
		}
	}
}
