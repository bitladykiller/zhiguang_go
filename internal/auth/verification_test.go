package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
)

type fakeCodeSender struct {
	err       error
	called    bool
	recipient string
	code      string
}

func (s *fakeCodeSender) SendCode(_ context.Context, recipient string, _ VerificationScene, code string, _ time.Duration) error {
	s.called = true
	s.recipient = recipient
	s.code = code
	return s.err
}

func newTestRedisVerification(t *testing.T) (*miniredis.Miniredis, *VerificationService, *fakeCodeSender) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})

	cfg := &config.VerificationConfig{
		CodeLength:         6,
		TTL:                5 * time.Minute,
		MaxAttempts:        3,
		SendInterval:       60 * time.Second,
		DailyLimit:         5,
		OperationTimeoutMs: 0,
	}
	sender := &fakeCodeSender{}
	svc := NewVerificationService(rdb, cfg, sender, zap.NewNop())
	return mr, svc, sender
}

func TestNewVerificationService(t *testing.T) {
	t.Run("with logger", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		svc := NewVerificationService(rdb, &config.VerificationConfig{}, &fakeCodeSender{}, zap.NewNop())
		if svc == nil {
			t.Fatal("svc is nil")
		}
	})
}

func TestVerification_SendCode(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		mr, svc, sender := newTestRedisVerification(t)
		_ = mr
		result, err := svc.SendCode(context.Background(), SceneRegister, "13800138000")
		if err != nil {
			t.Fatalf("send code: %v", err)
		}
		if result.Identifier != "13800138000" {
			t.Fatalf("expected identifier '13800138000', got '%s'", result.Identifier)
		}
		if result.Scene != SceneRegister {
			t.Fatalf("expected scene REGISTER, got '%s'", result.Scene)
		}
		if result.ExpireSeconds <= 0 {
			t.Fatalf("expected positive expire seconds, got %d", result.ExpireSeconds)
		}
		if !sender.called || sender.recipient != "13800138000" || len(sender.code) != 6 {
			t.Fatalf("expected email sender to receive generated code, got %+v", sender)
		}
	})

	t.Run("interval limit", func(t *testing.T) {
		mr, svc, _ := newTestRedisVerification(t)
		_ = mr
		_, err := svc.SendCode(context.Background(), SceneLogin, "13800138001")
		if err != nil {
			t.Fatalf("first send: %v", err)
		}
		_, err = svc.SendCode(context.Background(), SceneLogin, "13800138001")
		if err != nil {
			t.Fatalf("second send during interval should not error: %v", err)
		}
	})

	t.Run("daily limit exceeded", func(t *testing.T) {
		mr, svc, _ := newTestRedisVerification(t)
		ctx := context.Background()
		for i := 0; i < 5; i++ {
			dailyKey := "vc:daily:REGISTER:13800138002:" + time.Now().Format("20060102")
			if _, err := mr.Incr(dailyKey, 1); err != nil {
				t.Fatalf("incr daily: %v", err)
			}
		}
		_, err := svc.SendCode(ctx, SceneRegister, "13800138002")
		if err == nil || err.Error() != "daily limit exceeded" {
			t.Fatalf("expected daily limit exceeded, got: %v", err)
		}
	})

	t.Run("delivery failure does not save code", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		cfg := &config.VerificationConfig{CodeLength: 6, TTL: time.Minute, MaxAttempts: 3, SendInterval: time.Minute, DailyLimit: 5}
		svc := NewVerificationService(rdb, cfg, &fakeCodeSender{err: errors.New("smtp unavailable")}, zap.NewNop())
		if _, err := svc.SendCode(context.Background(), SceneRegister, "test@example.com"); err == nil {
			t.Fatal("expected delivery error")
		}
		if mr.Exists("vc:code:REGISTER:test@example.com") || mr.Exists("vc:interval:REGISTER:test@example.com") {
			t.Fatal("code and interval must not be stored after delivery failure")
		}
	})
}

func TestVerification_Verify(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		mr, svc, _ := newTestRedisVerification(t)
		_ = mr
		vr := svc.Verify(context.Background(), SceneRegister, "nonexistent", "123456")
		if vr.Success {
			t.Fatal("expected failure for non-existent code")
		}
		if vr.Status != StatusNotFound {
			t.Fatalf("expected NOT_FOUND, got '%s'", vr.Status)
		}
	})
}

func TestGenerateCode(t *testing.T) {
	t.Run("length is correct", func(t *testing.T) {
		code := generateCode(6, zap.NewNop())
		if len(code) != 6 {
			t.Fatalf("expected length 6, got %d", len(code))
		}
	})
	t.Run("all digits", func(t *testing.T) {
		code := generateCode(4, zap.NewNop())
		for _, ch := range code {
			if ch < '0' || ch > '9' {
				t.Fatalf("unexpected character '%c' in code", ch)
			}
		}
	})
	t.Run("different lengths", func(t *testing.T) {
		for _, l := range []int{4, 6, 8} {
			code := generateCode(l, zap.NewNop())
			if len(code) != l {
				t.Fatalf("expected length %d, got %d", l, len(code))
			}
		}
	})
}

func TestFailAndSuccess(t *testing.T) {
	t.Run("fail", func(t *testing.T) {
		r := fail(StatusNotFound)
		if r.Success || r.Status != StatusNotFound {
			t.Fatalf("unexpected: %+v", r)
		}
		r2 := fail(StatusMismatch)
		if r2.Success || r2.Status != StatusMismatch {
			t.Fatalf("unexpected: %+v", r2)
		}
		r3 := fail(StatusTooManyAttempts)
		if r3.Success || r3.Status != StatusTooManyAttempts {
			t.Fatalf("unexpected: %+v", r3)
		}
	})

	t.Run("success", func(t *testing.T) {
		r := success()
		if !r.Success || r.Status != StatusSuccess {
			t.Fatalf("unexpected: %+v", r)
		}
	})
}
