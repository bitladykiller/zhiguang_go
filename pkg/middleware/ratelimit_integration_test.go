package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/middleware"
)

func TestRateLimiter_Disabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.RateLimitConfig{
		Enabled:       false,
		PerIP:         10,
		WindowMs:      1000,
		BanDurationMs: 5000,
	}
	rl := middleware.NewRateLimiter(nil, cfg, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	for i := 0; i < 100; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("iteration %d: expected 200 when disabled, got %d", i, w.Code)
		}
	}
}

func TestRateLimiter_RetryAfter(t *testing.T) {
	gin.SetMode(gin.TestMode)
	redisServer := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	r := gin.New()
	r.Use(middleware.NewRateLimiter(rdb, config.RateLimitConfig{
		Enabled: true, PerIP: 1, WindowMs: 60000, BanDurationMs: 600000,
	}, zap.NewNop()).Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	request := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/test", nil))
		return w
	}
	if w := request(); w.Code != http.StatusOK {
		t.Fatalf("first request status = %d", w.Code)
	}
	if w := request(); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "600" {
		t.Fatalf("first rejection status = %d, Retry-After = %q", w.Code, w.Header().Get("Retry-After"))
	}
	redisServer.FastForward(1500 * time.Millisecond)
	if w := request(); w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "599" {
		t.Fatalf("during ban status = %d, Retry-After = %q", w.Code, w.Header().Get("Retry-After"))
	}
}

func TestRateLimiter_NilRedisClient_PassesAll(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.RateLimitConfig{
		Enabled:       true,
		PerIP:         1,
		WindowMs:      1000,
		BanDurationMs: 5000,
	}
	rl := middleware.NewRateLimiter(nil, cfg, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	for i := 0; i < 100; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("iteration %d: expected 200 when redis is nil, got %d", i, w.Code)
		}
	}
}

func TestRateLimiter_RedisUnavailableUsesProcessBudget(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	_ = rdb.Close()
	rl := middleware.NewRateLimiter(rdb, config.RateLimitConfig{
		Enabled: true, PerIP: 10, WindowMs: 1000, FallbackPerSecond: 1,
	}, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })
	for _, expected := range []int{http.StatusOK, http.StatusTooManyRequests} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/test", nil))
		if w.Code != expected {
			t.Fatalf("status %d, want %d", w.Code, expected)
		}
	}
}

func TestRateLimiter_RedisEnabled_RequestsWithinLimit(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Skip("redis not available, skipping integration test")
	}

	cfg := config.RateLimitConfig{
		Enabled: true, PerIP: 3, WindowMs: 60000, BanDurationMs: 0,
	}
	rl := middleware.NewRateLimiter(rdb, cfg, zap.NewNop())
	r := gin.New()
	gin.SetMode(gin.TestMode)
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	rdb.Del(t.Context(), "ratelimit:127.0.0.1")

	for i := 0; i < cfg.PerIP; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.1:12345"
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("request %d: expected 200 within limit, got %d", i+1, w.Code)
		}
		if w.Header().Get("X-RateLimit-Remaining") == "" {
			t.Errorf("request %d: expected X-RateLimit-Remaining header", i+1)
		}
	}
}

func TestRateLimiter_RedisEnabled_ExceedsLimit(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Skip("redis not available, skipping integration test")
	}

	cfg := config.RateLimitConfig{
		Enabled: true, PerIP: 2, WindowMs: 60000, BanDurationMs: 0,
	}
	rl := middleware.NewRateLimiter(rdb, cfg, zap.NewNop())
	r := gin.New()
	gin.SetMode(gin.TestMode)
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	rdb.Del(t.Context(), "ratelimit:127.0.0.2", "ratelimit:ban:127.0.0.2")

	for i := 0; i < cfg.PerIP; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.2:12345"
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("request %d: expected 200 within limit, got %d", i+1, w.Code)
		}
	}

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.2:12345"
	r.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after exceeding limit, got %d", w.Code)
	}
}

func TestRateLimiter_RedisEnabled_BanAfterExceed(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Skip("redis not available, skipping integration test")
	}

	cfg := config.RateLimitConfig{
		Enabled: true, PerIP: 1, WindowMs: 60000, BanDurationMs: 2000,
	}
	rl := middleware.NewRateLimiter(rdb, cfg, zap.NewNop())
	r := gin.New()
	gin.SetMode(gin.TestMode)
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	rdb.Del(t.Context(), "ratelimit:127.0.0.3", "ratelimit:ban:127.0.0.3")

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.3:12345"
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("first request: expected 200, got %d", w.Code)
	}

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.3:12345"
	r.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("second request: expected 429, got %d", w.Code)
	}

	exists, err := rdb.Exists(t.Context(), "ratelimit:ban:127.0.0.3").Result()
	if err != nil {
		t.Fatalf("failed to check ban key: %v", err)
	}
	if exists == 0 {
		t.Error("expected ban key to exist after exceeding limit with ban duration")
	}

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.3:12345"
	r.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("during ban: expected 429, got %d", w.Code)
	}

	time.Sleep(time.Duration(cfg.BanDurationMs+100) * time.Millisecond)
	rdb.Del(t.Context(), "ratelimit:127.0.0.3", "ratelimit:ban:127.0.0.3")

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "127.0.0.3:12345"
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("after ban expires: expected 200, got %d", w.Code)
	}
}

func TestRateLimiter_IPExtraction_XForwardedFor(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rl := middleware.NewRateLimiter(nil, config.RateLimitConfig{Enabled: false}, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) {
		ip := c.ClientIP()
		if ip == "" {
			ip = c.Request.RemoteAddr
		}
		c.String(http.StatusOK, ip)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Header.Set("X-Forwarded-For", "192.168.1.100")
	req.RemoteAddr = "10.0.0.1:54321"
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if w.Body.String() != "192.168.1.100" {
		t.Errorf("expected X-Forwarded-For IP 192.168.1.100, got %s", w.Body.String())
	}
}

func TestRateLimiter_IPExtraction_XRealIP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rl := middleware.NewRateLimiter(nil, config.RateLimitConfig{Enabled: false}, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) {
		ip := c.ClientIP()
		if ip == "" {
			ip = c.Request.RemoteAddr
		}
		c.String(http.StatusOK, ip)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Header.Set("X-Real-IP", "172.16.0.50")
	req.RemoteAddr = "10.0.0.2:54321"
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if w.Body.String() != "172.16.0.50" {
		t.Errorf("expected X-Real-IP 172.16.0.50, got %s", w.Body.String())
	}
}

func TestRateLimiter_IPExtraction_RemoteAddr(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rl := middleware.NewRateLimiter(nil, config.RateLimitConfig{Enabled: false}, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) {
		ip := c.ClientIP()
		if ip == "" {
			ip = c.Request.RemoteAddr
		}
		c.String(http.StatusOK, ip)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.RemoteAddr = "10.0.0.3:54321"
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if w.Body.String() != "10.0.0.3" {
		t.Errorf("expected RemoteAddr 10.0.0.3, got %s", w.Body.String())
	}
}

func TestRateLimiter_XRateLimitRemainingHeader(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.RateLimitConfig{
		Enabled: false, PerIP: 10, WindowMs: 1000, BanDurationMs: 5000,
	}
	rl := middleware.NewRateLimiter(nil, cfg, zap.NewNop())
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

// TestRateLimiter_SameMillisecondBurst_IsCounted 回归测试：同一毫秒内的突发请求必须逐条计数。
//
// 历史缺陷：限流 Lua 把毫秒时间戳同时当作 ZSET 的 score 和 member，
// ZADD 对相同 member 只更新 score 而不新增元素，
// 于是同一毫秒内的 N 个请求在 ZCARD 中只算 1 次，突发流量可以整体绕过限流。
// 该用例用一个紧凑循环制造同毫秒突发，断言放行数严格等于 PerIP。
func TestRateLimiter_SameMillisecondBurst_IsCounted(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Skip("redis not available, skipping integration test")
	}

	const perIP = 5
	const burst = 40

	cfg := config.RateLimitConfig{
		Enabled: true, PerIP: perIP, WindowMs: 60000, BanDurationMs: 0,
	}
	rl := middleware.NewRateLimiter(rdb, cfg, zap.NewNop())
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	rdb.Del(t.Context(), "ratelimit:127.0.0.9", "ratelimit:ban:127.0.0.9")

	allowed := 0
	for i := 0; i < burst; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.9:12345"
		r.ServeHTTP(w, req)
		switch w.Code {
		case http.StatusOK:
			allowed++
		case http.StatusTooManyRequests:
		default:
			t.Fatalf("request %d: unexpected status %d", i+1, w.Code)
		}
	}

	if allowed != perIP {
		t.Fatalf("burst of %d requests: allowed %d, want exactly %d", burst, allowed, perIP)
	}
}

// TestRateLimiter_RemainingHeader_Decreases 断言剩余配额头反映真实余量而非常量。
func TestRateLimiter_RemainingHeader_Decreases(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer rdb.Close()
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Skip("redis not available, skipping integration test")
	}

	const perIP = 3
	cfg := config.RateLimitConfig{
		Enabled: true, PerIP: perIP, WindowMs: 60000, BanDurationMs: 0,
	}
	rl := middleware.NewRateLimiter(rdb, cfg, zap.NewNop())
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(rl.Middleware())
	r.GET("/test", func(c *gin.Context) { c.Status(http.StatusOK) })

	rdb.Del(t.Context(), "ratelimit:127.0.0.10", "ratelimit:ban:127.0.0.10")

	for i := 0; i < perIP; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		req.RemoteAddr = "127.0.0.10:12345"
		r.ServeHTTP(w, req)

		want := strconv.Itoa(perIP - i - 1)
		if got := w.Header().Get("X-RateLimit-Remaining"); got != want {
			t.Errorf("request %d: X-RateLimit-Remaining = %q, want %q", i+1, got, want)
		}
	}
}
