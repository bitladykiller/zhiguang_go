package server

import (
	"database/sql"
	"net/http"
	"sync/atomic"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

// HealthChecker 提供三个层次的健康端点。
//
// 端点职责划分（务必区分，混用会造成误伤）：
//
//	/health        存活探针：进程还能提供服务吗？只探同步依赖（DB、Redis）。
//	/health/ready  就绪探针：能接入流量吗？同样只探同步依赖。
//	/health/runners 后台链路状态：异步投影链路还活着吗？
//
// WHY 后台链路单独一个端点，而不并入 /health/ready：
//
//	就绪探针失败会让编排系统把实例摘出负载均衡。而 Canal 桥接或 Kafka 消费者挂掉时，
//	HTTP 接口其实完全正常，摘流量只会放大故障。
//	但另一方面，此前这两个探针**只探 DB 和 Redis**，后台消费链路死掉时探针全绿——
//	binlog 投影停止、ES 与关系数据慢慢变陈旧，外部完全看不见。
//	因此把后台链路状态放在独立端点上：供监控告警使用，不参与流量路由决策。
type HealthChecker struct {
	db           *sql.DB
	redisClient  *redis.Client
	counterRedis *redis.Client
	// runners 上报后台任务存活状态；为空表示未注入（该端点返回空列表）。
	runners atomic.Pointer[RunnerReporter]
}

func NewHealthChecker(db *sql.DB, redisClient *redis.Client, counterRedis ...*redis.Client) *HealthChecker {
	checker := &HealthChecker{db: db, redisClient: redisClient}
	if len(counterRedis) > 0 && counterRedis[0] != redisClient {
		checker.counterRedis = counterRedis[0]
	}
	return checker
}

// SetRunnerReporter 注入后台任务状态来源。
func (h *HealthChecker) SetRunnerReporter(r RunnerReporter) {
	if h == nil || r == nil {
		return
	}
	h.runners.Store(&r)
}

func (h *HealthChecker) RegisterRoutes(r *gin.RouterGroup) {
	r.GET("/health", func(c *gin.Context) {
		if status, err := h.checkSyncDeps(c); err != "" {
			c.JSON(status, gin.H{"status": "unhealthy", "error": err})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.GET("/health/ready", func(c *gin.Context) {
		if status, err := h.checkSyncDeps(c); err != "" {
			c.JSON(status, gin.H{"status": "not ready", "error": err})
			return
		}
		if h.db != nil {
			var writable bool
			err := h.db.QueryRowContext(c.Request.Context(), "SELECT NOT (@@global.read_only OR @@global.super_read_only)").Scan(&writable)
			if err != nil || !writable {
				c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not ready", "error": "mysql writer unavailable"})
				return
			}
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})

	// /health/runners 供监控与告警使用：任一后台任务未在运行即返回 503。
	// 编排系统的探针**不应**指向这里，否则异步链路故障会误伤在线流量。
	r.GET("/health/runners", func(c *gin.Context) {
		states := h.runnerStates()

		degraded := false
		for _, s := range states {
			if !s.Running {
				degraded = true
				break
			}
		}

		status := http.StatusOK
		label := "ok"
		if degraded {
			status = http.StatusServiceUnavailable
			label = "degraded"
		}
		c.JSON(status, gin.H{"status": label, "runners": states})
	})
}

// checkSyncDeps 检查同步依赖，返回 (HTTP 状态码, 错误说明)。错误说明为空表示健康。
func (h *HealthChecker) checkSyncDeps(c *gin.Context) (int, string) {
	if h.db != nil {
		if err := h.db.PingContext(c.Request.Context()); err != nil {
			return http.StatusServiceUnavailable, "db ping failed"
		}
	}
	if h.redisClient != nil {
		if err := h.redisClient.Ping(c.Request.Context()).Err(); err != nil {
			return http.StatusServiceUnavailable, "redis ping failed"
		}
	}
	if h.counterRedis != nil {
		if err := h.counterRedis.Ping(c.Request.Context()).Err(); err != nil {
			return http.StatusServiceUnavailable, "counter redis ping failed"
		}
	}
	return http.StatusOK, ""
}

// runnerStates 读取后台任务状态，未注入来源时返回空列表（而非 nil，便于 JSON 输出 []）。
func (h *HealthChecker) runnerStates() []RunnerState {
	reporter := h.runners.Load()
	if reporter == nil {
		return []RunnerState{}
	}
	states := (*reporter).RunnerStates()
	if states == nil {
		return []RunnerState{}
	}
	return states
}
