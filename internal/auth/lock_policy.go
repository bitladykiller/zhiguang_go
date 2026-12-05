package auth

import (
	"fmt"
	"time"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/redislock"
)

const (
	defaultAuthLockTTL           = 5 * time.Second
	defaultAuthLockWatchdog      = 15 * time.Second
	defaultAuthLockRetryInterval = 100 * time.Millisecond
)

// refreshSessionLockKey 按用户串行化令牌刷新。
func refreshSessionLockKey(userID uint64) string {
	return fmt.Sprintf("lock:auth:refresh:user:%d", userID)
}

func refreshSessionLockOptions(cfg *config.AuthConfig) redislock.Options {
	if cfg == nil {
		return redislock.Options{
			TTL:              defaultAuthLockTTL,
			WatchdogInterval: defaultAuthLockWatchdog,
		}
	}
	return redislock.Options{
		TTL:              durationOrDefault(cfg.Refresh.Lock.TTLMs, defaultAuthLockTTL),
		WatchdogInterval: durationOrDefault(cfg.Refresh.Lock.WatchdogMs, defaultAuthLockWatchdog),
	}
}

func refreshSessionRetryInterval(cfg *config.AuthConfig) time.Duration {
	if cfg == nil {
		return defaultAuthLockRetryInterval
	}
	return durationOrDefault(cfg.Refresh.Lock.RetryIntervalMs, defaultAuthLockRetryInterval)
}

func refreshSessionLockTimeout(cfg *config.AuthConfig) time.Duration {
	if cfg == nil || cfg.Refresh.OperationTimeoutMs <= 0 {
		return 0 // 不设置超时，由调用方 ctx 控制
	}
	return time.Duration(cfg.Refresh.OperationTimeoutMs) * time.Millisecond
}

func durationOrDefault(ms int, fallback time.Duration) time.Duration {
	if ms <= 0 {
		return fallback
	}
	return time.Duration(ms) * time.Millisecond
}
