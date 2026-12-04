package counter

import (
	"time"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/redislock"
)

const (
	defaultRebuildLockTTL       = 10 * time.Second
	defaultRepairLeaderLockTTL  = 5 * time.Second
	defaultLockOperationTimeout = time.Second
	defaultRebuildRetryInterval = 50 * time.Millisecond
)

// rebuildLockOptions 返回 SDS 重建场景使用的分布式锁配置。
func rebuildLockOptions(cfg *config.CounterConfig) redislock.Options {
	leaseTTL := defaultRebuildLockTTL
	if cfg != nil {
		ttlMs := cfg.Rebuild.Lock.TTLMs
		watchdogMs := cfg.Rebuild.Lock.WatchdogMs
		if watchdogMs > ttlMs {
			ttlMs = watchdogMs
		}
		if ttlMs > 0 {
			leaseTTL = time.Duration(ttlMs) * time.Millisecond
		}
	}

	return redislock.Options{
		TTL:              leaseTTL,
		WatchdogInterval: leaseTTL / 3,
		OpTimeout:        defaultLockOperationTimeout,
	}
}

// counterRepairLockOptions 返回 dirty repair 任务的全局 leader 锁配置。
func counterRepairLockOptions() redislock.Options {
	return redislock.Options{
		TTL:              defaultRepairLeaderLockTTL,
		WatchdogInterval: defaultRepairLeaderLockTTL / 3,
		OpTimeout:        defaultLockOperationTimeout,
	}
}

func rebuildRetryInterval() time.Duration {
	return defaultRebuildRetryInterval
}
