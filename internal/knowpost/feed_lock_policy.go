package knowpost

import (
	"time"

	"github.com/zhiguang/app/pkg/redislock"
)

const (
	knowPostLockTTL           = 5 * time.Second
	knowPostLockRetryInterval = 50 * time.Millisecond
	knowPostLockOpTimeout     = time.Second
)

// knowPostLockOptions 返回 knowpost 缓存回源场景使用的分布式锁策略。
func knowPostLockOptions() redislock.Options {
	return redislock.Options{
		TTL:              knowPostLockTTL,
		WatchdogInterval: knowPostLockTTL / 3,
		OpTimeout:        knowPostLockOpTimeout,
	}
}
