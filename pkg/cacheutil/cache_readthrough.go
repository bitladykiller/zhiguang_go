// Package cacheutil 提供缓存穿透防护的通用「锁 → 双重检查缓存 → 回源」模式。
//
// 最初从 knowpost 包中抽取，现在被 knowpost（详情/Feed 读取）和 relation（缓存回源）共享。
//
// 核心函数 cacheReadThrough 封装了完整的回源流程：
//  1. 通过 Redis 分布式锁（TryAcquire + 自动续约）防止缓存击穿
//  2. 抢锁失败时回查缓存（可能被其他实例回填）
//  3. 抢锁成功后双重检查缓存，避免重复查库
//  4. 缓存仍未命中时调用 missHandler 执行回源
package cacheutil

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zhiguang/app/pkg/contextutil"
	"github.com/zhiguang/app/pkg/redislock"
)

// CacheReadThrough 用可续租的锁合并并发回源。
// 等待锁和取得锁后都会再查缓存，避免重复回源。
func CacheReadThrough[T any](
	ctx context.Context,
	rdb *redis.Client,
	lockKey string,
	lockOpts redislock.Options,
	retryInterval time.Duration,
	checkCache func(ctx context.Context) (T, bool, error),
	missHandler func(ctx context.Context) (T, error),
) (T, error) {
	for {
		lock, locked, err := redislock.TryAcquire(ctx, rdb, lockKey, lockOpts, nil)
		if err != nil {
			var zero T
			return zero, err
		}

		if !locked {
			result, hit, chkErr := checkCache(ctx)
			if chkErr != nil {
				var zero T
				return zero, chkErr
			}
			if hit {
				return result, nil
			}
			if !contextutil.Sleep(ctx, retryInterval) {
				var zero T
				return zero, ctx.Err()
			}
			continue
		}

		result, hit, err := checkCache(ctx)
		if err != nil {
			lock.Release()
			var zero T
			return zero, err
		}
		if hit {
			lock.Release()
			return result, nil
		}

		ret, err := missHandler(ctx)
		lock.Release()
		return ret, err
	}
}
