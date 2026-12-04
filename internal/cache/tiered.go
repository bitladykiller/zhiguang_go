package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/cacheutil"
	"github.com/zhiguang/app/pkg/redislock"
)

// ErrNullCached 表示命中了空值缓存：此前已确认该键对应的数据不存在。
// 调用方通常将其映射为业务上的「未找到」错误。
var ErrNullCached = errors.New("cache: null sentinel cached")

// HitLevel 标识一次 ReadThrough.Get 的数据来源。
type HitLevel int

const (
	// HitRedis 命中 Redis（含锁内 double-check 命中）。
	HitRedis HitLevel = iota
	// HitLoad Redis 未命中，由 Loader 回源加载。
	HitLoad
)

// Loader 回源加载权威数据。
//
// 返回值约定：
//   - found=false 且 err=nil：数据确认不存在（触发空值缓存，若已配置 NullSentinel）。
//   - err!=nil：加载失败，原样透传给调用方，不写任何缓存。
type Loader[T any] func(ctx context.Context) (value T, found bool, err error)

type ReadThrough[T any] struct {
	Redis  *redis.Client // Redis；nil 表示无 Redis（直接走锁回源）
	Logger *zap.Logger   // 可为 nil

	Encode func(T) ([]byte, error)
	Decode func([]byte) (T, error)

	TTL func() time.Duration // 每次写 Redis 时调用（便于带 jitter）

	// NullSentinel 非空则启用空值缓存；NullTTL 为哨兵的生存期。
	NullSentinel string
	NullTTL      func() time.Duration

	// PreLoad 在Redis 未命中后、抢锁之前调用（如 Bloom 存在性预判）。
	// 返回非 nil 错误则中止流程并原样返回该错误。
	PreLoad func(ctx context.Context) error

	// 分布式锁参数；LockKey 为空则不加锁直接回源（低竞争场景）。
	LockKey     string
	LockOptions redislock.Options
	LockRetry   time.Duration
}

// Get 按 Redis → (PreLoad) → 锁内 double-check → Loader 的顺序取值。
//
// 返回的 HitLevel 供调用方做命中级差异化处理（如热点记录）；
// err 为 ErrNullCached 时表示空值命中。
func (t *ReadThrough[T]) Get(ctx context.Context, key string, load Loader[T]) (T, HitLevel, error) {
	var zero T

	// Redis：空值哨兵优先判定。
	if v, ok, err := t.getRedis(ctx, key); err != nil {
		return zero, HitRedis, err
	} else if ok {
		return v, HitRedis, nil
	}

	if t.PreLoad != nil {
		if err := t.PreLoad(ctx); err != nil {
			return zero, HitLoad, err
		}
	}

	if t.LockKey == "" {
		v, err := t.loadAndFill(ctx, key, load)
		return v, HitLoad, err
	}

	// 锁内先 double-check Redis：拿到锁的可能是等待队列中的后来者，
	// 前一个持锁者大概率已回填缓存，无需再次回源。
	type hitResult struct {
		v   T
		lvl HitLevel
	}
	res, err := cacheutil.CacheReadThrough(ctx, t.Redis, t.LockKey, t.LockOptions, t.LockRetry,
		func(ctx context.Context) (hitResult, bool, error) {
			v, ok, err := t.getRedis(ctx, key)
			if err != nil {
				return hitResult{}, false, err
			}
			return hitResult{v: v, lvl: HitRedis}, ok, nil
		},
		func(ctx context.Context) (hitResult, error) {
			v, err := t.loadAndFill(ctx, key, load)
			return hitResult{v: v, lvl: HitLoad}, err
		},
	)
	if err != nil {
		return zero, res.lvl, err
	}
	return res.v, res.lvl, nil
}

// getRedis 查询 Redis。ok=false 表示未命中。
// 空值哨兵命中返回 ErrNullCached。
func (t *ReadThrough[T]) getRedis(ctx context.Context, key string) (T, bool, error) {
	var zero T
	if t.Redis == nil {
		return zero, false, nil
	}
	cached, err := t.Redis.Get(ctx, key).Result()
	if err != nil || cached == "" {
		return zero, false, nil // Redis 故障按 miss 处理：缓存层不阻断读路径
	}
	if t.NullSentinel != "" && cached == t.NullSentinel {
		return zero, false, ErrNullCached
	}
	v, decErr := t.Decode([]byte(cached))
	if decErr != nil {
		return zero, false, nil // 旧布局残留，按 miss 回源重建
	}
	return v, true, nil
}

// loadAndFill 执行回源，并在返回前完成全部缓存写入。
func (t *ReadThrough[T]) loadAndFill(ctx context.Context, key string, load Loader[T]) (T, error) {
	var zero T
	v, found, err := load(ctx)
	if err != nil {
		return zero, err
	}
	if !found {
		if t.NullSentinel != "" && t.Redis != nil && t.NullTTL != nil {
			if setErr := t.Redis.Set(ctx, key, t.NullSentinel, t.NullTTL()).Err(); setErr != nil {
				t.logWarn("read-through: set null sentinel failed", key, setErr)
			}
		}
		return zero, ErrNullCached
	}

	raw, encErr := t.Encode(v)
	if encErr != nil {
		// 编码失败只影响缓存回填，不影响本次结果。
		t.logWarn("read-through: encode for cache failed", key, encErr)
		return v, nil
	}
	if t.Redis != nil && t.TTL != nil {
		if setErr := t.Redis.Set(ctx, key, raw, t.TTL()).Err(); setErr != nil {
			t.logWarn("read-through: set Redis failed", key, setErr)
		}
	}
	return v, nil
}

func (t *ReadThrough[T]) logWarn(msg, key string, err error) {
	if t.Logger != nil {
		t.Logger.Warn(msg, zap.String("key", key), zap.Error(err))
	}
}
