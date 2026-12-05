// Package counter — 用户维度计数操作。
//
// 本文件专门处理用户维度的计数指标（following、follower、posts），
// 与实体维度的 toggle 操作（like、fav）分离到不同文件。
//
// 关注/粉丝计数经 ApplyFollowDeltaOnce（去重落标 + 双向 HINCRBY 同段 Lua）由
// relation 消费端触发；早期的裸 IncrementFollowings/IncrementFollowers 已随
// 幂等协议纠序移除——裸增量无法与去重标记原子绑定，正是旧协议丢事件的根源。
package counter

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// UserCounter 是 CounterService 提供的用户维度计数接口的轻量视图。
//
// 将用户计数操作从庞大的 CounterService 中分离出来，
// 使得 relation 包只需要注入这个窄接口，而不依赖整个 CounterService。
type UserCounter struct {
	svc *CounterService
}

// NewUserCounter 创建一个用户维度计数操作器。
func NewUserCounter(svc *CounterService) *UserCounter {
	return &UserCounter{svc: svc}
}

// FollowerCount 返回粉丝数及计数是否可用。
// 缓存缺失或 Redis 故障时返回 (0, false)，扩散逻辑可据此回源。
func (u *UserCounter) FollowerCount(ctx context.Context, userID uint64) (int64, bool) {
	if u == nil || u.svc == nil || u.svc.redis == nil {
		return 0, false
	}
	key := SdsKey("user", strconv.FormatUint(userID, 10))
	val, err := u.svc.redis.HGet(ctx, key, "follower").Int64()
	if err != nil {
		return 0, false
	}
	if val < 0 {
		return 0, true
	}
	return val, true
}

// applyFollowDeltaScript 原子执行「去重落标 + 关注/粉丝双向计数」。
//
//	KEYS[1] 去重标记键（由调用方给出，标识一次业务事件）
//	KEYS[2] 发起方用户计数 Hash（following 字段）
//	KEYS[3] 目标方用户计数 Hash（follower 字段）
//	ARGV[1] 标记 TTL（秒）
//	ARGV[2] delta（+1 / -1）
//
// 返回 1=首次执行（计数已完成），0=重复投递（跳过计数）。
var applyFollowDeltaScript = redis.NewScript(`
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
  redis.call('HINCRBY', KEYS[2], 'following', ARGV[2])
  redis.call('HINCRBY', KEYS[3], 'follower', ARGV[2])
  return 1
end
return 0
`)

// ApplyFollowDeltaOnce 将去重标记和双方计数更新放在同一段 Lua 中。
// 消息重投时，已处理的去重键会跳过计数更新。
func (u *UserCounter) ApplyFollowDeltaOnce(ctx context.Context, dedupeKey string, ttl time.Duration, fromUserID, toUserID uint64, delta int64) (first bool, err error) {
	if u == nil || u.svc == nil || u.svc.redis == nil {
		return false, nil
	}
	res, err := applyFollowDeltaScript.Run(ctx, u.svc.redis,
		[]string{
			dedupeKey,
			SdsKey("user", strconv.FormatUint(fromUserID, 10)),
			SdsKey("user", strconv.FormatUint(toUserID, 10)),
		},
		int(ttl.Seconds()), delta,
	).Int()
	if err != nil {
		return false, fmt.Errorf("apply follow delta once: %w", err)
	}
	return res == 1, nil
}
