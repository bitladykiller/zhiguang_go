package relation

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// UserCounterUpdater 是关系事件处理对计数模块的最小依赖（消费侧窄接口）。
//
// 计数与去重标记必须原子（见 counter.UserCounter.ApplyFollowDeltaOnce 的注释），
// 因此这里依赖的是「带一次性语义的双向增减」，而不是两个裸的 Increment。
type UserCounterUpdater interface {
	ApplyFollowDeltaOnce(ctx context.Context, dedupeKey string, ttl time.Duration, fromUserID, toUserID uint64, delta int64) (first bool, err error)
}

// EventProcessor 处理由 canal-outbox 驱动的关系事件。
//
// 职责：消费 FollowCreated 和 FollowCanceled 事件，执行以下操作：
//  1. 幂等检查（基于 Redis SETNX 的 10 分钟去重窗口）
//  2. 更新 Redis 中的关注/粉丝 ZSet 缓存
//  3. 更新用户维度的关注/粉丝计数（通过 CounterService）
//
// WHY：关注/取关 API 中不直接更新缓存，是因为 Redis 缓存可能已过期，
// 或者 API 请求在更新缓存之前就失败了。事件驱动的异步更新
// 保证了关注/粉丝列表缓存的最终一致性。
type EventProcessor struct {
	redis   *redis.Client
	counter UserCounterUpdater
}

// NewEventProcessor 创建一个关系事件处理器实例。
func NewEventProcessor(redisClient *redis.Client, counter UserCounterUpdater, logger *zap.Logger) *EventProcessor {
	if redisClient == nil {
		return nil
	}
	return &EventProcessor{
		redis:   redisClient,
		counter: counter,
	}
}

// Process 处理关系事件（FollowCreated / FollowCanceled），更新 Redis ZSet 和用户计数。
func (p *EventProcessor) Process(ctx context.Context, evt RelationEvent) error {
	if p == nil {
		return nil
	}

	var delta int64
	switch evt.EventType {
	case "FollowCreated":
		delta = 1
	case "FollowCanceled":
		delta = -1
	default:
		return nil // 未知事件类型：静默跳过
	}

	dedupeKey := fmt.Sprintf("dedup:rel:%s:%d:%d:%s", evt.EventType, evt.FromUserID, evt.ToUserID, relationIDValue(evt.RelationID))
	if p.counter == nil {
		// 无计数依赖时仅落标（保持与历史一致的重复投递观测语义）。
		_, err := p.redis.SetNX(ctx, dedupeKey, "1", dedupeTTL).Result()
		return err
	}

	// 「落标 + 双向计数」在 counter 侧以单段 Lua 原子完成；
	// 返回 false 表示重复投递（首次执行时计数已完成），无需处理。
	if _, err := p.counter.ApplyFollowDeltaOnce(ctx, dedupeKey, dedupeTTL, evt.FromUserID, evt.ToUserID, delta); err != nil {
		return fmt.Errorf("relation event mark+count: %w", err)
	}
	return nil
}

// dedupeTTL 是去重标记的生存期，覆盖 Kafka 的重投窗口。
const dedupeTTL = 10 * time.Minute

// relationIDValue 将可选的关系 ID 指针转换为字符串，用于构建去重键。
func relationIDValue(id *uint64) string {
	if id == nil {
		return "0"
	}
	return strconv.FormatUint(*id, 10)
}
