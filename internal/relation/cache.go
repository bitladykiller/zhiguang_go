package relation

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// invalidateCaches 在关注/取关操作后，使涉及的用户的 Redis ZSet缓存失效。
func (s *RelationService) invalidateCaches(ctx context.Context, fromUserID, toUserID uint64) {
	cacheCtx, cancel := context.WithTimeout(ctx, relationInvalidateLockWaitLimit(s.cfg))
	defer cancel()

	targets := []relationListCacheTarget{
		{listType: "following", userID: fromUserID},
		{listType: "followers", userID: toUserID},
	}
	locks, err := s.acquireListCacheLocks(cacheCtx, targets)
	if err != nil {
		return
	}
	defer func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].Release()
		}
	}()

	pipe := s.redis.Pipeline()
	pipe.Del(cacheCtx, s.zsetKey("following", fromUserID))
	pipe.Del(cacheCtx, s.zsetKey("followers", toUserID))
	pipe.Del(cacheCtx, fmt.Sprintf("follower:fallback:exhausted:%d", toUserID))
	if _, err := pipe.Exec(cacheCtx); err != nil {
		s.logger.Warn("failed to invalidate caches via pipeline", zap.Error(err))
	}
}

// fillZSet 从数据库读取关注/粉丝列表并回填到 Redis ZSet 中。
func (s *RelationService) fillZSet(ctx context.Context, listType string, userID uint64) (bool, error) {
	zsetKey := s.zsetKey(listType, userID)
	entries, err := s.readFromDB(ctx, listType, userID, relationListCacheWarmLimit(s.cfg), 0)
	if err != nil {
		return false, fmt.Errorf("fill zset: read from db: %w", err)
	}
	if len(entries) == 0 {
		return false, nil
	}

	members := make([]redis.Z, len(entries))
	for i, entry := range entries {
		members[i] = redis.Z{
			Score:  float64(entry.CreatedAt),
			Member: relationSnapshotMember(entry.UserID),
		}
	}

	pipe := s.redis.TxPipeline()
	pipe.ZAdd(ctx, zsetKey, members...)
	pipe.Expire(ctx, zsetKey, relationListCacheTTL(s.cfg))
	if _, err := pipe.Exec(ctx); err != nil {
		return false, fmt.Errorf("fill zset: pipeline exec: %w", err)
	}
	return true, nil
}

// ensureListCacheWarm 在分布式锁保护下回填用户的关注/粉丝 ZSet。
func (s *RelationService) ensureListCacheWarm(ctx context.Context, listType string, userID uint64) (bool, error) {
	zsetKey := s.zsetKey(listType, userID)
	exists, err := s.redis.Exists(ctx, zsetKey).Result()
	if err == nil && exists > 0 {
		return true, nil
	}

	lock, err := s.acquireListCacheLock(ctx, listType, userID)
	if err != nil {
		return false, fmt.Errorf("ensure list cache warm: %w", err)
	}
	if lock != nil {
		defer lock.Release()
	}

	exists, err = s.redis.Exists(ctx, zsetKey).Result()
	if err == nil && exists > 0 {
		return true, nil
	}
	return s.fillZSet(ctx, listType, userID)
}

// cacheEndReached 检查当前 offset 是否已超过暖缓存的可覆盖范围。
func (s *RelationService) cacheEndReached(ctx context.Context, zsetKey string, offset int) bool {
	size, err := s.redis.ZCard(ctx, zsetKey).Result()
	if err != nil {
		return false
	}
	if size < int64(relationListCacheWarmLimit(s.cfg)) {
		return int64(offset) >= size
	}
	return false
}

// shouldFallbackToFollowing 检查是否需要从 following 表降级查询粉丝。
func (s *RelationService) shouldFallbackToFollowing(ctx context.Context, userID uint64) bool {
	key := fmt.Sprintf("follower:fallback:exhausted:%d", userID)
	exists, err := s.redis.Exists(ctx, key).Result()
	if err != nil {
		return true
	}
	return exists == 0
}

// markFollowerFallbackExhausted 标记该用户的粉丝降级查询已耗尽。
func (s *RelationService) markFollowerFallbackExhausted(ctx context.Context, userID uint64) {
	key := fmt.Sprintf("follower:fallback:exhausted:%d", userID)
	if err := s.redis.Set(ctx, key, "1", relationFallbackExhaustedTTL(s.cfg)).Err(); err != nil {
		s.logger.Warn("failed to mark follower fallback exhausted", zap.String("key", key), zap.Error(err))
	}
}
