package knowpost

import (
	"context"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// --- [缓存协调] ---

// Switch generations after commit so older in-flight readers cannot refill the new key.
var invalidateCacheScript = redis.NewScript(`
local current = tonumber(redis.call('GET', KEYS[1])) or 0
local next = math.max(tonumber(ARGV[1]), current) + 1
redis.call('SET', KEYS[1], next)
return next
`)

func (s *KnowPostService) invalidateCache(ctx context.Context, id uint64) {
	if _, err := invalidateCacheScript.Run(ctx, s.redis, []string{detailVersionKey(id)}, detailLayoutVer).Result(); err != nil {
		s.logger.Warn("failed to invalidate post cache", zap.Uint64("id", id), zap.Error(err))
	}
}

// invalidateFeedCaches 在知文发生变更后失效对应的 Feed 缓存。
func (s *KnowPostService) invalidateFeedCaches(ctx context.Context, id, creatorID uint64) {
	if s.feedCache == nil {
		return
	}
	s.feedCache.InvalidateAfterPostMutation(ctx, id, creatorID)
}
