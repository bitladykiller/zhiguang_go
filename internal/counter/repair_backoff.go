package counter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
)

// ============================================================================
// 退避
// ============================================================================

func (s *CounterService) backoffKey(entityType, entityID string) string {
	return fmt.Sprintf("backoff:sds-rebuild:until:%s:%s", entityType, entityID)
}

func (s *CounterService) backoffExpKey(entityType, entityID string) string {
	return fmt.Sprintf("backoff:sds-rebuild:exp:%s:%s", entityType, entityID)
}

// inBackoff 判断重建是否仍在退避期，Redis 查询失败时允许继续尝试。
func (s *CounterService) inBackoff(ctx context.Context, entityType, entityID string) bool {
	until, err := s.redis.Get(ctx, s.backoffKey(entityType, entityID)).Int64()
	if err != nil {
		return false
	}
	return time.Now().UnixMilli() < until
}

// escalateBackoff 延长实体的重建退避时间，并清除原限流状态。
func (s *CounterService) escalateBackoff(ctx context.Context, entityType, entityID string) {
	expKey := s.backoffExpKey(entityType, entityID)
	attemptCount, err := s.redis.Get(ctx, expKey).Int()
	if err != nil && !errors.Is(err, redis.Nil) {
		s.logger.Warn("escalateBackoff: get attempt count failed", zap.Error(err))
	}
	if attemptCount > 62 {
		attemptCount = 62
	}

	ms := int64(s.backoffCfg.BaseMs) << attemptCount
	if ms > int64(s.backoffCfg.MaxMs) {
		ms = int64(s.backoffCfg.MaxMs)
	}
	until := time.Now().UnixMilli() + ms
	backoffKeyTTL := time.Duration(config.DefaultBackoffKeyTTLMinutes) * time.Minute

	pipe := s.redis.Pipeline()
	pipe.Set(ctx, s.backoffKey(entityType, entityID), until, backoffKeyTTL)
	pipe.Set(ctx, expKey, attemptCount+1, backoffKeyTTL)
	pipe.Del(ctx, s.rateLimiterKey(entityType, entityID))
	if _, err := pipe.Exec(ctx); err != nil {
		s.logger.Warn("escalateBackoff pipeline exec failed", zap.Error(err))
	}
}

// resetBackoff 在重建成功后清除退避和限流状态。
func (s *CounterService) resetBackoff(ctx context.Context, entityType, entityID string) {
	pipe := s.redis.Pipeline()
	pipe.Del(ctx, s.backoffKey(entityType, entityID))
	pipe.Del(ctx, s.backoffExpKey(entityType, entityID))
	pipe.Del(ctx, s.rateLimiterKey(entityType, entityID))
	if _, err := pipe.Exec(ctx); err != nil {
		s.logger.Warn("resetBackoff pipeline exec failed", zap.Error(err))
	}
}
