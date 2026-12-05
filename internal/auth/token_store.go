package auth

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// RefreshTokenStore 定义刷新令牌白名单管理接口。
//
// 白名单模式解决了 JWT 本身无法被吊销的问题：颁发时将 token ID 存入 Redis，
// 吊销时从 Redis 删除。校验刷新令牌时检查其 token ID 是否仍存在于 Redis 中。
// 这支持以下能力：
//   - 令牌轮换（Token Rotation）：每次刷新时吊销旧令牌、颁发新令牌
//   - 定向吊销：使某个特定的刷新令牌失效
type RefreshTokenStore interface {
	StoreToken(ctx context.Context, userID uint64, tokenID string, ttl time.Duration) error
	IsTokenValid(ctx context.Context, userID uint64, tokenID string) bool
	RevokeToken(ctx context.Context, userID uint64, tokenID string) error
}

// RedisRefreshTokenStore 使用 Redis 实现 RefreshTokenStore。
// 键格式：`rt:{userID}:{tokenID}` -> "1"
type RedisRefreshTokenStore struct {
	redis  *redis.Client
	logger *zap.Logger
}

// NewRedisRefreshTokenStore 创建一个基于 Redis 的刷新令牌存储。
func NewRedisRefreshTokenStore(redisClient *redis.Client, logger *zap.Logger) *RedisRefreshTokenStore {
	if logger == nil {
		logger = zap.L()
	}
	return &RedisRefreshTokenStore{redis: redisClient, logger: logger}
}

// StoreToken 将刷新令牌 ID 加入 Redis 白名单，使用 TTL 自动到期。
func (s *RedisRefreshTokenStore) StoreToken(ctx context.Context, userID uint64, tokenID string, ttl time.Duration) error {
	key := fmt.Sprintf("rt:%d:%s", userID, tokenID)
	return s.redis.Set(ctx, key, "1", ttl).Err()
}

// IsTokenValid 检查刷新令牌是否仍在白名单中。
// Redis 查询失败时返回 false。
func (s *RedisRefreshTokenStore) IsTokenValid(ctx context.Context, userID uint64, tokenID string) bool {
	key := fmt.Sprintf("rt:%d:%s", userID, tokenID)
	exists, err := s.redis.Exists(ctx, key).Result()
	if err != nil {
		s.logger.Warn("检查令牌存在性失败", zap.String("key", key), zap.Error(err))
	}
	return exists > 0
}

// RevokeToken 删除刷新令牌的白名单记录，记录已不存在时也成功。
func (s *RedisRefreshTokenStore) RevokeToken(ctx context.Context, userID uint64, tokenID string) error {
	key := fmt.Sprintf("rt:%d:%s", userID, tokenID)
	return s.redis.Del(ctx, key).Err()
}
