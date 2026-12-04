package cache

import (
	"context"
	"github.com/redis/go-redis/v9"
)

// Versions reads the shared cache generation directly from Redis.
type Versions struct {
	Redis   *redis.Client
	Default int64
}

func (v *Versions) Get(ctx context.Context, redisKey string) int64 {
	if v == nil {
		return 0
	}
	if v.Redis != nil {
		if n, err := v.Redis.Get(ctx, redisKey).Int64(); err == nil && n > 0 {
			return n
		}
	}
	return v.Default
}
