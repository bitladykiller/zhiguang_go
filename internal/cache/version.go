package cache

import (
	"context"
	"errors"
	"time"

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
	n, _ := v.Lookup(ctx, redisKey)
	return n
}

func (v *Versions) Lookup(ctx context.Context, redisKey string) (int64, error) {
	if v.Redis != nil {
		probe, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		n, err := v.Redis.Get(probe, redisKey).Int64()
		if err == nil && n > 0 {
			return n, nil
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			return v.Default, err
		}
	}
	return v.Default, nil
}
