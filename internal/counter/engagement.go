package counter

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zhiguang/app/pkg/redislock"
)

const engagementMigratedKey = "engagement:migration:bitmap:v1"

var atomicToggleScript = redis.NewScript(`
local target = ARGV[2] == 'add' and 1 or 0
local current = redis.call('GETBIT', KEYS[1], ARGV[1])
if current == target then return 0 end
redis.call('ZCARD', KEYS[2])
redis.call('HINCRBY', KEYS[3], ARGV[5], target - current)
redis.call('SETBIT', KEYS[1], ARGV[1], target)
if target == 1 then
  redis.call('ZADD', KEYS[2], ARGV[4], ARGV[3])
else
  redis.call('ZREM', KEYS[2], ARGV[3])
end
return 1
`)

func engagementKey(entityType, entityID string) string {
	return "engagement:" + entityType + ":" + entityID
}

func (s *CounterService) toggleEngagement(ctx context.Context, entityType, entityID, metric, op, bmKey, indexKey string, offset, userID uint64, now int64) (bool, error) {
	keys := []string{bmKey, indexKey, engagementKey(entityType, entityID)}
	changed, err := atomicToggleScript.Run(ctx, s.redis, keys, offset, op, strconv.FormatUint(userID, 10), now, metric).Int()
	if err != nil {
		return false, fmt.Errorf("toggle engagement: %w", err)
	}
	return changed == 1, nil
}

// MigrateEngagement seeds the new counters from Redis bitmaps before serving traffic.
// Stop legacy writers before the first migration. Legacy hashes and indexes remain readable.
func (s *CounterService) MigrateEngagement(ctx context.Context) error {
	ready, err := s.redis.Exists(ctx, engagementMigratedKey).Result()
	if err != nil || ready != 0 {
		return err
	}
	lock, err := redislock.AcquireWithRetry(ctx, s.redis, engagementMigratedKey+":lock",
		redislock.Options{TTL: 30 * time.Second}, time.Second, s.logger)
	if err != nil {
		return err
	}
	defer lock.Release()
	ready, err = s.redis.Exists(ctx, engagementMigratedKey).Result()
	if err != nil || ready != 0 {
		return err
	}
	seen := make(map[string]struct{})
	totals := make(map[engagementField]int64)
	var cursor uint64
	for {
		keys, next, err := s.redis.Scan(ctx, cursor, "bm:*", 256).Result()
		if err != nil {
			return err
		}
		pipe := s.redis.Pipeline()
		pending := make([]bitmapCount, 0, len(keys))
		for _, key := range keys {
			field, ok := parseEngagementBitmapKey(key)
			if !ok {
				continue
			}
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			pending = append(pending, bitmapCount{field, pipe.BitCount(ctx, key, nil)})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return err
		}
		for _, item := range pending {
			totals[item.field] += item.command.Val()
		}
		if next == 0 {
			break
		}
		cursor = next
	}

	// Until the marker is published, no new writer can change the baseline.
	// HSETNX also protects a running instance from a concurrent, slower bootstrap.
	pipe := s.redis.Pipeline()
	for field, total := range totals {
		pipe.HSetNX(ctx, field.key, field.metric, total)
		if pipe.Len() == 256 {
			if _, err := pipe.Exec(ctx); err != nil {
				return err
			}
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	return s.redis.Set(ctx, engagementMigratedKey, "1", 0).Err()
}

type engagementField struct {
	key, metric string
}

type bitmapCount struct {
	field   engagementField
	command *redis.IntCmd
}

func parseEngagementBitmapKey(key string) (engagementField, bool) {
	body, metric, ok := strings.Cut(key, ":")
	if !ok || body != "bm" {
		return engagementField{}, false
	}
	metric, body, ok = strings.Cut(metric, ":")
	if !ok || (metric != "like" && metric != "fav") {
		return engagementField{}, false
	}
	chunkStart := strings.LastIndexByte(body, ':')
	if chunkStart < 0 {
		return engagementField{}, false
	}
	return engagementField{"engagement:" + body[:chunkStart], metric}, true
}
