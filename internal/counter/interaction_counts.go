package counter

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

func interactionCountsKey(entityType, entityID string) string {
	return "interaction:counts:" + entityType + ":" + entityID
}

func (s *CounterService) readInteractionCounts(ctx context.Context, entityType, id string, metrics []string) (map[string]int32, error) {
	if len(metrics) == 0 {
		return map[string]int32{}, nil
	}
	result, err := s.readInteractionCountsBatch(ctx, entityType, []string{id}, metrics)
	return result[id], err
}

func (s *CounterService) mergeInteractionCounts(ctx context.Context, entityType, id string, metrics []string, legacy, authoritative []any) (map[string]int32, error) {
	counts := s.parseHashValues(metrics, legacy)
	key := interactionCountsKey(entityType, id)
	for i, metric := range metrics {
		if metric != "like" && metric != "fav" {
			continue
		}
		if v, ok := authoritative[i].(string); ok {
			n, err := parseInt32(v)
			if err != nil {
				return nil, err
			}
			counts[metric] = n
			continue
		}
		for attempt := range 4 {
			total, err := s.rebuildInteractionCount(ctx, entityType, id, key, metric)
			if errors.Is(err, redis.TxFailedErr) && ctx.Err() == nil && attempt < 3 {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("read %s count for %s: %w", metric, id, err)
			}
			counts[metric] = int32(total)
			break
		}
	}
	return counts, nil
}

// WATCH retries a rebuild if a toggle changes the bitmap during the scan.
func (s *CounterService) rebuildInteractionCount(ctx context.Context, entityType, id, key, metric string) (int, error) {
	var total int
	err := s.redis.Watch(ctx, func(tx *redis.Tx) error {
		var err error
		total, err = tx.HGet(ctx, key, metric).Int()
		if !errors.Is(err, redis.Nil) {
			return err
		}
		count, err := s.bitCountShards(ctx, metric, entityType, id)
		if err != nil {
			return err
		}
		total = int(count)
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.HSet(ctx, key, metric, total)
			return nil
		})
		return err
	}, key)
	return total, err
}

func (s *CounterService) readInteractionCountsBatch(ctx context.Context, entityType string, ids, metrics []string) (map[string]map[string]int32, error) {
	result := make(map[string]map[string]int32, len(ids))
	if len(metrics) == 0 {
		return result, nil
	}
	pipe := s.redis.Pipeline()
	legacy := make([]*redis.SliceCmd, len(ids))
	authoritative := make([]*redis.SliceCmd, len(ids))
	for i, id := range ids {
		legacy[i] = pipe.HMGet(ctx, SdsKey(entityType, id), metrics...)
		authoritative[i] = pipe.HMGet(ctx, interactionCountsKey(entityType, id), metrics...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	results := make([]map[string]int32, len(ids))
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for i, id := range ids {
		group.Go(func() error {
			var err error
			results[i], err = s.mergeInteractionCounts(ctx, entityType, id, metrics, legacy[i].Val(), authoritative[i].Val())
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	for i, id := range ids {
		result[id] = results[i]
	}
	return result, nil
}
