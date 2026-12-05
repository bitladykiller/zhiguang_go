package counter

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const cacheEngagement = `
local previous = redis.call('GET', KEYS[1])
local version = ARGV[1]
local oldVersion = previous and string.match(previous, '^(%d+):')
if not oldVersion or #version > #oldVersion or (#version == #oldVersion and version >= oldVersion) then
 redis.call('SET', KEYS[1], version .. ':' .. ARGV[2], 'PX', ARGV[3])
end
return 1
`

func (s *CounterService) cacheEngagementCounts(ctx context.Context, counts []engagementCount) {
	if len(counts) == 0 || s.redis == nil {
		return
	}
	cached, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	pipe := s.redis.Pipeline()
	for _, count := range counts {
		// EVAL is used because a pipeline cannot retry a missing script.
		pipe.Eval(cached, cacheEngagement, []string{count.cacheKey()}, count.Version, count.Total, 2000)
	}
	_, _ = pipe.Exec(cached)
}

func (s *CounterService) durableCounts(ctx context.Context, kind string, ids, metrics []string) (map[string]map[string]int32, error) {
	result := make(map[string]map[string]int32, len(ids))
	targets := make([]EngagementTarget, 0, len(ids)*2)
	for _, id := range ids {
		result[id] = s.emptyCounts(metrics)
		for _, metric := range metrics {
			if metric == "like" || metric == "fav" {
				targets = append(targets, EngagementTarget{kind, id, metric})
			}
		}
	}
	cached := make([]any, len(targets))
	if len(targets) > 0 && s.redis != nil {
		keys := make([]string, len(targets))
		for i, target := range targets {
			keys[i] = (engagementCount{EngagementTarget: target}).cacheKey()
		}
		probe, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		if vals, err := s.redis.MGet(probe, keys...).Result(); err == nil {
			cached = vals
		}
		cancel()
	}
	var missing [][]any
	for i, target := range targets {
		raw, _ := cached[i].(string)
		_, total, ok := strings.Cut(raw, ":")
		if n, err := strconv.ParseInt(total, 10, 64); ok && err == nil {
			result[target.EntityID][target.Metric] = int32(min(n, 2147483647))
		} else {
			missing = append(missing, []any{target.EntityType, target.EntityID, target.Metric})
		}
	}
	if len(missing) > 0 {
		var counts []engagementCount
		if err := s.engagementDB.WithContext(ctx).Table("engagement_counts").
			Where("(entity_type, entity_id, metric) IN ?", missing).Find(&counts).Error; err != nil {
			return nil, err
		}
		loaded := make(map[EngagementTarget]bool, len(counts))
		for _, row := range counts {
			result[row.EntityID][row.Metric] = int32(min(row.Total, 2147483647))
			loaded[row.EngagementTarget] = true
		}
		for _, key := range missing {
			target := EngagementTarget{key[0].(string), key[1].(string), key[2].(string)}
			if !loaded[target] {
				counts = append(counts, engagementCount{EngagementTarget: target})
			}
		}
		s.cacheEngagementCounts(ctx, counts)
	}
	for _, metric := range metrics {
		if !isUserMetric(metric) || s.redis == nil {
			continue
		}
		// User counters belong to the separate relation projection.
		pipe := s.redis.Pipeline()
		byID := make(map[string]*redis.StringCmd, len(ids))
		for _, id := range ids {
			byID[id] = pipe.HGet(ctx, SdsKey(kind, id), metric)
		}
		if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
			return nil, err
		}
		for id, cmd := range byID {
			if n, err := cmd.Int64(); err == nil {
				result[id][metric] = int32(n)
			}
		}
	}
	return result, nil
}

func (s *CounterService) durableStates(ctx context.Context, uid uint64, kind string, ids, metrics []string) (map[string]map[string]bool, error) {
	result := make(map[string]map[string]bool, len(ids))
	for _, id := range ids {
		result[id] = make(map[string]bool, len(metrics))
	}
	if len(ids) == 0 {
		return result, nil
	}
	var rows []engagementRelation
	err := s.engagementDB.WithContext(ctx).Table("engagement_relations").Select("entity_id, metric").
		Where("entity_type = ? AND entity_id IN ? AND metric IN ? AND user_id = ?", kind, ids, metrics, uid).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.EntityID][row.Metric] = true
	}
	return result, nil
}

func (s *CounterService) durableLikers(ctx context.Context, target EngagementTarget, cur likersCursor, limit int) (*LikersResponse, error) {
	query := s.engagementDB.WithContext(ctx).Table("engagement_relations").Select("user_id, liked_at").
		Where("entity_type = ? AND entity_id = ? AND metric = ?", target.EntityType, target.EntityID, target.Metric)
	order := "liked_at DESC, user_id DESC"
	if cur.byTime {
		query = query.Where("liked_at < ? OR (liked_at = ? AND user_id < ?)", cur.ts, cur.ts, cur.userID)
	} else if cur.userID > 0 {
		order = "user_id ASC"
		query = query.Where("user_id > ?", cur.userID)
	}
	items := make([]LikerItem, 0, limit+1)
	if err := query.Order(order).Limit(limit + 1).Find(&items).Error; err != nil {
		return nil, err
	}
	more := len(items) > limit
	if more {
		items = items[:limit]
	}
	response := &LikersResponse{Items: items, HasMore: more}
	if len(items) > 0 {
		last := items[len(items)-1]
		response.Cursor = encodeTimeCursor(last.LikedAt, last.UserID)
		if !cur.byTime && cur.userID > 0 {
			response.Cursor = encodeUIDCursor(last.UserID)
		}
	}
	return response, nil
}
