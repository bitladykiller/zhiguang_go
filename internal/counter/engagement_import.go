package counter

import (
	"context"
	"fmt"
	"math/bits"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ImportEngagement runs before new writers start. Keep legacy writers stopped during cutover.
func (s *CounterService) ImportEngagement(ctx context.Context) error {
	var imported int64
	if err := s.engagementDB.WithContext(ctx).Table("engagement_migration").Where("id = 1").Count(&imported).Error; err != nil || imported != 0 {
		return err
	}
	// The single migration row coordinates concurrent Web startups. Uncommitted imports roll back.
	return s.engagementDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Exec("INSERT IGNORE INTO engagement_migration (id) VALUES (1)")
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		var cursor uint64
		for {
			keys, next, err := s.redis.Scan(ctx, cursor, "bm:*", 128).Result()
			if err != nil {
				return err
			}
			for _, key := range keys {
				if err := s.importEngagementShard(ctx, tx, key); err != nil {
					return err
				}
			}
			if next == 0 {
				break
			}
			cursor = next
		}
		return tx.Exec(`INSERT INTO engagement_counts (entity_type, entity_id, metric, total, version)
SELECT entity_type, entity_id, metric, COUNT(*), 1 FROM engagement_relations
GROUP BY entity_type, entity_id, metric`).Error
	})
}

func (s *CounterService) importEngagementShard(ctx context.Context, tx *gorm.DB, key string) error {
	parts := strings.Split(key, ":")
	if len(parts) < 2 || (parts[1] != "like" && parts[1] != "fav") {
		return nil
	}
	if len(parts) != 5 {
		return fmt.Errorf("invalid legacy engagement key %q", key)
	}
	target := EngagementTarget{parts[2], parts[3], parts[1]}
	chunk, err := strconv.ParseUint(parts[4], 10, 48)
	if err != nil || !target.valid() {
		return fmt.Errorf("invalid legacy engagement key %q", key)
	}
	raw, err := s.redis.Get(ctx, key).Bytes()
	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}
	if len(raw) > ChunkSize/8 {
		return fmt.Errorf("invalid legacy bitmap %q", key)
	}
	rows := make([]engagementRelation, 0, 512)
	for i, value := range raw {
		for value != 0 {
			bit := bits.LeadingZeros8(value)
			value &^= byte(0x80) >> bit
			uid := chunk*ChunkSize + uint64(i*8+bit)
			if uid == 0 {
				continue
			}
			rows = append(rows, engagementRelation{target, uid, 0})
			if len(rows) == cap(rows) {
				if err := s.importEngagementRows(ctx, tx, target, rows); err != nil {
					return err
				}
				rows = rows[:0]
			}
		}
	}
	return s.importEngagementRows(ctx, tx, target, rows)
}

func (s *CounterService) importEngagementRows(ctx context.Context, tx *gorm.DB, target EngagementTarget, rows []engagementRelation) error {
	if len(rows) == 0 {
		return nil
	}
	members := make([]string, len(rows))
	for i, row := range rows {
		members[i] = strconv.FormatUint(row.UserID, 10)
	}
	scores, err := s.redis.ZMScore(ctx, likersZSetKey(target.Metric, target.EntityType, target.EntityID), members...).Result()
	if err != nil {
		return err
	}
	for i, score := range scores {
		rows[i].LikedAt = int64(score)
	}
	return tx.Table("engagement_relations").Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error
}
