package counter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"

	"github.com/segmentio/kafka-go"
	"github.com/zhiguang/app/internal/outbox"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type engagementRelation struct {
	EngagementTarget
	UserID  uint64
	LikedAt int64
}

type engagementCount struct {
	EngagementTarget
	Total   int64
	Version int64
}

type engagementReceipt struct {
	ReceiptKey string
}

type engagementRelationKey struct {
	EngagementTarget
	userID uint64
}

type engagementOffsetGap struct {
	partition int
	expected  int64
	actual    int64
}

func (e *engagementOffsetGap) Error() string {
	return fmt.Sprintf("engagement partition %d expected offset %d, received %d", e.partition, e.expected, e.actual)
}

func (c engagementCommand) receiptKey() string {
	key := fmt.Sprintf("%s:%s:%s:%d:%s", c.EntityType, c.EntityID, c.Metric, c.UserID, c.OperationID)
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func (s *CounterService) applyEngagementBatch(ctx context.Context, partition int, messages []kafka.Message) ([]engagementCount, error) {
	var counts []engagementCount
	err := s.engagementDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO engagement_offsets (partition_id, next_offset) VALUES (?, 0) ON DUPLICATE KEY UPDATE partition_id = partition_id", partition).Error; err != nil {
			return err
		}
		var next int64
		row := tx.Raw("SELECT next_offset FROM engagement_offsets WHERE partition_id = ? FOR UPDATE", partition).Row()
		if err := row.Scan(&next); err != nil {
			return err
		}
		commands := make([]engagementCommand, 0, len(messages))
		initialOffset := next
		for _, msg := range messages {
			if msg.Offset < next {
				continue
			}
			if msg.Offset != next {
				return &engagementOffsetGap{partition, next, msg.Offset}
			}
			command, err := decodeEngagement(msg)
			if err != nil {
				if recordErr := outbox.NewDeadLetterRepository(tx).Record(ctx, EngagementGroup, msg, err); recordErr != nil {
					return recordErr
				}
			} else {
				commands = append(commands, command)
			}
			next++
		}
		if next == initialOffset {
			return nil
		}
		if len(commands) > 0 {
			var err error
			counts, err = persistEngagementCommands(tx, commands)
			if err != nil {
				return err
			}
		}
		return tx.Exec("UPDATE engagement_offsets SET next_offset = ? WHERE partition_id = ?", next, partition).Error
	})
	return counts, err
}

func persistEngagementCommands(tx *gorm.DB, commands []engagementCommand) ([]engagementCount, error) {
	receiptKeys := make([]string, len(commands))
	for i, command := range commands {
		receiptKeys[i] = command.receiptKey()
	}
	var existing []string
	if err := tx.Table("engagement_receipts").Where("receipt_key IN ?", receiptKeys).Pluck("receipt_key", &existing).Error; err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(existing))
	for _, key := range existing {
		seen[key] = true
	}
	receipts := make([]engagementReceipt, 0, len(commands))
	valid := make([]engagementCommand, 0, len(commands))
	keys := make([][]any, 0, len(commands))
	for i, command := range commands {
		key := receiptKeys[i]
		if seen[key] {
			continue
		}
		seen[key] = true
		receipts = append(receipts, engagementReceipt{key})
		valid = append(valid, command)
		keys = append(keys, []any{command.EntityType, command.EntityID, command.Metric, command.UserID})
	}
	if len(valid) == 0 {
		return nil, nil
	}

	var before []engagementRelation
	if err := tx.Table("engagement_relations").Where("(entity_type, entity_id, metric, user_id) IN ?", keys).Find(&before).Error; err != nil {
		return nil, err
	}
	upserts, deletes, deltas := foldEngagementCommands(before, valid)
	if len(upserts) > 0 {
		if err := tx.Table("engagement_relations").Clauses(clause.OnConflict{DoUpdates: clause.AssignmentColumns([]string{"liked_at"})}).Create(&upserts).Error; err != nil {
			return nil, err
		}
	}
	if len(deletes) > 0 {
		if err := tx.Exec("DELETE FROM engagement_relations WHERE (entity_type, entity_id, metric, user_id) IN ?", deletes).Error; err != nil {
			return nil, err
		}
	}
	if err := tx.Table("engagement_receipts").Create(&receipts).Error; err != nil {
		return nil, err
	}
	return persistEngagementTotals(tx, deltas)
}

func foldEngagementCommands(before []engagementRelation, commands []engagementCommand) ([]engagementRelation, [][]any, map[EngagementTarget]int64) {
	initial := make(map[engagementRelationKey]int64, len(before))
	current := make(map[engagementRelationKey]int64, len(commands))
	for _, row := range before {
		key := engagementRelationKey{row.EngagementTarget, row.UserID}
		initial[key] = row.LikedAt
		current[key] = row.LikedAt
	}
	for _, cmd := range commands {
		key := engagementRelationKey{cmd.EngagementTarget, cmd.UserID}
		_, exists := current[key]
		switch {
		case !cmd.Active:
			current[key] = -1
		case !exists || current[key] < 0:
			current[key] = cmd.Timestamp
		}
	}
	var upserts []engagementRelation
	var deletes [][]any
	deltas := make(map[EngagementTarget]int64)
	for key, at := range current {
		previous, wasActive := initial[key]
		switch {
		case at < 0 && wasActive:
			deltas[key.EngagementTarget]--
			deletes = append(deletes, []any{key.EntityType, key.EntityID, key.Metric, key.userID})
		case at >= 0 && (!wasActive || at != previous):
			if !wasActive {
				deltas[key.EngagementTarget]++
			}
			upserts = append(upserts, engagementRelation{key.EngagementTarget, key.userID, at})
		}
	}
	return upserts, deletes, deltas
}

func persistEngagementTotals(tx *gorm.DB, deltas map[EngagementTarget]int64) ([]engagementCount, error) {
	targets := make([]EngagementTarget, 0, len(deltas))
	for target, delta := range deltas {
		if delta != 0 {
			targets = append(targets, target)
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		a, b := targets[i], targets[j]
		if a.EntityType != b.EntityType {
			return a.EntityType < b.EntityType
		}
		if a.EntityID != b.EntityID {
			return a.EntityID < b.EntityID
		}
		return a.Metric < b.Metric
	})
	if len(targets) == 0 {
		return nil, nil
	}
	rows := make([]engagementCount, len(targets))
	keys := make([][]any, len(targets))
	for i, target := range targets {
		rows[i] = engagementCount{target, deltas[target], 1}
		keys[i] = []any{target.EntityType, target.EntityID, target.Metric}
	}
	update := clause.OnConflict{DoUpdates: clause.Assignments(map[string]any{
		"total":   gorm.Expr("total + VALUES(total)"),
		"version": gorm.Expr("version + 1"),
	})}
	if err := tx.Table("engagement_counts").Clauses(update).Create(&rows).Error; err != nil {
		return nil, err
	}
	var totals []engagementCount
	err := tx.Table("engagement_counts").Where("(entity_type, entity_id, metric) IN ?", keys).Find(&totals).Error
	return totals, err
}

func (c engagementCount) cacheKey() string {
	return "engagement:db:v1:" + strconv.Quote(c.EntityType) + ":" + strconv.Quote(c.EntityID) + ":" + c.Metric
}
