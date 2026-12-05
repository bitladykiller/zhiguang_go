package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"
)

type OutboxEvent struct {
	ID            uint64
	AggregateType string
	AggregateID   *uint64
	EventType     string
	Payload       json.RawMessage
}

func RunInTx(
	ctx context.Context,
	db *gorm.DB,
	mutations func(tx *gorm.DB) error,
	events []OutboxEvent,
) (err error) {
	tx := db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return tx.Error
	}

	defer func() {
		if r := recover(); r != nil {
			rbErr := tx.Rollback().Error
			if rbErr != nil {
				err = fmt.Errorf("outbox: panic: %v (rollback: %v, mutations original: %w)", r, rbErr, err)
			} else {
				err = fmt.Errorf("outbox: panic in mutations: %v (mutations original: %w)", r, err)
			}
		}
	}()

	if err = mutations(tx); err != nil {
		if rbErr := tx.Rollback().Error; rbErr != nil {
			return fmt.Errorf("outbox: rollback after mutations error: %w (original: %v)", rbErr, err)
		}
		return err
	}

	for _, evt := range events {
		if execErr := InsertEvent(ctx, tx, evt); execErr != nil {
			if rbErr := tx.Rollback().Error; rbErr != nil {
				return fmt.Errorf("outbox: rollback after exec error: %w (original: %v)", rbErr, execErr)
			}
			return execErr
		}
	}

	return tx.Commit().Error
}

func InsertEvent(ctx context.Context, tx *gorm.DB, evt OutboxEvent) error {
	payload, err := json.Marshal(evt.Payload)
	if err != nil {
		return fmt.Errorf("outbox: marshal event %s: %w", evt.EventType, err)
	}
	return tx.WithContext(ctx).Exec("INSERT INTO outbox (id, aggregate_type, aggregate_id, type, payload) VALUES (?, ?, ?, ?, ?)",
		evt.ID, evt.AggregateType, evt.AggregateID, evt.EventType, string(payload),
	).Error
}
