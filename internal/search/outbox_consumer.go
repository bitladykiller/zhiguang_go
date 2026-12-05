package search

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/outbox"
)

type SearchRowHandler struct {
	Wake func()
}

func (h *SearchRowHandler) HandleRow(_ context.Context, row outbox.Row) error {
	postID, err := searchPostID(row)
	if err == nil && postID != 0 {
		h.Wake()
	}
	return err
}

func ReplayRowHandler(db *gorm.DB) outbox.RowHandler {
	return outbox.RowHandlerFunc(func(ctx context.Context, row outbox.Row) error {
		postID, err := searchPostID(row)
		if err != nil || postID == 0 {
			return err
		}
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return outbox.EnqueueKnowPostSearch(ctx, tx, postID)
		})
	})
}

func searchPostID(row outbox.Row) (uint64, error) {
	if len(row.Payload) == 0 {
		return 0, nil
	}
	var payload struct {
		Entity string `json:"entity"`
		ID     uint64 `json:"id"`
	}
	if err := json.Unmarshal(row.Payload, &payload); err != nil {
		return 0, fmt.Errorf("decode search outbox payload: %w", err)
	}
	if payload.Entity != "knowpost" {
		return 0, nil
	}
	return payload.ID, nil
}
