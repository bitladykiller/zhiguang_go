package search

import (
	"context"
	"fmt"
	"strconv"

	"gorm.io/gorm"
)

// PublicPostLookup checks the current publication state on the MySQL writer.
type PublicPostLookup struct {
	db *gorm.DB
}

func NewPublicPostLookup(db *gorm.DB) *PublicPostLookup {
	return &PublicPostLookup{db: db}
}

type publicPost struct {
	ID    uint64
	Title *string
	Tags  *string
}

func (l *PublicPostLookup) find(ctx context.Context, ids []string) (map[string]publicPost, error) {
	keys := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if key, err := strconv.ParseUint(id, 10, 64); err == nil && key > 0 {
			keys = append(keys, key)
		}
	}
	public := make(map[string]publicPost, len(keys))
	if len(keys) == 0 {
		return public, nil
	}
	var rows []publicPost
	if err := l.db.WithContext(ctx).Table("know_posts").Select("id, title, tags").
		Where("id IN ? AND status = 'published' AND visible = 'public'", keys).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("verify search visibility: %w", err)
	}
	for _, row := range rows {
		public[strconv.FormatUint(row.ID, 10)] = row
	}
	return public, nil
}
