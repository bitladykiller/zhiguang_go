package outbox

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

// EnqueueKnowPostSearch coalesces pending changes while keeping the Elasticsearch version monotonic.
func EnqueueKnowPostSearch(ctx context.Context, db *gorm.DB, postID uint64) error {
	var gate int
	if err := db.WithContext(ctx).Raw(
		"SELECT id FROM know_post_search_rebuild_progress WHERE id = 1 FOR SHARE",
	).Row().Scan(&gate); err != nil {
		return fmt.Errorf("lock search rebuild gate: %w", err)
	}
	err := db.WithContext(ctx).Exec(`
INSERT INTO know_post_search_jobs (post_id, version, next_attempt_at)
VALUES (?, TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)), UTC_TIMESTAMP(6)) AS incoming
ON DUPLICATE KEY UPDATE
    version = GREATEST(know_post_search_jobs.version + 1, incoming.version),
    next_attempt_at = incoming.next_attempt_at`, postID).Error
	if err != nil {
		return fmt.Errorf("enqueue knowpost search projection: %w", err)
	}
	return nil
}
