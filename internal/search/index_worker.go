package search

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"
)

const (
	searchPollInterval = time.Second
	searchBatchSize    = 32
	searchTimeout      = 4 * time.Second
)

type searchJob struct {
	PostID  uint64
	Version int64
}

type IndexWorker struct {
	db        *gorm.DB
	projector *KnowPostProjector
	logger    *zap.Logger
	wake      chan struct{}
}

func NewIndexWorker(db *gorm.DB, projector *KnowPostProjector, logger *zap.Logger) *IndexWorker {
	return &IndexWorker{db: db, projector: projector, logger: logger, wake: make(chan struct{}, 1)}
}

func (w *IndexWorker) String() string { return "knowpost-search-indexer" }

func (w *IndexWorker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *IndexWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(searchPollInterval)
	defer ticker.Stop()
	ready := false
	for ctx.Err() == nil {
		if !ready {
			attempt, cancel := context.WithTimeout(ctx, searchTimeout)
			err := w.projector.searchSvc.EnsureIndex(attempt)
			cancel()
			ready = err == nil
			if !ready && ctx.Err() == nil {
				w.logger.Warn("prepare knowpost search index", zap.Error(err))
			}
		}
		if ready {
			if err := w.drain(ctx); err != nil && ctx.Err() == nil {
				w.logger.Warn("process knowpost search jobs", zap.Error(err))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
	}
}

func (w *IndexWorker) drain(ctx context.Context) error {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, searchTimeout)
		size, err := w.processBatch(attempt)
		cancel()
		if err != nil {
			return err
		}
		if size < searchBatchSize {
			return nil
		}
	}
	return ctx.Err()
}

func (w *IndexWorker) processBatch(ctx context.Context) (int, error) {
	var jobs []searchJob
	db := w.db.WithContext(ctx)
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`
SELECT post_id, version FROM know_post_search_jobs
WHERE next_attempt_at <= UTC_TIMESTAMP(6)
ORDER BY next_attempt_at, post_id LIMIT ? FOR UPDATE SKIP LOCKED`, searchBatchSize).Scan(&jobs).Error; err != nil {
			return err
		}
		if len(jobs) == 0 {
			return nil
		}
		return tx.Exec(`UPDATE know_post_search_jobs
SET next_attempt_at = UTC_TIMESTAMP(6) + INTERVAL 10 SECOND
WHERE post_id IN ?`, searchJobIDs(jobs)).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil || len(jobs) == 0 {
		return len(jobs), err
	}
	docs, err := w.projector.documents(ctx, jobs)
	if err != nil {
		return len(jobs), err
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		var gate int
		if lockErr := tx.Raw("SELECT id FROM know_post_search_rebuild_progress WHERE id = 1 FOR SHARE").Row().Scan(&gate); lockErr != nil {
			return lockErr
		}
		return w.writeBatch(ctx, tx, docs, jobs)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return len(jobs), err
}

func (w *IndexWorker) writeBatch(ctx context.Context, db *gorm.DB, docs []*SearchIndexDoc, jobs []searchJob) error {
	var target string
	if err := db.Raw("SELECT COALESCE(MAX(target_index), '') FROM know_post_search_rebuild").Row().Scan(&target); err != nil {
		return err
	}
	svc := w.projector.searchSvc
	var mirror []error
	var mirrorErr error
	if target != "" {
		mirror, mirrorErr = svc.bulkIndex(ctx, target, docs, jobs)
	}
	statuses, err := svc.bulkIndex(ctx, svc.liveAlias(), docs, jobs)
	if err != nil {
		return err
	}
	if mirrorErr != nil {
		return fmt.Errorf("mirror search rebuild: %w", mirrorErr)
	}
	for i, status := range mirror {
		if status != nil {
			statuses[i] = status
		}
	}
	done := make([][]any, 0, len(jobs))
	for i, status := range statuses {
		if status != nil {
			w.logger.Warn("retry knowpost search job", zap.Uint64("post_id", jobs[i].PostID), zap.Error(status))
			continue
		}
		done = append(done, []any{jobs[i].PostID, jobs[i].Version})
	}
	if len(done) == 0 {
		return fmt.Errorf("all %d search jobs failed", len(jobs))
	}
	return db.Exec(`
UPDATE know_post_search_jobs SET next_attempt_at = NULL
WHERE (post_id, version) IN ?`, done).Error
}

func searchJobIDs(jobs []searchJob) []uint64 {
	ids := make([]uint64, len(jobs))
	for i, job := range jobs {
		ids[i] = job.PostID
	}
	return ids
}
