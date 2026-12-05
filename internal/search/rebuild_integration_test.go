package search

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/outbox"
)

func TestSearchRebuildResume(t *testing.T) {
	dsn, endpoint := os.Getenv("ZG_SEARCH_TEST_DSN"), os.Getenv("ZG_SEARCH_TEST_ES")
	if dsn == "" || endpoint == "" {
		t.Skip("requires an empty migrated MySQL database and Elasticsearch")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	searchTestOK(t, err)
	pool, err := db.DB()
	searchTestOK(t, err)
	defer pool.Close()
	db = db.WithContext(ctx)
	var clean bool
	searchTestOK(t, db.Raw(`SELECT
		NOT EXISTS (SELECT 1 FROM know_posts)
		AND NOT EXISTS (SELECT 1 FROM know_post_search_jobs)
		AND NOT EXISTS (SELECT 1 FROM know_post_search_rebuild)`).Row().Scan(&clean))
	if !clean {
		t.Fatal("use an empty, isolated search test database")
	}

	logger := zap.NewNop()
	name := "test-search-rebuild-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	svc, err := NewSearchService(ESConfig{URIs: []string{endpoint}, IndexName: name}, nil, logger)
	searchTestOK(t, err)
	projector := NewKnowPostProjector(db, svc, nil, logger)
	var state rebuildProgress
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		searchTestOK(t, db.WithContext(cleanup).Exec("DELETE FROM know_post_search_rebuild WHERE id = 1 AND target_index = ?", state.target).Error)
		for _, stmt := range []string{
			"UPDATE know_post_search_rebuild_progress SET previous_index = '', cursor_id = 0, indexed_count = 0 WHERE id = 1",
			"DELETE FROM know_post_search_jobs WHERE post_id = 101",
			"DELETE FROM know_posts WHERE id = 101",
			"DELETE FROM users WHERE id = 101",
		} {
			searchTestOK(t, db.WithContext(cleanup).Exec(stmt).Error)
		}
		for _, index := range []string{name, state.target} {
			if index == "" {
				continue
			}
			res, deleteErr := svc.client.Indices.Delete([]string{index}, svc.client.Indices.Delete.WithContext(cleanup))
			searchTestOK(t, deleteErr)
			defer svc.closeESBody(res)
			if res.IsError() && res.StatusCode != http.StatusNotFound {
				searchTestOK(t, svc.readESError(res, "delete test index"))
			}
		}
	}()

	searchTestOK(t, db.Exec("INSERT INTO users (id, nickname) VALUES (101, 'rebuild test')").Error)
	searchTestOK(t, db.Exec(`INSERT INTO know_posts (id, title, creator_id, status, visible, publish_time)
		VALUES (101, 'old title', 101, 'published', 'public', UTC_TIMESTAMP())`).Error)
	searchTestOK(t, projector.startRebuild(ctx, db, &state))
	searchTestOK(t, projector.backfillSearch(ctx, db, &state))
	if state.cursor != 101 || state.total != 1 {
		t.Fatalf("backfill progress = %+v", state)
	}
	searchTestOK(t, db.Transaction(func(tx *gorm.DB) error {
		if updateErr := tx.Exec("UPDATE know_posts SET title = 'new title' WHERE id = 101").Error; updateErr != nil {
			return updateErr
		}
		return outbox.EnqueueKnowPostSearch(ctx, tx, 101)
	}))

	if switchErr := projector.switchRebuiltIndex(ctx, db, state); !errors.Is(switchErr, errSearchJobsPending) {
		t.Fatalf("switch with pending changes: %v", switchErr)
	}
	live, _, err := svc.aliasTarget(ctx)
	searchTestOK(t, err)
	if live != state.previous {
		t.Fatalf("alias moved while jobs were pending: %s", live)
	}
	worker := NewIndexWorker(db, projector, logger)
	n, err := worker.processBatch(ctx)
	searchTestOK(t, err)
	if n != 1 {
		t.Fatalf("processed %d jobs, want 1", n)
	}
	count, err := NewKnowPostProjector(db, svc, nil, logger).RebuildSearchIndex(ctx)
	searchTestOK(t, err)
	if count != 1 {
		t.Fatalf("resumed backfill count = %d, want 1", count)
	}
	live, _, err = svc.aliasTarget(ctx)
	searchTestOK(t, err)
	if live != state.target {
		t.Fatalf("alias points to %s, want %s", live, state.target)
	}
	results, err := svc.Search(ctx, "new title", 10, "", "", nil)
	searchTestOK(t, err)
	if len(results.Items) != 1 || strValue(results.Items[0].Title) != "new title" {
		t.Fatalf("search after cutover: %+v", results)
	}

	// Recreate the durable state left if ES acknowledged the switch before MySQL committed.
	searchTestOK(t, db.Exec("INSERT INTO know_post_search_rebuild (id, target_index) VALUES (1, ?)", state.target).Error)
	searchTestOK(t, db.Exec(`UPDATE know_post_search_rebuild_progress
		SET previous_index = ?, cursor_id = ?, indexed_count = ? WHERE id = 1`, state.previous, state.cursor, state.total).Error)
	_, err = projector.RebuildSearchIndex(ctx)
	searchTestOK(t, err)
	var pending int
	searchTestOK(t, db.Raw("SELECT COUNT(*) FROM know_post_search_rebuild").Row().Scan(&pending))
	if pending != 0 {
		t.Fatal("rebuild state remained after recovering an acknowledged alias switch")
	}
}

func searchTestOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
