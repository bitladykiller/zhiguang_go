package search

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/testutil"
)

func TestProcessBatchKeepsJobsWithFailedMirrorWrites(t *testing.T) {
	conn, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	db := testutil.GormDB(t, conn)
	mock.ExpectBegin()
	mock.ExpectQuery("FOR UPDATE SKIP LOCKED").WillReturnRows(
		sqlmock.NewRows([]string{"post_id", "version"}).AddRow(7, 10).AddRow(8, 12))
	mock.ExpectExec("SET next_attempt_at = UTC_TIMESTAMP").WithArgs(7, 8).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()
	mock.ExpectQuery("WHERE know_posts.id IN").WithArgs(7, 8).WillReturnRows(
		sqlmock.NewRows([]string{"id", "status", "visible"}).AddRow(7, "published", "public").AddRow(8, "published", "private"))
	mock.ExpectBegin()
	mock.ExpectQuery("FROM know_post_search_rebuild_progress").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	mock.ExpectQuery("FROM know_post_search_rebuild").WillReturnRows(
		sqlmock.NewRows([]string{"target_index"}).AddRow("replacement"))
	mock.ExpectExec("SET next_attempt_at = NULL").WithArgs(7, 10).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	var paths []string
	client := newMockClient(func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		for _, expected := range []string{`"_id":"7"`, `"version":10`, `"version_type":"external"`, `"visible":"private"`} {
			if !strings.Contains(string(body), expected) {
				t.Errorf("bulk payload missing %s", expected)
			}
		}
		switch req.URL.Path {
		case "/replacement/_bulk":
			return mockESResponse(200, `{"errors":true,"items":[{"index":{"_id":"7","status":409,"error":{"type":"version_conflict_engine_exception"}}},{"index":{"_id":"8","status":429,"error":{"type":"es_rejected_execution_exception"}}}]}`), nil
		case "/posts-live/_bulk":
			if req.URL.Query().Get("require_alias") != "true" {
				t.Error("live bulk write must require an alias")
			}
			return mockESResponse(200, `{"errors":false,"items":[{"index":{"_id":"7","status":201}},{"index":{"_id":"8","status":200}}]}`), nil
		default:
			return nil, fmt.Errorf("unexpected ES request %s", req.URL.Path)
		}
	})
	logger := zap.NewNop()
	svc := &SearchService{client: client, indexName: "posts", logger: logger}
	worker := NewIndexWorker(db, NewKnowPostProjector(db, svc, nil, logger), logger)
	if n, err := worker.processBatch(t.Context()); n != 2 || err != nil {
		t.Fatalf("processBatch = (%d, %v), want (2, nil)", n, err)
	}
	if got := strings.Join(paths, ","); got != "/replacement/_bulk,/posts-live/_bulk" {
		t.Errorf("bulk order = %s", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
