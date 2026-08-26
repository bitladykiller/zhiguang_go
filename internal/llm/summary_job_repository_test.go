package llm

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
)

func TestSummaryJobRepositoryEnqueue_UsesOutboxEventIDAsUniqueKey(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create sqlmock: %v", err)
	}
	defer db.Close()

	repo := NewSummaryJobRepository(sqlx.NewDb(db, "sqlmock"))
	statement := regexp.MustCompile(`INSERT INTO llm_summary_jobs \(source_event_id, post_id\)\s+VALUES \(\?, \?\)\s+ON DUPLICATE KEY UPDATE source_event_id = source_event_id`)

	// 同一个 outbox ID 被 Kafka 重投时，第二次仍是同一条唯一键写入，
	// 由 ON DUPLICATE KEY 的无状态更新吸收，而不会新建任务。
	mock.ExpectExec(statement.String()).WithArgs(uint64(1001), uint64(88)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(statement.String()).WithArgs(uint64(1001), uint64(88)).
		WillReturnResult(sqlmock.NewResult(0, 0))

	if err := repo.Enqueue(context.Background(), 1001, 88); err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	if err := repo.Enqueue(context.Background(), 1001, 88); err != nil {
		t.Fatalf("redelivered enqueue: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestSummaryJobRepositoryEnqueue_ReturnsDatabaseError(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create sqlmock: %v", err)
	}
	defer db.Close()

	repo := NewSummaryJobRepository(sqlx.NewDb(db, "sqlmock"))
	mock.ExpectExec(`INSERT INTO llm_summary_jobs`).WithArgs(uint64(1), uint64(2)).
		WillReturnError(errors.New("database unavailable"))

	if err := repo.Enqueue(context.Background(), 1, 2); err == nil {
		t.Fatal("expected database error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sql expectations: %v", err)
	}
}

func TestSummaryJobRepositoryEnqueue_RejectsInvalidIDs(t *testing.T) {
	repo := &SummaryJobRepository{}
	if err := repo.Enqueue(context.Background(), 0, 2); err == nil {
		t.Fatal("expected source event ID validation error")
	}
	if err := repo.Enqueue(context.Background(), 1, 0); err == nil {
		t.Fatal("expected post ID validation error")
	}
}

func TestNewSummaryJobRepositoryNilDB(t *testing.T) {
	if got := NewSummaryJobRepository(nil); got != nil {
		t.Fatal("expected nil repository for nil DB")
	}
}
