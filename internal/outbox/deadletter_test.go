package outbox

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/zhiguang/app/pkg/testutil"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/segmentio/kafka-go"
)

func TestDeadLetterRepositoryRecord_PreservesBytesAndSource(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	raw := []byte(`{malformed`)
	mock.ExpectExec(regexp.QuoteMeta(`
INSERT INTO outbox_dead_letters
  (consumer_group, topic, partition_id, message_offset, message_key, payload, error_message)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE message_offset = outbox_dead_letters.message_offset`)).
		WithArgs("group", CanalOutboxTopic, 2, 17, []byte("event-key"), raw, "parse failed").
		WillReturnResult(sqlmock.NewResult(1, 1))

	repo := NewDeadLetterRepository(testutil.GormDB(t, db))
	msg := kafka.Message{Topic: CanalOutboxTopic, Partition: 2, Offset: 17, Key: []byte("event-key"), Value: raw}
	if err := repo.Record(context.Background(), "group", msg, errors.New("parse failed")); err != nil {
		t.Fatalf("Record() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestDeadLetterRepositoryRecord_ReturnsDatabaseError(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	mock.ExpectExec(`INSERT INTO outbox_dead_letters`).
		WillReturnError(errors.New("database unavailable"))
	repo := NewDeadLetterRepository(testutil.GormDB(t, db))

	err = repo.Record(context.Background(), "group", kafka.Message{Topic: CanalOutboxTopic}, nil)
	if err == nil || err.Error() != "record outbox dead letter: database unavailable" {
		t.Fatalf("Create() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
