package outbox

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
)

func TestDeadLetterPayload_AlwaysProducesJSONAndPreservesBytes(t *testing.T) {
	raw := []byte(`{not valid json`)

	stored := deadLetterPayload(raw)

	var envelope struct {
		Encoding string `json:"encoding"`
		Data     string `json:"data"`
	}
	if err := json.Unmarshal([]byte(stored), &envelope); err != nil {
		t.Fatalf("stored payload must be valid JSON: %v", err)
	}
	if envelope.Encoding != "base64" {
		t.Errorf("encoding = %q, want base64", envelope.Encoding)
	}
	decoded, err := base64.StdEncoding.DecodeString(envelope.Data)
	if err != nil {
		t.Fatalf("decode stored payload: %v", err)
	}
	if string(decoded) != string(raw) {
		t.Errorf("decoded payload = %q, want %q", decoded, raw)
	}
}

func TestDeadLetterRepositoryCreate_StoresJSONEnvelope(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	raw := []byte(`{malformed`)
	stored := deadLetterPayload(raw)
	mock.ExpectExec(regexp.QuoteMeta(`
INSERT INTO counter_failed_messages
    (stage, topic, message_key, entity_type, entity_id, metric, delta, payload, error_message, retry_count, status)
VALUES ('outbox', ?, ?, '', '', '', 0, ?, ?, 0, 'pending')`)).
		WithArgs(CanalOutboxTopic, "event-key", stored, "parse failed").
		WillReturnResult(sqlmock.NewResult(1, 1))

	repo := NewDeadLetterRepository(sqlx.NewDb(db, "sqlmock"))
	if err := repo.Create(context.Background(), CanalOutboxTopic, "event-key", raw, errors.New("parse failed")); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestDeadLetterRepositoryCreate_ReturnsDatabaseError(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	mock.ExpectExec(`INSERT INTO counter_failed_messages`).
		WillReturnError(errors.New("database unavailable"))
	repo := NewDeadLetterRepository(sqlx.NewDb(db, "sqlmock"))

	err = repo.Create(context.Background(), CanalOutboxTopic, "event-key", []byte(`{bad`), nil)
	if err == nil || err.Error() != "record outbox dead letter: database unavailable" {
		t.Fatalf("Create() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
