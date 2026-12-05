package outbox

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// --- mocks ---

type mockHandler struct {
	err error
}

func (h *mockHandler) HandleRow(_ context.Context, row Row) error {
	return h.err
}

type mockRecorder struct {
	created bool
	topic   string
	key     string
	cause   error
}

type recorderFunc func(context.Context, string, kafka.Message, error) error

func (f recorderFunc) Record(ctx context.Context, group string, msg kafka.Message, err error) error {
	return f(ctx, group, msg, err)
}

type testMessageReader struct {
	fetch  func(context.Context) (kafka.Message, error)
	commit func(context.Context, ...kafka.Message) error
}

func (r testMessageReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return r.fetch(ctx)
}

func (r testMessageReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return r.commit(ctx, msgs...)
}

func (r testMessageReader) Close() error { return nil }

func TestStartOpensReaderAgainAfterEOF(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	opened := 0
	c.openReader = func() messageReader {
		opened++
		return testMessageReader{fetch: func(context.Context) (kafka.Message, error) {
			return kafka.Message{}, io.EOF
		}}
	}
	c.Start(t.Context())
	c.Start(t.Context())
	if opened != 2 {
		t.Fatalf("opened %d readers, want 2", opened)
	}
}

func TestStart_RetriesDeadLetterAndCommitBeforeFetchingAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	msg := kafka.Message{Topic: CanalOutboxTopic, Partition: 2, Offset: 7, Value: []byte("{invalid")}
	var recorded, committed, fetched int
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	c.group = "search"
	c.retryDelay = time.Millisecond
	reader := testMessageReader{
		fetch: func(context.Context) (kafka.Message, error) {
			fetched++
			if fetched == 1 {
				return msg, nil
			}
			if recorded != 2 || committed != 2 {
				t.Fatalf("fetched next message after %d record and %d commit attempts", recorded, committed)
			}
			cancel()
			return kafka.Message{}, context.Canceled
		},
		commit: func(_ context.Context, msgs ...kafka.Message) error {
			committed++
			if recorded != 2 || len(msgs) != 1 || msgs[0].Offset != msg.Offset {
				t.Fatal("commit must follow a successful dead-letter write")
			}
			if committed == 1 {
				return errors.New("broker offline")
			}
			return nil
		},
	}
	c.openReader = func() messageReader { return reader }
	c.SetFailedMessageRecorder(recorderFunc(func(_ context.Context, group string, failed kafka.Message, cause error) error {
		recorded++
		if group != "search" || failed.Partition != 2 || failed.Offset != 7 || cause == nil {
			t.Fatal("missing source identity or processing error")
		}
		if recorded == 1 {
			return errors.New("database offline")
		}
		return nil
	}))
	c.Start(ctx)
	if fetched != 2 || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("consumer did not finish the message: fetched=%d, err=%v", fetched, ctx.Err())
	}
}

func (r *mockRecorder) Record(_ context.Context, group string, msg kafka.Message, cause error) error {
	r.created = true
	r.topic = msg.Topic
	r.key = string(msg.Key)
	r.cause = cause
	return nil
}

// --- NewConsumer ---

func TestNewConsumer_NilArgs(t *testing.T) {
	if got := NewConsumer(kafka.ReaderConfig{}, nil, nil); got != nil {
		t.Error("expected nil when handler is nil")
	}
}

func TestNewConsumer_Defaults(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	if c == nil {
		t.Fatal("expected non-nil consumer")
	}
	if c.maxRetries != 3 {
		t.Errorf("maxRetries = %d, want 3", c.maxRetries)
	}
	if c.retryDelay != time.Second {
		t.Errorf("retryDelay = %v, want 1s", c.retryDelay)
	}
	if c.logger == nil {
		t.Fatal("expected a no-op logger when logger is nil")
	}
}

func TestNewConsumer_Logger(t *testing.T) {
	logger := zap.NewNop()
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, logger)
	if c.logger != logger {
		t.Error("logger not set")
	}
}

// --- SetFailedMessageRecorder ---

func TestSetFailedMessageRecorder(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	rec := &mockRecorder{}
	c.SetFailedMessageRecorder(rec)
	if c.failureRecorder != rec {
		t.Error("recorder not set")
	}
}

// --- Start (nil receiver) ---

func TestStart_NilReceiver(t *testing.T) {
	var c *Consumer
	c.Start(context.Background())
}

// --- extractRows ---

func TestExtractRows_InvalidJSON(t *testing.T) {
	_, err := extractRows([]byte(`{invalid`))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestExtractRows_WrongTable(t *testing.T) {
	payload := `{"table":"other","type":"INSERT","data":[]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("expected 0 rows for wrong table, got %d", len(rows))
	}
}

func TestExtractRows_WrongEventType(t *testing.T) {
	tests := []string{"DELETE", "QUERY", ""}
	for _, typ := range tests {
		payload := `{"table":"outbox","type":"` + typ + `","data":[]}`
		rows, err := extractRows([]byte(payload))
		if err != nil {
			t.Fatalf("type=%q unexpected error: %v", typ, err)
		}
		if len(rows) != 0 {
			t.Errorf("type=%q expected 0 rows, got %d", typ, len(rows))
		}
	}
}

func TestExtractRows_INSERT(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"id":"10001","aggregate_type":"knowpost","aggregate_id":"42","type":"KnowPostPublished","payload":"{}"}]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].AggregateType != "knowpost" || rows[0].AggregateID != "42" {
		t.Errorf("unexpected row fields: %+v", rows[0])
	}
	if rows[0].ID != "10001" {
		t.Errorf("row ID = %q, want %q", rows[0].ID, "10001")
	}
}

func TestExtractRows_UPDATE(t *testing.T) {
	payload := `{"table":"outbox","type":"UPDATE","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostUpdated","payload":"{}"}]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
}

func TestExtractRows_MultipleRows(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"a","aggregate_id":"1","type":"A","payload":"{}"},{"aggregate_type":"b","aggregate_id":"2","type":"B","payload":"{}"}]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}
}

func TestExtractRows_EmptyData(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("expected 0 rows, got %d", len(rows))
	}
}

func TestExtractRows_EmptyPayloadString(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostPublished","payload":""}]}`
	rows, err := extractRows([]byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if len(rows[0].Payload) != 0 {
		t.Errorf("expected empty payload bytes, got %d bytes", len(rows[0].Payload))
	}
}

// --- handleMessage ---

func TestHandleMessage_EmptyPayloadRowSkipped(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostPublished","payload":""}]}`
	handler := &mockHandler{}
	c := NewConsumer(kafka.ReaderConfig{}, handler, nil)
	err := c.handleMessage(context.Background(), []byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestHandleMessage_HandlerError(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostPublished","payload":"{}"}]}`
	handler := &mockHandler{err: errors.New("handler failed")}
	c := NewConsumer(kafka.ReaderConfig{}, handler, nil)
	err := c.handleMessage(context.Background(), []byte(payload))
	if err == nil {
		t.Fatal("expected error from handler")
	}
}

func TestHandleMessage_HandlerErrorSecondRow(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"a","aggregate_id":"1","type":"A","payload":"{}"},{"aggregate_type":"b","aggregate_id":"2","type":"B","payload":"{}"}]}`
	handler := &mockHandler{err: errors.New("fail")}
	c := NewConsumer(kafka.ReaderConfig{}, handler, nil)
	err := c.handleMessage(context.Background(), []byte(payload))
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestHandleMessage_InvalidEnvelope(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	err := c.handleMessage(context.Background(), []byte(`{bad`))
	if err == nil {
		t.Fatal("expected error for invalid envelope")
	}
}

// --- recordFailedMessage ---

func TestRecordFailedMessage_NilRecorder(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	if err := c.recordFailedMessage(context.Background(), kafka.Message{Value: []byte("data")}, errors.New("cause")); err == nil {
		t.Fatal("missing dead letter recorder must fail")
	}
}

func TestRecordFailedMessage_WithRecorder(t *testing.T) {
	rec := &mockRecorder{}
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	c.SetFailedMessageRecorder(rec)
	if err := c.recordFailedMessage(context.Background(), kafka.Message{Topic: CanalOutboxTopic, Value: []byte("data")}, errors.New("cause")); err != nil {
		t.Fatal(err)
	}
	if !rec.created {
		t.Error("expected recorder to be called")
	}
	if rec.topic != CanalOutboxTopic {
		t.Errorf("topic = %q, want %q", rec.topic, CanalOutboxTopic)
	}
}

// --- handleMessageWithRetry ---

func TestHandleMessageWithRetry_Exhausted(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostPublished","payload":"{}"}]}`
	handler := &mockHandler{err: errors.New("always fail")}
	c := NewConsumer(kafka.ReaderConfig{}, handler, zap.NewNop())
	c.maxRetries = 2
	c.retryDelay = time.Millisecond

	err := c.handleMessageWithRetry(context.Background(), kafka.Message{Value: []byte(payload)})
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
}

func TestHandleMessageWithRetry_Success(t *testing.T) {
	payload := `{"table":"outbox","type":"INSERT","data":[{"aggregate_type":"knowpost","aggregate_id":"1","type":"KnowPostPublished","payload":"{}"}]}`
	handler := &mockHandler{}
	c := NewConsumer(kafka.ReaderConfig{}, handler, zap.NewNop())
	err := c.handleMessageWithRetry(context.Background(), kafka.Message{Value: []byte(payload)})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestHandleMessageWithRetry_InvalidPayload(t *testing.T) {
	handler := &mockHandler{}
	c := NewConsumer(kafka.ReaderConfig{}, handler, zap.NewNop())
	err := c.handleMessageWithRetry(context.Background(), kafka.Message{Value: []byte(`bad`)})
	if err == nil {
		t.Fatal("expected error for invalid payload")
	}
}

// --- logWarn ---

func TestLogWarn_NilLogger(t *testing.T) {
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, nil)
	c.logWarn("test", errors.New("err"))
}

func TestLogWarn_WithLogger(t *testing.T) {
	logger := zap.NewNop()
	c := NewConsumer(kafka.ReaderConfig{}, &mockHandler{}, logger)
	c.logWarn("test", errors.New("err"))
}
