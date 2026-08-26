package llm

import (
	"context"
	"testing"

	"github.com/segmentio/kafka-go"

	"github.com/zhiguang/app/internal/outbox"
)

type recordingSummaryJobEnqueuer struct {
	calls []summaryJobCall
	err   error
}

type summaryJobCall struct {
	sourceEventID uint64
	postID        uint64
}

func (e *recordingSummaryJobEnqueuer) Enqueue(_ context.Context, sourceEventID, postID uint64) error {
	e.calls = append(e.calls, summaryJobCall{sourceEventID: sourceEventID, postID: postID})
	return e.err
}

func TestSummaryJobRowHandler_EnqueuesPublishedKnowPostByOutboxID(t *testing.T) {
	jobs := &recordingSummaryJobEnqueuer{}
	h := &SummaryJobRowHandler{Jobs: jobs}
	err := h.HandleRow(context.Background(), outbox.Row{
		ID:            "9001",
		AggregateType: "knowpost",
		AggregateID:   "42",
		Type:          "KnowPostPublished",
	})
	if err != nil {
		t.Fatalf("handle published row: %v", err)
	}
	if len(jobs.calls) != 1 {
		t.Fatalf("enqueue calls = %d, want 1", len(jobs.calls))
	}
	if got := jobs.calls[0]; got.sourceEventID != 9001 || got.postID != 42 {
		t.Errorf("enqueue call = %+v, want sourceEventID=9001 postID=42", got)
	}
}

func TestSummaryJobRowHandler_SkipsNonPublishedOrNonKnowPostEvents(t *testing.T) {
	jobs := &recordingSummaryJobEnqueuer{}
	h := &SummaryJobRowHandler{Jobs: jobs}
	rows := []outbox.Row{
		{ID: "1", AggregateType: "following", AggregateID: "2", Type: "FollowCreated"},
		{ID: "2", AggregateType: "knowpost", AggregateID: "3", Type: "KnowPostDeleted"},
	}
	for _, row := range rows {
		if err := h.HandleRow(context.Background(), row); err != nil {
			t.Fatalf("handle skipped row %+v: %v", row, err)
		}
	}
	if len(jobs.calls) != 0 {
		t.Fatalf("enqueue calls = %d, want 0", len(jobs.calls))
	}
}

func TestSummaryJobRowHandler_RejectsMissingOutboxID(t *testing.T) {
	jobs := &recordingSummaryJobEnqueuer{}
	h := &SummaryJobRowHandler{Jobs: jobs}
	err := h.HandleRow(context.Background(), outbox.Row{
		AggregateType: "knowpost",
		AggregateID:   "42",
		Type:          "KnowPostPublished",
	})
	if err == nil {
		t.Fatal("expected missing outbox ID error")
	}
	if len(jobs.calls) != 0 {
		t.Fatalf("enqueue calls = %d, want 0", len(jobs.calls))
	}
}

func TestSummaryJobRowHandler_RejectsInvalidPostID(t *testing.T) {
	jobs := &recordingSummaryJobEnqueuer{}
	h := &SummaryJobRowHandler{Jobs: jobs}
	err := h.HandleRow(context.Background(), outbox.Row{
		ID:            "9001",
		AggregateType: "knowpost",
		AggregateID:   "invalid",
		Type:          "KnowPostPublished",
	})
	if err == nil {
		t.Fatal("expected invalid aggregate ID error")
	}
}

func TestNewSummaryOutboxConsumerRequiresDependencies(t *testing.T) {
	jobs := &recordingSummaryJobEnqueuer{}
	if got := NewSummaryOutboxConsumer(nil, jobs, nil); got != nil {
		t.Fatal("expected nil consumer with nil reader")
	}
	if got := NewSummaryOutboxConsumer(&kafka.Reader{}, nil, nil); got != nil {
		t.Fatal("expected nil consumer with nil jobs")
	}
}
