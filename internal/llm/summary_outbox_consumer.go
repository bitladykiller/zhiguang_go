package llm

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/outbox"
)

const (
	knowPostAggregateType      = "knowpost"
	knowPostPublishedEventType = "KnowPostPublished"
)

// SummaryOutboxConsumer 将发布事件持久化为摘要任务。
type SummaryOutboxConsumer struct {
	inner *outbox.Consumer
}

func NewSummaryOutboxConsumer(reader *kafka.Reader, jobs SummaryJobEnqueuer, logger *zap.Logger) *SummaryOutboxConsumer {
	if reader == nil || jobs == nil {
		return nil
	}
	return &SummaryOutboxConsumer{
		inner: outbox.NewConsumer(reader, &SummaryJobRowHandler{Jobs: jobs}, logger),
	}
}

func (c *SummaryOutboxConsumer) SetFailedMessageRecorder(r outbox.FailedMessageRecorder) {
	if c != nil && c.inner != nil {
		c.inner.SetFailedMessageRecorder(r)
	}
}

func (c *SummaryOutboxConsumer) Start(ctx context.Context) {
	if c == nil || c.inner == nil {
		return
	}
	c.inner.Start(ctx)
}

func (c *SummaryOutboxConsumer) String() string { return "llm-summary-outbox-consumer" }

// SummaryJobRowHandler 只接受“知文发布”事件。任务落库成功才返回 nil，
// 所以通用 outbox.Consumer 只会在任务可恢复后提交 Kafka offset。
type SummaryJobRowHandler struct {
	Jobs SummaryJobEnqueuer
}

func (h *SummaryJobRowHandler) HandleRow(ctx context.Context, row outbox.Row) error {
	if row.AggregateType != knowPostAggregateType || row.Type != knowPostPublishedEventType {
		return nil
	}
	if h == nil || h.Jobs == nil {
		return fmt.Errorf("enqueue summary job: handler dependency is nil")
	}

	sourceEventID, err := parsePositiveID("outbox ID", row.ID)
	if err != nil {
		return err
	}
	postID, err := parsePositiveID("aggregate ID", row.AggregateID)
	if err != nil {
		return err
	}
	return h.Jobs.Enqueue(ctx, sourceEventID, postID)
}

func parsePositiveID(name, raw string) (uint64, error) {
	id, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("enqueue summary job: invalid %s %q", name, raw)
	}
	return id, nil
}
