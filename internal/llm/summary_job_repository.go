package llm

import (
	"context"
	"fmt"

	"github.com/jmoiron/sqlx"
)

// SummaryJobEnqueuer 是摘要任务登记所需的最小依赖，便于 Kafka 行处理器单测。
type SummaryJobEnqueuer interface {
	Enqueue(ctx context.Context, sourceEventID, postID uint64) error
}

// SummaryJobRepository 把已发布知文的摘要任务持久化到 MySQL。
// source_event_id 是 outbox 事件 ID，而非 post ID：同一帖子未来再次发布或
// 新增不同事件时，它们仍是不同的源事件；同一源事件的 Kafka 重放则只登记一次。
type SummaryJobRepository struct {
	db sqlx.ExtContext
}

var _ SummaryJobEnqueuer = (*SummaryJobRepository)(nil)

func NewSummaryJobRepository(db sqlx.ExtContext) *SummaryJobRepository {
	if db == nil {
		return nil
	}
	return &SummaryJobRepository{db: db}
}

// Enqueue 使用数据库唯一主键实现消费端幂等。
//
// 不使用 INSERT IGNORE：它会掩盖非重复键错误。重复事件只执行无状态更新，
// 原任务的状态、重试次数和错误信息都不会被回放消息覆盖。
func (r *SummaryJobRepository) Enqueue(ctx context.Context, sourceEventID, postID uint64) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("enqueue summary job: repository is nil")
	}
	if sourceEventID == 0 || postID == 0 {
		return fmt.Errorf("enqueue summary job: source event ID and post ID must be positive")
	}

	_, err := r.db.ExecContext(ctx, `
INSERT INTO llm_summary_jobs (source_event_id, post_id)
VALUES (?, ?)
ON DUPLICATE KEY UPDATE source_event_id = source_event_id`, sourceEventID, postID)
	if err != nil {
		return fmt.Errorf("enqueue summary job: %w", err)
	}
	return nil
}
