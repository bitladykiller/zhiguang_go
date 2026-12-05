package outbox

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

// DeadLetterRepository 按消费者组和 Kafka 位点保存失败消息。
type DeadLetterRepository struct {
	db *gorm.DB
}

func (r *DeadLetterRepository) Record(ctx context.Context, group string, msg kafka.Message, cause error) error {
	if r == nil || r.db == nil || group == "" {
		return fmt.Errorf("outbox dead letter storage requires a database and consumer group")
	}
	key := msg.Key
	if key == nil {
		key = []byte{}
	}
	payload := msg.Value
	if payload == nil {
		payload = []byte{}
	}
	var reason string
	if cause != nil {
		reason = cause.Error()
	}
	err := r.db.WithContext(ctx).Exec(`
INSERT INTO outbox_dead_letters
  (consumer_group, topic, partition_id, message_offset, message_key, payload, error_message)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE message_offset = outbox_dead_letters.message_offset`,
		group, msg.Topic, msg.Partition, msg.Offset, key, payload, reason).Error
	if err != nil {
		return fmt.Errorf("record outbox dead letter: %w", err)
	}
	return nil
}

// NewDeadLetterRepository 创建死信仓储。
func NewDeadLetterRepository(db *gorm.DB) *DeadLetterRepository {
	if db == nil {
		return nil
	}
	return &DeadLetterRepository{db: db}
}

// Replay 重放指定死信，只有业务处理成功才标记完成。
func (r *DeadLetterRepository) Replay(ctx context.Context, group, topic string, partition int, offset int64, handle func(context.Context, []byte) error) error {
	tx := r.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return fmt.Errorf("begin dead letter replay: %w", tx.Error)
	}
	defer func() { _ = tx.Rollback().Error }()
	var entry struct {
		Payload    []byte       `gorm:"column:payload"`
		ReplayedAt sql.NullTime `gorm:"column:replayed_at"`
	}
	args := []any{group, topic, partition, offset}
	err := tx.Raw(`
SELECT payload, replayed_at FROM outbox_dead_letters
WHERE consumer_group = ? AND topic = ? AND partition_id = ? AND message_offset = ?
FOR UPDATE`, args...).Take(&entry).Error
	if err != nil {
		return fmt.Errorf("get outbox dead letter: %w", err)
	}
	if entry.ReplayedAt.Valid {
		return nil
	}
	if handleErr := handle(ctx, entry.Payload); handleErr != nil {
		return fmt.Errorf("replay outbox dead letter: %w", handleErr)
	}
	err = tx.WithContext(ctx).Exec(`
UPDATE outbox_dead_letters SET replayed_at = CURRENT_TIMESTAMP(3)
WHERE consumer_group = ? AND topic = ? AND partition_id = ? AND message_offset = ?`, args...).Error
	if err != nil {
		return fmt.Errorf("mark outbox dead letter replayed: %w", err)
	}
	return tx.Commit().Error
}

// 编译期断言。
var _ FailedMessageRecorder = (*DeadLetterRepository)(nil)
