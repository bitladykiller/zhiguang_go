package counter

import (
	"context"
	"time"

	"gorm.io/gorm"
)

const (
	counterFailureStagePublish  = "publish"
	counterFailureStageFlush    = "flush"
	counterFailureStatusPending = "pending"
)

// CounterFailedMessage 记录计数链路中未成功投递/处理的消息，供后续排障或补偿使用。
type CounterFailedMessage struct {
	ID           uint64    `gorm:"column:id"`
	Stage        string    `gorm:"column:stage"`
	Topic        string    `gorm:"column:topic"`
	MessageKey   string    `gorm:"column:message_key"`
	EntityType   string    `gorm:"column:entity_type"`
	EntityID     string    `gorm:"column:entity_id"`
	Metric       string    `gorm:"column:metric"`
	Delta        int       `gorm:"column:delta"`
	Payload      string    `gorm:"column:payload"`
	ErrorMessage string    `gorm:"column:error_message"`
	RetryCount   int       `gorm:"column:retry_count"`
	Status       string    `gorm:"column:status"`
	CreatedAt    time.Time `gorm:"column:created_at"`
	UpdatedAt    time.Time `gorm:"column:updated_at"`
}

// CounterFailureRecorder 抽象失败消息持久化能力，便于测试时注入 stub。
type CounterFailureRecorder interface {
	Create(ctx context.Context, message *CounterFailedMessage) error
	CreateBatch(ctx context.Context, messages []*CounterFailedMessage) error
	ListPending(ctx context.Context, limit, offset int) ([]*CounterFailedMessage, error)
	UpdateStatus(ctx context.Context, id uint64, status, errorMessage string) error
}

// CounterFailedMessageRepository 将 counter 失败消息写入 MySQL。
type CounterFailedMessageRepository struct {
	db *gorm.DB
}

// NewCounterFailedMessageRepository 创建 CounterFailedMessageRepository 实例。
//
// 参数:
//   - db: *gorm.DB，用于写入失败消息的数据库连接
//
// 返回值:
//   - *CounterFailedMessageRepository: 已初始化的仓储实例；db 为 nil 时返回 nil
func NewCounterFailedMessageRepository(db *gorm.DB) *CounterFailedMessageRepository {
	if db == nil {
		return nil
	}
	return &CounterFailedMessageRepository{db: db}
}

func (r *CounterFailedMessageRepository) Create(ctx context.Context, message *CounterFailedMessage) error {
	if r == nil || r.db == nil || message == nil {
		return nil
	}
	return r.db.WithContext(ctx).Select("Stage", "Topic", "MessageKey", "EntityType", "EntityID", "Metric", "Delta", "Payload", "ErrorMessage", "RetryCount", "Status").Create(message).Error
}

func (r *CounterFailedMessageRepository) CreateBatch(ctx context.Context, messages []*CounterFailedMessage) error {
	if r == nil || r.db == nil || len(messages) == 0 {
		return nil
	}

	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := &CounterFailedMessageRepository{db: tx}
		for _, message := range messages {
			if err := repo.Create(ctx, message); err != nil {
				return err
			}
		}
		return nil
	})
}

// ListPending 分页查询待补偿的失败记录。
func (r *CounterFailedMessageRepository) ListPending(ctx context.Context, limit, offset int) ([]*CounterFailedMessage, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	var messages []*CounterFailedMessage
	if err := r.db.WithContext(ctx).Raw(`
SELECT id, stage, topic, message_key, entity_type, entity_id, metric, delta, payload, error_message, retry_count, status, created_at, updated_at
FROM counter_failed_messages
WHERE status = 'pending'
ORDER BY id ASC
LIMIT ? OFFSET ?
`, limit, offset).Scan(&messages).Error; err != nil {
		return nil, err
	}
	return messages, nil
}

// UpdateStatus 更新补偿状态和错误信息，空错误消息用于清除旧信息。
func (r *CounterFailedMessageRepository) UpdateStatus(ctx context.Context, id uint64, status, errorMessage string) error {
	if r == nil || r.db == nil {
		return nil
	}
	err := r.db.WithContext(ctx).Exec(`
UPDATE counter_failed_messages
SET status = ?, error_message = ?, retry_count = retry_count + 1, updated_at = NOW()
WHERE id = ?
`, status, errorMessage, id).Error
	return err
}
