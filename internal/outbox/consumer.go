// Package outbox 提供 Outbox 消费端的通用框架。
//
// RowHandler 是消费端处理单条 outbox 行的回调接口。
// 不同的业务模块（搜索、关系等）只需实现此接口，无需重复编写
// FetchMessage → ExtractRows → 处理 → CommitMessages 的样板代码。
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/contextutil"
	"github.com/zhiguang/app/pkg/metrics"
)

// Row 是从 CanalEnvelope 中提取出的单条 outbox 行，已解析关键字段。
type Row struct {
	// ID 是 outbox 表的主键，也是下游任务的稳定幂等键。
	// Canal 把 MySQL 的 BIGINT UNSIGNED 以字符串形式传输，保留原值可避免
	// 在通用消费层发生无意义的数值转换或溢出。
	ID            string
	AggregateType string
	AggregateID   string
	Type          string
	Payload       []byte // 原始 Payload JSON 字节，避免二次解析
}

// RowHandler 定义消费端处理单条 outbox 行的回调接口。
//
// 实现者只需关心"如何处理一行 outbox 事件"，无需关心：
//   - Kafka 消息的拉取和提交
//   - CanalEnvelope 的解析和行提取
//   - 重试和错误处理
type RowHandler interface {
	// HandleRow 处理单条 outbox 行。
	// 返回 nil 表示处理成功，非 nil 表示处理失败（会触发重试）。
	HandleRow(ctx context.Context, row Row) error
}

// RowHandlerFunc 是一个函数适配器，允许普通函数作为 RowHandler 使用。
type RowHandlerFunc func(ctx context.Context, row Row) error

// HandleRow 实现 RowHandler 接口。
func (f RowHandlerFunc) HandleRow(ctx context.Context, row Row) error {
	if f == nil {
		return nil
	}
	return f(ctx, row)
}

// FailedMessageRecorder 抽象死信记录能力，用于持久化处理失败的消息供排障和补偿使用。
type FailedMessageRecorder interface {
	Record(ctx context.Context, group string, msg kafka.Message, cause error) error
}

// Consumer 是 outbox 消费端的通用框架。
//
// 封装了完整的消费循环：拉取消息 → 解析 CanalEnvelope → 提取行 →
// 调用 RowHandler → 提交 offset。所有错误处理、重试和日志记录
// 都在框架内统一完成。
//
// 提供了死信记录能力：当消息处理重试耗尽后，会将失败消息持久化到数据库，
// 然后跳过该消息继续消费后续消息，避免因单条格式错误消息阻塞整个消费流程。
//
// 使用方式：
//
//	consumer := outbox.NewConsumer(reader, handler, logger)
//	consumer.SetFailedMessageRecorder(recorder)
//	go consumer.Start(ctx)
type Consumer struct {
	reader          messageReader
	group           string
	handler         RowHandler
	logger          *zap.Logger
	failureRecorder FailedMessageRecorder
	maxRetries      int
	retryDelay      time.Duration
}

type messageReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
	Close() error
}

// NewConsumer 创建 outbox 消费者实例。
//
// 参数：
//   - reader: Kafka Reader，已配置好 topic 和 consumer group
//   - handler: 行处理器，实现 RowHandler 接口
//   - logger: 日志记录器，可为 nil
//
// 返回值：*Consumer，reader 或 handler 为 nil 时返回 nil
func NewConsumer(reader *kafka.Reader, handler RowHandler, logger *zap.Logger) *Consumer {
	if reader == nil || handler == nil {
		return nil
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Consumer{
		reader:     reader,
		group:      reader.Config().GroupID,
		handler:    handler,
		logger:     logger,
		maxRetries: 3,
		retryDelay: time.Second,
	}
}

// SetFailedMessageRecorder 注入死信记录能力。同一个 Consumer 可被多个消费链路复用。
func (c *Consumer) SetFailedMessageRecorder(recorder FailedMessageRecorder) {
	c.failureRecorder = recorder
}

// ReplayDeadLetter reuses the consumer's row-processing path without joining Kafka.
func ReplayDeadLetter(ctx context.Context, repo *DeadLetterRepository, group, topic string, partition int, offset int64, handler RowHandler) error {
	if repo == nil || handler == nil {
		return errors.New("outbox replay requires a repository and handler")
	}
	c := &Consumer{handler: handler}
	return repo.Replay(ctx, group, topic, partition, offset, c.handleMessage)
}

// Start 消费到取消为止，仅提交已处理或已持久化到死信的消息。
func (c *Consumer) Start(ctx context.Context) {
	if c == nil {
		return
	}
	defer c.reader.Close()

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.logWarn("fetch outbox kafka message failed", err)
			if !contextutil.Sleep(ctx, time.Second) {
				return
			}
			continue
		}

		if cause := c.handleMessageWithRetry(ctx, msg); cause != nil {
			if ctx.Err() != nil {
				return
			}
			metrics.OutboxConsumerFailures.WithLabelValues(c.group, "handler").Inc()
			c.logger.Warn("outbox message exhausted processing attempts",
				zap.String("topic", msg.Topic),
				zap.Int("partition", msg.Partition),
				zap.Int64("offset", msg.Offset),
				zap.Error(cause),
			)
			if !c.retryUntilDone(ctx, "persist outbox dead letter", "dead_letter", func() error {
				return c.recordFailedMessage(ctx, msg, cause)
			}) {
				return
			}
		}

		if !c.retryUntilDone(ctx, "commit outbox kafka message", "commit", func() error {
			return c.reader.CommitMessages(ctx, msg)
		}) {
			return
		}
		if !msg.Time.IsZero() {
			metrics.OutboxLastProcessedAge.WithLabelValues(c.group).Set(max(0, time.Since(msg.Time).Seconds()))
		}
	}
}

func (c *Consumer) retryUntilDone(ctx context.Context, op, stage string, action func() error) bool {
	for ctx.Err() == nil {
		err := action()
		if err == nil {
			return true
		}
		metrics.OutboxConsumerFailures.WithLabelValues(c.group, stage).Inc()
		c.logWarn(op, err)
		if !contextutil.Sleep(ctx, c.retryDelay) {
			break
		}
	}
	return false
}

// handleMessageWithRetry 对一条消息的重试包装，最多重试 c.maxRetries 次。
func (c *Consumer) handleMessageWithRetry(ctx context.Context, msg kafka.Message) error {
	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		if err := c.handleMessage(ctx, msg.Value); err != nil {
			if attempt == c.maxRetries {
				return err
			}
			c.logWarn("process outbox kafka message failed, retrying", err)
			if !contextutil.Sleep(ctx, c.retryDelay) {
				return err
			}
			continue
		}
		return nil
	}
	return nil
}

// recordFailedMessage 将失败消息写入死信记录。
func (c *Consumer) recordFailedMessage(ctx context.Context, msg kafka.Message, cause error) error {
	if c.failureRecorder == nil {
		return errors.New("outbox dead letter repository not configured")
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.failureRecorder.Record(pubCtx, c.group, msg, cause)
}

// handleMessage 解析一条 Kafka 消息，提取 outbox 行并逐行处理。
func (c *Consumer) handleMessage(ctx context.Context, value []byte) error {
	rows, err := extractRows(value)
	if err != nil {
		return err
	}

	for _, row := range rows {
		if len(row.Payload) == 0 {
			continue
		}
		if err := c.handler.HandleRow(ctx, row); err != nil {
			return err
		}
	}

	return nil
}

// extractRows 从 CanalEnvelope JSON 中提取 outbox 行。
//
// 过滤规则：
//   - 表名必须是 "outbox"
//   - 变更类型必须是 INSERT 或 UPDATE
//   - Payload 为空的行会被保留（由调用方决定是否跳过）
func extractRows(value []byte) ([]Row, error) {
	var envelope CanalEnvelope
	if err := json.Unmarshal(value, &envelope); err != nil {
		return nil, fmt.Errorf("extract rows: unmarshal: %w", err)
	}
	if envelope.Table != outboxTableName {
		return nil, nil
	}
	if envelope.Type != changeInsert && envelope.Type != changeUpdate {
		return nil, nil
	}

	rows := make([]Row, 0, len(envelope.Data))
	for _, data := range envelope.Data {
		rows = append(rows, Row{
			ID:            data.ID,
			AggregateType: data.AggregateType,
			AggregateID:   data.AggregateID,
			Type:          data.Type,
			Payload:       []byte(data.Payload),
		})
	}
	return rows, nil
}

func (c *Consumer) logWarn(msg string, err error) {
	if c.logger != nil {
		c.logger.Warn(msg, zap.Error(err))
	}
}
