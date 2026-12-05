// Package canal 负责将阿里云 Canal 捕获的 MySQL binlog 变更桥接到 Kafka。
//
// 核心流程：
//
//	Canal client -> 订阅 outbox 表 binlog -> 解析 row events -> 打包 JSON -> 写入 Kafka
//
// 当 canal.enabled = true 时，该桥接器会在 background runner 中启动，
// 与 Java 版保持一致的「Canal -> Kafka -> relation/search consumers」链路。
// 当 canal.enabled = false 时，不会启动该桥接器。
package canal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/withlin/canal-go/client"
	"go.uber.org/zap"

	pb "github.com/withlin/canal-go/protocol"
	pbe "github.com/withlin/canal-go/protocol/entry"

	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/contextutil"
)

const (
	defaultCanalSocketTimeoutMs = 60_000
	defaultCanalIdleTimeoutMs   = 60 * 60 * 1000
)

// Bridge 负责把 Canal 中的 outbox 表变更桥接到 Kafka。
//
// 启动后会持续连接到 Canal Server，轮询订阅的 binlog 变更（filter 配置过滤规则）。
// 每次从 Canal 获取一批变更后，会按以下流程处理：
//  1. 调用 parseEntries 将 protobuf Entry 转为 JSON 格式的 CanalEnvelope
//  2. 将消息批量写入 Kafka 的 canal-outbox 主题
//  3. ACK 该 batchID，告知 Canal Server 已完成消费
//  4. 如果写入 Kafka 失败则 ROLLBACK batchID，后续重试会重新获取该批次
//
// 中断重连策略：当连接意外断开时，会以 IntervalMs 间隔无限重试，直到 ctx 被取消。
type Bridge struct {
	cfg    *config.CanalConfig
	writer *kafka.Writer
	logger *zap.Logger
}

// NewBridge 创建 Canal 桥接器。功能关闭、配置为空或缺少 Writer 时返回 nil。
func NewBridge(cfg *config.CanalConfig, writer *kafka.Writer, logger *zap.Logger) *Bridge {
	if cfg == nil || !cfg.Enabled || writer == nil {
		return nil
	}
	return &Bridge{cfg: cfg, writer: writer, logger: logger}
}

// socketTimeoutMs 返回 Canal Socket 超时（毫秒）。
//
// 功能：优先使用配置值，未配置则返回默认值 60000ms（60秒）。
func (b *Bridge) socketTimeoutMs() int32 {
	if b.cfg.SocketTimeoutMs > 0 {
		return int32(b.cfg.SocketTimeoutMs)
	}
	return defaultCanalSocketTimeoutMs
}

// idleTimeoutMs 返回 Canal 空闲超时（毫秒）。
//
// 功能：优先使用配置值，未配置则返回默认值 3600000ms（1小时）。
func (b *Bridge) idleTimeoutMs() int32 {
	if b.cfg.IdleTimeoutMs > 0 {
		return int32(b.cfg.IdleTimeoutMs)
	}
	return defaultCanalIdleTimeoutMs
}

// Start 阻塞运行 Canal 桥接，连接失败后按配置间隔重试。
// 上下文取消时退出并关闭 Kafka Writer。
func (b *Bridge) Start(ctx context.Context) {
	if b == nil {
		return
	}
	defer b.writer.Close()

	retryDelay := time.Duration(maxInt(b.cfg.IntervalMs, 1000)) * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		err := b.runOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) && b.logger != nil {
			b.logger.Warn("canal bridge stopped unexpectedly, will retry", zap.Error(err))
		}
		if !contextutil.Sleep(ctx, retryDelay) {
			return
		}
	}
}

// runOnce 建立一次 Canal 订阅会话，并持续转发未确认的批次。
// Kafka 写入成功后确认 Canal 位点，失败则回滚并重连。
func (b *Bridge) runOnce(ctx context.Context) error {
	connector := client.NewSimpleCanalConnector(
		b.cfg.Host,
		b.cfg.Port,
		b.cfg.Username,
		b.cfg.Password,
		b.cfg.Destination,
		b.socketTimeoutMs(),
		b.idleTimeoutMs(),
	)
	if err := connector.Connect(); err != nil {
		return err
	}
	defer func() {
		if err := connector.DisConnection(); err != nil {
			b.logger.Warn("canal disconnect failed", zap.Error(err))
		}
	}()

	if err := connector.Subscribe(b.cfg.Filter); err != nil {
		return err
	}

	pollDelay := time.Duration(maxInt(b.cfg.IntervalMs, 100)) * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		message, err := connector.GetWithOutAck(int32(maxInt(b.cfg.BatchSize, 1)), nil, nil)
		if err != nil {
			return err
		}

		if message.Id == -1 || len(message.Entries) == 0 {
			if !contextutil.Sleep(ctx, pollDelay) {
				return ctx.Err()
			}
			continue
		}

		if err := b.forwardBatch(ctx, connector, message); err != nil {
			return err
		}
	}
}

// forwardBatch 把一个 Canal 批次解析为 Kafka 消息并投递，成功后 Ack 位点。
//
// 任何一步失败都先 rollbackOrPanic（回滚 Canal 位点，保证该批次会被重取），
// 再向上返回错误触发重连；Ack 失败本身无需回滚——位点还停留在原处。
func (b *Bridge) forwardBatch(ctx context.Context, connector client.CanalConnector, message *pb.Message) error {
	batchID := message.Id
	payloads, err := parseEntries(entryPtrSlice(message.Entries))
	if err != nil {
		rollbackOrPanic(connector, batchID, b.logger)
		return err
	}
	if len(payloads) == 0 {
		return connector.Ack(batchID)
	}

	messages := make([]kafka.Message, 0, len(payloads))
	for _, payload := range payloads {
		var key []byte
		rows, exErr := outbox.ExtractRows(payload)
		if exErr != nil {
			rollbackOrPanic(connector, batchID, b.logger)
			return exErr
		}
		if len(rows) > 0 {
			key = []byte(outbox.MessageKey(rows[0]))
		}
		messages = append(messages, kafka.Message{Key: key, Value: payload})
	}
	if err := b.writer.WriteMessages(ctx, messages...); err != nil {
		rollbackOrPanic(connector, batchID, b.logger)
		return err
	}
	return connector.Ack(batchID)
}

// maxInt 在 value 为正数时返回 value，否则返回 fallback。
func maxInt(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

// entryPtrSlice 将 []pbe.Entry 转为 []*pbe.Entry，避免值拷贝锁问题。
func entryPtrSlice(entries []pbe.Entry) []*pbe.Entry {
	result := make([]*pbe.Entry, len(entries))
	for i := range entries {
		result[i] = &entries[i]
	}
	return result
}

// rollbackOrPanic 回滚 Canal batch，失败时 panic 触发重启以推进位点。
//
// RollBack 失败的典型场景：Canal 连接已断开或超时。
// 此时位点无法回退，Canal 端会认为该 batch 已被处理，
// 导致数据丢失。panic 触发进程重启（Canal 连接重置），
// 是最安全的数据一致性保护策略。
func rollbackOrPanic(connector client.CanalConnector, batchID int64, logger *zap.Logger) {
	if err := connector.RollBack(batchID); err != nil {
		if logger != nil {
			logger.Error("rollback canal batch failed, panicking to trigger restart",
				zap.Int64("batchID", batchID), zap.Error(err))
		}
		panic(fmt.Sprintf("canal rollback batch %d failed: %v", batchID, err))
	}
}
