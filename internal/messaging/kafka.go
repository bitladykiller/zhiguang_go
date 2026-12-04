// Package messaging 提供 Kafka 生产者与消费者的创建工厂。
//
// 封装 segmentio/kafka-go 库的初始化逻辑，确保所有模块都能以一致的
// 方式创建 Writer 和 Reader。同一模块内的多个 writer 可以共享同一个
// KafkaConfig。
//
// 设计决策：
//   - 计数事件写入使用“同步 writer + 调用方异步 goroutine”的组合，
//     在不阻塞主请求链路的前提下提升 broker 级投递可靠性。
//   - outbox Canal 主题的写入使用同步模式（async=false），
//     因为 outbox 的消费可靠性要求更高。
//   - 消费者使用 consumer group 做协调，支持水平扩展消费者实例。
package messaging

import (
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/pkg/config"
)

const (
	counterWriterMaxAttempts = 5
	counterBackoffMin        = 200 * time.Millisecond
	counterBackoffMax        = 2 * time.Second
	outboxWriterMaxAttempts  = 10
	outboxBackoffMin         = 200 * time.Millisecond
	outboxBackoffMax         = 2 * time.Second
	defaultWriteTimeout      = 30 * time.Second
)

// NewKafkaWriter 创建一个 Kafka Writer，默认用于计数事件 topic。
func NewKafkaWriter(cfg *config.KafkaConfig) *kafka.Writer {
	return NewTopicWriter(cfg, cfg.Topics.CounterEvents, false)
}

// NewTopicWriter 为指定 topic 创建 Kafka Writer。
func NewTopicWriter(cfg *config.KafkaConfig, topic string, async bool) *kafka.Writer {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Brokers...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
		Async:    async,
	}

	// 应用超时配置
	if cfg.WriteTimeoutMs > 0 {
		writer.WriteTimeout = time.Duration(cfg.WriteTimeoutMs) * time.Millisecond
	} else {
		writer.WriteTimeout = defaultWriteTimeout
	}

	// 应用全局重试次数配置（仅对非 outbox topic 生效）
	globalMaxAttempts := cfg.MaxAttempts

	if topic == outbox.CanalOutboxTopic {
		// outbox 事件是异步同步链路源头，显式要求 ISR 全确认并保留默认级别的重试能力。
		writer.RequiredAcks = kafka.RequireAll
		writer.MaxAttempts = outboxWriterMaxAttempts
		writer.WriteBackoffMin = outboxBackoffMin
		writer.WriteBackoffMax = outboxBackoffMax
		writer.AllowAutoTopicCreation = false
		return writer
	}

	// counter 事件采用更高可靠性配置，但是否异步仍由调用方决定。
	writer.RequiredAcks = kafka.RequireAll
	if globalMaxAttempts > 0 {
		writer.MaxAttempts = globalMaxAttempts
	} else {
		writer.MaxAttempts = counterWriterMaxAttempts
	}
	writer.WriteBackoffMin = counterBackoffMin
	writer.WriteBackoffMax = counterBackoffMax
	writer.AllowAutoTopicCreation = false
	return writer
}

// NewKafkaReader 为给定 topic 创建 Kafka Reader（使用默认 consumer group）。
func NewKafkaReader(cfg *config.KafkaConfig, topic string) *kafka.Reader {
	return NewKafkaReaderWithGroup(cfg, topic, cfg.ConsumerGroup)
}

// NewKafkaReaderWithGroup 为指定 topic 和 consumer group 创建 Kafka Reader。
func NewKafkaReaderWithGroup(cfg *config.KafkaConfig, topic, groupID string) *kafka.Reader {
	config := kafka.ReaderConfig{
		Brokers:  cfg.Brokers,
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	}

	// 应用超时配置 - 使用 ReadBatchTimeout 控制读取批次超时
	if cfg.ReadTimeoutMs > 0 {
		config.ReadBatchTimeout = time.Duration(cfg.ReadTimeoutMs) * time.Millisecond
	}

	return kafka.NewReader(config)
}

// NewKafkaReaderWithGroupFromLatest 与 NewKafkaReaderWithGroup 相同，
// 但**新消费者组**从分区最新位点起消费（kafka.LastOffset）。
func NewKafkaReaderWithGroupFromLatest(cfg *config.KafkaConfig, topic, groupID string) *kafka.Reader {
	c := kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     groupID,
		Topic:       topic,
		MinBytes:    10e3,
		MaxBytes:    10e6,
		StartOffset: kafka.LastOffset,
	}
	if cfg.ReadTimeoutMs > 0 {
		c.ReadBatchTimeout = time.Duration(cfg.ReadTimeoutMs) * time.Millisecond
	}
	return kafka.NewReader(c)
}
