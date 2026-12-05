package counter

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// CounterEventPublisher 抽象计数事件发布能力，便于测试时注入 stub。
type CounterEventPublisher interface {
	Publish(ctx context.Context, event *CounterEvent) error
}

// CounterEventProducer 负责把计数变化事件发布到 Kafka。
//
// 计数器事件用于异步聚合。当用户点赞/收藏时，会先在 Redis 位图中完成原子切换，
// 然后把 delta 发往 Kafka；消费者按批次在内存中聚合后，再批量 flush 到 cnt:*。
//
// 消息键设计：使用 `{entityType}:{entityID}` 作为消息键，
// 以保证同实体的所有事件进入同一分区并保持消费顺序。
// 这对于计数的一致性至关重要：如果不同分区中的点赞和取消赞乱序到达，
// 下游聚合结果可能出现偏差。
type CounterEventProducer struct {
	writer *kafka.Writer
}

// NewCounterEventProducer 创建旧版计数事件生产者。Writer 为空时发布会失败。
func NewCounterEventProducer(writer *kafka.Writer) *CounterEventProducer {
	return &CounterEventProducer{writer: writer}
}

// Publish 将计数变更写入 Kafka，消息键使用实体类型和 ID。
// 调用方在发布失败时标记待修复实体。
func (p *CounterEventProducer) Publish(ctx context.Context, event *CounterEvent) error {
	if p == nil || p.writer == nil {
		return fmt.Errorf("counter kafka writer is nil")
	}
	data := MarshalCounterEventJSON(event)
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.EntityType + ":" + event.EntityID),
		Value: data,
	})
}
