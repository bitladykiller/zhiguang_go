package counter

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/zhiguang/app/pkg/contextutil"
	"go.uber.org/zap"
)

const EngagementGroup = "engagement-mysql-v1"

type EngagementConsumer struct {
	config  kafka.ConsumerGroupConfig
	service *CounterService
}

func NewEngagementConsumer(brokers []string, service *CounterService) *EngagementConsumer {
	return &EngagementConsumer{kafka.ConsumerGroupConfig{
		ID: EngagementGroup, Brokers: brokers, Topics: []string{EngagementTopic},
		StartOffset: kafka.FirstOffset, WatchPartitionChanges: true,
	}, service}
}

func (*EngagementConsumer) String() string { return "engagement-mysql" }

func (c *EngagementConsumer) Start(ctx context.Context) {
	group, err := kafka.NewConsumerGroup(c.config)
	if err != nil {
		c.service.logger.Error("create engagement group", zap.Error(err))
		return
	}
	defer group.Close()
	for ctx.Err() == nil {
		generation, err := group.Next(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, kafka.ErrGroupClosed) {
				return
			}
			c.service.logger.Warn("join engagement group", zap.Error(err))
			contextutil.Sleep(ctx, time.Second)
			continue
		}
		for topic, assignments := range generation.Assignments {
			for _, assignment := range assignments {
				generation.Start(func(generationCtx context.Context) {
					work, cancel := context.WithCancel(generationCtx)
					defer cancel()
					stop := context.AfterFunc(ctx, cancel)
					defer stop()
					c.consumePartition(work, generation, topic, assignment)
				})
			}
		}
	}
}

func (c *EngagementConsumer) consumePartition(ctx context.Context, generation *kafka.Generation, topic string, partition kafka.PartitionAssignment) {
	var start int64
	for ctx.Err() == nil {
		read, cancel := context.WithTimeout(ctx, 3*time.Second)
		next, err := c.service.nextEngagementOffset(read, partition.ID)
		cancel()
		if err == nil {
			start = next
			break
		}
		c.service.logger.Warn("read engagement database offset", zap.Int("partition", partition.ID), zap.Error(err))
		if !contextutil.Sleep(ctx, time.Second) {
			return
		}
	}
	if ctx.Err() != nil {
		return
	}
	if partition.Offset > start {
		c.service.logger.Error("Kafka offset is ahead of MySQL; reconcile before consuming",
			zap.Int("partition", partition.ID), zap.Int64("mysql_next", start), zap.Int64("kafka_next", partition.Offset))
		<-ctx.Done()
		return
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.config.Brokers, Topic: topic, Partition: partition.ID, Dialer: c.config.Dialer,
		MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond, QueueCapacity: 128,
	})
	defer reader.Close()
	if err := reader.SetOffset(start); err != nil {
		c.service.logger.Error("set engagement partition offset", zap.Int("partition", partition.ID), zap.Error(err))
		<-ctx.Done()
		return
	}
	for ctx.Err() == nil {
		first, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			c.service.logger.Warn("fetch engagement", zap.Error(err))
			contextutil.Sleep(ctx, time.Second)
			continue
		}
		messages := []kafka.Message{first}
		window, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		for n := 1; n < 500; n++ {
			msg, err := reader.FetchMessage(window)
			if err != nil {
				break
			}
			messages = append(messages, msg)
		}
		cancel()
		var counts []engagementCount
		for ctx.Err() == nil {
			work, cancel := context.WithTimeout(ctx, 3*time.Second)
			counts, err = c.service.applyEngagementBatch(work, partition.ID, messages)
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() == nil {
				c.service.logger.Warn("persist engagement batch", zap.Int("partition", partition.ID), zap.Error(err))
			}
			var gap *engagementOffsetGap
			if errors.As(err, &gap) {
				<-ctx.Done()
				return
			}
			if !contextutil.Sleep(ctx, time.Second) {
				return
			}
		}
		offsets := map[string]map[int]int64{topic: {partition.ID: messages[len(messages)-1].Offset + 1}}
		for ctx.Err() == nil {
			if err := generation.CommitOffsets(offsets); err == nil {
				c.service.cacheEngagementCounts(ctx, counts)
				break
			} else {
				c.service.logger.Warn("commit engagement offsets", zap.Int("partition", partition.ID), zap.Error(err))
			}
			if !contextutil.Sleep(ctx, time.Second) {
				return
			}
		}
	}
}
