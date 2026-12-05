package counter

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// EngagementReplayRange uses an exclusive stop offset.
type EngagementReplayRange struct {
	Start, Stop, Earliest, Latest, Committed int64
}

func (s *CounterService) nextEngagementOffset(ctx context.Context, partition int) (int64, error) {
	var next int64
	err := s.engagementDB.WithContext(ctx).Raw(
		"SELECT COALESCE(MAX(next_offset), 0) FROM engagement_offsets WHERE partition_id = ?", partition,
	).Row().Scan(&next)
	return next, err
}

// ReplayEngagement applies a bounded range on a recovery database without joining the live group.
func (s *CounterService) ReplayEngagement(ctx context.Context, brokers []string, partition int, stop int64, apply bool) (EngagementReplayRange, error) {
	var plan EngagementReplayRange
	if len(brokers) == 0 || partition < 0 || stop < 0 {
		return plan, fmt.Errorf("broker, partition and exclusive stop offset required")
	}
	start, err := s.nextEngagementOffset(ctx, partition)
	if err != nil {
		return plan, err
	}
	client := &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 5 * time.Second}
	bounds, err := engagementReplayBounds(ctx, client, partition)
	if err != nil {
		return plan, err
	}
	plan = EngagementReplayRange{Start: start, Stop: stop, Earliest: bounds.FirstOffset, Latest: bounds.LastOffset, Committed: -1}
	if start < plan.Earliest || stop < start || stop > plan.Latest {
		return plan, fmt.Errorf("partition %d cannot replay [%d,%d): Kafka retains [%d,%d)", partition, start, stop, plan.Earliest, plan.Latest)
	}
	plan.Committed, err = engagementGroupOffset(ctx, client, partition)
	if err != nil || !apply || start == stop {
		return plan, err
	}
	return plan, s.replayEngagementRange(ctx, brokers, partition, plan)
}

func engagementReplayBounds(ctx context.Context, client *kafka.Client, partition int) (kafka.PartitionOffsets, error) {
	response, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{
		EngagementTopic: {kafka.FirstOffsetOf(partition), kafka.LastOffsetOf(partition)},
	}})
	if err != nil {
		return kafka.PartitionOffsets{}, err
	}
	offsets := response.Topics[EngagementTopic]
	if len(offsets) != 1 || offsets[0].Partition != partition {
		return kafka.PartitionOffsets{}, fmt.Errorf("missing Kafka bounds for partition %d", partition)
	}
	return offsets[0], offsets[0].Error
}

func engagementGroupOffset(ctx context.Context, client *kafka.Client, partition int) (int64, error) {
	committed, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: EngagementGroup, Topics: map[string][]int{EngagementTopic: {partition}},
	})
	if err != nil {
		return -1, err
	}
	if committed.Error != nil {
		return -1, committed.Error
	}
	groupOffsets := committed.Topics[EngagementTopic]
	if len(groupOffsets) != 1 || groupOffsets[0].Partition != partition {
		return -1, fmt.Errorf("missing Kafka group offset for partition %d", partition)
	}
	return groupOffsets[0].CommittedOffset, groupOffsets[0].Error
}

func (s *CounterService) replayEngagementRange(ctx context.Context, brokers []string, partition int, plan EngagementReplayRange) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: EngagementTopic, Partition: partition, MinBytes: 1,
		MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond, QueueCapacity: 128,
	})
	defer reader.Close()
	if err := reader.SetOffset(plan.Start); err != nil {
		return err
	}
	batch := make([]kafka.Message, 0, 500)
	for next := plan.Start; next < plan.Stop; {
		read, cancel := context.WithTimeout(ctx, 10*time.Second)
		message, err := reader.FetchMessage(read)
		cancel()
		if err != nil {
			return fmt.Errorf("read partition %d offset %d: %w", partition, next, err)
		}
		if message.Offset != next {
			return &engagementOffsetGap{partition, next, message.Offset}
		}
		batch = append(batch, message)
		next++
		if len(batch) == cap(batch) || next == plan.Stop {
			if _, err := s.applyEngagementBatch(ctx, partition, batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	return nil
}
