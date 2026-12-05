package counter

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/redislock"
)

func (s *CounterService) publishCounterEvent(ctx context.Context, event *CounterEvent) {
	if s == nil || s.producer == nil || event == nil {
		return
	}

	if err := s.producer.Publish(ctx, event); err != nil {
		recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if markErr := s.markDirty(recordCtx, event.EntityType, event.EntityID); markErr != nil {
			s.logger.Warn("mark dirty after publish failed", zap.String("entityType", event.EntityType), zap.String("entityID", event.EntityID), zap.Error(markErr))
		}
		if recErr := s.recordFailedEvent(recordCtx, counterFailureStagePublish, event, err); recErr != nil {
			s.logger.Warn("record failed event after publish failed", zap.String("entityType", event.EntityType), zap.String("entityID", event.EntityID), zap.Error(recErr))
		}
	}
}

func (s *CounterService) markDirty(ctx context.Context, entityType, entityID string) error {
	return s.redis.SAdd(ctx, DirtySetKey(), DirtyMember(entityType, entityID)).Err()
}

func (s *CounterService) markDirtyMembers(ctx context.Context, members []string) error {
	if len(members) == 0 {
		return nil
	}

	args := make([]any, 0, len(members))
	for _, member := range members {
		args = append(args, member)
	}
	return s.redis.SAdd(ctx, DirtySetKey(), args...).Err()
}

func (s *CounterService) clearDirtyMembers(ctx context.Context, members []string) error {
	if len(members) == 0 {
		return nil
	}

	args := make([]any, 0, len(members))
	for _, member := range members {
		args = append(args, member)
	}
	return s.redis.SRem(ctx, DirtySetKey(), args...).Err()
}

func (s *CounterService) recordFailedEvent(ctx context.Context, stage string, event *CounterEvent, cause error) error {
	if s == nil || s.failureRecorder == nil || event == nil {
		return nil
	}

	payload := string(MarshalCounterEventJSON(event))

	return s.failureRecorder.Create(ctx, &CounterFailedMessage{
		Stage:        stage,
		Topic:        s.failureTopic,
		MessageKey:   event.EntityType + ":" + event.EntityID,
		EntityType:   event.EntityType,
		EntityID:     event.EntityID,
		Metric:       event.Metric,
		Delta:        event.Delta,
		Payload:      payload,
		ErrorMessage: failureErrorMessage(cause),
		RetryCount:   0,
		Status:       counterFailureStatusPending,
	})
}

func (s *CounterService) recordFailedKafkaMessages(ctx context.Context, stage string, messages []kafka.Message, cause error) error {
	if s == nil || s.failureRecorder == nil || len(messages) == 0 {
		return nil
	}

	records := make([]*CounterFailedMessage, 0, len(messages))
	for _, message := range messages {
		var event CounterEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			continue
		}
		records = append(records, &CounterFailedMessage{
			Stage:        stage,
			Topic:        s.failureTopic,
			MessageKey:   string(message.Key),
			EntityType:   event.EntityType,
			EntityID:     event.EntityID,
			Metric:       event.Metric,
			Delta:        event.Delta,
			Payload:      string(message.Value),
			ErrorMessage: failureErrorMessage(cause),
			RetryCount:   0,
			Status:       counterFailureStatusPending,
		})
	}

	return s.failureRecorder.CreateBatch(ctx, records)
}

func failureErrorMessage(cause error) string {
	if cause == nil {
		return ""
	}
	message := cause.Error()
	if len(message) > 1024 {
		return message[:1024]
	}
	return message
}

func (s *CounterService) nextMessageID() uint64 {
	if s == nil || s.messageIDGenerator == nil {
		return 0
	}
	return s.messageIDGenerator.NextID()
}

// ReplayFailedMessages 用位图重建待重试消息的计数快照。
// 单条失败会更新记录状态，随后继续处理下一条。
func (s *CounterService) ReplayFailedMessages(ctx context.Context, limit int) error {
	if s == nil || s.failureRecorder == nil {
		return nil
	}

	pending, err := s.failureRecorder.ListPending(ctx, limit, 0)
	if err != nil {
		return fmt.Errorf("list pending failures: %w", err)
	}

	for _, record := range pending {
		if record == nil {
			continue
		}

		lockKey := fmt.Sprintf("lock:sds-rebuild:%s:%s", record.EntityType, record.EntityID)
		lock, err := redislock.AcquireWithRetry(ctx, s.redis, lockKey, s.rebuildLockOptions, rebuildRetryInterval(), s.logger)
		if err != nil {
			continue
		}

		rebuildMarker := RebuildMarkerKey(record.EntityType, record.EntityID)
		if err := s.redis.Set(ctx, rebuildMarker, "1", 30*time.Second).Err(); err != nil {
			s.logger.Warn("set rebuild marker failed", zap.String("entityType", record.EntityType), zap.String("entityID", record.EntityID), zap.Error(err))
		}

		var snapshot map[string]int32
		rebuildErr := func() error {
			defer lock.Release()
			defer func() {
				if delErr := s.redis.Del(ctx, rebuildMarker).Err(); delErr != nil {
					s.logger.Warn("delete rebuild marker failed", zap.String("entityType", record.EntityType), zap.String("entityID", record.EntityID), zap.Error(delErr))
				}
			}()

			var err error
			snapshot, err = s.buildSnapshotFromBitmap(ctx, record.EntityType, record.EntityID)
			if err != nil {
				return err
			}

			sdsKey := SdsKey(record.EntityType, record.EntityID)
			mapHSet := make(map[string]any, len(snapshot))
			for k, v := range snapshot {
				mapHSet[k] = v
			}
			if err := s.redis.HSet(ctx, sdsKey, mapHSet).Err(); err != nil {
				return err
			}
			return nil
		}()

		if rebuildErr != nil {
			if err := s.failureRecorder.UpdateStatus(ctx, record.ID, "failed", rebuildErr.Error()); err != nil {
				s.logger.Warn("update failure status failed", zap.Uint64("id", record.ID), zap.Error(err))
			}
		} else {
			if err := s.failureRecorder.UpdateStatus(ctx, record.ID, "recovered", ""); err != nil {
				s.logger.Warn("update failure status failed", zap.Uint64("id", record.ID), zap.Error(err))
			}
		}
	}

	return nil
}
