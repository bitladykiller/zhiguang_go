package counter

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/errcode"
)

const EngagementTopic = "engagement-commands-v1"

type EngagementTarget struct {
	EntityType string `json:"entity_type"`
	EntityID   string `json:"entity_id"`
	Metric     string `json:"metric"`
}

type engagementCommand struct {
	EngagementTarget
	UserID      uint64 `json:"user_id"`
	OperationID string `json:"operation_id"`
	Active      bool   `json:"active"`
	Timestamp   int64  `json:"timestamp"`
}

type EngagementProducer struct {
	writer interface {
		WriteMessages(context.Context, ...kafka.Message) error
	}
	logger *zap.Logger
}

func NewEngagementProducer(writer *kafka.Writer, logger *zap.Logger) *EngagementProducer {
	return &EngagementProducer{writer: writer, logger: logger}
}

func (p *EngagementProducer) Submit(ctx context.Context, userID uint64, req ToggleRequest, metric string, active bool) (string, error) {
	target := EngagementTarget{req.EntityType, req.EntityID, metric}
	if !target.valid() {
		return "", errcode.ErrBadRequest.WithMsg("invalid engagement target")
	}
	id := req.OperationID
	if id == "" {
		id = uuid.NewString()
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil {
		return "", errcode.ErrBadRequest.WithMsg("invalid operation_id")
	}
	command := engagementCommand{target, userID, parsed.String(), active, time.Now().Unix()}
	payload, err := json.Marshal(command)
	if err != nil {
		return "", err
	}
	sendCtx, cancel := context.WithTimeout(ctx, 650*time.Millisecond)
	defer cancel()
	// All commands for an entity use the same partition, including both metrics.
	err = p.writer.WriteMessages(sendCtx, kafka.Message{Key: []byte(target.EntityType + ":" + target.EntityID), Value: payload})
	if err != nil {
		p.logger.Warn("engagement acceptance uncertain", zap.Error(err))
		return "", errcode.ErrServiceUnavailable.WithMsg("engagement confirmation unavailable")
	}
	return command.OperationID, nil
}

func (t EngagementTarget) valid() bool {
	return len(t.EntityType) > 0 && len(t.EntityType) <= 64 &&
		!strings.ContainsAny(t.EntityType, ":\x00") &&
		strings.IndexFunc(t.EntityType, func(r rune) bool { return r > 127 }) == -1 &&
		len(t.EntityID) > 0 && len([]rune(t.EntityID)) <= 128 && !strings.ContainsAny(t.EntityID, ":\x00") &&
		(t.Metric == "like" || t.Metric == "fav")
}

func decodeEngagement(msg kafka.Message) (engagementCommand, error) {
	var command engagementCommand
	if err := json.Unmarshal(msg.Value, &command); err != nil {
		return command, err
	}
	id, err := uuid.Parse(command.OperationID)
	if err != nil || id == uuid.Nil || command.UserID == 0 || !command.EngagementTarget.valid() || command.Timestamp <= 0 {
		return command, fmt.Errorf("invalid engagement command at partition %d offset %d", msg.Partition, msg.Offset)
	}
	command.OperationID = id.String()
	return command, nil
}
