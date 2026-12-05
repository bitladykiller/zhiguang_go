package bootstrap

import (
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/fanout"
	"github.com/zhiguang/app/internal/messaging"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/internal/relation"
	"github.com/zhiguang/app/pkg/config"
)

// initFanout 装配推拉结合的时间线，并复用事务 Outbox 触发写扩散。
// 未配置 Kafka 时省略扩散消费者。
func initFanout(
	redisClient redis.UniversalClient,
	relSvc *relation.RelationService,
	counterSvc *counter.CounterService,
	cfg *config.Config,
	logger *zap.Logger,
) (*fanout.Service, *fanout.TimelineReader, *fanout.Consumer) {
	fanoutCfg := fanoutConfigFrom(cfg)

	var followerCounter fanout.FollowerCounter
	if counterSvc != nil {
		followerCounter = counter.NewUserCounter(counterSvc)
	}

	svc := fanout.NewService(redisClient, relSvc, followerCounter, logger, fanoutCfg)
	reader := fanout.NewTimelineReader(redisClient, relSvc, svc.Celebrities(), logger, fanoutCfg)

	if len(cfg.Kafka.Brokers) == 0 {
		logger.Warn("Kafka 未配置：扩散写路径已禁用，首页信息流将只走拉路")
		return svc, reader, nil
	}

	consumer := fanout.NewConsumer(
		messaging.GroupReaderConfig(&cfg.Kafka, outbox.CanalOutboxTopic, outbox.FanoutConsumerGroup, kafka.LastOffset),
		svc,
		logger,
	)
	return svc, reader, consumer
}

// fanoutConfigFrom 把全局配置映射为扩散参数，未配置的字段回落到默认值。
func fanoutConfigFrom(cfg *config.Config) fanout.Config {
	out := fanout.DefaultConfig()
	if cfg == nil {
		return out
	}
	fc := cfg.Fanout
	if fc.CelebrityThreshold > 0 {
		out.CelebrityThreshold = fc.CelebrityThreshold
	}
	if fc.BatchSize > 0 {
		out.FanoutBatchSize = fc.BatchSize
	}
	if fc.MaxFans > 0 {
		out.FanoutMaxFans = fc.MaxFans
	}
	if fc.TimelineMaxItems > 0 {
		out.TimelineMaxItems = fc.TimelineMaxItems
	}
	if fc.TimelineTTLHours > 0 {
		out.TimelineTTL = time.Duration(fc.TimelineTTLHours) * time.Hour
	}
	if fc.AuthorBoxMaxItems > 0 {
		out.AuthorBoxMaxItems = fc.AuthorBoxMaxItems
	}
	if fc.AuthorBoxTTLHours > 0 {
		out.AuthorBoxTTL = time.Duration(fc.AuthorBoxTTLHours) * time.Hour
	}
	if fc.FollowBackfillLimit >= 0 {
		out.FollowBackfillLimit = fc.FollowBackfillLimit
	}
	if fc.MaxPullAuthors > 0 {
		out.MaxPullAuthors = fc.MaxPullAuthors
	}
	if fc.InboxRefCleanupBatchSize > 0 {
		out.InboxRefCleanupBatchSize = fc.InboxRefCleanupBatchSize
	}
	return out
}
