package bootstrap

import (
	"context"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/messaging"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/internal/relation"
	"github.com/zhiguang/app/internal/search"
	"github.com/zhiguang/app/pkg/config"
)

// initSearch 创建搜索模块的完整服务栈（可选，配置不完整时降级）。
func initSearch(
	ctx context.Context,
	db *sqlx.DB,
	redisClient *redis.Client,
	counterSvc *counter.CounterService,
	cfg *config.Config,
	logger *zap.Logger,
) (*search.SearchHandler, *outbox.Consumer, *outbox.Consumer) {
	var searchSvc *search.SearchService
	var searchOutboxConsumer *outbox.Consumer

	if hasElasticsearchConfig(cfg) {
		var err error
		searchSvc, err = search.NewSearchService(ctx, search.ESConfig{
			URIs:       cfg.Elasticsearch.URIs,
			IndexName:  cfg.Elasticsearch.IndexName,
			MaxRetries: cfg.Elasticsearch.MaxRetries,
		}, counterSvc, logger)
		if err != nil {
			logger.Warn("初始化搜索服务失败（ES 可能不可用）", zap.Error(err))
			searchSvc = nil
		}
	} else {
		logger.Warn("搜索服务已禁用: Elasticsearch 配置不完整")
	}

	searchHandler := search.NewSearchHandler(searchSvc)

	if searchSvc != nil {
		searchProjector := search.NewKnowPostProjector(db, searchSvc, counterSvc, logger)
		searchRowHandler := &search.SearchRowHandler{Projector: searchProjector}
		searchOutboxConsumer = outbox.NewConsumer(
			messaging.NewKafkaReaderWithGroup(&cfg.Kafka, outbox.CanalOutboxTopic, outbox.SearchOutboxConsumerGroup),
			searchRowHandler,
			logger,
		)
	}

	relationEventProcessor := relation.NewEventProcessor(redisClient, counter.NewUserCounter(counterSvc), logger)
	relationRowHandler := &relation.RelationRowHandler{Processor: relationEventProcessor}
	relationOutboxConsumer := outbox.NewConsumer(
		messaging.NewKafkaReaderWithGroup(&cfg.Kafka, outbox.CanalOutboxTopic, outbox.RelationOutboxConsumerGroup),
		relationRowHandler,
		logger,
	)

	// 死信注入：重试耗尽的消息落库而非只剩一行 Warn（补偿入口见 counter_failed_messages）。
	deadLetters := outbox.NewDeadLetterRepository(db)
	relationOutboxConsumer.SetFailedMessageRecorder(deadLetters)
	if searchOutboxConsumer != nil {
		searchOutboxConsumer.SetFailedMessageRecorder(deadLetters)
	}

	return searchHandler, searchOutboxConsumer, relationOutboxConsumer
}

// hasElasticsearchConfig 检查 Elasticsearch 是否已正确配置。
func hasElasticsearchConfig(cfg *config.Config) bool {
	if cfg.Elasticsearch.Enabled != nil && !*cfg.Elasticsearch.Enabled {
		return false
	}
	return len(cfg.Elasticsearch.URIs) > 0 && strings.TrimSpace(cfg.Elasticsearch.URIs[0]) != "" &&
		strings.TrimSpace(cfg.Elasticsearch.IndexName) != ""
}
