package bootstrap

import (
	"strings"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/messaging"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/internal/relation"
	"github.com/zhiguang/app/internal/search"
	"github.com/zhiguang/app/pkg/config"
)

func initSearch(
	db *gorm.DB,
	redisClient *redis.Client,
	counterSvc *counter.CounterService,
	cfg *config.Config,
	logger *zap.Logger,
) (*search.SearchHandler, *search.IndexWorker, *outbox.Consumer, *outbox.Consumer) {
	searchHandler := search.NewSearchHandler(nil)
	var searchWorker *search.IndexWorker
	var searchOutboxConsumer *outbox.Consumer

	if hasElasticsearchConfig(cfg) {
		searchSvc, err := search.NewSearchService(search.ESConfig{
			URIs:       cfg.Elasticsearch.URIs,
			IndexName:  cfg.Elasticsearch.IndexName,
			MaxRetries: cfg.Elasticsearch.MaxRetries,
		}, counterSvc, logger)
		if err != nil {
			logger.Warn("初始化搜索客户端失败", zap.Error(err))
		} else {
			searchHandler = search.NewSearchHandler(searchSvc)
			searchWorker = search.NewIndexWorker(db, search.NewKnowPostProjector(db, searchSvc, counterSvc, logger), logger)
			if cfg.Canal.Enabled {
				searchOutboxConsumer = outbox.NewConsumer(
					messaging.NewKafkaReaderWithGroup(&cfg.Kafka, outbox.CanalOutboxTopic, outbox.SearchOutboxConsumerGroup),
					&search.SearchRowHandler{Wake: searchWorker.Wake},
					logger,
				)
			}
		}
	} else {
		logger.Warn("搜索服务已禁用: Elasticsearch 配置不完整")
	}

	relationEventProcessor := relation.NewCounterProjection(db, redisClient)
	relationRowHandler := &relation.RelationRowHandler{Processor: relationEventProcessor}
	relationOutboxConsumer := outbox.NewConsumer(
		messaging.NewKafkaReaderWithGroup(&cfg.Kafka, outbox.CanalOutboxTopic, outbox.RelationOutboxConsumerGroup),
		relationRowHandler,
		logger,
	)

	// Persist exhausted deliveries before committing their offsets.
	deadLetters := outbox.NewDeadLetterRepository(db)
	relationOutboxConsumer.SetFailedMessageRecorder(deadLetters)
	if searchOutboxConsumer != nil {
		searchOutboxConsumer.SetFailedMessageRecorder(deadLetters)
	}

	return searchHandler, searchWorker, searchOutboxConsumer, relationOutboxConsumer
}

// hasElasticsearchConfig 检查 Elasticsearch 是否已正确配置。
//
// 检查优先级：
//  1. 显式 disabled（Enabled == false）→ 不启用
//  2. 配置缺失 → 不启用
//  3. 配置完整或 Enabled 为 nil → 启用
func hasElasticsearchConfig(cfg *config.Config) bool {
	if cfg.Elasticsearch.Enabled != nil && !*cfg.Elasticsearch.Enabled {
		return false
	}
	return len(cfg.Elasticsearch.URIs) > 0 && strings.TrimSpace(cfg.Elasticsearch.URIs[0]) != "" &&
		strings.TrimSpace(cfg.Elasticsearch.IndexName) != ""
}
