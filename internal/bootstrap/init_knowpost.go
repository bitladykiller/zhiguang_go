package bootstrap

import (
	"context"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/cache"
	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/knowpost"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/idgen"
)

// initKnowPost 创建知文模块的完整服务栈。
func initKnowPost(
	db *sqlx.DB,
	redisClient *redis.Client,
	hotKeyDetector *cache.HotKeyDetector,
	cfg *config.Config,
	idGen *idgen.SnowflakeGenerator,
	counterSvc *counter.CounterService,
	logger *zap.Logger,
) (*knowpost.KnowPostHandler, *knowpost.KnowPostService, *knowpost.KnowPostFeedService) {

	repo := knowpost.NewKnowPostRepository(db)
	bloom := knowpost.NewDetailBloom(redisClient, &cfg.KnowPost, logger)

	feedSvc := knowpost.NewKnowPostFeedService(repo, redisClient, hotKeyDetector, counterSvc, logger, &cfg.KnowPost.FeedCache)
	detailSvc := knowpost.NewKnowPostDetailService(repo, redisClient, hotKeyDetector, bloom, counterSvc, logger, &cfg.KnowPost)
	kpSvc := knowpost.NewKnowPostService(db, idGen, redisClient, bloom, &cfg.OSS, feedSvc, logger, nil, &cfg.KnowPost)
	kpHandler := knowpost.NewKnowPostHandler(kpSvc, detailSvc, feedSvc)

	// 异步预热详情 Bloom：与空值缓存叠加，冷启动期间 fail-open 不误拦。
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := detailSvc.WarmDetailBloom(ctx); err != nil {
			logger.Warn("warm detail bloom failed", zap.Error(err))
		}
	}()

	return kpHandler, kpSvc, feedSvc
}
