// Package bootstrap 负责应用装配：按依赖顺序初始化配置、存储、各业务模块与后台任务，产出可运行的 App。
package bootstrap

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/cache"
	"github.com/zhiguang/app/internal/canal"
	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/database"
	"github.com/zhiguang/app/internal/discussion"
	"github.com/zhiguang/app/internal/knowpost"
	"github.com/zhiguang/app/internal/messaging"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/internal/server"
	"github.com/zhiguang/app/internal/storage"
	"github.com/zhiguang/app/pkg/config"
	pkgmw "github.com/zhiguang/app/pkg/middleware"
)

func InitializeApp(configPath string) (*server.App, error) {
	logger, err := zap.NewProduction()
	if err != nil {
		return nil, err
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		return nil, err
	}
	cfg.ApplyDefaults()
	if vErr := cfg.Validate(); vErr != nil {
		return nil, vErr
	}

	db, dbPool, err := database.NewDB(&cfg.Database, logger)
	if err != nil {
		return nil, err
	}
	redisClient, err := database.NewRedisClient(&cfg.Redis, logger)
	if err != nil {
		return nil, err
	}
	counterRedis := redisClient
	if cfg.CounterRedis != nil {
		counterRedis = database.NewLazyRedisClient(cfg.CounterRedis)
	}

	if mErr := database.RunMigrations(dbPool, logger); mErr != nil {
		return nil, fmt.Errorf("database migration: %w", mErr)
	}

	hotKeyDetector := cache.NewHotKeyDetector(&cfg.Cache.HotKey, redisClient, logger)

	authHandler, jwtSvc, err := initAuth(db, redisClient, cfg, logger)
	if err != nil {
		return nil, err
	}

	idGen, err := initIDGenerator(cfg, logger)
	if err != nil {
		return nil, err
	}

	counterSvc := counter.NewDurableCounterService(db, counterRedis, &cfg.Counter, logger)
	migrationCtx, cancelMigration := context.WithTimeout(context.Background(), 10*time.Minute)
	err = counterSvc.ImportEngagement(migrationCtx)
	cancelMigration()
	if err != nil {
		return nil, fmt.Errorf("migrate engagement counters: %w", err)
	}
	engagementWriter := &kafka.Writer{
		Addr: kafka.TCP(cfg.Kafka.Brokers...), Topic: counter.EngagementTopic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, BatchTimeout: 2 * time.Millisecond, MaxAttempts: 1,
		WriteTimeout: 500 * time.Millisecond, ReadTimeout: 500 * time.Millisecond,
	}
	counterHandler := counter.NewEngagementHandler(counterSvc, counter.NewEngagementProducer(engagementWriter, logger))

	objectStorage := initStorage(cfg, logger)
	kpHandler, kpSvc, feedSvc := initKnowPost(db, redisClient, hotKeyDetector, cfg, idGen, counterSvc, logger)
	kpSvc.EnableVideos()
	var videos *knowpost.VideoService
	storageHandler := storage.NewStorageHandler(nil)
	if objectStorage != nil {
		storageHandler = storage.NewStorageHandler(objectStorage)
		kpHandler.SetImageStore(objectStorage)
		videos = knowpost.NewVideoService(db, objectStorage, logger)
		kpHandler.SetVideos(videos)
	}
	relHandler, relSvc := initRelation(db, redisClient, idGen, logger, &cfg.Relation)

	searchHandler, searchWorker, searchOutboxConsumer, relationOutboxConsumer := initSearch(db, counterRedis, counterSvc, cfg, logger)

	profileHandler := initProfile(db)
	discussionWorker := discussion.NewWorker(db, logger)

	handlerSet := &server.HandlerSet{
		Auth:       authHandler,
		KnowPost:   kpHandler,
		Discussion: discussion.NewHandler(discussion.NewService(db, idGen)),
		Counter:    counterHandler,
		Relation:   relHandler,
		Search:     searchHandler,
		Storage:    storageHandler,
		Profile:    profileHandler,
	}

	if cfg.Server.RateLimit.Enabled {
		rateLimiter := pkgmw.NewRateLimiter(redisClient, cfg.Server.RateLimit, logger)
		handlerSet.RateLimiter = rateLimiter
	}

	healthChecker := server.NewHealthChecker(dbPool, redisClient, counterRedis)
	router := server.NewRouter(handlerSet, logger, jwtSvc, healthChecker, cfg)

	backgroundRunners := make([]server.BackgroundRunner, 0, 5)
	backgroundRunners = append(backgroundRunners, discussionWorker)
	backgroundRunners = append(backgroundRunners, &hotKeyRunner{d: hotKeyDetector}, counter.NewEngagementConsumer(cfg.Kafka.Brokers, counterSvc))
	if videos != nil {
		backgroundRunners = append(backgroundRunners, videos)
	}
	if searchWorker != nil {
		backgroundRunners = append(backgroundRunners, searchWorker)
	}

	// outbox 表清理：标准部署下 Canal 只读 binlog、从不删行，
	// 没有清理任务时该表只增不减（每次发帖/关注都插一行）。详见 outbox.Cleaner。
	if cleaner := outbox.NewCleaner(db, outbox.CleanerConfig{}, logger); cleaner != nil {
		backgroundRunners = append(backgroundRunners, cleaner)
	}

	if cfg.Canal.Enabled {
		commentConsumer := outbox.NewConsumer(
			messaging.GroupReaderConfig(&cfg.Kafka, outbox.CanalOutboxTopic, "comment-notifications", kafka.LastOffset),
			discussionWorker, logger,
		)
		commentConsumer.SetFailedMessageRecorder(outbox.NewDeadLetterRepository(db))
		backgroundRunners = append(backgroundRunners, commentConsumer)
		fanoutSvc, timeline, fanoutConsumer := initFanout(redisClient, relSvc, counterSvc, cfg, logger)
		if fanoutConsumer != nil {
			feedSvc.SetHomeTimeline(timeline)
			relSvc.SetFanoutHooks(fanoutSvc)
			fanoutConsumer.SetFailedMessageRecorder(outbox.NewDeadLetterRepository(db))
			backgroundRunners = append(backgroundRunners, fanoutConsumer)
		}
		if !cfg.Canal.ExternalBridge {
			writer := messaging.NewTopicWriter(&cfg.Kafka, outbox.CanalOutboxTopic, false)
			backgroundRunners = append(backgroundRunners, canal.NewBridge(&cfg.Canal, writer, logger))
		}
		backgroundRunners = append(backgroundRunners, relationOutboxConsumer)
		if searchOutboxConsumer != nil {
			backgroundRunners = append(backgroundRunners, searchOutboxConsumer)
		}
	} else {
		logger.Info("canal is disabled: Kafka outbox consumers will not start")
	}

	app := server.NewApp(router, cfg, logger, backgroundRunners...)
	// 健康检查在路由装配阶段就已创建，而后台任务列表要到这里才齐备，
	// 因此状态来源在 App 构造完成后回注，让 /health/runners 能反映异步链路存活。
	healthChecker.SetRunnerReporter(app)
	app.AddCleanup(
		func(context.Context) error { return engagementWriter.Close() },
		func(context.Context) error { return redisClient.Close() },
		func(context.Context) error { return dbPool.Close() },
	)
	if counterRedis != redisClient {
		app.AddCleanup(func(context.Context) error { return counterRedis.Close() })
	}
	return app, nil
}
