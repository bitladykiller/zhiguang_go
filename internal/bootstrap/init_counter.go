package bootstrap

import (
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/idgen"
)

// initCounter 创建计数器模块的完整服务栈。
func initCounter(
	db *sqlx.DB,
	redisClient *redis.Client,
	idGen *idgen.SnowflakeGenerator,
	cfg *config.Config,
	logger *zap.Logger,
) (*counter.CounterHandler, *counter.CounterService) {
	counterSvc := counter.NewCounterService(
		redisClient,
		nil,
		&cfg.Counter,
		counter.NewCounterFailedMessageRepository(db),
		cfg.Kafka.Topics.CounterEvents,
		idGen,
		logger,
		nil,
	)
	counterSvc.UseAtomicInteractions()
	counterHandler := counter.NewCounterHandler(counterSvc)

	return counterHandler, counterSvc
}
