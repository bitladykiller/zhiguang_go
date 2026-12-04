package bootstrap

import (
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/relation"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/idgen"
)

// initRelation 创建关系模块的完整服务栈。
func initRelation(
	db *sqlx.DB,
	redisClient *redis.Client,
	idGen *idgen.SnowflakeGenerator,
	logger *zap.Logger,
	relCfg *config.RelationConfig,
) (*relation.RelationHandler, *relation.RelationService) {
	relSvc := relation.NewRelationService(db, redisClient, idGen, logger, relCfg, nil)
	relHandler := relation.NewRelationHandler(relSvc)
	return relHandler, relSvc
}
