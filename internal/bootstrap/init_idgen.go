package bootstrap

import (
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/idgen"
)

// initIDGenerator 创建雪花算法 ID 生成器。
func initIDGenerator(cfg *config.Config, logger *zap.Logger) (*idgen.SnowflakeGenerator, error) {
	idGen, err := idgen.NewSnowflakeGenerator(&cfg.IDGenerator)
	if err != nil {
		return nil, err
	}
	logger.Info("雪花 ID 生成器已初始化",
		zap.Int("machine_id", idGen.MachineID()),
		zap.Int("worker_id", idGen.WorkerID()),
		zap.Int64("node_id", idGen.NodeID()),
	)
	return idGen, nil
}
