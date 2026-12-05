package bootstrap

import (
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/storage"
	"github.com/zhiguang/app/pkg/config"
)

func initStorage(cfg *config.Config, logger *zap.Logger) *storage.S3Storage {
	if !isOptionalEnabled(cfg.S3.Enabled) || cfg.S3.Endpoint == "" {
		return nil
	}
	svc, err := storage.NewS3Storage(cfg.S3)
	if err != nil {
		logger.Warn("initialize S3 storage", zap.Error(err))
		return nil
	}
	return svc
}

// isOptionalEnabled treats an unset flag as enabled.
func isOptionalEnabled(enabled *bool) bool {
	return enabled == nil || *enabled
}
