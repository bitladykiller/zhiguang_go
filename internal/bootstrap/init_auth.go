package bootstrap

import (
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/auth"
	"github.com/zhiguang/app/pkg/config"
)

// initAuth 装配账号鉴权和 JWT 会话管理。
func initAuth(
	db *gorm.DB,
	redisClient *redis.Client,
	cfg *config.Config,
	logger *zap.Logger,
) (*auth.AuthHandler, *auth.JwtService, error) {
	jwtSvc, err := auth.NewJwtService(&cfg.Auth.Jwt)
	if err != nil {
		return nil, nil, err
	}

	tokenStore := auth.NewRedisRefreshTokenStore(redisClient, logger)
	authRepo := auth.NewAuthRepository(db, logger)
	authSvc := auth.NewAuthService(authRepo, jwtSvc, tokenStore, redisClient, &cfg.Auth, logger)
	authHandler := auth.NewAuthHandler(authSvc, jwtSvc)

	return authHandler, jwtSvc, nil
}
