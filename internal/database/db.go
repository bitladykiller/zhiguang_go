// Package database opens MySQL and Redis connections.
package database

import (
	"context"
	"fmt"
	"time"

	"database/sql"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/zhiguang/app/pkg/config"
)

// NewDB opens GORM over the application's MySQL connection pool.
func NewDB(cfg *config.DatabaseConfig, logger *zap.Logger) (*gorm.DB, *sql.DB, error) {
	pool, err := sql.Open("mysql", cfg.DSN())
	if err != nil {
		return nil, nil, err
	}
	pool.SetMaxOpenConns(cfg.MaxOpenConns)
	pool.SetMaxIdleConns(cfg.MaxIdleConns)
	pool.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)
	if cfg.ConnMaxIdleTime > 0 {
		pool.SetConnMaxIdleTime(time.Duration(cfg.ConnMaxIdleTime) * time.Second)
	}
	orm, err := gorm.Open(mysql.New(mysql.Config{Conn: pool, SkipInitializeWithVersion: true}), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent), SkipDefaultTransaction: true})
	if err != nil {
		if closeErr := pool.Close(); closeErr != nil {
			logger.Warn("close mysql connection pool", zap.Error(closeErr))
		}
		return nil, nil, err
	}
	return orm, pool, nil
}

// NewRedisClient connects to Redis and checks startup readiness.
func NewRedisClient(cfg *config.RedisConfig, logger *zap.Logger) (*redis.Client, error) {
	client := NewLazyRedisClient(cfg)
	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		client.Close()
		logger.Error("redis ping failed", zap.Error(err))
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return client, nil
}

// NewLazyRedisClient lets an optional cache recover without restarting the application.
func NewLazyRedisClient(cfg *config.RedisConfig) *redis.Client {
	opts := &redis.Options{
		Addr:                  cfg.Addr(),
		Password:              cfg.Password,
		DB:                    cfg.DB,
		PoolSize:              cfg.PoolSize,
		ContextTimeoutEnabled: true,
	}

	// 设置超时和重试参数
	if cfg.DialTimeoutMs > 0 {
		opts.DialTimeout = time.Duration(cfg.DialTimeoutMs) * time.Millisecond
	}
	if cfg.ReadTimeoutMs > 0 {
		opts.ReadTimeout = time.Duration(cfg.ReadTimeoutMs) * time.Millisecond
	}
	if cfg.WriteTimeoutMs > 0 {
		opts.WriteTimeout = time.Duration(cfg.WriteTimeoutMs) * time.Millisecond
	}
	if cfg.MinIdleConns > 0 {
		opts.MinIdleConns = cfg.MinIdleConns
	}
	if cfg.MaxRetries > 0 {
		opts.MaxRetries = cfg.MaxRetries
	}
	if cfg.ConnMaxLifetime > 0 {
		opts.ConnMaxLifetime = time.Duration(cfg.ConnMaxLifetime) * time.Second
	}
	if sentinel := cfg.Sentinel; sentinel.MasterName != "" {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName: sentinel.MasterName, SentinelAddrs: sentinel.Addrs,
			SentinelUsername: sentinel.Username, SentinelPassword: sentinel.Password,
			Password: opts.Password, DB: opts.DB, PoolSize: opts.PoolSize,
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled,
			DialTimeout:           opts.DialTimeout, ReadTimeout: opts.ReadTimeout, WriteTimeout: opts.WriteTimeout,
			MinIdleConns: opts.MinIdleConns, MaxRetries: opts.MaxRetries, ConnMaxLifetime: opts.ConnMaxLifetime,
		})
	}

	return redis.NewClient(opts)
}

// NewRedisClientOrDie 创建 Redis 客户端，Ping 失败时不返回 error 而是 warn 降级返回 client。
// 用于不需要强制依赖 Redis 的模块（如缓存加速）。
func NewRedisClientOrDie(cfg *config.RedisConfig, logger *zap.Logger) *redis.Client {
	opts := &redis.Options{
		Addr:     cfg.Addr(),
		Password: cfg.Password,
		DB:       cfg.DB,
		PoolSize: cfg.PoolSize,
	}

	if cfg.DialTimeoutMs > 0 {
		opts.DialTimeout = time.Duration(cfg.DialTimeoutMs) * time.Millisecond
	}
	if cfg.ReadTimeoutMs > 0 {
		opts.ReadTimeout = time.Duration(cfg.ReadTimeoutMs) * time.Millisecond
	}
	if cfg.WriteTimeoutMs > 0 {
		opts.WriteTimeout = time.Duration(cfg.WriteTimeoutMs) * time.Millisecond
	}
	if cfg.MinIdleConns > 0 {
		opts.MinIdleConns = cfg.MinIdleConns
	}
	if cfg.MaxRetries > 0 {
		opts.MaxRetries = cfg.MaxRetries
	}
	if cfg.ConnMaxLifetime > 0 {
		opts.ConnMaxLifetime = time.Duration(cfg.ConnMaxLifetime) * time.Second
	}

	client := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		client.Close()
		logger.Error("redis ping failed at startup, service may degrade silently", zap.String("addr", cfg.Addr()), zap.Error(err))
		return nil
	}
	return client
}
