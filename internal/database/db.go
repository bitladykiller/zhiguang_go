// Package database 提供 MySQL（基于 sqlx）与 Redis（基于 go-redis）的连接工厂。
//
// 这些工厂函数会在启动装配流程（bootstrap.InitializeApp）中被直接调用。
// 连接池参数从 config 中读取，确保与 YAML 配置联动。
//
// 设计决策：
//   - 不使用 ORM，而是用 sqlx 做轻量映射，以获得对 SQL 的完全控制力。
//   - 连接池的三个核心参数（MaxOpenConns、MaxIdleConns、ConnMaxLifetime）
//     都会在 NewDB 中设置，避免走 Go 默认值（默认不限制，可能耗尽数据库连接数）。
//   - Redis 目前只使用一个 DB 实例，后续有压力瓶颈时可以考虑读写分离。
package database

import (
	"context"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/config"
)

// NewDB 根据传入的 DatabaseConfig 创建带连接池配置的 sqlx 数据库连接。
func NewDB(cfg *config.DatabaseConfig, logger *zap.Logger) (*sqlx.DB, error) {
	db, err := sqlx.Open("mysql", cfg.DSN())
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			logger.Warn("failed to close db after ping failure", zap.Error(closeErr))
		}
		return nil, err
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)
	if cfg.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(time.Duration(cfg.ConnMaxIdleTime) * time.Second)
	}

	return db, nil
}

// NewRedisClient 根据给定 RedisConfig 创建 go-redis 客户端。
func NewRedisClient(cfg *config.RedisConfig, logger *zap.Logger) (*redis.Client, error) {
	opts := &redis.Options{
		Addr:     cfg.Addr(),
		Password: cfg.Password,
		DB:       cfg.DB,
		PoolSize: cfg.PoolSize,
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

	client := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		client.Close()
		logger.Error("redis ping failed", zap.Error(err))
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return client, nil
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
