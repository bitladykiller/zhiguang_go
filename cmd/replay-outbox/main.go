package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/database"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/internal/relation"
	"github.com/zhiguang/app/internal/search"
	"github.com/zhiguang/app/pkg/config"
)

func main() {
	configPath := flag.String("config", "config/config.yaml", "configuration file")
	group := flag.String("group", "", "consumer group")
	partition := flag.Int("partition", -1, "Kafka partition")
	offset := flag.Int64("offset", -1, "Kafka offset")
	flag.Parse()
	if *group == "" || *partition < 0 || *offset < 0 {
		flag.Usage()
		os.Exit(2)
	}

	if err := replay(*configPath, *group, *partition, *offset); err != nil {
		log.Fatal(err)
	}
}

func replay(configPath, group string, partition int, offset int64) error {
	switch group {
	case outbox.RelationOutboxConsumerGroup, outbox.SearchOutboxConsumerGroup:
	default:
		return fmt.Errorf("unsupported consumer group %q", group)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		return err
	}
	cfg.ApplyDefaults()
	// Replay holds one connection while a handler may query on another.
	if cfg.Database.MaxOpenConns == 1 {
		cfg.Database.MaxOpenConns = 2
	}
	logger := zap.NewNop()
	db, dbPool, err := database.NewDB(&cfg.Database, logger)
	if err != nil {
		return err
	}
	defer func() { _ = dbPool.Close() }()

	var handler outbox.RowHandler
	switch group {
	case outbox.SearchOutboxConsumerGroup:
		handler = search.ReplayRowHandler(db)
	case outbox.RelationOutboxConsumerGroup:
		redisConfig := cfg.CounterRedis
		if redisConfig == nil {
			redisConfig = &cfg.Redis
		}
		rdb, err := database.NewRedisClient(redisConfig, logger)
		if err != nil {
			return err
		}
		defer func() { _ = rdb.Close() }()
		handler = &relation.RelationRowHandler{Processor: relation.NewCounterProjection(db, rdb)}
	}

	return outbox.ReplayDeadLetter(ctx, outbox.NewDeadLetterRepository(db), group, outbox.CanalOutboxTopic, partition, offset, handler)
}
