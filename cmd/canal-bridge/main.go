package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/canal"
	"github.com/zhiguang/app/internal/messaging"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/pkg/config"
)

func main() {
	path := flag.String("config", "config/config.yaml", "configuration file")
	flag.Parse()
	cfg, err := config.LoadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	cfg.ApplyDefaults()
	if !cfg.Canal.Enabled {
		log.Fatal("canal.enabled must be true")
	}
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = logger.Sync() }()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	writer := messaging.NewTopicWriter(&cfg.Kafka, outbox.CanalOutboxTopic, false)
	canal.NewBridge(&cfg.Canal, writer, logger).Start(ctx)
}
