package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/database"
	"github.com/zhiguang/app/pkg/config"
)

func main() {
	path := flag.String("config", "config/config.yaml", "configuration pointing to the recovery database")
	partition := flag.Int("partition", -1, "engagement topic partition")
	stop := flag.Int64("stop-offset", -1, "exclusive Kafka offset to stop at")
	apply := flag.Bool("apply", false, "apply the range with live workers stopped")
	flag.Parse()
	if err := run(*path, *partition, *stop, *apply); err != nil {
		log.Fatal(err)
	}
}

func run(path string, partition int, stop int64, apply bool) error {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	cfg, err := config.LoadConfig(path)
	if err != nil {
		return err
	}
	cfg.ApplyDefaults()
	logger := zap.NewNop()
	db, pool, err := database.NewDB(&cfg.Database, logger)
	if err != nil {
		return err
	}
	defer pool.Close()
	service := counter.NewDurableCounterService(db, nil, &cfg.Counter, logger)
	plan, err := service.ReplayEngagement(ctx, cfg.Kafka.Brokers, partition, stop, apply)
	if err != nil {
		return err
	}
	fmt.Printf("partition=%d start=%d stop=%d earliest=%d latest=%d kafka_committed=%d applied=%t\n",
		partition, plan.Start, plan.Stop, plan.Earliest, plan.Latest, plan.Committed, apply)
	return nil
}
