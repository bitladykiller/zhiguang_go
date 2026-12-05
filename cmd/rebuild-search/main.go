package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/internal/database"
	"github.com/zhiguang/app/internal/search"
	"github.com/zhiguang/app/pkg/config"
)

func main() {
	path := flag.String("config", "config/config.yaml", "configuration file")
	flag.Parse()
	if err := run(*path); err != nil {
		log.Fatal(err)
	}
}

func run(path string) error {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	cfg, err := config.LoadConfig(path)
	if err != nil {
		return err
	}
	cfg.ApplyDefaults()
	if cfg.Database.MaxOpenConns == 1 {
		cfg.Database.MaxOpenConns = 2
	}
	logger := zap.NewNop()
	db, pool, err := database.NewDB(&cfg.Database, logger)
	if err != nil {
		return err
	}
	defer pool.Close()
	svc, err := search.NewSearchService(search.ESConfig{
		URIs: cfg.Elasticsearch.URIs, IndexName: cfg.Elasticsearch.IndexName, MaxRetries: cfg.Elasticsearch.MaxRetries,
	}, nil, logger)
	if err != nil {
		return err
	}
	projector := search.NewKnowPostProjector(db, svc, counter.NewDurableCounterService(db, nil, &cfg.Counter, logger), logger)
	total, err := projector.RebuildSearchIndex(ctx)
	if err == nil {
		log.Printf("rebuilt search index from %d knowposts", total)
	}
	return err
}
