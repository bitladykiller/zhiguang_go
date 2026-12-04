package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/database"
	"github.com/zhiguang/app/internal/search"
	"github.com/zhiguang/app/pkg/config"
)

func main() {
	path := flag.String("config", "config/config.yaml", "application config")
	index := flag.String("index", "", "target Elasticsearch index")
	batch := flag.Int("batch", 250, "MySQL page size")
	flag.Parse()

	logger := zap.NewExample()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadConfig(*path)
	if err != nil {
		logger.Fatal("load config", zap.Error(err))
	}
	cfg.ApplyDefaults()
	if *index == "" || *index == cfg.Elasticsearch.IndexName {
		logger.Fatal("specify a separate target index with -index")
	}
	db, err := database.NewDB(&cfg.Database, logger)
	if err != nil {
		logger.Fatal("connect to MySQL", zap.Error(err))
	}
	defer db.Close()

	service, err := search.NewSearchService(ctx, search.ESConfig{
		URIs: cfg.Elasticsearch.URIs, IndexName: *index, MaxRetries: cfg.Elasticsearch.MaxRetries,
	}, nil, logger)
	if err != nil {
		logger.Fatal("connect to search index", zap.Error(err))
	}
	if err := search.NewKnowPostProjector(db, service, nil, logger).Rebuild(ctx, *batch); err != nil {
		logger.Fatal("rebuild search index", zap.Error(err))
	}
	logger.Info("search rebuild complete", zap.String("index", *index))
}
