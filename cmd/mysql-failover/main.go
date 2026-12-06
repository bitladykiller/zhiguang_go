package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/zhiguang/app/internal/mysqlfailover"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "ready" {
		return mysqlfailover.Ready(ctx)
	}
	return mysqlfailover.Run(ctx)
}
