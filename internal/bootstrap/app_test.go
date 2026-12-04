package bootstrap

import (
	"context"
	"testing"

	"github.com/zhiguang/app/internal/cache"
	"github.com/zhiguang/app/pkg/config"
)

func TestHotKeyRunner_Start(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	detector := cache.NewHotKeyDetector(&config.HotKeyConfig{
		BucketSizeSeconds:    6,
		BucketCount:          10,
		FlushIntervalSeconds: 6,
		StatTTLSeconds:       120,
		LevelLow:             5,
		LevelMedium:          20,
		LevelHigh:            50,
		ExtendLowSeconds:     20,
		ExtendMediumSeconds:  60,
		ExtendHighSeconds:    120,
		HotMarkTTLSeconds:    60,
	}, nil, nil)
	r := &hotKeyRunner{d: detector}
	r.Start(ctx)
}

func TestInitializeApp_InvalidConfigPath(t *testing.T) {
	_, err := InitializeApp("nonexistent.yaml")
	if err == nil {
		t.Fatal("expected error for nonexistent config")
	}
}
