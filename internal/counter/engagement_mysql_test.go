package counter

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestEngagementKafkaToMySQL(t *testing.T) {
	dsn, broker := os.Getenv("ZG_ENGAGEMENT_E2E_DSN"), os.Getenv("ZG_ENGAGEMENT_TEST_BROKER")
	if dsn == "" || broker == "" {
		t.Skip("requires an isolated MySQL database and Kafka topic")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	logger := zap.NewNop()
	service := NewDurableCounterService(db, nil, nil, logger)
	writer := &kafka.Writer{Addr: kafka.TCP(broker), Topic: EngagementTopic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, BatchTimeout: 2 * time.Millisecond, MaxAttempts: 1}
	defer writer.Close()
	handler := NewEngagementHandler(service, NewEngagementProducer(writer, logger))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		NewEngagementConsumer([]string{broker}, service).Start(ctx)
	}()
	defer func() { cancel(); <-done }()
	body := ToggleRequest{EntityType: "knowpost", EntityID: "4567", OperationID: uuid.NewString()}
	w, c := setupHandlerTest(http.MethodPost, "/counter/like", body, true)
	handler.Like(c)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", w.Code, w.Body)
	}
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		counts, err := service.GetCounts(ctx, "knowpost", "4567", []string{"like"})
		if err == nil && counts["like"] == 1 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Kafka consumer did not persist engagement: %v", err)
		case <-ticker.C:
		}
	}
}

func TestEngagementMySQLCutoverAndReplay(t *testing.T) {
	dsn := os.Getenv("ZG_ENGAGEMENT_TEST_DSN")
	if dsn == "" {
		t.Skip("set ZG_ENGAGEMENT_TEST_DSN to an isolated database with migration 006")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	srv := miniredis.RunT(t)
	cache := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer cache.Close()
	service := NewDurableCounterService(db, cache, nil, zap.NewNop())
	ctx := t.Context()
	if err := cache.SetBit(ctx, BitmapKey("like", "knowpost", "42", 0), 7, 1).Err(); err != nil {
		t.Fatal(err)
	}
	if err := service.ImportEngagement(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.ImportEngagement(ctx); err != nil {
		t.Fatal(err)
	}
	target := EngagementTarget{"knowpost", "42", "like"}
	add := engagementCommand{target, 8, uuid.NewString(), true, 123}
	events := []engagementCommand{add, {target, 7, uuid.NewString(), false, 124}, {target, 8, uuid.NewString(), false, 125}, add, {target, 9, uuid.NewString(), true, 126}}
	messages := make([]kafka.Message, len(events))
	for i, evt := range events {
		body, err := json.Marshal(evt)
		if err != nil {
			t.Fatal(err)
		}
		messages[i] = kafka.Message{Offset: int64(i), Value: body}
	}
	for _, batch := range [][]kafka.Message{messages[:2], messages[2:4], messages[4:], messages} {
		projection, err := service.applyEngagementBatch(ctx, 0, batch)
		if err != nil {
			t.Fatal(err)
		}
		service.cacheEngagementCounts(ctx, projection)
	}
	srv.Close()
	counts, err := service.GetCounts(ctx, "knowpost", "42", []string{"like"})
	if err != nil || counts["like"] != 1 {
		t.Fatalf("counts=%v err=%v", counts, err)
	}
	page, err := service.GetLikers(ctx, "knowpost", 42, "like", "", 20)
	if err != nil || len(page.Items) != 1 || page.Items[0].UserID != 9 {
		t.Fatalf("likers=%+v err=%v", page, err)
	}
	liked, err := service.IsLiked(ctx, 8, "knowpost", "42")
	if err != nil || liked {
		t.Fatalf("duplicate restored cancelled like: %v %v", liked, err)
	}
}
