package knowpost

import (
	"errors"
	"os"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"github.com/zhiguang/app/pkg/errcode"
)

func TestMySQLPostBodyLifecycle(t *testing.T) {
	dsn := os.Getenv("ZG_CONTENT_TEST_DSN")
	if dsn == "" {
		t.Skip("requires an isolated MySQL database with migrations 001 and 007")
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
	redisClient := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer redisClient.Close()
	ctx := t.Context()
	sqlResult, err := pool.ExecContext(ctx, "INSERT INTO users (nickname) VALUES (?)", "content integration test")
	if err != nil {
		t.Fatal(err)
	}
	userID, err := sqlResult.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	uid := uint64(userID)
	write := NewKnowPostService(db, NewRealSnowflakeForTest(t), redisClient, nil, nil, zap.NewNop(), nil, nil)
	id, err := write.CreateDraft(ctx, uid, "")
	if err != nil {
		t.Fatal(err)
	}
	read := NewKnowPostDetailService(NewKnowPostRepository(db), redisClient, nil, nil, nil, zap.NewNop(), nil)
	var appErr *errcode.AppError
	if err := write.SaveContent(ctx, uid+1, id, "wrong author"); !errors.As(err, &appErr) || appErr.Code != errcode.ErrNotFound.Code {
		t.Fatalf("non-owner save: %v", err)
	}
	for _, body := range []string{"正文第一版", "正文第二版"} {
		if err := write.SaveContent(ctx, uid, id, body); err != nil {
			t.Fatal(err)
		}
		post, err := read.GetDetail(ctx, id, &uid)
		if err != nil || post.Body == nil || *post.Body != body {
			t.Fatalf("detail=%+v err=%v", post, err)
		}
	}
	if err := write.Publish(ctx, uid, id); err != nil {
		t.Fatal(err)
	}
	post, err := read.GetDetail(ctx, id, nil)
	if err != nil || post.Body == nil || *post.Body != "正文第二版" {
		t.Fatalf("published detail=%+v err=%v", post, err)
	}
	var events int64
	err = db.Table("outbox").Where("aggregate_id = ? AND type = ?", id, outboxTypeKnowPostContentUpdated).Count(&events).Error
	if err != nil || events != 2 {
		t.Fatalf("body outbox events=%d err=%v", events, err)
	}
}
