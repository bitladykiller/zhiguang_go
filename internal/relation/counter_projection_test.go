package relation

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/pkg/testutil"
)

func TestRelationProjectionReplaysCurrentCounts(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()
	p := NewCounterProjection(testutil.GormDB(t, db), rdb)
	ctx := t.Context()
	event := RelationEvent{FromUserID: 1, ToUserID: 2}
	for _, count := range []int64{3, 0, 0} {
		mock.ExpectQuery("SELECT .*COUNT").WithArgs(1, 2).
			WillReturnRows(sqlmock.NewRows([]string{"following", "follower"}).AddRow(count, count))
		if err := p.Process(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	keys := []string{counter.SdsKey("user", "1"), counter.SdsKey("user", "2")}
	if err := refreshCounters.Run(ctx, rdb, keys, 1, 3, 3).Err(); err != nil {
		t.Fatal(err)
	}
	if got := rdb.HGet(ctx, keys[0], "following").Val(); got != "0" {
		t.Fatalf("following=%s, want 0", got)
	}
	if got := rdb.HGet(ctx, keys[1], "follower").Val(); got != "0" {
		t.Fatalf("follower=%s, want 0", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
