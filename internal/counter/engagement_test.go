package counter

import (
	"sync"
	"sync/atomic"
	"testing"

	"go.uber.org/zap"
)

func TestAtomicEngagementMigratesAndCountsConcurrentUpdates(t *testing.T) {
	rdb, closeRedis := startTestRedis(t)
	defer closeRedis()
	ctx := t.Context()
	for _, uid := range []uint64{7, ChunkSize + 7} {
		if err := rdb.SetBit(ctx, BitmapKey("like", "knowpost", "42", ChunkOf(uid)), int64(BitOf(uid)), 1).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := rdb.HSet(ctx, SdsKey("knowpost", "42"), "like", 99).Err(); err != nil {
		t.Fatal(err)
	}
	svc := NewAtomicCounterService(rdb, nil, zap.NewNop())
	if err := svc.MigrateEngagement(ctx); err != nil {
		t.Fatal(err)
	}
	var writes atomic.Int32
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			changed, err := svc.Like(ctx, 88, "knowpost", "42")
			if err != nil {
				t.Error(err)
			}
			if changed {
				writes.Add(1)
			}
		})
	}
	wg.Wait()
	if writes.Load() != 1 {
		t.Fatalf("changed responses: %d", writes.Load())
	}
	if changed, err := svc.Unlike(ctx, 7, "knowpost", "42"); !changed || err != nil {
		t.Fatalf("unlike changed=%t err=%v", changed, err)
	}
	if err := svc.MigrateEngagement(ctx); err != nil {
		t.Fatal(err)
	}
	counts, err := svc.GetCounts(ctx, "knowpost", "42", []string{"like", "fav"})
	if err != nil || counts["like"] != 2 || counts["fav"] != 0 {
		t.Fatalf("counts=%v err=%v", counts, err)
	}
}
