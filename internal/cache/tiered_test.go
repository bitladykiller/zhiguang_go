package cache

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type payload struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	// Liked 模拟用户维度字段：按不变量它绝不该出现在缓存里。
	Liked bool `json:"liked,omitempty"`
}

func newReadThrough(t *testing.T, srv *miniredis.Miniredis) *ReadThrough[*payload] {
	t.Helper()
	var rdb *redis.Client
	if srv != nil {
		rdb = redis.NewClient(&redis.Options{Addr: srv.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
	}
	return &ReadThrough[*payload]{
		Redis:        rdb,
		Encode:       func(p *payload) ([]byte, error) { return json.Marshal(p) },
		Decode:       func(b []byte) (*payload, error) { var p payload; err := json.Unmarshal(b, &p); return &p, err },
		TTL:          func() time.Duration { return time.Minute },
		NullSentinel: "NULL",
		NullTTL:      func() time.Duration { return 30 * time.Second },
	}
}

func loaderOf(p *payload, calls *atomic.Int32) Loader[*payload] {
	return func(context.Context) (*payload, bool, error) {
		calls.Add(1)
		if p == nil {
			return nil, false, nil
		}
		return p, true, nil
	}
}

// TestReadThrough_LoadThenRedis 验证Redis 命中顺序与回填。
func TestReadThrough_LoadThenRedis(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)

	var calls atomic.Int32
	load := loaderOf(&payload{ID: 1, Name: "a"}, &calls)

	// 首次：Loader 回源
	v, lvl, err := tc.Get(context.Background(), "k1", load)
	if err != nil || lvl != HitLoad || v.ID != 1 {
		t.Fatalf("first get: v=%+v lvl=%v err=%v", v, lvl, err)
	}
	// 第二次：Redis 命中，Loader 不再被调
	if _, lvl, _ = tc.Get(context.Background(), "k1", load); lvl != HitRedis {
		t.Fatalf("second get level = %v, want HitRedis", lvl)
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1", calls.Load())
	}

}

// TestReadThrough_CacheStoresLoaderOutputOnly 验证结构性防串号不变量：
// 调用方在拿到返回值后修改（模拟叠加用户态），缓存内容不受影响。
func TestReadThrough_CacheStoresLoaderOutputOnly(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)

	var calls atomic.Int32
	v, _, err := tc.Get(context.Background(), "k1", loaderOf(&payload{ID: 1, Name: "a"}, &calls))
	if err != nil {
		t.Fatal(err)
	}
	v.Liked = true // 调用方叠加用户态——发生在缓存写入之后

	// Redis 中的字节必须仍是共享视图
	raw, _ := srv.Get("k1")
	var cached payload
	if err := json.Unmarshal([]byte(raw), &cached); err != nil {
		t.Fatalf("unmarshal cached: %v", err)
	}
	if cached.Liked {
		t.Fatal("user-scoped field leaked into the shared cache")
	}

	// 下一个读者拿到的也必须是干净的共享视图
	v2, _, _ := tc.Get(context.Background(), "k1", loaderOf(nil, &calls))
	if v2.Liked {
		t.Fatal("next reader observed another user's state")
	}
}

// TestReadThrough_NullSentinel 验证空值缓存：确认不存在后写哨兵，后续命中不再回源。
func TestReadThrough_NullSentinel(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)

	var calls atomic.Int32
	if _, _, err := tc.Get(context.Background(), "kx", loaderOf(nil, &calls)); !errors.Is(err, ErrNullCached) {
		t.Fatalf("want ErrNullCached, got %v", err)
	}
	if got, _ := srv.Get("kx"); got != "NULL" {
		t.Fatalf("sentinel = %q, want NULL", got)
	}
	if _, _, err := tc.Get(context.Background(), "kx", loaderOf(nil, &calls)); !errors.Is(err, ErrNullCached) {
		t.Fatalf("second: want ErrNullCached, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1 (sentinel must absorb the second read)", calls.Load())
	}
}

// TestReadThrough_PreLoadGate 验证 PreLoad 在缓存未命中后、回源前生效。
func TestReadThrough_PreLoadGate(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)
	gateErr := errors.New("bloom says absent")
	tc.PreLoad = func(context.Context) error { return gateErr }

	var calls atomic.Int32
	if _, _, err := tc.Get(context.Background(), "kg", loaderOf(&payload{ID: 9}, &calls)); !errors.Is(err, gateErr) {
		t.Fatalf("want gate error, got %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("loader must not run when PreLoad rejects")
	}

	// 命中缓存时 PreLoad 不应被调用
	srv.Set("kg", `{"id":9,"name":"x"}`)
	if _, lvl, err := tc.Get(context.Background(), "kg", loaderOf(nil, &calls)); err != nil || lvl != HitRedis {
		t.Fatalf("cached read should bypass PreLoad: lvl=%v err=%v", lvl, err)
	}
}

// TestReadThrough_LoaderErrorWritesNothing 验证加载失败不产生任何缓存写入。
func TestReadThrough_LoaderErrorWritesNothing(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)

	boom := errors.New("db down")
	_, _, err := tc.Get(context.Background(), "ke", func(context.Context) (*payload, bool, error) {
		return nil, false, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("want loader error, got %v", err)
	}
	if srv.Exists("ke") {
		t.Fatal("failed load must not write Redis")
	}
}

// TestReadThrough_CorruptRedisFallsThrough 验证 Redis 解码失败按 miss 回源重建。
func TestReadThrough_CorruptRedisFallsThrough(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)
	srv.Set("kc", "{corrupt")

	var calls atomic.Int32
	v, lvl, err := tc.Get(context.Background(), "kc", loaderOf(&payload{ID: 5, Name: "ok"}, &calls))
	if err != nil || lvl != HitLoad || v.ID != 5 {
		t.Fatalf("corrupt Redis should fall through to loader: v=%+v lvl=%v err=%v", v, lvl, err)
	}
}

// TestReadThrough_WithLock 验证带锁路径正常返回（锁行为本身由 cacheutil 的测试覆盖）。
func TestReadThrough_WithLock(t *testing.T) {
	srv := miniredis.RunT(t)
	tc := newReadThrough(t, srv)
	tc.LockKey = "lock:kl"
	tc.LockRetry = 10 * time.Millisecond

	var calls atomic.Int32
	v, lvl, err := tc.Get(context.Background(), "kl", loaderOf(&payload{ID: 7}, &calls))
	if err != nil || lvl != HitLoad || v.ID != 7 {
		t.Fatalf("locked load: v=%+v lvl=%v err=%v", v, lvl, err)
	}
	// 回填后再次读取走 Redis
	if _, lvl, _ := tc.Get(context.Background(), "kl", loaderOf(nil, &calls)); lvl != HitRedis {
		t.Fatalf("post-load level = %v, want HitRedis", lvl)
	}
}

// TestVersions_LocalCacheAndDrop 验证版本号本地短缓存与写侧作废。

// TestVersions_AlwaysReadsRedis 验证 每次直读 Redis。
func TestVersions_AlwaysReadsRedis(t *testing.T) {
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	defer rdb.Close()

	v := &Versions{Redis: rdb, Default: 1}
	srv.Set("ver:k", "3")
	if got := v.Get(context.Background(), "ver:k"); got != 3 {
		t.Fatalf("got %d, want 3", got)
	}
	srv.Set("ver:k", "4")
	if got := v.Get(context.Background(), "ver:k"); got != 4 {
		t.Fatalf("no local cache means always fresh: got %d, want 4", got)
	}
}
