package knowpost

import (
	"context"
	"sync"
	"testing"

	"github.com/zhiguang/app/pkg/testutil"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/counter"
	"github.com/zhiguang/app/pkg/config"
)

func strPtr(s string) *string { return &s }

// ============================================================================
// Helpers
// ============================================================================

func newTestFeedService(t *testing.T, srv *miniredis.Miniredis) *KnowPostFeedService {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	return &KnowPostFeedService{
		redis:  rdb,
		logger: zap.NewNop(),
	}
}

// ============================================================================
// clamp / boolToStr
// ============================================================================

func TestClamp(t *testing.T) {
	tests := []struct{ v, lo, hi, want int }{
		{5, 1, 10, 5},
		{0, 1, 10, 1},
		{20, 1, 10, 10},
		{1, 1, 1, 1},
	}
	for _, tc := range tests {
		got := clamp(tc.v, tc.lo, tc.hi)
		if got != tc.want {
			t.Errorf("clamp(%d,%d,%d) = %d, want %d", tc.v, tc.lo, tc.hi, got, tc.want)
		}
	}
}

func TestFeedVersion_KeyExists(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	srv.Set("feed:public:version", "42")

	got := svc.feedVersion(context.Background(), "feed:public:version")
	if got != 42 {
		t.Errorf("feedVersion = %d, want 42", got)
	}
}

func TestFeedVersion_KeyNotExists(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)

	got := svc.feedVersion(context.Background(), "feed:public:version")
	if got != 1 {
		t.Errorf("feedVersion = %d, want 1", got)
	}
}

func TestFeedVersion_NegativeValue(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	srv.Set("feed:public:version", "-5")

	got := svc.feedVersion(context.Background(), "feed:public:version")
	if got != 1 {
		t.Errorf("feedVersion = %d, want 1", got)
	}
}

// ============================================================================
// enrichItems
// ============================================================================

func TestEnrichItems_NilUserID(t *testing.T) {
	svc := &KnowPostFeedService{}
	items := []FeedItemResponse{{ID: "1"}}
	result := svc.enrichItems(context.Background(), items, nil)
	if len(result) != 1 {
		t.Fatalf("expected 1 item, got %d", len(result))
	}
	if result[0].Liked != nil {
		t.Error("Liked should be nil for anonymous user")
	}
}

func TestEnrichItems_WithUser(t *testing.T) {
	userID := uint64(1001)
	svc := &KnowPostFeedService{
		counter: &stubCounter{liked: true, faved: false},
	}
	items := []FeedItemResponse{{ID: "1"}, {ID: "2"}}
	result := svc.enrichItems(context.Background(), items, &userID)
	if len(result) != 2 {
		t.Fatalf("expected 2 items, got %d", len(result))
	}
	if result[0].Liked == nil || !*result[0].Liked {
		t.Error("item 0 should be liked")
	}
	if result[0].Faved == nil || *result[0].Faved {
		t.Error("item 0 should not be faved")
	}
	if result[1].Liked == nil || !*result[1].Liked {
		t.Error("item 1 should be liked")
	}
}

func TestEnrichItems_NilCounter(t *testing.T) {
	userID := uint64(1001)
	svc := &KnowPostFeedService{}
	items := []FeedItemResponse{{ID: "1"}}
	result := svc.enrichItems(context.Background(), items, &userID)
	if len(result) != 1 {
		t.Fatalf("expected 1 item, got %d", len(result))
	}
}

// ============================================================================
// cacheFeedPage
// ============================================================================

// ============================================================================
// mapRowsToItems
// ============================================================================

func TestMapRowsToItems_Basic(t *testing.T) {
	svc := &KnowPostFeedService{}
	rows := []KnowPostFeedRow{
		{
			ID: 1, Title: strPtr("t1"), Description: strPtr("d1"),
			Tags: strPtr(`["go","redis"]`), ImgUrls: strPtr(`["http://img.jpg"]`),
			AuthorNickname: "nick",
		},
		{
			ID: 2, Title: strPtr("t2"),
			AuthorNickname: "nick2",
		},
	}
	items := svc.mapRowsToItems(context.Background(), rows, nil, false)
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}
	if items[0].Title == nil || *items[0].Title != "t1" {
		t.Errorf("item[0].Title = %v, want 't1'", items[0].Title)
	}
	if items[0].CoverImage == nil || *items[0].CoverImage != "http://img.jpg" {
		t.Errorf("item[0].CoverImage = %v, want 'http://img.jpg'", items[0].CoverImage)
	}
	if len(items[0].Tags) != 2 || items[0].Tags[0] != "go" {
		t.Errorf("item[0].Tags = %v, want [go redis]", items[0].Tags)
	}
	if items[1].IsTop != nil {
		t.Error("item[1].IsTop should be nil for public feed")
	}
}

func TestMapRowsToItems_WithIsTop(t *testing.T) {
	svc := &KnowPostFeedService{}
	rows := []KnowPostFeedRow{
		{ID: 1, Title: strPtr("t"), AuthorNickname: "n", IsTop: true},
	}
	items := svc.mapRowsToItems(context.Background(), rows, nil, true)
	if items[0].IsTop == nil || !*items[0].IsTop {
		t.Error("IsTop should be true")
	}
}

func TestMapRowsToItems_WithCounter(t *testing.T) {
	svc := &KnowPostFeedService{
		counter: &stubCounter{},
	}
	// stubCounter.GetCountsBatch returns nil, nil -> no counts applied
	rows := []KnowPostFeedRow{
		{ID: 1, Title: strPtr("t"), AuthorNickname: "n"},
		{ID: 2, Title: strPtr("t2"), AuthorNickname: "n2"},
	}
	items := svc.mapRowsToItems(context.Background(), rows, nil, false)
	if items[0].LikeCount != 0 {
		t.Errorf("LikeCount = %d, want 0", items[0].LikeCount)
	}
	if items[0].FavoriteCount != 0 {
		t.Errorf("FavoriteCount = %d, want 0", items[0].FavoriteCount)
	}
}

// ============================================================================
// recordItemHotKeys（零值 service 不得 panic）
// ============================================================================

func TestNewKnowPostFeedService(t *testing.T) {
	svc := NewKnowPostFeedService(nil, nil, nil, zap.NewNop(), nil)
	if svc == nil {
		t.Fatal("NewKnowPostFeedService returned nil")
	}
	p := svc.feedCacheTTLValues()
	if p.safeSize != 50 {
		t.Fatalf("nil cfg defaults: safeSize=%d", p.safeSize)
	}
}

func TestFeedCacheTTLValues_FromConfig(t *testing.T) {
	svc := &KnowPostFeedService{
		cfg: &config.KnowPostFeedCacheConfig{
			SafeSize:          20,
			PublicPageTTLBase: 3,
			PublicPageJitter:  2,
		},
	}
	p := svc.feedCacheTTLValues()
	if p.safeSize != 20 || p.publicTTLBase != 3 {
		t.Fatalf("unexpected feedCacheParams from cfg: %+v", p)
	}
}

func TestJitterN(t *testing.T) {
	if got := jitterN(0); got != 0 {
		t.Fatalf("jitterN(0)=%d", got)
	}
	if got := jitterN(-1); got != 0 {
		t.Fatalf("jitterN(-1)=%d", got)
	}
	for i := 0; i < 20; i++ {
		got := jitterN(5)
		if got < 0 || got >= 5 {
			t.Fatalf("jitterN(5)=%d out of range", got)
		}
	}
}

func TestFeedService_NilMethodsDontPanic(t *testing.T) {
	svc := &KnowPostFeedService{}
	// these should not panic with nil receiver
	svc.InvalidateAfterPostMutation(context.Background(), 1, 1)
}

// ============================================================================
// InvalidateAfterPostMutation
// ============================================================================

func TestInvalidateAfterPostMutation(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	srv.Set("feed:public:version", "5")

	svc.InvalidateAfterPostMutation(context.Background(), 42, 1001)

	gotPublic, _ := srv.Get("feed:public:version")
	if gotPublic != "6" {
		t.Errorf("public version = %s, want 6", gotPublic)
	}
}

// ============================================================================
// writeFragmentCaches 子方法（测核心 Redis 操作）
// ============================================================================

type stubCounterFailing struct{}

func (s *stubCounterFailing) GetCounts(_ context.Context, _, _ string, _ []string) (map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterFailing) GetCountsBatch(_ context.Context, _ string, _, _ []string) (map[string]map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterFailing) IsLiked(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) IsFaved(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) BatchIsLiked(_ context.Context, _ uint64, _ string, _ []string) (map[string]bool, error) {
	return nil, nil
}
func (s *stubCounterFailing) BatchIsFaved(_ context.Context, _ uint64, _ string, _ []string) (map[string]bool, error) {
	return nil, nil
}
func (s *stubCounterFailing) Fav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) Unfav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) Like(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) Unlike(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterFailing) GetLikers(_ context.Context, _ string, _ uint64, _ string, _ string, _ int) (*counter.LikersResponse, error) {
	return nil, nil
}
func (s *stubCounterFailing) IsLikedAndFaved(_ context.Context, _ uint64, _, _ string) (bool, bool, error) {
	return false, false, nil
}

func TestEnrichItems_CounterFails(t *testing.T) {
	userID := uint64(1)
	svc := &KnowPostFeedService{counter: &stubCounterFailing{}}
	items := []FeedItemResponse{{ID: "1"}}
	result := svc.enrichItems(context.Background(), items, &userID)
	if result[0].Liked != nil || result[0].Faved != nil {
		t.Error("Liked/Faved should be nil when counter fails")
	}
}

type stubCounterReturnsNil struct{}

func (s *stubCounterReturnsNil) GetCounts(_ context.Context, _, _ string, _ []string) (map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterReturnsNil) GetCountsBatch(_ context.Context, _ string, _, _ []string) (map[string]map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterReturnsNil) IsLiked(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) IsFaved(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) BatchIsLiked(_ context.Context, _ uint64, _ string, _ []string) (map[string]bool, error) {
	return nil, nil
}
func (s *stubCounterReturnsNil) BatchIsFaved(_ context.Context, _ uint64, _ string, _ []string) (map[string]bool, error) {
	return nil, nil
}
func (s *stubCounterReturnsNil) Fav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) Unfav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) Like(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) Unlike(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterReturnsNil) GetLikers(_ context.Context, _ string, _ uint64, _ string, _ string, _ int) (*counter.LikersResponse, error) {
	return nil, nil
}
func (s *stubCounterReturnsNil) IsLikedAndFaved(_ context.Context, _ uint64, _, _ string) (bool, bool, error) {
	return false, false, nil
}

func TestEnrichItems_CounterReturnsNil(t *testing.T) {
	userID := uint64(1)
	svc := &KnowPostFeedService{counter: &stubCounterReturnsNil{}}
	items := []FeedItemResponse{{ID: "1"}}
	result := svc.enrichItems(context.Background(), items, &userID)
	if result[0].Liked != nil || result[0].Faved != nil {
		t.Error("Liked/Faved should be nil when counter returns nil")
	}
}

// ============================================================================
// assembleFromCache（简化版：只测不存在的路径）
// ============================================================================

func TestCurrentPublicFeedVersion(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	srv.Set("feed:public:version", "7")
	got := svc.currentPublicFeedVersion(context.Background())
	if got != 7 {
		t.Errorf("currentPublicFeedVersion = %d, want 7", got)
	}
}

// ============================================================================
// 并发测试：mapRowsToItems / enrichItems 并发安全
// ============================================================================

func TestMapRowsToItems_Concurrent(t *testing.T) {
	svc := &KnowPostFeedService{}
	rows := []KnowPostFeedRow{
		{ID: 1, Title: strPtr("t"), AuthorNickname: "n"},
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		svc.mapRowsToItems(context.Background(), rows, nil, false)
	}()
	go func() {
		defer wg.Done()
		svc.mapRowsToItems(context.Background(), rows, nil, false)
	}()
	wg.Wait()
}

// ============================================================================
// GetPublicFeed - 缓存测试
// ============================================================================

type publicFeedTestRepo struct {
	mockRepo
	rows  []KnowPostFeedRow
	calls int
}

func (r *publicFeedTestRepo) ListFeedPublic(_ context.Context, _ feedWindow) ([]KnowPostFeedRow, error) {
	r.calls++
	return r.rows, nil
}

func TestGetPublicFeed_CachesEmptyPageUntilInvalidated(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	repo := &publicFeedTestRepo{}
	svc.repo = repo
	ctx := context.Background()

	for range 2 {
		resp, err := svc.GetPublicFeed(ctx, 1, 10, nil, "")
		if err != nil || resp == nil || resp.Items == nil || len(resp.Items) != 0 || resp.HasMore || resp.Page != 1 || resp.Size != 10 {
			t.Fatalf("empty page = %+v, err = %v", resp, err)
		}
	}
	if repo.calls != 1 {
		t.Fatalf("DB calls = %d, want 1", repo.calls)
	}

	repo.rows = []KnowPostFeedRow{{ID: 1}}
	svc.InvalidateAfterPostMutation(ctx, 1, 42)
	resp, err := svc.GetPublicFeed(ctx, 1, 10, nil, "")
	if err != nil || resp == nil || len(resp.Items) != 1 || resp.Items[0].ID != "1" || repo.calls != 2 {
		t.Fatalf("page after invalidation = %+v, err = %v, DB calls = %d", resp, err, repo.calls)
	}
}

type stubCounterPerUser struct{}

func (s *stubCounterPerUser) GetCounts(_ context.Context, _, _ string, _ []string) (map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterPerUser) GetCountsBatch(_ context.Context, _ string, _, _ []string) (map[string]map[string]int32, error) {
	return nil, nil
}
func (s *stubCounterPerUser) IsLiked(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterPerUser) IsFaved(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}

// BatchIsLiked：用户 1 全部已赞，其余用户全部未赞。
func (s *stubCounterPerUser) BatchIsLiked(_ context.Context, userID uint64, _ string, ids []string) (map[string]bool, error) {
	out := make(map[string]bool, len(ids))
	for _, id := range ids {
		out[id] = userID == 1
	}
	return out, nil
}

// BatchIsFaved：用户 1 全部已收藏，其余用户全部未收藏。
func (s *stubCounterPerUser) BatchIsFaved(_ context.Context, userID uint64, _ string, ids []string) (map[string]bool, error) {
	out := make(map[string]bool, len(ids))
	for _, id := range ids {
		out[id] = userID == 1
	}
	return out, nil
}
func (s *stubCounterPerUser) Fav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterPerUser) Unfav(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterPerUser) Like(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterPerUser) Unlike(_ context.Context, _ uint64, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubCounterPerUser) GetLikers(_ context.Context, _ string, _ uint64, _ string, _ string, _ int) (*counter.LikersResponse, error) {
	return nil, nil
}
func (s *stubCounterPerUser) IsLikedAndFaved(_ context.Context, _ uint64, _, _ string) (bool, bool, error) {
	return false, false, nil
}

// TestPublicFeedRedis_DoesNotLeakUserStateAcrossUsers 回归测试：
// 公共 Feed 的 Redis 碎片缓存键不含用户 ID，是全体用户共享的一份数据。
// 历史缺陷：L2 组装路径把已叠加当前用户 Liked/Faved 的响应直接写进了这份共享缓存，
// 后续命中 Redis 的其他用户会读到前一个用户的点赞收藏状态。
func TestPublicFeedRedis_DoesNotLeakUserStateAcrossUsers(t *testing.T) {
	srv := miniredis.RunT(t)
	svc := newTestFeedService(t, srv)
	svc.counter = &stubCounterPerUser{}

	repo := &publicFeedTestRepo{rows: []KnowPostFeedRow{{ID: 100}}}
	svc.repo = repo
	ctx := context.Background()
	userOne := uint64(1)
	respOne, err := svc.GetPublicFeed(ctx, 1, 10, &userOne, "")
	if err != nil {
		t.Fatal(err)
	}
	if respOne == nil || len(respOne.Items) != 1 {
		t.Fatalf("user 1: unexpected response %+v", respOne)
	}
	if respOne.Items[0].Liked == nil || !*respOne.Items[0].Liked {
		t.Fatal("user 1 should see Liked=true")
	}

	// 用户 2 命中同一份 Redis，必须看到属于自己的状态。
	userTwo := uint64(2)
	respTwo, err := svc.GetPublicFeed(ctx, 1, 10, &userTwo, "")
	if err != nil {
		t.Fatal(err)
	}
	if respTwo == nil || len(respTwo.Items) != 1 {
		t.Fatalf("user 2: unexpected response %+v", respTwo)
	}
	if respTwo.Items[0].Liked == nil || *respTwo.Items[0].Liked {
		t.Errorf("user 2 should see Liked=false, got %v", respTwo.Items[0].Liked)
	}
	if respTwo.Items[0].Faved == nil || *respTwo.Items[0].Faved {
		t.Errorf("user 2 should see Faved=false, got %v", respTwo.Items[0].Faved)
	}

	// 匿名访问不应带任何用户状态。
	respAnon, err := svc.GetPublicFeed(ctx, 1, 10, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if respAnon == nil || len(respAnon.Items) != 1 {
		t.Fatalf("anonymous: unexpected response %+v", respAnon)
	}
	if repo.calls != 1 {
		t.Fatalf("DB calls = %d", repo.calls)
	}
	if respAnon.Items[0].Liked != nil || respAnon.Items[0].Faved != nil {
		t.Error("anonymous request must not carry Liked/Faved")
	}
}

func TestDetailCacheTTLValues_FromConfig(t *testing.T) {
	svc := &KnowPostDetailService{
		cfg: &config.KnowPostConfig{
			DetailCache: config.KnowPostDetailCacheConfig{
				NullTTLBase: 22, NullJitter: 33,
				L2TTLBase: 44, L2Jitter: 55,
				TTLMedium: 77,
			},
		},
	}
	got := svc.detailCacheTTLValues()
	want := detailCacheParams{
		nullBase: 22, nullJitter: 33,
		l2Base: 44, l2Jitter: 55,
		ttlMedium: 77,
	}
	if got != want {
		t.Errorf("detailCacheTTLValues() = %+v, want %+v", got, want)
	}
}

// TestDetailCacheTTLValues_DefaultsMatchConfigSection 验证零配置回退与
// pkg/config 的节级默认值走同一条代码路径（默认值单源）。
func TestDetailCacheTTLValues_DefaultsMatchConfigSection(t *testing.T) {
	var section config.KnowPostDetailCacheConfig
	section.ApplyDefaults()

	got := (&KnowPostDetailService{}).detailCacheTTLValues()
	if got.nullBase != section.NullTTLBase ||
		got.l2Base != section.L2TTLBase || got.ttlMedium != section.TTLMedium {
		t.Errorf("nil-cfg fallback %+v diverged from config section defaults %+v", got, section)
	}
}

func TestHomeFeedUsesCurrentRelationsAndCompositeCursor(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := NewKnowPostRepository(testutil.GormDB(t, db))
	svc := NewKnowPostFeedService(repo, nil, nil, zap.NewNop(), nil)
	const at = 1800000000
	columns := []string{"id", "title", "description", "img_urls", "tags", "published_unix", "author_avatar", "author_nickname", "author_tag_json"}
	query := "FROM following f JOIN LATERAL"
	recent := "SELECT id, creator_id, publish_time"
	mock.ExpectQuery(recent).WithArgs("published", 32, 42, "public", "followers", 2).WillReturnRows(
		sqlmock.NewRows(columns).AddRow(5, nil, nil, nil, nil, at, nil, "author", nil).AddRow(4, nil, nil, nil, nil, at, nil, "author", nil))
	page, err := svc.GetHomeFeed(context.Background(), 42, "", 1)
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != "5" || page.NextCursor != "t:1800000000:5" || !page.HasMore {
		t.Fatalf("first page = %+v, err = %v", page, err)
	}
	mock.ExpectQuery(recent).WithArgs("published", at, at, 5, 32, 42, "public", "followers", 2).
		WillReturnRows(sqlmock.NewRows(columns))
	mock.ExpectQuery(query).WithArgs("published", "public", "followers", at, at, 5, 2, 42, 2).
		WillReturnRows(sqlmock.NewRows(columns).AddRow(4, nil, nil, nil, nil, at, nil, "author", nil))
	page, err = svc.GetHomeFeed(context.Background(), 42, page.NextCursor, 1)
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != "4" || page.HasMore {
		t.Fatalf("second page = %+v, err = %v", page, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

type fixedHomeTimeline []uint64

func (ids fixedHomeTimeline) HomeTimelinePage(context.Context, uint64, string, int) ([]uint64, string, bool, error) {
	return ids, "", true, nil
}

func TestHomeFeedRejectsFullProjectionMissingNewerPost(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	svc := NewKnowPostFeedService(NewKnowPostRepository(testutil.GormDB(t, db)), nil, nil, zap.NewNop(), nil)
	svc.SetHomeTimeline(fixedHomeTimeline{4, 3})
	const at = 1800000000
	mock.ExpectBegin()
	mock.ExpectQuery("p.id IN").WithArgs(42, 4, 3, "published", "public", "followers").
		WillReturnRows(sqlmock.NewRows([]string{"id", "published_unix"}).AddRow(4, at).AddRow(3, at))
	mock.ExpectQuery("p.id NOT IN").WithArgs(42, "published", "public", "followers", at, at, 3, 4, 3).
		WillReturnRows(sqlmock.NewRows([]string{"missing"}).AddRow(true))
	mock.ExpectCommit()
	mock.ExpectQuery("SELECT id, creator_id, publish_time").
		WillReturnRows(sqlmock.NewRows([]string{"id", "published_unix"}).AddRow(5, at).AddRow(4, at))
	page, err := svc.GetHomeFeed(t.Context(), 42, "", 1)
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != "5" || page.NextCursor != "t:1800000000:5" {
		t.Fatalf("fallback page = %+v, err = %v", page, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
