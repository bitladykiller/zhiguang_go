package knowpost

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/zhiguang/app/internal/cache"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/jsonutil"
)

// maxLegacyFeedPage bounds the cost of page-number requests.
const maxLegacyFeedPage = 1000

// KnowPostFeedService 读取公共、个人和关注信息流。
//
// TTL / 分页上限统一从 cfg.KnowPost.FeedCache 读取（见 feedCacheTTLValues），
// ApplyDefaults 保证缺省值与历史硬编码常量一致。
// feedEngagement 是 Feed 列表对计数模块的最小依赖（消费侧窄接口，理由见 detailEngagement）。
type feedEngagement interface {
	GetCountsBatch(ctx context.Context, entityType string, entityIDs, metrics []string) (map[string]map[string]int32, error)
	BatchIsLiked(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
	BatchIsFaved(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
}

type KnowPostFeedService struct {
	timeline homeTimeline
	repo     Repo
	redis    *redis.Client
	counter  feedEngagement
	logger   *zap.Logger
	cfg      *config.KnowPostFeedCacheConfig
	miss     *cache.MissPolicy
}

// FeedCacheInvalidator 暴露知文写操作所需的 feed 缓存失效能力。
type FeedCacheInvalidator interface {
	InvalidateAfterPostMutation(ctx context.Context, postID, creatorID uint64)
}

// feedCacheParams 是 Feed 缓存运行时参数快照，来自 cfg 或默认值。
type feedCacheParams struct {
	safeSize        int
	publicTTLBase   int
	publicTTLJitter int
}

// feedCacheTTLValues 返回 Feed 缓存相关 TTL / 分页参数。
//
// 优先使用 cfg（由 bootstrap 注入 &cfg.KnowPost.FeedCache），
// cfg 为 nil 时回退到与 ApplyDefaults 一致的历史默认值，保证单测零配置可跑。
func (s *KnowPostFeedService) feedCacheTTLValues() feedCacheParams {
	var cfgPtr *config.KnowPostFeedCacheConfig
	if s != nil {
		cfgPtr = s.cfg
	}
	// cfg 为 nil 时走与全局装配同一条默认值路径（零值节 + ApplyDefaults），
	// 默认数字只在 pkg/config 一处维护——此前这里有一张手抄回退表，
	// 与 ApplyDefaults 的一致性只能靠注释约定。
	fc := feedCacheConfig(cfgPtr)
	return feedCacheParams{
		safeSize:        fc.SafeSize,
		publicTTLBase:   fc.PublicPageTTLBase,
		publicTTLJitter: fc.PublicPageJitter,
	}
}

// jitterN 返回 [0, n) 的随机偏移；n<=0 时返回 0，避免 rand.Intn(0) panic。
func jitterN(n int) int {
	if n <= 0 {
		return 0
	}
	return rand.Intn(n)
}

// NewKnowPostFeedService 创建 Feed 服务。
func NewKnowPostFeedService(
	repo Repo,
	redisClient *redis.Client,
	counter feedEngagement,
	logger *zap.Logger,
	cfg *config.KnowPostFeedCacheConfig,
) *KnowPostFeedService {
	return &KnowPostFeedService{
		repo:    repo,
		redis:   redisClient,
		counter: counter,
		logger:  logger,
		cfg:     cfg,
		miss:    cache.NewMissPolicy(8),
	}
}

// ============================================================================
// 获取公共 Feed
// ============================================================================

// GetPublicFeed returns public posts in publication order.
func (s *KnowPostFeedService) GetPublicFeed(ctx context.Context, page, size int, currentUserID *uint64, cursor string) (*FeedPageResponse, error) {
	params := s.feedCacheTTLValues()
	page = clamp(page, 1, maxLegacyFeedPage)
	size = clamp(size, 1, params.safeSize)
	before, err := parseFeedCursor(cursor, false)
	if err != nil {
		return nil, err
	}
	if before.id != 0 {
		page = before.page
	}
	key := ""
	if page == 1 && s.redis != nil {
		versions := cache.Versions{Redis: s.redis, Default: 1}
		if version, err := versions.Lookup(ctx, publicFeedVersionKey); err == nil {
			key = publicFeedPageKey(version, size)
		}
	}
	return s.readFeedPage(ctx, page, size, before, currentUserID, false, key,
		time.Duration(params.publicTTLBase+jitterN(params.publicTTLJitter))*time.Second, s.repo.ListFeedPublic)
}

// GetMyPublished returns the viewer's published posts with pinned posts first.
func (s *KnowPostFeedService) GetMyPublished(ctx context.Context, userID uint64, page, size int, cursor string) (*FeedPageResponse, error) {
	params := s.feedCacheTTLValues()
	size = clamp(size, 1, params.safeSize)
	page = clamp(page, 1, maxLegacyFeedPage)
	before, err := parseFeedCursor(cursor, true)
	if err != nil {
		return nil, err
	}
	if before.id != 0 {
		page = before.page
	}
	return s.readFeedPage(ctx, page, size, before, &userID, true, "", 0,
		func(ctx context.Context, window feedWindow) ([]KnowPostFeedRow, error) {
			return s.repo.ListMyPublished(ctx, userID, window)
		})
}

func (s *KnowPostFeedService) readFeedPage(ctx context.Context, page, size int, before feedCursor, userID *uint64, mine bool, key string, ttl time.Duration, list func(context.Context, feedWindow) ([]KnowPostFeedRow, error)) (*FeedPageResponse, error) {
	window := feedWindow{limit: size + 1, before: before}
	if before.id == 0 {
		window.offset = (page - 1) * size
	}
	load := func(ctx context.Context) (*FeedPageResponse, bool, error) {
		rows, err := list(ctx, window)
		if err != nil {
			return nil, false, err
		}
		result := &FeedPageResponse{Page: page, Size: size, HasMore: len(rows) > size}
		if result.HasMore {
			rows = rows[:size]
			result.NextCursor = nextFeedCursor(rows[size-1], page+1, mine)
		}
		result.Items = s.mapRowsToItems(ctx, rows, nil, mine)
		return result, true, nil
	}
	if key == "" {
		release, err := s.miss.Acquire(ctx)
		if err != nil {
			return nil, err
		}
		shared, _, err := load(ctx)
		release()
		if err != nil {
			return nil, err
		}
		return s.withUserState(ctx, shared, userID), nil
	}

	cached := cache.ReadThrough[*FeedPageResponse]{
		Redis: s.redis, Logger: s.logger,
		Encode:  func(v *FeedPageResponse) ([]byte, error) { return json.Marshal(v) },
		Decode:  parseJSON[*FeedPageResponse],
		TTL:     func() time.Duration { return ttl },
		LockKey: lockKeyFor(key), LockOptions: knowPostLockOptions(), LockRetry: knowPostLockRetryInterval,
		Policy: s.miss,
	}
	shared, hit, err := cached.Get(ctx, key, load)
	if err != nil {
		return nil, err
	}
	if hit == cache.HitRedis && s.counter != nil && len(shared.Items) > 0 {
		copyPage := *shared
		copyPage.Items = append([]FeedItemResponse(nil), shared.Items...)
		s.fillFeedCounts(ctx, copyPage.Items)
		shared = &copyPage
	}
	return s.withUserState(ctx, shared, userID), nil
}

func (s *KnowPostFeedService) fillFeedCounts(ctx context.Context, items []FeedItemResponse) {
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}
	counts, err := s.counter.GetCountsBatch(ctx, "knowpost", ids, []string{"like", "fav"})
	if err != nil {
		s.logWarn("feed: refresh counts failed", err)
		return
	}
	for i, item := range items {
		if count, ok := counts[item.ID]; ok {
			items[i].LikeCount = int64(count["like"])
			items[i].FavoriteCount = int64(count["fav"])
		}
	}
}

func (s *KnowPostFeedService) withUserState(ctx context.Context, shared *FeedPageResponse, currentUserID *uint64) *FeedPageResponse {
	result := *shared
	result.Items = s.enrichItems(ctx, shared.Items, currentUserID)
	if len(result.Items) == 0 {
		result.Items = []FeedItemResponse{}
	}
	return &result
}

// InvalidateAfterPostMutation switches to fresh shared cache keys after commit.
func (s *KnowPostFeedService) InvalidateAfterPostMutation(ctx context.Context, _, _ uint64) {
	if s.redis == nil {
		return
	}
	err := invalidateFeedScript.Run(ctx, s.redis, []string{publicFeedVersionKey}).Err()
	if err != nil {
		s.logWarn("failed to invalidate feed caches", err)
	}
}

// mapRowsToItems 将数据库查询结果（KnowPostFeedRow 切片）转换为 FeedItemResponse 切片。
func (s *KnowPostFeedService) mapRowsToItems(ctx context.Context, rows []KnowPostFeedRow, userID *uint64, includeIsTop bool) []FeedItemResponse {
	items := make([]FeedItemResponse, len(rows))

	// 批量获取计数信息
	var countsBatch map[string]map[string]int32
	entityIDs := make([]string, len(rows))
	for i, row := range rows {
		entityIDs[i] = strconv.FormatUint(row.ID, 10)
	}
	if s.counter != nil && len(rows) > 0 {
		var err error
		countsBatch, err = s.counter.GetCountsBatch(ctx, "knowpost", entityIDs, []string{"like", "fav"})
		if err != nil {
			s.logger.Warn("failed to batch get counts for feed items", zap.Error(err))
			countsBatch = nil
		}
	}

	for i, r := range rows {
		tags := jsonutil.ParseStringArray(r.Tags)
		imgs := jsonutil.ParseStringArray(r.ImgUrls)
		var cover *string
		if len(imgs) > 0 {
			cover = &imgs[0]
		}

		eid := entityIDs[i]
		item := FeedItemResponse{
			ID:             eid,
			Title:          r.Title,
			Description:    r.Description,
			CoverImage:     cover,
			Tags:           tags,
			AuthorAvatar:   r.AuthorAvatar,
			AuthorNickname: r.AuthorNickname,
			TagJSON:        r.AuthorTagJSON,
		}

		if countsBatch != nil {
			if c, ok := countsBatch[eid]; ok {
				item.LikeCount = int64(c["like"])
				item.FavoriteCount = int64(c["fav"])
			}
		}

		if includeIsTop {
			isTop := r.IsTop
			item.IsTop = &isTop
		}

		items[i] = item
	}
	return items
}

// enrichItems 为 feed 条目叠加当前用户的点赞/收藏状态。
func (s *KnowPostFeedService) enrichItems(ctx context.Context, items []FeedItemResponse, userID *uint64) []FeedItemResponse {
	if userID == nil || s.counter == nil {
		return items
	}

	itemIDs := make([]string, len(items))
	for i, item := range items {
		itemIDs[i] = item.ID
	}

	likedMap, err := s.counter.BatchIsLiked(ctx, *userID, "knowpost", itemIDs)
	if err != nil {
		s.logWarn("feed: batch is liked failed", err)
	}
	favedMap, favErr := s.counter.BatchIsFaved(ctx, *userID, "knowpost", itemIDs)
	if favErr != nil {
		s.logWarn("feed: batch is faved failed", favErr)
	}

	enriched := make([]FeedItemResponse, len(items))
	for i, item := range items {
		if likedMap != nil {
			if l, ok := likedMap[item.ID]; ok {
				item.Liked = &l
			}
		}
		if favedMap != nil {
			if f, ok := favedMap[item.ID]; ok {
				item.Faved = &f
			}
		}
		enriched[i] = item
	}
	return enriched
}

// batchExtendFeedItemTTLScript 在一次调用内为多个碎片缓存做「只增不减」的 TTL 延长。
func (s *KnowPostFeedService) logWarn(msg string, err error) {
	if s.logger == nil {
		return
	}
	s.logger.Warn(msg, zap.Error(err))
}

// ============================================================================
// 辅助函数
// ============================================================================

// clamp 将一个整数值限制在 [lo, hi] 范围内，用于约束分页 size。
func clamp(v, lo, hi int) int {
	return min(max(v, lo), hi)
}

var invalidateFeedScript = redis.NewScript(`
local current = tonumber(redis.call('GET', KEYS[1])) or 1
return redis.call('SET', KEYS[1], math.max(1, current) + 1)
`)

// currentPublicFeedVersion 返回公共 Feed 的当前版本号。
func (s *KnowPostFeedService) currentPublicFeedVersion(ctx context.Context) int64 {
	return s.feedVersion(ctx, publicFeedVersionKey)
}

// feedVersion 通用的 Feed 版本号读取函数。
func (s *KnowPostFeedService) feedVersion(ctx context.Context, key string) int64 {
	return (&cache.Versions{Redis: s.redis, Default: 1}).Get(ctx, key)
}

// ============================================================================
// 关注流（首页信息流）
// ============================================================================

// homeFeedRepository reads the feed and checks membership in the same query.
type homeFeedRepository interface {
	ListHomeFeed(ctx context.Context, userID uint64, before int64, beforeID uint64, limit int) ([]KnowPostFeedRow, error)
}

type homeTimeline interface {
	HomeTimelinePage(ctx context.Context, userID uint64, cursor string, limit int) ([]uint64, string, bool, error)
}

type homeFeedCandidates interface {
	ListHomeFeedCandidates(ctx context.Context, userID uint64, ids []uint64, before int64, beforeID uint64) ([]KnowPostFeedRow, error)
}

func (s *KnowPostFeedService) SetHomeTimeline(timeline homeTimeline) {
	s.timeline = timeline
}

func (s *KnowPostFeedService) projectedHomePage(ctx context.Context, userID uint64, cursor string, limit int, before int64, beforeID uint64) []KnowPostFeedRow {
	repo, ok := s.repo.(homeFeedCandidates)
	if s.timeline == nil || !ok {
		return nil
	}
	read, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	ids, _, _, err := s.timeline.HomeTimelinePage(read, userID, cursor, limit)
	if err != nil || len(ids) < limit {
		return nil
	}
	rows, err := repo.ListHomeFeedCandidates(read, userID, ids, before, beforeID)
	if err != nil || len(rows) < limit {
		return nil
	}
	return rows
}

func (s *KnowPostFeedService) GetHomeFeed(ctx context.Context, userID uint64, cursor string, size int) (*HomeFeedResponse, error) {
	var before int64
	var beforeID uint64
	if cursor != "" {
		body, prefix := strings.CutPrefix(cursor, "t:")
		seconds, id, split := strings.Cut(body, ":")
		stamp, stampErr := strconv.ParseInt(seconds, 10, 64)
		var idErr error
		beforeID, idErr = strconv.ParseUint(id, 10, 64)
		if !prefix || !split || stampErr != nil || idErr != nil || stamp <= 0 || beforeID == 0 {
			return nil, errcode.ErrBadRequest.WithMsg("invalid feed cursor")
		}
		before = stamp
	}

	repo, ok := s.repo.(homeFeedRepository)
	if !ok {
		return nil, fmt.Errorf("home feed repository is unavailable")
	}
	size = clamp(size, 1, s.feedCacheTTLValues().safeSize)
	release, err := s.miss.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows := s.projectedHomePage(ctx, userID, cursor, size+1, before, beforeID)
	if len(rows) == 0 {
		read, cancel := context.WithTimeout(ctx, time.Second)
		rows, err = repo.ListHomeFeed(read, userID, before, beforeID, size+1)
		cancel()
	}
	release()
	if err != nil {
		return nil, fmt.Errorf("get home feed: %w", err)
	}
	more := len(rows) > size
	if more {
		rows = rows[:size]
	}

	shared := &FeedPageResponse{Items: s.mapRowsToItems(ctx, rows, nil, false)}
	resp := &HomeFeedResponse{Items: s.withUserState(ctx, shared, &userID).Items, HasMore: more}
	if more {
		last := rows[len(rows)-1]
		resp.NextCursor = fmt.Sprintf("t:%d:%d", *last.PublishedUnix, last.ID)
	}
	return resp, nil
}
