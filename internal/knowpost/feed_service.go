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

// maxPublicFeedPage 是公共 Feed 可翻页数上界（防无界 OFFSET 慢查询）。
const maxPublicFeedPage = 1000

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
	repo    Repo
	redis   *redis.Client
	hotKey  *cache.HotKeyDetector
	counter feedEngagement
	logger  *zap.Logger
	cfg     *config.KnowPostFeedCacheConfig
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
	mineL2Base      int
	mineL2Jitter    int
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
		mineL2Base:      fc.L2MineTTLBase,
		mineL2Jitter:    fc.L2MineJitter,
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
	hotKey *cache.HotKeyDetector,
	counter feedEngagement,
	logger *zap.Logger,
	cfg *config.KnowPostFeedCacheConfig,
) *KnowPostFeedService {
	return &KnowPostFeedService{
		repo:    repo,
		redis:   redisClient,
		hotKey:  hotKey,
		counter: counter,
		logger:  logger,
		cfg:     cfg,
	}
}

// ============================================================================
// 获取公共 Feed
// ============================================================================

// GetPublicFeed 缓存首页公共视图，深页直接查询 MySQL。
func (s *KnowPostFeedService) GetPublicFeed(ctx context.Context, page, size int, currentUserID *uint64) (*FeedPageResponse, error) {
	p := s.feedCacheTTLValues()
	page, size = clamp(page, 1, maxPublicFeedPage), clamp(size, 1, p.safeSize)
	load := func(ctx context.Context) (*FeedPageResponse, bool, error) {
		rows, err := s.repo.ListFeedPublic(ctx, size+1, (page-1)*size)
		if err != nil {
			return nil, false, fmt.Errorf("get public feed: list: %w", err)
		}
		more := len(rows) > size
		if more {
			rows = rows[:size]
		}
		return &FeedPageResponse{Items: s.mapRowsToItems(ctx, rows, nil, false), Page: page, Size: size, HasMore: more}, true, nil
	}

	if page != 1 {
		shared, _, err := load(ctx)
		if err != nil {
			return nil, err
		}
		return s.withUserState(ctx, shared, currentUserID), nil
	}

	key := publicFeedPageKey(s.currentPublicFeedVersion(ctx), size)
	cached := cache.ReadThrough[*FeedPageResponse]{
		Redis: s.redis, Logger: s.logger,
		Encode:  func(v *FeedPageResponse) ([]byte, error) { return json.Marshal(v) },
		Decode:  parseJSON[*FeedPageResponse],
		TTL:     func() time.Duration { return time.Duration(p.publicTTLBase+jitterN(p.publicTTLJitter)) * time.Second },
		LockKey: lockKeyFor(key), LockOptions: knowPostLockOptions(), LockRetry: knowPostLockRetryInterval,
	}
	shared, _, err := cached.Get(ctx, key, load)
	if err != nil {
		return nil, err
	}
	return s.withUserState(ctx, shared, currentUserID), nil
}

// withUserState 返回叠加了当前用户点赞/收藏状态的响应副本。
func (s *KnowPostFeedService) withUserState(ctx context.Context, shared *FeedPageResponse, currentUserID *uint64) *FeedPageResponse {
	items := s.enrichItems(ctx, shared.Items, currentUserID)
	if len(items) == 0 {
		items = []FeedItemResponse{}
	}
	return &FeedPageResponse{
		Items:   items,
		Page:    shared.Page,
		Size:    shared.Size,
		HasMore: shared.HasMore,
	}
}

// GetMyPublished 返回当前用户已发布的知文列表（自己的"我的 Feed"）。
func (s *KnowPostFeedService) GetMyPublished(ctx context.Context, userID uint64, page, size int) (*FeedPageResponse, error) {
	p := s.feedCacheTTLValues()
	safeSize := clamp(size, 1, p.safeSize)
	safePage := max(page, 1)
	feedVersion := s.currentMineFeedVersion(ctx, userID)
	key := mineFeedPageKey(userID, safeSize, safePage, feedVersion)

	// 「我的已发布」是整页缓存（更新频率低、数据量有限，碎片化不划算），
	// Redis →锁内回源的编排复用 cache.ReadThrough；本方法只提供键、TTL 与加载器。
	//
	// 与旧实现的两个行为差异（均为改进）：
	//  1. 回源加了分布式锁 + double-check——此前该路径无击穿保护；
	//  2. 返回前统一叠加当前用户的 liked/faved——此前三个列表接口只有部分叠加，
	//     同一字段是否出现取决于走了哪条代码路径。
	cached := &cache.ReadThrough[*FeedPageResponse]{
		Redis:  s.redis,
		Logger: s.logger,
		Encode: func(v *FeedPageResponse) ([]byte, error) { return json.Marshal(v) },
		Decode: parseJSON[*FeedPageResponse],
		TTL: func() time.Duration {
			return time.Duration(p.mineL2Base+jitterN(p.mineL2Jitter)) * time.Second
		},
		LockKey:     lockKeyFor(key),
		LockOptions: knowPostLockOptions(),
		LockRetry:   knowPostLockRetryInterval,
	}

	shared, _, err := cached.Get(ctx, key, func(ctx context.Context) (*FeedPageResponse, bool, error) {
		offset := (safePage - 1) * safeSize
		rows, dbErr := s.repo.ListMyPublished(ctx, userID, safeSize+1, offset)
		if dbErr != nil {
			return nil, false, fmt.Errorf("get my published: list: %w", dbErr)
		}
		hasMore := len(rows) > safeSize
		if hasMore {
			rows = rows[:safeSize]
		}
		items := s.mapRowsToItems(ctx, rows, &userID, true)
		return &FeedPageResponse{Items: items, Page: safePage, Size: safeSize, HasMore: hasMore}, true, nil
	})
	if err != nil {
		return nil, err
	}

	if s.hotKey != nil {
		s.hotKey.Record(key)
	}
	return s.withUserState(ctx, shared, &userID), nil
}

// ============================================================================
// 碎片缓存组装
// ============================================================================

// InvalidateAfterPostMutation switches to fresh shared cache keys after commit.
func (s *KnowPostFeedService) InvalidateAfterPostMutation(ctx context.Context, _, creatorID uint64) {
	if s.redis == nil {
		return
	}
	err := invalidateFeedScript.Run(ctx, s.redis, []string{publicFeedVersionKey, mineFeedVersionKey(creatorID)}).Err()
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
for _, key in ipairs(KEYS) do
  local current = tonumber(redis.call('GET', key)) or 1
  redis.call('SET', key, math.max(1, current) + 1)
end
return 1
`)

// currentPublicFeedVersion 返回公共 Feed 的当前版本号。
func (s *KnowPostFeedService) currentPublicFeedVersion(ctx context.Context) int64 {
	return s.feedVersion(ctx, publicFeedVersionKey)
}

// currentMineFeedVersion 返回指定用户的"我的 Feed"当前版本号。
func (s *KnowPostFeedService) currentMineFeedVersion(ctx context.Context, userID uint64) int64 {
	return s.feedVersion(ctx, mineFeedVersionKey(userID))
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
	ListHomeFeed(ctx context.Context, userID uint64, before time.Time, beforeID uint64, limit int) ([]homeFeedRow, error)
}

func (s *KnowPostFeedService) GetHomeFeed(ctx context.Context, userID uint64, cursor string, size int) (*HomeFeedResponse, error) {
	var before time.Time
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
		before = time.Unix(stamp, 0).UTC()
	}

	repo, ok := s.repo.(homeFeedRepository)
	if !ok {
		return nil, fmt.Errorf("home feed repository is unavailable")
	}
	size = clamp(size, 1, s.feedCacheTTLValues().safeSize)
	rows, err := repo.ListHomeFeed(ctx, userID, before, beforeID, size+1)
	if err != nil {
		return nil, fmt.Errorf("get home feed: %w", err)
	}
	more := len(rows) > size
	if more {
		rows = rows[:size]
	}

	items := make([]KnowPostFeedRow, len(rows))
	for i, row := range rows {
		items[i] = row.KnowPostFeedRow
	}
	shared := &FeedPageResponse{Items: s.mapRowsToItems(ctx, items, nil, false)}
	resp := &HomeFeedResponse{Items: s.withUserState(ctx, shared, &userID).Items, HasMore: more}
	if more {
		last := rows[len(rows)-1]
		resp.NextCursor = fmt.Sprintf("t:%d:%d", last.PublishTime.Unix(), last.ID)
	}
	return resp, nil
}
