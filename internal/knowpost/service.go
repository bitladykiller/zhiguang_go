package knowpost

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/zhiguang/app/pkg/idgen"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/cache"
	"github.com/zhiguang/app/pkg/config"
)

// parseJSON 泛型 JSON 反序列化辅助函数。
func parseJSON[T any](data []byte) (T, error) {
	var result T
	if err := json.Unmarshal(data, &result); err != nil {
		return result, fmt.Errorf("parse json: unmarshal: %w", err)
	}
	return result, nil
}

// detailLayoutVer 定义知文详情缓存的布局版本号。
const detailLayoutVer = 3

// AuditLogger 定义审计日志接口。
type AuditLogger interface {
	LogAction(ctx context.Context, action string, userID int64, resourceType, resourceID, detail string)
}

// KnowPostService 负责 knowpost 的写路径、详情读取编排以及缓存协同。
// KnowPostService 承载知文的**写路径**：草稿、发布、编辑、删除与写后缓存失效。
//
// 详情读取已拆至 KnowPostDetailService，Feed 读取在 KnowPostFeedService——
// 三者依赖面几乎不相交，拆开后各自内聚（写侧不需要 hotKey/counter，
// 读侧不需要 db/idGen/outbox），构造语义与测试边界都更清晰。
type KnowPostService struct {
	db    *gorm.DB
	repo  Repo
	idGen *idgen.SnowflakeGenerator
	redis *redis.Client
	// bloom：写侧维护存在性过滤器——发布时 ADD、删除时 DEL；nil 表示关闭。
	bloom         *cache.RedisBloom
	feedCache     FeedCacheInvalidator
	logger        *zap.Logger
	auditLog      AuditLogger
	cfg           *config.KnowPostConfig
	videosEnabled bool
}

func (s *KnowPostService) EnableVideos() { s.videosEnabled = true }

const (
	outboxTypeKnowPostContentUpdated    = "KnowPostContentUpdated"
	outboxTypeKnowPostMetadataUpdated   = "KnowPostMetadataUpdated"
	outboxTypeKnowPostPublished         = "KnowPostPublished"
	outboxTypeKnowPostDeleted           = "KnowPostDeleted"
	outboxTypeKnowPostVisibilityUpdated = "KnowPostVisibilityUpdated"
	outboxTypeKnowPostTopUpdated        = "KnowPostTopUpdated"
)

// NewKnowPostService 使用完整依赖创建知文服务实例。
func NewKnowPostService(
	db *gorm.DB,
	idGen *idgen.SnowflakeGenerator,
	redisClient *redis.Client,
	bloom *cache.RedisBloom,
	feedCache FeedCacheInvalidator,
	logger *zap.Logger,
	auditLog AuditLogger,
	cfg *config.KnowPostConfig,
) *KnowPostService {
	if logger == nil {
		logger = zap.L()
	}
	return &KnowPostService{
		db:        db,
		repo:      NewKnowPostRepository(db),
		idGen:     idGen,
		redis:     redisClient,
		bloom:     bloom,
		feedCache: feedCache,
		logger:    logger,
		auditLog:  auditLog,
		cfg:       cfg,
	}
}

// NewDetailBloom 按配置装配第三方 RedisBloom CF 客户端；关闭时返回 nil（不创建适配层）。
// 由 bootstrap 创建一次，同时注入写服务（发布 ADD / 删除 DEL）与详情读服务（EXISTS 预判）。
func NewDetailBloom(redisClient *redis.Client, cfg *config.KnowPostConfig, logger *zap.Logger) *cache.RedisBloom {
	if redisClient == nil || cfg == nil {
		return nil
	}
	dc := cfg.DetailCache
	enabled := true
	if dc.BloomEnabled != nil {
		enabled = *dc.BloomEnabled
	}
	return cache.NewRedisBloom(redisClient, cache.BloomConfig{
		Enabled:           enabled,
		ExpectedItems:     dc.BloomExpectedItems,
		FalsePositiveRate: dc.BloomFalsePositiveRate,
		Key:               dc.BloomKey,
	}, logger)
}
