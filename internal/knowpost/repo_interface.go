package knowpost

import (
	"context"

	"gorm.io/gorm"
)

// Repo 是数据访问接口，使 Service 和 FeedService 可被 mock。
type Repo interface {
	InsertDraft(ctx context.Context, post *KnowPost) error
	SaveContent(ctx context.Context, id, creatorID uint64, body string) (bool, error)
	UpdateMetadata(ctx context.Context, post *KnowPost) (int64, error)
	Publish(ctx context.Context, id, creatorID uint64) (int64, error)
	UpdateTop(ctx context.Context, id, creatorID uint64, isTop bool) (int64, error)
	UpdateVisibility(ctx context.Context, id, creatorID uint64, visible KnowPostVisibility) (int64, error)
	SoftDelete(ctx context.Context, id, creatorID uint64) (int64, error)
	FindDetailByID(ctx context.Context, id uint64) (*KnowPostDetailRow, error)
	ListFeedPublic(ctx context.Context, window feedWindow) ([]KnowPostFeedRow, error)
	ListMyPublished(ctx context.Context, userID uint64, window feedWindow) ([]KnowPostFeedRow, error)
	FindByIDs(ctx context.Context, ids []uint64) ([]KnowPostFeedRow, error)
	FindFeedRowsByIDs(ctx context.Context, ids []uint64, visibilities []KnowPostVisibility) ([]KnowPostFeedRow, error)
	// ListIDsForBloom 按 id 游标扫描未删除知文，供详情 Bloom 预热。
	ListIDsForBloom(ctx context.Context, lastID uint64, limit int) ([]uint64, error)
	WithDB(db *gorm.DB) Repo
}

// 编译期断言：*KnowPostRepository 实现了 Repo。
var _ Repo = (*KnowPostRepository)(nil)
