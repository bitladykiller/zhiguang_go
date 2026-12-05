package knowpost

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

// knowPostUpdateFields 是 UpdateMetadata 使用的字段白名单。
// 仅当字段名在此 map 中存在时才会被拼接到 SQL SET 子句，防止注入。
var knowPostUpdateFields = map[string]string{
	"title":       "title",
	"tag_id":      "tag_id",
	"tags":        "tags",
	"img_urls":    "img_urls",
	"visible":     "visible",
	"description": "description",
	"is_top":      "is_top",
}

// KnowPostRepository 封装 know_posts 相关的全部数据库操作。
// 仓储可绑定到普通连接或事务。
type KnowPostRepository struct {
	db *gorm.DB
}

// NewKnowPostRepository 创建 KnowPostRepository 实例。
func NewKnowPostRepository(db *gorm.DB) *KnowPostRepository {
	return &KnowPostRepository{db: db}
}

// WithDB binds a repository to the supplied database or transaction.
func (r *KnowPostRepository) WithDB(db *gorm.DB) Repo {
	return &KnowPostRepository{db: db}
}

// InsertDraft 插入知文草稿。
func (r *KnowPostRepository) InsertDraft(ctx context.Context, post *KnowPost) error {
	err := r.db.WithContext(ctx).Exec(`
INSERT INTO know_posts (
    id, tag_id, tags, title, description, content_url, content_object_key, content_etag, content_size, content_sha256,
    creator_id, is_top, type, visible, img_urls, video_url, status, create_time, update_time, publish_time
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
)`, post.ID, post.TagID, post.Tags, post.Title, post.Description, post.ContentURL, post.ContentObjectKey, post.ContentEtag, post.ContentSize, post.ContentSha256, post.CreatorID, post.IsTop, post.Type, post.Visible, post.ImgUrls, post.VideoURL, post.Status, post.CreateTime, post.UpdateTime, post.PublishTime).Error
	if err != nil {
		return fmt.Errorf("insert draft: %w", err)
	}
	return nil
}

// SaveContent runs inside the same transaction as the publication metadata and outbox write.
func (r *KnowPostRepository) SaveContent(ctx context.Context, id, creatorID uint64, body string) (bool, error) {
	db := r.db.WithContext(ctx)
	var owner uint64
	err := db.Raw("SELECT creator_id FROM know_posts WHERE id = ? AND status <> ? FOR UPDATE", id, KnowPostStatusDeleted).Row().Scan(&owner)
	if err == sql.ErrNoRows || (err == nil && owner != creatorID) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	err = db.Exec(`INSERT INTO know_post_contents (post_id, body) VALUES (?, ?) AS incoming
ON DUPLICATE KEY UPDATE body = incoming.body`, id, body).Error
	return err == nil, err
}

// UpdateMetadata 动态构建 SET 子句，仅更新非零/非空字段。
func (r *KnowPostRepository) UpdateMetadata(ctx context.Context, post *KnowPost) (int64, error) {
	// 先收集「哪些字段要更新」，再统一过白名单并拼 SET 子句。
	// 之前每个字段重复一遍「判空→查白名单→append×2」四行；收集与拼接分离后，
	// 白名单校验只写一处，新增字段只需加一行收集逻辑。
	type fieldUpdate struct {
		column string
		value  interface{}
	}
	var updates []fieldUpdate
	if post.Title != nil {
		updates = append(updates, fieldUpdate{"title", *post.Title})
	}
	if post.TagID != nil {
		updates = append(updates, fieldUpdate{"tag_id", *post.TagID})
	}
	if post.Tags != nil {
		updates = append(updates, fieldUpdate{"tags", *post.Tags})
	}
	if post.ImgUrls != nil {
		updates = append(updates, fieldUpdate{"img_urls", *post.ImgUrls})
	}
	if post.Visible != "" {
		updates = append(updates, fieldUpdate{"visible", post.Visible})
	}
	if post.Description != nil {
		updates = append(updates, fieldUpdate{"description", *post.Description})
	}
	if post.IsTop {
		updates = append(updates, fieldUpdate{"is_top", 1})
	}

	sets := []string{"update_time = ?"}
	args := []interface{}{time.Now()}
	for _, u := range updates {
		if _, ok := knowPostUpdateFields[u.column]; !ok {
			return 0, fmt.Errorf("unknown field: %s", u.column)
		}
		sets = append(sets, u.column+" = ?")
		args = append(args, u.value)
	}

	args = append(args, post.ID, post.CreatorID)
	result := r.db.WithContext(ctx).Exec("UPDATE know_posts SET "+strings.Join(sets, ", ")+" WHERE id = ? AND creator_id = ?",
		args...,
	)
	if result.Error != nil {
		return 0, fmt.Errorf("update metadata: %w", result.Error)
	}
	return result.RowsAffected, nil
}

// Publish 草稿→已发布，WHERE 含 AND status = 'draft' 防止重复发布。
func (r *KnowPostRepository) Publish(ctx context.Context, id, creatorID uint64) (int64, error) {
	now := time.Now()
	result := r.db.WithContext(ctx).Exec("UPDATE know_posts SET status = ?, publish_time = ?, update_time = ? WHERE id = ? AND creator_id = ? AND status = ?",
		KnowPostStatusPublished, now, now, id, creatorID, KnowPostStatusDraft,
	)
	if result.Error != nil {
		return 0, fmt.Errorf("publish: %w", result.Error)
	}
	return result.RowsAffected, nil
}

// UpdateTop 更新置顶标记。
func (r *KnowPostRepository) UpdateTop(ctx context.Context, id, creatorID uint64, isTop bool) (int64, error) {
	topVal := 0
	if isTop {
		topVal = 1
	}
	result := r.db.WithContext(ctx).Exec("UPDATE know_posts SET is_top = ?, update_time = ? WHERE id = ? AND creator_id = ?",
		topVal, time.Now(), id, creatorID,
	)
	if result.Error != nil {
		return 0, fmt.Errorf("update top: %w", result.Error)
	}
	return result.RowsAffected, nil
}

// UpdateVisibility 更新可见性。
func (r *KnowPostRepository) UpdateVisibility(ctx context.Context, id, creatorID uint64, visible KnowPostVisibility) (int64, error) {
	result := r.db.WithContext(ctx).Exec("UPDATE know_posts SET visible = ?, update_time = ? WHERE id = ? AND creator_id = ?",
		visible, time.Now(), id, creatorID,
	)
	if result.Error != nil {
		return 0, fmt.Errorf("update visibility: %w", result.Error)
	}
	return result.RowsAffected, nil
}

// SoftDelete 软删除（status → "deleted"）。
func (r *KnowPostRepository) SoftDelete(ctx context.Context, id, creatorID uint64) (int64, error) {
	result := r.db.WithContext(ctx).Exec("UPDATE know_posts SET status = ?, update_time = ? WHERE id = ? AND creator_id = ?",
		KnowPostStatusDeleted, time.Now(), id, creatorID,
	)
	if result.Error != nil {
		return 0, fmt.Errorf("soft delete: %w", result.Error)
	}
	return result.RowsAffected, nil
}

// FindDetailByID 查询详情，LEFT JOIN users 获取作者信息。
func (r *KnowPostRepository) FindDetailByID(ctx context.Context, id uint64) (*KnowPostDetailRow, error) {
	var row KnowPostDetailRow
	err := r.db.WithContext(ctx).Raw(`
SELECT
    know_posts.id,
    know_posts.title,
    know_posts.description,
    know_posts.content_url,
    know_post_contents.body AS body,
    know_posts.img_urls,
    know_posts.tags,
    know_posts.creator_id,
    know_posts.is_top,
    know_posts.visible,
    know_posts.type,
    know_posts.status,
    know_posts.publish_time,
    users.avatar AS author_avatar,
    users.nickname AS author_nickname,
    users.tags_json AS author_tag_json
FROM know_posts
LEFT JOIN know_post_contents ON know_posts.id = know_post_contents.post_id
LEFT JOIN users ON know_posts.creator_id = users.id
WHERE know_posts.id = ?
`, id).Take(&row).Error
	if err != nil {
		return nil, fmt.Errorf("find detail by id: %w", err)
	}
	return &row, nil
}

// FindByIDs 根据 ID 批量查询已发布的公开知文，返回 FeedRow。
func (r *KnowPostRepository) FindByIDs(ctx context.Context, ids []uint64) ([]KnowPostFeedRow, error) {
	return r.FindFeedRowsByIDs(ctx, ids, []KnowPostVisibility{KnowPostVisibilityPublic})
}

// FindFeedRowsByIDs 按 ID 批量取 Feed 行，可见性档位由调用方按场景给定。
func (r *KnowPostRepository) FindFeedRowsByIDs(ctx context.Context, ids []uint64, visibilities []KnowPostVisibility) ([]KnowPostFeedRow, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(visibilities) == 0 {
		visibilities = []KnowPostVisibility{KnowPostVisibilityPublic}
	}
	var rows []KnowPostFeedRow
	err := r.db.WithContext(ctx).Raw(`
SELECT
    know_posts.id,
    know_posts.title,
    know_posts.description,
    know_posts.img_urls,
    know_posts.tags,
    users.avatar AS author_avatar,
    users.nickname AS author_nickname,
    users.tags_json AS author_tag_json
FROM know_posts
LEFT JOIN users ON know_posts.creator_id = users.id
WHERE know_posts.id IN (?)
  AND know_posts.status = ?
  AND know_posts.visible IN (?)
ORDER BY know_posts.publish_time DESC
`, ids, KnowPostStatusPublished, visibilities).Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("find by ids: %w", err)
	}
	return rows, nil
}

// ListFeedPublic lists public posts in publication order.
func (r *KnowPostRepository) ListFeedPublic(ctx context.Context, window feedWindow) ([]KnowPostFeedRow, error) {
	where := "status = ? AND visible = ?"
	args := []any{KnowPostStatusPublished, KnowPostVisibilityPublic}
	switch {
	case window.before.id == 0:
	case window.before.time == nil:
		where += " AND publish_time IS NULL AND id < ?"
		args = append(args, window.before.id)
	default:
		where += " AND (publish_time < FROM_UNIXTIME(?) OR (publish_time = FROM_UNIXTIME(?) AND id < ?) OR publish_time IS NULL)"
		args = append(args, *window.before.time, *window.before.time, window.before.id)
	}
	return r.listFeedPage(ctx, where, "publish_time DESC, id DESC", "p.publish_time DESC, p.id DESC", args, window)
}

func (r *KnowPostRepository) ListHomeFeedCandidates(ctx context.Context, userID uint64, ids []uint64, before int64, beforeID uint64) ([]KnowPostFeedRow, error) {
	var rows []KnowPostFeedRow
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := `
SELECT p.id, p.title, p.description, p.img_urls, p.tags, UNIX_TIMESTAMP(p.publish_time) AS published_unix,
       u.avatar AS author_avatar, u.nickname AS author_nickname, u.tags_json AS author_tag_json
FROM know_posts p
JOIN following f ON f.from_user_id = ? AND f.to_user_id = p.creator_id AND f.rel_status = 1
JOIN users u ON u.id = p.creator_id
WHERE p.id IN ? AND p.status = ? AND p.visible IN (?, ?) AND p.publish_time IS NOT NULL`
		args := []any{userID, ids, KnowPostStatusPublished, KnowPostVisibilityPublic, KnowPostVisibilityFollowers}
		query, args = homeFeedBefore(query, args, before, beforeID)
		if err := tx.Raw(query+" ORDER BY p.publish_time DESC, p.id DESC", args...).Scan(&rows).Error; err != nil || len(rows) < len(ids) || len(rows) == 0 {
			return err
		}
		last := rows[len(rows)-1]
		query = `
SELECT EXISTS(
    SELECT 1 FROM following f JOIN know_posts p ON p.creator_id = f.to_user_id
    WHERE f.from_user_id = ? AND f.rel_status = 1 AND p.status = ? AND p.visible IN (?, ?)
    AND (p.publish_time > FROM_UNIXTIME(?) OR (p.publish_time = FROM_UNIXTIME(?) AND p.id > ?))
    AND p.id NOT IN ?`
		args = []any{userID, KnowPostStatusPublished, KnowPostVisibilityPublic, KnowPostVisibilityFollowers,
			*last.PublishedUnix, *last.PublishedUnix, last.ID, ids}
		query, args = homeFeedBefore(query, args, before, beforeID)
		var missing bool
		if err := tx.Raw(query+")", args...).Row().Scan(&missing); err != nil {
			return err
		}
		if missing {
			rows = nil
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return rows, err
}

func homeFeedBefore(query string, args []any, before int64, beforeID uint64) (string, []any) {
	if beforeID == 0 {
		return query, args
	}
	return query + " AND (p.publish_time < FROM_UNIXTIME(?) OR (p.publish_time = FROM_UNIXTIME(?) AND p.id < ?))",
		append(args, before, before, beforeID)
}

func (r *KnowPostRepository) ListHomeFeed(ctx context.Context, userID uint64, before int64, beforeID uint64, limit int) ([]KnowPostFeedRow, error) {
	rows, err := r.listRecentHomeFeed(ctx, userID, before, beforeID, limit)
	if err != nil || len(rows) == limit {
		return rows, err
	}
	query := `
SELECT p.id, p.title, p.description, p.img_urls, p.tags, UNIX_TIMESTAMP(p.publish_time) AS published_unix,
       u.avatar AS author_avatar, u.nickname AS author_nickname, u.tags_json AS author_tag_json
FROM (
    SELECT candidate.id, candidate.publish_time
    FROM following f
    JOIN LATERAL (
        SELECT id, publish_time FROM know_posts
        WHERE creator_id = f.to_user_id AND status = ? AND visible IN (?, ?) AND publish_time IS NOT NULL`
	args := []any{KnowPostStatusPublished, KnowPostVisibilityPublic, KnowPostVisibilityFollowers}
	if beforeID != 0 {
		query += " AND (publish_time < FROM_UNIXTIME(?) OR (publish_time = FROM_UNIXTIME(?) AND id < ?))"
		args = append(args, before, before, beforeID)
	}
	// An author's rows beyond the page limit cannot enter the global top page.
	query += `
        ORDER BY publish_time DESC, id DESC LIMIT ?
    ) AS candidate ON TRUE
    WHERE f.from_user_id = ? AND f.rel_status = 1
    ORDER BY candidate.publish_time DESC, candidate.id DESC LIMIT ?
) AS page_ids
JOIN know_posts p ON p.id = page_ids.id
JOIN users u ON u.id = p.creator_id
ORDER BY page_ids.publish_time DESC, page_ids.id DESC`
	args = append(args, limit, userID, limit)
	rows = nil
	err = r.db.WithContext(ctx).Raw(query, args...).Scan(&rows).Error
	return rows, err
}

// A full page from the newest global window is also the exact top page for this viewer.
func (r *KnowPostRepository) listRecentHomeFeed(ctx context.Context, userID uint64, before int64, beforeID uint64, limit int) ([]KnowPostFeedRow, error) {
	query := `
SELECT p.id, p.title, p.description, p.img_urls, p.tags, UNIX_TIMESTAMP(p.publish_time) AS published_unix,
       u.avatar AS author_avatar, u.nickname AS author_nickname, u.tags_json AS author_tag_json
FROM (
    SELECT recent.id, recent.publish_time
    FROM (
        SELECT id, creator_id, publish_time, visible
        FROM know_posts
        WHERE status = ? AND publish_time IS NOT NULL`
	args := []any{KnowPostStatusPublished}
	if beforeID != 0 {
		query += " AND (publish_time < FROM_UNIXTIME(?) OR (publish_time = FROM_UNIXTIME(?) AND id < ?))"
		args = append(args, before, before, beforeID)
	}
	query += `
        ORDER BY publish_time DESC, id DESC LIMIT ?
    ) recent
    JOIN following f ON f.from_user_id = ? AND f.to_user_id = recent.creator_id AND f.rel_status = 1
    WHERE recent.visible IN (?, ?)
    ORDER BY recent.publish_time DESC, recent.id DESC LIMIT ?
) page_ids
JOIN know_posts p ON p.id = page_ids.id
JOIN users u ON u.id = p.creator_id
ORDER BY page_ids.publish_time DESC, page_ids.id DESC`
	args = append(args, limit*16, userID, KnowPostVisibilityPublic, KnowPostVisibilityFollowers, limit)
	var rows []KnowPostFeedRow
	err := r.db.WithContext(ctx).Raw(query, args...).Scan(&rows).Error
	return rows, err
}

// ListIDsForBloom 按 id 游标扫描未删除知文 ID，供详情 Bloom 预热。
//
// WHY 用 lastID 游标而非 OFFSET：全表预热时 OFFSET 越深越慢，游标稳定且可中断续跑。
func (r *KnowPostRepository) ListIDsForBloom(ctx context.Context, lastID uint64, limit int) ([]uint64, error) {
	if limit <= 0 {
		limit = 1000
	}
	var ids []uint64
	err := r.db.WithContext(ctx).Raw(`
SELECT id FROM know_posts
WHERE id > ? AND status != ?
ORDER BY id ASC
LIMIT ?
`, lastID, KnowPostStatusDeleted, limit).Scan(&ids).Error
	if err != nil {
		return nil, fmt.Errorf("list ids for bloom: %w", err)
	}
	return ids, nil
}

// ListMyPublished lists an author's published posts with pinned posts first.
func (r *KnowPostRepository) ListMyPublished(ctx context.Context, userID uint64, window feedWindow) ([]KnowPostFeedRow, error) {
	where := "creator_id = ? AND status = ?"
	args := []any{userID, KnowPostStatusPublished}
	if window.before.id != 0 {
		where += " AND (is_top < ? OR (is_top = ? AND (create_time < FROM_UNIXTIME(?) OR (create_time = FROM_UNIXTIME(?) AND id < ?))))"
		args = append(args, window.before.top, window.before.top, *window.before.time, *window.before.time, window.before.id)
	}
	return r.listFeedPage(ctx, where, "is_top DESC, create_time DESC, id DESC", "p.is_top DESC, p.create_time DESC, p.id DESC", args, window)
}

func (r *KnowPostRepository) listFeedPage(ctx context.Context, where, order, outerOrder string, args []any, window feedWindow) ([]KnowPostFeedRow, error) {
	query := `
SELECT p.id, p.title, p.description, p.img_urls, p.tags, p.is_top,
       UNIX_TIMESTAMP(p.publish_time) AS published_unix, UNIX_TIMESTAMP(p.create_time) AS created_unix,
       u.avatar AS author_avatar, u.nickname AS author_nickname, u.tags_json AS author_tag_json
FROM (
    SELECT id FROM know_posts WHERE ` + where + " ORDER BY " + order + " LIMIT ?"
	args = append(args, window.limit)
	if window.offset > 0 {
		query += " OFFSET ?"
		args = append(args, window.offset)
	}
	// LIMIT keeps the ID selection separate from the post and author lookups.
	query += `
) AS page_ids
JOIN know_posts p ON p.id = page_ids.id
LEFT JOIN users u ON u.id = p.creator_id
ORDER BY ` + outerOrder
	var rows []KnowPostFeedRow
	if err := r.db.WithContext(ctx).Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("query feed page: %w", err)
	}
	return rows, nil
}
