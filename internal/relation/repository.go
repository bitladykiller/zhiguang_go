package relation

import (
	"context"
	"time"

	"gorm.io/gorm"
)

// RelationRepository 封装关系域的数据访问。
type RelationRepository struct {
	db *gorm.DB
}

// NewRelationRepository 创建一个 RelationRepository 实例。
func NewRelationRepository(db *gorm.DB) *RelationRepository {
	return &RelationRepository{db: db}
}

// WithDB binds a repository to the supplied database or transaction.
func (r *RelationRepository) WithDB(db *gorm.DB) *RelationRepository {
	return &RelationRepository{db: db}
}

// UpsertFollowing INSERT ... ON DUPLICATE KEY UPDATE，使用 ExecContext。
// UpsertFollowing 写入/激活正向关系，返回**是否发生激活迁移**（首次插入或 0→1 复关注）。
func (r *RelationRepository) UpsertFollowing(ctx context.Context, id, fromUserID, toUserID uint64, status int) (transitioned bool, err error) {
	now := time.Now()
	res := r.db.WithContext(ctx).Exec(`
INSERT INTO following (id, from_user_id, to_user_id, rel_status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
    updated_at = IF(rel_status <> VALUES(rel_status), VALUES(updated_at), updated_at),
    rel_status = VALUES(rel_status)
`, id, fromUserID, toUserID, status, now, now)
	if res.Error != nil {
		return false, res.Error
	}
	affected := res.RowsAffected
	return affected > 0, nil
}

// UpsertFollower 写入/激活反向关系，迁移语义同 UpsertFollowing。
func (r *RelationRepository) UpsertFollower(ctx context.Context, id, toUserID, fromUserID uint64, status int) (transitioned bool, err error) {
	now := time.Now()
	res := r.db.WithContext(ctx).Exec(`
INSERT INTO follower (id, to_user_id, from_user_id, rel_status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
    updated_at = IF(rel_status <> VALUES(rel_status), VALUES(updated_at), updated_at),
    rel_status = VALUES(rel_status)
`, id, toUserID, fromUserID, status, now, now)
	if res.Error != nil {
		return false, res.Error
	}
	affected := res.RowsAffected
	return affected > 0, nil
}

// CancelFollowing 取消正向关注（rel_status → 0），使用 ExecContext。
func (r *RelationRepository) CancelFollowing(ctx context.Context, fromUserID, toUserID uint64) (int64, error) {
	result := r.db.WithContext(ctx).Exec("UPDATE following SET rel_status = 0, updated_at = ? WHERE from_user_id = ? AND to_user_id = ? AND rel_status = 1",
		time.Now(), fromUserID, toUserID,
	)
	if result.Error != nil {
		return 0, result.Error
	}
	return result.RowsAffected, nil
}

// CancelFollower 取消反向关注，使用 ExecContext。
func (r *RelationRepository) CancelFollower(ctx context.Context, toUserID, fromUserID uint64) (int64, error) {
	result := r.db.WithContext(ctx).Exec("UPDATE follower SET rel_status = 0, updated_at = ? WHERE to_user_id = ? AND from_user_id = ? AND rel_status = 1",
		time.Now(), toUserID, fromUserID,
	)
	if result.Error != nil {
		return 0, result.Error
	}
	return result.RowsAffected, nil
}

// ExistsFollowing 检查关注关系是否存在。
func (r *RelationRepository) ExistsFollowing(ctx context.Context, fromUserID, toUserID uint64) (int, error) {
	var count int
	err := r.db.WithContext(ctx).Raw(`
SELECT COUNT(1)
FROM following
WHERE from_user_id = ? AND to_user_id = ? AND rel_status = 1
`, fromUserID, toUserID).Scan(&count).Error
	return count, err
}

// ListFollowingRows 查询关注列表并分页。
func (r *RelationRepository) ListFollowingRows(ctx context.Context, userID uint64, limit, offset int) ([]FollowingRow, error) {
	var rows []FollowingRow
	err := r.db.WithContext(ctx).Raw(`
SELECT id, from_user_id, to_user_id, created_at
FROM following
WHERE from_user_id = ? AND rel_status = 1
ORDER BY created_at DESC, to_user_id DESC
LIMIT ? OFFSET ?
`, userID, limit, offset).Scan(&rows).Error
	return rows, err
}

// ListFollowerRows 查询粉丝列表并分页。
func (r *RelationRepository) ListFollowerRows(ctx context.Context, userID uint64, limit, offset int) ([]FollowerRow, error) {
	var rows []FollowerRow
	err := r.db.WithContext(ctx).Raw(`
SELECT id, to_user_id, from_user_id, created_at
FROM follower
WHERE to_user_id = ? AND rel_status = 1
ORDER BY created_at DESC, from_user_id DESC
LIMIT ? OFFSET ?
`, userID, limit, offset).Scan(&rows).Error
	return rows, err
}

// ListFollowerRowsFromFollowing 从 following 表查询粉丝作为降级方案（向后兼容旧数据）。
func (r *RelationRepository) ListFollowerRowsFromFollowing(ctx context.Context, userID uint64, limit, offset int) ([]FollowerRow, error) {
	var rows []FollowerRow
	err := r.db.WithContext(ctx).Raw(`
SELECT id, to_user_id, from_user_id, created_at
FROM following
WHERE to_user_id = ? AND rel_status = 1
ORDER BY created_at DESC
LIMIT ? OFFSET ?
`, userID, limit, offset).Scan(&rows).Error
	return rows, err
}

// ListFollowingRowsBefore 按 (created_at, to_user_id) 复合边界续读关注列表。
//
// 供游标深翻页在 ZSet 覆盖范围（预热上限截断 / TTL 过期）之外回落 DB：
// 复合条件保证毫秒并列跨边界时不重不漏，与 Redis 侧游标语义一致。
func (r *RelationRepository) ListFollowingRowsBefore(ctx context.Context, userID uint64, before time.Time, beforeUID uint64, limit int) ([]FollowingRow, error) {
	var rows []FollowingRow
	err := r.db.WithContext(ctx).Raw(`
SELECT id, from_user_id, to_user_id, created_at
FROM following
WHERE from_user_id = ? AND rel_status = 1
  AND (created_at < ? OR (created_at = ? AND to_user_id < ?))
ORDER BY created_at DESC, to_user_id DESC
LIMIT ?
`, userID, before, before, beforeUID, limit).Scan(&rows).Error
	return rows, err
}

// ListFollowerRowsBefore 语义同 ListFollowingRowsBefore，作用于 follower 表。
func (r *RelationRepository) ListFollowerRowsBefore(ctx context.Context, userID uint64, before time.Time, beforeUID uint64, limit int) ([]FollowerRow, error) {
	var rows []FollowerRow
	err := r.db.WithContext(ctx).Raw(`
SELECT id, to_user_id, from_user_id, created_at
FROM follower
WHERE to_user_id = ? AND rel_status = 1
  AND (created_at < ? OR (created_at = ? AND from_user_id < ?))
ORDER BY created_at DESC, from_user_id DESC
LIMIT ?
`, userID, before, before, beforeUID, limit).Scan(&rows).Error
	return rows, err
}
