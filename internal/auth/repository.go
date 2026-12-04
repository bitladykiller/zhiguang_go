package auth

import (
	"context"
	"database/sql"

	"github.com/jmoiron/sqlx"
	"go.uber.org/zap"
)

const authUserSelectColumns = `
	SELECT id, phone, email, password_hash, nickname, avatar, bio, zg_id, gender, birthday, school, tags_json, created_at, updated_at
	FROM users
`

// AuthRepository 封装鉴权领域的数据访问操作。
//
// 提供以下能力：
//   - 创建用户（INSERT users）
//   - 通过 ID 或标识（手机号/邮箱）查询用户
//   - 检查标识是否已存在
//   - 更新密码
//   - 记录登录审计日志
type AuthRepository struct {
	db     sqlx.ExtContext
	logger *zap.Logger
}

// NewAuthRepository 创建 AuthRepository 实例。
func NewAuthRepository(db sqlx.ExtContext, logger *zap.Logger) *AuthRepository {
	if logger == nil {
		logger = zap.L()
	}
	return &AuthRepository{db: db, logger: logger}
}

// WithDB 克隆绑定到指定 sqlx 句柄的新仓储实例，用于事务上下文。
func (r *AuthRepository) WithDB(db sqlx.ExtContext) *AuthRepository {
	return &AuthRepository{db: db, logger: r.logger}
}

// CreateUser 在数据库中创建新用户记录。
func (r *AuthRepository) CreateUser(ctx context.Context, user *User) error {
	result, err := sqlx.NamedExecContext(ctx, r.db, `
INSERT INTO users (
    phone, email, password_hash, nickname, avatar, bio, zg_id, gender, birthday, school, tags_json
) VALUES (
    :phone, :email, :password_hash, :nickname, :avatar, :bio, :zg_id, :gender, :birthday, :school, :tags_json
)`, user)
	if err != nil {
		return err
	}

	insertID, err := result.LastInsertId()
	if err != nil {
		return err
	}
	user.ID = uint64(insertID)
	return nil
}

// FindUserByID 根据主键 ID 查询用户信息。
func (r *AuthRepository) FindUserByID(ctx context.Context, id uint64) (*User, error) {
	var user User
	if err := sqlx.GetContext(ctx, r.db, &user, authUserSelectColumns+" WHERE id = ?", id); err != nil {
		return nil, err
	}
	return &user, nil
}

// FindUserByIdentifier 根据标识类型（手机号/邮箱）查询用户信息。
func (r *AuthRepository) FindUserByIdentifier(ctx context.Context, idType IdentifierType, identifier string) (*User, error) {
	var user User
	var err error
	switch idType {
	case IdentifierPhone:
		err = sqlx.GetContext(ctx, r.db, &user, authUserSelectColumns+" WHERE phone = ? LIMIT 1", identifier)
	case IdentifierEmail:
		err = sqlx.GetContext(ctx, r.db, &user, authUserSelectColumns+" WHERE email = ? LIMIT 1", identifier)
	default:
		return nil, sql.ErrNoRows
	}
	if err != nil {
		return nil, err
	}
	return &user, nil
}

// IdentifierExists 检查手机号或邮箱是否已被其他用户注册。
func (r *AuthRepository) IdentifierExists(ctx context.Context, idType IdentifierType, identifier string) bool {
	var count int
	var err error
	switch idType {
	case IdentifierPhone:
		err = sqlx.GetContext(ctx, r.db, &count, "SELECT COUNT(1) FROM users WHERE phone = ?", identifier)
	case IdentifierEmail:
		err = sqlx.GetContext(ctx, r.db, &count, "SELECT COUNT(1) FROM users WHERE email = ?", identifier)
	default:
		return false
	}
	if err != nil {
		return false
	}
	return count > 0
}

// UpdatePassword 更新指定用户的密码哈希值。
func (r *AuthRepository) UpdatePassword(ctx context.Context, id uint64, passwordHash string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE users SET password_hash = ? WHERE id = ?", passwordHash, id)
	return err
}

// RecordLoginLog 记录登录审计日志到数据库。
func (r *AuthRepository) RecordLoginLog(ctx context.Context, log *LoginLog) {
	_, err := sqlx.NamedExecContext(ctx, r.db, `
INSERT INTO login_logs (user_id, identifier, channel, ip, user_agent, status)
VALUES (:user_id, :identifier, :channel, :ip, :user_agent, :status)
`, log)
	if err != nil {
		r.logger.Warn("记录登录日志失败", zap.Error(err))
	}
}
