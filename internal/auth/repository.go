package auth

import (
	"context"
	"errors"

	"github.com/go-sql-driver/mysql"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

const authUserSelectColumns = `
	SELECT id, phone, email, password_hash, nickname, avatar, bio, zg_id, gender, birthday, school, tags_json, created_at, updated_at
	FROM users
`

// AuthRepository 管理账号与登录审计。
type AuthRepository struct {
	db     *gorm.DB
	logger *zap.Logger
}

// NewAuthRepository 创建 AuthRepository 实例。
func NewAuthRepository(db *gorm.DB, logger *zap.Logger) *AuthRepository {
	if logger == nil {
		logger = zap.L()
	}
	return &AuthRepository{db: db, logger: logger}
}

// WithDB binds a repository to the supplied database or transaction.
func (r *AuthRepository) WithDB(db *gorm.DB) *AuthRepository {
	return &AuthRepository{db: db, logger: r.logger}
}

// CreateUser inserts the registration fields and sets the generated ID.
func (r *AuthRepository) CreateUser(ctx context.Context, user *User) error {
	err := r.db.WithContext(ctx).Select("Phone", "Email", "PasswordHash", "Nickname", "Avatar", "Bio", "ZgID", "Gender", "Birthday", "School", "TagsJSON").Create(user).Error
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
		return gorm.ErrDuplicatedKey
	}
	return err
}

// FindUserByID 根据主键 ID 查询用户信息。
func (r *AuthRepository) FindUserByID(ctx context.Context, id uint64) (*User, error) {
	var user User
	if err := r.db.WithContext(ctx).Raw(authUserSelectColumns+" WHERE id = ?", id).Take(&user).Error; err != nil {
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
		err = r.db.WithContext(ctx).Raw(authUserSelectColumns+" WHERE phone = ? LIMIT 1", identifier).Take(&user).Error
	case IdentifierEmail:
		err = r.db.WithContext(ctx).Raw(authUserSelectColumns+" WHERE email = ? LIMIT 1", identifier).Take(&user).Error
	default:
		return nil, gorm.ErrRecordNotFound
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
		err = r.db.WithContext(ctx).Raw("SELECT COUNT(1) FROM users WHERE phone = ?", identifier).Scan(&count).Error
	case IdentifierEmail:
		err = r.db.WithContext(ctx).Raw("SELECT COUNT(1) FROM users WHERE email = ?", identifier).Scan(&count).Error
	default:
		return false
	}
	if err != nil {
		return false
	}
	return count > 0
}

// RecordLoginLog records an audit entry without blocking authentication on failure.
func (r *AuthRepository) RecordLoginLog(ctx context.Context, log *LoginLog) {
	err := r.db.WithContext(ctx).Select("UserID", "Identifier", "Channel", "IP", "UserAgent", "Status").Create(log).Error
	if err != nil {
		r.logger.Warn("记录登录日志失败", zap.Error(err))
	}
}
