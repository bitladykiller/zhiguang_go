// Package auth 提供注册、密码登录、JWT 会话管理及审计。
package auth

import (
	"time"

	"github.com/zhiguang/app/internal/model"
)

// User 映射到 users 表，类型别名指向共享模型。
// PasswordHash 出于安全考虑不会参与 JSON 序列化（model.User 中已标记 json:"-"）。
type User = model.User

// LoginLog 映射到登录审计表 login_logs。
type LoginLog struct {
	ID         uint64    `gorm:"column:id" json:"id"`
	UserID     *uint64   `gorm:"column:user_id" json:"user_id,omitempty"`
	Identifier string    `gorm:"column:identifier" json:"identifier"`
	Channel    string    `gorm:"column:channel" json:"channel"`
	IP         *string   `gorm:"column:ip" json:"ip,omitempty"`
	UserAgent  *string   `gorm:"column:user_agent" json:"user_agent,omitempty"`
	Status     string    `gorm:"column:status" json:"status"`
	CreatedAt  time.Time `gorm:"column:created_at" json:"created_at"`
}

// ============================================================================
// 非模型类型
// ============================================================================

// ClientInfo 携带从 HTTP 请求中提取出的客户端 IP 和 User-Agent。
type ClientInfo struct {
	IP        string
	UserAgent string
}

// ============================================================================
// 枚举类型
// ============================================================================

// IdentifierType 用于区分手机号登录和邮箱登录。
type IdentifierType string

const (
	IdentifierPhone IdentifierType = "PHONE"
	IdentifierEmail IdentifierType = "EMAIL"
)

// 登录渠道常量
const (
	ChannelPassword = "PASSWORD"
)

// 登录状态常量
const (
	LoginStatusSuccess = "SUCCESS"
	LoginStatusFailed  = "FAILED"
)

// ============================================================================
// 结果类型
// ============================================================================

// TokenPair 保存访问令牌、刷新令牌及其过期信息。
type TokenPair struct {
	AccessToken           string    `json:"access_token"`
	AccessTokenExpiresAt  time.Time `json:"access_token_expires_at"`
	RefreshToken          string    `json:"refresh_token"`
	RefreshTokenExpiresAt time.Time `json:"refresh_token_expires_at"`
	RefreshTokenID        string    `json:"-"`
}
