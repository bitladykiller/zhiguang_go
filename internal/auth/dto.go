package auth

import "time"

// —— 请求 DTO ——

// RegisterRequest 创建密码账号。
type RegisterRequest struct {
	Identifier     string         `json:"identifier" binding:"required"`
	IdentifierType IdentifierType `json:"identifier_type" binding:"required"`
	Password       string         `json:"password" binding:"required"`
	AgreeTerms     bool           `json:"agree_terms"`
}

// LoginRequest 使用账号和密码登录。
type LoginRequest struct {
	Identifier     string         `json:"identifier" binding:"required"`
	IdentifierType IdentifierType `json:"identifier_type" binding:"required"`
	Password       string         `json:"password" binding:"required"`
}

// TokenRefreshRequest 是 `POST /auth/refresh` 与 `POST /auth/logout` 的请求体。
type TokenRefreshRequest struct {
	RefreshToken string `json:"refresh_token" binding:"required"`
}

// —— 响应 DTO ——

// AuthUserResponse 是鉴权接口中返回的用户资料结构。
// 指针字段表示数据库中允许为 NULL 的可选信息（如头像、学校、个人签名等）。
type AuthUserResponse struct {
	ID       uint64     `json:"id"`
	Nickname string     `json:"nickname"`
	Avatar   *string    `json:"avatar,omitempty"`
	Phone    *string    `json:"phone,omitempty"`
	ZgID     *string    `json:"zg_id,omitempty"`
	Birthday *time.Time `json:"birthday,omitempty"`
	School   *string    `json:"school,omitempty"`
	Bio      *string    `json:"bio,omitempty"`
	Gender   *string    `json:"gender,omitempty"`
	TagsJSON *string    `json:"tags_json,omitempty"`
}

// TokenResponse 是鉴权接口中返回的令牌数据结构。
// AccessToken 短期有效（默认 15 分钟），RefreshToken 长期有效（默认 7 天）。
type TokenResponse struct {
	AccessToken           string    `json:"access_token"`
	AccessTokenExpiresAt  time.Time `json:"access_token_expires_at"`
	RefreshToken          string    `json:"refresh_token"`
	RefreshTokenExpiresAt time.Time `json:"refresh_token_expires_at"`
}

// AuthResponse 是注册、登录、刷新令牌接口使用的顶层响应结构。
type AuthResponse struct {
	User  AuthUserResponse `json:"user"`
	Token TokenResponse    `json:"token"`
}
