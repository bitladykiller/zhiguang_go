// Package middleware 提供一组 Gin 中间件组件。
package middleware

import (
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/response"
)

// TokenClaims 是鉴权中间件要求 JWT Claims 实现的最小接口。
// 这里用接口而不是具体类型，是为了避免 middleware 与 auth 包之间形成循环依赖。
type TokenClaims interface {
	UserID() uint64
	TokenType() string
}

// TokenValidator 是 JWT 服务需要实现的校验接口。
type TokenValidator interface {
	ValidateToken(tokenStr string) (TokenClaims, error)
}

// contextKey 是 Gin 上下文键使用的私有类型，用来避免键名冲突。
type contextKey string

const (
	ctxUserID    contextKey = "user_id"
	ctxTokenType contextKey = "token_type"
)

// AuthMiddleware 校验 Bearer 令牌并写入用户 ID 和令牌类型。
// 令牌缺失或校验失败时返回 401。
func AuthMiddleware(validator TokenValidator) gin.HandlerFunc {
	return func(c *gin.Context) {
		token := extractBearerToken(c)
		if token == "" {
			response.Abort(c, errcode.ErrUnauthorized.WithMsg("missing authorization header"))
			return
		}

		claims, err := validator.ValidateToken(token)
		if err != nil {
			response.Abort(c, errcode.ErrUnauthorized.WithMsg("invalid or expired token"))
			return
		}

		c.Set(string(ctxUserID), claims.UserID())
		c.Set(string(ctxTokenType), claims.TokenType())
		c.Next()
	}
}

// OptionalAuthMiddleware 注入有效令牌的用户信息，缺失或无效时按匿名请求处理。
func OptionalAuthMiddleware(validator TokenValidator) gin.HandlerFunc {
	return func(c *gin.Context) {
		token := extractBearerToken(c)
		if token == "" {
			c.Next()
			return
		}

		claims, err := validator.ValidateToken(token)
		if err != nil {
			c.Next()
			return
		}

		c.Set(string(ctxUserID), claims.UserID())
		c.Set(string(ctxTokenType), claims.TokenType())
		c.Next()
	}
}

// GetUserID 从 Gin 上下文读取用户 ID，兼容整数和 JSON 数值。
func GetUserID(c *gin.Context) (uint64, bool) {
	val, exists := c.Get(string(ctxUserID))
	if !exists {
		return 0, false
	}

	// 兼容 JSON 数字被解码成 float64 的情况
	switch v := val.(type) {
	case uint64:
		return v, true
	case float64:
		return uint64(v), true
	case int64:
		return uint64(v), true
	case int:
		return uint64(v), true
	}
	return 0, false
}

// extractBearerToken 提取 Bearer 令牌，请求头缺失或格式不合法时返回空字符串。
func extractBearerToken(c *gin.Context) string {
	header := c.GetHeader("Authorization")
	if header == "" {
		return ""
	}

	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}

	return strings.TrimSpace(parts[1])
}
