package auth

import (
	"context"
)

// AuthServiceInterface 定义 HTTP 鉴权接口所需的业务方法。
type AuthServiceInterface interface {
	Register(ctx context.Context, req *RegisterRequest, clientInfo ClientInfo) (AuthResponse, error)
	Login(ctx context.Context, req *LoginRequest, clientInfo ClientInfo) (AuthResponse, error)
	Refresh(ctx context.Context, req *TokenRefreshRequest) (AuthResponse, error)
	Logout(ctx context.Context, req *TokenRefreshRequest)

	CurrentUser(ctx context.Context, userID uint64) (AuthUserResponse, error)
}

// 编译期断言：*AuthService 实现了 AuthServiceInterface。
var _ AuthServiceInterface = (*AuthService)(nil)
