package auth

import (
	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// AuthHandler 负责鉴权模块的 HTTP 路由注册与请求适配。
// 它将 HTTP 请求参数反序列化、验证后传递给 AuthService 处理，再组装响应。
type AuthHandler struct {
	svc    AuthServiceInterface
	jwtSvc *JwtService
}

// NewAuthHandler 创建 AuthHandler 实例。
func NewAuthHandler(svc AuthServiceInterface, jwtSvc *JwtService) *AuthHandler {
	return &AuthHandler{svc: svc, jwtSvc: jwtSvc}
}

// RegisterRoutes 注册鉴权模块的全部路由。
func (h *AuthHandler) RegisterRoutes(r *gin.RouterGroup) {
	auth := r.Group("/auth")
	{
		auth.POST("/send-code", h.SendCode)
		auth.POST("/register", h.Register)
		auth.POST("/login", h.Login)
		auth.POST("/refresh", h.Refresh)
		auth.POST("/logout", h.Logout)
		auth.POST("/reset-password", h.ResetPassword)
		auth.GET("/me", middleware.AuthMiddleware(h.jwtSvc), h.Me)
	}
}

// SendCode 处理验证码发送请求（POST /auth/send-code）。
func (h *AuthHandler) SendCode(c *gin.Context) {
	var req SendCodeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	data, err := h.svc.SendCode(c.Request.Context(), &req)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, data)
}

// Register 处理用户注册请求（POST /auth/register）。
func (h *AuthHandler) Register(c *gin.Context) {
	var req RegisterRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	data, err := h.svc.Register(c.Request.Context(), &req, extractClientInfo(c))
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Created(c, data)
}

// Login 处理用户登录请求（POST /auth/login）。
func (h *AuthHandler) Login(c *gin.Context) {
	var req LoginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	data, err := h.svc.Login(c.Request.Context(), &req, extractClientInfo(c))
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, data)
}

// Refresh 处理令牌刷新请求（POST /auth/refresh）。
func (h *AuthHandler) Refresh(c *gin.Context) {
	var req TokenRefreshRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	data, err := h.svc.Refresh(c.Request.Context(), &req)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, data)
}

// Logout 处理用户登出请求（POST /auth/logout）。
func (h *AuthHandler) Logout(c *gin.Context) {
	var req TokenRefreshRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	h.svc.Logout(c.Request.Context(), &req)
	response.Success(c, gin.H{"message": "登出成功"})
}

// ResetPassword 处理密码重置请求（POST /auth/reset-password）。
func (h *AuthHandler) ResetPassword(c *gin.Context) {
	var req PasswordResetRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	if err := h.svc.ResetPassword(c.Request.Context(), &req); err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"message": "密码重置成功"})
}

// Me 获取当前登录用户的个人信息（GET /auth/me）。
func (h *AuthHandler) Me(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}

	data, err := h.svc.CurrentUser(c.Request.Context(), userID)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, data)
}

// extractClientInfo 从 Gin 上下文中提取客户端网络信息（IP 和 User-Agent）。
func extractClientInfo(c *gin.Context) ClientInfo {
	return ClientInfo{
		IP:        c.ClientIP(),
		UserAgent: c.GetHeader("User-Agent"),
	}
}
