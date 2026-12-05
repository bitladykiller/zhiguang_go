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
//
// 参数:
//   - svc: AuthServiceInterface 实现，负责鉴权业务逻辑
//   - jwtSvc: JwtService 指针，用于 JWT 令牌解析路由保护规则
//
// 返回值:
//   - *AuthHandler: 已初始化的 Handler 实例
func NewAuthHandler(svc AuthServiceInterface, jwtSvc *JwtService) *AuthHandler {
	return &AuthHandler{svc: svc, jwtSvc: jwtSvc}
}

// RegisterRoutes 注册鉴权接口。
func (h *AuthHandler) RegisterRoutes(r *gin.RouterGroup) {
	auth := r.Group("/auth")
	{
		auth.POST("/register", h.Register)
		auth.POST("/login", h.Login)
		auth.POST("/refresh", h.Refresh)
		auth.POST("/logout", h.Logout)
		auth.GET("/me", middleware.AuthMiddleware(h.jwtSvc), h.Me)
	}
}

// Register 处理注册请求。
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

// Login 处理密码登录请求。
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

// Refresh 校验请求并返回轮换后的令牌对。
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

// Logout 尽力吊销刷新令牌。已签发的访问令牌在到期前仍有效。
func (h *AuthHandler) Logout(c *gin.Context) {
	var req TokenRefreshRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("无效的请求"))
		return
	}

	h.svc.Logout(c.Request.Context(), &req)
	response.Success(c, gin.H{"message": "登出成功"})
}

// Me 返回已认证用户的资料。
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

// extractClientInfo 获取登录审计使用的客户端 IP 和 User-Agent。
func extractClientInfo(c *gin.Context) ClientInfo {
	return ClientInfo{
		IP:        c.ClientIP(),
		UserAgent: c.GetHeader("User-Agent"),
	}
}
