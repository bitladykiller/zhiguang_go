package profile

import (
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// ProfileHandler 负责处理资料相关接口。
type ProfileHandler struct {
	svc ProfileServiceInterface
}

// NewProfileHandler 创建资料 HTTP 处理器。
func NewProfileHandler(svc ProfileServiceInterface) *ProfileHandler {
	return &ProfileHandler{svc: svc}
}

// RegisterRoutes 在给定的路由组下注册资料相关的 HTTP 接口。
func (h *ProfileHandler) RegisterRoutes(r *gin.RouterGroup) {
	prof := r.Group("/profiles")
	{
		prof.GET("/:id", h.GetProfile)
		prof.PATCH("/:id", h.UpdateProfile)
	}
}

// GetProfile 查询用户的公开资料。
func (h *ProfileHandler) GetProfile(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid id"))
		return
	}

	user, err := h.svc.GetProfile(c.Request.Context(), id)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}

	response.Success(c, user)
}

// UpdateProfile 更新当前登录用户的个人资料。
func (h *ProfileHandler) UpdateProfile(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}

	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid id"))
		return
	}

	if userID != id {
		response.Error(c, errcode.ErrForbidden)
		return
	}

	var req ProfilePatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}

	if err := h.svc.UpdateProfile(c.Request.Context(), userID, id, &req); err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}

	response.Success(c, gin.H{"success": true})
}
