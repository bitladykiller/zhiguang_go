package relation

import (
	"context"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// RelationHandler 暴露关注、取关和关系列表查询的 HTTP 端点。
type RelationHandler struct {
	svc RelationServiceInterface
}

// NewRelationHandler 创建一个 RelationHandler 实例。
func NewRelationHandler(svc RelationServiceInterface) *RelationHandler {
	return &RelationHandler{svc: svc}
}

func (h *RelationHandler) RegisterRoutes(r *gin.RouterGroup) {
	rel := r.Group("/relations")
	{
		rel.POST("/follow", h.Follow)
		rel.POST("/unfollow", h.Unfollow)
		rel.GET("/status", h.Status)
		rel.GET("/following", h.Following)
		rel.GET("/followers", h.Followers)
		rel.GET("/following/cursor", h.FollowingCursor)
		rel.GET("/followers/cursor", h.FollowersCursor)
	}
}

// Follow 处理 POST /relations/follow。
func (h *RelationHandler) Follow(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	var req FollowRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	if req.ToUserID == userID {
		response.Error(c, errcode.ErrFollowYourself)
		return
	}
	ok, err := h.svc.Follow(c.Request.Context(), userID, req.ToUserID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	if !ok {
		response.Error(c, errcode.ErrTooManyRequests.WithMsg("rate limited or already following"))
		return
	}
	response.Success(c, gin.H{"success": true})
}

// Unfollow 处理 POST /relations/unfollow。
func (h *RelationHandler) Unfollow(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	var req FollowRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	ok, err := h.svc.Unfollow(c.Request.Context(), userID, req.ToUserID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"success": true, "changed": ok})
}

// Status 处理 GET /relations/status?other_id=12345。
//
// 功能: 返回当前登录用户与目标用户之间的关系状态。
// 响应: {"status": "mutual" | "following" | "followed" | "none"}
func (h *RelationHandler) Status(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	otherID := httputil.QueryUint64(c, "other_id", 0)
	if otherID == 0 {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid other_id"))
		return
	}
	status, err := h.svc.RelationStatus(c.Request.Context(), userID, otherID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"status": status})
}

// Following 处理 GET /relations/following?user_id=12345&limit=20&offset=0。
//
// 功能: 查询指定用户关注的人列表，使用 offset 分页。
// 注意: 这是一个公开端点，无需身份验证。
func (h *RelationHandler) Following(c *gin.Context) {
	userID := queryUint64(c, "user_id")
	limit := httputil.QueryInt(c, "limit", 20)
	offset := httputil.QueryInt(c, "offset", 0)

	data, err := h.svc.Following(c.Request.Context(), userID, limit, offset)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"data": data})
}

// Followers 处理 GET /relations/followers?user_id=12345&limit=20&offset=0。
//
// 功能: 查询指定用户的粉丝列表，使用 offset 分页。
// 注意: 这是一个公开端点，无需身份验证。
func (h *RelationHandler) Followers(c *gin.Context) {
	userID := queryUint64(c, "user_id")
	limit := httputil.QueryInt(c, "limit", 20)
	offset := httputil.QueryInt(c, "offset", 0)

	data, err := h.svc.Followers(c.Request.Context(), userID, limit, offset)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"data": data})
}

// FollowingCursor 处理 GET /relations/following/cursor?user_id=12345&limit=20&cursor=。
func (h *RelationHandler) FollowingCursor(c *gin.Context) {
	h.serveCursorList(c, h.svc.FollowingCursor)
}

// FollowersCursor 处理 GET /relations/followers/cursor（语义同 FollowingCursor）。
func (h *RelationHandler) FollowersCursor(c *gin.Context) {
	h.serveCursorList(c, h.svc.FollowersCursor)
}

// serveCursorList 是两个游标列表接口的公共骨架：收参 → 调用 → 组响应。
func (h *RelationHandler) serveCursorList(c *gin.Context, fetch func(ctx context.Context, userID uint64, limit int, cursor string) ([]uint64, string, error)) {
	userID := httputil.QueryUint64(c, "user_id", 0)
	limit := httputil.QueryInt(c, "limit", 20)
	cursor := c.Query("cursor")

	data, nextCursor, err := fetch(c.Request.Context(), userID, limit, cursor)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"data": data, "cursor": nextCursor, "has_more": len(data) >= limit})
}

// queryInt64 从查询参数中解析 int64 值，缺失或无效时返回 0。
//
// 功能: 用于解析游标值。游标是 int64 类型的毫秒时间戳。
func queryInt64(c *gin.Context, key string) int64 {
	s := c.Query(key)
	if s == "" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// queryUint64 从查询参数中解析 uint64 值，缺失或无效时返回 0。
//
// 功能: 用于从查询参数中解析 user_id。
// 与 queryInt64 的区别在于返回值是无符号的。
func queryUint64(c *gin.Context, key string) uint64 {
	s := c.Query(key)
	if s == "" {
		return 0
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	return v
}
