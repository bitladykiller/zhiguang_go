package counter

import (
	"context"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// CounterToggleServiceInterface 定义计数器 toggle 操作接口。
type CounterToggleServiceInterface interface {
	Like(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
	Unlike(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
	Fav(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
	Unfav(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
}

// CounterQueryServiceInterface 定义计数器查询接口。
type CounterQueryServiceInterface interface {
	GetCounts(ctx context.Context, entityType, entityID string, metrics []string) (map[string]int32, error)
	GetCountsBatch(ctx context.Context, entityType string, entityIDs, metrics []string) (map[string]map[string]int32, error)
	IsLiked(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
	IsFaved(ctx context.Context, userID uint64, entityType, entityID string) (bool, error)
	BatchIsLiked(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
	BatchIsFaved(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
	GetLikers(ctx context.Context, entityType string, entityID uint64, metric string, cursor string, limit int) (*LikersResponse, error)
	IsLikedAndFaved(ctx context.Context, userID uint64, entityType, entityID string) (bool, bool, error)
}

// CounterServiceInterface 组合 Toggle 和 Query 接口，保留向后兼容。
type CounterServiceInterface interface {
	CounterToggleServiceInterface
	CounterQueryServiceInterface
}

// CounterHandler 暴露计数器模块的 HTTP 接口。
type CounterHandler struct {
	svc CounterServiceInterface
}

// NewCounterHandler 创建 CounterHandler 实例。
func NewCounterHandler(svc CounterServiceInterface) *CounterHandler {
	return &CounterHandler{svc: svc}
}

// RegisterRoutes 注册计数器模块路由，所有接口都要求登录。
func (h *CounterHandler) RegisterRoutes(r *gin.RouterGroup) {
	ctr := r.Group("/counter")
	{
		ctr.POST("/like", h.Like)
		ctr.POST("/unlike", h.Unlike)
		ctr.POST("/fav", h.Fav)
		ctr.POST("/unfav", h.Unfav)
		ctr.GET("/counts", h.GetCounts)
		ctr.GET("/status", h.Status)
		ctr.GET("/likers", h.GetLikers)
	}
}

// Like 处理 POST /counter/like 请求。
func (h *CounterHandler) Like(c *gin.Context) {
	h.handleToggle(c, h.svc.Like)
}

// Unlike 处理 POST /counter/unlike 请求。
func (h *CounterHandler) Unlike(c *gin.Context) {
	h.handleToggle(c, h.svc.Unlike)
}

// Fav 处理 POST /counter/fav 请求。
func (h *CounterHandler) Fav(c *gin.Context) {
	h.handleToggle(c, h.svc.Fav)
}

// Unfav 处理 POST /counter/unfav 请求。
func (h *CounterHandler) Unfav(c *gin.Context) {
	h.handleToggle(c, h.svc.Unfav)
}

// handleToggle 统一处理 Like/Unlike/Fav/Unfav 四个 toggle 接口的通用逻辑。
func (h *CounterHandler) handleToggle(
	c *gin.Context,
	toggleFn func(ctx context.Context, userID uint64, entityType, entityID string) (bool, error),
) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	var req ToggleRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	changed, err := toggleFn(c.Request.Context(), userID, req.EntityType, req.EntityID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"success": true, "changed": changed})
}

// GetCounts 处理 GET /counter/counts 请求。
func (h *CounterHandler) GetCounts(c *gin.Context) {
	entityType := c.Query("entity_type")
	entityID := c.Query("entity_id")
	metricsStr := c.DefaultQuery("metrics", "like,fav")

	if entityType == "" || entityID == "" {
		response.Error(c, errcode.ErrBadRequest.WithMsg("entity_type and entity_id are required"))
		return
	}

	metrics := strings.Split(metricsStr, ",")
	counts, err := h.svc.GetCounts(c.Request.Context(), entityType, entityID, metrics)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"data": counts})
}

// Status 处理 GET /counter/status 请求。
func (h *CounterHandler) Status(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	entityType := c.Query("entity_type")
	entityID := c.Query("entity_id")
	if entityType == "" || entityID == "" {
		response.Error(c, errcode.ErrBadRequest.WithMsg("entity_type and entity_id are required"))
		return
	}

	liked, likedErr := h.svc.IsLiked(c.Request.Context(), userID, entityType, entityID)
	faved, favedErr := h.svc.IsFaved(c.Request.Context(), userID, entityType, entityID)

	resp := gin.H{"is_liked": liked, "is_faved": faved}
	if likedErr != nil || favedErr != nil {
		resp["degraded"] = true
	}
	response.Success(c, resp)
}

// GetLikers 处理 GET /counter/likers 请求。
func (h *CounterHandler) GetLikers(c *gin.Context) {
	_, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	entityType := c.Query("entity_type")
	entityIDStr := c.Query("entity_id")
	metric := c.DefaultQuery("metric", "like")
	cursor := c.Query("cursor") // 不透明复合游标，空串为第一页
	limit := httputil.QueryInt(c, "limit", 20)

	if entityType == "" || entityIDStr == "" {
		response.Error(c, errcode.ErrBadRequest.WithMsg("entity_type and entity_id are required"))
		return
	}
	entityID, err := strconv.ParseUint(entityIDStr, 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid entity_id"))
		return
	}

	resp, err := h.svc.GetLikers(c.Request.Context(), entityType, entityID, metric, cursor, limit)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, resp)
}
