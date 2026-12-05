package knowpost

import (
	"context"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// KnowPostWriteService 定义知文写操作对外暴露的业务方法。
//
// Handler 依赖此接口而非具体 *KnowPostService，使得 handler 可以独立于
// service 实现进行单元测试。
type KnowPostWriteService interface {
	CreateDraft(ctx context.Context, creatorID uint64, idempotencyKey string) (uint64, error)
	SaveContent(ctx context.Context, creatorID, id uint64, body string) error
	UpdateMetadata(ctx context.Context, creatorID, id uint64, req *KnowPostPatchRequest) error
	Publish(ctx context.Context, creatorID, id uint64) error
	UpdateTop(ctx context.Context, creatorID, id uint64, isTop bool) error
	UpdateVisibility(ctx context.Context, creatorID, id uint64, visible KnowPostVisibility) error
	Delete(ctx context.Context, creatorID, id uint64) error
}

// KnowPostReadService 定义知文读操作对外暴露的业务方法。
type KnowPostReadService interface {
	GetDetail(ctx context.Context, id uint64, currentUserID *uint64) (*KnowPostDetailResponse, error)
}

// KnowPostFeedServiceInterface 定义 Feed 流读操作对外暴露的业务方法。
type KnowPostFeedServiceInterface interface {
	GetPublicFeed(ctx context.Context, page, size int, currentUserID *uint64, cursor string) (*FeedPageResponse, error)
	GetMyPublished(ctx context.Context, userID uint64, page, size int, cursor string) (*FeedPageResponse, error)
	GetHomeFeed(ctx context.Context, userID uint64, cursor string, size int) (*HomeFeedResponse, error)
}

// 编译期断言。
var (
	_ KnowPostWriteService         = (*KnowPostService)(nil)
	_ KnowPostReadService          = (*KnowPostDetailService)(nil)
	_ KnowPostFeedServiceInterface = (*KnowPostFeedService)(nil)
)

// KnowPostHandler 暴露知文模块的 HTTP 接口，负责请求参数解析和响应组装。
type KnowPostHandler struct {
	svc     KnowPostWriteService
	readSvc KnowPostReadService
	feedSvc KnowPostFeedServiceInterface
	images  ImageStore
	videos  *VideoService
}

// NewKnowPostHandler 创建处理器实例。
func NewKnowPostHandler(svc KnowPostWriteService, readSvc KnowPostReadService, feedSvc KnowPostFeedServiceInterface) *KnowPostHandler {
	return &KnowPostHandler{svc: svc, readSvc: readSvc, feedSvc: feedSvc}
}

// RegisterRoutes 注册知文模块的全部路由。
func (h *KnowPostHandler) RegisterRoutes(r *gin.RouterGroup) {
	kp := r.Group("/knowposts")
	{
		// 写操作（要求登录）
		kp.POST("/draft", h.CreateDraft)
		kp.PUT("/:id/content", h.SaveContent)
		kp.PUT("/:id/metadata", h.UpdateMetadata)
		kp.POST("/:id/images", h.UploadImage)
		kp.POST("/:id/publish", h.Publish)
		kp.PUT("/:id/top", h.UpdateTop)
		kp.PUT("/:id/visibility", h.UpdateVisibility)
		kp.DELETE("/:id", h.Delete)

		// 读操作（可选登录）
		kp.GET("/:id", h.GetDetail)
		kp.GET("/:id/images/:name", h.ReadImage)
		kp.GET("/feed/public", h.GetPublicFeed)
		kp.GET("/feed/mine", h.GetMyPublished)
		kp.GET("/feed/home", h.GetHomeFeed)
	}
	h.registerVideoRoutes(kp)
}

// --- [处理函数] ---

// CreateDraft 处理 POST /knowposts/draft。
func (h *KnowPostHandler) CreateDraft(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	idempotencyKey := c.GetHeader("X-Idempotency-Key")
	id, err := h.svc.CreateDraft(c.Request.Context(), userID, idempotencyKey)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Created(c, gin.H{"id": strconv.FormatUint(id, 10)})
}

func (h *KnowPostHandler) SaveContent(c *gin.Context) {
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
	// JSON can escape a single decoded byte as six characters.
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 6*maxBodyBytes+1024)
	var req KnowPostContentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	if err := h.svc.SaveContent(c.Request.Context(), userID, id, req.Body); err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"success": true})
}

// UpdateMetadata 处理 PUT /knowposts/:id/metadata。
func (h *KnowPostHandler) UpdateMetadata(c *gin.Context) {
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
	var req KnowPostPatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	if err := validateImageReferences(id, req.ImgUrls); err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	if err := h.svc.UpdateMetadata(c.Request.Context(), userID, id, &req); err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"success": true})
}

// runOwnedMutation 是「需登录 + 路径 :id + 执行写操作 + 统一成功响应」的骨架。
func (h *KnowPostHandler) runOwnedMutation(c *gin.Context, action func(ctx context.Context, userID, id uint64) error) {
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
	if err := action(c.Request.Context(), userID, id); err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"success": true})
}

// Publish 处理 POST /knowposts/:id/publish。
func (h *KnowPostHandler) Publish(c *gin.Context) {
	h.runOwnedMutation(c, func(ctx context.Context, userID, id uint64) error {
		return h.svc.Publish(ctx, userID, id)
	})
}

// UpdateTop 处理 PUT /knowposts/:id/top。
func (h *KnowPostHandler) UpdateTop(c *gin.Context) {
	var req KnowPostTopPatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	h.runOwnedMutation(c, func(ctx context.Context, userID, id uint64) error {
		return h.svc.UpdateTop(ctx, userID, id, req.IsTop)
	})
}

// UpdateVisibility 处理 PUT /knowposts/:id/visibility。
func (h *KnowPostHandler) UpdateVisibility(c *gin.Context) {
	var req KnowPostVisibilityPatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	h.runOwnedMutation(c, func(ctx context.Context, userID, id uint64) error {
		return h.svc.UpdateVisibility(ctx, userID, id, req.Visible)
	})
}

// Delete 处理 DELETE /knowposts/:id。
func (h *KnowPostHandler) Delete(c *gin.Context) {
	h.runOwnedMutation(c, func(ctx context.Context, userID, id uint64) error {
		return h.svc.Delete(ctx, userID, id)
	})
}

// GetDetail 处理 GET /knowposts/:id。
func (h *KnowPostHandler) GetDetail(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid id"))
		return
	}
	var userID *uint64
	if uid, ok := middleware.GetUserID(c); ok {
		userID = &uid
	}
	resp, err := h.readSvc.GetDetail(c.Request.Context(), id, userID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, struct {
		*KnowPostDetailResponse
		CanEditImages bool `json:"can_edit_images"`
	}{resp, userID != nil && resp.AuthorID == strconv.FormatUint(*userID, 10)})
}

// GetPublicFeed 处理 GET /knowposts/feed/public。
func (h *KnowPostHandler) GetPublicFeed(c *gin.Context) {
	page := httputil.QueryInt(c, "page", 1)
	size := httputil.QueryInt(c, "size", 20)
	var userID *uint64
	if uid, ok := middleware.GetUserID(c); ok {
		userID = &uid
	}
	resp, err := h.feedSvc.GetPublicFeed(c.Request.Context(), page, size, userID, c.Query("cursor"))
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, resp)
}

// GetMyPublished 处理 GET /knowposts/feed/mine。
func (h *KnowPostHandler) GetMyPublished(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	page := httputil.QueryInt(c, "page", 1)
	size := httputil.QueryInt(c, "size", 20)
	resp, err := h.feedSvc.GetMyPublished(c.Request.Context(), userID, page, size, c.Query("cursor"))
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, resp)
}

// GetHomeFeed 处理 GET /knowposts/feed/home。
func (h *KnowPostHandler) GetHomeFeed(c *gin.Context) {
	userID, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	cursor := c.Query("cursor")
	size := httputil.QueryInt(c, "size", 20)
	resp, err := h.feedSvc.GetHomeFeed(c.Request.Context(), userID, cursor, size)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, resp)
}
