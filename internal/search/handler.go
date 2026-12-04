package search

import (
	"context"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

// SearchServiceInterface 定义搜索模块对外暴露的业务方法。
//
// Handler 依赖此接口而非具体 *SearchService，使得 handler 可以独立于
// service 实现进行单元测试，同时支持在搜索服务不可用时注入 nil。
type SearchServiceInterface interface {
	Search(ctx context.Context, keyword string, size int, tagsCSV, after string, currentUserID *uint64) (*SearchResponse, error)
	Suggest(ctx context.Context, prefix string, size int) ([]string, error)
}

// 编译期断言：*SearchService 实现了 SearchServiceInterface。
var _ SearchServiceInterface = (*SearchService)(nil)

// SearchHandler 暴露内容搜索的 HTTP 端点。
type SearchHandler struct {
	svc SearchServiceInterface
}

// NewSearchHandler 创建一个搜索 HTTP handler。
func NewSearchHandler(svc SearchServiceInterface) *SearchHandler {
	return &SearchHandler{svc: svc}
}

// RegisterRoutes 在给定的路由组下注册搜索相关的 HTTP 端点。
func (h *SearchHandler) RegisterRoutes(r *gin.RouterGroup) {
	sr := r.Group("/search")
	{
		sr.GET("", h.Search)
		sr.GET("/suggest", h.Suggest)
	}
}

// Search 处理 GET /search，执行全文搜索并返回结果。
func (h *SearchHandler) Search(c *gin.Context) {
	if h.svc == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("search service is unavailable"))
		return
	}

	keyword := c.Query("q")
	if keyword == "" {
		response.Error(c, errcode.ErrBadRequest.WithMsg("query parameter 'q' is required"))
		return
	}

	var currentUserID *uint64
	if userID, ok := middleware.GetUserID(c); ok {
		currentUserID = &userID
	}

	tags := c.Query("tags")
	after := c.Query("after")
	size := httputil.QueryInt(c, "size", 20)

	result, err := h.svc.Search(c.Request.Context(), keyword, size, tags, after, currentUserID)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, result)
}

// Suggest 处理 GET /search/suggest，返回前缀匹配的自动补全建议。
func (h *SearchHandler) Suggest(c *gin.Context) {
	if h.svc == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("search service is unavailable"))
		return
	}

	prefix := c.Query("prefix")
	size := httputil.QueryInt(c, "size", 10)

	suggestions, err := h.svc.Suggest(c.Request.Context(), prefix, size)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	response.Success(c, gin.H{"items": suggestions})
}
