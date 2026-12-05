package discussion

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

type Handler struct{ service *Service }

func NewHandler(service *Service) *Handler { return &Handler{service: service} }

func (h *Handler) RegisterRoutes(r *gin.RouterGroup) {
	r.GET("/knowposts/:id/comments", h.list)
	r.GET("/knowposts/:id/comments/:comment", h.get)
	r.POST("/knowposts/:id/comments", h.create)
	r.GET("/notifications/comments", h.inbox)
	r.PUT("/notifications/comments/:comment/read", h.markRead)
}

func routeID(c *gin.Context, name string) uint64 {
	id, err := strconv.ParseUint(c.Param(name), 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func queryID(c *gin.Context, name string) (uint64, error) {
	raw := c.Query(name)
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return 0, errcode.ErrBadRequest.WithMsg("无效的分页或讨论编号")
	}
	return id, nil
}

func fail(c *gin.Context, err error) {
	var app *errcode.AppError
	if errors.As(err, &app) {
		response.Error(c, app)
		return
	}
	middleware.RecordError(c, err)
	response.Error(c, errcode.ErrInternal.WithMsg("讨论服务暂不可用"))
}

func (h *Handler) list(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	post := routeID(c, "id")
	root, rootErr := queryID(c, "root_id")
	cursor, cursorErr := queryID(c, "cursor")
	if post == 0 || rootErr != nil || cursorErr != nil {
		fail(c, errcode.ErrBadRequest)
		return
	}
	viewer, _ := middleware.GetUserID(c)
	page, err := h.service.List(c.Request.Context(), post, viewer, root, cursor)
	if err != nil {
		fail(c, err)
		return
	}
	response.Success(c, page)
}

func (h *Handler) get(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	post, id := routeID(c, "id"), routeID(c, "comment")
	if post == 0 || id == 0 {
		fail(c, errcode.ErrBadRequest)
		return
	}
	viewer, _ := middleware.GetUserID(c)
	item, err := h.service.Get(c.Request.Context(), post, viewer, id)
	if err != nil {
		fail(c, err)
		return
	}
	response.Success(c, item)
}

func (h *Handler) create(c *gin.Context) {
	user, ok := middleware.GetUserID(c)
	if !ok {
		fail(c, errcode.ErrUnauthorized)
		return
	}
	post := routeID(c, "id")
	var input CreateRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 24<<10)
	if post == 0 || c.ShouldBindJSON(&input) != nil {
		fail(c, errcode.ErrBadRequest)
		return
	}
	id, err := h.service.Create(c.Request.Context(), post, user, input)
	if err != nil {
		fail(c, err)
		return
	}
	response.Created(c, gin.H{"id": strconv.FormatUint(id, 10)})
}

func (h *Handler) inbox(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	user, ok := middleware.GetUserID(c)
	if !ok {
		fail(c, errcode.ErrUnauthorized)
		return
	}
	cursor, err := queryID(c, "cursor")
	if err != nil {
		fail(c, err)
		return
	}
	page, err := h.service.Inbox(c.Request.Context(), user, cursor)
	if err != nil {
		fail(c, err)
		return
	}
	response.Success(c, page)
}

func (h *Handler) markRead(c *gin.Context) {
	user, ok := middleware.GetUserID(c)
	if !ok {
		fail(c, errcode.ErrUnauthorized)
		return
	}
	id := routeID(c, "comment")
	if id == 0 {
		fail(c, errcode.ErrBadRequest)
		return
	}
	if err := h.service.MarkRead(c.Request.Context(), user, id); err != nil {
		fail(c, err)
		return
	}
	response.NoContent(c)
}
