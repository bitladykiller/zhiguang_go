package knowpost

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

func (h *KnowPostHandler) SetVideos(service *VideoService) { h.videos = service }

func (h *KnowPostHandler) registerVideoRoutes(r *gin.RouterGroup) {
	r.POST("/:id/video-uploads", h.videoUpload("create"))
	r.GET("/:id/video-uploads", h.videoUpload("active"))
	r.GET("/:id/video-uploads/:session", h.videoUpload("status"))
	r.POST("/:id/video-uploads/:session/part-urls", h.videoUpload("sign"))
	r.POST("/:id/video-uploads/:session/complete", h.videoUpload("complete"))
	r.DELETE("/:id/video-uploads/:session", h.videoUpload("cancel"))
	r.GET("/:id/video/playback", h.videoPlayback)
}

func videoError(c *gin.Context, err error) {
	var app *errcode.AppError
	if errors.As(err, &app) {
		response.Error(c, app)
		return
	}
	middleware.RecordError(c, err)
	response.Error(c, errcode.ErrServiceUnavailable.WithMsg("视频服务暂不可用，请稍后重试"))
}

func videoResponse(c *gin.Context, data videoStatus) {
	if data.State == "initializing" || data.State == "completing" || data.State == "verifying" {
		c.JSON(http.StatusAccepted, response.APIResponse[videoStatus]{Code: 0, Message: "accepted", Data: data})
		return
	}
	response.Success(c, data)
}

func (h *KnowPostHandler) videoUpload(action string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "private, no-store")
		uid, ok := middleware.GetUserID(c)
		if !ok {
			response.Error(c, errcode.ErrUnauthorized)
			return
		}
		post, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil {
			response.Error(c, errcode.ErrBadRequest)
			return
		}
		if h.videos == nil {
			response.Error(c, errcode.ErrServiceUnavailable)
			return
		}
		ctx := c.Request.Context()
		s := h.videos
		if action == "create" {
			var plan videoPlan
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 16<<10)
			if c.ShouldBindJSON(&plan) != nil {
				response.Error(c, errcode.ErrBadRequest)
				return
			}
			u, err := s.create(ctx, post, uid, plan)
			if err != nil {
				videoError(c, err)
				return
			}
			videoResponse(c, u.status())
			return
		}
		id := c.Param("session")
		if id != "" {
			if _, err := uuid.Parse(id); err != nil {
				response.Error(c, errcode.ErrBadRequest)
				return
			}
		}
		u, err := s.find(ctx, post, uid, id)
		if err != nil {
			videoError(c, err)
			return
		}
		switch action {
		case "active", "status":
			data, err := s.status(ctx, u)
			if err != nil {
				videoError(c, err)
				return
			}
			videoResponse(c, data)
		case "sign":
			var req struct {
				Manifest string `json:"manifest_id"`
				Parts    []int  `json:"parts"`
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
			if c.ShouldBindJSON(&req) != nil {
				response.Error(c, errcode.ErrBadRequest)
				return
			}
			urls, err := s.sign(ctx, u, req.Manifest, req.Parts)
			if err != nil {
				videoError(c, err)
				return
			}
			response.Success(c, urls)
		case "complete":
			data, err := s.requestComplete(ctx, u)
			if err != nil {
				videoError(c, err)
				return
			}
			videoResponse(c, data)
		case "cancel":
			if err := s.cancel(ctx, u); err != nil {
				videoError(c, err)
				return
			}
			response.NoContent(c)
		}
	}
}

func (h *KnowPostHandler) videoPlayback(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest)
		return
	}
	if h.videos == nil {
		response.Error(c, errcode.ErrNotFound)
		return
	}
	uid, _ := middleware.GetUserID(c)
	url, err := h.videos.playback(c.Request.Context(), id, uid)
	if err != nil {
		videoError(c, err)
		return
	}
	response.Success(c, gin.H{"url": url})
}
