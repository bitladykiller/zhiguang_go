package storage

import (
	"mime"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

var allowedExtensions = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true, ".gif": true, ".webp": true,
	".mp4": true, ".mov": true, ".avi": true,
	".pdf": true, ".doc": true, ".docx": true,
}

var folderPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$`)

type StorageHandler struct {
	svc ObjectStorage
}

func NewStorageHandler(svc ObjectStorage) *StorageHandler {
	return &StorageHandler{svc: svc}
}

func (h *StorageHandler) RegisterRoutes(r *gin.RouterGroup) {
	st := r.Group("/storage")
	st.POST("/presign", h.Presign)
	st.GET("/download", h.Download)
}

func (h *StorageHandler) Presign(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	if h.svc == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("storage service is unavailable"))
		return
	}

	var req StoragePresignRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid request"))
		return
	}
	if !isValidFileName(req.FileName) {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid file name"))
		return
	}
	if req.Folder != "" && (len(req.Folder) > 100 || !folderPattern.MatchString(req.Folder)) {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid folder"))
		return
	}
	mediaType, _, err := mime.ParseMediaType(req.ContentType)
	if err != nil || !strings.Contains(mediaType, "/") {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid content type"))
		return
	}
	key := h.svc.GenerateObjectKey(uid, req.Folder, req.FileName)
	uploadURL, err := h.svc.PresignUpload(c.Request.Context(), key, req.ContentType)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	c.Header("Cache-Control", "no-store")
	response.Created(c, StoragePresignResponse{
		UploadURL: uploadURL,
		ObjectKey: key,
		Headers:   map[string]string{"Content-Type": req.ContentType},
		ExpireAt:  time.Now().Add(h.svc.PresignExpiry()),
	})
}

func (h *StorageHandler) Download(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	if h.svc == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("storage service is unavailable"))
		return
	}
	key := c.Query("object_key")
	if !ownsObject(uid, key) {
		response.Error(c, errcode.ErrForbidden)
		return
	}
	signed, err := h.svc.PresignDownload(c.Request.Context(), key)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}
	c.Header("Cache-Control", "no-store")
	response.Success(c, gin.H{"download_url": signed, "expire_at": time.Now().Add(h.svc.PresignExpiry())})
}

func isValidFileName(name string) bool {
	if name == "" || len(name) > 255 || strings.ContainsAny(name, "/\\\x00\r\n") {
		return false
	}
	return allowedExtensions[strings.ToLower(filepath.Ext(name))]
}
