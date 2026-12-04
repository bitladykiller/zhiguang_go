package storage

import (
	"path/filepath"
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

// StorageHandler 暴露 OSS 存储相关 HTTP 接口。
type StorageHandler struct {
	svc StorageServiceInterface
}

// NewStorageHandler 创建 OSS 存储处理器实例。
func NewStorageHandler(svc StorageServiceInterface) *StorageHandler {
	return &StorageHandler{svc: svc}
}

// RegisterRoutes 在给定的路由组下注册 OSS 存储相关 HTTP 接口。
func (h *StorageHandler) RegisterRoutes(r *gin.RouterGroup) {
	st := r.Group("/storage")
	{
		st.POST("/presign", h.Presign)
	}
}

// Presign 处理 POST /storage/presign，生成 OSS 直传预签名 URL。
func (h *StorageHandler) Presign(c *gin.Context) {
	_, ok := middleware.GetUserID(c)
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

	objectKey := h.svc.GenerateObjectKey(req.Folder, req.FileName)
	expiry := h.svc.PresignExpiry()

	uploadURL, err := h.svc.GeneratePresignedPutURL(objectKey, expiry)
	if err != nil {
		middleware.RecordError(c, err)
		response.Error(c, httputil.ToAppError(err))
		return
	}

	response.Created(c, StoragePresignResponse{
		UploadURL: uploadURL,
		ObjectKey: objectKey,
		PublicURL: h.svc.PublicURL(objectKey),
		ExpireAt:  time.Now().Add(expiry),
	})
}

// isValidFileName 对上传文件名称做白名单校验，防止路径遍历和非法扩展名。
func isValidFileName(fileName string) bool {
	if fileName == "" {
		return false
	}
	if len(fileName) > 255 {
		return false
	}
	if strings.Contains(fileName, "../") || strings.Contains(fileName, "..\\") ||
		strings.Contains(fileName, "/") || strings.Contains(fileName, "\\") {
		return false
	}

	ext := strings.ToLower(filepath.Ext(fileName))
	return allowedExtensions[ext]
}
