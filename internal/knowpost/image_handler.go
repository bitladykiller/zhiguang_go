package knowpost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/httputil"
	"github.com/zhiguang/app/pkg/middleware"
	"github.com/zhiguang/app/pkg/response"
)

const maxImageBytes = 8 << 20

var imageNamePattern = regexp.MustCompile(`^[a-f0-9]{64}\.(jpg|png|webp|gif)$`)

var imageTypes = map[string]string{
	".jpg": "image/jpeg", ".png": "image/png", ".webp": "image/webp", ".gif": "image/gif",
}

type ImageStore interface {
	PutImage(context.Context, string, io.Reader, int64, string) error
	OpenImage(context.Context, string) (io.ReadCloser, error)
}

func (h *KnowPostHandler) SetImageStore(store ImageStore) {
	h.images = store
}

func postImagePrefix(id uint64) string {
	return "/api/v1/knowposts/" + strconv.FormatUint(id, 10) + "/images/"
}

func postImageKey(id uint64, name string) string {
	return "knowposts/" + strconv.FormatUint(id, 10) + "/" + name
}

func validateImageReferences(id uint64, images []string) error {
	for _, image := range images {
		if strings.HasPrefix(image, "/api/v1/knowposts/") {
			name, ok := strings.CutPrefix(image, postImagePrefix(id))
			if !ok || !imageNamePattern.MatchString(name) {
				return errcode.ErrBadRequest.WithMsg("invalid post image reference")
			}
		}
	}
	return nil
}

func (h *KnowPostHandler) UploadImage(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		response.Error(c, errcode.ErrUnauthorized)
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("invalid id"))
		return
	}
	post, err := h.readSvc.GetDetail(c.Request.Context(), id, &uid)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	if post.AuthorID != strconv.FormatUint(uid, 10) {
		response.Error(c, errcode.ErrForbidden)
		return
	}
	if h.images == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("image storage is unavailable"))
		return
	}

	data, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxImageBytes))
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"code": 413, "message": "图片不能超过 8 MiB"})
		return
	}
	if err != nil {
		response.Error(c, errcode.ErrBadRequest.WithMsg("could not read image"))
		return
	}
	contentType := http.DetectContentType(data)
	var extension string
	for ext, supported := range imageTypes {
		if supported == contentType {
			extension = ext
			break
		}
	}
	if extension == "" {
		response.Error(c, errcode.ErrBadRequest.WithMsg("请上传 JPG、PNG、WebP 或 GIF 图片"))
		return
	}
	name := fmt.Sprintf("%x%s", sha256.Sum256(data), extension)
	if err := h.images.PutImage(c.Request.Context(), postImageKey(id, name), bytes.NewReader(data), int64(len(data)), contentType); err != nil {
		middleware.RecordError(c, err)
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("image storage is unavailable"))
		return
	}
	response.Created(c, gin.H{"url": postImagePrefix(id) + name})
}

func (h *KnowPostHandler) ReadImage(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	name := c.Param("name")
	if err != nil || !imageNamePattern.MatchString(name) {
		response.Error(c, errcode.ErrNotFound)
		return
	}
	var viewer *uint64
	if uid, ok := middleware.GetUserID(c); ok {
		viewer = &uid
	}
	post, err := h.readSvc.GetDetail(c.Request.Context(), id, viewer)
	if err != nil {
		response.Error(c, httputil.ToAppError(err))
		return
	}
	if !slices.Contains(post.Images, postImagePrefix(id)+name) {
		response.Error(c, errcode.ErrNotFound)
		return
	}
	if h.images == nil {
		response.Error(c, errcode.ErrServiceUnavailable.WithMsg("image storage is unavailable"))
		return
	}
	body, err := h.images.OpenImage(c.Request.Context(), postImageKey(id, name))
	if err != nil {
		if errors.Is(err, errcode.ErrNotFound) {
			response.Error(c, errcode.ErrNotFound)
		} else {
			middleware.RecordError(c, err)
			response.Error(c, errcode.ErrServiceUnavailable.WithMsg("image storage is unavailable"))
		}
		return
	}
	defer body.Close()
	c.Header("X-Content-Type-Options", "nosniff")
	c.DataFromReader(http.StatusOK, -1, imageTypes[path.Ext(name)], body, nil)
}
