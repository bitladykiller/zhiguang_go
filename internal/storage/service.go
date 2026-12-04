package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aliyun/aliyun-oss-go-sdk/oss"
	"github.com/google/uuid"

	"github.com/zhiguang/app/pkg/config"
)

// OssStorageService 管理 OSS 对象存储相关操作，实现 ObjectStorage 接口。
//
// 它提供直传 OSS 的预签名 URL，以及对象公开访问地址的构造能力。
type OssStorageService struct {
	client *oss.Client
	bucket *oss.Bucket
	cfg    *config.OssConfig
}

// 编译期断言：*OssStorageService 实现了 ObjectStorage 接口。
var _ ObjectStorage = (*OssStorageService)(nil)

// NewOssStorageService 创建 OSS 客户端以及 bucket 引用。
func NewOssStorageService(cfg *config.OssConfig) (*OssStorageService, error) {
	client, err := oss.New(cfg.Endpoint, cfg.AccessKeyID, cfg.AccessKeySecret)
	if err != nil {
		return nil, fmt.Errorf("create oss client: %w", err)
	}

	bucket, err := client.Bucket(cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("get bucket: %w", err)
	}

	return &OssStorageService{client: client, bucket: bucket, cfg: cfg}, nil
}

// GeneratePresignedPutURL 生成一个限时有效的 PUT 预签名 URL。
// 客户端可直接用此 URL 上传文件到 OSS，无需经过业务服务中转。
func (s *OssStorageService) GeneratePresignedPutURL(objectKey string, expiry time.Duration) (string, error) {
	return s.bucket.SignURL(objectKey, oss.HTTPPut, int64(expiry.Seconds()))
}

// PublicURL 生成 OSS 对象的公开访问 URL。
// 如果配置了自定义域名（CDN）则优先使用，否则退回 OSS 默认域名。
func (s *OssStorageService) PublicURL(objectKey string) string {
	if s.cfg.PublicDomain != "" {
		domain := strings.TrimRight(s.cfg.PublicDomain, "/")
		return fmt.Sprintf("https://%s/%s", domain, objectKey)
	}
	return fmt.Sprintf("https://%s.%s/%s", s.cfg.Bucket, s.cfg.Endpoint, objectKey)
}

// GenerateObjectKey 为新上传对象生成一个唯一的 OSS object key。
func (s *OssStorageService) GenerateObjectKey(folder, fileName string) string {
	f := folder
	if f == "" {
		f = s.cfg.Folder
	}
	if f == "" {
		f = "uploads"
	}
	return fmt.Sprintf("%s/%s_%s", f, uuid.New().String()[:8], fileName)
}

// PresignExpiry 返回预签名 URL 过期时间。
//
// 功能：优先使用配置值，未配置则返回默认值 10 分钟。
func (s *OssStorageService) PresignExpiry() time.Duration {
	if s.cfg.PresignExpiryMs > 0 {
		return time.Duration(s.cfg.PresignExpiryMs) * time.Millisecond
	}
	return 10 * time.Minute
}

// GeneratePresignedGetURL 生成一个限时有效的 GET 预签名 URL。
// 客户端可用此 URL 直接下载 OSS 对象，无需经过业务服务中转。
func (s *OssStorageService) GeneratePresignedGetURL(objectKey string, expiry time.Duration) (string, error) {
	return s.bucket.SignURL(objectKey, oss.HTTPGet, int64(expiry.Seconds()))
}

// DeleteObject 删除 OSS 中指定的对象。
func (s *OssStorageService) DeleteObject(ctx context.Context, objectKey string) error {
	return s.bucket.DeleteObject(objectKey)
}

// HeadObject 获取 OSS 对象的元信息（Content-Type、Content-Length、ETag 等）。
func (s *OssStorageService) HeadObject(ctx context.Context, objectKey string) (map[string]string, error) {
	props, err := s.bucket.GetObjectDetailedMeta(objectKey)
	if err != nil {
		return nil, err
	}
	result := make(map[string]string, len(props))
	for k, v := range props {
		result[k] = v[0]
	}
	return result, nil
}
