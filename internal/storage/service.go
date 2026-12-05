package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"github.com/zhiguang/app/pkg/config"
)

type S3Storage struct {
	client     *minio.Client
	dataClient *minio.Client
	cfg        config.S3Config
}

var _ ObjectStorage = (*S3Storage)(nil)

func NewS3Storage(cfg config.S3Config) (*S3Storage, error) {
	if err := s3utils.CheckValidBucketNameStrict(cfg.Bucket); err != nil {
		return nil, fmt.Errorf("s3 bucket: %w", err)
	}
	if cfg.AccessKeyID == "" || cfg.AccessKeySecret == "" {
		return nil, fmt.Errorf("s3 credentials are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	client, err := newS3Client(cfg.Endpoint, cfg)
	if err != nil {
		return nil, err
	}
	dataClient := client
	if cfg.InternalEndpoint != "" && cfg.InternalEndpoint != cfg.Endpoint {
		dataClient, err = newS3Client(cfg.InternalEndpoint, cfg)
		if err != nil {
			return nil, fmt.Errorf("s3 internal endpoint: %w", err)
		}
	}
	return &S3Storage{client: client, dataClient: dataClient, cfg: cfg}, nil
}

func newS3Client(origin string, cfg config.S3Config) (*minio.Client, error) {
	endpoint, err := url.Parse(origin)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
		(endpoint.Path != "" && endpoint.Path != "/") || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.User != nil {
		return nil, fmt.Errorf("s3 endpoint must be an HTTP or HTTPS origin")
	}
	lookup := minio.BucketLookupAuto
	if cfg.PathStyle {
		lookup = minio.BucketLookupPath
	}
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKeyID, cfg.AccessKeySecret, ""),
		Secure:       endpoint.Scheme == "https",
		Region:       cfg.Region,
		BucketLookup: lookup,
	})
	if err != nil {
		return nil, fmt.Errorf("create s3 client: %w", err)
	}
	return client, nil
}

func (s *S3Storage) PresignUpload(ctx context.Context, key, contentType string) (string, error) {
	signed, err := s.client.PresignHeader(ctx, http.MethodPut, s.cfg.Bucket, key, s.PresignExpiry(), nil,
		http.Header{"Content-Type": {contentType}})
	if err != nil {
		return "", err
	}
	return signed.String(), nil
}

func (s *S3Storage) PresignDownload(ctx context.Context, key string) (string, error) {
	signed, err := s.client.PresignedGetObject(ctx, s.cfg.Bucket, key, s.PresignExpiry(),
		url.Values{"response-content-disposition": {"attachment"}})
	if err != nil {
		return "", err
	}
	return signed.String(), nil
}

func (s *S3Storage) GenerateObjectKey(uid uint64, folder, fileName string) string {
	if folder == "" {
		folder = "uploads"
	}
	return path.Join(userPrefix(uid), folder, uuid.NewString()+"_"+fileName)
}

func userPrefix(uid uint64) string {
	return "users/" + strconv.FormatUint(uid, 10) + "/"
}

func ownsObject(uid uint64, key string) bool {
	return strings.HasPrefix(key, userPrefix(uid)) && len(key) > len(userPrefix(uid)) &&
		path.Clean(key) == key && !strings.ContainsAny(key, "\\\x00")
}

func (s *S3Storage) PresignExpiry() time.Duration {
	if s.cfg.PresignExpiryMs <= 0 {
		return 10 * time.Minute
	}
	return time.Duration(s.cfg.PresignExpiryMs) * time.Millisecond
}
