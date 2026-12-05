package storage

import (
	"context"
	"io"

	"github.com/minio/minio-go/v7"
	"github.com/zhiguang/app/pkg/errcode"
)

func (s *S3Storage) PutImage(ctx context.Context, key string, data io.Reader, size int64, contentType string) error {
	_, err := s.dataClient.PutObject(ctx, s.cfg.Bucket, key, data, size, minio.PutObjectOptions{ContentType: contentType})
	return err
}

func (s *S3Storage) OpenImage(ctx context.Context, key string) (io.ReadCloser, error) {
	body, _, _, err := (minio.Core{Client: s.dataClient}).GetObject(ctx, s.cfg.Bucket, key, minio.GetObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil, errcode.ErrNotFound
	}
	return body, err
}
