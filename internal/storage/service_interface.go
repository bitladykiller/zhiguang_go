package storage

import (
	"context"
	"time"
)

// ObjectStorage issues short-lived URLs for objects in a private bucket.
type ObjectStorage interface {
	PresignUpload(ctx context.Context, key, contentType string) (string, error)
	PresignDownload(ctx context.Context, key string) (string, error)
	GenerateObjectKey(uid uint64, folder, fileName string) string
	PresignExpiry() time.Duration
}
