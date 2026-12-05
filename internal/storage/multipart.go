package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/minio/minio-go/v7"
)

type VideoPart struct {
	Number int
	Size   int64
	ETag   string
	SHA256 string
}

func (s *S3Storage) BeginVideo(ctx context.Context, key, session, manifest string) (string, error) {
	core := minio.Core{Client: s.dataClient}
	return core.NewMultipartUpload(ctx, s.cfg.Bucket, key, minio.PutObjectOptions{
		ContentType:  "video/mp4",
		UserMetadata: map[string]string{"X-Amz-Checksum-Algorithm": "SHA256", "upload-session": session, "manifest-id": manifest},
	})
}

func (s *S3Storage) SignVideoPart(ctx context.Context, key, uploadID string, number int, checksum string, ttl time.Duration) (string, error) {
	query := url.Values{"uploadId": {uploadID}, "partNumber": {strconv.Itoa(number)}}
	header := http.Header{}
	header.Set("x-amz-checksum-sha256", checksum)
	signed, err := s.client.PresignHeader(ctx, http.MethodPut, s.cfg.Bucket, key, ttl, query, header)
	if err != nil {
		return "", err
	}
	return signed.String(), nil
}

func (s *S3Storage) VideoParts(ctx context.Context, key, uploadID string) ([]VideoPart, error) {
	core := minio.Core{Client: s.dataClient}
	var parts []VideoPart
	for marker := 0; ; {
		page, err := core.ListObjectParts(ctx, s.cfg.Bucket, key, uploadID, marker, 1000)
		if err != nil {
			return nil, err
		}
		for _, part := range page.ObjectParts {
			parts = append(parts, VideoPart{part.PartNumber, part.Size, part.ETag, part.ChecksumSHA256})
		}
		if !page.IsTruncated {
			return parts, nil
		}
		if page.NextPartNumberMarker <= marker {
			return nil, fmt.Errorf("invalid multipart pagination marker")
		}
		marker = page.NextPartNumberMarker
	}
}

func (s *S3Storage) CompleteVideo(ctx context.Context, key, uploadID string, parts []VideoPart) error {
	core := minio.Core{Client: s.dataClient}
	complete := make([]minio.CompletePart, 0, len(parts))
	for _, part := range parts {
		complete = append(complete, minio.CompletePart{PartNumber: part.Number, ETag: part.ETag, ChecksumSHA256: part.SHA256})
	}
	_, err := core.CompleteMultipartUpload(ctx, s.cfg.Bucket, key, uploadID, complete, minio.PutObjectOptions{})
	return err
}

func (s *S3Storage) StatVideo(ctx context.Context, key string) (minio.ObjectInfo, error) {
	return s.dataClient.StatObject(ctx, s.cfg.Bucket, key, minio.StatObjectOptions{})
}

func (s *S3Storage) VideoURL(ctx context.Context, key string, internal bool) (string, error) {
	client := s.client
	if internal {
		client = s.dataClient
	}
	signed, err := client.PresignedGetObject(ctx, s.cfg.Bucket, key, 5*time.Minute, nil)
	if err != nil {
		return "", err
	}
	return signed.String(), nil
}

func (s *S3Storage) VideoUploadIDs(ctx context.Context, key string) ([]string, error) {
	core := minio.Core{Client: s.dataClient}
	var ids []string
	for keyMarker, idMarker := "", ""; ; {
		page, err := core.ListMultipartUploads(ctx, s.cfg.Bucket, key, keyMarker, idMarker, "", 1000)
		if err != nil {
			return nil, err
		}
		for _, upload := range page.Uploads {
			if upload.Key == key {
				ids = append(ids, upload.UploadID)
			}
		}
		if !page.IsTruncated {
			return ids, nil
		}
		if page.NextKeyMarker == keyMarker && page.NextUploadIDMarker == idMarker {
			return nil, fmt.Errorf("invalid multipart upload pagination marker")
		}
		keyMarker, idMarker = page.NextKeyMarker, page.NextUploadIDMarker
	}
}

func (s *S3Storage) AbortVideo(ctx context.Context, key, uploadID string) error {
	core := minio.Core{Client: s.dataClient}
	if err := core.AbortMultipartUpload(ctx, s.cfg.Bucket, key, uploadID); minio.ToErrorResponse(err).Code != "NoSuchUpload" {
		return err
	}
	return nil
}

func (s *S3Storage) DeleteVideo(ctx context.Context, key string) error {
	return s.dataClient.RemoveObject(ctx, s.cfg.Bucket, key, minio.RemoveObjectOptions{})
}
