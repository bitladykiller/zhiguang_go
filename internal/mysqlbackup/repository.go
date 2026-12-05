package mysqlbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/minio/minio-go/v7"
)

type repository struct {
	client *minio.Client
	bucket string
	prefix string
}

type position struct {
	File string `json:"file"`
	Pos  int64  `json:"position"`
}

type artifact struct {
	Key    string `json:"key"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type manifest struct {
	Scope  string    `json:"scope,omitempty"`
	Source string    `json:"source_uuid"`
	At     time.Time `json:"started_at"`
	Start  position  `json:"start"`
	Dump   artifact  `json:"dump"`
}

const instanceScope = "mysql-instance-v1"
const legacySchema = "zhiguang"

func dailyKey(day string) string { return "daily/" + day + ".json" }

func (r repository) readJSON(ctx context.Context, key string, dst any) (string, error) {
	obj, stat, _, err := (minio.Core{Client: r.client}).GetObject(ctx, r.bucket, r.prefix+"/"+key, minio.GetObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return "", os.ErrNotExist
	}
	if err != nil {
		return "", err
	}
	defer obj.Close()
	if stat.Size > 64*1024 {
		return "", errors.New("backup metadata too large")
	}
	return stat.ETag, json.NewDecoder(io.LimitReader(obj, 64*1024)).Decode(dst)
}

func (r repository) writeJSON(ctx context.Context, key string, payload any, etag string) error {
	_, err := r.replaceJSON(ctx, key, payload, etag)
	return err
}

func (r repository) replaceJSON(ctx context.Context, key string, payload any, etag string) (string, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	opts := minio.PutObjectOptions{ContentType: "application/json", DisableMultipart: true}
	if etag == "" {
		opts.SetMatchETagExcept("*")
	} else {
		opts.SetMatchETag(etag)
	}
	result, err := r.client.PutObject(ctx, r.bucket, r.prefix+"/"+key, bytes.NewReader(data), int64(len(data)), opts)
	if code := minio.ToErrorResponse(err).StatusCode; code == 412 || code == 409 {
		return "", errBusy
	}
	return result.ETag, err
}

func (r repository) upload(ctx context.Context, key, file string) (artifact, error) {
	sum, size, err := digest(file)
	if err != nil {
		return artifact{}, err
	}
	a := artifact{key + "/" + sum, sum, size}
	opts := minio.PutObjectOptions{UserMetadata: map[string]string{"sha256": sum}}
	if _, err = r.client.FPutObject(ctx, r.bucket, r.prefix+"/"+a.Key, file, opts); err != nil {
		return artifact{}, err
	}
	obj, err := r.client.GetObject(ctx, r.bucket, r.prefix+"/"+a.Key, minio.GetObjectOptions{})
	if err != nil {
		return artifact{}, err
	}
	defer obj.Close()
	h := sha256.New()
	n, err := io.Copy(h, obj)
	if err != nil || n != size || hex.EncodeToString(h.Sum(nil)) != sum {
		return artifact{}, fmt.Errorf("uploaded object verification failed: %s: %v", key, err)
	}
	return a, nil
}

func (r repository) download(ctx context.Context, a artifact, file string) error {
	err := r.client.FGetObject(ctx, r.bucket, r.prefix+"/"+a.Key, file, minio.GetObjectOptions{})
	if err != nil {
		return err
	}
	sum, size, err := digest(file)
	if err != nil || size != a.Size || sum != a.SHA256 {
		return fmt.Errorf("invalid backup object %s: %v", a.Key, err)
	}
	return nil
}

func digest(file string) (string, int64, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	size, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), size, err
}
