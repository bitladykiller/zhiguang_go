package knowpost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (s *VideoService) Start(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		for range 4 {
			worked, err := s.work(ctx)
			if err != nil && ctx.Err() == nil {
				s.logger.Warn("process video upload", zap.Error(err))
			}
			if !worked || ctx.Err() != nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *VideoService) work(ctx context.Context) (bool, error) {
	var u videoUpload
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := tx.Raw("SELECT * FROM know_post_video_uploads WHERE next_attempt_at <= UTC_TIMESTAMP(6) AND (lease_until IS NULL OR lease_until <= UTC_TIMESTAMP(6)) ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE SKIP LOCKED").Scan(&u).Error
		if err != nil || u.ID == "" {
			return err
		}
		u.LeaseVersion++
		return tx.Model(&videoUpload{}).Where("id = ?", u.ID).Updates(map[string]any{"lease_until": gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL 90 SECOND"), "lease_version": u.LeaseVersion}).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil || u.ID == "" {
		return false, err
	}
	op, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err = s.processVideo(op, u); err != nil {
		retry, cancelRetry := context.WithTimeout(ctx, 3*time.Second)
		defer cancelRetry()
		_, writeErr := s.updateJob(s.db.WithContext(retry), u, map[string]any{"lease_until": nil, "next_attempt_at": gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL 10 SECOND")})
		return true, errors.Join(err, writeErr)
	}
	return true, nil
}

func (s *VideoService) updateJob(db *gorm.DB, u videoUpload, values map[string]any) (bool, error) {
	result := db.Model(&videoUpload{}).Where("id = ? AND state = ? AND lease_version = ? AND lease_until > UTC_TIMESTAMP(6)", u.ID, u.State, u.LeaseVersion).Updates(values)
	return result.RowsAffected == 1, result.Error
}

func (s *VideoService) transition(ctx context.Context, u videoUpload, state string, next any, extra map[string]any) error {
	if extra == nil {
		extra = map[string]any{}
	}
	extra["state"], extra["next_attempt_at"], extra["lease_until"] = state, next, nil
	_, err := s.updateJob(s.db.WithContext(ctx), u, extra)
	return err
}

func (s *VideoService) processVideo(ctx context.Context, u videoUpload) error {
	now := time.Now().UTC()
	if (u.State == "uploading" || u.State == "initializing") && !now.Before(u.expiryUTC()) {
		return s.transition(ctx, u, "expired", videoDue(2*time.Minute), map[string]any{"active_slot": nil})
	}
	switch u.State {
	case "initializing":
		ids, err := s.store.VideoUploadIDs(ctx, u.ObjectKey)
		if err != nil {
			return err
		}
		var id string
		if len(ids) > 0 {
			id = ids[0]
		} else {
			id, err = s.store.BeginVideo(ctx, u.ObjectKey, u.ID, u.ManifestID)
		}
		if err != nil {
			return err
		}
		return s.transition(ctx, u, "uploading", gorm.Expr("expires_at"), map[string]any{"storage_upload_id": id})
	case "uploading":
		return s.transition(ctx, u, "uploading", gorm.Expr("expires_at"), nil)
	case "completing":
		return s.mergeVideo(ctx, u)
	case "verifying":
		return s.verifyVideo(ctx, u)
	case "cancelled", "expired", "failed":
		ids, err := s.store.VideoUploadIDs(ctx, u.ObjectKey)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := s.store.AbortVideo(ctx, u.ObjectKey, id); err != nil {
				return err
			}
		}
		if err := s.store.DeleteVideo(ctx, u.ObjectKey); err != nil {
			return err
		}
		// Check again after previously signed requests have had time to drain.
		if !u.CleanupRecheck {
			return s.transition(ctx, u, u.State, videoDue(12*time.Minute), map[string]any{"cleanup_recheck": true})
		}
		if len(ids) > 0 {
			return s.transition(ctx, u, u.State, videoDue(2*time.Minute), nil)
		}
		return s.transition(ctx, u, u.State, nil, nil)
	default:
		return fmt.Errorf("invalid video job state %q", u.State)
	}
}

func videoDue(delay time.Duration) clause.Expr {
	return gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL ? SECOND", int(delay.Seconds()))
}

func (s *VideoService) checkObject(ctx context.Context, u videoUpload) (minio.ObjectInfo, bool, error) {
	info, err := s.store.StatVideo(ctx, u.ObjectKey)
	if err != nil {
		switch minio.ToErrorResponse(err).Code {
		case "NoSuchKey", "NotFound":
			return info, false, nil
		}
		return info, false, err
	}
	if info.Size != u.SizeBytes || info.UserMetadata["Upload-Session"] != u.ID || info.UserMetadata["Manifest-Id"] != u.ManifestID {
		// Metadata casing differs across S3 implementations.
		if info.Size != u.SizeBytes || info.Metadata.Get("X-Amz-Meta-Upload-Session") != u.ID || info.Metadata.Get("X-Amz-Meta-Manifest-Id") != u.ManifestID {
			return info, false, fmt.Errorf("merged video metadata mismatch")
		}
	}
	return info, true, nil
}

func (s *VideoService) mergeVideo(ctx context.Context, u videoUpload) error {
	_, exists, err := s.checkObject(ctx, u)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if exists {
		return s.transition(ctx, u, "verifying", videoDue(0), nil)
	}
	parts, err := s.store.VideoParts(ctx, u.ObjectKey, u.StorageUploadID)
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchUpload" && now.After(u.expiryUTC().Add(24*time.Hour)) {
			return s.transition(ctx, u, "failed", videoDue(2*time.Minute), map[string]any{"active_slot": nil, "last_error": "存储上传会话已失效"})
		}
		return err
	}
	valid, missing, err := u.partition(parts)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		if len(u.CompletionParts) > 0 {
			return fmt.Errorf("video parts missing after completion intent")
		}
		return s.transition(ctx, u, "uploading", gorm.Expr("expires_at"), map[string]any{"last_error": "仍有分片待上传"})
	}
	if len(u.CompletionParts) > 0 {
		if err := json.Unmarshal(u.CompletionParts, &valid); err != nil {
			return err
		}
	} else {
		encoded, err := json.Marshal(valid)
		if err != nil {
			return err
		}
		owned, err := s.updateJob(s.db.WithContext(ctx), u, map[string]any{"completion_parts": encoded})
		if err != nil || !owned {
			return err
		}
	}
	err = s.store.CompleteVideo(ctx, u.ObjectKey, u.StorageUploadID, valid)
	if minio.ToErrorResponse(err).Code == "InvalidPart" {
		// The frozen checksums permit refreshing ETags without changing the file.
		current, listErr := s.store.VideoParts(ctx, u.ObjectKey, u.StorageUploadID)
		if listErr != nil {
			return listErr
		}
		refreshed, missing, partErr := u.partition(current)
		if partErr != nil {
			return partErr
		}
		if len(missing) > 0 {
			return err
		}
		encoded, marshalErr := json.Marshal(refreshed)
		if marshalErr != nil {
			return marshalErr
		}
		return s.transition(ctx, u, "completing", videoDue(time.Second), map[string]any{"completion_parts": encoded})
	}
	if err != nil {
		return err
	}
	return s.transition(ctx, u, "verifying", videoDue(0), nil)
}

var errUnsupportedVideo = errors.New("unsupported MP4")

func probeMP4(ctx context.Context, url string) (int64, error) {
	cmd := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "http,https,tcp,tls", "-max_alloc", "67108864", "-probesize", "8388608", "-analyzeduration", "5000000", "-f", "mov", "-enable_drefs", "0", "-show_entries", "format=duration:format_tags=major_brand:stream=codec_name,codec_type", "-of", "json", url)
	data, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if ctx.Err() == nil && errors.As(err, &exit) {
			if strings.Contains(string(exit.Stderr), "Invalid data found") || strings.Contains(string(exit.Stderr), "moov atom not found") {
				return 0, errUnsupportedVideo
			}
		}
		return 0, fmt.Errorf("probe video: %w", err)
	}
	var info struct {
		Format struct {
			Duration string
			Tags     map[string]string
		}
		Streams []struct {
			CodecName string `json:"codec_name"`
			CodecType string `json:"codec_type"`
		}
	}
	if err := json.Unmarshal(data, &info); err != nil {
		return 0, err
	}
	brand := info.Format.Tags["major_brand"]
	if len(brand) != 4 || brand == "qt  " {
		return 0, errUnsupportedVideo
	}
	duration, err := strconv.ParseFloat(info.Format.Duration, 64)
	if err != nil || !(duration > 0 && duration <= float64(1<<40)) {
		return 0, errUnsupportedVideo
	}
	hasVideo := false
	for _, stream := range info.Streams {
		switch stream.CodecType {
		case "video":
			if stream.CodecName != "h264" {
				return 0, errUnsupportedVideo
			}
			hasVideo = true
		case "audio":
			if stream.CodecName != "aac" {
				return 0, errUnsupportedVideo
			}
		}
	}
	if !hasVideo {
		return 0, errUnsupportedVideo
	}
	return int64(duration * 1000), nil
}

func (s *VideoService) verifyVideo(ctx context.Context, u videoUpload) error {
	info, exists, err := s.checkObject(ctx, u)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("merged video unavailable")
	}
	url, err := s.store.VideoURL(ctx, u.ObjectKey, true)
	if err != nil {
		return err
	}
	duration, err := s.probe(ctx, url)
	if errors.Is(err, errUnsupportedVideo) {
		return s.transition(ctx, u, "failed", videoDue(2*time.Minute), map[string]any{"active_slot": nil, "last_error": "请上传 H.264 视频和可选 AAC 音频的 MP4"})
	}
	if err != nil {
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		post, err := lockVideoPost(tx, u.PostID)
		if err != nil {
			return err
		}
		if post.Status != KnowPostStatusDraft || post.CreatorID != u.OwnerID {
			return fmt.Errorf("video draft changed")
		}
		owned, err := s.updateJob(tx, u, map[string]any{"state": "ready", "lease_until": nil, "next_attempt_at": nil, "last_error": ""})
		if err != nil || !owned {
			return err
		}
		return tx.Create(&postVideo{ID: u.ID, PostID: u.PostID, ObjectKey: u.ObjectKey, SizeBytes: u.SizeBytes, DurationMS: duration, ETag: info.ETag}).Error
	})
}
