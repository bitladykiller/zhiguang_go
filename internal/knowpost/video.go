package knowpost

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/zhiguang/app/internal/storage"
	"github.com/zhiguang/app/pkg/errcode"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	videoPartSize   = 8 << 20
	videoMaxSize    = 512 << 20
	videoSessionTTL = 24 * time.Hour
	videoRetention  = 14 * 24 * time.Hour
)

type videoStore interface {
	BeginVideo(context.Context, string, string, string) (string, error)
	SignVideoPart(context.Context, string, string, int, string, time.Duration) (string, error)
	VideoParts(context.Context, string, string) ([]storage.VideoPart, error)
	CompleteVideo(context.Context, string, string, []storage.VideoPart) error
	StatVideo(context.Context, string) (minio.ObjectInfo, error)
	VideoURL(context.Context, string, bool) (string, error)
	VideoUploadIDs(context.Context, string) ([]string, error)
	AbortVideo(context.Context, string, string) error
	DeleteVideo(context.Context, string) error
}

type VideoService struct {
	db     *gorm.DB
	store  videoStore
	logger *zap.Logger
	probe  func(context.Context, string) (int64, error)
}

func NewVideoService(db *gorm.DB, store videoStore, logger *zap.Logger) *VideoService {
	return &VideoService{db: db, store: store, logger: logger, probe: probeMP4}
}

type videoUpload struct {
	ID                                string
	PostID, OwnerID                   uint64
	ActiveSlot                        *uint8
	ManifestID                        string
	Manifest                          []byte
	SizeBytes, PartSize               int64
	ObjectKey, StorageUploadID, State string
	CompletionParts                   []byte
	LastError                         string
	ExpiresAt                         time.Time
	NextAttemptAt, LeaseUntil         *time.Time
	LeaseVersion                      uint64
	CleanupRecheck                    bool
}

func (videoUpload) TableName() string { return "know_post_video_uploads" }

func (u videoUpload) expiryUTC() time.Time {
	t := u.ExpiresAt
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

type postVideo struct {
	ID                    string
	PostID                uint64
	ObjectKey             string
	SizeBytes, DurationMS int64
	ETag                  string `gorm:"column:etag"`
}

func (postVideo) TableName() string { return "know_post_videos" }

type videoPlan struct {
	Size      int64    `json:"size_bytes"`
	Checksums []string `json:"checksums"`
}

type videoStatus struct {
	ID         string    `json:"session_id"`
	ManifestID string    `json:"manifest_id"`
	State      string    `json:"state"`
	Size       int64     `json:"size_bytes"`
	PartSize   int64     `json:"part_size_bytes"`
	ExpiresAt  time.Time `json:"expires_at"`
	Confirmed  []int     `json:"confirmed_parts"`
	Missing    []int     `json:"missing_parts"`
	VideoID    string    `json:"video_id,omitempty"`
	Error      string    `json:"error,omitempty"`
}

func (p videoPlan) id() (string, error) {
	if p.Size < 1 || p.Size > videoMaxSize || int64(len(p.Checksums)) != (p.Size+videoPartSize-1)/videoPartSize {
		return "", errcode.ErrBadRequest.WithMsg("invalid video size or part count")
	}
	h := sha256.New()
	h.Write([]byte{1})
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(p.Size)))
	h.Write(binary.BigEndian.AppendUint64(nil, videoPartSize))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(p.Checksums))))
	for _, sum := range p.Checksums {
		digest, err := base64.StdEncoding.Strict().DecodeString(sum)
		if err != nil || len(digest) != sha256.Size || base64.StdEncoding.EncodeToString(digest) != sum {
			return "", errcode.ErrBadRequest.WithMsg("invalid video part checksum")
		}
		h.Write(digest)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func lockVideoPost(tx *gorm.DB, id uint64) (KnowPost, error) {
	var post KnowPost
	err := tx.Table("know_posts").Select("id", "creator_id", "status", "visible").Clauses(clause.Locking{Strength: "UPDATE"}).Take(&post, "id = ?", id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = errcode.ErrNotFound
	}
	return post, err
}

func (s *VideoService) create(ctx context.Context, postID, uid uint64, plan videoPlan) (videoUpload, error) {
	id, err := plan.id()
	if err != nil {
		return videoUpload{}, err
	}
	manifest, err := json.Marshal(plan.Checksums)
	if err != nil {
		return videoUpload{}, err
	}
	var u videoUpload
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Serialize quota reservations even when the author uses multiple drafts.
		var owner uint64
		if err := tx.Table("users").Select("id").Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", uid).Take(&owner).Error; err != nil {
			return err
		}
		post, err := lockVideoPost(tx, postID)
		if err != nil {
			return err
		}
		if post.CreatorID != uid || post.Status != KnowPostStatusDraft {
			return errcode.ErrNotFound
		}
		err = tx.Where("post_id = ? AND active_slot = 1", postID).Take(&u).Error
		if err == nil {
			if u.ManifestID != id {
				return errcode.ErrConflict.WithMsg("请先取消当前视频上传")
			}
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var count int64
		if err := tx.Model(&videoUpload{}).Where("owner_id = ? AND active_slot = 1 AND state <> 'ready'", uid).Count(&count).Error; err != nil {
			return err
		}
		if count >= 4 {
			return errcode.ErrConflict.WithMsg("活跃视频上传已达上限")
		}
		slot := uint8(1)
		session := uuid.NewString()
		if err := tx.Model(&videoUpload{}).Create(map[string]any{
			"id": session, "post_id": postID, "owner_id": uid, "active_slot": slot, "manifest_id": id,
			"manifest": manifest, "size_bytes": plan.Size, "part_size": videoPartSize,
			"object_key": "post-videos/" + session + ".mp4", "state": "initializing",
			"expires_at":      gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL ? HOUR", int(videoSessionTTL.Hours())),
			"next_attempt_at": gorm.Expr("UTC_TIMESTAMP(6)"),
		}).Error; err != nil {
			return err
		}
		return tx.Take(&u, "id = ?", session).Error
	})
	return u, err
}

func (s *VideoService) find(ctx context.Context, postID, uid uint64, id string) (videoUpload, error) {
	var u videoUpload
	q := s.db.WithContext(ctx).Where("post_id = ? AND owner_id = ?", postID, uid)
	if id == "" {
		q = q.Where("active_slot = 1")
	} else {
		q = q.Where("id = ?", id)
	}
	err := q.Take(&u).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = errcode.ErrNotFound
	}
	return u, err
}

func (u videoUpload) status() videoStatus {
	state := u.State
	if (state == "uploading" || state == "initializing") && !time.Now().Before(u.expiryUTC()) {
		state = "expired"
	}
	result := videoStatus{ID: u.ID, ManifestID: u.ManifestID, State: state, Size: u.SizeBytes, PartSize: u.PartSize, ExpiresAt: u.expiryUTC(), Error: u.LastError, Confirmed: []int{}, Missing: []int{}}
	if state == "ready" {
		result.VideoID = u.ID
	}
	return result
}

func (u videoUpload) partition(parts []storage.VideoPart) ([]storage.VideoPart, []int, error) {
	var sums []string
	if err := json.Unmarshal(u.Manifest, &sums); err != nil {
		return nil, nil, err
	}
	byNumber := make(map[int]storage.VideoPart, len(parts))
	for _, part := range parts {
		byNumber[part.Number] = part
	}
	valid := make([]storage.VideoPart, 0, len(parts))
	missing := []int{}
	for i, sum := range sums {
		n := i + 1
		size := min(u.PartSize, u.SizeBytes-int64(i)*u.PartSize)
		part, ok := byNumber[n]
		if !ok || part.Size != size || part.SHA256 != sum || part.ETag == "" {
			missing = append(missing, n)
			continue
		}
		valid = append(valid, part)
	}
	return valid, missing, nil
}

func (s *VideoService) status(ctx context.Context, u videoUpload) (videoStatus, error) {
	result := u.status()
	if result.State != "uploading" {
		return result, nil
	}
	parts, err := s.store.VideoParts(ctx, u.ObjectKey, u.StorageUploadID)
	if err != nil {
		latest, readErr := s.find(ctx, u.PostID, u.OwnerID, u.ID)
		if readErr == nil && latest.status().State != "uploading" {
			return latest.status(), nil
		}
		if readErr == nil && minio.ToErrorResponse(err).Code == "NoSuchUpload" {
			_, exists, statErr := s.checkObject(ctx, latest)
			if statErr != nil {
				return result, statErr
			}
			if !exists {
				failed := s.db.WithContext(ctx).Model(&videoUpload{}).
					Where("id = ? AND state = 'uploading' AND storage_upload_id = ?", latest.ID, latest.StorageUploadID).
					Updates(map[string]any{"state": "failed", "active_slot": nil, "last_error": "存储上传会话已失效，请重新上传",
						"lease_until": nil, "lease_version": gorm.Expr("lease_version + 1"), "next_attempt_at": gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL 2 MINUTE")})
				if failed.Error != nil {
					return result, failed.Error
				}
				latest, readErr = s.find(ctx, u.PostID, u.OwnerID, u.ID)
				if readErr != nil {
					return result, readErr
				}
				return latest.status(), nil
			}
		}
		return result, err
	}
	valid, missing, err := u.partition(parts)
	for _, part := range valid {
		result.Confirmed = append(result.Confirmed, part.Number)
	}
	result.Missing = missing
	return result, err
}

type videoPartURL struct {
	Number int    `json:"number"`
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

func (s *VideoService) sign(ctx context.Context, u videoUpload, manifest string, numbers []int) ([]videoPartURL, error) {
	ttl := min(10*time.Minute, time.Until(u.expiryUTC()))
	if u.State != "uploading" || ttl < time.Second || u.ManifestID != manifest {
		return nil, errcode.ErrConflict.WithMsg("视频上传会话不可续签")
	}
	if len(numbers) == 0 || len(numbers) > 8 {
		return nil, errcode.ErrBadRequest
	}
	var sums []string
	if err := json.Unmarshal(u.Manifest, &sums); err != nil {
		return nil, err
	}
	urls := make([]videoPartURL, 0, len(numbers))
	seen := map[int]bool{}
	for _, n := range numbers {
		if n < 1 || n > len(sums) || seen[n] {
			return nil, errcode.ErrBadRequest
		}
		seen[n] = true
		signed, err := s.store.SignVideoPart(ctx, u.ObjectKey, u.StorageUploadID, n, sums[n-1], ttl)
		if err != nil {
			return nil, err
		}
		urls = append(urls, videoPartURL{Number: n, URL: signed, SHA256: sums[n-1]})
	}
	return urls, nil
}

func (s *VideoService) requestComplete(ctx context.Context, u videoUpload) (videoStatus, error) {
	if u.status().State == "uploading" {
		err := s.db.WithContext(ctx).Model(&videoUpload{}).Where("id = ? AND state = 'uploading' AND expires_at > UTC_TIMESTAMP(6)", u.ID).
			Updates(map[string]any{"state": "completing", "next_attempt_at": gorm.Expr("UTC_TIMESTAMP(6)"), "last_error": ""}).Error
		if err != nil {
			return videoStatus{}, err
		}
	}
	latest, err := s.find(ctx, u.PostID, u.OwnerID, u.ID)
	if err != nil {
		return videoStatus{}, err
	}
	switch latest.State {
	case "completing", "verifying", "ready":
		return latest.status(), nil
	default:
		return latest.status(), errcode.ErrConflict.WithMsg("视频尚未进入合并阶段")
	}
}

func cancelVideo(tx *gorm.DB, postID uint64, id string, keepPublished bool) error {
	q := tx.Model(&videoUpload{}).Where("post_id = ? AND active_slot = 1", postID)
	if id != "" {
		q = q.Where("id = ?", id)
	}
	cleanupAt := any(gorm.Expr("UTC_TIMESTAMP(6) + INTERVAL 2 MINUTE"))
	if keepPublished {
		cleanupAt = gorm.Expr("CASE WHEN state = 'ready' THEN UTC_TIMESTAMP(6) + INTERVAL ? HOUR ELSE UTC_TIMESTAMP(6) + INTERVAL 2 MINUTE END", int(videoRetention.Hours()))
	}
	if err := q.Updates(map[string]any{"active_slot": nil, "next_attempt_at": cleanupAt, "state": "cancelled", "lease_until": nil, "lease_version": gorm.Expr("lease_version + 1")}).Error; err != nil {
		return err
	}
	deleteVideo := tx.Where("post_id = ?", postID)
	if id != "" {
		deleteVideo = deleteVideo.Where("id = ?", id)
	}
	return deleteVideo.Delete(&postVideo{}).Error
}

func (s *VideoService) cancel(ctx context.Context, u videoUpload) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		post, err := lockVideoPost(tx, u.PostID)
		if err != nil {
			return err
		}
		if post.CreatorID != u.OwnerID || post.Status != KnowPostStatusDraft {
			return errcode.ErrConflict
		}
		return cancelVideo(tx, u.PostID, u.ID, false)
	})
}

func (s *VideoService) playback(ctx context.Context, postID, uid uint64) (string, error) {
	var video postVideo
	err := s.db.WithContext(ctx).Table("know_post_videos AS v").Select("v.*").
		Joins("JOIN know_posts AS p ON p.id = v.post_id").
		Where("v.post_id = ? AND p.status <> 'deleted' AND (p.creator_id = ? OR (p.status = 'published' AND p.visible = 'public'))", postID, uid).Take(&video).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", errcode.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("load playback: %w", err)
	}
	return s.store.VideoURL(ctx, video.ObjectKey, false)
}
