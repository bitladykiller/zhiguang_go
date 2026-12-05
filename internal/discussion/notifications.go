package discussion

import (
	"context"
	"database/sql"
	"time"

	"github.com/zhiguang/app/internal/outbox"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type Notification struct {
	CommentID  uint64    `json:"comment_id,string"`
	PostID     uint64    `json:"post_id,string"`
	PostTitle  string    `json:"post_title"`
	AuthorName string    `json:"author_name"`
	IsReply    bool      `json:"is_reply"`
	CreatedAt  time.Time `json:"created_at"`
	Read       bool      `json:"read"`
}

func (s *Service) Inbox(ctx context.Context, user, cursor uint64) (Page[Notification], error) {
	q := s.db.WithContext(ctx).Table("comment_notifications AS n").
		Joins("JOIN know_post_comments AS c ON c.id = n.comment_id").
		Joins("JOIN know_posts AS p ON p.id = c.post_id").
		Joins("JOIN users AS a ON a.id = c.author_id").
		Where("n.recipient_id = ?", user).Where(visiblePost, user).
		Select("n.comment_id, c.post_id, COALESCE(p.title, '') AS post_title, a.nickname AS author_name, c.root_id <> 0 AS is_reply, c.created_at, n.read_at IS NOT NULL AS `read`")
	if cursor != 0 {
		q = q.Where("n.comment_id < ?", cursor)
	}
	return readPage(q.Order("n.comment_id DESC"), func(n Notification) uint64 { return n.CommentID })
}

func (s *Service) MarkRead(ctx context.Context, user, id uint64) error {
	return s.db.WithContext(ctx).Exec("UPDATE comment_notifications SET read_at = CURRENT_TIMESTAMP(3) WHERE recipient_id = ? AND comment_id = ? AND read_at IS NULL", user, id).Error
}

type Worker struct {
	db     *gorm.DB
	wake   chan struct{}
	logger *zap.Logger
}

func NewWorker(db *gorm.DB, logger *zap.Logger) *Worker {
	return &Worker{db: db, wake: make(chan struct{}, 1), logger: logger}
}

func (w *Worker) String() string { return "comment-notifications" }

func (w *Worker) HandleRow(_ context.Context, row outbox.Row) error {
	if row.Type == EventCreated {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (w *Worker) Start(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for range 8 {
			attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
			count, err := w.process(attempt)
			cancel()
			if err != nil && ctx.Err() == nil {
				w.logger.Warn("project comment notifications", zap.Error(err))
			}
			if err != nil || count < 32 {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
	}
}

func (w *Worker) process(ctx context.Context) (int, error) {
	var jobs []struct {
		ID       uint64
		NotifyTo uint64
	}
	err := w.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw("SELECT id, notify_to FROM know_post_comments WHERE notify_to > 0 ORDER BY notify_to, id LIMIT 32 FOR UPDATE SKIP LOCKED").Scan(&jobs).Error; err != nil {
			return err
		}
		ids := make([]uint64, 0, len(jobs))
		for _, job := range jobs {
			if err := tx.Exec("INSERT INTO comment_notifications (comment_id, recipient_id) VALUES (?, ?) ON DUPLICATE KEY UPDATE comment_id = comment_id", job.ID, job.NotifyTo).Error; err != nil {
				return err
			}
			ids = append(ids, job.ID)
		}
		if len(ids) == 0 {
			return nil
		}
		return tx.Model(&Comment{}).Where("id IN ?", ids).Update("notify_to", nil).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return len(jobs), err
}
