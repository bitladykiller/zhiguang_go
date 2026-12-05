package discussion

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/idgen"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const EventCreated = "KnowPostCommentCreated"

const visiblePost = "p.status = 'published' AND (p.visible = 'public' OR p.creator_id = ?)"

type Service struct {
	db  *gorm.DB
	ids *idgen.SnowflakeGenerator
}

func NewService(db *gorm.DB, ids *idgen.SnowflakeGenerator) *Service {
	return &Service{db: db, ids: ids}
}

type Comment struct {
	ID          uint64    `json:"id,string"`
	PostID      uint64    `json:"post_id,string"`
	AuthorID    uint64    `json:"author_id,string"`
	AuthorName  string    `json:"author_name" gorm:"->"`
	RootID      uint64    `json:"root_id,string"`
	ReplyToID   *uint64   `json:"reply_to_id,string,omitempty"`
	ReplyToName string    `json:"reply_to_name,omitempty" gorm:"->"`
	Body        string    `json:"body"`
	CreatedAt   time.Time `json:"created_at" gorm:"->"`
	RequestID   string    `json:"-"`
	NotifyTo    *uint64   `json:"-"`
}

func (Comment) TableName() string { return "know_post_comments" }

type CreateRequest struct {
	Body      string  `json:"body"`
	RequestID string  `json:"request_id"`
	ReplyToID *uint64 `json:"reply_to_id,string"`
}

func (s *Service) Create(ctx context.Context, postID, author uint64, input CreateRequest) (uint64, error) {
	body := strings.TrimSpace(input.Body)
	request, err := uuid.Parse(input.RequestID)
	if err != nil || request == uuid.Nil || body == "" || !utf8.ValidString(body) || utf8.RuneCountInString(body) > 2000 {
		return 0, errcode.ErrBadRequest.WithMsg("评论须包含 1 至 2000 个字符，并携带有效的请求编号")
	}
	var result uint64
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var post struct{ CreatorID uint64 }
		err := tx.Table("know_posts AS p").Select("p.creator_id").Where("p.id = ?", postID).Where(visiblePost, author).
			Clauses(clause.Locking{Strength: "SHARE"}).Take(&post).Error
		if err != nil {
			return discussionError(err)
		}
		recipient := post.CreatorID
		comment := Comment{ID: s.ids.NextID(), PostID: postID, AuthorID: author, ReplyToID: input.ReplyToID, Body: body, RequestID: request.String()}
		if input.ReplyToID != nil {
			var parent Comment
			if err := tx.Select("id", "root_id", "author_id").Take(&parent, "id = ? AND post_id = ?", *input.ReplyToID, postID).Error; err != nil {
				return discussionError(err)
			}
			comment.RootID = parent.RootID
			if comment.RootID == 0 {
				comment.RootID = parent.ID
			}
			recipient = parent.AuthorID
		}
		if recipient != author {
			comment.NotifyTo = &recipient
		}
		// An identical request can arrive at both Go instances.
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&comment).Error; err != nil {
			return err
		}
		var stored Comment
		if err := tx.Where("author_id = ? AND request_id = ?", author, comment.RequestID).Take(&stored).Error; err != nil {
			return err
		}
		if stored.PostID != postID || stored.Body != body || !sameReply(stored.ReplyToID, input.ReplyToID) {
			return errcode.ErrConflict.WithMsg("该请求编号已用于另一条评论")
		}
		result = stored.ID
		if stored.ID != comment.ID || comment.NotifyTo == nil {
			return nil
		}
		return outbox.InsertEvent(ctx, tx, outbox.OutboxEvent{
			ID: s.ids.NextID(), AggregateType: "comment", AggregateID: &comment.ID, EventType: EventCreated, Payload: json.RawMessage("{}"),
		})
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return result, err
}

func sameReply(a, b *uint64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func discussionError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errcode.ErrNotFound
	}
	return err
}

type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor uint64 `json:"next_cursor,string,omitempty"`
}

func commentQuery(db *gorm.DB, viewer uint64) *gorm.DB {
	return db.Table("know_post_comments AS c").Joins("JOIN know_posts AS p ON p.id = c.post_id").Where(visiblePost, viewer).
		Joins("JOIN users AS a ON a.id = c.author_id").
		Joins("LEFT JOIN know_post_comments AS parent ON parent.id = c.reply_to_id").
		Joins("LEFT JOIN users AS recipient ON recipient.id = parent.author_id").
		Select("c.id, c.post_id, c.author_id, a.nickname AS author_name, c.root_id, c.reply_to_id, recipient.nickname AS reply_to_name, c.body, c.created_at")
}

func (s *Service) List(ctx context.Context, postID, viewer, root, cursor uint64) (Page[Comment], error) {
	db := s.db.WithContext(ctx)
	var postIDCheck uint64
	if err := db.Table("know_posts AS p").Select("p.id").Where("p.id = ?", postID).Where(visiblePost, viewer).Take(&postIDCheck).Error; err != nil {
		return Page[Comment]{}, discussionError(err)
	}
	if root != 0 {
		var id uint64
		if err := db.Model(&Comment{}).Select("id").Where("id = ? AND post_id = ? AND root_id = 0", root, postID).Take(&id).Error; err != nil {
			return Page[Comment]{}, discussionError(err)
		}
	}
	q := commentQuery(db, viewer).Where("c.post_id = ? AND c.root_id = ?", postID, root)
	if cursor != 0 {
		q = q.Where("c.id < ?", cursor)
	}
	return readPage(q.Order("c.id DESC"), func(c Comment) uint64 { return c.ID })
}

func (s *Service) Get(ctx context.Context, postID, viewer, id uint64) (Comment, error) {
	var item Comment
	err := commentQuery(s.db.WithContext(ctx), viewer).Where("c.post_id = ? AND c.id = ?", postID, id).Take(&item).Error
	return item, discussionError(err)
}

func readPage[T any](q *gorm.DB, id func(T) uint64) (Page[T], error) {
	const size = 20
	page := Page[T]{Items: make([]T, 0, size+1)}
	if err := q.Limit(size + 1).Scan(&page.Items).Error; err != nil {
		return page, err
	}
	if len(page.Items) > size {
		page.Items = page.Items[:size]
		page.NextCursor = id(page.Items[size-1])
	}
	return page, nil
}
