package discussion

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/zhiguang/app/internal/outbox"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/errcode"
	"github.com/zhiguang/app/pkg/idgen"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestDiscussionMySQL(t *testing.T) {
	dsn := os.Getenv("ZG_DISCUSSION_TEST_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL with migrations 001 and 011")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	must(t, err)
	pool, err := db.DB()
	must(t, err)
	t.Cleanup(func() { pool.Close() })
	ctx := t.Context()
	must(t, db.Exec("INSERT INTO users(id,nickname) VALUES (100,'作者'),(101,'读者'),(102,'访客')").Error)
	must(t, db.Exec("INSERT INTO know_posts(id,creator_id,status,visible) VALUES (11,100,'published','public'),(12,100,'published','private'),(13,100,'draft','public')").Error)
	nodes := make([]*Service, 2)
	for i := range nodes {
		gen, err := idgen.NewSnowflakeGenerator(&config.IDGeneratorConfig{WorkerID: i + 1})
		must(t, err)
		nodes[i] = NewService(db, gen)
	}
	a, b := nodes[0], nodes[1]
	input := CreateRequest{Body: "一条评论", RequestID: uuid.NewString()}
	var wg sync.WaitGroup
	var created [2]uint64
	var failures [2]error
	for i, service := range nodes {
		wg.Go(func() { created[i], failures[i] = service.Create(ctx, 11, 101, input) })
	}
	wg.Wait()
	for _, err := range failures {
		must(t, err)
	}
	root := created[0]
	if root == 0 || root != created[1] {
		t.Fatalf("duplicate request IDs: %v", created)
	}
	checkDiscussionCount(t, db.Table("know_post_comments").Where("post_id = ?", 11), 1)
	checkDiscussionCount(t, db.Table("outbox AS o").
		Joins("JOIN know_post_comments AS c ON c.id = o.aggregate_id").
		Where("o.type = ? AND c.post_id = ?", EventCreated, 11), 1)

	_, err = b.Create(ctx, 11, 101, CreateRequest{Body: "另一条评论", RequestID: input.RequestID})
	checkCode(t, err, errcode.CodeConflict)
	_, err = b.Create(ctx, 12, 101, input)
	checkCode(t, err, errcode.CodeNotFound)
	_, err = b.Create(ctx, 13, 100, input)
	checkCode(t, err, errcode.CodeNotFound)
	_, err = b.Create(ctx, 12, 100, CreateRequest{Body: "错误知文", RequestID: uuid.NewString(), ReplyToID: &root})
	checkCode(t, err, errcode.CodeNotFound)
	reply, err := b.Create(ctx, 11, 100, CreateRequest{Body: "作者回复", RequestID: uuid.NewString(), ReplyToID: &root})
	must(t, err)
	nested, err := a.Create(ctx, 11, 101, CreateRequest{Body: "楼内追问", RequestID: uuid.NewString(), ReplyToID: &reply})
	must(t, err)
	comment, err := b.Get(ctx, 11, 0, nested)
	must(t, err)
	if comment.RootID != root || comment.ReplyToName != "作者" || comment.AuthorName != "读者" || comment.CreatedAt.IsZero() {
		t.Fatalf("incorrect nested comment: %+v", comment)
	}
	thread, err := b.List(ctx, 11, 0, root, 0)
	must(t, err)
	if len(thread.Items) != 2 || thread.Items[0].ID != nested {
		t.Fatalf("unexpected thread: %+v", thread)
	}

	for range 21 {
		_, err := a.Create(ctx, 11, 100, CreateRequest{Body: "作者补充", RequestID: uuid.NewString()})
		must(t, err)
	}
	first, err := b.List(ctx, 11, 0, 0, 0)
	must(t, err)
	second, err := a.List(ctx, 11, 0, 0, first.NextCursor)
	must(t, err)
	if len(first.Items) != 20 || first.NextCursor == 0 || len(second.Items) != 2 || second.Items[1].ID != root || second.NextCursor != 0 {
		t.Fatalf("pagination: page 1 size %d cursor %d, page 2 %+v", len(first.Items), first.NextCursor, second)
	}

	w1, w2 := NewWorker(db, zap.NewNop()), NewWorker(db, zap.NewNop())
	must(t, w1.HandleRow(ctx, outbox.Row{Type: EventCreated}))
	must(t, w1.HandleRow(ctx, outbox.Row{Type: EventCreated}))
	for i, w := range []*Worker{w1, w2} {
		wg.Go(func() { _, failures[i] = w.process(ctx) })
	}
	wg.Wait()
	for _, err := range failures {
		must(t, err)
	}
	drain(t, ctx, w2)
	checkDiscussionCount(t, db.Table("comment_notifications AS n").
		Joins("JOIN know_post_comments AS c ON c.id = n.comment_id").Where("c.post_id = ?", 11), 3)
	reader, err := b.Inbox(ctx, 101, 0)
	must(t, err)
	if len(reader.Items) != 1 || reader.Items[0].CommentID != reply || !reader.Items[0].IsReply || reader.Items[0].Read {
		t.Fatalf("reader inbox: %+v", reader)
	}
	must(t, b.MarkRead(ctx, 102, reply))
	reader, err = b.Inbox(ctx, 101, 0)
	must(t, err)
	if reader.Items[0].Read {
		t.Fatal("other account changed unread state")
	}
	must(t, a.MarkRead(ctx, 101, reply))
	// Recreate pending work as if it were replayed after delivery.
	must(t, db.Model(&Comment{}).Where("id = ?", reply).Update("notify_to", 101).Error)
	drain(t, ctx, w1)
	reader, err = b.Inbox(ctx, 101, 0)
	must(t, err)
	if len(reader.Items) != 1 || !reader.Items[0].Read {
		t.Fatalf("replay changed delivered notification: %+v", reader)
	}
	must(t, db.Exec("UPDATE know_posts SET visible = 'private' WHERE id = 11").Error)
	reader, err = b.Inbox(ctx, 101, 0)
	must(t, err)
	if len(reader.Items) != 0 {
		t.Fatalf("private comment leaked: %+v", reader)
	}
	_, err = b.Get(ctx, 11, 101, reply)
	checkCode(t, err, errcode.CodeNotFound)
	must(t, db.Exec("UPDATE know_posts SET status = 'deleted' WHERE id = 11").Error)
	owner, err := b.Inbox(ctx, 100, 0)
	must(t, err)
	if len(owner.Items) != 0 {
		t.Fatalf("deleted post still in inbox: %+v", owner)
	}
}

func checkDiscussionCount(t *testing.T, query *gorm.DB, want int64) {
	t.Helper()
	var got int64
	must(t, query.Count(&got).Error)
	if got != want {
		t.Fatalf("got %d rows, want %d", got, want)
	}
}

func drain(t *testing.T, ctx context.Context, w *Worker) {
	t.Helper()
	count, err := w.process(ctx)
	must(t, err)
	if count >= 32 {
		t.Fatalf("unexpected backlog: %d", count)
	}
}

func checkCode(t *testing.T, err error, want errcode.ErrorCode) {
	t.Helper()
	var app *errcode.AppError
	if !errors.As(err, &app) || app.Code != want {
		t.Fatalf("got %v, expected code %d", err, want)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
