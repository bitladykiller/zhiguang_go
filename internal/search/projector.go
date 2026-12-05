package search

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/zhiguang/app/pkg/jsonutil"
)

type CounterReader interface {
	GetCountsBatch(ctx context.Context, entityType string, ids, metrics []string) (map[string]map[string]int32, error)
}

// searchIndexSourceRow 是在索引投影过程中从 know_posts JOIN users 获取的原始行。
// 包含搜索引擎索引所需的全部字段，通过一次关联查询从 MySQL 加载。
type searchIndexSourceRow struct {
	ID             uint64     `gorm:"column:id"`
	TagID          *uint64    `gorm:"column:tag_id"`
	Title          *string    `gorm:"column:title"`
	Description    *string    `gorm:"column:description"`
	Body           *string    `gorm:"column:body"`
	ImgURLs        *string    `gorm:"column:img_urls"`
	Tags           *string    `gorm:"column:tags"`
	CreatorID      uint64     `gorm:"column:creator_id"`
	AuthorAvatar   *string    `gorm:"column:author_avatar"`
	AuthorNickname string     `gorm:"column:author_nickname"`
	AuthorTagJSON  *string    `gorm:"column:author_tag_json"`
	Status         string     `gorm:"column:status"`
	Visible        string     `gorm:"column:visible"`
	IsTop          bool       `gorm:"column:is_top"`
	PublishTime    *time.Time `gorm:"column:publish_time"`
}

// KnowPostProjector builds a search document from the current MySQL state.
type KnowPostProjector struct {
	db        *gorm.DB
	searchSvc *SearchService
	counter   CounterReader
	logger    *zap.Logger
}

// NewKnowPostProjector 创建一个搜索索引投影器实例。
func NewKnowPostProjector(db *gorm.DB, searchSvc *SearchService, counter CounterReader, logger *zap.Logger) *KnowPostProjector {
	if db == nil || searchSvc == nil {
		return nil
	}
	return &KnowPostProjector{
		db:        db,
		searchSvc: searchSvc,
		counter:   counter,
		logger:    logger,
	}
}

func (p *KnowPostProjector) documents(ctx context.Context, jobs []searchJob) ([]*SearchIndexDoc, error) {
	ids := make([]uint64, len(jobs))
	for i, job := range jobs {
		ids[i] = job.PostID
	}
	var rows []searchIndexSourceRow
	err := p.db.WithContext(ctx).Raw(`
SELECT
    know_posts.id,
    know_posts.tag_id,
    know_posts.title,
    know_posts.description,
    know_post_contents.body,
    know_posts.img_urls,
    know_posts.tags,
    know_posts.creator_id,
    know_posts.status,
    know_posts.visible,
    know_posts.is_top,
    know_posts.publish_time,
    users.avatar AS author_avatar,
    COALESCE(users.nickname, '') AS author_nickname,
    users.tags_json AS author_tag_json
FROM know_posts
LEFT JOIN users ON know_posts.creator_id = users.id
LEFT JOIN know_post_contents ON know_post_contents.post_id = know_posts.id
WHERE know_posts.id IN ?
`, ids).Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("build search document: db query: %w", err)
	}
	byID := make(map[uint64]searchIndexSourceRow, len(rows))
	publicIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
		if row.Status == "published" && row.Visible == "public" {
			publicIDs = append(publicIDs, strconv.FormatUint(row.ID, 10))
		}
	}
	var counts map[string]map[string]int32
	if p.counter != nil && len(publicIDs) > 0 {
		countCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		counts, err = p.counter.GetCountsBatch(countCtx, "knowpost", publicIDs, []string{"like", "fav"})
		cancel()
		if err != nil {
			p.logger.Warn("failed to get counts for search index", zap.Error(err))
		}
	}
	docs := make([]*SearchIndexDoc, 0, len(jobs))
	for _, id := range ids {
		docID := strconv.FormatUint(id, 10)
		row, ok := byID[id]
		switch {
		case !ok:
			docs = append(docs, &SearchIndexDoc{ID: docID, Status: "deleted"})
		case row.Status != "published" || row.Visible != "public":
			docs = append(docs, &SearchIndexDoc{ID: docID, Status: row.Status, Visible: row.Visible})
		default:
			docs = append(docs, buildSearchDocument(row, counts[docID]))
		}
	}
	return docs, nil
}

func buildSearchDocument(row searchIndexSourceRow, metrics map[string]int32) *SearchIndexDoc {
	body := strings.TrimSpace(strValue(row.Body))
	if body == "" {
		body = strings.TrimSpace(strValue(row.Description))
	}
	doc := &SearchIndexDoc{
		ID:            strconv.FormatUint(row.ID, 10),
		Title:         strings.TrimSpace(strValue(row.Title)),
		Description:   strings.TrimSpace(strValue(row.Description)),
		Body:          body,
		TagID:         row.TagID,
		Tags:          jsonutil.ParseStringArray(row.Tags),
		AuthorID:      strconv.FormatUint(row.CreatorID, 10),
		AuthorAvatar:  row.AuthorAvatar,
		AuthorName:    row.AuthorNickname,
		AuthorTagJSON: row.AuthorTagJSON,
		ImgURLs:       jsonutil.ParseStringArray(row.ImgURLs),
		LikeCount:     int64(metrics["like"]),
		FavCount:      int64(metrics["fav"]),
		ViewCount:     0,
		IsTop:         row.IsTop,
		Status:        row.Status,
		Visible:       row.Visible,
		TitleSuggest:  strings.TrimSpace(strValue(row.Title)),
		Suggest:       buildSuggestField(row.Title, row.Tags),
	}
	if row.PublishTime != nil {
		value := row.PublishTime.UTC().Format(time.RFC3339)
		doc.PublishTime = &value
	}
	return doc
}

// buildSuggestField 从标题和标签构建补全词，无有效输入时返回 nil。
func buildSuggestField(title *string, tags *string) *SuggestField {
	inputs := make([]string, 0, 1)
	if text := strings.TrimSpace(strValue(title)); text != "" {
		inputs = append(inputs, text)
	}
	for _, tag := range jsonutil.ParseStringArray(tags) {
		tag = strings.TrimSpace(tag)
		if tag != "" {
			inputs = append(inputs, tag)
		}
	}
	if len(inputs) == 0 {
		return nil
	}
	return &SuggestField{Input: inputs}
}

// strValue 安全解引用 *string，nil 时返回空字符串。
func strValue(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}
