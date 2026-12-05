// Package search 实现基于 Elasticsearch 的内容搜索能力，
// 同时提供面向知文内容的自动补全建议功能。
//
// 主要特性：
//   - 基于 BM25 相关性评分的全文检索
//   - 使用 function_score 融合 BM25 与 like_count / view_count 的权重，
//     使热门内容能获得合理的排序提升。
//   - 使用 search_after 游标分页，替代传统的 from/size 深分页，
//     避免深分页场景下 ES 集群的排序性能问题。
//   - 基于 completion suggester 的前缀自动补全，
//     同时支持标题和标签作为补全建议的来源。
//   - 索引映射与 Java 版对齐，确保同集群下混用 Java/Go 应用时索引兼容。
//
// 数据同步流程：
//
// 知文事务登记索引任务，Kafka 消息唤醒任务处理，定时扫描补偿漏投。
package search

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"go.uber.org/zap"

	"github.com/zhiguang/app/pkg/jsonutil"
)

// SearchIndexDoc 是知文内容在 ES 中的文档结构。
type SearchIndexDoc struct {
	ID            string        `json:"id"`
	Title         string        `json:"title"`
	Description   string        `json:"description"`
	Body          string        `json:"body,omitempty"`
	TagID         *uint64       `json:"tag_id,omitempty"`
	Tags          []string      `json:"tags"`
	AuthorID      string        `json:"author_id"`
	AuthorAvatar  *string       `json:"author_avatar,omitempty"`
	AuthorName    string        `json:"author_name"`
	AuthorTagJSON *string       `json:"author_tag_json,omitempty"`
	ImgURLs       []string      `json:"img_urls,omitempty"`
	LikeCount     int64         `json:"like_count"`
	FavCount      int64         `json:"favorite_count"`
	ViewCount     int64         `json:"view_count"`
	PublishTime   *string       `json:"publish_time,omitempty"`
	IsTop         bool          `json:"is_top"`
	Status        string        `json:"status"`
	Visible       string        `json:"visible"`
	TitleSuggest  string        `json:"title_suggest,omitempty"`
	Suggest       *SuggestField `json:"suggest,omitempty"`
}

// closeESBody 安全关闭 ES 响应体，记录关闭错误。
func (s *SearchService) closeESBody(res *esapi.Response) {
	if res != nil && res.Body != nil {
		if err := res.Body.Close(); err != nil {
			s.logger.Warn("close es response body failed", zap.Error(err))
		}
	}
}

// readESError 读取 ES 错误响应体并返回格式化错误。
func (s *SearchService) readESError(res *esapi.Response, opName string) error {
	body, readErr := io.ReadAll(res.Body)
	if readErr != nil {
		return fmt.Errorf("%s error (status=%d, failed to read body: %w)", opName, res.StatusCode, readErr)
	}
	return fmt.Errorf("%s failed: %s", opName, string(body))
}

type SuggestField struct {
	Input  []string `json:"input"`
	Weight int      `json:"weight,omitempty"`
}

// SearchResponse 是搜索接口的响应结构，对齐 Java 版返回。
type SearchResponse struct {
	Items     []FeedItem `json:"items"`
	NextAfter *string    `json:"next_after,omitempty"`
	HasMore   bool       `json:"has_more"`
}

// SearchCounterClient 是搜索结果增强对计数模块的最小依赖（消费侧窄接口）。
//
// 此前它是 counter 完整接口的类型别名——搜索只用 3 个方法却依赖全部 13 个，
// counter 任何签名演进都会波及本模块（本次 GetLikers 游标改造即触发过一次连锁编译失败）。
type SearchCounterClient interface {
	GetCounts(ctx context.Context, entityType, entityID string, metrics []string) (map[string]int32, error)
	BatchIsLiked(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
	BatchIsFaved(ctx context.Context, userID uint64, entityType string, entityIDs []string) (map[string]bool, error)
}

// indexMapping 是知文搜索索引的 ES mapping 模板。
const indexMapping = `{
  "settings": {
    "number_of_shards": 1,
    "analysis": {
      "analyzer": {
        "zh_analyzer": {
          "type": "standard"
        }
      }
    }
  },
  "mappings": {
    "properties": {
      "id":           { "type": "keyword" },
      "title":        { "type": "text", "analyzer": "zh_analyzer" },
      "description":  { "type": "text", "analyzer": "zh_analyzer" },
      "tag_id":       { "type": "long" },
      "tags":         { "type": "keyword" },
      "author_id":    { "type": "keyword" },
      "author_avatar": { "type": "keyword", "index": false },
      "author_name":  { "type": "text" },
      "author_tag_json": { "type": "keyword", "index": false },
      "img_urls":     { "type": "keyword", "index": false },
      "body":         { "type": "text", "analyzer": "zh_analyzer" },
      "like_count":   { "type": "long" },
      "favorite_count": { "type": "long" },
      "view_count":   { "type": "long" },
      "publish_time": { "type": "date" },
      "is_top":       { "type": "boolean" },
      "status":       { "type": "keyword" },
      "visible":      { "type": "keyword" },
      "title_suggest": { "type": "completion", "analyzer": "zh_analyzer" },
      "suggest":      { "type": "completion", "analyzer": "zh_analyzer" }
    }
  }
}`

// ESConfig 封装 Elasticsearch 连接配置参数。
type ESConfig struct {
	URIs       []string
	IndexName  string
	MaxRetries int
}

// SearchService 封装 Elasticsearch 客户端并提供搜索相关操作。
type SearchService struct {
	client     *elasticsearch.Client
	indexName  string
	counter    SearchCounterClient
	logger     *zap.Logger
	visibility *PublicPostLookup
}

func (s *SearchService) liveAlias() string { return s.indexName + "-live" }

func (s *SearchService) SetPublicPostLookup(lookup *PublicPostLookup) {
	s.visibility = lookup
}

// NewSearchService creates the client. The worker prepares the index.
func NewSearchService(cfg ESConfig, counter SearchCounterClient, logger *zap.Logger) (*SearchService, error) {
	client, err := elasticsearch.NewClient(elasticsearch.Config{
		Addresses:     cfg.URIs,
		MaxRetries:    cfg.MaxRetries,
		RetryOnStatus: []int{502, 503, 504, 429},
	})
	if err != nil {
		return nil, fmt.Errorf("create es client: %w", err)
	}

	return &SearchService{client: client, indexName: cfg.IndexName, counter: counter, logger: logger}, nil
}

// EnsureIndex 确保搜索别名可用，必要时创建物理索引或补齐旧映射。
func (s *SearchService) EnsureIndex(ctx context.Context) error {
	if _, exists, err := s.aliasTarget(ctx); err != nil || exists {
		return err
	}
	res, err := s.client.Indices.Exists([]string{s.indexName}, s.client.Indices.Exists.WithContext(ctx))
	if err != nil {
		return err
	}
	defer s.closeESBody(res)

	if res.StatusCode == http.StatusOK {
		if err := s.ensureCompatibleMappings(ctx); err != nil {
			return err
		}
		return s.updateAlias(ctx, "", s.indexName)
	}
	if res.StatusCode != http.StatusNotFound {
		return s.readESError(res, "check index")
	}

	createRes, err := s.client.Indices.Create(s.indexName, s.client.Indices.Create.WithBody(
		bytes.NewReader([]byte(indexMapping)),
	), s.client.Indices.Create.WithContext(ctx))
	if err != nil {
		return err
	}
	defer s.closeESBody(createRes)

	if createRes.IsError() {
		return s.readESError(createRes, "create index")
	}

	return s.updateAlias(ctx, "", s.indexName)
}

// ensureCompatibleMappings 补齐旧索引缺失的查询字段。
func (s *SearchService) ensureCompatibleMappings(ctx context.Context) error {
	const mappingUpdate = `{
	  "properties": {
	    "tag_id": { "type": "long" },
	    "author_avatar": { "type": "keyword", "index": false },
	    "author_tag_json": { "type": "keyword", "index": false },
	    "img_urls": { "type": "keyword", "index": false },
	    "body": { "type": "text", "analyzer": "zh_analyzer" },
	    "favorite_count": { "type": "long" },
	    "view_count": { "type": "long" },
	    "title_suggest": { "type": "completion", "analyzer": "zh_analyzer" }
	  }
	}`

	res, err := s.client.Indices.PutMapping(
		[]string{s.indexName},
		bytes.NewReader([]byte(mappingUpdate)),
		s.client.Indices.PutMapping.WithContext(ctx),
	)
	if err != nil {
		return err
	}
	defer s.closeESBody(res)

	if res.IsError() {
		return s.readESError(res, "put mapping")
	}

	return nil
}

const (
	defaultSearchSize  = 20
	defaultSuggestSize = 10
)

// Search 执行全文检索，使用 function_score 融合 BM25 和相关指标权重，并通过 search_after 游标分页。
func (s *SearchService) Search(ctx context.Context, keyword string, size int, tagsCSV, after string, currentUserID *uint64) (*SearchResponse, error) {
	if size <= 0 {
		size = defaultSearchSize
	}
	size = min(size, 100)

	tags := parseCSV(tagsCSV)
	afterValues := parseAfter(after)

	raw, nextAfter, hasMore, err := s.searchPublicPage(ctx, keyword, tags, afterValues, size)
	if err != nil {
		return nil, err
	}

	items, likedMap, favedMap := s.decodeAndEnrich(ctx, raw, currentUserID)

	items = s.applyLikedFaved(items, likedMap, favedMap)

	return &SearchResponse{
		Items:     items,
		NextAfter: nextAfter,
		HasMore:   hasMore,
	}, nil
}

// buildSearchQuery 构造 ES 搜索请求体 JSON。
func (s *SearchService) buildSearchQuery(keyword string, tags []string, afterValues []interface{}, size int) ([]byte, error) {
	body := &esSearchBody{
		Size:        size,
		SearchAfter: afterValues,
	}

	bq := &esBoolClauses{}

	if keyword != "" {
		bq.Must = append(bq.Must, &esMultiMatchQuery{
			MultiMatch: map[string]interface{}{
				"query":  keyword,
				"fields": []string{"title^3", "description", "body"},
			},
		})
	}

	// 过滤条件: status=published, visible=public
	bq.Filter = append(bq.Filter, &esTermQuery{
		Term: map[string]interface{}{"status": "published"},
	})
	bq.Filter = append(bq.Filter, &esTermQuery{
		Term: map[string]interface{}{"visible": "public"},
	})

	if len(bq.Must) > 0 || len(bq.Filter) > 0 || len(bq.Should) > 0 {
		body.Query = &esBoolQuery{Bool: bq}
	}

	// function_score 包装，融合 like_count / view_count 权重
	fsQuery := body.Query
	body.Query = &esBoolQuery{
		Bool: &esBoolClauses{
			Must: []interface{}{
				&esFunctionScoreQuery{
					FunctionScore: &esFunctionScore{
						Query: fsQuery,
						Functions: []esFunction{
							{
								ScriptScore: &esScriptScore{
									Script: &esScript{
										Source: "Math.log(1 + (doc['like_count'].value ?: 0)) * 2.0 + Math.log(1 + (doc['view_count'].value ?: 0)) * 1.0",
									},
								},
							},
						},
						ScoreMode: "sum",
					},
				},
			},
		},
	}

	// 排序
	body.Sort = []esSortField{
		{Field: "_score", Order: "desc"},
		{Field: "publish_time", Order: "desc"},
		{Field: "like_count", Order: "desc"},
		{Field: "view_count", Order: "desc"},
		{Field: "id", Order: "desc"},
	}

	if len(tags) > 0 {
		var err error
		body, err = s.addTagFilter(body, tags)
		if err != nil {
			return nil, err
		}
	}

	data, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("build search query: marshal: %w", err)
	}

	return data, nil
}

// addTagFilter 向已构建的 ES query 中添加 tags 过滤条件。
func (s *SearchService) addTagFilter(body *esSearchBody, tags []string) (*esSearchBody, error) {
	if len(tags) == 0 {
		return body, nil
	}

	if body.Query != nil && body.Query.Bool != nil && len(body.Query.Bool.Must) > 0 {
		for _, clause := range body.Query.Bool.Must {
			if fs, ok := clause.(*esFunctionScoreQuery); ok {
				if fs.FunctionScore != nil {
					if bq, ok := fs.FunctionScore.Query.(*esBoolQuery); ok && bq.Bool != nil {
						bq.Bool.Filter = append(bq.Bool.Filter, &esTermsQuery{
							Terms: map[string]interface{}{"tags": tags},
						})
					}
				}
			}
		}
	}

	return body, nil
}

// searchHit 表示 ES 搜索结果中的单个 hit。
type searchHit struct {
	Source    SearchIndexDoc      `json:"_source"`
	Score     float64             `json:"_score"`
	Sort      []interface{}       `json:"sort"`
	Highlight map[string][]string `json:"highlight"`
}

func (s *SearchService) searchPublicPage(ctx context.Context, keyword string, tags []string, after []interface{}, size int) ([]searchHit, *string, bool, error) {
	var filtered []searchHit
	for range 4 {
		body, err := s.buildSearchQuery(keyword, tags, after, size)
		if err != nil {
			return nil, nil, false, err
		}
		hits, err := s.executeSearch(ctx, body)
		if err != nil {
			return nil, nil, false, err
		}
		if s.visibility == nil {
			next, more := s.buildCursor(hits, size)
			return hits, next, more, nil
		}
		ids := make([]string, len(hits))
		for i, hit := range hits {
			ids[i] = hit.Source.ID
		}
		public, err := s.visibility.find(ctx, ids)
		if err != nil {
			return nil, nil, false, err
		}
		for i, hit := range hits {
			if _, ok := public[hit.Source.ID]; !ok {
				continue
			}
			filtered = append(filtered, hit)
			if len(filtered) == size {
				next, _ := s.buildCursor(hits[:i+1], 1)
				return filtered, next, next != nil && (i+1 < len(hits) || len(hits) >= size), nil
			}
		}
		if len(hits) < size || len(hits[len(hits)-1].Sort) == 0 {
			return filtered, nil, false, nil
		}
		after = hits[len(hits)-1].Sort
	}
	next := encodeAfter(after)
	return filtered, &next, true, nil
}

// executeSearch 发送 ES 搜索请求并返回原始响应。
func (s *SearchService) executeSearch(ctx context.Context, query []byte) ([]searchHit, error) {
	buf := bytes.NewBuffer(query)

	res, err := s.client.Search(
		s.client.Search.WithContext(ctx),
		s.client.Search.WithIndex(s.liveAlias()),
		s.client.Search.WithBody(buf),
	)
	if err != nil {
		return nil, fmt.Errorf("search: es request: %w", err)
	}
	defer s.closeESBody(res)

	if res.IsError() {
		return nil, s.readESError(res, "search")
	}

	var result struct {
		Hits struct {
			Hits []searchHit `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("search: decode response: %w", err)
	}
	return result.Hits.Hits, nil
}

// decodeAndEnrich 将 ES 结果解析为 FeedItem 列表，并返回 liked/faved 状态映射。
func (s *SearchService) decodeAndEnrich(ctx context.Context, hits []searchHit, currentUserID *uint64) ([]FeedItem, map[string]bool, map[string]bool) {
	items := make([]FeedItem, 0, len(hits))

	var likedMap, favedMap map[string]bool
	if currentUserID != nil && s.counter != nil && len(hits) > 0 {
		hitIDs := make([]string, len(hits))
		for i, hit := range hits {
			hitIDs[i] = hit.Source.ID
		}
		var err error
		likedMap, err = s.counter.BatchIsLiked(ctx, *currentUserID, "knowpost", hitIDs)
		if err != nil {
			s.logger.Warn("failed to batch check liked status", zap.Error(err))
		}
		favedMap, err = s.counter.BatchIsFaved(ctx, *currentUserID, "knowpost", hitIDs)
		if err != nil {
			s.logger.Warn("failed to batch check faved status", zap.Error(err))
		}
	}

	for _, hit := range hits {
		source := hit.Source
		description := source.Description
		if snippet := buildSnippet(hit.Highlight); snippet != "" {
			description = snippet
		}
		var coverImage *string
		if len(source.ImgURLs) > 0 {
			coverImage = &source.ImgURLs[0]
		}
		items = append(items, FeedItem{
			ID:             source.ID,
			Title:          jsonutil.StrPtr(source.Title),
			Description:    jsonutil.StrPtr(description),
			CoverImage:     coverImage,
			Tags:           source.Tags,
			AuthorAvatar:   source.AuthorAvatar,
			AuthorNickname: source.AuthorName,
			TagJSON:        source.AuthorTagJSON,
			LikeCount:      source.LikeCount,
			FavoriteCount:  source.FavCount,
			IsTop:          boolPtr(source.IsTop),
		})
	}
	return items, likedMap, favedMap
}

// applyLikedFaved 为每篇结果填充当前用户的点赞/收藏状态。
func (s *SearchService) applyLikedFaved(items []FeedItem, likedMap, favedMap map[string]bool) []FeedItem {
	if likedMap == nil && favedMap == nil {
		return items
	}
	for i, item := range items {
		if likedMap != nil {
			if l, ok := likedMap[item.ID]; ok {
				items[i].Liked = &l
			}
		}
		if favedMap != nil {
			if f, ok := favedMap[item.ID]; ok {
				items[i].Faved = &f
			}
		}
	}
	return items
}

// buildCursor 根据 ES 结果构建翻页游标和 hasMore 标记。
func (s *SearchService) buildCursor(hits []searchHit, size int) (*string, bool) {
	hasMore := len(hits) >= size
	var nextAfter *string
	if len(hits) > 0 {
		lastSort := hits[len(hits)-1].Sort
		if len(lastSort) > 0 {
			cursor := encodeAfter(lastSort)
			nextAfter = &cursor
		}
	}
	return nextAfter, hasMore
}

// Suggest 按 Elasticsearch 补全结果的顺序去重，size 非正时使用默认值。
func (s *SearchService) Suggest(ctx context.Context, prefix string, size int) ([]string, error) {
	if size <= 0 {
		size = defaultSuggestSize
	}
	size = min(size, 100)
	candidateSize := size
	if s.visibility != nil {
		candidateSize = min(size*3, 100)
	}

	query := map[string]interface{}{
		"suggest": map[string]interface{}{
			"title-suggest": map[string]interface{}{
				"prefix": prefix,
				"completion": map[string]interface{}{
					"field": "suggest",
					"size":  candidateSize,
				},
			},
		},
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(query); err != nil {
		return nil, fmt.Errorf("suggest: encode query: %w", err)
	}

	res, err := s.client.Search(
		s.client.Search.WithContext(ctx),
		s.client.Search.WithIndex(s.liveAlias()),
		s.client.Search.WithBody(&buf),
	)
	if err != nil {
		return nil, fmt.Errorf("suggest: es request: %w", err)
	}
	defer s.closeESBody(res)

	if res.IsError() {
		return nil, s.readESError(res, "suggest")
	}

	var result struct {
		Suggest map[string][]struct {
			Options []struct {
				Text string `json:"text"`
				ID   string `json:"_id"`
			} `json:"options"`
		} `json:"suggest"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("suggest: decode response: %w", err)
	}

	options := result.Suggest["title-suggest"]
	var public map[string]publicPost
	if s.visibility != nil {
		var ids []string
		for _, entry := range options {
			for _, option := range entry.Options {
				ids = append(ids, option.ID)
			}
		}
		public, err = s.visibility.find(ctx, ids)
		if err != nil {
			return nil, err
		}
	}
	seen := make(map[string]struct{}, size)
	suggestions := make([]string, 0, size)
	for _, entry := range options {
		for _, option := range entry.Options {
			text := option.Text
			if s.visibility != nil {
				post, ok := public[option.ID]
				if !ok {
					continue
				}
				current := buildSuggestField(post.Title, post.Tags)
				if current == nil || !slices.Contains(current.Input, text) {
					continue
				}
			}
			if text == "" {
				continue
			}
			if _, exists := seen[text]; exists {
				continue
			}
			seen[text] = struct{}{}
			suggestions = append(suggestions, text)
			if len(suggestions) >= size {
				return suggestions, nil
			}
		}
	}

	return suggestions, nil
}

// parseCSV 拆分标签并忽略空项。
func parseCSV(csv string) []string {
	if strings.TrimSpace(csv) == "" {
		return nil
	}
	parts := strings.Split(csv, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		text := strings.TrimSpace(part)
		if text != "" {
			result = append(result, text)
		}
	}
	return result
}

// parseAfter 解码搜索游标，保留排序所需的分数和整数精度。
func parseAfter(after string) []interface{} {
	if strings.TrimSpace(after) == "" {
		return nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(after)
	if err != nil {
		return nil
	}
	parts := strings.Split(string(decoded), ",")
	values := make([]interface{}, 0, len(parts))
	for i, part := range parts {
		if i == 0 {
			if value, err := strconv.ParseFloat(part, 64); err == nil {
				values = append(values, value)
				continue
			}
		}
		if value, err := strconv.ParseInt(part, 10, 64); err == nil {
			values = append(values, value)
			continue
		}
		values = append(values, part)
	}
	return values
}

// encodeAfter 将 Elasticsearch 排序值编码为客户端可原样回传的游标。
func encodeAfter(sortValues []interface{}) string {
	parts := make([]string, 0, len(sortValues))
	for _, value := range sortValues {
		switch typed := value.(type) {
		case float64:
			parts = append(parts, strconv.FormatFloat(typed, 'f', -1, 64))
		case string:
			parts = append(parts, typed)
		case json.Number:
			parts = append(parts, typed.String())
		default:
			parts = append(parts, fmt.Sprint(typed))
		}
	}
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Join(parts, ",")))
}

// buildSnippet 拼接标题和正文各自的首个高亮片段。
func buildSnippet(highlight map[string][]string) string {
	if len(highlight) == 0 {
		return ""
	}
	parts := make([]string, 0, 2)
	if values := highlight["title"]; len(values) > 0 {
		parts = append(parts, values[0])
	}
	if values := highlight["body"]; len(values) > 0 {
		parts = append(parts, values[0])
	}
	return strings.Join(parts, " ")
}

// boolPtr 保留可选布尔值中已设置的 false。
func boolPtr(value bool) *bool {
	return &value
}

// IndexDocument 用知文 ID 作为文档 ID 写入物理索引，已有文档会被全量替换。
func (s *SearchService) IndexDocument(ctx context.Context, doc *SearchIndexDoc) error {
	return s.indexDocument(ctx, doc, 0)
}

func (s *SearchService) indexDocument(ctx context.Context, doc *SearchIndexDoc, version int64) error {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(doc); err != nil {
		return fmt.Errorf("index document: encode: %w", err)
	}

	options := []func(*esapi.IndexRequest){
		s.client.Index.WithContext(ctx),
		s.client.Index.WithDocumentID(doc.ID),
	}
	if version > 0 {
		options = append(options, s.client.Index.WithVersion(int(version)), s.client.Index.WithVersionType("external"))
	}
	res, err := s.client.Index(s.indexName, &buf, options...)
	if err != nil {
		return fmt.Errorf("index document: es request: %w", err)
	}
	defer s.closeESBody(res)

	if version > 0 && res.StatusCode == http.StatusConflict {
		return nil
	}
	if res.IsError() {
		return s.readESError(res, "index document")
	}

	return nil
}

// DeleteDocument 按 ID 删除物理索引中的文档，文档不存在时也成功。
func (s *SearchService) DeleteDocument(ctx context.Context, id string) error {
	res, err := s.client.Delete(
		s.indexName,
		id,
		s.client.Delete.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("delete document: es request: %w", err)
	}
	defer s.closeESBody(res)

	if res.StatusCode == http.StatusNotFound {
		return nil
	}

	if res.IsError() {
		return s.readESError(res, "delete document")
	}
	return nil
}

// ES 查询结构体，替代嵌套 map[string]interface{}
type esSearchBody struct {
	Query       *esBoolQuery  `json:"query,omitempty"`
	Size        int           `json:"size,omitempty"`
	From        int           `json:"from,omitempty"`
	Sort        []esSortField `json:"sort,omitempty"`
	Suggest     *esSuggest    `json:"suggest,omitempty"`
	SearchAfter []interface{} `json:"search_after,omitempty"`
}

type esBoolQuery struct {
	Bool *esBoolClauses `json:"bool,omitempty"`
}

type esBoolClauses struct {
	Must   []interface{} `json:"must,omitempty"`
	Filter []interface{} `json:"filter,omitempty"`
	Should []interface{} `json:"should,omitempty"`
}

type esSortField struct {
	Field string
	Order string
}

func (s esSortField) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]interface{}{
		s.Field: map[string]string{"order": s.Order},
	})
}

type esSuggest struct {
	Suggest *esSuggestConfig `json:"suggest,omitempty"`
}

type esSuggestConfig struct {
	Prefix     string             `json:"prefix"`
	Completion *esCompletionField `json:"completion"`
}

type esCompletionField struct {
	Field string `json:"field"`
	Size  int    `json:"size"`
}

type esTermQuery struct {
	Term map[string]interface{} `json:"term"`
}

type esTermsQuery struct {
	Terms map[string]interface{} `json:"terms"`
}

type esMultiMatchQuery struct {
	MultiMatch map[string]interface{} `json:"multi_match"`
}

type esFunctionScoreQuery struct {
	FunctionScore *esFunctionScore `json:"function_score"`
}

type esFunctionScore struct {
	Query     interface{}  `json:"query"`
	Functions []esFunction `json:"functions,omitempty"`
	ScoreMode string       `json:"score_mode"`
}

type esFunction struct {
	Filter      interface{}    `json:"filter,omitempty"`
	Weight      *int           `json:"weight,omitempty"`
	ScriptScore *esScriptScore `json:"script_score,omitempty"`
}

type esScriptScore struct {
	Script *esScript `json:"script"`
}

type esScript struct {
	Source string `json:"source"`
}
