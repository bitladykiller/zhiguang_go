package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

func (s *SearchService) aliasTarget(ctx context.Context) (string, bool, error) {
	res, err := s.client.Indices.GetAlias(s.client.Indices.GetAlias.WithName(s.liveAlias()), s.client.Indices.GetAlias.WithContext(ctx))
	if err != nil {
		return "", false, err
	}
	defer s.closeESBody(res)
	if res.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	if res.IsError() {
		return "", false, s.readESError(res, "read search alias")
	}
	var targets map[string]json.RawMessage
	if err := json.NewDecoder(res.Body).Decode(&targets); err != nil {
		return "", false, err
	}
	if len(targets) != 1 {
		return "", false, fmt.Errorf("search alias %q must have one target", s.liveAlias())
	}
	for name := range targets {
		return name, true, nil
	}
	return "", false, nil
}

func (s *SearchService) updateAlias(ctx context.Context, previous, target string) error {
	actions := make([]any, 0, 2)
	if previous != "" {
		actions = append(actions, map[string]any{"remove": map[string]any{
			"index": previous, "alias": s.liveAlias(), "must_exist": true,
		}})
	}
	actions = append(actions, map[string]any{"add": map[string]any{"index": target, "alias": s.liveAlias()}})
	body, err := json.Marshal(map[string]any{"actions": actions})
	if err != nil {
		return err
	}
	res, err := s.client.Indices.UpdateAliases(bytes.NewReader(body), s.client.Indices.UpdateAliases.WithContext(ctx))
	if err != nil {
		return err
	}
	defer s.closeESBody(res)
	if res.IsError() {
		return s.readESError(res, "update search alias")
	}
	var reply struct {
		Acknowledged bool `json:"acknowledged"`
	}
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil {
		return err
	}
	if !reply.Acknowledged {
		return fmt.Errorf("search alias update was not acknowledged")
	}
	return nil
}

// RebuildSearchIndex mirrors live jobs while backfilling a new index from MySQL.
func (p *KnowPostProjector) RebuildSearchIndex(ctx context.Context) (int, error) {
	db := p.db.WithContext(ctx)
	svc := p.searchSvc
	if err := svc.EnsureIndex(ctx); err != nil {
		return 0, err
	}
	previous, _, err := svc.aliasTarget(ctx)
	if err != nil || previous == "" {
		return 0, fmt.Errorf("resolve current search index %q: %v", previous, err)
	}
	target := fmt.Sprintf("%s-%d", svc.indexName, time.Now().UnixNano())
	res, err := svc.client.Indices.Create(target, svc.client.Indices.Create.WithBody(bytes.NewBufferString(indexMapping)),
		svc.client.Indices.Create.WithContext(ctx))
	if err != nil {
		return 0, err
	}
	defer svc.closeESBody(res)
	if res.IsError() {
		return 0, svc.readESError(res, "create rebuild index")
	}
	if err := db.Exec("INSERT INTO know_post_search_rebuild (id, target_index) VALUES (1, ?)", target).Error; err != nil {
		return 0, fmt.Errorf("activate search rebuild %q: %w", target, err)
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := p.db.WithContext(clean).Exec("DELETE FROM know_post_search_rebuild WHERE id = 1 AND target_index = ?", target).Error; err != nil {
			p.logger.Error(fmt.Sprintf("clear search rebuild target %q: %v", target, err))
		}
	}()

	var cursor uint64
	total := 0
	for {
		var jobs []searchJob
		err := db.Raw(`
SELECT p.id AS post_id, COALESCE(j.version, 1) AS version
FROM know_posts p LEFT JOIN know_post_search_jobs j ON j.post_id = p.id
WHERE p.id > ? ORDER BY p.id LIMIT ?`, cursor, searchBatchSize).Scan(&jobs).Error
		if err != nil {
			return total, err
		}
		if len(jobs) == 0 {
			break
		}
		docs, err := p.documents(ctx, jobs)
		if err != nil {
			return total, err
		}
		statuses, err := svc.bulkIndex(ctx, target, docs, jobs)
		if err != nil {
			return total, err
		}
		for i, status := range statuses {
			if status != nil {
				return total, fmt.Errorf("rebuild document %d: %w", jobs[i].PostID, status)
			}
		}
		total += len(jobs)
		cursor = jobs[len(jobs)-1].PostID
	}
	refreshed, err := svc.client.Indices.Refresh(svc.client.Indices.Refresh.WithIndex(target), svc.client.Indices.Refresh.WithContext(ctx))
	if err != nil {
		return total, err
	}
	defer svc.closeESBody(refreshed)
	if refreshed.IsError() {
		return total, svc.readESError(refreshed, "refresh rebuilt index")
	}
	counted, err := svc.client.Count(svc.client.Count.WithIndex(target), svc.client.Count.WithContext(ctx))
	if err != nil {
		return total, err
	}
	defer svc.closeESBody(counted)
	if counted.IsError() {
		return total, svc.readESError(counted, "count rebuilt documents")
	}
	var count struct {
		Count int `json:"count"`
	}
	if err := json.NewDecoder(counted.Body).Decode(&count); err != nil {
		return total, err
	}
	if count.Count < total {
		return total, fmt.Errorf("rebuilt index has %d documents, expected at least %d", count.Count, total)
	}
	return total, svc.updateAlias(ctx, previous, target)
}
