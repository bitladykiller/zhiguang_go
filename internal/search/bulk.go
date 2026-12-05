package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

func (s *SearchService) bulkIndex(ctx context.Context, index string, docs []*SearchIndexDoc, jobs []searchJob) ([]error, error) {
	var payload bytes.Buffer
	enc := json.NewEncoder(&payload)
	for i, doc := range docs {
		action := struct {
			ID          string `json:"_id"`
			Version     int64  `json:"version"`
			VersionType string `json:"version_type"`
		}{doc.ID, jobs[i].Version, "external"}
		if err := enc.Encode(map[string]any{"index": action}); err != nil {
			return nil, err
		}
		if err := enc.Encode(doc); err != nil {
			return nil, err
		}
	}
	res, err := s.client.Bulk(&payload, s.client.Bulk.WithContext(ctx), s.client.Bulk.WithIndex(index),
		s.client.Bulk.WithRequireAlias(index == s.liveAlias()))
	if err != nil {
		return nil, err
	}
	defer s.closeESBody(res)
	if res.IsError() {
		return nil, s.readESError(res, "bulk index knowposts")
	}
	var result struct {
		Items []struct {
			Index struct {
				ID     string `json:"_id"`
				Status int    `json:"status"`
				Error  struct {
					Type string `json:"type"`
				} `json:"error"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, err
	}
	if len(result.Items) != len(docs) {
		return nil, fmt.Errorf("bulk result size %d, expected %d", len(result.Items), len(docs))
	}
	statuses := make([]error, len(docs))
	for i, item := range result.Items {
		entry := item.Index
		if entry.ID != docs[i].ID {
			return nil, fmt.Errorf("bulk result document %q, expected %q", entry.ID, docs[i].ID)
		}
		if entry.Status >= 200 && entry.Status < 300 || entry.Status == http.StatusConflict && entry.Error.Type == "version_conflict_engine_exception" {
			continue
		}
		statuses[i] = fmt.Errorf("bulk index status %d (%s)", entry.Status, entry.Error.Type)
	}
	return statuses, nil
}
