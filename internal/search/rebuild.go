package search

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/zhiguang/app/pkg/contextutil"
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

type rebuildProgress struct {
	target, previous string
	cursor           uint64
	total            int
}

// RebuildSearchIndex resumes a backfill and drains pending changes before switching the alias.
func (p *KnowPostProjector) RebuildSearchIndex(ctx context.Context) (int, error) {
	var state rebuildProgress
	err := p.db.WithContext(ctx).Connection(func(db *gorm.DB) error {
		var acquired int
		if err := db.Raw("SELECT GET_LOCK(CONCAT('zg:search:', LEFT(SHA2(DATABASE(), 256), 48)), 0)").Row().Scan(&acquired); err != nil {
			return err
		}
		if acquired != 1 {
			return errors.New("search rebuild already running")
		}
		defer func() {
			release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if err := db.WithContext(release).Exec("DO RELEASE_LOCK(CONCAT('zg:search:', LEFT(SHA2(DATABASE(), 256), 48)))").Error; err != nil {
				p.logger.Warn("release search rebuild lock", zap.Error(err))
			}
		}()
		start, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := p.startRebuild(start, db.WithContext(start), &state)
		cancel()
		if err != nil {
			return err
		}
		if err := p.backfillSearch(ctx, db, &state); err != nil {
			return err
		}
		return p.finishRebuild(ctx, db, state)
	})
	return state.total, err
}

func (p *KnowPostProjector) startRebuild(ctx context.Context, db *gorm.DB, state *rebuildProgress) error {
	svc := p.searchSvc
	if err := svc.EnsureIndex(ctx); err != nil {
		return err
	}
	live, _, err := svc.aliasTarget(ctx)
	if err != nil || live == "" {
		return fmt.Errorf("resolve current search index %q: %v", live, err)
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT previous_index, cursor_id, indexed_count
FROM know_post_search_rebuild_progress WHERE id = 1 FOR UPDATE`).Row().
			Scan(&state.previous, &state.cursor, &state.total); err != nil {
			return err
		}
		if err := tx.Raw("SELECT COALESCE(MAX(target_index), '') FROM know_post_search_rebuild").Row().Scan(&state.target); err != nil {
			return err
		}
		if state.target != "" && state.previous != "" {
			return svc.checkRebuildTarget(ctx, state.target)
		}
		// Old releases saved only the target. Start that backfill again from the beginning.
		if state.target == "" {
			state.target = fmt.Sprintf("%s-%d", svc.indexName, time.Now().UnixNano())
			res, err := svc.client.Indices.Create(state.target, svc.client.Indices.Create.WithBody(bytes.NewBufferString(indexMapping)),
				svc.client.Indices.Create.WithContext(ctx))
			if err != nil {
				return err
			}
			defer svc.closeESBody(res)
			if res.IsError() {
				return svc.readESError(res, "create rebuild index")
			}
			if err := tx.Exec("INSERT INTO know_post_search_rebuild (id, target_index) VALUES (1, ?)", state.target).Error; err != nil {
				return err
			}
		} else if err := svc.checkRebuildTarget(ctx, state.target); err != nil {
			return err
		}
		state.previous, state.cursor, state.total = live, 0, 0
		return tx.Exec("UPDATE know_post_search_rebuild_progress SET previous_index = ?, cursor_id = 0, indexed_count = 0 WHERE id = 1", live).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func (svc *SearchService) checkRebuildTarget(ctx context.Context, target string) error {
	res, err := svc.client.Indices.Exists([]string{target}, svc.client.Indices.Exists.WithContext(ctx))
	if err != nil {
		return err
	}
	defer svc.closeESBody(res)
	if res.IsError() {
		return svc.readESError(res, "check rebuild target")
	}
	return nil
}

func (p *KnowPostProjector) backfillSearch(ctx context.Context, db *gorm.DB, state *rebuildProgress) error {
	for {
		var jobs []searchJob
		err := db.Raw(`
SELECT p.id AS post_id, COALESCE(j.version, 1) AS version
FROM know_posts p LEFT JOIN know_post_search_jobs j ON j.post_id = p.id
WHERE p.id > ? ORDER BY p.id LIMIT ?`, state.cursor, searchBatchSize).Scan(&jobs).Error
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return nil
		}
		docs, err := p.documents(ctx, jobs)
		if err != nil {
			return err
		}
		statuses, err := p.searchSvc.bulkIndex(ctx, state.target, docs, jobs)
		if err != nil {
			return err
		}
		for i, status := range statuses {
			if status != nil {
				return fmt.Errorf("rebuild document %d: %w", jobs[i].PostID, status)
			}
		}
		cursor := jobs[len(jobs)-1].PostID
		if err := db.Exec("UPDATE know_post_search_rebuild_progress SET cursor_id = ?, indexed_count = ? WHERE id = 1",
			cursor, state.total+len(jobs)).Error; err != nil {
			return err
		}
		state.cursor, state.total = cursor, state.total+len(jobs)
	}
}

var errSearchJobsPending = errors.New("search changes are still pending")

func (p *KnowPostProjector) finishRebuild(ctx context.Context, db *gorm.DB, state rebuildProgress) error {
	wait, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for wait.Err() == nil {
		pending, err := pendingSearchJobs(db.WithContext(wait))
		if err != nil {
			return err
		}
		if !pending {
			err = p.switchRebuiltIndex(wait, db, state)
			if !errors.Is(err, errSearchJobsPending) {
				return err
			}
		}
		if !contextutil.Sleep(wait, time.Second) {
			break
		}
	}
	return fmt.Errorf("wait for search changes to drain: %w", wait.Err())
}

func pendingSearchJobs(db *gorm.DB) (pending bool, err error) {
	err = db.Raw("SELECT EXISTS(SELECT 1 FROM know_post_search_jobs WHERE next_attempt_at IS NOT NULL)").Row().Scan(&pending)
	return pending, err
}

func (p *KnowPostProjector) switchRebuiltIndex(ctx context.Context, db *gorm.DB, state rebuildProgress) error {
	ctx, cancel := context.WithTimeout(ctx, searchTimeout)
	defer cancel()
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var gate int
		if err := tx.Raw("SELECT id FROM know_post_search_rebuild_progress WHERE id = 1 FOR UPDATE").Row().Scan(&gate); err != nil {
			return err
		}
		if pending, err := pendingSearchJobs(tx); err != nil {
			return err
		} else if pending {
			return errSearchJobsPending
		}
		svc := p.searchSvc
		live, _, err := svc.aliasTarget(ctx)
		if err != nil {
			return err
		}
		switch live {
		case state.previous:
			if err := svc.refreshRebuiltIndex(ctx, state.target); err != nil {
				return err
			}
			if err := svc.updateAlias(ctx, live, state.target); err != nil {
				return err
			}
		case state.target:
			// The alias may have switched before the previous owner's commit.
		default:
			return fmt.Errorf("search alias changed to unexpected index %q", live)
		}
		if err := tx.Exec("DELETE FROM know_post_search_rebuild WHERE id = 1 AND target_index = ?", state.target).Error; err != nil {
			return err
		}
		return tx.Exec("UPDATE know_post_search_rebuild_progress SET previous_index = '', cursor_id = 0, indexed_count = 0 WHERE id = 1").Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func (svc *SearchService) refreshRebuiltIndex(ctx context.Context, target string) error {
	refreshed, err := svc.client.Indices.Refresh(svc.client.Indices.Refresh.WithIndex(target), svc.client.Indices.Refresh.WithContext(ctx))
	if err != nil {
		return err
	}
	defer svc.closeESBody(refreshed)
	if refreshed.IsError() {
		return svc.readESError(refreshed, "refresh rebuilt index")
	}
	var reply struct {
		Shards struct {
			Failed int `json:"failed"`
		} `json:"_shards"`
	}
	if err := json.NewDecoder(refreshed.Body).Decode(&reply); err != nil {
		return err
	}
	if reply.Shards.Failed > 0 {
		return fmt.Errorf("search refresh failed on %d shards", reply.Shards.Failed)
	}
	return nil
}
