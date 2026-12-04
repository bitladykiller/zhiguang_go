package fanout

import (
	"context"
	"fmt"
	"strconv"

	"go.uber.org/zap"
)

// OnFollow 在用户关注某作者后，把该作者近期的帖子回填进关注者的收件箱。
func (s *Service) OnFollow(ctx context.Context, followerID, authorID uint64) error {
	if s == nil || s.redisClient == nil || s.cfg.FollowBackfillLimit <= 0 {
		return nil
	}

	if celebrity, known := s.celebrities.IsCelebrity(ctx, authorID); known && celebrity {
		return nil // 走拉路，无需回填
	}

	items, err := s.redisClient.ZRevRangeWithScores(
		ctx, authorBoxKey(authorID), 0, int64(s.cfg.FollowBackfillLimit-1),
	).Result()
	if err != nil {
		return fmt.Errorf("fanout: read author box for backfill: %w", err)
	}
	if len(items) == 0 {
		return nil
	}

	followerMember := strconv.FormatUint(followerID, 10)
	key := timelineKey(followerID)
	pipe := s.redisClient.Pipeline()
	pipe.ZAdd(ctx, key, items...)
	pipe.ZRemRangeByRank(ctx, key, 0, int64(-s.cfg.TimelineMaxItems-1))
	pipe.Expire(ctx, key, s.cfg.TimelineTTL)
	for _, z := range items {
		postMember, ok := z.Member.(string)
		if !ok || postMember == "" {
			continue
		}
		refKey := inboxRefKeyFromMember(postMember)
		pipe.SAdd(ctx, refKey, followerMember)
		pipe.Expire(ctx, refKey, s.cfg.TimelineTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("fanout: backfill timeline: %w", err)
	}

	s.logger.Debug("backfilled timeline after follow",
		zap.Uint64("followerID", followerID),
		zap.Uint64("authorID", authorID),
		zap.Int("posts", len(items)),
	)
	return nil
}

// OnUnfollow 在用户取关某作者后，清理该作者遗留在其收件箱中的帖子。
func (s *Service) OnUnfollow(ctx context.Context, followerID, authorID uint64) error {
	if s == nil || s.redisClient == nil {
		return nil
	}
	return s.removeAuthorPostsFromFollower(ctx, followerID, authorID)
}

// 编译期断言：Service 满足关系模块所需的钩子形状。
var _ interface {
	OnFollow(ctx context.Context, followerID, authorID uint64) error
	OnUnfollow(ctx context.Context, followerID, authorID uint64) error
} = (*Service)(nil)
