package fanout

import (
	"context"
	"fmt"
	"strconv"

	"go.uber.org/zap"
)

// 取关 / 删帖清理：两套场景、两套索引，不要混用。
//
//	取关 F 取消 A：
//	  数据源 = authorbox:{A} 的 postID 列表（有界 ≤ AuthorBoxMaxItems）
//	  动作   = 从 timeline:{F} 批量 ZREM 这些 postID
//	  顺带   = 从各 inbox_ref:{postID} 去掉 F（保持反向索引不漂）
//
//	删帖 P：
//	  数据源 = inbox_ref:{P} 的 userID 集合（写扩散 / 回填时维护）
//	  动作   = 分批 SSCAN + 对各 timeline:{uid} ZREM P，最后 DEL 索引
//	  另     = 必清 authorbox（拉路 / 回填数据源）
//
// WHY 不用「跨 authorbox + timeline」的多 KEY Lua：
//
//	Redis Cluster 要求脚本内 KEYS 同槽；作者发件箱与粉丝收件箱分属不同用户，
//	槽位不同。拆成单 key 命令 + pipeline，单机与 Cluster 均可。

// removeAuthorPostsFromFollower 把作者发件箱窗口内的帖从粉丝收件箱移除，
// 并同步从对应 inbox_ref 中去掉该粉丝。
//
// 成本：1 次 ZREVRANGE + 1 次 pipeline（1×ZREM + N×SREM，N≤AuthorBoxMaxItems）。
func (s *Service) removeAuthorPostsFromFollower(ctx context.Context, followerID, authorID uint64) error {
	stop := int64(s.cfg.AuthorBoxMaxItems - 1)
	if stop < 0 {
		stop = 0
	}
	members, err := s.redisClient.ZRevRange(ctx, authorBoxKey(authorID), 0, stop).Result()
	if err != nil {
		return fmt.Errorf("fanout: read author box for unfollow cleanup: %w", err)
	}
	if len(members) == 0 {
		return nil
	}

	followerMember := strconv.FormatUint(followerID, 10)
	pipe := s.redisClient.Pipeline()
	values := make([]any, len(members))
	for i, m := range members {
		values[i] = m
		// 反向索引 member 是 userID；收件箱已裁掉该帖时 SREM 仍幂等。
		pipe.SRem(ctx, inboxRefKeyFromMember(m), followerMember)
	}
	pipe.ZRem(ctx, timelineKey(followerID), values...)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("fanout: remove author posts from timeline: %w", err)
	}

	s.logger.Debug("cleaned timeline after unfollow",
		zap.Uint64("followerID", followerID),
		zap.Uint64("authorID", authorID),
		zap.Int("removedCandidates", len(members)),
	)
	return nil
}

// removePostFromFollowerInboxes 按 inbox_ref 分批清理各粉丝收件箱中的该帖，并删除索引。
//
// 索引相对 timeline 可能「偏多」（收件箱 ZREMRANGE 裁掉后 ref 未同步）：
// ZREM 对不存在的 member 返回 0，假阳性无害。
//
// 调用方应已（或即将）清掉 authorbox；本函数只负责收件箱副本 + 索引本身。
func (s *Service) removePostFromFollowerInboxes(ctx context.Context, postID uint64) error {
	refKey := inboxRefKey(postID)
	member := strconv.FormatUint(postID, 10)
	batch := int64(s.cfg.InboxRefCleanupBatchSize)
	if batch <= 0 {
		batch = 500
	}

	var cursor uint64
	var cleaned int
	for {
		users, next, err := s.redisClient.SScan(ctx, refKey, cursor, "", batch).Result()
		if err != nil {
			return fmt.Errorf("fanout: sscan inbox_ref for post %d: %w", postID, err)
		}
		if len(users) > 0 {
			pipe := s.redisClient.Pipeline()
			for _, uidStr := range users {
				uid, parseErr := strconv.ParseUint(uidStr, 10, 64)
				if parseErr != nil {
					// 脏 member 跳过，不阻断整批清理。
					s.logger.Warn("fanout: skip malformed inbox_ref member",
						zap.Uint64("postID", postID), zap.String("member", uidStr))
					continue
				}
				pipe.ZRem(ctx, timelineKey(uid), member)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				return fmt.Errorf("fanout: zrem timelines for post %d: %w", postID, err)
			}
			cleaned += len(users)
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}

	if err := s.redisClient.Del(ctx, refKey).Err(); err != nil {
		return fmt.Errorf("fanout: del inbox_ref for post %d: %w", postID, err)
	}

	s.logger.Debug("cleaned follower inboxes for removed post",
		zap.Uint64("postID", postID),
		zap.Int("followersTouched", cleaned),
	)
	return nil
}
