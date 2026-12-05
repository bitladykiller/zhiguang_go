package relation

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/zhiguang/app/internal/counter"
)

const countRelationships = `
SELECT (SELECT COUNT(*) FROM following WHERE from_user_id = ? AND rel_status = 1) AS following,
       (SELECT COUNT(*) FROM follower WHERE to_user_id = ? AND rel_status = 1) AS follower`

type CounterProjection struct {
	db    *gorm.DB
	redis *redis.Client
}

func NewCounterProjection(db *gorm.DB, client *redis.Client) *CounterProjection {
	return &CounterProjection{db: db, redis: client}
}

// Version the snapshot before reading MySQL so a delayed refresh cannot overwrite a newer one.
var refreshCounters = redis.NewScript(`
local function apply(key, field, count)
  local versionField = field .. ':version'
  local previous = redis.call('HGET', key, versionField) or '0'
  local current = ARGV[1]
  if #previous < #current or (#previous == #current and previous < current) then
    redis.call('HSET', key, field, count, versionField, current)
  end
end
apply(KEYS[1], 'following', ARGV[2])
apply(KEYS[2], 'follower', ARGV[3])
return 1
`)

func (p *CounterProjection) Process(ctx context.Context, evt RelationEvent) error {
	if evt.FromUserID == 0 || evt.ToUserID == 0 {
		return fmt.Errorf("relation event requires both user IDs")
	}
	version, err := p.redis.Incr(ctx, "relation:count-projection:version").Result()
	if err != nil {
		return err
	}
	var counts struct {
		Following int64
		Follower  int64
	}
	err = p.db.WithContext(ctx).Raw(countRelationships, evt.FromUserID, evt.ToUserID).Scan(&counts).Error
	if err != nil {
		return err
	}
	return refreshCounters.Run(ctx, p.redis, []string{
		counter.SdsKey("user", strconv.FormatUint(evt.FromUserID, 10)),
		counter.SdsKey("user", strconv.FormatUint(evt.ToUserID, 10)),
	}, version, counts.Following, counts.Follower).Err()
}
