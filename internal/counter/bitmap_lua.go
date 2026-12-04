package counter

import (
	"github.com/redis/go-redis/v9"
)

// toggleLua 以原子方式切换位图中的单个位，并返回状态是否发生变化。
//
// 功能：如果操作是 "add"，当前位为 0 则设为 1 并返回 1；已为 1 则返回 0。
// 如果操作是 "remove"，当前位为 1 则设为 0 并返回 1；已为 0 则返回 0。
// 无效的操作（非 add/remove）返回 -1。
//
// KEYS[1]：位图键（bm:{metric}:{entityType}:{entityID}:{chunk}）
// KEYS[2]：时间序索引键（likers:{metric}:{entityType}:{entityID}，ZSet）
// ARGV[1]：位偏移（用户 ID 在分片内的位置）
// ARGV[2]：操作类型（"add" 或 "remove"）
// ARGV[3]：用户 ID（ZSet member）
// ARGV[4]：当前 Unix 秒（ZSet score）
//
// WHY 在同一段 Lua 里维护两个结构：
//
//	Bitmap 是状态真值（O(1) 判定、极省内存），但只能按 userID 枚举；
//	「谁赞了我」的产品语义是按**时间**倒序，需要 ZSet(score=时间) 做索引。
//	两个结构必须原子同步——分两次调用会在崩溃窗口留下真值与索引不一致。
//
// 返回值：1=状态发生变化，0=无变化，-1=未知操作
const toggleLua = `
local bitmap, index, counts = KEYS[1], KEYS[2], KEYS[3]
local offset, op, member, timestamp, metric = unpack(ARGV)
local prev = redis.call('GETBIT', bitmap, offset)
local next = op == 'add' and 1 or 0
if op ~= 'add' and op ~= 'remove' then return -1 end
if prev == next then return 0 end
local indexType = redis.call('TYPE', index).ok
if indexType ~= 'none' and indexType ~= 'zset' then
  return redis.error_reply('invalid interaction index')
end
if counts then
  local count = redis.call('HGET', counts, metric)
  if count then redis.call('HINCRBY', counts, metric, next - prev) end
  redis.call('HINCRBY', counts, '_revision', 1)
end
redis.call('SETBIT', bitmap, offset, next)
if next == 1 then
  redis.call('ZADD', index, timestamp, member)
else
  redis.call('ZREM', index, member)
end
return 1
`

const rateLimitLua = `
local val = redis.call('INCR', KEYS[1])
if val == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return val
`

var rateLimitScript = redis.NewScript(rateLimitLua)
