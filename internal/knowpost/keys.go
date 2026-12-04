package knowpost

import (
	"fmt"
	"strconv"

	"github.com/zhiguang/app/pkg/config"
)

// 本文件集中 knowpost 模块的全部缓存键 schema。
//
// WHY 需要键注册表：
//
//	键名是模块的**公共契约**——写入方、读取方、失效方、Lua 脚本必须对同一格式达成一致。
//	此前这些键以 fmt.Sprintf 字面量散落在多个文件里（feed:item: 曾出现在 3 处），
//	改一处漏一处只能靠全文搜索保证。集中定义后，格式只有一个出处，
//	读者也能在一页之内看清本模块占用了哪些 Redis 键空间。
//
// 键空间总览（值类型 → 用途）：
//
//	knowpost:ver:{id}                    String  详情缓存版本号（写操作 INCR）
//	knowpost:detail:{id}:v{L}:ver{N}     String  详情页 JSON / "NULL" 空值哨兵
//	feed:public:version                  String  公共 Feed 全局版本号
//	feed:mine:version:{userID}           String  「我的已发布」版本号
//	feed:public:page:{ver}:{size}        String  公共首页 JSON
//	lock:{cacheKey}                      String  回源分布式锁
const (
	detailVersionKeyPrefix = "knowpost:ver:"
	detailPageKeyFmt       = "knowpost:detail:%d:v%d:ver%d"

	publicFeedVersionKey  = "feed:public:version"
	mineFeedVersionKeyFmt = "feed:mine:version:%d"

	lockKeyPrefix = "lock:"
)

// detailVersionKey 返回某篇知文详情版本号的 Redis 键。
func detailVersionKey(id uint64) string {
	return detailVersionKeyPrefix + strconv.FormatUint(id, 10)
}

// detailPageKey 返回详情页缓存键；版本号编进键名实现「递增即失效」。
func detailPageKey(id uint64, version int64) string {
	return fmt.Sprintf(detailPageKeyFmt, id, detailLayoutVer, version)
}

// mineFeedVersionKey 返回某用户「我的已发布」版本号的 Redis 键。
func mineFeedVersionKey(userID uint64) string {
	return fmt.Sprintf(mineFeedVersionKeyFmt, userID)
}

func publicFeedPageKey(version int64, size int) string {
	return fmt.Sprintf("feed:public:page:%d:%d", version, size)
}

// mineFeedPageKey 返回「我的已发布」整页缓存键（Redis）。
func mineFeedPageKey(userID uint64, size, page int, version int64) string {
	return fmt.Sprintf("feed:mine:%d:%d:%d:%d", userID, size, page, version)
}

// lockKeyFor 返回某缓存键对应的回源锁键。
func lockKeyFor(cacheKey string) string { return lockKeyPrefix + cacheKey }

// hotKeyID 返回知文在热点探测器中的统计键。
func hotKeyID(id uint64) string { return "knowpost:" + strconv.FormatUint(id, 10) }

// detailCacheConfig 返回详情缓存配置；cfg 为 nil（零依赖单测）时，
// 走与全局装配**同一条代码路径**取默认值——零值节 + 节级 ApplyDefaults。
// 默认值因此只有 pkg/config 一处出处，不存在“服务内回退表”这个第二数字源。
func detailCacheConfig(cfg *config.KnowPostConfig) config.KnowPostDetailCacheConfig {
	if cfg != nil {
		return cfg.DetailCache
	}
	var d config.KnowPostDetailCacheConfig
	d.ApplyDefaults()
	return d
}

// feedCacheConfig 同 detailCacheConfig，作用于 Feed 缓存节。
func feedCacheConfig(cfg *config.KnowPostFeedCacheConfig) config.KnowPostFeedCacheConfig {
	if cfg != nil {
		return *cfg
	}
	var f config.KnowPostFeedCacheConfig
	f.ApplyDefaults()
	return f
}
