// Package config 提供基于 YAML 的配置加载能力。
// 所有配置会在启动时通过 LoadConfig() 一次性读取并反序列化到 Config 结构体，
// 再通过应用装配流程传递给各个服务模块。
//
// 配置设计原则：
//   - 所有配置字段都定义了 yaml tag，与 config.yaml / config-local.yaml 一一对应。
//   - 可选依赖（搜索、LLM、OSS）配置不完整时不会阻止服务启动，
//     而是由调用方自行检测并降级（返回 503）。
//
// 使用方式：
//
//	cfg, err := config.LoadConfig("config/config-local.yaml")
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config 是根配置结构体，与 config.yaml 的层级结构一一对应。
type Config struct {
	Server        ServerConfig        `yaml:"server"`
	Database      DatabaseConfig      `yaml:"database"`
	Redis         RedisConfig         `yaml:"redis"`
	IDGenerator   IDGeneratorConfig   `yaml:"id_generator"`
	Kafka         KafkaConfig         `yaml:"kafka"`
	Elasticsearch ElasticsearchConfig `yaml:"elasticsearch"`
	Auth          AuthConfig          `yaml:"auth"`
	OSS           OssConfig           `yaml:"oss"`
	Canal         CanalConfig         `yaml:"canal"`
	Counter       CounterConfig       `yaml:"counter"`
	Cache         CacheConfig         `yaml:"cache"`
	LLM           LLMConfig           `yaml:"llm"`
	Relation      RelationConfig      `yaml:"relation"`
	Prometheus    PrometheusConfig    `yaml:"prometheus"`
	KnowPost      KnowPostConfig      `yaml:"knowpost"`
	Fanout        FanoutConfig        `yaml:"fanout"`
	Bootstrap     BootstrapConfig     `yaml:"bootstrap"`
}

const (
	DefaultServerPort              = 8080
	DefaultHTTPRequestTimeoutMs    = 30000
	DefaultCounterPublishTimeoutMs = 3000
	DefaultBackoffKeyTTLMinutes    = 120
	DefaultRebuildScanCount        = 100
	DefaultRebuildConcurrency      = 5
	DefaultLikersCacheMaxSize      = 500
	DefaultLikersCacheTTLMinutes   = 5
	DefaultTokenBucketPExpireMs    = 60000
	DefaultRelationL1CacheSizeMB   = 10
	DefaultRelationL1CacheTTL      = 600
	DefaultFillL1Limit             = 500
	DefaultFallbackExhaustedTTLMin = 10
	DefaultRebuildRateWindowSec    = 60
	DefaultRebuildRatePermits      = 5
	DefaultRebuildRetryInterval    = 50
)

// ServerConfig 控制 HTTP 服务监听配置。
type ServerConfig struct {
	Port               int             `yaml:"port"`                 // default: 8080
	Mode               string          `yaml:"mode"`                 // "debug", "release", or "test"
	RequestTimeoutMs   int             `yaml:"request_timeout_ms"`   // default: 30000
	CorsAllowedOrigins []string        `yaml:"cors_allowed_origins"` // CORS 允许的来源，空时默认 ["*"]
	RateLimit          RateLimitConfig `yaml:"rate_limit"`
}

// HTTPRequestTimeout 返回全局 HTTP 请求超时；未配置或非法时使用默认值。
func (s ServerConfig) HTTPRequestTimeout() time.Duration {
	if s.RequestTimeoutMs <= 0 {
		return time.Duration(DefaultHTTPRequestTimeoutMs) * time.Millisecond
	}
	return time.Duration(s.RequestTimeoutMs) * time.Millisecond
}

// DatabaseConfig 配置 MySQL 连接池。
type DatabaseConfig struct {
	Host            string `yaml:"host"`
	Port            int    `yaml:"port"`
	User            string `yaml:"user"`
	Password        string `yaml:"password"`
	Name            string `yaml:"name"`
	Charset         string `yaml:"charset"`            // default: utf8mb4
	MaxOpenConns    int    `yaml:"max_open_conns"`     // 最大打开连接数
	MaxIdleConns    int    `yaml:"max_idle_conns"`     // 最大空闲连接数
	ConnMaxLifetime int    `yaml:"conn_max_lifetime"`  // 连接最大生命周期（秒）
	ConnMaxIdleTime int    `yaml:"conn_max_idle_time"` // 空闲连接最大生命周期（秒）
	DialTimeoutMs   int    `yaml:"dial_timeout_ms"`    // 连接超时（毫秒）
	ReadTimeoutMs   int    `yaml:"read_timeout_ms"`    // 读超时（毫秒）
	WriteTimeoutMs  int    `yaml:"write_timeout_ms"`   // 写超时（毫秒）
}

// DSN 根据配置字段拼装 MySQL 的数据源连接串。
func (c *DatabaseConfig) DSN() string {
	dsn := c.User + ":" + url.QueryEscape(c.Password) + "@tcp(" + c.Host + ":" +
		strconv.Itoa(c.Port) + ")/" + c.Name + "?charset=" + c.Charset + "&parseTime=True&loc=Local"

	if c.DialTimeoutMs > 0 {
		dsn += "&timeout=" + strconv.Itoa(c.DialTimeoutMs) + "ms"
	}
	if c.ReadTimeoutMs > 0 {
		dsn += "&readTimeout=" + strconv.Itoa(c.ReadTimeoutMs) + "ms"
	}
	if c.WriteTimeoutMs > 0 {
		dsn += "&writeTimeout=" + strconv.Itoa(c.WriteTimeoutMs) + "ms"
	}

	return dsn
}

// RedisConfig 配置 Redis 连接参数。
type RedisConfig struct {
	Host            string `yaml:"host"`
	Port            int    `yaml:"port"`
	Password        string `yaml:"password"`
	RequirePass     bool   `yaml:"require_pass"`
	DB              int    `yaml:"db"`                // Redis database number (0-15)
	PoolSize        int    `yaml:"pool_size"`         // connection pool size
	MinIdleConns    int    `yaml:"min_idle_conns"`    // 最小空闲连接数
	MaxRetries      int    `yaml:"max_retries"`       // 最大重试次数
	DialTimeoutMs   int    `yaml:"dial_timeout_ms"`   // 连接超时（毫秒）
	ReadTimeoutMs   int    `yaml:"read_timeout_ms"`   // 读超时（毫秒）
	WriteTimeoutMs  int    `yaml:"write_timeout_ms"`  // 写超时（毫秒）
	ConnMaxLifetime int    `yaml:"conn_max_lifetime"` // 连接最大生命周期（秒）
}

// IDGeneratorConfig 配置本地雪花 ID 生成器。
type IDGeneratorConfig struct {
	MachineID int `yaml:"machine_id"`
	WorkerID  int `yaml:"worker_id"`
}

// Addr 返回 host:port 形式的 Redis 地址。
func (c *RedisConfig) Addr() string {
	return c.Host + ":" + strconv.Itoa(c.Port)
}

// KafkaConfig 配置 Kafka 生产者与消费者。
type KafkaConfig struct {
	Brokers        []string          `yaml:"brokers"`
	ConsumerGroup  string            `yaml:"consumer_group"`
	Topics         KafkaTopicsConfig `yaml:"topics"`
	WriteTimeoutMs int               `yaml:"write_timeout_ms"` // 写超时（毫秒）
	ReadTimeoutMs  int               `yaml:"read_timeout_ms"`  // 读超时（毫秒）
	MaxAttempts    int               `yaml:"max_attempts"`     // 最大重试次数
}

// KafkaTopicsConfig 将业务 topic 名称映射为实际 Kafka topic 标识。
type KafkaTopicsConfig struct {
	CounterEvents string `yaml:"counter_events"`
}

// ElasticsearchConfig 配置 Elasticsearch 集群连接信息。
type ElasticsearchConfig struct {
	Enabled    *bool    `yaml:"enabled"` // 显式功能开关，nil 表示跟随配置完整性判断
	URIs       []string `yaml:"uris"`
	IndexName  string   `yaml:"index_name"`  // primary search index
	MaxRetries int      `yaml:"max_retries"` // 最大重试次数
}

// AuthConfig 聚合所有鉴权相关配置。
type AuthConfig struct {
	Jwt          JwtConfig          `yaml:"jwt"`
	Verification VerificationConfig `yaml:"verification"`
	Refresh      RefreshConfig      `yaml:"refresh"`
	Password     PasswordConfig     `yaml:"password"`
}

// JwtConfig 配置 JWT 签名与过期时间。
type JwtConfig struct {
	Issuer          string        `yaml:"issuer"`
	KeyID           string        `yaml:"key_id"`
	PrivateKeyPath  string        `yaml:"private_key_path"`
	PublicKeyPath   string        `yaml:"public_key_path"`
	AccessTokenTTL  time.Duration `yaml:"access_token_ttl"`
	RefreshTokenTTL time.Duration `yaml:"refresh_token_ttl"`
}

// VerificationConfig 控制验证码相关行为。
type VerificationConfig struct {
	CodeLength         int            `yaml:"code_length"`
	TTL                time.Duration  `yaml:"ttl"`
	MaxAttempts        int            `yaml:"max_attempts"`
	SendInterval       time.Duration  `yaml:"send_interval"`
	DailyLimit         int            `yaml:"daily_limit"`
	OperationTimeoutMs int            `yaml:"operation_timeout_ms"`
	Lock               AuthLockConfig `yaml:"lock"`
	Email              EmailConfig    `yaml:"email"`
}

// EmailConfig 配置验证码邮件的 SMTP 投递。密码只应由运行环境注入，
// 不应写入受版本控制的 YAML 文件。
type EmailConfig struct {
	Enabled            bool   `yaml:"enabled"`
	Host               string `yaml:"host"`
	Port               int    `yaml:"port"`
	Username           string `yaml:"username"`
	Password           string `yaml:"password"`
	From               string `yaml:"from"`
	FromName           string `yaml:"from_name"`
	TLSMode            string `yaml:"tls_mode"`
	DialTimeoutMs      int    `yaml:"dial_timeout_ms"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

// PasswordConfig 约束密码强度策略。
type PasswordConfig struct {
	BcryptCost int `yaml:"bcrypt_cost"`
	MinLength  int `yaml:"min_length"`
}

// RefreshConfig 配置 refresh token 轮换相关行为。
type RefreshConfig struct {
	Lock               AuthLockConfig `yaml:"lock"`
	OperationTimeoutMs int            `yaml:"operation_timeout_ms"`
}

// AuthLockConfig 统一描述鉴权域分布式锁参数。
type AuthLockConfig struct {
	TTLMs           int `yaml:"ttl_ms"`
	WatchdogMs      int `yaml:"watchdog_ms"`
	RetryIntervalMs int `yaml:"retry_interval_ms"`
}

// OssConfig 配置阿里云 OSS 对象存储。
type OssConfig struct {
	Enabled         *bool  `yaml:"enabled"` // 显式功能开关，nil 表示跟随配置完整性判断
	Endpoint        string `yaml:"endpoint"`
	AccessKeyID     string `yaml:"access_key_id"`
	AccessKeySecret string `yaml:"access_key_secret"`
	Bucket          string `yaml:"bucket"`
	PublicDomain    string `yaml:"public_domain"`
	Folder          string `yaml:"folder"`
	PresignExpiryMs int    `yaml:"presign_expiry_ms"` // 预签名 URL 过期时间（毫秒），默认 600000 (10分钟)
}

// CanalConfig 配置阿里 Canal 的 MySQL binlog 订阅。
type CanalConfig struct {
	Enabled         bool   `yaml:"enabled"`
	Host            string `yaml:"host"`
	Port            int    `yaml:"port"`
	Destination     string `yaml:"destination"`
	Username        string `yaml:"username"`
	Password        string `yaml:"password"`
	Filter          string `yaml:"filter"`
	BatchSize       int    `yaml:"batch_size"`
	IntervalMs      int    `yaml:"interval_ms"`
	SocketTimeoutMs int    `yaml:"socket_timeout_ms"` // Socket 超时（毫秒），默认 60000
	IdleTimeoutMs   int    `yaml:"idle_timeout_ms"`   // 空闲超时（毫秒），默认 3600000
}

// CounterConfig 配置 SDS 计数器重建行为。
type CounterConfig struct {
	// LikersMaxChunk 是点赞者位图扫描的分片数上限。
	//
	// 用户 ID 自增，位图按 ChunkSize(65536) 分片存储，
	// 因此可枚举的最大用户 ID 为 LikersMaxChunk × 65536。
	// 0 表示使用默认值 128（约 838 万用户）。
	// 用户总量接近该上限时必须调大，否则超出范围的用户不会出现在点赞者列表中。
	LikersMaxChunk   int            `yaml:"likers_max_chunk"`
	Consumer         ConsumerConfig `yaml:"consumer"`
	Repair           RepairConfig   `yaml:"repair"`
	Rebuild          RebuildConfig  `yaml:"rebuild"`
	PublishTimeoutMs int            `yaml:"publish_timeout_ms"` // 异步发布 Kafka 超时，默认 3000
}

// PublishTimeout 返回计数事件异步发布的超时时间。
func (c CounterConfig) PublishTimeout() time.Duration {
	if c.PublishTimeoutMs <= 0 {
		return time.Duration(DefaultCounterPublishTimeoutMs) * time.Millisecond
	}
	return time.Duration(c.PublishTimeoutMs) * time.Millisecond
}

// ConsumerConfig 控制计数 MQ 消费端的批量聚合行为。
type ConsumerConfig struct {
	BatchSize       int `yaml:"batch_size"`
	FlushIntervalMs int `yaml:"flush_interval_ms"`
}

// RepairConfig 控制 dirty set 修复任务行为。
type RepairConfig struct {
	Enabled    bool `yaml:"enabled"`
	IntervalMs int  `yaml:"interval_ms"`
	BatchSize  int  `yaml:"batch_size"`
}

// RebuildConfig 控制 SDS 重建过程中的限流策略。
type RebuildConfig struct {
	Enabled bool              `yaml:"enabled"`
	Lock    RebuildLockConfig `yaml:"lock"`
	Rate    RebuildRateConfig `yaml:"rate"`
	Backoff BackoffConfig     `yaml:"backoff"`
}

// RebuildLockConfig 配置重建操作使用的分布式锁参数。
type RebuildLockConfig struct {
	TTLMs      int `yaml:"ttl_ms"`
	WatchdogMs int `yaml:"watchdog_ms"`
}

// RebuildRateConfig 限制单位时间窗口内允许发生的重建次数。
type RebuildRateConfig struct {
	Permits       int `yaml:"permits"`
	WindowSeconds int `yaml:"window_seconds"`
}

// BackoffConfig 控制重建失败后的指数退避策略。
type BackoffConfig struct {
	BaseMs int `yaml:"base_ms"`
	MaxMs  int `yaml:"max_ms"`
}

// CacheConfig 配置多级缓存系统。
type CacheConfig struct {
	L2     L2CacheConfig `yaml:"l2"`
	HotKey HotKeyConfig  `yaml:"hotkey"`
}

// L2CacheConfig 保存不同 feed 类型对应的二级缓存配置。
type L2CacheConfig struct {
	PublicCfg CacheItemConfig `yaml:"public_cfg"`
	MineCfg   CacheItemConfig `yaml:"mine_cfg"`
}

// CacheItemConfig 定义单个缓存实例的 TTL 和最大容量。
type CacheItemConfig struct {
	TTLSeconds         int `yaml:"ttl_seconds"`
	MaxSize            int `yaml:"max_size"`
	FreeCacheDefaultMB int `yaml:"free_cache_default_mb"`
}

// HotKeyConfig 控制热点键识别与 TTL 延长行为。
//
// 设计说明：
// HotKeyDetector 使用本地 map + Redis Hash 实现滑动窗口热点检测。
// 本地 map 在每次缓存访问时计数（无 Redis IO），
// 每 BucketSizeSeconds 秒 flush 到 Redis Hash 完成跨实例聚合。
// Redis Hash 的 field 是 6 秒窗口编号，value 是窗口内访问次数。
// 判断 hotkey 时，HGETALL 该哈希并累加最近 BucketCount 个窗口的值。
type HotKeyConfig struct {
	BucketSizeSeconds    int `yaml:"bucket_size_seconds"`    // 每个时间窗口的秒数（建议 6）
	BucketCount          int `yaml:"bucket_count"`           // 窗口数量（建议 10，总窗口 = 6×10=60s）
	FlushIntervalSeconds int `yaml:"flush_interval_seconds"` // flush 到 Redis 的间隔（建议 6）
	StatTTLSeconds       int `yaml:"stat_ttl_seconds"`       // Redis Hash 的 TTL（建议 120）
	LevelLow             int `yaml:"level_low"`              // LOW 热度阈值
	LevelMedium          int `yaml:"level_medium"`           // MEDIUM 热度阈值
	LevelHigh            int `yaml:"level_high"`             // HIGH 热度阈值
	ExtendLowSeconds     int `yaml:"extend_low_seconds"`     // LOW 等级 TTL 延长量（秒）
	ExtendMediumSeconds  int `yaml:"extend_medium_seconds"`  // MEDIUM 等级 TTL 延长量（秒）
	ExtendHighSeconds    int `yaml:"extend_high_seconds"`    // HIGH 等级 TTL 延长量（秒）
	HotMarkTTLSeconds    int `yaml:"hot_mark_ttl_seconds"`   // hotkey:active 标记的 TTL（建议 60）
	MaxLocalKeys         int `yaml:"max_local_keys"`         // 本地 map 最大键数限制，0 表示使用默认值 100000
}

// LLMConfig 配置 AI 模型连接信息。
type LLMConfig struct {
	Enabled       *bool          `yaml:"enabled"` // 显式功能开关，nil 表示跟随配置完整性判断
	DeepSeek      DeepSeekConfig `yaml:"deepseek"`
	OpenAI        OpenAIConfig   `yaml:"openai"`
	TimeoutMs     int            `yaml:"timeout_ms"`      // HTTP 客户端超时（毫秒），默认 30000
	MaxContentLen int            `yaml:"max_content_len"` // 内容截断长度，默认 2000
	MaxTokens     int            `yaml:"max_tokens"`      // 生成最大 token 数，默认 100
	SystemPrompt  string         `yaml:"system_prompt"`   // 系统提示词
}

// DeepSeekConfig 配置 DeepSeek 对话模型 API。
type DeepSeekConfig struct {
	APIKey      string  `yaml:"api_key"`
	BaseURL     string  `yaml:"base_url"`
	Model       string  `yaml:"model"`
	APIStyle    string  `yaml:"api_style"`
	Temperature float64 `yaml:"temperature"`
}

// OpenAIConfig 配置兼容 OpenAI 协议的 API（用于向量嵌入）。
type OpenAIConfig struct {
	BaseURL        string `yaml:"base_url"`
	APIKey         string `yaml:"api_key"`
	EmbeddingModel string `yaml:"embedding_model"`
	Dimensions     int    `yaml:"dimensions"`
}

// RelationConfig 配置关系服务。
type RelationConfig struct {
	BigVThreshold  int                          `yaml:"big_v_threshold"`
	TokenBucket    RelationTokenBucketConfig    `yaml:"token_bucket"`
	CacheTTL       int                          `yaml:"cache_ttl"`
	ZSetWarmLimit  int                          `yaml:"zset_warm_limit"`
	CacheLock      RelationCacheLockConfig      `yaml:"cache_lock"`
	InvalidateLock RelationInvalidateLockConfig `yaml:"invalidate_lock"`
	L1Cache        RelationL1CacheConfig        `yaml:"l1_cache"`
	Fallback       RelationFallbackConfig       `yaml:"fallback"`
	MaxOffset      int                          `yaml:"max_offset"`
}

// RelationTokenBucketConfig 配置令牌桶限流。
type RelationTokenBucketConfig struct {
	Capacity  int `yaml:"capacity"`
	Rate      int `yaml:"rate"`
	PExpireMs int `yaml:"pexpire_ms"`
}

// RelationCacheLockConfig 配置关系列表缓存锁参数。
type RelationCacheLockConfig struct {
	TTLMs           int `yaml:"ttl_ms"`
	WatchdogMs      int `yaml:"watchdog_ms"`
	OpTimeoutMs     int `yaml:"op_timeout_ms"`
	RetryIntervalMs int `yaml:"retry_interval_ms"`
}

// RelationInvalidateLockConfig 配置缓存失效锁参数。
type RelationInvalidateLockConfig struct {
	WaitLimitMs int `yaml:"wait_limit_ms"`
}

// RelationL1CacheConfig 配置关系 L1 缓存参数。
type RelationL1CacheConfig struct {
	TTLSeconds int `yaml:"ttl_seconds"`
	FillLimit  int `yaml:"fill_limit"`
}

// RelationFallbackConfig 配置关系降级参数。
type RelationFallbackConfig struct {
	ExhaustedTTLMinutes int `yaml:"exhausted_ttl_minutes"`
}

// RateLimitConfig 配置每个 IP 的滑动窗口限流参数。
type RateLimitConfig struct {
	Enabled       bool `yaml:"enabled"`
	PerIP         int  `yaml:"per_ip"`          // 每个 IP 在窗口内允许的最大请求数
	WindowMs      int  `yaml:"window_ms"`       // 滑动窗口大小（毫秒）
	BanDurationMs int  `yaml:"ban_duration_ms"` // 超过限制后的封禁时长（毫秒）
}

type PrometheusConfig struct {
	Enabled bool `yaml:"enabled"`
}

// KnowPostConfig 配置知文模块。
type KnowPostConfig struct {
	DetailCache KnowPostDetailCacheConfig `yaml:"detail_cache"`
	FeedCache   KnowPostFeedCacheConfig   `yaml:"feed_cache"`
}

// KnowPostDetailCacheConfig 配置知文详情缓存。
type KnowPostDetailCacheConfig struct {
	L1TTLSeconds int `yaml:"l1_ttl_seconds"`
	// VersionCacheTTLSeconds 是详情缓存版本号在进程内缓存的秒数。
	//
	// 版本号被编码进缓存键，因此「读 L1」必须先「知道版本号」。若每次都去 Redis 取，
	// L1 命中也要付一次网络往返，进程内缓存就失去了意义。
	// 用极短 TTL 缓存版本号即可让 L1 命中真正做到零 Redis IO。
	//
	// 取值：0 使用默认值 2 秒；负数表示关闭本缓存（每次读 Redis，保持版本号强即时）。
	// 代价是其他实例写入后，本实例最多延迟该秒数才切到新键。
	VersionCacheTTLSeconds int `yaml:"version_cache_ttl_seconds"`
	NullTTLBase            int `yaml:"null_ttl_base"`
	NullJitter             int `yaml:"null_jitter"`
	L2TTLBase              int `yaml:"l2_ttl_base"`
	L2Jitter               int `yaml:"l2_jitter"`
	TTLLow                 int `yaml:"ttl_low"`
	TTLMedium              int `yaml:"ttl_medium"`
	TTLHigh                int `yaml:"ttl_high"`
	// 存在性过滤：第三方 RedisBloom（CF.*）+ 空值缓存叠加，前置拦扫号 ID。
	// 算法在 Redis 模块；本服务仅配置容量/键名。配置键名保留 bloom_* 兼容。
	BloomEnabled           *bool   `yaml:"bloom_enabled"`
	BloomExpectedItems     uint64  `yaml:"bloom_expected_items"`
	BloomFalsePositiveRate float64 `yaml:"bloom_false_positive_rate"`
	BloomKey               string  `yaml:"bloom_key"`
}

// KnowPostFeedCacheConfig 配置知文 Feed 缓存。
type KnowPostFeedCacheConfig struct {
	SafeSize         int `yaml:"safe_size"`
	L1TTLSeconds     int `yaml:"l1_ttl_seconds"`
	L2IDListTTLBase  int `yaml:"l2_id_list_ttl_base"`
	L2IDListJitter   int `yaml:"l2_id_list_jitter"`
	L2HasMoreTTLBase int `yaml:"l2_has_more_ttl_base"`
	L2HasMoreJitter  int `yaml:"l2_has_more_jitter"`
	L2ItemTTLBase    int `yaml:"l2_item_ttl_base"`
	L2ItemJitter     int `yaml:"l2_item_jitter"`
	L2MineTTLBase    int `yaml:"l2_mine_ttl_base"`
	L2MineJitter     int `yaml:"l2_mine_jitter"`
	L1MineTTLSeconds int `yaml:"l1_mine_ttl_seconds"`
	ExtendTTLBase    int `yaml:"extend_ttl_base"`
	TTLLow           int `yaml:"ttl_low"`
	TTLMedium        int `yaml:"ttl_medium"`
	TTLHigh          int `yaml:"ttl_high"`
}

// BootstrapConfig 配置 bootstrap 模块的 runner 间隔时间。
type BootstrapConfig struct {
	RelationOutboxIntervalMs int `yaml:"relation_outbox_interval_ms"`
}

// ApplyDefaults 为未设置的字段填入默认值（先于 Validate 调用）。
func (c *Config) ApplyDefaults() {
	if c.Server.Port <= 0 {
		c.Server.Port = DefaultServerPort
	}
	if c.Auth.Password.BcryptCost <= 0 {
		c.Auth.Password.BcryptCost = 12
	}
	if c.Auth.Password.MinLength <= 0 {
		c.Auth.Password.MinLength = 8
	}
	if c.Auth.Verification.Email.Port <= 0 {
		c.Auth.Verification.Email.Port = 465
	}
	if c.Auth.Verification.Email.TLSMode == "" {
		c.Auth.Verification.Email.TLSMode = "implicit"
	}
	if c.Auth.Verification.Email.DialTimeoutMs <= 0 {
		c.Auth.Verification.Email.DialTimeoutMs = 10000
	}

	// KnowPost defaults
	c.KnowPost.DetailCache.ApplyDefaults()

	c.KnowPost.FeedCache.ApplyDefaults()

	// Relation defaults
	if c.Relation.BigVThreshold <= 0 {
		c.Relation.BigVThreshold = 500
	}
	if c.Relation.ZSetWarmLimit <= 0 {
		c.Relation.ZSetWarmLimit = 2000
	}
	if c.Relation.CacheLock.TTLMs <= 0 {
		c.Relation.CacheLock.TTLMs = 5000
	}
	if c.Relation.CacheLock.OpTimeoutMs <= 0 {
		c.Relation.CacheLock.OpTimeoutMs = 1000
	}
	if c.Relation.CacheLock.RetryIntervalMs <= 0 {
		c.Relation.CacheLock.RetryIntervalMs = 50
	}
	if c.Relation.InvalidateLock.WaitLimitMs <= 0 {
		c.Relation.InvalidateLock.WaitLimitMs = 2000
	}
	if c.Relation.L1Cache.TTLSeconds <= 0 {
		c.Relation.L1Cache.TTLSeconds = 600
	}
	if c.Relation.L1Cache.FillLimit <= 0 {
		c.Relation.L1Cache.FillLimit = 500
	}
	if c.Relation.Fallback.ExhaustedTTLMinutes <= 0 {
		c.Relation.Fallback.ExhaustedTTLMinutes = 10
	}
	if c.Relation.TokenBucket.PExpireMs <= 0 {
		c.Relation.TokenBucket.PExpireMs = 60000
	}

	// Bootstrap defaults
	if c.Bootstrap.RelationOutboxIntervalMs <= 0 {
		c.Bootstrap.RelationOutboxIntervalMs = 1000
	}
}

// Validate 汇总各节的启动期校验；按主题拆分子校验器（核心/基础设施/可选能力），
// 每个子函数只追加错误串，聚合与格式化留在此壳层。
func (c *Config) Validate() error {
	var errs []string
	c.validateCore(&errs)
	c.validateInfra(&errs)
	c.validateOptional(&errs)
	if len(errs) > 0 {
		return fmt.Errorf("config validation failed:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

// validateCore 校验服务端口、数据源与鉴权密钥等硬性依赖。
func (c *Config) validateCore(errs *[]string) {
	if c.Server.Port <= 0 || c.Server.Port > 65535 {
		*errs = append(*errs, "server.port must be between 1 and 65535")
	}
	if c.Database.DSN() == "" {
		*errs = append(*errs, "database.dsn is required")
	}
	if c.Redis.Addr() == "" {
		*errs = append(*errs, "redis.addr is required")
	}
	if c.Auth.Jwt.PrivateKeyPath == "" {
		*errs = append(*errs, "auth.jwt.private_key_path is required")
	}
	if c.Auth.Jwt.PublicKeyPath == "" {
		*errs = append(*errs, "auth.jwt.public_key_path is required")
	}
	if c.Auth.Jwt.AccessTokenTTL <= 0 {
		*errs = append(*errs, "auth.jwt.access_token_ttl must be positive")
	}
	if c.Auth.Jwt.RefreshTokenTTL <= 0 {
		*errs = append(*errs, "auth.jwt.refresh_token_ttl must be positive")
	}
}

// validateInfra 校验连接池、消息与缓存基础设施参数。
func (c *Config) validateInfra(errs *[]string) {
	if c.Database.MaxOpenConns <= 0 {
		*errs = append(*errs, "database.max_open_conns must be positive")
	}
	if c.Database.MaxIdleConns <= 0 {
		*errs = append(*errs, "database.max_idle_conns must be positive")
	}
	if c.Redis.RequirePass && c.Redis.Password == "" {
		*errs = append(*errs, "redis: require_pass is true but password is empty")
	}
	if len(c.Kafka.Brokers) == 0 {
		*errs = append(*errs, "kafka: at least one broker is required")
	}
	if c.Cache.HotKey.BucketCount <= 0 {
		*errs = append(*errs, "hotkey: bucket_count must be > 0")
	}
	if len(c.Elasticsearch.URIs) == 0 {
		*errs = append(*errs, "elasticsearch: uris is required")
	}
}

// validateOptional 校验按需启用的能力（限流 / Canal / OSS）。
func (c *Config) validateOptional(errs *[]string) {
	if c.Server.RateLimit.Enabled && (c.Server.RateLimit.PerIP <= 0 || c.Server.RateLimit.WindowMs <= 0) {
		*errs = append(*errs, "rate_limit: per_ip and window_ms must be positive when enabled")
	}
	if c.Canal.Enabled && (c.Canal.Username == "" || c.Canal.Password == "") {
		*errs = append(*errs, "canal: username and password are required when enabled")
	}
	if c.Auth.Verification.Email.Enabled {
		email := c.Auth.Verification.Email
		if email.Host == "" || email.Username == "" || email.Password == "" || email.From == "" {
			*errs = append(*errs, "auth.verification.email: host, username, password and from are required when enabled")
		}
		if email.Port <= 0 || email.Port > 65535 {
			*errs = append(*errs, "auth.verification.email.port must be between 1 and 65535 when enabled")
		}
		if email.TLSMode != "implicit" && email.TLSMode != "starttls" {
			*errs = append(*errs, "auth.verification.email.tls_mode must be implicit or starttls when enabled")
		}
	}
	if c.OSS.Endpoint != "" || c.OSS.Bucket != "" || c.OSS.AccessKeyID != "" || c.OSS.AccessKeySecret != "" {
		if c.OSS.Endpoint == "" {
			*errs = append(*errs, "oss: endpoint is required when oss is configured")
		}
		if c.OSS.Bucket == "" {
			*errs = append(*errs, "oss: bucket is required when oss is configured")
		}
		if c.OSS.AccessKeyID == "" {
			*errs = append(*errs, "oss: access_key_id is required when oss is configured")
		}
		if c.OSS.AccessKeySecret == "" {
			*errs = append(*errs, "oss: access_key_secret is required when oss is configured")
		}
	}
}

// LoadConfig 从指定路径读取 YAML 配置文件并解析为 Config 结构体。
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// 容器和本机均通过环境变量提供账号、授权码等敏感配置；
	// 仅 YAML 中显式引用的 $VAR / ${VAR} 会被替换，避免把密钥提交进仓库。
	data = []byte(os.ExpandEnv(string(data)))

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}

	return cfg, nil
}

// FanoutConfig 控制推拉结合的信息流扩散。
//
// 各字段的取舍说明见 internal/fanout/config.go 中同名字段的注释。
type FanoutConfig struct {
	// CelebrityThreshold 是「大 V」的粉丝数阈值，超过则该作者的帖子改由读者拉取。
	CelebrityThreshold int `yaml:"celebrity_threshold"`
	// BatchSize 是每批推送的粉丝数。
	BatchSize int `yaml:"batch_size"`
	// MaxFans 是单次写扩散触达粉丝数的兜底上限。
	MaxFans int `yaml:"max_fans"`
	// TimelineMaxItems 是收件箱保留条数，同时是首页信息流的深度上限。
	TimelineMaxItems int `yaml:"timeline_max_items"`
	// TimelineTTLHours 是收件箱过期小时数。
	TimelineTTLHours int `yaml:"timeline_ttl_hours"`
	// AuthorBoxMaxItems 是作者发件箱保留条数，决定「拉」能覆盖的历史深度。
	AuthorBoxMaxItems int `yaml:"author_box_max_items"`
	// AuthorBoxTTLHours 是发件箱过期小时数。
	AuthorBoxTTLHours int `yaml:"author_box_ttl_hours"`
	// FollowBackfillLimit 是关注时从对方发件箱回填的条数，0 表示不回填。
	FollowBackfillLimit int `yaml:"follow_backfill_limit"`
	// MaxPullAuthors 是读路径单次最多拉取的大 V 数量。
	MaxPullAuthors int `yaml:"max_pull_authors"`
	// InboxRefCleanupBatchSize 是删帖时按 inbox_ref 清理收件箱的单批粉丝数。
	InboxRefCleanupBatchSize int `yaml:"inbox_ref_cleanup_batch_size"`
}

// ApplyDefaults 为 KnowPostDetailCacheConfig 填充缺省值。
//
// 这是该节默认值的**唯一出处**：全局 ApplyDefaults 与业务侧的零配置回退
// （detailCacheConfig）都调用本方法，杜绝“两处数字靠注释保持一致”的双源漂移。
func (c *KnowPostDetailCacheConfig) ApplyDefaults() {
	if c.L1TTLSeconds <= 0 {
		c.L1TTLSeconds = 60
	}
	if c.NullTTLBase <= 0 {
		c.NullTTLBase = 30
	}
	if c.NullJitter <= 0 {
		c.NullJitter = 31
	}
	if c.L2TTLBase <= 0 {
		c.L2TTLBase = 60
	}
	if c.L2Jitter <= 0 {
		c.L2Jitter = 31
	}
	if c.TTLLow <= 0 {
		c.TTLLow = 30
	}
	if c.TTLMedium <= 0 {
		c.TTLMedium = 60
	}
	if c.TTLHigh <= 0 {
		c.TTLHigh = 300
	}
	if c.BloomEnabled == nil {
		enabled := true
		c.BloomEnabled = &enabled
	}
	if c.BloomExpectedItems == 0 {
		c.BloomExpectedItems = 1_000_000
	}
	if c.BloomFalsePositiveRate <= 0 || c.BloomFalsePositiveRate >= 1 {
		c.BloomFalsePositiveRate = 0.01
	}
	if c.BloomKey == "" {
		// 默认 cf: 前缀，标明第三方 RedisBloom CF 键（非历史进程内过滤器键）。
		c.BloomKey = "cf:knowpost:ids"
	}
}

// ApplyDefaults 为 KnowPostFeedCacheConfig 填充缺省值。
//
// 同 KnowPostDetailCacheConfig.ApplyDefaults：默认值单一出处，供全局装配与零配置单测共用。
func (c *KnowPostFeedCacheConfig) ApplyDefaults() {
	for _, d := range []struct {
		p   *int
		def int
	}{
		{&c.SafeSize, 50}, {&c.L1TTLSeconds, 15},
		{&c.L2IDListTTLBase, 60}, {&c.L2IDListJitter, 31},
		{&c.L2HasMoreTTLBase, 10}, {&c.L2HasMoreJitter, 11},
		{&c.L2ItemTTLBase, 60}, {&c.L2ItemJitter, 31},
		{&c.L2MineTTLBase, 30}, {&c.L2MineJitter, 21},
		{&c.L1MineTTLSeconds, 30}, {&c.ExtendTTLBase, 60},
		{&c.TTLLow, 30}, {&c.TTLMedium, 60}, {&c.TTLHigh, 300},
	} {
		if *d.p <= 0 {
			*d.p = d.def
		}
	}
}
