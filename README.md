# 知光平台 (ZhiGuang)

知识获取与分享社区后端服务，基于 Go 实现。核心业务包括知文发布、评论回复、站内通知、关注关系、点赞收藏和全文搜索。

## 技术栈

| 组件 | 实现 |
|------|------|
| HTTP 框架 | Gin |
| SQL 访问层 | GORM（MySQL） |
| Redis 客户端 | go-redis/v9 |
| 消息队列 | segmentio/kafka-go |
| 搜索引擎 | go-elasticsearch v8 |
| JWT 认证 | golang-jwt/v5 + bcrypt |
| 对象存储 | S3 兼容接口，Compose 使用 MinIO |

## 后端结构

后端采用 Go 常见的 `cmd + internal + pkg` 结构，并按业务域组织代码：

- `cmd/server`
  - 程序启动入口
- `cmd/rebuild-likers`
  - 离线重建点赞人时间序索引的运维 CLI（`-config/-entity-type/-entity-id/-metric`，幂等、`ZAddNX` 不覆盖真实时间戳）
- `internal/bootstrap`
  - 应用装配
- `internal/database`
  - MySQL / Redis 连接工厂
- `internal/server`
  - Gin 路由和应用容器
- `internal/<domain>`
  - 按领域组织业务代码，例如 `auth`、`knowpost`、`relation`、`search`

领域包内部遵循统一职责边界：

- `handler.go`
  - HTTP 入口层，负责收参、鉴权、调用 service、写响应
- `service.go`
  - 业务编排层，负责规则、事务和跨组件协同
- `repository.go`
  - 数据访问层，负责 SQL 与持久层读写
- `model.go`
  - 领域模型与数据库映射结构
- `dto.go`
  - 请求体、响应体等传输结构

部分复杂领域会在上述基础上增加更细粒度文件，例如：

- `detail_service.go`
- `feed_service.go`
- `write_service.go`
- `outbox_consumer.go`
- `cache.go`
- `helper.go`
- `id.go`

## 本地开发

### 前置条件

- Go 1.25.0+（与 `go.mod` 一致）
- Docker Desktop 或可用的 Docker daemon
- `openssl`

### 两种启动模式

| 模式 | 命令 | 适用场景 |
|------|------|----------|
| **模式 A：全 Docker 跑前后端** | `make dev-up` | 完整体验，一键启动 |
| **模式 B：Docker 跑中间件 + 本机跑 Go 服务** | `./scripts/compose-up-local.sh up -d mysql redis kafka kafka2 kafka3 zookeeper kafka-init elasticsearch canal` + `make run` | 开发调试，热重载，断点调试 |

两种模式共用同一份 `docker-compose.yml`，区别仅在于是否构建 Go 应用镜像和前端镜像。

---

### 模式 A：全 Docker 跑前后端

#### 1. 启动 Docker 服务

首次启动前，创建私密配置文件：

```bash
cp .env.local.example .env.local
```

`.env.local` 用于 MySQL 等本地参数。

```bash
make dev-up
```

会启动所有服务：

- Frontend（Nginx, `http://localhost`）
- Go API Server（`http://localhost:8080`）
- MySQL 8.0.30
- Redis Stack（`redis/redis-stack-server`，含 RedisBloom `CF.*` 供知文存在性过滤）
- Kafka（3 brokers）+ Zookeeper
- Canal Server
- Elasticsearch 8.5.0

#### 2. 初始化数据库

```bash
make db-init
```

#### 3. 访问

- 前端页面：`http://localhost`
- 前端健康检查：`http://localhost/health`
- 前端代理 API：`http://localhost/api/v1/...`

---

### 模式 B：Docker 跑中间件 + 本机跑 Go 服务（推荐开发）

#### 1. 启动中间件

```bash
./scripts/compose-up-local.sh up -d mysql redis kafka kafka2 kafka3 zookeeper kafka-init elasticsearch canal
```

> 如果只需要搜索投影，可以跳过 Canal，搜索索引会轮询 MySQL 待办：
> ```bash
> ./scripts/compose-up-local.sh up -d mysql redis kafka kafka2 kafka3 zookeeper kafka-init elasticsearch
> ```

#### 2. 初始化数据库

```bash
make db-init
```

#### 3. 生成本地 JWT 密钥

```bash
make gen-jwt-keys
```

会生成：

- `config/keys/private.pem`
- `config/keys/public.pem`

#### 4. 创建本地配置

```bash
cp config/config-local.yaml.example config/config-local.yaml
```

> **配置对齐说明**：
>
> 1. Go 应用加载 YAML 时展开 `$VAR` 和 `${VAR}`。Docker Compose 在 `environment` 中为容器设置默认值。本机直接启动 Go 服务时使用 `config/config-local.yaml`。
>
> 2. **Canal 配置校验**：`canal.enabled=true` 时，配置校验要求 `canal.username` 和 `canal.password` 均非空。如果不需要 Canal 异步投影，请将 `canal.enabled` 设为 `false`。
>
> 3. **Elasticsearch 配置**：即使 `canal.enabled=false`，`elasticsearch.uris` 也必须配置（至少一个地址），否则校验失败。搜索查询接口会返回 `503` 但不会阻塞启动。

默认本地配置已经指向本机开发环境暴露的端口：

- MySQL: `localhost:3306`
- Redis Stack: 容器内 `redis:6379`（宿主机默认不映射；集成测可用 `REDIS_BLOOM_ADDR`）
- Kafka: `localhost:9092,9093,9094`
- Elasticsearch: `localhost:9200`

#### 5. 运行 Go 服务

```bash
make run
```

默认等价于：

```bash
env GOCACHE=$(pwd)/.gocache go run ./cmd/server -config config/config-local.yaml
```

#### 6. 访问

- API 服务：`http://localhost:8080`
- 健康检查：`http://localhost:8080/health`
- 就绪检查：`http://localhost:8080/health/ready`
- 后台链路状态：`http://localhost:8080/health/runners`（任一后台消费者未运行则返回 503）

> **探针该指向哪个端点**：编排系统的存活/就绪探针请用 `/health` 与 `/health/ready`，它们只探 DB 和 Redis。
> `/health/runners` 反映的是 Canal 桥接、Kafka 消费者等**异步链路**的存活，供监控告警使用——
> 异步投影故障时 HTTP 接口其实完好，把它接进就绪探针会导致摘流量，反而放大故障。
- 如需前端，可单独启动前端开发服务器（见 `frontend/` 目录）

---

### 常用命令

```bash
make test       # 运行全部测试（含覆盖率）
make test-short # 快速测试，跳过依赖外部服务的用例
make lint       # 运行 golangci-lint
make dev-logs   # 跟踪 Docker Compose 日志
make dev-down   # 停止全部 Docker 服务
```

**关于测试对外部依赖的要求**：绝大多数用例使用 `miniredis` / `go-sqlmock` 就地起桩，无需外部服务。少数限流集成用例（`pkg/middleware/tests`）需要真实 Redis 的 `TIME` 与 ZSET 语义，会连接 `localhost:6379`；连不上时这些用例**自动 skip 而非失败**，因此本机没起 Redis 也能跑通 `make test`。若要完整验证限流行为，先 `./scripts/compose-up-local.sh up -d redis`。

### Docker 构建说明

如果你使用：

```bash
./scripts/compose-up-local.sh build
```

当前仓库的 `Dockerfile` 已做这些优化：

- 运行镜像包含 `config/` 与 `db/migrations/`：应用启动时可执行版本化 MySQL 迁移，不依赖宿主机目录

- Alpine `apk` 默认走国内镜像源
- Go modules 默认走 `goproxy.cn`
- 移除了无效的 `gcc/musl-dev` 安装步骤，因为服务使用 `CGO_ENABLED=0`

前端 `frontend/Dockerfile` 也已做容器化处理：

- 构建阶段使用 `node:22-alpine`
- 运行阶段使用 `nginx:alpine`
- Nginx 会把 `/api` 代理到 Docker Compose 内部的 `app:8080`
- 浏览器访问 `http://localhost` 即可打开前端页面

当前 `docker-compose.yml` 的生产化约束：

- 后端 `app` 不再直接暴露宿主机 `8080`
- 中间件端口默认不再暴露到宿主机
- 如果需要从宿主机直接调试 MySQL/Redis/ES，需要临时加端口映射或使用 `./scripts/compose-up-local.sh exec`

因此：

- 第一次构建仍然会下载基础镜像和 Go 依赖，时间取决于本机网络
- 第二次及之后的构建会明显更快
- 如果再次出现长时间卡在 `apk add`，通常是 Docker Desktop 网络或镜像源连通性问题，不是 Go 编译本身的问题
- Redis Stack 使用版本化命名卷。若旧的 Redis 数据卷来自更高版本，Compose 会保留旧卷并使用当前版本的新卷，避免因 RDB 格式不兼容而删数据；需要迁移旧缓存时应使用对应 Redis 版本导出后再导入。
- Canal 使用 1.1.7 和版本化配置卷。若历史 Canal 元数据记住的 binlog 已被 MySQL 清理，Compose 会保留旧卷并让新实例从当前 binlog 位置订阅，避免 CDC 反复报错而无消息流转。
- `make dev-up` 等命令通过 `scripts/compose-up-local.sh` 加载 `.env.local`。

## 可选能力降级说明

以下能力在配置不完整时不会阻塞服务启动，对应接口会返回 `503`。

| 能力 | 必要配置项 | 降级接口 | 启动影响 |
|------|-----------|----------|---------|
| **搜索** | `elasticsearch.uris`、`elasticsearch.index_name` | `GET /api/v1/search?q=xxx`、`GET /api/v1/search/suggest?prefix=xxx` | 不阻塞，索引初始化在后台重试 |
| **S3 对象存储** | `s3.endpoint`、`s3.access_key_id`、`s3.access_key_secret`、`s3.bucket` | 上传和下载签名 | 未配置时签名接口返回 503 |

> 启用搜索时需配置 `elasticsearch.uris`。Elasticsearch 离线时，主服务仍可启动和发布知文，索引任务会保留在 MySQL。

## 后台 Runner 启动条件

| Runner | 启动条件 | 职责 |
|--------|----------|------|
| `hotKeyRunner` | **始终启动** | HotKeyDetector 后台 flush 本地计数到 Redis |
| `canal.Bridge` | Compose 下由独立 `canal-bridge` 服务运行 | 订阅 MySQL binlog，按业务键写入 `canal-outbox` |
| `relationOutboxConsumer` | `canal.enabled=true` | 按当前 MySQL 关系重算计数，重放可重复执行 |
| `searchOutboxConsumer` | `canal.enabled=true` 且已配置搜索 | 消费知文事件并唤醒索引任务 |
| `knowpost-search-indexer` | 已配置搜索 | 每秒捞取已到期任务，按当前知文状态更新索引 |

## API 路由速查表

所有业务路由均挂载在 `/api/v1` 前缀下。全局中间件链（按执行顺序）：

`Recovery → Trace → Logger → ErrorLog → Metrics → RateLimit → CORS → OptionalAuth`

其中：

- **Recovery 排在首位**。Gin 中间件按注册顺序形成调用链，`gin.Recovery()` 只能兜住排在它**之后**的环节。此前它被放在链尾，Trace / Logger / Metrics / RateLimit / CORS 任一处 panic 都不会被捕获。
- **Metrics** 仅在 `prometheus.enabled=true` 时挂载。
- **RateLimit** 仅在装配了 `handlers.RateLimiter` 时挂载。
- **OptionalAuth** 是可选鉴权，不拒绝未登录请求；真正受保护的接口在各自 handler 内显式校验。

### Auth 鉴权

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| POST | `/api/v1/auth/register` | 使用邮箱或手机号及密码注册 | 公开 |
| POST | `/api/v1/auth/login` | 密码登录 | 公开 |
| POST | `/api/v1/auth/refresh` | 刷新令牌 | 公开 |
| POST | `/api/v1/auth/logout` | 登出 | 公开 |
| GET | `/api/v1/auth/me` | 当前用户信息 | 需登录 |

### KnowPost 知文

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| POST | `/api/v1/knowposts/draft` | 创建草稿 | 需登录 |
| PUT | `/api/v1/knowposts/:id/content` | 保存正文，JSON 字段为 `body` | 仅作者 |
| PUT | `/api/v1/knowposts/:id/metadata` | 编辑元数据 | 需登录 |
| POST | `/api/v1/knowposts/:id/publish` | 发布知文 | 需登录 |
| PUT | `/api/v1/knowposts/:id/top` | 置顶/取消置顶 | 需登录 |
| PUT | `/api/v1/knowposts/:id/visibility` | 修改可见性 | 需登录 |
| DELETE | `/api/v1/knowposts/:id` | 删除知文 | 需登录 |
| GET | `/api/v1/knowposts/:id` | 知文详情 | 可选登录 |
| GET | `/api/v1/knowposts/feed/public` | 公共 Feed，支持 `cursor` | 可选登录 |
| GET | `/api/v1/knowposts/feed/mine` | 我自己发布的内容，支持 `cursor` | 需登录 |
| GET | `/api/v1/knowposts/feed/home` | 关注流（游标分页：`cursor` 不透明回传，`next_cursor` 取下一页） | 需登录 |

### Counter 计数

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| POST | `/api/v1/counter/like` | 点赞 | 需登录 |
| POST | `/api/v1/counter/unlike` | 取消点赞 | 需登录 |
| POST | `/api/v1/counter/fav` | 收藏 | 需登录 |
| POST | `/api/v1/counter/unfav` | 取消收藏 | 需登录 |
| GET | `/api/v1/counter/counts` | 获取计数 | 需登录 |
| GET | `/api/v1/counter/status` | 点赞/收藏状态 | 需登录 |
| GET | `/api/v1/counter/likers` | 点赞人列表（按点赞时间倒序；`cursor` 为不透明复合游标，空为第一页） | 需登录 |

### Relation 关注关系

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| POST | `/api/v1/relations/follow` | 关注 | 需登录 |
| POST | `/api/v1/relations/unfollow` | 取关 | 需登录 |
| GET | `/api/v1/relations/status` | 关系状态 | 需登录 |
| GET | `/api/v1/relations/following` | 关注列表 | 需登录 |
| GET | `/api/v1/relations/followers` | 粉丝列表 | 需登录 |
| GET | `/api/v1/relations/following/cursor` | 关注列表（`cursor` 为不透明复合游标，空为第一页） | 需登录 |
| GET | `/api/v1/relations/followers/cursor` | 粉丝列表（同上，复合游标） | 需登录 |

### Search 搜索

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| GET | `/api/v1/search` | 全文搜索 | 可选登录 |
| GET | `/api/v1/search/suggest` | 自动补全 | 可选登录 |

### Profile 用户资料

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| GET | `/api/v1/profiles/:id` | 获取用户资料 | 公开 |
| PATCH | `/api/v1/profiles/:id` | 更新用户资料 | 需登录（仅本人） |

### Storage 对象存储

| 方法 | 路径 | 说明 | 鉴权 |
|------|------|------|------|
| POST | `/api/v1/storage/presign` | 获取预签名 URL | 需登录 |

### 非业务端点

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/health` | 存活检查（DB + Redis） |
| GET | `/ready` | 就绪检查（DB + Redis） |
| GET | `/metrics` | Prometheus 指标（需配置开启） |
| GET | `/debug/pprof/...` | pprof 调试（仅 debug 模式） |

## 核心架构说明

### Canal 异步同步链路

`canal.enabled=true` 时，Go 应用会启动多个彼此独立的消费者 goroutine：

```
MySQL binlog -> Canal Server -> Kafka (canal-outbox) -> relation outbox consumer
                                                      -> search outbox consumer
```

- **Canal Server**：通过 `docker-compose.yml` 中的自定义 Docker 镜像运行，订阅 `zhiguang.outbox` 表，
  监控 INSERT 事件（毫秒级精度），将行级变更序列化为 JSON 后投递到 Kafka topic `canal-outbox`
- **relation outbox consumer**：收到关系事件后，从 MySQL 重算双方的当前关注数和粉丝数，使用版本号防止并发刷新覆盖新结果。
- **search outbox consumer**：消费 `canal-outbox` 中的知文事件，唤醒搜索索引工作器。

当 `canal.enabled=false` 时，搜索工作器仍按秒扫描 MySQL 待办。关系和搜索的 Kafka 消费者随 Canal 一起停用。

消费者在业务处理或死信持久化成功后提交 Kafka 位点。关系和搜索消费者的死信可以通过 `go run ./cmd/replay-outbox -config config/config-local.yaml -group search-index-consumer -partition 0 -offset 42` 重放，关系组名为 `relation-outbox-consumer`。Compose 的 MySQL binlog、Outbox 行和新建 Kafka Outbox 主题均默认保留七天。已有 Kafka 主题可用 `kafka-configs` 核对和调整保留期。超过保留期的故障需要从业务库或备份恢复投影。

多实例部署设置 `canal.external_bridge: true`，按 Canal destination 部署一个独立 Bridge。Compose 已配置该模式。本机单进程启动可保留内置 Bridge。

### Feed 分页

公共和个人 Feed 首次请求可省略 `cursor`，连续翻页回传 `next_cursor`。旧 `page` 请求最多到第 1000 页。公共 Feed 按发布时间和 ID 排序，个人 Feed 先按置顶状态，再按创建时间和 ID 排序。

关注流优先合并 Redis 收件箱和大 V 发件箱，再批量校验当前关注关系和知文可见性。候选不足或读取失败时，使用有并发上限的 MySQL 查询。查询先扫游标之后最近的 `16 × (size + 1)` 条已发布知文，匹配不足时再按作者取候选。两条路径使用相同的时间和 ID 游标。详见 [关注流设计](docs/modules/14-信息流扩散-读扩散写扩散与推拉结合.md)。

### 点赞收藏计数

点赞、取消和收藏命令写入 Kafka `engagement-commands-v1`，等待副本确认后返回 HTTP 202。客户端可复用 `operation_id` 重试。详情按钮立即反馈，同一按钮串行提交，确认不明时保留请求供重试。

各 Kafka 分区独立消费，分区内每批最多 500 条命令，收集窗口为 100 毫秒。MySQL 同事务提交最终关系、计数净变化、操作回执和处理位点，随后确认 Kafka 位点，再尽力更新 Redis 短缓存。坏消息随处理位点入死信表，位点缺口暂停该分区。用户状态和点赞人列表直接查询 MySQL。Kafka 默认保留七天，积压时间须小于保留期。分区数量在切换后保持固定，同一实体的操作依赖稳定的分区映射。

存量升级先停止旧版点赞和收藏写入，并备份 Redis。启动新版前创建主题，Compose 由 `kafka-init` 创建 6 分区、3 副本、最小同步副本数为 2 的主题。首次启动读取原 Redis 位图，导入关系和已有时间索引，生成计数后接流量。没有历史时间的记录保留时间戳 0。等导入成功后再切换流量。

### 热 Key 检测

知文详情和公共 Feed 首屏使用 Redis 共享缓存。详情和各类 Feed 的回源上限分别为每进程 16 和 8 个并发请求。相同共享键的回源在进程内合并，跨进程争锁后短时等待已有请求回填。私人详情由各请求单独检查访问权限。

**HotKeyDetector 工作原理**（`internal/cache/hotkey.go`）：

- 每次访问只递增**进程内**计数（零 Redis IO），按 `bucket_size_seconds`（默认 6s）分桶。
- 每 `flush_interval_seconds`（默认 6s）批量汇总到 Redis Hash `hotwin:{cacheKey}`，field 为桶编号、value 为该桶计数，实现跨实例聚合。
- 定级时对最近 `bucket_count`（默认 10，即 60s 窗口）个桶求和，按三级阈值判定，并把达标的键写入标记 `hotkey:active:{cacheKey}`（TTL `hot_mark_ttl_seconds`）：

  | 等级 | 阈值配置 | TTL 增量配置 |
  |------|---------|-------------|
  | LOW | `level_low` | `extend_low_seconds` |
  | MEDIUM | `level_medium` | `extend_medium_seconds` |
  | HIGH | `level_high` | `extend_high_seconds` |

  注意增量是**在基准 TTL 之上相加**（`baseTTL + extendXxxSeconds`），不是「延长到某个固定值」。

- TTL 延长统一走 Lua 脚本，语义为**只增不减**（仅当键存在且当前 TTL 小于目标值才 EXPIRE），多实例并发延长不会互相把 TTL 改短。
- 热度等级缓存（`levels`）**按窗口整体重建**而非累加：每轮 flush 用本轮观测结果整体替换，本轮无流量则清空。这样既让降温的键自动退出热点集合，也使其规模始终受 `max_local_keys` 约束，不会随内容总量无上界增长。

### 点赞者列表（`internal/counter/likers.go`）

「谁赞了我」按**点赞时间倒序**返回。点赞真值仍是 Bitmap（O(1) 判定、极省内存），
但 Bitmap 只能按 userID 枚举——早期列表因此按 userID 排序，是「存储选型反向决定 API 语义」的倒置。
现在 toggle 的 Lua 原子维护 `likers:{metric}:{type}:{id}` ZSet（score=时间）作为时间序索引；
索引缺失的历史数据回退位图扫描（该路径顺序退化为 userID 序）。
游标为不透明复合串（`t:{ts}:{uid}` / 回退路径 `u:{uid}`），客户端原样回传，空为第一页。

### 限流（`pkg/middleware/ratelimit.go`）

按客户端 IP 的 Redis ZSET 滑动窗口限流，配置见 `rate_limit`：

- ZSET 的 **score** 取自 Redis 服务端 `TIME`，而非应用进程时钟——多实例部署时进程时钟有偏差，用本地时间会让窗口边界抖动。
- ZSET 的 **member 逐请求唯一**（进程随机前缀 + 进程内原子自增）。这一点是限流能否成立的关键：`ZADD` 对相同 member 只更新 score 而不新增元素，若把时间戳同时当作 score 和 member，同一毫秒内的并发请求会互相覆盖，`ZCARD` 永远只记 1，突发流量可以完全绕过限流。
- 响应头 `X-RateLimit-Limit` / `X-RateLimit-Remaining` 反映真实余量；被拒时额外返回 `Retry-After`。
- 超限后若 `ban_duration_ms > 0`，该 IP 进入封禁名单 `ratelimit:ban:{ip}`，封禁期间 `Retry-After` 随剩余时间递减。
- Redis 限流调用超过 100 毫秒或失败时，使用进程级令牌桶。通过 `rate_limit.fallback_per_second` 调整预算，缺省为 100，耗尽后返回 429。

## 系统架构

### 整体架构图

```mermaid
flowchart TB
    A[客户端 / 前端] --> B[Nginx 反向代理]
    B --> C[Go HTTP API]
    C --> D[全局中间件]
    D --> D0[Recovery 兜底]
    D --> D1[Trace ID]
    D --> D2[请求日志]
    D --> D3[限流]
    D --> D4[可选鉴权]
    D --> E[领域 Handler]

    E --> F[Auth 鉴权]
    E --> G[KnowPost 知文]
    E --> H[Counter 计数]
    E --> I[Relation 关注关系]
    E --> J[Search 搜索]
    E --> K[Storage 对象存储]

    F --> M[(MySQL)]
    G --> M
    I --> M
    G --> N[(Redis)]
    H --> N
    I --> N
    G --> O[事务 Outbox]
    I --> O

    O --> P[Canal 订阅 binlog]
    P --> Q[Kafka canal-outbox]
    Q --> R[搜索投影消费者]
    Q --> S[关系投影消费者]
    R --> T[(Elasticsearch)]
    S --> N

    H --> U[Redis 点赞收藏计数]
    U --> V[计数聚合消费者]
    V --> N
```

搜索索引读取 MySQL 中的持久任务，Canal 和 Kafka 加速唤醒。关系计数消费 Outbox 事件。

### 一次请求的通用生命周期

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant Router as Gin 路由
    participant MW as 全局中间件
    participant Handler as Handler
    participant Service as Service
    participant Repo as Repository
    participant Store as MySQL/Redis/Kafka

    Client->>Router: HTTP 请求
    Router->>MW: Trace / 日志 / 限流 / 可选鉴权
    MW->>Handler: 注入上下文和 user_id
    Handler->>Handler: 参数绑定与基础校验
    Handler->>Service: 调用业务方法
    Service->>Repo: 读写真值数据
    Service->>Store: 读写缓存或发送事件
    Repo-->>Service: 返回领域数据
    Service-->>Handler: 返回 DTO 或业务错误
    Handler-->>Client: 统一响应结构
```

这个生命周期体现了项目的分层边界：Handler 不写 SQL，Service 做业务编排，Repository 只负责持久化，公共中间件负责横切能力。

### 数据真值和派生数据

| 数据 | 真值位置 | 派生 / 缓存位置 | 为什么这样分 |
|------|----------|-----------------|--------------|
| 用户资料 | MySQL `users` | Redis token / 当前用户响应 | 用户信息需要持久化和唯一约束 |
| 知文内容 | MySQL `know_posts` 和 `know_post_contents` | Redis、ES | 详情查询正文，Feed 查询元数据 |
| 关注关系 | MySQL `following` / `follower` | Redis ZSet | 双表保证双向查询，ZSet 提高列表读取速度 |
| 点赞收藏状态 | MySQL `engagement_relations` 和 `engagement_counts` | Redis 计数短缓存 | 关系和计数随消费位点同事务落库 |
| 搜索索引 | MySQL 回查生成 | Elasticsearch | ES 只服务检索，不作为业务真值 |
| 异步事件 | MySQL `outbox` | Kafka topic | 事件和业务写入同事务，消息链路可恢复 |

### 核心业务链路

#### MinIO 对象存储

Compose 启动 `minio` 和 `minio-init`，在持久化卷中创建私有桶 `zhiguang-media`。本机默认使用 `http://localhost:9000`，可在 `.env.local` 设置 `MINIO_ROOT_USER`、`MINIO_ROOT_PASSWORD` 和 `S3_BUCKET`。签名绑定浏览器访问的主机和端口。部署到另一地址时，修改 `S3_ENDPOINT`、端口绑定和 `MINIO_CORS_ORIGINS`。

`POST /api/v1/storage/presign` 接收 `file_name`、`content_type` 和可选的 `folder`。用响应中的 `upload_url` 和 `headers` 发起 PUT，业务引用使用 `object_key`。上传者可以调用 `GET /api/v1/storage/download?object_key=...` 获取限时下载地址。上传签名绑定 Content-Type，私有桶保持匿名访问关闭。

知文正文由 `PUT /api/v1/knowposts/:id/content` 写入 MySQL，上限为 256 KiB。已有文章若没有 MySQL 正文，详情保留原 `content_url`。原链接要继续可用，文件需要仍在原桶或另行迁移。

作者可以在创作页和「我的已发布」上传或更换知文图片。第一张用作封面，其余显示在正文下方。上传接口接收 JPG、PNG、WebP 或 GIF，每张最多 8 MiB。图片存入私有桶，通过知文接口按文章可见性读取。`s3.internal_endpoint` 可指定服务端访问桶的地址，Compose 默认使用 `http://minio:9000`。

#### 发布知文

```mermaid
flowchart TD
    A[用户创建草稿] --> B[雪花算法生成知文ID]
    B --> C[MySQL 写草稿]
    C --> D[CF.ADD 写入存在性过滤器]
    D --> E[提交正文]
    E --> F[写入 MySQL 正文表和 Outbox]
    F --> G[编辑标题 / 标签 / 描述]
    G --> H[发布知文]
    H --> I[事务内更新 know_posts]
    I --> J[事务内写 outbox]
    J --> P[事务内登记搜索索引任务]
    P --> K[提交事务]
    K --> L[失效详情和 Feed 缓存]
    L --> M[Canal 捕获 outbox 变更]
    M --> N[Kafka 唤醒搜索工作器]
    K --> O[搜索工作器也定时扫描待办]
```

内容与 Outbox 同事务写入，提交后更新共享缓存版本号。

#### 读取知文详情

```mermaid
flowchart TD
    A[请求详情] --> F{Redis 详情缓存}
    F -->|NULL| C[返回 404]
    F -->|命中| M[补齐计数和用户状态]
    F -->|未命中| B{存在性过滤}
    B -->|一定不存在| C
    B -->|继续查询| H[获取分布式锁]
    H --> I[再次读 Redis]
    I -->|已回填| M
    I -->|仍未命中| J[MySQL 回源]
    J -->|不存在| K[写 NULL 哨兵]
    J -->|存在| L[回填 Redis]
    L --> M
    M --> N[返回详情]
```

设计点：RedisBloom CF.* 拦恶意扫号且软删 CF.DEL，NULL 缓存兜住误判与模块缺失边界，分布式锁防击穿，liked/faved 用户态数据后置查询，避免把个人状态写入共享缓存。

#### 点赞 / 收藏

```mermaid
flowchart TD
    A[用户点击] --> B[界面即时更新]
    A --> C[Kafka 写入确认]
    C --> D[返回 HTTP 202]
    C --> E[MySQL 批量提交关系与计数]
    E --> F[刷新 Redis 计数缓存]
```

#### 关注 / 取关

```mermaid
flowchart TD
    A[用户关注] --> B[令牌桶限流]
    B --> C[校验不能关注自己]
    C --> D[同事务写 following 与 follower]
    D --> E[同事务写 outbox]
    E --> F[提交后删除相关缓存]
    F --> G[Canal -> Kafka]
    G --> H[Relation Consumer]
    H --> I[从 MySQL 重算关注数和粉丝数]
    I --> J[按版本更新 Redis 计数]
```

设计点：MySQL 双表是真值，Redis ZSet 是列表读优化。单条关系判断直查库，避免缓存复杂度高于收益。

#### 搜索投影

```mermaid
flowchart TD
    A[知文发布 / 更新 / 删除] --> B[同事务更新索引任务]
    A --> C[同事务写入 Outbox]
    C --> D[Canal 与 Kafka]
    D --> E[唤醒索引工作器]
    B --> F[每秒扫描到期任务]
    E --> G[回查最新知文及正文]
    F --> G
    G --> H[按版本批量写入 Elasticsearch]
    H --> I[完成该版本的任务]
```

公开知文在索引处理后随 Elasticsearch 刷新进入搜索结果。任务按知文合并，写入失败或领取后宕机时约 10 秒后可再次领取。外部版本号防止较旧的写入覆盖更新后的索引，完成操作只更新当前任务版本。迁移会为已有知文登记一次补索引任务，正文缺失的历史知文仍可按标题或摘要检索。

搜索和补全从 Elasticsearch 取候选，再批量向 MySQL 主库校验公开状态。补全还核对当前标题或标签。搜索最多扫描四批候选，游标沿已扫描的 ES 排序位置推进。

工作器通过 `FOR UPDATE SKIP LOCKED` 分批领取并批量写入。重建命令持久化回填游标，等待增量待办处理完成，刷新目标索引后切换别名。详见 [重建流程](docs/modules/07-搜索投影模块.md#b8-全量重建索引)。

#### 本地双实例部署

```bash
./scripts/compose-up-local.sh ha up -d --build
```

此模式需要 Docker Compose 2.24.4 或更新版本。Nginx 在 `http://localhost` 提供统一入口。MySQL 为一主两只读副本，Elasticsearch 为三节点集群，知文索引每个主分片有两个副本。Redis 使用一主两副本和三个 Sentinel，Kafka 使用三个 Broker。后续更新使用同一组 Compose 文件，保留各节点数据卷和复制关系。详见 [启动装配与生命周期](docs/modules/01-启动装配与生命周期.md#34-双实例部署与故障边界)。

应用启动与 `make db-init` 共用 `db/migrations/`。启动备份服务前，在 `.env.local` 配置独立对象存储，然后运行 `./scripts/compose-up-local.sh backup up -d --build`。详见 [MySQL 备份与恢复操作手册](docs/MySQL备份与恢复操作手册.md)和 [MySQL 分钟级备份与恢复设计](docs/MySQL分钟级备份与恢复设计.md)。

单机 Compose 可用 `failover` 模式启动 GTID 一主两从和固定写入口 `mysql-writer:3306`。这个模式使用独立 MySQL 数据卷，已有环境需先迁移数据。 [MySQL 自动切换操作手册](docs/MySQL自动切换操作手册.md)

视频上传的前后端职责、并发约束和故障复验见 [视频分片上传设计](docs/视频分片上传设计.md)。

评论分页、通知投影和多实例并发处理见 [知文评论与站内通知设计](docs/知文评论与站内通知设计.md)。
