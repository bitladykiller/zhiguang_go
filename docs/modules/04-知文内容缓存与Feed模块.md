# 知文模块

> 当前实现：详情与我的已发布使用 Redis 读穿缓存。公共 Feed 只缓存首页整页。关注流用 MySQL 活跃关系查询，兼容 `t:{秒}:{ID}` 游标。 以下保留历史设计供参考，运行和恢复步骤见 [README](../../README.md#核心架构说明)。

## 0. 本模块的架构落点（重构后）

知文按读写路径拆为三个服务，依赖面互不重叠：

| 服务 | 职责 | 关键依赖 |
|---|---|---|
| `KnowPostService` | 写路径（草稿/发布/编辑/删除 + 写后失效） | db / repo / outbox / bloom / versions |
| `KnowPostDetailService` | 详情读（`cache.Tiered` 三级缓存 + Bloom + 热点） | repo / redis / l1 / hotKey / bloom / 窄接口 counter |
| `KnowPostFeedService` | 列表读（public 碎片缓存 / mine 整页 / home 关注流） | repo / redis / l1×2 / hotKey / 窄接口 counter |

三条通用约定在本模块落地（详见 [15-设计约定与模式](15-设计约定与模式.md)）：

- **读穿编排复用 `cache.Tiered[T]`**（详情与 mine 整页）：缓存只存 Loader 原始产物，
  用户态在 Get 返回后由 `withUserState`/`enrichDetail` 叠加——跨用户串号从结构上不可能复发。
- **版本号读取统一走 `cache.Versions`**（详情 per-post / feed 全局与 per-user 三处共用），
  自带进程内短缓存：L1 命中不再为版本号付 Redis 往返；写侧失效后 `Drop` 保证自读自写一致。
- **键 schema 集中在 `keys.go`**：模块占用的全部 Redis 键一页可查。

三个列表接口语义与分页制式：

| 接口 | 语义 | 分页 |
|---|---|---|
| `GET /feed/public` | 全站公开内容 | page/size（缓存页天然稳定） |
| `GET /feed/home` | 关注流（推拉归并） | **游标**（`cursor`/`next_cursor` 不透明） |
| `GET /feed/mine` | 我自己发布的内容 | page/size；现同样叠加 liked/faved |

## 1. 模块定位

`knowpost` 是这个项目最核心的业务模块，它承载了内容平台的主流程：

1. 创建草稿
2. 上传正文与图片
3. 编辑元数据
4. 发布、删除、置顶、改可见性
5. 查看详情
6. 读取公共 Feed 和我的已发布列表

14. 如果说 `relation`、`counter`、`search` 体现的是工程深度，那么 `knowpost` 体现的是**业务主线 + 缓存设计 + 异步解耦能力**。

---

### 🎓 教学导学板块

> **🎯 学习目标**
> 1. 理解高并发内容平台中**“写路径强一致”**与**“读路径极致性能”**的工程解耦方案。
> 2. 掌握缓存“三山”（穿透、击穿、雪崩）的**四道防线递进式防御体系**与设计推导。
> 3. 掌握基于 `knowpost:ver:{id}` 版本号自然失效机制解决多 API 实例 L1 freecache 本地缓存脏数据的问题。
> 4. 掌握公共 Feed 中“页 ID 列表”与“单条 item 碎片缓存”拆分设计的哲学。
> 
> **📚 前置概念预习**
> - **Cuckoo Filter (布谷鸟过滤器)**：相比经典 Bloom Filter，支持 $O(1)$ 的元素删除操作 (`CF.DEL`)，空间利用率更高。
> - **NULL 哨兵缓存**：当数据库确认无此数据时，写入一个短 TTL 的 `"NULL"` 字符串，吸收二次穿透。
> - **看门狗锁 (Watchdog Lock)**：使用 Redis `SET NX PX` 争抢锁，后台协程每 `TTL/3` 时间自动续期，防止长查询导致锁提前释放。

---

## 2. 一句话介绍

知文模块把“写路径正确性”和“读路径性能”拆开设计：写路径通过事务 outbox 保证内容主数据和异步事件不丢，读路径通过 **Redis 布隆过滤器 + 空值缓存叠加**、L1 + Redis + DB 多级缓存、版本号失效、热点 TTL 延长和分布式锁回源，兼顾穿透防护、多实例一致性、热点保护和最终一致性。

## 3. 核心流程

## 3.1 写路径流程

### 3.1.1 创建草稿

基础流程是：

1. 生成雪花 ID
2. 初始化默认状态：
   - `draft`
   - `image_text`
   - `public`
3. 写入 MySQL

当客户端带 `X-Idempotency-Key` 时，实际流程还会多一层 Redis 幂等认领：

1. `SET NX idem:draft:{creatorID}:{key} pending:{token}`；
2. 只有认领成功的请求执行 `InsertDraft`；
3. 插入成功把 pending 值替换成正式 post ID，TTL 为 5 分钟；
4. 并发重试看到正式 ID 直接返回同一 ID；看到 pending 最多等待 3 秒；插入失败只用 compare-and-delete 清理**自己的** pending 标记。

这样避免了弱网重试或双击导致同一用户生成两篇草稿。草稿写入成功后还会尝试 `CF.ADD`，避免已预热的存在性过滤器把作者紧接着的详情读取误判为“确定不存在”。草稿创建不写 outbox，因为它不需要进入公共 Feed 或搜索投影。

### 3.1.2 确认正文上传

上传不是走“文件先经过业务服务再落盘”的模式，而是：

1. 先由 storage 模块给客户端发预签名 URL
2. 客户端直传 OSS
3. 上传成功后，前端调用 `ConfirmContent`
4. 业务服务把 object key、etag、sha256、size 写回知文记录
5. 前后各做一次详情缓存失效

这里本质是“元数据确认”，不是“文件代理上传”。

### 3.1.3 编辑元数据

元数据更新包括：

- 标题
- 标签
- 简介
- 图片列表
- 可见性

这条链路的关键点是：

1. 在同一个事务里更新知文主数据
2. 在同一个事务里写 outbox
3. 提交成功后再失效详情和 feed 缓存

当前实现是**提交后单次 best-effort 失效**，不是经典“双删”：`UpdateMetadata`、发布、置顶、可见性、删除均先通过 `runKnowPostTx()` 完成主表与 outbox 的原子提交，随后 `INCR` 详情/Feed 版本并删除 item 碎片。缓存失效失败只记录日志，不改变已提交的业务结果。

### 3.1.4 发布 / 删除 / 置顶 / 改可见性

这些动作都统一走 `runKnowPostTx()`：

1. 开事务
2. 执行业务变更
3. 写 outbox
4. commit
5. 提交成功后失效详情和 feed 缓存

所以你可以把这个模块的写路径概括为：

**主数据变更和异步事件投递通过事务 outbox 绑定在一起，缓存只做 best-effort 失效，不参与真值定义。**

```mermaid
flowchart TD
    A[写操作: 发布/删/置顶/可见性/元数据] --> B[开事务]
    B --> C[更新 know_posts 主表]
    C --> D[同事务写 outbox]
    D --> E{commit?}
    E -->|失败| X[回滚, 无事件且不做缓存失效]
    E -->|成功| F[best-effort 失效详情/Feed 版本]
    F --> G[软删时 CF.DEL]
    F --> H[Canal→Kafka→搜索/扩散等]
```

创建草稿 / 确认正文上传是更轻的写路径：草稿主要是雪花 ID + MySQL 插入 + `CF.ADD`；确认正文是 OSS 元数据回写 + 详情缓存失效，不必然写 outbox。

## 3.2 详情读路径流程（教学深度拆解）

知文详情页是整个系统中吞吐量最高、面对网络攻击与高并发压力最大的入口之一。为了同时解决“缓存穿透（查不存在的数据）”、“缓存击穿（热点 Key 突然过期）”和“多实例本地缓存脏数据”三大工程难题，本项目设计了**四道递进式防护体系**。

### 3.2.0 四道防线全景解析（对齐 `detail_service.go` 的真实顺序）

> **💡 现实工程场景：**
> 如果某个恶意黑客使用自动化脚本，以每秒 5000 次的频率轮询随机生成的废 ID（如 `99999999`），如果没有前置过滤器和空值哨兵，这些请求会全部打穿缓存直奔 MySQL，瞬间导致数据库 CPU 满载、连接池枯竭，引发整站崩溃。

**先记住一个容易讲错的点：四道防线的编排顺序是 `L1 → L2(含 NULL 哨兵) → Bloom → 锁内回源`，Bloom 不在最前面。**

早期实现确实把 Bloom 放在第一位——直觉上"先拦住不存在的"。但推演一下成本：

- 正常用户读热点内容：L1 本可 50ns 返回，却先付一次 Bloom 的 Redis 往返——**热路径为冷场景买单**；
- 扫号攻击者：请求的 ID 必然 L1/L2 全 miss，无论 Bloom 排第几，到达它的成本完全一样。

结论：**缓存命中本身就证明存在**，先问"可能存在吗"没有信息量。Bloom 的正确位置是"两级缓存都 miss、即将碰 DB 之前"。这一顺序调整让 L1 命中路径的 Redis 往返从 3 次降到 0 次（配合版本号本地短缓存，见 3.2.6）。

```mermaid
flowchart TD
    A[详情读请求] --> V["cache.Versions 取版本号<br/>(进程内短缓存, 默认 2s)"]
    V --> K["拼缓存键 knowpost:detail:id:vL:verN"]
    K --> C["防线 1: L1 freecache<br/>命中≈50ns, 零网络"]
    C -->|"命中且解码成功"| U["记录热点 + enrichDetail 补用户态"] --> R[返回]
    C -->|miss| D["防线 2: L2 Redis"]
    D -->|"命中 NULL 哨兵"| Z2[确认不存在 → 404]
    D -->|"命中详情 JSON"| C2[解码成功才回填 L1] --> U
    D -->|miss| B["防线 3: RedisBloom CF.EXISTS"]
    B -->|"MightContain=false"| Z1["数学上 100% 不存在 → 404<br/>DB 一次都不碰"]
    B -->|"true / fail-open"| E["防线 4: 分布式锁 + 看门狗"]
    E -->|"未抢到锁"| F[等待后重查 L2] --> D
    E -->|"抢到锁"| G[double check L2 → 回源 MySQL]
    G -->|"DB 存在"| H["填计数 → 回填 L2/L1 + CF.ADD"] --> U
    G -->|"DB 不存在"| I["写 NULL 哨兵 (30~60s 随机 TTL)"] --> Z2
    G -->|"403 无权限"| Z3["直接透传, 不写任何缓存"]
```

#### Step-by-Step 四道防线工作机制：

1. **防线 1：L1 freecache 进程内缓存**
   - **原理**：Go 进程内内存，约 50ns 返回，零网络往返。解码失败视为 miss（可能是旧布局残留），**不会**把解不开的字节回填。
   - **教学结论**：热点文章的绝大多数流量在单个 API 节点内存中直接消化。注意 L1 能做到"零 Redis IO"的前提是版本号也有进程内短缓存——版本号编码在键里，"读 L1"必须先"知道版本号"（详见 3.2.6）。

2. **防线 2：L2 Redis 共享缓存 + NULL 空值哨兵**
   - **原理**：跨实例共享。命中 `"NULL"` 哨兵串直接 404；命中 JSON 则**先解码成功再回填 L1**。
   - **教学结论**：NULL 哨兵吸收三类流量——回源确认过不存在的 ID、Cuckoo Filter 的假阳性、过滤器未预热期间的真实 miss。随机短 TTL（30~60s）防止同批哨兵同时过期造成周期性穿透。

3. **防线 3：RedisBloom Cuckoo Filter（`CF.*`）存在性预判**
   - **原理**：两级缓存都 miss 后、抢锁之前执行 `CF.EXISTS`。返回 false 在数学上保证该 ID 从未存在，直接 404，DB 一次都不碰。模块缺失 / Redis 故障 / 未预热一律 **fail-open** 放行，由 NULL 哨兵兜底。
   - **教学结论**：位置在缓存之后不削弱防护——扫号请求本来就到不了缓存命中分支；而正常请求由此免付一次往返。

4. **防线 4：L3 DB 回源 + Redis 看门狗分布式锁**
   - **原理**：`SET NX PX` 抢独占回源锁；持锁者每 `TTL/3` 续期（看门狗），防长查询导致锁提前失效；未抢到锁的协程等待后重查 L2 复用回填结果；抢到锁后先 double check L2。
   - **教学结论**：击穿防护的本质是"同一 key 同一时刻至多一个回源者"。注意 **403（无权限）不写任何缓存**——内容存在、只是请求者无权看，写哨兵会把它对所有人变成 404。

> 以上编排不再是手写流程，而是 `cache.Tiered[T]` 组件的一次配置化调用——详见 3.2.5。

### 3.2.0.1 第三方 RedisBloom（Cuckoo CF.*）适配层

**定位与职责划分：**

| 层次 | 谁实现 | 职责说明 |
|------|--------|----------|
| 过滤算法 / 数据结构 | **第三方** Redis 模块 RedisBloom | Cuckoo Filter，命令 `CF.*`，随 `redis-stack-server` 镜像交付 |
| 业务适配层 | 本仓库 `internal/cache/bloom.go` | 薄客户端：负责参数映射、ADD/DEL/EXISTS 命令封装与 fail-open 降级；**不自研**哈希/踢出/扩容算法 |
| 读路径编排 | `knowpost.GetDetail` | 负责 CF 前置校验 + L1/L2/NULL/DB 串联 |

配置键仍叫 `bloom_*`、类型名仍叫 `RedisBloom`，仅为历史兼容；叙述应说「第三方 RedisBloom，业务只写适配层」。

| 能力 | 第三方命令 |
|------|------------|
| 预留容量 | `CF.RESERVE`（capacity / BUCKETSIZE / MAXITERATIONS / EXPANSION） |
| 插入 | `CF.ADD` |
| 删除 | `CF.DEL` |
| 查询 | `CF.EXISTS` |
| 运维 | `CF.INFO`（适配层 `Info`） |

**依赖**：Docker Redis 使用 `redis/redis-stack-server`（内置 RedisBloom）。标准 `redis:alpine` **无** `CF.*`，适配层 fail-open 到仅 NULL 路径。

配置（`knowpost.detail_cache`，键名保留 `bloom_*`）：

| 配置项 | 默认 | 含义 |
|--------|------|------|
| `bloom_enabled` | true | 是否开启 |
| `bloom_expected_items` | 1000000 | 映射 `CF.RESERVE` capacity |
| `bloom_false_positive_rate` | 0.01 | 影响默认 BUCKETSIZE（更严→更大） |
| `bloom_key` | `cf:knowpost:ids` | CF 键 |

行为：

1. **读路径位置**：`CF.EXISTS` 在两级缓存 miss 后、抢锁前执行；`MightContain=false` → 一定不存在 → 直接 404，不打 L1/L2/DB。
2. **写路径维护**：`CreateDraft` 成功、详情回源成功 → `CF.ADD`。
3. **软删维护**：`Delete` 成功后 → `CF.DEL`。
4. **启动预热**：`initKnowPost` 异步 `WarmDetailBloom`，游标扫描 `ListIDsForBloom`。
5. **冷启动 fail-open**：CF 键不存在时一律视为可能存在，避免误拦全站。
6. **模块/Redis 故障 fail-open**：`unknown command` 或连接失败时退回仅空值缓存路径。

为什么要和 NULL **叠加**而不是二选一：

- CF 擅长拦「从未出现过的扫号 ID」，且**软删后可 `CF.DEL`**。
- NULL 擅长兜「查过确认不存在 / 过滤器误判 / 模块不可用 / 预热未完成」。
- 两者叠加后：穿透成本更低，又不牺牲正确性。

```mermaid
flowchart TD
    subgraph 写维护
      W1[CreateDraft / 回源成功] --> W2[CF.ADD]
      W3[软删成功] --> W4[CF.DEL]
      W5[启动 WarmDetailBloom] --> W6[游标 ListIDsForBloom + ADD]
    end
    subgraph 读前置
      R1[CF.EXISTS] -->|false| R2[404]
      R1 -->|true/fail-open| R3[进入 L1/L2/DB]
    end
    subgraph 故障
      F1[键不存在/模块缺失] --> F2[fail-open 仅靠 NULL]
    end
```

### 3.2.1 版本化缓存键

详情缓存键不是固定的 `knowpost:detail:{id}`，而是带版本号：

`knowpost:detail:{id}:v{layout}:{version}`

写路径失效时不仅删 key，还会把 Redis 里的 `detail version` 加一。

这解决的是多实例本地 L1 不一致问题：

- 某个实例的本地缓存没删掉没关系
- 因为新请求会切到新的 version key
- 旧 L1 即使还在，也不会再被命中

### 3.2.2 NULL 哨兵（空值缓存）

如果内容不存在或已删除，会在 Redis 写 `NULL`，并加 30 到 60 秒随机 TTL。

这是穿透防护的**第二道防线**，专门吸收：

- CF 误判后回源仍不存在
- 删除失败 / 模块缺失 / 指纹碰撞等边界
- 过滤器未预热 / fail-open 时的真实 miss

注意：403（无权限）**不写 NULL**，避免把私有资源语义和「不存在」混在一起。

### 3.2.3 分布式锁 + double check

L1/L2 都 miss 后，不是所有请求一起打 DB，而是：

1. 先抢 Redis 分布式锁
2. 抢不到的线程睡一小会再重查 Redis
3. 抢到锁的线程再次 double check Redis
4. 仍然 miss 才真正查 DB

这个流程用来抗缓存击穿。

```mermaid
sequenceDiagram
    participant R1 as 请求1
    participant R2 as 请求2
    participant Lock as Redis 锁
    participant Cache as Redis L2
    participant DB as MySQL

    R1->>Lock: TryLock
    R2->>Lock: TryLock 失败
    R2->>R2: sleep 后重查 L2
    R1->>Cache: double check
    R1->>DB: 回源
    R1->>Cache: 回填 / 写 NULL
    R1->>Lock: Unlock
    R2->>Cache: 命中回填结果
```

### 3.2.4 用户态数据不进共享缓存

详情里的这些数据不会直接进详情缓存：

- 当前用户是否 liked
- 当前用户是否 faved

因为这些是用户维度数据，不是公共数据。  
如果把它们塞进共享缓存，会导致不同用户互相污染。

### 3.2.5 Tiered：把"读穿舞步"沉淀成组件（教学深度拆解）

> **💡 为什么值得单独一节：**
> "L1 查 → L2 查 → 抢锁 double-check → 回源 → 回填"这套舞步曾在详情、我的列表等处**各手写一遍**，
> 细节各有微差——历史上的公共 Feed 跨用户串号事故，根因正是其中一份在叠加用户态**之后**才写缓存。
> 复制粘贴的模式没有结构可言，正确性只能逐处人工核对。`cache.Tiered[T]`（internal/cache/tiered.go）
> 把这套编排一次写对、处处复用。

**调用方只需提供 5 类"业务件"，编排完全交给组件：**

| 业务件 | 详情场景的取值 | 说明 |
|---|---|---|
| 键 | `detailPageKey(id, version)` | 由 keys.go 统一构造 |
| Loader | 查 DB + 权限判定 + 填计数 + CF.ADD | 契约见下表 |
| TTL 策略 | `L2TTL` 闭包内叠加热点延长 | 每次写 L2 时调用，可带 jitter |
| PreLoad | Bloom `CF.EXISTS` | 两级 miss 后、抢锁前执行 |
| 锁参数 | `lock:{pageKey}` + 看门狗选项 | LockKey 为空则不加锁直接回源 |

**Loader 契约（三种返回的语义严格区分）：**

| 返回 | 语义 | 组件行为 |
|---|---|---|
| `(v, true, nil)` | 数据存在 | Encode → 写 L2 → 回填 L1 → 返回 v |
| `(_, false, nil)` | **确认**不存在 | 写 NULL 哨兵 → 返回 `ErrNullCached` |
| `(_, _, err)` | 加载失败/无权限 | **不写任何缓存**，错误原样透传 |

**结构性防串号（本组件最重要的一条不变量）：**

> 缓存中只会出现 Loader 的原始产物或 L2 的原始字节。`Get` 在返回**之前**就完成了全部缓存写入，
> 用户态（liked/faved）由调用方在拿到返回值**之后**叠加——即便调用方随手改返回值，也污染不了缓存。
> "共享视图进缓存、用户态读后叠加"从纪律变成了结构，有专门测试演练这条不变量
> （`TestTiered_CacheStoresLoaderOutputOnly`）。

```mermaid
sequenceDiagram
    participant Caller as 调用方(GetDetail)
    participant T as Tiered.Get
    participant L1 as freecache
    participant L2 as Redis
    participant Lock as 分布式锁
    participant Loader as Loader(DB)

    Caller->>T: Get(key, loader)
    T->>L1: Get(key)
    alt L1 命中且解码成功
        T-->>Caller: (v, HitL1)
    else miss
        T->>L2: GET key
        alt NULL 哨兵
            T-->>Caller: ErrNullCached
        else JSON 命中
            T->>L1: 回填原始字节
            T-->>Caller: (v, HitL2)
        else miss
            T->>T: PreLoad (Bloom)
            T->>Lock: 抢锁+看门狗
            T->>L2: double check
            T->>Loader: 回源
            T->>L2: Set(Encode(v), L2TTL())
            T->>L1: 回填
            T-->>Caller: (v, HitLoad)
        end
    end
    Note over Caller: 拿到返回值后才 enrichDetail 补用户态<br/>此刻缓存已定格, 用户态进不去
```

**命中级（HitLevel）驱动的差异化处理**——这是返回三元组的价值：

| 命中级 | 计数是否刷新 | 原因 |
|---|---|---|
| `HitL1` | 否 | L1 窗口极短（秒级），载荷计数足够新 |
| `HitL2` | **是** | 载荷携带的是写缓存那一刻的计数，可能已陈旧 |
| `HitLoad` | 否 | Loader 刚查过计数 |

### 3.2.6 Versions：版本号读取端（以及 L1 为什么曾经"名存实亡"）

版本号失效模式的写侧很简单（INCR 一下），**读侧**才藏着坑：版本号编码在缓存键里，
"读 L1"必须先"知道版本号"，而版本号在 Redis——于是每次详情读取（**包括 L1 命中**）
都要先付一次 Redis 往返。L1 的意义是零网络，这个顺序把它的延迟下限锁死在 Redis RTT 上，
文档曾宣称的"L1 约 50ns"在这条路径上从未成立过。

`cache.Versions` 统一了三处版本号变体（详情 per-post / 公共 Feed 全局 / mine per-user）的读取端：

```mermaid
flowchart LR
    A[Get verKey] --> B{进程内短缓存<br/>默认 2s}
    B -->|命中| R[返回版本号]
    B -->|miss| C[Redis GET]
    C --> D[写回短缓存] --> R
    W[本实例写操作] --> X[Redis INCR 版本] --> Y[Drop 本地短缓存]
    Y -.保证.-> Z[自写自读立即切新键]
```

**取舍的推演（面试高频）**：短缓存引入"其他实例写入后，本实例最多延迟 2s 才切新键"的窗口——
但在引入它之前，跨实例读到旧内容的窗口本来就是 **L1 TTL（60s）级别**的（旧 L1 条目仍在、无人通知）。
版本号的"即时性"从来没带来端到端强一致，它带来的只是"新键提前生效"；
用 2s 窗口换掉每次读取的一个 RTT，是净赚。配置项 `detail_cache.version_cache_ttl_seconds`（0=默认 2s，负数=关闭）。

## 3.3 Feed 读路径流程

### 3.3.1 公共 Feed

公共 Feed 走的是：

1. 先读 L1 整页缓存
2. 再尝试用 Redis 碎片缓存拼页
3. 再在分布式锁下回源 DB

这里的碎片缓存设计很有意思：

- 页缓存只缓存一页结果，复用性差
- 条目碎片缓存能跨页复用单条内容
- 所以公共 Feed 会把“页 ID 列表”和“单条 item 详情”拆开缓存

```mermaid
flowchart TD
    A[公共 Feed 请求 page/size] --> B[读 L1 整页]
    B -->|命中| Z[返回]
    B -->|miss| C[读 Redis 页 ID 列表碎片]
    C -->|有 ID 列表| D[批量取 item 碎片]
    D -->|碎片齐全| E[组装页 + 回填 L1]
    D -->|缺碎片| F[补缺: 锁 + DB/详情]
    C -->|无列表| G[锁 + 回源 DB 查 ID 列表]
    G --> H[写 ID 列表碎片 + item 碎片]
    F --> E
    H --> E
    E --> Z
```

### 3.3.2 我的已发布列表

“我的 Feed”没有走碎片缓存，而是直接缓存整页。

原因是：

- 数据范围更小
- 更新频率更低
- 用户只会看自己的页

这是一个非常典型的“按访问模式选缓存模型”的例子。

重构后本路径同样跑在 `cache.Tiered` 上（键 `feed:mine:{uid}:{size}:{page}:{ver}`，整页 JSON），
由此带来两个行为改进：**回源有了分布式锁 + double check**（此前该路径无击穿保护），
以及**返回前统一叠加当前用户 liked/faved**（此前三个列表接口只有部分叠加，
同一字段是否出现取决于走了哪条代码路径——契约不该依赖实现路径）。

接口命名与 SQL 语义曾有一处偏差，**现已修复**：`GetMyPublished` 的查询条件曾是 `creator_id = ? AND status != deleted`，会把草稿也混进“我的已发布列表”。由于接口要求登录且只读自己的数据，这不泄露草稿，但方法名与返回内容不一致。现在 `ListMyPublished` 的条件已收紧为 `creator_id = ? AND status = published`（`internal/knowpost/repository.go`），语义与命名对齐；草稿如需列表可另开明确的草稿接口。

```mermaid
flowchart TD
    A[我的已发布列表] --> B[带 author + version 的整页 key]
    B -->|L1/Redis 命中| Z[返回]
    B -->|miss| C[锁 + 回源 DB]
    C --> D[整页回填]
    D --> Z
```

### 3.3.3 Feed 失效策略

知文写入后不会去枚举删除所有分页 key，而是：

1. 删除单条 item 碎片缓存
2. 递增公共 Feed version
3. 递增当前作者 mine feed version

这样新请求自然切换到新 key，不需要暴力清全量分页缓存。

```mermaid
flowchart TD
    A[写后失效] --> B[删 item 碎片]
    A --> C[公共 feed version++]
    A --> D[作者 mine feed version++]
    B --> E[新请求自然用新 key]
    C --> E
    D --> E
```

### 3.3.4 关注流 `/feed/home`（游标分页 + 可见性档位）

关注流的帖子 **ID 序列由扩散模块给出**（推拉归并，机制详见
[14-信息流扩散](14-信息流扩散-读扩散写扩散与推拉结合.md)），本模块只做三件事：
按 ID 批量补详情、按时间线顺序重排、叠加用户态。两个模块通过一个窄接口解耦：

```go
type HomeTimelineReader interface {
    HomeTimelinePage(ctx, userID, cursor string, limit int) (ids []uint64, nextCursor string, hasMore bool, err error)
}
```

```mermaid
flowchart TD
    A["GET /feed/home?cursor=&size=20"] --> B[HomeTimelinePage<br/>fanout 推拉归并 + 游标]
    B -->|"ids 为空"| Z[返回空列表]
    B --> C["FindFeedRowsByIDs(ids, {public, followers})"]
    C --> D[按时间线顺序重排 rows<br/>SQL 排序与信息流顺序无关]
    D --> E[mapRowsToItems 公共视图]
    E --> F[withUserState 叠加 liked/faved]
    F --> G["返回 items + next_cursor + has_more"]
```

三个教学点：

1. **游标不透明**：`cursor`/`next_cursor` 原样回传（`t:{发布时间}:{postID}` 双键，
   动态列表用 offset 会跳条/重条，复合游标不重不漏——项目统一约定，见 15 篇第 6 条）。
2. **可见性档位按场景传参**：`FindFeedRowsByIDs(ids, visibilities)`——关注流按定义只含
   "我关注的作者"，`followers` 档内容对关注者**应当可见**；公共 Feed 维持仅 `public`。
   早期关注流复用 public-only 查询，followers 这一档对粉丝形同虚设。
3. **时间线顺序是权威顺序**：DB 批查的 ORDER BY 只是取数便利，返回前必须按 ids 重排；
   已删除/降可见性的帖子在此处被过滤，实际条数可能少于请求页长（正常现象）。

## 3.4 键注册表（对齐 `internal/knowpost/keys.go`）

模块占用的全部 Redis 键集中一处定义——键名是模块的公共契约，散落的 `fmt.Sprintf`
改一处漏一处只能靠全文搜索（`feed:item:` 曾散落 3 个文件）。

| 键 | 类型 | 用途 |
|---|---|---|
| `knowpost:ver:{id}` | String | 详情缓存版本号（写操作 INCR） |
| `knowpost:detail:{id}:v{L}:ver{N}` | String | 详情页 JSON / `"NULL"` 空值哨兵 |
| `feed:public:version` | String | 公共 Feed 全局版本号 |
| `feed:mine:version:{userID}` | String | 「我的已发布」版本号 |
| `feed:public:ids:{ver}:{size}:{page}` | List | 公共 Feed 某页的有序帖子 ID |
| `feed:item:{id}` | String | Feed 条目碎片 JSON |
| `lock:{cacheKey}` | String | 回源分布式锁 |

L1（共享 freecache）前缀由 bootstrap 分配：`d:` 详情、`fp:` 公共页、`fm:` 我的页；
版本号本地短缓存另用 `dv:` / `fv:` 前缀，与载荷键空间隔离。

## 4. 设计亮点

## 4.1 事务 outbox 把写库和异步事件绑定起来

这是知文模块最硬的一个设计点。

如果不做事务 outbox，你会遇到经典双写问题：

1. DB 已提交，消息没发出去
2. 消息发出去了，DB 回滚了

这个项目的做法是：

- 业务变更和 outbox 行在同一个事务里提交
- 由 Canal 读 binlog，再桥接到 Kafka

所以异步链路和主写路径最终绑定到了同一条 MySQL 事务日志上。

## 4.2 多实例缓存一致性靠“版本号 + 新 key”而不是 Pub/Sub

这个选择很务实。

相比本地缓存失效广播，版本号方案的特点是：

1. 实现简单
2. 强一致读语义更清晰
3. 不依赖额外订阅连接
4. 不存在广播丢失导致的实例长期脏缓存

代价是每次读都要多查一个小 key，但这个代价通常可以接受。

## 4.3 热点保护不是只靠锁，还靠 TTL 延长

很多项目只做到“加锁防击穿”，但没有继续处理热点内容周期性回源的问题。

这个项目额外做了：

1. HotKeyDetector 记录访问热度
2. 热点内容提高缓存 TTL
3. 只延长 TTL，不缩短

也就是说，它不是只在 miss 时防击穿，还在 hit 阶段尽量延缓下一次 miss。

## 4.4 读路径和用户态增强解耦

详情和搜索结果都遵循一个思想：

- 公共数据进缓存
- 用户态数据实时补充

这能同时保证：

1. 公共缓存命中率
2. 用户态结果正确性

## 5. 技术难点与边界问题

### 5.1 为什么详情缓存用版本失效，而不是简单双删

当前代码在事务提交后执行一次版本失效，并没有在写前后都做删除。之所以仍需要版本号，是因为这是多实例服务，不是单机。

如果只是：

1. 删 Redis
2. 删当前实例 L1

那别的实例的 L1 还会继续命中旧值。  
所以这里引入版本号，是在解决“多实例本地缓存不一致”。

### 5.2 为什么用户点赞状态不能直接缓存进详情页

因为这会把本应共享的缓存变成“和用户相关的缓存”，导致：

- key 维度爆炸
- 命中率下降
- 不同用户结果可能串数据

所以更合理的方式是公共详情缓存和用户态增强分开。

### 5.3 Feed 页缓存为什么要做 version，而不是精确删页

因为分页缓存的本质问题是：

- 一个帖子会出现在很多页里
- 你很难准确知道它影响了哪些页

如果精确删页，复杂度非常高。  
所以更好的思路是：

- 递增版本号
- 让新请求自然读新页

这是一种典型的“用空间和时间换简单性”的方案。

### 5.4 共享详情缓存与可见性校验存在先后顺序风险

`GetDetail` 只会在 DB 回源函数 `queryDetailFromDB()` 中校验“已发布且公开，或当前用户是作者”。但 L1 / L2 命中发生在这次 DB 权限校验之前，且详情缓存 key 只包含 post ID 和版本，不包含访问者身份。

因此非公开内容若先被作者回源并写入共享缓存，后续匿名或其他用户请求可能直接命中缓存而绕过权限判断。这是当前实现的**安全缺口**，不能仅仅描述为“需注意权限边界”。

推荐修复顺序如下：

1. 对非 `published + public` 的内容不要写入共享详情缓存；或把可见性、作者 ID 放进一个可先读取的独立元数据缓存，并在 L1/L2 命中前完成授权；
2. 更稳妥的做法是把私有详情改为 owner-scoped key，或直接只读 DB；
3. 增加“匿名请求不读取私有内容缓存”的回归测试，防止后续缓存优化重新引入越权。

### 5.5 公共 Feed 的用户态一律在缓存之外叠加（已修复的跨用户串号）

**当前实现**：`assembleFromCache()` 只返回不含用户态的**公共视图**；写入 L1 的也是这份公共视图；`liked/faved` 由 `withUserState()` 在每一条读路径（L1 命中、L2 组装、锁内回源）返回前统一叠加。因此三条命中路径的响应完全一致，且共享缓存中永远不含任何用户维度字段。

**历史缺陷（务必理解，这是个真实的越权类问题）**：

公共 Feed 的 L1 键是 `feed:public:{size}:{page}:v{layout}:{version}`，**不含用户 ID**——按设计它就是全体用户共享的一份数据。而早期实现中：

1. `assembleFromCache()` 在返回前就调用了 `enrichItems()`，返回的是**已叠加当前用户 `liked/faved`** 的响应；
2. `getPublicFeedL2()` 拿到这份响应后，直接 `cacheFeedPage()` 写进了共享的 L1；
3. `getPublicFeedL1()` 命中后原样返回，不做任何用户态处理。

三步串起来的后果是：**用户 A 的点赞收藏状态被写进共享缓存，随后命中该键的用户 B 会读到 A 的状态**。这不只是「不同命中层响应不一致」，而是跨用户数据串号。

> 注意回源路径（`getPublicFeedUnderLock` 的 DB 分支）当时缓存的是 enrich **之前**的 items，所以是正确的。正因为只有 L2 这一条路径写错，问题表现得非常隐蔽：只有「先由某个登录用户触发 L2 组装、再由另一用户命中 L1」这一特定时序才会暴露。

**沉淀下来的规则**：缓存键不含用户 ID，缓存内容就不得包含任何用户维度字段。回归测试见 `TestPublicFeedL1_DoesNotLeakUserStateAcrossUsers`，它同时断言三件事：L1 落盘内容不含 `liked/faved`、第二个用户读到的是自己的状态、匿名请求不带用户态。

### 5.6 当前实现的真实工程折中

这个模块整体设计是很强的，但也有一些明确的工程折中：

1. 详情缓存是提交后版本失效方案，不是主动广播，也不是双删
2. 热点识别是近似统计，不是精确全局计数
3. Feed 缓存不是无限预热，而是按需回源
4. 最终一致性问题由 outbox 投影链路兜底，不追求所有链路强同步

这些都不是缺点，而是有意识的成本控制。

## 6. 面试官高频问题

### Q1：为什么详情页要做 L1 + Redis + DB 三级链路？

**参考回答：**

因为不同层级解决的问题不同：

- L1 解决单实例热点请求的极致低延迟
- Redis 解决多实例共享缓存
- DB 作为最终真值源

如果只有 Redis，没有本地 L1，热点内容在高并发下仍然会把 Redis 顶得很重；如果只有 L1，没有共享缓存，多实例又很难一致。

### Q2：为什么你的 L1 失效不用广播，而是用版本号？

**参考回答：**

因为版本号方案更简单也更稳。  
我不需要维护 Pub/Sub 订阅连接，不需要处理消息丢失、重连和广播延迟问题。  
写路径只要把版本号递增，读路径就会自动切到新 key，旧 L1 自然变成不可达缓存。  
代价只是多查一个轻量版本号 key，这个成本远小于广播方案的复杂度。

### Q3：为什么用户点赞状态不直接缓存到详情页？

**参考回答：**

因为详情页缓存是公共缓存，而 liked/faved 是用户态字段。  
如果把它们直接缓存进去，缓存 key 就必须带 userID，会导致共享缓存退化成私有缓存，命中率和成本都会变差。  
所以我选择把公共详情和用户态增强分开。

### Q4：为什么知文写入要用事务 outbox？

**参考回答：**

因为知文修改之后还要驱动搜索索引等派生链路。  
如果只是在业务代码里“先改 DB 再发消息”，就会遇到典型双写一致性问题。  
事务 outbox 的价值就是把“主数据变更”和“异步事件存在性”绑定在一个数据库事务里，后续由 Canal 和 Kafka 负责分发。

### Q5：为什么公共 Feed 要做碎片缓存，而我的 Feed 不做？

**参考回答：**

因为这两条链路的访问模式不同。  
公共 Feed 的跨用户复用度高，适合把“页 ID 列表”和“单条 item”拆开缓存；  
我的 Feed 只对单个用户有意义，数据范围更小，直接整页缓存更简单。

## 7. 场景题

### 场景题 1：如果面试官让你设计“查看点赞列表”功能，你会怎么做？

**推荐回答：**

我不会直接复用当前 counter 的 bitmap 作为点赞列表查询模型。  
因为 bitmap 很适合回答：

- 某用户是否点赞
- 点赞总数是多少

但它不适合回答：

- 谁点了赞
- 按时间分页查看点赞用户列表

如果要做点赞列表，我会新增一套“按时间有序的点赞明细写模型”，例如：

1. MySQL 点赞明细表，适合强一致和审计
2. Redis ZSet 作为热点内容点赞列表缓存，score 用点赞时间

这样可以把“计数”和“列表”拆成两种读模型，各自优化。

### 场景题 2：如果以后要做“关注人 Feed”，你会选读扩散还是写扩散？

**推荐回答：**

我会先按用户规模分层：普通用户偏写扩散（预推送到收件箱），大 V 不能纯写扩散（一次发文会写爆系统），更适合读扩散或混合模式。  
本模块的回答框架与完整论证见 [06-关注关系与Feed扩散模块](06-关注关系与Feed扩散模块.md) 场景题 3、[14-信息流扩散](14-信息流扩散-读扩散写扩散与推拉结合.md)，这里不重复展开。

### 场景题 3：如果搜索要支持“草稿预览搜索”，你怎么改？

**推荐回答：**

我不会直接把草稿进正式搜索索引。  
更合理的是：

1. 正式索引只保留已发布内容
2. 草稿搜索只对作者本人开放
3. 可以在 DB 侧做轻量检索，或者单独建一个私有索引

否则会把公开搜索和私有预览混在一起，权限边界会非常麻烦。

## 8. 最容易讲错的地方

### 8.1 不要只讲“我做了缓存”

面试官更想听的是：

- 你为什么这么分层
- 你怎么处理多实例一致性
- 你怎么处理用户态数据
- 你怎么防击穿和穿透（Bloom + NULL 叠加、读穿锁）

### 8.2 不要把 outbox 讲成“只是发消息”

这里真正的价值是：

**让主数据更新和异步事件存在性一起提交。**

这个表述比“我用了 Kafka”更高级。

## 9. 继续深挖时你可以怎么答

这一节是给你“继续被追问 2 到 3 轮”时用的。

### 9.1 如果面试官继续问：为什么详情缓存不用 Pub/Sub 广播失效？

你可以这样答：

> Pub/Sub 广播当然可以做，但它主要解决的是“通知所有实例删本地缓存”。  
> 问题是它会引入订阅连接、重连、消息丢失窗口和运维复杂度。  
> 我这个项目里更看重的是多实例下一致性边界清晰，所以用了版本号 key。  
> 它的代价只是每次读多查一个很小的版本号值，但能换来更稳定的行为。

这个回答的重点不是“Pub/Sub 不好”，而是：

- 你知道它能做
- 但你知道为什么当前没选它

### 9.2 如果面试官继续问：为什么不用双删，而使用版本号？

你可以这样答：

> 当前实现并没有把双删作为正确性前提，而是在主库和 outbox 提交成功后递增版本号。
> 新请求按新版本构造 key，所以其他实例即使还保存旧 L1，也不会再访问到它；旧 key 等 TTL 自然淘汰。
> 这牺牲一次版本号 Redis 读取，换来无需依赖 Pub/Sub 广播送达的多实例失效边界。缓存失效本身仍是 best-effort，不能替代主库真值。

### 9.3 如果面试官继续问：为什么 Feed 不全部用整页缓存？

你可以这样答：

> 因为公共 Feed 的跨页复用度高。  
> 如果全是整页缓存，一条热门内容出现在很多页里，就会在 Redis 里重复存很多次。  
> 我把公共 Feed 拆成“页 ID 列表 + 单条 item 碎片”，是为了提高复用率；但“我的 Feed”只对单用户可见，复用度低，所以整页缓存反而更简单。

### 9.4 如果面试官继续问：如果 DB 被打爆，你第一步做什么？

你可以这样答：

> 我不会第一步就说分库分表。  
> 对这个模块，第一步通常是先看是不是热点 key 导致的回源放大。  
> 如果是，我会先看 L1 命中率、Redis 命中率、锁竞争和热点 TTL 延长是否生效。  
> 只有当这些缓存手段都吃满之后，才会继续考虑更重的架构动作。

### 9.5 如果面试官继续问：你这个模块现在最可能还会被追问什么？

你可以主动补一句：

> 这个模块最容易继续被追问的是三个点：  
> 第一，为什么缓存一致性不用广播而用版本号；  
> 第二，为什么用户态数据不直接缓存；  
> 第三，公共 Feed 和我的 Feed 为什么用不同缓存模型。  
> 这三个点我都不是为了“炫技”，而是因为它们分别解决了多实例一致性、共享缓存污染和访问模式差异问题。



---

# 附录A：工程级扩写（对照源码，面试可背）

## A1. 代码地图（读代码入口）

| 文件 | 职责 | 关键符号 |
|------|------|----------|
| `internal/knowpost/handler.go` | HTTP 路由 | `RegisterRoutes` |
| `internal/knowpost/write_service.go` | 写路径 | `CreateDraft` / `ConfirmContent` / `Publish` |
| `internal/knowpost/detail_service.go` | 详情读 | `GetDetail` / `getDetailUnderLock` |
| `internal/knowpost/feed_service.go` | Feed 读与失效 | `GetPublicFeed` / `InvalidateAfterPostMutation` |
| `internal/knowpost/cache.go` | 版本失效 Lua | `invalidateCache` |
| `internal/cache/bloom.go` | 第三方 RedisBloom CF 客户端薄封装 | `RedisBloom` / `WarmDetailBloom` / `Delete` / `Info` |
| `internal/bootstrap/init_knowpost.go` | 装配与异步预热 | `initKnowPost` |

## A2. 详情完整读路径（中文流程图）

```mermaid
flowchart TD
    A[客户端请求知文详情] --> V[版本号: 进程内短缓存优先]
    V --> F{一级缓存命中?}
    F -->|是| G[记录热点并补齐用户态]
    F -->|否| H{二级缓存命中?}
    H -->|空值哨兵| E[直接返回不存在]
    H -->|正常内容| I[解码成功才回写一级 并刷新计数]
    H -->|未命中| B{布隆判定}
    B -->|一定不存在| E
    B -->|可能存在或故障放行| J[读穿锁回源]
    J --> K[再次检查二级]
    K -->|已回填| I
    K -->|仍未命中| L[查数据库]
    L -->|不存在或已删| M[写空值哨兵] --> E
    L -->|无权限| X[403 不写任何缓存]
    L -->|存在| N[填计数 写回二级一级]
    N --> O[CF.ADD 渐进补齐过滤器]
    O --> P[补齐点赞收藏状态]
    G --> Q[返回响应]
    I --> Q
    P --> Q
```

### 讲解要点

1. **CF.EXISTS 在两级缓存之后**：缓存命中即证明存在，先问布隆是白付往返；扫号请求本就缓存全 miss，到达布隆的成本不变（历史版本曾放最前，见 3.2.0 的推演）。
2. **NULL 在 L2**：吸收误判、删除残留、模块缺失、预热未完成窗口；403 与"不存在"严格区分，前者不写任何缓存。
3. **读穿锁**：防击穿，不是防穿透；持锁看门狗续期，锁内先 double check。
4. **用户态后置**：liked/faved 永不进共享缓存——由 Tiered 的结构保证（3.2.5）。
5. **冷启动 / Redis 故障 fail-open**：宁可多打一次缓存，也不误拦真实内容。

## A3. 写路径 + 失效 + 事件（中文流程图）

```mermaid
flowchart TD
    A[发布或更新知文] --> B[同一事务]
    B --> C[更新业务表]
    C --> D[插入发件箱事件]
    D --> E[事务提交]
    E --> F[失效详情缓存版本自增]
    F --> G[删除条目碎片并抬高信息流版本]
    G --> H[若创建草稿则 CF.ADD]
    H --> I[Canal 投递后投影搜索等下游]
```

### 讲解要点

- 真值在 MySQL；缓存是 best-effort。
- outbox 与业务同事务，避免「库成功消息丢」。
- 失效靠 **版本号 INCR**，不是扫全部分页 key。
- 创建草稿就要 `CF.ADD`，否则作者马上读详情可能被拦（过滤器已预热时）。
- 软删成功后 `CF.DEL`，避免已删 ID 继续放行。

## A4. 公共 Feed 碎片组装（中文流程图）

```mermaid
flowchart TD
    A[请求公共信息流] --> B[限制分页大小]
    B --> C[读取公共版本号]
    C --> D[构造含版本与小时槽的ID列表键]
    D --> E{一级整页命中?}
    E -->|是| F[返回]
    E -->|否| G[二级碎片组装]
    G --> H[读ID列表]
    H --> I[批量读条目碎片]
    I -->|任一缺失| J[加锁回源数据库]
    I -->|全命中| K[补齐用户态后返回]
    J --> L[写ID列表与条目碎片]
    L --> M[回写一级整页]
    M --> K
```

### 为什么碎片 + 版本

- 整页 JSON：一条内容更新要清很多页，易漏。
- 碎片：只删 `feed:item:{id}` + 版本自增，旧页键自然失联。
- 任一 item miss 就整页 miss：正确性优先于命中率。

## A5. 我的 Feed：写扩散优先与降级

```mermaid
flowchart TD
    A[请求我的信息流] --> B[读用户时间线有序集合]
    B --> C{有数据?}
    C -->|有| D[按ID批量查帖并补齐状态]
    C -->|无或失败| E[降级读自己已发列表]
    E --> F[整页缓存或数据库]
    D --> G[返回分页]
    F --> G
```

**当前工程状态（源码接线）**：

| 项 | 状态 |
|----|------|
| `FanoutService` / `FanoutConsumer` | 有实现；Kafka brokers 非空时 consumer 会启动 |
| 扩散事件 | 发布事件经 `canal-outbox` 触发 `fanout.Consumer`（独立 `fanout` topic 已移除） |
| Canal | 只写 `canal-outbox`，**不写** `fanout` |
| 关注流 | 由 `GET /feed/home` 提供，走推拉结合；`/feed/mine` 只返回「我的已发布」 |

因此线上时间线通常为空，「我的 Feed」大量走 `GetMyPublished` 整页缓存/DB。面试必须区分「写扩散算法」与「生产闭环」。跨模块总图见 [`docs/跨模块流程图.md`](../跨模块流程图.md) §6。

## A6. 配置表（详情缓存 + Bloom）

| 配置 | 默认 | 含义 |
|------|------|------|
| `detail_cache.l1_ttl_seconds` | 60 | 一级缓存秒数 |
| `detail_cache.null_ttl_base/jitter` | 30/31 | 空值 TTL |
| `detail_cache.l2_ttl_base/jitter` | 60/31 | 二级基础 TTL |
| `detail_cache.ttl_low/medium/high` | 30/60/300 | 热点分级 |
| `detail_cache.bloom_enabled` | true | 是否开启布隆 |
| `detail_cache.bloom_expected_items` | 1000000 | 预估元素量 |
| `detail_cache.bloom_false_positive_rate` | 0.01 | 目标误判率 |
| `detail_cache.bloom_key` | cf:knowpost:ids | RedisBloom CF 键 |

## A7. 风险清单（主动讲）

1. L1 删 key 可能不带完整版本段（靠版本 miss 缓解）。
2. RedisBloom `CF.DEL` 支持删除；软删写路径调用，NULL 仍作兜底；无模块时 fail-open。
3. 私有内容若先被作者写入共享详情缓存，L1/L2 命中会绕过回源授权；这是待修复的越权缺口。
4. ~~`GetMyPublished` SQL 实际使用 `status != deleted`，会包含草稿~~（**已修复**：现为 `ListMyPublished`，条件 `creator_id = ? AND status = published`，见 §3.3.2）。
5. 「我的已发布」走整页缓存 + 读库；关注流由扩散模块提供，见 `docs/modules/14`。

## A8. 60 秒口述稿

> 知文写路径事务内绑 outbox，保证搜索等异步不丢。读路径是 Bloom 前置加空值缓存叠加，再加 L1/L2 和读穿锁回源；更新用版本号让旧缓存自然失联。公共 Feed 用 ID 列表加条目碎片；关注流走推拉结合（普通作者推、大 V 拉、读时归并），「我的已发布」是另一个接口、整页缓存。用户点赞状态绝不进共享缓存。


---

# 附录B：面试细节扩写

## B1. 知文模块到底负责什么

知文模块不是单纯的“文章 CRUD”，它同时承担四类职责：

1. **内容生命周期**：草稿、确认正文、编辑元数据、发布、置顶、可见性、软删除。
2. **内容读取**：详情页、公共 Feed、我的发布列表。
3. **缓存治理**：RedisBloom CF、NULL、L1/L2、版本化 key、读穿锁、热点 TTL。
4. **下游投影触发**：通过 outbox 触发搜索索引、Feed 扩散等派生数据更新。

面试时先说这四类职责，会比直接讲接口更完整。

## B2. API 与服务方法对照

| API | Handler 方法 | Service 方法 | 核心动作 |
|-----|--------------|---------------|----------|
| `POST /knowposts/draft` | `CreateDraft` | `CreateDraft` | 生成雪花 ID，写草稿，处理幂等键，CF.ADD |
| `PUT /knowposts/:id/content` | `ConfirmContent` | `ConfirmContent` | 保存 OSS 对象元数据，失效详情和 Feed |
| `PUT /knowposts/:id/metadata` | `UpdateMetadata` | `UpdateMetadata` | 更新标题、标签、描述，事务内写 outbox |
| `POST /knowposts/:id/publish` | `Publish` | `Publish` | 草稿转发布，事务内写 outbox |
| `PUT /knowposts/:id/top` | `UpdateTop` | `UpdateTop` | 更新置顶状态，事务内写 outbox |
| `PUT /knowposts/:id/visibility` | `UpdateVisibility` | `UpdateVisibility` | 更新可见性，事务内写 outbox |
| `DELETE /knowposts/:id` | `Delete` | `Delete` | 软删除，事务内写 outbox，CF.DEL |
| `GET /knowposts/:id` | `GetDetail` | `GetDetail` | CF.EXISTS + 多级缓存 + DB 回源 + 用户态增强 |
| `GET /knowposts/feed/public` | `GetPublicFeed` | `GetPublicFeed` | 公共 Feed 碎片缓存 |
| `GET /knowposts/feed/mine` | `GetMyPublished` | `GetMyPublished` | 我自己发布的内容 |
| `GET /knowposts/feed/home` | `GetHomeFeed` | `GetHomeFeed` | 关注流，推拉结合（见 `docs/modules/14`） |

## B3. 内容状态流转图

```mermaid
stateDiagram-v2
    [*] --> draft: 创建草稿
    draft --> draft: 确认正文 / 修改元数据
    draft --> published: 发布
    published --> published: 置顶 / 改可见性 / 改元数据
    published --> deleted: 软删除
    draft --> deleted: 删除草稿
    deleted --> [*]
```

关键点：

1. `draft` 不应该进入公共 Feed 和搜索结果。
2. `published + public` 才能被匿名详情和公共 Feed 读取。
3. `deleted` 是软删除，缓存要写 NULL 或版本失效，搜索侧标记 deleted。

## B4. 写路径时序图

```mermaid
sequenceDiagram
    participant U as 用户
    participant H as KnowPostHandler
    participant S as KnowPostService
    participant DB as MySQL
    participant R as Redis
    participant O as Outbox
    participant C as Canal/Kafka

    U->>H: 发布知文
    H->>S: Publish(ctx, creatorID, postID)
    S->>DB: 开启事务
    S->>DB: 更新 know_posts 状态
    S->>O: 插入 outbox 事件
    S->>DB: 提交事务
    S->>R: 详情版本号自增
    S->>R: Feed 版本号自增 / 删除 item 碎片
    O-->>C: binlog 被 Canal 捕获
    C-->>C: 投递搜索和其他下游
```

这张图可以回答“为什么你不是直接发 Kafka”的问题：写库和 outbox 在同一个事务里，避免消息和主数据不一致。

## B5. 缓存失效矩阵

| 操作 | 详情缓存 | 公共 Feed | 我的 Feed | Bloom | Outbox |
|------|----------|-----------|-----------|-------|--------|
| 创建草稿 | 无旧缓存 | 不影响 | 可能影响作者草稿读取，但不进公共流 | Add ID | 通常不需要搜索投影 |
| 确认正文 | 版本失效 / 删除旧 key | item 可能失效 | 作者列表失效 | 不变 | 可不投影或按业务投影 |
| 修改元数据 | 版本失效 | item 失效 + feed version 变化 | 作者列表失效 | 不变 | metadata updated |
| 发布 | 版本失效 | feed version 变化 | 作者列表失效 | 保持存在 | published |
| 改可见性 | 版本失效 | feed version 变化 | 作者列表失效 | 不变 | visibility updated |
| 置顶 | 版本失效 | feed version 变化 | 作者列表失效 | 不变 | top updated |
| 删除 | 版本失效 / NULL | feed version 变化 | 作者列表失效 | `CF.DEL` | deleted |

面试重点：缓存失效不是“删一个 key”这么简单，因为详情、公共 Feed、我的 Feed、搜索索引是不同读模型。

## B6. 详情缓存 key 为什么带版本

```mermaid
flowchart TD
    A[写操作发生] --> B[Redis INCR knowpost:ver:id]
    B --> C[新请求构造新版本 key]
    C --> D[旧 L1 key 仍在但不会被访问]
    C --> E[旧 Redis key 自然过期]
    E --> F[无需跨实例广播]
```

这个方案牺牲了一点 Redis 版本号查询开销，换来多实例缓存失效的确定性。面试时可以明确说：它不是最省一次网络请求的方案，但比 Pub/Sub 广播更容易保证边界。

## B7. 公共 Feed 为什么拆成 ID 列表和 item 碎片

如果用整页缓存：

```mermaid
flowchart TD
    A[帖子更新] --> B[它可能出现在很多页]
    B --> C[需要删除很多整页 key]
    C --> D[容易漏删或大范围失效]
```

如果用碎片缓存：

```mermaid
flowchart TD
    A[帖子更新] --> B[删除 feed:item:postID]
    B --> C[递增 feed version]
    C --> D[旧页自然失效]
    D --> E[新页按 ID 列表重新组装 item]
```

这套设计的本质是把“列表排序”和“条目内容”拆开。列表排序由 ID 列表控制，条目内容由 item 碎片控制，更新一条内容不需要知道它出现在哪些页。

## B8. 这个模块最值得主动承认的边界

1. **CF 可删除**：软删后 `CF.DEL`；模块缺失/删除失败时仍依赖 NULL / DB 状态兜底。
2. **版本号会增加一次 Redis 读**：读详情前要拿版本，但换来多实例一致性。
3. **Feed 精确失效难**：版本号是粗粒度失效，牺牲部分命中率换正确性。
4. **用户态不能进共享缓存**：liked/faved 必须后置查询，否则不同用户会互相污染。
5. **写扩散要区分设计和接线状态**：算法存在不代表生产链路完全闭环，面试要诚实。

## B9. 2 分钟展开回答

> 知文模块我会按写路径和读路径分开讲。写路径里，草稿创建支持幂等键，正文上传走 OSS 直传，业务侧只保存 object key、etag、sha256 和 size；发布、删除、置顶、可见性这些会影响下游读模型的操作，都在事务内写 outbox；软删后 CF.DEL。读路径里，先查 freecache 和 Redis 两级缓存，miss 后再过 CF.EXISTS 拦截一定不存在的 ID（直接 404 不打 DB），随后用 Redis 分布式锁回源 MySQL，避免击穿；不存在数据写 NULL，避免穿透。公共 Feed 用 ID 列表和 item 碎片组合，避免整页缓存大范围失效。整个模块的核心不是 CRUD，而是内容真值、缓存、搜索投影和用户态数据之间的边界。

---

## 📌 避坑指南与自测思考题

### ⚠️ 生产避坑指南（新手最易踩的坑）

1. **切忌将“用户态数据（like/fav 状态）”直接揉进共享详情缓存**：
   - 错误做法：在 `knowpost:detail:{id}` 缓存 JSON 中直接带上 `is_liked: true`。
   - 后果：用户 A 访问后生成缓存，用户 B 访问时直接命中用户 A 的点赞状态，造成严重数据串扰与安全事故！
   - 正确做法：共享缓存只保存公共内容，用户态数据在 Handler 渲染前通过 `counter` 模块实时补充。

2. **看门狗锁续约协程必须保证能自动退出**：
   - 错误做法：启动 `go watchdog()` 续约后，主协程发生 `panic` 或未执行 `defer unlock()` 导致看门狗死循环续约。
   - 后果：Redis 锁被永久占用，其它实例永远无法抢锁回源。
   - 正确做法：必须传入带有 `cancelContext` 的通道或句柄，在回源结束时 `defer cancel()` 强制释放看门狗。

### 🧐 巩固自测思考题

- **思考题 1**：如果线上的 RedisBloom 模块（`redis-stack-server`）突然宕机或者客户端报 `unknown command CF.EXISTS`，系统会瘫痪吗？
  - *提示*：不会，适配层实现了 `fail-open` 机制，错误时视作“可能存在”，自动退回 L1 -> L2 (NULL) -> L3 DB 防线。
- **思考题 2**：公共 Feed 中如果某帖子被作者删除，为什么要递增 `feed version` 而不是直接清空全站的分页缓存 key？
  - *提示*：帖子可能分布在成百上千个分页 key 中，精确清理复杂度是 $O(N)$ 且容易死锁；递增版本号让新请求自然切换新 key，旧页在 TTL 后自动被 Redis 淘汰。

---

# 附录F：函数级源码走读（与源码同步维护）

> 按文件组织；每个函数给出签名、职责、逐步逻辑与边界。琐碎工具函数以表格收尾。
> 行号会漂移，函数名不会——检索函数名即可定位。

## F1. `detail_service.go` — 详情读取（KnowPostDetailService）

#### `NewKnowPostDetailService(repo, redisClient, l1Cache, hotKey, bloom, counter, logger, cfg) *KnowPostDetailService`
- **职责**：装配详情读取服务。`counter`（窄接口 detailEngagement，仅 2 方法）、`hotKey`、`bloom` 均可为 nil → 对应能力降级（不查计数 / 不记热点 / 不做存在性预判）。
- **边界**：`logger` 为 nil 时兜底 `zap.L()`，保证任何路径的 `logger.Warn` 不 panic。

#### `detailCacheTTLValues() detailCacheParams`
- **职责**：把配置节拍平成具名参数快照（l1TTL / nullBase / nullJitter / l2Base / l2Jitter / ttlMedium）。
- **逐步**：`detailCacheConfig(s.cfg)` → cfg 为 nil 时走「零值节 + 节级 ApplyDefaults」同一条默认值路径 → 映射到结构体。
- **历史**：曾返回 8 个匿名 int，调用方写 `_, _, _, _, _, _, ttlMedium, _ :=`——同类型位置取值，调序即静默取错。

#### `versions() *cache.Versions`
- **职责**：构造详情版本号读取器（无状态，按调用构造零负担）。Local 挂共享 freecache（前缀 `dv:`），Default=detailLayoutVer，TTL 来自 `version_cache_ttl_seconds`（0→2s，负→关闭）。

#### `GetDetail(ctx, id, currentUserID) (*KnowPostDetailResponse, error)`
- **职责**：详情读取唯一入口。编排＝配置一次 `cache.Tiered` + 提供 Loader。
- **逐步**：
  1. `versions().Get(detailVersionKey(id))` 取版本号（进程内短缓存优先）→ `detailPageKey(id, ver)` 拼键；
  2. 组装 `Tiered`：Decode=parseJSON、`L2TTL` 闭包内叠加热点延长（`hotKey.TTLForPublic`）、NullSentinel="NULL"、`PreLoad`=Bloom 预判、LockKey=`lock:{pageKey}`；
  3. `tiered.Get(pageKey, loader)`；Loader：repo 为 nil → found=false（写哨兵，零依赖单测语义）；`queryDetailFromDB` 返回 ErrNotFound → found=false；**ErrForbidden → 存入闭包变量 `forbiddenErr` 并作为 err 返回（不写任何缓存）**；成功 → `bloom.AddUint64`（渐进补齐过滤器）→ `fillCounts` → found=true；
  4. 错误翻译：`ErrNullCached` → `errcode.ErrNotFound`；`forbiddenErr` 非 nil → 原样 403；
  5. `recordHotKeyAndExtendTTL`（本地计数 + 冷键零往返）；
  6. `enrichDetail(…, refreshCounts = hit==HitL2)`——只有 L2 命中才刷计数（载荷计数可能陈旧；L1 窗口极短、Load 刚查过）。
- **边界**：403 与 404 的缓存语义严格区分——404 写哨兵吸收重复探测，403 什么都不写（内容存在，只是无权）。

#### `queryDetailFromDB(ctx, id, currentUserID) (*KnowPostDetailResponse, error)`
- **职责**：回源 + 状态/权限判定 + 行→DTO 映射。
- **逐步**：`repo.FindDetailByID`（JOIN users 取作者）→ err/nil/已删除 → ErrNotFound；`isPublic = published && visible==public`，`isOwner = currentUserID==CreatorID`；两者皆否 → ErrForbidden；映射（`jsonutil.ParseStringArray` 解 tags/imgs，uint64 → string 防前端精度丢失）。

#### `fillCounts(ctx, resp)`
- **职责**：回源结果上填 like/fav 计数（这部分**进**共享缓存——计数是公共数据）。counter 为 nil 或查询失败：记 Warn 保零值，不阻塞。

#### `enrichDetail(ctx, base, currentUserID, refreshCounts) *KnowPostDetailResponse`
- **职责**：叠加**不进缓存**的两类数据：实时计数（refreshCounts=true 时重查）与当前用户 liked/faved（`IsLikedAndFaved` 一次往返拿两态）。
- **边界**：直接改 `base` 并返回同一指针（Tiered 已在返回前定格缓存，改它污染不了缓存）；counter nil / 查询失败均静默降级。

#### `recordHotKeyAndExtendTTL(ctx, id, pageKey)`
- **逐步**：`hotKey.Record(hotKeyID(id))` 纯本地计数（零 Redis IO）→ `TTLForPublic` 取目标 TTL → **target<=base 直接 return**（冷键不付 Lua 往返，绝大多数键是冷的）→ `extendTTLDualScript` 原子只增不减地延长 pageKey 与 `feed:item:{id}` 两键。

#### `WarmDetailBloom(ctx) error`
- **职责**：启动期预热过滤器。`repo.ListIDsForBloom(lastID, 1000)` 游标批扫未删除 ID → 逐个 `CF.ADD`；失败不阻塞启动（fail-open，未预热期间由 NULL 哨兵兜底）。bootstrap 以独立 goroutine + 2 分钟超时调用。

## F2. `write_service.go` — 写路径（KnowPostService）

#### `CreateDraft(ctx, creatorID, idempotencyKey) (uint64, error)`
- **职责**：幂等创建草稿。
- **逐步**：
  1. key 为空 → 直接建（无幂等诉求）；
  2. `claimDraftIdempotency`：`SET idem:{key} "pending" NX EX`——抢到=首次；没抢到读值：数字=已完成返回旧 ID；"pending"=并发中 → 409；
  3. 建草稿（雪花 ID，事务内含 outbox）；
  4. 成功把幂等键改写为草稿 ID（长 TTL）；失败删除 pending 标记让后续重试。
- **边界**：pending 标记短 TTL——持有者崩溃后自动解锁，不会永久卡死该幂等键。

#### `claimDraftIdempotency(ctx, idemKey, pendingMarker) (existingID uint64, alreadyDone bool, err error)`
- **返回三态**：`(0,false,nil)`=首次抢占成功；`(id,true,nil)`=历史已完成；err=并发进行中（409）或 Redis 故障。

#### `ConfirmContent / UpdateMetadata / Publish / UpdateTop / UpdateVisibility / Delete`
- **共同骨架**：`runKnowPostTx*(eventType, mutate)` → 事务内执行 repo 变更并校验 `affected>0`（0 → 404「不存在或无权」，owner 校验下沉到 SQL 的 `creator_id=?` 条件）→ 事务外 `invalidateCache`（详情版本 +1）+ `invalidateFeedCaches`（Feed 版本 +1 + item 碎片删）→ 审计。
- **各自特有**：
  - `Publish`：载荷追加 `creator_id`/`published_at`（扩散消费者免回查 DB——事件要自描述）；
  - `UpdateVisibility`：载荷追加 `visible` + `creator_id`（可见性收紧时扩散侧清发件箱）；
  - `Delete`：软删 + `bloom.DeleteUint64`（CF 支持删除正是选 Cuckoo 而非经典 Bloom 的原因）+ 载荷带 `creator_id`。

#### `runKnowPostTx(ctx, id, eventType, mutate, extraEvents...) error` / `runKnowPostTxWithPayload(..., extra map[string]any, ...)`
- **职责**：知文域事务模板。基础载荷 `{entity:"knowpost", id, op, type}`；WithPayload 变体合并 extra 字段。
- **逐步**：构造 OutboxEvent（雪花 ID）→ `outbox.RunInTx(db, mutate(repo.WithDB(tx)), events)`——业务行与 outbox 行同事务落库。
- **`knowPostOutboxOp`**：Deleted → "delete"，其余 → "upsert"（搜索投影按 op 分流软删/重建）。

## F3. `feed_service.go` — 列表读取（KnowPostFeedService）核心函数

#### `GetPublicFeed(ctx, page, size, currentUserID) (*FeedPageResponse, error)`
- **逐步**：clamp 参数（page 同时有**上界** `maxPublicFeedPage=1000`——公共 Feed 回源是 `LIMIT size OFFSET page*size`，无上界的 page 等于让任意请求驱动 MySQL 扫描任意深的 OFFSET；截断到千页对产品无损，对 DB 是硬保护）→ `currentPublicFeedVersion`（Versions，含本地短缓存）→ 拼 `localPageKey`（L1 整页）与 `idsKey`（L2 碎片）→ 依次 `getPublicFeedL1` / `getPublicFeedL2` / `getPublicFeedUnderLock`。
- **键设计**：ids 键只含 `{ver}:{size}:{page}` 三维——曾多编一个 hourSlot，但全局版本号失效粒度已是"全部"，分槽只降低命中率（两机制不构成组合）。

#### `getPublicFeedL1(ctx, localPageKey, currentUserID) *FeedPageResponse`
- **逐步**：L1 Get → parse 失败按 miss → `recordItemHotKeys`（整页批量热点）→ `withUserState` 叠用户态后返回。缓存里是**公共视图**，用户态每次读后现算。

#### `getPublicFeedL2(...)` 
- **逐步**：`assembleFromCache` 组装公共视图 → 成功则 `cacheFeedPage` 回填 L1（回填的是 **shared**，enrich 前！）→ 记热点 → `withUserState`。**回填先于 enrich 是防串号的关键顺序**——历史事故正是某处顺序相反。

#### `withUserState(ctx, shared, currentUserID) *FeedPageResponse`
- **职责**：产出「共享视图 + liked/faved」的响应副本；空 items 归一为 `[]`（JSON 输出 `[]` 而非 null）。所有公共 Feed 出口统一走这里。

#### `getPublicFeedUnderLock(ctx, idsKey, hasMoreKey, localPageKey, page, size, currentUserID)`
- **逐步**：`cacheReadThrough`（分布式锁+看门狗）：checkCache=锁内重试 `assembleFromCache`（拿到锁的可能是等待者，前者大概率已回填）；miss handler=`repo.ListFeedPublic(size+1, offset)`（多查 1 条判 hasMore，免 COUNT）→ `mapRowsToItems`（公共视图）→ `writeFragmentCaches` + `cacheFeedPage` **先落缓存** → `withUserState` 返回。

#### `assembleFromCache(ctx, idsKey, hasMoreKey, page, size) *FeedPageResponse`
- **职责**：从碎片缓存组装整页公共视图。
- **逐步**：LRange 取 ID 列表（空→nil）→ 拼 `feed:item:*` 键 MGet → **任一碎片缺失/解码失败 → 整页判 miss**（宁可回源，不返回缺条目的页）→ hasMore 软缓存（缺失时降级"满页即可能有更多"）。
- **返回**：nil=未命中；非 nil=纯公共视图（用户态由调用方叠）。

#### `writeFragmentCaches / writeFeedIDListCache / writeFeedItemCaches`
- **分工**：前者是编排壳；IDList：RPush 全部 ID + Expire（base+jitter）+ hasMore 软缓存（短 TTL）；Item：pipeline 批量 Set 每条 `feed:item:{id}`（各自独立 jitter TTL，避免同刻雪崩）。

#### `GetMyPublished(ctx, userID, page, size)`
- **职责**：「我的已发布」，整页缓存跑在 `cache.Tiered` 上（键 `feed:mine:{uid}:{size}:{page}:{ver}`）。
- **两个刻意的行为差异**（对旧实现）：回源加了锁+double check（旧路径无击穿保护）；返回统一 `withUserState`（旧实现三个列表只有部分叠用户态——契约不该取决于走了哪条代码路径）。
- **诚实注记**：底层 `ListMyPublished` 条件已收紧为 `status = published`，不再含草稿；方法名与语义一致（见 3.3.2）。

#### `GetHomeFeed(ctx, userID, cursor, size) (*HomeFeedResponse, error)`
- **逐步**：`homeTimeline.HomeTimelinePage`（fanout 推拉归并，游标不透明穿透）→ 空 → 空响应；→ `FindFeedRowsByIDs(ids, {public, followers})`（关注流放行 followers 档）→ `reorderRowsByIDs`（时间线顺序是权威，SQL 排序无关）→ `mapRowsToItems` → `withUserState` → 组装 `{Items, NextCursor, HasMore}`。
- **边界**：`homeTimeline` 未注入（扩散未装配）→ 空列表不报错；已删/降可见帖被 DB 过滤，条数可短于页长。

#### `InvalidateAfterPostMutation(ctx, postID, creatorID)`
- **逐步**：单段 Lua（`invalidateFeedScript`）原子执行：DEL `feed:item:{post}` + INCR 公共版本 + INCR 作者 mine 版本 → 本地 `feedVersions().Drop` 两个版本键（自写自读立即切新键）。

#### `mapRowsToItems(ctx, rows, userID, includeIsTop) []FeedItemResponse`
- **逐步**：批量 `GetCountsBatch` 一次拿全页 like/fav 计数（失败整体降级零值）→ 逐行映射（首图为封面、tags/imgs 解 JSON、includeIsTop 仅"我的"场景带置顶位）。产物是**公共视图**。

#### `enrichItems(ctx, items, userID) []FeedItemResponse`
- **逐步**：userID 或 counter 为 nil → 原样返回；`BatchIsLiked`+`BatchIsFaved` 两次批量（失败各自记 Warn、字段留 nil）→ 拷贝出**新切片**逐条指针赋值。返回新切片，调用方必须用返回值。

#### `recordItemHotKeys(ctx, items)`
- **职责**：整页批量热点记录 + 热点碎片 TTL 延长。
- **逐步**：逐条 `hotKey.Record`（纯本地）→ `TTLForPublicBatch` 一次 MGET 定级全页 → 过滤出 target>base 的热点 → 一次 `batchExtendFeedItemTTLScript`（EVAL）延长。整页全冷 → **零 Redis 往返**。旧实现逐条 EXISTS+EVAL，一页 50 条上百次串行往返压在 L1 命中路径上。

#### `currentPublicFeedVersion / currentMineFeedVersion / feedVersion / feedVersions`
- **职责**：Feed 版本号读取，统一走 `cache.Versions`（前缀 `fv:`、Default=1、固定 2s 本地 TTL——feed 服务只持有 FeedCache 节，拿不到 detail 的 TTL 配置项，诚实固定而非传假参数）。

## F4. `cache.go` + `keys.go` — 写后失效与键构造

#### `invalidateCache(ctx, id)`（写侧）
- **逐步**：`invalidateCacheScript` Lua：INCR `knowpost:ver:{id}`（<1 时校正为 1）+ DEL 新版本页键（防御残留）→ `versions.Drop(verKey)` 作废本实例短缓存——否则本实例在 2s 窗口内仍用旧版本拼键，"自己写完自己读不到"。

#### `invalidateFeedCaches(ctx, id, creatorID)`（写侧）
- **职责**：经 `FeedCacheInvalidator` 接口委派给 FeedService 的 `InvalidateAfterPostMutation`；feedCache 为 nil 仅零值单测出现（bootstrap 中是构造参数）。

#### `keys.go` 速查（全部为纯函数，无 IO）

| 函数 | 产出 |
|---|---|
| `detailVersionKey(id)` | `knowpost:ver:{id}` |
| `detailPageKey(id, ver)` | `knowpost:detail:{id}:v{L}:ver{N}` |
| `mineFeedVersionKey(uid)` | `feed:mine:version:{uid}` |
| `feedItemKey(id)` / `feedItemKeyU` | `feed:item:{id}`（string / uint64 入参两形态） |
| `publicFeedIDsKey(ver,size,page)` | `feed:public:ids:{ver}:{size}:{page}` |
| `publicFeedPageLocalKey(size,page,ver)` | `feed:public:{size}:{page}:v{L}:{ver}`（L1 整页） |
| `mineFeedPageKey(uid,size,page,ver)` | `feed:mine:{uid}:{size}:{page}:{ver}` |
| `lockKeyFor(k)` / `hotKeyID(id)` | `lock:{k}` / `knowpost:{id}` |
| `versionLocalTTL(cfg)` | 0→默认 2s；负→0（关闭） |
| `newDetailVersions / newFeedVersions` | 组装 cache.Versions（dv:/fv: 前缀隔离） |
| `detailCacheConfig / feedCacheConfig` | cfg 为 nil → 零值节+节级 ApplyDefaults（默认值单源） |

#### 琐碎工具

| 函数 | 说明 |
|---|---|
| `jitterN(n)` | `[0,n)` 随机；n<=0 返回 0（防 rand.Intn(0) panic） |
| `clamp(v,lo,hi)` | `min(max(v,lo),hi)`（复用 Go1.21 内建；曾有自定义 max 遮蔽内建，已删） |
| `boolToStr(b)` | hasMore 软缓存的 "1"/"0" 编码 |
| `parseFeedPage / parseJSON[T]` | 统一 JSON 解码入口，失败即缓存 miss |
| `reorderRowsByIDs(rows, ids)` | map 索引后按 ids 序重排，丢弃不在 ids 中的行 |
| `logWarn(msg, err)` | logger 为 nil 时静默（零值 service 安全） |
