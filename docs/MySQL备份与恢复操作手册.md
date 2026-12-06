# MySQL 备份与恢复操作手册

备份链路、检查点语义、切主边界及故障验收见 [MySQL 分钟级备份与恢复设计](MySQL分钟级备份与恢复设计.md)。

备份命令入口在 `cmd/mysql-backup`，全量、归档、对象校验与恢复逻辑在 `internal/mysqlbackup`。Compose 在 `backup` 模式下启动两个全量调度实例和两个归档实例。现有 Go 应用和 Canal 继续连接 MySQL 主库。

## 启动与检查

在 `.env.local` 配置 `BACKUP_S3_ENDPOINT`、`BACKUP_S3_BUCKET`、`BACKUP_S3_ACCESS_KEY` 和 `BACKUP_S3_SECRET_KEY`。预先创建私有桶，选择与 MySQL 不同故障域的存储，并授予备份账号读写对应前缀的权限。启用版本保留，归档对象至少保留到最早一份可用全量所需的日志起点。默认桶区域为 `us-east-1`。

从旧版升级时，将 `BACKUP_PREFIX` 设为新前缀，默认是 `zhiguang/mysql-instance-v1`。Compose 会为两个从库使用新的数据卷，保留旧卷和旧备份前缀。建议在维护窗口逐个重建从库，首次初始化需要在主库持有全局读锁完成一致性快照，会暂时阻塞写入。待新副本追平后运行全量与归档检查，再做一次隔离恢复确认新链路。旧清单可继续用旧前缀恢复 `zhiguang`。

```bash
./scripts/compose-up-local.sh backup up -d --build
./scripts/compose-up-local.sh backup exec mysql-binlog-archive mysql-backup status
./scripts/compose-up-local.sh backup run --rm --no-deps mysql-backup full
```

全量任务从上海时间每日 03:00 开始补跑，优先选择 `mysql-replica-2`。任务暂停无过滤从库的 SQL 线程，读取已执行的主库坐标，再导出整个 MySQL 实例的逻辑快照。一个复制工作线程保证该坐标对应连续的已执行区间。进程崩溃后，调度实例读取持久化标记并恢复回放。全量对象经回读和 SHA-256 校验后才发布清单。

归档任务默认每 20 秒滚动一次，拉取已关闭的主库 binlog。MySQL 会话锁协调两个实例，S3 条件写保护检查点，接手实例从已确认文件继续。主库不可达、UUID 变化或出现文件缺口时，检查点停止推进。健康检查以最后一个已确认的采样时间衡量 60 秒目标。实际 RPO 取决于日志量、上传速度和对象存储可用性。

`backup` 模式采用 GTID 关闭时的文件坐标，切主由人工执行。可选的 `failover` 模式打开 GTID，备份按新主 UUID 自动开启独立前缀和全量基线。两种模式都按各自主库的 binlog 文件位点恢复。 [MySQL 自动切换操作手册](MySQL自动切换操作手册.md)

## 按位点恢复

选择目标事务前最近一份有效清单。用 `mysqlbinlog --base64-output=DECODE-ROWS -vv` 检查归档日志，把目标事务的起始事件偏移量作为停止位置。恢复命令从快照的起点回放到停止位置之前，先检查日志连续性、对象校验和及事务边界，再把数据导入空的隔离实例。

```bash
export BACKUP_RESTORE_TARGET=restore-mysql:3306
export BACKUP_RESTORE_PASSWORD
./scripts/compose-up-local.sh backup run --rm --no-deps \
  -e BACKUP_RESTORE_TARGET -e BACKUP_RESTORE_PASSWORD mysql-backup \
  restore daily/2026-12-05.json mysql-bin.000067 19430
```

使用同版本、可写的空 MySQL 实例，保持目标实例与业务流量隔离。恢复会覆盖账号和授权，并关闭事件调度。完成后使用源库在恢复点的账号核对各库、授权和事件，再决定何时开启事件调度。导入中途失败时从新的空实例重跑。业务接管前，还需核对 Canal 位点、Kafka 已受理命令、Redis 缓存、Elasticsearch 索引和 MinIO 媒体引用。

## 恢复后的业务接管

### 点赞命令接管

停掉旧应用写入和消费，在指向恢复库的配置上逐分区运行 `go run ./cmd/replay-engagement -config recovery.yaml -partition 0 -stop-offset 150`。默认仅预览，输出 MySQL 下一位点、Kafka 保留区间和消费组提交位点。确认本次恢复允许补齐这一段后追加 `-apply`。停止位点不参与回放，执行中断后可使用原停止位点重试。涉及误操作时，接管前先决定要保留的命令范围。保留时间点且仍需排除后续消息时，保持旧消费链路停止并隔离旧主题。

### 人工切主

隔离旧主并核对已执行位点后晋升副本。用 `ZG_MYSQL_HOST` 更新应用写入口，按 Canal 部署配置对齐新源位点。用 `MYSQL_REPLICA_1_SOURCE_HOST` 或 `MYSQL_REPLICA_2_SOURCE_HOST` 指定新副本初始化的主库地址。切换 `BACKUP_SOURCE`、`BACKUP_REPLICAS` 和 `BACKUP_PREFIX` 后，在新前缀验证全量、归档和恢复。旧前缀用于旧主历史恢复。

## 复测

```bash
docker build -f docker/mysql/backup.Dockerfile -t zhiguang-mysql-backup:local .
bash scripts/test-mysql-backup.sh
```

演练使用独立 Docker 网络和临时 MySQL、MinIO 容器。覆盖跨文件回放、误删前恢复、无效事务边界、目标误选、日志缺失、备份损坏、对象存储故障、主库离线、归档接管、全量任务强杀、日志缺口和人工切主后按位点恢复。
