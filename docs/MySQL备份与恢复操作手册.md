# MySQL 备份与恢复操作手册

备份链路、检查点语义、切主边界及故障验收见 [MySQL 分钟级备份与恢复设计](MySQL分钟级备份与恢复设计.md)。

备份命令入口在 `cmd/mysql-backup`，全量、归档、对象校验与恢复逻辑在 `internal/mysqlbackup`。Compose 在 `backup` 模式下启动两个全量调度实例和两个归档实例。现有 Go 应用和 Canal 继续连接 MySQL 主库。

## 启动与检查

在 `.env.local` 配置 `BACKUP_S3_ENDPOINT`、`BACKUP_S3_BUCKET`、`BACKUP_S3_ACCESS_KEY` 和 `BACKUP_S3_SECRET_KEY`。预先创建私有桶，选择与 MySQL 不同故障域的存储，并授予备份账号读写对应前缀的权限。启用版本保留，归档对象至少保留到最早一份可用全量所需的日志起点。默认桶区域为 `us-east-1`。

```bash
./scripts/compose-up-local.sh backup up -d --build
./scripts/compose-up-local.sh backup exec mysql-binlog-archive mysql-backup status
./scripts/compose-up-local.sh backup run --rm --no-deps mysql-backup full
```

全量任务从上海时间每日 03:00 开始补跑，优先选择 `mysql-replica-2`。任务在只读副本上短暂暂停 SQL 线程，读取已执行的主库坐标，再导出 InnoDB 快照。一个复制工作线程保证该坐标对应连续的已执行区间。进程崩溃后，调度实例读取持久化标记，取得该副本上的锁并恢复回放。全量对象经回读和 SHA-256 校验后才发布清单。

归档任务默认每 20 秒滚动一次，拉取已关闭的主库 binlog。MySQL 会话锁协调两个实例，S3 条件写保护检查点，接手实例从已确认文件继续。主库不可达、UUID 变化或出现文件缺口时，检查点停止推进。健康检查以最后一个已确认的采样时间衡量 60 秒目标。实际 RPO 取决于日志量、上传速度和对象存储可用性。

当前复制采用 GTID 关闭时的文件坐标。主库故障切换需要人工操作。切换后使用新的归档前缀和新的全量基线，旧前缀用于恢复旧主的历史。旧主隔离、写入口切换以及 Canal 位点重新对齐由数据库运维执行。

## 按位点恢复

选择目标事务前最近一份有效清单。用 `mysqlbinlog --base64-output=DECODE-ROWS -vv` 检查归档日志，把目标事务的起始事件偏移量作为停止位置。恢复命令从快照的起点回放到停止位置之前，先检查日志连续性、对象校验和及事务边界，再把数据导入空的隔离实例。

```bash
export BACKUP_RESTORE_TARGET=restore-mysql:3306
export BACKUP_RESTORE_PASSWORD
./scripts/compose-up-local.sh backup run --rm --no-deps \
  -e BACKUP_RESTORE_TARGET -e BACKUP_RESTORE_PASSWORD mysql-backup \
  restore daily/2026-12-05.json mysql-bin.000067 19430
```

恢复命令拒绝已有应用库或复制通道的实例。导入中途失败时，销毁本次隔离恢复实例并从新的空实例重跑。完成后核对受影响的数据和事务。整库切换还需要核对 Canal 位点、Kafka 已受理命令、Redis 缓存、Elasticsearch 索引和 MinIO 中的图片及视频对象。整库接管前，核对恢复后的媒体引用与对象是否匹配。

## 复测

```bash
docker build -f docker/mysql/backup.Dockerfile -t zhiguang-mysql-backup:local .
bash scripts/test-mysql-backup.sh
```

演练使用独立 Docker 网络和临时 MySQL、MinIO 容器。覆盖跨文件回放、误删前恢复、无效事务边界、目标误选、日志缺失、备份损坏、对象存储故障、主库离线、归档接管、全量任务强杀和日志缺口。
