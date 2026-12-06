# MySQL 自动切换操作手册

`failover` 模式在同一 Docker 主机上运行 MySQL 8.0.30 一主两从。两个应用实例和 Canal 通过 `mysql-writer:3306` 连接当前主库。复制使用 GTID 自动定位。备份任务读取持久化拓扑中的主库 UUID，继续从副本做整实例全量，并在 `BACKUP_PREFIX/sources/<主库 UUID>/` 保留该主库的 binlog。

## 初次启动

需要 Docker Compose 2.24.4 或更新版。在 `.env.local` 设置 `MYSQL_FAILOVER_REPLICATION_PASSWORD`，可用 `openssl rand -hex 16` 生成。备份任务沿用 `BACKUP_S3_*` 和 `BACKUP_PREFIX`。控制器需要 Docker socket 权限以停止旧主并关闭其自动重启。仅受信任的部署方可管理该服务和拓扑卷。

```bash
./scripts/compose-up-local.sh failover up -d --build
./scripts/compose-up-local.sh failover exec mysql-writer mysql-failover ready
./scripts/compose-up-local.sh failover logs --tail=50 mysql-writer
./scripts/compose-up-local.sh failover exec mysql-binlog-archive mysql-backup status
```

新拓扑使用独立的数据卷和 Canal 游标卷。已有社区迁移前，在维护窗口暂停业务写入并等待 Canal 和 Kafka 下游追平，保存旧库的全量和归档。先在隔离环境验证数据导出与导入，包括额外业务库、服务账号授权及业务行数。启动新拓扑时可以先仅指定 `mysql mysql-replica-1 mysql-replica-2 mysql-writer`，再通过写入口导入已审核的迁移数据，让写入复制到两台副本。导入后核对 GTID 与行数，确认 Canal 起点和异步投影，再启动应用和新的备份任务。旧库和旧备份保留供回滚与历史恢复使用。

## 故障时的顺序

1. 控制器连续三次连接探测失败后，要求两个只读候选都能检查，并且都属于当前主库。若无法确认候选或隔离旧主，写入口保持关闭。
2. Docker 关闭旧主的重启策略并确认容器停止。控制器取得副本的备份锁，停止复制接收并应用完整中继日志，再用 `GTID_SUBSET` 选出包含两边已执行事务的副本。两边事务历史分叉时停止晋升。
3. 控制器持久化待晋升节点，解除该节点的复制关系，把另一台副本改为按 GTID 跟随新主。写主记录落盘后才开放写入口。旧连接会断开，应用连接池重新建连，正在执行的事务可能返回错误。
4. Canal 按现有 GTID 游标重新连接。备份归档进程改用新主 UUID 的前缀，调度进程按该前缀建立全量基线。恢复时显式使用对应的完整前缀。旧前缀仍可用于旧主历史。

## 恢复冗余

旧主从停止状态启动时会保持 `super_read_only=ON`。自动切换后剩余一台跟随新主的副本。恢复下一次自动切换前，应先保留旧主磁盘用于核对有无未复制的事务，再用当前主库的一致性快照和 GTID 重建缺失副本，确认其对新主开启 `SOURCE_AUTO_POSITION=1`、复制线程健康且 `super_read_only=ON`。重建后核对两台副本的 `Source_UUID` 均为当前主库。不要将旧主单独改为可写或删除控制器的状态卷。容器身份变化应对照拓扑记录和 MySQL UUID 处理。

异步复制中，旧主已确认且尚未到达任何副本的事务可能丢失。单机部署仍依赖 Docker 主机和写入口服务。MinIO 备份链按源 UUID 独立恢复，跨切主点的连续回放需要另外核对归档覆盖范围。

## 隔离演练

```bash
docker build -f docker/mysql/failover.Dockerfile -t zhiguang-mysql-failover:test .
docker build -f docker/mysql/backup.Dockerfile -t zhiguang-mysql-backup:failover-test .
docker build --platform linux/amd64 -f docker/canal/Dockerfile -t zhiguang_go-canal:latest .
bash scripts/test-mysql-failover.sh
```

演练创建独立网络和临时数据卷，检查切主、滞后副本回放、候选不可用时阻止晋升、Canal 续接、新旧归档隔离及控制器重启。 [演练脚本](../scripts/test-mysql-failover.sh)
