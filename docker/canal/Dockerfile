# 1.1.7 修复并增强 MySQL 8 binlog 事件兼容性；1.1.5 在当前 MySQL 8.0
# 本地实例上会将后续事件识别为 Unknown，导致 CDC 无法持续推进。
FROM canal/canal-server:v1.1.7

COPY docker/canal/conf/example/instance.properties /home/admin/canal-server/conf/example/instance.properties
