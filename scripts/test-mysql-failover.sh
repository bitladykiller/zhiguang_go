#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tag="zg-mysql-ha-$(openssl rand -hex 4)"
pass="$(openssl rand -hex 16)"
repl="$(openssl rand -hex 16)"
image=${FAILOVER_TEST_IMAGE:-zhiguang-mysql-failover:test}
source="$tag-mysql"
first="$tag-mysql-replica-1"
second="$tag-mysql-replica-2"
writer="$tag-mysql-writer"
canal="$tag-canal"
s3="$tag-s3"
target="$tag-target"
backup_image=${BACKUP_TEST_IMAGE:-zhiguang-mysql-backup:failover-test}

cleanup() {
  code=$?
  if [[ $code != 0 ]]; then
    for node in "$writer" "$source" "$first" "$second" "$canal" "$s3" "$target"; do
      docker logs --tail 30 "$node" 2>&1 || true
    done
  fi
  docker rm -fv "$writer" "$source" "$first" "$second" "$canal" "$s3" "$target" >/dev/null 2>&1 || true
  docker volume rm "$tag-state" >/dev/null 2>&1 || true
  docker network rm "$tag" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_for() {
  local i
  for ((i=0; i<90; i++)); do
    if "$@" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "timed out waiting for $*" >&2
  return 1
}

node() {
  local service="$1" role="$2" id="$3"
  docker run -d --name "$tag-$service" --network "$tag" --network-alias "$service" \
    --label "com.docker.compose.project=$tag" --label "com.docker.compose.service=$service" \
    --label com.zhiguang.mysql-failover=true --restart unless-stopped \
    -e MYSQL_ROOT_PASSWORD="$pass" -e MYSQL_ROOT_HOST=% \
    -e MYSQL_FAILOVER_ROLE="$role" -e MYSQL_FAILOVER_REPLICATION_PASSWORD="$repl" \
    -v "$PWD/docker/mysql:/opt/zhiguang:ro" --entrypoint /bin/bash mysql:8.0.30 \
    /opt/zhiguang/start-failover.sh mysqld --defaults-extra-file=/opt/zhiguang/failover.cnf \
    --server-id="$id" --innodb-buffer-pool-size=64M >/dev/null
}

db() {
  local host="$1" statement="$2"
  docker exec -e MYSQL_PWD="$pass" "$second" mysql -h "$host" -uroot -NB -e "$statement"
}

ready() { docker exec "$writer" mysql-failover ready; }
writes_on() { [[ "$(db mysql-writer 'SELECT @@server_id')" == "$1" ]]; }
replicated() { [[ "$(db "$1" 'SELECT GROUP_CONCAT(id ORDER BY id) FROM probe.events')" == "$2" ]]; }
outbox() { db mysql-writer "INSERT INTO zhiguang.outbox VALUES ($1)"; }
cdc() {
  ZG_CANAL_TEST_ADDRESS=127.0.0.1 ZG_CANAL_TEST_PORT="$(docker port "$canal" 11111/tcp | cut -d: -f2)" \
    ZG_CANAL_TEST_IDS="$1" go test ./internal/canal -run '^TestCanalFailoverCursor$' -count=1 -v
}
backup() {
  docker run --rm --network "$tag" -v "$tag-state:/failover:ro" \
    -e BACKUP_TOPOLOGY_FILE=/failover/topology.json -e "BACKUP_PREFIX=${TEST_BACKUP_PREFIX:-ha}" \
    -e BACKUP_SOURCE=mysql:3306 -e BACKUP_SOURCE_PASSWORD="$pass" \
    -e BACKUP_REPLICAS=mysql-replica-1:3306,mysql-replica-2:3306 -e BACKUP_REPLICA_PASSWORD="$pass" \
    -e BACKUP_RESTORE_TARGET="$target:3306" -e BACKUP_RESTORE_PASSWORD="$pass" \
    -e BACKUP_S3_ENDPOINT="http://$s3:9000" -e BACKUP_S3_BUCKET=backups \
    -e BACKUP_S3_ACCESS_KEY=failover-test -e BACKUP_S3_SECRET_KEY="$pass" "$backup_image" "$@"
}
mc() {
  docker exec -e "MC_HOST_test=http://failover-test:$pass@127.0.0.1:9000" "$s3" mc "$@"
}

docker network create "$tag" >/dev/null
node mysql primary 1
wait_for docker exec "$source" mysqladmin ping -h127.0.0.1
node mysql-replica-1 replica 2
node mysql-replica-2 replica 3
docker run -d --name "$writer" --network "$tag" --network-alias mysql-writer \
  -v /var/run/docker.sock:/var/run/docker.sock -v "$tag-state:/state" \
  -e MYSQL_ROOT_PASSWORD="$pass" -e MYSQL_FAILOVER_REPLICATION_PASSWORD="$repl" \
  -e MYSQL_FAILOVER_PROJECT="$tag" -e MYSQL_FAILOVER_NODES=mysql,mysql-replica-1,mysql-replica-2 "$image" >/dev/null
wait_for ready
writes_on 1
db mysql-writer 'CREATE DATABASE probe; CREATE TABLE probe.events (id INT PRIMARY KEY); INSERT INTO probe.events VALUES (1)'
wait_for replicated mysql-replica-1 1
wait_for replicated mysql-replica-2 1
echo 'PASS stable writer and two GTID replicas'

db mysql-writer 'CREATE DATABASE zhiguang; CREATE TABLE zhiguang.outbox (id BIGINT PRIMARY KEY)'
docker run -d --name "$canal" --network "$tag" --platform linux/amd64 -p 127.0.0.1::11111 \
  -e 'canal.instance.master.address=mysql-writer:3306' -e 'canal.instance.gtidon=true' \
  -e "canal.instance.dbPassword=$pass" zhiguang_go-canal:latest >/dev/null
wait_for docker exec "$canal" nc -z 127.0.0.1 11111
cdc ''
outbox 101
cdc 101
docker run -d --name "$s3" --network "$tag" -e MINIO_ROOT_USER=failover-test \
  -e MINIO_ROOT_PASSWORD="$pass" minio/minio:RELEASE.2024-12-18T13-15-44Z server /data >/dev/null
wait_for mc mb --ignore-existing test/backups
old_uuid="$(db mysql-writer 'SELECT @@server_uuid')"
backup full
backup archive-once
old_checkpoint="$(mc cat "test/backups/ha/sources/$old_uuid/archive/checkpoint.json")"

db mysql-replica-1 'STOP REPLICA SQL_THREAD'
db mysql-writer 'INSERT INTO probe.events VALUES (2)'
wait_for replicated mysql-replica-2 1,2
outbox 103
wait_for db mysql-replica-2 'SELECT id FROM zhiguang.outbox WHERE id=103'
docker stop "$second" >/dev/null
docker stop "$source" >/dev/null
blocked() { docker logs "$writer" 2>&1 | grep -q 'inspect possible replica mysql-replica-2'; }
wait_for blocked
[[ "$(docker exec -e MYSQL_PWD="$pass" "$first" mysql -h127.0.0.1 -uroot -NB -e 'SELECT @@super_read_only')" == 1 ]]
docker start "$second" >/dev/null
echo 'PASS no promotion while one candidate cannot be inspected'
wait_for writes_on 2
[[ "$(docker inspect --format '{{.State.Running}} {{.HostConfig.RestartPolicy.Name}}' "$source")" == 'false no' ]]
replicated mysql-writer 1,2
db mysql-writer 'INSERT INTO probe.events VALUES (3)'
wait_for replicated mysql-replica-2 1,2,3
echo 'PASS automatic promotion, relay drain and replica reparenting'
outbox 102
cdc 102,103
echo 'PASS Canal reads the promoted GTID source using its existing cursor'

new_uuid="$(db mysql-writer 'SELECT @@server_uuid')"
[[ "$old_uuid" != "$new_uuid" ]]
backup_ready() { db mysql-replica-2 "SELECT SOURCE_UUID FROM performance_schema.replication_connection_status" | grep -Fxq "$new_uuid"; }
wait_for backup_ready
manifest="$(backup full 2>&1 | sed -nE 's/.*verified: ([^ ]+) at .*/\1/p')"
[[ "$manifest" == full/*.json ]]
db mysql-writer 'INSERT INTO probe.events VALUES (4)'
read -r stop_file stop_pos _ <<< "$(db mysql-writer 'SHOW MASTER STATUS')"
db mysql-writer 'INSERT INTO probe.events VALUES (5)'
backup archive-once
backup status
mc stat "test/backups/ha/sources/$new_uuid/archive/checkpoint.json" >/dev/null
[[ "$(mc cat "test/backups/ha/sources/$old_uuid/archive/checkpoint.json")" == "$old_checkpoint" ]]
echo 'PASS backup switches to a new source prefix and preserves the old checkpoint'
docker run -d --name "$target" --network "$tag" -e MYSQL_ROOT_PASSWORD="$pass" \
  -e MYSQL_ROOT_HOST=% mysql:8.0.30 --innodb-buffer-pool-size=64M >/dev/null
wait_for db "$target" 'SELECT 1'
TEST_BACKUP_PREFIX="ha/sources/$new_uuid" backup restore "$manifest" "$stop_file" "$stop_pos"
replicated "$target" 1,2,3,4
echo 'PASS new backup chain restores to the selected transaction boundary'

docker restart "$writer" >/dev/null
wait_for writes_on 2
docker restart "$first" >/dev/null
wait_for writes_on 2
replicated mysql-writer 1,2,3,4,5
docker start "$source" >/dev/null
wait_for db mysql 'SELECT 1'
[[ "$(db mysql 'SELECT @@super_read_only')" == 1 ]]
writes_on 2
echo 'PASS restart recovery and old primary remains read-only'
