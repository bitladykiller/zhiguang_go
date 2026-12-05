#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
tag="zg-backup-test-$$"
pass="$(openssl rand -hex 16)"
source="$tag-source"
replica="$tag-replica"
target="$tag-target"
s3="$tag-s3"
image=zhiguang-mysql-backup:local
export BACKUP_S3_ENDPOINT="http://$s3:9000" BACKUP_S3_BUCKET=backups
export BACKUP_S3_ACCESS_KEY=backup-test BACKUP_S3_SECRET_KEY="$pass" BACKUP_PREFIX=exercise
export BACKUP_SOURCE="$source:3306" BACKUP_REPLICAS="$replica:3306"
export BACKUP_SOURCE_PASSWORD="$pass" BACKUP_REPLICA_PASSWORD="$pass" BACKUP_RESTORE_PASSWORD="$pass"
export BACKUP_RESTORE_TARGET="$target:3306" BACKUP_ARCHIVE_INTERVAL=1s

cleanup() {
  docker rm -fv "$tag-full" "$tag-scheduler" "$tag-worker" "$tag-standby" "$source" "$replica" "$target" "$s3" >/dev/null 2>&1 || true
  docker network rm "$tag" >/dev/null 2>&1 || true
}
trap cleanup EXIT

db() {
  local node="$1"
  shift
  docker exec -e MYSQL_PWD="$pass" "$node" mysql -h127.0.0.1 -uroot -NB -e "$*"
}
wait_for() {
  local attempt
  for ((attempt=0; attempt<90; attempt++)); do
    if "$@"; then return; fi
    sleep 1
  done
  echo "Timed out waiting for $1" >&2
  return 1
}
ready() { db "$1" 'SELECT 1' >/dev/null 2>&1; }
job() {
  docker run --rm --network "$tag" \
    -e BACKUP_S3_ENDPOINT -e BACKUP_S3_BUCKET -e BACKUP_S3_ACCESS_KEY -e BACKUP_S3_SECRET_KEY -e BACKUP_PREFIX \
    -e BACKUP_SOURCE -e BACKUP_REPLICAS -e BACKUP_SOURCE_PASSWORD -e BACKUP_REPLICA_PASSWORD \
    -e BACKUP_RESTORE_PASSWORD -e BACKUP_RESTORE_TARGET "$image" "$@"
}
mc() {
  docker exec -e "MC_HOST_check=http://backup-test:$pass@127.0.0.1:9000" -i "$s3" mc "$@"
}
expect_failure() {
  local pattern="$1" output
  shift
  if output=$("$@" 2>&1); then
    echo "Expected failure: $pattern" >&2
    return 1
  fi
  if [[ "$output" != *"$pattern"* ]]; then
    printf '%s\n' "$output" >&2
    return 1
  fi
}
start_mysql() {
  local node="$1"
  shift
  docker run -d --name "$node" --network "$tag" -e MYSQL_ROOT_PASSWORD="$pass" \
    -e MYSQL_ROOT_HOST=% mysql:8.0.30 --innodb-buffer-pool-size=64M "$@" >/dev/null
}

docker network create "$tag" >/dev/null
start_mysql "$source" --server-id=1 --log-bin=mysql-bin --binlog-format=ROW
start_mysql "$replica" --server-id=2 --relay-log=relay-bin --replica-parallel-workers=1
start_mysql "$target" --server-id=3
docker run -d --name "$s3" --network "$tag" -e MINIO_ROOT_USER=backup-test -e MINIO_ROOT_PASSWORD="$pass" \
  minio/minio:RELEASE.2024-12-18T13-15-44Z server /data >/dev/null
wait_for mc mb --ignore-existing check/backups
for node in "$source" "$replica" "$target"; do wait_for ready "$node"; done

db "$source" "CREATE USER 'repl'@'%' IDENTIFIED BY '$pass' REQUIRE SSL; GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'"
read -r file pos _ <<< "$(db "$source" 'SHOW MASTER STATUS')"
db "$replica" "CHANGE REPLICATION SOURCE TO SOURCE_HOST='$source', SOURCE_USER='repl', SOURCE_PASSWORD='$pass', SOURCE_SSL=1, SOURCE_CONNECT_RETRY=1, SOURCE_LOG_FILE='$file', SOURCE_LOG_POS=$pos; START REPLICA; SET GLOBAL super_read_only=ON"
db "$source" 'CREATE DATABASE zhiguang; CREATE TABLE zhiguang.pitr (id INT PRIMARY KEY); INSERT INTO zhiguang.pitr VALUES (1)'
read -r file pos _ <<< "$(db "$source" 'SHOW MASTER STATUS')"
[[ "$(db "$replica" "SELECT SOURCE_POS_WAIT('$file',$pos,30)")" =~ ^[0-9]+$ ]]

manifest="$(job full 2>&1 | sed -nE 's/.*verified: ([^ ]+) at .*/\1/p')"
[[ "$manifest" == full/*.json ]]
db "$source" 'INSERT INTO zhiguang.pitr VALUES (2); FLUSH BINARY LOGS; INSERT INTO zhiguang.pitr VALUES (3)'
read -r stop_file stop_pos _ <<< "$(db "$source" 'SHOW MASTER STATUS')"
db "$source" 'DELETE FROM zhiguang.pitr; INSERT INTO zhiguang.pitr VALUES (4)'
job archive-once
job status
echo 'PASS full backup and multi-file archive'

expect_failure 'transaction boundary' job restore "$manifest" "$stop_file" "$((stop_pos+1))"
expect_failure 'outside the confirmed archive range' job restore "$manifest" mysql-bin.999999 4
BACKUP_RESTORE_TARGET="$source:3306" expect_failure 'fresh isolated instance' job restore "$manifest" "$stop_file" "$stop_pos"
entry="check/backups/exercise/archive/$(db "$source" 'SELECT @@server_uuid')/$stop_file.json"
saved="$(mc cat "$entry")"
mc rm "$entry" >/dev/null
expect_failure "read binlog $stop_file manifest" job restore "$manifest" "$stop_file" "$stop_pos"
printf '%s' "$saved" | mc pipe "$entry" >/dev/null
dump_key="$(mc cat "check/backups/exercise/$manifest" | sed -nE 's/.*"key":"([^"]+)".*/\1/p')"
[[ "$dump_key" == full/* ]]
temp="$(mktemp)"
mc cat "check/backups/exercise/$dump_key" > "$temp"
printf 'corrupt' | mc pipe "check/backups/exercise/$dump_key" >/dev/null
expect_failure 'invalid backup object' job restore "$manifest" "$stop_file" "$stop_pos"
mc pipe "check/backups/exercise/$dump_key" < "$temp" >/dev/null
rm "$temp"
[[ "$(db "$target" "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='zhiguang'")" == 0 ]]
job restore "$manifest" "$stop_file" "$stop_pos"
[[ "$(db "$target" 'SELECT GROUP_CONCAT(id ORDER BY id) FROM zhiguang.pitr')" == 1,2,3 ]]
echo 'PASS PITR, invalid boundary, missing log, corrupted dump and target guards'

checkpoint=check/backups/exercise/archive/checkpoint.json
before="$(mc cat "$checkpoint")"
docker stop "$s3" >/dev/null
expect_failure "$s3:9000" job archive-once
docker start "$s3" >/dev/null
wait_for mc stat "$checkpoint"
[[ "$(mc cat "$checkpoint")" == "$before" ]]
docker stop "$source" >/dev/null
expect_failure "$source" job status
[[ "$(mc cat "$checkpoint")" == "$before" ]]
docker start "$source" >/dev/null
wait_for ready "$source"
replica_connected() {
  [[ "$(db "$replica" 'SELECT SERVICE_STATE FROM performance_schema.replication_connection_status')" == ON ]]
}
wait_for replica_connected

start_worker() {
  docker run -d --name "$1" --network "$tag" -e BACKUP_S3_ENDPOINT -e BACKUP_S3_BUCKET \
    -e BACKUP_S3_ACCESS_KEY -e BACKUP_S3_SECRET_KEY -e BACKUP_PREFIX -e BACKUP_SOURCE \
    -e BACKUP_SOURCE_PASSWORD -e BACKUP_ARCHIVE_INTERVAL "$image" archive >/dev/null
}
advanced() { [[ "$(mc cat "$checkpoint")" != "$before" ]]; }
start_worker "$tag-worker"
wait_for advanced
start_worker "$tag-standby"
docker kill "$tag-worker" >/dev/null
before="$(mc cat "$checkpoint")"
wait_for advanced
docker stop "$tag-standby" >/dev/null
echo 'PASS object-store outage, source outage and archive worker takeover'

docker run -d --name "$tag-full" --network "$tag" --entrypoint /bin/bash \
  -e BACKUP_S3_ENDPOINT -e BACKUP_S3_BUCKET -e BACKUP_S3_ACCESS_KEY -e BACKUP_S3_SECRET_KEY -e BACKUP_PREFIX \
  -e BACKUP_SOURCE -e BACKUP_REPLICAS -e BACKUP_SOURCE_PASSWORD -e BACKUP_REPLICA_PASSWORD \
  "$image" -ec 'mkdir /tmp/test-bin
    printf "#!/bin/sh\nexec sleep 300\n" > /tmp/test-bin/mysqldump
    chmod +x /tmp/test-bin/mysqldump
    PATH=/tmp/test-bin:$PATH exec mysql-backup full' >/dev/null
applier() {
  [[ "$(db "$replica" 'SELECT SERVICE_STATE FROM performance_schema.replication_applier_status')" == "$1" ]]
}
wait_for applier OFF
docker kill "$tag-full" >/dev/null
applier OFF
docker run -d --name "$tag-scheduler" --network "$tag" \
  -e BACKUP_S3_ENDPOINT -e BACKUP_S3_BUCKET -e BACKUP_S3_ACCESS_KEY -e BACKUP_S3_SECRET_KEY -e BACKUP_PREFIX \
  -e BACKUP_SOURCE -e BACKUP_REPLICAS -e BACKUP_SOURCE_PASSWORD -e BACKUP_REPLICA_PASSWORD "$image" schedule >/dev/null
daily_complete() {
  docker logs "$tag-scheduler" 2>&1 | grep -q 'full backup verified: daily/'
}
wait_for daily_complete
wait_for applier ON
docker stop "$tag-scheduler" >/dev/null
echo 'PASS killed full backup, replica applier recovery and daily retry'

before="$(mc cat "$checkpoint")"
db "$source" 'FLUSH BINARY LOGS'
read -r file _ <<< "$(db "$source" 'SHOW MASTER STATUS')"
db "$source" "PURGE BINARY LOGS TO '$file'"
expect_failure 'archive gap' job archive-once
[[ "$(mc cat "$checkpoint")" == "$before" ]]
BACKUP_SOURCE="$target:3306" expect_failure 'source UUID changed' job archive-once
echo 'PASS purged binlog gap and changed source fail closed'
