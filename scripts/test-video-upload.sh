#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
suffix="$(openssl rand -hex 5)"
db="zg-video-mysql-$suffix"
s3="zg-video-minio-$suffix"
secret="$(openssl rand -hex 16)"
access="video$suffix"
trap 'docker rm -fv "$db" "$s3" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$db" -p 127.0.0.1::3306 -e MYSQL_ROOT_PASSWORD="$secret" -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=zg_video mysql:8.0.30 >/dev/null
docker run -d --name "$s3" -p 127.0.0.1::9000 -e MINIO_ROOT_USER="$access" -e MINIO_ROOT_PASSWORD="$secret" minio/minio:RELEASE.2024-12-18T13-15-44Z server /data >/dev/null
sql() { docker exec -i -e MYSQL_PWD="$secret" "$db" mysql --protocol TCP -uroot zg_video "$@"; }
for i in {1..60}; do
  if sql -e 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 1
done
sql < db/migrations/001_initial_schema.sql
sql < db/migrations/007_know_post_contents.sql
sql < db/migrations/008_know_post_search_jobs.sql
sql < db/migrations/012_search_rebuild_progress.sql
sql < db/migrations/010_know_post_videos.sql
export ZG_VIDEO_TEST_DSN="root:$secret@tcp($(docker port "$db" 3306/tcp))/zg_video?parseTime=true&loc=Local"
export ZG_VIDEO_TEST_S3="http://$(docker port "$s3" 9000/tcp)"
export ZG_VIDEO_TEST_S3_USER="$access" ZG_VIDEO_TEST_S3_PASSWORD="$secret"
curl -fsS --retry 20 --retry-connrefused --retry-delay 1 "$ZG_VIDEO_TEST_S3/minio/health/live" >/dev/null
go test -count=1 -v ./internal/knowpost -run '^TestVideo'
