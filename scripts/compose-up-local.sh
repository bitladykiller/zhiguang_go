#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
local_env_path="${LOCAL_ENV_FILE:-$repo_root/.env.local}"
case "$local_env_path" in
  /*) ;;
  *) local_env_path="$PWD/$local_env_path" ;;
esac

if [[ ! -f "$local_env_path" ]]; then
  echo "本机私密配置不存在：$local_env_path；请从 .env.local.example 创建。" >&2
  exit 1
fi

files=()
case "${1:-}" in
  ha|backup|failover)
    mode="$1"
    shift
    files=(-f docker-compose.yml -f docker-compose.redis-ha.yml -f docker-compose.data-ha.yml --profile ha)
    if [[ "$mode" != ha ]]; then
      files+=(-f docker-compose.backup.yml --profile backup)
    fi
    if [[ "$mode" == failover ]]; then
      files+=(-f docker-compose.mysql-failover.yml)
    fi
    ;;
esac

cd "$repo_root"
exec docker compose --env-file "$local_env_path" "${files[@]}" "$@"
