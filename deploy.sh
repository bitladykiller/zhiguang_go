#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")" && pwd)"
case "${1:-docker}" in
  docker|local)
    exec "$repo_root/scripts/compose-up-local.sh" up -d --build --wait
    ;;
  ha|backup)
    exec "$repo_root/scripts/compose-up-local.sh" "$1" up -d --build --wait
    ;;
  *)
    echo "Usage: $0 [docker|local|ha|backup]" >&2
    exit 2
    ;;
esac
