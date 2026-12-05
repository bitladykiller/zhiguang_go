#!/bin/bash
set -euo pipefail

shopt -s nullglob
manifests=(/usr/share/elasticsearch/data/_state/manifest-*.st)
if (( ${#manifests[@]} == 0 )); then
    set -- -Ecluster.initial_master_nodes=elasticsearch,elasticsearch-2,elasticsearch-3 "$@"
fi
exec /usr/local/bin/docker-entrypoint.sh eswrapper "$@"
