#!/bin/bash
set -euo pipefail

install -m 0644 /opt/zhiguang/init-replica.sh /docker-entrypoint-initdb.d/90-replica.sh
exec /usr/local/bin/docker-entrypoint.sh "$@"
