#!/bin/bash
set -euo pipefail

if [[ -d /var/lib/mysql/mysql ]]; then
    [[ -f /var/lib/mysql/.zg-failover-initialized ]] || {
        echo 'MySQL failover volume is not initialized' >&2
        exit 1
    }
    exec /usr/local/bin/docker-entrypoint.sh "$@" --super-read-only=ON
fi

if [[ "${MYSQL_FAILOVER_ROLE:?}" == replica ]]; then
    install -m 0644 /opt/zhiguang/init-replica.sh /docker-entrypoint-initdb.d/90-replica.sh
fi
install -m 0644 /opt/zhiguang/init-failover.sh /docker-entrypoint-initdb.d/99-failover.sh
exec /usr/local/bin/docker-entrypoint.sh "$@"
