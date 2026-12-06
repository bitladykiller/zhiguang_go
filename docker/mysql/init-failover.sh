#!/bin/bash
(
    set -euo pipefail
    export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
    if [[ "$MYSQL_FAILOVER_ROLE" == primary ]]; then
        [[ "$MYSQL_FAILOVER_REPLICATION_PASSWORD" =~ ^[a-f0-9]{32,64}$ ]]
        mysql -uroot <<SQL
CREATE USER 'zg_failover_repl'@'%' IDENTIFIED BY '$MYSQL_FAILOVER_REPLICATION_PASSWORD' REQUIRE SSL;
GRANT REPLICATION SLAVE ON *.* TO 'zg_failover_repl'@'%';
SQL
    fi
    mysql -uroot <<SQL
SET PERSIST_ONLY super_read_only=ON;
SQL
    touch /var/lib/mysql/.zg-failover-initialized
)
