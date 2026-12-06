#!/bin/bash
(
    set -euo pipefail
    umask 077
    export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
    read -r server_id channels <<< "$(mysql -uroot -NBe 'SELECT @@server_id, COUNT(*) FROM performance_schema.replication_connection_configuration')"
    [[ "$server_id" =~ ^[1-9][0-9]*$ && "$server_id" != 1 && "$channels" == 0 ]]
    replica_user="zg_repl_${server_id}"
    replica_password=$(openssl rand -hex 16)
    source_host=${MYSQL_REPLICA_SOURCE_HOST:-mysql}
    [[ "$source_host" =~ ^[a-zA-Z0-9][a-zA-Z0-9.-]*$ ]]
    dump=$(mktemp)
    trap 'rm -f "$dump"' EXIT

    mysql -h "$source_host" -uroot --ssl-mode=REQUIRED <<SQL
CREATE USER IF NOT EXISTS '$replica_user'@'%' IDENTIFIED BY '$replica_password' REQUIRE SSL;
ALTER USER '$replica_user'@'%' IDENTIFIED BY '$replica_password' REQUIRE SSL;
GRANT REPLICATION SLAVE ON *.* TO '$replica_user'@'%';
SQL

    mysqldump -h "$source_host" -uroot --ssl-mode=REQUIRED --lock-all-tables --source-data=2 \
        --all-databases --routines --events --triggers --flush-privileges --set-gtid-purged=OFF \
        --ignore-table=mysql.slave_master_info --ignore-table=mysql.slave_relay_log_info \
        --ignore-table=mysql.slave_worker_info --skip-column-statistics > "$dump"
    coordinates=$(sed -nE "s/^-- CHANGE (MASTER TO MASTER|REPLICATION SOURCE TO SOURCE)_LOG_FILE='([A-Za-z0-9_.-]+)', (MASTER|SOURCE)_LOG_POS=([0-9]+);$/\2 \4/p" "$dump")
    read -r source_file source_pos <<< "$coordinates"
    [[ -n "$source_file" && "$source_pos" =~ ^[0-9]+$ ]]

    mysql -uroot --init-command='SET SESSION sql_log_bin=0' < "$dump"
    mysql -uroot <<SQL
CHANGE REPLICATION SOURCE TO SOURCE_HOST='$source_host', SOURCE_PORT=3306,
    SOURCE_USER='$replica_user', SOURCE_PASSWORD='$replica_password', SOURCE_SSL=1,
    SOURCE_LOG_FILE='$source_file', SOURCE_LOG_POS=$source_pos, SOURCE_CONNECT_RETRY=2;
SET PERSIST_ONLY super_read_only=ON;
SQL
)
