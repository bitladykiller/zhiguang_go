#!/bin/sh
set -eu

export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
status=$(mysql -h 127.0.0.1 -uroot -NBe "
    SELECT @@global.super_read_only
       AND EXISTS (SELECT 1 FROM performance_schema.replication_connection_status
                   WHERE CHANNEL_NAME = '' AND SERVICE_STATE = 'ON' AND LAST_ERROR_NUMBER = 0)
       AND EXISTS (SELECT 1 FROM performance_schema.replication_applier_status
                   WHERE CHANNEL_NAME = '' AND SERVICE_STATE = 'ON')
       AND NOT EXISTS (SELECT 1 FROM performance_schema.replication_applier_status_by_worker
                       WHERE CHANNEL_NAME = '' AND LAST_ERROR_NUMBER <> 0);")
[ "$status" = 1 ]
