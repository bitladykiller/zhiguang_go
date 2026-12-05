#!/bin/sh
set -eu

case "$1" in
  redis)
    config=/data/zhiguang-redis.conf
    if [ ! -s "$config" ]; then
      {
        printf '%s\n' 'dir /data' 'protected-mode no' 'appendonly yes' \
          'min-replicas-to-write 1' 'min-replicas-max-lag 5' \
          'loadmodule /opt/redis-stack/lib/rediscompat.so' \
          'loadmodule /opt/redis-stack/lib/redisearch.so MAXSEARCHRESULTS 10000 MAXAGGREGATERESULTS 10000' \
          'loadmodule /opt/redis-stack/lib/redistimeseries.so' \
          'loadmodule /opt/redis-stack/lib/rejson.so' \
          'loadmodule /opt/redis-stack/lib/redisbloom.so' \
          'loadmodule /opt/redis-stack/lib/redisgears.so v8-plugin-path /opt/redis-stack/lib/libredisgears_v8_plugin.so'
        printf 'replica-announce-ip %s\n' "$2"
        if [ "$2" != redis ]; then
          printf '%s\n' 'replicaof redis 6379'
        fi
      } > "$config.tmp"
      mv "$config.tmp" "$config"
    fi
    exec /opt/redis-stack/bin/redis-server "$config"
    ;;
  sentinel)
    config=/data/sentinel.conf
    if [ ! -s "$config" ]; then
      {
        printf '%s\n' 'port 26379' 'dir /data' 'protected-mode no' \
          'sentinel resolve-hostnames yes' 'sentinel announce-hostnames yes' \
          'sentinel monitor zhiguang redis 6379 2' \
          'sentinel down-after-milliseconds zhiguang 5000' \
          'sentinel failover-timeout zhiguang 30000'
        printf 'sentinel announce-ip %s\n' "$2"
      } > "$config.tmp"
      mv "$config.tmp" "$config"
    fi
    exec /opt/redis-stack/bin/redis-server "$config" --sentinel
    ;;
esac

exit 2
