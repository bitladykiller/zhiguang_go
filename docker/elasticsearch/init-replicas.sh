#!/bin/bash
set -euo pipefail

es=http://elasticsearch:9200
indices=zhiguang-ai-index,zhiguang-ai-index-*
health=$(curl -fsS --max-time 95 --get "$es/_cluster/health" \
    --data-urlencode 'wait_for_nodes=>=3' --data-urlencode 'wait_for_status=yellow' \
    --data-urlencode 'timeout=90s')
grep -Eq '"timed_out"[[:space:]]*:[[:space:]]*false' <<< "$health"

curl -fsS -X PUT "$es/_index_template/zhiguang-search-replicas" \
    -H 'Content-Type: application/json' \
    -d '{"index_patterns":["zhiguang-ai-index","zhiguang-ai-index-*"],"template":{"settings":{"number_of_replicas":2}}}'
curl -fsS -X PUT "$es/$indices/_settings?allow_no_indices=true&ignore_unavailable=true" \
    -H 'Content-Type: application/json' -d '{"index":{"number_of_replicas":2}}'
