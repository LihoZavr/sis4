#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export DATABASE_URL='postgres://ctac_@127.0.0.1:55442/catalog?sslmode=disable'
export REDIS_ADDR=127.0.0.1:56379 HTTP_ADDR=127.0.0.1:18088
/private/tmp/sis4-catalog >/private/tmp/sis4-api-target.log 2>&1 &
api_pid=$!
trap 'kill "$api_pid" 2>/dev/null || true' EXIT
for _ in {1..50}; do if curl -fsS http://127.0.0.1:18088/readyz >/dev/null 2>&1; then break; fi; sleep 0.1; done
/private/tmp/sis4-loadtest -url http://127.0.0.1:18088 -workload get -n 30000 -c 128 -rate 10000 -keys 100 -out results/get-10k-target.json
redis-cli -p 56379 shutdown nosave
curl -fsS http://127.0.0.1:18088/api/v1/products/2 >results/redis-down-response.json
redis-server --bind 127.0.0.1 --port 56379 --save '' --appendonly no --daemonize yes --pidfile /private/tmp/sis4-redis.pid --logfile /private/tmp/sis4-redis.log
