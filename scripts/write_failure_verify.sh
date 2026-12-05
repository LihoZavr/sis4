#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
GOCACHE=/private/tmp/sis4-gocache GOPROXY=off GOSUMDB=off go build -mod=mod -o /private/tmp/sis4-catalog ./cmd/catalog
DATABASE_URL='postgres://ctac_@127.0.0.1:55442/catalog?sslmode=disable' \
REDIS_ADDR=127.0.0.1:56379 HTTP_ADDR=127.0.0.1:18088 KAFKA_BROKER=127.0.0.1:59999 \
  /private/tmp/sis4-catalog >/private/tmp/sis4-api-write.log 2>&1 &
api_pid=$!
trap 'kill "$api_pid" 2>/dev/null || true' EXIT
for _ in {1..50}; do if curl -fsS http://127.0.0.1:18088/readyz >/dev/null 2>&1; then break; fi; sleep 0.1; done
unknown=$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:18088/api/v1/products/999999999/stock -H 'Content-Type: application/json' -d '{"request_id":"unknown","stock":7}')
offline=$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:18088/api/v1/products/1/stock -H 'Content-Type: application/json' -d '{"request_id":"broker-offline","stock":7}')
printf 'unknown_product_http=%s\nbroker_offline_http=%s\n' "$unknown" "$offline" >results/write-failure.txt
test "$unknown" = 404
test "$offline" = 503
