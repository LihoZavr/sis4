#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
PG=/Library/PostgreSQL/16/bin
"$PG/createdb" -h 127.0.0.1 -p 55442 catalog 2>/dev/null || true
"$PG/psql" -h 127.0.0.1 -p 55442 -d catalog -v ON_ERROR_STOP=1 -f sql/001_init.sql >/private/tmp/sis4-seed.log
export GOCACHE=/private/tmp/sis4-gocache GOPROXY=off GOSUMDB=off
export DATABASE_URL='postgres://ctac_@127.0.0.1:55442/catalog?sslmode=disable'
export SIS4_TEST_DATABASE_URL="$DATABASE_URL"
export REDIS_ADDR=127.0.0.1:56379 HTTP_ADDR=127.0.0.1:18088
go test -mod=mod ./cmd/catalog
go build -mod=mod -o /private/tmp/sis4-catalog ./cmd/catalog
go build -mod=mod -o /private/tmp/sis4-loadtest ./cmd/loadtest
/private/tmp/sis4-catalog >/private/tmp/sis4-api.log 2>&1 &
api_pid=$!
trap 'kill "$api_pid" 2>/dev/null || true' EXIT
for _ in {1..50}; do if curl -fsS http://127.0.0.1:18088/readyz >/dev/null; then break; fi; sleep 0.1; done
curl -fsS http://127.0.0.1:18088/api/v1/products/1
mkdir -p results
/private/tmp/sis4-loadtest -url http://127.0.0.1:18088 -workload get -n 5000 -c 64 -rate 1000 -keys 100 -out results/get-hot.json
/private/tmp/sis4-loadtest -url http://127.0.0.1:18088 -workload get -n 5000 -c 64 -rate 1000 -keys 100000 -out results/get-wide.json
/private/tmp/sis4-loadtest -url http://127.0.0.1:18088 -workload search -n 1000 -c 16 -rate 100 -out results/search.json
