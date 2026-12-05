#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
/Library/PostgreSQL/16/bin/psql -h 127.0.0.1 -p 55442 -d catalog -v ON_ERROR_STOP=1 \
  -c "EXPLAIN (ANALYZE, BUFFERS) SELECT id,title,stock,updated_at FROM products WHERE title ILIKE '%Product 05%' ORDER BY id LIMIT 20" \
  >results/search-plan.txt
