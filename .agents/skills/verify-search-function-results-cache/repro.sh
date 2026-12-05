#!/usr/bin/env bash
# Usage: repro.sh <spiced-binary> <work-dir>
# A fresh spiced on a Cayenne `docs` dataset with full-text search and a 60s
# sql_results item_ttl. A refresh changes doc 5's body to contain "zulu". Prints
# each request's results-cache status and rows, before and after the refresh.
set -euo pipefail
BIN=$1 W=$2 HTTP=${HTTP:-127.0.0.1:18910}
rm -rf "$W" && mkdir -p "$W/data" && cd "$W"
gen() { # $1 = v1 | v2
  { echo "id,title,body"
    w=(alpha bravo charlie delta echo foxtrot golf hotel india juliet)
    for i in $(seq 1 40); do
      b="${w[$((i % 10))]} ${w[$(((i * 3) % 10))]} report number $i"
      [ "$1" = v2 ] && b="$b refreshed" && [ "$i" = 5 ] && b="zulu unique token after refresh"
      echo "$i,doc $i ${w[$((i % 10))]},$b"
    done; } > data/docs.csv
}
gen v1
cat > spicepod.yaml <<'POD'
version: v1
kind: Spicepod
name: search-function-results-cache
runtime:
  caching:
    sql_results: { enabled: true, item_ttl: 60s }
    search_results: { enabled: true, item_ttl: 60s }
datasets:
  - from: file:data/docs.csv
    name: docs
    params: { file_format: csv }
    acceleration: { enabled: true, engine: cayenne, mode: file, refresh_mode: full, primary_key: id }
    columns:
      - name: body
        full_text_search: { enabled: true, row_id: [id] }
views:
  - name: zulu_docs
    sql: SELECT id FROM text_search(docs, 'zulu')
POD
"$BIN" --version
"$BIN" --telemetry-enabled=false --http "$HTTP" --flight 127.0.0.1:18911 --metrics 127.0.0.1:18912 . > spiced.log 2>&1 &
PID=$!; trap 'kill $PID 2>/dev/null || true' EXIT
for _ in $(seq 1 180); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$HTTP/v1/ready")" = 200 ] && break; sleep 1; done
sql() { # label, sql
  local h; h=$(mktemp)
  local raw body; raw=$(curl -s -D "$h" -XPOST "$HTTP/v1/sql" -H 'Content-Type: text/plain' --data-binary "$2")
  body=$(jq -c . <<<"$raw" 2>/dev/null || head -c 200 <<<"$raw")
  printf '%-30s %-6s %s\n' "$1" "$(grep -i '^results-cache-status' "$h" | tr -d '\r' | cut -d' ' -f2 || true)" "$body"; rm -f "$h"; }
search() { # label
  local h; h=$(mktemp)
  local body; body=$(curl -s -D "$h" -XPOST "$HTTP/v1/search" -H 'Content-Type: application/json' \
    -d '{"datasets":["docs"],"text":"zulu","keywords":["zulu"],"limit":5}' | jq -c '[.results[]?|{id:(.primary_key.id // .data.id)}]')
  printf '%-30s %-6s %s\n' "$1" "$(grep -i '^search-results-cache-status' "$h" | tr -d '\r' | cut -d' ' -f2 || true)" "$body"; rm -f "$h"; }
TS="SELECT id FROM text_search(docs, 'zulu') ORDER BY id"
SUB="SELECT count(*) AS n FROM docs WHERE id IN (SELECT id FROM text_search(docs, 'zulu'))"
PLAIN="SELECT count(*) AS n FROM docs WHERE body LIKE '%zulu%'"
VIEW="SELECT id FROM zulu_docs ORDER BY id"
RRF="SELECT id FROM rrf(text_search(docs, 'zulu'), text_search(docs, 'zulu unique')) ORDER BY id"
LAT="SELECT t.id FROM (VALUES ('zulu')) AS q(term) CROSS JOIN LATERAL text_search(docs, q.term) t ORDER BY t.id"
search "search cold";            search "search repeat"
sql "sql text_search cold" "$TS"; sql "sql text_search repeat" "$TS"
sql "sql subquery cold" "$SUB";   sql "sql subquery repeat" "$SUB"
sql "sql plain cold" "$PLAIN";    sql "sql plain repeat" "$PLAIN"
sql "sql view cold" "$VIEW";      sql "sql view repeat" "$VIEW"
sql "sql rrf cold" "$RRF";        sql "sql rrf repeat" "$RRF"
sql "sql lateral cold" "$LAT";    sql "sql lateral repeat" "$LAT"
echo "== refresh docs (doc 5 body -> 'zulu unique token after refresh')"
gen v2
curl -s -XPOST "$HTTP/v1/datasets/docs/acceleration/refresh" -H 'Content-Type: application/json' -d '{}'; echo
for i in $(seq 1 60); do
  n=$(curl -s -XPOST "$HTTP/v1/sql" -H 'cache-control: no-cache' -H 'Content-Type: text/plain' \
    --data-binary "SELECT count(*) AS n FROM docs WHERE body LIKE '%refreshed%'" | jq '.[0].n')
  [ "$n" = 39 ] && break; sleep 1; done
echo "refresh landed after ~${i}s"
search "search after refresh"
sql "sql text_search after" "$TS"; sql "sql text_search again" "$TS"
sql "sql subquery after" "$SUB"
sql "sql view after" "$VIEW"
sql "sql plain after (TTL)" "$PLAIN"
sql "sql rrf after" "$RRF"
sql "sql lateral after" "$LAT"
