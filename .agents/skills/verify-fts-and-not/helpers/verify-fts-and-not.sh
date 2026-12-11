#!/usr/bin/env bash
# Drive text_search and POST /v1/search AND NOT queries on a real spiced.
# usage: verify-fts-and-not.sh <spiced-binary> | --url http://host:port
set -euo pipefail

json_count() {
  python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d) if isinstance(d, list) else d)'
}

json_ids() {
  python3 -c 'import json,sys; rows=json.load(sys.stdin); print(",".join(str(r["id"]) for r in rows))'
}

json_n() {
  python3 -c 'import json,sys; rows=json.load(sys.stdin); print(rows[0]["n"] if rows else "missing")'
}

# Sorted ids from a /v1/search body. Each result carries `id` in `primary_key` (the
# FTS `row_id`) or in `data` (`additional_columns`). Exits non-zero, printing the
# reason, when the body is not a results list or a result has no id.
json_search_ids() {
  python3 -c '
import json,sys
try:
    d=json.loads(sys.stdin.read())
except json.JSONDecodeError:
    print("body is not JSON"); raise SystemExit(1)
if not isinstance(d, dict) or not isinstance(d.get("results"), list):
    print("body has no results list"); raise SystemExit(1)
ids=set()
for r in d["results"]:
    v=None
    for k in ("primary_key", "data"):
        if isinstance(r, dict) and isinstance(r.get(k), dict) and "id" in r[k]:
            v=r[k]["id"]; break
    if v is None:
        print("a result has no id"); raise SystemExit(1)
    ids.add(int(v))
print(",".join(str(i) for i in sorted(ids)))
'
}

sql() {
  local q="$1"
  curl -sS --max-time 30 -X POST "$URL/v1/sql" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    --data-binary "$(python3 -c 'import json,sys; print(json.dumps({"sql": sys.argv[1]}))' "$q")"
}

search() {
  local text="$1"
  local body
  body="$(python3 -c 'import json,sys; print(json.dumps({"text": sys.argv[1], "datasets": ["docs"], "limit": 100, "additional_columns": ["id"]}))' "$text")"
  curl -sS --max-time 30 -X POST "$URL/v1/search" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    -w '\n%{http_code}' \
    --data-binary "$body"
}

URL=""
PID=""
if [[ "${1:-}" == "--url" ]]; then
  URL="${2:?--url needs a value}"
else
  SPICED="$(realpath "${1:?usage: $0 <spiced-binary> | --url http://host:port}")"
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18493}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15493}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19493}"
  OWN_WORK_DIR=0
  if [[ -z "${WORK_DIR:-}" ]]; then
    WORK_DIR="$(mktemp -d /tmp/verify-fts-and-not-XXXX)"
    OWN_WORK_DIR=1
  elif [[ -e "$WORK_DIR" && -n "$(ls -A "$WORK_DIR" 2>/dev/null)" ]]; then
    echo "WORK_DIR $WORK_DIR is not empty; pass an empty or new directory"; exit 2
  fi
  mkdir -p "$WORK_DIR"
  WORK_DIR="$(cd "$WORK_DIR" && pwd)"
  cat > "$WORK_DIR/docs.csv" <<'CSV'
id,title,comment
1,spice runtime,dolphins play
2,spice draft,dolphins furiously
3,runtime notes,pearls and dolphins
4,draft only,pearls furiously
5,other,only pearls
6,spice,furiously alone
CSV
  cat > "$WORK_DIR/spicepod.yaml" <<'YAML'
version: v1
kind: Spicepod
name: verify-fts-and-not
datasets:
  - from: file:docs.csv
    name: docs
    params:
      file_format: csv
    acceleration:
      enabled: true
      engine: cayenne
      mode: memory
      refresh_mode: full
    columns:
      - name: title
        full_text_search:
          enabled: true
          row_id: [id]
      - name: comment
        full_text_search:
          enabled: true
          row_id: [id]
YAML
  cleanup() {
    if [[ -n "$PID" ]] && kill -0 "$PID" 2>/dev/null; then
      kill "$PID"; wait "$PID" 2>/dev/null || true
    fi
    if [[ "$OWN_WORK_DIR" == 1 && "${KEEP:-0}" != 1 ]]; then rm -rf "$WORK_DIR"; fi
  }
  trap cleanup EXIT
  if curl -s -o /dev/null --max-time 2 "http://$HTTP_ADDR/v1/ready"; then
    echo "something is already listening on $HTTP_ADDR; stop it or set HTTP_ADDR"; exit 2
  fi
  (cd "$WORK_DIR" && exec "$SPICED" --telemetry-enabled=false \
    --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" . \
    > "$WORK_DIR/spiced.log" 2>&1) &
  PID=$!
  URL="http://$HTTP_ADDR"
  echo "binary: $("$SPICED" --version 2>/dev/null | head -1)"
  echo "binary_path: $SPICED"
  echo "binary_sha256: $(sha256sum "$SPICED" | awk '{print $1}')"
  echo "git_head: $(git rev-parse HEAD 2>/dev/null || true)"
  ready=0
  deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if [[ "$(curl -s --max-time 2 "$URL/v1/ready" || true)" == "ready" ]]; then ready=1; break; fi
    kill -0 "$PID" 2>/dev/null || { echo "spiced exited"; tail -n 40 "$WORK_DIR/spiced.log"; exit 1; }
    sleep 1
  done
  [[ $ready == 1 ]] || { echo "not ready after 90s"; tail -n 40 "$WORK_DIR/spiced.log"; exit 1; }
fi

# FTS is built during dataset load; poll until the known-positive query hits.
indexed=0
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  body="$(sql "SELECT COUNT(*) AS n FROM text_search(docs, 'dolphins', comment)" || true)"
  if n="$(printf '%s' "$body" | json_n 2>/dev/null)" && [[ "$n" == "3" ]]; then
    indexed=1
    break
  fi
  sleep 1
done
if [[ $indexed != 1 ]]; then
  echo "text_search(docs, 'dolphins', comment) did not return 3 rows"
  echo "$body"
  exit 1
fi

# Each SQL case with expected ids must return exactly those ids. Counts alone are not
# enough: a leading `NOT x` that falls back to bag-of-words returns x's hits, which on
# this fixture are as many rows as the correct complement.
FAILED=0
LAST_IDS=""
sql_case() {
  local label="$1"
  local query="$2"
  local column="$3"
  local want="${4:-}"
  local count_sql="SELECT COUNT(*) AS n FROM text_search(docs, '$query', $column)"
  local ids_sql="SELECT id FROM text_search(docs, '$query', $column) ORDER BY id"
  local n ids verdict=""
  n="$(sql "$count_sql" | json_n)"
  ids="$(sql "$ids_sql" | json_ids)"
  if [[ -n "$want" ]]; then
    local want_n
    want_n="$(printf '%s' "$want" | awk -F, '{print NF}')"
    if [[ "$ids" == "$want" && "$n" == "$want_n" ]]; then
      verdict=" | PASS"
    else
      verdict=" | FAIL expected count=$want_n ids=$want"
      FAILED=1
    fi
  fi
  printf 'sql | %s | count=%s | ids=%s%s\n' "$label" "$n" "$ids" "$verdict"
  LAST_IDS="$ids"
}

# /v1/search exists only in a `models` build. Every probe returning 404 means it is not
# registered and the search checks are skipped; any other status, a body without ids,
# or a mix of 404 and 200 fails the run.
SEARCH_404=0
SEARCH_BAD=0
search_case() {
  local label="$1"
  local query="$2"
  local out http body ids
  out="$(search "$query")"
  http="${out##*$'\n'}"
  body="${out%$'\n'*}"
  LAST_IDS=""
  if [[ "$http" == "404" ]]; then
    printf 'search | %s | HTTP 404\n' "$label"
    SEARCH_404=$((SEARCH_404 + 1))
    return
  fi
  if [[ "$http" != "200" ]]; then
    printf 'search | %s | FAIL HTTP %s: %s\n' "$label" "$http" "${body:0:200}"
    SEARCH_BAD=$((SEARCH_BAD + 1))
    return
  fi
  if ! ids="$(printf '%s' "$body" | json_search_ids)"; then
    printf 'search | %s | FAIL %s: %s\n' "$label" "$ids" "${body:0:200}"
    SEARCH_BAD=$((SEARCH_BAD + 1))
    return
  fi
  printf 'search | %s | ids=%s\n' "$label" "$ids"
  LAST_IDS="$ids"
}

# Each pair (`AND NOT` vs `-`) must return the same non-empty ids.
compare() {
  local label="$1"
  local left="$2"
  local right="$3"
  if [[ "$left" == "$right" && -n "$left" && "$left" != "0" ]]; then
    printf 'compare | %s | MATCH %s\n' "$label" "$left"
  else
    printf 'compare | %s | MISMATCH %s vs %s\n' "$label" "${left:-<none>}" "${right:-<none>}"
    FAILED=1
  fi
}

sql_case 'dolphins AND NOT furiously' 'dolphins AND NOT furiously' comment '1,3'
and_not="$LAST_IDS"
sql_case 'dolphins -furiously' 'dolphins -furiously' comment '1,3'
minus="$LAST_IDS"
sql_case 'dolphins NOT furiously' 'dolphins NOT furiously' comment
sql_case 'dolphins AND -furiously' 'dolphins AND -furiously' comment '1,3'
sql_case 'dolphins AND (NOT furiously)' 'dolphins AND (NOT furiously)' comment '1,3'
paren="$LAST_IDS"
sql_case 'comment:(dolphins OR pearls) AND NOT furiously' 'comment:(dolphins OR pearls) AND NOT furiously' comment '1,3,5'
grouped_and_not="$LAST_IDS"
sql_case 'comment:(dolphins OR pearls) -furiously' 'comment:(dolphins OR pearls) -furiously' comment '1,3,5'
grouped_minus="$LAST_IDS"
sql_case 'title:(spice OR runtime) AND NOT draft' 'title:(spice OR runtime) AND NOT draft' title '1,3,6'
doc_and_not="$LAST_IDS"
sql_case 'title:(spice OR runtime) -draft' 'title:(spice OR runtime) -draft' title '1,3,6'
doc_minus="$LAST_IDS"
sql_case 'NOT furiously' 'NOT furiously' comment '1,3,5'
leading_not="$LAST_IDS"
sql_case '-furiously' '-furiously' comment '1,3,5'
leading_minus="$LAST_IDS"

search_case 'dolphins AND NOT furiously' 'dolphins AND NOT furiously'
search_and_not="$LAST_IDS"
search_case 'dolphins -furiously' 'dolphins -furiously'
search_minus="$LAST_IDS"
search_case 'title:(spice OR runtime) AND NOT draft' 'title:(spice OR runtime) AND NOT draft'
search_doc_and_not="$LAST_IDS"
search_case 'title:(spice OR runtime) -draft' 'title:(spice OR runtime) -draft'
search_doc_minus="$LAST_IDS"

compare 'sql dolphins AND NOT vs -' "$and_not" "$minus"
compare 'sql dolphins AND (NOT) vs -' "$paren" "$minus"
compare 'sql grouped OR AND NOT vs -' "$grouped_and_not" "$grouped_minus"
compare 'sql documented title AND NOT vs -' "$doc_and_not" "$doc_minus"
compare 'sql leading NOT vs -' "$leading_not" "$leading_minus"
if (( SEARCH_BAD > 0 )); then
  echo "search | FAIL: ${SEARCH_BAD} /v1/search probe(s) returned an error or a body without ids"
  FAILED=1
elif (( SEARCH_404 == 4 )); then
  echo "search | skipped: POST /v1/search is not registered (it needs the models feature)"
elif (( SEARCH_404 > 0 )); then
  echo "search | FAIL: ${SEARCH_404} of 4 /v1/search probes returned 404 and the rest did not"
  FAILED=1
else
  # `dolphins` and `furiously` occur only in `comment`, so /v1/search must return the rows
  # text_search returned for the same query, which were checked against the fixture.
  compare 'search dolphins AND NOT vs -' "$search_and_not" "$search_minus"
  compare 'search dolphins AND NOT vs text_search' "$search_and_not" "$and_not"
  compare 'search documented title AND NOT vs -' "$search_doc_and_not" "$search_doc_minus"
fi

if [[ $FAILED != 0 ]]; then
  echo "result | FAIL"
  exit 1
fi
echo "result | PASS"
