#!/usr/bin/env bash
# Drive real `spiced` processes to prove two search contracts:
#   1. `POST /v1/search` returns `limit` rows for every limit in 1..=10000 (no silent 1000 cap).
#   2. Ties at a search's limit cutoff are broken by primary key, so the same build and data return
#      the same rows on every fresh start (text_search, rrf over text_search, /v1/search).
#
# usage: verify-search-limit-and-ties.sh <path/to/spiced> [starts]   (default starts: 6)
# env:   HTTP_PORT (default 18593; flight/metrics use +1/+2), KEEP=1 keeps the work directories,
#        DATASET_FROM (default s3://spice-datasets-gjezag77s0hu/tpch/supplier/, public, 10,000 rows).
set -euo pipefail

SPICED=${1:?usage: $0 <path/to/spiced> [starts]}
STARTS=${2:-6}
HTTP_PORT=${HTTP_PORT:-18593}
FLIGHT_PORT=$((HTTP_PORT + 1))
METRICS_PORT=$((HTTP_PORT + 2))
BASE="http://127.0.0.1:${HTTP_PORT}"
DATASET_FROM=${DATASET_FROM:-s3://spice-datasets-gjezag77s0hu/tpch/supplier/}
SPICED=$(readlink -f "$SPICED")

if curl -s -o /dev/null -m 2 "$BASE/health"; then
  echo "something already answers on $BASE; set HTTP_PORT to a free port" >&2
  exit 1
fi

echo "git_head=$(git rev-parse HEAD 2>/dev/null || echo n/a)"
echo "binary=$SPICED version=$("$SPICED" --version 2>&1 | head -1)"
echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ) starts=$STARTS dataset=$DATASET_FROM"

PID=""
WORK=""
cleanup() {
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    kill "$PID" 2>/dev/null || true
    for _ in $(seq 1 60); do kill -0 "$PID" 2>/dev/null || break; sleep 0.5; done
    kill -9 "$PID" 2>/dev/null || true
  fi
  if [ -n "$WORK" ] && [ "${KEEP:-0}" != 1 ]; then rm -rf "$WORK"; fi
}
trap cleanup EXIT

die() { echo "FAILED: $*" >&2; exit 1; }
sql() { # sql <query> -> JSON rows; exits non-zero on an HTTP or SQL error
  local out code
  out=$(mktemp)
  code=$(curl -s -m 300 -o "$out" -w '%{http_code}' "$BASE/v1/sql" -H 'Accept: application/json' -H 'Content-Type: text/plain' --data-binary "$1")
  if [ "$code" != 200 ]; then echo "sql $code: $1: $(head -c 300 "$out")" >&2; rm -f "$out"; return 1; fi
  cat "$out"; rm -f "$out"
}
ids() { # ids <query> -> comma-separated s_suppkey in the returned order; non-zero on error
  local rows
  rows=$(sql "$1") || return 1
  python3 -c 'import sys,json
d=sys.argv[1]
try: print(",".join(str(r["s_suppkey"]) for r in json.loads(d)))
except Exception:
    sys.stderr.write("unexpected SQL response: "+d[:300]+"\n"); sys.exit(1)' "$rows"
}
search() { # search <json body> -> "<http status> <result count> <sorted ids or error>"
  local out code
  out=$(mktemp)
  code=$(curl -s -m 300 -o "$out" -w '%{http_code}' "$BASE/v1/search" -H 'Content-Type: application/json' -d "$1")
  python3 - "$code" "$out" <<'PY'
import sys, json
code, path = sys.argv[1], sys.argv[2]
d = open(path).read()
try:
    j = json.loads(d)
    rs = j["results"]
    keys = sorted(r["data"].get("s_suppkey") if isinstance(r.get("data"), dict) and "s_suppkey" in r["data"] else r.get("primary_key", {}).get("s_suppkey") for r in rs)
    print(code, len(rs), ",".join(str(k) for k in keys) if len(rs) <= 20 else "")
except Exception:
    print(code, "-", d[:300].replace("\n", " "))
PY
  rm -f "$out"
}

declare -A SEEN
for run in $(seq 1 "$STARTS"); do
  WORK=$(mktemp -d)
  cat > "$WORK/spicepod.yaml" <<YAML
version: v1
kind: Spicepod
name: verify-search-limit-and-ties
runtime:
  caching:
    sql_results: { enabled: false }
    search_results: { enabled: false }
embeddings:
  - name: potion
    from: model2vec:minishlab/potion-base-8M
datasets:
  - from: ${DATASET_FROM}
    name: supplier
    params: { file_format: parquet }
    acceleration: { enabled: true, engine: cayenne, mode: file, refresh_mode: full, primary_key: s_suppkey }
    columns:
      - name: s_comment
        full_text_search:
          enabled: true
          index_store: file
          row_id: [s_suppkey]
        embeddings:
          - from: potion
            row_id: [s_suppkey]
YAML
  (cd "$WORK" && exec "$SPICED" --http "127.0.0.1:${HTTP_PORT}" --flight "127.0.0.1:${FLIGHT_PORT}" --metrics "127.0.0.1:${METRICS_PORT}" > "$WORK/spiced.log" 2>&1) &
  PID=$!
  ready=0
  for _ in $(seq 1 600); do
    kill -0 "$PID" 2>/dev/null || { echo "spiced exited"; tail -20 "$WORK/spiced.log"; exit 1; }
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/v1/ready")" = 200 ] && { ready=1; break; }
    sleep 1
  done
  [ "$ready" = 1 ] || { echo "spiced not ready"; tail -20 "$WORK/spiced.log"; exit 1; }

  n3=$(ids "SELECT s_suppkey FROM text_search(supplier, 'notornis', s_comment, 5) ORDER BY _score DESC, s_suppkey") || die text_search
  n3_unordered=$(ids "SELECT s_suppkey FROM text_search(supplier, 'notornis', s_comment, 5)") || die text_search
  rrf_count=$(sql "SELECT count(*) AS c FROM rrf(vector_search(supplier, 'furious dolphins', 50), text_search(supplier, 'dolphins', s_comment, 50))") || die rrf count
  rrf_top=$(ids "SELECT s_suppkey FROM rrf(vector_search(supplier, 'furious dolphins', 50), text_search(supplier, 'dolphins', s_comment, 50), limit => 20)") || die rrf
  http5=$(search '{"datasets":["supplier"],"text":"notornis","limit":5}')
  echo "start=$run text_search_notornis_5=[$n3] in_index_order=[$n3_unordered]"
  echo "start=$run rrf_50x50_count=$rrf_count rrf_top20=[$rrf_top]"
  echo "start=$run v1_search_notornis_5=[$http5]"
  SEEN[n3]+="$n3|"; SEEN[n3o]+="$n3_unordered|"; SEEN[rrfc]+="$rrf_count|"; SEEN[rrft]+="$rrf_top|"; SEEN[http]+="$http5|"

  if [ "$run" = 1 ]; then
    for l in 999 1000 1001 5000 10000 10001; do
      echo "start=1 v1_search_limit=$l -> $(search "{\"datasets\":[\"supplier\"],\"text\":\"dolphins\",\"limit\":$l}")"
    done
    for l in 1001 5000 10000; do
      echo "start=1 v1_search_limit=$l text_only_query='regular' -> $(search "{\"datasets\":[\"supplier\"],\"text\":\"regular\",\"limit\":$l}")"
      vs=$(sql "SELECT count(*) AS c FROM vector_search(supplier, 'dolphins', $l)") || die vector_search
      echo "start=1 sql_vector_search_limit=$l -> $vs"
    done
  fi
  cleanup
  PID=""; WORK=""
done

distinct() { tr '|' '\n' <<<"$1" | sed '/^$/d' | sort -u | wc -l; }
echo "summary distinct_results_over_${STARTS}_starts: text_search_notornis_5=$(distinct "${SEEN[n3]}") in_index_order=$(distinct "${SEEN[n3o]}") rrf_count=$(distinct "${SEEN[rrfc]}") rrf_top20=$(distinct "${SEEN[rrft]}") v1_search_notornis_5=$(distinct "${SEEN[http]}")"
