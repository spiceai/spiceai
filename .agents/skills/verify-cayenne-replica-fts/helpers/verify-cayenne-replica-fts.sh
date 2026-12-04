#!/usr/bin/env bash
# Drive text_search and POST /v1/search on a Cayenne object-native writer and replica.
# usage: verify-cayenne-replica-fts.sh <spiced-binary>
set -euo pipefail

json_ids() {
  python3 -c 'import json,sys; rows=json.load(sys.stdin); print(",".join(str(r["id"]) for r in rows) if rows else "")'
}

json_n() {
  python3 -c 'import json,sys; rows=json.load(sys.stdin); print(rows[0]["n"] if rows else "missing")'
}

json_search_len() {
  python3 -c '
import json,sys
raw=sys.stdin.read().strip()
if not raw:
    print("empty")
    raise SystemExit(0)
try:
    d=json.loads(raw)
except json.JSONDecodeError:
    print("non-json")
    raise SystemExit(0)
if isinstance(d, dict) and "results" in d:
    print(len(d["results"]))
else:
    print("non-json")
'
}

# The `id` primary keys of a /v1/search body, sorted and comma-joined, or
# `empty` / `non-json` when the body has no results to read.
json_search_ids() {
  python3 -c '
import json,sys
raw=sys.stdin.read().strip()
if not raw:
    print("empty")
    raise SystemExit(0)
try:
    d=json.loads(raw)
except json.JSONDecodeError:
    print("non-json")
    raise SystemExit(0)
if not (isinstance(d, dict) and isinstance(d.get("results"), list)):
    print("non-json")
    raise SystemExit(0)
try:
    ids=sorted(int((r.get("primary_key") or {}).get("id", (r.get("data") or {}).get("id"))) for r in d["results"])
except (TypeError, ValueError, AttributeError):
    print("unreadable")
    raise SystemExit(0)
print(",".join(str(i) for i in ids))
'
}

MISMATCHES=0

# Records a mismatch between what a checkpoint saw and what it expected.
expect_eq() {
  local label="$1" what="$2" got="$3" want="$4"
  if [[ "$got" != "$want" ]]; then
    printf 'MISMATCH | %s | %s: got %s, want %s\n' "$label" "$what" "$got" "$want"
    MISMATCHES=$((MISMATCHES + 1))
  fi
}

sql() {
  local url="$1"
  local q="$2"
  curl -sS --max-time 30 -X POST "$url/v1/sql" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    --data-binary "$(python3 -c 'import json,sys; print(json.dumps({"sql": sys.argv[1]}))' "$q")"
}

search() {
  local url="$1"
  local text="$2"
  local body
  body="$(python3 -c 'import json,sys; print(json.dumps({"text": sys.argv[1], "datasets": ["d"], "limit": 100, "additional_columns": ["id"]}))' "$text")"
  curl -sS --max-time 30 -X POST "$url/v1/search" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    -w '\n%{http_code}' \
    --data-binary "$body"
}

wait_ready() {
  local url="$1"
  local pid="$2"
  local log="$3"
  local ready=0
  local deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if [[ "$(curl -s --max-time 2 "$url/v1/ready" || true)" == "ready" ]]; then
      ready=1
      break
    fi
    kill -0 "$pid" 2>/dev/null || { echo "spiced exited"; tail -n 80 "$log"; exit 1; }
    sleep 1
  done
  [[ $ready == 1 ]] || { echo "not ready after 120s at $url"; tail -n 80 "$log"; exit 1; }
}

# Prints what the writer and replica answer, and records a mismatch for each
# value that differs from the phase's expected row count and `apple` ids.
checkpoint() {
  local label="$1"
  local writer_url="$2"
  local replica_url="$3"
  local want_count="$4"
  local want_ids="$5"
  local writer_count writer_ids replica_count replica_ids replica_search replica_search_ids replica_http body
  writer_count="$(sql "$writer_url" "SELECT COUNT(*) AS n FROM d" | json_n)"
  writer_ids="$(sql "$writer_url" "SELECT id FROM text_search(d, 'apple', body) ORDER BY id" | json_ids)"
  replica_count="$(sql "$replica_url" "SELECT COUNT(*) AS n FROM d" | json_n)"
  replica_ids="$(sql "$replica_url" "SELECT id FROM text_search(d, 'apple', body) ORDER BY id" | json_ids)"
  body="$(search "$replica_url" "apple")"
  replica_http="${body##*$'\n'}"
  replica_search="$(printf '%s' "${body%$'\n'*}" | json_search_len)"
  replica_search_ids="$(printf '%s' "${body%$'\n'*}" | json_search_ids)"
  printf 'checkpoint | %s | writer count=%s ids=%s | replica count=%s ids=%s | replica /v1/search HTTP %s length=%s ids=%s\n' \
    "$label" "$writer_count" "$writer_ids" "$replica_count" "$replica_ids" "$replica_http" "$replica_search" "$replica_search_ids"
  expect_eq "$label" "writer count" "$writer_count" "$want_count"
  expect_eq "$label" "writer text_search ids" "$writer_ids" "$want_ids"
  expect_eq "$label" "replica count" "$replica_count" "$want_count"
  expect_eq "$label" "replica text_search ids" "$replica_ids" "$want_ids"
  expect_eq "$label" "replica /v1/search HTTP" "$replica_http" "200"
  expect_eq "$label" "replica /v1/search ids" "$replica_search_ids" "$want_ids"
}

SPICED="$(realpath "${1:?usage: $0 <spiced-binary>}")"
WRITER_HTTP="${WRITER_HTTP:-127.0.0.1:18501}"
WRITER_FLIGHT="${WRITER_FLIGHT:-127.0.0.1:15501}"
WRITER_METRICS="${WRITER_METRICS:-127.0.0.1:19501}"
REPLICA_HTTP="${REPLICA_HTTP:-127.0.0.1:18502}"
REPLICA_FLIGHT="${REPLICA_FLIGHT:-127.0.0.1:15502}"
REPLICA_METRICS="${REPLICA_METRICS:-127.0.0.1:19502}"
WRITER_PID=""
REPLICA_PID=""
OWN_WORK_DIR=0
if [[ -z "${WORK_DIR:-}" ]]; then
  WORK_DIR="$(mktemp -d /tmp/verify-cayenne-replica-fts-XXXX)"
  OWN_WORK_DIR=1
elif [[ -e "$WORK_DIR" && -n "$(ls -A "$WORK_DIR" 2>/dev/null)" ]]; then
  echo "WORK_DIR $WORK_DIR is not empty; pass an empty or new directory"; exit 2
fi
mkdir -p "$WORK_DIR/writer" "$WORK_DIR/replica" "$WORK_DIR/state"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"
STATE_URL="file://$WORK_DIR/state/"

cat > "$WORK_DIR/docs.csv" <<'CSV'
id,body
1,apple pie
2,banana bread
3,apple tart
4,green apple
5,orange juice
6,pear tart
CSV

python3 - <<PY
from pathlib import Path
work = Path("$WORK_DIR")
csv_path = work / "docs.csv"
state = f"file://{work / 'state'}/"
pod = f"""version: v1
kind: Spicepod
name: verify-cayenne-replica-fts
runtime:
  params:
    cayenne_vnext: enabled
  state:
    location: {state}
datasets:
  - from: file:{csv_path}
    name: d
    params:
      file_format: csv
    acceleration:
      enabled: true
      engine: cayenne
      mode: file
      refresh_mode: full
      primary_key: id
    columns:
      - name: body
        full_text_search:
          enabled: true
          row_id: [id]
"""
for name in ("writer", "replica"):
    (work / name / "spicepod.yaml").write_text(pod)
PY

stop_pid() {
  local pid="$1"
  [[ -n "$pid" ]] || return 0
  kill -0 "$pid" 2>/dev/null || return 0
  kill "$pid" 2>/dev/null || true
  local i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 1
  done
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

cleanup() {
  stop_pid "$REPLICA_PID"
  stop_pid "$WRITER_PID"
  if [[ "$OWN_WORK_DIR" == 1 && "${KEEP:-0}" != 1 ]]; then rm -rf "$WORK_DIR"; fi
}
trap cleanup EXIT

for addr in "$WRITER_HTTP" "$REPLICA_HTTP"; do
  if curl -s -o /dev/null --max-time 2 "http://$addr/v1/ready"; then
    echo "something is already listening on $addr; stop it or set WRITER_HTTP/REPLICA_HTTP"; exit 2
  fi
done

echo "binary: $("$SPICED" --version 2>/dev/null | head -1)"
echo "binary_path: $SPICED"
echo "binary_sha256: $(sha256sum "$SPICED" | awk '{print $1}')"
echo "git_head: $(git rev-parse HEAD 2>/dev/null || true)"
echo "work_dir: $WORK_DIR"

(
  cd "$WORK_DIR/writer" || exit 1
  exec env SPICE_INSTANCE_ID=w "$SPICED" --telemetry-enabled=false \
    --http "$WRITER_HTTP" --flight "$WRITER_FLIGHT" --metrics "$WRITER_METRICS" . \
    > "$WORK_DIR/writer.log" 2>&1
) &
WRITER_PID=$!
wait_ready "http://$WRITER_HTTP" "$WRITER_PID" "$WORK_DIR/writer.log"

(
  cd "$WORK_DIR/replica" || exit 1
  exec env SPICE_INSTANCE_ID=r "$SPICED" --telemetry-enabled=false \
    --http "$REPLICA_HTTP" --flight "$REPLICA_FLIGHT" --metrics "$REPLICA_METRICS" . \
    > "$WORK_DIR/replica.log" 2>&1
) &
REPLICA_PID=$!
wait_ready "http://$REPLICA_HTTP" "$REPLICA_PID" "$WORK_DIR/replica.log"

sleep 5
checkpoint "+5s" "http://$WRITER_HTTP" "http://$REPLICA_HTTP" 6 "1,3,4"

cat > "$WORK_DIR/docs.csv" <<'CSV'
id,body
2,banana bread
3,apple tart
4,green apple
5,orange juice
6,pear tart
7,apple cider
CSV

refresh_http="$(curl -sS --max-time 30 -X POST "http://$WRITER_HTTP/v1/datasets/d/acceleration/refresh" \
  -H 'Content-Type: application/json' -o /dev/null -w '%{http_code}' || echo "000")"
echo "refresh HTTP $refresh_http"
[[ "$refresh_http" == 2* ]] || {
  printf 'MISMATCH | refresh | HTTP %s, want 2xx\n' "$refresh_http"
  MISMATCHES=$((MISMATCHES + 1))
}

sleep 5
checkpoint "after writer refresh +5s" "http://$WRITER_HTTP" "http://$REPLICA_HTTP" 6 "3,4,7"

if (( MISMATCHES > 0 )); then
  echo "result=fail mismatches=$MISMATCHES"
  exit 1
fi
echo "result=pass"
