#!/usr/bin/env bash
# Drive text_search and POST /v1/search AND NOT queries on a real spiced.
# usage: [SEARCH=require|skip] verify-fts-and-not.sh <spiced-binary> | --url http://host:port
set -euo pipefail
# A caller's CDPATH would make cd print the directory it enters, into the paths this
# helper takes from $(cd ... && pwd).
unset CDPATH

SEARCH="${SEARCH:-require}"
case "$SEARCH" in
  require | skip) ;;
  *) echo "SEARCH must be require or skip, not '${SEARCH}'"; exit 2 ;;
esac
# python3 builds request bodies and reads answers, and where /proc exists (Linux) it finds
# which process holds HTTP_ADDR; without /proc, lsof does.
command -v python3 >/dev/null 2>&1 || { echo "missing command: python3 (needed to build requests and read answers)"; exit 2; }

# The integer COLUMN of a /v1/sql answer: of its one row (mode `one`) or of every row,
# joined by commas (mode `all`). Prints `error: ...` instead when the body is not a
# list of row objects each with an integer COLUMN (an error object from spiced, a
# string id, not JSON), or, for `one`, not exactly one row.
json_rows() {
  python3 -c '
import json, sys
column, mode = sys.argv[1], sys.argv[2]
raw = sys.stdin.read()
try:
    rows = json.loads(raw)
except ValueError:
    print("error: not JSON: " + " ".join(raw.split())[:160]); sys.exit(0)
def is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)
if (not isinstance(rows, list)
        or not all(isinstance(r, dict) and is_int(r.get(column)) for r in rows)
        or (mode == "one" and len(rows) != 1)):
    print("error: " + " ".join(json.dumps(rows).split())[:160]); sys.exit(0)
print(",".join(str(r[column]) for r in rows))
' "$1" "$2"
}

# Runs SQL and prints the integer COLUMN of its answer (json_rows MODE), or
# `error: ...` when the request fails, the answer is not a whole HTTP 200, or its rows
# are not as json_rows requires.
sql_rows() {
  local q="$1" column="$2" mode="$3" out rc=0
  out="$(sql "$q")" || rc=$?
  if (( rc != 0 )); then
    echo "error: the request failed (curl exit $rc)"
    return 0
  fi
  local code="${out##*$'\n'}" body="${out%$'\n'*}"
  if [[ "$code" != "200" ]]; then
    echo "error: HTTP $code: $(printf '%s' "$body" | tr -s '[:space:]' ' ' | cut -c1-160)"
    return 0
  fi
  printf '%s' "$body" | json_rows "$column" "$mode"
}

# Sorted ids from a /v1/search body, one per result, duplicates kept. Each result
# carries `id` in `primary_key` (the FTS `row_id`) or in `data` (`additional_columns`).
# Exits non-zero, printing the reason, when the body is not a results list or a result
# has no integer id.
json_search_ids() {
  python3 -c '
import json,sys
try:
    d=json.loads(sys.stdin.read())
except json.JSONDecodeError:
    print("body is not JSON"); raise SystemExit(1)
if not isinstance(d, dict) or not isinstance(d.get("results"), list):
    print("body has no results list"); raise SystemExit(1)
ids=[]
for r in d["results"]:
    found=False
    for k in ("primary_key", "data"):
        if isinstance(r, dict) and isinstance(r.get(k), dict) and "id" in r[k]:
            v=r[k]["id"]; found=True; break
    if not found:
        print("a result has no id"); raise SystemExit(1)
    if type(v) is not int:
        print(f"a result id is not an integer: {v!r}"); raise SystemExit(1)
    ids.append(v)
print(",".join(str(i) for i in sorted(ids)))
'
}

# The body of a /v1/sql answer, then a line with its HTTP status.
sql() {
  local q="$1"
  curl -q --noproxy '*' -sS --max-time 30 -X POST "$URL/v1/sql" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    -w '\n%{http_code}' \
    --data-binary "$(python3 -c 'import json,sys; print(json.dumps({"sql": sys.argv[1]}))' "$q")"
}

search() {
  local text="$1"
  local body
  body="$(python3 -c 'import json,sys; print(json.dumps({"text": sys.argv[1], "datasets": ["docs"], "limit": 100, "additional_columns": ["id"]}))' "$text")"
  curl -q --noproxy '*' -sS --max-time 30 -X POST "$URL/v1/search" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    -w '\n%{http_code}' \
    --data-binary "$body"
}

# Whether PID holds the listening TCP socket on ADDR (IPv4:port). While it does, no
# other process accepts connections to ADDR, so an answer from ADDR came from PID.
owns_listener() {
  local pid="$1" addr="$2"
  if [[ -d /proc/self ]]; then
    python3 - "$pid" "${addr%:*}" "${addr##*:}" <<'PY'
import os, socket, sys
pid, ip, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
# /proc/net/tcp prints the local address as a host-order u32 and the port, in hex.
want = "%08X:%04X" % (int.from_bytes(socket.inet_aton(ip), sys.byteorder), port)
inodes = set()
with open("/proc/net/tcp") as f:
    next(f)
    for line in f:
        fields = line.split()
        if fields[1] == want and fields[3] == "0A":
            inodes.add("socket:[%s]" % fields[9])
fds = "/proc/%s/fd" % pid
try:
    names = os.listdir(fds)
except OSError:
    sys.exit(1)
for name in names:
    try:
        if os.readlink(os.path.join(fds, name)) in inodes:
            sys.exit(0)
    except OSError:
        pass
sys.exit(1)
PY
  else
    [[ "$(lsof -a -nP -p "$pid" -iTCP@"$addr" -sTCP:LISTEN -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1)" == "$addr" ]]
  fi
}

# HTTP_ADDR as owns_listener reads it: one IPv4 address and port, not 0.0.0.0, on which
# another process could answer on a more specific address of the same port.
http_addr_ok() {
  [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+:[0-9]+$ && "${1%:*}" != "0.0.0.0" ]]
}

# The absolute path of the existing file $1 names, every symlink resolved: readlink -f
# where it exists (Linux, macOS 12.3 and later), otherwise the same walk by hand. Fails
# when no file is there (a missing directory or file, a dangling link, a link loop).
real_path() {
  local p="$1" t d n=0
  t="$(readlink -f -- "$p" 2>/dev/null || true)"
  if [[ -n "$t" ]]; then
    [[ -e "$t" ]] || return 1
    printf '%s\n' "$t"
    return 0
  fi
  # Each directory is entered with cd -P, so a link in it is followed before a `..` after
  # it applies, as the kernel does; then the last part is followed while it is a link.
  while :; do
    d="$(CDPATH='' cd -P -- "$(dirname -- "$p")" 2>/dev/null && pwd -P)" || return 1
    p="${d%/}/$(basename -- "$p")"
    [[ -L "$p" ]] || break
    (( n < 40 )) || return 1
    n=$((n + 1))
    t="$(readlink -- "$p" 2>/dev/null)" || return 1
    [[ "$t" == /* ]] || t="$d/$t"
    p="$t"
  done
  [[ -e "$p" ]] || return 1
  printf '%s\n' "$p"
}

# Whether the spiced this run started still runs. It is this shell's child, which bash
# lists as a running or stopped job until it reaps it, and until then its pid cannot name
# another process. Call it from this shell, not a subshell, which lists its own children.
spiced_running() {
  local p
  [[ -n "$PID" ]] || return 1
  for p in $(jobs -rp) $(jobs -sp); do [[ "$p" != "$PID" ]] || return 0; done
  return 1
}

URL=""
PID=""
# Set once spiced is started, and once the run has passed every check; the EXIT trap
# keeps the work directory of a run that started spiced and did not pass.
SPICED_STARTED=""
RUN_DONE=0
if [[ "${1:-}" == "--url" ]]; then
  URL="${2:?--url needs a value}"
else
  given="${1:?usage: $0 <spiced-binary> | --url http://host:port}"
  SPICED="$(real_path "$given")" && [[ -f "$SPICED" && -x "$SPICED" ]] || { echo "spiced binary '$given' is not an executable file"; exit 2; }
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18493}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15493}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19493}"
  OWN_WORK_DIR=0
  # TERM, then KILL 10 s later if it still runs, each only while spiced_running. Once that
  # is false bash has reaped it, so nothing is left to wait for.
  stop_spiced() {
    local deadline
    kill "$PID" 2>/dev/null || true
    deadline=$((SECONDS + 10))
    while (( SECONDS < deadline )) && spiced_running; do sleep 0.1; done
    if spiced_running; then
      kill -KILL "$PID" 2>/dev/null || true
      deadline=$((SECONDS + 5))
      while (( SECONDS < deadline )) && spiced_running; do sleep 0.1; done
    fi
    if spiced_running; then
      echo "warning: spiced pid $PID still runs after TERM and KILL, so $WORK_DIR stays; check it with ps -p $PID" >&2
      return 1
    fi
  }
  cleanup() {
    local status=$?
    # A signal now must not end cleanup before it stops spiced. It is ignored (''), not
    # handled, so the commands cleanup runs ignore it too: a signal to the whole process
    # group (Ctrl-C, timeout) cannot kill one of them.
    trap '' TERM INT
    if spiced_running; then
      # A spiced left running fails the run, even one that passed: its pid and port stay held.
      stop_spiced || exit "$(( status == 0 ? 1 : status ))"
    fi
    # A run that started spiced and did not pass keeps the work directory its errors name,
    # as KEEP=1 does; RUN_DONE, not only the status, because bash 3.2 runs this trap with
    # status 0 when a signal ends the run. A refusal before spiced started keeps nothing.
    if [[ "$OWN_WORK_DIR" == 1 ]]; then
      if [[ "${KEEP:-0}" == 1 ]] || { [[ -n "$SPICED_STARTED" ]] && ! (( status == 0 && RUN_DONE == 1 )); }; then
        echo "kept $WORK_DIR" >&2
      else
        rm -rf "$WORK_DIR"
      fi
    fi
    # bash 3.2 runs this trap with status 0, and exits 0, when an unbound variable (set -u)
    # ends the shell under set -e. So a status of 0 before the run reached its end
    # (RUN_DONE) fails it, with the status of a signal this shell took, if any.
    (( status != 0 || RUN_DONE == 1 )) || exit "${SIGNAL_STATUS:-1}"
  }
  trap cleanup EXIT
  # A signal exits through the EXIT trap with its own status (without a trap, bash 3.2 runs
  # that trap with status 0), first ignoring any further signal, which could end the trap
  # before it stops spiced. From starting spiced until PID is set (HOLD), it only records
  # the signal, which is then acted on.
  HOLD="" HELD="" SIGNAL_STATUS=""
  on_signal() {
    if [[ -n "$HOLD" ]]; then HELD="$1"; return 0; fi
    local f
    # A cleanup already running finishes.
    for f in "${FUNCNAME[@]}"; do [[ "$f" != cleanup ]] || return 0; done
    trap '' TERM INT
    SIGNAL_STATUS="$1"
    exit "$1"
  }
  trap 'on_signal 143' TERM; trap 'on_signal 130' INT
  # The work directory is made once the traps are in place, so a failure from here on removes
  # it; a signal while mktemp runs is held until OWN_WORK_DIR records whose it is, and acted
  # on before a failed mktemp is reported. mktemp itself ignores one sent to the whole process
  # group: killed after making the directory and before printing its name, it would leave a
  # directory no one removes.
  if [[ -z "${WORK_DIR:-}" ]]; then
    HOLD=1
    WORK_DIR="$(trap '' TERM INT; mktemp -d /tmp/verify-fts-and-not-XXXX)" || WORK_DIR=""
    [[ -z "$WORK_DIR" ]] || OWN_WORK_DIR=1
    HOLD=""
    [[ -z "$HELD" ]] || on_signal "$HELD"
    [[ -n "$WORK_DIR" ]] || { echo "cannot create a work directory in /tmp (mktemp failed); check that /tmp is writable"; exit 2; }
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
  http_addr_ok "$HTTP_ADDR" || { echo "HTTP_ADDR must be one IPv4 address and port, such as 127.0.0.1:18493, not $HTTP_ADDR"; exit 2; }
  [[ -d /proc/self ]] || command -v lsof >/dev/null 2>&1 || { echo "missing command: lsof (needed without /proc to check which process holds HTTP_ADDR)"; exit 2; }
  if curl -q --noproxy '*' -s -o /dev/null --max-time 2 "http://$HTTP_ADDR/v1/ready"; then
    echo "something is already listening on $HTTP_ADDR; stop it or set HTTP_ADDR"; exit 2
  fi
  HOLD=1
  (cd "$WORK_DIR" && exec "$SPICED" --telemetry-enabled=false \
    --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" . \
    > "$WORK_DIR/spiced.log" 2>&1) &
  PID=$!
  SPICED_STARTED=1
  HOLD=""
  [[ -z "$HELD" ]] || on_signal "$HELD"
  URL="http://$HTTP_ADDR"
  echo "binary: $("$SPICED" --version 2>/dev/null | head -1)"
  echo "binary_path: $SPICED"
  # macOS has shasum, and sha256sum only in recent releases.
  echo "binary_sha256: $( { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$SPICED"; else shasum -a 256 "$SPICED"; fi; } | awk '{print $1}')"
  echo "git_head: $(git rev-parse HEAD 2>/dev/null || true)"
  ready=0
  deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    spiced_running || { echo "spiced exited"; tail -n 40 "$WORK_DIR/spiced.log"; exit 1; }
    # Ready only on a whole answer: curl exit 0, HTTP 200, body `ready`.
    if out="$(curl -q --noproxy '*' -s --max-time 2 -w '\n%{http_code}' "$URL/v1/ready")" && [[ "$out" == $'ready\n200' ]]; then ready=1; break; fi
    sleep 1
  done
  [[ $ready == 1 ]] || { echo "not ready after 90s"; tail -n 40 "$WORK_DIR/spiced.log"; exit 1; }
  # Answers count only while this spiced holds the socket: one that lost the bind to
  # another process still runs for about a second, while the other one answers.
  owns_listener "$PID" "$HTTP_ADDR" || { echo "spiced pid $PID does not hold the listening socket on $HTTP_ADDR, so another process answered; stop it or set HTTP_ADDR"; tail -n 40 "$WORK_DIR/spiced.log"; exit 1; }
fi

# FTS is built during dataset load; poll until the known-positive query hits.
indexed=0
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  n="$(sql_rows "SELECT COUNT(*) AS n FROM text_search(docs, 'dolphins', comment)" n one)"
  if [[ "$n" == "3" ]]; then
    indexed=1
    break
  fi
  sleep 1
done
if [[ $indexed != 1 ]]; then
  echo "text_search(docs, 'dolphins', comment) did not return 3 rows: $n"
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
  n="$(sql_rows "$count_sql" n one)"
  ids="$(sql_rows "$ids_sql" id all)"
  if [[ -n "$want" ]]; then
    local want_n
    want_n="$(printf '%s' "$want" | awk -F, '{print NF}')"
    if [[ "$ids" == "$want" && "$n" == "$want_n" ]]; then
      verdict=" | PASS"
    else
      verdict=" | FAIL expected count=$want_n ids=$want"
      FAILED=1
    fi
  elif [[ "$n" == error:* || "$ids" == error:* ]]; then
    # A query printed without expected ids must still answer.
    verdict=" | FAIL"
    FAILED=1
  fi
  printf 'sql | %s | count=%s | ids=%s%s\n' "$label" "$n" "$ids" "$verdict"
  LAST_IDS="$ids"
}

# POST /v1/search is registered only in a `models` build. With SEARCH=require (the
# default) each probe must return exactly the expected ids, and a 404 fails the run;
# SEARCH=skip checks text_search only and says so. /v1/search runs a query once per
# indexed column and merges the hits, so a bare excluded term only excludes rows from
# the column it is applied to: the title probes name `title:draft` to stay on `title`.
search_case() {
  local label="$1"
  local query="$2"
  local want="$3"
  local out http body ids rc=0
  out="$(search "$query")" || rc=$?
  if (( rc != 0 )); then
    printf 'search | %s | FAIL the request failed (curl exit %s)\n' "$label" "$rc"
    FAILED=1
    return
  fi
  http="${out##*$'\n'}"
  body="${out%$'\n'*}"
  if [[ "$http" == "404" ]]; then
    printf 'search | %s | FAIL HTTP 404: POST /v1/search is not registered; build spiced with the models feature, or set SEARCH=skip to check text_search only\n' "$label"
    FAILED=1
    return
  fi
  if [[ "$http" != "200" ]]; then
    printf 'search | %s | FAIL HTTP %s: %s\n' "$label" "$http" "${body:0:200}"
    FAILED=1
    return
  fi
  if ! ids="$(printf '%s' "$body" | json_search_ids)"; then
    printf 'search | %s | FAIL %s: %s\n' "$label" "$ids" "${body:0:200}"
    FAILED=1
    return
  fi
  if [[ "$ids" == "$want" ]]; then
    printf 'search | %s | ids=%s | PASS\n' "$label" "$ids"
  else
    printf 'search | %s | ids=%s | FAIL expected ids=%s\n' "$label" "${ids:-<none>}" "$want"
    FAILED=1
  fi
}

# Each pair (`AND NOT` vs `-`) must return the same non-empty ids.
compare() {
  local label="$1"
  local left="$2"
  local right="$3"
  if [[ "$left" == "$right" && -n "$left" && "$left" != error:* ]]; then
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

compare 'sql dolphins AND NOT vs -' "$and_not" "$minus"
compare 'sql dolphins AND (NOT) vs -' "$paren" "$minus"
compare 'sql grouped OR AND NOT vs -' "$grouped_and_not" "$grouped_minus"
compare 'sql documented title AND NOT vs -' "$doc_and_not" "$doc_minus"
compare 'sql leading NOT vs -' "$leading_not" "$leading_minus"
if [[ "$SEARCH" == "skip" ]]; then
  echo "search | not run (SEARCH=skip): text_search only"
else
  search_case 'dolphins AND NOT furiously' 'dolphins AND NOT furiously' '1,3'
  search_case 'dolphins -furiously' 'dolphins -furiously' '1,3'
  search_case 'title:(spice OR runtime) AND NOT title:draft' 'title:(spice OR runtime) AND NOT title:draft' '1,3,6'
  search_case 'title:(spice OR runtime) -title:draft' 'title:(spice OR runtime) -title:draft' '1,3,6'
fi

if [[ -n "$PID" ]] && ! { spiced_running && owns_listener "$PID" "$HTTP_ADDR"; }; then
  echo "result | FAIL spiced pid $PID exited or released $HTTP_ADDR during the run, so the answers above may not be its own"
  exit 1
fi
if [[ $FAILED != 0 ]]; then
  echo "result | FAIL"
  exit 1
fi
RUN_DONE=1
echo "result | PASS"
