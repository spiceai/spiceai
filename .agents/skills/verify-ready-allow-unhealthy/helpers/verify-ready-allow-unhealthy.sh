#!/usr/bin/env bash
# Drive a real spiced and poll /v1/ready vs /v1/ready?allow_unhealthy=true.
# Subcommands: seed | launch | doctor | poll | cleanup | compare
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  cat <<'EOF'
verify-ready-allow-unhealthy.sh <seed|launch|doctor|poll|cleanup|compare> [flags]

  seed     --work DIR
  launch   --spiced PATH --work DIR [--http ADDR] [--flight ADDR] [--metrics ADDR]
  doctor   --work DIR --http ADDR [--spiced PATH]
  poll     --work DIR --http ADDR --evidence DIR --label LABEL [--seconds N]
  cleanup  --work DIR
  compare  --trunk-spiced PATH --branch-spiced PATH --evidence DIR [--seconds N]
EOF
}

die() { echo "error: $*" >&2; rollback_launch; unlock_work; exit 1; }

# The children a launch in progress started, one "pid|start time" per line. If the
# launch fails they are stopped, each only while its start time still names it (they
# are this shell's own children, but a reaped pid can be reused).
LAUNCH_CHILDREN=""
LAUNCH_SUBSHELL=""
track_child() {
  local start
  start="$(process_stat_field "$1" 19)"
  LAUNCH_SUBSHELL="$BASH_SUBSHELL"
  LAUNCH_CHILDREN="${LAUNCH_CHILDREN}$1|${start}"$'\n'
}
child_alive() {
  [[ -n "$2" && "$(process_stat_field "$1" 0)" != "Z" && "$(process_stat_field "$1" 19)" == "$2" ]]
}
# Stops what a failed launch started (TERM, then KILL) and removes its run files. A
# child it cannot stop keeps its files, so cleanup can try again. Runs only in the
# shell that launched: a die inside $(...) leaves it to that shell.
rollback_launch() {
  [[ -n "$LAUNCH_CHILDREN" && "$BASH_SUBSHELL" == "$LAUNCH_SUBSHELL" ]] || return 0
  local entry pid start i survived=""
  while IFS= read -r entry; do
    [[ -n "$entry" ]] || continue
    pid="${entry%%|*}"
    start="${entry#*|}"
    child_alive "$pid" "$start" || continue
    kill "$pid" 2>/dev/null || true
    for i in $(seq 1 20); do
      child_alive "$pid" "$start" || break
      sleep 0.25
    done
    if child_alive "$pid" "$start"; then
      kill -KILL "$pid" 2>/dev/null || true
      sleep 0.5
      child_alive "$pid" "$start" && survived="$survived $pid"
    fi
  done <<< "$LAUNCH_CHILDREN"
  LAUNCH_CHILDREN=""
  if [[ -n "$survived" ]]; then
    echo "error: launch could not stop pid(s)$survived; run cleanup --work $WORK" >&2
    return 0
  fi
  rm -f "$(pidfile)" "$(identityfile)" "$WORK/spiced.binary" "$WORK/http.addr" \
    "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK"/source.handshake.*
}
# On every exit: a set -e exit skips die.
release_on_exit() { rollback_launch; unlock_work; }

# launch and cleanup rewrite the run files in WORK, so one at a time per work dir. A
# second one refuses instead of waiting. The lock is a directory, created atomically.
LOCK_DIR=""
LOCK_SUBSHELL=""
lock_work() {
  local lock="$WORK/.helper.lock" holder
  if ! mkdir "$lock" 2>/dev/null; then
    holder="$(cat "$lock/pid" 2>/dev/null || true)"
    die "another launch or cleanup is using $WORK (pid ${holder:-unknown}); if none is running, remove $lock"
  fi
  LOCK_DIR="$lock"
  LOCK_SUBSHELL="$BASH_SUBSHELL"
  echo "$$" > "$lock/pid"
}
# Releases the lock, only from the shell that took it: a die inside $(...) must not
# free a lock its parent still relies on.
unlock_work() {
  [[ -n "$LOCK_DIR" && "$BASH_SUBSHELL" == "$LOCK_SUBSHELL" ]] || return 0
  rm -rf "$LOCK_DIR"
  LOCK_DIR=""
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing command: $1"
}

WORK=""
SPICED=""
HTTP_ADDR=""
FLIGHT_ADDR=""
METRICS_ADDR=""
EVIDENCE=""
LABEL=""
SECONDS_N="60"
TRUNK_SPICED=""
BRANCH_SPICED=""

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --work) WORK="$2"; shift 2 ;;
      --spiced) SPICED="$2"; shift 2 ;;
      --http) HTTP_ADDR="$2"; shift 2 ;;
      --flight) FLIGHT_ADDR="$2"; shift 2 ;;
      --metrics) METRICS_ADDR="$2"; shift 2 ;;
      --evidence) EVIDENCE="$2"; shift 2 ;;
      --label) LABEL="$2"; shift 2 ;;
      --seconds) SECONDS_N="$2"; shift 2 ;;
      --trunk-spiced) TRUNK_SPICED="$2"; shift 2 ;;
      --branch-spiced) BRANCH_SPICED="$2"; shift 2 ;;
      --help|-h) usage; exit 0 ;;
      *) die "unknown flag: $1" ;;
    esac
  done
}

pidfile() { echo "${WORK}/spiced.pid"; }
logfile() { echo "${WORK}/spiced.log"; }
identityfile() { echo "${WORK}/spiced.identity"; }
source_pidfile() { echo "${WORK}/source.pid"; }
source_identityfile() { echo "${WORK}/source.identity"; }
source_portfile() { echo "${WORK}/source.port"; }

write_source_identity() {
  local pid="$1"
  local exe starttime
  exe="$(process_exe "$pid")"
  starttime="$(process_stat_field "$pid" 19)"
  [[ -n "$exe" && -n "$starttime" ]] || die "could not record identity for source pid $pid"
  printf 'pid=%s\nexe=%s\nstarttime=%s\n' "$pid" "$exe" "$starttime" > "$(source_identityfile)"
}

# Whether PID is the source process recorded at launch: the record must name PID, and
# PID's executable and start time must match it.
source_identity_matches() {
  local pid="$1" record rec_pid exe starttime got_exe got_start
  [[ -n "$pid" ]] || return 1
  record="$(cat "$(source_identityfile)" 2>/dev/null || true)"
  rec_pid="$(printf '%s\n' "$record" | awk -F= '/^pid=/{print $2}')"
  exe="$(printf '%s\n' "$record" | awk -F= '/^exe=/{print substr($0,5)}')"
  starttime="$(printf '%s\n' "$record" | awk -F= '/^starttime=/{print $2}')"
  [[ "$rec_pid" == "$pid" && -n "$exe" && -n "$starttime" ]] || return 1
  got_exe="$(process_exe "$pid")"
  got_start="$(process_stat_field "$pid" 19)"
  same_exe "$got_exe" "$exe" && [[ "$got_start" == "$starttime" ]]
}

# Stops PID if CHECK (identity_matches or source_identity_matches) accepts it, checking
# again before SIGKILL, so only a process verified at that moment is signalled.
stop_pid_if_ours() {
  local pid="$1" check="$2"
  [[ -n "$pid" ]] || return 0
  "$check" "$pid" || return 1
  kill "$pid" 2>/dev/null || true
  local i
  for i in $(seq 1 20); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.25
  done
  if kill -0 "$pid" 2>/dev/null && "$check" "$pid"; then
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

write_spicepod() {
  local source_url="$1"
  cat > "$WORK/spicepod.yaml" <<YAML
version: v1
kind: Spicepod
name: verify-ready-allow-unhealthy
datasets:
  - from: file:data/nation.csv
    name: nation
    params:
      file_format: csv
  - from: ${source_url}
    name: missing
    params:
      file_format: csv
      client_timeout: 5
      connect_timeout: 2
    acceleration:
      enabled: true
      engine: cayenne
      mode: memory
      refresh_mode: full
      refresh_retry_enabled: true
YAML
}

start_failing_source() {
  require_cmd python3
  # Files an earlier run left behind name a process this launch did not start: refuse
  # if that source is still running, otherwise clear them before the handshake.
  local old_pid
  old_pid="$(cat "$(source_pidfile)" 2>/dev/null || true)"
  if [[ -n "$old_pid" ]] && source_identity_matches "$old_pid"; then
    die "source already running in $WORK (pid $old_pid); run cleanup first"
  fi
  rm -f "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK"/source.handshake.*
  python3 - "$WORK/data/nation.csv" "$WORK/source.handshake" <<'PY' &
import os, pathlib, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

csv_path, handshake = sys.argv[1], sys.argv[2]
body = pathlib.Path(csv_path).read_bytes()
lock = threading.Lock()
gets = {"n": 0}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("%s\n" % (fmt % args))

    def _ok(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/csv")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()

    def do_HEAD(self):
        self._ok()

    def do_GET(self):
        with lock:
            gets["n"] += 1
            n = gets["n"]
        if n == 1:
            self._ok()
            self.wfile.write(body)
            return
        # Slow-fail so /v1/datasets can observe Refreshing for more than one poll.
        time.sleep(2.5)
        msg = b"source refused after first schema read\n"
        self.send_response(500)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(msg)))
        self.end_headers()
        self.wfile.write(msg)

def publish(path, text):
    # Readers see the whole value or no file.
    pathlib.Path(path + ".tmp").write_text(text, encoding="utf-8")
    os.replace(path + ".tmp", path)

httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
# One record, named by this process's pid: "<pid> <port>".
publish("%s.%d" % (handshake, os.getpid()), "%d %d\n" % (os.getpid(), httpd.server_address[1]))
httpd.serve_forever()
PY
  local py_pid=$!
  track_child "$py_pid"
  local handshake="$WORK/source.handshake.$py_pid"
  local deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    [[ -s "$handshake" ]] && break
    if ! kill -0 "$py_pid" 2>/dev/null; then
      die "source HTTP server exited during start"
    fi
    sleep 0.05
  done
  local src_pid="" src_port=""
  { [[ -s "$handshake" ]] && read -r src_pid src_port < "$handshake"; } || true
  rm -f "$handshake"
  if [[ "$src_pid" != "$py_pid" || ! "$src_port" =~ ^[0-9]+$ ]]; then
    kill "$py_pid" 2>/dev/null || true
    die "source HTTP server (pid $py_pid) did not report its pid and port within 10s (got '${src_pid} ${src_port}')"
  fi
  write_source_identity "$py_pid"
  echo "$py_pid" > "$(source_pidfile)"
  echo "$src_port" > "$(source_portfile)"
  SOURCE_PORT="$src_port"
  echo "source http://127.0.0.1:${src_port} pid=$py_pid"
}

# Index 0 is state; 19 is starttime. Without procfs (macOS), ps(1) gives the state
# and an opaque start-time token in UTC, which is compared only for equality.
process_stat_field() {
  local pid="$1"
  local index="$2"
  if [[ ! -d /proc/self ]]; then
    case "$index" in
      0) LC_ALL=C ps -o stat= -p "$pid" 2>/dev/null | awk 'NF {print substr($1, 1, 1)}' || true ;;
      19) TZ=UTC LC_ALL=C ps -o lstart= -p "$pid" 2>/dev/null | awk 'NF {$1 = $1; print}' || true ;;
    esac
    return 0
  fi
  python3 - "$pid" "$index" <<'PY'
import pathlib, sys
pid = sys.argv[1]
index = int(sys.argv[2])
try:
    text = pathlib.Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
except OSError:
    sys.exit(0)
parts = text.rsplit(")", 1)
if len(parts) != 2:
    sys.exit(0)
fields = parts[1].split()
if index < 0 or index >= len(fields):
    sys.exit(0)
print(fields[index])
PY
}

# Executable path of a live pid: /proc/<pid>/exe, or lsof's `txt` entry without procfs.
process_exe() {
  local pid="$1"
  if [[ -d /proc/self ]]; then
    readlink -f "/proc/${pid}/exe" 2>/dev/null || true
  else
    lsof -a -p "$pid" -d txt -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1 || true
  fi
}

# Whether two executable paths name the same file. lsof reports a running binary by
# whichever of its hard-link names was looked up last, so a path that differs from the
# recorded one can still be the same binary. The start time still has to match.
same_exe() {
  [[ -n "$1" && -n "$2" ]] && { [[ "$1" == "$2" ]] || [[ "$1" -ef "$2" ]]; }
}

# Records PID as the spiced launched from EXE. Right after the fork PID may still be
# the shell that is about to exec EXE, so the record names EXE, not what PID runs now;
# the start time is the fork's and does not change at exec.
write_identity() {
  local pid="$1" exe="$2" starttime
  starttime="$(process_stat_field "$pid" 19)"
  [[ -n "$exe" && -n "$starttime" ]] || die "could not record identity for pid $pid"
  printf 'pid=%s\nexe=%s\nstarttime=%s\n' "$pid" "$exe" "$starttime" > "$(identityfile)"
}

# Whether PID is the spiced recorded at launch: the record must name PID, and PID's
# executable and start time must match it. On a match, MATCHED_EXE is PID's executable.
identity_matches() {
  local pid="$1" record rec_pid exe starttime got_exe got_start
  [[ -n "$pid" ]] || return 1
  record="$(cat "$(identityfile)" 2>/dev/null || true)"
  rec_pid="$(printf '%s\n' "$record" | awk -F= '/^pid=/{print $2}')"
  exe="$(printf '%s\n' "$record" | awk -F= '/^exe=/{print substr($0,5)}')"
  starttime="$(printf '%s\n' "$record" | awk -F= '/^starttime=/{print $2}')"
  [[ "$rec_pid" == "$pid" && -n "$exe" && -n "$starttime" ]] || return 1
  got_exe="$(process_exe "$pid")"
  got_start="$(process_stat_field "$pid" 19)"
  same_exe "$got_exe" "$exe" && [[ "$got_start" == "$starttime" ]] || return 1
  MATCHED_EXE="$got_exe"
}

http_code() {
  local url="$1"
  curl -sS -o /dev/null -w '%{http_code}' --max-time 2 "$url" || echo "000"
}

http_body() {
  local url="$1"
  curl -sS --max-time 2 "$url" || true
}

dataset_status() {
  local json="$1"
  local name="$2"
  python3 - "$json" "$name" <<'PY'
import json, sys
raw, name = sys.argv[1], sys.argv[2]
try:
    data = json.loads(raw)
except json.JSONDecodeError:
    print("unreadable")
    sys.exit(0)
rows = data if isinstance(data, list) else data.get("datasets") or data.get("data") or []
if not isinstance(rows, list):
    print("unreadable")
    sys.exit(0)
for row in rows:
    if not isinstance(row, dict):
        continue
    n = row.get("name") or row.get("dataset")
    if n == name:
        print(row.get("status") or row.get("state") or "unknown")
        sys.exit(0)
print("absent")
PY
}

cmd_seed() {
  parse_args "$@"
  [[ -n "$WORK" ]] || die "seed needs --work"
  mkdir -p "$WORK/data"
  WORK="$(cd "$WORK" && pwd)"
  cat > "$WORK/data/nation.csv" <<'CSV'
n_nationkey,n_name,n_regionkey
0,ALGERIA,0
1,ARGENTINA,1
CSV
  write_spicepod "http://127.0.0.1:9/nation.csv"
  echo "seeded $WORK"
}

cmd_launch() {
  parse_args "$@"
  require_cmd curl
  [[ -n "$SPICED" && -n "$WORK" ]] || die "launch needs --spiced and --work"
  [[ -f "$WORK/spicepod.yaml" ]] || die "seed $WORK first"
  SPICED="$(cd "$(dirname "$SPICED")" && pwd)/$(basename "$SPICED")"
  [[ -x "$SPICED" ]] || die "not executable: $SPICED"
  WORK="$(cd "$WORK" && pwd)"
  lock_work
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18490}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15451}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19490}"
  # spiced logs the address it binds as IPv4:port; launch waits for that line.
  [[ "$HTTP_ADDR" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}:[0-9]+$ ]] || \
    die "--http must be an IPv4 address and port, such as 127.0.0.1:18490, not $HTTP_ADDR"

  if [[ -f "$(pidfile)" ]] && identity_matches "$(cat "$(pidfile)" 2>/dev/null || true)"; then
    die "already running in $WORK (pid $(cat "$(pidfile)"))"
  fi
  if curl -s -o /dev/null --max-time 2 "http://${HTTP_ADDR}/health"; then
    die "something is already listening on $HTTP_ADDR"
  fi

  start_failing_source
  write_spicepod "http://127.0.0.1:${SOURCE_PORT}/nation.csv"

  local log
  log="$(logfile)"
  # runtime-http logs the bind at info; a caller's SPICED_LOG must not hide it.
  (cd "$WORK" && { [[ -z "${SPICED_LOG:-}" ]] || export SPICED_LOG="$SPICED_LOG,runtime::http=info"; } \
    && exec "$SPICED" --telemetry-enabled=false \
    --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" . \
    > "$log" 2>&1) &
  local pid=$!
  track_child "$pid"
  # The identity first: a pid file always has a record to check it against.
  write_identity "$pid" "$SPICED"
  echo "$pid" > "$(pidfile)"
  echo "$SPICED" > "$WORK/spiced.binary"
  echo "$HTTP_ADDR" > "$WORK/http.addr"
  local bound="HTTP listening on ${HTTP_ADDR//./\\.}([^0-9]|\$)"

  local deadline=$((SECONDS + 90))
  local health=""
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -n 40 "$log" >&2
      die "spiced exited during launch"
    fi
    # Only after spiced logged binding the address: until then /health could be
    # answered by another process on that port.
    if grep -qE "$bound" "$log"; then
      health="$(http_code "http://${HTTP_ADDR}/health")"
    fi
    if [[ "$health" == "200" ]]; then
      # By now the child has exec'd: it must run the binary asked for.
      identity_matches "$pid" || \
        die "pid $pid answers /health but runs $(process_exe "$pid"), not $SPICED"
      echo "launched pid=$pid health=200 http=$HTTP_ADDR"
      LAUNCH_CHILDREN=""
      unlock_work
      return 0
    fi
    sleep 0.5
  done
  tail -n 40 "$log" >&2
  grep -qE "$bound" "$log" || die "spiced did not log binding $HTTP_ADDR within 90s"
  die "GET /health on $HTTP_ADDR never answered 200 within 90s (last=$health)"
}

# The address launch gave spiced, which spiced logged binding. doctor and poll accept
# only that address, and check the recorded spiced before and after their requests:
# while it runs it holds the port, so the answers came from it.
require_launched_endpoint() {
  local recorded
  recorded="$(cat "$WORK/http.addr" 2>/dev/null || true)"
  [[ -n "$recorded" ]] || die "no recorded HTTP address in $WORK; launch first"
  [[ "$HTTP_ADDR" == "$recorded" ]] || die "spiced in $WORK was launched on $recorded, not $HTTP_ADDR"
}

cmd_doctor() {
  parse_args "$@"
  require_cmd curl
  [[ -n "$WORK" && -n "$HTTP_ADDR" ]] || die "doctor needs --work and --http"
  WORK="$(cd "$WORK" && pwd)"
  require_launched_endpoint
  local pid
  pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  identity_matches "$pid" || die "identity does not match pid in $WORK"
  if [[ -n "$SPICED" ]]; then
    # Compare with the executable of the process just verified, not a second read of
    # the identity file.
    SPICED="$(cd "$(dirname "$SPICED")" && pwd)/$(basename "$SPICED")"
    local want
    want="$(readlink -f "$SPICED")"
    same_exe "$MATCHED_EXE" "$want" || die "pid $pid runs $MATCHED_EXE, not $want"
  fi
  local health ready
  health="$(http_code "http://${HTTP_ADDR}/health")"
  [[ "$health" == "200" ]] || die "GET /health -> $health"
  ready="$(http_code "http://${HTTP_ADDR}/v1/ready")"
  local datasets
  datasets="$(http_body "http://${HTTP_ADDR}/v1/datasets?status=true")"
  local nation missing
  nation="$(dataset_status "$datasets" nation)"
  missing="$(dataset_status "$datasets" missing)"
  [[ "$nation" != "absent" && "$nation" != "unreadable" ]] || die "nation not listed ($nation)"
  [[ "$missing" != "absent" && "$missing" != "unreadable" ]] || die "missing not listed ($missing)"
  identity_matches "$pid" || die "spiced pid $pid exited or changed while doctor ran"
  echo "doctor ok health=$health ready=$ready nation=$nation missing=$missing"
}

cmd_poll() {
  parse_args "$@"
  require_cmd curl
  [[ -n "$WORK" && -n "$HTTP_ADDR" && -n "$EVIDENCE" && -n "$LABEL" ]] || \
    die "poll needs --work --http --evidence --label"
  WORK="$(cd "$WORK" && pwd)"
  require_launched_endpoint
  local poll_pid
  poll_pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  identity_matches "$poll_pid" || die "identity does not match pid in $WORK"
  mkdir -p "$EVIDENCE/$LABEL"
  local dest="$EVIDENCE/$LABEL"
  dest="$(cd "$dest" && pwd)"
  cp "$WORK/spicepod.yaml" "$dest/spicepod.yaml"
  mkdir -p "$dest/data"
  cp "$WORK/data/"* "$dest/data/"
  if [[ -f "$(logfile)" ]]; then
    cp "$(logfile)" "$dest/spiced.log.start" || true
  fi

  local sha="" repo=""
  repo="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel 2>/dev/null || true)"
  if [[ -n "$repo" ]]; then
    sha="$(git -C "$repo" rev-parse HEAD 2>/dev/null || true)"
  fi
  local version=""
  if [[ -f "$WORK/spiced.binary" ]]; then
    version="$("$(cat "$WORK/spiced.binary")" --version 2>/dev/null | head -1 || true)"
  fi

  echo "unix,plain,allow_unhealthy,nation,missing" > "$dest/poll.csv"
  local prev_allow=""
  local flips=0
  local samples=0
  local allow_200=0
  local allow_503=0
  local plain_200=0
  local plain_503=0
  local deadline=$((SECONDS + SECONDS_N))
  while (( SECONDS < deadline )); do
    local ts plain allow datasets nation missing
    ts="$(date +%s)"
    plain="$(http_code "http://${HTTP_ADDR}/v1/ready")"
    allow="$(http_code "http://${HTTP_ADDR}/v1/ready?allow_unhealthy=true")"
    datasets="$(http_body "http://${HTTP_ADDR}/v1/datasets?status=true")"
    nation="$(dataset_status "$datasets" nation)"
    missing="$(dataset_status "$datasets" missing)"
    echo "$ts,$plain,$allow,$nation,$missing" >> "$dest/poll.csv"
    samples=$((samples + 1))
    case "$plain" in
      200) plain_200=$((plain_200 + 1)) ;;
      503) plain_503=$((plain_503 + 1)) ;;
    esac
    case "$allow" in
      200) allow_200=$((allow_200 + 1)) ;;
      503) allow_503=$((allow_503 + 1)) ;;
    esac
    if [[ -n "$prev_allow" && "$prev_allow" != "$allow" ]]; then
      flips=$((flips + 1))
    fi
    prev_allow="$allow"
    sleep 1
  done
  identity_matches "$poll_pid" || die "spiced pid $poll_pid exited or changed during the poll; its samples are not evidence"

  if [[ -f "$(logfile)" ]]; then
    cp "$(logfile)" "$dest/spiced.log"
  fi

  {
    echo "label=$LABEL"
    echo "git_head=${sha}"
    echo "binary_version=${version}"
    echo "http=$HTTP_ADDR"
    echo "seconds=$SECONDS_N"
    echo "samples=$samples"
    echo "plain_200=$plain_200"
    echo "plain_503=$plain_503"
    echo "allow_unhealthy_200=$allow_200"
    echo "allow_unhealthy_503=$allow_503"
    echo "allow_unhealthy_flips=$flips"
    echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  } > "$dest/summary.txt"

  python3 - "$dest/poll.csv" >> "$dest/summary.txt" <<'PY'
import collections, pathlib, sys
path = pathlib.Path(sys.argv[1])
lines = path.read_text(encoding="utf-8").splitlines()[1:]
missing = collections.Counter()
pairs = collections.Counter()
for line in lines:
    parts = line.split(",")
    if len(parts) < 5:
        continue
    missing[parts[4]] += 1
    pairs[(parts[1], parts[2], parts[3], parts[4])] += 1
print("missing_status_counts=" + ",".join(f"{k}:{v}" for k, v in sorted(missing.items())))
print("timeline_counts:")
for (plain, allow, nation, miss), n in sorted(pairs.items(), key=lambda kv: -kv[1]):
    print(f"  plain={plain} allow={allow} nation={nation} missing={miss} n={n}")
PY

  cat "$dest/summary.txt"
}

cmd_cleanup() {
  parse_args "$@"
  [[ -n "$WORK" ]] || die "cleanup needs --work"
  WORK="$(cd "$WORK" && pwd)"
  lock_work
  if [[ -f "$(pidfile)" ]]; then
    local pid
    pid="$(cat "$(pidfile)")"
    stop_pid_if_ours "$pid" identity_matches || \
      echo "cleanup: identity mismatch; not signalling pid $pid" >&2
  fi
  rm -f "$(pidfile)" "$(identityfile)" "$WORK/spiced.binary" "$WORK/http.addr"
  if [[ -f "$(source_pidfile)" ]]; then
    local src_pid
    src_pid="$(cat "$(source_pidfile)")"
    stop_pid_if_ours "$src_pid" source_identity_matches || \
      echo "cleanup: source identity mismatch; not signalling pid $src_pid" >&2
  fi
  rm -f "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)"
  rm -rf "$WORK/.spice"
  unlock_work
}

run_one_side() {
  local spiced="$1"
  local label="$2"
  local evidence="$3"
  local seconds="$4"
  local http="$5"
  local flight="$6"
  local metrics="$7"
  local work
  work="$(mktemp -d "/tmp/spice-ready-allow-unhealthy-${label}-XXXXXX")"
  # One subshell per side. Its EXIT trap reads only SIDE_WORK, a variable of the
  # subshell: on a set -e exit, bash 5 runs the trap after leaving this function, when
  # its locals are gone. The trap keeps the side's exit status.
  (
    SIDE_WORK="$work"
    side_exit() {
      local status=$?
      rollback_launch
      unlock_work
      ( cmd_cleanup --work "$SIDE_WORK" ) || true
      exit "$status"
    }
    trap side_exit EXIT
    cmd_seed --work "$work"
    cmd_launch --spiced "$spiced" --work "$work" --http "$http" --flight "$flight" --metrics "$metrics"
    cmd_doctor --work "$work" --http "$http" --spiced "$spiced"
    cmd_poll --work "$work" --http "$http" --evidence "$evidence" --label "$label" --seconds "$seconds"
  )
}

cmd_compare() {
  parse_args "$@"
  [[ -n "$TRUNK_SPICED" && -n "$BRANCH_SPICED" && -n "$EVIDENCE" ]] || \
    die "compare needs --trunk-spiced --branch-spiced --evidence"
  TRUNK_SPICED="$(cd "$(dirname "$TRUNK_SPICED")" && pwd)/$(basename "$TRUNK_SPICED")"
  BRANCH_SPICED="$(cd "$(dirname "$BRANCH_SPICED")" && pwd)/$(basename "$BRANCH_SPICED")"
  mkdir -p "$EVIDENCE"
  EVIDENCE="$(cd "$EVIDENCE" && pwd)"
  run_one_side "$TRUNK_SPICED" trunk "$EVIDENCE" "$SECONDS_N" \
    127.0.0.1:18490 127.0.0.1:15451 127.0.0.1:19490
  run_one_side "$BRANCH_SPICED" branch "$EVIDENCE" "$SECONDS_N" \
    127.0.0.1:18491 127.0.0.1:15452 127.0.0.1:19491
  echo "wrote $EVIDENCE/trunk/summary.txt and $EVIDENCE/branch/summary.txt"
}

main() {
  local cmd="${1:-}"
  shift || true
  trap release_on_exit EXIT
  case "$cmd" in
    seed) cmd_seed "$@" ;;
    launch) cmd_launch "$@" ;;
    doctor) cmd_doctor "$@" ;;
    poll) cmd_poll "$@" ;;
    cleanup) cmd_cleanup "$@" ;;
    compare) cmd_compare "$@" ;;
    ""|-h|--help) usage ;;
    *) die "unknown command: $cmd" ;;
  esac
}

main "$@"
