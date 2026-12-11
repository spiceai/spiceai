#!/usr/bin/env bash
# Drive POST /v1/datasets/{name}/acceleration/refresh with each body shape on a real spiced.
# usage: verify-refresh-body.sh <spiced-binary> | --url http://host:port
set -euo pipefail

DATASET="${DATASET:-events}"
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

# The start time of PID (/proc on Linux, ps otherwise); empty once it has exited.
proc_start() {
  local stat rest
  if [[ -d /proc/self ]]; then
    stat="$(cat "/proc/$1/stat" 2>/dev/null)" || return 0
    rest="${stat##*) }"
    set -- $rest
    printf '%s\n' "${20:-}"
  else
    TZ=UTC LC_ALL=C ps -o lstart= -p "$1" 2>/dev/null | awk 'NF {$1 = $1; print}' || true
  fi
}

# Whether the spiced this run started still runs: PID with the start time recorded at
# launch. Once bash has reaped it, its pid can name an unrelated process.
spiced_running() {
  [[ -n "$PID" && -n "$PID_START" && "$(proc_start "$PID")" == "$PID_START" ]] && kill -0 "$PID" 2>/dev/null
}

URL=""
PID=""
PID_START=""
if [[ "${1:-}" == "--url" ]]; then
  URL="${2:?--url needs a value}"
else
  SPICED="$(realpath "${1:?usage: $0 <spiced-binary> | --url http://host:port}")"
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18391}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15391}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19391}"
  # Only a work directory this script created is removed; a WORK_DIR you pass is yours.
  OWN_WORK_DIR=0
  if [[ -z "${WORK_DIR:-}" ]]; then
    WORK_DIR="$(mktemp -d /tmp/verify-refresh-body-XXXX)"
    OWN_WORK_DIR=1
  elif [[ -e "$WORK_DIR" && -n "$(ls -A "$WORK_DIR" 2>/dev/null)" ]]; then
    # The helper writes data/ and spicepod.yaml; never overwrite a caller's files.
    echo "WORK_DIR $WORK_DIR is not empty; pass an empty or new directory"; exit 2
  fi
  mkdir -p "$WORK_DIR/data"
  # Absolute, so the CSV path in the Spicepod and the log redirect work after `cd`.
  WORK_DIR="$(cd "$WORK_DIR" && pwd)"
  printf 'id,name\n1,a\n2,b\n' > "$WORK_DIR/data/events.csv"
  cat > "$WORK_DIR/spicepod.yaml" <<YAML
version: v1
kind: Spicepod
name: verify-refresh-body
datasets:
  - from: file:$WORK_DIR/data/events.csv
    name: $DATASET
    params: {file_format: csv}
    acceleration: {enabled: true, engine: cayenne, refresh_mode: full}
YAML
  # Whether PID is a child this shell started and has not reaped. Until it is reaped its
  # pid cannot be reused.
  own_child() { local p; for p in $(jobs -rp); do [[ "$p" != "$1" ]] || return 0; done; return 1; }
  # TERM, then KILL 10 s later if it still runs, each only while spiced_running.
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
    wait "$PID" 2>/dev/null || true
  }
  cleanup() {
    if spiced_running; then
      stop_spiced || return 0
    elif [[ -n "$PID" ]] && kill -0 "$PID" 2>/dev/null && [[ -z "$(proc_start "$PID")" || -z "$PID_START" ]]; then
      # Something runs as PID, and without its start time it cannot be told from the
      # spiced started here: leave it, and its files, for the caller.
      echo "warning: cannot tell whether pid $PID is the spiced this run started, so it was not stopped and $WORK_DIR stays; check it with ps -p $PID" >&2
      return
    fi
    if [[ "$OWN_WORK_DIR" == 1 && "${KEEP:-0}" != 1 ]]; then rm -rf "$WORK_DIR"; fi
  }
  trap cleanup EXIT
  # Refuse to start if something already answers on HTTP_ADDR: the results would come
  # from that process, not from the binary under test.
  http_addr_ok "$HTTP_ADDR" || { echo "HTTP_ADDR must be one IPv4 address and port, such as 127.0.0.1:18391, not $HTTP_ADDR"; exit 2; }
  [[ -d /proc/self ]] || command -v lsof >/dev/null 2>&1 || { echo "missing command: lsof (needed without /proc to check which process holds HTTP_ADDR)"; exit 2; }
  # Every later check tells the spiced started here from a reused pid by its start time.
  [[ -n "$(proc_start "$$")" ]] || { echo "cannot read process start times (/proc/PID/stat, or ps -o lstart), so this run could not tell the spiced it starts from another process; nothing was started"; exit 2; }
  if curl -q --noproxy '*' -s -o /dev/null --max-time 2 "http://$HTTP_ADDR/v1/ready"; then
    echo "something is already listening on $HTTP_ADDR; stop it or set HTTP_ADDR"; exit 2
  fi
  (cd "$WORK_DIR" && exec "$SPICED" --telemetry-enabled=false \
    --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" . \
    > "$WORK_DIR/spiced.log" 2>&1) &
  PID=$!
  PID_START="$(proc_start "$PID")"
  if [[ -z "$PID_START" && "$(ps -o ppid= -p "$PID" 2>/dev/null | tr -d ' ')" == "$$" ]]; then
    # Still this shell's child, so the spiced started here, but no later check could
    # tell it from a reused pid. (A child that already exited reads as "spiced exited".)
    kill "$PID" 2>/dev/null || true
    for i in $(seq 1 50); do own_child "$PID" || break; sleep 0.1; done
    if own_child "$PID"; then kill -KILL "$PID" 2>/dev/null || true; fi
    wait "$PID" 2>/dev/null || true
    echo "could not read the start time of spiced pid $PID, so it was stopped: no later check could tell it from another process"; exit 1
  fi
  URL="http://$HTTP_ADDR"
  echo "binary: $("$SPICED" --version 2>/dev/null | head -1)"
  ready=0
  deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    # Bounded, so a listener that accepts but never answers cannot stall the 90s timeout.
    spiced_running || { echo "spiced exited"; tail -n 20 "$WORK_DIR/spiced.log"; exit 1; }
    # Ready only on a whole answer: curl exit 0, HTTP 200, body `ready`.
    if out="$(curl -q --noproxy '*' -s --max-time 2 -w '\n%{http_code}' "$URL/v1/ready")" && [[ "$out" == $'ready\n200' ]]; then ready=1; break; fi
    sleep 1
  done
  [[ $ready == 1 ]] || { echo "not ready after 90s"; tail -n 20 "$WORK_DIR/spiced.log"; exit 1; }
  # Answers count only while this spiced holds the socket: one that lost the bind to
  # another process still runs for about a second, while the other one answers.
  owns_listener "$PID" "$HTTP_ADDR" || { echo "spiced pid $PID does not hold the listening socket on $HTTP_ADDR, so another process answered; stop it or set HTTP_ADDR"; tail -n 20 "$WORK_DIR/spiced.log"; exit 1; }
fi

EP="$URL/v1/datasets/$DATASET/acceleration/refresh"
run() {
  local label="$1"; shift
  local out
  out="$(curl -q --noproxy '*' -sS --max-time 30 -X POST "$EP" "$@" -w $'\n%{http_code}')"
  printf '%-58s | HTTP %s | %s\n' "$label" "${out##*$'\n'}" "${out%$'\n'*}"
}

run "no body, no Content-Type"
run "empty body, Content-Type: application/json" -H 'Content-Type: application/json' --data-binary ''
run "empty body, Content-Type: x-www-form-urlencoded" -H 'Content-Type: application/x-www-form-urlencoded' --data-binary ''
run "whitespace body, Content-Type: application/json" -H 'Content-Type: application/json' --data-binary $' \n'
run "{} with Content-Type: application/json" -H 'Content-Type: application/json' -d '{}'
run "{\"refresh_mode\":\"full\"} with application/json" -H 'Content-Type: application/json' -d '{"refresh_mode":"full"}'
run "{\"refresh_mode\":\"bogus\"} via curl -d (form Content-Type)" -d '{"refresh_mode":"bogus"}'
run "{\"refresh_mode\":\"bogus\"} with no Content-Type" -H 'Content-Type:' --data-binary '{"refresh_mode":"bogus"}'
run "malformed {not json, application/json" -H 'Content-Type: application/json' -d '{not json'
run "{\"refresh_mode\":\"bogus\"} with application/json" -H 'Content-Type: application/json' -d '{"refresh_mode":"bogus"}'
if [[ -n "$PID" ]] && ! { spiced_running && owns_listener "$PID" "$HTTP_ADDR"; }; then
  echo "error: spiced pid $PID exited or released $HTTP_ADDR during the run, so the rows above may not be its own"
  exit 1
fi
