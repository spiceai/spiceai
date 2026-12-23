#!/usr/bin/env bash
# Drive POST /v1/datasets/{name}/acceleration/refresh with each body shape on a real spiced.
# usage: verify-refresh-body.sh <spiced-binary> | --url http://host:port
set -euo pipefail
# A caller's CDPATH would make cd print the directory it enters, into the paths this
# helper takes from $(cd ... && pwd).
unset CDPATH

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
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18391}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15391}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19391}"
  # Only a work directory this script created is removed; a WORK_DIR you pass is yours.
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
    WORK_DIR="$(trap '' TERM INT; mktemp -d /tmp/verify-refresh-body-XXXX)" || WORK_DIR=""
    [[ -z "$WORK_DIR" ]] || OWN_WORK_DIR=1
    HOLD=""
    [[ -z "$HELD" ]] || on_signal "$HELD"
    [[ -n "$WORK_DIR" ]] || { echo "cannot create a work directory in /tmp (mktemp failed); check that /tmp is writable"; exit 2; }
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
  # Refuse to start if something already answers on HTTP_ADDR: the results would come
  # from that process, not from the binary under test.
  http_addr_ok "$HTTP_ADDR" || { echo "HTTP_ADDR must be one IPv4 address and port, such as 127.0.0.1:18391, not $HTTP_ADDR"; exit 2; }
  [[ -d /proc/self ]] || command -v lsof >/dev/null 2>&1 || { echo "missing command: lsof (needed without /proc to check which process holds HTTP_ADDR)"; exit 2; }
  [[ ! -d /proc/self ]] || command -v python3 >/dev/null 2>&1 || { echo "missing command: python3 (needed with /proc to check which process holds HTTP_ADDR)"; exit 2; }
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
NO_RESPONSE=0
# The cases whose status differs from SKILL.md's table, one line each.
MISMATCH=""
# $1 = label, $2 = the statuses SKILL.md expects, then curl's arguments. Statuses are
# separated by |, and one written CODE:TEXT counts only when the response body contains TEXT.
run() {
  local label="$1" want="$2"; shift 2
  local out rc=0 code body alt rest ok="" expected
  out="$(curl -q --noproxy '*' -sS --max-time 30 -X POST "$EP" "$@" -w $'\n%{http_code}')" || rc=$?
  if (( rc != 0 )); then
    # A transport failure has no status to report: name it, run the rest, and fail at
    # the end.
    NO_RESPONSE=1
    printf '%-58s | no response | curl exit %s\n' "$label" "$rc"
    return 0
  fi
  code="${out##*$'\n'}"
  body="${out%$'\n'*}"
  printf '%-58s | HTTP %s | %s\n' "$label" "$code" "$body"
  # Split with parameter expansion: bash 3.2 writes a here-string to a temporary file, and
  # --url needs nothing writable.
  rest="$want|"
  while [[ -n "$rest" ]]; do
    alt="${rest%%|*}"; rest="${rest#*|}"
    if [[ "$code" == "${alt%%:*}" ]] && { [[ "$alt" != *:* ]] || [[ "$body" == *"${alt#*:}"* ]]; }; then ok=1; fi
  done
  expected="${want//|/ or }"
  [[ -n "$ok" ]] || MISMATCH+="  ${label}: HTTP ${code}, expected ${expected//:/ naming }"$'\n'
}

run "no body, no Content-Type" 201
run "empty body, Content-Type: application/json" 201 -H 'Content-Type: application/json' --data-binary ''
run "empty body, Content-Type: x-www-form-urlencoded" 201 -H 'Content-Type: application/x-www-form-urlencoded' --data-binary ''
run "whitespace body, Content-Type: application/json" 201 -H 'Content-Type: application/json' --data-binary $' \n'
run "{} with Content-Type: application/json" 201 -H 'Content-Type: application/json' -d '{}'
run "{\"refresh_mode\":\"full\"} with application/json" 201 -H 'Content-Type: application/json' -d '{"refresh_mode":"full"}'
run "{\"refresh_mode\":\"bogus\"} via curl -d (form Content-Type)" 415 -d '{"refresh_mode":"bogus"}'
run "{\"refresh_mode\":\"bogus\"} with no Content-Type" 201 -H 'Content-Type:' --data-binary '{"refresh_mode":"bogus"}'
run "malformed {not json, application/json" '400:Failed to parse the request body as JSON' -H 'Content-Type: application/json' -d '{not json'
run "{\"refresh_mode\":\"bogus\"} with application/json" "422:refresh_mode 'bogus'|422:unknown variant \`bogus\`, expected one of \`disabled\`" -H 'Content-Type: application/json' -d '{"refresh_mode":"bogus"}'
if [[ -n "$PID" ]] && ! { spiced_running && owns_listener "$PID" "$HTTP_ADDR"; }; then
  echo "error: spiced pid $PID exited or released $HTTP_ADDR during the run, so the rows above may not be its own"
  exit 1
fi
if (( NO_RESPONSE != 0 )); then
  echo "error: a request above got no response (curl failed), so its row has no status to check"
  exit 1
fi
if [[ -n "$MISMATCH" ]]; then
  printf 'error: these cases did not answer with the status SKILL.md expects after the OptionalJson fix:\n%s' "$MISMATCH"
  exit 1
fi
RUN_DONE=1
