#!/usr/bin/env bash
# Verify retention / refresh_data_window time filters against a running spiced.
# Exits non-zero on any FAIL. See SKILL.md.
set -u
# A caller's CDPATH would make cd print the directory it enters, into the paths this
# helper takes from $(cd ... && pwd).
unset CDPATH
HERE=$(cd "$(dirname "$0")" && pwd)
SPICED=${SPICED:-spiced}
# spiced starts from each dataset's own directory, so SPICED is made absolute here: a bare
# name is looked up on PATH, and a relative path, given or from a relative PATH entry, is
# taken from the caller's directory.
spiced_given=$SPICED
# A bare name is looked up in PATH as execvp looks it up (an empty entry is the current
# directory), never through a shell function of that name or bash's table of remembered
# commands. PATH counts only when it is exported (an exported array is not): with no PATH in
# the environment bash makes up its own, unexported and ending in the current directory,
# while execvp searches only /usr/bin:/bin. Only the attributes of `declare -p` are read, as
# its value is taken whole from PATH itself. A relative path is checked
# as given (dirname and basename would drop a trailing /), then made absolute with cd -P,
# which follows each symlink before a .. after it, as the kernel does; the ./ keeps cd from
# reading a directory named - as OLDPWD.
case "$SPICED" in
  */*) ;;
  *) sp_attrs=$(declare -p PATH 2>/dev/null); sp_attrs=${sp_attrs#declare -}; sp_attrs=${sp_attrs%% *}
     case "$sp_attrs" in *a*) sp_rest="/usr/bin:/bin:" ;; *x*) sp_rest="$PATH:" ;; *) sp_rest="/usr/bin:/bin:" ;; esac
     sp_found=
     while [ -n "$sp_rest" ]; do
       sp_dir="${sp_rest%%:*}"; sp_rest="${sp_rest#*:}"
       if [ -f "${sp_dir:-.}/$SPICED" ] && [ -x "${sp_dir:-.}/$SPICED" ]; then sp_found="${sp_dir:-.}/$SPICED"; break; fi
     done
     SPICED=$sp_found ;;
esac
case "$SPICED" in
  /* | "") ;;
  *) [ -f "$SPICED" ] && [ -x "$SPICED" ] && d=$(cd -P -- "./$(dirname -- "$SPICED")" 2>/dev/null && pwd -P) && SPICED="$d/$(basename -- "$SPICED")" || SPICED= ;;
esac
[ -n "$SPICED" ] && [ -f "$SPICED" ] && [ -x "$SPICED" ] || { echo "SPICED '$spiced_given' is not an executable file; set SPICED to the spiced binary"; exit 2; }
PY=${PY:-python3}                      # needs pyarrow
HP=${HP:-18190}; FP=${FP:-50161}
MODES=${MODES:-"memory file"}          # Cayenne acceleration modes to cover
# Seconds past a query's start at which its live cutoff falls; see check 1.
LIVE_MARGIN=30
# The wall clock and the system's monotonic clock, read together: "WALL MONOTONIC", in
# seconds. CLOCK_MONOTONIC, not time.monotonic(), which some Pythons (Apple's 3.9) count from
# each process's own start, so two processes' readings cannot be compared; CLOCK_BOOTTIME on
# Linux, so time asleep counts as time run there too, as CLOCK_MONOTONIC counts it on macOS.
# The wall clock is read between two monotonic reads, up to 200 times until those are within
# 1 ms of each other, keeping the closest pair, so a pause between the reads is not taken for a
# step of the clock. It prints the wall reading, the pair's midpoint as the monotonic reading,
# and half the pair's gap, which is how far that may be off; a gap of 50 ms or more fails.
clocks() { $PY -c 'import time
clock = getattr(time, "CLOCK_BOOTTIME", time.CLOCK_MONOTONIC)
best = None
for _ in range(200):
    before = time.clock_gettime(clock); wall = time.time(); after = time.clock_gettime(clock)
    if best is None or after - before < best[2] - best[1]:
        best = (wall, before, after)
    if after - before < 0.001:
        break
wall, before, after = best
if after - before >= 0.05:
    raise SystemExit("the wall clock could not be read within 50 ms of the monotonic one")
print("%.6f %.6f %.6f" % (wall, (before + after) / 2, (after - before) / 2))'; }
# ENGINES is not read (the accelerators it named are removed): a non-empty one is refused, so a
# caller who sets it learns that MODES chooses what runs.
[ -z "${ENGINES:-}" ] || { echo "ENGINES is not read: unset it, and set MODES to the Cayenne modes to cover (memory, file; default \"memory file\")"; exit 2; }
# Each word of MODES is a Cayenne mode; a MODES with no word would run no check and pass.
n_modes=0
for m in $MODES; do
  case "$m" in
    memory|file) n_modes=$((n_modes + 1)) ;;
    *) echo "MODES: unknown mode '$m'; set it to memory, file or both (default \"memory file\")"; exit 2 ;;
  esac
done
[ "$n_modes" -gt 0 ] || { echo "MODES names no mode; set it to memory, file or both (default \"memory file\")"; exit 2; }
# A non-UTC zone, so a read of an offset-free string in the host zone shows up.
SPICED_TZ=${SPICED_TZ:-Asia/Tokyo}
# Without /proc, lsof tells which process holds the HTTP port. It is also looked for in
# /usr/sbin, where macOS keeps it: bash's own PATH, used when none is exported, leaves it out.
LSOF=
if [ ! -d /proc/self ]; then
  LSOF=$(type -P lsof 2>/dev/null) || LSOF=
  [ -n "$LSOF" ] || { [ -x /usr/sbin/lsof ] && LSOF=/usr/sbin/lsof; } \
    || { echo "missing command: lsof (needed without /proc to check which process holds the HTTP port)"; exit 2; }
fi
# The work directory, made once the traps below are in place: from then on an exit runs
# cleanup, so one that comes early, such as a gen.py failure, leaves no work dir behind.
# stop and alive, below, act only once PID is set.
W=
PID=
# Whether the spiced this script started has not exited, from bash's job table: bash lists
# its child, running or stopped, until it reaps it, so the pid cannot name another process,
# and a ps that fails cannot make a running spiced look exited. Call it from this shell, not
# from $(...).
alive() {
  local p
  [ -n "$PID" ] || return 1
  for p in $(jobs -rp) $(jobs -sp); do [ "$p" != "$PID" ] || return 0; done
  return 1
}
stop() {
  [ -n "$PID" ] || return 0
  alive && kill -TERM "$PID" 2>/dev/null
  for _ in $(seq 1 30); do alive || break; sleep 1; done
  alive && kill -KILL "$PID" 2>/dev/null
  for _ in $(seq 1 10); do alive || break; sleep 1; done
  # One that outlives KILL (stuck in uninterruptible I/O) is not waited for without a bound.
  if alive; then echo "spiced pid $PID still runs 10 s after KILL, so the run fails; check it with ps -p $PID"; FAIL=1; return 1; fi
  wait "$PID" 2>/dev/null; PID=
}
# A run that started spiced and did not pass keeps the workdir its errors name, as KEEP=1
# does; DONE, not only the status, because bash 3.2 runs this trap with status 0 when a
# signal ends the run. A refusal before any spiced started keeps nothing.
STARTED=0; DONE=0
# A signal during cleanup must not end it before it stops spiced. It is ignored (''), not
# handled, so the commands cleanup runs ignore it too: a signal to the whole process group
# (Ctrl-C, timeout) cannot kill one of them.
cleanup() { local status=$?; trap '' TERM INT; stop || { status=1; KEEP=1; }; if [ -z "$W" ]; then :; elif [ "${KEEP:-0}" = 1 ] || { [ "$STARTED" = 1 ] && { [ "$status" != 0 ] || [ "$DONE" != 1 ]; }; }; then echo "kept $W"; else rm -rf "$W"; fi; exit "$status"; }
trap cleanup EXIT
# A signal exits through the EXIT trap with its own status (without a trap, bash 3.2 runs
# that trap with status 0), first ignoring any further signal, which could end the trap
# before it stops spiced. From starting spiced until PID is set (HOLD), it only records the
# signal, which is then acted on.
HOLD=; HELD=
on_signal() {
  [ -z "$HOLD" ] || { HELD=$1; return 0; }
  local f
  # A cleanup already running finishes.
  for f in "${FUNCNAME[@]}"; do [ "$f" != cleanup ] || return 0; done
  trap '' TERM INT
  exit "$1"
}
trap 'on_signal 143' TERM; trap 'on_signal 130' INT
# A signal while mktemp runs is held until W names the directory. mktemp itself ignores one
# sent to the whole process group: killed after making the directory and before printing its
# name, it would leave a directory no one removes.
HOLD=1
W=$(trap '' TERM INT; mktemp -d /tmp/verify-retention-XXXX) || W=
HOLD=
[ -z "$HELD" ] || on_signal "$HELD"
[ -n "$W" ] || { echo "cannot create a work directory in /tmp (mktemp failed); check that /tmp is writable"; exit 2; }
FAIL=0
pass() { echo "PASS $*"; }
fail() { echo "FAIL $*"; FAIL=1; }
$PY "$HERE/gen.py" "$W/data" >/dev/null || { echo "gen.py failed (pip install pyarrow)"; exit 2; }
DATA=$W/data/events.parquet
# gen.py: 2880 rows 1/min over 48h back from now, 151 rows at 1/s around now-24h,
# 3 future rows, 4 NULL-time rows; every string column encodes the same instant as `ts`.
# Rows of a query as CSV without the header. Returns non-zero, without rows, unless
# the response is HTTP 200 and complete within 60s, and the spiced started here ran and
# held the listening socket on the HTTP port before and after it: then it held the
# socket throughout, so the answer came from it.
q() {
  local out code body
  serving || { echo "query failed: spiced (pid ${PID:-none}) is not running or does not hold 127.0.0.1:$HP" >&2; return 1; }
  out=$(curl -q --noproxy '*' -sS --max-time 60 -w '\n%{http_code}' -XPOST 127.0.0.1:$HP/v1/sql -H 'Content-Type: text/plain' -H 'Accept: text/csv' --data "$1" 2>&1) \
    || { echo "query failed: $1: ${out:0:300}" >&2; return 1; }
  code=${out##*$'\n'}; body=${out%$'\n'*}
  [ "$code" = 200 ] || { echo "query failed (HTTP $code): $1: ${body:0:300}" >&2; return 1; }
  serving || { echo "query failed: spiced (pid $PID) exited or released 127.0.0.1:$HP during: $1" >&2; return 1; }
  printf '%s\n' "$body" | grep -v '^$' | tail -n +2
}
# Whether the spiced this script started is still running: PID is a child of this
# shell (so a reused pid never counts) and has not exited (a zombie does not count).
# Asks the OS, not the job table, so it holds inside $(...) too.
running() {
  [ -n "$PID" ] || return 1
  if [ -r "/proc/$PID/stat" ]; then
    set -- $(sed 's/^.*) //' "/proc/$PID/stat" 2>/dev/null)   # state ppid ...
  else
    set -- $(ps -o stat= -o ppid= -p "$PID" 2>/dev/null)
  fi
  [ -n "${1:-}" ] && [ "${1#Z}" = "$1" ] && [ "${2:-}" = "$$" ]
}
# Whether PID holds the listening socket on ADDR (IPv4:port).
owns_listener() {
  local pid="$1" addr="$2"
  if [ -d /proc/self ]; then
    $PY - "$pid" "${addr%:*}" "${addr##*:}" <<'PY'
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
    [ "$("$LSOF" -a -nP -p "$pid" -iTCP@"$addr" -sTCP:LISTEN -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1)" = "$addr" ]
  fi
}
# The spiced started here runs and holds the HTTP port, so what answers there is it.
serving() { running && owns_listener "$PID" "127.0.0.1:$HP"; }
pod() { mkdir -p "$W/$1"; sed "s#__DATA__#$DATA#g" > "$W/$1/spicepod.yaml"; } # $1 = name; spicepod on stdin
# Starts spiced on pod $1 and returns 0 once it is ready, within 60s. Only the spiced
# started here counts: the HTTP port must be free beforehand, and spiced must still be
# running, have logged that it bound the port (runtime-http logs it at info after the
# bind succeeds; a SPICED_LOG from the caller gets `runtime::http=info` appended), and
# answer /v1/ready with a complete 200 whose body is `ready` while it holds the port.
# Otherwise it stops spiced and returns 1, so no check reads another process.
run_pod() { # $1 = name; not in a pipeline, so PID stays in this shell
  stop || return 1; local dir=$W/$1 rc code deadline=$((SECONDS + 60))
  curl -q --noproxy '*' -s -o /dev/null --max-time 2 "127.0.0.1:$HP/"; rc=$?
  [ $rc = 7 ] || { echo "(port $HP already answers (curl exit $rc); set HP to a free port)"; return 1; }
  HOLD=1
  ( cd "$dir" && { [ -z "${SPICED_LOG+set}" ] || export SPICED_LOG="${SPICED_LOG:+$SPICED_LOG,}runtime::http=info"; } \
    && TZ=$SPICED_TZ exec "$SPICED" --http 127.0.0.1:$HP --flight 127.0.0.1:$FP --metrics 127.0.0.1:$((HP+1000)) > spiced.log 2>&1 ) &
  PID=$!; STARTED=1
  HOLD=; [ -z "$HELD" ] || on_signal "$HELD"
  while [ $SECONDS -lt $deadline ]; do
    alive || { echo "(spiced exited during startup: $dir/spiced.log)"; tail -5 "$dir/spiced.log"; stop; return 1; }
    if grep -qE "HTTP listening on 127\.0\.0\.1:$HP([^0-9]|\$)" "$dir/spiced.log"; then
      # Ready only on a whole response (curl exits 0): status 200 and body `ready`.
      code=$(curl -q --noproxy '*' -s -w '\n%{http_code}' --max-time 2 127.0.0.1:$HP/v1/ready) || code="incomplete"
      [ "$code" = "ready"$'\n'"200" ] && serving && return 0
    fi
    sleep 1
  done
  echo "(spiced not ready after 60s: $dir/spiced.log)"; tail -5 "$dir/spiced.log"; stop; return 1
}
# Runs pod $1, or ends the run as failed: checks against a pod that did not start
# would read nothing or another process.
start_pod() { run_pod "$1" && return 0; fail "spiced did not start for pod '$1'; its checks did not run"; echo "SOME CHECKS FAILED"; exit 1; }
echo "spiced: $("$SPICED" --version 2>&1 | head -1)  TZ=$SPICED_TZ  modes: $MODES  workdir: $W"

# 1+2: ISO 8601 string time columns (Z, offsets, space separator) with retention.
{ printf 'version: v1\nkind: Spicepod\nname: verify\ndatasets:\n'
  for m in $MODES; do for c in ts_iso ts_iso_off ts_iso_naive; do cat <<Y
  - from: file:__DATA__
    name: ${c}_$m
    time_column: $c
    time_format: iso8601
    acceleration: {enabled: true, engine: cayenne, mode: $m, retention_check_enabled: true, retention_period: 24h, retention_check_interval: 1h}
Y
  done; done; } | pod iso
# Every load starts after this, so a row older than the window at this moment was
# outside it at every load. A row that ages out after its load can stay until the
# next hourly retention check, so the expired count is taken against this moment,
# not the time of the query. The clocks are read here as around each query, so a step
# of the wall clock between here and a query, which moves spiced's loads and scans against
# this moment, makes that query's counts unchecked.
read -r LOAD_W LOAD_M _ <<<"$(clocks)"
[ -n "${LOAD_M:-}" ] || { echo "could not read the clocks with $PY"; exit 2; }
LOAD_START=${LOAD_W%.*}
# A fixed timestamp literal taken from LOAD_START, not now().
EXPIRED_BEFORE=$($PY -c "import datetime as d, sys; print((d.datetime.fromtimestamp(int(sys.argv[1]), d.timezone.utc) - d.timedelta(hours=24, seconds=5)).strftime('%Y-%m-%d %H:%M:%S'))" "$LOAD_START")
start_pod iso
for m in $MODES; do for c in ts_iso ts_iso_off ts_iso_naive; do
  t=${c}_$m
  # One cutoff for the query and the parquet: a timestamp literal LIVE_MARGIN s past the
  # query's start, 24 h back. Besides deleting at loads and retention checks, spiced hides,
  # at scan time, rows older than 24 h before the scan, by its own clock. A row at or after
  # the cutoff survives all of these if the scan starts before the cutoff's moment, so the
  # dataset then holds exactly the parquet's rows from it. The scan runs before the query
  # ends, so a query that may have scanned after the cutoff's moment is reported as
  # unchecked, never compared: one that may have run past that moment by a monotonic clock,
  # or one during which the wall clock (spiced's too) was set.
  read -r w0 m0 h0 <<<"$(clocks)"
  [ -n "${m0:-}" ] || { fail "$t: could not read the clocks"; continue; }
  q_start=${w0%.*}
  LIVE_FROM=$($PY -c "import datetime as d, sys; print((d.datetime.fromtimestamp(int(sys.argv[1]) + int(sys.argv[2]), d.timezone.utc) - d.timedelta(hours=24)).strftime('%Y-%m-%d %H:%M:%S'))" "$q_start" "$LIVE_MARGIN")
  out=$(q "select count(*) filter (where ts < TIMESTAMP '$EXPIRED_BEFORE'), count(*) filter (where ts >= TIMESTAMP '$LIVE_FROM'), count(*) filter (where ts is null) from $t") \
    || { fail "$t: query failed"; continue; }
  read -r w1 m1 h1 <<<"$(clocks)"
  # The cutoff's moment is q_start + LIVE_MARGIN, which is w0 + LIVE_MARGIN - (w0 - q_start).
  why=$($PY -c 'import math, sys
w0, m0, w1, m1, margin, wl, ml, h0, h1 = map(float, sys.argv[1:10])
ran, moved = m1 - m0, (w1 - w0) - (m1 - m0)
# Since the loads began. Besides a step, NTP slews the wall clock against the monotonic one
# (ntpd by at most 0.5 ms a second): 1 ms a second is allowed on top of 0.5 s, and a faster
# slew fails as unchecked.
since = (w1 - wl) - (m1 - ml)
if abs(moved) > 0.5:
    print("the clock was set %+.0f s while the query ran; run it again" % moved)
elif abs(since) > 0.5 + 0.001 * (m1 - ml):
    print("the clock was set %+.0f s after the datasets began loading; run it again" % since)
# A smaller step forward moves the cutoff spiced scans with forward too: it counts as time
# run, as does how far each monotonic reading may be off (h0, h1, from clocks()).
elif max(ran + h0 + h1, w1 - w0) + (w0 - math.floor(w0)) > margin:
    print("the query may have run %.2f s past its live cutoff, %.0f s after its start; run it on a less loaded host" % (max(ran + h0 + h1, w1 - w0) + (w0 - math.floor(w0)) - margin, margin))' "$w0" "$m0" "$w1" "$m1" "$LIVE_MARGIN" "$LOAD_W" "$LOAD_M" "$h0" "$h1") \
    || { fail "$t: could not read the clocks"; continue; }
  if [ -n "$why" ]; then
    fail "$t: its counts cannot be checked: $why"
    continue
  fi
  # Exactly one row of three counts; anything else is not an answer to this query.
  [[ "$out" =~ ^[0-9]+,[0-9]+,[0-9]+$ ]] || { fail "$t: expected one row of three counts, got [${out//$'\n'/ | }]"; continue; }
  IFS=, read -r expired live nulls <<<"$out"
  want_live=$($PY - "$DATA" "$LIVE_FROM" <<'P'
import sys, datetime as dt, pyarrow.parquet as pq
t = pq.read_table(sys.argv[1]).column('ts').to_pylist()
cut = dt.datetime.strptime(sys.argv[2], '%Y-%m-%d %H:%M:%S')
print(sum(1 for v in t if v is not None and v >= cut))
P
) || { fail "$t: could not count the parquet's rows from $LIVE_FROM"; continue; }
  if [ "$expired" = 0 ] && [ "$live" = "$want_live" ] && [ "$nulls" = 4 ]; then
    pass "$t: expired=0 live=$live (expected $want_live, rows from $LIVE_FROM UTC) null=4"
  else
    fail "$t: expired=$expired live=$live (expected $want_live, rows from $LIVE_FROM UTC) null=$nulls raw=[$out]"
  fi
done; done

# 3: NULL-time rows survive the load when retention drives the window.
{ printf 'version: v1\nkind: Spicepod\nname: verify\ndatasets:\n'
  for m in $MODES; do cat <<Y
  - from: file:__DATA__
    name: ret_$m
    time_column: ts
    acceleration: {enabled: true, engine: cayenne, mode: $m, retention_check_enabled: true, retention_period: 24h, retention_check_interval: 1h}
Y
  done; } | pod nulls
start_pod nulls
for m in $MODES; do
  n=$(q "select count(*) from ret_$m where ts is null") || { fail "ret_$m: query failed"; continue; }
  [ "$n" = 4 ] && pass "ret_$m: 4 NULL-time rows kept" || fail "ret_$m: NULL-time rows=$n (expected 4)"
done

# 4: DATE time_partition_column with refresh_data_window 24h loads the whole window.
{ printf 'version: v1\nkind: Spicepod\nname: verify\ndatasets:\n'
  for m in $MODES; do cat <<Y
  - from: file:__DATA__
    name: w_$m
    time_column: ts
    time_partition_column: ts_date
    time_partition_format: date
    acceleration: {enabled: true, engine: cayenne, mode: $m, refresh_data_window: 24h}
Y
  done; } | pod window
# Each load cuts its window once, at its own now() - 24h: some moment between
# WIN_START and WIN_END (the clock readings around it, below), and keeps rows newer than the
# cut (`ts > cut`, window_filter in refresh_task.rs), so the rows it keeps are every
# source row from one timestamp on. A row at or before the earliest cut never loads,
# and every row after the latest cut does. Loaded rows are compared with the parquet file as
# (id, microseconds) pairs: the loaded set must be exactly the source rows at or after
# its oldest loaded time (ties included), which starts between the two cuts, with no
# duplicates. An explicit refresh_data_window excludes NULL-time rows (#15646). A
# partition filter that loads only rows since the load's own UTC midnight drops every
# required row dated before that day, so at least one such row (WITNESS) must exist, or
# the run proves nothing about the partition filter and is reported as inconclusive.
# The clocks are read around the load as around each query above: a step of the wall clock
# while the window loads moves its cut out of this range, so its rows are then unchecked.
# The previous pod is stopped first, so the time it takes to stop does not widen the range.
stop || { fail "spiced for the previous pod did not stop, so pod 'window' did not start; its checks did not run"; echo "SOME CHECKS FAILED"; exit 1; }
read -r WS_W WS_M WS_H <<<"$(clocks)"
start_pod window
read -r WE_W WE_M WE_H <<<"$(clocks)"
WIN_WHY=$($PY -c 'import sys
ws, ms, we, me = map(float, sys.argv[1:5])
moved = (we - ws) - (me - ms)
if abs(moved) > 0.5:
    print("the clock was set %+.0f s while it loaded; run it again" % moved)' "$WS_W" "$WS_M" "$WE_W" "$WE_M" 2>/dev/null) || WIN_WHY="could not read the clocks with $PY"
# The load reads its clock between these two readings, so its cut lies between them, less
# 24 h, kept to the microsecond: whole seconds would let a cut up to a second off pass. A
# movement of the wall clock against the monotonic one, which the check above lets pass up
# to 0.5 s, widens the range by that movement on the side it went, and each side by how far
# the two monotonic readings may be off (the third value clocks() prints), as the measured
# movement may be off by that much.
WIN_START=$($PY -c 'import sys; ws, ms, hs, we, me, he = map(float, sys.argv[1:7]); print("%.6f" % (ws + min((we - ws) - (me - ms), 0) - hs - he))' "$WS_W" "$WS_M" "$WS_H" "$WE_W" "$WE_M" "$WE_H" 2>/dev/null)
WIN_END=$($PY -c 'import sys; ws, ms, hs, we, me, he = map(float, sys.argv[1:7]); print("%.6f" % (we + max((me - ms) - (we - ws), 0) + hs + he))' "$WS_W" "$WS_M" "$WS_H" "$WE_W" "$WE_M" "$WE_H" 2>/dev/null)
for m in $MODES; do
  [ -z "$WIN_WHY" ] || { fail "w_$m: its rows cannot be checked: $WIN_WHY"; continue; }
  nulls=$(q "select count(*) from w_$m where ts is null") || { fail "w_$m: query failed"; continue; }
  q "select id, cast(arrow_cast(ts, 'Timestamp(Microsecond, None)') as bigint) from w_$m where ts is not null order by id" > "$W/got_$m" \
    || { fail "w_$m: query failed"; continue; }
  cmp=$($PY - "$DATA" "$WIN_START" "$WIN_END" "$W/got_$m" 2>"$W/cmp_$m.err" <<'P'
import collections, sys, datetime as dt, pyarrow.parquet as pq
EPOCH = dt.datetime(1970, 1, 1)
def us(t):
    return (t - EPOCH) // dt.timedelta(microseconds=1)
def at(s):
    return dt.datetime.fromtimestamp(float(s), dt.timezone.utc).replace(tzinfo=None)
lo, hi = at(sys.argv[2]) - dt.timedelta(hours=24), at(sys.argv[3]) - dt.timedelta(hours=24)
load_day = at(sys.argv[2]).date()
rows = [(r['id'], us(r['ts']), r['ts']) for r in pq.read_table(sys.argv[1]).select(['id', 'ts']).to_pylist()
        if r['ts'] is not None]
allowed = {f"{i},{u}": u for i, u, _ in rows if u > us(lo)}
required = [t for _, u, t in rows if u > us(hi)]
got = collections.Counter(l.strip() for l in open(sys.argv[4]) if l.strip())
# The oldest loaded row fixes the cut; everything at or after it, and everything after the
# latest cut (the load keeps ts > cut), must be there.
floor = min([allowed[k] for k in got if k in allowed], default=None)
expected = {k for k, u in allowed.items() if u > us(hi) or (floor is not None and u >= floor)}
print(lo.isoformat(timespec='milliseconds'), hi.isoformat(timespec='milliseconds'), len(required),
      sum(1 for t in required if t.date() < load_day),
      len(expected - set(got)),
      sum(n for k, n in got.items() if k not in allowed),
      sum(n - 1 for n in got.values() if n > 1))
P
) || { fail "w_$m: the row comparison failed: $(tail -n 1 "$W/cmp_$m.err")"; continue; }
  fields=($cmp)
  [ ${#fields[@]} = 7 ] || { fail "w_$m: the row comparison printed [$cmp], not 7 fields"; continue; }
  read -r CUT_MIN CUT_MAX WANT WITNESS MISSING EXTRA DUP <<<"$cmp"
  if [ "$WITNESS" -eq 0 ]; then
    fail "w_$m: inconclusive, no required row is dated before the load's UTC day (the run is within a minute of UTC midnight); run again"
    continue
  fi
  # WANT > 0 keeps an empty window from passing.
  if [ "$WANT" -gt 0 ] && [ "$nulls" = 0 ] && [ "$MISSING" = 0 ] && [ "$EXTRA" = 0 ] && [ "$DUP" = 0 ]; then
    pass "w_$m: every source row from one cut between $CUT_MIN and $CUT_MAX loaded ($WANT from $CUT_MAX), matched by id and time to the microsecond; no duplicates or NULL-time rows ($WITNESS dated before the load's UTC day)"
  else
    fail "w_$m: rows a single cut between $CUT_MIN and $CUT_MAX must load but are missing $MISSING; rows at or before $CUT_MIN or not in the source $EXTRA; duplicates $DUP; NULL-time rows $nulls (expected 0)"
  fi
done

[ $FAIL = 0 ] && echo "ALL PASS" || echo "SOME CHECKS FAILED"
DONE=1
exit $FAIL
