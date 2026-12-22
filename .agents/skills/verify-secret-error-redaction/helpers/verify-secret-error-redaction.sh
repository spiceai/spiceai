#!/usr/bin/env bash
# Drive a real spiced S3 dataset with a fake access key and grep status + logs.
# Subcommands: seed | launch | doctor | drive | cleanup | check | compare
set -euo pipefail
# A caller's CDPATH would make cd print the directory it enters, into the paths this
# helper takes from $(cd ... && pwd).
unset CDPATH

FAKE_KEY="AKIAMINREPRO0000TEST"
FAKE_SECRET="minrepro-fake-secret-not-used-in-aws-xml"

usage() {
  cat <<'EOF'
verify-secret-error-redaction.sh <seed|launch|doctor|drive|cleanup|check|compare> [flags]

  seed     --work DIR
  launch   --spiced PATH --work DIR [--http ADDR] [--flight ADDR] [--metrics ADDR]
  doctor   --work DIR --http ADDR [--spiced PATH]
  drive    --work DIR --http ADDR --evidence DIR --label LABEL
  cleanup  --work DIR
  check    --spiced PATH --evidence DIR
  compare  --baseline-spiced PATH --candidate-spiced PATH --evidence DIR
EOF
}

# The message is written from a child and bounded (say_bounded), so a caller that has
# stopped reading stderr delays the exit by at most 2 s, and a signal still ends it.
die() { say_bounded "error: $*"; exit 1; }

# launch and cleanup rewrite the run files in WORK, so one at a time per work dir. A
# second one refuses instead of waiting. The lock is a directory, created atomically,
# and released on exit (the dispatch and compare set the EXIT traps).
LOCK_DIR=""
LOCK_SUBSHELL=""

# The side work directories compare (and check) created, one per line. They are removed
# at exit only when the whole command passed, verdict included, unless KEEP=1; a failed
# run keeps them, with the full log of each side.
SIDE_WORKS=""
# Set when a check or compare has passed every check: only then are its work dirs removed.
RUN_PASSED=0
# running from when the dispatch starts a command, done once it has returned or --help
# has printed: see on_exit.
COMMAND_STATE=""
# The side compare is running in the background (SIDE_STARTING while it starts), and the
# status of a signal this shell took meanwhile: on_signal forwards it to that side.
SIDE_PID=""
SIDE_STARTING=""
SIGNAL_STATUS=""
# The running side's stdout and stderr files, and how many bytes of each wait_side has
# relayed.
SIDE_OUTPUT=""
SIDE_OUT_SENT=0
SIDE_ERR_SENT=0
# What the reader took of each stream: a copy counts once it has exited 0. A stream whose
# copy failed is not copied again, as a retry could repeat what reached the reader.
SIDE_OUT_COPIED=0
SIDE_ERR_COPIED=0
SIDE_OUT_FAILED=""
SIDE_ERR_FAILED=""
# The background copies of the side's two streams, whether one ran at the last poll, and
# the running side's work directory.
RELAY_OUT_PID=""
RELAY_ERR_PID=""
RELAY_BUSY=""
SIDE_RUNNING_WORK=""
# say_bounded's writer, stopped by the EXIT trap if compare exits while it runs.
SAY_PID=""
# The descriptor the bounded writers use for the caller's stderr, and the file compare's or
# check's own shell writes its stderr to (divert_shell_stderr).
ERR_FD=2
SHELL_STDERR=""
# compare's notes file in its evidence directory: what say_bounded writes is kept there too.
NOTES_FILE=""
# Set while compare copies the rest of the output of a side that has exited: a signal
# meanwhile is only recorded (on_signal), and wait_side acts on it.
SIDE_FLUSHING=""
# Set from starting a child until its pid is recorded (hold_signals).
HOLD_SIGNALS=""
# How long compare waits, after a signal, for the running side to stop what it launched:
# longer than the bounded stops that side runs.
SIDE_STOP_SECONDS=120
finish_side_works() {
  local status="$1" w
  [[ -n "$SIDE_WORKS" && "$BASH_SUBSHELL" == 0 ]] || return 0
  # RUN_PASSED, not only the status: bash 3.2 runs this trap with status 0 when a signal
  # ends the run.
  if (( status == 0 )) && [[ "$RUN_PASSED" == 1 && "${KEEP:-0}" != 1 ]]; then
    while IFS= read -r w; do
      [[ -n "$w" && -d "$w" ]] && rm -rf "$w"
    done <<<"$SIDE_WORKS"
  else
    say_bounded "kept the work directories:$(printf ' %s' $SIDE_WORKS)"
  fi
  SIDE_WORKS=""
}
on_exit() {
  local status=$?
  # A signal now must not end this trap before it finishes. It is ignored (''), not
  # handled, so the commands the trap runs ignore it too: a signal to the whole process
  # group (Ctrl-C, timeout) cannot kill one of them and end the trap through set -e.
  trap '' TERM INT
  # bash 3.2 runs this trap with status 0, and exits 0, when an unbound variable (set -u)
  # ends the shell under set -e. So a status of 0 while the command the dispatch started is
  # still running fails the run, with the status of a signal this shell took, if any.
  local forced=""
  if (( status == 0 )) && [[ "$COMMAND_STATE" == running ]]; then
    status="${SIGNAL_STATUS:-1}"
    forced=1
  fi
  rollback_spawn
  unlock_work
  stop_running_side
  finish_side_works "$status"
  settle_shell_stderr
  [[ -z "$forced" ]] || exit "$status"
}

# seed, launch and drive write files in WORK, and cleanup deletes some, so the helper
# works only in a directory seed made its own: one that was new or empty, which seed
# marks with WORK_MARK.
WORK_MARK=".verify-secret-error-redaction"
claim_work() {
  [[ ! -e "${WORK}/${WORK_MARK}" ]] || return 0
  local entry
  for entry in "$WORK"/* "$WORK"/.[!.]* "$WORK"/..?*; do
    [[ -e "$entry" || -L "$entry" ]] || continue
    [[ "$entry" != "${WORK}/.helper.lock" ]] || continue
    die "refusing to use ${WORK}: it is not empty, and seed did not make it (no ${WORK_MARK} there); pass a new or empty directory"
  done
  : >"${WORK}/${WORK_MARK}"
}
require_claimed_work() {
  [[ -f "${WORK}/${WORK_MARK}" ]] || \
    die "${WORK} was not made by seed (no ${WORK_MARK} there); run seed on a new or empty directory first"
}

# The spiced a launch started, until its pid file and identity are written. A launch that
# fails before then leaves no record of it, so the exit trap stops it (rollback_spawn).
LAUNCH_PID=""
LAUNCH_START=""
LAUNCH_SUBSHELL=""
# Whether PID is a child this shell started and has not reaped, running or stopped. Until
# it is reaped its pid cannot be reused, so it is still the process this shell started.
own_unreaped_child() {
  local p
  for p in $(jobs -rp) $(jobs -sp); do
    [[ "$p" != "$1" ]] || return 0
  done
  return 1
}
# 0 while PID is the spiced launch started (this shell's unreaped child, or its start
# time still LAUNCH_START); 1 once it has exited or the pid names another process; 3 while
# it runs but cannot be told either way.
spawn_state() {
  local got
  ! own_unreaped_child "$1" || return 0
  ! process_is_stopped "$1" || return 1
  [[ -n "$LAUNCH_START" ]] || return 3
  got="$(process_stat_field "$1" 19)"
  [[ -n "$got" ]] || return 3
  [[ "$got" == "$LAUNCH_START" ]] || return 1
  return 0
}
# Stops (TERM, then KILL) the spiced a failed launch started but had not recorded, each
# signal only while spawn_state still names it, and removes its partial records. Runs only
# in the shell that launched.
rollback_spawn() {
  [[ -n "$LAUNCH_PID" && "$BASH_SUBSHELL" == "$LAUNCH_SUBSHELL" ]] || return 0
  local pid="$LAUNCH_PID" i state=0 signalled=""
  LAUNCH_PID=""
  spawn_state "$pid" || state=$?
  if (( state == 0 )); then
    signalled=1
    kill -TERM "$pid" 2>/dev/null || true
    for i in $(seq 1 50); do
      state=0
      spawn_state "$pid" || state=$?
      (( state == 0 )) || break
      sleep 0.1
    done
  fi
  if (( state == 0 )); then
    kill -KILL "$pid" 2>/dev/null || true
    for i in $(seq 1 50); do
      state=0
      spawn_state "$pid" || state=$?
      (( state == 0 )) || break
      sleep 0.1
    done
  fi
  case "$state" in
    1)
      rm -f "$(pidfile)" "$(identityfile)" "$(binfile)"
      if [[ -n "$signalled" ]]; then
        echo "launch failed before recording the spiced it started (pid ${pid}), so it stopped it" >&2
      else
        echo "launch failed before recording the spiced it started (pid ${pid}), which has exited" >&2
      fi
      ;;
    0) echo "error: launch failed before recording the spiced it started (pid ${pid}), and could not stop it; check it with ps -p ${pid}" >&2 ;;
    *) echo "error: launch failed before recording the spiced it started (pid ${pid}), and cannot tell whether it still runs; check it with ps -p ${pid}" >&2 ;;
  esac
}
lock_work() {
  local lock="${WORK}/.helper.lock" holder
  if ! mkdir "$lock" 2>/dev/null; then
    holder="$(cat "$lock/pid" 2>/dev/null || true)"
    die "another launch or cleanup is using ${WORK} (pid ${holder:-unknown}); if none is running, remove $lock"
  fi
  LOCK_DIR="$lock"
  LOCK_SUBSHELL="$BASH_SUBSHELL"
  # The pid of the shell that holds the lock: in a subshell, such as a compare side, $$
  # names the parent shell. bash 3.2 has no BASHPID, so a child sh reports its parent.
  if [[ -n "${BASHPID:-}" ]]; then
    echo "$BASHPID" >"$lock/pid"
  else
    sh -c 'echo "$PPID"' >"$lock/pid"
  fi
}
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
BASELINE_SPICED=""
CANDIDATE_SPICED=""

# Every flag but --help takes a value: one given last is refused here, not by set -u, whose
# error bash itself would write to the caller's stderr.
need_value() {
  (( $# >= 2 )) || die "$1 needs a value"
}
parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --work) need_value "$@"; WORK="$2"; shift 2 ;;
      --spiced) need_value "$@"; SPICED="$2"; shift 2 ;;
      --http) need_value "$@"; HTTP_ADDR="$2"; shift 2 ;;
      --flight) need_value "$@"; FLIGHT_ADDR="$2"; shift 2 ;;
      --metrics) need_value "$@"; METRICS_ADDR="$2"; shift 2 ;;
      --evidence) need_value "$@"; EVIDENCE="$2"; shift 2 ;;
      --label) need_value "$@"; LABEL="$2"; shift 2 ;;
      --baseline-spiced) need_value "$@"; BASELINE_SPICED="$2"; shift 2 ;;
      --candidate-spiced) need_value "$@"; CANDIDATE_SPICED="$2"; shift 2 ;;
      --help|-h) usage; COMMAND_STATE=done; exit 0 ;;
      *) die "unknown flag: $1" ;;
    esac
  done
}

pidfile() { echo "${WORK}/spiced.pid"; }
logfile() { echo "${WORK}/spiced.log"; }
binfile() { echo "${WORK}/spiced.binary"; }
identityfile() { echo "${WORK}/spiced.identity"; }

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

# Whether executable path GOT names the file WANT names. lsof reports a running binary by
# whichever of its hard-link names was looked up last, so a path that differs from the
# recorded one can still be the same binary. On Linux, /proc/PID/exe of a process whose
# binary was replaced or removed after it started (a rebuild) reads "WANT (deleted)".
# The start time still has to match.
same_exe() {
  local got="$1" want="$2"
  [[ -n "$got" && -n "$want" ]] || return 1
  [[ "$got" == "$want" || "$got" -ef "$want" ]] && return 0
  [[ "$got" == *" (deleted)" ]] || return 1
  got="${got% (deleted)}"
  [[ "$(basename "$got")" == "$(basename "$want")" && "$(dirname "$got")" -ef "$(dirname "$want")" ]]
}

process_starttime() {
  local start
  start="$(process_stat_field "$1" 19)"
  [[ -n "$start" ]] || return 1
  printf '%s\n' "$start"
}

process_state() {
  process_stat_field "$1" 0
}

process_is_stopped() {
  local pid="$1"
  [[ "$pid" =~ ^[0-9]+$ ]] || return 0
  kill -0 "$pid" 2>/dev/null || { process_listed "$pid" && return 1; return 0; }
  local state
  state="$(process_state "$pid")"
  [[ "$state" == "Z" ]]
}

# Whether a process with PID exists, whoever owns it. `kill -0` also fails for a process
# this user may not signal, which is no proof that it exited.
process_listed() {
  if [[ -d /proc/self ]]; then
    [[ -e "/proc/$1" ]]
  else
    [[ "$(ps -p "$1" -o pid= 2>/dev/null | tr -d ' ')" == "$1" ]]
  fi
}

write_process_identity() {
  local pid="$1"
  local exe="$2"
  local start
  # Without a start time no later check could tell PID from a reused pid. launch then
  # stops it, as a spiced it could not record (rollback_spawn).
  start="$(process_starttime "$pid")" || \
    die "could not read the start time of spiced pid ${pid}, so no later check could tell it from another process"
  printf '%s\t%s\t%s\n' "$pid" "$exe" "$start" >"$(identityfile)"
}

# Same pid, start time and executable as launch recorded. The start time decides: a
# reused pid starts later than the process recorded. 0 on a match; 1 once PID has exited
# or has another start time, so the pid names another process; 3 while PID runs but no
# start time was recorded, its start time or executable cannot be read, or it has the
# recorded start time but another executable.
process_matches_identity() {
  local pid="$1"
  local want_exe="$2"
  local want_start="$3"
  process_is_stopped "$pid" && return 1
  local exe start
  start="$(process_starttime "$pid" 2>/dev/null || true)"
  [[ -n "$start" && -n "$want_start" ]] || return 3
  [[ "$start" == "$want_start" ]] || return 1
  exe="$(process_exe "$pid")"
  [[ -n "$exe" ]] && same_exe "$exe" "$want_exe" || return 3
  return 0
}

# Whether `$WORK` still tracks a live spiced, as process_matches_identity answers for the
# pid file's pid: 0 tracks it; 1 no pid file, or its pid has exited or names another
# process; 3 the pid file cannot be read or names no pid, or its pid runs but cannot be
# told from the spiced launched here, including when no identity names it (a launch
# stopped before it wrote one).
work_tracks_live_spiced() {
  local pf identf
  pf="$(pidfile)"
  identf="$(identityfile)"
  [[ -e "$pf" ]] || return 1
  local pid want_pid want_exe want_start
  # Called in an `||` list, where errexit is off: a failed read must not pass as no pid.
  pid="$(cat "$pf" 2>/dev/null)" || return 3
  [[ "$pid" =~ ^[0-9]+$ ]] || return 3
  ! process_is_stopped "$pid" || return 1
  [[ -f "$identf" ]] || return 3
  IFS=$'\t' read -r want_pid want_exe want_start <"$identf"
  [[ "$pid" == "$want_pid" ]] || return 3
  process_matches_identity "$pid" "$want_exe" "$want_start"
}

refuse_if_already_running() {
  local rc=0 pid
  work_tracks_live_spiced || rc=$?
  (( rc != 1 )) || return 0
  pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  [[ "$pid" =~ ^[0-9]+$ ]] || die "$(pidfile) cannot be read or names no pid, so launch cannot tell whether a spiced from an earlier launch still runs. Such a spiced holds $(logfile) open: find it with lsof $(logfile), stop it, and remove $(pidfile)"
  (( rc != 0 )) || die "work directory already tracks live pid ${pid}; refusing to launch a second instance"
  die "work directory records pid ${pid}, which still runs and cannot be told from the spiced launched here (its identity is missing or cannot be read); check it with ps -p ${pid}, and run cleanup once it has exited"
}

# drive writes only into a new directory, which it claims by creating it, so its
# files never sit beside an earlier run's or another tool's, and it removes nothing. mkdir
# is atomic and fails on any existing entry (a directory, a file, a FIFO, a symlink), so of
# two runs given one label at once, one stops here, and nothing that was there is opened.
claim_label_dir() {
  local ev="$1"
  mkdir -p "$(dirname "$ev")"
  mkdir "$ev" 2>/dev/null || \
    die "${ev} already exists, from an earlier run, another tool, or a run given the same --label now, and this helper neither mixes its evidence with it nor removes it; move it aside or pick another --label"
  : >"${ev}/summary.txt"
}
# Run records are regular files this helper writes. Anything else in their place (a FIFO,
# a device, a symlink) is refused before one is read: a read from a FIFO blocks, so the
# command would never reach the process the records name.
require_regular_records() {
  local r
  for r in "$@"; do
    [[ ! -L "$r" ]] && [[ ! -e "$r" || -f "$r" ]] || \
      die "${r} is not a regular file, so this helper does not read it as a run record (a FIFO would block it). A spiced launched in ${WORK} holds $(logfile) open: if one may still run, find it with lsof $(logfile) and stop it; then remove ${r} and run the command again"
  done
}

require_work() {
  [[ -n "$WORK" ]] || die "--work is required"
  mkdir -p "$WORK"
  WORK="$(cd "$WORK" && pwd)"
  require_regular_records "$(pidfile)" "$(identityfile)" "$(binfile)"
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

resolve_spiced() {
  local path="$1"
  [[ -n "$path" ]] || die "spiced path is empty"
  [[ -x "$path" ]] || die "spiced is not executable: $path"
  local resolved
  resolved="$(real_path "$path")" || resolved=""
  [[ -f "$resolved" && -x "$resolved" ]] || die "spiced is not an executable file: $path"
  printf '%s\n' "$resolved"
}

seed_spicepod() {
  cat >"${WORK}/spicepod.yaml" <<'YAML'
version: v1
kind: Spicepod
name: secret-error-redaction
datasets:
  - from: s3://spice-datasets-gjezag77s0hu/tpch/nation/
    name: nation
    params:
      file_format: parquet
      s3_auth: key
      s3_key: ${secrets:MIN_S3_KEY}
      s3_secret: ${secrets:MIN_S3_SECRET}
      s3_region: us-east-1
YAML
}

cmd_seed() {
  require_work
  claim_work
  seed_spicepod
  echo "seeded ${WORK}/spicepod.yaml"
}

# N free ports on 127.0.0.1, all different: each socket stays bound until all are picked.
free_ports() {
  python3 - "$1" <<'PY'
import socket, sys
socks = []
for _ in range(int(sys.argv[1])):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    socks.append(s)
print("\n".join(str(s.getsockname()[1]) for s in socks))
for s in socks:
    s.close()
PY
}
# Sets each of HTTP_ADDR, FLIGHT_ADDR and METRICS_ADDR not given to a free port on
# 127.0.0.1, different from the others and from any given one.
pick_free_addrs() {
  local out p var
  local -a picked
  [[ -z "$HTTP_ADDR" || -z "$FLIGHT_ADDR" || -z "$METRICS_ADDR" ]] || return 0
  out="$(free_ports 3)" || die "cannot pick free ports on 127.0.0.1; pass --http, --flight and --metrics"
  picked=($out)
  (( ${#picked[@]} == 3 )) || die "cannot pick free ports on 127.0.0.1; pass --http, --flight and --metrics"
  for var in HTTP_ADDR FLIGHT_ADDR METRICS_ADDR; do
    [[ -z "${!var}" ]] || continue
    for p in "${picked[@]}"; do
      [[ ":${HTTP_ADDR##*:}:${FLIGHT_ADDR##*:}:${METRICS_ADDR##*:}:" != *":${p}:"* ]] || continue
      printf -v "$var" '127.0.0.1:%s' "$p"
      break
    done
  done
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

# Dies unless --http is one IPv4 address and port, and the spiced launch recorded in
# WORK still runs and holds the listening socket there: then every answer from
# HTTP_ADDR comes from it. WHEN names the step, for the message. Sets
# LAUNCHED_IDENTITY; given an earlier one as EXPECT, the record must still name that
# same process, since a cleanup and a new launch in between would pass both checks.
# The listener checks find spiced's socket by the one IPv4 address it binds.
require_local_http_addr() {
  [[ "$HTTP_ADDR" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+:[0-9]+$ && "${HTTP_ADDR%:*}" != "0.0.0.0" ]] || \
    die "--http must name one IPv4 address and port, such as 127.0.0.1:18090, not ${HTTP_ADDR}"
}

require_launched_listener() {
  local when="$1" expect="${2:-}" pid want_pid want_exe want_start rc=0
  require_local_http_addr
  pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  [[ -n "$pid" && -f "$(identityfile)" ]] || die "no launched spiced is recorded in ${WORK} ${when}"
  IFS=$'\t' read -r want_pid want_exe want_start <"$(identityfile)"
  [[ "$pid" == "$want_pid" ]] || die "spiced pid ${pid} is no longer the launched process ${when}"
  if [[ -n "$expect" && "$expect" != "${want_pid}"$'\t'"${want_exe}"$'\t'"${want_start}" ]]; then
    die "another launch replaced spiced pid ${expect%%$'\t'*} in ${WORK} ${when}, so the answers may come from two processes"
  fi
  process_matches_identity "$pid" "$want_exe" "$want_start" || rc=$?
  (( rc != 3 )) || die "the identity of spiced pid ${pid} cannot be read ${when}, so its answers cannot be tied to the launched spiced"
  (( rc == 0 )) || die "spiced pid ${pid} is no longer the launched process ${when}"
  owns_listener "$pid" "$HTTP_ADDR" || \
    die "spiced pid ${pid} does not hold the listening socket on ${HTTP_ADDR} ${when}, so another process answered there; stop that process, or launch on another --http"
  LAUNCHED_IDENTITY="${want_pid}"$'\t'"${want_exe}"$'\t'"${want_start}"
}

wait_health() {
  local url="http://${HTTP_ADDR}/health"
  local deadline=$((SECONDS + 90))
  local last="unreachable"
  : >"${WORK}/health.body"
  while (( SECONDS < deadline )); do
    if [[ -f "$(pidfile)" ]]; then
      local pid
      pid="$(cat "$(pidfile)")"
      if ! kill -0 "$pid" 2>/dev/null; then
        die "spiced pid ${pid} exited before /health; see $(logfile)"
      fi
    fi
    local code body curl_rc=0
    code="$(curl -q --noproxy '*' -sS -o "${WORK}/health.body" -w '%{http_code}' --max-time 2 "$url")" || curl_rc=$?
    body="$(tr -d '\r' <"${WORK}/health.body" 2>/dev/null || true)"
    last="${code:-000} ${body}"
    if (( curl_rc == 0 )) && [[ "$code" == "200" ]]; then
      require_launched_listener "after /health answered"
      echo "health: ${url} -> 200"
      return 0
    fi
    sleep 0.25
  done
  die "GET ${url} did not become 200 within 90s (last: ${last}); see $(logfile)"
}

wait_dataset_error() {
  local url="http://${HTTP_ADDR}/v1/datasets?status=true"
  local deadline=$((SECONDS + 90))
  local last="unreachable"
  while (( SECONDS < deadline )); do
    if [[ -f "$(pidfile)" ]]; then
      local pid
      pid="$(cat "$(pidfile)")"
      if ! kill -0 "$pid" 2>/dev/null; then
        die "spiced pid ${pid} exited before dataset error; see $(logfile)"
      fi
    fi
    local body curl_rc=0
    body="$(curl -q --noproxy '*' -sS --max-time 5 "$url")" || curl_rc=$?
    last="${curl_rc} ${body:0:200}"
    if (( curl_rc == 0 )); then
      if python3 - "$body" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
for row in data:
    if row.get("name") == "nation" and row.get("error_message"):
        sys.exit(0)
sys.exit(1)
PY
      then
        echo "nation error_message is set"
        return 0
      fi
    fi
    sleep 0.5
  done
  die "nation never got an error_message within 90s (last: ${last}); see $(logfile)"
}

cmd_launch() {
  [[ -n "$WORK" && -n "$SPICED" ]] || die "--work and --spiced are required"
  require_cmd curl
  require_work
  lock_work
  claim_work
  SPICED="$(resolve_spiced "$SPICED")"
  # Every later check tells the launched spiced from a reused pid by its start time,
  # which Linux reads through python3.
  [[ ! -d /proc/self ]] || require_cmd python3
  [[ -n "$(process_starttime "$$")" ]] || \
    die "cannot read process start times (/proc/PID/stat, or ps -o lstart), so launch could not tell the spiced it starts from another process later; nothing was started"
  refuse_if_already_running
  [[ -f "${WORK}/spicepod.yaml" ]] || seed_spicepod
  pick_free_addrs
  require_local_http_addr
  : >"$(logfile)"
  # spiced runs as this shell's child, so a launch that fails before recording it can
  # still stop it.
  local pid
  # From starting spiced until its pid is recorded, a signal waits (hold_signals), so
  # the EXIT trap knows the spiced to stop.
  hold_signals
  (
    cd "$WORK" || exit 1
    export MIN_S3_KEY="$FAKE_KEY"
    export MIN_S3_SECRET="$FAKE_SECRET"
    exec nohup "$SPICED" --telemetry-enabled=false \
      --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" .
  ) >"$(logfile)" 2>&1 </dev/null &
  pid=$!
  LAUNCH_PID="$pid"
  LAUNCHED_PID="$pid"
  LAUNCH_SUBSHELL="$BASH_SUBSHELL"
  release_signals
  LAUNCH_START="$(process_stat_field "$pid" 19)" || LAUNCH_START=""
  echo "$pid" >"$(pidfile)"
  printf '%s\n' "$SPICED" >"$(binfile)"
  write_process_identity "$pid" "$SPICED"
  # Recorded: from here a failed launch leaves spiced to cleanup.
  LAUNCH_PID=""
  printf '%s\n' "$HTTP_ADDR" >"${WORK}/http.addr"
  echo "started pid=${pid} http=${HTTP_ADDR} log=$(logfile)"
  wait_health
  wait_dataset_error
  require_launched_listener "after the dataset error appeared"
  unlock_work
}

cmd_doctor() {
  [[ -n "$HTTP_ADDR" ]] || die "--http is required"
  require_work
  local pf identf
  pf="$(pidfile)"
  identf="$(identityfile)"
  [[ -f "$pf" ]] || die "no pidfile at $pf"
  [[ -f "$identf" ]] || die "no process identity at ${identf}; refusing to accept pid $(cat "$pf")"
  local pid
  pid="$(cat "$pf")"
  local want_pid want_exe want_start
  IFS=$'\t' read -r want_pid want_exe want_start <"$identf"
  [[ "$pid" == "$want_pid" ]] || die "pidfile ${pid} does not match identity ${want_pid}"
  local id_rc=0
  process_matches_identity "$pid" "$want_exe" "$want_start" || id_rc=$?
  (( id_rc != 3 )) || die "the identity of pid ${pid} cannot be read, so it cannot be told from the launched spiced; refusing to accept"
  (( id_rc == 0 )) || die "pid ${pid} is not the launched spiced (exe/starttime mismatch); refusing to accept"
  require_launched_listener "at doctor"
  local exe
  exe="$(process_exe "$pid")"
  if [[ -n "$SPICED" ]]; then
    local want
    want="$(real_path "$SPICED")" || die "cannot resolve --spiced $SPICED to a file"
    same_exe "$want" "$want_exe" && same_exe "$exe" "$want" || \
      die "pid $pid exe is ${exe}, expected ${want} (launch identity ${want_exe})"
  fi
  local code curl_rc=0
  : >"${WORK}/health.body"
  code="$(curl -q --noproxy '*' -sS -o "${WORK}/health.body" -w '%{http_code}' --max-time 5 "http://${HTTP_ADDR}/health")" || curl_rc=$?
  echo "doctor pid=${pid} exe=${exe} health=${code:-000}"
  if (( curl_rc != 0 )); then
    die "/health transport failed (curl=${curl_rc} http=${code:-000}) at ${HTTP_ADDR}"
  fi
  [[ "$code" == "200" ]] || die "/health is ${code:-000} at ${HTTP_ADDR}"
  local datasets
  datasets="$(curl -q --noproxy '*' -sS --max-time 10 "http://${HTTP_ADDR}/v1/datasets?status=true")"
  python3 - "$datasets" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
row = next((d for d in data if d.get("name") == "nation"), None)
if row is None:
    raise SystemExit(f"nation missing: {data}")
msg = row.get("error_message") or ""
if not msg:
    raise SystemExit(f"nation has no error_message: {row}")
print(f"doctor nation status={row.get('status')} error={row.get('error')} error_message_len={len(msg)}")
PY
}

drive_status() {
  [[ -n "$HTTP_ADDR" && -n "$EVIDENCE" && -n "$LABEL" ]] || \
    die "--http --evidence --label are required"
  require_work
  mkdir -p "$EVIDENCE"
  # A label names one entry inside the evidence directory, so it is one plain name.
  [[ "$LABEL" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || \
    die "--label must be one name of letters, digits, '.', '_' and '-' that starts with a letter or digit, such as candidate; not ${LABEL}"
  local ev="${EVIDENCE}/${LABEL}"
  require_launched_listener "before reading the dataset status"
  claim_label_dir "$ev"
  DRIVE_IDENTITY="$LAUNCHED_IDENTITY"
  curl -q --noproxy '*' -sS --max-time 10 "http://${HTTP_ADDR}/v1/datasets?status=true" \
    >"${ev}/datasets.json"
  require_launched_listener "after reading the dataset status" "$DRIVE_IDENTITY"
  python3 - "$FAKE_KEY" "${ev}/datasets.json" "${ev}/summary.txt" <<'PY'
import json, sys
key, path, summary = sys.argv[1], sys.argv[2], sys.argv[3]
text = open(path, encoding="utf-8").read()
data = json.loads(text)
row = next((d for d in data if d.get("name") == "nation"), None)
msg = (row or {}).get("error_message") or ""
in_status = key in text
lines = [
    f"canary={key}",
    f"in_datasets_json={str(in_status).lower()}",
    f"status={(row or {}).get('status')}",
    f"error={(row or {}).get('error')}",
    f"error_message={msg}",
]
open(summary, "w", encoding="utf-8").write("\n".join(lines) + "\n")
print("\n".join(lines))
if row is None:
    raise SystemExit("nation missing from /v1/datasets?status=true")
PY
  echo "status captured ${ev}/datasets.json"
}

# Set when cleanup had to KILL spiced, whose log may then end before what it was writing.
CLEANUP_KILLED=0
# The spiced this shell launched: check and compare read its exit status after cleanup.
LAUNCHED_PID=""
# The pid cleanup saw exit, so check and compare can tell it stopped the one launched here.
CLEANUP_PID=""
# Stops each given pid that is still this shell's unreaped child (until bash reaps it,
# its pid cannot be reused): TERM, then KILL 30 s later. Returns 0 when none was running,
# 1 when some were and all have exited, 2 when one still runs after KILL.
any_own_child() {
  local p
  for p in "$@"; do
    ! own_unreaped_child "$p" || return 0
  done
  return 1
}
stop_own_children() {
  local p deadline running=""
  for p in "$@"; do
    [[ -z "$p" ]] || ! own_unreaped_child "$p" || running="$running $p"
  done
  [[ -n "$running" ]] || return 0
  for p in $running; do kill -TERM "$p" 2>/dev/null || true; done
  deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )) && any_own_child $running; do sleep 0.1; done
  for p in $running; do
    ! own_unreaped_child "$p" || kill -KILL "$p" 2>/dev/null || true
  done
  deadline=$((SECONDS + 5))
  while (( SECONDS < deadline )) && any_own_child $running; do sleep 0.1; done
  ! any_own_child $running || return 2
  return 1
}

# A signal to this shell, or to a compare side (compare sends it TERM). With no side
# running, exit through the EXIT trap with the signal's status: without this, bash 3.2
# runs that trap with status 0. With one, send it TERM, so it stops what it launched and
# keeps its work; wait_side then exits with this status once the side has exited.
on_signal() {
  SIGNAL_STATUS="$1"
  local f
  # While an EXIT trap runs, the signal is only recorded: that trap stops what was
  # launched.
  for f in "${FUNCNAME[@]}"; do
    case "$f" in on_exit | cleanup_on_exit | side_exit | release_on_exit | abandon_side) return 0 ;; esac
  done
  if [[ -n "$SIDE_PID" ]]; then
    ! own_unreaped_child "$SIDE_PID" || kill -TERM "$SIDE_PID" 2>/dev/null || true
  elif [[ -z "$SIDE_STARTING$HOLD_SIGNALS$SIDE_FLUSHING" ]]; then
    # A further signal is ignored, here and in the commands the EXIT trap runs, so it
    # cannot end that trap.
    trap '' TERM INT
    exit "$1"
  fi
}
# An EXIT trap a signal ran between starting a child and recording its pid would leave
# that child running, so meanwhile a signal is only recorded (on_signal), and
# release_signals acts on it once the pid is recorded.
hold_signals() { HOLD_SIGNALS=1; }
release_signals() {
  HOLD_SIGNALS=""
  [[ -z "$SIGNAL_STATUS" ]] || on_signal "$SIGNAL_STATUS"
}

# Writes compare's own output (its first and last lines, and the file-connector report)
# from a background child it polls, as it copies the side's output: a caller that has
# stopped reading delays only that child, so a signal still ends compare (the EXIT trap
# stops the child); a caller that has closed compare's stdout, or gone, loses the output,
# but neither compare's status nor its evidence depends on it. A failed write is not
# reported: the stream it would be reported on may be gone too.
write_out() { # [--stderr] command...
  local to_err=""
  [[ "$1" != --stderr ]] || { to_err=1; shift; }
  hold_signals
  if [[ -n "$to_err" ]]; then
    "$@" >&"$ERR_FD" 2>/dev/null &
  else
    "$@" 2>/dev/null &
  fi
  RELAY_OUT_PID=$!
  release_signals
  while own_unreaped_child "$RELAY_OUT_PID"; do
    sleep 0.2 || true
  done
  wait "$RELAY_OUT_PID" 2>/dev/null || true
  RELAY_OUT_PID=""
}

# Writes $1 to stderr from a background child, waiting at most 2 s for it: a caller that
# has stopped reading compare's stderr cannot hold compare here.
say_bounded() {
  local i held="$HOLD_SIGNALS"
  [[ -z "${NOTES_FILE:-}" ]] || printf '%s\n' "$1" 2>/dev/null >>"$NOTES_FILE" || true
  # As in write_out, a signal waits from starting the writer until its pid is recorded, so
  # the EXIT trap can stop it; a hold the caller already took stays.
  hold_signals
  printf '%s\n' "$1" >&"$ERR_FD" &
  SAY_PID=$!
  [[ -n "$held" ]] || release_signals
  for i in 1 2 3 4 5 6 7 8 9 10; do
    own_unreaped_child "$SAY_PID" || break
    sleep 0.2 || true
  done
  ! own_unreaped_child "$SAY_PID" || kill -KILL "$SAY_PID" 2>/dev/null || true
  wait "$SAY_PID" 2>/dev/null || true
  SAY_PID=""
}
# compare and check write to the caller's stderr only from bounded children (say_bounded,
# write_out, the relay), on fd ERR_FD. Their own shell's stderr goes to a file instead:
# bash writes there itself, at once and in the foreground (a notice for a child a signal
# killed, its own errors), and such a write to a caller's full pipe would hold the shell
# past any signal. Children that outlive compare (the sides) get neither descriptor.
divert_shell_stderr() {
  local f
  [[ -z "$SHELL_STDERR" ]] || return 0
  # Without the file, bash's own writes would still reach the caller's stderr, so the run
  # stops here, before anything else writes there.
  f="$(mktemp "/tmp/spice-secret-error-redaction-shell.XXXXXX" 2>/dev/null)" || die "cannot create a file in /tmp for this run's own diagnostics; check that /tmp is writable"
  # A closed stderr has nothing to keep: the writers then write to the file too.
  if true >&2; then
    exec 4>&2
    ERR_FD=4
  fi
  exec 2>>"$f"
  SHELL_STDERR="$f"
}
# At exit, an empty file is removed; anything the shell wrote is moved to the evidence
# directory as shell-stderr.txt (or stays in /tmp when there is none), and named.
settle_shell_stderr() {
  local f="$SHELL_STDERR" kept
  [[ -n "$f" ]] || return 0
  SHELL_STDERR=""
  if [[ ! -s "$f" ]]; then
    rm -f "$f"
    return 0
  fi
  kept="$f"
  if [[ -n "${NOTES_FILE:-}" ]] && mv -f "$f" "${NOTES_FILE%/*}/shell-stderr.txt" 2>/dev/null; then
    kept="${NOTES_FILE%/*}/shell-stderr.txt"
  fi
  say_bounded "this run's shell wrote diagnostics of its own to ${kept}"
}
# The size of file $1 in bytes, 0 when it cannot be read.
file_size() {
  local n
  n="$(wc -c 2>/dev/null <"$1" || true)"
  n="${n//[!0-9]/}"
  printf '%s' "${n:-0}"
}
# A side writes its stdout and stderr to files in SIDE_OUTPUT, not to compare's output, so
# nothing a side leaves running holds a caller's pipe open. compare copies them to its own
# stdout and stderr with a background cat per stream, so a caller that stops reading blocks
# only that cat, and a stream compare cannot write to fails only the copy.
# Starts copying what the side added to SIDE_OUTPUT/$1 since the last copy to fd $2, unless
# the last copy of that stream still runs; sets RELAY_BUSY while a copy runs.
relay_stream() { # $1 = stdout or stderr, $2 = 1, or ERR_FD for stderr
  local f="${SIDE_OUTPUT}/$1" chunk="${SIDE_OUTPUT}/.$1.chunk" sent pid size copied failed rc
  if [[ "$1" == stdout ]]; then
    sent="$SIDE_OUT_SENT"; pid="$RELAY_OUT_PID"; copied="$SIDE_OUT_COPIED"; failed="$SIDE_OUT_FAILED"
  else
    sent="$SIDE_ERR_SENT"; pid="$RELAY_ERR_PID"; copied="$SIDE_ERR_COPIED"; failed="$SIDE_ERR_FAILED"
  fi
  if [[ -n "$pid" ]] && own_unreaped_child "$pid"; then
    RELAY_BUSY=1
    return 0
  fi
  if [[ -n "$pid" ]]; then
    # The copy that ended took everything staged (sent) only if it exited 0; a copy to a
    # reader that has gone fails, and its bytes stay only in the side's files.
    rc=0
    wait "$pid" 2>/dev/null || rc=$?
    if (( rc == 0 )); then copied="$sent"; else failed=1; fi
  fi
  pid=""
  size="$(file_size "$f")"
  # The cursor moves only once the chunk holds every byte asked for: otherwise the next
  # poll stages them again, and wait_side keeps the side's files if they never are. Errors
  # go nowhere, as they would land on compare's stderr.
  if [[ -z "$failed" ]] && (( size > sent )) \
    && { { tail -c +"$(( sent + 1 ))" "$f" | head -c "$(( size - sent ))"; } >"$chunk"; } 2>/dev/null \
    && [[ "$(file_size "$chunk")" == "$(( size - sent ))" ]]; then
    # The copy's own errors go nowhere: they would land on the stream it copies to.
    cat "$chunk" >&"$2" 2>/dev/null &
    pid=$!
    sent="$size"
    RELAY_BUSY=1
  fi
  if [[ "$1" == stdout ]]; then
    SIDE_OUT_SENT="$sent"; RELAY_OUT_PID="$pid"; SIDE_OUT_COPIED="$copied"; SIDE_OUT_FAILED="$failed"
  else
    SIDE_ERR_SENT="$sent"; RELAY_ERR_PID="$pid"; SIDE_ERR_COPIED="$copied"; SIDE_ERR_FAILED="$failed"
  fi
}
relay_side_output() {
  RELAY_BUSY=""
  [[ -n "$SIDE_OUTPUT" ]] || return 0
  relay_stream stdout 1
  relay_stream stderr "$ERR_FD"
}
# Stops the running copies: this shell's unreaped children, so their pids are still theirs.
stop_relays() {
  local p
  for p in "$RELAY_OUT_PID" "$RELAY_ERR_PID" "$SAY_PID"; do
    if [[ -n "$p" ]] && own_unreaped_child "$p"; then
      kill -KILL "$p" 2>/dev/null || true
      wait "$p" 2>/dev/null || true
    fi
  done
  RELAY_OUT_PID=""
  RELAY_ERR_PID=""
  SAY_PID=""
}
# At compare's deadline after a signal, with $1 set while the side still runs: stops the
# copies, says what is left, and exits with the signal's status. A side still running is
# left to finish its own cleanup.
abandon_side() { # $1 = the side's pid while it still runs
  local msg
  # compare exits from here: a further signal is ignored, so it cannot end compare
  # before its diagnostic below is written or abandoned at its bound.
  trap '' TERM INT
  stop_relays
  if [[ -n "$1" ]]; then
    msg="error: the side in ${SIDE_RUNNING_WORK} (pid ${SIDE_PID}) still runs ${SIDE_STOP_SECONDS} s after the signal, so compare exits without it, and what it launched may still run. Its output is in ${SIDE_OUTPUT}/stdout and stderr. Check it with ps -p ${SIDE_PID}, and once it has exited, run cleanup --work ${SIDE_RUNNING_WORK}"
  else
    msg="error: compare's output was not read for ${SIDE_STOP_SECONDS} s after the signal, so compare exits without copying all of the side's output. The side in ${SIDE_RUNNING_WORK} has exited; its output is in ${SIDE_OUTPUT}/stdout and stderr"
  fi
  SIDE_PID=""
  SIDE_FLUSHING=""
  SIDE_OUTPUT=""
  say_bounded "$msg"
  exit "$SIGNAL_STATUS"
}
# Run by the EXIT trap: stops any copy still running, and a compare that exits while its
# side still runs (an error in compare itself) sends the side TERM and waits for it, as
# long as after a signal, so the side stops what it launched. A side still running then is
# left, and named.
stop_running_side() {
  stop_relays
  [[ -n "$SIDE_PID" ]] && own_unreaped_child "$SIDE_PID" || return 0
  kill -TERM "$SIDE_PID" 2>/dev/null || true
  local deadline=$((SECONDS + SIDE_STOP_SECONDS))
  while own_unreaped_child "$SIDE_PID" && (( SECONDS < deadline )); do
    sleep 0.2 || true
  done
  if own_unreaped_child "$SIDE_PID"; then
    say_bounded "error: compare is exiting, and the side in ${SIDE_RUNNING_WORK} (pid ${SIDE_PID}) still runs ${SIDE_STOP_SECONDS} s after TERM, so what it launched may still run. Its output is in ${SIDE_OUTPUT}/stdout and stderr. Check it with ps -p ${SIDE_PID}, and once it has exited, run cleanup --work ${SIDE_RUNNING_WORK}"
  else
    say_bounded "error: compare is exiting, so it stopped the side in ${SIDE_RUNNING_WORK} (pid ${SIDE_PID}) first; the side's output is in ${SIDE_OUTPUT}/stdout and stderr"
  fi
  SIDE_PID=""
}
# Waits for the side running in the background as SIDE_PID, with work directory $1, and for
# its output to be copied, and returns its status; after a signal, for at most
# SIDE_STOP_SECONDS (abandon_side). It polls rather than blocking in wait, because a signal
# that lands between a check and a wait would leave that wait blocked with no deadline. A
# signal to the whole process group may kill the sleep, which only ends that poll early.
wait_side() {
  local rc=0 deadline=""
  SIDE_STARTING=""
  [[ -z "$SIGNAL_STATUS" ]] || kill -TERM "$SIDE_PID" 2>/dev/null || true
  while :; do
    # Checked before copying, so everything an exited side wrote is copied. Its status is
    # taken at once (wait returns it without blocking) and SIDE_PID cleared, so no signal
    # goes to its pid, which may be reused.
    if [[ -n "$SIDE_PID" ]] && ! own_unreaped_child "$SIDE_PID"; then
      SIDE_FLUSHING=1
      wait "$SIDE_PID" || rc=$?
      SIDE_PID=""
    fi
    relay_side_output
    [[ -n "${SIDE_PID}${RELAY_BUSY}" ]] || break
    if [[ -n "$SIGNAL_STATUS" ]]; then
      deadline="${deadline:-$((SECONDS + SIDE_STOP_SECONDS))}"
      (( SECONDS < deadline )) || abandon_side "$SIDE_PID"
    fi
    sleep 0.2 || true
  done
  SIDE_FLUSHING=""
  local kept="$SIDE_OUTPUT"
  SIDE_OUTPUT=""
  # Output the reader did not take whole (a chunk that could not be staged, or a copy that
  # failed) stays in the side's files, which are kept and named.
  if (( SIDE_OUT_COPIED < $(file_size "$kept/stdout") || SIDE_ERR_COPIED < $(file_size "$kept/stderr") )); then
    say_bounded "compare could not copy all of the output of the side in ${SIDE_RUNNING_WORK} to its own; it is kept in ${kept}/stdout and stderr"
  else
    rm -rf "$kept"
  fi
  [[ -z "$SIGNAL_STATUS" ]] || exit "$SIGNAL_STATUS"
  return "$rc"
}
# check and compare read the log as complete only once spiced has exited 0, as it does
# when TERM shuts it down: a crash, or the KILL cleanup sends 30 s after TERM, can end
# the log before a line spiced was writing. spiced is this shell's child, so wait reads
# its exit status even after bash has reaped it.
require_clean_exit() {
  local status=0
  [[ -n "$LAUNCHED_PID" ]] || die "no spiced was launched, so there is no log to read"
  if [[ "$CLEANUP_PID" != "$LAUNCHED_PID" ]]; then
    local stop_rc=0
    stop_own_children "$LAUNCHED_PID" || stop_rc=$?
    (( stop_rc != 2 )) || \
      die "cleanup did not find spiced pid ${LAUNCHED_PID} in $(pidfile), and it still runs after TERM and KILL from its own launch record; check it with ps -p ${LAUNCHED_PID}"
    die "cleanup did not find spiced pid ${LAUNCHED_PID} in $(pidfile), so this run stopped it from its own launch record; a run whose record changed under it is not evidence"
  fi
  # cleanup saw it exit, so wait returns at once.
  wait "$LAUNCHED_PID" 2>/dev/null || status=$?
  (( status != 0 )) || return 0
  [[ "$CLEANUP_KILLED" != 1 ]] || \
    die "spiced did not exit within 30 s of TERM and was killed, so its log may be cut short and cannot show that no line leaks the canary"
  (( status != 127 )) || \
    die "cannot read the exit status of spiced pid ${LAUNCHED_PID}, so its log cannot be shown to be complete"
  (( status <= 128 )) || \
    die "spiced ended on signal $((status - 128)) instead of shutting down, so its log may be cut short and cannot show that no line leaks the canary"
  die "spiced exited with status ${status}, not 0, so it did not shut down cleanly and its log cannot show that no line leaks the canary"
}
# Counts lines with the canary and lines naming the S3 error in one copy of the log, so
# a line written while the log is read lands in both counts or in neither.
scan_log() {
  local log snap rc=0 count error_lines
  log="$(logfile)"
  [[ "$CLEANUP_KILLED" != 1 ]] || \
    die "spiced did not exit within 30 s of TERM and was killed, so its log may be cut short and cannot show that no line leaks the canary"
  # The copy scanned is the evidence: it outlives the work directory.
  snap="${EVIDENCE}/${LABEL}/spiced.log"
  # A log that was not read must not count as a log without the canary.
  [[ -s "$log" ]] || die "spiced log ${log} is missing or empty, so it cannot be checked for the canary"
  cp "$log" "$snap" || die "could not copy ${log}"
  local log_grep="${EVIDENCE}/${LABEL}/log-grep.txt"
  grep -nF -- "$FAKE_KEY" "$snap" >"${log_grep}.matches" || rc=$?
  (( rc <= 1 )) || die "grep failed (exit ${rc}) reading ${snap}"
  count="$(wc -l <"${log_grep}.matches" | tr -d ' ')"
  rc=0
  error_lines="$(grep -cF -- InvalidAccessKeyId "$snap")" || rc=$?
  (( rc <= 1 )) || die "grep failed (exit ${rc}) reading ${snap}"
  {
    echo "canary=${FAKE_KEY}"
    echo "log_matches=${count}"
    echo "log_error_lines=${error_lines}"
    cat "${log_grep}.matches"
  } >"$log_grep"
  rm -f "${log_grep}.matches"
  cat "$log_grep"
  echo "log_matches=${count}" >>"${EVIDENCE}/${LABEL}/summary.txt"
}

# Standalone drive reads the log as it stands; a line spiced writes later is not
# covered. check and compare stop spiced first and read its final log.
DRIVE_IDENTITY=""
cmd_drive() {
  drive_status
  scan_log
  # The log scanned must be the one the spiced drive started with wrote.
  if ! ( require_launched_listener "after scanning the log" "$DRIVE_IDENTITY" ); then
    echo "rejected=the spiced drive started with exited, was replaced, or released ${HTTP_ADDR} during drive" >>"${EVIDENCE}/${LABEL}/summary.txt"
    die "the evidence in ${EVIDENCE}/${LABEL} is not from the launched spiced"
  fi
  echo "drive complete ${EVIDENCE} label=${LABEL}"
}

cmd_cleanup() {
  require_work
  lock_work
  local pf identf
  pf="$(pidfile)"
  identf="$(identityfile)"
  if [[ ! -f "${WORK}/${WORK_MARK}" ]]; then
    # The other helpers write run files with these names, so only a directory this helper
    # marked has its run files read and the process they name signalled.
    [[ ! -e "$pf" ]] || \
      die "${WORK} has $(basename "$pf") but no ${WORK_MARK}, so this helper did not launch what it names and neither reads nor signals it; run the cleanup of the helper that launched it. A directory an older version of this helper launched has no mark: add one with touch ${WORK}/${WORK_MARK}, then run cleanup again"
    echo "no pidfile; nothing to stop"
    unlock_work
    return 0
  fi
  # The pid comes from the pid file or, once that is gone, from the identity record, which
  # names the same spiced: launch writes the pid file first.
  local pid=""
  if [[ -e "$pf" ]]; then
    pid="$(cat "$pf")" || die "cannot read ${pf}, so cleanup cannot tell which spiced to stop; its run files stay in ${WORK}"
    [[ "$pid" =~ ^[0-9]+$ ]] || \
      die "${pf} names no pid, so cleanup cannot tell whether a spiced from the launch still runs; its run files stay in ${WORK}. Such a spiced holds $(logfile) open: find it with lsof $(logfile), stop it, and remove ${pf}"
  elif [[ -f "$identf" ]]; then
    IFS=$'\t' read -r pid _ <"$identf" || true
    [[ "$pid" =~ ^[0-9]+$ ]] || \
      die "${identf} names no pid, so cleanup cannot tell whether a spiced from the launch still runs; its run files stay in ${WORK}. Such a spiced holds $(logfile) open: find it with lsof $(logfile), stop it, and remove ${identf}"
  fi
  # Both records come from one launch, so they name one pid. When they do not, either may
  # name the launched spiced, so neither one's state can show that it exited.
  if [[ -f "$pf" && -f "$identf" ]]; then
    local id_pid=""
    IFS=$'\t' read -r id_pid _ <"$identf" || true
    [[ "$id_pid" == "$pid" ]] || \
      die "${pf} names pid ${pid} but ${identf} names ${id_pid:-no pid}, so cleanup cannot tell which process the launch started; its run files stay in ${WORK}. Check pid ${pid}${id_pid:+ and pid ${id_pid}} with ps -p, stop the spiced launched there, and remove both files"
  fi
  if [[ -n "$pid" ]]; then
    if process_is_stopped "$pid"; then
      rm -f "$pf" "$identf"
      CLEANUP_PID="$pid"
      echo "pid ${pid} is already gone"
    else
      [[ -f "$identf" ]] || die "no process identity at ${identf}; refusing to signal pid ${pid}"
      local want_pid want_exe want_start
      IFS=$'\t' read -r want_pid want_exe want_start <"$identf"
      [[ "$pid" == "$want_pid" ]] || die "pidfile ${pid} does not match identity ${want_pid}; refusing to signal"
      local bin
      bin="$(cat "$(binfile)" 2>/dev/null || true)"
      same_exe "$bin" "$want_exe" || die "identity exe ${want_exe} does not match $(binfile); refusing to signal pid ${pid}"
      local id_rc=0
      process_matches_identity "$pid" "$want_exe" "$want_start" || id_rc=$?
      (( id_rc != 3 )) || die "the identity of pid ${pid} cannot be read, so it may be the launched spiced; refusing to signal it. Its run files stay in ${WORK}; check it with ps -p ${pid}"
      (( id_rc == 0 )) || die "pid ${pid} is not the launched spiced (exe/starttime mismatch); refusing to signal"
      kill -TERM "$pid" 2>/dev/null || true
      local i deadline
      # check and compare read the log after this, so spiced gets 30 s to finish it.
      deadline=$((SECONDS + 30))
      while (( SECONDS < deadline )); do
        process_is_stopped "$pid" && break
        sleep 0.1
      done
      if ! process_is_stopped "$pid"; then
        id_rc=0
        process_matches_identity "$pid" "$want_exe" "$want_start" || id_rc=$?
        if (( id_rc != 0 )); then
          # A dying process can lose its executable before it is gone, so only one that
          # still runs is refused.
          local why="no longer matches the launch record"
          (( id_rc != 3 )) || why="cannot be read now"
          process_is_stopped "$pid" || \
            die "pid ${pid} still runs 30 s after TERM, and its identity ${why}, so it was not sent KILL; its run files stay in ${WORK}. Check it with ps -p ${pid}, and run cleanup again once it has exited"
        else
          kill -KILL "$pid" 2>/dev/null || true
          CLEANUP_KILLED=1
          for i in $(seq 1 40); do
            process_is_stopped "$pid" && break
            sleep 0.1
          done
          process_is_stopped "$pid" || die "pid ${pid} did not exit after SIGKILL; its run files stay in ${WORK}"
        fi
      fi
      rm -f "$pf" "$identf"
      CLEANUP_PID="$pid"
      echo "stopped pid ${pid}"
    fi
  else
    echo "no pidfile; nothing to stop"
  fi
  unlock_work
}

run_one_side() {
  local label="$1"
  local binary="$2"
  local ev="$3"
  local work
  work="$(mktemp -d "/tmp/spice-secret-error-redaction-${label}.XXXXXX" 2>/dev/null)" || die "cannot create a work directory in /tmp for the ${label} side"
  SIDE_WORKS="${SIDE_WORKS}${work}"$'\n'
  SIDE_OUTPUT="$(mktemp -d "${work}-output.XXXXXX" 2>/dev/null)" || die "cannot create a directory in /tmp for the output of the ${label} side"
  SIDE_RUNNING_WORK="$work"
  SIDE_OUT_SENT=0
  SIDE_ERR_SENT=0
  SIDE_OUT_COPIED=0
  SIDE_ERR_COPIED=0
  SIDE_OUT_FAILED=""
  SIDE_ERR_FAILED=""
  SIDE_STARTING=1
  (
    # This subshell runs no side of its own, and writes to its own files only.
    SIDE_STARTING=""
    ERR_FD=2
    SHELL_STDERR=""
    HTTP_ADDR=""
    FLIGHT_ADDR=""
    METRICS_ADDR=""
    pick_free_addrs
    WORK="$work"
    SPICED="$binary"
    EVIDENCE="$ev"
    LABEL="$label"
    verify_status=0
    side_done=0
    # Reads LABEL, a variable of this subshell, not run_one_side's label: after a set -e
    # exit, bash runs this trap once that function's locals are gone.
    cleanup_on_exit() {
      local trap_status=$?
      local status="$verify_status"
      if (( status == 0 && trap_status != 0 )); then
        status="$trap_status"
      fi
      if (( status == 0 )) && [[ "$side_done" != 1 ]]; then
        # A signal ends the side with status 0 in this trap on bash 3.2.
        echo "error: the ${LABEL} side ended before it finished, so its evidence is incomplete" >&2
        status=1
      fi
      # A signal now must not end cleanup before it stops what the side launched. It is
      # ignored (''), not handled, so the commands cleanup runs ignore it too: a signal to
      # the whole process group (Ctrl-C, timeout) cannot kill one of them and end cleanup
      # through set -e.
      trap '' TERM INT
      rollback_spawn
      unlock_work
      local cleanup_status=0
      ( trap unlock_work EXIT; trap '' TERM INT; cmd_cleanup ) || cleanup_status=$?
      # A spiced cleanup could not stop from the run files (a pid file it could not use, or
      # one naming another process) is stopped from this side's own launch record.
      local stop_rc=0
      stop_own_children "$LAUNCHED_PID" || stop_rc=$?
      if (( stop_rc != 0 )); then
        echo "error: spiced pid ${LAUNCHED_PID} still ran after cleanup, so the ${LABEL} side stopped it from its own launch record$( (( stop_rc != 2 )) || echo ", but it still runs after TERM and KILL; check it with ps -p ${LAUNCHED_PID}")" >&2
        (( cleanup_status != 0 )) || cleanup_status=1
      fi
      if (( status != 0 )); then
        exit "$status"
      fi
      if (( cleanup_status != 0 )); then
        echo "error: cleanup failed after successful ${LABEL} verification (status ${cleanup_status})" >&2
        exit "$cleanup_status"
      fi
    }
    trap cleanup_on_exit EXIT
    # compare forwards a signal to the side as TERM (a background side ignores INT).
    # on_signal exits through the EXIT trap with its status, and first ignores any further
    # TERM, which could end that trap before it stops what the side launched.
    trap 'on_signal 143' TERM
    cmd_seed
    cmd_launch
    cmd_doctor
    drive_status
    # Stop spiced before reading its log, so a line it writes after the status was
    # captured, up to its exit, is read too.
    cmd_cleanup
    require_clean_exit
    scan_log
    echo "drive complete ${EVIDENCE} label=${LABEL}"
    side_done=1
  ) 2>/dev/null >"${SIDE_OUTPUT}/stdout" 2>"${SIDE_OUTPUT}/stderr" 4>&- &
  SIDE_PID=$!
  wait_side
}

# Checks the evidence `drive` wrote. Every side must have reached the S3 error the
# fake key triggers (`InvalidAccessKeyId`) in both the status and the log, or an
# absent canary proves nothing. The candidate must keep the canary out of the status
# JSON and the log. In `compare`, the baseline must leak it in both, or it is not a
# build without the redaction.
# The verdict goes to verdict.txt in the evidence directory, then to compare's stdout, or
# its stderr when it fails, the way compare writes its own lines.
verify_evidence() {
  local mode="$1" rc=0
  # bash's own error, when it cannot open verdict.txt, goes nowhere, and die names the file.
  { python3 - "$EVIDENCE" "$FAKE_KEY" "$mode" >"$EVIDENCE/verdict.txt" 2>&1 <<'PY'
import json, pathlib, sys
ev, key, mode = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]

def count(log, label, name):
    values = [l.split("=", 1)[1] for l in log.splitlines() if l.startswith(f"{name}=")]
    if len(values) != 1 or not values[0].isdigit():
        raise SystemExit(f"{label}: {label}/log-grep.txt has no single {name}=N line")
    return int(values[0])

def side(label, errors):
    text = (ev / label / "datasets.json").read_text(encoding="utf-8")
    row = next((d for d in json.loads(text) if d.get("name") == "nation"), None)
    msg = (row or {}).get("error_message") or ""
    log = (ev / label / "log-grep.txt").read_text(encoding="utf-8")
    if "InvalidAccessKeyId" not in msg:
        errors.append(f"{label} error_message does not name InvalidAccessKeyId, so the S3 error that carries the key was not reached")
    if count(log, label, "log_error_lines") == 0:
        errors.append(f"{label} log has no line naming InvalidAccessKeyId, so the log did not record the error that carries the key")
    return text, count(log, label, "log_matches")

errors = []
text, matches = side("candidate", errors)
if key in text:
    errors.append("candidate /v1/datasets?status=true contains the canary")
if matches != 0:
    errors.append(f"candidate log has {matches} line(s) with the canary")
if mode == "compare":
    btext, bmatches = side("baseline", errors)
    if key not in btext:
        errors.append("baseline /v1/datasets?status=true does not contain the canary, so it is not a build without the redaction")
    if bmatches == 0:
        errors.append("baseline log has no line with the canary, so it is not a build without the redaction")
if errors:
    raise SystemExit(f"{mode} failed:\n- " + "\n- ".join(errors))
if mode == "compare":
    print(f"compare ok: baseline leaks the canary (status JSON, {bmatches} log line(s)); candidate does not")
else:
    print("check ok: candidate reached InvalidAccessKeyId in the status and the log, and kept the canary out of both")
PY
  } 2>/dev/null || rc=$?
  [[ -f "$EVIDENCE/verdict.txt" ]] || die "cannot write the verdict to $EVIDENCE/verdict.txt"
  if (( rc == 0 )); then
    write_out cat "$EVIDENCE/verdict.txt"
  else
    write_out --stderr cat "$EVIDENCE/verdict.txt"
  fi
  return "$rc"
}

cmd_check() {
  divert_shell_stderr
  [[ -n "$SPICED" && -n "$EVIDENCE" ]] || die "--spiced --evidence are required"
  local candidate
  candidate="$(resolve_spiced "$SPICED")"
  # Each run writes and verifies its own directory, so a concurrent run sharing
  # --evidence cannot replace the files this run checks.
  mkdir -p "$EVIDENCE" 2>/dev/null || die "cannot create --evidence $EVIDENCE"
  # EVIDENCE keeps the path given until its new directory exists, so an error names it.
  local ev_dir
  ev_dir="$(mktemp -d "${EVIDENCE}/check.XXXXXX" 2>/dev/null)" || die "cannot create a directory in --evidence $EVIDENCE"
  EVIDENCE="$ev_dir"
  NOTES_FILE="$EVIDENCE/notes.txt"
  write_out printf '%s\n' "check candidate=${candidate} evidence=${EVIDENCE}"
  run_one_side candidate "$candidate" "$EVIDENCE"
  verify_evidence check
  RUN_PASSED=1
  write_out printf '%s\n' "evidence ${EVIDENCE}"
}

cmd_compare() {
  divert_shell_stderr
  [[ -n "$BASELINE_SPICED" && -n "$CANDIDATE_SPICED" && -n "$EVIDENCE" ]] || \
    die "--baseline-spiced --candidate-spiced --evidence are required"
  BASELINE_SPICED="$(resolve_spiced "$BASELINE_SPICED")"
  CANDIDATE_SPICED="$(resolve_spiced "$CANDIDATE_SPICED")"
  mkdir -p "$EVIDENCE" 2>/dev/null || die "cannot create --evidence $EVIDENCE"
  # EVIDENCE keeps the path given until its new directory exists, so an error names it.
  local ev_dir
  ev_dir="$(mktemp -d "${EVIDENCE}/compare.XXXXXX" 2>/dev/null)" || die "cannot create a directory in --evidence $EVIDENCE"
  EVIDENCE="$ev_dir"
  NOTES_FILE="$EVIDENCE/notes.txt"
  write_out printf '%s\n' "compare baseline=${BASELINE_SPICED} candidate=${CANDIDATE_SPICED} evidence=${EVIDENCE}"
  run_one_side baseline "$BASELINE_SPICED" "$EVIDENCE"
  run_one_side candidate "$CANDIDATE_SPICED" "$EVIDENCE"
  verify_evidence compare
  RUN_PASSED=1
  write_out printf '%s\n' "evidence ${EVIDENCE}"
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  cmd="${1:-}"
  shift || true
  # The traps come before parse_args, so a signal while it reports an error (from a child,
  # die) still runs the EXIT trap, which stops that child.
  trap on_exit EXIT
  # A signal exits through the EXIT trap with its own status, once a running compare side
  # has stopped (see on_signal).
  trap 'on_signal 143' TERM; trap 'on_signal 130' INT
  COMMAND_STATE=running
  # compare and check send bash's own writes to a file from the start, argument errors
  # included (see divert_shell_stderr).
  case "$cmd" in compare | check) divert_shell_stderr ;; esac
  parse_args "$@"
  # Without procfs, the process identity checks read a pid's executable with lsof.
  case "$cmd" in
    seed | "" | -h | --help) ;;
    *) [[ -d /proc/self ]] || require_cmd lsof ;;
  esac
  case "$cmd" in
    seed) cmd_seed ;;
    launch) cmd_launch ;;
    doctor) cmd_doctor ;;
    drive) cmd_drive ;;
    cleanup) cmd_cleanup ;;
    check) cmd_check ;;
    compare) cmd_compare ;;
    ""|-h|--help) usage ;;
    *) usage; die "unknown command: $cmd" ;;
  esac
  COMMAND_STATE=done
fi
