#!/usr/bin/env bash
# Drive a real spiced and poll /v1/ready vs /v1/ready?allow_unhealthy=true.
# Subcommands: seed | launch | doctor | poll | cleanup | compare
set -euo pipefail
# A caller's CDPATH would make cd print the directory it enters, into the paths this
# helper takes from $(cd ... && pwd).
unset CDPATH

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  cat <<'EOF'
verify-ready-allow-unhealthy.sh <seed|launch|doctor|poll|cleanup|compare> [flags]

  seed     --work DIR
  launch   --spiced PATH --work DIR [--http ADDR] [--flight ADDR] [--metrics ADDR]
  doctor   --work DIR --http ADDR [--spiced PATH]
  poll     --work DIR --http ADDR --evidence DIR --label LABEL [--seconds N]
  cleanup  --work DIR
  compare  --baseline-spiced PATH --candidate-spiced PATH --evidence DIR [--seconds N]
EOF
}

# The message is written from a child and bounded (say_bounded), so a caller that has
# stopped reading stderr delays the exit by at most 2 s, and a signal still ends it.
die() { say_bounded "error: $*"; rollback_launch; unlock_work; exit 1; }

# The children a launch in progress started, one "pid|start time" per line. If the
# launch fails they are stopped, each only while its start time still names it (they
# are this shell's own children, but a reaped pid can be reused).
LAUNCH_CHILDREN=""
LAUNCH_SUBSHELL=""
# Every child a launch in this shell started, kept after the launch succeeds, so a compare
# side can stop one that cleanup could not stop from the run files.
LAUNCHED_PIDS=""
track_child() {
  local before="$LAUNCH_CHILDREN" start=""
  # Registered before its start time is read, so a failed read still rolls it back.
  LAUNCH_SUBSHELL="$BASH_SUBSHELL"
  LAUNCH_CHILDREN="${before}$1|"$'\n'
  LAUNCHED_PIDS="${LAUNCHED_PIDS:+$LAUNCHED_PIDS }$1"
  start="$(process_stat_field "$1" 19)" || start=""
  [[ -n "$start" ]] || die "cannot read the start time of pid $1, which this launch just started, so no later check could tell it from another process"
  LAUNCH_CHILDREN="${before}$1|${start}"$'\n'
}
# Whether PID is a child this shell started and has not reaped, running or stopped. Until
# it is reaped its pid cannot be reused, so it is still the process this shell started.
own_unreaped_child() {
  local p
  for p in $(jobs -rp) $(jobs -sp); do
    [[ "$p" != "$1" ]] || return 0
  done
  return 1
}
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
  f="$(mktemp "/tmp/spice-ready-allow-unhealthy-shell.XXXXXX" 2>/dev/null)" || die "cannot create a file in /tmp for this run's own diagnostics; check that /tmp is writable"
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

# poll writes only into a new directory, which it claims by creating it, so its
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
      die "${r} is not a regular file, so this helper does not read it as a run record (a FIFO would block it). The spiced and the source launched in $WORK hold $(logfile) and $WORK/source.log open: if one may still run, find it with lsof on that log and stop it; then remove ${r} and run the command again"
  done
}

# 0 while PID runs with start time START; 1 once it has exited or the pid names another
# process; 3 while it runs but its start time cannot be read. A child this shell has not
# reaped is still the one launch started, start time unread: on macOS, ps lists no start
# time for a process that is exiting.
child_state() {
  local got
  ! own_unreaped_child "$1" || return 0
  process_gone "$1" && return 1
  got="$(process_stat_field "$1" 19)"
  [[ -n "$got" ]] || return 3
  [[ "$got" == "$2" ]] || return 1
  return 0
}
# Stops what a failed launch started (TERM, then KILL) and removes its run files. A
# child it cannot stop keeps its files, so cleanup can try again. Runs only in the
# shell that launched: a die inside $(...) leaves it to that shell.
rollback_launch() {
  [[ -n "$LAUNCH_CHILDREN" && "$BASH_SUBSHELL" == "$LAUNCH_SUBSHELL" ]] || return 0
  local entry pid start i state survived="" unverified=""
  while IFS= read -r entry; do
    [[ -n "$entry" ]] || continue
    pid="${entry%%|*}"
    start="${entry#*|}"
    if [[ -z "$start" ]]; then
      # Its start time could not be read. While it is this shell's unreaped child its pid
      # cannot have been reused, so that is what each signal checks instead.
      if own_unreaped_child "$pid"; then
        kill "$pid" 2>/dev/null || true
        for i in $(seq 1 20); do
          own_unreaped_child "$pid" || break
          sleep 0.25
        done
        if own_unreaped_child "$pid"; then
          kill -KILL "$pid" 2>/dev/null || true
          for i in $(seq 1 20); do
            own_unreaped_child "$pid" || break
            sleep 0.25
          done
        fi
        if own_unreaped_child "$pid"; then
          survived="$survived $pid"
        fi
      elif ! process_gone "$pid"; then
        unverified="$unverified $pid"
      fi
      continue
    fi
    state=0
    child_state "$pid" "$start" || state=$?
    if (( state == 0 )); then
      kill "$pid" 2>/dev/null || true
      for i in $(seq 1 20); do
        state=0
        child_state "$pid" "$start" || state=$?
        (( state == 0 )) || break
        sleep 0.25
      done
    fi
    if (( state == 0 )); then
      kill -KILL "$pid" 2>/dev/null || true
      for i in $(seq 1 20); do
        state=0
        child_state "$pid" "$start" || state=$?
        (( state == 0 )) || break
        sleep 0.25
      done
    fi
    case "$state" in
      0) survived="$survived $pid" ;;
      3) unverified="$unverified $pid" ;;
    esac
  done <<< "$LAUNCH_CHILDREN"
  LAUNCH_CHILDREN=""
  if [[ -n "$unverified" ]]; then
    echo "error: launch cannot tell whether pid(s)$unverified, which it started, still run (their start time cannot be read); its run files stay in $WORK, so check them with ps -p and run cleanup --work $WORK" >&2
  fi
  if [[ -n "$survived" ]]; then
    echo "error: launch could not stop pid(s)$survived; run cleanup --work $WORK" >&2
  fi
  [[ -z "$survived$unverified" ]] || return 0
  rm -f "$(pidfile)" "$(identityfile)" "$WORK/spiced.binary" "$WORK/spiced.version" "$WORK/http.addr" \
    "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK"/source.handshake.*
}
# On every exit: a set -e exit skips die.
release_on_exit() { rollback_launch; unlock_work; }

# The work directories compare made. They are removed at exit, and only when the whole
# run passed, unless KEEP=1; otherwise their paths are printed.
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
  rollback_launch
  unlock_work
  stop_running_side
  finish_side_works "$status"
  settle_shell_stderr
  [[ -z "$forced" ]] || exit "$status"
}

# seed and launch write files in WORK, and cleanup deletes some, so the helper works only
# in a directory seed made its own: one that was new or empty, which seed marks with
# WORK_MARK.
WORK_MARK=".verify-ready-allow-unhealthy"
claim_work() {
  [[ ! -e "$WORK/$WORK_MARK" ]] || return 0
  local entry
  for entry in "$WORK"/* "$WORK"/.[!.]* "$WORK"/..?*; do
    [[ -e "$entry" || -L "$entry" ]] || continue
    [[ "$entry" != "$WORK/.helper.lock" ]] || continue
    die "refusing to use $WORK: it is not empty, and seed did not make it (no $WORK_MARK there); pass a new or empty directory"
  done
  : > "$WORK/$WORK_MARK"
}
require_claimed_work() {
  [[ -f "$WORK/$WORK_MARK" ]] || \
    die "$WORK was not made by seed (no $WORK_MARK there); run seed on a new or empty directory first"
}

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
  # The pid of the shell that holds the lock: in a subshell, such as a compare side, $$
  # names the parent shell. bash 3.2 has no BASHPID, so a child sh reports its parent.
  if [[ -n "${BASHPID:-}" ]]; then
    echo "$BASHPID" >"$lock/pid"
  else
    sh -c 'echo "$PPID"' >"$lock/pid"
  fi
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
      --seconds)
        # A poll takes at least one sample, and the bound keeps the value inside bash's
        # integers.
        [[ "${2:-}" =~ ^[1-9][0-9]{0,5}$ ]] || die "--seconds must be a whole number of seconds from 1 to 999999, such as 330; not '${2:-}'"
        SECONDS_N="$2"; shift 2 ;;
      --baseline-spiced) need_value "$@"; BASELINE_SPICED="$2"; shift 2 ;;
      --candidate-spiced) need_value "$@"; CANDIDATE_SPICED="$2"; shift 2 ;;
      --help|-h) usage; COMMAND_STATE=done; exit 0 ;;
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
  identity_in_record "$1" "$(source_identityfile)"
}

# Whether PID is the process RECORD describes. The start time decides: a reused pid
# starts later than the process recorded. 0 when the record names PID, PID has the
# recorded start time, and it runs the recorded executable; 1 when PID's start time
# differs, so PID now names another process; 3 when that cannot be told: no complete
# record for PID, PID's start time or executable cannot be read, or it has the recorded
# start time but another executable. On a match, MATCHED_EXE is PID's executable.
identity_in_record() {
  local pid="$1" file="$2" record rec_pid exe starttime got_exe got_start
  [[ -n "$pid" ]] || return 1
  record="$(cat "$file" 2>/dev/null || true)"
  rec_pid="$(printf '%s\n' "$record" | awk -F= '/^pid=/{print $2}')"
  exe="$(printf '%s\n' "$record" | awk -F= '/^exe=/{print substr($0,5)}')"
  starttime="$(printf '%s\n' "$record" | awk -F= '/^starttime=/{print $2}')"
  [[ "$rec_pid" == "$pid" && -n "$exe" && -n "$starttime" ]] || return 3
  got_start="$(process_stat_field "$pid" 19)"
  [[ -n "$got_start" ]] || return 3
  [[ "$got_start" == "$starttime" ]] || return 1
  got_exe="$(process_exe "$pid")"
  [[ -n "$got_exe" ]] && same_exe "$got_exe" "$exe" || return 3
  MATCHED_EXE="$got_exe"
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

# Gone (no process has the pid), or an unreaped zombie (kill -0 still succeeds for state Z).
process_gone() {
  [[ -n "$1" ]] || return 0
  if kill -0 "$1" 2>/dev/null; then
    [[ "$(process_stat_field "$1" 0)" == "Z" ]]
  else
    ! process_listed "$1"
  fi
}

# TERM, then KILL, each only while CHECK (identity_matches or source_identity_matches)
# says PID is the process launched here. Returns 0 once PID has exited or names another
# process; 1, signalling nothing, when CHECK says from the start that it is another
# process; 3, signalling nothing, when CHECK cannot tell from the start; 4 when 5 s after
# TERM it still runs and CHECK cannot tell then, so it was not sent KILL; and 2 when 5 s
# after KILL it still runs and is, or may still be, the launched one.
stop_pid_if_ours() {
  local pid="$1" check="$2" rc=0 i killed=""
  [[ -n "$pid" ]] || return 0
  "$check" "$pid" || rc=$?
  case "$rc" in
    0) ;;
    1) return 1 ;;
    *) return 3 ;;
  esac
  kill "$pid" 2>/dev/null || true
  for i in $(seq 1 20); do
    process_gone "$pid" && break
    sleep 0.25
  done
  if ! process_gone "$pid"; then
    rc=0
    "$check" "$pid" || rc=$?
    if (( rc == 0 )); then
      kill -KILL "$pid" 2>/dev/null || true
      killed=1
      for i in $(seq 1 20); do
        process_gone "$pid" && break
        sleep 0.25
      done
    fi
  fi
  wait "$pid" 2>/dev/null || true
  process_gone "$pid" && return 0
  rc=0
  "$check" "$pid" || rc=$?
  (( rc != 1 )) || return 0
  # 4: still running 5 s after TERM, with an identity that could not be read then, so it
  # was not sent KILL.
  [[ -n "$killed" ]] || return 4
  return 2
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

# Sets RECORDED_PID to the pid in FILE, which an earlier launch wrote, or to nothing when
# there is no FILE. Dies when FILE exists but cannot be read or names no pid: launch
# cannot then tell whether the WHAT it recorded still runs. Such a process holds LOG
# open. Not for $(...), where die would end only the subshell.
RECORDED_PID=""
recorded_pid() {
  local file="$1" what="$2" log="$3"
  RECORDED_PID=""
  [[ -e "$file" ]] || return 0
  RECORDED_PID="$(cat "$file" 2>/dev/null)" || die "cannot read $file, so launch cannot tell whether the $what an earlier launch started still runs; check it, and run cleanup"
  [[ "$RECORDED_PID" =~ ^[0-9]+$ ]] || die "$file names no pid, so launch cannot tell whether the $what an earlier launch started still runs. Such a $what holds $log open: find it with lsof $log, stop it, and remove $file"
}

start_failing_source() {
  require_cmd python3
  # Files an earlier run left behind name a process this launch did not start: refuse
  # if that source is still running, otherwise clear them before the handshake.
  local old_pid
  recorded_pid "$(source_pidfile)" source "$WORK/source.log"
  old_pid="$RECORDED_PID"
  if [[ -n "$old_pid" ]] && ! process_gone "$old_pid"; then
    local rc=0
    source_identity_matches "$old_pid" || rc=$?
    (( rc == 1 )) || die "source already running in $WORK (pid $old_pid), or its identity cannot be read; run cleanup first"
  fi
  rm -f "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK"/source.handshake.*
  # From starting the source until its pid is recorded, a signal waits (hold_signals), so
  # the EXIT trap knows the source to stop.
  hold_signals
  python3 - "$WORK/data/nation.csv" "$WORK/source.handshake" <<'PY' > "$WORK/source.log" 2>&1 &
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
  # Tracked before any file is written, so a failed launch stops it; then the pid file
  # before the identity, so a launch stopped between the two leaves a pid cleanup finds
  # (and refuses to signal without an identity).
  track_child "$py_pid"
  release_signals
  echo "$py_pid" > "$(source_pidfile)"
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
    die "source HTTP server (pid $py_pid) did not report its pid and port within 10s (got '${src_pid} ${src_port}')"
  fi
  write_source_identity "$py_pid"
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
  identity_in_record "$1" "$(identityfile)"
}

# Probes go straight to the address: -q skips ~/.curlrc and --noproxy '*' any proxy
# in the environment, either of which could answer in place of spiced.
# The status of an answer that arrived whole within 2 s, or `curl_exit_N` when none did:
# a request that times out after the headers still reports their status.
http_code() {
  local url="$1" code rc=0
  code="$(curl -q --noproxy '*' -sS -o /dev/null -w '%{http_code}' --max-time 2 "$url")" || rc=$?
  if (( rc != 0 )); then
    echo "curl_exit_$rc"
  else
    echo "$code"
  fi
}

# The body of a 200 that arrived whole within 2 s; nothing otherwise.
http_body() {
  local url="$1" out
  out="$(curl -q --noproxy '*' -sS --max-time 2 -w '\n%{http_code}' "$url")" || return 0
  [[ "${out##*$'\n'}" == "200" ]] || return 0
  printf '%s' "${out%$'\n'*}"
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
    require_cmd lsof
    [[ "$(lsof -a -nP -p "$pid" -iTCP@"$addr" -sTCP:LISTEN -Fn 2>/dev/null | sed -n 's/^n//p' | head -n 1)" == "$addr" ]]
  fi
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
  mkdir -p "$WORK"
  WORK="$(cd "$WORK" && pwd)"
  require_regular_records "$(pidfile)" "$(identityfile)" "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK/spiced.version" "$WORK/http.addr"
  claim_work
  mkdir -p "$WORK/data"
  cat > "$WORK/data/nation.csv" <<'CSV'
n_nationkey,n_name,n_regionkey
0,ALGERIA,0
1,ARGENTINA,1
CSV
  write_spicepod "http://127.0.0.1:9/nation.csv"
  echo "seeded $WORK"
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

cmd_launch() {
  parse_args "$@"
  require_cmd curl
  # The source is a python3 server, and on Linux start times are read through python3.
  require_cmd python3
  [[ -n "$SPICED" && -n "$WORK" ]] || die "launch needs --spiced and --work"
  [[ -f "$WORK/spicepod.yaml" ]] || die "seed $WORK first"
  # The identity records the file the path names now, so a symlink moved after launch
  # still names the running spiced.
  local given="$SPICED"
  SPICED="$(real_path "$given")" || SPICED=""
  [[ -n "$SPICED" && -f "$SPICED" && -x "$SPICED" ]] || die "not an executable file: $given"
  WORK="$(cd "$WORK" && pwd)"
  require_regular_records "$(pidfile)" "$(identityfile)" "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK/spiced.version" "$WORK/http.addr"
  require_claimed_work
  lock_work
  # Every later check tells a process launch started from a reused pid by its start time.
  [[ -n "$(process_stat_field "$$" 19)" ]] || \
    die "cannot read process start times (/proc/PID/stat, or ps -o lstart), so launch could not tell the processes it starts from others later; nothing was started"
  HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:18490}"
  FLIGHT_ADDR="${FLIGHT_ADDR:-127.0.0.1:15451}"
  METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:19490}"
  # spiced logs the address it binds as IPv4:port; launch waits for that line.
  [[ "$HTTP_ADDR" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}:[0-9]+$ ]] || \
    die "--http must be an IPv4 address and port, such as 127.0.0.1:18490, not $HTTP_ADDR"
  # On 0.0.0.0 another process can bind a more specific address on the same port and
  # answer in place of spiced, while spiced still holds its own socket.
  [[ "${HTTP_ADDR%:*}" != "0.0.0.0" ]] || \
    die "--http must name one address, such as 127.0.0.1:${HTTP_ADDR##*:}, not 0.0.0.0"

  if [[ -e "$(pidfile)" ]]; then
    local old_spiced rc=0
    recorded_pid "$(pidfile)" spiced "$(logfile)"
    old_spiced="$RECORDED_PID"
    if ! process_gone "$old_spiced"; then
      identity_matches "$old_spiced" || rc=$?
      (( rc == 1 )) || die "already running in $WORK (pid $old_spiced), or its identity cannot be read; run cleanup first"
    fi
  fi
  if curl -q --noproxy '*' -s -o /dev/null --max-time 2 "http://${HTTP_ADDR}/health"; then
    die "something is already listening on $HTTP_ADDR"
  fi

  start_failing_source
  write_spicepod "http://127.0.0.1:${SOURCE_PORT}/nation.csv"

  local log
  log="$(logfile)"
  # spiced logs its version and runtime-http the bind at info; a caller's SPICED_LOG,
  # even an empty one, must not hide either.
  # From starting spiced until its pid is recorded, a signal waits (hold_signals), so
  # the EXIT trap knows the spiced to stop.
  hold_signals
  (cd "$WORK" && { [[ -z "${SPICED_LOG+set}" ]] || export SPICED_LOG="${SPICED_LOG:+$SPICED_LOG,}spiced=info,runtime::http=info"; } \
    && exec "$SPICED" --telemetry-enabled=false \
    --http "$HTTP_ADDR" --flight "$FLIGHT_ADDR" --metrics "$METRICS_ADDR" . \
    > "$log" 2>&1) &
  local pid=$!
  # As for the source: tracked first, then the pid file, then the identity.
  track_child "$pid"
  release_signals
  echo "$pid" > "$(pidfile)"
  write_identity "$pid" "$SPICED"
  echo "$SPICED" > "$WORK/spiced.binary"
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
      owns_listener "$pid" "$HTTP_ADDR" || \
        die "/health on $HTTP_ADDR answered, but pid $pid does not hold its listening socket"
      # The version as the running spiced reported it, not a later --version of a path
      # that may since name another build.
      local banner
      banner="$(sed -n 's/.*Starting runtime \(.*\)$/\1/p' "$log" | head -n 1)"
      startup_version "$banner" > "$WORK/spiced.version"
      # Published last: doctor and poll accept only an address a launch completed.
      echo "$HTTP_ADDR" > "$WORK/http.addr"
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

# The version and allocator from what follows "Starting runtime " in spiced's first
# line: "VERSION", or "VERSION (allocator: NAME)" for a build with an allocator other
# than its default. Prints version= and allocator= lines.
startup_version() {
  local banner="$1"
  if [[ -z "$banner" ]]; then
    printf 'version=unknown: no startup line in spiced.log\nallocator=unknown\n'
  elif [[ "$banner" =~ ^(.+)\ \(allocator:\ ([^()]+)\)$ ]]; then
    printf 'version=%s\nallocator=%s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}"
  else
    printf 'version=%s\nallocator=default\n' "$banner"
  fi
}

# The address a completed launch recorded. doctor and poll accept only that address,
# and check before and after their requests that the recorded spiced still runs and
# holds its listening socket: then it held the socket throughout, so every answer in
# between came from it.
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
  require_regular_records "$(pidfile)" "$(identityfile)" "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK/spiced.version" "$WORK/http.addr"
  require_launched_endpoint
  local pid
  pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  identity_matches "$pid" || die "identity does not match pid in $WORK"
  owns_listener "$pid" "$HTTP_ADDR" || die "spiced pid $pid does not hold the listening socket on $HTTP_ADDR"
  if [[ -n "$SPICED" ]]; then
    # Compare with the executable of the process just verified, not a second read of
    # the identity file.
    local want
    want="$(real_path "$SPICED")" || die "cannot resolve --spiced $SPICED to a file"
    same_exe "$MATCHED_EXE" "$want" || die "pid $pid runs $MATCHED_EXE, not $want"
  fi
  local health ready
  health="$(http_code "http://${HTTP_ADDR}/health")"
  [[ "$health" == "200" ]] || die "GET /health -> $health"
  ready="$(http_code "http://${HTTP_ADDR}/v1/ready")"
  [[ "$ready" == "200" || "$ready" == "503" ]] || die "GET /v1/ready -> $ready"
  local datasets
  datasets="$(http_body "http://${HTTP_ADDR}/v1/datasets?status=true")"
  local nation missing
  nation="$(dataset_status "$datasets" nation)"
  missing="$(dataset_status "$datasets" missing)"
  [[ "$nation" != "absent" && "$nation" != "unreadable" ]] || die "nation not listed ($nation)"
  [[ "$missing" != "absent" && "$missing" != "unreadable" ]] || die "missing not listed ($missing)"
  { identity_matches "$pid" && owns_listener "$pid" "$HTTP_ADDR"; } || \
    die "spiced pid $pid exited, changed, or released $HTTP_ADDR while doctor ran"
  echo "doctor ok health=$health ready=$ready nation=$nation missing=$missing"
}

cmd_poll() {
  parse_args "$@"
  require_cmd curl
  [[ -n "$WORK" && -n "$HTTP_ADDR" && -n "$EVIDENCE" && -n "$LABEL" ]] || \
    die "poll needs --work --http --evidence --label"
  # A label names one entry inside the evidence directory, so it is one plain name.
  [[ "$LABEL" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || \
    die "--label must be one name of letters, digits, '.', '_' and '-' that starts with a letter or digit, such as candidate; not ${LABEL}"
  WORK="$(cd "$WORK" && pwd)"
  require_regular_records "$(pidfile)" "$(identityfile)" "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" "$WORK/spiced.version" "$WORK/http.addr"
  require_launched_endpoint
  local poll_pid
  poll_pid="$(cat "$(pidfile)" 2>/dev/null || true)"
  identity_matches "$poll_pid" || die "identity does not match pid in $WORK"
  owns_listener "$poll_pid" "$HTTP_ADDR" || die "spiced pid $poll_pid does not hold the listening socket on $HTTP_ADDR"
  claim_label_dir "$EVIDENCE/$LABEL"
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
  local version allocator
  version="$(sed -n 's/^version=//p' "$WORK/spiced.version" 2>/dev/null || true)"
  allocator="$(sed -n 's/^allocator=//p' "$WORK/spiced.version" 2>/dev/null || true)"

  echo "unix,plain,allow_unhealthy,nation,missing" > "$dest/poll.csv"
  local prev_allow=""
  local flips=0
  local samples=0
  local allow_200=0
  local allow_503=0
  local plain_200=0
  local plain_503=0
  local plain_failed=0
  local allow_failed=0
  local deadline=$((SECONDS + SECONDS_N)) first=1
  # The first sample is taken whatever the clock says, so no poll is empty.
  while [[ -n "$first" ]] || (( SECONDS < deadline )); do
    first=""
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
      curl_exit_*) plain_failed=$((plain_failed + 1)) ;;
    esac
    case "$allow" in
      200) allow_200=$((allow_200 + 1)) ;;
      503) allow_503=$((allow_503 + 1)) ;;
      curl_exit_*) allow_failed=$((allow_failed + 1)) ;;
    esac
    # Flips are counted between answers that arrived whole.
    if [[ "$allow" != curl_exit_* ]]; then
      if [[ -n "$prev_allow" && "$prev_allow" != "$allow" ]]; then
        flips=$((flips + 1))
      fi
      prev_allow="$allow"
    fi
    sleep 1
  done
  if ! { identity_matches "$poll_pid" && owns_listener "$poll_pid" "$HTTP_ADDR"; }; then
    mv "$dest/poll.csv" "$dest/poll.rejected.csv"
    die "spiced pid $poll_pid exited, changed, or released $HTTP_ADDR during the poll; its samples, in $dest/poll.rejected.csv, are not evidence"
  fi

  if [[ -f "$(logfile)" ]]; then
    cp "$(logfile)" "$dest/spiced.log"
  fi

  {
    echo "label=$LABEL"
    echo "helper_git_head=${sha}"
    echo "binary_version=${version:-unknown: no spiced.version in $WORK}"
    echo "binary_allocator=${allocator:-unknown: no spiced.version in $WORK}"
    echo "http=$HTTP_ADDR"
    echo "seconds=$SECONDS_N"
    echo "samples=$samples"
    echo "plain_200=$plain_200"
    echo "plain_503=$plain_503"
    echo "plain_failed=$plain_failed"
    echo "allow_unhealthy_200=$allow_200"
    echo "allow_unhealthy_503=$allow_503"
    echo "allow_unhealthy_failed=$allow_failed"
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

# Stops one process launch started, from its pid file or, once that is gone, from its
# identity record, which names the same process (launch writes the pid file first).
# Returns 0 when its run files can go: it was stopped, had exited, or the pid names
# another process. Otherwise adds why to `left` (cmd_cleanup's) and returns 1.
stop_from_records() { # $1 = spiced or source, $2 = pid file, $3 = identity file, $4 = identity check, $5 = its log
  local what="$1" pf="$2" idf="$3" check="$4" log="$5" r pid="" rc=0
  for r in "$pf" "$idf"; do
    if [[ -L "$r" ]] || [[ -e "$r" && ! -f "$r" ]]; then
      left="${left:+$left; }$r is not a regular file, so cleanup does not read it (a FIFO would block it) and cannot tell whether the $what a launch started still runs. Such a $what holds $log open: find it with lsof $log, stop it, and remove $r"
      return 1
    fi
  done
  if [[ -f "$pf" ]]; then
    pid="$(cat "$pf")" || { left="${left:+$left; }cannot read $pf, so cleanup cannot tell which $what to stop"; return 1; }
    r="$pf"
    # Both records come from one launch, so they name one pid. When they do not, either
    # may name the launched process, so neither one's state can show that it exited.
    if [[ -f "$idf" ]]; then
      local id_pid
      id_pid="$(sed -n 's/^pid=//p' "$idf" | head -n 1)"
      if [[ "$id_pid" != "$pid" ]]; then
        left="${left:+$left; }$pf names pid ${pid} but $idf names ${id_pid:-no pid}, so cleanup cannot tell which process the launch started: check pid ${pid}${id_pid:+ and pid ${id_pid}} with ps -p, stop the $what launched there, and remove both files"
        return 1
      fi
    fi
  elif [[ -f "$idf" ]]; then
    pid="$(sed -n 's/^pid=//p' "$idf" | head -n 1)"
    r="$idf"
  else
    return 0
  fi
  if [[ ! "$pid" =~ ^[0-9]+$ ]]; then
    left="${left:+$left; }$r names no pid, so cleanup cannot tell whether the $what a launch started still runs. Such a $what holds $log open: find it with lsof $log, stop it, and remove $r"
    return 1
  fi
  if process_gone "$pid"; then
    echo "cleanup: $what pid $pid already exited"
    return 0
  fi
  stop_pid_if_ours "$pid" "$check" || rc=$?
  case "$rc" in
    0) return 0 ;;
    1) echo "cleanup: pid $pid is not the $what launched here (identity mismatch); not signalling it" >&2; return 0 ;;
    2) left="${left:+$left; }$what pid $pid still runs after TERM and KILL: check it with ps -p $pid" ;;
    4) left="${left:+$left; }$what pid $pid still runs 5 s after TERM, and its identity cannot be read now, so it was not sent KILL: check it with ps -p $pid" ;;
    *) left="${left:+$left; }the identity of $what pid $pid cannot be read, so it was not signalled: check it with ps -p $pid" ;;
  esac
  return 1
}
cmd_cleanup() {
  parse_args "$@"
  [[ -n "$WORK" ]] || die "cleanup needs --work"
  WORK="$(cd "$WORK" && pwd)"
  lock_work
  if [[ ! -f "$WORK/$WORK_MARK" ]]; then
    # The other helpers write run files with these names, so only a directory this helper
    # marked has its run files read and the processes they name signalled.
    [[ ! -e "$(pidfile)" && ! -e "$(source_pidfile)" ]] || \
      die "$WORK has spiced.pid or source.pid but no $WORK_MARK, so this helper did not launch what they name and neither reads nor signals it; run the cleanup of the helper that launched it. A directory an older version of this helper launched has no mark: add one with touch $WORK/$WORK_MARK, then run cleanup again"
    echo "cleanup: no run files; nothing to stop"
    unlock_work
    return 0
  fi
  # Each process is stopped from its own records, so one that cannot be used leaves the
  # other to stop. A process cleanup could not stop, or cannot tell from another, keeps its
  # run files, so cleanup can run again.
  local left="" spiced_stopped="" source_stopped=""
  if stop_from_records spiced "$(pidfile)" "$(identityfile)" identity_matches "$(logfile)"; then
    spiced_stopped=1
  fi
  if stop_from_records source "$(source_pidfile)" "$(source_identityfile)" source_identity_matches "$WORK/source.log"; then
    source_stopped=1
  fi
  # Records are removed only once both stops have been tried.
  if [[ -n "$spiced_stopped" ]]; then
    rm -f "$(pidfile)" "$(identityfile)" "$WORK/spiced.binary" "$WORK/spiced.version" "$WORK/http.addr" || \
      left="${left:+${left}; }spiced no longer runs, but its run files could not all be removed (rm names them above): remove them"
  fi
  if [[ -n "$source_stopped" ]]; then
    rm -f "$(source_pidfile)" "$(source_identityfile)" "$(source_portfile)" || \
      left="${left:+${left}; }the source no longer runs, but its run files could not all be removed (rm names them above): remove them"
  fi
  [[ -z "$left" ]] || \
    die "cleanup did not finish: ${left}. The run files it did not remove stay in $WORK; once each of these is resolved, run cleanup again"
  # Cayenne's files from this run, only in a directory seed made: elsewhere .spice may hold
  # state that is not this helper's.
  if [[ -f "$WORK/$WORK_MARK" ]]; then
    rm -rf "$WORK/.spice"
  fi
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
  work="$(mktemp -d "/tmp/spice-ready-allow-unhealthy-${label}-XXXXXX" 2>/dev/null)" || die "cannot create a work directory in /tmp for the ${label} side"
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
  # One subshell per side, in the background so a signal to compare's shell reaches it.
  # Its EXIT trap reads only SIDE_WORK, a variable of the subshell: on a set -e exit,
  # bash 5 runs the trap after leaving this function, when its locals are gone. The trap
  # keeps the side's exit status.
  (
    # This subshell runs no side of its own, and writes to its own files only.
    SIDE_STARTING=""
    ERR_FD=2
    SHELL_STDERR=""
    SIDE_WORK="$work"
    SIDE_DEST="$evidence/$label"
    side_done=0
    side_exit() {
      local status=$?
      if (( status == 0 )) && [[ "$side_done" != 1 ]]; then
        # A signal ends the side with status 0 in this trap on bash 3.2.
        echo "error: the side in $SIDE_WORK ended before it finished, so its evidence is incomplete" >&2
        status=1
      fi
      # A signal now must not end cleanup before it stops what the side launched. It is
      # ignored (''), not handled, so the commands cleanup runs ignore it too: a signal to
      # the whole process group (Ctrl-C, timeout) cannot kill one of them and end cleanup
      # through set -e.
      trap '' TERM INT
      rollback_launch
      unlock_work
      # The nested subshell does not inherit this trap, so it sets its own to release the
      # lock. A side whose processes cleanup could not stop fails.
      ( trap release_on_exit EXIT; trap '' TERM INT; cmd_cleanup --work "$SIDE_WORK" ) || { (( status != 0 )) || status=1; }
      # A process cleanup could not stop from the run files is stopped from this side's own
      # launch record.
      local stop_rc=0
      stop_own_children $LAUNCHED_PIDS || stop_rc=$?
      if (( stop_rc != 0 )); then
        echo "error: a process the side in $SIDE_WORK launched (pids $LAUNCHED_PIDS) still ran after cleanup, so the side stopped it from its own launch record$( (( stop_rc != 2 )) || echo ", but one still runs after TERM and KILL; check them with ps -p")" >&2
        (( status != 0 )) || status=1
      fi
      # A passing compare removes the work dir, so a side that passed keeps both logs in
      # its evidence, as they stand once their processes have exited. A failed side keeps
      # them in its work dir and writes nothing beside an earlier run's evidence.
      if (( status == 0 )) && [[ -d "$SIDE_DEST" ]]; then
        local f
        for f in spiced.log source.log; do
          [[ ! -f "$SIDE_WORK/$f" ]] || cp "$SIDE_WORK/$f" "$SIDE_DEST/$f" || { (( status != 0 )) || status=1; }
        done
      fi
      exit "$status"
    }
    trap side_exit EXIT
    # compare forwards a signal to the side as TERM (a background side ignores INT).
    # on_signal exits through the EXIT trap with its status, and first ignores any further
    # TERM, which could end that trap before it stops what the side launched.
    trap 'on_signal 143' TERM
    cmd_seed --work "$work"
    cmd_launch --spiced "$spiced" --work "$work" --http "$http" --flight "$flight" --metrics "$metrics"
    cmd_doctor --work "$work" --http "$http" --spiced "$spiced"
    cmd_poll --work "$work" --http "$http" --evidence "$evidence" --label "$label" --seconds "$seconds"
    side_done=1
  ) 2>/dev/null >"${SIDE_OUTPUT}/stdout" 2>"${SIDE_OUTPUT}/stderr" 4>&- &
  SIDE_PID=$!
  wait_side
}

# COUNT distinct free TCP ports on 127.0.0.1, one per line: the OS assigns each to a socket
# bound to port 0, and all stay bound until every one is chosen, so none repeats.
free_ports() {
  python3 - "$1" 2>/dev/null <<'PY'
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

# Runs one compare side (SPICED LABEL EVIDENCE SECONDS) on three free ports for HTTP, Flight
# and metrics, picked just before it starts, so a launch holding the defaults cannot fail it.
run_side_on_free_ports() {
  local out
  local -a p
  out="$(free_ports 3)" || die "cannot pick free ports on 127.0.0.1 for the $2 side"
  p=($out)
  (( ${#p[@]} == 3 )) || die "cannot pick free ports on 127.0.0.1 for the $2 side"
  run_one_side "$1" "$2" "$3" "$4" "127.0.0.1:${p[0]}" "127.0.0.1:${p[1]}" "127.0.0.1:${p[2]}"
}

cmd_compare() {
  divert_shell_stderr
  parse_args "$@"
  [[ -n "$BASELINE_SPICED" && -n "$CANDIDATE_SPICED" && -n "$EVIDENCE" ]] || \
    die "compare needs --baseline-spiced --candidate-spiced --evidence"
  # Each binary is resolved as the kernel resolves it (a `..` after a symlinked directory
  # goes to the target's parent), and must be an executable file.
  local b c
  b="$(real_path "$BASELINE_SPICED")" && [[ -f "$b" && -x "$b" ]] || die "--baseline-spiced '$BASELINE_SPICED' is not an executable file"
  c="$(real_path "$CANDIDATE_SPICED")" && [[ -f "$c" && -x "$c" ]] || die "--candidate-spiced '$CANDIDATE_SPICED' is not an executable file"
  BASELINE_SPICED="$b"
  CANDIDATE_SPICED="$c"
  # EVIDENCE keeps the path given until its new directory exists, so an error names it.
  local ev_dir
  mkdir -p "$EVIDENCE" 2>/dev/null || die "cannot create --evidence $EVIDENCE"
  ev_dir="$(cd "$EVIDENCE" 2>/dev/null && pwd -P)" || die "cannot enter --evidence $EVIDENCE"
  # Each compare writes into a new directory, so its sides never sit beside another run's.
  ev_dir="$(mktemp -d "${ev_dir}/compare.XXXXXX" 2>/dev/null)" || die "cannot create a directory in --evidence $EVIDENCE"
  EVIDENCE="$ev_dir"
  NOTES_FILE="$EVIDENCE/notes.txt"
  write_out printf '%s\n' "compare baseline=${BASELINE_SPICED} candidate=${CANDIDATE_SPICED} evidence=${EVIDENCE}"
  require_cmd python3
  run_side_on_free_ports "$BASELINE_SPICED" baseline "$EVIDENCE" "$SECONDS_N"
  run_side_on_free_ports "$CANDIDATE_SPICED" candidate "$EVIDENCE" "$SECONDS_N"
  RUN_PASSED=1
  write_out printf '%s\n' "wrote $EVIDENCE/baseline/summary.txt and $EVIDENCE/candidate/summary.txt"
}

main() {
  local cmd="${1:-}"
  shift || true
  trap on_exit EXIT
  # A signal exits through the EXIT trap with its own status, once a running compare side
  # has stopped (see on_signal).
  trap 'on_signal 143' TERM; trap 'on_signal 130' INT
  COMMAND_STATE=running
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
  COMMAND_STATE=done
}

main "$@"
