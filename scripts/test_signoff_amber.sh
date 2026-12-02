#!/usr/bin/env bash
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Tests for scripts/signoff-amber without an Amber service or GitHub: a stub
# `amber-cli` runs each "box" command locally under a fake box home, a stub `gh`
# records status posts, and Git URL rewriting points the "GitHub" remote at a
# local bare repository. Nothing leaves the temp directory.
#
#   driver  what the Mac side posts or withholds, which run it acts on, and that
#           it never creates a box or leaves a stream client behind
#   runner  the script the box runs: fallback verdicts for an older
#           scripts/signoff, the lease, and exclusive run directories. Needs
#           Linux (flock, getent); skipped elsewhere
#
# Usage: scripts/test_signoff_amber.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
subject="$script_dir/signoff-amber"
signoff="$script_dir/signoff"
tests_run=0 failures=0
fail_test() { failures=$((failures + 1)); echo "  FAIL: $1"; }
pass_test() { echo "  ok: $1"; }
holds() { if "$@"; then echo 0; else echo 1; fi; }
holds_not() { if "$@"; then echo 1; else echo 0; fi; }
check() { # check NAME CONDITION-RESULT(0/1) DETAIL
  tests_run=$((tests_run + 1))
  if [[ "$2" -eq 0 ]]; then pass_test "$1"; else fail_test "$1 — $3"; fi
}

W="$(mktemp -d)"
# Children started in the background (fake detached runs) are ended with the suite.
trap 'pkill -f "$W" 2>/dev/null; rm -rf "$W"' EXIT
mkdir -p "$W/bin" "$W/box" "$W/home" "$W/runs"

# --- stubs -----------------------------------------------------------------------

cat >"$W/bin/amber-cli" <<'STUB'
#!/usr/bin/env bash
# A stub of the Amber CLI: one "box" whose commands run on this machine with
# HOME set to the fake box home. Every call is logged.
set -uo pipefail
W="${STUB_W:?}"
echo "$*" >>"$W/amber.log"
mode=json
case "${1:-}" in --json) shift ;; --human) mode=human; shift ;; esac
json() { jq -cn "$@"; }
case "$1 ${2:-}" in
  "template ls") json '{ok:true,data:{templates:[{name:"claude-code"},{name:"claude-code-build-128"}]}}' ;;
  "box ls")
    if [[ -e "$W/box.exists" ]]; then json '{ok:true,data:{boxes:[{id:"box_test"}]}}'
    else json '{ok:true,data:{boxes:[]}}'; fi ;;
  "box get") json '{ok:true,data:{id:"box_test",state:"running",template:"t",vcpus:4,memory_mib:16384}}' ;;
  "box create") touch "$W/box.exists"; json '{ok:true,data:{id:"box_test"}}' ;;
  "box cp-in")
    cp "$4" "$5"; [[ "${6:-}" != --mode ]] || chmod "$7" "$5"; json '{ok:true}' ;;
  "box cp-out")
    if cp "$4" "$5" 2>/dev/null; then json '{ok:true}'; else json '{ok:false,error:{message:"no such file"}}'; exit 1; fi ;;
  "box stop")
    pid=$(cat "$W/runs/$4.pid" 2>/dev/null) && kill -- "-$pid" 2>/dev/null
    echo "✓ $4 stopped" ;;
  "box exec")
    shift 3
    detach=0; envs=()
    while [[ $# -gt 0 && "$1" != -- ]]; do
      case "$1" in
        --detach) detach=1; shift ;;
        --env) envs+=("$2"); shift 2 ;;
        --timeout|--cwd|--user) shift 2 ;;
        *) shift ;;
      esac
    done
    shift
    run=(env "HOME=$W/box" "${envs[@]}" "$@")
    if (( detach )); then
      id="run_$RANDOM$RANDOM"
      # Its own process group, so `box stop` ends it and everything it started.
      set -m; "${run[@]}" >/dev/null 2>&1 & echo $! >"$W/runs/$id.pid"; set +m
      json --arg r "$id" '{ok:true,data:{run:$r}}'
    elif [[ "$mode" == human ]]; then
      # Like the service: when this client goes, so does what it streamed.
      set -m; "${run[@]}" & c=$!; set +m
      trap 'kill -- "-$c" 2>/dev/null; exit 143' TERM INT HUP
      wait "$c"; exit $?
    else
      out=$("${run[@]}" 2>"$W/stderr.$$"); code=$?
      json --arg o "$out" --arg e "$(cat "$W/stderr.$$")" --argjson c "$code" \
        '{ok:true,data:{exit_code:$c,stdout:$o,stderr:$e}}'
      rm -f "$W/stderr.$$"
    fi ;;
  *) echo "stub amber-cli: unexpected: $*" >&2; exit 64 ;;
esac
STUB

cat >"$W/bin/gh" <<'STUB'
#!/usr/bin/env bash
# A stub of gh: answers what attest asks, and records every status post.
echo "$*" >>"${STUB_W:?}/gh.log"
case "$1 ${2:-}" in
  "auth status") exit 0 ;;
  "repo view") echo test/repo; exit 0 ;;
  "api user") echo tester; exit 0 ;;
  "run list") exit 0 ;;
esac
[[ "$*" == *"--method POST"* ]] && echo "POSTED $*" >>"${STUB_W}/gh.log"
exit 0
STUB
chmod +x "$W/bin/amber-cli" "$W/bin/gh"
: >"$W/key"

export STUB_W="$W" PATH="$W/bin:$PATH" HOME="$W/home"
export AMBER_URL="https://amber.invalid" AMBER_KEY_FILE="$W/key" AMBER_CLI="$W/bin/amber-cli"
export XDG_STATE_HOME="$W/state" GIT_CONFIG_NOSYSTEM=1
posts() { grep -c '^POSTED' "$W/gh.log" 2>/dev/null || true; }
reset_logs() { : >"$W/gh.log"; : >"$W/amber.log"; }

# A "GitHub" repository: a local bare repo that both the Mac side and the box
# reach through URL rewriting.
url="https://github.com/test/repo"
git init -q --bare "$W/origin.git"
for home in "$W/home" "$W/box"; do
  HOME="$home" git config --global url."file://$W/origin.git".insteadOf "$url"
  HOME="$home" git config --global user.name tester
  HOME="$home" git config --global user.email tester@example.invalid
done
git clone -q "$url" "$W/repo" 2>/dev/null
mkdir -p "$W/repo/scripts" "$W/repo/.github/actions/setup-nextest"
cp "$subject" "$signoff" "$W/repo/scripts/"
echo 'curl -LsSf https://get.nexte.st/0.9.89/linux | tar zxf -' >"$W/repo/.github/actions/setup-nextest/action.yml"
(cd "$W/repo" && git checkout -q -b trunk && git add -A && git commit -q -m base \
  && git push -q origin trunk && git checkout -q -b feature && git push -q origin feature)
sha=$(git -C "$W/repo" rev-parse HEAD)
# As git reports it: on macOS /var is a link to /private/var, and the driver
# records git's own spelling of the path.
repo_root=$(git -C "$W/repo" rev-parse --show-toplevel)
# A second worktree with no runs of its own.
git -C "$W/repo" worktree add -q "$W/other" trunk 2>/dev/null

# fake_run ID [verdict-sha] [verdict] [finished]: a run directory in the box and
# its local record, without running anything.
fake_run() {
  local id="$1" vsha="${2:-$sha}" verdict="${3:-success}" finished="${4:-yes}"
  local rd="$W/box/.spiceai-signoff/runs/$id"
  mkdir -p "$rd" "$XDG_STATE_HOME/spiceai-signoff-amber/runs/$id"
  echo 999999 >"$rd/pid"
  echo "fake log" >"$rd/log"
  printf 'sha=%s\nverdict=%s\nelapsed=7\ndescription=fake %s\nmessage=\n' "$vsha" "$verdict" "$verdict" >"$rd/verdict"
  [[ "$finished" != yes ]] || echo 0 >"$rd/exit"
  printf 'box=box_test\namber_run=run_x\nbox_run_dir=%s\nbranch=feature\nsha=%s\nactor=tester\nrepo_root=%s\nstarted=now\n' \
    "$rd" "$sha" "$repo_root" >"$XDG_STATE_HOME/spiceai-signoff-amber/runs/$id/meta"
  cp "$signoff" "$XDG_STATE_HOME/spiceai-signoff-amber/runs/$id/signoff"
  echo "$id" >"$XDG_STATE_HOME/spiceai-signoff-amber/last"
}
driver() { (cd "${DIR:-$W/repo}" && bash "$subject" "$@") >"$W/out" 2>&1; }

echo "driver:"

reset_logs
DIR="$W/repo" driver status; rc=$?
check "status on an account with no box creates none" \
  "$(( rc != 0 || $(grep -c 'box create' "$W/amber.log") != 0 ))" "rc=$rc $(cat "$W/out")"
check "…and says there is none yet" "$(holds grep -q "none yet" "$W/out")" "$(cat "$W/out")"
touch "$W/box.exists"

reset_logs; fake_run 20260101T000000Z-aaaaaaaaaaaa-000001
DIR="$W/repo" driver attach 20260101T000000Z-aaaaaaaaaaaa-000001
check "a finished run's success is posted" "$(( $(posts) != 1 ))" "$(cat "$W/out")"
check "…as success" "$(holds grep -q 'state=success' "$W/gh.log")" "$(cat "$W/gh.log")"

reset_logs; fake_run 20260101T000001Z-aaaaaaaaaaaa-000002 "$sha" failure
DIR="$W/repo" driver attach 20260101T000001Z-aaaaaaaaaaaa-000002
check "a finished run's failure is posted as failure" "$(holds grep -q 'state=failure' "$W/gh.log")" "$(cat "$W/out")"

reset_logs; fake_run 20260101T000002Z-aaaaaaaaaaaa-000003 1111111111111111111111111111111111111111
DIR="$W/repo" driver attach 20260101T000002Z-aaaaaaaaaaaa-000003; rc=$?
check "a verdict naming another commit is refused, nothing posted" "$(( rc == 0 || $(posts) != 0 ))" "$(cat "$W/out")"

reset_logs; fake_run 20260101T000003Z-aaaaaaaaaaaa-000004 "$sha" failure no
DIR="$W/repo" driver attach 20260101T000003Z-aaaaaaaaaaaa-000004; rc=$?
check "a run that did not finish posts nothing" "$(( rc == 0 || $(posts) != 0 ))" "$(cat "$W/out")"

reset_logs
DIR="$W/other" driver stop; rc=$?
check "stop with no id, from a worktree with no runs, stops nothing" \
  "$(( rc == 0 || $(grep -c 'box stop' "$W/amber.log") != 0 ))" "$(cat "$W/out")"
check "…and names the run it would have stopped" "$(holds grep -q "pass its id" "$W/out")" "$(cat "$W/out")"
DIR="$W/other" driver attach; rc=$?
check "attach with no id, from a worktree with no runs, posts nothing" "$(( rc == 0 || $(posts) != 0 ))" "$(cat "$W/out")"
DIR="$W/other" driver status; rc=$?
check "status there labels the machine's run as such" "$(holds grep -q "Last run from this machine" "$W/out")" "$(cat "$W/out")"
DIR="$W/repo" driver status
check "status in the run's worktree labels it as this worktree's" "$(holds grep -q "Last run from this worktree" "$W/out")" "$(cat "$W/out")"

# Two launches of the same commit in the same second: separate records.
reset_logs
(cd "$W/repo" && bash "$subject" --detach >"$W/l1" 2>&1 & cd "$W/repo" && bash "$subject" --detach >"$W/l2" 2>&1 & wait)
id1=$(sed -n 's/^✓ Started sign-off run \([^ ]*\).*/\1/p' "$W/l1"); id2=$(sed -n 's/^✓ Started sign-off run \([^ ]*\).*/\1/p' "$W/l2")
check "two launches of one commit get separate run ids" "$(( ${#id1} == 0 || ${#id2} == 0 ))" "$(cat "$W/l1" "$W/l2")"
check "…that differ (${id1##*-} vs ${id2##*-})" "$(holds [ "$id1" != "$id2" ])" "$id1 / $id2"
pkill -f "$W/box" 2>/dev/null; sleep 1

echo "runner:"
if ! command -v flock >/dev/null || ! command -v getent >/dev/null; then
  echo "  skipped: needs Linux (flock, getent)"
else
  # Stubs for what the runner provisions, so it touches no network.
  printf '#!/bin/sh\n[ "$1 $2" = "nextest --version" ] && { echo "cargo-nextest 0.9.89"; exit 0; }\nexit 0\n' >"$W/bin/cargo"
  printf '#!/bin/sh\necho "	libodbc.so (libc6,x86-64) => /usr/lib/libodbc.so"\n' >"$W/bin/ldconfig"
  printf '#!/bin/sh\nexit 0\n' >"$W/bin/getent"
  chmod +x "$W/bin/cargo" "$W/bin/ldconfig" "$W/bin/getent"
  export SIGNOFF_AMBER_MIN_DISK_GIB=0

  # The follow uses GNU tail (--pid), as in the box.
  # Stopping the follow (Ctrl-C, a closed terminal, a kill) must not leave its
  # stream client behind.
  rd="$W/box/.spiceai-signoff/runs/20260101T000004Z-aaaaaaaaaaaa-000005"
  fake_run 20260101T000004Z-aaaaaaaaaaaa-000005 "$sha" success no
  ( exec -a "$W/fake-runner" bash -c 'sleep 600' ) & runner=$!
  echo "$runner" >"$rd/pid"
  (cd "$W/repo" && exec bash "$subject" attach 20260101T000004Z-aaaaaaaaaaaa-000005 >"$W/out" 2>&1) & follower=$!
  for _ in $(seq 1 50); do pgrep -f "tail -c .*$rd/log" >/dev/null && break; sleep 0.2; done
  # TERM, not INT: this suite may itself run in the background, where SIGINT is
  # ignored from the start. The driver handles INT, TERM and HUP the same way.
  # The driver runs its handler once the step it is in returns (at most one
  # 10 s watchdog sleep); Ctrl-C at a terminal reaches the whole group at once.
  kill -TERM "$follower"; wait "$follower" 2>/dev/null
  for _ in $(seq 1 30); do pgrep -f "tail -c .*$rd/log" >/dev/null || break; sleep 0.5; done
  check "stopping the follow leaves no stream client behind" "$(holds_not pgrep -f "tail -c .*$rd/log")" "$(pgrep -fl "$rd/log")"
  check "…and says the run continues" "$(holds grep -q "The run continues" "$W/out")" "$(cat "$W/out")"
  kill "$runner" 2>/dev/null


  bash -c "source '$subject'; runner_script" >"$W/runner.sh"

  # commit_signoff BODY: a scripts/signoff stub on the feature branch.
  commit_signoff() {
    printf '#!/usr/bin/env bash\n%s\n' "$1" >"$W/repo/scripts/signoff"
    (cd "$W/repo" && git add -A && git commit -q -m stub && git push -q origin feature)
    git -C "$W/repo" rev-parse HEAD
  }
  runner() { # runner ID SHA -> runs the box's script for that commit
    env HOME="$W/box" bash "$W/runner.sh" "$1" "$url" feature "$2" skip >/dev/null 2>&1
  }
  verdict_of() { sed -n "s/^$2=//p" "$W/box/.spiceai-signoff/runs/$1/verdict"; }

  # An older scripts/signoff, without --verdict-file: the runner decides.
  s=$(commit_signoff 'echo "✓ Verified $(git rev-parse HEAD | cut -c1-12) — no Rust changes (lint/test skipped) in 3s (no status posted)"')
  runner R1 "$s"
  check "fallback: a pass takes its summary from the script's own line" \
    "$(holds [ "$(verdict_of R1 verdict)/$(verdict_of R1 description)" = "success/no Rust changes (lint/test skipped)" ])" "$(cat "$W/box/.spiceai-signoff/runs/R1/verdict" 2>&1)"

  s=$(commit_signoff 'exit 0'); runner R2 "$s"
  check "fallback: a pass with no verdict line attests nothing" "$(holds [ "$(verdict_of R2 verdict)" = incomplete ])" "$(cat "$W/box/.spiceai-signoff/runs/R2/verdict" 2>&1)"
  s=$(commit_signoff 'exit 143'); runner R3 "$s"
  check "fallback: a signal attests nothing" "$(holds [ "$(verdict_of R3 verdict)" = incomplete ])" "$(cat "$W/box/.spiceai-signoff/runs/R3/verdict" 2>&1)"
  s=$(commit_signoff 'exit 1'); runner R4 "$s"
  check "fallback: anything else is a failure" "$(holds [ "$(verdict_of R4 verdict)" = failure ])" "$(cat "$W/box/.spiceai-signoff/runs/R4/verdict" 2>&1)"

  SIGNOFF_AMBER_MIN_DISK_GIB=999999 runner R8 "$s"; rc=$?
  if [ "$rc" -ne 0 ] && [ ! -e "$W/box/.spiceai-signoff/runs/R8/verdict" ]; then ok=0; else ok=1; fi
  check "a box with too small a disk is refused before the checks, with no verdict" "$ok" \
    "rc=$rc; $(tail -1 "$W/box/.spiceai-signoff/runs/R8/log" 2>&1)"
  check "…saying what it needs" "$(holds grep -q "a full sign-off needs 999999 GiB" "$W/box/.spiceai-signoff/runs/R8/log")" \
    "$(cat "$W/box/.spiceai-signoff/runs/R8/log" 2>&1)"

  mkdir -p "$W/box/.spiceai-signoff/runs/R5"; runner R5 "$s"; rc=$?
  check "an existing run directory is refused" "$(( rc == 0 ))" "rc=$rc"

  # The lease outlives a runner that dies while its checks still run.
  s=$(commit_signoff "touch '$W/checks-started'; sleep 30")
  rm -f "$W/checks-started"
  env HOME="$W/box" bash "$W/runner.sh" R6 "$url" feature "$s" skip >/dev/null 2>&1 & a=$!
  for _ in $(seq 1 100); do [[ -e "$W/checks-started" ]] && break; sleep 0.2; done
  kill -9 "$a"; wait "$a" 2>/dev/null
  env HOME="$W/box" SIGNOFF_AMBER_NO_WAIT=1 bash "$W/runner.sh" R7 "$url" feature "$s" skip >/dev/null 2>&1; rc=$?
  check "a runner killed mid-check still holds the lease (the next run is refused)" "$(( rc != 75 ))" \
    "rc=$rc; $(tail -2 "$W/box/.spiceai-signoff/runs/R7/log" 2>&1)"
  pkill -f "sleep 30" 2>/dev/null
fi

echo
if (( failures > 0 )); then echo "${failures} of ${tests_run} tests failed"; exit 1; fi
echo "all ${tests_run} tests passed"
