#!/usr/bin/env bash
#
# Unit tests for the sign-off runner guards in `scripts/signoff`: the preflight
# that refuses to start a run the work volume cannot hold, and the failure
# classification that tells "the runner broke" apart from "the branch is broken".
# Both exist because a run the runner broke otherwise reports as a code failure —
# the suite passes, then the linker dies with errno=28 on a crate the branch never
# touched, or sccache loses its storage and nothing compiles at all — so getting
# the distinction wrong in either direction is the bug. No network and no
# credentials: a stub `df` on PATH reports whatever free space a case needs, and a
# stub `make` prints whatever a case needs the watcher to read.
#
# `failure_kind` names five further causes with the same consequence — a run that
# was signalled and so judged nothing at all, a step budget that expired without
# the runner ever signalling the script, a branch whose Makefile has no rule
# for a target the gate invokes, so nothing was compiled, a test binary the
# runner's loader will not execute, so nothing was run, and a linker that died of
# a signal, so nothing was built — so their cases live here too, alongside
# `describe_check_failure`, which turns any of them into what the run publishes. The make-target preflight is here for the same reason
# the disk one is: it decides whether a run gets to start, and getting it wrong
# either way is the bug.
#
# Usage: scripts/test_signoff_disk_guard.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
subject="$script_dir/signoff"

tests_run=0
failures=0
skipped=0

fail_test() {
  failures=$((failures + 1))
  echo "  FAIL: $1"
}

stub_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir"' EXIT

# A `df` reporting STUB_FREE_KB 1K-blocks available, in the POSIX `-P` layout
# the subject parses. STUB_DF_RC makes it fail outright, and STUB_DF_GARBAGE
# makes it print something unparseable — both are "unknown free space", which
# must never read as "full".
cat >"$stub_dir/df" <<'STUB'
#!/usr/bin/env bash
set -uo pipefail
[[ "${STUB_DF_RC:-0}" == "0" ]] || exit "${STUB_DF_RC}"
if [[ -n "${STUB_DF_GARBAGE:-}" ]]; then
  echo "df: something went sideways"
  exit 0
fi
echo "Filesystem 1024-blocks      Used Available Capacity Mounted on"
echo "/dev/disk3s5   1000000000 500000000 ${STUB_FREE_KB:-0}       50% /"
STUB
chmod +x "$stub_dir/df"

gib_to_kb() { echo $(( $1 * 1048576 )); }

# Runs one function from the subject in a fresh bash with the stub `df` first on
# PATH. Sourcing calls the single function under test without running the checks
# a real `signoff` invocation would. Echoes "<rc>|<output>".
call_subject() {
  local snippet="$1"
  shift
  local output rc
  # `env` rather than a bare assignment prefix: these come from "$@", and words
  # that only look like assignments after expansion are read as the command.
  output="$(env "PATH=$stub_dir:$PATH" "$@" \
    bash -c 'source "$1"; shift; '"$snippet" _ "$subject" 2>&1)"
  rc=$?
  printf '%s|%s' "$rc" "$output"
}

assert_free_disk_gib() {
  local name="$1" want_rc="$2" want_out="$3"
  shift 3
  tests_run=$((tests_run + 1))

  local result rc output
  result="$(call_subject 'free_disk_gib' "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: ${output})"
    return
  fi
  if [[ "$want_rc" -eq 0 && "$output" != "$want_out" ]]; then
    fail_test "$name: expected '${want_out}' GiB, got '${output}'"
    return
  fi
  echo "  ok: $name"
}

# $2 is the exit status preflight_disk should return: 0 to proceed, 70 to stop.
assert_preflight() {
  local name="$1" want_rc="$2" want_output="${3:-}"
  shift 3
  tests_run=$((tests_run + 1))

  local summary="$stub_dir/summary"
  : >"$summary"

  local result rc output
  result="$(call_subject 'preflight_disk' GITHUB_STEP_SUMMARY="$summary" "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: ${output})"
    return
  fi
  if [[ -n "$want_output" ]]; then
    # The step summary is where a remote run explains itself; the terminal is
    # where a local run does. Accept the phrase in either.
    if [[ "$output" != *"$want_output"* ]] && ! grep -qF "$want_output" "$summary"; then
      fail_test "$name: expected '${want_output}' in the output or step summary, got '${output}' / '$(cat "$summary")'"
      return
    fi
  fi
  echo "  ok: $name"
}

# Drives failure_kind with the exit status and the elapsed seconds the run would
# report; the budget reading is the one classification that depends on the
# clock rather than on a status or a recorded flag.
assert_failure_kind_at() {
  local name="$1" check_status="$2" elapsed="$3" want="$4"
  shift 4
  tests_run=$((tests_run + 1))

  local result rc output
  result="$(call_subject "failure_kind ${check_status} ${elapsed}" "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne 0 ]]; then
    fail_test "$name: expected exit 0, got ${rc} (output: ${output})"
    return
  fi
  if [[ "$output" != "$want" ]]; then
    fail_test "$name: expected kind '${want}', got '${output}'"
    return
  fi
  echo "  ok: $name"
}

assert_failure_kind() {
  local name="$1" check_status="$2" want="$3"
  shift 3
  # No elapsed: the snippet is then `failure_kind <status>`, the call every
  # reading but the clock is classified from.
  assert_failure_kind_at "$name" "$check_status" "" "$want" "$@"
}

echo "free_disk_gib"
assert_free_disk_gib "reports whole GiB available" 0 "40" \
  STUB_FREE_KB="$(gib_to_kb 40)"
assert_free_disk_gib "truncates a partial GiB rather than rounding up" 0 "1" \
  STUB_FREE_KB=2000000
assert_free_disk_gib "reports a full volume as zero" 0 "0" \
  STUB_FREE_KB=0
assert_free_disk_gib "signals unknown when df fails" 1 "" \
  STUB_DF_RC=1
assert_free_disk_gib "signals unknown when df output does not parse" 1 "" \
  STUB_DF_GARBAGE=1

echo "preflight_disk"
assert_preflight "proceeds when the volume has room" 0 "" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 60)"
assert_preflight "stops a remote run below the floor" 70 "not evaluated" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 3)"
assert_preflight "calls a remote stop an infrastructure failure, not a code one" 70 "infrastructure failure" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 3)"
# A developer's own disk is theirs to manage: warn, never block.
assert_preflight "only warns locally below the floor" 0 "warning" \
  STUB_FREE_KB="$(gib_to_kb 3)"
assert_preflight "honors a raised SIGNOFF_MIN_FREE_GIB" 70 "not evaluated" \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_MIN_FREE_GIB=100 STUB_FREE_KB="$(gib_to_kb 60)"
assert_preflight "honors a lowered SIGNOFF_MIN_FREE_GIB" 0 "" \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_MIN_FREE_GIB=1 STUB_FREE_KB="$(gib_to_kb 3)"
assert_preflight "falls back to the default floor on a non-integer override" 70 "not evaluated" \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_MIN_FREE_GIB=lots STUB_FREE_KB="$(gib_to_kb 3)"
# Unknown free space must never block a run: a runner whose df we cannot read
# is not a runner we know to be full.
assert_preflight "proceeds when free space is unknown" 0 "" \
  SIGNOFF_REMOTE_RUN=1 STUB_DF_RC=1

echo "make_target_exists + preflight_make_targets"
# These cases run the *real* `make` against a real Makefile: the question is
# what GNU make itself answers for a target it cannot resolve, so stubbing make
# would only test the stub. That also means they must not put $stub_dir first on
# PATH — assert_recorder below leaves a fake `make` there.
fixture_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir" "$fixture_dir"' EXIT

# A Makefile defining exactly the named targets, each a no-op. From the probe's
# point of view this is what a branch based before a target was added looks
# like: every other target resolves, that one does not.
write_makefile() {
  local dir="$1"
  shift
  : >"$dir/Makefile"
  local target
  for target in "$@"; do
    printf '.PHONY: %s\n%s:\n\t@true\n\n' "$target" "$target" >>"$dir/Makefile"
  done
}

# Runs one function from the subject with DIR as the working directory, so the
# probe reads DIR's Makefile. Echoes "<rc>|<output>" like call_subject.
call_subject_in() {
  local dir="$1" snippet="$2"
  shift 2
  local output rc
  output="$(cd "$dir" && env "$@" \
    bash -c 'source "$1"; shift; '"$snippet" _ "$subject" 2>&1)"
  rc=$?
  printf '%s|%s' "$rc" "$output"
}

assert_target_exists() {
  local name="$1" dir="$2" target="$3" want_rc="$4"
  shift 4
  tests_run=$((tests_run + 1))

  local result rc output
  result="$(call_subject_in "$dir" "make_target_exists ${target}" "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: ${output})"
    return
  fi
  echo "  ok: $name"
}

# $4 is the exit status preflight_make_targets should return: 0 to proceed
# (including when some targets are skipped), 71 to stop because none remain.
assert_preflight_targets() {
  local name="$1" dir="$2" want_rc="$3" want_output="${4:-}"
  shift 4
  tests_run=$((tests_run + 1))

  local summary="$fixture_dir/summary"
  : >"$summary"

  local result rc output
  result="$(call_subject_in "$dir" 'preflight_make_targets' \
    GITHUB_STEP_SUMMARY="$summary" "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: ${output})"
    return
  fi
  if [[ -n "$want_output" ]]; then
    if [[ "$output" != *"$want_output"* ]] && ! grep -qF "$want_output" "$summary"; then
      fail_test "$name: expected '${want_output}' in the output or step summary, got '${output}' / '$(cat "$summary")'"
      return
    fi
  fi
  echo "  ok: $name"
}

complete_dir="$fixture_dir/complete"
mkdir -p "$complete_dir"
write_makefile "$complete_dir" lint-rust nextest-packages nextest verify-cli

# The #12813 branch exactly: everything the gate needs except the target added
# to trunk in f7c9485b1.
predates_dir="$fixture_dir/predates-verify-cli"
mkdir -p "$predates_dir"
write_makefile "$predates_dir" lint-rust nextest-packages nextest

assert_target_exists "resolves a target the Makefile defines" "$complete_dir" verify-cli 0
assert_target_exists "reports a target the Makefile does not define" "$predates_dir" verify-cli 1

# A missing prerequisite reports the same "No rule to make target" phrase. The
# target itself exists, so the run must proceed and let the step report it in
# its own words — not be relabelled as a branch that predates the gate.
prereq_dir="$fixture_dir/missing-prereq"
mkdir -p "$prereq_dir"
printf '.PHONY: verify-cli\nverify-cli: some-absent-file\n\t@true\n' >"$prereq_dir/Makefile"
assert_target_exists "a missing prerequisite is not a missing target" "$prereq_dir" verify-cli 0

# No Makefile at all reports the same "No rule to make target" phrase, and that
# is the honest answer: the gate cannot run a single target in such a checkout.
empty_dir="$fixture_dir/no-makefile"
mkdir -p "$empty_dir"
assert_target_exists "reports a missing target when there is no Makefile at all" "$empty_dir" verify-cli 1

# A make that fails for its *own* reasons is a different matter: that reading is
# not one to refuse a branch on, and the step that hits it reports it in its own
# words. An unparseable Makefile says "missing separator", never "No rule".
broken_dir="$fixture_dir/broken-makefile"
mkdir -p "$broken_dir"
printf 'this is not a makefile\n' >"$broken_dir/Makefile"
assert_target_exists "treats a Makefile make cannot parse as target present" "$broken_dir" verify-cli 0

# ...as is a runner with no make at all, which says "command not found". A PATH
# holding bash and nothing else: emptying it outright would take `bash` with it
# and test nothing.
no_make_path="$fixture_dir/path-without-make"
mkdir -p "$no_make_path"
ln -sf "$(command -v bash)" "$no_make_path/bash"
assert_target_exists "treats a runner with no make as target present" \
  "$complete_dir" verify-cli 0 PATH="$no_make_path"

assert_preflight_targets "proceeds when every target resolves" "$complete_dir" 0 ""
assert_preflight_targets "skips a target the Makefile does not define" "$predates_dir" 0 "verify-cli"
assert_preflight_targets "says the missing target is skipped" "$predates_dir" 0 "Skipping make target 'verify-cli'"
assert_preflight_targets "names the branch in the skip" "$predates_dir" 0 "on branch"
assert_preflight_targets "says remaining gate targets still run" "$predates_dir" 0 "Remaining gate targets still run"
# A skip is never silent, locally or remotely.
assert_preflight_targets "announces a skip on a local run as well as a remote one" "$predates_dir" 0 "no rule for"
assert_preflight_targets "annotates a remote skip for the run page" "$predates_dir" 0 \
  "::warning title=Sign-off skipped a missing Makefile target::Skipping make target 'verify-cli'" SIGNOFF_REMOTE_RUN=1
# Reporting only the first would hide the rest of the skip list.
several_dir="$fixture_dir/predates-several"
mkdir -p "$several_dir"
write_makefile "$several_dir" lint-rust
assert_preflight_targets "lists every missing target, not just the first" "$several_dir" 0 \
  "Skipping make target 'nextest'"
assert_preflight_targets "also names verify-cli when several targets are missing" "$several_dir" 0 \
  "verify-cli"
assert_preflight_targets "also names nextest-packages when several targets are missing" "$several_dir" 0 \
  "nextest-packages"

# A Makefile that defines none of the gate targets cannot evaluate the branch.
none_dir="$fixture_dir/no-gate-targets"
mkdir -p "$none_dir"
write_makefile "$none_dir" unrelated-target
assert_preflight_targets "stops a branch whose Makefile defines none of the gate targets" \
  "$none_dir" 71 "verify-cli"
# nextest-packages is a fail-fast precheck, not the gate. A Makefile that
# defines only that target must not attest success after skipping every
# unconditional gate target.
packages_only_dir="$fixture_dir/nextest-packages-only"
mkdir -p "$packages_only_dir"
write_makefile "$packages_only_dir" nextest-packages
assert_preflight_targets "stops when only nextest-packages remains" \
  "$packages_only_dir" 71 "lint-rust"
assert_preflight_targets "says a branch with no gate targets was not evaluated" \
  "$none_dir" 71 "not evaluated"
assert_preflight_targets "annotates a remote stop when no gate target remains" \
  "$none_dir" 71 "::error title=Sign-off cannot run on this branch::" SIGNOFF_REMOTE_RUN=1

# Named branch in the skip: a fixture that is a git checkout on `release-fixture`.
named_dir="$fixture_dir/named-branch"
mkdir -p "$named_dir"
write_makefile "$named_dir" lint-rust nextest-packages nextest
git -C "$named_dir" init -q -b release-fixture
git -C "$named_dir" config user.email signoff@example.invalid
git -C "$named_dir" config user.name signoff-test
git -C "$named_dir" config commit.gpgsign false
git -C "$named_dir" add Makefile
git -C "$named_dir" -c core.hooksPath=/dev/null commit -q -m fixture
assert_preflight_targets "names the checked-out branch in the skip" "$named_dir" 0 \
  "on branch 'release-fixture'"
# The job summary is a separate channel from the log; a skip that named the
# branch only in the log would still leave the summary silent about which tree
# lacked the target.
tests_run=$((tests_run + 1))
named_summary="$fixture_dir/named-summary"
: >"$named_summary"
named_result="$(call_subject_in "$named_dir" 'preflight_make_targets' \
  GITHUB_STEP_SUMMARY="$named_summary")"
if [[ "${named_result%%|*}" -ne 0 ]]; then
  fail_test "job summary names the skipped target and branch: preflight exit ${named_result}"
elif ! grep -qF "Branch \`release-fixture\`" "$named_summary"; then
  fail_test "job summary names the skipped target and branch: branch missing from '$(cat "$named_summary")'"
elif ! grep -qF 'make verify-cli' "$named_summary"; then
  fail_test "job summary names the skipped target and branch: target missing from '$(cat "$named_summary")'"
else
  echo "  ok: job summary names the skipped target and branch"
fi

# Probing a target the run will not invoke would warn about a step that was
# never going to run. `nextest-packages` is reached only through
# run_targeted_tests, and remote sign-off turns targeted work off by default —
# so on that run the target is never invoked and must not be probed.
targeted_off_dir="$fixture_dir/predates-nextest-packages"
mkdir -p "$targeted_off_dir"
write_makefile "$targeted_off_dir" lint-rust nextest verify-cli
assert_preflight_targets "skips nextest-packages when targeted work is on" \
  "$targeted_off_dir" 0 "nextest-packages"
assert_preflight_targets "proceeds without nextest-packages when targeted work is off" \
  "$targeted_off_dir" 0 "" SIGNOFF_SKIP_TARGETED_LINT=1 SIGNOFF_SKIP_TARGETED_TESTS=1
# Either switch alone leaves the targeted path unreachable, so either alone is
# enough to stop asking for the target.
assert_preflight_targets "proceeds when only targeted tests are off" \
  "$targeted_off_dir" 0 "" SIGNOFF_SKIP_TARGETED_TESTS=1
# The unconditional targets are still probed whatever the targeted switches say.
assert_preflight_targets "still skips an unconditional missing target with targeted work off" \
  "$predates_dir" 0 "verify-cli" SIGNOFF_SKIP_TARGETED_LINT=1 SIGNOFF_SKIP_TARGETED_TESTS=1

# A preflight run_checks never calls is a preflight that does nothing, and no
# case above would notice — so assert the wiring, not just the function. Called
# with no revision, run_checks skips the Rust-changes check and reaches the
# preflight directly. The fixture Makefile's remaining targets are no-ops, so
# this run can finish without a workspace build.
tests_run=$((tests_run + 1))
wiring_result="$(call_subject_in "$predates_dir" 'run_checks')"
if [[ "${wiring_result%%|*}" -ne 0 ]]; then
  fail_test "run_checks skips a missing make target and runs the rest: got ${wiring_result}"
elif [[ "${wiring_result#*|}" != *"Skipping make target 'verify-cli'"* ]]; then
  fail_test "run_checks skips a missing make target and runs the rest: expected skip of verify-cli in ${wiring_result}"
else
  echo "  ok: run_checks skips a missing make target and runs the rest"
fi

# A defined target that fails still fails the gate: skipping verify-cli must
# not turn a failing nextest into a pass.
failing_dir="$fixture_dir/failing-nextest"
mkdir -p "$failing_dir"
printf '.PHONY: lint-rust nextest-packages nextest\nlint-rust:\n\t@true\nnextest-packages:\n\t@true\nnextest:\n\t@exit 7\n' \
  >"$failing_dir/Makefile"
tests_run=$((tests_run + 1))
failing_result="$(call_subject_in "$failing_dir" 'run_checks')"
if [[ "${failing_result%%|*}" -eq 0 ]]; then
  fail_test "run_checks still fails when a defined target fails: got ${failing_result}"
elif [[ "${failing_result#*|}" != *"Skipping make target 'verify-cli'"* ]]; then
  fail_test "run_checks still fails when a defined target fails: expected skip of verify-cli in ${failing_result}"
else
  echo "  ok: run_checks still fails when a defined target fails"
fi

# verify-cli still runs when the Makefile defines it.
marker_dir="$fixture_dir/runs-verify-cli"
mkdir -p "$marker_dir"
printf '.PHONY: lint-rust nextest-packages nextest verify-cli\nlint-rust:\n\t@true\nnextest-packages:\n\t@true\nnextest:\n\t@true\nverify-cli:\n\t@touch verify-cli-ran\n' \
  >"$marker_dir/Makefile"
tests_run=$((tests_run + 1))
marker_result="$(call_subject_in "$marker_dir" 'run_checks')"
if [[ "${marker_result%%|*}" -ne 0 ]]; then
  fail_test "run_checks still runs verify-cli when the Makefile defines it: got ${marker_result}"
elif [[ ! -f "$marker_dir/verify-cli-ran" ]]; then
  fail_test "run_checks still runs verify-cli when the Makefile defines it: marker missing (${marker_result})"
elif [[ "${marker_result#*|}" == *"Skipping make target 'verify-cli'"* ]]; then
  fail_test "run_checks still runs verify-cli when the Makefile defines it: skipped anyway (${marker_result})"
else
  echo "  ok: run_checks still runs verify-cli when the Makefile defines it"
fi

# The list is only worth anything if it matches the Makefile the gate actually
# runs: rename a target in the root Makefile without updating
# SIGNOFF_MAKE_TARGETS and the probe would skip a target the gate still
# invokes. Asserted with targeted work on, so the conditional entry is covered
# here too.
assert_preflight_targets "every sign-off make target resolves in the repo's own Makefile" \
  "$(cd "$script_dir/.." && pwd)" 0 ""

echo
echo "preflight_lockfile"
# The third preflight, and the third way to reach "the checks reached no
# verdict": Cargo.lock no longer describes the manifests, so cargo has to rewrite
# it before anything can build. A stub `cargo` stands in for the real resolution —
# the question here is what the guard does with each answer cargo can give, and
# resolving a 700-crate workspace for real would turn these tests into a build.
lock_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir" "$fixture_dir" "$lock_dir"' EXIT

cargo_stub_dir="$lock_dir/bin"
mkdir -p "$cargo_stub_dir"
# STUB_CARGO_ERR is what cargo prints on stderr; STUB_CARGO_RC is its status.
# Both default to a clean pass, so a case only states what it changes.
cat >"$cargo_stub_dir/cargo" <<'STUB'
#!/usr/bin/env bash
set -uo pipefail
if [[ -n "${STUB_CARGO_ERR:-}" ]]; then
  printf '%s\n' "${STUB_CARGO_ERR}" >&2
fi
exit "${STUB_CARGO_RC:-0}"
STUB
chmod +x "$cargo_stub_dir/cargo"


# One assertion for all three lockfile entry points, since they differ only in
# which snippet runs and which cargo is on PATH. $1 is the snippet, then the same
# (name, dir, want_rc, want_output) contract as the other assert_ helpers, then
# environment assignments for `env`.
_assert_lock() {
  local snippet="$1" name="$2" dir="$3" want_rc="$4" want_output="${5:-}"
  shift 5
  tests_run=$((tests_run + 1))

  local summary="$lock_dir/summary"
  : >"$summary"

  local result rc output
  result="$(call_subject_in "$dir" "$snippet" GITHUB_STEP_SUMMARY="$summary" "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: ${output})"
    return
  fi
  if [[ -n "$want_output" ]]; then
    if [[ "$output" != *"$want_output"* ]] && ! grep -qF "$want_output" "$summary"; then
      fail_test "$name: expected '${want_output}' in the output or step summary, got '${output}' / '$(cat "$summary")'"
      return
    fi
  fi
  echo "  ok: $name"
}

# $3 is the exit status preflight_lockfile should return: 0 to proceed, 72 to stop.
# The stub cargo answers, so each case states exactly what cargo said.
assert_preflight_lock() {
  local name="$1" dir="$2" want_rc="$3" want_output="${4:-}"
  shift 4
  _assert_lock 'preflight_lockfile' "$name" "$dir" "$want_rc" "$want_output" \
    "PATH=$cargo_stub_dir:$PATH" "$@"
}

# Same, with PATH untouched so the *installed* cargo answers. Used by the drift
# cases, which exist precisely to check what real cargo says rather than what the
# stub was told to say.
assert_preflight_lock_real() {
  local name="$1" dir="$2" want_rc="$3" want_output="${4:-}"
  shift 4
  _assert_lock 'preflight_lockfile' "$name" "$dir" "$want_rc" "$want_output" "$@"
}

# Refuses to accept an explanation that should be absent. For the "cargo broke for
# another reason" cases the failure worth guarding against is not a wrong status
# but a wrong story: a guard that blames the lockfile for every cargo failure sends
# the reader to regenerate a file that was never the problem.
assert_preflight_lock_silent_on() {
  local name="$1" dir="$2" unwanted="$3"
  shift 3
  tests_run=$((tests_run + 1))

  local summary="$lock_dir/summary"
  : >"$summary"

  local result output
  result="$(call_subject_in "$dir" 'preflight_lockfile' \
    "PATH=$cargo_stub_dir:$PATH" GITHUB_STEP_SUMMARY="$summary" "$@")"
  output="${result#*|}"

  if [[ "$output" == *"$unwanted"* ]] || grep -qF "$unwanted" "$summary"; then
    fail_test "$name: did not expect '${unwanted}', got '${output}' / '$(cat "$summary")'"
    return
  fi
  echo "  ok: $name"
}

# A workspace as the guard sees one: a manifest, and a lockfile beside it. Both
# files matter — the guard keys "is this a Cargo workspace" on Cargo.toml, because
# the absence of Cargo.lock is the condition it reports rather than an exemption.
with_lock_dir="$lock_dir/with-lock"
mkdir -p "$with_lock_dir"
printf '[workspace]\n' >"$with_lock_dir/Cargo.toml"
printf 'version = 4\n' >"$with_lock_dir/Cargo.lock"
# Neither file: not a Cargo workspace, so the guard has no question to ask here.
no_lock_dir="$lock_dir/no-lock"
mkdir -p "$no_lock_dir"

# The wording cargo 1.96 uses, and the wording earlier releases used. The guard
# matches on `--locked was passed` rather than either whole sentence: pinned to
# one phrasing it would silently stop guarding on a toolchain bump, and both
# spellings name the flag.
readonly LOCKED_REFUSAL='error: cannot update the lock file /w/Cargo.lock because --locked was passed to prevent this'
readonly LOCKED_REFUSAL_OLD='error: the lock file /w/Cargo.lock needs to be updated but --locked was passed to prevent this'

assert_preflight_lock "proceeds when the lockfile still matches" "$with_lock_dir" 0 ""
# A directory with no manifest is not one this guard has an opinion about — and it
# must not become one just because cargo would have refused had it been asked.
assert_preflight_lock "proceeds where there is no Cargo.toml at all" "$no_lock_dir" 0 "" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"

# The shape this exists for: one PR bumps the version in [workspace.package]
# while another adds a member, git merges both cleanly because they touch
# different regions of the lockfile, and the combination is stale. Neither author
# can see it, because on a pull request `Attestation` is the only job that runs.
assert_preflight_lock "stops a branch whose lockfile is stale" "$with_lock_dir" 72 \
  "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"
assert_preflight_lock "recognises the older cargo wording too" "$with_lock_dir" 72 \
  "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL_OLD"
assert_preflight_lock "says where the cost lands if this is not fixed" "$with_lock_dir" 72 \
  "only after the whole suite has run" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"
assert_preflight_lock "names a command that actually regenerates the lockfile" "$with_lock_dir" 72 \
  "cargo update --workspace" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"
# Fatal locally as well as remotely: unlike the disk floor this is not a
# threshold someone may reasonably run under, it is a step certain to fail after
# the whole gate has run.
assert_preflight_lock "stops a local run as well as a remote one" "$with_lock_dir" 72 \
  "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"
# The annotation is deliberately not worded as a sign-off verdict: this guard now
# also runs from pr.yml Build and Test, where "the branch was not evaluated" would
# be false. It fires in any Actions job, not only a remote sign-off, for the same
# reason.
assert_preflight_lock "annotates the stop for the run page in a sign-off run" "$with_lock_dir" 72 \
  "::error title=Cargo.lock does not match the manifests::" \
  SIGNOFF_REMOTE_RUN=1 STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"

# The other direction, and the one that matters more. An unreachable registry, a
# manifest cargo cannot parse, a missing rustc — the gate itself reports all of
# those minutes later with context this step does not have.
assert_preflight_lock "proceeds when cargo failed for another reason" "$with_lock_dir" 0 \
  "could not check whether Cargo.lock is current" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="error: failed to get 'serde' as a dependency: network unreachable"
assert_preflight_lock_silent_on "does not call an unrelated cargo failure a stale lockfile" \
  "$with_lock_dir" "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="error: failed to get 'serde' as a dependency: network unreachable"
# `--locked` appearing in unrelated output is not cargo refusing to rewrite the
# lock; the refusal names the flag as *passed*.
assert_preflight_lock "does not read a mention of --locked as a refusal" "$with_lock_dir" 0 \
  "could not check whether Cargo.lock is current" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="error: unexpected argument '--locked-x' found"

# No cargo at all is the same class of answer as no lockfile: the guard has
# nothing to read, and refusing a sign-off over its own missing tool would be a
# check deciding a verdict it never computed.
#
# The PATH below keeps bash reachable and drops cargo. It cannot simply be
# emptied: call_subject_in runs the subject through `env PATH=... bash -c`, so a
# PATH without bash fails to start the shell at all and the case would pass for
# the wrong reason. Naming the directory bash itself came from keeps that
# independent of where this runs, and cargo lives under ~/.cargo/bin rather than
# beside bash.
bash_dir="$(dirname "$(command -v bash)")"
assert_preflight_lock "proceeds when cargo is unavailable" "$with_lock_dir" 0 "" \
  "PATH=$bash_dir"


# A missing lockfile is a `--locked` violation in cargo's own terms, not an absence
# of one, and it needs to be: `git diff` cannot see it, so the pr.yml backstop
# would pass a branch that deleted Cargo.lock and let the first cargo command
# recreate it untracked. Cargo words it "cannot create" rather than "cannot
# update", which is why the guard matches the flag and not a phrase.
readonly LOCKED_REFUSAL_MISSING='error: cannot create the lock file /w/Cargo.lock because --locked was passed to prevent this'
assert_preflight_lock "stops a workspace whose lockfile is missing" "$with_lock_dir" 72 \
  "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL_MISSING"

# Cargo's own words are quoted rather than paraphrased: which of the two cases this
# is — stale or absent — is in that text and nowhere else in the output.
assert_preflight_lock "quotes what cargo actually said" "$with_lock_dir" 72 \
  "cannot create the lock file" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL_MISSING"


# Drift detector. Everything above feeds the guard hand-written strings, so none of
# it would notice cargo rewording its `--locked` diagnostic — the guard would stop
# guarding, silently, on a toolchain bump. These cases drive a real cargo against
# fixtures that really are stale and really are missing a lockfile.
#
# The toolchain matters and is easy to get wrong: rustup picks a toolchain from the
# *current directory's* rust-toolchain.toml, so a fixture under $TMPDIR gets the
# runner's default cargo rather than the one this repository pins — measured on one
# machine as a newer default in the temp directory against the pinned channel at
# the repo root. Testing the wrong cargo's wording is indistinguishable from
# testing none, so RUSTUP_TOOLCHAIN is set from rust-toolchain.toml explicitly.
#
# And a skip is not a pass. In CI, being unable to exercise this is fatal: the whole
# point is that the guard cannot quietly stop working, and "the fixture did not run"
# is exactly how it would.
lock_repo_root="$(cd "$script_dir/.." && pwd)"
lock_pinned_toolchain=""
if [[ -f "$lock_repo_root/rust-toolchain.toml" ]]; then
  lock_pinned_toolchain="$(awk -F '"' '/^[[:space:]]*channel[[:space:]]*=/ { print $2; exit }' \
    "$lock_repo_root/rust-toolchain.toml")"
fi

# Report a fixture that could not run. Fatal under GITHUB_ACTIONS, where a silent
# skip would retire the check; a local developer without the pinned toolchain
# installed gets a loud notice and keeps working.
lock_fixture_unavailable() {
  if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
    fail_test "cargo drift fixture could not run in CI: $1"
  else
    skipped=$((skipped + 1))
    echo "  SKIP: $1"
  fi
}

if [[ -z "$lock_pinned_toolchain" ]]; then
  lock_fixture_unavailable "no channel found in rust-toolchain.toml, so the pinned cargo cannot be selected"
elif ! RUSTUP_TOOLCHAIN="$lock_pinned_toolchain" cargo --version >/dev/null 2>&1; then
  lock_fixture_unavailable "the pinned toolchain ${lock_pinned_toolchain} is not installed here"
else
  echo "  (cargo drift fixture pinned to ${lock_pinned_toolchain}: $(RUSTUP_TOOLCHAIN="$lock_pinned_toolchain" cargo --version))"
  real_dir="$lock_dir/real-cargo"
  mkdir -p "$real_dir/src"
  printf 'fn main() {}\n' >"$real_dir/src/main.rs"
  # `[workspace]` in the fixture's own manifest so it is its own workspace root
  # wherever it sits, rather than a stray member of whatever encloses it.
  write_fixture_manifest() {
    printf '[workspace]\n\n[package]\nname = "lockdrift"\nversion = "%s"\nedition = "2021"\n\n[dependencies]\n' \
      "$1" >"$real_dir/Cargo.toml"
  }

  # No lockfile yet — the missing case, before one is generated. Cargo words this
  # "cannot create" rather than "cannot update", which is why the guard matches the
  # flag and not a phrase.
  write_fixture_manifest 0.2.0
  assert_preflight_lock_real "the pinned cargo refuses a missing lockfile" \
    "$real_dir" 72 "does not describe the workspace manifests" \
    RUSTUP_TOOLCHAIN="$lock_pinned_toolchain"

  if (cd "$real_dir" && RUSTUP_TOOLCHAIN="$lock_pinned_toolchain" \
      cargo generate-lockfile --offline >/dev/null 2>&1); then
    assert_preflight_lock_real "the pinned cargo accepts a matching lockfile" \
      "$real_dir" 0 "" RUSTUP_TOOLCHAIN="$lock_pinned_toolchain"
    # Bump the version the lockfile just recorded, so the lock is stale in exactly
    # the way #13598's merge was.
    write_fixture_manifest 0.3.0
    assert_preflight_lock_real "the pinned cargo's stale-lock refusal is recognised" \
      "$real_dir" 72 "does not describe the workspace manifests" \
      RUSTUP_TOOLCHAIN="$lock_pinned_toolchain"
  else
    lock_fixture_unavailable "cargo generate-lockfile --offline failed, so the stale-lock fixture could not be built"
  fi

  # Invoked from a member directory rather than the workspace root. Cargo walks up
  # and reads the root lockfile, so the guard must not read "no lockfile beside me"
  # as "this branch has no lockfile" — that would refuse every sign-off run from a
  # subdirectory with a diagnosis that is simply false.
  #
  # Its own two-level fixture, not a member of *this* repository. Running the guard
  # from `crates/<x>` would walk up to the real root and resolve the whole
  # workspace — ~2,000 locked packages across dozens of Git sources — in a job that
  # restores no Cargo cache and allows 20 minutes. Worse, the assertion below pins
  # the success message, and an unreachable registry makes `preflight_lockfile`
  # fail *open* with a different one: the case would go red on a network hiccup,
  # reporting a guard regression that had not happened. A fixture with no
  # dependencies answers the same question offline in milliseconds.
  #
  # The fixture has to satisfy three conditions the case is worthless without:
  #
  #   - the member needs a manifest. Without one the guard returns at its `[[ -f
  #     Cargo.toml ]]` line before cargo is invoked at all, and the case asserts
  #     the exit status of a code path that never ran — which is what it did.
  #   - the member must not declare `[workspace]`. Such a crate is its own
  #     workspace root, so cargo stops there rather than walking up.
  #   - the member must have no `Cargo.lock` beside it, or there is no walk-up.
  #
  # And the assertion pins the *message*, not just the status: both the walk-up and
  # the no-manifest short-circuit return 0, so the status alone cannot tell a
  # working case from a vacuous one.
  walkup_root="$lock_dir/walkup"
  walkup_member="$walkup_root/member"
  mkdir -p "$walkup_member/src"
  printf 'fn main() {}\n' >"$walkup_member/src/main.rs"
  printf '[workspace]\nmembers = ["member"]\n' >"$walkup_root/Cargo.toml"
  printf '[package]\nname = "lockwalk"\nversion = "0.1.0"\nedition = "2021"\n\n[dependencies]\n' \
    >"$walkup_member/Cargo.toml"
  if (cd "$walkup_root" && RUSTUP_TOOLCHAIN="$lock_pinned_toolchain" \
      cargo generate-lockfile --offline >/dev/null 2>&1); then
    assert_preflight_lock_real "reads the root lockfile from a member directory" \
      "$walkup_member" 0 "still describes the workspace manifests" \
      RUSTUP_TOOLCHAIN="$lock_pinned_toolchain" SIGNOFF_DEBUG=1
    # And it is the *root* lockfile it read. Without this, a guard that ignored the
    # lockfile entirely from a member directory would pass the case above: remove
    # the root lock and the same invocation has to refuse.
    mv "$walkup_root/Cargo.lock" "$walkup_root/Cargo.lock.bak"
    assert_preflight_lock_real "refuses from a member when the root lockfile is missing" \
      "$walkup_member" 72 "does not describe the workspace manifests" \
      RUSTUP_TOOLCHAIN="$lock_pinned_toolchain"
    mv "$walkup_root/Cargo.lock.bak" "$walkup_root/Cargo.lock"
  else
    lock_fixture_unavailable "cargo generate-lockfile --offline failed for the walk-up fixture, so the member-directory case could not run"
  fi
fi


# pr.yml runs this guard rather than carrying its own copy, which is the only
# reason there is one wording to keep correct instead of two. If that call is ever
# replaced by an inline cargo invocation the two will drift, and the one that
# drifts is the one nobody notices has stopped guarding.
tests_run=$((tests_run + 1))
if grep -q 'signoff preflight-lockfile' "$lock_repo_root/.github/workflows/pr.yml"; then
  echo "  ok: pr.yml runs scripts/signoff preflight-lockfile"
else
  fail_test ".github/workflows/pr.yml no longer runs 'signoff preflight-lockfile'"
fi

# ...and the subcommand it names has to exist and reach the guard. Run as a
# command rather than sourced, so the dispatch table is covered too — the same
# shape as the preflight-disk subcommand cases below.
assert_preflight_lockfile_cmd() {
  local name="$1" dir="$2" want_rc="$3" want_out="$4"
  shift 4
  tests_run=$((tests_run + 1))

  local output rc
  output="$(cd "$dir" && env "PATH=$cargo_stub_dir:$PATH" "$@" \
    bash "$subject" preflight-lockfile 2>&1)"
  rc=$?

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: '${output}')"
  elif [[ -n "$want_out" && "$output" != *"$want_out"* ]]; then
    fail_test "$name: expected '${want_out}' in the output, got '${output}'"
  else
    echo "  ok: $name"
  fi
}

assert_preflight_lockfile_cmd "the subcommand passes a matching lockfile" \
  "$with_lock_dir" 0 ""
assert_preflight_lockfile_cmd "the subcommand stops a stale lockfile" \
  "$with_lock_dir" 72 "does not describe the workspace manifests" \
  STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"
# The annotation has to reach a plain Actions job, not only a remote sign-off:
# pr.yml's Build and Test is not a sign-off run, and its failure summary is what
# the author reads.
assert_preflight_lockfile_cmd "the subcommand annotates a plain Actions job" \
  "$with_lock_dir" 72 "::error title=Cargo.lock does not match the manifests::" \
  GITHUB_ACTIONS=true STUB_CARGO_RC=101 STUB_CARGO_ERR="$LOCKED_REFUSAL"

# And the preflight has to actually be wired into the gate: a function nothing
# calls is a test suite passing over dead code.
tests_run=$((tests_run + 1))
if awk '/^run_checks\(\) \{/{f=1} f && /preflight_lockfile \|\| return/{found=1} f && /^\}/{exit} END{exit !found}' \
  "$subject"; then
  echo "  ok: run_checks invokes preflight_lockfile"
else
  fail_test "run_checks no longer invokes preflight_lockfile"
fi
tests_run=$((tests_run + 1))
if awk '/^run_checks\(\) \{/{f=1} f && /postcheck_lockfile "\$lock_before" \|\| return/{found=1} f && /^\}/{exit} END{exit !found}' \
  "$subject"; then
  echo "  ok: run_checks invokes postcheck_lockfile"
else
  fail_test "run_checks no longer invokes postcheck_lockfile"
fi

echo
echo "postcheck_lockfile"
# The other half of the preflight, and the reason the preflight is allowed to fail
# open: `lint-rust` and `nextest` invoke cargo *without* `--locked`, so on a cargo
# error the preflight could not read, cargo quietly brings the lockfile up to date
# while the gate runs — and the run would then post `signoff=success` for a HEAD
# whose committed lockfile does not describe it.
#
# Driven against a real git repository rather than a stub `git`: the distinction
# that matters is between git's own notions of modified, deleted and untracked,
# which is precisely what a stub would have to reimplement to be worth anything.
postcheck_repo=""
if command -v git >/dev/null 2>&1; then
  postcheck_repo="$lock_dir/postcheck-repo"
  mkdir -p "$postcheck_repo"
  (
    cd "$postcheck_repo" || exit 1
    git init -q .
    git config user.email t@example.com
    git config user.name Test
    printf 'version = 4\n' >Cargo.lock
    printf '[workspace]\n' >Cargo.toml
    git add Cargo.lock Cargo.toml
    git commit -qm init
  ) >/dev/null 2>&1 || postcheck_repo=""
fi

# $3 is the exit status postcheck_lockfile should return, $4 the snapshot to
# compare against.
assert_postcheck() {
  local name="$1" dir="$2" want_rc="$3" before="$4" want_output="${5:-}"
  shift 5
  _assert_lock "postcheck_lockfile '${before}'" "$name" "$dir" "$want_rc" "$want_output" "$@"
}

# The snapshot the way run_checks takes it: through the subject's own function, so
# these cases cannot drift from what production compares.
postcheck_snapshot() {
  (cd "$1" && bash -c 'source "$1"; lockfile_fingerprint' _ "$subject" 2>/dev/null)
}

if [[ -z "$postcheck_repo" ]]; then
  lock_fixture_unavailable "could not create a git fixture, so postcheck_lockfile was not exercised"
else
  lock_snap="$(postcheck_snapshot "$postcheck_repo")"
  assert_postcheck "passes when the checks left the lockfile alone" "$postcheck_repo" 0 "$lock_snap" ""
  printf '\n# rewritten by cargo\n' >>"$postcheck_repo/Cargo.lock"
  assert_postcheck "refuses a lockfile the checks rewrote" "$postcheck_repo" 73 "$lock_snap" \
    "rewrote Cargo.lock"
  assert_postcheck "says the committed lockfile no longer describes the tree" \
    "$postcheck_repo" 73 "$lock_snap" "does not"

  # `signoff -f` on a tree that was already carrying lockfile edits. Both halves
  # matter, and only a content snapshot can tell them apart — the tree reads
  # ` M Cargo.lock` in both:
  #
  #   - the run is judged on what *it* changed, not on what it inherited, so an
  #     edit already in the tree is not a refusal…
  #   - …but a *further* rewrite by the checks is, and that is the case a porcelain
  #     comparison silently passed.
  lock_snap="$(postcheck_snapshot "$postcheck_repo")"
  assert_postcheck "ignores lockfile edits the tree already carried" "$postcheck_repo" 0 \
    "$lock_snap" ""
  printf '\n# and again, by the gate\n' >>"$postcheck_repo/Cargo.lock"
  assert_postcheck "refuses a further rewrite of an already-modified lockfile" \
    "$postcheck_repo" 73 "$lock_snap" "rewrote Cargo.lock"

  # A lockfile deleted in the commit and recreated by cargo is untracked, not
  # modified — the state `git diff` cannot see, which is why lockfile_status asks
  # for --untracked-files=all.
  lock_snap="$(postcheck_snapshot "$postcheck_repo")"
  (cd "$postcheck_repo" && git rm -q --cached Cargo.lock && printf 'version = 4\n' >Cargo.lock) >/dev/null 2>&1
  assert_postcheck "notices a lockfile deleted and recreated untracked" "$postcheck_repo" 73 \
    "$lock_snap" "rewrote Cargo.lock"

  # And a lockfile the checks deleted outright: `absent` is a fingerprint like any
  # other, so this needs no special case in the guard — but it does need a case
  # here, because it is the one state a digest comparison could get wrong.
  lock_snap="$(postcheck_snapshot "$postcheck_repo")"
  rm -f "$postcheck_repo/Cargo.lock"
  assert_postcheck "notices a lockfile the checks deleted" "$postcheck_repo" 73 \
    "$lock_snap" "rewrote Cargo.lock"
  printf 'version = 4\n' >"$postcheck_repo/Cargo.lock"
fi

# The same guard where Git cannot answer at all: a directory that is not a
# repository stands in for the supported non-colocated JJ workspace, which has no
# `.git`. lockfile_status is empty here both before and after, so a porcelain
# comparison sees two equal strings and passes — the hole this fixture exists to
# keep closed. It runs whether or not git is installed, and needs no fixture repo.
postcheck_nogit="$lock_dir/postcheck-nogit"
mkdir -p "$postcheck_nogit"
printf 'version = 4\n' >"$postcheck_nogit/Cargo.lock"
lock_snap="$(postcheck_snapshot "$postcheck_nogit")"
assert_postcheck "passes outside a git repository when the lockfile is untouched" \
  "$postcheck_nogit" 0 "$lock_snap" ""
printf '\n# rewritten by cargo\n' >>"$postcheck_nogit/Cargo.lock"
assert_postcheck "refuses a rewrite outside a git repository" \
  "$postcheck_nogit" 73 "$lock_snap" "rewrote Cargo.lock"

echo
echo "lockfile_fingerprint"
# The snapshot the post-check compares. Its one forbidden answer is the empty
# string: two of those are equal, so an empty answer does not weaken the guard, it
# removes it.
assert_fingerprint() {
  local name="$1" dir="$2" want="$3"
  tests_run=$((tests_run + 1))
  local got
  got="$(postcheck_snapshot "$dir")"
  if [[ -z "$got" ]]; then
    fail_test "$name: fingerprint was empty, which compares equal to any other empty answer"
    return
  fi
  case "$want" in
    absent) [[ "$got" == "absent" ]] || { fail_test "$name: expected 'absent', got '${got}'"; return; } ;;
    present) [[ "$got" != "absent" ]] || { fail_test "$name: expected a digest, got 'absent'"; return; } ;;
  esac
  echo "  ok: $name"
}

fingerprint_dir="$lock_dir/fingerprint"
mkdir -p "$fingerprint_dir"
assert_fingerprint "answers 'absent' with no lockfile" "$fingerprint_dir" absent
printf 'version = 4\n' >"$fingerprint_dir/Cargo.lock"
assert_fingerprint "answers a digest for a lockfile that exists" "$fingerprint_dir" present

tests_run=$((tests_run + 1))
fingerprint_a="$(postcheck_snapshot "$fingerprint_dir")"
printf '\n# one more line\n' >>"$fingerprint_dir/Cargo.lock"
fingerprint_b="$(postcheck_snapshot "$fingerprint_dir")"
if [[ "$fingerprint_a" != "$fingerprint_b" ]]; then
  echo "  ok: the digest moves when the content does"
else
  fail_test "the digest did not move when Cargo.lock changed (both: ${fingerprint_a})"
fi

# Content, not mtime: a rewrite that restores the original bytes is not a rewrite
# the merge queue would reject, and a digest that moved on touch alone would refuse
# every run whose checks rewrote the lockfile identically.
tests_run=$((tests_run + 1))
printf 'version = 4\n' >"$fingerprint_dir/Cargo.lock"
if [[ "$(postcheck_snapshot "$fingerprint_dir")" == "$fingerprint_a" ]]; then
  echo "  ok: the digest is of content, not of mtime"
else
  fail_test "the digest changed for identical content, so it reads mtime rather than bytes"
fi

echo
echo "run_make_step + build_hit_disk_full"
# The watcher has to notice the linker's death without swallowing make's own
# exit status, and without eating the output the Actions log shows the reader.
#
# The verdict is read back out of `SIGNOFF_DISK_HIT` in the same shell that ran
# the step, which is exactly how failure_kind reads it in production. It has to
# be: a file could not be written at true ENOSPC, which is the whole point of
# #12427, so there is nothing on disk for a later shell to inspect.
assert_recorder() {
  local name="$1" make_body="$2" want_rc="$3" want_marked="$4" want_passthrough="${5:-}"
  # The watcher reads two signatures off one stream, so every case asserts both
  # verdicts. Defaulting this to "no" means the existing disk cases now also
  # prove the cache signature does not cross-fire on them.
  local want_cache_marked="${6:-no}"
  # ...and the same for the unloadable-artifact signature, which the disk and
  # cache cases above must not trip either.
  local want_artifact_marked="${7:-no}"
  # ...and for the crashed-toolchain signature, so every earlier case also proves
  # an ordinary compile failure is not read as a linker crash.
  local want_toolchain_marked="${8:-no}"
  tests_run=$((tests_run + 1))

  local fake_make="$stub_dir/make"
  printf '#!/usr/bin/env bash\n%s\n' "$make_body" >"$fake_make"
  chmod +x "$fake_make"

  local output rc
  # `if run_make_step` rather than a bare call: sourcing the subject turns on
  # `set -e`, which would abort before the verdict could be reported.
  output="$(env "PATH=$stub_dir:$PATH" SIGNOFF_DISK_WATCH=1 \
    bash -c 'source "$1"
      if run_make_step some-target; then step_rc=0; else step_rc=$?; fi
      echo "VERDICT=${SIGNOFF_DISK_HIT:+yes}"
      echo "CACHEHIT=${SIGNOFF_CACHE_HIT:+yes}"
      echo "ARTIFACTHIT=${SIGNOFF_ARTIFACT_HIT:+yes}"
      echo "TOOLCHAINHIT=${SIGNOFF_TOOLCHAIN_HIT:+yes}"
      exit "$step_rc"' _ "$subject" 2>&1)"
  rc=$?

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected make's status ${want_rc} to survive the watcher, got ${rc}"
    rm -f "$fake_make"
    return
  fi
  if [[ -n "$want_passthrough" && "$output" != *"$want_passthrough"* ]]; then
    fail_test "$name: expected make's output to pass through carrying '${want_passthrough}', got '${output}'"
    rm -f "$fake_make"
    return
  fi

  local marked="no"
  [[ "$output" == *"VERDICT=yes"* ]] && marked="yes"
  if [[ "$output" != *"VERDICT="* ]]; then
    fail_test "$name: the step never reported a verdict — output: '${output}'"
    rm -f "$fake_make"
    return
  fi
  if [[ "$marked" != "$want_marked" ]]; then
    fail_test "$name: expected marked=${want_marked}, got ${marked} (output: '${output}')"
    rm -f "$fake_make"
    return
  fi

  local cache_marked="no"
  [[ "$output" == *"CACHEHIT=yes"* ]] && cache_marked="yes"
  if [[ "$output" != *"CACHEHIT="* ]]; then
    fail_test "$name: the step never reported a cache verdict — output: '${output}'"
    rm -f "$fake_make"
    return
  fi
  if [[ "$cache_marked" != "$want_cache_marked" ]]; then
    fail_test "$name: expected cache_marked=${want_cache_marked}, got ${cache_marked} (output: '${output}')"
    rm -f "$fake_make"
    return
  fi

  local artifact_marked="no"
  [[ "$output" == *"ARTIFACTHIT=yes"* ]] && artifact_marked="yes"
  if [[ "$output" != *"ARTIFACTHIT="* ]]; then
    fail_test "$name: the step never reported an artifact verdict — output: '${output}'"
    rm -f "$fake_make"
    return
  fi
  if [[ "$artifact_marked" != "$want_artifact_marked" ]]; then
    fail_test "$name: expected artifact_marked=${want_artifact_marked}, got ${artifact_marked} (output: '${output}')"
    rm -f "$fake_make"
    return
  fi

  local toolchain_marked="no"
  [[ "$output" == *"TOOLCHAINHIT=yes"* ]] && toolchain_marked="yes"
  if [[ "$output" != *"TOOLCHAINHIT="* ]]; then
    fail_test "$name: the step never reported a toolchain verdict — output: '${output}'"
    rm -f "$fake_make"
    return
  fi
  if [[ "$toolchain_marked" != "$want_toolchain_marked" ]]; then
    fail_test "$name: expected toolchain_marked=${want_toolchain_marked}, got ${toolchain_marked} (output: '${output}')"
    rm -f "$fake_make"
    return
  fi
  rm -f "$fake_make"
  echo "  ok: $name"
}

# Verbatim from run 30831204417, where this went unrecognised for three hours.
assert_recorder "records the linker's out-of-disk death" \
  'echo "          ld: write() failed, errno=28 (No space left on device)"; exit 101' \
  101 yes "errno=28"
assert_recorder "records it when only the prose spelling appears" \
  'echo "error: No space left on device"; exit 101' \
  101 yes
# The other direction: an ordinary compile error must leave the marker empty,
# or every real failure would be excused as infrastructure.
assert_recorder "leaves an ordinary compile failure unmarked" \
  'echo "error[E0308]: mismatched types"; echo "  --> crates/runtime/src/lib.rs:1:1"; exit 101' \
  101 no "E0308"
assert_recorder "leaves a passing step unmarked and keeps its status" \
  'echo "Finished dev profile"; exit 0' \
  0 no "Finished dev profile"
# The recorder sits in a pipeline; make's status must not be replaced by the
# recorder's own success, which is what a naive `make | tee` would report.
assert_recorder "reports make's failure, not the recorder's success" \
  'echo "some output"; exit 42' \
  42 no "some output"

# Verbatim from run 30978407363, where sccache's storage endpoint stopped
# answering 98 minutes into a sign-off and the run reported "Sign-off checks
# failed" about a branch nothing had compiled.
assert_recorder "records sccache failing to reach its storage" \
  'echo "sccache: error: Server startup failed: cache storage failed to read: Unexpected (temporary) at read => send http request"
   echo "error: process didn'"'"'t exit successfully: \`sccache /Users/runner/.rustup/toolchains/1.96.1-aarch64-apple-darwin/bin/rustc -vV\` (exit status: 2)"
   exit 101' \
  101 no "Server startup failed" yes
assert_recorder "records a storage failure reported without the startup prefix" \
  'echo "sccache: error: cache storage failed to read: Unexpected (temporary)"; exit 101' \
  101 no "" yes
# The third spelling (#12622). sccache reaches this one when the server it spawns
# never comes up inside the startup timeout, which is how an endpoint that stops
# answering during a run reads once the previous server has exited. Wording is
# verbatim from sccache's `connect_or_start_server`; the second line is the same
# bail's own continuation, unprefixed, and must not be what the guard matches.
assert_recorder "records sccache timing out waiting for its server to start" \
  'echo "sccache: error: Timed out waiting for server startup. Maybe the remote service is unreachable?"
   echo "Run with SCCACHE_LOG=debug SCCACHE_NO_DAEMON=1 to get more information"
   echo "error: process didn'"'"'t exit successfully: \`sccache /Users/runner/.rustup/toolchains/1.96.1-aarch64-apple-darwin/bin/rustc -vV\` (exit status: 2)"
   exit 101' \
  101 no "Timed out waiting for server startup" yes
# `sccache --start-server` bails with the same sentence and no trailing advice,
# so the guard anchors on the prefix the two share rather than on either whole
# sentence — this case fails if the pattern ever pins the "Maybe the remote
# service is unreachable?" suffix.
assert_recorder "records the bare startup-timeout wording too" \
  'echo "sccache: error: Timed out waiting for server startup"; exit 101' \
  101 no "" yes
# The other direction, as for the storage spellings: the sentence only counts on
# sccache's own error channel. A build that merely prints it — a test asserting
# on the wording, or a log echoed back — is still a failure about the branch.
assert_recorder "leaves a failure unmarked when the timeout wording is only quoted" \
  'echo "Timed out waiting for server startup"
   echo "error[E0308]: mismatched types"
   exit 101' \
  101 no "E0308" no
# The direction that matters: a genuine defect must not be excused because the
# word sccache appeared. Only sccache's own `error:` channel counts.
assert_recorder "leaves a compile failure unmarked when sccache merely ran" \
  'echo "Compiling runtime v2.3.0"; echo "sccache: Starting the server..."; echo "error[E0308]: mismatched types"; exit 101' \
  101 no "E0308" no
# Disk wins when both appear: a volume at zero can break the cache endpoint too,
# and reclaiming space is the remedy that fixes both.
assert_recorder "reports disk, not cache, when the volume filled and took sccache with it" \
  'echo "sccache: error: Server startup failed: cache storage failed to read"
   echo "ld: write() failed, errno=28 (No space left on device)"
   exit 101' \
  101 yes "errno=28" no

# Verbatim from run 32858051094, where a test binary on the shared volume was not
# a loadable Mach-O and the run reported "Sign-off checks failed" about a branch
# that never touched the crate. `nextest` fails while *listing*, so no test ran.
assert_recorder "records a test binary the loader will not execute" \
  'echo "error: creating test list failed"
   echo "Caused by:"
   echo "  for \`runtime-checkpoint-api\`, running command \`target/debug/deps/runtime_checkpoint_api-abc --list --format terse\` failed to execute"
   echo "Caused by:"
   echo "  Malformed Mach-o file (os error 88)"
   exit 104' \
  104 no "Malformed Mach-o" no yes
# The Linux runners answer the same condition with ENOEXEC rather than EBADMACHO.
assert_recorder "records the ELF spelling of the same condition" \
  'echo "error: creating test list failed"
   echo "  Exec format error (os error 8)"
   exit 104' \
  104 no "" no yes
# Both halves are required, and this is the direction that costs the most if it
# is wrong: this repo's own suites assert on error strings, so a loader message
# quoted by a failing test must stay a verdict about the branch.
assert_recorder "leaves a failure unmarked when the loader wording is only quoted" \
  'echo "assertion failed: expected Exec format error (os error 8)"
   echo "error[E0308]: mismatched types"
   exit 101' \
  101 no "E0308" no no
# ...and the other half alone is an ordinary nextest failure, not an artifact one:
# listing can fail for reasons that are about the branch, e.g. a test binary that
# panics in a constructor before it can answer --list.
assert_recorder "leaves a listing failure unmarked without a loader error" \
  'echo "error: creating test list failed"
   echo "  process panicked at crates/runtime/src/lib.rs:1:1"
   exit 104' \
  104 no "creating test list failed" no no
# Disk wins over an unloadable artifact, for the same reason it wins over the
# cache: a volume that filled mid-link is what truncated the binary, and
# reclaiming space is the remedy that fixes both.
assert_recorder "reports disk, not the artifact, when the volume filled first" \
  'echo "ld: write() failed, errno=28 (No space left on device)"
   echo "error: creating test list failed"
   echo "  Malformed Mach-o file (os error 88)"
   exit 104' \
  104 yes "errno=28" no no

# Verbatim from run 33041791988, where the linker took SIGSEGV linking a cayenne
# test binary on a branch that never touched the crate, and the run published
# "Sign-off checks failed" (#13614). cargo stopped at the crate, so no test ran.
assert_recorder "records a linker that died of a signal" \
  'echo "          clang: error: unable to execute command: Segmentation fault: 11"
   echo "          clang: error: linker command failed due to signal (use -v to see invocation)"
   echo "          clang: note: diagnostic msg: /var/folders/mk/T/linker-crash-122a1e"
   echo "error: could not compile \`cayenne\` (test \"result_correctness_vs_sqlite_test\") due to 1 previous error"
   echo "make: *** [nextest] Error 101"
   exit 101' \
  101 no "Segmentation fault" no no yes
# The driver words a crash in its own frontend identically — `unable to execute
# command: <signal>` names the subprocess only by its signal — so this signature
# is the same no-verdict class one step earlier, with no linker involved at all.
# Recorded rather than excluded: narrowing to the linker would send a frontend
# crash back to the generic "checks failed" this kind exists to replace, and the
# published wording therefore names the class and not the tool.
assert_recorder "records the driver's own frontend dying of a signal, not just the linker" \
  'echo "clang: error: unable to execute command: Segmentation fault: 11"
   echo "clang: error: clang frontend command failed due to signal (use -v to see invocation)"
   echo "error: could not compile \`spiced\` (lib) due to 1 previous error"
   exit 101' \
  101 no "Segmentation fault" no no yes
# The same pool has killed a linker for memory, which the driver reports in the
# same channel with the kernel's wording.
assert_recorder "records a linker the kernel killed" \
  'echo "clang: error: unable to execute command: Killed: 9"
   echo "error: could not compile \`runtime\` (lib) due to 1 previous error"
   exit 101' \
  101 no "Killed: 9" no no yes
# Both halves are required. This repo's own suites assert on error strings, so a
# test that quotes the driver's wording and then fails must stay a verdict about
# the branch — and cargo never prints "could not compile" for a test that ran.
assert_recorder "leaves a failure unmarked when the crash wording is only quoted" \
  'echo "assertion failed: expected \"linker command failed due to signal\""
   echo "test result: FAILED. 1 passed; 1 failed"
   exit 100' \
  100 no "assertion failed" no no no
# ...and cargo's line alone is every ordinary compile error, which is the branch.
assert_recorder "leaves an ordinary compile failure unmarked despite cargo's summary line" \
  'echo "error[E0308]: mismatched types"
   echo "error: could not compile \`runtime\` (lib) due to 1 previous error"
   exit 101' \
  101 no "E0308" no no no
# The words alone, under rustc's own `error:` rather than the driver's, are a
# defect the branch wrote — a `compile_error!` or a build script quoting them —
# and cargo's summary follows a defect just as it follows a crash. Only the
# driver's prefix tells the two apart.
assert_recorder "leaves a compile error worded like a crash unmarked" \
  'echo "error: linker command failed due to signal"
   echo "  --> crates/runtime/build.rs:1:1"
   echo "error: could not compile \`runtime\` (build script) due to 1 previous error"
   exit 101' \
  101 no "build.rs" no no no
# The complete driver diagnostic, prefix included, quoted under rustc's own
# `error:` — a `compile_error!` that copied the wording, or a build script that
# echoed it and then failed for its own reasons. The driver itself never prints
# behind another prefix, so only a line-start anchor tells this from the real one.
assert_recorder "leaves a quoted driver diagnostic under rustc's error prefix unmarked" \
  'echo "error: clang: error: linker command failed due to signal (use -v to see invocation)"
   echo "  --> crates/runtime/build.rs:3:5"
   echo "error: could not compile \`runtime\` (build script) due to 1 previous error"
   exit 101' \
  101 no "build.rs" no no no
# GNU's driver reports the same death through collect2, whose signal path is a
# `fatal error:` — the plain `error:` spelling alone would miss every GCC crash.
assert_recorder "records the GNU driver's spelling of a linker killed by a signal" \
  'echo "collect2: fatal error: ld terminated with signal 11 [Segmentation fault]"
   echo "error: could not compile \`cayenne\` (lib) due to 1 previous error"
   exit 101' \
  101 no "collect2" no no yes
# Disk wins over a crash, as it wins over the other two: a volume at zero can
# take the linker down too, and reclaiming space is the remedy that fixes both.
assert_recorder "reports disk, not the crash, when the volume filled as well" \
  'echo "ld: write() failed, errno=28 (No space left on device)"
   echo "clang: error: linker command failed due to signal (use -v to see invocation)"
   echo "error: could not compile \`cayenne\` (lib) due to 1 previous error"
   exit 101' \
  101 yes "errno=28" no no no

# Stickiness: a step that merely mentions running out of disk and then succeeds
# must not leave the verdict blaming the volume for a later, genuine failure.
tests_run=$((tests_run + 1))
printf '#!/usr/bin/env bash\necho "error[E0308]: mismatched types"; exit 101\n' >"$stub_dir/make"
chmod +x "$stub_dir/make"
sticky_output="$(env "PATH=$stub_dir:$PATH" SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 \
  bash -c 'source "$1"
    if run_make_step some-target; then :; fi
    echo "VERDICT=${SIGNOFF_DISK_HIT:+yes}"' _ "$subject" 2>&1)"
if [[ "$sticky_output" == *"VERDICT=yes"* ]]; then
  fail_test "each step resets the verdict: a previous step's ENOSPC still marks a later compile failure"
else
  echo "  ok: each step resets the verdict, so only the failing step speaks"
fi
rm -f "$stub_dir/make"

echo "run_make_step when the watcher itself fails"
# A watcher that exits for its own reasons — no awk on the runner, a syntax error
# in its program, a signal — has not reported "no out-of-disk line went past". It
# has reported nothing. Leaving the watch armed on that would let failure_kind
# assert "not disk" on the authority of a reading nobody took, mislabelling a
# genuine ENOSPC death as the branch's fault: #12427 in the other direction.
#
# The stub fails *only* the watcher invocation and delegates everything else to
# the real awk, so this isolates a dead watcher from a host with no awk at all —
# and lets the same shell go on to check that the free-space backstop takes over.
tests_run=$((tests_run + 1))
broken_dir="$stub_dir/broken-watcher"
mkdir -p "$broken_dir"
real_awk="$(command -v awk)"
cat >"$broken_dir/awk" <<STUB
#!/usr/bin/env bash
set -uo pipefail
# The watcher is the only awk call carrying \`-v pat=…\`; free_disk_gib's df
# parsing has no such argument and must keep working.
for arg in "\$@"; do
  # Exit 2, awk's own error status — deliberately not the hit status 3.
  [[ "\$arg" == pat=* ]] && exit 2
done
exec "${real_awk}" "\$@"
STUB
chmod +x "$broken_dir/awk"
printf '#!/usr/bin/env bash\necho "ld: write() failed, errno=28"; exit 101\n' >"$broken_dir/make"
chmod +x "$broken_dir/make"

broken_output="$(env "PATH=$broken_dir:$stub_dir:$PATH" SIGNOFF_DISK_WATCH=1 \
  STUB_FREE_KB="$(gib_to_kb 1)" \
  bash -c 'source "$1"
    if run_make_step some-target; then step_rc=0; else step_rc=$?; fi
    echo "RC=${step_rc}"
    echo "VERDICT=${SIGNOFF_DISK_HIT:+yes}"
    echo "ARMED=${SIGNOFF_DISK_WATCH:+yes}"
    echo "KIND=$(failure_kind "$step_rc")"' _ "$subject" 2>&1)"

if [[ "$broken_output" != *"RC=101"* ]]; then
  fail_test "a dead watcher still reports make's own status: expected RC=101, got '${broken_output}'"
elif [[ "$broken_output" == *"VERDICT=yes"* ]]; then
  fail_test "a dead watcher must not be read as an out-of-disk hit: '${broken_output}'"
elif [[ "$broken_output" == *"ARMED=yes"* ]]; then
  fail_test "a dead watcher must disarm the watch, not leave it asserting 'not disk': '${broken_output}'"
elif [[ "$broken_output" != *"watcher exited 2"* ]]; then
  fail_test "a dead watcher is reported, not silent: expected 'watcher exited 2', got '${broken_output}'"
elif [[ "$broken_output" != *"KIND=disk"* ]]; then
  fail_test "with the watch disarmed, a near-empty volume must classify as disk: '${broken_output}'"
else
  echo "  ok: a watcher that died disarms the watch and lets free space classify"
fi

# The case above asserts make's status survives a dead watcher, but its stub
# make writes a single short line, so whether make finishes writing before the
# watcher closes the pipe is a race — it reported 141 (SIGPIPE) in roughly one
# run in fifteen (#12734). The race was the test's, the loss was not: a watcher
# placed downstream of make and exiting at once takes make's status with it,
# and the more the step writes, the likelier that is. So this case pins the
# same guarantee under a make that keeps writing, where the old ordering fails
# every time rather than occasionally.
tests_run=$((tests_run + 1))
chatty_dir="$stub_dir/chatty-writer"
mkdir -p "$chatty_dir"
cat >"$chatty_dir/awk" <<STUB
#!/usr/bin/env bash
set -uo pipefail
for arg in "\$@"; do
  [[ "\$arg" == pat=* ]] && exit 2
done
exec "${real_awk}" "\$@"
STUB
chmod +x "$chatty_dir/awk"
# Enough output that a closed reader is certain to be noticed, and an explicit
# status afterwards so anything other than 101 means make never got to return.
cat >"$chatty_dir/make" <<'STUB'
#!/usr/bin/env bash
set -uo pipefail
for i in $(seq 1 2000); do
  echo "compiling crate number ${i} with a line long enough to fill a pipe buffer"
done
exit 101
STUB
chmod +x "$chatty_dir/make"

chatty_output="$(env "PATH=$chatty_dir:$stub_dir:$PATH" SIGNOFF_DISK_WATCH=1 \
  STUB_FREE_KB="$(gib_to_kb 200)" \
  bash -c 'source "$1"
    if run_make_step some-target >/dev/null; then step_rc=0; else step_rc=$?; fi
    echo "RC=${step_rc}"
    echo "ARMED=${SIGNOFF_DISK_WATCH:+yes}"' _ "$subject" 2>&1)"

if [[ "$chatty_output" == *"RC=141"* ]]; then
  fail_test "a watcher that cannot run must not cost make its status to SIGPIPE: '${chatty_output}'"
elif [[ "$chatty_output" != *"RC=101"* ]]; then
  fail_test "a chatty step under a dead watcher still reports make's own status: expected RC=101, got '${chatty_output}'"
elif [[ "$chatty_output" == *"ARMED=yes"* ]]; then
  fail_test "a watcher that never ran must leave the watch disarmed: '${chatty_output}'"
else
  echo "  ok: a step that keeps writing still reports its own status when the watcher cannot run"
fi
rm -rf "$chatty_dir"
rm -rf "$broken_dir"

echo "failure_kind"
# The regression: run 30831204417 passed 8809 tests, then died at the linker
# with errno=28 and reported as a plain check failure. run_checks exits non-zero
# for that (not the preflight code), so the classification has to come from what
# the build said, or from the volume.
assert_failure_kind "calls a failure on a near-empty volume a disk failure" 101 "disk" \
  STUB_FREE_KB="$(gib_to_kb 1)"
# The authoritative signal, and the one that matters most: the volume can look
# healthy again by the time we measure it, because cargo unlinks the partial
# binaries it was writing on its way out. What the build *said* still stands.
assert_failure_kind "trusts what the build said over free space measured after it" 101 "disk" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "a watch that saw no ENOSPC does not itself imply a disk failure" 101 "checks" \
  SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A watched run's verdict is final in BOTH directions. On a shared pool another
# run can drag the volume under any threshold while this branch fails for its
# own reasons; calling that "infrastructure" tells the author to re-dispatch a
# branch that will just fail again.
assert_failure_kind "a watched build that did not hit ENOSPC stays a check failure on an empty volume" 101 "checks" \
  SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 1)"
# ...and free space is still consulted when nothing watched, which is how a
# local run gets any classification at all.
assert_failure_kind "falls back to free space when nothing watched the build" 101 "disk" \
  STUB_FREE_KB="$(gib_to_kb 1)"
# A hit with no armed watch is not a watch: only a run that armed the watch can
# have produced the flag, so an inherited one must not classify on its own.
assert_failure_kind "a hit without an armed watch falls back to free space" 101 "checks" \
  SIGNOFF_DISK_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "calls the preflight's own refusal a disk failure" 70 "disk" \
  STUB_FREE_KB="$(gib_to_kb 60)"

# The third way to reach "the checks reached no verdict": the branch's Makefile
# had no rule for a target the gate invokes, so nothing was compiled at all.
# It has to stay distinct from "checks" — a verdict worded like a lint denial is
# what sent authors to read a 14k-line log of passing tests (#12813).
assert_failure_kind "calls a missing make target its own kind, not a check failure" 71 "missing-target" \
  STUB_FREE_KB="$(gib_to_kb 200)"
# The preflight refused before anything ran, so no later reading may overrule
# it — neither a volume that happens to be empty nor a stale cache flag.
assert_failure_kind "keeps a missing make target distinct on a near-empty volume" 71 "missing-target" \
  STUB_FREE_KB="$(gib_to_kb 1)"
assert_failure_kind "keeps a missing make target distinct with a cache hit recorded" 71 "missing-target" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# ...and it must not swallow a genuinely signalled run, which is decided first.
assert_failure_kind "a signalled run stays signalled, not a missing target" 143 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 200)"

# The fourth way, and the newest: the lockfile preflight refused to start because
# Cargo.lock no longer describes the manifests. Same requirement as
# missing-target — it must stay distinct from "checks", or the status reads as a
# lint denial for a run that compiled nothing at all.
assert_failure_kind "calls a stale lockfile its own kind, not a check failure" 72 "stale-lockfile" \
  STUB_FREE_KB="$(gib_to_kb 200)"
# The preflight refused before anything ran, so no later reading may overrule it.
assert_failure_kind "keeps a stale lockfile distinct on a near-empty volume" 72 "stale-lockfile" \
  STUB_FREE_KB="$(gib_to_kb 1)"
assert_failure_kind "keeps a stale lockfile distinct with a cache hit recorded" 72 "stale-lockfile" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# ...and it must not swallow a genuinely signalled run, which is decided first.
assert_failure_kind "a signalled run stays signalled, not a stale lockfile" 72 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# The fifth way, and the only one that follows a suite that *passed*: the
# post-check found the checks had rewritten Cargo.lock. It must not share
# stale-lockfile's status, because that kind publishes "the checks did not run"
# — false here, and the reason this distinction exists at all.
assert_failure_kind "calls a rewritten lockfile its own kind, not a stale one" 73 \
  "rewritten-lockfile" STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "keeps a rewritten lockfile distinct from a check failure" 73 \
  "rewritten-lockfile" STUB_FREE_KB="$(gib_to_kb 200)"
# The post-check read the file itself, so no later reading may overrule it —
# including a watched build's, which by definition ran and passed here.
assert_failure_kind "keeps a rewritten lockfile distinct on a near-empty volume" 73 \
  "rewritten-lockfile" STUB_FREE_KB="$(gib_to_kb 1)"
assert_failure_kind "keeps a rewritten lockfile distinct with a cache hit recorded" 73 \
  "rewritten-lockfile" SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# ...and, as for every other named cause, "no verdict" still outranks it.
assert_failure_kind "a signalled run stays signalled, not a rewritten lockfile" 73 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A step budget that expires is never delivered as a signal: the runner reaps the
# step's `make` first and this script last, so the script sees a small failing
# status with no signal recorded, and only the clock can tell that from a
# failing recipe (#13843). The deadline the workflow declares is threaded in,
# and a run that ends within the grace of it is signalled. The elapsed values
# are the ones dying runs reported against the 353-minute (21180 s) budget.
assert_failure_kind_at "calls a run that ended at its step budget signalled" 101 21203 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The script's clock starts a few seconds into the step, so the elapsed it reads
# when the kill lands can be short of the budget by about that much.
assert_failure_kind_at "sees an expiry the clock reads as just short of the budget" 101 21170 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "sees an expiry whose teardown ran well past the budget" 101 21225 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The grace is a boundary, not a band around the budget: it opens exactly one
# grace before the budget and never closes, since a run that outlives its
# budget is still a run nothing judged.
assert_failure_kind_at "the grace opens exactly one grace before the budget" 101 21060 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "a failure one second before the grace is still the branch's" 101 21059 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "a failure early in the run is still the branch's under a budget" 101 7200 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "a grace of zero fires at the budget itself and not before" 101 21180 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_STEP_BUDGET_GRACE_SECONDS=0 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "a grace of zero leaves the second before the budget to the branch" 101 21179 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_STEP_BUDGET_GRACE_SECONDS=0 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# No budget — a local run — leaves the clock out of it entirely, however long
# the checks took.
assert_failure_kind_at "no configured budget leaves the clock out of the classification" 101 21225 "checks" \
  SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A budget that is not a whole number of minutes must be inert rather than turn
# every failure into an expiry; the same for the grace, and for an elapsed the
# caller did not pass.
assert_failure_kind_at "a malformed budget is inert, not an expiry" 101 21225 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=soon SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "a malformed grace is inert, not an expiry" 101 21225 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_STEP_BUDGET_GRACE_SECONDS=2m SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# Two shapes `^[0-9]+$` would admit and bash's arithmetic would misread: a
# leading zero is octal there (`0353` is 235 minutes, a budget that fires two
# hours early) and a value past 2^63 wraps negative (every failure an expiry).
# 14100 s is exactly where the octal reading would fire.
assert_failure_kind_at "a leading-zero budget is read in base 10, not as octal" 101 14100 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=0353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "an overlong budget is inert, not an expiry" 101 1 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=9223372036854775807 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "an overlong grace is inert, not an expiry" 101 1 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_STEP_BUDGET_GRACE_SECONDS=99999999999999999999 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "a budget with no elapsed to read is inert" 101 "checks" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# "No verdict" outranks naming a cause, exactly as a recorded signal does: a
# teardown that reaps a compiler subprocess first leaves the crash signature
# behind, and that, the disk hit and the preflight's refusal are each no more a
# verdict on the branch than the expiry is.
assert_failure_kind_at "an expiry outranks a crashed compiler subprocess the teardown reaped" 101 21203 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "an expiry outranks a disk hit" 101 21203 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind_at "an expiry outranks the disk preflight's refusal" 70 21203 "signalled" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 STUB_FREE_KB="$(gib_to_kb 60)"
# The other direction matters just as much: a real defect on a tight disk must
# not be excused as infrastructure, or a broken branch signs off as "re-dispatch
# me". 10 GiB is under the 25 GiB preflight floor and well over the critical bar.
assert_failure_kind "calls a failure on a tight but workable volume a check failure" 101 "checks" \
  STUB_FREE_KB="$(gib_to_kb 10)"
assert_failure_kind "calls a failure on a roomy volume a check failure" 101 "checks" \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "calls a failure with unknown free space a check failure" 101 "checks" \
  STUB_DF_RC=1

# The unloadable-artifact kind: the watch was armed, the artifact signature went
# past, and neither of the two upstream causes did. Distinct from "checks" for
# the same reason as the kinds above — nothing about the branch was judged.
assert_failure_kind "calls an unloadable test binary its own kind, not a check failure" 104 "corrupt-artifact" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The two causes that can produce a short artifact outrank naming the symptom,
# because each carries a different remedy.
assert_failure_kind "reports disk when the volume filled and the artifact was short" 104 "disk" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "reports cache when the cache was unreachable too" 104 "cache" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# ...and a signalled run still outranks all of them: it reached no verdict at all.
assert_failure_kind "a signalled run stays signalled, not an unloadable artifact" 143 "signalled" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# An artifact flag inherited from the environment with nothing watching is not a
# reading anyone took: with the watch disarmed, classification falls back to free
# space exactly as on a local run.
assert_failure_kind "ignores an artifact flag when nothing watched the build" 104 "checks" \
  SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"

# The crashed-toolchain kind: the watch was armed, the linker reported a signal
# and cargo stopped there, and none of the three causes above went past. Distinct
# from "checks" for the same reason as every kind above — nothing about the
# branch was judged (#13614).
assert_failure_kind "calls a compiler subprocess that died of a signal its own kind, not a check failure" 101 "toolchain-crash" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The three named causes outrank the symptom, because each carries its own remedy.
assert_failure_kind "reports disk when the volume filled and the linker died" 101 "disk" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "reports cache when the cache was unreachable and the linker died" 101 "cache" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "reports the unloadable artifact over the crash when both were recorded" 104 "corrupt-artifact" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# ...and a signalled run still outranks it: it reached no verdict at all.
assert_failure_kind "a signalled run stays signalled, not a crashed toolchain" 143 "signalled" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A crash flag inherited from the environment with nothing watching is not a
# reading anyone took, exactly as for the artifact flag above.
assert_failure_kind "ignores a crash flag when nothing watched the build" 101 "checks" \
  SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"

# The cache verdict, same shape as the disk one: authoritative when the watch was
# armed, and worth nothing without it.
assert_failure_kind "calls an unreachable compiler cache an infrastructure failure" 101 "cache" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# Disk outranks cache: an out-of-disk volume can break sccache's storage, and
# "reclaim space" is then the remedy that fixes both.
assert_failure_kind "prefers the disk verdict when the build reported both" 101 "disk" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A cache hit with no armed watch is not a reading, exactly as for disk — and
# there is no after-the-fact backstop for the cache, so it falls through to the
# free-space one and lands on the branch.
assert_failure_kind "a cache hit without an armed watch does not classify" 101 "checks" \
  SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The preflight's own refusal is about disk and must not be recoloured by an
# inherited cache flag.
assert_failure_kind "the preflight refusal stays a disk failure with a cache flag set" 70 "disk" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 60)"
# A signalled run reached no verdict at all, which is a different statement from
# either disk kind: both of those describe a `make` that returned. The statuses
# here are what bash reports for a killed foreground child — 128+N — which is how
# a `Sign off` step whose 353-minute budget expires reads (#12518).
assert_failure_kind "calls a SIGTERM'd run signalled, not a check failure" 143 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "calls an interrupted run signalled" 130 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "calls a SIGKILL'd run signalled" 137 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "treats 128 itself as signalled" 128 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 200)"
# "Signalled" must win over the disk backstop. A budget that expires while the
# volume happens to be tight is still a run that judged nothing, and telling the
# author it was disk sends them to reclaim space that was never the problem.
assert_failure_kind "keeps a signalled run signalled on a near-empty volume" 143 "signalled" \
  STUB_FREE_KB="$(gib_to_kb 1)"
# And over the cache verdict, for the same reason: a run that was killed judged
# nothing, whatever the build had printed about sccache before it died.
assert_failure_kind "keeps a signalled run signalled with a cache hit recorded" 143 "signalled" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The boundary in the other direction is the one that protects real verdicts: 2
# is what make exits when a recipe fails, and 101 is cargo's own. Neither may be
# excused as "nothing ran".
assert_failure_kind "leaves make's own recipe failure a check failure" 2 "checks" \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "leaves status 127 a check failure" 127 "checks" \
  STUB_FREE_KB="$(gib_to_kb 200)"

# 128+N is a sufficient test for "signalled", not a necessary one. Cancelling a
# job signals the whole process group; when make handles that and exits with a
# small status of its own, the status alone is indistinguishable from the
# recipe failure directly above — and reading it as one published
# `signoff=failure` about a branch nothing judged (#12710). The recorded signal
# is what tells the two apart, so these cases pair with that one by design:
# same status, opposite verdict, and the flag is the only difference.
assert_failure_kind "calls a signalled run signalled even when make exited 2" 2 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_failure_kind "calls a signalled run signalled on cargo's own status" 101 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"
# "Reached no verdict" outranks naming a cause, so the recorded signal wins over
# both disk signals — the free-space backstop and the preflight's own refusal.
# A run signalled during the preflight judged nothing either, and sending its
# author to reclaim space describes a problem it did not have.
assert_failure_kind "keeps a signalled run signalled on a near-empty volume, whatever make returned" 2 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 1)"
assert_failure_kind "keeps a signalled run signalled over the preflight's refusal" 70 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 1)"
# An armed watch that saw no ENOSPC line is the strongest "this was the branch"
# signal the script has, and it must still not overrule "nothing judged it".
assert_failure_kind "keeps a signalled run signalled under an armed watch" 2 "signalled" \
  SIGNOFF_SIGNALLED=1 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
# Status 0 included, and it is the case that matters most. A trapping recipe can
# end the checks early and still return 0, which reads as a clean pass — so this
# is the classification behind cmd_signoff's refusal to publish a `success` a
# signalled run did not earn. Every other case here withholds a `failure`; this
# one withholds the verdict that would let an unjudged branch merge.
assert_failure_kind "calls a signalled run signalled even when make exited 0" 0 "signalled" \
  SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# The flag has to come from somewhere, and a classification test can only show
# that the reading is right once it is set. This is the other half: arm the
# handler the way the verify path does, signal the process the way a cancelled
# job does, and let a child that traps the signal return a small status — the
# exact shape run 31144830314 died in. Asserts on failure_kind's answer rather
# than on the variable, so it fails if either the trap or the reading regresses.

# Stands in for a `make` caught by a cancellation. Signals its parent the way a
# process-group kill reaches every member, then handles its own signal and exits
# 2 — so the status the caller sees carries no trace of a signal at all.
cat >"$stub_dir/trapping_make" <<'STUB'
#!/usr/bin/env bash
set -uo pipefail
trap 'exit 2' TERM
kill -TERM "$PPID" 2>/dev/null
kill -TERM $$ 2>/dev/null
# Only reached if neither signal was delivered, which is the test failing.
sleep 5
exit 0
STUB
chmod +x "$stub_dir/trapping_make"

tests_run=$((tests_run + 1))
signalled_result="$(call_subject '
    watch_for_signals
    # `set +e` around the call and back, exactly as the verify path captures
    # run_checks: an `if` would disable set -e for the whole condition.
    set +e
    trapping_make
    status=$?
    set -e
    echo "STATUS=${status} KIND=$(failure_kind "$status")"' \
  STUB_FREE_KB="$(gib_to_kb 200)")"
signalled_output="${signalled_result#*|}"
if [[ "$signalled_output" != *"STATUS=2"* ]]; then
  fail_test "the signal test did not reproduce a trapped-and-returned status: '${signalled_output}'"
elif [[ "$signalled_output" != *"KIND=signalled"* ]]; then
  fail_test "a signalled run whose make exited 2 must classify as signalled: '${signalled_output}'"
else
  echo "  ok: the armed handler makes a trapped-and-returned status read as signalled"
fi

# The mirror image, and the reason the handler is armed on the verify path only:
# with no signal, the same status must still be the branch's failure. Without
# this, a handler that set the flag unconditionally would pass everything above.
assert_failure_kind "an unsignalled run with the same status is still a check failure" 2 "checks" \
  STUB_FREE_KB="$(gib_to_kb 200)"

# A cancellation does not have to signal the run at all. The runner can end the
# `Sign off` step by stopping the step's shell alone; the run and its build go
# on until the job is torn down, a compiler is reaped first, and `make` returns
# a small status with no signal anywhere near this script. That status is the
# teardown's work and not the branch's, and reading it as a check failure
# published `signoff=failure` over a `success` another run had just earned,
# seconds after the correction step had looked at the commit and left it alone.
#
# The two stubs below stage it with real processes, so what is read is a real
# orphan and not a variable set to look like one, and they drive the sign-off
# command itself, so what is asserted is what the run publishes.

# Stands in for the run: the sign-off command with the network and the build
# replaced. Every status it would post is recorded by its state, and the checks
# return MAKE_STATUS, after the shell that started the run is gone when
# WAIT_UNTIL_ORPHANED is set: a `make` whose compiler the teardown reaped. The
# result starts with what the run itself saw when its checks returned,
# "orphaned" or "attached", read apart from the function under test, so a case
# cannot pass without having been in the state it names.
cat >"$stub_dir/outliving_run" <<'STUB'
#!/usr/bin/env bash
# shellcheck disable=SC1090  # The subject's path comes from the environment.
source "$SUBJECT"
echo "$$" >"${RESULT}.pid"
(
  parent_now() {
    local parent
    if [[ -r "/proc/$$/stat" ]]; then
      parent="$(<"/proc/$$/stat")"
      parent="${parent##*) }"
      read -r _ parent _ <<<"$parent"
    else
      parent="$(ps -o ppid= -p "$$")"
    fi
    echo "${parent//[[:space:]]/}"
  }
  require_tools() { :; }
  current_revision() { echo HEAD; }
  revision_sha() { echo 0123456789abcdef0123456789abcdef01234567; }
  repo_slug() { echo owner/repo; }
  append_step_summary() { :; }
  refresh_attestation_check() { :; }
  post_pending_status() { echo pending >>"${RESULT}.posted"; }
  post_failure_status() { echo failure >>"${RESULT}.posted"; }
  post_commit_status() { echo "$3" >>"${RESULT}.posted"; }
  run_checks() {
    if [[ -n "${WAIT_UNTIL_ORPHANED:-}" ]]; then
      # Bounded: a run that is never orphaned returns anyway, reports
      # "attached", and fails its case on that word.
      for _ in $(seq 400); do
        [[ "$(parent_now)" != "$PPID" ]] && break
        sleep 0.05
      done
    fi
    if [[ "$(parent_now)" != "$PPID" ]]; then
      echo orphaned >"${RESULT}.state"
    else
      echo attached >"${RESULT}.state"
    fi
    return "$MAKE_STATUS"
  }
  if [[ -n "${PARENT_READ_ONCE:-}" ]]; then
    # The process table answers once and then not again, as it may while the
    # job's teardown is reaping processes. A file keeps the count, because the
    # classification reads from a command substitution.
    eval "real_$(declare -f parent_pid_of)"
    parent_pid_of() {
      [[ ! -e "${RESULT}.read" ]] || return 1
      : >"${RESULT}.read"
      real_parent_pid_of "$@"
    }
  fi
  cmd_signoff -f
) >/dev/null 2>&1 || true   # a refused verdict exits non-zero; the record is the result
: >>"${RESULT}.posted"
printf '%s: %s\n' "$(cat "${RESULT}.state" 2>/dev/null || echo unknown)" \
  "$(tr '\n' ' ' <"${RESULT}.posted" | sed 's/ $//')" >"${RESULT}.done"
mv "${RESULT}.done" "$RESULT"
STUB
chmod +x "$stub_dir/outliving_run"

# Stands in for the `Sign off` step's shell: starts the run and waits on it.
cat >"$stub_dir/step_shell" <<'STUB'
#!/usr/bin/env bash
"$STUB_DIR/outliving_run" &
wait
STUB
chmod +x "$stub_dir/step_shell"

# Runs the stand-in run under a stand-in step shell and compares what the run
# saw and the states it published, in order. "stopped" ends the step's shell
# once the run is up, and only that shell, as a cancelled step ends; "running"
# leaves it. Each case has its own result files, and its two processes are
# gone before the next one starts, so no case can read another's result.
assert_published_under_step() {
  local name="$1" step="$2" make_status="$3" want="$4"
  shift 4
  tests_run=$((tests_run + 1))

  local result="$stub_dir/outliving_result.${tests_run}" step_pid run_pid output="no result within 20s"
  env "PATH=$stub_dir:$PATH" SUBJECT="$subject" STUB_DIR="$stub_dir" RESULT="$result" \
    MAKE_STATUS="$make_status" SIGNOFF_ACTOR=someone "$@" \
    "$stub_dir/step_shell" >/dev/null 2>&1 &
  step_pid=$!
  # Not a job of this shell any more, so stopping it is not reported.
  disown "$step_pid"
  if [[ "$step" == "stopped" ]]; then
    # Only once the run has started and recorded who started it.
    for _ in $(seq 400); do
      [[ -s "${result}.pid" ]] && break
      sleep 0.05
    done
    kill -TERM "$step_pid" 2>/dev/null
  fi
  for _ in $(seq 400); do
    [[ -e "$result" ]] && break
    sleep 0.05
  done
  [[ -e "$result" ]] && output="$(cat "$result")"
  run_pid="$(cat "${result}.pid" 2>/dev/null || true)"
  kill -KILL "$step_pid" ${run_pid:+"$run_pid"} 2>/dev/null || true

  if [[ "$output" != "$want" ]]; then
    fail_test "$name: expected '${want}', got '${output}'"
    return
  fi
  echo "  ok: $name"
}

# `pending` is what the run posts on its way in; nothing after it is the point.
assert_published_under_step "a remote run whose step was stopped publishes no failure, though make exited 2" \
  stopped 2 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_published_under_step "a remote run whose step was stopped publishes no failure on cargo's own status" \
  stopped 101 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"
# Status 0 included, for the reason the recorded signal includes it: the checks
# may have been ended early, and a `success` would clear a branch nothing judged.
assert_published_under_step "a remote run whose step was stopped publishes no success either, though make exited 0" \
  stopped 0 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"
# One reading decides, and it holds. On status 0 the command reads the step's
# absence and the classification reads it again; a second reading that could
# not see the process table would otherwise fall through to a check failure,
# about checks that returned 0.
assert_published_under_step "a remote run whose step was stopped stays without a verdict when the process table stops answering" \
  stopped 0 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 PARENT_READ_ONCE=1 STUB_FREE_KB="$(gib_to_kb 200)"
# "Reached no verdict" outranks naming a cause here as well: the statuses the
# preflights and the lockfile post-check own are read after the step's absence,
# so a run that was cut short does not publish their named failures either. 73
# is the one that follows a passing suite.
assert_published_under_step "a remote run whose step was stopped publishes no out-of-disk failure" \
  stopped 70 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 1)"
assert_published_under_step "a remote run whose step was stopped publishes no rewritten-lockfile failure" \
  stopped 73 "orphaned: pending" \
  SIGNOFF_REMOTE_RUN=1 WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The mirror images. With the step still there, the same statuses are the
# branch's own and are published; a reading that always said "gone" would pass
# everything above.
assert_published_under_step "a remote run whose step is still running publishes its check failure" \
  running 2 "attached: pending failure" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_published_under_step "a remote run whose step is still running publishes its pass" \
  running 0 "attached: pending success" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A local run that outlives the terminal it was started from is still its
# developer's run: nothing cancelled it, and its verdict stands.
assert_published_under_step "a local run that outlives its launcher publishes its check failure" \
  stopped 2 "orphaned: failure" \
  WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_published_under_step "a local run that outlives its launcher publishes its pass" \
  stopped 0 "orphaned: success" \
  WAIT_UNTIL_ORPHANED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# A parent that cannot be read is not a parent that is gone: a failed or
# malformed reading must not turn every failure of a remote run into "no
# verdict", and it says so where a remote run's log keeps it. No process has
# this pid, so nothing answers for it.
tests_run=$((tests_run + 1))
unread_result="$(call_subject 'if launcher_gone 999999999 1; then echo gone; else echo there; fi' \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_DEBUG=1)"
if [[ "$unread_result" != "0|debug: could not read the parent of process 999999999 (started by '1'), so whether the step that started this run has ended is unknown — taking it as still running"$'\n'"there" ]]; then
  fail_test "a run whose parent cannot be read must say so and not be taken for one whose step ended: '${unread_result}'"
else
  echo "  ok: a parent that cannot be read is not a step that ended, and the run says so"
fi
tests_run=$((tests_run + 1))
malformed_result="$(call_subject 'if launcher_gone "$$" not-a-pid; then echo gone; else echo there; fi' \
  SIGNOFF_REMOTE_RUN=1)"
if [[ "$malformed_result" != "0|there" ]]; then
  fail_test "a launcher that is not a pid must not be taken for a step that ended: '${malformed_result}'"
else
  echo "  ok: a launcher that is not a pid is not a step that ended"
fi
# The launcher is read from the shell. A value in the environment names some
# other process, and trusting it would make a live remote run publish nothing.
tests_run=$((tests_run + 1))
inherited_result="$(call_subject 'if launcher_gone; then echo gone; else echo there; fi' \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_LAUNCHER_PID=1)"
if [[ "$inherited_result" != "0|there" ]]; then
  fail_test "a launcher named in the environment must be ignored: '${inherited_result}'"
else
  echo "  ok: a launcher named in the environment is ignored"
fi
# And the reading itself, on this platform's own process table: this shell's
# parent is the shell that started it.
tests_run=$((tests_run + 1))
parent_result="$(call_subject 'echo "$(parent_pid_of "$$") $PPID"')"
if [[ ! "$parent_result" =~ ^0\|([0-9]+)\ ([0-9]+)$ || "${BASH_REMATCH[1]}" != "${BASH_REMATCH[2]}" ]]; then
  fail_test "parent_pid_of must report the shell that started the process: '${parent_result}'"
else
  echo "  ok: parent_pid_of reports the shell that started the process"
fi
# The reading compares the run's parent with the process that started it, so it
# holds only while the `Sign off` step starts the script directly: the step's own
# shell is then that process, and it ends when the step does. Anything between
# the two (timeout, env, a pipeline, a subshell) would be the parent instead and
# would outlive the step along with the script, and the reading would never find
# the step ended.
tests_run=$((tests_run + 1))
signoff_step_run="$(awk '
  /^      - name: Sign off$/ { in_step = 1; next }
  in_step && /^      - name: / { exit }
  in_step && /^        run:/ { sub(/^        run: */, ""); print; exit }
' "$lock_repo_root/.github/workflows/signoff.yml")"
if [[ "$signoff_step_run" == ".trusted-ci/signoff -f" ]]; then
  echo "  ok: the Sign off step of signoff.yml starts the script directly"
else
  fail_test "the Sign off step of signoff.yml must run '.trusted-ci/signoff -f' with nothing around it, or a run that outlives its step is not recognised: found '${signoff_step_run}'"
fi

echo
echo "describe_check_failure"
# Asserts what a failed run publishes. An empty SIGNOFF_FAILURE_STATUS_DESC is
# the contract for "publish no verdict", so it is checked as a value, not as an
# accident of an unset variable.
assert_describe() {
  local name="$1" check_status="$2" want_desc="$3" want_message="$4"
  shift 4
  tests_run=$((tests_run + 1))

  # The status is interpolated into the snippet, as assert_failure_kind does:
  # call_subject's trailing arguments are environment assignments for `env`, so
  # there is no positional left to pass it through.
  local result rc output
  result="$(call_subject \
    "describe_check_failure ${check_status} 21195 someone
     printf 'DESC[%s]\nMSG[%s]\nSUM[%s]\n' \
       \"\$SIGNOFF_FAILURE_STATUS_DESC\" \"\$SIGNOFF_FAILURE_MESSAGE\" \"\$SIGNOFF_FAILURE_SUMMARY\"" \
    "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne 0 ]]; then
    fail_test "$name: expected exit 0, got ${rc} (output: ${output})"
    return
  fi
  if [[ "$output" != *"DESC[${want_desc}]"* ]]; then
    fail_test "$name: expected description '${want_desc}', got: ${output}"
    return
  fi
  if [[ "$output" != *"${want_message}"* ]]; then
    fail_test "$name: expected '${want_message}' in the output, got: ${output}"
    return
  fi
  echo "  ok: $name"
}

# What a verdict must *not* say. The two lockfile kinds are distinguished by
# exactly this: sharing a status made the post-check publish the preflight's
# "the checks did not run", so a positive assertion on the new wording would not
# have caught the bug — only an assertion that the old wording is absent does.
assert_describe_lacks() {
  local name="$1" check_status="$2" forbidden="$3"
  shift 3
  tests_run=$((tests_run + 1))

  local result rc output
  result="$(call_subject \
    "describe_check_failure ${check_status} 21195 someone
     printf 'DESC[%s]\nMSG[%s]\nSUM[%s]\n' \
       \"\$SIGNOFF_FAILURE_STATUS_DESC\" \"\$SIGNOFF_FAILURE_MESSAGE\" \"\$SIGNOFF_FAILURE_SUMMARY\"" \
    "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne 0 ]]; then
    fail_test "$name: expected exit 0, got ${rc} (output: ${output})"
    return
  fi
  if [[ "$output" == *"${forbidden}"* ]]; then
    fail_test "$name: verdict must not contain '${forbidden}', got: ${output}"
    return
  fi
  echo "  ok: $name"
}

# The regression, stated as the contract: run 30942941645 on PR #12448 timed out
# with the suite still passing, and published "Sign-off checks failed after
# 21195s" — a code failure that had not happened, on top of a `signoff=success`
# posted seven hours earlier. Publishing nothing is what makes both impossible.
assert_describe "publishes no verdict for a signalled run" 143 "" \
  "the checks reached no verdict" STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "says the run was signalled rather than that checks failed" 143 "" \
  "was signalled after 21195s" STUB_FREE_KB="$(gib_to_kb 200)"
# The two kinds that *did* reach a verdict still publish one. Without these, the
# guard above could silence every failure and the tests would not notice.
assert_describe "still publishes the out-of-disk verdict" 101 \
  "Runner out of disk after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "ran out of disk" SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "still publishes the unreachable-cache verdict" 101 \
  "Compiler cache unreachable after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "sccache could not reach its storage" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# An unloadable test binary has to say so in the commit status itself: that
# description is all most readers see, and worded as a check failure it is
# indistinguishable from a test that genuinely failed. It also has to name the
# remedy, since the reader who needs it is not going to open the log.
assert_describe "says an unloadable test binary could not complete, not that checks failed" 104 \
  "Test binary would not load after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "the checks did not complete" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "tells the author to re-dispatch rather than to read the log" 104 \
  "Test binary would not load after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "re-dispatch" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A compiler subprocess that died of a signal has to say so in the commit status
# too, and name the remedy: run 33041791988 published "Sign-off checks failed
# after 5975s" for a crash on a crate the branch never touched (#13614). The
# status names the class, not the tool, because the driver's signature does not
# distinguish its frontend from the linker.
assert_describe "says a crashed compiler subprocess could not complete, not that checks failed" 101 \
  "Compiler subprocess crashed after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "the checks did not complete" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_lacks "does not call a crashed compiler subprocess a check failure" 101 \
  "checks failed" \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The budget expiry publishes nothing, like the signal it stands in for: either
# verdict it could otherwise reach — "Sign-off checks failed" or, when the
# teardown reaped a compiler first, "Compiler subprocess crashed" — would
# disqualify a commit nothing judged (#13843). The 21195 s every describe case
# runs at is inside the 353-minute budget's grace.
assert_describe "publishes no verdict when the step budget expired without a signal" 101 "" \
  "the checks reached no verdict" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_lacks "does not call a budget expiry a check failure" 101 \
  "checks failed" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_lacks "does not call a budget expiry a crashed compiler subprocess" 101 \
  "Compiler subprocess crashed" \
  SIGNOFF_STEP_BUDGET_MINUTES=353 SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# A budget the run did not reach changes nothing: 358 minutes puts 21195 s
# outside the grace, so the crash verdict is published as before.
assert_describe "still publishes the crash verdict for a run that did not reach its budget" 101 \
  "Compiler subprocess crashed after 21195s — checks did not complete, re-dispatch (triggered by someone)" \
  "the checks did not complete" \
  SIGNOFF_STEP_BUDGET_MINUTES=358 SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# What a verdict must still say once GitHub is done with the line.
#
# post_commit_status cuts the description at STATUS_DESC_MAX_CHARS and the
# attribution suffix is last, so an over-long verdict does not lose the detail
# — it loses the name of whoever triggered it, mid-word. Asserted as a
# property rather than against a copy of the text, so rewording an arm cannot
# pass this by accident, and driven through describe_check_failure so it
# measures what the run will publish.
#
# The cap comes from the subject rather than a literal here: a second copy of
# the number is a guard that can agree with itself while the real cut still
# truncates. The length likewise comes from the subject, which is the shell
# that performs the cut — with no locale set that counts bytes, two or three
# more than the characters GitHub counts, so this errs strict and never lax.
# DESCRIBE_SETUP, when set, is shell run after sourcing the subject and before
# the verdict: sourcing resets the pull request's base to trunk, so a verdict
# worded for another base has to set it there. DESCRIBE_EXPECT, when set, is
# text the verdict must carry, so a setup that did not take fails rather than
# measuring trunk's wording.
assert_describe_fits() {
  local name="$1" check_status="$2"
  shift 2
  tests_run=$((tests_run + 1))

  # The longest login GitHub issues. The bug only appears at this boundary:
  # every login that signs off today is a third of it, which is why four arms
  # carried it unnoticed (spiceai/spiceai#14076).
  local login
  login="$(printf "%0${LONGEST_LOGIN_LEN}d" 0 | tr 0 a)"

  local result rc output length cap
  result="$(call_subject \
    "${DESCRIBE_SETUP:-}describe_check_failure ${check_status} 999999 ${login}
     printf 'LEN[%s]\nCAP[%s]\nDESC[%s]\n' \"\${#SIGNOFF_FAILURE_STATUS_DESC}\" \"\$STATUS_DESC_MAX_CHARS\" \"\$SIGNOFF_FAILURE_STATUS_DESC\"" \
    "$@")"
  rc="${result%%|*}"
  output="${result#*|}"

  if [[ "$rc" -ne 0 ]]; then
    fail_test "$name: expected exit 0, got ${rc} (output: ${output})"
    return
  fi
  length="${output#*LEN[}"; length="${length%%]*}"
  cap="${output#*CAP[}"; cap="${cap%%]*}"
  if [[ ! "$length" =~ ^[0-9]+$ || ! "$cap" =~ ^[0-9]+$ ]]; then
    fail_test "$name: the verdict's length or the cap did not parse: '${output}'"
    return
  fi
  if (( length > cap )); then
    fail_test "$name: the verdict is ${length} long against a cap of ${cap}; GitHub cuts it there and the attribution is what is lost: '${output}'"
    return
  fi
  if [[ "$output" != *"(triggered by ${login})"* ]]; then
    fail_test "$name: the verdict must carry the whole login: '${output}'"
    return
  fi
  if [[ -n "${DESCRIBE_EXPECT:-}" && "$output" != *"${DESCRIBE_EXPECT}"* ]]; then
    fail_test "$name: the verdict must say '${DESCRIBE_EXPECT}': '${output}'"
    return
  fi
  # Fitting is not enough: the helper cuts an over-long message at a word
  # boundary, which keeps the verdict inside the cap while silently dropping
  # its tail — the remedy. The verdict at the longest login has to be the
  # short-login verdict with only the login swapped.
  local short
  short="$(call_subject \
    "${DESCRIBE_SETUP:-}describe_check_failure ${check_status} 999999 someone
     printf '%s' \"\$SIGNOFF_FAILURE_STATUS_DESC\"" \
    "$@")"
  short="${short#*|}"
  local desc="${output#*DESC[}"; desc="${desc%]*}"
  if [[ "$desc" != "${short/(triggered by someone)/(triggered by ${login})}" ]]; then
    fail_test "$name: the verdict is cut at the longest login — its message must fit whole: '${desc}' vs '${short}'"
    return
  fi
  echo "  ok: $name"
}
readonly LONGEST_LOGIN_LEN=39

assert_describe_fits "the crash verdict fits a commit status with the longest login GitHub issues" 101 \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_TOOLCHAIN_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
# The same property for every other verdict that names a cause. Four of these
# lost the attribution at the boundary (#14076), and `stale-lockfile` lost it
# for the two logins that actually sign off; none is exempt now.
assert_describe_fits "the out-of-disk verdict fits with the longest login" 101 \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_DISK_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the unreachable-cache verdict fits with the longest login" 101 \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_CACHE_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the unloadable-binary verdict fits with the longest login" 104 \
  SIGNOFF_DISK_WATCH=1 SIGNOFF_ARTIFACT_HIT=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the missing-target verdict fits with the longest login" 71 \
  STUB_FREE_KB="$(gib_to_kb 200)"
# A pull request into a release branch names that branch in the remedy, and a
# base too long to fit beside the longest login gives way to a fixed phrase
# rather than being cut to a bare "merge".
DESCRIBE_SETUP='LINT_BASE_BRANCH=release/1.10; ' DESCRIBE_EXPECT='checks did not run, merge release/1.10 in (' \
  assert_describe_fits "the missing-target verdict on a release base fits with the longest login" 71 \
  STUB_FREE_KB="$(gib_to_kb 200)"
DESCRIBE_SETUP='LINT_BASE_BRANCH=feature-missing-make-target; ' DESCRIBE_EXPECT='checks did not run, merge the base in (' \
  assert_describe_fits "the missing-target verdict on a long base fits with the longest login" 71 \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the stale-lockfile verdict fits with the longest login" 72 \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the rewritten-lockfile verdict fits with the longest login" 73 \
  STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_fits "the generic check-failure verdict fits with the longest login" 101 \
  STUB_FREE_KB="$(gib_to_kb 200)"

# The helper's contract, pinned on its own: a message longer than the budget is
# what gets cut, and the whole attribution survives. Driven with a message that
# cannot fit so the cut is exercised, which no arm does once they all fit.
tests_run=$((tests_run + 1))
long_message="$(printf "%0200d" 0 | tr 0 m)"
long_login="$(printf "%0${LONGEST_LOGIN_LEN}d" 0 | tr 0 a)"
result="$(call_subject \
  "failure_status_desc '${long_message}' '${long_login}'" STUB_FREE_KB="$(gib_to_kb 200)")"
rc="${result%%|*}"
output="${result#*|}"
if [[ "$rc" -ne 0 ]]; then
  fail_test "an over-long verdict: expected exit 0, got ${rc} (output: ${output})"
elif [[ "$output" != *"(triggered by ${long_login})" ]]; then
  fail_test "an over-long verdict must end with the whole attribution: '${output}'"
elif (( ${#output} != 140 )); then
  fail_test "an over-long verdict must be cut to exactly the cap, got ${#output}: '${output}'"
elif [[ "$output" != "mmmm"* ]]; then
  fail_test "an over-long verdict keeps the head of its message: '${output}'"
else
  echo "  ok: an over-long verdict loses the tail of its message, never the attribution"
fi

# The cut lands on a word boundary: a byte-counting locale would otherwise be
# able to leave a partial multi-byte character — the em dash every arm carries
# — at the end of the message, and GitHub rejects a description that is not
# valid UTF-8. The message here puts a three-byte dash right where the slice
# falls, and the whole verdict is measured in bytes so the case is strict.
tests_run=$((tests_run + 1))
worded_message="$(printf 'word %.0s' $(seq 1 16))abc— tail of the message"   # 83 chars, then a three-byte dash straddling the 85-byte budget
result="$(call_subject \
  "failure_status_desc '${worded_message}' '${long_login}'" LC_ALL=C STUB_FREE_KB="$(gib_to_kb 200)")"
rc="${result%%|*}"
output="${result#*|}"
if [[ "$rc" -ne 0 ]]; then
  fail_test "a word-boundary cut: expected exit 0, got ${rc} (output: ${output})"
elif [[ "$output" != *"(triggered by ${long_login})" ]]; then
  fail_test "a word-boundary cut must end with the whole attribution: '${output}'"
elif (( $(printf '%s' "$output" | LC_ALL=C wc -c) > 140 )); then
  fail_test "a word-boundary cut must stay inside the cap in bytes: '${output}'"
elif ! printf '%s' "$output" | iconv -f UTF-8 -t UTF-8 >/dev/null 2>&1; then
  fail_test "a word-boundary cut left a partial multi-byte character behind: '${output}'"
elif [[ "$output" != "word word "* ]]; then
  fail_test "a word-boundary cut keeps the head of its message: '${output}'"
else
  echo "  ok: an over-long verdict is cut at a word boundary, never inside a character"
fi

assert_describe "still publishes a genuine check failure" 101 \
  "Sign-off checks failed after 21195s (triggered by someone)" \
  "sign-off checks failed" STUB_FREE_KB="$(gib_to_kb 200)"
# The published half of #12710, and the one an operator actually reads: a
# cancelled run whose make returned 2 must publish no description at all. The
# case directly above is the same status with no signal recorded and does
# publish one, so this pins the difference to the signal and not to the status.
assert_describe "publishes no verdict when a signalled run's make returned an ordinary status" 2 "" \
  "the checks reached no verdict" SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# A branch that predates a gate target has to say so in the commit status
# itself: that description is all most readers see, and worded as a check
# failure it is indistinguishable from a lint denial. It also has to carry the
# remedy, because the reader who needs it is not going to open the log.
assert_describe "says a missing make target could not run, not that checks failed" 71 \
  "Gate make target missing after 21195s — checks did not run, merge trunk in (triggered by someone)" \
  "the checks did not run" STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "tells the author to merge trunk in" 71 \
  "Gate make target missing after 21195s — checks did not run, merge trunk in (triggered by someone)" \
  "merge trunk in and sign off again" STUB_FREE_KB="$(gib_to_kb 200)"

# The two above use a status the signal reading must not claim. A run signalled
# while that same status is recorded reaches no verdict, and "no verdict"
# outranks naming a cause — the missing-target wording would assert the gate
# reached one.
assert_describe "declines the missing-target verdict for a signalled run" 71 "" \
  "the checks reached no verdict" SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# A branch whose lockfile is stale has the same problem as one that predates a
# gate target: the commit-status description is all most readers see, and worded
# as a check failure it sends them looking for a lint denial in a log containing
# no compilation. The remedy has to be in the description itself.
assert_describe "says a stale lockfile could not run, not that checks failed" 72 \
  "Cargo.lock stale after 21195s — checks not run; cargo update --workspace, commit (triggered by someone)" \
  "the checks did not run" STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "names the command that regenerates the lockfile" 72 \
  "Cargo.lock stale after 21195s — checks not run; cargo update --workspace, commit (triggered by someone)" \
  "run 'cargo update --workspace', commit it, then sign off again" STUB_FREE_KB="$(gib_to_kb 200)"
# And, as for missing-target, "no verdict" outranks naming a cause.
assert_describe "declines the stale-lockfile verdict for a signalled run" 72 "" \
  "the checks reached no verdict" SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"

# The post-check's refusal is the one that follows a *passing* suite, and its
# whole reason for having a status of its own is that the two must read
# differently. Both halves are asserted: what it does say, and what it must not.
assert_describe "says a rewritten lockfile passed its checks, not that they failed" 73 \
  "Checks passed in 21195s but rewrote Cargo.lock — commit the regenerated Cargo.lock (triggered by someone)" \
  "the checks passed" STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe "names committing the regenerated lockfile as the remedy" 73 \
  "Checks passed in 21195s but rewrote Cargo.lock — commit the regenerated Cargo.lock (triggered by someone)" \
  "commit the regenerated Cargo.lock and sign off again" STUB_FREE_KB="$(gib_to_kb 200)"
# The regression this distinction exists to prevent, stated as a contract: the
# post-check must never publish the preflight's "did not run" wording.
assert_describe_lacks "does not claim the checks did not run for a rewritten lockfile" 73 \
  "the checks did not run" STUB_FREE_KB="$(gib_to_kb 200)"
assert_describe_lacks "does not claim the branch was not evaluated for a rewritten lockfile" 73 \
  "the branch was not evaluated" STUB_FREE_KB="$(gib_to_kb 200)"
# ...and "no verdict" outranks this cause too.
assert_describe "declines the rewritten-lockfile verdict for a signalled run" 73 "" \
  "the checks reached no verdict" SIGNOFF_SIGNALLED=1 STUB_FREE_KB="$(gib_to_kb 200)"
echo

# `08` passes the digit regex, but bash arithmetic reads a leading zero as
# octal — untreated, the floor becomes an arithmetic error rather than 8.
assert_preflight "reads a leading-zero floor as base 10, not octal" 0 "" \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_MIN_FREE_GIB=08 STUB_FREE_KB="$(gib_to_kb 9)"
assert_preflight "still stops below a leading-zero floor" 70 "not evaluated" \
  SIGNOFF_REMOTE_RUN=1 SIGNOFF_MIN_FREE_GIB=08 STUB_FREE_KB="$(gib_to_kb 7)"

echo
echo "preflight-disk subcommand"
# The workflow runs this as its own step, before the toolchain setup, so it has
# to be reachable through the dispatcher and not just as an internal function —
# and it has to carry the same verdict, since that step's exit status is the
# only thing the job sees.
assert_preflight_cmd() {
  local name="$1" want_rc="$2" want_out="$3"
  shift 3
  tests_run=$((tests_run + 1))

  local output rc
  output="$(env "PATH=$stub_dir:$PATH" "$@" \
    bash "$subject" preflight-disk 2>&1)"
  rc=$?

  if [[ "$rc" -ne "$want_rc" ]]; then
    fail_test "$name: expected exit ${want_rc}, got ${rc} (output: '${output}')"
  elif [[ -n "$want_out" && "$output" != *"$want_out"* ]]; then
    fail_test "$name: expected '${want_out}' in the output, got '${output}'"
  else
    echo "  ok: $name"
  fi
}
assert_preflight_cmd "proceeds when the volume has room" 0 "" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 200)"
assert_preflight_cmd "stops a remote run below the floor" 70 "not evaluated" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 5)"
# The step summary is not visible on the run page when the step itself is what
# failed, so the annotation is what an operator actually reads.
assert_preflight_cmd "annotates the stop as a runner problem" 70 "::error title=Runner out of disk::" \
  SIGNOFF_REMOTE_RUN=1 STUB_FREE_KB="$(gib_to_kb 5)"
# Locally it must stay advisory: a developer's own disk is theirs to manage, and
# this subcommand is reachable by hand.
assert_preflight_cmd "only warns locally below the floor" 0 "warning" \
  STUB_FREE_KB="$(gib_to_kb 5)"
assert_preflight_cmd "proceeds when free space is unknown" 0 "" \
  SIGNOFF_REMOTE_RUN=1 STUB_DF_RC=1

echo
if [[ "$failures" -gt 0 ]]; then
  echo "${failures} of ${tests_run} tests failed"
  exit 1
fi
if [[ "$skipped" -gt 0 ]]; then
  echo "all ${tests_run} tests passed (${skipped} group(s) skipped — see SKIP lines above)"
else
  echo "all ${tests_run} tests passed"
fi
