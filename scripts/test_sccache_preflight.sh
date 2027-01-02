#!/usr/bin/env bash
#
# Unit tests for the compiler-cache pre-flight in the `setup-sccache` action:
# whether an unreachable cache costs the build its cache or its verdict.
#
# The action exports `RUSTC_WRAPPER=sccache`, which puts sccache in front of
# every `rustc` invocation. Storage it cannot reach therefore fails each one, and
# the job reports a compile error naming a crate rather than the cache — in the
# merge queue that false verdict dequeues the batch and cancels every sibling
# candidate with it (#12770). The pre-flight must clear the wrapper and let the
# build proceed uncached instead, and must never fail the step itself.
#
# No network: a stub `sccache` on PATH serves each condition the runner presents
# — a cache that answers, storage that refuses the connection, and a runner
# missing the binary altogether.
#
# Usage: scripts/test_sccache_preflight.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
subject="$script_dir/../.github/actions/setup-sccache/verify_compiler_cache.sh"
stats_subject="$script_dir/../.github/actions/setup-sccache/show_compiler_cache_stats.sh"

tests_run=0
failures=0

fail_test() {
  failures=$((failures + 1))
  echo "  FAIL: $1"
}

if [[ ! -f "$subject" ]]; then
  echo "FAIL: subject not found at $subject"
  exit 1
fi

# An `sccache` that answers the way v0.9.1 does in the named condition.
#
# The "refused" stub is deliberately asymmetric, because the real binary is: only
# commands routed through `connect_or_start_server` (`--zero-stats`,
# `--start-server`) surface unreachable storage. `--show-stats` calls
# `connect_to_server` and, when no daemon answers, reports synthesized empty stats
# and exits 0. A stub that failed every command would let a pre-flight built on
# `--show-stats` pass here and still miss the outage in production, so the stub
# has to keep that distinction for the test to mean anything.
write_sccache_stub() {
  local dir="$1" condition="$2"
  case "$condition" in
    ok | read_only)
      # The JSON stats end as v0.23.0 prints them, compact; only they name the mode.
      local mode=ReadWrite
      [[ "$condition" == read_only ]] && mode=ReadOnly
      cat >"$dir/sccache" <<STUB
#!/usr/bin/env bash
if [[ "\$*" == "--show-stats --stats-format json" ]]; then
  echo '{"stats":{"compile_requests":0,"cache_writes":0},"cache_location":"s3, name: sccache, prefix: /untrusted/42/merge-queue-v1/","version":"0.23.0","basedirs":[],"effective_cache_mode":"$mode"}'
  exit 0
fi
echo "Compile requests 0"
exit 0
STUB
      ;;
    no_stats | no_mode)
      # A server that starts and then cannot say which mode it is in.
      local answer='echo "sccache: error: connection reset" >&2; exit 2'
      [[ "$condition" == no_mode ]] && answer='echo "{\"stats\":{\"compile_requests\":0},\"effective_cache_mode\":null}"; exit 0'
      cat >"$dir/sccache" <<STUB
#!/usr/bin/env bash
if [[ "\$*" == "--show-stats --stats-format json" ]]; then
  $answer
fi
echo "Statistics zeroed."
exit 0
STUB
      ;;
    refused)
      cat >"$dir/sccache" <<'STUB'
#!/usr/bin/env bash
case "${1:-}" in
  --show-stats)
    # No daemon: real sccache synthesizes empty stats and succeeds regardless of
    # whether the storage behind it answers.
    echo "Compile requests 0"
    exit 0
    ;;
esac
echo "sccache: error: Server startup failed: cache storage failed to read: Unexpected (temporary) at read => send http request" >&2
echo "   error sending request for url (http://127.0.0.1:8335/sccache/sccache/.sccache_check): tcp connect error: Connection refused (os error 61)" >&2
exit 2
STUB
      ;;
    absent) return 0 ;;
    *)
      echo "unknown stub condition: $condition" >&2
      exit 1
      ;;
  esac
  chmod +x "$dir/sccache"
}

# Run the subject with `sccache` in the named condition. Sets `run_rc`,
# `run_output` and `run_env` (the lines the subject appended to $GITHUB_ENV).
# A second argument is the job's `CI_STORE_READ_ONLY`.
call_subject() {
  local condition="$1" store_read_only="${2:-}"
  local tmp
  tmp="$(mktemp -d)"
  mkdir -p "$tmp/bin"
  write_sccache_stub "$tmp/bin" "$condition"

  : >"$tmp/github_env"
  # A PATH holding only the stub dir plus the system directories, so a real
  # sccache on the developer's machine cannot answer for the stub.
  run_output="$(PATH="$tmp/bin:/usr/bin:/bin" GITHUB_ENV="$tmp/github_env" CI_STORE_READ_ONLY="$store_read_only" bash "$subject" 2>&1)"
  run_rc=$?
  run_env="$(cat "$tmp/github_env")"
  rm -rf "$tmp"
}

# An unreachable cache must not fail the step: that is the false code-failure
# verdict this pre-flight exists to prevent.
test_unreachable_storage_does_not_fail_the_step() {
  tests_run=$((tests_run + 1))
  echo "test: unreachable storage does not fail the step"
  call_subject refused
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0 for unreachable storage, got $run_rc"
  fi
}

test_unreachable_storage_clears_the_wrapper() {
  tests_run=$((tests_run + 1))
  echo "test: unreachable storage clears RUSTC_WRAPPER so the build continues uncached"
  call_subject refused
  if ! grep -qx 'RUSTC_WRAPPER=' <<<"$run_env"; then
    fail_test "expected an empty RUSTC_WRAPPER in \$GITHUB_ENV, got: ${run_env//$'\n'/ | }"
  fi
  if ! grep -qx 'SCCACHE_SETUP=false' <<<"$run_env"; then
    fail_test "expected SCCACHE_SETUP=false in \$GITHUB_ENV, got: ${run_env//$'\n'/ | }"
  fi
}

# A `::warning::` annotation keeps only its first line, so the reason the cache
# was dropped has to survive on that line or the log explains nothing.
test_unreachable_storage_names_the_cache_on_one_line() {
  tests_run=$((tests_run + 1))
  echo "test: the warning names the cache and stays on one line"
  call_subject refused
  local warnings
  warnings="$(grep -c '^::warning::' <<<"$run_output")"
  if [[ "$warnings" -ne 1 ]]; then
    fail_test "expected exactly 1 ::warning:: line, got $warnings: ${run_output//$'\n'/ | }"
  fi
  if ! grep -q '^::warning::.*Connection refused' <<<"$run_output"; then
    fail_test "expected the warning to carry sccache's reason, got: ${run_output//$'\n'/ | }"
  fi
}

# A runner whose sccache never installed is the same class of condition as one
# whose storage is down, and must degrade the same way.
test_absent_binary_degrades_instead_of_failing() {
  tests_run=$((tests_run + 1))
  echo "test: a missing sccache binary degrades to an uncached build"
  call_subject absent
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0 when sccache is absent, got $run_rc"
  fi
  if ! grep -qx 'RUSTC_WRAPPER=' <<<"$run_env"; then
    fail_test "expected an empty RUSTC_WRAPPER in \$GITHUB_ENV, got: ${run_env//$'\n'/ | }"
  fi
}

# The other direction: a cache that answers must be left in front of rustc, or
# the pre-flight would silently discard the cache it is meant to protect.
test_reachable_cache_is_left_alone() {
  tests_run=$((tests_run + 1))
  echo "test: a reachable cache keeps the wrapper"
  call_subject ok
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0 for a reachable cache, got $run_rc"
  fi
  if [[ -n "$run_env" ]]; then
    fail_test "expected no \$GITHUB_ENV writes for a reachable cache, got: ${run_env//$'\n'/ | }"
  fi
  if grep -q '^::warning::' <<<"$run_output"; then
    fail_test "expected no warning for a reachable cache, got: ${run_output//$'\n'/ | }"
  fi
}

# A store that refuses the startup write leaves a server that serves hits and stores
# nothing. It is still a cache, so the wrapper stays; the warning is the only sign that
# every later run of the prefix compiles everything again.
test_read_only_cache_warns_and_keeps_the_wrapper() {
  tests_run=$((tests_run + 1))
  echo "test: a read-only cache warns on one line and keeps the wrapper"
  call_subject read_only
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0 for a read-only cache, got $run_rc"
  fi
  if [[ -n "$run_env" ]]; then
    fail_test "expected no \$GITHUB_ENV writes for a read-only cache, got: ${run_env//$'\n'/ | }"
  fi
  local warnings
  warnings="$(grep -c '^::warning::Compiler cache is read-only' <<<"$run_output")"
  if [[ "$warnings" -ne 1 || "$(wc -l <<<"$run_output")" -ne 1 ]]; then
    fail_test "expected exactly one read-only ::warning:: line, got: ${run_output//$'\n'/ | }"
  fi
}

# Credentials that only read are a job's own choice (`CI_STORE_READ_ONLY=true`).
test_read_only_credentials_get_no_warning() {
  tests_run=$((tests_run + 1))
  echo "test: a job whose store credentials only read gets no warning"
  call_subject read_only true
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0, got $run_rc"
  fi
  if grep -q '^::warning::' <<<"$run_output"; then
    fail_test "expected no warning, got: ${run_output//$'\n'/ | }"
  fi
}

# "Reachable" is a claim that the cache stores what the job compiles. Stats that fail, or
# that name no mode, cannot support it.
test_a_cache_that_names_no_mode_warns_and_keeps_the_wrapper() {
  local condition
  for condition in no_stats no_mode; do
    tests_run=$((tests_run + 1))
    echo "test: a cache whose stats name no mode warns and keeps the wrapper ($condition)"
    call_subject "$condition"
    if [[ "$run_rc" -ne 0 ]]; then
      fail_test "expected exit 0, got $run_rc"
    fi
    if [[ -n "$run_env" ]]; then
      fail_test "expected no \$GITHUB_ENV writes, got: ${run_env//$'\n'/ | }"
    fi
    if [[ "$(grep -c '^::warning::Compiler cache answered, but its stats do not name its mode' <<<"$run_output")" -ne 1 ||
      "$(wc -l <<<"$run_output")" -ne 1 ]]; then
      fail_test "expected exactly one ::warning:: line about the mode, got: ${run_output//$'\n'/ | }"
    fi
    call_subject "$condition" true
    if grep -q '^::warning::' <<<"$run_output"; then
      fail_test "expected no warning with read-only credentials, got: ${run_output//$'\n'/ | }"
    fi
  done
}

# The stats step runs after the build, on failures too. `--show-stats` exits 0 with
# empty counters when the server is gone (the "refused" stub, as v0.23.0 words it), so
# the step has to say so itself, and must never fail the job.
run_stats() {
  local body="$1" tmp
  tmp="$(mktemp -d)"
  mkdir -p "$tmp/bin"
  printf '#!/usr/bin/env bash\n%s\n' "$body" >"$tmp/bin/sccache"
  chmod +x "$tmp/bin/sccache"
  run_output="$(PATH="$tmp/bin:/usr/bin:/bin" bash "$stats_subject" 2>&1)"
  run_rc=$?
  rm -rf "$tmp"
}

test_stats_report_a_lost_server() {
  tests_run=$((tests_run + 1))
  echo "test: the stats step warns when no server answered"
  run_stats 'echo "sccache: no server responded, so these counters are empty and do not include any earlier compilations" >&2; echo "Compile requests 0"'
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0, got $run_rc"
  fi
  if [[ "$(grep -c '^::warning::The compiler cache server was gone' <<<"$run_output")" -ne 1 ]]; then
    fail_test "expected one warning that the server was gone, got: ${run_output//$'\n'/ | }"
  fi
  if ! grep -q '^Compile requests 0$' <<<"$run_output"; then
    fail_test "expected the statistics to be printed, got: ${run_output//$'\n'/ | }"
  fi
}

test_stats_of_a_live_server_carry_no_warning() {
  tests_run=$((tests_run + 1))
  echo "test: the stats step prints a live server's counters without a warning"
  run_stats 'echo "Compile requests 12"; echo "Cache hits rate 91.67 %"'
  if [[ "$run_rc" -ne 0 ]] || grep -q '^::warning::' <<<"$run_output" || ! grep -q '^Cache hits rate 91.67 %$' <<<"$run_output"; then
    fail_test "expected the counters, no warning and exit 0, got rc=$run_rc: ${run_output//$'\n'/ | }"
  fi
}

test_stats_that_fail_warn_and_do_not_fail_the_step() {
  tests_run=$((tests_run + 1))
  echo "test: a failing stats command warns and does not fail the step"
  run_stats 'echo "sccache: error: connection reset" >&2; exit 2'
  if [[ "$run_rc" -ne 0 ]]; then
    fail_test "expected exit 0, got $run_rc"
  fi
  if [[ "$(grep -c '^::warning::sccache --show-stats failed' <<<"$run_output")" -ne 1 ]]; then
    fail_test "expected one warning that the stats failed, got: ${run_output//$'\n'/ | }"
  fi
}

test_unreachable_storage_does_not_fail_the_step
test_unreachable_storage_clears_the_wrapper
test_unreachable_storage_names_the_cache_on_one_line
test_absent_binary_degrades_instead_of_failing
test_reachable_cache_is_left_alone
test_read_only_cache_warns_and_keeps_the_wrapper
test_read_only_credentials_get_no_warning
test_a_cache_that_names_no_mode_warns_and_keeps_the_wrapper
test_stats_report_a_lost_server
test_stats_of_a_live_server_carry_no_warning
test_stats_that_fail_warn_and_do_not_fail_the_step

echo
if [[ "$failures" -eq 0 ]]; then
  echo "All $tests_run tests passed."
  exit 0
fi

echo "$failures of $tests_run tests failed."
exit 1
