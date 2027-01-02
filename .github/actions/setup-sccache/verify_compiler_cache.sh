#!/usr/bin/env bash
#
# Confirm the compiler cache answers before `rustc` is wrapped in it.
#
# `sccache` wraps every `rustc` invocation, so storage it cannot reach fails each
# one, and the job reports a compile error naming a crate rather than the cache.
# A compiler cache is an optimization: when it is unreachable the build must lose
# the cache, not the verdict. Starting the server performs the same storage read a
# compile would, at a point where failing it costs only the cache.
#
# The probe must be a command that goes through sccache's `connect_or_start_server`.
# `--show-stats` does not: it calls `connect_to_server`, and when no daemon answers
# it reports synthesized empty stats and exits 0 — succeeding on exactly the dead
# storage this is meant to catch. `--zero-stats` connects or starts the server, so
# it fails when the server cannot come up, and resetting the counters before any
# compilation is what we want anyway.
#
# Clears `RUSTC_WRAPPER` in `$GITHUB_ENV` so the build continues uncached, and
# always exits 0: an unreachable cache is an infrastructure condition and must
# not be reported as a fault in the code under test.
#
# A store that refuses the server's startup write leaves the server running and
# read-only: it serves what the prefix holds and stores nothing, so a prefix no
# run may write stays empty and every build compiles everything. Only the JSON
# stats name the mode, and stats that name none get a warning of their own. A job
# whose store credentials only read (`CI_STORE_READ_ONLY=true`) expects a
# read-only server and gets no warning.
#
# Usage: verify_compiler_cache.sh

set -uo pipefail

if output=$(sccache --zero-stats 2>&1); then
  mode="$(sccache --show-stats --stats-format json 2>/dev/null | grep -o '"effective_cache_mode":"[A-Za-z]*"')"
  if [[ "${CI_STORE_READ_ONLY:-}" == true || "$mode" == *'"ReadWrite"' ]]; then
    echo "Compiler cache is reachable."
  elif [[ "$mode" == *'"ReadOnly"' ]]; then
    echo "::warning::Compiler cache is read-only: the store refused sccache's startup write under this run's prefix, so nothing this job compiles is stored for later runs."
  else
    echo "::warning::Compiler cache answered, but its stats do not name its mode, so this step cannot tell whether what this job compiles is stored for later runs."
  fi
  exit 0
fi

# One line: a `::warning::` annotation keeps only its first line, and sccache
# reports the storage error across several.
echo "::warning::Compiler cache is unreachable; building without it. sccache reported: ${output//$'\n'/ }"

if [[ -n "${GITHUB_ENV:-}" ]]; then
  {
    echo "RUSTC_WRAPPER="
    echo "SCCACHE_SETUP=false"
  } >>"$GITHUB_ENV"
fi

exit 0
