#!/usr/bin/env bash
# Stores one object through the job's compiler cache and reads it back: the first compile of a
# file no run has compiled must be written to the cache, and the second must come from it.
# COMPILER_CACHE_LOCATION is the cache the server must be using, as its stats name it.
set -euo pipefail

expected="${COMPILER_CACHE_LOCATION:?COMPILER_CACHE_LOCATION is not set}"
work="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/compiler-cache-round-trip.XXXXXX")"
trap 'rm -rf "$work"' EXIT
printf 'const char *compiler_cache_round_trip = "%s";\n' \
  "${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-0}-${RANDOM}${RANDOM}${RANDOM}" > "$work/probe.c"

fail() {
  echo "::error::$1"
  sccache --show-stats || true
  exit 1
}

# Sets `writes`, `write_errors` and `hits`, and fails unless the server stores to the expected cache.
read_stats() {
  local report mode location
  report="$(sccache --show-stats --stats-format json)" || fail "The compiler cache gave no stats."
  IFS=$'\t' read -r mode writes write_errors hits location < <(python3 -c '
import json, sys
report = json.load(sys.stdin)
stats = report["stats"]
print(report.get("effective_cache_mode"), stats["cache_writes"], stats["cache_write_errors"],
      sum(stats["cache_hits"]["counts"].values()), report.get("cache_location"), sep="\t")' <<< "$report")
  [[ "$location" == "$expected" ]] || fail "The compiler cache is '${location}', not '${expected}'."
  [[ "$mode" == "ReadWrite" ]] || fail "The compiler cache is in mode '${mode}', not ReadWrite: the store refused the write sccache makes when it starts."
  [[ "$write_errors" == 0 ]] || fail "The compiler cache refused to store an object."
}

sccache --zero-stats > /dev/null
read_stats

sccache cc -c "$work/probe.c" -o "$work/first.o"
# sccache answers the compile before its write to the cache finishes.
deadline=$((SECONDS + 60))
while :; do
  read_stats
  [[ "$hits" == 0 ]] || fail "The first compile of a new file was answered from the cache."
  [[ "$writes" -ge 1 ]] && break
  [[ "$SECONDS" -lt "$deadline" ]] || fail "The compiler cache stored nothing within 60 seconds of a compile."
  sleep 1
done

sccache cc -c "$work/probe.c" -o "$work/second.o"
read_stats
[[ "$hits" -ge 1 ]] || fail "The second compile of the same file was not answered from the cache."
cmp "$work/first.o" "$work/second.o" || fail "The cached object differs from the compiled one."
echo "Compiler cache round trip through ${expected}: ${writes} object(s) stored, ${hits} read back."
