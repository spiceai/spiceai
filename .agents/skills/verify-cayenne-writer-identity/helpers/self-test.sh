#!/usr/bin/env bash
# Self-test of the judge and of `compare`'s outcome handling, with stubbed
# instances: no spiced, Docker or MinIO needed.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=verify-cayenne-writer-identity.sh
source "$here/verify-cayenne-writer-identity.sh"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failures=0
check() {
  local name="$1" want="$2" got="$3"
  if [[ "$got" == "$want" ]]; then
    echo "ok   - $name (exit $got)"
  else
    echo "FAIL - $name: want exit $want, got $got"
    failures=$((failures + 1))
  fi
}

# A pair whose replica refresh count cannot be read and whose state holds no
# lease: every observation the judge needs is missing.
fake_pair() {
  local work="$1"
  mkdir -p "$work/state"
  echo "version: v1" > "$work/spicepod.yaml"
  local inst
  for inst in a b; do
    WORK="$work"
    mkdir -p "$(dirname "$(logfile "$inst")")"
    : > "$(logfile "$inst")"
    echo "127.0.0.1:1" > "$(httpfile "$inst")"
  done
}
identity_matches() { return 0; }
refresh_count() { echo ""; }

for expect in fail pass; do
  work="$tmp/poll-$expect"
  fake_pair "$work"
  rc=0
  ( cmd_poll --work "$work" --evidence "$tmp/evidence" --label "missing-$expect" \
      --seconds 1 --ids unset --backend file --expect "$expect" ) >/dev/null 2>&1 || rc=$?
  check "missing observations with --expect $expect are an infrastructure error" "$EXIT_INFRA" "$rc"
done

# compare: every file trial passes; the S3 trial's outcome varies.
resolve_spiced() { echo "$1"; }
for case in "0:0" "1:1" "$EXIT_BACKEND_UNAVAILABLE:0"; do
  stub_s3_rc="${case%%:*}"
  want="${case##*:}"
  run_one() { if [[ "$4" == "s3" ]]; then return "$stub_s3_rc"; fi; return 0; }
  rc=0
  ( cmd_compare --trunk-spiced /bin/true --branch-spiced /bin/true --evidence "$tmp/compare" ) \
    >/dev/null 2>&1 || rc=$?
  check "compare when the S3 trial exits $stub_s3_rc" "$want" "$rc"
done

(( failures == 0 ))
