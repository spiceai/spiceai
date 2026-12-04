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
    echo "127.0.0.1:$([[ "$inst" == a ]] && echo 1 || echo 2)" > "$(httpfile "$inst")"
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

# A pair whose refresh counts are readable (`$REFRESH_A`, `$REFRESH_B`) and
# whose state holds the dataset leases given as `generation:process` pairs.
refresh_count() {
  case "$1" in
    *:1) echo "$REFRESH_A" ;;
    *) echo "$REFRESH_B" ;;
  esac
}
fake_leases() {
  local work="$1" lease n=0
  shift
  for lease in "$@"; do
    n=$((n + 1))
    mkdir -p "$work/state/cayenne/datasets/t$n/leases"
    printf '{"generation":%s,"holder_identity":"h","holder_process":"%s"}\n' \
      "${lease%%:*}" "${lease##*:}" > "$work/state/cayenne/datasets/t$n/leases/writer.json"
  done
}
poll_rc() {
  local label="$1" ids="$2" expect="$3" rc=0
  ( cmd_poll --work "$tmp/$label" --evidence "$tmp/evidence" --label "$label" \
      --seconds 1 --ids "$ids" --backend file --expect "$expect" ) >/dev/null 2>&1 || rc=$?
  echo "$rc"
}

# Distinct ids with sound refresh counts but no dataset lease sample cannot
# establish a stable writer, so it is an infrastructure error, as for unset ids.
REFRESH_A=4 REFRESH_B=0
fake_pair "$tmp/distinct-no-lease"
check "distinct ids with no lease sample are an infrastructure error" "$EXIT_INFRA" \
  "$(poll_rc distinct-no-lease distinct pass)"
fake_pair "$tmp/distinct-one-lease"
fake_leases "$tmp/distinct-one-lease" 1:p1
check "distinct ids with a stable writer lease pass" 0 "$(poll_rc distinct-one-lease distinct pass)"

# A lease sample with no valid generation, identity and process (here `{}`)
# proves no ownership: with no valid sample the trial is an infrastructure error.
for ids in unset distinct; do
  fake_pair "$tmp/empty-lease-$ids"
  mkdir -p "$tmp/empty-lease-$ids/state/cayenne/datasets/t/leases"
  echo '{}' > "$tmp/empty-lease-$ids/state/cayenne/datasets/t/leases/writer.json"
  check "an empty lease record is an infrastructure error with --ids $ids" "$EXIT_INFRA" \
    "$(poll_rc "empty-lease-$ids" "$ids" pass)"
done

# An unsupported `--ids` value skips both judging branches, so it is an
# infrastructure error, whatever the observations say.
REFRESH_A=0 REFRESH_B=0
fake_pair "$tmp/ids-shared"
check "an unsupported --ids value is an infrastructure error" "$EXIT_INFRA" \
  "$(poll_rc ids-shared shared pass)"
REFRESH_A=4 REFRESH_B=0

# Every polling iteration needs a valid lease observation: one valid row, then
# polls that find nothing (a failed S3 fetch), is an infrastructure error.
for ids in unset distinct; do
  fake_pair "$tmp/later-polls-empty-$ids"
  fake_leases "$tmp/later-polls-empty-$ids" 1:p1
  rc=0
  (
    sleep() { rm -rf "$tmp/later-polls-empty-$ids/state"; command sleep 1; }
    cmd_poll --work "$tmp/later-polls-empty-$ids" --evidence "$tmp/evidence" \
      --label "later-polls-empty-$ids" --seconds 3 --ids "$ids" --backend file --expect pass
  ) >/dev/null 2>&1 || rc=$?
  check "later polls with no lease observation are an infrastructure error with --ids $ids" "$EXIT_INFRA" "$rc"
done

# The distinct-ID writer must keep its lease process too: the same generation
# held by p1 and then p2 is a lease that changed hands.
fake_pair "$tmp/distinct-process-change"
fake_leases "$tmp/distinct-process-change" 1:p1 1:p2
check "distinct ids fail when the holder process changes within one generation" 1 \
  "$(poll_rc distinct-process-change distinct pass)"

# `--expect fail` is the trunk negative control: it holds only for the
# dual-writer signature, never for any failed check.
fake_pair "$tmp/single-writer-fail"
fake_leases "$tmp/single-writer-fail" 1:p1
check "--expect fail rejects a single-writer pair that merely lacks the duplicate error" 1 \
  "$(poll_rc single-writer-fail unset fail)"
REFRESH_A=4 REFRESH_B=3
fake_pair "$tmp/dual-writer-fail"
fake_leases "$tmp/dual-writer-fail" 1:p1
check "--expect fail accepts both processes refreshing" 0 "$(poll_rc dual-writer-fail unset fail)"
REFRESH_A=4 REFRESH_B=0
fake_pair "$tmp/two-generations-fail"
fake_leases "$tmp/two-generations-fail" 1:p1 2:p2
check "--expect fail accepts more than one writer generation" 0 "$(poll_rc two-generations-fail unset fail)"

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
