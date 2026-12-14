#!/usr/bin/env bash
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Tests for scripts/signoff_warm_target.py against a real cargo build: a small
# workspace in a temporary git repository, checked out the way a self-hosted
# runner's jobs check it out (`git checkout --force` plus `git clean -ffdx`),
# with the kept `target/` linked in and out around each "sign-off".
#
# What they pin:
#   - the point of it: after another job checks a different commit out into
#     the checkout, a sign-off of content target/ was built from rebuilds
#     nothing of it (and, as the negative control, without the recorded times
#     it rebuilds what that other checkout touched);
#   - correctness: a package whose content changed is rebuilt and the binary
#     shows the new content, including when target/ still holds a unit for the
#     same feature set built from older content (a restored time must not make
#     that unit look fresh);
#   - a run that never closed (the runner died) makes the next one build cold;
#   - `finish` of a run that did not open the output leaves its marker alone;
#   - `git clean -ffdx` removes the link and leaves the kept output intact.
#
# Needs cargo, git and python3 (3.11+). No network: the workspace has no
# dependencies.
#
# Usage: scripts/test_signoff_warm_target.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
helper="$script_dir/signoff_warm_target.py"

tests_run=0
failures=0
fail_test() { failures=$((failures + 1)); echo "  FAIL: $1"; }
pass_test() { echo "  ok: $1"; }

for tool in cargo git python3; do
  command -v "$tool" >/dev/null 2>&1 || { echo "$tool not found — required"; exit 1; }
done

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
repo="$work/checkout"
root="$work/_signoff-warm-target"
# One CARGO_HOME and no wrapper, so nothing outside the test decides freshness.
export CARGO_HOME="$work/cargo-home" CARGO_TARGET_DIR= RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= CARGO_INCREMENTAL=0
unset CARGO_TARGET_DIR RUSTC_WRAPPER CARGO_BUILD_RUSTC_WRAPPER
mkdir -p "$CARGO_HOME"

# The rust-toolchain of the repository under test would pin a toolchain this
# workspace does not need; use whatever cargo is on PATH.
mkdir -p "$repo"
cd "$repo" || exit 1
git init -q -b main .
git config user.email test@example.com
git config user.name test
printf 'target\n' >.gitignore
cat >Cargo.toml <<'EOF'
[workspace]
resolver = "2"
members = ["a", "b", "app"]
EOF
mkdir -p a/src b/src app/src
cat >a/Cargo.toml <<'EOF'
[package]
name = "a"
version = "0.1.0"
edition = "2021"
[features]
loud = []
EOF
cat >b/Cargo.toml <<'EOF'
[package]
name = "b"
version = "0.1.0"
edition = "2021"
EOF
cat >app/Cargo.toml <<'EOF'
[package]
name = "app"
version = "0.1.0"
edition = "2021"
[dependencies]
a = { path = "../a" }
b = { path = "../b" }
[features]
loud = ["a/loud"]
EOF
set_a() {
  cat >a/src/lib.rs <<EOF
#[cfg(feature = "loud")]
pub fn word() -> String { "$1".to_uppercase() }
#[cfg(not(feature = "loud"))]
pub fn word() -> String { "$1".to_string() }
EOF
}
set_b() { printf 'pub fn word() -> &'"'"'static str { "%s" }\n' "$1" >b/src/lib.rs; }
printf 'fn main() { println!("{} {}", a::word(), b::word()); }\n' >app/src/main.rs
commit() { git add -A && git commit -q -m "$1" && git rev-parse HEAD; }

set_a alpha; set_b one
cargo generate-lockfile -q --offline 2>/dev/null || cargo generate-lockfile -q
V=$(commit v)                         # a=alpha  b=one
sleep 1; set_a beta;  X=$(commit x)   # a=beta   b=one
sleep 1; set_b two;   Y=$(commit y)   # a=beta   b=two   (another job's commit)
sleep 1; set_b one;   Z=$(commit z)   # a=beta   b=one   (X's content again)
sleep 1; set_a gamma; W=$(commit w)   # a=gamma  b=one
sleep 1; set_a delta; Q=$(commit q)   # a=delta  b=one   (another job's commit)

# A job's checkout, as actions/checkout does it on a self-hosted runner.
job_checkout() { git checkout -q --force --detach "$1" && git clean -q -ffdx; }

run_id=0
signoff() {  # signoff SHA [cargo args...]: prepare, build, run; sets out, log
  local sha="$1"; shift
  run_id=$((run_id + 1))
  job_checkout "$sha"
  sleep 1
  python3 "$helper" prepare --root "$root" --checkout "$repo" --run "r${run_id}" >"$work/prepare.log" 2>&1
  log=$(cargo build -v --offline "$@" 2>&1)
  out=$(./target/debug/app)
  python3 "$helper" finish --root "$root" --checkout "$repo" --run "r${run_id}" --outcome "${OUTCOME:-pass}" --keep-free-gib 0 >"$work/finish.log" 2>&1
}
compiled() { grep -q "Compiling $1 " <<<"$log"; }
fresh() { grep -q "Fresh $1 " <<<"$log"; }

echo "## The kept output is reused across another job's checkout"
tests_run=$((tests_run + 1))
signoff "$X"
[[ "$out" == "beta one" ]] || fail_test "X built wrong: '$out'"
job_checkout "$Y"   # another workflow's job: rewrites b/src/lib.rs, deletes the link
sleep 1
signoff "$Z"
if [[ "$out" == "beta one" ]] && fresh a && fresh b && ! compiled a && ! compiled b; then
  pass_test "Z (X's content) after Y's checkout: a and b fresh"
else
  fail_test "Z after Y's checkout: out='$out'"$'\n'"$log"
fi

echo "## Negative control: without the recorded times, Y's checkout forces a rebuild"
tests_run=$((tests_run + 1))
job_checkout "$Y"; sleep 1
rm -f "$root/state/manifest.json"
signoff "$Z"
if [[ "$out" == "beta one" ]] && compiled b; then
  pass_test "without the manifest b is rebuilt (the restore is what keeps it fresh)"
else
  fail_test "expected b to rebuild without the manifest"$'\n'"$log"
fi

echo "## A changed package is rebuilt"
tests_run=$((tests_run + 1))
signoff "$W"
if [[ "$out" == "gamma one" ]] && compiled a && fresh b; then
  pass_test "W: a rebuilt, b fresh, output 'gamma one'"
else
  fail_test "W: out='$out'"$'\n'"$log"
fi

echo "## An older unit for the same features cannot look fresh"
tests_run=$((tests_run + 1))
# target/ gains a `loud` unit of a built from alpha (V); then X is signed off
# without `loud`, recording beta's time; then Z with `loud` must not reuse the
# alpha unit, though Z's a (beta) matches the manifest and gets its time back.
# X fails, so nothing prunes the loud unit it did not read: the stale unit is
# really there when Z looks.
python3 "$helper" clear --root "$root" --checkout "$repo" >/dev/null
signoff "$V" --features app/loud
[[ "$out" == "ALPHA one" ]] || fail_test "V loud built wrong: '$out'"
OUTCOME=fail signoff "$X"
[[ -n "$(find "$root/target/debug/.fingerprint" -maxdepth 1 -name 'a-*' | sed -n 2p)" ]] \
  || fail_test "setup: expected two units of a (loud and not) in target/"
[[ "$out" == "beta one" ]] || fail_test "X built wrong: '$out'"
# Another job rewrites a, so Z's checkout writes a again and only the restored
# time can make it look like X's.
job_checkout "$Q"; sleep 1
signoff "$Z" --features app/loud
if [[ "$out" == "BETA one" ]] && compiled a && grep -q "restored the recorded time" "$work/prepare.log"; then
  pass_test "Z loud: a rebuilt from beta, not the alpha unit"
else
  fail_test "Z loud: out='$out' (ALPHA means a stale unit was reused)"$'\n'"$log"
fi

echo "## A tracked file the run itself rewrites cannot get its old time back"
tests_run=$((tests_run + 1))
# A gate step (codegen, a snapshot or schema refresh) rewrites a tracked file
# mid-run and cargo builds from the rewritten content. The next sign-off of the
# same commit has the original content again and must rebuild it.
python3 "$helper" clear --root "$root" --checkout "$repo" >/dev/null
signoff "$X"
job_checkout "$X"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run rewrite >/dev/null 2>&1
sleep 1; set_a rewritten
cargo build -q --offline 2>/dev/null
[[ "$(./target/debug/app)" == "rewritten one" ]] || fail_test "setup: the rewritten build did not run"
python3 "$helper" finish --root "$root" --checkout "$repo" --run rewrite --outcome pass --keep-free-gib 0 >/dev/null 2>&1
job_checkout "$Y"; sleep 1
signoff "$X"
if [[ "$out" == "beta one" ]] && compiled a; then
  pass_test "a rebuilt from beta after the run rewrote it"
else
  fail_test "out='$out' (rewritten means the unit built from the rewritten file was reused)"$'\n'"$log"
fi

echo "## A run that never closed makes the next build cold"
tests_run=$((tests_run + 1))
job_checkout "$Z"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run dead >/dev/null 2>&1
# The runner dies here: no finish. Its link survives until the next checkout.
signoff "$Z"
if grep -q "ended without closing its run" "$work/prepare.log" && compiled a && compiled b && [[ "$out" == "beta one" ]]; then
  pass_test "after an unclosed run: cleared and rebuilt"
else
  fail_test "expected a cold build after an unclosed run"$'\n'"$(cat "$work/prepare.log")"$'\n'"$log"
fi

echo "## finish from another run leaves the marker"
tests_run=$((tests_run + 1))
job_checkout "$Z"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run mine >/dev/null 2>&1
python3 "$helper" finish --root "$root" --checkout "$repo" --run other --outcome pass --keep-free-gib 0 >/dev/null 2>&1
if [[ "$(cat "$root/state/open" 2>/dev/null)" == "mine" && ! -L "$repo/target" && ! -e "$repo/target" ]]; then
  pass_test "marker kept, link removed"
else
  fail_test "open='$(cat "$root/state/open" 2>/dev/null)' link=$(ls -ld "$repo/target" 2>&1)"
fi
python3 "$helper" finish --root "$root" --checkout "$repo" --run mine --outcome fail --keep-free-gib 0 >/dev/null 2>&1

echo "## git clean removes the link, not the output"
tests_run=$((tests_run + 1))
job_checkout "$Z"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run clean >/dev/null 2>&1
before=$(find "$root/target" -type f | wc -l | tr -d ' ')
git clean -q -ffdx
after=$(find "$root/target" -type f | wc -l | tr -d ' ')
if [[ ! -e "$repo/target" && "$before" -gt 0 && "$before" == "$after" ]]; then
  pass_test "link gone, ${after} files kept"
else
  fail_test "before=$before after=$after link=$(ls -ld "$repo/target" 2>&1)"
fi
python3 "$helper" finish --root "$root" --checkout "$repo" --run clean --outcome fail --keep-free-gib 0 >/dev/null 2>&1

echo "## A clock earlier than the last run's end makes the next build cold"
tests_run=$((tests_run + 1))
signoff "$Z"
echo 99999999999999999999 >"$root/state/last-end"
signoff "$Z"
if grep -q "clock is earlier" "$work/prepare.log" && compiled a && compiled b; then
  pass_test "cleared and rebuilt"
else
  fail_test "$(cat "$work/prepare.log")"$'\n'"$log"
fi

echo "## finish after a prepare that did not finish leaves the marker"
tests_run=$((tests_run + 1))
job_checkout "$Z"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run half >/dev/null 2>&1
python3 "$helper" finish --root "$root" --checkout "$repo" --run half --prepared no --outcome fail --keep-free-gib 0 >/dev/null 2>&1
if [[ "$(cat "$root/state/open" 2>/dev/null)" == "half" && ! -L "$repo/target" && ! -e "$repo/target" ]]; then
  pass_test "marker kept, link removed"
else
  fail_test "open='$(cat "$root/state/open" 2>/dev/null)' link=$(ls -ld "$repo/target" 2>&1)"
fi
python3 "$helper" clear --root "$root" --checkout "$repo" >/dev/null; rm -f "$root/state/open"

echo "## make-room clears the output only below its floor"
tests_run=$((tests_run + 1))
signoff "$Z"
python3 "$helper" make-room --root "$root" --min-free-gib 0 >/dev/null 2>&1
kept=$([[ -d "$root/target/debug" ]] && echo 1 || echo 0)
python3 "$helper" make-room --root "$root" --min-free-gib 1000000 >"$work/room.log" 2>&1
if [[ "$kept" == 1 && ! -e "$root/target" ]] && grep -q "below 1000000 GiB" "$work/room.log"; then
  pass_test "kept at 0, cleared at 1000000"
else
  fail_test "kept=$kept $(cat "$work/room.log")"
fi

echo "## Python older than 3.11 builds cold instead of failing"
old_py=""
for p in /usr/bin/python3 python3.9 python3.10; do
  command -v "$p" >/dev/null 2>&1 || continue
  "$p" -c 'import sys; raise SystemExit(0 if sys.version_info < (3, 11) else 1)' 2>/dev/null && { old_py="$p"; break; }
done
if [[ -z "$old_py" ]]; then
  echo "  not run: no Python older than 3.11 here"
else
  tests_run=$((tests_run + 1))
  signoff "$Z"
  job_checkout "$Z"; sleep 1
  "$old_py" "$helper" make-room --root "$root" --min-free-gib 0 >"$work/old.log" 2>&1; rc1=$?
  "$old_py" "$helper" prepare --root "$root" --checkout "$repo" --run oldpy >>"$work/old.log" 2>&1; rc2=$?
  if (( rc1 == 0 && rc2 == 0 )) && [[ ! -e "$repo/target" && ! -e "$root/target" ]] && grep -q "building cold" "$work/old.log"; then
    pass_test "$old_py: exit 0, nothing linked, output cleared"
  else
    fail_test "rc1=$rc1 rc2=$rc2 $(cat "$work/old.log")"
  fi
  rm -f "$root/state/open"
fi

echo "## Output that cannot be removed is never trusted"
tests_run=$((tests_run + 1))
# make-room cannot clear it: it marks the output untrusted and exits 0; the
# next prepare cannot clear it either: it exits non-zero (the workflow then
# runs finish with --prepared no) and links nothing.
signoff "$Z"
mkdir -p "$root/target/stuck"; touch "$root/target/stuck/f"; chmod 000 "$root/target/stuck"
python3 "$helper" make-room --root "$root" --min-free-gib 1000000 >"$work/room.log" 2>&1; rc1=$?
open_after=$(cat "$root/state/open" 2>/dev/null)
job_checkout "$Z"; sleep 1
python3 "$helper" prepare --root "$root" --checkout "$repo" --run stuck >"$work/prepare.log" 2>&1; rc2=$?
chmod 755 "$root/target/stuck"
if (( rc1 == 0 && rc2 != 0 )) && [[ -n "$open_after" && ! -L "$repo/target" && ! -e "$repo/target" ]]; then
  pass_test "marked untrusted, prepare refused, nothing linked"
else
  fail_test "rc1=$rc1 rc2=$rc2 open='$open_after' $(cat "$work/room.log" "$work/prepare.log")"
fi
python3 "$helper" clear --root "$root" --checkout "$repo" >/dev/null 2>&1; rm -f "$root/state/open"

echo "## The disk floor clears the output"
tests_run=$((tests_run + 1))
signoff "$Z"
python3 "$helper" prepare --root "$root" --checkout "$repo" --run floor >/dev/null 2>&1
python3 "$helper" finish --root "$root" --checkout "$repo" --run floor --outcome pass --keep-free-gib 1000000 >"$work/finish.log" 2>&1
if [[ ! -e "$root/target" && ! -e "$root/state/open" ]] && grep -q "cleared target/" "$work/finish.log"; then
  pass_test "cleared below the floor"
else
  fail_test "$(cat "$work/finish.log")"
fi

echo
echo "${tests_run} tests, ${failures} failures"
(( failures == 0 ))
