#!/usr/bin/env bash
#
# Unit tests for `scripts/reclaim_runner_disk.sh`.
#
# The sweep deletes things on a shared, long-lived volume, so both directions
# are the bug. Deleting too little leaves the condition #12794 describes -- a
# host that only ever fills, until every job that lands on it fails on a write.
# Deleting too much takes a live build out from under the job using it, or
# throws away the warm cache that is the difference between a sign-off finishing
# in minutes and one taking hours. The exclusions are therefore tested as
# closely as the removals: this job's own scratch, this job's own workspace,
# anything modified inside the threshold, anything a cargo target directory
# has not disowned, and every tool-cache entry that is not a superseded CodeQL
# version.
#
# No runner and no network: every case is a temporary directory tree with mtimes
# set to whatever the case needs.
#
# Usage: scripts/test_reclaim_runner_disk.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
subject="$script_dir/reclaim_runner_disk.sh"

tests_run=0
# Deliberately not named `failures`: a helper that shadows the suite's own
# counter makes it report "all N passed" while cases fail underneath it.
failed_assertions=0

fail_test() {
  failed_assertions=$((failed_assertions + 1))
  echo "  FAIL: $1"
}

# The subject reads the tree through `find` and swallows its stderr, because a
# host whose walk fails should not take the sweep down with it. That is right
# for the runner and wrong for a test: an environment where `find` cannot run
# would report every removal case as "nothing was removed" -- which is exactly
# what a broken sweep looks like -- and every exclusion case as passing. Refuse
# to grade the subject on an environment that cannot exercise it.
if ! find "$script_dir" -maxdepth 0 -print >/dev/null 2>&1; then
  echo "cannot run: 'find' is unavailable here, and without it every case would report a false pass" >&2
  exit 1
fi

pass_or_fail() {
  local name="$1" ok="$2" detail="$3"
  tests_run=$((tests_run + 1))
  if [[ "$ok" == "1" ]]; then
    echo "  ok: $name"
  else
    fail_test "$name: $detail"
  fi
}

# A timestamp `touch -t` accepts, "$1" days in the past. GNU and BSD `date`
# spell relative arithmetic differently and the suite has to run on both: CI is
# Linux, a developer reproducing a case is often not.
days_ago_stamp() {
  local days="$1"
  date -u -d "${days} days ago" +%Y%m%d%H%M 2>/dev/null ||
    date -u -v-"${days}"d +%Y%m%d%H%M 2>/dev/null
}

age_path() {
  local path="$1" days="$2" stamp
  stamp=$(days_ago_stamp "$days")
  [[ -n "$stamp" ]] || { echo "could not compute a timestamp ${days} days ago" >&2; exit 1; }
  touch -t "$stamp" "$path"
}

# Ages every entry in a tree, deepest first so that aging a directory is not
# undone by a later write inside it.
age_tree() {
  local root="$1" days="$2" entry
  while IFS= read -r entry; do
    age_path "$entry" "$days"
  done < <(find "$root" -depth 2>/dev/null)
}

make_cargo_target() {
  local dir="$1"
  mkdir -p "$dir"
  printf '%s\n' \
    'Signature: 8a477f597d28d172789f06886806bc55' \
    '# This file is a cache directory tag created by cargo.' >"$dir/CACHEDIR.TAG"
}

# One CodeQL tool-cache version, laid out the way codeql-action writes it:
# `<work>/_tool/CodeQL/<version>/<arch>/` and `<arch>.complete` beside that
# directory. The marker is what makes a half-removed version look installed.
make_codeql_version() {
  local root="$1" version="$2"
  mkdir -p "$root/_tool/CodeQL/$version/arm64"
  printf 'bundle\n' >"$root/_tool/CodeQL/$version/arm64/codeql"
  : >"$root/_tool/CodeQL/$version/arm64.complete"
}

# Runs one function from the subject in a fresh shell. Sourcing reaches a single
# function without running the argument parsing a real invocation would.
# Echoes "<rc>|<output>".
call_subject() {
  local snippet="$1"
  shift
  local output rc
  # `env` rather than an assignment prefix: these come from "$@", and a word
  # that only looks like an assignment after expansion is read as the command.
  output="$(env "$@" bash -c 'source "$1"; shift; '"$snippet" _ "$subject" 2>&1)"
  rc=$?
  printf '%s|%s' "$rc" "$output"
}

echo "work_root_from_env"

result="$(call_subject 'work_root_from_env' "RUNNER_WORKSPACE=/opt/github-runner-01/_work/spiceai")"
pass_or_fail "derives the work root from RUNNER_WORKSPACE" \
  "$([[ "$result" == "0|/opt/github-runner-01/_work" ]] && echo 1 || echo 0)" \
  "got: $result"

result="$(call_subject 'work_root_from_env' "RUNNER_WORKSPACE=")"
pass_or_fail "fails when RUNNER_WORKSPACE is unset" \
  "$([[ "${result%%|*}" != "0" ]] && echo 1 || echo 0)" \
  "expected a non-zero exit, got: $result"

echo "live_workspace"

result="$(call_subject 'live_workspace' "RUNNER_WORKSPACE=/opt/github-runner-01/_work/spiceai/")"
pass_or_fail "normalises a trailing slash, so the exclusion still matches" \
  "$([[ "$result" == "0|/opt/github-runner-01/_work/spiceai" ]] && echo 1 || echo 0)" \
  "got: $result"

# Off a runner there is no RUNNER_WORKSPACE, and answering nothing would leave
# the one tree we are certain is in use protected only by its mtimes.
result="$(call_subject 'live_workspace' "RUNNER_WORKSPACE=")"
pass_or_fail "falls back to the checkout this script lives in" \
  "$([[ "$result" == "0|$(dirname "$(dirname "$script_dir")")" ]] && echo 1 || echo 0)" \
  "got: $result"

echo "is_cargo_target_dir"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

make_cargo_target "$tmp/real-target"
mkdir -p "$tmp/named-target"
mkdir -p "$tmp/wrong-signature"
printf 'Signature: not-the-cargo-one\n' >"$tmp/wrong-signature/CACHEDIR.TAG"

result="$(env bash -c 'source "$1"; is_cargo_target_dir "$2"' _ "$subject" "$tmp/real-target" 2>&1; echo "rc=$?")"
pass_or_fail "accepts a directory carrying cargo's CACHEDIR.TAG" \
  "$([[ "$result" == *"rc=0" ]] && echo 1 || echo 0)" "got: $result"

result="$(env bash -c 'source "$1"; is_cargo_target_dir "$2"' _ "$subject" "$tmp/named-target" 2>&1; echo "rc=$?")"
pass_or_fail "rejects a directory that is merely named like one" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" "got: $result"

result="$(env bash -c 'source "$1"; is_cargo_target_dir "$2"' _ "$subject" "$tmp/wrong-signature" 2>&1; echo "rc=$?")"
pass_or_fail "rejects a CACHEDIR.TAG some other tool wrote" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" "got: $result"

# The realistic collision, and the one the wrong-signature case above does not
# reach: the signature is the Cache Directory Tagging Specification's, not
# cargo's, so every tool implementing the spec writes that exact first line.
# Discovery walks the whole work root, so accepting on the signature alone hands
# a `restic` or `borg` cache to a prune justified by cargo's rebuild semantics.
mkdir -p "$tmp/other-tool-cache"
printf '%s\n' \
  'Signature: 8a477f597d28d172789f06886806bc55' \
  '# This file is a cache directory tag automatically created by restic.' \
  >"$tmp/other-tool-cache/CACHEDIR.TAG"

result="$(env bash -c 'source "$1"; is_cargo_target_dir "$2"' _ "$subject" "$tmp/other-tool-cache" 2>&1; echo "rc=$?")"
pass_or_fail "rejects another tool's cache carrying the same spec signature" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" "got: $result"

echo "workspace_is_stale"

mkdir -p "$tmp/stale-ws/repo/src"
touch "$tmp/stale-ws/repo/src/lib.rs" "$tmp/stale-ws/repo/Cargo.toml"
age_tree "$tmp/stale-ws" 30

mkdir -p "$tmp/fresh-ws/repo/src"
touch "$tmp/fresh-ws/repo/src/lib.rs"
age_tree "$tmp/fresh-ws" 30
# One recent file at the depth a checkout rewrites, which is the whole signal.
touch "$tmp/fresh-ws/repo/Cargo.toml"

result="$(env bash -c 'source "$1"; workspace_is_stale "$2" "$3"' _ "$subject" "$tmp/stale-ws" 7 2>&1; echo "rc=$?")"
pass_or_fail "a workspace untouched for longer than the threshold is stale" \
  "$([[ "$result" == *"rc=0" ]] && echo 1 || echo 0)" "got: $result"

result="$(env bash -c 'source "$1"; workspace_is_stale "$2" "$3"' _ "$subject" "$tmp/fresh-ws" 7 2>&1; echo "rc=$?")"
pass_or_fail "one recent file keeps a workspace off the list" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" "got: $result"

# A walk that errored prints nothing, which is byte-for-byte what "nothing here
# is recent" looks like — and the caller deletes the whole workspace on that
# answer. The unknown case has to land on the safe side.
failing_find_dir="$(mktemp -d)"
printf '#!/usr/bin/env bash\nexit 1\n' >"$failing_find_dir/find"
chmod +x "$failing_find_dir/find"

result="$(env "PATH=$failing_find_dir:$PATH" bash -c 'source "$1"; workspace_is_stale "$2" "$3"' _ "$subject" "$tmp/stale-ws" 7 2>&1; echo "rc=$?")"
pass_or_fail "a workspace whose walk failed is not called stale" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" \
  "an unreadable directory was reported as safe to delete: $result"

echo "reclaim_temp"

root="$tmp/work"
mkdir -p "$root/_temp/orphan" "$root/_temp/live" "$root/_temp/recent"
touch "$root/_temp/orphan/leftover.log"
age_tree "$root/_temp/orphan" 30
age_tree "$root/_temp/live" 30

env "RUNNER_TEMP=$root/_temp/live" bash -c 'source "$1"; reclaim_temp "$2" "$3"' _ "$subject" "$root" 7 >/dev/null 2>&1

pass_or_fail "removes scratch a killed job orphaned" \
  "$([[ ! -e "$root/_temp/orphan" ]] && echo 1 || echo 0)" "orphan survived"
pass_or_fail "keeps this job's own scratch however old it looks" \
  "$([[ -d "$root/_temp/live" ]] && echo 1 || echo 0)" "RUNNER_TEMP was removed"
pass_or_fail "keeps scratch inside the threshold" \
  "$([[ -d "$root/_temp/recent" ]] && echo 1 || echo 0)" "recent scratch was removed"

# On stock Actions RUNNER_TEMP *is* `_temp`, not a directory inside it. Nothing
# beneath it may be spared on that basis -- sparing the whole directory would
# make the sweep a no-op on every real runner, which is the shape of bug that
# passes its own tests while reclaiming nothing.
mkdir -p "$root/_temp/from-a-dead-job"
age_tree "$root/_temp/from-a-dead-job" 30
env "RUNNER_TEMP=$root/_temp" bash -c 'source "$1"; reclaim_temp "$2" "$3"' _ "$subject" "$root" 7 >/dev/null 2>&1
pass_or_fail "still sweeps when RUNNER_TEMP names the whole _temp directory" \
  "$([[ ! -e "$root/_temp/from-a-dead-job" ]] && echo 1 || echo 0)" \
  "the sweep spared everything because RUNNER_TEMP is _temp itself"

# A directory's own mtime moves when an entry is added to or removed from it,
# not when a file already inside it is rewritten -- so scratch whose structure
# last changed a month ago, holding a file this job just overwrote, matches the
# `+days` walk and would be removed recursively. On the stock layout the name
# check cannot fire, so nothing else stands in the way.
mkdir -p "$root/_temp/old-dir-live-file"
touch "$root/_temp/old-dir-live-file/in-use.sock"
age_tree "$root/_temp/old-dir-live-file" 30
touch "$root/_temp/old-dir-live-file/in-use.sock"   # rewritten by the running job
age_path "$root/_temp/old-dir-live-file" 30         # the directory itself stays old

env "RUNNER_TEMP=$root/_temp" bash -c 'source "$1"; reclaim_temp "$2" "$3"' _ "$subject" "$root" 7 >/dev/null 2>&1
pass_or_fail "keeps old scratch holding a file the running job rewrote" \
  "$([[ -e "$root/_temp/old-dir-live-file/in-use.sock" ]] && echo 1 || echo 0)" \
  "an in-use file was deleted because only the directory's own mtime was checked"

echo "reclaim_workspaces"

mkdir -p "$root/otherrepo/otherrepo" "$root/spiceai/spiceai" "$root/busyrepo/busyrepo" "$root/_actions/some/action"
touch "$root/otherrepo/otherrepo/Cargo.toml" "$root/spiceai/spiceai/Cargo.toml" "$root/busyrepo/busyrepo/Cargo.toml"
age_tree "$root/otherrepo" 30
age_tree "$root/busyrepo" 30
age_tree "$root/_actions" 30
# The live workspace is aged too, to prove the exclusion is by name and does not
# lean on the checkout that would refresh it in a real run.
age_tree "$root/spiceai" 30
touch "$root/busyrepo/busyrepo/Cargo.toml"

env "RUNNER_WORKSPACE=$root/spiceai" bash -c 'source "$1"; reclaim_workspaces "$2" "$3"' _ "$subject" "$root" 7 >/dev/null 2>&1

pass_or_fail "removes a workspace no job has used inside the threshold" \
  "$([[ ! -e "$root/otherrepo" ]] && echo 1 || echo 0)" "stale workspace survived"
pass_or_fail "keeps the workspace this job is using, whatever its age" \
  "$([[ -d "$root/spiceai/spiceai" ]] && echo 1 || echo 0)" "the live workspace was removed"
pass_or_fail "keeps a workspace something touched inside the threshold" \
  "$([[ -d "$root/busyrepo/busyrepo" ]] && echo 1 || echo 0)" "a recently used workspace was removed"
pass_or_fail "leaves runner-internal state alone" \
  "$([[ -d "$root/_actions/some/action" ]] && echo 1 || echo 0)" "_actions was removed"

echo "reclaim_stale_build_output"

target="$root/spiceai/spiceai/target"
make_cargo_target "$target"
mkdir -p "$target/debug/deps" "$target/package/inner-crate"
touch "$target/debug/deps/old.rlib" "$target/debug/deps/fresh.rlib"
make_cargo_target "$target/package/inner-crate/target"
touch "$target/package/inner-crate/target/old.rlib"

# A directory named `target` that no cargo ever wrote: source, not build output.
mkdir -p "$root/spiceai/spiceai/crates/target"
touch "$root/spiceai/spiceai/crates/target/mod.rs"

age_tree "$target/debug" 30
age_tree "$target/package" 30
age_tree "$root/spiceai/spiceai/crates/target" 30
touch "$target/debug/deps/fresh.rlib"

# A floor no real volume reaches, so every host counts as below it and the prune
# always runs: the free-space gate has its own cases below, and these are about
# which files the prune selects.
readonly ALWAYS_PRUNE_FLOOR=999999999
output="$(env bash -c 'source "$1"; reclaim_stale_build_output "$2" "$3" "$4"' _ "$subject" "$root" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"

pass_or_fail "prunes build output older than the threshold" \
  "$([[ ! -e "$target/debug/deps/old.rlib" ]] && echo 1 || echo 0)" "stale artifact survived"
pass_or_fail "keeps build output inside the threshold, so the cache stays warm" \
  "$([[ -f "$target/debug/deps/fresh.rlib" ]] && echo 1 || echo 0)" "warm artifact was pruned"
pass_or_fail "never walks a directory merely named target" \
  "$([[ -f "$root/spiceai/spiceai/crates/target/mod.rs" ]] && echo 1 || echo 0)" "source under crates/target was deleted"
pass_or_fail "sweeps a nested target directory only through its ancestor" \
  "$([[ "$output" == *"build output directories swept: 1"* ]] && echo 1 || echo 0)" "got: $output"

echo "repeated sweeps preserve Cargo discovery"

repeated="$tmp/repeated"
repeated_target="$repeated/spiceai/spiceai/target"
make_cargo_target "$repeated_target"
make_cargo_target "$repeated_target/package/inner/target"
touch "$repeated_target/fresh.rlib"
age_path "$repeated_target/CACHEDIR.TAG" 30
age_path "$repeated_target/package/inner/target/CACHEDIR.TAG" 30

output="$(env "RUNNER_WORKSPACE=$repeated/spiceai" bash "$subject" --root "$repeated" --dry-run --free-gib "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "dry run excludes discovery markers from its prune count" \
  "$([[ "$output" == *"would prune 0 file(s)"* ]] && echo 1 || echo 0)" "got: $output"

env "RUNNER_WORKSPACE=$repeated/spiceai" bash "$subject" --root "$repeated" --free-gib "$ALWAYS_PRUNE_FLOOR" >/dev/null 2>&1
pass_or_fail "keeps an aged Cargo marker while pruning build output" \
  "$([[ -f "$repeated_target/CACHEDIR.TAG" ]] && echo 1 || echo 0)" "Cargo discovery marker was removed"
pass_or_fail "keeps nested Cargo markers while pruning through their ancestor" \
  "$([[ -f "$repeated_target/package/inner/target/CACHEDIR.TAG" ]] && echo 1 || echo 0)" "nested Cargo discovery marker was removed"

age_path "$repeated_target/fresh.rlib" 30
output="$(env "RUNNER_WORKSPACE=$repeated/spiceai" bash "$subject" --root "$repeated" --free-gib "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "a later sweep discovers and prunes artifacts that have aged out" \
  "$([[ ! -e "$repeated_target/fresh.rlib" && "$output" == *"build output directories swept: 1"* ]] && echo 1 || echo 0)" "got: $output"

echo "free-space gate on build output"

# A host with room to spare keeps its cache. The point of the gate: a pruned
# target directory costs a colder build, and on this pool a colder build is
# measured against a step budget whose expiry publishes a code-failure verdict.
gated="$tmp/gated"
make_cargo_target "$gated/spiceai/spiceai/target"
touch "$gated/spiceai/spiceai/target/old.rlib"
age_tree "$gated" 30

output="$(env bash -c 'source "$1"; reclaim_stale_build_output "$2" "$3" "$4"' _ "$subject" "$gated" 7 0 2>&1)"
pass_or_fail "leaves build output alone on a host above the floor" \
  "$([[ -f "$gated/spiceai/spiceai/target/old.rlib" ]] && echo 1 || echo 0)" \
  "the cache was pruned on a host with room"
pass_or_fail "says why it left it alone" \
  "$([[ "$output" == *"leaving build output alone"* ]] && echo 1 || echo 0)" "got: $output"

output="$(env bash -c 'source "$1"; reclaim_stale_build_output "$2" "$3" "$4"' _ "$subject" "$gated" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "prunes on a host below the floor" \
  "$([[ ! -e "$gated/spiceai/spiceai/target/old.rlib" ]] && echo 1 || echo 0)" \
  "the cache survived on a host that is out of room"

# A volume whose `df` cannot be read is not evidence of a healthy one -- and the
# hosts this exists for are the ones in trouble.
stub_dir="$(mktemp -d)"
printf '#!/usr/bin/env bash\nexit 1\n' >"$stub_dir/df"
chmod +x "$stub_dir/df"

unreadable="$tmp/unreadable"
make_cargo_target "$unreadable/repo/target"
touch "$unreadable/repo/target/old.rlib"
age_tree "$unreadable" 30

output="$(env "PATH=$stub_dir:$PATH" bash -c 'source "$1"; reclaim_stale_build_output "$2" "$3" "$4"' _ "$subject" "$unreadable" 7 100 2>&1)"
pass_or_fail "prunes when free space cannot be measured" \
  "$([[ ! -e "$unreadable/repo/target/old.rlib" ]] && echo 1 || echo 0)" \
  "an unreadable df was treated as a healthy host"

echo "default free-space floor"

# A scheduled sweep passes no --free-gib, so DEFAULT_FREE_GIB decides whether
# stale build output and superseded CodeQL versions come off. 120 GiB is
# inside the band that floor has to cover; 150 GiB is the floor itself, and a
# host at the floor keeps its cache. df is stubbed so the case does not
# depend on how much space this machine happens to have free.
stub_df_free_gib() {
  local dir="$1" gib="$2" kib
  kib=$((10#$gib * 1048576))
  mkdir -p "$dir"
  cat >"$dir/df" <<EOF
#!/usr/bin/env bash
printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on'
printf '/dev/reclaim-stub 999999999 1 %s 1%% /\n' '${kib}'
EOF
  chmod +x "$dir/df"
}

make_default_floor_root() {
  local root="$1"
  mkdir -p "$root/spiceai/spiceai"
  make_cargo_target "$root/spiceai/spiceai/target"
  touch "$root/spiceai/spiceai/target/old.rlib"
  make_codeql_version "$root" "2.9.0"
  make_codeql_version "$root" "2.25.1"
  make_codeql_version "$root" "2.25.2"
  mkdir -p "$root/_tool/node/20.0.0"
  printf 'node\n' >"$root/_tool/node/20.0.0/node"
  age_tree "$root" 30
  # The live workspace stays, whatever its age; touching the checkout keeps
  # this case about the free-space floor rather than workspace removal.
  touch "$root/spiceai/spiceai/Cargo.toml"
}

workflow_file="$script_dir/../.github/workflows/reclaim_runner_disk.yml"
script_default="$(awk '/^readonly DEFAULT_FREE_GIB=[0-9]+$/ { sub(/^[^=]*=/, ""); print; exit }' "$subject")"
workflow_default="$(awk '
  /^[[:space:]]*free_gib:[[:space:]]*$/ { grab=1; next }
  grab && /^[[:space:]]*default:/ {
    val=$2
    gsub(/\047/, "", val)
    print val
    exit
  }
' "$workflow_file")"

pass_or_fail "the script default free-space floor is 150 GiB" \
  "$([[ "$script_default" == "150" ]] && echo 1 || echo 0)" \
  "got: ${script_default:-missing}"
pass_or_fail "the workflow free_gib input default matches the script default" \
  "$([[ -n "$script_default" && "$workflow_default" == "$script_default" ]] && echo 1 || echo 0)" \
  "script: ${script_default:-missing}; workflow: ${workflow_default:-missing}"

df_120="$tmp/df-120"
stub_df_free_gib "$df_120" 120
below_default="$tmp/default-floor-below"
make_default_floor_root "$below_default"
output="$(env -u RECLAIM_FREE_GIB "PATH=$df_120:$PATH" \
  "RUNNER_WORKSPACE=$below_default/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$below_default" 2>&1)"
pass_or_fail "the stubbed df reports 120 GiB, so the default floor is what decides" \
  "$([[ "$output" == *"free space before: 120 GiB"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "a host with 120 GiB free is below the default floor and loses stale build output" \
  "$([[ ! -e "$below_default/spiceai/spiceai/target/old.rlib" && "$output" == *"below the ${script_default} GiB floor — pruning stale build output"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "a host with 120 GiB free also loses a superseded CodeQL version" \
  "$([[ ! -e "$below_default/_tool/CodeQL/2.9.0" && -f "$below_default/_tool/CodeQL/2.25.2/arm64.complete" && -f "$below_default/_tool/node/20.0.0/node" ]] && echo 1 || echo 0)" \
  "got: $output"

df_150="$tmp/df-150"
stub_df_free_gib "$df_150" 150
at_default="$tmp/default-floor-at"
make_default_floor_root "$at_default"
output="$(env -u RECLAIM_FREE_GIB "PATH=$df_150:$PATH" \
  "RUNNER_WORKSPACE=$at_default/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$at_default" 2>&1)"
pass_or_fail "the stubbed df reports 150 GiB" \
  "$([[ "$output" == *"free space before: 150 GiB"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "a host with 150 GiB free keeps stale build output" \
  "$([[ -f "$at_default/spiceai/spiceai/target/old.rlib" && "$output" == *"at or above the ${script_default} GiB floor — leaving build output alone"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "a host with 150 GiB free keeps a superseded CodeQL version" \
  "$([[ -d "$at_default/_tool/CodeQL/2.9.0" && "$output" == *"leaving CodeQL tool cache alone"* ]] && echo 1 || echo 0)" \
  "got: $output"

echo "dry run"

dry="$tmp/dryrun"
mkdir -p "$dry/_temp/orphan" "$dry/staleworkspace/repo" "$dry/spiceai/spiceai"
make_cargo_target "$dry/spiceai/spiceai/target"
touch "$dry/staleworkspace/repo/Cargo.toml" "$dry/spiceai/spiceai/target/old.rlib"
age_tree "$dry" 30

output="$(env "RUNNER_WORKSPACE=$dry/spiceai" "DRY_RUN=1" bash -c \
  'source "$1"; reclaim_temp "$2" "$3"; reclaim_workspaces "$2" "$3"; reclaim_stale_build_output "$2" "$3" "$4"' \
  _ "$subject" "$dry" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"

pass_or_fail "removes nothing" \
  "$([[ -d "$dry/_temp/orphan" && -d "$dry/staleworkspace" && -f "$dry/spiceai/spiceai/target/old.rlib" ]] && echo 1 || echo 0)" \
  "a dry run deleted something"
pass_or_fail "still names what it would remove" \
  "$([[ "$output" == *"would remove"* && "$output" == *"would prune"* ]] && echo 1 || echo 0)" \
  "got: $output"

echo "reporting a sweep that could not remove what it found"

# Nobody watches a scheduled run, so its exit status is the whole signal. A
# permission or I/O failure that leaves the job green reports a host as swept
# while it is still filling up — which is the condition #12794 was.
#
# `rm` is stubbed rather than the tree made read-only: a runner executing this
# as root would delete straight through a `chmod`, so the interesting case would
# silently stop being tested on exactly the hosts it is written for.
stub_bin="$tmp/stub-bin"
mkdir -p "$stub_bin"
printf '#!/usr/bin/env bash\nexit 1\n' >"$stub_bin/rm"
chmod +x "$stub_bin/rm"

undeletable="$tmp/undeletable"
mkdir -p "$undeletable/_temp/orphan" "$undeletable/spiceai/spiceai"
age_tree "$undeletable" 30

result="$(env "RUNNER_WORKSPACE=$undeletable/spiceai" "PATH=$stub_bin:$PATH" \
  bash "$subject" --root "$undeletable" --free-gib "$ALWAYS_PRUNE_FLOOR" 2>&1; echo "rc=$?")"

pass_or_fail "fails the run when a removal did not happen" \
  "$([[ "$result" == *"rc=1" ]] && echo 1 || echo 0)" "got: $result"
pass_or_fail "names the path it could not remove" \
  "$([[ "$result" == *"failed to remove: $undeletable/_temp/orphan"* ]] && echo 1 || echo 0)" \
  "got: $result"
pass_or_fail "still reports the disk before returning non-zero" \
  "$([[ "$result" == *"free space after:"* ]] && echo 1 || echo 0)" "got: $result"

# The other direction: an ordinary sweep must not start failing the schedule.
clean_sweep="$tmp/clean-sweep"
mkdir -p "$clean_sweep/_temp/orphan" "$clean_sweep/staleworkspace/repo" "$clean_sweep/spiceai/spiceai"
make_cargo_target "$clean_sweep/spiceai/spiceai/target"
touch "$clean_sweep/staleworkspace/repo/Cargo.toml" "$clean_sweep/spiceai/spiceai/target/old.rlib"
age_tree "$clean_sweep" 30

result="$(env "RUNNER_WORKSPACE=$clean_sweep/spiceai" \
  bash "$subject" --root "$clean_sweep" --free-gib "$ALWAYS_PRUNE_FLOOR" 2>&1; echo "rc=$?")"
pass_or_fail "succeeds when everything it found came off" \
  "$([[ "$result" == *"rc=0" ]] && echo 1 || echo 0)" "got: $result"

echo "disk inventory"

inv="$tmp/inventory"
mkdir -p "$inv/spiceai/spiceai/target" "$inv/_tool" "$inv/_actions" "$inv/_temp" "$inv/spiceio/spiceio/target"
# Distinct sizes so the ranking has something to order. 200 KiB vs 20 KiB.
dd if=/dev/zero of="$inv/spiceai/spiceai/target/big.bin" bs=1024 count=200 status=none
dd if=/dev/zero of="$inv/spiceio/spiceio/target/small.bin" bs=1024 count=20 status=none
printf 'inventory-secret-token-do-not-print\n' >"$inv/spiceai/spiceai/secret.txt"

output="$(env "RUNNER_WORKSPACE=$inv/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$inv" 2>&1)"
pass_or_fail "prints df for the work volume" \
  "$([[ "$output" == *"df for the work volume:"* && "$output" == *"Filesystem"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "prints the work root size" \
  "$([[ "$output" == *"$inv"* && "$output" == *"KiB"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "names the larger workspace ahead of the smaller one" \
  "$([[ "$output" == *"largest directories measured:"* && "$output" == *"$inv/spiceai"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "does not print file contents" \
  "$([[ "$output" != *"inventory-secret-token-do-not-print"* ]] && echo 1 || echo 0)" \
  "inventory leaked a file's contents: $output"
pass_or_fail "does not delete anything it measured" \
  "$([[ -f "$inv/spiceai/spiceai/target/big.bin" && -f "$inv/spiceai/spiceai/secret.txt" ]] && echo 1 || echo 0)" \
  "inventory removed a file"

# A symlink to a tree outside the work root must not pull that tree's bytes
# into the reading, and the inventory must not walk through it.
mkdir -p "$tmp/outside-tree"
dd if=/dev/zero of="$tmp/outside-tree/huge.bin" bs=1024 count=400 status=none
ln -s "$tmp/outside-tree" "$inv/linked-outside"
output="$(env "RECLAIM_INVENTORY_HOST=0" \
  bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$inv" 2>&1)"
# The parent of the work root is itself a candidate, and `outside-tree` lives
# there as a real directory, so its path appearing in the parent listing is
# not a followed symlink. What must not happen is the work root absorbing
# those bytes, or the inventory naming a file inside the symlink target as
# if it sat under the work root.
pass_or_fail "does not follow a symlink out of the inventoried tree" \
  "$([[ "$output" != *"$inv/linked-outside/huge.bin"* && "$output" != *"$tmp/outside-tree/huge.bin"* ]] && echo 1 || echo 0)" \
  "inventory walked a symlink target: $output"
# 400 KiB outside plus ~220 KiB inside: if the symlink were followed the work
# root would report well above 500 KiB. Stay well below that.
root_kib="$(printf '%s\n' "$output" | awk -v p="$inv" '$0 ~ p && $0 ~ /KiB/ { print $1; exit }')"
pass_or_fail "symlink target bytes are not counted in the work root" \
  "$([[ "$root_kib" =~ ^[0-9]+$ && "$root_kib" -lt 500 ]] && echo 1 || echo 0)" \
  "work root reported ${root_kib:-no} KiB; got: $output"

# du must be asked not to follow symlinks and not to cross filesystems.
du_stub="$tmp/du-stub"
mkdir -p "$du_stub"
cat >"$du_stub/du" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${DU_ARGS_LOG}"
# Minimal du -k output so the inventory can finish.
path="${@: -1}"
printf '4\t%s\n' "$path"
EOF
chmod +x "$du_stub/du"
du_log="$tmp/du-args.log"
: >"$du_log"
env "PATH=$du_stub:$PATH" "DU_ARGS_LOG=$du_log" "RECLAIM_INVENTORY_HOST=0" \
  bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$inv" >/dev/null 2>&1
pass_or_fail "asks du not to cross filesystems" \
  "$(grep -q -- '-x' "$du_log" && echo 1 || echo 0)" "du args: $(cat "$du_log")"
pass_or_fail "asks du not to follow symlinks" \
  "$(grep -q -- '-P' "$du_log" && echo 1 || echo 0)" "du args: $(cat "$du_log")"

# An unreadable candidate is reported and the rest of the inventory continues.
# The work root itself is the candidate; a nested directory is measured only
# as part of its parent's walk.
unreadable_root="$tmp/locked-root"
mkdir -p "$unreadable_root/held"
touch "$unreadable_root/held/file.bin"
if [[ "$(id -u)" -eq 0 ]]; then
  # root reads through chmod 000, so fail the walk the same way a permission
  # error would: du exits non-zero and prints nothing for that path.
  cat >"$du_stub/du" <<EOF
#!/usr/bin/env bash
path="\${@: -1}"
if [[ "\$path" == "$unreadable_root" ]]; then
  exit 1
fi
printf '4\t%s\n' "\$path"
EOF
  chmod +x "$du_stub/du"
  output="$(env "PATH=$du_stub:$PATH" "RECLAIM_INVENTORY_HOST=0" \
    bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$unreadable_root" 2>&1)"
else
  chmod 000 "$unreadable_root"
  output="$(env "RECLAIM_INVENTORY_HOST=0" \
    bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$unreadable_root" 2>&1)"
  chmod 755 "$unreadable_root"
fi
pass_or_fail "reports an unreadable directory and keeps going" \
  "$([[ "$output" == *"unreadable: $unreadable_root"* && "$output" == *"disk inventory complete"* ]] && echo 1 || echo 0)" \
  "got: $output"

# A walk that does not finish inside the per-path timeout is abandoned, and
# the inventory still completes.
cat >"$du_stub/du" <<'EOF'
#!/usr/bin/env bash
sleep 20
path="${@: -1}"
printf '4\t%s\n' "$path"
EOF
chmod +x "$du_stub/du"
timeout_started=$SECONDS
output="$(env "PATH=$du_stub:$PATH" "RECLAIM_INVENTORY_HOST=0" \
  "RECLAIM_INVENTORY_PATH_TIMEOUT=1" "RECLAIM_INVENTORY_BUDGET_SEC=8" \
  bash -c 'source "$1"; inventory_disk "$2"' _ "$subject" "$inv" 2>&1)"
timeout_elapsed=$((SECONDS - timeout_started))
pass_or_fail "abandons a walk that exceeds the per-path timeout" \
  "$([[ "$output" == *"timed out measuring:"* && "$output" == *"disk inventory complete"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "the timeout is actually bounded" \
  "$([[ "$timeout_elapsed" -lt 15 ]] && echo 1 || echo 0)" \
  "inventory ran ${timeout_elapsed}s against a 1s per-path timeout"

# Host-wide candidates are listed when the work root is an Actions `_work`
# directory, including paths the current sweep never walks.
host_root="$tmp/github-runner/_work"
mkdir -p "$host_root/spiceai"
output="$(env "RECLAIM_INVENTORY_HOST=1" "HOME=$tmp/fake-home" \
  bash -c 'source "$1"; inventory_candidate_paths "$2"' _ "$subject" "$host_root" 2>&1)"
pass_or_fail "lists /var/tmp among host-wide candidates" \
  "$([[ "$output" == *"/var/tmp"* ]] && echo 1 || echo 0)" "got: $output"
pass_or_fail "lists the runner diag parent among candidates" \
  "$([[ "$output" == *"$tmp/github-runner"* ]] && echo 1 || echo 0)" "got: $output"

output="$(env "RECLAIM_INVENTORY_HOST=0" \
  bash -c 'source "$1"; inventory_candidate_paths "$2"' _ "$subject" "$inv" 2>&1)"
pass_or_fail "a temp work root does not pull in host-wide candidates" \
  "$([[ "$output" != *"/var/tmp"* && "$output" == *"$inv"* ]] && echo 1 || echo 0)" \
  "got: $output"

# Below the floor the sweep prints the inventory; above it, it does not.
# Dry-run still prints it: the inventory is how a full host is diagnosed.
inv_run="$tmp/inv-run/_work"
mkdir -p "$inv_run/spiceai/spiceai"
touch "$inv_run/spiceai/spiceai/Cargo.toml"
output="$(env "RUNNER_WORKSPACE=$inv_run/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  "RECLAIM_TEST_SECRET=env-secret-must-not-appear" \
  bash "$subject" --root "$inv_run" --dry-run --free-gib 999999999 2>&1)"
pass_or_fail "dry-run below the floor prints the inventory" \
  "$([[ "$output" == *"disk inventory (read-only)"* && "$output" == *"df for the work volume:"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "dry-run inventory does not print environment values" \
  "$([[ "$output" != *"env-secret-must-not-appear"* ]] && echo 1 || echo 0)" \
  "inventory leaked an environment value: $output"
pass_or_fail "dry-run inventory leaves the workspace in place" \
  "$([[ -f "$inv_run/spiceai/spiceai/Cargo.toml" ]] && echo 1 || echo 0)" \
  "dry-run inventory deleted the workspace"

output="$(env "RUNNER_WORKSPACE=$inv_run/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$inv_run" --dry-run --free-gib 0 2>&1)"
pass_or_fail "above the floor the inventory is skipped" \
  "$([[ "$output" != *"disk inventory (read-only)"* ]] && echo 1 || echo 0)" \
  "got: $output"

# An unreadable df is treated as below the floor, matching the prune gate.
output="$(env "PATH=$stub_dir:$PATH" "RUNNER_WORKSPACE=$inv_run/spiceai" \
  "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$inv_run" --dry-run --free-gib 100 2>&1)"
pass_or_fail "prints the inventory when free space cannot be measured" \
  "$([[ "$output" == *"could not measure free space — printing disk inventory"* ]] && echo 1 || echo 0)" \
  "got: $output"

echo "codeql tool cache"

# Four stale versions. Version sort, not lexical sort, decides the newest two:
# "2.9.0" sorts after "2.25.2" as text and before it as a version.
codeql_root="$tmp/codeql-root"
make_codeql_version "$codeql_root" "2.9.0"
make_codeql_version "$codeql_root" "2.20.0"
make_codeql_version "$codeql_root" "2.25.1"
make_codeql_version "$codeql_root" "2.25.2"
mkdir -p "$codeql_root/_tool/node/20.0.0" "$codeql_root/_tool/protoc/28.0/arm64"
printf 'node\n' >"$codeql_root/_tool/node/20.0.0/node"
printf 'protoc\n' >"$codeql_root/_tool/protoc/28.0/arm64/protoc"
mkdir -p "$codeql_root/_tool/CodeQL/not-a-version/arm64"
printf 'other\n' >"$codeql_root/_tool/CodeQL/not-a-version/arm64/codeql"
age_tree "$codeql_root/_tool" 30

output="$(env bash -c 'source "$1"; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$codeql_root" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "removes a superseded CodeQL version older than the age limit" \
  "$([[ ! -e "$codeql_root/_tool/CodeQL/2.9.0" && ! -e "$codeql_root/_tool/CodeQL/2.20.0" ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "removes the completion marker with the version directory" \
  "$([[ ! -e "$codeql_root/_tool/CodeQL/2.9.0/arm64.complete" && ! -e "$codeql_root/_tool/CodeQL/2.20.0/arm64.complete" ]] && echo 1 || echo 0)" \
  "a marker survived the version it belonged to: $output"
pass_or_fail "keeps the newest two CodeQL versions by version sort" \
  "$([[ -f "$codeql_root/_tool/CodeQL/2.25.2/arm64.complete" && -f "$codeql_root/_tool/CodeQL/2.25.1/arm64.complete" ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "prints each removed CodeQL version with its size" \
  "$([[ "$output" == *"CodeQL 2.9.0"* && "$output" == *"KiB"* && "$output" == *"CodeQL 2.20.0"* ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "leaves every other tool under _tool alone" \
  "$([[ -f "$codeql_root/_tool/node/20.0.0/node" && -f "$codeql_root/_tool/protoc/28.0/arm64/protoc" ]] && echo 1 || echo 0)" \
  "got: $output"
pass_or_fail "leaves a CodeQL directory whose name is not a version" \
  "$([[ -f "$codeql_root/_tool/CodeQL/not-a-version/arm64/codeql" ]] && echo 1 || echo 0)" \
  "got: $output"

# A superseded version touched inside the age limit stays, even though it is
# not one of the newest two.
recent_root="$tmp/codeql-recent"
make_codeql_version "$recent_root" "2.20.0"
make_codeql_version "$recent_root" "2.25.1"
make_codeql_version "$recent_root" "2.25.2"
age_tree "$recent_root/_tool" 30
touch "$recent_root/_tool/CodeQL/2.20.0/arm64/codeql"
output="$(env bash -c 'source "$1"; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$recent_root" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "keeps a superseded CodeQL version touched within the age limit" \
  "$([[ -f "$recent_root/_tool/CodeQL/2.20.0/arm64/codeql" && -f "$recent_root/_tool/CodeQL/2.20.0/arm64.complete" ]] && echo 1 || echo 0)" \
  "got: $output"

# Dry-run names the version and its size and deletes nothing.
dry_codeql="$tmp/codeql-dry"
make_codeql_version "$dry_codeql" "2.9.0"
make_codeql_version "$dry_codeql" "2.25.1"
make_codeql_version "$dry_codeql" "2.25.2"
age_tree "$dry_codeql/_tool" 30
output="$(env DRY_RUN=1 bash -c 'source "$1"; DRY_RUN=1; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$dry_codeql" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "dry-run prints the CodeQL version and size without removing it" \
  "$([[ "$output" == *"would remove CodeQL 2.9.0"* && "$output" == *"KiB"* && -d "$dry_codeql/_tool/CodeQL/2.9.0" && -f "$dry_codeql/_tool/CodeQL/2.9.0/arm64.complete" ]] && echo 1 || echo 0)" \
  "got: $output"

# Above the floor the cache stays, including versions the age rule would drop.
above_codeql="$tmp/codeql-above"
make_codeql_version "$above_codeql" "2.9.0"
make_codeql_version "$above_codeql" "2.25.1"
make_codeql_version "$above_codeql" "2.25.2"
age_tree "$above_codeql/_tool" 30
output="$(env bash -c 'source "$1"; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$above_codeql" 7 0 2>&1)"
pass_or_fail "above the floor a superseded CodeQL version stays" \
  "$([[ -d "$above_codeql/_tool/CodeQL/2.9.0" && "$output" == *"leaving CodeQL"* ]] && echo 1 || echo 0)" \
  "got: $output"

# A version directory that is a symlink must not take the target with it, and
# a symlinked CodeQL directory must not be walked at all.
outside_codeql="$tmp/outside-codeql"
mkdir -p "$outside_codeql/arm64"
printf 'outside\n' >"$outside_codeql/arm64/codeql"
link_root="$tmp/codeql-link"
make_codeql_version "$link_root" "2.25.1"
make_codeql_version "$link_root" "2.25.2"
ln -s "$outside_codeql" "$link_root/_tool/CodeQL/2.9.0"
age_tree "$link_root/_tool/CodeQL/2.25.1" 30
age_tree "$link_root/_tool/CodeQL/2.25.2" 30
output="$(env bash -c 'source "$1"; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$link_root" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "does not follow a CodeQL version symlink out of the work root" \
  "$([[ -f "$outside_codeql/arm64/codeql" && -L "$link_root/_tool/CodeQL/2.9.0" ]] && echo 1 || echo 0)" \
  "got: $output"

symlink_cache="$tmp/codeql-symlink-cache"
mkdir -p "$symlink_cache/_tool"
ln -s "$outside_codeql" "$symlink_cache/_tool/CodeQL"
output="$(env bash -c 'source "$1"; reclaim_superseded_codeql "$2" "$3" "$4"' \
  _ "$subject" "$symlink_cache" 7 "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "does not walk a symlinked CodeQL cache directory" \
  "$([[ -f "$outside_codeql/arm64/codeql" && -L "$symlink_cache/_tool/CodeQL" ]] && echo 1 || echo 0)" \
  "got: $output"

# The full sweep honours the same gate and dry-run, and does not reach a
# sibling directory outside the work root it was given.
sweep_codeql="$tmp/codeql-sweep"
make_codeql_version "$sweep_codeql" "2.9.0"
make_codeql_version "$sweep_codeql" "2.25.1"
make_codeql_version "$sweep_codeql" "2.25.2"
mkdir -p "$sweep_codeql/spiceai/spiceai"
touch "$sweep_codeql/spiceai/spiceai/Cargo.toml"
age_tree "$sweep_codeql/_tool" 30
sibling="$tmp/codeql-sibling"
make_codeql_version "$sibling" "2.9.0"
age_tree "$sibling/_tool" 30
output="$(env "RUNNER_WORKSPACE=$sweep_codeql/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$sweep_codeql" --dry-run --free-gib "$ALWAYS_PRUNE_FLOOR" 2>&1)"
pass_or_fail "the sweep dry-run reports the superseded CodeQL version" \
  "$([[ "$output" == *"would remove CodeQL 2.9.0"* && -d "$sweep_codeql/_tool/CodeQL/2.9.0" ]] && echo 1 || echo 0)" \
  "got: $output"
env "RUNNER_WORKSPACE=$sweep_codeql/spiceai" "RECLAIM_INVENTORY_HOST=0" \
  bash "$subject" --root "$sweep_codeql" --free-gib "$ALWAYS_PRUNE_FLOOR" >/dev/null 2>&1
pass_or_fail "the sweep removes the superseded CodeQL version and its marker" \
  "$([[ ! -e "$sweep_codeql/_tool/CodeQL/2.9.0" && -f "$sweep_codeql/_tool/CodeQL/2.25.2/arm64.complete" ]] && echo 1 || echo 0)" \
  "sweep left the superseded version or dropped a kept marker"
pass_or_fail "the sweep does not remove CodeQL from a directory outside its root" \
  "$([[ -d "$sibling/_tool/CodeQL/2.9.0" ]] && echo 1 || echo 0)" \
  "a sibling CodeQL cache was removed"

echo "argument handling"

result="$(env "RUNNER_WORKSPACE=" bash "$subject" 2>&1; echo "rc=$?")"
pass_or_fail "refuses to guess a work root" \
  "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"

result="$(bash "$subject" --root "$tmp" --max-age-days notanumber 2>&1; echo "rc=$?")"
pass_or_fail "rejects a non-numeric age" \
  "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"

result="$(bash "$subject" --root "$tmp" --free-gib lots 2>&1; echo "rc=$?")"
pass_or_fail "rejects a non-numeric free-space floor" \
  "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"

result="$(bash "$subject" --root "$tmp/does-not-exist" 2>&1; echo "rc=$?")"
pass_or_fail "rejects a work root that is not there" \
  "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"

result="$(bash "$subject" --root "$tmp" --unknown-flag 2>&1; echo "rc=$?")"
pass_or_fail "rejects an unknown argument rather than sweeping with a default" \
  "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"

# A value-taking flag typed last used to leave `shift 2` failing with the
# argument still in place, so the parser spun on it until the job timeout —
# a mistyped dispatch input hung the sweep instead of correcting it. Each case
# is bounded so a regression fails the suite rather than hanging it.
for flag in --root --max-age-days --free-gib; do
  result="$(bash "$subject" "$flag" 2>&1 & pid=$!; ( sleep 10; kill -9 "$pid" 2>/dev/null ) & watchdog=$!; wait "$pid"; rc=$?; kill "$watchdog" 2>/dev/null; echo "rc=$rc")"
  pass_or_fail "$flag with no value exits rather than looping" \
    "$([[ "$result" == *"rc=64" ]] && echo 1 || echo 0)" "got: $result"
done

# Bash arithmetic reads a leading zero as octal, so an unnormalised `08` is an
# arithmetic error and `0100` would quietly mean 64 — a wrong floor decides
# whether a host keeps its build cache.
octal="$tmp/octal"
make_cargo_target "$octal/repo/target"
touch "$octal/repo/target/old.rlib"
age_tree "$octal" 30

output="$(env bash -c 'source "$1"; reclaim_stale_build_output "$2" "$3" "$4"' _ "$subject" "$octal" 7 08 2>&1)"
pass_or_fail "a zero-padded floor is read as decimal, not octal" \
  "$([[ "$output" != *"error"* && "$output" != *"value too great"* && "$output" == *"GiB"* ]] && echo 1 || echo 0)" \
  "got: $output"

echo
if [[ "$failed_assertions" -eq 0 ]]; then
  echo "all ${tests_run} checks passed"
  exit 0
fi
echo "${failed_assertions} of ${tests_run} checks failed"
exit 1
