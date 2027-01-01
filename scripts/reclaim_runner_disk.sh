#!/usr/bin/env bash
#
# Reclaim stale space on a self-hosted runner's work volume.
#
# The pool's hosts are long-lived and nothing ever takes anything off them, so
# free space only moves one way. #12794 is what that looks like when it lands:
# two volumes below the sign-off floor at the same time (26 GiB then 1 GiB, and
# 5 GiB) while two other hosts in the same pool sat at 163 and 536 GiB. The
# recovery was an operator deleting things by hand.
#
# The preflight checks that already exist -- `scripts/preflight_build_disk.sh`
# for the build path, `scripts/signoff` for the sign-off path -- report a full
# volume at the point it is detectable instead of minutes later from inside the
# compiler. Neither reclaims anything. This does.
#
# What it does NOT do is bound a single run: `/opt/github-runner-01` went from
# 26 GiB to 1 GiB in 6.2 hours of active building, and no periodic sweep
# prevents that. This bounds the baseline a long-lived host accumulates between
# runs, which is a different problem with the same symptom.
#
# ## Why deleting here is safe when deleting by path alone is not
#
# Several runner instances share one volume, so a sweep that walks the volume
# can delete a live build out from under a sibling. Two rules avoid it, and
# every candidate below satisfies both:
#
#   1. Nothing outside this runner instance's own work root is ever a
#      candidate. A job owns its instance for its whole duration, so while this
#      runs, that instance has no other job. Sibling instances keep their own
#      work roots on the same volume and are never walked.
#   2. Nothing modified within the age threshold is ever a candidate. The
#      workspace this job is using is rewritten by the checkout that put this
#      script there, so an age filter cannot select it -- but the rule is
#      enforced explicitly as well rather than relying on that.
#
# The one exception to leaving `_tool` alone is a superseded CodeQL CLI under
# this instance's `_tool/CodeQL`. `github/codeql-action` looks that version up
# by name and, when the directory or its `.complete` marker is missing,
# downloads the bundle again. The newest two versions stay, and so does any
# version touched within the age threshold. Every other tool under `_tool`
# stays. See `reclaim_superseded_codeql`.
#
# When free space is below the floor, the sweep first prints a read-only disk
# inventory: `df`, then the largest directories it can measure. The inventory
# never deletes, never follows symlinks, never crosses filesystems, and never
# prints file contents or environment values. It is time-bounded and treats a
# permission error as "unreadable", not as a reason to stop. Dry-run still
# prints it: a host below the floor needs the reading whether or not this run
# is allowed to delete.
#
# Usage: scripts/reclaim_runner_disk.sh [--dry-run] [--root <dir>]
#                                       [--max-age-days <n>] [--free-gib <n>]
#
# Environment:
#   RUNNER_WORKSPACE     Set by Actions to <work-root>/<repo>. Its parent is the
#                        work root, and it is itself the one workspace this job
#                        is using, so it is excluded by name.
#   RUNNER_TEMP          This job's scratch directory. Excluded by name for the
#                        same reason.
#   RECLAIM_MAX_AGE_DAYS Default age threshold in days (default: 7), overridden
#                        by --max-age-days. A week keeps the warm build cache
#                        that makes an incremental sign-off finish in minutes
#                        rather than hours, and drops what no branch built on
#                        this host has needed since.
#   RECLAIM_FREE_GIB     Free space (GiB) at or above which build output and
#                        superseded CodeQL bundles are left alone entirely
#                        (default: 150), overridden by --free-gib. See
#                        `reclaim_stale_build_output` and
#                        `reclaim_superseded_codeql`.
#   RECLAIM_INVENTORY_PATH_TIMEOUT
#                        Seconds one inventory walk may run (default: 45).
#   RECLAIM_INVENTORY_BUDGET_SEC
#                        Seconds the whole inventory may run (default: 480).
#   RECLAIM_INVENTORY_HOST
#                        1 forces host-wide candidate paths; 0 restricts the
#                        inventory to the work root. Unset, host paths are
#                        included when the work root ends in `/_work`, which is
#                        the layout Actions uses.
#
# Exit status:
#   0   the sweep completed; everything it selected came off
#   1   the sweep ran to the end but at least one removal failed
#   64  invoked wrongly -- no work root, a bad flag, a bad value
#
# 1 rather than stopping at the first failure: one unremovable entry says
# nothing about the rest of the volume, so the run carries on and reports at the
# end. See SWEEP_FAILURES.

set -uo pipefail

readonly DEFAULT_MAX_AGE_DAYS=7

# How many CodeQL CLI versions to keep, newest first by version sort, even
# when those directories are older than the age threshold. The action asks
# for one version at a time and downloads a missing one; keeping two covers
# the version a current job wants and the one a job already in flight may
# still have resolved.
readonly CODEQL_VERSIONS_KEPT=2

# Free space at or above which a host's build output and superseded CodeQL
# versions are left alone entirely.
#
# 150 GiB is the floor a sweep uses when nothing overrides it. On 25 Dec 2026
# the scheduled sweep whose floor was 100 GiB found
# spiceai-macos-macmini-runner-04-01 at 103 GiB free and
# spiceai-macos-macmini-runner-06-01 at 108 GiB free, logged that each host
# was at or above the 100 GiB floor, and reclaimed 0 GiB on both
# (https://github.com/spiceai/spiceai/actions/runs/51787026643). A later
# sweep with the floor at 150 GiB took runner-04 from 106 GiB to 172 GiB and
# runner-01 from 140 GiB to 156 GiB, and left a host already at 157 GiB
# untouched (https://github.com/spiceai/spiceai/actions/runs/51824588862).
# A sign-off on runner-06 that started at 110 GiB finished
# (https://github.com/spiceai/spiceai/actions/runs/51740464254), so 150 sits
# above the band the 100 GiB floor skipped.
#
# The cost is that more hosts lose build output older than 7 days and
# superseded CodeQL versions. A pruned target directory is a colder
# incremental build, and a colder sign-off runs against a step budget whose
# expiry publishes `signoff=failure`. The 7-day age rule and the newest-two
# CodeQL rule stay, so a warm cache and the versions a current job needs are
# kept. A host at or above 150 GiB still keeps both.
readonly DEFAULT_FREE_GIB=150

# Inventory bounds. A walk of a cargo target directory can take minutes; a
# host whose volume is already in trouble cannot spend the job's whole
# timeout on measurement. Per-path and overall caps keep the reading useful
# without holding the runner.
readonly DEFAULT_INVENTORY_PATH_TIMEOUT=45
readonly DEFAULT_INVENTORY_BUDGET_SEC=480
readonly INVENTORY_TOP_N=25

# Exit status for a usage error, distinct from 1 so a caller can tell "this
# script was invoked wrongly" from "the sweep hit a problem".
readonly EXIT_USAGE=64

# The signature line every `cargo` target directory carries in its
# CACHEDIR.TAG, per the Cache Directory Tagging Specification. Requiring it is
# what makes pruning inside a workspace precise: a directory holding this file
# is build output by cargo's own declaration, so a name-based guess about which
# directories are `target/` -- and the chance of walking into source under a
# directory that merely happens to be called `target` -- does not arise.
readonly CACHEDIR_SIGNATURE='Signature: 8a477f597d28d172789f06886806bc55'

# The producer line cargo writes beneath the signature. Required as well,
# because the signature alone is the *specification's* marker rather than
# cargo's: it is a fixed string every tool implementing the spec writes, so
# `restic`, `borg` and others tag their caches with the identical first line.
# Discovery walks the whole work root, so matching the signature alone would
# hand any of their caches to a prune whose safety argument -- that a rebuild
# is the worst case -- is an argument about cargo and holds for nothing else.
#
# Failing this match is the safe direction: a cargo that reworded its tag would
# leave build output unswept, which is the condition the host was already in.
readonly CARGO_PRODUCER_LINE='# This file is a cache directory tag created by cargo.'

info() { printf '%s\n' "$*" >&2; }

# Report rather than remove. Set by --dry-run; defaulted here so the unit tests,
# which source this file to reach one function at a time, never meet it unset.
DRY_RUN="${DRY_RUN:-0}"

# Removals that failed. Counted rather than fatal: a permission or I/O error on
# one entry says nothing about the rest of the volume, and the run that stops at
# the first one reclaims less than the run that carries on. But a sweep that
# reclaimed nothing must not report success -- the whole point of the schedule
# is that nobody watches it, so green has to mean the space was actually taken
# back. `main` returns 1 when this is non-zero, which `EXIT_USAGE` already
# distinguishes from "the script was invoked wrongly".
#
# Defaulted like DRY_RUN so a test sourcing one function never meets it unset.
SWEEP_FAILURES="${SWEEP_FAILURES:-0}"

# Free space in GiB on the volume holding "$1". Prints an integer; returns
# non-zero when `df` is absent or unparseable, so a host whose df cannot be read
# still gets swept -- the reading is for the report, not for a decision.
free_gib() {
  local path="$1" free
  command -v df >/dev/null 2>&1 || return 1
  # -k for 1024-byte blocks on both macOS (whose df defaults to 512) and Linux.
  free=$(df -Pk "$path" 2>/dev/null | awk 'NR==2 { print int($4 / 1048576) }') || return 1
  [[ "$free" =~ ^[0-9]+$ ]] || return 1
  printf '%s\n' "$free"
}

# The work root to sweep: the parent of RUNNER_WORKSPACE. Actions sets that to
# <work-root>/<repo>, so its parent is the directory holding every workspace,
# `_temp`, and the rest of the instance's state.
work_root_from_env() {
  local workspace="${RUNNER_WORKSPACE:-}"
  [[ -n "$workspace" ]] || return 1
  printf '%s\n' "$(dirname "$workspace")"
}

# True when the directory is a cargo target directory, by its own CACHEDIR.TAG.
# Both lines are required: the signature says the directory is a cache, and the
# producer line says whose. Only the second one narrows this to cargo.
is_cargo_target_dir() {
  local dir="$1"
  local tag="$dir/CACHEDIR.TAG"
  [[ -d "$dir" && -f "$tag" ]] || return 1
  grep -qF "$CACHEDIR_SIGNATURE" "$tag" 2>/dev/null || return 1
  grep -qF "$CARGO_PRODUCER_LINE" "$tag" 2>/dev/null
}

# The workspace this job is running out of, which must survive the sweep
# whatever its age. RUNNER_WORKSPACE names it on a runner; away from one -- an
# operator running this by hand with --root -- the script's own location does,
# and answering nothing there would leave the one tree we are certain is in use
# protected only by its mtimes.
live_workspace() {
  local from_env="${RUNNER_WORKSPACE:-}"
  if [[ -n "$from_env" ]]; then
    printf '%s\n' "${from_env%/}"
    return 0
  fi
  # <repo-checkout>/scripts/this-script -> the directory holding the checkout,
  # which is what a work root lists.
  local script_dir
  script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd) || return 1
  printf '%s\n' "$(dirname "$(dirname "$script_dir")")"
}

# True when nothing in the top few levels of "$1" has been modified within
# "$2" days -- i.e. no job has used this workspace recently.
#
# Depth-limited on purpose. A checkout rewrites the repository root on every job
# that uses a workspace, so recent use is always visible within a few levels,
# and probing that far costs a directory read rather than a walk of a target
# directory holding hundreds of thousands of files.
workspace_is_stale() {
  local dir="$1" days="$2" recent rc
  [[ -d "$dir" ]] || return 1

  # Not piped to `head`, deliberately. Cutting the walk short would be the
  # obvious optimisation, but with `pipefail` set the SIGPIPE that closing the
  # pipe sends `find` is indistinguishable from the walk having failed -- and
  # the two must not be confused, per below. A depth-3 listing is a few
  # thousand lines at worst.
  recent=$(find "$dir" -maxdepth 3 -mtime "-${days}" -print 2>/dev/null)
  rc=$?

  # Fail closed: a walk that errored produces no output, which is byte-for-byte
  # what "nothing here is recent" looks like, and the caller deletes the whole
  # workspace on that answer. An unreadable directory must keep its workspace,
  # not lose it -- the age rule is a safety rule, so its unknown case belongs on
  # the safe side.
  (( rc == 0 )) || return 1

  [[ -z "$recent" ]]
}

# True when nothing anywhere beneath "$1" has been modified within "$2" days.
#
# `-mtime` on an entry answers for that entry alone, and a directory's own mtime
# moves only when something is added to or removed from it -- not when a file
# already inside it is rewritten. So scratch last restructured a fortnight ago,
# holding a file the running job overwrote a minute ago, still presents as old.
# `reclaim_temp` selects by the entry's own mtime and then deletes recursively,
# so without this the live-scratch exclusion its comments promise does not hold
# on the stock layout, where the name check cannot fire.
#
# Unbounded depth, unlike `workspace_is_stale`: that one can stop at the level a
# checkout is guaranteed to rewrite, whereas job scratch has no such layer and
# is small enough to walk whole.
tree_is_stale() {
  local dir="$1" days="$2" recent rc
  [[ -e "$dir" ]] || return 1

  recent=$(find "$dir" -mtime "-${days}" -print 2>/dev/null)
  rc=$?

  # Fail closed, for the reason `workspace_is_stale` does: a walk that errored
  # prints nothing, which is byte-for-byte what "nothing here is recent" looks
  # like, and the caller deletes on that answer.
  (( rc == 0 )) || return 1

  [[ -z "$recent" ]]
}

# Remove "$1", or report it under --dry-run. Prints one line either way so the
# run log names everything the sweep touched.
remove_path() {
  local path="$1" reason="$2"
  if [[ "$DRY_RUN" == "1" ]]; then
    info "would remove (${reason}): ${path}"
    return 0
  fi
  info "removing (${reason}): ${path}"
  # `rm -rf` is silent about a path that was never there, so a non-zero status
  # here is a real failure to remove something that is: a permission denial, a
  # busy file, an I/O error. Report it and keep going.
  if ! rm -rf "$path"; then
    info "failed to remove: ${path}"
    SWEEP_FAILURES=$((SWEEP_FAILURES + 1))
    return 1
  fi
}

# Orphaned job scratch. Actions clears `_temp` between jobs on a healthy run, so
# what survives past the threshold is what a killed or timed-out job left --
# and #12794's hosts have had plenty of both.
reclaim_temp() {
  local root="$1" days="$2" entry
  # Assigned separately from `root`: bash declares every name in one `local`
  # before assigning any of them, so a later initialiser reading an earlier name
  # sees it unset and aborts the function under `set -u`.
  local temp_dir="$root/_temp"
  [[ -d "$temp_dir" ]] || return 0

  local live_temp="${RUNNER_TEMP:-}"
  live_temp="${live_temp%/}"

  while IFS= read -r entry; do
    [[ -n "$entry" ]] || continue
    # Whatever this job is using, whatever its age. On stock Actions RUNNER_TEMP
    # *is* `_temp`, so no entry beneath it can equal it and the age rule is what
    # actually protects the running job. The name check covers the other layout,
    # where RUNNER_TEMP points at a per-job directory inside `_temp`: there an
    # idle-then-resumed runner really can present the live scratch as old, and
    # only this catches it.
    if [[ -n "$live_temp" ]]; then
      [[ "${entry%/}" == "$live_temp" || "$live_temp" == "${entry%/}"/* ]] && continue
    fi
    # The walk below matched this entry's own mtime, which says nothing about
    # what is inside it -- and the removal is recursive. On the stock layout,
    # where the name check above cannot fire, this is the only thing standing
    # between a file the running job just rewrote and an `rm -rf` of the
    # directory holding it.
    tree_is_stale "$entry" "$days" || continue
    remove_path "$entry" "orphaned job scratch"
  done < <(find "$temp_dir" -mindepth 1 -maxdepth 1 -mtime "+${days}" 2>/dev/null)
}

# Whole workspaces for repositories nobody has built on this host lately. Each
# one holds a full checkout and its build output, so this is where a host that
# has served several repositories keeps most of its dead weight.
reclaim_workspaces() {
  local root="$1" days="$2" entry base
  local live
  live=$(live_workspace) || live=""

  while IFS= read -r entry; do
    [[ -n "$entry" ]] || continue
    base=$(basename "$entry")
    # Runner-internal state: `_temp` is handled above with its own exclusion,
    # and `_actions` holds action checkouts a running job resolves lazily, so
    # an old-but-in-use entry is reachable there in a way it is not for a
    # workspace. `_tool` is left alone here too: superseded CodeQL versions
    # are the only entries under it this sweep removes, and only through
    # `reclaim_superseded_codeql`, which keeps the newest versions and every
    # other tool.
    [[ "$base" == _* ]] && continue
    [[ -n "$live" && "${entry%/}" == "$live" ]] && continue
    workspace_is_stale "$entry" "$days" || continue
    remove_path "$entry" "workspace unused for ${days}d"
  done < <(find "$root" -mindepth 1 -maxdepth 1 -type d 2>/dev/null)
}

# Stale build output inside the workspaces that survive, which on this pool is
# where the space actually is: the sweep above cannot touch the workspace this
# job is using, and that is the one holding the target directory every sign-off
# has been writing into.
#
# Pruning by file age is what `cargo sweep` does and what cargo is built to
# tolerate: a missing artifact or fingerprint is rebuilt, so the cost of being
# wrong here is a rebuild, never a wrong build. Files newer than the threshold
# stay, so the cache that makes an incremental build fast survives the sweep.
#
# Gated on free space, unlike the two above. Job scratch a killed job orphaned
# and a workspace nobody has built in a week are dead weight on any host, but a
# target directory is the warm cache an incremental build depends on, and
# pruning it on a host with 536 GiB free buys space nobody needed at the cost of
# a colder build -- which on this pool is measured in hours against a step
# budget that publishes a code-failure verdict when it expires. So a host above
# the floor keeps its cache, and one below it does not.
reclaim_stale_build_output() {
  local root="$1" days="$2" floor="$3" tag target_dir accepted
  local free
  if free=$(free_gib "$root"); then
    # `10#` forces base 10 on both operands. Bash arithmetic reads a leading
    # zero as octal, so a floor of `08` is an arithmetic error rather than
    # 8 GiB, and `0100` would silently mean 64 -- a wrong floor decides whether
    # a host keeps its build cache.
    if (( 10#$free >= 10#$floor )); then
      info "free space is ${free} GiB, at or above the ${floor} GiB floor — leaving build output alone"
      return 0
    fi
    info "free space is ${free} GiB, below the ${floor} GiB floor — pruning stale build output"
  else
    # No reading is not a reason to skip: the hosts this exists for are the ones
    # whose volume is in trouble, and a host whose `df` cannot be read is not
    # evidence of a healthy one.
    info "could not measure free space — pruning stale build output anyway"
  fi

  # Collected in full before any of it is swept, rather than filtered as it
  # arrives. `find` emits a directory's entries in the order the filesystem
  # returns them, not sorted and not ancestors-first: a nested target directory
  # is reported before its ancestor whenever `package/` happens to precede
  # `CACHEDIR.TAG` in the parent's listing. Deciding nesting against a partial
  # list therefore sweeps the same files twice and reports two directories where
  # there is one.
  local -a found=()
  while IFS= read -r tag; do
    [[ -n "$tag" ]] || continue
    target_dir=$(dirname "$tag")
    is_cargo_target_dir "$target_dir" || continue
    found+=("$target_dir")
  done < <(find "$root" -type f -name CACHEDIR.TAG 2>/dev/null)

  local -i pruned=0
  for target_dir in ${found[@]+"${found[@]}"}; do
    # Nested inside another one found anywhere in the sweep -- cargo puts one
    # under `target/package/` for a packaged crate, and a vendored checkout can
    # carry its own -- so it is already covered by its ancestor.
    local nested=0
    for accepted in ${found[@]+"${found[@]}"}; do
      [[ "$target_dir" == "$accepted"/* ]] && { nested=1; break; }
    done
    (( nested )) && continue

    if [[ "$DRY_RUN" == "1" ]]; then
      local count
      count=$(find "$target_dir" -type f ! -name CACHEDIR.TAG -mtime "+${days}" 2>/dev/null | wc -l | tr -d ' ')
      info "would prune ${count} file(s) older than ${days}d from: ${target_dir}"
      pruned+=1
      continue
    fi

    # Keep discovery markers, including those of nested targets, so later
    # sweeps can still identify build output after its artifacts age out.
    info "pruning files older than ${days}d from: ${target_dir}"
    # stderr is dropped -- a walk this wide reports every unreadable entry and
    # the log is for an operator, not a debugger -- so the exit status is the
    # only signal that the prune did not do what the line above just announced.
    if ! find "$target_dir" -type f ! -name CACHEDIR.TAG -mtime "+${days}" -delete 2>/dev/null; then
      info "failed to prune some files from: ${target_dir}"
      SWEEP_FAILURES=$((SWEEP_FAILURES + 1))
    fi
    # Directories the prune emptied. Left behind they cost nothing but noise,
    # and cargo recreates whatever it needs. Not counted as a sweep failure:
    # the space was already reclaimed by the prune above, and an empty directory
    # that survives costs an inode.
    find "$target_dir" -mindepth 1 -type d -empty -delete 2>/dev/null || true
    pruned+=1
  done

  info "build output directories swept: ${pruned}"
}

# True when "$1" is a CodeQL tool-cache version directory name. The action
# stores a bundle at `_tool/CodeQL/<version>/`, and `findAllVersions` only
# recognises a name `semver` accepts. Anything else under that directory is
# left alone.
codeql_version_name() {
  [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
}

# Size of "$1" in KiB, without following symlinks. Prints nothing when `du`
# cannot measure the tree.
codeql_tree_kib() {
  local path="$1" kib
  kib=$(du -sk -P "$path" 2>/dev/null | awk 'NR==1 { print $1 }') || return 1
  [[ "$kib" =~ ^[0-9]+$ ]] || return 1
  printf '%s\n' "$kib"
}

# Remove one CodeQL version directory and the `.complete` markers that make
# the action treat it as installed. Markers come off first: if the directory
# removal then fails, the leftover tree no longer looks complete, and the
# next CodeQL job downloads the version again. The marker lives inside the
# version directory (`<version>/<arch>.complete`); a sibling
# `<version>.complete` is removed too if one is there.
remove_codeql_version() {
  local codeql_dir="$1" version="$2" kib="$3"
  local version_dir="$codeql_dir/$version"
  local marker

  if [[ "$DRY_RUN" == "1" ]]; then
    info "would remove CodeQL ${version} (${kib} KiB): ${version_dir}"
    return 0
  fi

  info "removing CodeQL ${version} (${kib} KiB): ${version_dir}"

  while IFS= read -r marker; do
    [[ -n "$marker" ]] || continue
    # `rm -f` on a symlink removes the link, not the target.
    if ! rm -f "$marker"; then
      info "failed to remove: ${marker}"
      SWEEP_FAILURES=$((SWEEP_FAILURES + 1))
      return 1
    fi
  done < <(find "$version_dir" -maxdepth 1 -name '*.complete' -print 2>/dev/null)

  if [[ -e "$codeql_dir/${version}.complete" || -L "$codeql_dir/${version}.complete" ]]; then
    if ! rm -f "$codeql_dir/${version}.complete"; then
      info "failed to remove: ${codeql_dir}/${version}.complete"
      SWEEP_FAILURES=$((SWEEP_FAILURES + 1))
      return 1
    fi
  fi

  if ! rm -rf "$version_dir"; then
    info "failed to remove: ${version_dir}"
    SWEEP_FAILURES=$((SWEEP_FAILURES + 1))
    return 1
  fi
}

# Superseded CodeQL CLI bundles in this runner instance's own tool cache.
#
# `github/codeql-action` at the pin this repository uses writes a combined
# bundle to `$RUNNER_TOOL_CACHE/CodeQL/<version>/<arch>` and then writes
# `<arch>.complete` beside that directory. On these runners the tool cache is
# `<work root>/_tool`. A later job calls `toolcache.find("CodeQL", version)`,
# which requires both the architecture directory and the marker. A miss
# downloads the bundle again and rewrites both. The workflow does not set
# `tools: toolcache`, so a missing version is not treated as "use whatever is
# already cached". The action deletes tool-cache bundles only on GitHub-hosted
# runners, which is why superseded versions accumulate here.
#
# A runner instance runs one job at a time, so this sweep and a CodeQL job
# never occupy the same instance together. The next CodeQL job on the
# instance downloads any version this removed.
#
# Only when free space is below the floor, matching the build-output gate: a
# host that already has the space keeps the cache. The newest
# CODEQL_VERSIONS_KEPT versions by version sort stay, and so does any version
# with a file touched inside the age threshold. Symlinks are not followed,
# and nothing outside `<work root>/_tool/CodeQL` is a candidate. Other tools
# under `_tool` are not named here and are not removed.
reclaim_superseded_codeql() {
  local root="$1" days="$2" floor="$3"
  local free tool_dir codeql_dir entry base version kib ordered_text
  local -a versions=()
  local -a ordered=()
  local -i index=0
  local -i kept=0

  if free=$(free_gib "$root"); then
    if (( 10#$free >= 10#$floor )); then
      info "free space is ${free} GiB, at or above the ${floor} GiB floor — leaving CodeQL tool cache alone"
      return 0
    fi
    info "free space is ${free} GiB, below the ${floor} GiB floor — pruning superseded CodeQL versions"
  else
    info "could not measure free space — pruning superseded CodeQL versions anyway"
  fi

  tool_dir="$root/_tool"
  codeql_dir="$tool_dir/CodeQL"

  # A symlink here would make every path below it resolve somewhere this
  # sweep is not allowed to delete. Leave the link and whatever it points at.
  if [[ -L "$tool_dir" || -L "$codeql_dir" ]]; then
    info "leaving CodeQL tool cache alone: ${codeql_dir} is reached through a symlink"
    return 0
  fi
  [[ -d "$codeql_dir" ]] || return 0

  while IFS= read -r entry; do
    [[ -n "$entry" ]] || continue
    base=$(basename "$entry")
    codeql_version_name "$base" || continue
    # `find` without -L does not report a symlink as a directory, but the
    # check stays so a later change to the walk cannot follow one.
    [[ -L "$entry" ]] && continue
    [[ -d "$entry" ]] || continue
    versions+=("$base")
  done < <(find "$codeql_dir" -mindepth 1 -maxdepth 1 -print 2>/dev/null)

  (( ${#versions[@]} > 0 )) || return 0

  if ! ordered_text=$(printf '%s\n' "${versions[@]}" | sort -V -r); then
    info "leaving CodeQL tool cache alone: version sort failed"
    return 0
  fi
  while IFS= read -r version; do
    [[ -n "$version" ]] || continue
    ordered+=("$version")
  done <<< "$ordered_text"

  for version in ${ordered[@]+"${ordered[@]}"}; do
    index=$((index + 1))
    entry="$codeql_dir/$version"
    # Re-check immediately before measuring or removing. The listing above is
    # not a lock, and a path that became a symlink must not be followed.
    if [[ -L "$entry" || ! -d "$entry" ]]; then
      info "leaving CodeQL ${version} alone: ${entry} is not a directory in this tool cache"
      continue
    fi
    if ! kib=$(codeql_tree_kib "$entry"); then
      info "leaving CodeQL ${version} alone: could not measure ${entry}"
      continue
    fi

    if (( index <= CODEQL_VERSIONS_KEPT )); then
      info "keeping CodeQL ${version} (${kib} KiB): newest ${CODEQL_VERSIONS_KEPT} versions"
      kept=$((kept + 1))
      continue
    fi
    if ! tree_is_stale "$entry" "$days"; then
      info "keeping CodeQL ${version} (${kib} KiB): touched within ${days}d"
      kept=$((kept + 1))
      continue
    fi
    remove_codeql_version "$codeql_dir" "$version" "$kib" || true
  done

  info "CodeQL versions kept: ${kept}"
}

# Kill "$1" and every descendant. `ps` argument spelling differs between
# macOS and Linux; listing pid and ppid is portable enough for a watchdog.
kill_tree() {
  local pid="$1" child
  [[ -n "$pid" ]] || return 0
  while IFS= read -r child; do
    [[ -n "$child" && "$child" != "$pid" ]] || continue
    kill_tree "$child"
  done < <(ps -ax -o pid= -o ppid= 2>/dev/null | awk -v p="$pid" '$2 == p { print $1 }')
  kill -TERM "$pid" 2>/dev/null || true
}

# Run "$@" and stream stdout. Returns 124 when the command is still running
# after "$1" seconds, matching GNU `timeout`. Stderr is discarded: an
# inventory walk of a live runner reports every unreadable directory, and
# the log is for sizes, not for a permission dump.
#
# Does not write a temp file. The hosts this exists for are the ones whose
# volume is already full, so the inventory must not need free space to run.
run_timed() {
  local secs="$1"
  shift
  local pid watcher rc
  "$@" 2>/dev/null &
  pid=$!
  (
    sleep "$secs"
    kill_tree "$pid"
    sleep 1
    kill -KILL "$pid" 2>/dev/null || true
  ) >/dev/null 2>&1 &
  watcher=$!
  wait "$pid"
  rc=$?
  kill_tree "$watcher"
  wait "$watcher" 2>/dev/null || true
  # A command killed by the watchdog exits 143 (TERM) or 137 (KILL). Treat
  # either as a timeout so the caller can say so rather than "unreadable".
  if (( rc == 143 || rc == 137 )); then
    return 124
  fi
  return "$rc"
}

# Seconds left in the inventory budget that started at "$1". Prints 0 when
# the budget is exhausted.
inventory_remaining_sec() {
  local started="$1" budget="$2" elapsed
  elapsed=$((SECONDS - started))
  if (( elapsed >= budget )); then
    printf '0\n'
    return 0
  fi
  printf '%s\n' "$((budget - elapsed))"
}

# True when the inventory should also measure host-wide caches, sibling
# runner instances, and temporary directories. A work root ending in `/_work`
# is the Actions layout; a unit-test `--root` under a temp directory is not,
# so the suite does not walk the machine it happens to be running on.
inventory_includes_host_paths() {
  local root="$1"
  case "${RECLAIM_INVENTORY_HOST:-}" in
    1) return 0 ;;
    0) return 1 ;;
  esac
  [[ "${root%/}" == */_work ]]
}

# Candidate directories the inventory measures. One path per line. Missing
# paths are still listed so the log shows they were checked.
inventory_candidate_paths() {
  local root="$1"
  local parent home candidate
  root="${root%/}"
  printf '%s\n' "$root"

  parent=$(dirname "$root")
  if [[ -n "$parent" && "$parent" != "$root" && "$parent" != "/" ]]; then
    printf '%s\n' "$parent"
  fi

  inventory_includes_host_paths "$root" || return 0

  # Sibling runner instances share the volume. The sweep never deletes
  # outside this instance's work root; the inventory still has to see them,
  # because that is one of the places the missing space can sit.
  if [[ "$parent" == /opt/github-runner-* ]]; then
    for candidate in /opt/github-runner-*; do
      [[ -e "$candidate" || -L "$candidate" ]] || continue
      printf '%s\n' "$candidate"
    done
  fi

  for candidate in \
    /var/tmp \
    /var/tmp/spiceio-cache \
    /private/tmp \
    /tmp \
    /opt/homebrew \
    /usr/local/Homebrew \
    /usr/local/Cellar \
    /usr/local \
    /Library/Caches \
    /Users/runner \
    /Users/runner/Library/Caches \
    /Users/runner/Library/Developer/CoreSimulator \
    /Users/runner/Library/Containers/com.docker.docker \
    /Users/runner/.cargo \
    /Users/runner/.rustup \
    /home/runner \
    /home/runner/.cargo \
    /home/runner/.rustup \
    /home/runner/.cache \
    /var/lib/docker \
    /opt/homebrew/var/homebrew
  do
    printf '%s\n' "$candidate"
  done

  # `$HOME` during the reclaim step is the runner user's home. During
  # checkout, Actions overrides HOME to a directory under `_temp`; skip that
  # so the inventory does not mistake job scratch for the cargo cache.
  home="${HOME:-}"
  if [[ -n "$home" && "$home" != "$root" && "$home" != "$root"/* ]]; then
    for candidate in \
      "$home" \
      "$home/.cargo" \
      "$home/.rustup" \
      "$home/.cache" \
      "$home/Library/Caches" \
      "$home/Library/Developer/CoreSimulator" \
      "$home/Library/Containers/com.docker.docker"
    do
      printf '%s\n' "$candidate"
    done
  fi

  if [[ -n "${TMPDIR:-}" ]]; then
    printf '%s\n' "${TMPDIR%/}"
  fi
}

# Print `df` for the work volume and for every mounted filesystem. Read-only.
inventory_print_df() {
  local root="$1"
  info "df for the work volume:"
  if command -v df >/dev/null 2>&1; then
    df -Pk "$root" 2>/dev/null | while IFS= read -r line; do
      info "$line"
    done
    info "df for mounted filesystems:"
    df -Pk 2>/dev/null | while IFS= read -r line; do
      info "$line"
    done
  else
    info "df is not available"
  fi
}

# APFS local snapshots and purgeable space, when the host has the tools.
# Names and sizes only.
inventory_print_apfs() {
  local root="$1" line
  if command -v tmutil >/dev/null 2>&1; then
    info "APFS local snapshots:"
    if ! run_timed 15 tmutil listlocalsnapshots / 2>/dev/null | while IFS= read -r line; do
      info "$line"
    done; then
      info "could not list APFS local snapshots"
    fi
  fi
  if command -v diskutil >/dev/null 2>&1; then
    info "volume space (including purgeable, when reported):"
    # Size fields only. The rest of `diskutil info` is identifiers the
    # inventory does not need.
    diskutil info "$root" 2>/dev/null | awk '
      /Volume Name|File System Personality|Disk Size|Volume Free Space|Volume Available Space|Container Free Space|Volume Used Space|Purgeable/ {
        print
      }
    ' | while IFS= read -r line; do
      info "$line"
    done
  fi
}

# Convert a `du -k` size to a short GiB string for the log.
kib_to_gib() {
  awk -v k="$1" 'BEGIN { printf "%.1f", k / 1048576 }'
}

# Measure one directory without following symlinks or crossing filesystems.
# Prints `du -k -d "$3"` output on stdout. Returns 0, 124 on timeout, or
# non-zero when the path cannot be measured.
measure_dir() {
  local path="$1" timeout_sec="$2" depth="$3"
  [[ -e "$path" || -L "$path" ]] || return 1
  # A symlink is reported as a symlink and not walked: following it would
  # attribute another tree's bytes to this path, or walk off the volume.
  if [[ -L "$path" ]]; then
    return 2
  fi
  [[ -d "$path" ]] || return 1
  # `-P` never follows symlinks, `-x` never crosses filesystems, `-k` is
  # 1024-byte units on both macOS and Linux.
  run_timed "$timeout_sec" du -x -k -P -d "$depth" "$path"
}

# Read-only inventory of the work root and, on a runner, of the host paths
# that sit outside the current sweep. Prints directory paths and sizes only.
inventory_disk() {
  local root="$1"
  local path_timeout="${RECLAIM_INVENTORY_PATH_TIMEOUT:-$DEFAULT_INVENTORY_PATH_TIMEOUT}"
  local budget="${RECLAIM_INVENTORY_BUDGET_SEC:-$DEFAULT_INVENTORY_BUDGET_SEC}"
  local started remaining timeout_sec listing line size path depth rc entry
  local seen="" total_kib=""
  local ranked_count=0
  local -a ranked=()

  if [[ ! "$path_timeout" =~ ^[0-9]+$ ]] || (( 10#$path_timeout < 1 )); then
    path_timeout="$DEFAULT_INVENTORY_PATH_TIMEOUT"
  fi
  if [[ ! "$budget" =~ ^[0-9]+$ ]] || (( 10#$budget < 1 )); then
    budget="$DEFAULT_INVENTORY_BUDGET_SEC"
  fi

  info "disk inventory (read-only): measuring directory sizes without deleting"
  inventory_print_df "$root"
  inventory_print_apfs "$root"

  started=$SECONDS
  info "candidate directory sizes:"

  while IFS= read -r path; do
    [[ -n "$path" ]] || continue
    case "${seen}" in
      *"|${path}|"*) continue ;;
    esac
    seen="${seen}|${path}|"

    remaining=$(inventory_remaining_sec "$started" "$budget")
    if (( remaining == 0 )); then
      info "inventory budget exhausted; remaining paths not measured"
      break
    fi
    timeout_sec=$path_timeout
    if (( remaining < timeout_sec )); then
      timeout_sec=$remaining
    fi

    if [[ ! -e "$path" && ! -L "$path" ]]; then
      info "absent: ${path}"
      continue
    fi
    if [[ -L "$path" ]]; then
      info "symlink, not followed: ${path}"
      continue
    fi
    if [[ ! -d "$path" ]]; then
      info "not a directory: ${path}"
      continue
    fi
    if [[ ! -r "$path" || ! -x "$path" ]]; then
      info "unreadable: ${path}"
      continue
    fi

    # Depth 3 on the work root so a workspace checkout's `target/` is
    # visible; depth 1 elsewhere, which still walks the tree to compute
    # the total and reports immediate children.
    depth=1
    [[ "${path%/}" == "${root%/}" ]] && depth=3

    listing=$(measure_dir "$path" "$timeout_sec" "$depth")
    rc=$?
    if (( rc == 124 )); then
      info "timed out measuring: ${path}"
      continue
    fi
    if [[ -z "$listing" ]]; then
      info "unreadable: ${path}"
      continue
    fi

    total_kib=""
    while IFS= read -r line; do
      [[ -n "$line" ]] || continue
      size="${line%%$'\t'*}"
      if [[ "$size" == "$line" ]]; then
        size="${line%% *}"
      fi
      entry="${line#*$'\t'}"
      if [[ "$entry" == "$line" ]]; then
        entry="${line#* }"
      fi
      [[ "$size" =~ ^[0-9]+$ ]] || continue
      if [[ "${entry%/}" == "${path%/}" ]]; then
        total_kib="$size"
      fi
      ranked+=("${size}"$'\t'"${entry}")
      ranked_count=$((ranked_count + 1))
    done <<< "$listing"

    if [[ -n "$total_kib" ]]; then
      info "$(printf '%s KiB (%s GiB)\t%s' "$total_kib" "$(kib_to_gib "$total_kib")" "$path")"
    else
      info "unreadable: ${path}"
    fi
  done < <(inventory_candidate_paths "$root")

  info "largest directories measured:"
  if (( ranked_count == 0 )); then
    info "none"
  else
    printf '%s\n' "${ranked[@]}" | sort -nr | awk -v n="$INVENTORY_TOP_N" '
      NR <= n { print }
    ' | while IFS= read -r line; do
      size="${line%%$'\t'*}"
      path="${line#*$'\t'}"
      info "$(printf '%s KiB (%s GiB)\t%s' "$size" "$(kib_to_gib "$size")" "$path")"
    done
  fi

  info "disk inventory complete"
}

# Inventory when free space is below the floor, including when `df` cannot
# be read: an unreadable volume is not evidence of a healthy one. Dry-run
# does not skip this; the inventory deletes nothing.
maybe_inventory_disk() {
  local root="$1" floor="$2" free
  if free=$(free_gib "$root"); then
    if (( 10#$free >= 10#$floor )); then
      return 0
    fi
    info "free space is ${free} GiB, below the ${floor} GiB floor — printing disk inventory"
  else
    info "could not measure free space — printing disk inventory"
  fi
  inventory_disk "$root"
}

usage() {
  info "usage: $0 [--dry-run] [--root <dir>] [--max-age-days <n>] [--free-gib <n>]"
}

main() {
  DRY_RUN=0
  SWEEP_FAILURES=0
  local root=""
  local days="${RECLAIM_MAX_AGE_DAYS:-$DEFAULT_MAX_AGE_DAYS}"
  local floor="${RECLAIM_FREE_GIB:-$DEFAULT_FREE_GIB}"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dry-run) DRY_RUN=1; shift ;;
      # The operand count is checked before consuming it. `shift 2` on a
      # one-element list fails, and with no `errexit` that leaves the argument
      # in place and the loop spinning on it until the job's timeout kills it --
      # a flag typed last on a dispatch would hang the sweep rather than
      # correct it.
      --root|--max-age-days|--free-gib)
        if [[ $# -lt 2 ]]; then
          info "$1 needs a value"
          usage
          return "$EXIT_USAGE"
        fi
        case "$1" in
          --root) root="$2" ;;
          --max-age-days) days="$2" ;;
          --free-gib) floor="$2" ;;
        esac
        shift 2
        ;;
      -h|--help) usage; return 0 ;;
      *) info "unknown argument: $1"; usage; return "$EXIT_USAGE" ;;
    esac
  done

  if [[ ! "$days" =~ ^[0-9]+$ ]]; then
    info "--max-age-days must be a non-negative integer, got: ${days}"
    return "$EXIT_USAGE"
  fi

  if [[ ! "$floor" =~ ^[0-9]+$ ]]; then
    info "--free-gib must be a non-negative integer, got: ${floor}"
    return "$EXIT_USAGE"
  fi

  if [[ -z "$root" ]]; then
    if ! root=$(work_root_from_env); then
      info "no work root: pass --root, or run where RUNNER_WORKSPACE is set"
      return "$EXIT_USAGE"
    fi
  fi

  if [[ ! -d "$root" ]]; then
    info "work root is not a directory: ${root}"
    return "$EXIT_USAGE"
  fi

  local before after
  before=$(free_gib "$root") || before=""
  [[ -n "$before" ]] && info "free space before: ${before} GiB"
  info "sweeping ${root} for entries older than ${days}d (dry-run: ${DRY_RUN})"

  # Before any removal, so the reading describes the volume the sweep found
  # rather than the volume after it. Dry-run takes the same reading.
  maybe_inventory_disk "$root" "$floor"

  reclaim_temp "$root" "$days"
  reclaim_workspaces "$root" "$days"
  reclaim_stale_build_output "$root" "$days" "$floor"
  reclaim_superseded_codeql "$root" "$days" "$floor"

  after=$(free_gib "$root") || after=""
  if [[ -n "$before" && -n "$after" ]]; then
    info "free space after: ${after} GiB (reclaimed $((after - before)) GiB)"
  elif [[ -n "$after" ]]; then
    info "free space after: ${after} GiB"
  fi

  # After the report, not instead of it: an operator reading a failed run still
  # needs to know how much the parts that did work reclaimed.
  if (( SWEEP_FAILURES > 0 )); then
    info "sweep incomplete: ${SWEEP_FAILURES} removal(s) failed"
    return 1
  fi

  return 0
}

# Sourced by the unit tests to reach one function at a time; run as a program
# everywhere else.
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  main "$@"
fi
