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

# The stubs below run under the `bash` on PATH and need bash 4+ (the tool itself
# runs on macOS's bash 3.2). With only /bin/bash 3.2 there, run `brew install bash`.
if (( $(bash -c 'echo "${BASH_VERSINFO[0]}"') < 4 )); then
  echo "test_signoff_amber.sh needs bash 4 or newer first on PATH (found $(bash -c 'echo "$BASH_VERSION"')); scripts/signoff-amber itself runs on 3.2" >&2
  exit 2
fi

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
mkdir -p "$W/bin" "$W/box" "$W/boxes" "$W/home" "$W/runs"
: >"$W/boxes.list"; : >"$W/keys"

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
  "template ls")
    # A fleet reached through Amber's site has no templates: boxes are sized.
    if [[ -n "${STUB_SIZED_FLEET:-}" ]]; then
      json '{ok:false,error:{code:"usage",message:"`listTemplates` is not a Level 0 fleet command"}}'; exit 2
    elif [[ -n "${STUB_NO_BUILD_TEMPLATE:-}" ]]; then json '{ok:true,data:{templates:[{name:"claude-code"}]}}'
    else json '{ok:true,data:{templates:[{name:"claude-code"},{name:"claude-code-build-128"}]}}'; fi ;;
  # The account's boxes: the pool (labeled) in $W/boxes.list, plus
  # STUB_OTHER_BOXES unlabeled ones, out of STUB_BOX_LIMIT.
  "status ")
    n=$(grep -c . "$W/boxes.list" 2>/dev/null || true)
    if [[ -n "${STUB_SIZED_FLEET:-}" ]]; then
      # The limit under .limits, and no count: the driver counts the listing.
      json --argjson l "${STUB_BOX_LIMIT:-6}" '{ok:true,data:{service:"up",mode:"level0",limits:{boxes:$l}}}'
    else
      json --argjson c "$(( ${n:-0} + ${STUB_OTHER_BOXES:-0} ))" --argjson l "${STUB_BOX_LIMIT:-6}" \
        '{ok:true,data:{service:"up",boxes:{count:$c,limit:$l}}}'
    fi ;;
  # Names come from $W/names ("ID NAME"; default: the id); creation times
  # follow the order of $W/boxes.list, listed newest first as a check that the
  # driver orders them itself.
  "box ls")
    touch "$W/names"
    json --rawfile ids "$W/boxes.list" --rawfile names "$W/names" '
      ($names | split("\n") | map(select(length>0) | split(" ") | {(.[0]): .[1]}) | add // {}) as $n
      | {ok:true,data:{boxes:([$ids | split("\n")[] | select(length>0)] | to_entries
          | map({id:.value, name:($n[.value] // .value), created_at:("2026-01-01T00:00:\(10 + .key)Z")}) | reverse)}}' ;;
  "box get") json --arg id "$3" '{ok:true,data:{id:$id,state:"running",template:"t",vcpus:4,memory_mib:16384}}' ;;
  "box create")
    key="" name=""
    for ((i = 3; i <= $#; i++)); do
      j=$((i + 1))
      [[ "${!i}" != --idempotency-key ]] || key="${!j}"
      [[ "${!i}" != --name ]] || name="${!j}"
    done
    id=$(sed -n "s/^${key} //p" "$W/keys" 2>/dev/null)
    if [[ -z "$id" ]]; then
      n=$(grep -c . "$W/boxes.list" 2>/dev/null || true)
      if [[ -n "${STUB_HOST_FULL:-}" ]]; then
        json '{ok:false,error:{code:"host_full",message:"this server has no room for a new box now",fix:"try again in a few minutes",retryable:true}}'; exit 1
      fi
      if (( ${n:-0} + ${STUB_OTHER_BOXES:-0} >= ${STUB_BOX_LIMIT:-6} )); then
        json '{ok:false,error:{code:"limit_reached",message:"the account is at its box limit"}}'; exit 1
      fi
      if (( ${n:-0} == 0 )); then id=box_test; else id="box_$(( n + 1 ))"; fi
      echo "$key $id" >>"$W/keys"; echo "$id" >>"$W/boxes.list"; echo "$id $name" >>"$W/names"
    fi
    json --arg id "$id" '{ok:true,data:{id:$id}}' ;;
  # A copy of the source box's home, timestamps kept, as Amber copies a disk.
  "box fork")
    src="$3" key="" name=""
    for ((i = 4; i <= $#; i++)); do
      j=$((i + 1))
      [[ "${!i}" != --idempotency-key ]] || key="${!j}"
      [[ "${!i}" != --name ]] || name="${!j}"
    done
    if [[ -n "${STUB_FORK_FAIL:-}" ]]; then
      json '{ok:false,error:{code:"fork_failed",message:"the box could not be copied"}}'; exit 1
    fi
    # A fork counts against the account's limit; a full server (host_full)
    # refuses only a create, as seen on the service.
    id=$(sed -n "s/^${key} //p" "$W/keys" 2>/dev/null)
    if [[ -z "$id" ]]; then
      n=$(grep -c . "$W/boxes.list" 2>/dev/null || true)
      if (( ${n:-0} + ${STUB_OTHER_BOXES:-0} >= ${STUB_BOX_LIMIT:-6} )); then
        json '{ok:false,error:{code:"limit_reached",message:"the account is at its box limit"}}'; exit 1
      fi
      id="box_$(( n + 1 ))"
      if [[ "$src" == box_test ]]; then from="$W/box"; else from="$W/boxes/$src"; fi
      # A new box: nothing of an earlier test's box of that id.
      rm -rf "${W:?}/boxes/${id:?}"; mkdir -p "$W/boxes"; cp -a "$from" "$W/boxes/$id"
      echo "$key $id" >>"$W/keys"; echo "$id" >>"$W/boxes.list"; echo "$id $name" >>"$W/names"
      echo "$src $id" >>"$W/forks"
    fi
    json --arg id "$id" '{ok:true,data:{id:$id,state:"running"}}' ;;
  "box cp-in")
    cp "$4" "$5"; [[ "${6:-}" != --mode ]] || chmod "$7" "$5"; json '{ok:true}' ;;
  "box cp-out")
    if cp "$4" "$5" 2>/dev/null; then json '{ok:true}'; else json '{ok:false,error:{message:"no such file"}}'; exit 1; fi ;;
  "box stop")
    pid=$(cat "$W/runs/$4.pid" 2>/dev/null) && kill -- "-$pid" 2>/dev/null
    echo "✓ $4 stopped" ;;
  "box exec")
    box_id="$3"
    shift 3
    if [[ " ${STUB_UNREACHABLE:-} " == *" $box_id "* ]]; then
      json '{ok:false,error:{code:"box_unreachable",message:"the box did not answer"}}'; exit 1
    fi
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
    # box_test lives in $W/box; every other box in a home of its own.
    if [[ "$box_id" == box_test ]]; then home="$W/box"; else home="$W/boxes/$box_id"; fi
    mkdir -p "$home"
    run=(env "HOME=$home" "${envs[@]}" "$@")
    if (( detach )); then
      id="run_$RANDOM$RANDOM"
      # Its own process group, so `box stop` ends it and everything it started.
      # STUB_DETACH_DELAY: the run starts that many seconds after this returns,
      # as a slow box would.
      set -m; (sleep "${STUB_DETACH_DELAY:-0}"; exec "${run[@]}") >/dev/null 2>&1 & echo $! >"$W/runs/$id.pid"; set +m
      json --arg r "$id" '{ok:true,data:{run:$r}}'
    elif [[ "$mode" == human ]]; then
      # A stream that hangs without a word: the first follow, when asked.
      if [[ -n "${STUB_HANG_FIRST_FOLLOW:-}" && "$*" == *--pid* && ! -e "$W/hung" ]]; then
        touch "$W/hung"; exec sleep 900
      fi
      # Like the service: when this client goes, so does what it streamed.
      # Output is relayed line by line to note when the stream was last active;
      # stderr through a FIFO, since an Amber box has no /dev/fd for `>(…)`.
      mkfifo "$W/err.$$"
      (while IFS= read -r l; do printf '%s\n' "$l" >&2; : >"$W/active.$$"; done <"$W/err.$$") &
      set -m
      { "${run[@]}" 2>"$W/err.$$" | while IFS= read -r l; do printf '%s\n' "$l"; : >"$W/active.$$"; done; } & c=$!
      set +m
      trap 'kill -- "-$c" 2>/dev/null; exit 143' TERM INT HUP
      : >"$W/active.$$"
      # Like the service, with STUB_IDLE_SECONDS: a stream silent that long is
      # closed, and its command killed (exit 125).
      while kill -0 "$c" 2>/dev/null; do
        sleep 0.5
        if [[ -n "${STUB_IDLE_SECONDS:-}" ]] \
          && (( $(date +%s) - $(stat -c %Y "$W/active.$$" 2>/dev/null || date +%s) >= STUB_IDLE_SECONDS )); then
          echo "idle-cut" >>"$W/amber.log"
          kill -- "-$c" 2>/dev/null; rm -f "$W/active.$$" "$W/err.$$"; exit 125
        fi
      done
      wait "$c"; rc=$?; rm -f "$W/active.$$" "$W/err.$$"; exit "$rc"
    else
      out=$("${run[@]}" 2>"$W/stderr.$$"); code=$?
      json --arg o "$out" --arg e "$(cat "$W/stderr.$$")" --argjson c "$code" \
        '{ok:true,data:{exit_code:$c,stdout:$o,stderr:$e}}'
      rm -f "$W/stderr.$$"
    fi ;;
  *) echo "stub amber-cli: unexpected: $*" >&2; exit 64 ;;
esac
STUB

# macOS has no flock(1). Box commands run here under the stub, so stand in for
# it with the same kernel lock (flock(2), through perl): `flock [-n|-w SECS]
# FILE|FD [COMMAND…]`. On Linux the suite uses the real one.
if ! command -v flock >/dev/null; then
  cat >"$W/bin/flock" <<'STUB'
#!/usr/bin/perl
use Fcntl qw(:flock);
my ($nb, $wait) = (0, undef);
while (@ARGV && $ARGV[0] =~ /^-/) { my $o = shift; if ($o eq '-n') { $nb = 1 } elsif ($o eq '-w') { $wait = shift } }
my $target = shift; my $fh;
if ($target =~ /^\d+$/) { open($fh, ">&=", $target) or exit 1 } else { open($fh, ">>", $target) or exit 1 }
my $ok;
if ($nb) { $ok = flock($fh, LOCK_EX | LOCK_NB) }
elsif (defined $wait) { my $end = time + $wait; until ($ok = flock($fh, LOCK_EX | LOCK_NB)) { last if time >= $end; select(undef, undef, undef, 0.1) } }
else { $ok = flock($fh, LOCK_EX) }
exit 1 unless $ok;
exit(system(@ARGV) >> 8) if @ARGV;
exit 0;
STUB
  chmod +x "$W/bin/flock"
fi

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
# What the runner would provision, stubbed, so no runner touches the network.
# `cargo metadata` goes to the real cargo: the runner's target/ upkeep
# resolves the stub workspace's features with it (the runner half requires one).
real_cargo=$(command -v cargo || true)
# The nextest signoff-amber pins: the stubs and checks below follow its version.
read -r nextest_pin _ nextest_sha nextest_url < <(grep -m 1 '^nextest-' "$subject")
nextest_version=${nextest_pin#nextest-}
printf '#!/bin/sh\n[ "$1 $2" = "nextest --version" ] && { [ -z "${STUB_NO_NEXTEST:-}" ] || exit 101; echo "cargo-nextest %s"; exit 0; }\n[ "$1" = metadata ] && exec "%s" "$@"\n[ "$1" = fetch ] && { echo "$* CARGO_HOME=${CARGO_HOME:-} LD_PRELOAD=${LD_PRELOAD:-} PWD=$PWD" >>"$STUB_W/cargo.log"; [ -z "${STUB_FETCH_FAILS:-}" ] || exit 101; }\nexit 0\n' \
  "$nextest_version" "${real_cargo:-false}" >"$W/bin/cargo"
printf '#!/bin/sh\nexit 0\n' >"$W/bin/getent"
# The box image's own protoc. A download (curl) gets bytes that match no pin,
# and is logged: the runner must refuse them.
printf '#!/bin/sh\necho "libprotoc 36.2"\n' >"$W/bin/protoc"
cat >"$W/bin/curl" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"${STUB_W:?}/curl.log"
out=""; while [[ $# -gt 0 ]]; do [[ "$1" != -o ]] || out="$2"; shift; done
[[ -z "$out" ]] || echo tampered >"$out"
STUB
# The box's disk: 256 GiB, STUB_FREE_GIB (default 200) of it free, so the
# runner's free-space floor sees a known disk rather than this machine's.
cat >"$W/bin/df" <<'STUB'
#!/bin/sh
f=${STUB_FREE_GIB:-200}
case "$*" in
  *-h*) printf 'Filesystem Size Used Avail Use%% Mounted on\nstub 256G %sG %sG 1%% /\n' "$((256 - f))" "$f" ;;
  *) printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\nstub 268435456 %s %s 1%% /\n' "$(((256 - f) * 1048576))" "$((f * 1048576))" ;;
esac
STUB
chmod +x "$W/bin/cargo" "$W/bin/getent" "$W/bin/df" "$W/bin/protoc" "$W/bin/curl"
# rustup's proxies find their toolchains through HOME, which the suite replaces.
[ -n "${RUSTUP_HOME:-}" ] || [ ! -d "$HOME/.rustup" ] || export RUSTUP_HOME="$HOME/.rustup"
[ -n "${CARGO_HOME:-}" ] || [ ! -d "$HOME/.cargo" ] || export CARGO_HOME="$HOME/.cargo"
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
mkdir -p "$W/repo/scripts" "$W/repo/.github/ci-cache" "$W/repo/.github/actions/setup-cc"
cp "$subject" "$signoff" "${subject%/*}/target_upkeep.py" "$W/repo/scripts/"
printf '{\n  "cargo-nextest": {\n    "version": "%s"\n  }\n}\n' "$nextest_version" >"$W/repo/.github/ci-cache/pins.json"
# setup-cc: a package every Debian system has installed, so none is unpacked.
printf '      run: |\n        sudo apt-get install -y bash\n' >"$W/repo/.github/actions/setup-cc/action.yml"
# A one-crate workspace, so the runner's target/ upkeep reads real cargo
# profiles, a lockfile and resolved features, as in the repository.
mkdir -p "$W/repo/src"; : >"$W/repo/src/lib.rs"
printf '[package]\nname = "stub"\nversion = "0.1.0"\nedition = "2021"\n\n[profile.lint]\ninherits = "dev"\n' >"$W/repo/Cargo.toml"
printf '# This file is automatically @generated by Cargo.\n# It is not intended for manual editing.\nversion = 4\n\n[[package]]\nname = "stub"\nversion = "0.1.0"\n' >"$W/repo/Cargo.lock"
printf 'print-rust-gate-features:\n\t@echo\n' >"$W/repo/Makefile"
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

echo "pins:"

# An Amber box installs the toolchain rust-toolchain.toml names from the pins
# in signoff-amber, read the same way; a toolchain bump that leaves them behind
# stops every Amber sign-off before its checks.
channel=$(awk -F '"' '/^[[:space:]]*channel[[:space:]]*=/ { print $2; exit }' "$script_dir/../rust-toolchain.toml" 2>/dev/null)
missing=""
for component in rustc rust-std cargo clippy rustfmt; do
  grep -Eq "^rust-${channel//./\\.} ${component} [0-9a-f]{64} https://static\.rust-lang\.org/dist/[0-9-]+/${component}-${channel//./\\.}-x86_64-unknown-linux-gnu\.tar\.xz$" "$subject" \
    || missing+=" ${component}"
done
check "pins() has each component of the toolchain rust-toolchain.toml names ('${channel}')" \
  "$(holds [ -n "$channel" -a -z "$missing" ])" "channel '${channel}' in rust-toolchain.toml; no pin for:${missing}"
# The runner installs the nextest CI's setup-nextest installs, read the same way.
want_nextest=$(sed -n '/"cargo-nextest"/,/}/s/.*"version": *"\([0-9][0-9.]*\)".*/\1/p' "$script_dir/../.github/ci-cache/pins.json" 2>/dev/null | head -n 1)
check "pins() has the nextest .github/ci-cache/pins.json pins for setup-nextest ('${want_nextest}')" \
  "$(holds [ -n "$want_nextest" -a "$want_nextest" = "$nextest_version" ])" "pins.json pins cargo-nextest '${want_nextest}'; pins() has '${nextest_version}'"

echo "driver:"

reset_logs
DIR="$W/repo" driver status; rc=$?
check "status on an account with no box creates none" \
  "$(( rc != 0 || $(grep -c 'box create' "$W/amber.log") != 0 ))" "rc=$rc $(cat "$W/out")"
check "…and says there is none yet" "$(holds grep -q "none yet" "$W/out")" "$(cat "$W/out")"
grep -qx box_test "$W/boxes.list" 2>/dev/null || echo box_test >>"$W/boxes.list"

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

# Two launches of the same commit in the same second: separate records. Their
# runners stop at the disk preflight, before the lease, checkout or network.
reset_logs
(export SIGNOFF_AMBER_MIN_DISK_GIB=999999
 cd "$W/repo" && bash "$subject" --detach >"$W/l1" 2>&1 & cd "$W/repo" && bash "$subject" --detach >"$W/l2" 2>&1 & wait)
id1=$(sed -n 's/^✓ Started sign-off run \([^ ]*\).*/\1/p' "$W/l1"); id2=$(sed -n 's/^✓ Started sign-off run \([^ ]*\).*/\1/p' "$W/l2")
check "two launches of one commit get separate run ids" "$(( ${#id1} == 0 || ${#id2} == 0 ))" "$(cat "$W/l1" "$W/l2")"
check "…that differ (${id1##*-} vs ${id2##*-})" "$(holds [ "$id1" != "$id2" ])" "$id1 / $id2"
for id in "$id1" "$id2"; do
  for _ in $(seq 1 50); do [[ -z "$id" || -e "$W/box/.spiceai-signoff/runs/$id/exit" ]] && break; sleep 0.2; done
done
check "…and neither got past the disk preflight" \
  "$(holds_not grep -qs "Checked out" "$W/box/.spiceai-signoff/runs/$id1/log" "$W/box/.spiceai-signoff/runs/$id2/log")" \
  "$(cat "$W/box/.spiceai-signoff/runs/$id1/log" 2>&1)"

# SIGNOFF_AMBER_CARGO_JOBS reaches the box (the stub's box inherits this
# machine's environment, so the launch's own --env is what is checked). The
# local CARGO_BUILD_JOBS, sized for this machine, is not sent. A count that
# is not a positive whole number is refused before a box is chosen.
reset_logs
(export SIGNOFF_AMBER_MIN_DISK_GIB=999999 SIGNOFF_AMBER_CARGO_JOBS=2; cd "$W/repo" && bash "$subject" --detach >"$W/out" 2>&1); rc=$?
check "SIGNOFF_AMBER_CARGO_JOBS is forwarded to the box" \
  "$(holds grep -q 'box exec .*--env SIGNOFF_AMBER_CARGO_JOBS=2 --' "$W/amber.log")" "rc=$rc $(grep 'box exec' "$W/amber.log")"
reset_logs
(export SIGNOFF_AMBER_MIN_DISK_GIB=999999 CARGO_BUILD_JOBS=16; unset SIGNOFF_AMBER_CARGO_JOBS; cd "$W/repo" && bash "$subject" --detach >"$W/out" 2>&1); rc=$?
check "…and this machine's CARGO_BUILD_JOBS is not" \
  "$(if [ "$rc" -eq 0 ] && grep -q 'box exec .*--detach' "$W/amber.log" && ! grep -q 'CARGO' "$W/amber.log"; then echo 0; else echo 1; fi)" "rc=$rc $(grep 'box exec' "$W/amber.log")"
reset_logs
(export SIGNOFF_AMBER_CARGO_JOBS=0; cd "$W/repo" && bash "$subject" --detach >"$W/out" 2>&1); rc=$?
check "…and SIGNOFF_AMBER_CARGO_JOBS=0 is refused before a box is chosen" \
  "$(if [ "$rc" -ne 0 ] && grep -q 'must be a positive whole number' "$W/out" && ! grep -q '^--json box\|^--human box' "$W/amber.log"; then echo 0; else echo 1; fi)" "rc=$rc $(cat "$W/out"; cat "$W/amber.log")"

# Every pin is KIND NAME SHA256 URL, the hash 64 hex digits, the URL https.
bash -c "source '$subject'; runner_script" | awk '/^pins\(\) \{/,/^PINS$/' | sed '1,2d;$d' >"$W/pins"
bad=$(awk 'NF != 4 || length($3) != 64 || $3 ~ /[^0-9a-f]/ || $4 !~ /^https:\/\// || $1 !~ /^(rust-|protoc-|nextest-|deb-)/' "$W/pins")
check "every pinned download has a SHA-256 and an https URL ($(grep -c . "$W/pins") pins)" \
  "$(holds [ -z "$bad" -a "$(grep -c . "$W/pins")" -gt 10 ])" "${bad:-too few pins: $(cat "$W/pins")}"

# A door that names the service by AMBER_SITE_URL (a fleet reached through
# Amber's site), with no AMBER_URL: amber-cli reads the door itself.
mkdir -p "$W/home/.amber"; printf 'AMBER_FLEET=1\nAMBER_SITE_URL=https://site.invalid\n' >"$W/home/.amber/door"
reset_logs
(unset AMBER_URL; cd "$W/repo" && bash "$subject" status) >"$W/out" 2>&1; rc=$?
check "a door with AMBER_SITE_URL and no AMBER_URL is accepted" "$(holds [ "$rc" -eq 0 ])" "rc=$rc $(cat "$W/out")"
(unset AMBER_URL; rm -f "$W/home/.amber/door"; cd "$W/repo" && bash "$subject" status) >"$W/out" 2>&1; rc=$?
check "…and no door at all is refused" "$(if [ "$rc" -ne 0 ] && grep -q "no Amber door" "$W/out"; then echo 0; else echo 1; fi)" "rc=$rc $(cat "$W/out")"

# status where the service has no build template and there is no box.
: >"$W/boxes.list"; : >"$W/keys"; reset_logs
STUB_NO_BUILD_TEMPLATE=1 DIR="$W/repo" driver status; rc=$?
if [ "$rc" -eq 0 ] && grep -q "none yet" "$W/out"; then ok=0; else ok=1; fi
check "status with no box and no build template says none yet" "$ok" "rc=$rc $(cat "$W/out")"
grep -qx box_test "$W/boxes.list" 2>/dev/null || echo box_test >>"$W/boxes.list"

# The follow lock: a kernel lock on the run's follow.flock, released by the
# kernel when its holder goes. Finished runs, so no GNU tail is needed.
lockdir() { echo "$XDG_STATE_HOME/spiceai-signoff-amber/runs/$1"; }
# hold_flock FILE: a process that holds FILE's kernel lock until killed.
hold_flock() {
  perl -MFcntl=:flock -e 'open(my $f, ">>", $ARGV[0]) or die; flock($f, LOCK_EX) or die; print "held\n"; sleep 300' "$1" \
    >"$W/held" 2>&1 &
  echo $!
  for _ in $(seq 1 50); do grep -q held "$W/held" 2>/dev/null && break; sleep 0.1; done
}
lock_is_free() { perl -MFcntl=:flock -e 'open(my $f, ">>", $ARGV[0]) or exit 2; flock($f, LOCK_EX | LOCK_NB) or exit 1' "$1"; }

reset_logs; r=20260101T000010Z-aaaaaaaaaaaa-00000a; fake_run "$r"
live=$(hold_flock "$(lockdir "$r")/follow.flock"); echo "$live" >"$(lockdir "$r")/follow.pid"
DIR="$W/repo" driver attach "$r"; rc=$?
if [ "$rc" -ne 0 ] && grep -q "already being followed (pid $live)" "$W/out" && [ "$(posts)" -eq 0 ]; then ok=0; else ok=1; fi
check "a run whose follower is alive is not followed twice" "$ok" "rc=$rc posts=$(posts) $(cat "$W/out")"
check "…and its follower keeps the lock" "$(holds_not lock_is_free "$(lockdir "$r")/follow.flock")" "the lock was free"
kill "$live" 2>/dev/null; wait "$live" 2>/dev/null

reset_logs; r=20260101T000011Z-aaaaaaaaaaaa-00000b; fake_run "$r"
gone=$(hold_flock "$(lockdir "$r")/follow.flock"); echo "$gone" >"$(lockdir "$r")/follow.pid"
kill -9 "$gone" 2>/dev/null; wait "$gone" 2>/dev/null
DIR="$W/repo" driver attach "$r"; rc=$?
if [ "$rc" -eq 0 ] && [ "$(posts)" -eq 1 ] && lock_is_free "$(lockdir "$r")/follow.flock"; then ok=0; else ok=1; fi
check "a follower that died leaves no lock behind (the kernel releases it)" "$ok" "rc=$rc posts=$(posts) $(cat "$W/out")"

reset_logs; r=20260101T000013Z-aaaaaaaaaaaa-00000d; fake_run "$r"
mkdir "$(lockdir "$r")/follow.lock"; ln -s 999999 "$(lockdir "$r")/follow.lock/stale"
DIR="$W/repo" driver attach "$r"; rc=$?
if [ "$rc" -eq 0 ] && [ "$(posts)" -eq 1 ]; then ok=0; else ok=1; fi
check "an older lock directory does not get in the way" "$ok" "rc=$rc posts=$(posts) $(cat "$W/out")"

# Several followers at once: the kernel admits exactly one.
reset_logs; r=20260101T000014Z-aaaaaaaaaaaa-00000e; fake_run "$r"
pids=()
for i in 1 2 3 4 5; do (cd "$W/repo" && bash "$subject" attach "$r" >"$W/race.$i" 2>&1) & pids+=($!); done
wait "${pids[@]}"
refused=$(grep -l "already being followed" "$W"/race.* 2>/dev/null | wc -l | tr -d ' ')
check "five followers started at once: exactly one follows and posts" \
  "$(holds [ "$(posts)" -eq 1 ])" "posts=$(posts), refused=$refused"
check "…and the other four are refused" "$(holds [ "$refused" -eq 4 ])" "refused=$refused"

# The same with an older follow.lock directory present, which a lock that
# creates a link at that path would step into.
reset_logs; r=20260101T000015Z-aaaaaaaaaaaa-00000f; fake_run "$r"; mkdir "$(lockdir "$r")/follow.lock"
pids=()
for i in 1 2 3 4 5; do (cd "$W/repo" && bash "$subject" attach "$r" >"$W/race2.$i" 2>&1) & pids+=($!); done
wait "${pids[@]}"
check "…and still exactly one with an older lock directory in the way" "$(holds [ "$(posts)" -eq 1 ])" "posts=$(posts)"

echo "runner:"
# Linux by name: the suite's own stubs are already on PATH (getent among
# them), so probing for tools would let macOS in.
if [[ "$(uname -s)" != Linux ]] || ! command -v flock >/dev/null; then
  echo "  skipped: needs Linux (flock, GNU tail and stat)"
elif [[ "$(uname -m)" != x86_64 ]] || ! command -v dpkg-query >/dev/null; then
  # As the boxes are: the runner checks package status with dpkg, and its
  # pinned downloads are for x86_64.
  echo "  skipped: needs an x86_64 Debian-family host (dpkg-query)"
else
  export SIGNOFF_AMBER_MIN_DISK_GIB=0
  # The runner reads the toolchain and resolves features with real rustc and
  # cargo; without them its upkeep falls back, and these tests would pass
  # without exercising it.
  check "the runner half has a Rust toolchain (rustc and cargo)" \
    "$(holds [ -n "$real_cargo" -a -n "$(command -v rustc)" ])" "cargo: '${real_cargo}', rustc: '$(command -v rustc)'"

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
  check "…and the run recorded the workspace's resolved features" \
    "$(holds grep -q '^stub' "$W/box/.spiceai-signoff/features.built")" "$(cat "$W/box/.spiceai-signoff/features.built" "$W/box/.spiceai-signoff/features.err" 2>&1 | tail -3)"

  s=$(commit_signoff 'exit 0'); runner R2 "$s"
  check "fallback: a pass with no verdict line attests nothing" "$(holds [ "$(verdict_of R2 verdict)" = incomplete ])" "$(cat "$W/box/.spiceai-signoff/runs/R2/verdict" 2>&1)"
  s=$(commit_signoff 'exit 143'); runner R3 "$s"
  check "fallback: a signal attests nothing" "$(holds [ "$(verdict_of R3 verdict)" = incomplete ])" "$(cat "$W/box/.spiceai-signoff/runs/R3/verdict" 2>&1)"
  s=$(commit_signoff 'exit 1'); runner R4 "$s"
  check "fallback: anything else is a failure" "$(holds [ "$(verdict_of R4 verdict)" = failure ])" "$(cat "$W/box/.spiceai-signoff/runs/R4/verdict" 2>&1)"

  # The provisioned tools are build inputs: a change in them (here, which
  # protoc the box has) clears target/, and the same tools again keep it.
  # target/ is ignored, as in the repository, so the checkout keeps it.
  mkdir -p "$W/box/spiceai-signoff/target" "$W/bin2"; cp "$W/bin/protoc" "$W/bin2/protoc"
  printf 'target/\n' >"$W/repo/.gitignore"
  s=$(commit_signoff 'exit 0'); runner R13 "$s"
  mkdir -p "$W/box/spiceai-signoff/target"
  PATH="$W/bin2:$PATH" runner R14 "$s"
  check "a change in the provisioned build tools clears target/" \
    "$(holds grep -q "Clearing target/: the toolchain, the provisioned build tools" "$W/box/.spiceai-signoff/runs/R14/log")" "$(tail -n 15 "$W/box/.spiceai-signoff/runs/R14/log")"
  mkdir -p "$W/box/spiceai-signoff/target"
  echo kept >"$W/box/spiceai-signoff/target/sentinel"
  PATH="$W/bin2:$PATH" runner R15 "$s"; rc=$?
  # Past the upkeep to the checks, with the sentinel kept: an early failure
  # would also print no "Clearing".
  if [ "$rc" -eq 0 ] && [ "$(cat "$W/box/spiceai-signoff/target/sentinel" 2>/dev/null)" = kept ] \
    && grep -q "verify exited 0" "$W/box/.spiceai-signoff/runs/R15/log" \
    && ! grep -q "Clearing target/" "$W/box/.spiceai-signoff/runs/R15/log"; then ok=0; else ok=1; fi
  check "…and the same tools again keep it" "$ok" "rc=$rc; $(tail -n 8 "$W/box/.spiceai-signoff/runs/R15/log")"
  # …and the box's C compiler updated in place (same name, new version) is a
  # change too.
  mkdir -p "$W/bin3"; printf '#!/bin/sh\necho "gcc (stub) 99.0"\n' >"$W/bin3/gcc"; chmod +x "$W/bin3/gcc"
  PATH="$W/bin3:$W/bin2:$PATH" runner R17 "$s"
  check "…as is a tool updated in place (same path, new version)" \
    "$(holds grep -q "Clearing target/: the toolchain, the provisioned build tools" "$W/box/.spiceai-signoff/runs/R17/log")" "$(tail -n 8 "$W/box/.spiceai-signoff/runs/R17/log")"
  # Back to the suite's own tools, as the tests below were built with.
  runner R16 "$s"

  # The checks start with every crate fetched, once, in their checkout, into
  # their CARGO_HOME and outside nss_wrapper: cargo crashed at its first
  # download under it, which the checks run in.
  : >"$W/cargo.log"
  s=$(commit_signoff '[ "$(grep -c . "$STUB_W/cargo.log")" = 1 ] && grep -Fqx "fetch --locked -q CARGO_HOME=$CARGO_HOME LD_PRELOAD= PWD=$PWD" "$STUB_W/cargo.log" && echo "checks found the crates fetched"; exit 0')
  runner R21 "$s"
  check "the crates in Cargo.lock are fetched once, in the checks' checkout and CARGO_HOME, before the checks" \
    "$(holds grep -q "checks found the crates fetched" "$W/box/.spiceai-signoff/runs/R21/log")" "$(cat "$W/cargo.log"; tail -n 5 "$W/box/.spiceai-signoff/runs/R21/log")"
  : >"$W/cargo.log"
  STUB_FETCH_FAILS=1 runner R22 "$s"
  if [ "$(grep -c '^fetch ' "$W/cargo.log")" -eq 3 ] && grep -q "Going on: the checks will download" "$W/box/.spiceai-signoff/runs/R22/log" \
    && grep -q "verify exited 0" "$W/box/.spiceai-signoff/runs/R22/log"; then ok=0; else ok=1; fi
  check "…and a fetch that keeps failing is tried three times, then left to the checks" "$ok" "$(cat "$W/cargo.log"; tail -n 6 "$W/box/.spiceai-signoff/runs/R22/log")"

  # The checks build with SIGNOFF_AMBER_CARGO_JOBS when the launcher sent
  # one, and otherwise one job per 4 GiB of the box's memory (at most one per
  # CPU), whatever CARGO_BUILD_JOBS the box's own environment holds.
  s=$(commit_signoff 'echo "checks ran with jobs=${CARGO_BUILD_JOBS:-unset}"; exit 0')
  SIGNOFF_AMBER_CARGO_JOBS=5 CARGO_BUILD_JOBS=64 runner R19 "$s"
  check "the checks build with the launcher's SIGNOFF_AMBER_CARGO_JOBS" \
    "$(holds grep -q "checks ran with jobs=5$" "$W/box/.spiceai-signoff/runs/R19/log")" "$(grep -i jobs "$W/box/.spiceai-signoff/runs/R19/log")"
  want=$(( $(awk '/^MemTotal:/ {print $2}' /proc/meminfo) / 4194304 )); (( want <= $(nproc) )) || want=$(nproc); (( want >= 1 )) || want=1
  CARGO_BUILD_JOBS=64 runner R20 "$s"
  check "…and otherwise one job per 4 GiB of memory (${want} here), not the box's CARGO_BUILD_JOBS" \
    "$(holds grep -q "checks ran with jobs=${want}$" "$W/box/.spiceai-signoff/runs/R20/log")" "$(grep -i jobs "$W/box/.spiceai-signoff/runs/R20/log")"

  SIGNOFF_AMBER_MIN_DISK_GIB=999999 runner R8 "$s"; rc=$?
  if [ "$rc" -ne 0 ] && [ ! -e "$W/box/.spiceai-signoff/runs/R8/verdict" ]; then ok=0; else ok=1; fi
  check "a box with too small a disk is refused before the checks, with no verdict" "$ok" \
    "rc=$rc; $(tail -1 "$W/box/.spiceai-signoff/runs/R8/log" 2>&1)"
  check "…saying what it needs" "$(holds grep -q "a full sign-off needs 999999 GiB" "$W/box/.spiceai-signoff/runs/R8/log")" \
    "$(cat "$W/box/.spiceai-signoff/runs/R8/log" 2>&1)"

  # The free-space floor: with no target/ to clear, a cold build needs 85 GiB.
  rm -rf "$W/box/spiceai-signoff/target"
  STUB_FREE_GIB=40 runner R11 "$s"; rc=$?
  if [ "$rc" -ne 0 ] && [ ! -e "$W/box/.spiceai-signoff/runs/R11/verdict" ] \
    && grep -q "only 40 GiB free on the box with target/ cleared, and a cold sign-off needs 85 GiB" "$W/box/.spiceai-signoff/runs/R11/log"; then ok=0; else ok=1; fi
  check "a disk without room for a cold build is refused before the checks, with no verdict" "$ok" \
    "rc=$rc; $(tail -2 "$W/box/.spiceai-signoff/runs/R11/log" 2>&1)"

  # A cargo subcommand in the gate's CARGO_HOME would run before the pinned
  # one (cargo looks there before PATH): refused before the checks.
  mkdir -p "$W/box/.local/signoff-cargo/bin"; printf '#!/bin/sh\necho hijacked\n' >"$W/box/.local/signoff-cargo/bin/cargo-clippy"
  runner R18 "$s"; rc=$?
  if [ "$rc" -ne 0 ] && [ ! -e "$W/box/.spiceai-signoff/runs/R18/verdict" ] \
    && grep -q "signoff-cargo/bin/cargo-clippy would run instead of the pinned one" "$W/box/.spiceai-signoff/runs/R18/log"; then ok=0; else ok=1; fi
  check "a cargo subcommand in the gate's CARGO_HOME is refused, with no verdict" "$ok" "rc=$rc; $(tail -n 3 "$W/box/.spiceai-signoff/runs/R18/log")"
  mv "$W/box/.local/signoff-cargo/bin/cargo-clippy" "$W/box/.local/signoff-cargo/cargo-clippy.removed"

  # A download whose bytes match no pin is refused: the run ends before the
  # checks with no verdict, and leaves no install a later run would trust.
  nx="$W/box/.local/nextest/${nextest_version}"; mkdir -p "$nx"; echo stale >"$nx/cargo-nextest"; echo stale >"$nx/.pinned"
  : >"$W/curl.log"
  STUB_NO_NEXTEST=1 runner R12 "$s"; rc=$?
  if [ "$rc" -ne 0 ] && [ ! -e "$W/box/.spiceai-signoff/runs/R12/verdict" ] \
    && grep -q "has SHA-256 .*, not the pinned ${nextest_sha} — not using it" "$W/box/.spiceai-signoff/runs/R12/log"; then ok=0; else ok=1; fi
  check "a download that does not match its pinned SHA-256 is refused, with no verdict" "$ok" \
    "rc=$rc; $(tail -3 "$W/box/.spiceai-signoff/runs/R12/log" 2>&1)"
  check "…fetched from its pinned URL only" \
    "$(if [ "$(grep -c . "$W/curl.log")" -eq 1 ] && grep -qF "$nextest_url" "$W/curl.log"; then echo 0; else echo 1; fi)" "$(cat "$W/curl.log")"
  check "…and leaves nothing behind for a later run to trust" \
    "$(if [ ! -e "$nx/.pinned" ] && [ ! -e "$nx/cargo-nextest" ] && ! ls "$W/box/.spiceai-signoff/downloads/" 2>/dev/null | grep -q .; then echo 0; else echo 1; fi)" "$(ls -la "$nx" "$W/box/.spiceai-signoff/downloads" 2>&1)"

  mkdir -p "$W/box/.spiceai-signoff/runs/R5"; runner R5 "$s"; rc=$?
  check "an existing run directory is refused" "$(( rc == 0 ))" "rc=$rc"

  # The lease outlives a runner that dies while its checks still run.
  s=$(commit_signoff "touch '$W/checks-started'; sleep 30")
  rm -f "$W/checks-started"
  # Its own process group, so the cleanup below ends this run's checks and
  # nothing else on the machine.
  set -m; env HOME="$W/box" bash "$W/runner.sh" R6 "$url" feature "$s" skip >/dev/null 2>&1 & a=$!; set +m
  for _ in $(seq 1 100); do [[ -e "$W/checks-started" ]] && break; sleep 0.2; done
  kill -9 "$a"; wait "$a" 2>/dev/null
  env HOME="$W/box" SIGNOFF_AMBER_NO_WAIT=1 bash "$W/runner.sh" R7 "$url" feature "$s" skip >/dev/null 2>&1; rc=$?
  check "a runner killed mid-check still holds the lease (the next run is refused)" "$(( rc != 75 ))" \
    "rc=$rc; $(tail -2 "$W/box/.spiceai-signoff/runs/R7/log" 2>&1)"
  kill -- "-$a" 2>/dev/null
  check "a run killed mid-check leaves its build marked unfinished" \
    "$(holds [ -s "$W/box/.spiceai-signoff/building-since" ])" "$(ls "$W/box/.spiceai-signoff")"

  # A checkout whose last build did not finish (a killed run, or a box forked
  # from one that was building): fingerprints written since it began are
  # dropped, so what it touched rebuilds; older ones stay.
  fp="$W/box/spiceai-signoff/target/debug/.fingerprint"
  mkdir -p "$fp/old-unit" "$fp/new-unit"
  touch -d '-2 hours' "$fp/old-unit/lib-old"; touch "$fp/new-unit/lib-new"
  # The same in the layout cargo writes from Rust 1.100: a unit is
  # build/<package>/<hash>/, its fingerprint in fingerprint/ beside its outputs
  # in out/. Each fingerprint holds its 16-hex-digit hash, as cargo's do, so the
  # upkeep sees whole units: the older one stays, outputs and all, and the one
  # the unfinished build wrote loses its fingerprint, which leaves it a unit
  # without a hash that the upkeep then evicts whole.
  nb="$W/box/spiceai-signoff/target/debug/build"
  old_unit="$nb/old-pkg/0123456789abcdef" new_unit="$nb/new-pkg/fedcba9876543210"
  new_layout_unit() { # new_layout_unit DIR HASH PACKAGE: a unit as cargo 1.100 leaves it
    mkdir -p "$1/fingerprint" "$1/out"
    echo "$2" >"$1/fingerprint/lib-$3"
    : >"$1/out/lib$3-$2.rlib"
  }
  new_layout_unit "$old_unit" 0123456789abcdef old_pkg
  new_layout_unit "$new_unit" fedcba9876543210 new_pkg
  touch -d '-2 hours' "$old_unit/fingerprint/lib-old_pkg" "$old_unit/out/libold_pkg-0123456789abcdef.rlib"
  # A unit directory with outputs and no fingerprint at all: cargo rebuilds it,
  # so it goes whole too, with its package's directory once that is empty.
  bare_unit="$nb/bare-pkg/00112233445566aa"
  mkdir -p "$bare_unit/out"; : >"$bare_unit/out/libbare_pkg-00112233445566aa.rlib"
  touch -d '-2 hours' "$bare_unit/out/libbare_pkg-00112233445566aa.rlib"
  date -u -d '-30 minutes' +%FT%TZ >"$W/box/.spiceai-signoff/building-since"
  # As in the repository: target/ is ignored, so the runner's clean keeps it.
  printf 'target/\n' >"$W/repo/.gitignore"
  s=$(commit_signoff 'exit 0'); runner R9 "$s"
  if [ -e "$fp/old-unit/lib-old" ] && [ ! -e "$fp/new-unit/lib-new" ]; then ok=0; else ok=1; fi
  check "an unfinished build's fingerprints are dropped, older ones kept" "$ok" "$(find "$fp" -type f | tr '\n' ' '); $(grep -i 'did not finish' "$W/box/.spiceai-signoff/runs/R9/log")"
  if [ -e "$old_unit/fingerprint/lib-old_pkg" ] && [ -e "$old_unit/out/libold_pkg-0123456789abcdef.rlib" ] \
    && [ ! -e "$new_unit/fingerprint/lib-new_pkg" ] && [ ! -e "$new_unit/out/libnew_pkg-fedcba9876543210.rlib" ]; then ok=0; else ok=1; fi
  check "…in cargo's 1.100 layout too" "$ok" "$(find "$nb" -type f | tr '\n' ' ')"
  check "…and a unit directory with no fingerprint goes whole" "$(holds_not test -e "$nb/bare-pkg")" "$(find "$nb" | tr '\n' ' ')"
  check "…and a build that finished leaves no mark" "$(holds_not test -e "$W/box/.spiceai-signoff/building-since")" ""
  touch "$fp/new-unit/lib-new"
  new_layout_unit "$new_unit" fedcba9876543210 new_pkg
  runner R10 "$s"
  check "after a finished build, the next run drops nothing" \
    "$(holds test -e "$fp/new-unit/lib-new" -a -e "$new_unit/fingerprint/lib-new_pkg" -a -e "$new_unit/out/libnew_pkg-fedcba9876543210.rlib")" \
    "$(find "$nb" -type f | tr '\n' ' '); $(grep -i 'did not finish' "$W/box/.spiceai-signoff/runs/R10/log")"

  # --- following: drops, silence, hangs, and a second follower -------------
  # live_run ID LINES DELAY [PAUSE_AFTER PAUSE]: a run in the box that appends
  # "line N" to its log, optionally pausing once, then writes its exit file.
  live_run() {
    local id=$1 n=$2 d=$3 pa=${4:-0} ps=${5:-0} rd="$W/box/.spiceai-signoff/runs/$1"
    fake_run "$id" "$sha" success no
    : >"$rd/log"
    bash -c 'rd=$1; for i in $(seq 1 "$2"); do echo "line $i" >>"$rd/log"; [ "$i" = "$4" ] && sleep "$5"; sleep "$3"; done; echo 0 >"$rd/exit"' \
      _ "$rd" "$n" "$d" "$pa" "$ps" &
    echo $! >"$rd/pid"
  }
  exact() { # exact ID N: the local copy is line 1..N, byte for byte
    seq 1 "$2" | sed 's/^/line /' | cmp -s - "$XDG_STATE_HOME/spiceai-signoff-amber/runs/$1/log"
  }
  follows() { grep -c -- '--pid' "$W/amber.log"; }
  export SIGNOFF_AMBER_KEEPALIVE_SECONDS=1 STUB_IDLE_SECONDS=3

  reset_logs; live_run F1 20 0.5
  (cd "$W/repo" && exec bash "$subject" attach F1 >"$W/out" 2>&1) & f=$!
  for t in 3 3; do sleep "$t"; pkill -f "amber-cli --human box exec box_test --timeout [0-9]* -- bash -c" 2>/dev/null; done
  wait "$f"; rc=$?
  check "the log survives two dropped streams, byte for byte" "$(holds exact F1 20)" \
    "$(cat "$XDG_STATE_HOME/spiceai-signoff-amber/runs/F1/log" | tr '\n' ' ')"
  if [ "$rc" -eq 0 ] && [ "$(posts)" -eq 1 ]; then ok=0; else ok=1; fi
  check "…and the run is attested once" "$ok" "rc=$rc posts=$(posts)"

  reset_logs; live_run F2 6 0.1 3 8
  (cd "$W/repo" && exec bash "$subject" attach F2 >"$W/out" 2>&1); rc=$?
  # The cut itself, not a reconnect count: a driver that notices a dead stream
  # late can finish without reconnecting, and would hide a cut from a count.
  check "a keepalive keeps the stream open through 8 s of silence (the stub closes silent streams at 3 s)" \
    "$(holds_not grep -q idle-cut "$W/amber.log")" "$(grep -c idle-cut "$W/amber.log") idle cuts, $(follows) follow streams"
  check "…and the log is exact" "$(holds exact F2 6)" "$(cat "$XDG_STATE_HOME/spiceai-signoff-amber/runs/F2/log" | tr '\n' ' ')"

  reset_logs; rm -f "$W/hung"; live_run F3 16 0.5
  (cd "$W/repo" && STUB_HANG_FIRST_FOLLOW=1 exec bash "$subject" attach F3 >"$W/out" 2>&1); rc=$?
  check "a stream that hangs silently is replaced by the watchdog" "$(holds grep -q "reconnecting" "$W/out")" "$(cat "$W/out")"
  check "…the log is exact" "$(holds exact F3 16)" "$(cat "$XDG_STATE_HOME/spiceai-signoff-amber/runs/F3/log" | tr '\n' ' ')"
  check "…and the hung client is gone" "$(holds_not pgrep -f "^sleep 900")" "$(pgrep -fl "sleep 900")"

  reset_logs; live_run F4 16 0.5
  (cd "$W/repo" && exec bash "$subject" attach F4 >"$W/out" 2>&1) & f=$!
  for _ in $(seq 1 50); do [[ -e "$XDG_STATE_HOME/spiceai-signoff-amber/runs/F4/follow.pid" ]] && break; sleep 0.2; done
  (cd "$W/repo" && exec bash "$subject" attach F4 >"$W/out2" 2>&1); rc=$?
  check "a second follower of one run is refused" "$(holds grep -q "already being followed" "$W/out2")" "rc=$rc $(cat "$W/out2")"
  wait "$f"
  check "…and the first one's log is exact" "$(holds exact F4 16)" "$(cat "$XDG_STATE_HOME/spiceai-signoff-amber/runs/F4/log" | tr '\n' ' ')"
  unset SIGNOFF_AMBER_KEEPALIVE_SECONDS STUB_IDLE_SECONDS

  # --- the pool: which box a branch's run goes to -------------------------
  # The expected order is rendezvous hashing computed independently (Python's
  # hashlib), not by the driver's own code.
  rank() {
    python3 -c 'import hashlib, sys
b = sys.argv[1]
print("\n".join(sorted(sys.argv[2:], key=lambda x: hashlib.sha256(f"{b}\n{x}".encode()).hexdigest()[:16], reverse=True)))' "$@"
  }
  pool_setup() {
    : >"$W/boxes.list"; : >"$W/keys"; : >"$W/names"
    local b
    for b in "$@"; do echo "$b" >>"$W/boxes.list"; mkdir -p "$W/boxes/$b/.spiceai-signoff"; done
  }
  holders=()
  hold() { # hold BOX: a run holds the box's lease until release
    local h="$W/boxes/$1/.spiceai-signoff"
    mkdir -p "$h"; echo "run held-by-test: $1" >"$h/lease.holder"
    # Its own process group: killing flock alone would leave its `sleep`
    # holding the lock.
    set -m; flock "$h/lease" sleep 300 & holders+=($!); set +m
    for _ in $(seq 1 50); do ! flock -n "$h/lease" true && break; sleep 0.1; done
  }
  release() {
    local p
    for p in "${holders[@]}"; do kill -- "-$p" 2>/dev/null; done
    wait "${holders[@]}" 2>/dev/null; holders=()
  }
  # launch BRANCH: start a run for a new branch and print the box it went to.
  # Its runner stops at the disk preflight, so nothing builds or waits.
  launch() {
    (cd "$W/repo" && git checkout -q -B "$1" && git push -q origin "$1" \
      && SIGNOFF_AMBER_MIN_DISK_GIB=999999 bash "$subject" --detach) >"$W/launch.out" 2>&1
    sed -n 's/^✓ Started sign-off run .* in box \([^ ]*\) .*/\1/p' "$W/launch.out"
  }

  pool_setup box_a box_b box_c
  want=$(rank p1 box_a box_b box_c | head -1); got=$(launch p1); again=$(launch p1)
  check "a branch goes to its first choice of box" "$(holds [ "$got" = "$want" ])" "want $want, got $got: $(tail -2 "$W/launch.out")"
  check "…and back to the same box next time" "$(holds [ "$again" = "$got" ])" "first $got, then $again"

  ok=0; seen=""
  for br in s1 s2 s3 s4 s5 s6; do
    want=$(rank "$br" box_a box_b box_c | head -1); got=$(launch "$br")
    [ "$got" = "$want" ] || { ok=1; echo "    $br: want $want, got $got"; }
    seen="$seen $got"
  done
  check "branches follow their own first choices" "$ok" ""
  distinct=$(printf '%s\n' $seen | sort -u | grep -c .)
  check "…which spread them over the boxes" "$(holds [ "$distinct" -ge 2 ])" "boxes used:$seen"

  order=$(rank p3 box_a box_b box_c); first=$(sed -n 1p <<<"$order"); second=$(sed -n 2p <<<"$order")
  hold "$first"; got=$(launch p3); release
  check "a busy first choice passes the run to the next free box" "$(holds [ "$got" = "$second" ])" "first $first busy, want $second, got $got"

  reset_logs
  hold box_a; hold box_b; hold box_c
  got=$(STUB_FORK_FAIL=1 STUB_BOX_LIMIT=6 SIGNOFF_AMBER_BOXES=4 launch p4)
  check "with every box busy and room under the cap, a box is added" \
    "$(holds [ "$got" = box_4 ])" "got $got; $(tail -3 "$W/launch.out")"
  # The stub's boxes are named for their ids, so no pool name is taken yet.
  check "…under the lowest name not taken" "$(holds grep -qx 'box_4 spiceai-signoff' "$W/names")" "$(cat "$W/names")"

  hold box_4
  want=$(rank p5 box_a box_b box_c box_4 | head -1)
  got=$(STUB_BOX_LIMIT=4 SIGNOFF_AMBER_BOXES=6 launch p5)
  if [ "$got" = "$want" ] && grep -q "queueing on $want" "$W/launch.out" && [ "$(grep -c . "$W/boxes.list")" -eq 4 ]; then ok=0; else ok=1; fi
  check "at the account's limit, a run queues on its first choice instead" "$ok" "want $want, got $got; $(tail -2 "$W/launch.out")"

  got=$(STUB_BOX_LIMIT=6 SIGNOFF_AMBER_BOXES=4 launch p7)
  if [ "$(grep -c . "$W/boxes.list")" -eq 4 ] && grep -q "queueing" "$W/launch.out"; then ok=0; else ok=1; fi
  check "SIGNOFF_AMBER_BOXES caps the pool" "$ok" "$(cat "$W/boxes.list" | tr '\n' ' '); $(tail -1 "$W/launch.out")"
  release

  got=$(SIGNOFF_AMBER_BOX=box_c launch p8)
  check "SIGNOFF_AMBER_BOX pins the box" "$(holds [ "$got" = box_c ])" "got $got"

  hold box_b
  (cd "$W/repo" && bash "$subject" status) >"$W/out" 2>&1
  if grep -q "Boxes: 4 (up to " "$W/out" && grep -q "box_b: .*lease: run held-by-test: box_b" "$W/out" && grep -q "box_a: .*lease: free" "$W/out"; then ok=0; else ok=1; fi
  check "status lists every box with its lease" "$ok" "$(cat "$W/out")"
  release

  # The default size: two boxes, within the account's spare ones.
  pool_setup box_a; hold box_a
  got=$(STUB_BOX_LIMIT=6 launch d1)
  check "by default, with its one box busy, the pool adds a second" "$(holds [ "$got" = box_2 ])" "got $got; $(tail -2 "$W/launch.out")"
  hold box_2
  got=$(STUB_BOX_LIMIT=6 launch d2)
  if [ "$(grep -c . "$W/boxes.list")" -eq 2 ] && grep -q "queueing" "$W/launch.out"; then ok=0; else ok=1; fi
  check "…but no third by default, though the account has room" "$ok" "$(tr '\n' ' ' <"$W/boxes.list"); $(tail -1 "$W/launch.out")"
  release
  pool_setup box_a; hold box_a
  got=$(STUB_BOX_LIMIT=2 STUB_OTHER_BOXES=1 launch d3)
  if [ "$(grep -c . "$W/boxes.list")" -eq 1 ] && grep -q "queueing on box_a" "$W/launch.out"; then ok=0; else ok=1; fi
  check "boxes the account uses for other things are not taken" "$ok" "$(tr '\n' ' ' <"$W/boxes.list"); $(tail -1 "$W/launch.out")"
  got=$(STUB_BOX_LIMIT=6 STUB_HOST_FULL=1 STUB_FORK_FAIL=1 launch d4)
  if [ "$got" = box_a ] && [ "$(grep -c . "$W/boxes.list")" -eq 1 ] && grep -q "no room for a new box" "$W/launch.out" \
    && grep -q "no box could be added; queueing on box_a" "$W/launch.out"; then ok=0; else ok=1; fi
  check "a server with no room for a box queues the run, saying why" "$ok" "got $got; $(cat "$W/launch.out")"
  check "…with Amber's suggested fix" "$(holds grep -q "try again in a few minutes" "$W/launch.out")" "$(cat "$W/launch.out")"
  release

  # A box that does not answer is neither free nor busy.
  pool_setup box_a
  got=$(STUB_UNREACHABLE=box_a STUB_BOX_LIMIT=6 launch u1)
  if [ -z "$got" ] && [ "$(grep -c . "$W/boxes.list")" -eq 1 ] && grep -q "could not reach" "$W/launch.out"; then ok=0; else ok=1; fi
  check "with its only box unreachable, a launch adds no box and starts nothing" "$ok" "got '$got'; $(tr '\n' ' ' <"$W/boxes.list"); $(cat "$W/launch.out")"
  pool_setup box_a box_b; hold box_b
  got=$(STUB_UNREACHABLE=box_a SIGNOFF_AMBER_BOXES=4 launch u2)
  if [ "$got" = box_b ] && [ "$(grep -c . "$W/boxes.list")" -eq 2 ] && grep -q "queueing on box_b" "$W/launch.out"; then ok=0; else ok=1; fi
  check "an unreachable box is not taken for busy: no box is added while it is down" "$ok" "got '$got'; $(tr '\n' ' ' <"$W/boxes.list"); $(tail -2 "$W/launch.out")"
  release
  pool_setup box_a box_b
  (cd "$W/repo" && STUB_UNREACHABLE=box_a bash "$subject" status) >"$W/out" 2>&1; rc=$?
  if [ "$rc" -eq 0 ] && grep -q "box_a: .*did not answer" "$W/out" && grep -q "box_b: .*lease: free" "$W/out"; then ok=0; else ok=1; fi
  check "status lists the boxes after one it cannot reach" "$ok" "rc=$rc $(cat "$W/out")"

  # Two launches a moment apart, both preferring box_a: the second must not
  # pick box_a too while the first's run is still starting there.
  pool_setup box_a box_b
  firsts=()
  for c in $(seq 1 40); do [ "$(rank "r$c" box_a box_b | head -1)" = box_a ] && firsts+=("r$c"); done
  got1=$(STUB_DETACH_DELAY=4 launch "${firsts[0]}"); got2=$(launch "${firsts[1]}")
  check "a box a launch has just chosen is not chosen by the next one" \
    "$(holds [ "$got1" = box_a -a "$got2" = box_b ])" "first $got1, second $got2; $(tail -2 "$W/launch.out")"
  sleep 5
  got3=$(launch "${firsts[2]}")
  check "…and is free again once that run has started and ended" "$(holds [ "$got3" = box_a ])" "got $got3; $(tail -2 "$W/launch.out")"
  mkdir -p "$W/boxes/box_a/.spiceai-signoff/reserved"; touch -d '-10 minutes' "$W/boxes/box_a/.spiceai-signoff/reserved"
  got4=$(launch "${firsts[3]}")
  check "a launch that died after choosing a box holds it for minutes, not forever" "$(holds [ "$got4" = box_a ])" "got $got4; $(tail -2 "$W/launch.out")"

  # Box 1 was deleted; box 2 is left and busy. The pool adds a new box, not a
  # replay of box 2.
  pool_setup box_x; echo "box_x spiceai-signoff-2" >"$W/names"
  echo "spiceai-signoff-box-$(id -un)-2 box_x" >"$W/keys"
  hold box_x
  got=$(SIGNOFF_AMBER_BOXES=2 launch k1)
  if [ -n "$got" ] && [ "$got" != box_x ] && [ "$(grep -c . "$W/boxes.list")" -eq 2 ] && grep -q "^$got spiceai-signoff$" "$W/names"; then ok=0; else ok=1; fi
  check "after a box is deleted, the pool adds a new box under the lowest free name" "$ok" "got '$got'; $(tr '\n' ' ' <"$W/names"); $(tail -2 "$W/launch.out")"
  release

  # Two machines (different local users) adding box 2 to the same pool at once.
  for u in alice bob; do
    mkdir -p "$W/$u"
    printf '#!/bin/sh\n[ "$1" = -un ] && { echo %s; exit 0; }\nexec /usr/bin/id "$@"\n' "$u" >"$W/$u/id"; chmod +x "$W/$u/id"
  done
  pool_setup box_a; hold box_a
  # Alice's run is slow to start, so her reservation is still up when Bob comes.
  ls "$W"/runs/*.pid 2>/dev/null | sort >"$W/pids.before"
  got1=$(PATH="$W/alice:$PATH" SIGNOFF_AMBER_BOXES=2 STUB_DETACH_DELAY=30 launch m1)
  by1=$(cat "$W/boxes/$got1/.spiceai-signoff/reserved/by" 2>/dev/null)
  sed -i "/^$got1\$/d" "$W/boxes.list"   # bob listed the pool before alice's box appeared
  # As if alice's preparation of the copy had failed, or not run yet: nothing
  # in the box records it.
  rm -f "$W/boxes/$got1/.spiceai-signoff"/prepared-*
  got2=$(PATH="$W/bob:$PATH" SIGNOFF_AMBER_BOXES=2 launch m2)
  by2=$(cat "$W/boxes/$got1/.spiceai-signoff/reserved/by" 2>/dev/null)
  check "two machines adding the same box to the pool get one box" \
    "$(holds [ -n "$got1" -a "$got2" = "$got1" ])" "alice $got1, bob $got2; keys: $(tr '\n' ' ' <"$W/keys")"
  check "…and the second leaves the first's reservation in place" \
    "$(holds [ -n "$by1" -a "$by2" = "$by1" ])" "after alice: '$by1', after bob: '$by2'"
  check "…and says it is queueing on the box" "$(holds grep -q "box $got1 is already reserved.*queueing on it" "$W/launch.out")" "$(cat "$W/launch.out")"
  # Both runs end (each refused at the disk preflight) before the next test.
  mine=$(ls "$W"/runs/*.pid 2>/dev/null | sort | comm -13 "$W/pids.before" -)
  for _ in $(seq 1 90); do
    alive=0; for f in $mine; do kill -0 "$(cat "$f")" 2>/dev/null && alive=1; done
    (( alive )) || break; sleep 1
  done
  check "…and both runs end" "$(holds [ "$(echo "$mine" | grep -c .)" -eq 2 -a "$alive" -eq 0 ])" "runs: $(echo $mine), alive=$alive"
  release

  # SIGNOFF_AMBER_BOXES=1 with three boxes: runs use the oldest box only.
  pool_setup box_a box_b box_c
  ok=0; for br in o1 o2 o3 o4; do got=$(SIGNOFF_AMBER_BOXES=1 launch "$br"); [ "$got" = box_a ] || { ok=1; echo "    $br went to $got"; }; done
  check "SIGNOFF_AMBER_BOXES=N runs in the oldest N boxes only" "$ok" ""
  (cd "$W/repo" && SIGNOFF_AMBER_BOXES=1 bash "$subject" status) >"$W/out" 2>&1
  check "…and status says so" "$(holds grep -q "using the oldest 1" "$W/out")" "$(cat "$W/out")"

  # No build template: a configuration error ends the launch, not a queued run.
  pool_setup box_a; hold box_a
  got=$(STUB_NO_BUILD_TEMPLATE=1 STUB_FORK_FAIL=1 launch t1)
  if [ -z "$got" ] && grep -q "no claude-code-build-\* template" "$W/launch.out" && ! grep -q queueing "$W/launch.out"; then ok=0; else ok=1; fi
  check "a service with no build template (and no fork) ends the launch instead of queueing" "$ok" "got '$got'; $(cat "$W/launch.out")"
  release

  # A fleet with no templates: the first box is made by size, the largest.
  pool_setup; reset_logs
  got=$(STUB_SIZED_FLEET=1 launch z1)
  if [ "$got" = box_test ] && grep -q -- "box create --size l " "$W/amber.log"; then ok=0; else ok=1; fi
  check "a fleet with no templates makes a box of size l" "$ok" "got '$got'; $(grep 'box create' "$W/amber.log"); $(cat "$W/launch.out")"
  # …and the pool grows there: the box limit from .limits, the count from the listing.
  pool_setup box_a; hold box_a; reset_logs
  got=$(STUB_SIZED_FLEET=1 STUB_FORK_FAIL=1 launch z2)
  if [ "$got" = box_2 ] && grep -q -- "box create --size l " "$W/amber.log"; then ok=0; else ok=1; fi
  check "…and grows there when its box is busy" "$ok" "got '$got'; $(cat "$W/launch.out")"
  release

  # Growing by forking: the new box is a copy of the pool's oldest box.
  pool_setup box_a box_b; : >"$W/forks"
  echo warm >"$W/boxes/box_a/target-marker"
  # A reservation from a launcher before reservations named their box.
  mkdir -p "$W/boxes/box_a/.spiceai-signoff/reserved"; echo someone-else >"$W/boxes/box_a/.spiceai-signoff/reserved/by"
  hold box_a; hold box_b
  br=""; for c in $(seq 1 40); do [ "$(rank "f$c" box_a box_b | head -1)" = box_b ] && { br="f$c"; break; }; done
  got=$(SIGNOFF_AMBER_BOXES=3 launch "$br")
  if [ "$got" = box_3 ] && grep -qx "box_a box_3" "$W/forks" && [ "$(cat "$W/boxes/box_3/target-marker" 2>/dev/null)" = warm ]; then ok=0; else ok=1; fi
  check "with every box busy, the pool grows by forking its oldest box (not the branch's first choice)" "$ok" "got $got; forks: $(cat "$W/forks"); $(tail -3 "$W/launch.out")"
  check "…without the copied reservation (one naming no box)" "$(holds_not grep -q someone-else "$W/boxes/box_3/.spiceai-signoff/reserved/by")" "$(cat "$W/boxes/box_3/.spiceai-signoff/reserved/by" 2>&1)"
  check "…and says the copy stays warm" "$(holds grep -q "a copy of box_a" "$W/launch.out")" "$(cat "$W/launch.out")"
  # hold() wrote box_a's holder without a time; give it one, as a runner from
  # before the build mark writes it, and fork again.
  printf 'run old-runner: x @ 0123456789ab since 2026-01-02T03:04:05Z\n' >"$W/boxes/box_a/.spiceai-signoff/lease.holder"
  rm -f "$W/boxes/box_a/.spiceai-signoff/building-since"
  # And a reservation naming box_a, as reservations do now.
  rm -rf "$W/boxes/box_a/.spiceai-signoff/reserved"; mkdir -p "$W/boxes/box_a/.spiceai-signoff/reserved"
  echo someone-else >"$W/boxes/box_a/.spiceai-signoff/reserved/by"; echo box_a >"$W/boxes/box_a/.spiceai-signoff/reserved/box"
  hold box_3
  got=$(SIGNOFF_AMBER_BOXES=4 launch "$br")
  check "a copy drops a reservation naming the box it was copied from" \
    "$(holds_not grep -q someone-else "$W/boxes/$got/.spiceai-signoff/reserved/by")" "got $got: $(cat "$W/boxes/$got/.spiceai-signoff/reserved/by" 2>&1); $(tail -2 "$W/launch.out")"
  check "a copy of a box whose run left no build mark is marked from its lease holder" \
    "$(holds [ "$(cat "$W/boxes/$got/.spiceai-signoff/building-since" 2>/dev/null)" = 2026-01-02T03:04:05Z ])" "got $got: $(ls -a "$W/boxes/$got/.spiceai-signoff" 2>&1 | tr '\n' ' '); forks: $(tr '\n' ' ' <"$W/forks"); holder: $(cat "$W/boxes/$got/.spiceai-signoff/lease.holder"); execs: $(grep "box exec $got" "$W/amber.log" | cut -c1-60 | tr '\n' '|')"
  release
  pool_setup box_a; : >"$W/forks"; hold box_a
  got=$(STUB_FORK_FAIL=1 launch g2)
  if [ "$got" = box_2 ] && [ ! -s "$W/forks" ] && grep -q "the box could not be copied" "$W/launch.out" && grep -q "from template" "$W/launch.out"; then ok=0; else ok=1; fi
  check "a fork Amber refuses falls back to a box from the template" "$ok" "got $got; $(cat "$W/launch.out")"
  release

  bash "$subject" --help >"$W/out" 2>&1
  check "--help prints the whole header" "$(holds grep -q '^Requires: git, gh' "$W/out")" "$(tail -3 "$W/out")"
fi

echo
if (( failures > 0 )); then echo "${failures} of ${tests_run} tests failed"; exit 1; fi
echo "all ${tests_run} tests passed"
