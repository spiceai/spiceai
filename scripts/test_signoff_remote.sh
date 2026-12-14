#!/usr/bin/env bash
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Tests for `scripts/signoff remote`: what it dispatches, what it refuses, and
# what `--follow` reports. A dispatch cancels any run already in flight for the
# branch (the workflow keeps one per branch), and a run signs off the branch's
# pushed tip, so the cases that matter are the ones where dispatching would
# throw away a run or sign off a commit the caller did not mean.
#
# No network and no credentials: a stub `gh` answers from fixture JSON, and
# applies each call's own `--jq` filter with the real jq, so the filters in the
# subject are what is tested. Every dispatch the stub receives is recorded.
#
# Usage: scripts/test_signoff_remote.sh

set -uo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
subject="$script_dir/signoff"

tests_run=0
failures=0
fail_test() { failures=$((failures + 1)); echo "  FAIL: $1"; }
pass_test() { echo "  ok: $1"; }

for tool in git jq; do
  command -v "$tool" >/dev/null 2>&1 || { echo "$tool not found — required"; exit 1; }
done

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
stub="$work/bin"
fx="$work/fixtures"
mkdir -p "$stub" "$fx"

cat >"$stub/gh" <<'STUB'
#!/usr/bin/env bash
# Answers from $FX/<name>.json; applies --jq with the real jq.
set -uo pipefail
printf '%s\n' "$*" >>"$FX/calls"
jqf="" status="" limit=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  [[ "${args[$i]}" == "--jq" ]] && jqf="${args[$((i + 1))]}"
  [[ "${args[$i]}" == "--status" ]] && status="${args[$((i + 1))]}"
  [[ "${args[$i]}" == "--limit" ]] && limit="${args[$((i + 1))]}"
done
answer() {  # answer FIXTURE, filtered by --status as gh filters a run list
  [[ -f "$FX/$1.json" ]] || { echo "gh: HTTP 404 ($1)" >&2; exit 1; }
  local data
  data=$(cat "$FX/$1.json")
  [[ -z "$status" ]] || data=$(jq --arg s "$status" '[.[] | select(.status == $s)]' <<<"$data")
  [[ -z "$limit" ]] || data=$(jq --argjson n "$limit" '.[:$n]' <<<"$data")
  if [[ -n "$jqf" ]]; then jq -r "$jqf" <<<"$data"; else printf '%s\n' "$data"; fi
}
case "$1 ${2:-}" in
  "auth "*) exit 0 ;;
  "repo view") echo "spiceai/spiceai" ;;
  "workflow run")
    printf '%s\n' "$*" >>"$FX/dispatches"
    [[ -f "$FX/no-url" ]] || echo "https://github.com/spiceai/spiceai/actions/runs/777" ;;
  "run list") if [[ -f "$FX/dispatches" && -f "$FX/runs-after.json" ]]; then answer runs-after; else answer runs; fi ;;
  "api repos/spiceai/spiceai/git/ref/heads/"*) answer ref ;;
  "api repos/spiceai/spiceai/pulls?"*) answer branch-prs ;;
  "run view")
    if [[ -f "$FX/run-view-fails-after-follow" ]]; then
      n=$(cat "$FX/run-view-count" 2>/dev/null || echo 0); echo $((n + 1)) >"$FX/run-view-count"
      (( n == 0 )) || { echo "gh: HTTP 502" >&2; exit 1; }
    fi
    answer "run-$3" ;;
  "api repos/spiceai/spiceai/commits/"*)
    path="${2#repos/spiceai/spiceai/commits/}"
    case "$path" in
      # After a dispatch, the status the run left (status-after), if set.
      */status) if [[ -f "$FX/dispatches" && -f "$FX/status-after.json" ]]; then answer status-after; else answer status; fi ;;
      */pulls) answer pulls ;;
      *check-runs*) answer checks ;;
      *) answer "branch" ;;
    esac ;;
  *) echo "stub gh: unexpected: $*" >&2; exit 64 ;;
esac
STUB
chmod +x "$stub/gh"
export PATH="$stub:$PATH" FX="$fx" SIGNOFF_REMOTE_POLL_SECONDS=0 SIGNOFF_REMOTE_ATTESTATION_WAIT=0

repo="$work/repo"
git init -q -b feature/x "$repo"
cd "$repo" || exit 1
git -c user.email=t@e -c user.name=t commit -q --allow-empty -m one
local_sha=$(git rev-parse HEAD)
other_sha=1111111111111111111111111111111111111111

# Fixture helpers.
# The branch tip by ref. branch.json (the commit-ish endpoint) deliberately
# names another commit, as a tag of the same name would.
pushed() { printf '{"object":{"sha":"%s"}}\n' "$1" >"$fx/ref.json"; printf '{"sha":"2222222222222222222222222222222222222222"}\n' >"$fx/branch.json"; }
runs() { printf '%s\n' "${1:-[]}" >"$fx/runs.json"; }
status() { printf '{"statuses":[{"context":"signoff","state":"%s","description":"%s"}]}\n' "$1" "${2:-}" >"$fx/status.json"; }
after() { printf '{"statuses":[{"context":"signoff","state":"%s","description":"%s","updated_at":"%s"}]}\n' "$1" "${2:-}" "${3:-2026-12-14T02:00:00Z}" >"$fx/status-after.json"; }
nostatus() { echo '{"statuses":[]}' >"$fx/status.json"; }
pulls() { echo "${1:-[]}" >"$fx/pulls.json"; }
checks() { printf '{"check_runs":[{"id":10,"status":"%s","conclusion":%s,"started_at":"2026-12-14T00:00:00Z","html_url":"https://x/attestation"}]}\n' "$1" "$2" >"$fx/checks.json"; }
run_view() { printf '{"status":"completed","conclusion":"%s","createdAt":"2026-12-14T01:00:00Z","jobs":[]}\n' "$1" >"$fx/run-${2:-777}.json"; }
reset() { rm -f "$fx"/*; pushed "$local_sha"; runs; nostatus; pulls; echo '[]' >"$fx/branch-prs.json"; }
dispatches() { [[ -f "$fx/dispatches" ]] && wc -l <"$fx/dispatches" | tr -d ' ' || echo 0; }
run_subject() { out=$("$subject" remote "$@" 2>&1); rc=$?; }

echo "## an unpushed tip is refused"
tests_run=$((tests_run + 1)); reset; pushed "$other_sha"
run_subject
if (( rc != 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "push first" <<<"$out"; then
  pass_test "refused, nothing dispatched"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## -f signs off the pushed tip anyway"
tests_run=$((tests_run + 1)); reset; pushed "$other_sha"
run_subject -f
if (( rc == 0 )) && [[ "$(dispatches)" == 1 ]] && grep -q "branch=feature/x" "$fx/dispatches"; then
  pass_test "dispatched"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## a run for the pushed tip already in flight: no second dispatch"
tests_run=$((tests_run + 1)); reset
runs "[{\"databaseId\":555,\"status\":\"in_progress\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"feature/x\",\"headSha\":\"$local_sha\",\"url\":\"https://x/555\"}]"
run_subject
if (( rc == 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "already in flight: https://x/555" <<<"$out"; then
  pass_test "points at run 555"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## a run for an older commit of the branch: dispatch, and say it is cancelled"
tests_run=$((tests_run + 1)); reset
runs "[{\"databaseId\":556,\"status\":\"queued\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"feature/x\",\"headSha\":\"$other_sha\",\"url\":\"https://x/556\"}]"
run_subject
if (( rc == 0 )) && [[ "$(dispatches)" == 1 ]] && grep -q "cancels the run already in flight" <<<"$out"; then
  pass_test "dispatched, cancellation named"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## a run of unknown commit (dispatched from trunk): refused without --replace"
tests_run=$((tests_run + 1)); reset
runs "[{\"databaseId\":557,\"status\":\"in_progress\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"trunk\",\"headSha\":\"$other_sha\",\"url\":\"https://x/557\"}]"
run_subject
rc1=$rc d1=$(dispatches)
run_subject --replace
if (( rc1 != 0 )) && [[ "$d1" == 0 ]] && (( rc == 0 )) && [[ "$(dispatches)" == 1 ]]; then
  pass_test "refused, then --replace dispatched"
else fail_test "rc1=$rc1 d1=$d1 rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## a run dispatched for the branch's PR (pr_number): refused without --replace"
tests_run=$((tests_run + 1)); reset; echo '[{"number":42}]' >"$fx/branch-prs.json"
runs "[{\"databaseId\":558,\"status\":\"in_progress\",\"displayTitle\":\"Remote Sign-off (PR #42)\",\"headBranch\":\"trunk\",\"headSha\":\"$other_sha\",\"url\":\"https://x/558\"}]"
run_subject
if (( rc != 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "https://x/558" <<<"$out"; then
  pass_test "refused, names run 558"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## the branch's PRs cannot be listed: refused without --replace"
tests_run=$((tests_run + 1)); reset; rm -f "$fx/branch-prs.json"
run_subject
if (( rc != 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "could not list the open PRs of 'feature/x'" <<<"$out"; then
  pass_test "refused"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## the runs cannot be listed: refused, never read as none in flight"
tests_run=$((tests_run + 1)); reset; rm -f "$fx/runs.json"
run_subject
if (( rc != 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "could not list Remote Sign-off runs" <<<"$out"; then
  pass_test "refused"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## an active run beyond 100 completed ones is still seen"
tests_run=$((tests_run + 1)); reset
jq -n --arg sha "$local_sha" '[range(150) | {databaseId: (1000 + .), status: "completed", displayTitle: "Remote Sign-off (feature/x)", headBranch: "feature/x", headSha: $sha, url: "https://x/old"}] + [{databaseId: 559, status: "queued", displayTitle: "Remote Sign-off (feature/x)", headBranch: "feature/x", headSha: $sha, url: "https://x/559"}]' >"$fx/runs.json"
run_subject
if (( rc == 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "https://x/559" <<<"$out"; then
  pass_test "found run 559"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## already signed off: nothing dispatched"
tests_run=$((tests_run + 1)); reset; status success "Signed off"
run_subject
if (( rc == 0 )) && [[ "$(dispatches)" == 0 ]] && grep -q "already signed off" <<<"$out"; then
  pass_test "no dispatch"
else fail_test "rc=$rc dispatches=$(dispatches) out=$out"; fi

echo "## --build-cache is passed to the workflow"
tests_run=$((tests_run + 1)); reset
run_subject --build-cache cold
if (( rc == 0 )) && grep -q "build_cache=cold" "$fx/dispatches"; then
  pass_test "build_cache=cold sent"
else fail_test "rc=$rc out=$out"; fi

echo "## --follow exit statuses"
follow_case() {  # follow_case NAME WANT_RC WANT_TEXT: fixtures already set
  tests_run=$((tests_run + 1))
  run_subject --follow
  if (( rc == $2 )) && grep -qF "$3" <<<"$out" && [[ "$(dispatches)" == 1 ]]; then
    pass_test "$1 → $rc"
  else
    fail_test "$1: rc=$rc want $2, text '$3'"$'\n'"$out"
  fi
}
reset; run_view success; after success "Signed off by t via remote"; pulls '[{"number":42,"state":"open"}]'; checks completed '"success"'
follow_case "signed off, Attestation green" 0 "Attestation: success (PR #42)"
reset; run_view failure; after failure "lint failed"
follow_case "checks failed" 1 "signoff: failure on"
reset; run_view cancelled; after pending "Remote sign-off ended without posting a verdict"
follow_case "no verdict" 2 "reached no verdict"
reset; run_view success; after success "ok"; pulls '[{"number":42,"state":"open"}]'; checks completed '"failure"'
follow_case "signed off, Attestation red" 3 "Attestation: failure (PR #42)"
reset; run_view success; after success "ok"; pulls '[{"number":42,"state":"open"}]'; checks in_progress null
follow_case "Attestation still running past the wait" 3 "still in_progress"
reset; run_view success; after success "ok"
follow_case "signed off, no PR" 0 "no open PR"

# The PRs cannot be read: Attestation was never checked, so not 0.
reset; run_view success; after success "ok"; rm -f "$fx/pulls.json"
follow_case "PR lookup fails" 3 "could not list the open PRs"

# The newest Attestation run finished before this sign-off was posted, red: it
# judged the earlier status, not this one.
reset; run_view success; after success "ok" "2026-12-14T02:00:00Z"; pulls '[{"number":42,"state":"open"}]'
printf '{"check_runs":[{"id":10,"status":"completed","conclusion":"failure","started_at":"2026-12-14T00:00:00Z","completed_at":"2026-12-14T00:10:00Z","html_url":"https://x/old"}]}\n' >"$fx/checks.json"
follow_case "Attestation older than the sign-off" 3 "has not re-read"

# A replacing run that is cancelled: the earlier success still stands, but this
# run reached no verdict of its own.
reset; run_view cancelled; status success "earlier" ; after success "earlier" "2026-12-13T00:00:00Z"
tests_run=$((tests_run + 1))
run_subject --replace --follow
if (( rc == 2 )) && grep -q "ended cancelled" <<<"$out"; then pass_test "--replace, run cancelled → 2"; else fail_test "rc=$rc out=$out"; fi

# The followed run cannot be read back: its conclusion is unknown, so an earlier
# success on the commit must not read as this run's.
tests_run=$((tests_run + 1)); reset; run_view cancelled; status success "earlier"; after success "earlier" "2026-12-13T00:00:00Z"
touch "$fx/run-view-fails-after-follow"
run_subject --replace --follow
if (( rc == 2 )) && grep -q "could not read how run" <<<"$out"; then pass_test "--follow, run unreadable afterwards → 2"; else fail_test "rc=$rc out=$out"; fi

# A re-requested Attestation run, queued, has no started_at yet: the newest run
# (highest id) is the one that decides, not the earlier failure.
reset; run_view success; after success "ok"; pulls '[{"number":42,"state":"open"}]'
printf '{"check_runs":[{"id":10,"status":"completed","conclusion":"failure","started_at":"2026-12-14T00:00:00Z","html_url":"https://x/old"},{"id":11,"status":"queued","conclusion":null,"started_at":null,"html_url":"https://x/new"}]}\n' >"$fx/checks.json"
follow_case "newest Attestation run is the one read" 3 "still queued"

echo "## --replace --follow follows the new run, not the one it cancels"
tests_run=$((tests_run + 1)); reset; touch "$fx/no-url"
runs "[{\"databaseId\":555,\"status\":\"in_progress\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"feature/x\",\"headSha\":\"$local_sha\",\"url\":\"https://x/555\"}]"
printf '%s\n' "[{\"databaseId\":555,\"status\":\"in_progress\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"feature/x\",\"headSha\":\"$local_sha\",\"url\":\"https://x/555\"},{\"databaseId\":556,\"status\":\"queued\",\"displayTitle\":\"Remote Sign-off (feature/x)\",\"headBranch\":\"feature/x\",\"headSha\":\"$local_sha\",\"url\":\"https://x/556\"}]" >"$fx/runs-after.json"
run_view cancelled 555; run_view success 556; after success "ok"
run_subject --replace --follow
if (( rc == 0 )) && grep -q "runs/556" <<<"$out" && ! grep -q "run 555" <<<"$out"; then
  pass_test "followed 556"
else fail_test "rc=$rc out=$out"; fi

echo
echo "${tests_run} tests, ${failures} failures"
(( failures == 0 ))
