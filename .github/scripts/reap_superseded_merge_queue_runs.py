#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Cancel workflow runs left behind by superseded merge-queue batches.
#
# When the merge queue re-forms a batch, GitHub creates a new
# `gh-readonly-queue/<base>/pr-<N>-<sha>` branch and deletes the previous one.
# The workflow runs already triggered on the deleted branch are not cancelled:
# they run to completion against a batch that can never merge, holding
# self-hosted runners the whole time.
#
# Workflow-level `concurrency` cannot express this. Every generation of a batch
# gets its own branch name (`pr-12126-f925f912` -> `pr-12126-bef39e02` -> ...),
# so `github.ref` — and `github.ref_name`, which this repository already groups
# on — is unique per generation and two generations never share a group. The
# batch itself is the signal instead: once it can no longer merge, its runs are
# superseded, and cancelling them returns the runners to the live batches.
#
# Only runs that satisfy every one of these are cancelled:
#   * triggered by `merge_group`,
#   * on a `gh-readonly-queue/` branch,
#   * not yet completed,
#   * older than --min-age-minutes (so a run is never raced at creation),
#   * whose batch is gone, by one of:
#       - its branch is deleted;
#       - its branch holds another commit than the run's: the queue deleted the
#         branch and made one of the same name for a newer batch of the pull
#         request, which it does when the base has not moved;
#       - its pull request is closed: the queue sometimes leaves the branch of
#         a pull request that merged just after the batch formed.
#
# Cancelling a run of a live batch removes its pull request from the queue, so a
# listing of branches only nominates: each branch is asked for by name before its
# runs are cancelled, and an answer that is neither a commit nor a 404 leaves them.
#
# The queue often replaces a batch within a minute of forming it, so most
# superseded runs are younger than the age limit when a pass first sees them.
# With --wait a pass waits for those, rather than leaving them to the next pass.
#
# Every workflow of the repository shares one hourly allowance of API requests, so
# a pass lists once and stops, with a warning, before it uses the last of it.
#
# Usage:
#   .github/scripts/reap_superseded_merge_queue_runs.py --dry-run   # report only
#   .github/scripts/reap_superseded_merge_queue_runs.py             # cancel
#
# Reads GITHUB_TOKEN (needs `actions: write`, and `pull-requests: read` to see a
# closed pull request) and GITHUB_REPOSITORY.
# Uses only the standard library so the workflow that holds `actions: write`
# installs no dependencies.

import argparse
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

API_URL = "https://api.github.com"
TIMEOUT_SECONDS = 30

BATCH_BRANCH_PREFIX = "gh-readonly-queue/"
# `gh-readonly-queue/<base>/pr-<number>-<base sha>`; a base may hold slashes.
BATCH_BRANCH_PULL = re.compile(r"/pr-(\d+)-[0-9a-f]+$")
COMMIT = re.compile(r"[0-9a-f]{40}")

BRANCH_DELETED = "its branch is deleted"
BRANCH_REPLACED = "its branch holds a newer batch"
PULL_CLOSED = "its pull request is closed"

# Every run status that is not `completed`. The runs API filters on one status
# per request, so each is queried separately. Listing without a status filter
# and discarding completed runs client-side would be one request instead of
# five, but the endpoint pages newest-first over *all* runs, so a long-stuck
# orphan is exactly the run that busy completed traffic pushes off the page.
UNFINISHED_STATUSES = ("queued", "in_progress", "waiting", "requested", "pending")

DEFAULT_MIN_AGE_MINUTES = 2
DEFAULT_MAX_CANCELLATIONS = 500
# GitHub asks for a second between requests that change something.
CANCEL_INTERVAL_SECONDS = 1
# What a pass leaves of the repository's hourly request allowance for everything else.
MIN_REQUESTS_LEFT = 200

PAGE_SIZE = 100
MAX_PAGES = 20


class GitHubApiError(RuntimeError):
    """An unexpected response from the GitHub API."""


class RequestsUsedUp(GitHubApiError):
    """The request allowance is used up, or nearly so."""


def parse_timestamp(value):
    """Parse a GitHub ISO-8601 timestamp into an aware UTC datetime, or None."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def is_batch_branch(branch):
    """True when `branch` is a merge-queue batch branch."""
    return isinstance(branch, str) and branch.startswith(BATCH_BRANCH_PREFIX)


def batch_pull_number(branch):
    """The number of the pull request a batch branch is for, or None."""
    match = BATCH_BRANCH_PULL.search(branch) if is_batch_branch(branch) else None
    return int(match.group(1)) if match else None


def is_commit(sha):
    return isinstance(sha, str) and COMMIT.fullmatch(sha) is not None


def branch_verdict(head, run):
    """Why a branch whose commit is `head` (None: deleted) shows the run's batch is
    gone, or None when it does not."""
    if head is None:
        return BRANCH_DELETED
    if is_commit(head) and is_commit(run.get("head_sha")) and head != run["head_sha"]:
        return BRANCH_REPLACED
    return None


class GitHubApi:
    def __init__(self, token, repository):
        self._token = token
        self._repository = repository
        self._requests_left = None

    def _note_allowance(self, headers):
        left = (headers or {}).get("X-RateLimit-Remaining")
        if left is not None and left.isdigit():
            self._requests_left = int(left)

    def _request(self, method, path, allowed_statuses=()):
        if self._requests_left is not None and self._requests_left < MIN_REQUESTS_LEFT:
            raise RequestsUsedUp(
                f"{self._requests_left} API requests are left this hour, under the "
                f"{MIN_REQUESTS_LEFT} a pass leaves for other workflows"
            )
        request = urllib.request.Request(f"{API_URL}{path}", method=method)
        request.add_header("Authorization", f"Bearer {self._token}")
        request.add_header("Accept", "application/vnd.github+json")
        request.add_header("X-GitHub-Api-Version", "2022-11-28")
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                self._note_allowance(response.headers)
                body = response.read()
                return response.status, (json.loads(body) if body else None)
        except urllib.error.HTTPError as error:
            self._note_allowance(error.headers)
            if error.code in allowed_statuses:
                return error.code, None
            limited = error.code == 429 or (
                error.code == 403
                and (self._requests_left == 0 or (error.headers or {}).get("Retry-After"))
            )
            raise (RequestsUsedUp if limited else GitHubApiError)(
                f"{method} {path} failed with HTTP {error.code}"
            ) from error
        except (OSError, http.client.HTTPException, ValueError) as error:
            raise GitHubApiError(f"{method} {path} failed: {error}") from error

    def list_unfinished_merge_group_runs(self):
        """Every `merge_group` run in the repository that has not completed."""
        runs = []
        for status in UNFINISHED_STATUSES:
            for page in range(1, MAX_PAGES + 1):
                _, payload = self._request(
                    "GET",
                    f"/repos/{self._repository}/actions/runs"
                    f"?event=merge_group&status={status}"
                    f"&per_page={PAGE_SIZE}&page={page}",
                )
                batch = payload.get("workflow_runs") if isinstance(payload, dict) else None
                if not isinstance(batch, list):
                    raise GitHubApiError(f"the {status} runs could not be listed")
                runs.extend(batch)
                if len(batch) < PAGE_SIZE:
                    break
            else:
                # The page cap was reached without a short page, so runs older
                # than the ones listed may exist and this pass cannot see them.
                # Say so: the whole point of the reaper is the long-stuck
                # orphan, and silently dropping the tail of a newest-first
                # listing is exactly how that orphan goes unreaped.
                print(
                    f"WARNING: stopped listing {status} runs at the "
                    f"{MAX_PAGES}-page cap ({MAX_PAGES * PAGE_SIZE} runs); "
                    "older superseded runs may remain",
                    file=sys.stderr,
                )
        return runs

    def batch_branch_heads(self):
        """The commit of every merge-queue branch, by branch name."""
        heads = {}
        for page in range(1, MAX_PAGES + 1):
            _, refs = self._request(
                "GET",
                f"/repos/{self._repository}/git/matching-refs/heads/{BATCH_BRANCH_PREFIX}"
                f"?per_page={PAGE_SIZE}&page={page}",
            )
            if not isinstance(refs, list):
                raise GitHubApiError("the merge-queue branches could not be listed")
            known = len(heads)
            for ref in refs:
                heads[ref["ref"].removeprefix("refs/heads/")] = ref["object"]["sha"]
            if len(refs) < PAGE_SIZE or len(heads) == known:
                return heads
        raise GitHubApiError(f"more than {MAX_PAGES * PAGE_SIZE} merge-queue branches")

    def branch_head(self, branch):
        """The commit the branch points at; None once the queue has deleted it."""
        quoted = urllib.parse.quote(branch, safe="/")
        status, payload = self._request(
            "GET",
            f"/repos/{self._repository}/branches/{quoted}",
            allowed_statuses=(404,),
        )
        if status == 404:
            return None
        sha = ((payload or {}).get("commit") or {}).get("sha")
        if not is_commit(sha):
            raise GitHubApiError(f"branch {branch} resolved without a commit")
        return sha

    def pull_is_closed(self, number):
        """True only when the API says the pull request is closed."""
        _, payload = self._request("GET", f"/repos/{self._repository}/pulls/{number}")
        state = (payload or {}).get("state")
        if state not in ("open", "closed"):
            raise GitHubApiError(f"pull request {number} has state {state!r}")
        return state == "closed"

    def cancel_run(self, run_id):
        """Cancel a run. A run that finished first reports 409 and is not an error."""
        status, _ = self._request(
            "POST",
            f"/repos/{self._repository}/actions/runs/{run_id}/cancel",
            allowed_statuses=(409,),
        )
        return status != 409


def classify_runs(
    runs,
    branch_head,
    now,
    min_age_minutes=DEFAULT_MIN_AGE_MINUTES,
    pull_is_closed=None,
):
    """Split the runs of replaced batches into those to cancel and those to wait for.

    Returns `(superseded, waiting)`, each a list of `(run, reason)`: `waiting`
    holds the runs whose batch is gone but which are younger than the age limit.

    `branch_head` returns the commit a branch points at, or None when the branch
    is gone. `pull_is_closed` (optional) takes a pull request number, and is called
    at most once for each, and only for a run past the age limit on a branch that
    still holds the run's commit.
    """
    cutoff = now - timedelta(minutes=min_age_minutes)
    heads = {}
    closed = {}
    seen_run_ids = set()
    superseded = []
    waiting = []

    for run in runs:
        run_id = run.get("id")
        if run_id is None or run_id in seen_run_ids:
            continue
        seen_run_ids.add(run_id)

        if run.get("event") != "merge_group":
            continue

        branch = run.get("head_branch")
        if not is_batch_branch(branch):
            continue

        created_at = parse_timestamp(run.get("created_at"))
        if created_at is None:
            continue
        young = created_at > cutoff

        if branch not in heads:
            heads[branch] = branch_head(branch)
        reason = branch_verdict(heads[branch], run)
        if reason is None and not young and pull_is_closed is not None:
            number = batch_pull_number(branch)
            if number is not None:
                if number not in closed:
                    closed[number] = pull_is_closed(number)
                if closed[number]:
                    reason = PULL_CLOSED
        if reason is not None:
            (waiting if young else superseded).append((run, reason))

    return superseded, waiting


def describe(run):
    return (
        f"run {run.get('id')} "
        f"[{run.get('name') or run.get('workflow_id')}] "
        f"on {run.get('head_branch')} ({run.get('status')})"
    )


class Pass:
    """One pass over the queue: what it cancelled, left, and failed to do."""

    def __init__(
        self,
        api,
        min_age_minutes=DEFAULT_MIN_AGE_MINUTES,
        max_cancellations=DEFAULT_MAX_CANCELLATIONS,
        wait=False,
        dry_run=False,
        now=lambda: datetime.now(timezone.utc),
        sleep=time.sleep,
    ):
        self.api = api
        self.min_age_minutes = min_age_minutes
        self.max_cancellations = max_cancellations
        self.wait = wait
        self.dry_run = dry_run
        self.now = now
        self.sleep = sleep
        self.attempts = 0
        self.cancelled = []
        self.left = []
        self.failures = []

    def run(self):
        """Cancel the runs of replaced batches, and return this pass."""
        try:
            self._reap()
        except RequestsUsedUp as error:
            print(f"::warning::Stopped before the end of the pass: {error}. The next pass takes up the rest.")
        if self.left and self.attempts >= self.max_cancellations:
            print(f"::warning::Stopped at the --max-cancellations limit of {self.max_cancellations}.")
        return self

    def _reap(self):
        # The runs before the branches, so no run is on a branch made after the listing.
        runs = self.api.list_unfinished_merge_group_runs()
        heads = self.api.batch_branch_heads()
        superseded, waiting = classify_runs(
            runs, heads.get, self.now(), self.min_age_minutes, self._pull_is_closed
        )
        print(
            f"{len(runs)} unfinished merge_group run(s); {len(superseded)} superseded, "
            f"{len(waiting)} more younger than {self.min_age_minutes} minute(s)",
            flush=True,
        )
        self.left = superseded + waiting
        for branch_runs in by_branch(superseded):
            self._cancel_batch(branch_runs)
        if not self.wait:
            return
        for branch_runs in sorted(by_branch(waiting), key=self._ready_at):
            pause = (self._ready_at(branch_runs) - self.now()).total_seconds()
            if pause > 0:
                self.sleep(pause)
            self._cancel_batch(branch_runs)

    def _ready_at(self, branch_runs):
        """When the youngest of the runs passes the age limit."""
        created = max(parse_timestamp(run["created_at"]) for run, _ in branch_runs)
        return created + timedelta(minutes=self.min_age_minutes, seconds=1)

    def _pull_is_closed(self, number):
        """False also when the pull request cannot be read, which shows nothing."""
        try:
            return self.api.pull_is_closed(number)
        except RequestsUsedUp:
            raise
        except GitHubApiError as error:
            self._fail(f"left the runs of pull request {number} alone: {error}")
            return False

    def _fail(self, what):
        print(f"ERROR: {what}", file=sys.stderr)
        self.failures.append(what)

    def _cancel_batch(self, branch_runs):
        """Cancel the runs of one branch that the branch itself shows are superseded."""
        branch = branch_runs[0][0]["head_branch"]
        asked = {BRANCH_DELETED, BRANCH_REPLACED} & {why for _, why in branch_runs}
        head = None
        if asked and self.attempts < self.max_cancellations:
            try:
                head = self.api.branch_head(branch)
            except RequestsUsedUp:
                raise
            except GitHubApiError as error:
                self._fail(f"left the runs on {branch} alone: {error}")
                return
        for run, why in branch_runs:
            if self.attempts >= self.max_cancellations:
                return
            if why != PULL_CLOSED:
                why = branch_verdict(head, run)
                if why is None:
                    print(f"left alone, its branch is live: {describe(run)}")
                    self._settle(run)
                    continue
            self._cancel(run, why)

    def _cancel(self, run, why):
        what = f"{describe(run)}: {why}"
        self.attempts += 1
        if self.dry_run:
            print(f"would cancel {what}")
        else:
            self.sleep(CANCEL_INTERVAL_SECONDS)
            try:
                accepted = self.api.cancel_run(run["id"])
            except RequestsUsedUp:
                raise
            except GitHubApiError as error:
                self._fail(f"did not cancel {what}: {error}")
                return
            if not accepted:
                print(f"already finished, left alone: {what}")
                self._settle(run)
                return
            print(f"cancelled {what}")
        self._settle(run)
        self.cancelled.append(run)

    def _settle(self, run):
        self.left = [(other, why) for other, why in self.left if other is not run]


def by_branch(pairs):
    """The `(run, reason)` pairs in one list per branch, in order of appearance."""
    branches = {}
    for run, why in pairs:
        branches.setdefault(run["head_branch"], []).append((run, why))
    return list(branches.values())


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Cancel workflow runs left behind by superseded "
        "merge-queue batches."
    )
    parser.add_argument(
        "--repository",
        default=os.getenv("GITHUB_REPOSITORY"),
        help="owner/repo (defaults to $GITHUB_REPOSITORY)",
    )
    parser.add_argument(
        "--min-age-minutes",
        type=int,
        default=DEFAULT_MIN_AGE_MINUTES,
        help="leave runs younger than this alone",
    )
    parser.add_argument(
        "--max-cancellations",
        type=int,
        default=DEFAULT_MAX_CANCELLATIONS,
        help="stop after asking to cancel this many runs",
    )
    parser.add_argument(
        "--wait",
        action="store_true",
        help="wait for superseded runs younger than --min-age-minutes and cancel those too",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report what would be cancelled without cancelling it",
    )
    args = parser.parse_args(argv)

    token = os.getenv("GITHUB_TOKEN")
    if not token:
        print("ERROR: Specify GITHUB_TOKEN environment variable", file=sys.stderr)
        return 1
    if not args.repository:
        print("ERROR: Specify --repository or GITHUB_REPOSITORY", file=sys.stderr)
        return 1

    reaped = Pass(
        GitHubApi(token, args.repository),
        min_age_minutes=args.min_age_minutes,
        max_cancellations=args.max_cancellations,
        wait=args.wait,
        dry_run=args.dry_run,
    ).run()
    print(f"{len(reaped.cancelled)} run(s) {'would be ' if args.dry_run else ''}cancelled")
    for run, why in reaped.left:
        print(f"left for the next pass: {describe(run)}: {why}")
    return 1 if reaped.failures else 0


if __name__ == "__main__":
    sys.exit(main())
