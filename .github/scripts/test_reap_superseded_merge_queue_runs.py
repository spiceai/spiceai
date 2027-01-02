#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Unit tests for reap_superseded_merge_queue_runs.py.

import contextlib
import http.client
import io
import json
import os
import sys
import unittest
import unittest.mock
import urllib.error
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import reap_superseded_merge_queue_runs as reaper  # noqa: E402

NOW = datetime(2026, 7, 29, 17, 8, 0, tzinfo=timezone.utc)

LIVE_BRANCH = "gh-readonly-queue/trunk/pr-12126-aa58e347c18587bc1d058cc7ac244e"
SUPERSEDED_BRANCH = "gh-readonly-queue/trunk/pr-12126-f925f91252bbb914e6d43e8"


OLD_SHA = "1" * 40
NEW_SHA = "2" * 40


def make_run(
    run_id,
    branch=SUPERSEDED_BRANCH,
    event="merge_group",
    minutes_old=60,
    status="in_progress",
    head_sha=None,
):
    created_at = NOW - timedelta(minutes=minutes_old)
    run = {
        "id": run_id,
        "name": "integration tests",
        "event": event,
        "head_branch": branch,
        "status": status,
        "created_at": created_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if head_sha is not None:
        run["head_sha"] = head_sha
    return run


class BranchOracle:
    """Stands in for the branches API, recording which branches were queried."""

    def __init__(self, live_branches):
        self.live_branches = set(live_branches)
        self.queried = []

    def __call__(self, branch):
        self.queried.append(branch)
        return NEW_SHA if branch in self.live_branches else None


class IsBatchBranchTests(unittest.TestCase):
    def test_batch_branches_are_recognized(self):
        self.assertTrue(reaper.is_batch_branch(LIVE_BRANCH))

    def test_other_branches_are_not(self):
        for branch in ("trunk", "fix/12170-reaper", "", None, 42):
            self.assertFalse(reaper.is_batch_branch(branch), branch)


class ParseTimestampTests(unittest.TestCase):
    def test_parses_zulu_timestamp_as_utc(self):
        parsed = reaper.parse_timestamp("2026-07-29T16:13:35Z")

        self.assertEqual(parsed, datetime(2026, 7, 29, 16, 13, 35, tzinfo=timezone.utc))

    def test_parses_offset_timestamp(self):
        parsed = reaper.parse_timestamp("2026-07-29T18:13:35+02:00")

        self.assertEqual(parsed, datetime(2026, 7, 29, 16, 13, 35, tzinfo=timezone.utc))

    def test_returns_none_for_missing_or_malformed(self):
        for value in (None, "", "not a timestamp"):
            self.assertIsNone(reaper.parse_timestamp(value), value)


class SelectSupersededRunsTests(unittest.TestCase):
    def select(self, runs, live_branches=(), **kwargs):
        self.oracle = BranchOracle(live_branches)
        superseded, _ = reaper.classify_runs(runs, self.oracle, NOW, **kwargs)
        return [run for run, _ in superseded]

    def test_selects_runs_whose_batch_branch_is_gone(self):
        selected = self.select([make_run(1), make_run(2)])

        self.assertEqual([run["id"] for run in selected], [1, 2])

    def test_leaves_runs_on_a_live_batch_alone(self):
        selected = self.select(
            [make_run(1, branch=LIVE_BRANCH)], live_branches=[LIVE_BRANCH]
        )

        self.assertEqual(selected, [])

    def test_two_generations_of_one_queue_entry_are_judged_separately(self):
        # The bug this guards: both branches belong to PR 12126 and differ only
        # by the base sha, so no `concurrency` group can tell them apart. Only
        # the generation whose branch was deleted may be cancelled.
        runs = [make_run(1, branch=LIVE_BRANCH), make_run(2, branch=SUPERSEDED_BRANCH)]

        selected = self.select(runs, live_branches=[LIVE_BRANCH])

        self.assertEqual([run["id"] for run in selected], [2])

    def test_ignores_runs_from_other_events(self):
        runs = [
            make_run(1, event="pull_request"),
            make_run(2, event="push"),
            make_run(3, event="schedule"),
        ]

        self.assertEqual(self.select(runs), [])

    def test_ignores_runs_outside_the_merge_queue_namespace(self):
        runs = [make_run(1, branch="trunk"), make_run(2, branch=None)]

        self.assertEqual(self.select(runs), [])
        self.assertEqual(self.oracle.queried, [])

    def test_leaves_freshly_created_runs_alone(self):
        runs = [make_run(1, minutes_old=1), make_run(2, minutes_old=30)]

        selected = self.select(runs, min_age_minutes=5)

        self.assertEqual([run["id"] for run in selected], [2])

    def test_ignores_a_run_with_no_usable_created_at(self):
        run = make_run(1)
        del run["created_at"]

        self.assertEqual(self.select([run]), [])

    def test_queries_each_branch_once(self):
        runs = [make_run(run_id) for run_id in range(1, 7)]
        runs.append(make_run(7, branch=LIVE_BRANCH))

        self.select(runs, live_branches=[LIVE_BRANCH])

        self.assertEqual(self.oracle.queried, [SUPERSEDED_BRANCH, LIVE_BRANCH])

    def test_deduplicates_runs_by_id(self):
        selected = self.select([make_run(1), make_run(1), make_run(2)])

        self.assertEqual([run["id"] for run in selected], [1, 2])

    def test_no_runs_selects_nothing(self):
        self.assertEqual(self.select([]), [])

    def test_the_default_age_limit_is_two_minutes(self):
        runs = [make_run(1, minutes_old=1), make_run(2, minutes_old=3)]

        self.assertEqual([run["id"] for run in self.select(runs)], [2])


class ReplacedBatchTests(unittest.TestCase):
    """Batches that are gone although a branch of their name resolves."""

    def classify(self, runs, heads, closed=(), **kwargs):
        self.pulls_queried = []

        def pull_is_closed(number):
            self.pulls_queried.append(number)
            return number in closed

        return reaper.classify_runs(
            runs, lambda branch: heads.get(branch), NOW, pull_is_closed=pull_is_closed, **kwargs
        )

    def test_two_batches_that_had_one_branch_name_are_judged_by_commit(self):
        # The queue deleted the branch and made it again for a newer batch of the
        # same pull request: both generations' runs are unfinished at once.
        runs = [
            make_run(1, branch=LIVE_BRANCH, head_sha=OLD_SHA),
            make_run(2, branch=LIVE_BRANCH, head_sha=NEW_SHA),
        ]

        superseded, waiting = self.classify(runs, {LIVE_BRANCH: NEW_SHA})

        self.assertEqual([(run["id"], why) for run, why in superseded], [(1, reaper.BRANCH_REPLACED)])
        self.assertEqual(waiting, [])

    def test_only_two_whole_commits_that_differ_show_a_replaced_batch(self):
        for run_sha in (None, "", OLD_SHA[:12], OLD_SHA.upper() + "G", 7):
            run = make_run(1, branch=LIVE_BRANCH, head_sha=run_sha)
            self.assertEqual(self.classify([run], {LIVE_BRANCH: NEW_SHA}), ([], []), run_sha)
        for head in ("", NEW_SHA[:12], True):
            run = make_run(1, branch=LIVE_BRANCH, head_sha=OLD_SHA)
            self.assertEqual(self.classify([run], {LIVE_BRANCH: head}), ([], []), head)

    def test_a_young_run_on_a_live_branch_needs_no_pull_request_lookup(self):
        run = make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA, minutes_old=1)

        self.assertEqual(self.classify([run], {LIVE_BRANCH: NEW_SHA}, closed=[12126]), ([], []))
        self.assertEqual(self.pulls_queried, [])

    def test_a_branch_left_behind_by_a_closed_pull_request_is_superseded(self):
        other = "gh-readonly-queue/release/2.4/pr-77-" + "a" * 40
        runs = [
            make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA),
            make_run(2, branch=other, head_sha=OLD_SHA),
            make_run(3, branch=other, head_sha=OLD_SHA),
        ]

        superseded, _ = self.classify(runs, {LIVE_BRANCH: NEW_SHA, other: OLD_SHA}, closed=[77])

        self.assertEqual(
            [(run["id"], why) for run, why in superseded],
            [(2, reaper.PULL_CLOSED), (3, reaper.PULL_CLOSED)],
        )
        # Once per pull request, and 12126's is open.
        self.assertEqual(self.pulls_queried, [12126, 77])

    def test_a_deleted_or_replaced_branch_needs_no_pull_request_lookup(self):
        runs = [make_run(1), make_run(2, branch=LIVE_BRANCH, head_sha=OLD_SHA)]

        superseded, _ = self.classify(runs, {LIVE_BRANCH: NEW_SHA}, closed=[12126])

        self.assertEqual(
            [(run["id"], why) for run, why in superseded],
            [(1, reaper.BRANCH_DELETED), (2, reaper.BRANCH_REPLACED)],
        )
        self.assertEqual(self.pulls_queried, [])

    def test_a_superseded_run_younger_than_the_age_limit_waits(self):
        runs = [
            make_run(1, minutes_old=1),
            make_run(2, branch=LIVE_BRANCH, head_sha=OLD_SHA, minutes_old=1),
            make_run(3, branch=LIVE_BRANCH, head_sha=NEW_SHA, minutes_old=1),
            make_run(4, minutes_old=9),
        ]

        superseded, waiting = self.classify(runs, {LIVE_BRANCH: NEW_SHA}, min_age_minutes=5)

        self.assertEqual([run["id"] for run, _ in superseded], [4])
        self.assertEqual(
            [(run["id"], why) for run, why in waiting],
            [(1, reaper.BRANCH_DELETED), (2, reaper.BRANCH_REPLACED)],
        )

    def test_the_pull_request_of_a_batch_branch(self):
        self.assertEqual(reaper.batch_pull_number(LIVE_BRANCH), 12126)
        self.assertEqual(
            reaper.batch_pull_number("gh-readonly-queue/release/2.4/pr-77-" + "a" * 40), 77
        )
        for branch in ("gh-readonly-queue/trunk/other", "trunk", "pr-77-" + "a" * 40, None):
            self.assertIsNone(reaper.batch_pull_number(branch), branch)


class QueueApi:
    """The API a pass sees: a clock, the branches a listing shows, and each branch by name."""

    def __init__(self, runs, heads=None, closed=(), heads_by_name=None, finished=(), broken=()):
        self.runs = runs
        self.heads = heads or {}
        self.heads_by_name = self.heads if heads_by_name is None else heads_by_name
        self.closed = set(closed)
        self.finished = set(finished)
        # Branches, pull requests and run ids whose request fails.
        self.broken = set(broken)
        self.time = NOW
        self.calls = []
        self.cancelled = []
        self.cancelled_at = []
        # The request after which the allowance is used up.
        self.allowance = None

    def now(self):
        return self.time

    def sleep(self, seconds):
        self.time += timedelta(seconds=seconds)

    def called(self, name, argument=None):
        if self.allowance is not None and len(self.calls) >= self.allowance:
            raise reaper.RequestsUsedUp("none left")
        self.calls.append((name, argument) if argument is not None else name)
        if argument in self.broken:
            raise reaper.GitHubApiError(f"{name} {argument} failed with HTTP 502")

    def list_unfinished_merge_group_runs(self):
        self.called("runs")
        return list(self.runs)

    def batch_branch_heads(self):
        self.called("branches")
        return dict(self.heads)

    def branch_head(self, branch):
        self.called("branch", branch)
        return self.heads_by_name.get(branch)

    def pull_is_closed(self, number):
        self.called("pull", number)
        return number in self.closed

    def cancel_run(self, run_id):
        self.called("cancel", run_id)
        if run_id in self.finished:
            return False
        self.cancelled.append(run_id)
        self.cancelled_at.append((self.time - NOW).total_seconds())
        return True

    def reap(self, **kwargs):
        return reaper.Pass(self, now=self.now, sleep=self.sleep, **kwargs).run()


def ids(runs):
    return [run["id"] for run in runs]


class PassTests(unittest.TestCase):
    def setUp(self):
        for stream in ("stdout", "stderr"):
            patcher = unittest.mock.patch(f"sys.{stream}", new_callable=io.StringIO)
            self.addCleanup(patcher.stop)
            setattr(self, stream, patcher.start())

    def test_a_pass_cancels_what_is_superseded_and_leaves_live_batches(self):
        api = QueueApi(
            [make_run(1), make_run(2), make_run(3, branch=LIVE_BRANCH, head_sha=NEW_SHA)],
            heads={LIVE_BRANCH: NEW_SHA},
        )

        done = api.reap()

        self.assertEqual((api.cancelled, ids(done.cancelled), done.left, done.failures), ([1, 2], [1, 2], [], []))
        # One listing of each kind, and the replaced branch by name, once, before its runs.
        self.assertEqual(api.calls, [
            "runs", "branches", ("pull", 12126), ("branch", SUPERSEDED_BRANCH), ("cancel", 1), ("cancel", 2),
        ])
        self.assertIn(f"cancelled run 1 [integration tests] on {SUPERSEDED_BRANCH} (in_progress): "
                      f"{reaper.BRANCH_DELETED}", self.stdout.getvalue())

    def test_a_branch_missing_from_the_listing_alone_keeps_its_runs(self):
        # Cancelling a live batch's run takes its pull request out of the queue.
        for minutes_old in (60, 1):
            run = make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA, minutes_old=minutes_old)
            api = QueueApi([run], heads={}, heads_by_name={LIVE_BRANCH: NEW_SHA})

            done = api.reap(wait=True)

            self.assertEqual((api.cancelled, done.cancelled, done.left), ([], [], []))
            self.assertIn(("branch", LIVE_BRANCH), api.calls)

    def test_a_listing_that_shows_an_old_commit_keeps_the_live_runs(self):
        runs = [make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA)]
        api = QueueApi(runs, heads={LIVE_BRANCH: OLD_SHA}, heads_by_name={LIVE_BRANCH: NEW_SHA})

        api.reap()

        self.assertEqual(api.cancelled, [])

    def test_a_branch_that_cannot_be_read_keeps_its_runs_and_the_others_are_cancelled(self):
        other = "gh-readonly-queue/trunk/pr-9-" + "b" * 40
        api = QueueApi([make_run(1), make_run(2, branch=other)], broken=[SUPERSEDED_BRANCH])

        done = api.reap()

        self.assertEqual(api.cancelled, [2])
        self.assertEqual(ids(run for run, _ in done.left), [1])
        self.assertEqual(len(done.failures), 1)
        self.assertIn(SUPERSEDED_BRANCH, self.stderr.getvalue())

    def test_a_pull_request_that_cannot_be_read_counts_as_open(self):
        live = make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA)
        api = QueueApi([live, make_run(2)], heads={LIVE_BRANCH: NEW_SHA}, closed=[12126], broken=[12126])

        done = api.reap()

        self.assertEqual((api.cancelled, len(done.failures)), ([2], 1))

    def test_a_closed_pull_requests_leftover_branch_is_reaped(self):
        run = make_run(1, branch=LIVE_BRANCH, head_sha=NEW_SHA)
        api = QueueApi([run], heads={LIVE_BRANCH: NEW_SHA}, closed=[12126])

        self.assertEqual(ids(api.reap().cancelled), [1])

    def test_a_cancel_that_fails_does_not_end_the_pass(self):
        api = QueueApi([make_run(1), make_run(2)], broken=[1])

        done = api.reap()

        self.assertEqual((api.cancelled, ids(run for run, _ in done.left), len(done.failures)), ([2], [1], 1))

    def test_a_run_that_finished_first_is_not_counted(self):
        api = QueueApi([make_run(1), make_run(2)], finished=[2])

        done = api.reap()

        self.assertEqual((ids(done.cancelled), done.left), ([1], []))

    def test_waiting_runs_are_cancelled_as_each_branch_passes_the_age_limit(self):
        other = "gh-readonly-queue/trunk/pr-9-" + "b" * 40
        api = QueueApi([
            make_run(1, minutes_old=0.5),
            make_run(2, branch=other, minutes_old=1.5),
            make_run(3, minutes_old=30),
        ])

        done = api.reap(min_age_minutes=2, wait=True)

        self.assertEqual((api.cancelled, done.left), ([3, 2, 1], []))
        # A second past the limit at 31 s and 91 s, then the pause before each cancel.
        self.assertEqual(api.cancelled_at, [1, 32, 92])
        # The wait lists nothing again.
        self.assertEqual((api.calls.count("runs"), api.calls.count("branches")), (1, 1))

    def test_a_pass_that_does_not_wait_names_what_it_left(self):
        api = QueueApi([make_run(1, minutes_old=1.9)])

        done = api.reap(min_age_minutes=2)

        self.assertEqual((api.cancelled, api.time), ([], NOW))
        self.assertEqual([(run["id"], why) for run, why in done.left], [(1, reaper.BRANCH_DELETED)])

    def test_the_cancellation_cap_holds_for_the_whole_pass(self):
        runs = [make_run(1), make_run(2, minutes_old=1), make_run(3, minutes_old=1), make_run(4, minutes_old=1)]
        api = QueueApi(runs)

        done = api.reap(max_cancellations=2, wait=True)

        self.assertEqual((api.cancelled, ids(run for run, _ in done.left)), ([1, 2], [3, 4]))
        self.assertIn("::warning::Stopped at the --max-cancellations limit of 2.", self.stdout.getvalue())

    def test_the_cap_counts_runs_that_were_not_cancelled(self):
        api = QueueApi([make_run(run_id) for run_id in range(1, 6)], finished=[1], broken=[2])

        done = api.reap(max_cancellations=3)

        self.assertEqual([call for call in api.calls if call[0] == "cancel"], [("cancel", 1), ("cancel", 2), ("cancel", 3)])
        self.assertEqual((api.cancelled, ids(run for run, _ in done.left)), ([3], [2, 4, 5]))

    def test_a_dry_run_cancels_nothing(self):
        api = QueueApi([make_run(1), make_run(2, minutes_old=1)])

        done = api.reap(dry_run=True, wait=True)

        self.assertEqual((api.cancelled, ids(done.cancelled)), ([], [1, 2]))

    def test_a_pass_stops_when_the_allowance_is_used_up(self):
        for allowance, cancelled in ((0, []), (1, []), (2, []), (3, []), (4, [1]), (5, [1, 2])):
            api = QueueApi([make_run(1), make_run(2)])
            api.allowance = allowance

            done = api.reap()

            self.assertEqual((api.cancelled, done.failures), (cancelled, []), allowance)
            self.assertEqual("::warning::Stopped" in self.stdout.getvalue(), allowance < 5, allowance)
            self.stdout.truncate(0)


def http_error(code, headers=None):
    return urllib.error.HTTPError("https://api.github.com", code, "", headers or {}, None)


# The branches API's answer, less the fields nothing here reads.
BRANCH = json.dumps({"name": "x", "commit": {"sha": NEW_SHA}}).encode()


class FakeResponse(io.BytesIO):
    def __init__(self, status, body=b"", headers=None):
        super().__init__(body)
        self.status = status
        self.headers = headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


class GitHubApiTests(unittest.TestCase):
    def setUp(self):
        self.api = reaper.GitHubApi("test-token", "spiceai/spiceai")

    @unittest.mock.patch("urllib.request.urlopen")
    def test_branch_head_is_the_commit_the_branch_points_at(self, urlopen):
        urlopen.return_value = FakeResponse(200, BRANCH)

        self.assertEqual(self.api.branch_head(LIVE_BRANCH), NEW_SHA)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_a_deleted_branch_has_no_head(self, urlopen):
        urlopen.side_effect = http_error(404)

        self.assertIsNone(self.api.branch_head(SUPERSEDED_BRANCH))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_a_branch_that_resolves_without_a_commit_is_an_error(self, urlopen):
        # Never "gone", and never a commit that matches no run.
        for body in (b'{"name": "x"}', b"", b'{"commit": {"sha": "abc"}}', b"<html>", b"[]"):
            urlopen.return_value = FakeResponse(200, body)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.branch_head(LIVE_BRANCH)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_a_pull_request_is_closed_only_when_the_api_says_so(self, urlopen):
        for body, closed in ((b'{"state": "closed", "merged": true}', True), (b'{"state": "open"}', False)):
            urlopen.return_value = FakeResponse(200, body)
            self.assertIs(self.api.pull_is_closed(77), closed)
        self.assertTrue(urlopen.call_args[0][0].full_url.endswith("/repos/spiceai/spiceai/pulls/77"))
        for body in (b"{}", b'{"state": "merged"}', b""):
            urlopen.return_value = FakeResponse(200, body)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.pull_is_closed(77)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_a_pull_request_that_cannot_be_read_is_an_error_not_a_closed_one(self, urlopen):
        for code in (401, 403, 404, 500):
            urlopen.side_effect = http_error(code)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.pull_is_closed(77)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_branch_slashes_are_not_escaped(self, urlopen):
        urlopen.return_value = FakeResponse(200, BRANCH)

        self.api.branch_head(LIVE_BRANCH)

        requested_url = urlopen.call_args[0][0].full_url
        self.assertTrue(requested_url.endswith(f"/branches/{LIVE_BRANCH}"))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_only_a_404_means_the_branch_is_gone(self, urlopen):
        # Any other answer read as "gone" would cancel a live batch's runs.
        for code in (301, 401, 403, 409, 410, 422, 429, 500, 502, 503):
            urlopen.side_effect = http_error(code)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.branch_head(LIVE_BRANCH)
        for error in (urllib.error.URLError("no route"), TimeoutError(), http.client.IncompleteRead(b"")):
            urlopen.side_effect = error
            with self.assertRaises(reaper.GitHubApiError):
                self.api.branch_head(LIVE_BRANCH)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_the_branches_of_the_queue_and_their_commits(self, urlopen):
        refs = [{"ref": f"refs/heads/{name}", "object": {"sha": sha, "type": "commit"}}
                for name, sha in ((LIVE_BRANCH, NEW_SHA), (SUPERSEDED_BRANCH, OLD_SHA))]
        urlopen.return_value = FakeResponse(200, json.dumps(refs).encode())

        self.assertEqual(self.api.batch_branch_heads(), {LIVE_BRANCH: NEW_SHA, SUPERSEDED_BRANCH: OLD_SHA})
        self.assertEqual(urlopen.call_count, 1)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_every_page_of_branches_is_read(self, urlopen):
        names = [f"{reaper.BATCH_BRANCH_PREFIX}trunk/pr-{n}-{OLD_SHA}" for n in range(150)]
        refs = [{"ref": f"refs/heads/{name}", "object": {"sha": OLD_SHA}} for name in names]
        pages = [refs[:100], refs[100:]]
        urlopen.side_effect = [FakeResponse(200, json.dumps(page).encode()) for page in pages]
        self.assertEqual(list(self.api.batch_branch_heads()), names)

        # An answer that ignores the page is not read for ever.
        urlopen.side_effect = lambda *args, **kwargs: FakeResponse(200, json.dumps(refs).encode())
        self.assertEqual(list(self.api.batch_branch_heads()), names)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_branches_that_cannot_be_listed_are_an_error_not_an_empty_queue(self, urlopen):
        for body in (b"", b'{"message": "Not Found"}'):
            urlopen.return_value = FakeResponse(200, body)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.batch_branch_heads()
        urlopen.side_effect = http_error(404)
        with self.assertRaises(reaper.GitHubApiError):
            self.api.batch_branch_heads()

    @unittest.mock.patch("urllib.request.urlopen")
    def test_requests_stop_before_the_allowance_is_used_up(self, urlopen):
        floor = reaper.MIN_REQUESTS_LEFT
        for left, more in ((floor, True), (floor - 1, False)):
            api = reaper.GitHubApi("test-token", "spiceai/spiceai")
            urlopen.reset_mock()
            urlopen.side_effect = lambda *args, **kwargs: FakeResponse(
                200, BRANCH, {"X-RateLimit-Remaining": str(left)}
            )
            self.assertEqual(api.branch_head(LIVE_BRANCH), NEW_SHA)
            if more:
                self.assertEqual(api.branch_head(LIVE_BRANCH), NEW_SHA)
            else:
                with self.assertRaises(reaper.RequestsUsedUp):
                    api.branch_head(LIVE_BRANCH)
            self.assertEqual(urlopen.call_count, 2 if more else 1)

    @unittest.mock.patch("urllib.request.urlopen")
    def test_a_refusal_for_too_many_requests_is_told_from_a_missing_permission(self, urlopen):
        for code, headers, limited in (
            (429, {}, True),
            (403, {"Retry-After": "60"}, True),
            (403, {"X-RateLimit-Remaining": "0"}, True),
            (403, {"X-RateLimit-Remaining": "900"}, False),
            (403, {}, False),
        ):
            api = reaper.GitHubApi("test-token", "spiceai/spiceai")
            urlopen.side_effect = http_error(code, headers)
            with self.assertRaises(reaper.GitHubApiError) as refused:
                api.cancel_run(1)
            self.assertEqual(isinstance(refused.exception, reaper.RequestsUsedUp), limited, (code, headers))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_cancel_run_reports_success(self, urlopen):
        urlopen.return_value = FakeResponse(202)

        self.assertTrue(self.api.cancel_run(123))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_cancel_run_tolerates_an_already_finished_run(self, urlopen):
        urlopen.side_effect = http_error(409)

        self.assertFalse(self.api.cancel_run(123))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_listing_stops_on_a_short_page(self, urlopen):
        urlopen.side_effect = lambda *args, **kwargs: FakeResponse(
            200, b'{"workflow_runs": [{"id": 1}]}'
        )

        runs = self.api.list_unfinished_merge_group_runs()

        # One request per unfinished status, each returning a short page.
        self.assertEqual(urlopen.call_count, len(reaper.UNFINISHED_STATUSES))
        self.assertEqual(len(runs), len(reaper.UNFINISHED_STATUSES))

    @unittest.mock.patch("urllib.request.urlopen")
    def test_runs_that_cannot_be_listed_are_an_error_not_an_empty_queue(self, urlopen):
        for body in (b"", b"{}", b"[]", b'{"message": "Not Found"}', b'{"workflow_runs": null}'):
            urlopen.side_effect = lambda *args, body=body, **kwargs: FakeResponse(200, body)
            with self.assertRaises(reaper.GitHubApiError):
                self.api.list_unfinished_merge_group_runs()
        urlopen.side_effect = lambda *args, **kwargs: FakeResponse(200, b'{"workflow_runs": []}')
        self.assertEqual(self.api.list_unfinished_merge_group_runs(), [])

    @unittest.mock.patch("urllib.request.urlopen")
    def test_listing_warns_when_it_hits_the_page_cap(self, urlopen):
        full_page = json.dumps(
            {"workflow_runs": [{"id": i} for i in range(reaper.PAGE_SIZE)]}
        ).encode()
        urlopen.side_effect = lambda *args, **kwargs: FakeResponse(200, full_page)

        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            runs = self.api.list_unfinished_merge_group_runs()

        # Every page is full, so each status runs to the cap rather than
        # stopping short, and the truncation is reported once per status.
        per_status = reaper.MAX_PAGES * reaper.PAGE_SIZE
        self.assertEqual(len(runs), per_status * len(reaper.UNFINISHED_STATUSES))
        self.assertEqual(
            stderr.getvalue().count("WARNING"), len(reaper.UNFINISHED_STATUSES)
        )


class MainTests(unittest.TestCase):
    def run_main(self, api, *arguments):
        with unittest.mock.patch.object(reaper, "GitHubApi", return_value=api), \
                unittest.mock.patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}), \
                unittest.mock.patch.object(reaper.time, "sleep", api.sleep), \
                contextlib.redirect_stdout(io.StringIO()) as stdout, \
                contextlib.redirect_stderr(io.StringIO()):
            return reaper.main(["--repository", "spiceai/spiceai", *arguments]), stdout.getvalue()

    def test_the_exit_status_tells_a_failed_request_from_a_clean_pass(self):
        for broken, status in (((), 0), ((1,), 1)):
            code, output = self.run_main(QueueApi([make_run(1), make_run(2)], broken=broken))
            self.assertEqual(code, status)
            self.assertIn(f"{2 - len(broken)} run(s) cancelled", output)
            self.assertEqual(output.count("left for the next pass: run 1 "), len(broken))

    def test_a_used_up_allowance_is_not_a_failure(self):
        api = QueueApi([make_run(1)])
        api.allowance = 2

        code, output = self.run_main(api)

        self.assertEqual(code, 0)
        self.assertIn("::warning::Stopped", output)
        self.assertIn("left for the next pass: run 1 ", output)


if __name__ == "__main__":
    unittest.main()
