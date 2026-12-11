#!/usr/bin/env python3
"""Tests for record_release_digests.py, which publish_release.yml runs to record a release."""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import record_release_digests as r

DIGESTS = Path(__file__).resolve().parents[1] / "release-digests.json"
WORKFLOW = Path(__file__).resolve().parents[1] / "workflows" / "publish_release.yml"

# A `gh` that answers from the environment and from the local remote FAKE_REMOTE: `release view`
# and `pr list` print FAKE_RELEASE_JSON and FAKE_PR_LIST_JSON through the call's own `--jq`.
# `pr create` fails while FAKE_CREATE_FAILS is 1, and otherwise runs FAKE_CREATE_HOOK first, as
# someone who pushes while the pull request is opened. `pr view` reads the pull request's head
# (the created one's, or release-digests/<tag>) from the remote, with FAKE_PR_STATE (OPEN) and
# FAKE_PR_BASE (trunk) as its state and base, and `api .../compare/A...B`
# answers GitHub's `status` from the remote's history, after running FAKE_COMPARE_HOOK, or fails
# while FAKE_COMPARE_FAILS is 1. Each call is logged to FAKE_GH_LOG.
FAKE_GH = """#!/usr/bin/env bash
set -euo pipefail
echo "gh $*" >> "$FAKE_GH_LOG"
jq_expr=""
head=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  if [ "${args[$i]}" = --jq ]; then jq_expr="${args[$((i + 1))]}"; fi
  if [ "${args[$i]}" = --head ]; then head="${args[$((i + 1))]}"; fi
done
remote() { git --git-dir="$FAKE_REMOTE" "$@"; }
case "$1 $2" in
  "release view") jq -r "$jq_expr" <<<"$FAKE_RELEASE_JSON" ;;
  "pr list")
    # The listed pull requests stand for open ones from release-digests/<tag> into trunk: refuse a
    # call that asks for others.
    for want in "--head release-digests/$RELEASE_TAG" "--base trunk" "--state open"; do
      case " $* " in
        *" $want "*) ;;
        *) echo "fake gh: pr list must ask for $want" >&2; exit 1 ;;
      esac
    done
    jq -r "$jq_expr" <<<"$FAKE_PR_LIST_JSON" ;;
  "pr create")
    if [ "${FAKE_CREATE_FAILS:-0}" = 1 ]; then echo "HTTP 502" >&2; exit 1; fi
    if [ -n "${FAKE_CREATE_HOOK:-}" ]; then bash -c "$FAKE_CREATE_HOOK" >&2; fi
    echo "$head" > "$FAKE_GH_LOG.head"
    echo "https://github.com/spiceai/spiceai/pull/1" ;;
  "pr view")
    if [ -f "$FAKE_GH_LOG.head" ]; then head="$(cat "$FAKE_GH_LOG.head")"; else head="release-digests/$RELEASE_TAG"; fi
    oid="$(remote rev-parse "refs/heads/$head")"
    jq -n --arg oid "$oid" --arg state "${FAKE_PR_STATE:-OPEN}" --arg base "${FAKE_PR_BASE:-trunk}" \
      '{headRefOid: $oid, state: $state, baseRefName: $base}' | jq -r "$jq_expr" ;;
  "pr close") ;;
  "api repos/spiceai/spiceai/compare/"*)
    if [ "${FAKE_COMPARE_FAILS:-0}" = 1 ]; then echo "HTTP 502" >&2; exit 1; fi
    if [ -n "${FAKE_COMPARE_HOOK:-}" ]; then bash -c "$FAKE_COMPARE_HOOK" >&2; fi
    range="${2##*/compare/}"
    base="$(remote rev-parse "${range%%...*}^{commit}")"
    tip="$(remote rev-parse "${range##*...}^{commit}")"
    if [ "$base" = "$tip" ]; then status=identical
    elif remote merge-base --is-ancestor "$base" "$tip"; then status=ahead
    elif remote merge-base --is-ancestor "$tip" "$base"; then status=behind
    else status=diverged; fi
    jq -n --arg status "$status" '{status: $status}' | jq -r "$jq_expr" ;;
  *) echo "unexpected gh call: $*" >&2; exit 2 ;;
esac
"""


def sums(**digests):
    return "".join(f"{digest}  {name}\n" for name, digest in digests.items())


class RecordReleaseDigestsTest(unittest.TestCase):
    def setUp(self):
        self.files = {name: str(i) * 64 for i, name in enumerate(r.ASSETS, start=1)}
        self.text = sums(**self.files, **{"spice_linux_x86_64.tar.gz": "9" * 64, "install.sh": "8" * 64})

    def test_a_release_records_its_spiced_archives_in_version_order(self):
        document = json.loads(DIGESTS.read_text())
        updated = r.record(document, "v2.4.10", self.text)
        self.assertEqual(updated["releases"]["v2.4.10"], self.files)
        self.assertEqual(list(updated["releases"])[-1], "v2.4.10")
        self.assertEqual(updated["description"], document["description"])
        self.assertEqual({k: v for k, v in updated["releases"].items() if k != "v2.4.10"}, document["releases"])

    def test_a_star_line_counts_and_a_missing_archive_is_refused(self):
        star = self.text.replace(f"  {r.ASSETS[0]}", f" *{r.ASSETS[0]}")
        self.assertEqual(r.record({}, "v2.5.0", star)["releases"]["v2.5.0"], self.files)
        short = "".join(line + "\n" for line in self.text.splitlines() if r.ASSETS[1] not in line)
        with self.assertRaisesRegex(r.Error, "does not list spiced_linux_aarch64"):
            r.record({}, "v2.5.0", short)

    def test_only_a_final_release_is_recorded(self):
        for tag in ("v2.5.0-rc.1", "2.5.0", "v2.5", "v2.5.0/../x"):
            with self.subTest(tag=tag), self.assertRaisesRegex(r.Error, "not a release tag"):
                r.record({}, tag, self.text)

    def test_a_recorded_release_never_changes(self):
        once = r.record({}, "v2.5.0", self.text)
        self.assertEqual(r.record(once, "v2.5.0", self.text), once)
        other = self.text.replace(self.files[r.ASSETS[2]], "f" * 64)
        with self.assertRaisesRegex(r.Error, "already recorded with other digests"):
            r.record(once, "v2.5.0", other)

    def test_main_writes_the_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            digests = Path(tmp) / "release-digests.json"
            digests.write_text(DIGESTS.read_text())
            sums_file = Path(tmp) / "SHA256SUMS"
            sums_file.write_text(self.text)
            self.assertEqual(r.main(["--tag", "v2.4.10", "--sums", str(sums_file), "--digests", str(digests)]), 0)
            self.assertIn("v2.4.10", json.loads(digests.read_text())["releases"])
            self.assertTrue(digests.read_text().endswith("}\n"))
            self.assertEqual(r.main(["--tag", "v2.5.0-rc.1", "--sums", str(sums_file), "--digests", str(digests)]), 1)


class PublishReleaseRecordsTest(unittest.TestCase):
    def test_publishing_opens_the_trunk_change_from_the_attested_sha256sums(self):
        import yaml

        workflow = Path(__file__).resolve().parents[1] / "workflows" / "publish_release.yml"
        job = yaml.safe_load(workflow.read_text())["jobs"]["record-digests"]
        self.assertEqual(job["needs"], ["resolve", "publish"])
        steps = job["steps"]
        self.assertEqual(steps[0]["with"]["ref"], "refs/heads/trunk")
        verify = next(s for s in steps if s.get("uses") == "$/.github/actions/verify-attestation")
        self.assertEqual(verify["with"]["release"], "true")
        self.assertEqual(verify["with"]["source-commit"], "${{ needs.resolve.outputs.commit }}")
        run = steps[-1]["run"]
        self.assertLess(steps.index(verify), len(steps) - 1)
        self.assertIn("record_release_digests.py", run)
        self.assertIn("--base trunk", run)

    def test_a_release_candidates_publish_records_nothing(self):
        import yaml

        workflow = Path(__file__).resolve().parents[1] / "workflows" / "publish_release.yml"
        job = yaml.safe_load(workflow.read_text())["jobs"]["record-digests"]
        self.assertEqual(job.get("if"), "${{ !contains(inputs.release_version, '-') }}")


class RecordDigestsJobTest(unittest.TestCase):
    """Runs the record-digests job's own `run:` steps under bash, against a local remote and a fake gh."""

    TAG = "v2.4.10"
    TOKEN = "t0ken"

    def setUp(self):
        if not shutil.which("jq"):
            self.skipTest("the fake gh evaluates --jq with jq")
        import yaml

        self.steps = yaml.safe_load(WORKFLOW.read_text())["jobs"]["record-digests"]["steps"]
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        (self.tmp / "bin").mkdir()
        (self.tmp / "bin" / "gh").write_text(FAKE_GH)
        (self.tmp / "bin" / "gh").chmod(0o755)
        self.runner_temp = self.tmp / "runner"
        (self.runner_temp / "release").mkdir(parents=True)
        files = {name: str(i) * 64 for i, name in enumerate(r.ASSETS, start=1)}
        (self.runner_temp / "release" / "SHA256SUMS").write_text(sums(**files))
        # trunk: the recorder and the digests file as they are in this checkout.
        self.remote = self.tmp / "remote.git"
        self.git(self.tmp, "init", "-q", "--bare", "-b", "trunk", str(self.remote))
        seed = self.tmp / "seed"
        (seed / ".github" / "scripts").mkdir(parents=True)
        shutil.copy(DIGESTS, seed / ".github" / "release-digests.json")
        shutil.copy(Path(r.__file__), seed / ".github" / "scripts" / "record_release_digests.py")
        self.git(seed, "init", "-q", "-b", "trunk")
        self.git(seed, "add", ".")
        self.git(seed, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "seed")
        self.git(seed, "push", "-q", str(self.remote), "trunk")
        self.log = self.tmp / "gh.log"
        self.log.write_text("")

    def git(self, cwd, *args, env=None):
        return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True, env=env).stdout

    def env(self, **extra):
        base = {k: v for k, v in os.environ.items() if not k.startswith(("GITHUB_", "RUNNER_", "GIT_", "GH_"))}
        base.update({
            "PATH": f"{self.tmp / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.tmp),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            # The job pushes to github.com with its token in the URL; send that to the local remote.
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": f"url.{self.remote.as_uri()}.insteadOf",
            "GIT_CONFIG_VALUE_0": f"https://x-access-token:{self.TOKEN}@github.com/spiceai/spiceai.git",
            "GH_TOKEN": self.TOKEN,
            "GITHUB_REPOSITORY": "spiceai/spiceai",
            "GITHUB_RUN_ID": "42",
            "GITHUB_OUTPUT": str(self.tmp / "output"),
            "RUNNER_TEMP": str(self.runner_temp),
            "RELEASE_TAG": self.TAG,
            "FAKE_GH_LOG": str(self.log),
            "FAKE_REMOTE": str(self.remote),
            "FAKE_RELEASE_JSON": '{"isDraft": false, "isPrerelease": false}',
            "FAKE_PR_LIST_JSON": "[]",
        })
        base.update(extra)
        return base

    def step(self, name):
        (found,) = [s for s in self.steps if s.get("name") == name]
        return found

    def run_step(self, name, cwd, **env):
        (self.tmp / "output").write_text("")
        return subprocess.run(["bash", "-e", "-c", self.step(name)["run"]], cwd=cwd, env=self.env(**env),
                              capture_output=True, text=True, timeout=60)

    def checkout(self, name):
        """A fresh checkout of trunk's tip alone, as actions/checkout makes for each attempt of the job."""
        path = self.tmp / name
        self.git(self.tmp, "clone", "-q", "--depth", "1", "-b", "trunk", self.remote.as_uri(), str(path))
        return path

    def open_pr(self, cwd, **env):
        return self.run_step("Open the pull request that records the release", cwd, **env)

    def remote_branch(self):
        return self.git(self.remote, "for-each-ref", "--format=%(objectname)", f"refs/heads/release-digests/{self.TAG}").strip()

    def test_a_retry_after_its_branch_was_pushed_opens_the_pull_request(self):
        first = self.open_pr(self.checkout("attempt-1"), FAKE_CREATE_FAILS="1",
                             GIT_AUTHOR_DATE="2026-12-01T00:00:00Z", GIT_COMMITTER_DATE="2026-12-01T00:00:00Z")
        self.assertNotEqual(first.returncode, 0, first.stdout + first.stderr)
        pushed = self.remote_branch()
        self.assertTrue(pushed, "the first attempt pushed its branch before gh pr create failed")
        second = self.open_pr(self.checkout("attempt-2"),
                              GIT_AUTHOR_DATE="2026-12-01T00:05:00Z", GIT_COMMITTER_DATE="2026-12-01T00:05:00Z")
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        self.assertEqual(self.remote_branch(), pushed, "the retry reuses the branch it finds")
        creates = [line for line in self.log.read_text().splitlines() if line.startswith("gh pr create")]
        self.assertEqual(len(creates), 2, creates)
        self.assertIn(f"--head release-digests/{self.TAG}", creates[-1])

    def test_a_retry_after_trunk_moved_on_reuses_the_branch(self):
        first = self.open_pr(self.checkout("attempt-1"), FAKE_CREATE_FAILS="1")
        self.assertNotEqual(first.returncode, 0, first.stdout + first.stderr)
        pushed = self.remote_branch()
        mover = self.tmp / "mover"
        self.git(self.tmp, "clone", "-q", "-b", "trunk", str(self.remote), str(mover))
        (mover / "README.md").write_text("trunk moved on\n")
        self.git(mover, "add", "README.md")
        self.git(mover, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "later")
        self.git(mover, "push", "-q", "origin", "trunk")
        second = self.open_pr(self.checkout("attempt-2"))
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        self.assertIn("which an earlier attempt pushed", second.stdout)
        self.assertEqual(self.remote_branch(), pushed, "the retry reuses the branch it finds")
        self.assertIn("gh api repos/spiceai/spiceai/compare/", self.log.read_text())

    def test_an_open_recording_pull_request_is_left_as_it_is(self):
        first = self.open_pr(self.checkout("attempt-1"))
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        pushed = self.remote_branch()
        self.log.write_text("")
        proc = self.open_pr(self.checkout("attempt-2"), FAKE_PR_LIST_JSON=json.dumps(
            [{"url": "https://github.com/spiceai/spiceai/pull/7", "headRefOid": pushed, "isCrossRepository": False}]))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("https://github.com/spiceai/spiceai/pull/7", proc.stdout)
        self.assertEqual(self.remote_branch(), pushed, "nothing is pushed")
        self.assertNotIn("gh pr create", self.log.read_text())

    def push_branch(self, edit, parent="trunk"):
        """Push release-digests/<tag> as someone else could: one commit on `parent`, made by `edit`."""
        other = self.tmp / "other"
        if not other.exists():
            self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
        self.git(other, "checkout", "-q", "--detach", f"origin/{parent}" if parent == "trunk" else parent)
        edit(other)
        self.git(other, "add", "-A")
        self.git(other, "-c", "user.name=github-actions[bot]",
                 "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                 "commit", "-q", "-m", f"ci: record {self.TAG}'s spiced digests")
        self.git(other, "push", "-q", "origin", f"HEAD:refs/heads/release-digests/{self.TAG}")
        return self.remote_branch()

    def record_the_tag(self, checkout, **changes):
        """Record this release's true digests in `checkout`, with `changes` to other releases."""
        path = checkout / ".github" / "release-digests.json"
        document = json.loads(path.read_text())
        document = r.record(document, self.TAG, (self.runner_temp / "release" / "SHA256SUMS").read_text())
        for tag, entry in changes.items():
            document["releases"][tag] = entry
        path.write_text(json.dumps(document, indent=2) + "\n")

    def assert_refused(self, proc, reason):
        self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn(reason, proc.stdout + proc.stderr)
        self.assertNotIn("gh pr create", self.log.read_text())

    def test_a_pushed_branch_that_changes_another_release_is_refused(self):
        oldest = next(iter(json.loads(DIGESTS.read_text())["releases"]))
        self.push_branch(lambda co: self.record_the_tag(
            co, **{oldest: {asset: "f" * 64 for asset in r.ASSETS}, "v2.4.99": {asset: "e" * 64 for asset in r.ASSETS}}))
        self.assert_refused(self.open_pr(self.checkout("attempt")),
                            f"changes .github/release-digests.json other than recording {self.TAG}")

    def test_a_pushed_branch_that_changes_another_file_is_refused(self):
        def edit(co):
            self.record_the_tag(co)
            (co / ".github" / "workflows").mkdir(parents=True, exist_ok=True)
            (co / ".github" / "workflows" / "other.yml").write_text("on: push\n")
        self.push_branch(edit)
        self.assert_refused(self.open_pr(self.checkout("attempt")), "changes files other than .github/release-digests.json")

    def test_a_pushed_branch_on_a_commit_off_trunk_is_refused(self):
        # The parent changes an older release, and the branch's own commit only records this one, so the
        # pull request, which compares with trunk, would change both.
        oldest = next(iter(json.loads(DIGESTS.read_text())["releases"]))
        other = self.tmp / "other"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
        path = other / ".github" / "release-digests.json"
        document = json.loads(path.read_text())
        document["releases"][oldest] = {asset: "f" * 64 for asset in r.ASSETS}
        path.write_text(json.dumps(document, indent=2) + "\n")
        self.git(other, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-am", "off trunk")
        self.push_branch(self.record_the_tag, parent="HEAD")
        self.assert_refused(self.open_pr(self.checkout("attempt")), "is not on trunk")

    def test_a_pushed_branch_of_more_than_one_commit_is_refused(self):
        self.push_branch(lambda co: (co / "README.md").write_text("x\n"))
        self.push_branch(self.record_the_tag, parent="HEAD")
        self.assert_refused(self.open_pr(self.checkout("attempt")), "is not on trunk")

    def test_a_tag_called_trunk_does_not_put_a_parent_on_trunk(self):
        # The parent adds another file; a tag named `trunk` on it must not stand in for the branch.
        other = self.tmp / "other"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
        (other / ".github" / "workflows").mkdir(parents=True, exist_ok=True)
        (other / ".github" / "workflows" / "other.yml").write_text("on: push\n")
        self.git(other, "add", "-A")
        self.git(other, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "off trunk")
        self.git(other, "push", "-q", "origin", "HEAD:refs/tags/trunk")
        self.push_branch(self.record_the_tag, parent="HEAD")
        self.assert_refused(self.open_pr(self.checkout("attempt")), "is not on trunk")

    def test_a_pushed_branch_that_makes_the_file_a_link_or_executable_is_refused(self):
        # The link's target, or the executable's bytes, are exactly the recorded file.
        for mode in ("120000", "100755"):
            with self.subTest(mode=mode):
                def edit(co, mode=mode):
                    self.record_the_tag(co)
                    path = ".github/release-digests.json"
                    blob = self.git(co, "hash-object", "-w", path).strip()
                    self.git(co, "update-index", "--cacheinfo", f"{mode},{blob},{path}")
                    self.git(co, "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                             "commit", "-q", "-m", f"ci: record {self.TAG}'s spiced digests")
                    self.git(co, "push", "-q", "-f", "origin", f"HEAD:refs/heads/release-digests/{self.TAG}")
                other = self.tmp / "other"
                if not other.exists():
                    self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
                self.git(other, "checkout", "-q", "-f", "--detach", "origin/trunk")
                edit(other)
                self.log.write_text("")
                self.assert_refused(self.open_pr(self.checkout(f"attempt-{mode}")),
                                    "makes .github/release-digests.json something other than a regular file")

    def test_a_pushed_merge_commit_is_refused(self):
        # Its tree is trunk's with this release recorded, but it brings another history with it.
        other = self.tmp / "other"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
        self.git(other, "checkout", "-q", "--orphan", "elsewhere")
        self.git(other, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "elsewhere")
        self.git(other, "checkout", "-q", "--detach", "origin/trunk")
        self.record_the_tag(other)
        self.git(other, "add", "-A")
        tree = self.git(other, "write-tree").strip()
        merge = self.git(other, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit-tree", tree,
                         "-p", "origin/trunk", "-p", "elsewhere", "-m", f"ci: record {self.TAG}'s spiced digests").strip()
        self.git(other, "push", "-q", "origin", f"{merge}:refs/heads/release-digests/{self.TAG}")
        self.assert_refused(self.open_pr(self.checkout("attempt")), "is not one commit on another")

    def test_an_open_pull_request_from_a_branch_that_does_not_only_record_the_release_fails(self):
        oldest = next(iter(json.loads(DIGESTS.read_text())["releases"]))
        head = self.push_branch(lambda co: self.record_the_tag(co, **{oldest: {asset: "f" * 64 for asset in r.ASSETS}}))
        proc = self.open_pr(self.checkout("attempt"), FAKE_PR_LIST_JSON=json.dumps(
            [{"url": "https://github.com/spiceai/spiceai/pull/7", "headRefOid": head, "isCrossRepository": False}]))
        self.assert_refused(proc, "https://github.com/spiceai/spiceai/pull/7")
        self.assertIn(f"changes .github/release-digests.json other than recording {self.TAG}", proc.stdout + proc.stderr)

    def test_an_open_pull_request_whose_head_is_not_the_branch_tip_fails(self):
        first = self.open_pr(self.checkout("attempt-1"), FAKE_CREATE_FAILS="1")
        self.assertNotEqual(first.returncode, 0, first.stdout + first.stderr)
        self.log.write_text("")
        proc = self.open_pr(self.checkout("attempt-2"), FAKE_PR_LIST_JSON=json.dumps(
            [{"url": "https://github.com/spiceai/spiceai/pull/7", "headRefOid": "0" * 40, "isCrossRepository": False}]))
        self.assert_refused(proc, f"is not the tip of release-digests/{self.TAG}")

    def test_a_failed_comparison_with_trunk_stops_the_job(self):
        first = self.open_pr(self.checkout("attempt-1"), FAKE_CREATE_FAILS="1")
        self.assertNotEqual(first.returncode, 0, first.stdout + first.stderr)
        self.log.write_text("")
        proc = self.open_pr(self.checkout("attempt-2"), FAKE_COMPARE_FAILS="1")
        self.assert_refused(proc, "::error::Could not compare")
        self.assertNotIn("does not only record", proc.stdout + proc.stderr)

    def test_a_failed_branch_lookup_stops_the_job(self):
        first = self.open_pr(self.checkout("attempt-1"))
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        pushed = self.remote_branch()
        self.log.write_text("")
        # The remote is unreachable from here on; an open pull request from the branch is listed.
        proc = self.open_pr(self.checkout("attempt-2"), GIT_CONFIG_KEY_0=f"url.{(self.tmp / 'gone.git').as_uri()}.insteadOf",
                            FAKE_PR_LIST_JSON=json.dumps([{"url": "https://github.com/spiceai/spiceai/pull/7",
                                                           "headRefOid": pushed, "isCrossRepository": False}]))
        self.assert_refused(proc, "gone.git")
        self.assertNotIn("Close it and delete the branch", proc.stdout + proc.stderr)
        self.assertNotIn("gh pr list", self.log.read_text(), "the job stops before it reads the pull requests")

    def test_a_branch_whose_name_only_ends_like_the_recording_one_is_not_it(self):
        other = self.tmp / "other"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(other))
        self.git(other, "push", "-q", "origin", f"HEAD:refs/heads/x/refs/heads/release-digests/{self.TAG}")
        proc = self.open_pr(self.checkout("attempt"))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertNotIn("which an earlier attempt pushed", proc.stdout)
        self.assertTrue(self.remote_branch(), "the job pushed release-digests/<tag> itself")
        creates = [line for line in self.log.read_text().splitlines() if line.startswith("gh pr create")]
        self.assertEqual(len(creates), 1, creates)
        self.assertIn(f"--head release-digests/{self.TAG}", creates[0])

    def test_an_open_pull_request_whose_branch_moves_while_it_is_checked_fails(self):
        first = self.open_pr(self.checkout("attempt-1"))
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        pushed = self.remote_branch()
        self.log.write_text("")
        mover = self.tmp / "mover"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(mover))
        hook = (f"cd {mover} && git fetch -q origin && git checkout -q --detach origin/release-digests/{self.TAG}"
                " && echo x > other.txt && git add other.txt"
                " && git -c user.name=t -c user.email=t@example.invalid commit -q -m moved"
                f" && git push -q origin HEAD:refs/heads/release-digests/{self.TAG}")
        proc = self.open_pr(self.checkout("attempt-2"), FAKE_COMPARE_HOOK=hook, FAKE_PR_LIST_JSON=json.dumps(
            [{"url": "https://github.com/spiceai/spiceai/pull/7", "headRefOid": pushed, "isCrossRepository": False}]))
        self.assert_refused(proc, "changed while this job checked it")
        self.assertNotIn("is already open", proc.stdout)

    def test_an_open_pull_request_closed_or_moved_off_trunk_while_it_is_checked_fails(self):
        first = self.open_pr(self.checkout("attempt-1"))
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        listed = json.dumps([{"url": "https://github.com/spiceai/spiceai/pull/7", "headRefOid": self.remote_branch(),
                              "isCrossRepository": False}])
        for change in ({"FAKE_PR_STATE": "CLOSED"}, {"FAKE_PR_BASE": "release/2.4"}):
            with self.subTest(**change):
                self.log.write_text("")
                proc = self.open_pr(self.checkout(f"attempt-{len(change)}-{next(iter(change.values()))}"),
                                    FAKE_PR_LIST_JSON=listed, **change)
                self.assert_refused(proc, "changed while this job checked it")
                self.assertNotIn("is already open", proc.stdout)

    def test_a_pull_request_closed_or_moved_off_trunk_as_it_is_opened_fails(self):
        for change in ({"FAKE_PR_STATE": "CLOSED"}, {"FAKE_PR_BASE": "release/2.4"}):
            with self.subTest(**change):
                self.git(self.remote, "update-ref", "-d", f"refs/heads/release-digests/{self.TAG}")
                proc = self.open_pr(self.checkout(f"attempt-{next(iter(change.values()))}"), **change)
                self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertIn("not open against trunk", proc.stdout + proc.stderr)
                self.assertNotIn("which records", proc.stdout)

    def test_a_branch_that_moves_while_its_pull_request_is_opened_closes_it(self):
        mover = self.tmp / "mover"
        self.git(self.tmp, "clone", "-q", str(self.remote), str(mover))
        hook = (f"cd {mover} && git fetch -q origin && git checkout -q --detach origin/release-digests/{self.TAG}"
                " && echo x > other.txt && git add other.txt"
                " && git -c user.name=t -c user.email=t@example.invalid commit -q -m moved"
                f" && git push -q origin HEAD:refs/heads/release-digests/{self.TAG}")
        proc = self.open_pr(self.checkout("attempt"), FAKE_CREATE_HOOK=hook)
        self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("so this job closed it", proc.stdout + proc.stderr)
        self.assertIn("gh pr close https://github.com/spiceai/spiceai/pull/1", self.log.read_text())

    def test_a_fork_pull_request_from_a_branch_of_the_same_name_is_not_the_recording_one(self):
        # `gh pr list --head` matches a branch name in any fork too.
        proc = self.open_pr(self.checkout("attempt"), FAKE_PR_LIST_JSON=(
            '[{"url": "https://github.com/spiceai/spiceai/pull/8", "isCrossRepository": true}]'))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertTrue(self.remote_branch(), "the recording branch is pushed")
        self.assertIn(f"gh pr create --repo spiceai/spiceai --base trunk --head release-digests/{self.TAG}",
                      self.log.read_text())

    def test_a_pull_request_whose_origin_gh_does_not_report_is_not_the_recording_one(self):
        proc = self.open_pr(self.checkout("attempt"), FAKE_PR_LIST_JSON=(
            '[{"url": "https://github.com/spiceai/spiceai/pull/8"}, '
            '{"url": "https://github.com/spiceai/spiceai/pull/9", "isCrossRepository": null}]'))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertTrue(self.remote_branch(), "the recording branch is pushed")
        self.assertIn(f"gh pr create --repo spiceai/spiceai --base trunk --head release-digests/{self.TAG}",
                      self.log.read_text())

    def test_a_pushed_branch_with_other_digests_is_refused(self):
        other = self.checkout("other")
        digests = json.loads((other / ".github" / "release-digests.json").read_text())
        digests["releases"][self.TAG] = {asset: "f" * 64 for asset in r.ASSETS}
        (other / ".github" / "release-digests.json").write_text(json.dumps(digests, indent=2) + "\n")
        self.git(other, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-am", "other")
        self.git(other, "push", "-q", "origin", f"HEAD:refs/heads/release-digests/{self.TAG}")
        self.assert_refused(self.open_pr(self.checkout("attempt")),
                            f"changes .github/release-digests.json other than recording {self.TAG}")

    def test_only_a_full_release_on_github_is_recorded(self):
        gate = "steps.release.outputs.record == 'true'"
        for step in self.steps[self.steps.index(self.step("Check that the release is a full release")) + 1:]:
            with self.subTest(step=step.get("name")):
                self.assertEqual(step.get("if"), gate)
        for state, record in (('{"isDraft": false, "isPrerelease": true}', "false"),
                              ('{"isDraft": true, "isPrerelease": false}', "false"),
                              ('{"isDraft": false, "isPrerelease": false}', "true")):
            with self.subTest(state=state):
                proc = self.run_step("Check that the release is a full release", self.tmp, FAKE_RELEASE_JSON=state)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertEqual((self.tmp / "output").read_text(), f"record={record}\n")


if __name__ == "__main__":
    unittest.main()
