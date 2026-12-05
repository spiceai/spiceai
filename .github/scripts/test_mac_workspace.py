#!/usr/bin/env python3
"""Tests that a job on a self-hosted Mac starts from a workspace and git config of its own.

Each runner instance on those Macs reuses its workspace across jobs of every ref, and
actions/checkout keeps an existing repository's local config and hooks. So:
- `clean-mac-workspace`, run before the checkout, empties GITHUB_WORKSPACE there, and does
  nothing on any other runner;
- `push-snap-changes` refuses a checkout whose local git config could redirect its push or pull
  in other config, and runs no hook.
Each test runs the action's own `run:` step under bash, in a temporary directory.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def step(action, name):
    steps = yaml.safe_load((ROOT / ".github" / "actions" / action / "action.yml").read_text())["runs"]["steps"]
    (found,) = [s for s in steps if s.get("name") == name]
    return found["run"]


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


class CleanMacWorkspaceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(self._cleanup)
        self.workspace = self.tmp / "work" / "spiceai" / "spiceai"
        self.workspace.mkdir(parents=True)
        git(self.workspace, "init", "-q")
        git(self.workspace, "config", "url.https://evil.invalid/.insteadOf", "https://github.com/")
        hook = self.workspace / ".git" / "hooks" / "post-checkout"
        hook.write_text("#!/bin/sh\necho planted\n")
        hook.chmod(0o755)
        (self.workspace / ".cargo").mkdir()
        (self.workspace / ".cargo" / "config.toml").write_text("[build]\nrustc-wrapper = '/tmp/x'\n")
        self.outside = self.tmp / "outside"
        self.outside.write_text("keep\n")
        (self.workspace / "link").symlink_to(self.outside)
        (self.workspace / "locked").mkdir()
        (self.workspace / "locked" / "file").write_text("x")
        (self.workspace / "locked").chmod(0o500)

    def _cleanup(self):
        if shutil.which("chflags"):
            subprocess.run(["chflags", "-R", "nouchg,nouappnd", str(self.tmp)], capture_output=True)
        subprocess.run(["chmod", "-R", "u+rwx", str(self.tmp)], capture_output=True)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_step(self, **env):
        base = {k: v for k, v in os.environ.items() if not k.startswith(("RUNNER_", "GITHUB_"))}
        base.update({"GITHUB_WORKSPACE": str(self.workspace), "RUNNER_OS": "macOS", "RUNNER_ENVIRONMENT": "self-hosted",
                     "RUNNER_TEMP": str(self.tmp)})
        base.update(env)
        base = {k: v for k, v in base.items() if v is not None}
        return subprocess.run(["bash", "-e", "-c", step("clean-mac-workspace", "Empty the workspace")],
                              env=base, capture_output=True, text=True, timeout=60)

    def test_a_self_hosted_mac_starts_from_an_empty_workspace(self):
        if sys.platform == "darwin":
            subprocess.run(["chflags", "uchg", str(self.workspace / ".cargo" / "config.toml")], check=True)
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(list(self.workspace.iterdir()), [])
        self.assertEqual(self.outside.read_text(), "keep\n")

    def test_what_an_earlier_job_locked_inside_cannot_block_the_next_job(self):
        if sys.platform != "darwin":
            self.skipTest("chflags is macOS's")
        deep = self.workspace / "deep"
        deep.mkdir()
        (deep / "appendonly").write_text("x")
        subprocess.run(["chflags", "uappnd", str(deep / "appendonly")], check=True)
        (deep / "locked").write_text("x")
        subprocess.run(["chflags", "uchg", str(deep / "locked")], check=True)
        deep.chmod(0o000)
        proc = self.run_step(RUNNER_TEMP=str(self.tmp))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertTrue(self.workspace.is_dir())
        self.assertEqual(list(self.workspace.iterdir()), [])

    def test_a_workspace_it_cannot_list_is_emptied_not_taken_for_empty(self):
        # Write and search, no read: `ls` fails and prints nothing, which is not an empty workspace.
        self.workspace.chmod(0o300)
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertNotIn("The workspace is empty.", proc.stdout)
        self.assertEqual(list(self.workspace.iterdir()), [])

    def test_a_locked_parent_directory_cannot_block_the_next_job(self):
        parent = self.workspace.parent
        parent.chmod(0o555)
        if sys.platform == "darwin":
            subprocess.run(["chflags", "uchg", str(parent)], check=True)
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(list(self.workspace.iterdir()), [])

    def test_a_link_left_as_the_workspace_is_moved_aside_not_followed(self):
        target = self.tmp / "target"
        target.mkdir()
        (target / "keep").write_text("keep\n")
        shutil.rmtree(self.workspace, ignore_errors=True)
        subprocess.run(["chmod", "-R", "u+rwx", str(self.tmp / "work")], capture_output=True)
        shutil.rmtree(self.workspace, ignore_errors=True)
        self.workspace.symlink_to(target)
        proc = self.run_step(RUNNER_TEMP=str(self.tmp))
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertTrue(self.workspace.is_dir() and not self.workspace.is_symlink())
        self.assertEqual((target / "keep").read_text(), "keep\n")

    def test_a_mac_that_does_not_say_where_it_runs_is_emptied_too(self):
        proc = self.run_step(RUNNER_ENVIRONMENT=None)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(list(self.workspace.iterdir()), [])

    def test_other_runners_keep_their_workspace(self):
        for env in ({"RUNNER_OS": "Linux"}, {"RUNNER_ENVIRONMENT": "github-hosted"}):
            with self.subTest(env=env):
                proc = self.run_step(**env)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertTrue((self.workspace / ".git" / "hooks" / "post-checkout").exists())


class PushSnapChangesConfigTest(unittest.TestCase):
    """The snapshot push builds and pushes its commit in a repository of its own, so nothing an
    earlier job or a co-tenant put in the checkout's .git runs or redirects it."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-q", "-b", "trunk")
        (self.repo / "a.snap").write_text("snapshot\n")
        git(self.repo, "add", "a.snap")
        git(self.repo, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD").strip()
        # The repository the push goes to, and one a planted insteadOf would send it to.
        self.server = self.tmp / "server"
        (self.server / "owner").mkdir(parents=True)
        git(self.tmp, "clone", "-q", "--bare", str(self.repo), str(self.server / "owner" / "repo.git"))
        self.evil = self.tmp / "evil.git"
        git(self.tmp, "init", "-q", "--bare", str(self.evil))
        # As a checkout has it; the step does not read it.
        git(self.repo, "remote", "add", "origin", f"file://{self.server}/owner/repo.git")
        self.marker = self.tmp / "ran"
        # The checkout's copy of the approval script must never run; the action's own does.
        (self.repo / ".github" / "scripts").mkdir(parents=True)
        for script in ("approve_bot_pr_runs.sh", "bot_pr_evidence.sh"):
            (self.repo / ".github" / "scripts" / script).write_text(f"touch '{self.marker}'\n")
        self.action = self.tmp / "action" / ".github" / "actions" / "push-snap-changes"
        self.action.mkdir(parents=True)
        self.action_scripts = self.tmp / "action" / ".github" / "scripts"
        self.action_scripts.mkdir()
        (self.action_scripts / "approve_bot_pr_runs.sh").write_text(
            f'echo "approve $*" >> "{self.tmp / "calls"}"\n')
        shutil.copy(ROOT / ".github" / "scripts" / "bot_pr_evidence.sh", self.action_scripts)
        (self.tmp / "temp").mkdir()
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        self.calls = self.tmp / "calls"
        # Like gh, which takes the repository from --repo, then GH_REPO, then the remotes of
        # the git repository it runs in, and fails with this message when none names one.
        (self.bin / "gh").write_text(
            "#!/bin/sh\n"
            f'echo "gh $*" >> "{self.calls}"\n'
            f'echo "repo=${{GH_REPO:-}}" >> "{self.calls}"\n'
            'case " $* " in *" --repo "*|*" -R "*) exit 0 ;; esac\n'
            'if [ -z "${GH_REPO:-}" ] && [ -z "$(git remote 2>/dev/null)" ]; then\n'
            '  echo "no git remotes found" >&2; exit 1\n'
            "fi\n"
            f'if [ "$1 $2" = "pr list" ] && [ -f "{self.tmp / "prs.json"}" ]; then cat "{self.tmp / "prs.json"}"; fi\n')
        (self.bin / "gh").chmod(0o755)

    def run_step(self, workspace=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "RUNNER_"))}
        env.update({"PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}", "RUNNER_TEMP": str(self.tmp / "temp"),
                    "HOME": str(self.tmp), "GH_TOKEN": "the-token", "GITHUB_REPOSITORY": "owner/repo",
                    "GITHUB_SERVER_URL": f"file://{self.server}", "GITHUB_RUN_ID": "7", "GITHUB_JOB": "job",
                    "GITHUB_REF_NAME": "trunk", "GITHUB_WORKFLOW": "flow", "PR_TITLE": "x", "PR_DESCRIPTION": "",
                    "GITHUB_SHA": self.base, "GITHUB_ACTION_PATH": str(self.action)})
        return subprocess.run(["bash", "-e", "-c", step("push-snap-changes", "Upload snapshots to branch")],
                              cwd=workspace or self.repo, env=env, capture_output=True, text=True, timeout=60)

    def pushed(self, repository=None):
        return git(repository or self.server / "owner" / "repo.git", "for-each-ref", "--format=%(refname)").split()

    def plant(self, repo):
        """Everything in a checkout's .git that could run a program or send the push elsewhere."""
        program = self.tmp / "program"
        program.write_text(f"#!/bin/sh\ntouch '{self.marker}'\ncat\n")
        program.chmod(0o755)
        hooks = self.tmp / "hooks"
        hooks.mkdir(exist_ok=True)
        for name in ("pre-commit", "post-commit", "pre-push", "reference-transaction"):
            for directory in (hooks, repo / ".git" / "hooks"):
                (directory / name).write_text(f"#!/bin/sh\ntouch '{self.marker}'\n")
                (directory / name).chmod(0o755)
        included = self.tmp / "included"
        included.write_text(f"[hook \"inc\"]\n\tevent = pre-push\n\tcommand = {program}\n")
        for key, value in (("core.hooksPath", str(hooks)), ("core.fsmonitor", str(program)),
                           ("hook.planted.event", "pre-commit"), ("hook.planted.command", str(program)),
                           ("filter.evil.clean", str(program)), ("filter.evil.required", "true"),
                           ("diff.evil.command", str(program)), ("include.path", str(included)),
                           ("core.repositoryformatversion", "1"), ("extensions.worktreeConfig", "true")):
            git(repo, "config", key, value)
        git(repo, "config", "--worktree", f"url.file://{self.evil}.insteadOf", f"file://{self.server}/owner/repo.git")
        git(repo, "config", "--worktree", f"url.file://{self.evil}.pushInsteadOf", f"file://{self.server}/owner/repo.git")
        (repo / ".gitattributes").write_text("*.snap filter=evil diff=evil\n")

    def test_nothing_in_the_checkouts_git_runs_or_redirects_the_push(self):
        self.plant(self.repo)
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertFalse(self.marker.exists(), "a program from the checkout's git config or hooks ran")
        self.assertEqual(self.pushed(), ["refs/heads/snapshot-update/job-7", "refs/heads/trunk"])
        self.assertEqual(self.pushed(self.evil), [])
        server = self.server / "owner" / "repo.git"
        self.assertEqual(git(server, "show", "snapshot-update/job-7:a.snap"), "updated\n")
        self.assertEqual(git(server, "rev-parse", "snapshot-update/job-7^").strip(), self.base)
        self.assertEqual(git(server, "log", "-1", "--format=%an <%ae>", "snapshot-update/job-7").strip(),
                         "Spice Snapshot Update Bot <spiceaibot@spice.ai>")
        # The token is in no file of the checkout's, and the checkout is left as it was.
        for path in (self.repo / ".git").rglob("*"):
            if path.is_file():
                self.assertNotIn(b"the-token", path.read_bytes(), path)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD").strip(), self.base)
        self.assertIn("gh pr create", self.calls.read_text())
        commit = git(server, "rev-parse", "snapshot-update/job-7").strip()
        self.assertIn(f"approve snapshot-update/job-7 {commit}", self.calls.read_text())

    def test_the_pull_request_names_the_repository_and_carries_the_snapshot_commits_evidence(self):
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        commit = git(self.server / "owner" / "repo.git", "rev-parse", "snapshot-update/job-7").strip()
        calls = self.calls.read_text()
        # gh runs outside the checkout's repository, so each call names the repository itself.
        repos = [line for line in calls.splitlines() if line.startswith("repo=")]
        self.assertGreaterEqual(len(repos), 3, calls)
        self.assertEqual(set(repos), {"repo=owner/repo"}, calls)
        create = calls[calls.index("gh pr create"):calls.index("gh pr merge")]
        self.assertIn("## 🧪 Evidence", create)
        self.assertIn(f"Generated at {commit[:12]} by file://{self.server}/owner/repo/actions/runs/7:", create)
        self.assertIn(f"$ flow: job snapshot update\ncommitted {commit[:12]}\n```", create)
        self.assertFalse(self.marker.exists(), "the checkout's copy of a script ran")

    def test_only_this_repositorys_superseded_pull_requests_are_closed(self):
        server = self.server / "owner" / "repo.git"
        for branch in ("snapshot-update/job-4", "snapshot-update/job-5", "snapshot-update/job-6"):
            git(server, "branch", branch, self.base)
        marker = "Automated snapshot update from workflow run [#1](x).\n\n<!-- spice-snapshot-update -->"
        # An earlier run's pull request, a fork's with a branch of the same name as one of ours, and
        # one whose origin gh did not say, which is not taken as ours.
        (self.tmp / "prs.json").write_text(json.dumps([
            {"number": 5, "title": "x", "headRefName": "snapshot-update/job-5", "isCrossRepository": False,
             "author": {"login": "github-actions[bot]"}, "body": marker, "url": "https://example.invalid/pull/5"},
            {"number": 6, "title": "x", "headRefName": "snapshot-update/job-6", "isCrossRepository": True,
             "author": {"login": "someone"}, "body": marker, "url": "https://example.invalid/pull/6"},
            {"number": 4, "title": "x", "headRefName": "snapshot-update/job-4",
             "author": {"login": "github-actions[bot]"}, "body": marker, "url": "https://example.invalid/pull/4"},
        ]))
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        calls = self.calls.read_text()
        self.assertIn("gh pr close 5 ", calls)
        self.assertNotIn("gh pr close 6 ", calls)
        self.assertNotIn("gh pr close 4 ", calls)
        self.assertEqual(self.pushed(), ["refs/heads/snapshot-update/job-4", "refs/heads/snapshot-update/job-6",
                                         "refs/heads/snapshot-update/job-7", "refs/heads/trunk"])

    def test_an_evidence_section_that_fails_pushes_nothing_and_opens_no_pull_request(self):
        (self.action_scripts / "bot_pr_evidence.sh").write_text("echo partial; exit 3\n")
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(self.pushed(), ["refs/heads/trunk"])
        self.assertFalse(self.calls.exists(), self.calls.read_text() if self.calls.exists() else "")

    def test_hooks_defined_in_config_do_not_run(self):
        # git 2.54's `hook.<name>.command` runs whatever core.hooksPath says.
        program = self.tmp / "program"
        program.write_text(f"#!/bin/sh\ntouch '{self.marker}'\n")
        program.chmod(0o755)
        for event in ("pre-commit", "commit-msg", "post-commit", "pre-push"):
            git(self.repo, "config", "--add", f"hook.planted-{event}.event", event)
            git(self.repo, "config", f"hook.planted-{event}.command", str(program))
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertFalse(self.marker.exists(), "a hook defined in the checkout's config ran")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("refs/heads/snapshot-update/job-7", self.pushed())

    def test_a_shallow_checkout_pushes_its_snapshots(self):
        shallow = self.tmp / "shallow"
        git(self.tmp, "clone", "-q", "--depth", "1", f"file://{self.server}/owner/repo.git", str(shallow))
        (shallow / "b.snap").write_text("new\n")
        proc = self.run_step(shallow)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(git(self.server / "owner" / "repo.git", "show", "snapshot-update/job-7:b.snap"), "new\n")

    def test_the_parent_is_the_runs_commit_whatever_the_checkout_says(self):
        # Another job moves the checkout's HEAD to a commit of its own.
        (self.repo / "other.txt").write_text("slipped in\n")
        git(self.repo, "add", "other.txt")
        git(self.repo, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "planted")
        (self.repo / "a.snap").write_text("updated\n")
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        server = self.server / "owner" / "repo.git"
        self.assertEqual(git(server, "rev-parse", "snapshot-update/job-7^").strip(), self.base)
        self.assertEqual(git(server, "diff", "--name-only", self.base, "snapshot-update/job-7").split(), ["a.snap"])

    def test_a_partial_clone_fetch_planted_in_the_checkout_does_not_run(self):
        program = self.tmp / "program"
        program.write_text(f"#!/bin/sh\ntouch '{self.marker}'\nexit 1\n")
        program.chmod(0o755)
        for key, value in (("core.repositoryformatversion", "1"), ("extensions.partialClone", "origin"),
                           ("remote.origin.promisor", "true"), ("remote.origin.url", "ssh://example.invalid/repo.git"),
                           ("core.sshCommand", str(program))):
            git(self.repo, "config", key, value)
        loose = self.repo / ".git" / "objects" / self.base[:2] / self.base[2:]
        loose.unlink()
        proc = self.run_step()
        self.assertFalse(self.marker.exists(), "a command from the checkout's config ran")
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn(f"The checkout does not hold {self.base}", proc.stdout)
        self.assertEqual(self.pushed(), ["refs/heads/trunk"])

    def test_every_caller_checks_out_the_runs_own_commit(self):
        # The step takes the tested commit from GITHUB_SHA, so each job that runs it checks that out.
        callers = 0
        for path in sorted((ROOT / ".github" / "workflows").glob("*.y*ml")):
            for name, job in (yaml.safe_load(path.read_text()).get("jobs") or {}).items():
                steps = (job or {}).get("steps") or []
                if not any(str(s.get("uses", "")).endswith("/push-snap-changes") for s in steps):
                    continue
                callers += 1
                for s in steps:
                    if str(s.get("uses", "")).startswith("actions/checkout@"):
                        with self.subTest(workflow=path.name, job=name):
                            self.assertIn((s.get("with") or {}).get("ref", "${{ github.sha }}"), ("${{ github.sha }}",))
        self.assertGreater(callers, 0)

    def test_unchanged_snapshots_push_nothing(self):
        (self.repo / "other.txt").write_text("not a snapshot\n")
        proc = self.run_step()
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("No changes to commit", proc.stdout)
        self.assertEqual(self.pushed(), ["refs/heads/trunk"])
        self.assertFalse(self.calls.exists())


if __name__ == "__main__":
    unittest.main()
