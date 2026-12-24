#!/usr/bin/env python3
"""Replays where the `latest` image tags end after releases are published.

publish_release.yml publishes a release, then calls spiced_docker.yml, whose
`publish` job pushes the release's images and moves `latest`. These tests run
the real `run:` steps of spiced_docker.yml's `setup` and `publish` jobs under
bash, in order, with `docker`, `gh` and `push_release_image.sh` replaced by a
recorder and the GitHub releases API answered from memory. The inputs
spiced_docker.yml gets are evaluated from publish_release.yml's own
expressions, and the `publish` job outputs they read come from
publish_release.py's real `publish` command. Where `latest` ends is read from
the recorded pushes, not from the workflows' text.

"Re-run failed jobs" keeps the outputs of the jobs it does not re-run, so a
re-run push job gets the inputs its first attempt computed. A push job re-run
for an older release after a newer one has moved `latest` must leave `latest`
on the newer release.

Run: python .github/scripts/test_release_latest_tags.py -v
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

import yaml

SCRIPTS = Path(__file__).resolve().parent
WORKFLOWS = SCRIPTS.parent / "workflows"
sys.path.insert(0, str(SCRIPTS))

import publish_release  # noqa: E402
from test_publish_release import REPO, SHA, FakeApi  # noqa: E402

RELEASE_WORKFLOW = "publish_release.yml"
IMAGE_WORKFLOW = "spiced_docker.yml"
# Where a release's images are published.
REPOSITORIES = ("ghcr.io/spiceai/spiceai", "spiceai/spiceai")

# Recorder for `docker`, `gh` and push_release_image.sh: logs its argv and
# whether it succeeded. A push to $REPLAY_FAIL_TARGET fails, as a registry
# error would. `gh release view TAG --json isDraft -q .isDraft` answers from the
# releases the test has published, as GitHub's CLI would.
STUB = r"""
import json, os, sys
name = os.path.basename(sys.argv[0])
args = sys.argv[1:]
ok = not (name == "push_release_image.sh" and args[2:3] == [os.environ.get("REPLAY_FAIL_TARGET")])
with open(os.environ["REPLAY_LOG"], "a", encoding="utf-8") as log:
    log.write(json.dumps({"argv": [name, *args], "ok": ok}) + "\n")
if not ok:
    print(f"failed to push {args[2]}", file=sys.stderr)
    sys.exit(1)
if name == "gh" and args[:2] == ["release", "view"]:
    with open(os.environ["REPLAY_RELEASES"], encoding="utf-8") as f:
        found = [r for r in json.load(f) if r["tag_name"] == args[2]]
    if not found:
        print("release not found", file=sys.stderr)
        sys.exit(1)
    print("true" if found[0]["draft"] else "false")
"""

# A stand-in for `requests`, so publish_release.py run by a step reads the
# releases the test has published. Two releases per page, with a `next` link,
# as the API pages them. It answers nothing else: a step that writes to the
# API fails.
FAKE_REQUESTS = r"""
import json, os, urllib.parse

PAGE = 2


class Response:
    def __init__(self, status, body, links=None):
        self.status_code = status
        self.ok = 200 <= status < 300
        self._body = body
        self.text = json.dumps(body)
        self.links = links or {}

    def json(self):
        return self._body


class Session:
    def __init__(self):
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        parsed = urllib.parse.urlparse(url)
        if not parsed.path.endswith("/repos/" + os.environ["GITHUB_REPOSITORY"] + "/releases"):
            return Response(404, {"message": "Not Found"})
        page = int(dict(urllib.parse.parse_qsl(parsed.query)).get("page", "1"))
        with open(os.environ["REPLAY_RELEASES"], encoding="utf-8") as f:
            releases = json.load(f)
        links = {}
        if page * PAGE < len(releases):
            links = {"next": {"url": urllib.parse.urlunparse(parsed._replace(query=f"page={page + 1}"))}}
        return Response(200, releases[(page - 1) * PAGE : page * PAGE], links)

    def _write(self, *args, **kwargs):
        return Response(403, {"message": "the image push job does not write to the releases API"})

    post = patch = put = delete = _write
"""


class ExpressionError(Exception):
    """An expression this evaluator does not model. Extend it rather than skip."""


_TOKEN = re.compile(
    r"(?P<str>'(?:[^']|'')*')|(?P<num>\d+(?:\.\d+)?)|(?P<op>==|!=|&&|\|\||!|\(|\))"
    r"|(?P<name>[A-Za-z_][A-Za-z0-9_-]*(?:\.[A-Za-z_][A-Za-z0-9_-]*)*)"
)


def evaluate(expression, context):
    """A GitHub Actions expression made of context paths, literals, `==`, `!=`,
    `!`, `&&`, `||` and parentheses. Anything else, a function call among them,
    raises ExpressionError, so a workflow change the replay cannot follow fails
    the test instead of passing it."""
    text = expression.strip()
    tokens = []
    pos = 0
    while pos < len(text):
        if text[pos].isspace():
            pos += 1
            continue
        m = _TOKEN.match(text, pos)
        if not m:
            raise ExpressionError(f"cannot read {text[pos:]!r} in ${{{{ {text} }}}}")
        tokens.append((m.lastgroup, m.group(m.lastgroup)))
        pos = m.end()
    tokens.append(("end", ""))
    index = 0

    def peek():
        return tokens[index][1]

    def take(value=None):
        nonlocal index
        token = tokens[index]
        if value is not None and token[1] != value:
            raise ExpressionError(f"expected {value!r} in ${{{{ {text} }}}}")
        index += 1
        return token

    def primary():
        kind, value = take()
        if kind == "op" and value == "(":
            result = either()
            take(")")
            return result
        if kind == "str":
            return value[1:-1].replace("''", "'")
        if kind == "num":
            return float(value) if "." in value else int(value)
        if kind == "name":
            if peek() == "(":
                raise ExpressionError(f"function {value}() in ${{{{ {text} }}}} is not modelled")
            if value in ("true", "false"):
                return value == "true"
            if value == "null":
                return None
            node = context
            for part in value.split("."):
                node = node.get(part) if isinstance(node, dict) else None
            return node
        raise ExpressionError(f"unexpected {value!r} in ${{{{ {text} }}}}")

    def comparison():
        left = primary()
        if peek() in ("==", "!="):
            op = take()[1]
            right = primary()
            if isinstance(left, str) and isinstance(right, str):
                equal = left.lower() == right.lower()
            elif type(left) is type(right):
                equal = left == right
            else:
                raise ExpressionError(f"comparing {left!r} with {right!r} in ${{{{ {text} }}}} is not modelled")
            return equal if op == "==" else not equal
        return left

    def unary():
        if peek() == "!":
            take()
            return not truthy(unary())
        return comparison()

    def both():
        left = unary()
        while peek() == "&&":
            take()
            right = unary()
            left = right if truthy(left) else left
        return left

    def either():
        left = both()
        while peek() == "||":
            take()
            right = both()
            left = left if truthy(left) else right
        return left

    result = either()
    if tokens[index][0] != "end":
        raise ExpressionError(f"unexpected {peek()!r} in ${{{{ {text} }}}}")
    return result


def truthy(value):
    return value not in (None, False, 0, "")


def text_of(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    return "" if value is None else str(value)


_EXPRESSION = re.compile(r"\$\{\{(.*?)\}\}", re.S)


def interpolate(template, context):
    return _EXPRESSION.sub(lambda m: text_of(evaluate(m.group(1), context)), text_of(template))


def value_of(template, context):
    """A `with:` or `outputs:` value: one whole expression keeps its type, as GitHub keeps it."""
    whole = _EXPRESSION.fullmatch(text_of(template).strip())
    return evaluate(whole.group(1), context) if whole else interpolate(template, context)


def load(name):
    workflow = yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))
    # YAML 1.1 reads the `on` key as true.
    if True in workflow:
        workflow["on"] = workflow.pop(True)
    return workflow


def github_outputs(text):
    """`$GITHUB_OUTPUT` as GitHub reads `name=value` lines."""
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)


class Runner:
    """Runs workflow steps under bash, recording what they call."""

    def __init__(self, tmp, fail_target=""):
        root = Path(tmp)
        self.fail_target = fail_target
        self.bin = root / "bin"
        self.work = root / "work"
        self.fakepy = root / "fakepy"
        self.log = root / "calls.jsonl"
        self.releases = root / "releases.json"
        self.output = root / "github_output"
        for d in (self.bin, self.work / ".github" / "scripts", self.fakepy):
            d.mkdir(parents=True)
        stub = f"#!{sys.executable} -I\n{STUB}"
        for path in (self.bin / "gh", self.bin / "docker", self.work / ".github/scripts/push_release_image.sh"):
            path.write_text(stub, encoding="utf-8")
            path.chmod(0o755)
        shutil.copy(SCRIPTS / "publish_release.py", self.work / ".github/scripts/publish_release.py")
        (self.fakepy / "requests.py").write_text(FAKE_REQUESTS, encoding="utf-8")
        self.releases.write_text("[]", encoding="utf-8")
        self.log.touch()

    def calls(self):
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines()]

    def run_job(self, workflow, job_name, context):
        """Run the job's `run:` steps in order, as GitHub does, until one fails.

        Returns (the failed step and its error, or None; step outputs by id).
        `uses:` steps are skipped: they set up tools the recorder replaces.
        """
        job = workflow["jobs"][job_name]
        context = {**context, "steps": {}}
        for step in job["steps"]:
            if "run" not in step:
                continue
            if "if" in step:
                condition = _EXPRESSION.fullmatch(str(step["if"]).strip())
                if not truthy(evaluate(condition.group(1) if condition else str(step["if"]), context)):
                    continue
            if step.get("shell", "bash") != "bash":
                raise ExpressionError(f"step {step.get('name')!r} runs in {step['shell']}, which is not modelled")
            env = {}
            for scope in (workflow, job, step):
                env.update({k: interpolate(v, context) for k, v in scope.get("env", {}).items()})
            self.output.write_text("", encoding="utf-8")
            completed = subprocess.run(
                ["bash", "--noprofile", "--norc", "-e", "-c", interpolate(step["run"], context)],
                cwd=self.work / step.get("working-directory", "."),
                capture_output=True,
                text=True,
                check=False,
                env={
                    "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
                    "PYTHONPATH": str(self.fakepy),
                    "REPLAY_LOG": str(self.log),
                    "REPLAY_RELEASES": str(self.releases),
                    "REPLAY_FAIL_TARGET": self.fail_target,
                    "GITHUB_OUTPUT": str(self.output),
                    "GITHUB_REPOSITORY": REPO,
                    **env,
                },
            )
            if step.get("id"):
                context["steps"][step["id"]] = {"outputs": github_outputs(self.output.read_text(encoding="utf-8"))}
            if completed.returncode != 0:
                return f"{step.get('name')}: {(completed.stderr or completed.stdout).strip()}", context["steps"]
        return None, context["steps"]


class Releases:
    """Releases published through publish_release.yml, and the image pushes of
    spiced_docker.yml, with a registry of the release each tag points to."""

    def __init__(self, test, published=(), registry=None):
        self.test = test
        self.api = FakeApi(releases=[
            {"id": i, "tag_name": tag, "draft": False, "prerelease": False} for i, tag in enumerate(published, 1)
        ])
        self.release_workflow = load(RELEASE_WORKFLOW)
        self.image_workflow = load(IMAGE_WORKFLOW)
        self.registry = dict(registry or {})
        tmp = tempfile.TemporaryDirectory()
        test.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def publish(self, version, prerelease=False):
        """publish_release.yml's `publish` job for version; returns its job outputs."""
        tag = f"v{version}"
        d = self.tmp / f"release-{version}"
        d.mkdir()
        sums = []
        for name in ("spiced_linux_x86_64.tar.gz", "spiced_linux_aarch64.tar.gz"):
            (d / name).write_bytes(f"{tag} {name}".encode())
            sums.append(f"{publish_release.sha256_file(str(d / name))} *{name}")
        (d / "SHA256SUMS").write_text("\n".join(sums) + "\n")
        output = d / "github_output"
        output.touch()
        env = {"GITHUB_TOKEN": "t", "GITHUB_OUTPUT": str(output)}
        with unittest.mock.patch.dict(os.environ, env), \
                unittest.mock.patch.object(publish_release, "Api", lambda token: self.api):
            code = publish_release.main(["--repo", REPO, "--tag", tag, "publish", "--dir", str(d),
                                         "--sums", str(d / "SHA256SUMS"),
                                         "--prerelease", "true" if prerelease else "false", "--sha", SHA])
        self.test.assertEqual(code, 0, f"publishing {tag} failed")
        steps = {"publish": {"outputs": github_outputs(output.read_text())}}
        job = self.release_workflow["jobs"]["publish"]
        sha256 = next(s for s in job["steps"] if s.get("id") == "sha256")
        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(tmp)
            shutil.copytree(d, runner.work / sha256["working-directory"])
            failed, recorded = runner.run_job({"jobs": {"publish": {"steps": [sha256]}}}, "publish", {})
        self.test.assertIsNone(failed)
        steps.update(recorded)
        context = {"steps": steps, "needs": {"resolve": {"outputs": {"commit": SHA}}}}
        return {name: value_of(expr, context) for name, expr in job.get("outputs", {}).items()}

    def image_inputs(self, version, publish_outputs):
        """The inputs publish_release.yml's `images` job passes spiced_docker.yml."""
        job = self.release_workflow["jobs"]["images"]
        self.test.assertEqual(job["uses"], f"./.github/workflows/{IMAGE_WORKFLOW}")
        context = {"inputs": {"release_version": version}, "needs": {"publish": {"outputs": publish_outputs}}}
        declared = self.image_workflow["on"]["workflow_call"]["inputs"]
        passed = set(job.get("with", {}))
        self.test.assertEqual(passed - set(declared), set(), f"{IMAGE_WORKFLOW} does not declare these inputs")
        required = {name for name, spec in declared.items() if spec.get("required")}
        self.test.assertEqual(required - passed, set(), f"{RELEASE_WORKFLOW} does not pass these required inputs")
        inputs = {}
        for name, expr in job["with"].items():
            value = value_of(expr, context)
            if declared[name].get("type") == "boolean":
                if value in ("true", "false"):
                    value = value == "true"
                self.test.assertIsInstance(value, bool, f"input {name}")
            else:
                value = text_of(value)
            inputs[name] = value
        return inputs

    def context(self, inputs):
        return {"inputs": inputs, "github": {"token": "token", "repository": REPO}, "vars": {}}

    def setup(self, version, inputs):
        """spiced_docker.yml's `setup` job for version; returns its job outputs."""
        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(tmp)
            runner.releases.write_text(json.dumps(self.api.releases), encoding="utf-8")
            context = self.context(inputs)
            failed, steps = runner.run_job(self.image_workflow, "setup", context)
        self.test.assertIsNone(failed, f"the setup job failed for {version}")
        setup = self.image_workflow["jobs"]["setup"]
        return {n: value_of(e, {**context, "steps": steps}) for n, e in setup.get("outputs", {}).items()}

    def push(self, version, inputs, setup=None, fail_target=""):
        """spiced_docker.yml's `publish` job for version, after its `setup` job.

        `setup` is the setup job's outputs when only the push job runs, as in a
        re-run of failed jobs, which keeps the outputs of the jobs that
        succeeded; without it the setup job runs first. A push to fail_target
        fails. Returns (the failed step or None, the successful pushes in order
        as (kind, target)). Each tag pushed then points to version's images."""
        if setup is None:
            setup = self.setup(version, inputs)
        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(tmp, fail_target)
            runner.releases.write_text(json.dumps(self.api.releases), encoding="utf-8")
            context = {**self.context(inputs), "needs": {"setup": {"outputs": setup}}}
            failed, _ = runner.run_job(self.image_workflow, "publish", context)
            pushes = []
            for call in runner.calls():
                argv = call["argv"]
                if argv[0] == "push_release_image.sh" and call["ok"]:
                    pushes.append((argv[1], argv[3]))
                    self.registry[argv[3]] = version
        return failed, pushes

    def latest(self):
        """The release each `latest` tag points to, by tag."""
        return {target: v for target, v in self.registry.items() if target.endswith(":latest")}


class LatestTagTests(unittest.TestCase):
    def assert_pushes(self, pushes, version, moves_latest):
        """The job pushed version's tag to every repository, then, when the
        release is the latest, moved every `latest`, and pushed nothing else."""
        versions = [target for kind, target in pushes if kind == "version"]
        latest = [target for kind, target in pushes if kind == "latest"]
        self.assertEqual(sorted(versions), sorted(f"{repo}:{version}" for repo in REPOSITORIES), pushes)
        expected_latest = sorted(f"{repo}:latest" for repo in REPOSITORIES) if moves_latest else []
        self.assertEqual(sorted(latest), expected_latest, pushes)
        self.assertEqual(len(pushes), len(versions) + len(latest), pushes)
        if latest:
            last_version = max(i for i, (kind, _) in enumerate(pushes) if kind == "version")
            first_latest = min(i for i, (kind, _) in enumerate(pushes) if kind == "latest")
            self.assertLess(last_version, first_latest, f"`latest` moved before every version tag was pushed: {pushes}")

    def assert_latest_on(self, r, version):
        self.assertEqual(r.latest(), {f"{repo}:latest": version for repo in REPOSITORIES})

    def test_re_run_after_a_newer_release_leaves_latest_on_it(self):
        """An older release's push job, re-run after a newer release moved
        `latest`, must not move it back from what its first attempt decided."""
        r = Releases(self, ["v2.4.3"])
        older = r.image_inputs("2.5.0", r.publish("2.5.0"))
        # First attempt: the setup job succeeds and a build job fails, so the
        # push job never runs. "Re-run failed jobs" keeps the setup job's outputs.
        older_setup = r.setup("2.5.0", older)
        failed, pushes = r.push("2.5.1", r.image_inputs("2.5.1", r.publish("2.5.1")))
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.1", moves_latest=True)
        failed, pushes = r.push("2.5.0", older, setup=older_setup)
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.0", moves_latest=False)
        self.assert_latest_on(r, "2.5.1")

    def test_re_run_of_a_failed_push_after_a_newer_release_leaves_latest_on_it(self):
        """The push job itself fails on its first attempt, before `latest`
        moves, and is re-run after a newer release moved `latest`."""
        r = Releases(self, ["v2.4.3"])
        older = r.image_inputs("2.5.0", r.publish("2.5.0"))
        older_setup = r.setup("2.5.0", older)
        failed, pushes = r.push("2.5.0", older, setup=older_setup, fail_target=f"{REPOSITORIES[-1]}:2.5.0")
        self.assertIsNotNone(failed)
        self.assertEqual(pushes, [("version", f"{repo}:2.5.0") for repo in REPOSITORIES[:-1]])
        self.assertEqual(r.latest(), {})
        failed, pushes = r.push("2.5.1", r.image_inputs("2.5.1", r.publish("2.5.1")))
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.1", moves_latest=True)
        failed, pushes = r.push("2.5.0", older, setup=older_setup)
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.0", moves_latest=False)
        self.assert_latest_on(r, "2.5.1")

    def test_newest_release_moves_latest(self):
        r = Releases(self, ["v2.4.3"])
        failed, pushes = r.push("2.5.0", r.image_inputs("2.5.0", r.publish("2.5.0")))
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.0", moves_latest=True)
        self.assert_latest_on(r, "2.5.0")

    def test_failed_version_push_moves_no_latest(self):
        for repo in REPOSITORIES:
            with self.subTest(repo):
                r = Releases(self, ["v2.4.3"])
                inputs = r.image_inputs("2.5.0", r.publish("2.5.0"))
                failed, pushes = r.push("2.5.0", inputs, fail_target=f"{repo}:2.5.0")
                self.assertIsNotNone(failed)
                self.assertEqual([kind for kind, _ in pushes], ["version"] * len(pushes), pushes)
                self.assertEqual(r.latest(), {})

    def test_patch_of_an_older_line_leaves_latest(self):
        before = {f"{repo}:latest": "2.5.0" for repo in REPOSITORIES}
        r = Releases(self, ["v2.4.3", "v2.5.0"], registry=before)
        failed, pushes = r.push("2.4.4", r.image_inputs("2.4.4", r.publish("2.4.4")))
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.4.4", moves_latest=False)
        self.assertEqual(r.latest(), before)

    def test_pre_release_leaves_latest(self):
        r = Releases(self, ["v2.4.3"])
        inputs = r.image_inputs("2.5.0-rc.1", r.publish("2.5.0-rc.1", prerelease=True))
        failed, pushes = r.push("2.5.0-rc.1", inputs)
        self.assertIsNone(failed)
        self.assert_pushes(pushes, "2.5.0-rc.1", moves_latest=False)
        self.assertEqual(r.latest(), {})


class LatestTagQueueTests(unittest.TestCase):
    """GitHub runs one job or run at a time only within one concurrency group.
    The push job decides and then moves `latest`, so no other release's push
    job may move it in between, a re-run attempt included."""

    def check_queue(self, holder, name):
        self.assertTrue("concurrency" in holder, f"{name} has no concurrency group")
        groups = set()
        for version, attempt in (("2.5.0", 1), ("2.5.1", 1), ("2.5.0", 2)):
            context = {
                "inputs": {"release_tag": f"v{version}", "release_version": version},
                "github": {"workflow": RELEASE_WORKFLOW, "repository": REPO, "run_id": version,
                           "run_attempt": str(attempt), "ref": "refs/heads/trunk", "ref_name": "trunk"},
                "needs": {"setup": {"outputs": {"rel_version": version}}},
            }
            groups.add(interpolate(holder["concurrency"]["group"], context).lower())
        self.assertEqual(len(groups), 1, f"{name}'s concurrency group differs per release or attempt: {groups}")
        self.assertIs(holder["concurrency"].get("cancel-in-progress", False), False, f"{name} can be cancelled")
        # The default queue keeps one waiting run or job, and cancels it when
        # another queues: a waiting re-run among them.
        self.assertEqual(holder["concurrency"].get("queue"), "max", f"{name} drops waiting runs or jobs")

    def test_push_job_runs_one_release_at_a_time(self):
        self.check_queue(load(IMAGE_WORKFLOW)["jobs"]["publish"], f"{IMAGE_WORKFLOW}'s publish job")

    def test_release_workflow_keeps_every_waiting_run(self):
        self.check_queue(load(RELEASE_WORKFLOW), RELEASE_WORKFLOW)


if __name__ == "__main__":
    unittest.main()
