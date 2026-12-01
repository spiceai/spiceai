#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""CodeQL runs on the merge queue and trunk, publishes SARIF for the uploader, and gates the queue."""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "codeql-analysis.yml"
UPLOAD = ROOT / ".github" / "workflows" / "codeql-upload.yml"


def _load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    # Register before executing: on Python 3.11, @dataclass looks the class's
    # module up in sys.modules and fails while it is not there yet.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _outside_analyze(doc):
    return {**doc, "jobs": {job: body for job, body in doc["jobs"].items() if job != "analyze"}}


def _on(doc):
    # PyYAML 1.1 parses an unquoted `on` key as boolean true.
    return doc[True] if True in doc else doc["on"]


GATE_NAME = "CodeQL merge-queue gate"


class CodeQlWorkflowTest(unittest.TestCase):
    def test_codeql_never_analyzes_a_pull_request(self):
        import yaml

        doc = yaml.safe_load(WORKFLOW.read_text())
        triggers = _on(doc)
        self.assertEqual(set(triggers), {"pull_request", "merge_group", "push"})
        for event in ("pull_request", "merge_group", "push"):
            self.assertEqual(triggers[event]["branches"], ["trunk", "release-*", "release/*"])
        # A pull request whose run never triggers reports no gate check at all.
        self.assertFalse({"paths", "paths-ignore"} & set(triggers["pull_request"]))

        # `pull_request` exists only to report the gate as skipped. Each job's
        # condition is pinned exactly: an added `||` could re-enable a job.
        self.assertEqual(set(doc["jobs"]), {"analyze", "gate"})
        self.assertEqual(doc["jobs"]["analyze"]["if"], "${{ github.event_name != 'pull_request' }}")
        self.assertEqual(
            doc["jobs"]["gate"]["if"], "${{ !cancelled() && github.event_name == 'merge_group' }}"
        )

        upload = yaml.safe_load(UPLOAD.read_text())
        job = upload["jobs"]["upload"]
        # Skipped pull-request runs conclude `skipped`, so this keeps the
        # uploader from starting for them; the script refuses them regardless.
        self.assertEqual(job["if"], "github.event.workflow_run.conclusion == 'success'")
        script = job["steps"][0]["run"]
        self.assertIn("pull_request|pull_request_target)", script)
        self.assertNotIn("refs/pull/", script)

    def test_analyze_runs_on_spiceai_macos(self):
        import yaml

        doc = yaml.safe_load(WORKFLOW.read_text())
        # Extraction and query evaluation share one job. The spiceai-macos-large
        # runners are persistent and all run merge-queue extractions, so a
        # second job on that pool would add no isolation. The gate is the only
        # other job, and it runs none of the batch's code.
        self.assertEqual(set(doc["jobs"]), {"analyze", "gate"})
        analyze = doc["jobs"]["analyze"]
        self.assertEqual(analyze["runs-on"], "spiceai-macos-large")
        self.assertEqual(
            analyze["env"]["HAS_SPICEIO_SECRET"],
            "${{ secrets.SMB_PASSWORD != '' }}",
        )
        spiceio = next(step for step in analyze["steps"] if step["name"] == "Set up spiceio")
        self.assertIn("runner.os == 'macOS'", spiceio["if"])
        self.assertIn("HAS_SPICEIO_SECRET", spiceio["if"])
        self.assertIn("spiceio/.github/actions/setup@", spiceio["uses"])
        self.assertEqual(spiceio["with"]["bucket"], "sccache")
        self.assertEqual(spiceio["with"]["immutable-objects"], "true")
        sccache = next(step for step in analyze["steps"] if step["name"] == "Set up sccache")
        self.assertEqual(
            sccache["with"]["spiceio_endpoint"],
            "${{ steps.setup-spiceio.outputs.endpoint }}",
        )
        # merge_group checks out the queued pull request, so the job gets no
        # object-store endpoint or credentials.
        self.assertFalse({"minio_endpoint", "minio_access_key", "minio_secret_key"} & set(sccache["with"]))
        kill = next(step for step in analyze["steps"] if step["name"] == "Kill spiceio")
        self.assertIn("always()", kill["if"])

    def test_analyze_publishes_sarif_for_the_uploader(self):
        import yaml

        doc = yaml.safe_load(WORKFLOW.read_text())
        analyze = doc["jobs"]["analyze"]
        steps = analyze["steps"]

        # No query override, so init resolves the default code-scanning suite.
        init = next(
            step for step in steps if step.get("uses", "").startswith("github/codeql-action/init@")
        )
        self.assertFalse({"queries", "packs", "config", "config-file"} & set(init["with"]))

        run = next(
            step
            for step in steps
            if step.get("uses", "").startswith("github/codeql-action/analyze@")
        )
        self.assertNotIn("skip-queries", run["with"])
        self.assertEqual(run["with"]["upload"], "never")
        self.assertIs(run["with"]["upload-database"], False)
        # The action passes `--threads` and `--ram` from init's CODEQL_THREADS
        # and CODEQL_RAM. A bare `codeql database analyze` defaults to one
        # thread and a heap this database runs out of.
        self.assertFalse(any("database analyze" in step.get("run", "") for step in steps))

        sarif = next(step for step in steps if step["name"] == "Upload SARIF artifact")
        self.assertEqual(sarif["with"]["path"], run["with"]["output"])
        self.assertEqual(sarif["with"]["name"], "codeql-sarif-${{ matrix.language }}")
        self.assertEqual(sarif["with"]["if-no-files-found"], "error")

        upload = yaml.safe_load(UPLOAD.read_text())
        download = next(
            step
            for step in upload["jobs"]["upload"]["steps"]
            if step["name"] == "Download SARIF artifact"
        )
        self.assertEqual(download["with"]["pattern"], "codeql-sarif-*")

        # The token stays read-only. codeql-upload.yml is what publishes.
        self.assertNotIn("security-events", doc["permissions"])
        self.assertNotIn("security-events", analyze["permissions"])

    def test_gate_is_the_merge_queue_check(self):
        import yaml

        doc = yaml.safe_load(WORKFLOW.read_text())
        gate = doc["jobs"]["gate"]
        # The admin makes this exact context required; renaming it strands the
        # ruleset on a check nothing reports.
        self.assertEqual(gate["name"], GATE_NAME)
        self.assertEqual(gate["needs"], "analyze")
        self.assertEqual(gate["runs-on"], "spiceai-dev-runners")
        self.assertEqual(gate["environment"], "secret-free")
        self.assertEqual(gate["permissions"], {"actions": "read", "contents": "read"})
        # No checkout and no action: the job runs none of the batch's code.
        self.assertFalse([step for step in gate["steps"] if "uses" in step])

        require, download, compare = gate["steps"]
        self.assertEqual(require["if"], "needs.analyze.result != 'success'")
        for result, expected in (("failure", 1), ("cancelled", 1), ("skipped", 1)):
            with self.subTest(result=result):
                env = dict(os.environ, ANALYZE_RESULT=result)
                completed = subprocess.run(["bash", "-c", require["run"]], env=env, capture_output=True, check=False)
                self.assertEqual(completed.returncode, expected)

        # The script comes from the default branch, never from the queue commit.
        self.assertEqual(download["env"]["DEFAULT_BRANCH"], "${{ github.event.repository.default_branch }}")
        self.assertIn(
            "/contents/.github/scripts/codeql_new_alerts.py?ref=refs/heads/${DEFAULT_BRANCH}", download["run"]
        )
        self.assertNotRegex(download["run"], r"(^|\s)(-L|--location)(\s|$)")
        # The token reaches curl on stdin, never on its command line.
        self.assertIn("curl --config - ", download["run"])
        self.assertNotIn('-H "Authorization', download["run"])
        # Only a complete 200 with a body counts as a downloaded script. A body
        # cut short still reports 200 but curl exits 18, `--fail` lets a 3xx
        # through, and an empty or cut-off script would run and exit 0.
        for status, body, curl_exit, expected in (
            ("200", "print('gate')\n", 0, 0),
            ("200", "def main():\n    pass\n", 18, 1),
            ("200", "", 0, 1),
            ("302", "", 0, 1),
            ("404", "", 22, 1),
        ):
            with self.subTest(status=status, body=body, curl_exit=curl_exit):
                self.assertEqual(_run_download(download["run"], status, body, curl_exit), expected)

        # Exit 0 alone is not a pass: the script must record one.
        self.assertIn("--verdict-file", compare["run"])
        for python_stub, expected in (
            ('[[ $* == *--verdict-file* ]] && printf pass > "${@: -1}"; exit 0', 0),
            ("exit 0", 1),
            ('printf fail > "${@: -1}"; exit 0', 1),
            ('printf pass > "${@: -1}"; exit 1', 1),
        ):
            with self.subTest(python_stub=python_stub):
                self.assertEqual(_run_gate_step(compare["run"], python_stub), expected)
        self.assertIn('python3 -I "${RUNNER_TEMP}/codeql-gate/codeql_new_alerts.py" gate', compare["run"])
        self.assertNotIn(".github/scripts/codeql_new_alerts.py", compare["run"])
        self.assertEqual(
            {key: compare["env"][key] for key in ("QUEUE_SHA", "BASE_SHA", "BASE_REF")},
            {
                "QUEUE_SHA": "${{ github.event.merge_group.head_sha }}",
                "BASE_SHA": "${{ github.event.merge_group.base_sha }}",
                "BASE_REF": "${{ github.event.merge_group.base_ref }}",
            },
        )

        # The gate reads the artifact the analysis job publishes.
        analyze = doc["jobs"]["analyze"]
        self.assertEqual(analyze["strategy"]["matrix"]["language"], ["rust"])
        script = (ROOT / ".github" / "scripts" / "codeql_new_alerts.py").read_text()
        self.assertIn('DEFAULT_ARTIFACT = "codeql-sarif-rust"', script)

    def test_gate_compares_everything_but_the_analyze_job(self):
        import yaml

        # PyYAML is the oracle: the gate's region of this file, with the
        # analyze job's body replaced, must parse to this file with only
        # `jobs.analyze` replaced. A layout the gate cannot split fails here,
        # on the pull request, rather than in the merge queue.
        gate = _load("codeql_new_alerts")
        text = WORKFLOW.read_text()
        head, tail = gate.gate_region(text)
        expected = yaml.safe_load(text)
        expected["jobs"]["analyze"] = {"placeholder": True}
        self.assertEqual(yaml.safe_load("\n".join([*head, "    placeholder: true", *tail])), expected)

        # A github/codeql-action bump stays inside the region's gap; an edit
        # to the gate does not.
        bumped, count = re.subn(
            r"(github/codeql-action/\w+@)[0-9a-f]{40}( # v)[0-9.]+", r"\g<1>" + "0" * 40 + r"\g<2>9.9.9", text
        )
        self.assertEqual(count, 3)
        self.assertEqual(gate.gate_region(bumped), (head, tail))
        condition = "    if: ${{ !cancelled() && github.event_name == 'merge_group' }}\n"
        self.assertEqual(text.count(condition), 1)
        self.assertNotEqual(
            gate.gate_region(text.replace(condition, "    if: ${{ github.event_name == 'merge_group' }}\n")), (head, tail)
        )

    def test_gate_region_expectations_agree_with_a_yaml_parser(self):
        import yaml

        # Each edit's expectation in test_codeql_new_alerts.py, checked against
        # an independent parser: an edit expected to stay inside the analyze job
        # changes nothing else, and one expected to change the region changes
        # something outside it (or, for a comment, nothing a parser sees).
        cases = _load("test_codeql_new_alerts")
        base = yaml.safe_load(cases.GATE_WORKFLOW)
        checked = 0
        for name, expected, _, seen_by_parser in cases.WORKFLOW_EDITS:
            if expected == cases.UNSPLITTABLE:
                continue
            checked += 1
            with self.subTest(name):
                edited = yaml.safe_load(cases.edited_workflow(name))
                if not seen_by_parser:
                    self.assertEqual(edited, base)
                elif expected == cases.SAME:
                    self.assertEqual(_outside_analyze(edited), _outside_analyze(base))
                    self.assertNotEqual(edited["jobs"]["analyze"], base["jobs"]["analyze"])
                else:
                    self.assertNotEqual(_outside_analyze(edited), _outside_analyze(base))
        self.assertGreater(checked, 10)

    def test_upload_excuses_only_a_deleted_merge_queue_ref(self):
        import yaml

        steps = yaml.safe_load(UPLOAD.read_text())["jobs"]["upload"]["steps"]
        upload = next(step for step in steps if step["name"] == "Upload SARIF to code scanning")
        self.assertIs(upload["continue-on-error"], True)
        guard = next(
            step for step in steps if step["name"] == "Fail unless the merge-queue ref is gone"
        )
        self.assertEqual(guard["if"], f"steps.{upload['id']}.outcome == 'failure'")

        queue_ref = "refs/heads/gh-readonly-queue/trunk/pr-1-" + "a" * 40
        cases = [
            # (upload ref, stub `gh api` exit code, stub stderr, expected exit)
            (queue_ref, 1, "gh: Not Found (HTTP 404)", 0),
            (queue_ref, 0, "", 1),
            (queue_ref, 1, "gh: Server Error (HTTP 502)", 1),
            (queue_ref, 1, "error connecting to api.github.com", 1),
            ("refs/heads/trunk", 1, "gh: Not Found (HTTP 404)", 1),
            ("refs/heads/release/2.3", 1, "gh: Not Found (HTTP 404)", 1),
        ]
        for ref, gh_exit, gh_stderr, expected in cases:
            with self.subTest(ref=ref, gh_stderr=gh_stderr):
                self.assertEqual(_run_guard(guard["run"], ref, gh_exit, gh_stderr), expected)


def _run_download(script, status, body, curl_exit):
    """Run the download step with a stub `curl` that answers `status` with `body` and exits `curl_exit`."""
    import os
    import subprocess
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        stub = Path(tmp) / "bin" / "curl"
        stub.parent.mkdir()
        # Writes the body to the `-o` path, prints the status as --write-out
        # would, and exits as curl did.
        stub.write_text(
            "#!/usr/bin/env bash\n"
            "cat >/dev/null\n"
            "while [[ $# -gt 0 ]]; do [[ $1 == -o ]] && out=$2; shift; done\n"
            f"printf '%s' {body!r} > \"$out\"\n"
            f"printf '%s' {status!r}\n"
            f"exit {curl_exit}\n",
            newline="\n",
        )
        stub.chmod(0o755)
        env = dict(
            os.environ,
            PATH=f"{stub.parent}{os.pathsep}{os.environ['PATH']}",
            RUNNER_TEMP=tmp,
            GH_TOKEN="token",
            DEFAULT_BRANCH="trunk",
            GITHUB_API_URL="https://api.github.com",
            GITHUB_REPOSITORY="spiceai/spiceai",
        )
        return subprocess.run(["bash", "-c", script], env=env, capture_output=True, check=False).returncode


def _run_gate_step(script, python_body):
    """Run the gate step with a stub `python3` whose body is `python_body`."""
    import os
    import subprocess
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        stub = Path(tmp) / "bin" / "python3"
        stub.parent.mkdir()
        stub.write_text(f"#!/usr/bin/env bash\n{python_body}\n", newline="\n")
        stub.chmod(0o755)
        (Path(tmp) / "codeql-gate").mkdir()
        env = dict(
            os.environ,
            PATH=f"{stub.parent}{os.pathsep}{os.environ['PATH']}",
            RUNNER_TEMP=tmp,
            GITHUB_REPOSITORY="spiceai/spiceai",
            GITHUB_RUN_ID="1",
            QUEUE_SHA="1" * 40,
            BASE_SHA="2" * 40,
            BASE_REF="refs/heads/trunk",
        )
        return subprocess.run(["bash", "-c", script], env=env, capture_output=True, check=False).returncode


def _run_guard(script, upload_ref, gh_exit, gh_stderr):
    import os
    import subprocess
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        stub = Path(tmp) / "gh"
        stub.write_text(
            f"#!/usr/bin/env bash\nprintf '%s\\n' {gh_stderr!r} >&2\nexit {gh_exit}\n",
            newline="\n",
        )
        stub.chmod(0o755)
        env = dict(
            os.environ,
            PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}",
            GITHUB_REPOSITORY="spiceai/spiceai",
            UPLOAD_REF=upload_ref,
        )
        return subprocess.run(
            ["bash", "-c", script], env=env, capture_output=True, check=False
        ).returncode


if __name__ == "__main__":
    unittest.main()
