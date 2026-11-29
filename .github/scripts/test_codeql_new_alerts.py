#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Tests for codeql_new_alerts.py: new results at the thresholds fail, a batch that was not compared fails."""

from __future__ import annotations

import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import threading
import unittest
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

SCRIPT = Path(__file__).with_name("codeql_new_alerts.py")
_spec = importlib.util.spec_from_file_location("codeql_new_alerts", SCRIPT)
gate = importlib.util.module_from_spec(_spec)
sys.modules["codeql_new_alerts"] = gate
_spec.loader.exec_module(gate)


def rule(rule_id, level=None, security_severity=None):
    descriptor = {"id": rule_id, "name": rule_id, "properties": {"tags": ["security"]}}
    if level is not None:
        descriptor["defaultConfiguration"] = {"enabled": True, "level": level}
    if security_severity is not None:
        descriptor["properties"]["security-severity"] = security_severity
    return descriptor


# The shape CodeQL writes: the rules live in the query pack's tool extension,
# results carry no `level`, and each result points at its rule by index.
RULES = [
    rule("rust/warning-only", "warning"),
    rule("rust/error-level", "error"),
    rule("rust/high-boundary", "warning", "7.0"),
    rule("rust/medium-boundary", "warning", "6.9"),
    rule("rust/critical", "note", "9.8"),
]
WARNING, ERROR, HIGH, MEDIUM, CRITICAL = range(len(RULES))


def result(
    rule_index, fingerprint="aaaa:1", uri="crates/runtime/src/lib.rs", line=10, message="flagged", rule_id=None, **extra
):
    rule_id = rule_id or RULES[rule_index]["id"]
    entry = {
        "ruleId": rule_id,
        "rule": {"id": rule_id, "index": rule_index, "toolComponent": {"index": 0}},
        "message": {"text": message},
        "locations": [
            {"physicalLocation": {"artifactLocation": {"uri": uri}, "region": {"startLine": line}}}
        ],
    }
    if fingerprint is not None:
        entry["partialFingerprints"] = {
            "primaryLocationLineHash": fingerprint,
            "primaryLocationStartColumnFingerprint": "4",
        }
    entry.update(extra)
    return entry


def sarif(*results, rules=RULES, version="2.27.4", macro_resolution=92.3):
    run = {
                "tool": {
                    "driver": {"name": "CodeQL", "semanticVersion": version, "rules": []},
                    "extensions": [
                        {"name": "codeql/rust-queries", "semanticVersion": "0.1.46", "rules": rules},
                        {"name": "codeql/rust-all", "semanticVersion": "0.2.25", "rules": []},
                    ],
                },
                "results": list(results),
    }
    if macro_resolution is not None:
        # CodeQL's extraction telemetry, as it appears in a real Rust SARIF.
        run["properties"] = {
            "metricResults": [
                {
                    "rule": {"id": "rust/telemetry/extraction-information", "index": 17, "toolComponent": {"index": 0}},
                    "ruleId": "rust/telemetry/extraction-information",
                    "value": 66836.0,
                    "message": {"text": "Number of files with extension rs"},
                },
                {
                    "rule": {"id": "rust/telemetry/extraction-information", "index": 17, "toolComponent": {"index": 0}},
                    "ruleId": "rust/telemetry/extraction-information",
                    "value": macro_resolution,
                    "message": {"text": "Percentage of macro calls with call target"},
                },
            ]
        }
    return {"version": "2.1.0", "runs": [run]}


def archive(document):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zipped:
        zipped.writestr("rust.sarif", json.dumps(document))
    return buffer.getvalue()


class CompareCommandTest(unittest.TestCase):
    """The `compare` command over small SARIF files on disk."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def compare(self, head, base):
        head_path = self.dir / "head.sarif"
        head_path.write_text(json.dumps(head) if isinstance(head, dict) else head)
        base_path = self.dir / "base.sarif"
        if base is not None:
            base_path.write_text(json.dumps(base) if isinstance(base, dict) else base)
        completed = subprocess.run(
            [sys.executable, "-I", str(SCRIPT), "compare", str(head_path), str(base_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        return completed.returncode, completed.stdout

    def test_new_error_level_result_fails(self):
        code, out = self.compare(sarif(result(ERROR, "new0:1")), sarif())
        self.assertEqual(code, gate.EXIT_BLOCKED)
        self.assertIn("1 new result(s)", out)
        self.assertIn("rust/error-level at crates/runtime/src/lib.rs:10 (level error)", out)

    def test_pre_existing_result_passes(self):
        base = sarif(result(ERROR, "same:1", line=10))
        # The same line content moved: its fingerprint is unchanged, its line is not.
        head = sarif(result(ERROR, "same:1", line=42))
        code, out = self.compare(head, base)
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn("No new results", out)

    def test_new_warning_level_result_passes(self):
        code, out = self.compare(sarif(result(WARNING, "new0:1")), sarif())
        self.assertEqual(code, gate.EXIT_PASS, out)

    def test_security_severity_7_0_fails(self):
        code, out = self.compare(sarif(result(HIGH, "new0:1")), sarif())
        self.assertEqual(code, gate.EXIT_BLOCKED)
        self.assertIn("rust/high-boundary at crates/runtime/src/lib.rs:10 (level warning, security severity 7)", out)

    def test_security_severity_6_9_passes(self):
        code, out = self.compare(sarif(result(MEDIUM, "new0:1")), sarif())
        self.assertEqual(code, gate.EXIT_PASS, out)

    def test_critical_note_level_result_fails(self):
        code, _ = self.compare(sarif(result(CRITICAL, "new0:1")), sarif())
        self.assertEqual(code, gate.EXIT_BLOCKED)

    def test_missing_base_fails_closed(self):
        code, out = self.compare(sarif(), None)
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("::error::Could not read the baseline SARIF", out)

    def test_unparseable_base_fails_closed(self):
        code, out = self.compare(sarif(), "{not json")
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("baseline SARIF is not valid JSON", out)

    def test_base_without_runs_fails_closed(self):
        code, out = self.compare(sarif(), {"version": "2.1.0", "runs": []})
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("contains no analysis runs", out)

    def test_truncated_batch_analysis_fails_closed(self):
        # A batch whose extraction lost its macro expansion reports few results
        # and none new; it must not pass.
        code, out = self.compare(sarif(macro_resolution=0.0), sarif(result(ERROR, "kept:1")))
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("The batch analysis cannot be used: it resolved 0.0% of macro calls", out)

    def test_analysis_without_extraction_telemetry_fails_closed(self):
        code, out = self.compare(sarif(), sarif(macro_resolution=None))
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("does not report 'Percentage of macro calls with call target'", out)

    def test_result_whose_rule_is_not_defined_fails_closed(self):
        head = sarif(result(ERROR, "new0:1"), rules=RULES[:1])
        code, out = self.compare(head, sarif())
        self.assertEqual(code, gate.EXIT_UNDECIDED)
        self.assertIn("rust/error-level", out)
        self.assertIn("no rule definition", out)


class ClassificationTest(unittest.TestCase):
    """Effective level, security severity and matching, on parsed SARIF."""

    def parse(self, document):
        return gate.parse_sarif(document, "batch")

    def new(self, head, base):
        return gate.new_blocking_results(self.parse(head), self.parse(base))

    def test_level_comes_from_the_rule_when_the_result_has_none(self):
        parsed = self.parse(sarif(result(WARNING), result(ERROR), result(CRITICAL)))
        self.assertEqual([r.level for r in parsed.results], ["warning", "error", "note"])
        self.assertEqual([r.security_severity for r in parsed.results], [None, None, 9.8])

    def test_result_level_overrides_the_rule_default(self):
        parsed = self.parse(sarif(result(WARNING, level="error"), result(ERROR, level="note")))
        self.assertEqual([r.blocking for r in parsed.results], [True, False])

    def test_result_that_is_not_a_failure_has_level_none(self):
        parsed = self.parse(sarif(result(ERROR, kind="pass")))
        self.assertEqual(parsed.results[0].level, "none")
        self.assertFalse(parsed.results[0].blocking)

    def test_rule_without_default_level_is_a_warning(self):
        parsed = self.parse(sarif(result(0, rule_id="rust/plain"), rules=[rule("rust/plain")]))
        self.assertEqual(parsed.results[0].level, "warning")

    def test_rules_on_the_driver_resolve_without_a_tool_component(self):
        document = sarif()
        document["runs"][0]["tool"]["driver"]["rules"] = [rule("rust/driver-rule", "error")]
        entry = result(ERROR, "d:1")
        entry["ruleId"] = "rust/driver-rule"
        entry["rule"] = {"id": "rust/driver-rule", "index": 0}
        document["runs"][0]["results"] = [entry]
        self.assertEqual(self.parse(document).results[0].level, "error")

    def test_moved_fingerprint_is_new(self):
        new = self.new(sarif(result(ERROR, "bbbb:1")), sarif(result(ERROR, "aaaa:1")))
        self.assertEqual([r.fingerprint for r in new], ["bbbb:1"])

    def test_same_fingerprint_under_another_rule_is_new(self):
        new = self.new(sarif(result(HIGH, "aaaa:1")), sarif(result(ERROR, "aaaa:1")))
        self.assertEqual([r.rule_id for r in new], ["rust/high-boundary"])

    def test_blocking_result_without_a_fingerprint_counts_as_new(self):
        new = self.new(sarif(result(ERROR, None)), sarif(result(ERROR, "aaaa:1")))
        self.assertEqual(len(new), 1)

    def test_base_result_of_any_level_makes_a_match(self):
        # A rule promoted from warning to error between the two analyses does
        # not make an existing result new.
        base = sarif(result(0, "aaaa:1", rule_id="rust/promoted"), rules=[rule("rust/promoted", "warning")])
        head = sarif(result(0, "aaaa:1", rule_id="rust/promoted"), rules=[rule("rust/promoted", "error")])
        self.assertEqual(self.new(head, base), [])

    def test_security_severity_that_is_not_a_number_fails_closed(self):
        with self.assertRaisesRegex(gate.GateError, "is not a number"):
            self.parse(sarif(result(0, rule_id="rust/bad"), rules=[rule("rust/bad", "warning", "high")]))

    def test_unknown_level_fails_closed(self):
        with self.assertRaisesRegex(gate.GateError, "level 'fatal'"):
            self.parse(sarif(result(WARNING, level="fatal")))

    def test_sarif_text_cannot_start_a_workflow_command(self):
        head = gate.parse_sarif(
            sarif(result(ERROR, "x:1", message="first line\n::warning::injected\r\n::add-mask::secret")), "batch"
        )
        out = io.StringIO()
        gate.report(gate.new_blocking_results(head, gate.parse_sarif(sarif(), "baseline")), head, head, "base", out)
        lines = out.getvalue().splitlines()
        self.assertEqual([line for line in lines if line.startswith("::")], [lines[1]])
        self.assertTrue(lines[1].startswith("::error::CodeQL reports 1 new result(s)"))
        self.assertIn("first line ::warning::injected ::add-mask::secret", lines[2])

    def test_sarif_text_cannot_carry_a_legacy_workflow_command(self):
        # The runner reads `##[` commands anywhere in a line.
        self.assertEqual(gate.one_line("value ##[add-mask]hidden ##[error]spoofed"), "value ## [add-mask]hidden ## [error]spoofed")


REPO = "spiceai/spiceai"
RUN_ID = 100
QUEUE, BASE, PARENT, GRANDPARENT = ("1" * 40, "2" * 40, "3" * 40, "4" * 40)
WORKFLOW_BLOB, CHANGED_BLOB = "a" * 40, "b" * 40


def push_run(run_id, sha, **overrides):
    run = {
        "id": run_id,
        "event": "push",
        "head_branch": "trunk",
        "head_sha": sha,
        "conclusion": "success",
        "path": ".github/workflows/codeql-analysis.yml",
        "repository": {"full_name": REPO},
        "created_at": "2026-11-29T00:00:00Z",
    }
    run.update(overrides)
    return run


class FakeGitHub:
    """Serves the gate's REST calls from dictionaries and records them."""

    def __init__(self):
        self.blobs = {
            QUEUE: WORKFLOW_BLOB,
            BASE: WORKFLOW_BLOB,
            "refs/heads/trunk": WORKFLOW_BLOB,
            "refs/heads/release/2.4": WORKFLOW_BLOB,
        }
        self.parents = {BASE: [PARENT], PARENT: [GRANDPARENT], GRANDPARENT: []}
        self.runs = {}
        self.artifacts = {RUN_ID: [{"id": 9000, "name": "codeql-sarif-rust", "expired": False}]}
        self.archives = {9000: archive(sarif())}
        self.calls = []

    def get_json(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        if path == f"/repos/{REPO}/contents/.github/workflows/codeql-analysis.yml":
            return {"sha": self.blobs[params["ref"]]}
        if path.startswith(f"/repos/{REPO}/git/commits/"):
            return {"parents": [{"sha": sha} for sha in self.parents[path.rsplit("/", 1)[1]]]}
        if path == f"/repos/{REPO}/actions/workflows/codeql-analysis.yml/runs":
            return {"workflow_runs": self.runs.get(params["head_sha"], [])}
        if path.startswith(f"/repos/{REPO}/actions/runs/") and path.endswith("/artifacts"):
            return {"artifacts": self.artifacts.get(int(path.split("/")[6]), [])}
        raise AssertionError(f"unexpected GET {path}")

    def get_bytes(self, path, limit):
        self.calls.append((path, {}))
        prefix = f"/repos/{REPO}/actions/artifacts/"
        if path.startswith(prefix) and path.endswith("/zip"):
            return self.archives[int(path[len(prefix) : -len("/zip")])]
        raise AssertionError(f"unexpected download {path}")

    def add_baseline(self, sha, run_id, document):
        self.runs[sha] = [push_run(run_id, sha)]
        artifact_id = run_id + 5000
        self.artifacts[run_id] = [{"id": artifact_id, "name": "codeql-sarif-rust", "expired": False}]
        self.archives[artifact_id] = archive(document)


class GateTest(unittest.TestCase):
    def run_gate(self, github, **overrides):
        args = dict(run_id=RUN_ID, queue_sha=QUEUE, base_sha=BASE, base_ref="refs/heads/trunk", max_ancestors=50)
        args.update(overrides)
        out = io.StringIO()
        code = gate.run_gate(github, REPO, out=out, **args)
        return code, out.getvalue()

    def test_passes_against_the_base_commits_push_analysis(self):
        github = FakeGitHub()
        github.archives[9000] = archive(sarif(result(ERROR, "kept:1")))
        github.add_baseline(BASE, 200, sarif(result(ERROR, "kept:1")))
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn(f"push analysis of {BASE[:12]} (run 200, 0 first-parent step(s)", out)
        self.assertNotIn(f"/repos/{REPO}/git/commits/{BASE}", [path for path, _ in github.calls])

    def test_walks_first_parents_to_the_nearest_push_analysis(self):
        github = FakeGitHub()
        github.archives[9000] = archive(sarif(result(ERROR, "kept:1"), result(HIGH, "new0:1")))
        github.add_baseline(GRANDPARENT, 400, sarif(result(ERROR, "kept:1")))
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn(f"push analysis of {GRANDPARENT[:12]} (run 400, 2 first-parent step(s)", out)
        self.assertIn("1 new result(s)", out)
        self.assertIn("rust/high-boundary", out)
        queried = [params["head_sha"] for path, params in github.calls if path.endswith("/runs")]
        self.assertEqual(queried, [BASE, PARENT, GRANDPARENT])
        for _, params in github.calls:
            if "head_sha" in params:
                self.assertEqual(
                    {k: params[k] for k in ("event", "branch", "status")},
                    {"event": "push", "branch": "trunk", "status": "success"},
                )

    def test_no_push_analysis_within_the_walk_fails_closed(self):
        github = FakeGitHub()
        github.add_baseline(GRANDPARENT, 400, sarif())
        with self.assertRaisesRegex(gate.GateError, "1 nearest first-parent ancestors.*fails closed"):
            self.run_gate(github, max_ancestors=1)

    def test_reaching_the_root_commit_fails_closed(self):
        with self.assertRaisesRegex(gate.GateError, "no baseline"):
            self.run_gate(FakeGitHub())

    def test_runs_that_are_not_trusted_push_analyses_are_ignored(self):
        github = FakeGitHub()
        github.runs[BASE] = [
            push_run(201, BASE, event="merge_group"),
            push_run(202, BASE, head_branch="lukim/feature"),
            push_run(203, BASE, path=".github/workflows/other.yml"),
            push_run(204, BASE, conclusion="failure"),
            push_run(205, BASE, repository={"full_name": "someone/fork"}),
            push_run(206, PARENT),
        ]
        github.add_baseline(PARENT, 300, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn("(run 300, 1 first-parent step(s)", out)

    def test_newest_push_analysis_of_a_commit_is_the_baseline(self):
        github = FakeGitHub()
        github.add_baseline(BASE, 200, sarif(result(ERROR, "old:1")))
        github.add_baseline(BASE, 210, sarif())
        github.runs[BASE] = [
            push_run(200, BASE, created_at="2026-11-28T00:00:00Z"),
            push_run(210, BASE, created_at="2026-11-29T00:00:00Z"),
        ]
        github.archives[9000] = archive(sarif(result(ERROR, "old:1")))
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn("(run 210,", out)

    def test_truncated_batch_analysis_fails_closed(self):
        github = FakeGitHub()
        github.archives[9000] = archive(sarif(macro_resolution=12.5))
        github.add_baseline(BASE, 200, sarif(result(ERROR, "kept:1")))
        with self.assertRaisesRegex(gate.GateError, "This batch's CodeQL analysis cannot be checked: it resolved 12.5%"):
            self.run_gate(github)

    def test_incomplete_baseline_is_passed_over_for_the_next_ancestor(self):
        github = FakeGitHub()
        github.archives[9000] = archive(sarif(result(ERROR, "kept:1")))
        github.add_baseline(BASE, 200, sarif(macro_resolution=0.0))
        github.add_baseline(PARENT, 300, sarif(result(ERROR, "kept:1")))
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn(f"Not using the 'trunk' push analysis of {BASE[:12]} (run 200,", out)
        self.assertIn(f"push analysis of {PARENT[:12]} (run 300, 1 first-parent step(s)", out)

    def test_only_incomplete_baselines_fail_closed(self):
        github = FakeGitHub()
        github.add_baseline(BASE, 200, sarif(macro_resolution=0.0))
        with self.assertRaisesRegex(gate.GateError, r"\(1 with an incomplete extraction were passed over\)"):
            self.run_gate(github)

    def test_expired_baseline_artifact_fails_closed(self):
        github = FakeGitHub()
        github.add_baseline(BASE, 200, sarif())
        github.artifacts[200][0]["expired"] = True
        with self.assertRaisesRegex(gate.GateError, "Run 200 has no unexpired 'codeql-sarif-rust' artifact"):
            self.run_gate(github)

    def test_unreadable_baseline_artifact_fails_closed(self):
        github = FakeGitHub()
        github.add_baseline(BASE, 200, sarif())
        github.archives[5200] = b"not a zip"
        with self.assertRaisesRegex(gate.GateError, "baseline artifact is not a zip archive"):
            self.run_gate(github)

    def test_missing_batch_artifact_fails_closed(self):
        github = FakeGitHub()
        github.artifacts[RUN_ID] = []
        github.add_baseline(BASE, 200, sarif())
        with self.assertRaisesRegex(gate.GateError, f"Run {RUN_ID} has no unexpired"):
            self.run_gate(github)

    def test_batch_that_changes_the_analysis_workflow_fails(self):
        github = FakeGitHub()
        github.blobs[QUEUE] = CHANGED_BLOB
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn("::error::This batch's '.github/workflows/codeql-analysis.yml' differs from 'trunk'", out)
        self.assertIn("No new results", out)

    def test_batch_queued_behind_a_workflow_change_fails(self):
        # A queued group's base is the previous group's queue commit. When that
        # group edited the workflow, the base already carries the edit, so only
        # the branch shows the difference.
        github = FakeGitHub()
        github.blobs[QUEUE] = CHANGED_BLOB
        github.blobs[BASE] = CHANGED_BLOB
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn("differs from 'trunk'", out)

    def test_workflow_is_compared_with_the_base_branch(self):
        github = FakeGitHub()
        github.runs[BASE] = [push_run(250, BASE, head_branch="release/2.4")]
        github.artifacts[250] = [{"id": 5250, "name": "codeql-sarif-rust", "expired": False}]
        github.archives[5250] = archive(sarif())
        self.run_gate(github, base_ref="refs/heads/release/2.4")
        refs = [params["ref"] for path, params in github.calls if "/contents/" in path]
        self.assertEqual(refs, [QUEUE, "refs/heads/release/2.4"])

    def test_release_branch_batches_use_that_branch_s_push_analyses(self):
        github = FakeGitHub()
        github.runs[BASE] = [push_run(250, BASE, head_branch="release/2.4")]
        github.artifacts[250] = [{"id": 5250, "name": "codeql-sarif-rust", "expired": False}]
        github.archives[5250] = archive(sarif())
        code, out = self.run_gate(github, base_ref="refs/heads/release/2.4")
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn("'release/2.4' push analysis", out)

    def test_artifact_download_path_comes_from_the_artifact_id(self):
        github = FakeGitHub()
        github.artifacts[RUN_ID][0]["archive_download_url"] = "https://attacker.example/zip"
        github.add_baseline(BASE, 200, sarif())
        self.run_gate(github)
        downloads = [path for path, _ in github.calls if path.endswith("/zip")]
        self.assertEqual(
            downloads, [f"/repos/{REPO}/actions/artifacts/9000/zip", f"/repos/{REPO}/actions/artifacts/5200/zip"]
        )

    def test_inputs_that_are_not_a_merge_group_are_refused(self):
        for overrides, message in (
            ({"queue_sha": "main"}, "queue commit"),
            ({"base_sha": BASE[:12]}, "base commit"),
            ({"base_ref": "refs/pull/1/merge"}, "is not a branch"),
            ({"base_ref": "refs/heads/"}, "is not a branch"),
        ):
            with self.subTest(**overrides), self.assertRaisesRegex(gate.GateError, message):
                self.run_gate(FakeGitHub(), **overrides)

    def test_main_records_a_verdict_only_on_a_pass(self):
        from unittest import mock

        args = ["gate", "--repository", REPO, "--run-id", "1", "--queue-sha", QUEUE, "--base-sha", BASE,
                "--base-ref", "refs/heads/trunk"]
        for code, expected in ((gate.EXIT_PASS, "pass"), (gate.EXIT_BLOCKED, None), (gate.EXIT_UNDECIDED, None)):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as tmp:
                verdict = Path(tmp) / "verdict"
                with mock.patch.dict("os.environ", {"GITHUB_TOKEN": "t"}), mock.patch.object(
                    gate, "run_gate", return_value=code
                ):
                    self.assertEqual(gate.main([*args, "--verdict-file", str(verdict)]), code)
                self.assertEqual(verdict.read_text() if verdict.exists() else None, expected)

    def test_main_without_a_token_fails_closed(self):
        completed = subprocess.run(
            [sys.executable, "-I", str(SCRIPT), "gate", "--repository", REPO, "--run-id", "1",
             "--queue-sha", QUEUE, "--base-sha", BASE, "--base-ref", "refs/heads/trunk"],
            capture_output=True,
            text=True,
            check=False,
            env={"PATH": "/usr/bin:/bin"},
        )
        self.assertEqual(completed.returncode, gate.EXIT_UNDECIDED)
        self.assertIn("::error::GITHUB_TOKEN is not set", completed.stdout)


class _Recorder(BaseHTTPRequestHandler):
    routes: dict = {}
    seen: list = []

    def do_GET(self):
        type(self).seen.append((self.server.server_port, self.path, self.headers.get("Authorization")))
        status, headers, body = type(self).routes[(self.server.server_port, self.path)].pop(0)
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class HttpClientTest(unittest.TestCase):
    def setUp(self):
        _Recorder.routes = {}
        _Recorder.seen = []
        self.servers = []
        for _ in range(2):
            server = HTTPServer(("127.0.0.1", 0), _Recorder)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.servers.append(server)
        self.api, self.storage = (server.server_port for server in self.servers)

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def client(self):
        return gate.GitHub("tok", api_url=f"http://127.0.0.1:{self.api}", sleep=lambda _: None)

    def test_token_is_not_sent_to_the_artifact_redirect_target(self):
        _Recorder.routes[(self.api, "/repos/o/r/actions/artifacts/1/zip")] = [
            (302, {"Location": f"http://127.0.0.1:{self.storage}/blob?sig=x"}, b"")
        ]
        _Recorder.routes[(self.storage, "/blob?sig=x")] = [(200, {}, b"zip-bytes")]
        self.assertEqual(self.client().get_bytes("/repos/o/r/actions/artifacts/1/zip", 100), b"zip-bytes")
        self.assertEqual(
            _Recorder.seen,
            [
                (self.api, "/repos/o/r/actions/artifacts/1/zip", "Bearer tok"),
                (self.storage, "/blob?sig=x", None),
            ],
        )

    def test_server_errors_are_retried(self):
        _Recorder.routes[(self.api, "/x")] = [(502, {}, b""), (200, {}, b'{"ok": 1}')]
        self.assertEqual(self.client().get_json("/x"), {"ok": 1})
        self.assertEqual(len(_Recorder.seen), 2)

    def test_client_errors_are_not_retried(self):
        _Recorder.routes[(self.api, "/x")] = [(404, {}, b"")]
        with self.assertRaisesRegex(gate.GateError, "GET /x failed with HTTP 404"):
            self.client().get_json("/x")
        self.assertEqual(len(_Recorder.seen), 1)

    def test_oversized_download_fails_closed(self):
        _Recorder.routes[(self.api, "/big")] = [(200, {}, b"x" * 11)]
        with self.assertRaisesRegex(gate.GateError, "more than 10 bytes"):
            self.client().get_bytes("/big", 10)

    def test_only_api_paths_are_requested(self):
        with self.assertRaisesRegex(gate.GateError, "only paths on the GitHub API"):
            self.client().get_bytes("https://attacker.example/zip", 10)


if __name__ == "__main__":
    unittest.main()
