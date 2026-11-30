#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
"""Tests for codeql_new_alerts.py: new results at the thresholds fail, a batch that was not compared fails."""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import threading
import unittest
import unittest.mock
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

SCRIPT = Path(__file__).with_name("codeql_new_alerts.py")
MOVE_NOTE = (
    "If this batch only moved that file, a repository admin can merge the pull request with a bypass; "
    "if it copied the code, fix the copy."
)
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
    rule_index,
    fingerprint="aaaa:1",
    uri="crates/runtime/src/lib.rs",
    line=10,
    message="flagged",
    rule_id=None,
    uri_base_id="%SRCROOT%",
    **extra,
):
    rule_id = rule_id or RULES[rule_index]["id"]
    artifact = {"uri": uri, "index": 0}
    if uri_base_id is not None:
        artifact["uriBaseId"] = uri_base_id
    entry = {
        "ruleId": rule_id,
        "rule": {"id": rule_id, "index": rule_index, "toolComponent": {"index": 0}},
        "message": {"text": message},
        "locations": [{"physicalLocation": {"artifactLocation": artifact, "region": {"startLine": line}}}],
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

    def test_snippet_copied_into_a_new_file_fails(self):
        # Identical code hashes the same in any file, so only the file tells
        # the copy from the original.
        original = result(ERROR, "same:1", uri="crates/a/src/lib.rs", line=10)
        copy = result(ERROR, "same:1", uri="crates/b/src/copy.rs", line=7)
        code, out = self.compare(sarif(original, copy), sarif(original))
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn("1 new result(s)", out)
        lines = out.splitlines()
        bullet = lines.index("  - rust/error-level at crates/b/src/copy.rs:7 (level error): flagged")
        self.assertEqual(
            lines[bullet + 1], f"    same rule and line hash in the baseline at crates/a/src/lib.rs. {MOVE_NOTE}"
        )

    def test_moved_file_with_an_existing_result_fails_and_names_the_old_path(self):
        base = sarif(result(ERROR, "same:1", uri="crates/old/src/lib.rs", line=10))
        head = sarif(result(ERROR, "same:1", uri="crates/new/src/lib.rs", line=10))
        code, out = self.compare(head, base)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        lines = out.splitlines()
        bullet = lines.index("  - rust/error-level at crates/new/src/lib.rs:10 (level error): flagged")
        self.assertEqual(
            lines[bullet + 1], f"    same rule and line hash in the baseline at crates/old/src/lib.rs. {MOVE_NOTE}"
        )
        self.assertEqual(len(lines), bullet + 2)

    def test_new_code_gets_no_baseline_path(self):
        code, out = self.compare(sarif(result(ERROR, "new0:1")), sarif(result(ERROR, "kept:1", uri="crates/x.rs")))
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertNotIn("same rule and line hash", out)
        self.assertTrue(out.splitlines()[-1].startswith("  - rust/error-level at crates/runtime/src/lib.rs:10"))

    def test_result_without_a_primary_location_uri_fails_closed_on_either_side(self):
        located = result(ERROR, "same:1")
        unlocated = result(ERROR, "same:1")
        del unlocated["locations"][0]["physicalLocation"]["artifactLocation"]["uri"]
        for side, head, base in (("batch", unlocated, located), ("baseline", located, unlocated)):
            with self.subTest(side=side):
                code, out = self.compare(sarif(head), sarif(base))
                self.assertEqual(code, gate.EXIT_UNDECIDED, out)
                self.assertIn(
                    f"::error::A result of rule 'rust/error-level' in the {side} SARIF has no usable primary "
                    "location URI, so it cannot be matched with the other analysis and the gate fails closed.",
                    out,
                )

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

    def test_unchanged_result_matches(self):
        base = sarif(result(ERROR, "same:1", uri="crates/a/src/lib.rs", line=10))
        head = sarif(result(ERROR, "same:1", uri="crates/a/src/lib.rs", line=31))
        self.assertEqual(self.new(head, base), [])

    def test_same_fingerprint_in_another_file_is_new(self):
        base = sarif(result(ERROR, "same:1", uri="crates/a/src/lib.rs"))
        moved = sarif(result(ERROR, "same:1", uri="crates/b/src/lib.rs"))
        copied = sarif(result(ERROR, "same:1", uri="crates/a/src/lib.rs"), result(ERROR, "same:1", uri="crates/c/src/x.rs"))
        self.assertEqual([r.uri for r in self.new(moved, base)], ["crates/b/src/lib.rs"])
        self.assertEqual([r.uri for r in self.new(copied, base)], ["crates/c/src/x.rs"])

    def test_spellings_of_one_file_match(self):
        cases = [
            ("crates/runtime/src/lib.rs", "./crates/runtime/src/lib.rs", "%SRCROOT%"),
            ("crates/runtime/src/lib.rs", "crates//runtime/./src/lib.rs", "%SRCROOT%"),
            ("crates/runtime/src/lib.rs", "crates/runtime/tests/../src/lib.rs", "%SRCROOT%"),
            ("crates/runtime/src/lib.rs", "crates/runtime/src/%6Cib.rs", "%SRCROOT%"),
            ("crates/my crate/src/lib.rs", "crates/my%20crate/src/lib.rs", "%SRCROOT%"),
            ("/work/repo/crates/a.rs", "file:///work/repo/crates/a.rs", None),
            ("/work/repo/crates/a.rs", "file://localhost/work/repo/crates/a.rs", None),
            ("file:///work/repo/crates/a.rs", "FILE:///work/repo/./crates/a%2Ers", None),
        ]
        for one, other, base_id in cases:
            # Both directions: the batch side and the baseline side are normalized alike.
            for head_uri, base_uri in ((one, other), (other, one)):
                with self.subTest(head=head_uri, base=base_uri):
                    head = sarif(result(ERROR, "same:1", uri=head_uri, uri_base_id=base_id))
                    base = sarif(result(ERROR, "same:1", uri=base_uri, uri_base_id=base_id))
                    self.assertEqual(self.new(head, base), [])

    def test_different_files_do_not_match(self):
        cases = [
            ("crates/a/src/lib.rs", "crates/b/src/lib.rs", "%SRCROOT%", "%SRCROOT%"),
            ("crates/a/src/lib.rs", "crates/a/src/Lib.rs", "%SRCROOT%", "%SRCROOT%"),
            ("/work/repo/crates/a.rs", "file://buildhost/work/repo/crates/a.rs", None, None),
            ("crates/a/src/lib.rs", "crates/a/src/lib.rs", "%SRCROOT%", None),
            ("crates/a/src/lib.rs", "crates/a/src/lib.rs", "%SRCROOT%", "OTHERROOT"),
        ]
        for head_uri, base_uri, head_base_id, base_base_id in cases:
            with self.subTest(head=(head_base_id, head_uri), base=(base_base_id, base_uri)):
                head = sarif(result(ERROR, "same:1", uri=head_uri, uri_base_id=head_base_id))
                base = sarif(result(ERROR, "same:1", uri=base_uri, uri_base_id=base_base_id))
                self.assertEqual([r.uri for r in self.new(head, base)], [head_uri])

    def test_normalized_uri_spellings(self):
        self.assertEqual(
            [
                gate.normalize_uri(uri)
                for uri in (
                    "./crates/a.rs",
                    "crates//b/../a.rs",
                    "crates/%61.rs",
                    "file:///work/a.rs",
                    "file://LocalHost/work/a.rs",
                    "file://BuildHost/work/./a.rs",
                    "crates\\win\\a.rs",
                )
            ],
            [
                "crates/a.rs",
                "crates/a.rs",
                "crates/a.rs",
                "/work/a.rs",
                "/work/a.rs",
                "//buildhost/work/a.rs",
                "crates/win/a.rs",
            ],
        )

    def test_result_without_a_primary_location_uri_fails_closed(self):
        def without(rule_index, mutate):
            entry = result(rule_index, "same:1")
            mutate(entry)
            return entry

        def artifact(entry):
            return entry["locations"][0]["physicalLocation"]["artifactLocation"]

        variants = {
            "no locations": lambda e: e.pop("locations"),
            "empty locations": lambda e: e.update(locations=[]),
            "no physical location": lambda e: e["locations"][0].pop("physicalLocation"),
            "no artifact location": lambda e: e["locations"][0]["physicalLocation"].pop("artifactLocation"),
            "no uri": lambda e: artifact(e).pop("uri"),
            "empty uri": lambda e: artifact(e).update(uri=""),
            "blank uri": lambda e: artifact(e).update(uri="  "),
            "uri that is not a string": lambda e: artifact(e).update(uri=7),
            "uri base id that is not a string": lambda e: artifact(e).update(uriBaseId=1),
        }
        for rule_index in (ERROR, WARNING):
            for name, mutate in variants.items():
                with self.subTest(rule=RULES[rule_index]["id"], variant=name):
                    with self.assertRaisesRegex(
                        gate.GateError,
                        f"^A result of rule '{RULES[rule_index]['id']}' in the batch SARIF has no usable primary location URI",
                    ):
                        self.parse(sarif(without(rule_index, mutate)))

    def test_note_names_the_baseline_paths_with_the_same_rule_and_hash(self):
        base = self.parse(
            sarif(
                *[result(ERROR, "same:1", uri=f"crates/c{i}/src/lib.rs") for i in range(7)],
                result(HIGH, "same:1", uri="crates/other-rule.rs"),
                result(ERROR, "other:1", uri="crates/other-hash.rs"),
            )
        )
        head = self.parse(sarif(result(ERROR, "same:1", uri="crates/new.rs")))
        [new] = gate.new_blocking_results(head, base)
        self.assertEqual(
            gate.elsewhere_note(new, base),
            "same rule and line hash in the baseline at crates/c0/src/lib.rs, crates/c1/src/lib.rs, "
            f"crates/c2/src/lib.rs, crates/c3/src/lib.rs, crates/c4/src/lib.rs and 2 more. {MOVE_NOTE}",
        )
        self.assertIsNone(gate.elsewhere_note(head.results[0], self.parse(sarif(result(HIGH, "same:1")))))

    def test_baseline_path_cannot_start_a_workflow_command(self):
        base = self.parse(sarif(result(ERROR, "same:1", uri="crates/a.rs\n::add-mask::secret ##[error]spoofed")))
        head = self.parse(sarif(result(ERROR, "same:1", uri="crates/b.rs")))
        out = io.StringIO()
        gate.report(gate.new_blocking_results(head, base), head, base, "base", out)
        lines = out.getvalue().splitlines()
        self.assertEqual([line for line in lines if line.lstrip().startswith("::")], [lines[1]])
        self.assertEqual(
            lines[3],
            "    same rule and line hash in the baseline at crates/a.rs ::add-mask::secret ## [error]spoofed. "
            + MOVE_NOTE,
        )

    def test_step_summary_names_the_baseline_path(self):
        base = self.parse(sarif(result(ERROR, "same:1", uri="crates/old`s.rs")))
        head = self.parse(sarif(result(ERROR, "same:1", uri="crates/new.rs")))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.md"
            gate.write_summary(str(path), gate.new_blocking_results(head, base), base, "base", [])
            summary = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(
            summary[-2:],
            [
                "- `rust/error-level at crates/new.rs:10 (level error): flagged`",
                f"  - `same rule and line hash in the baseline at crates/old's.rs. {MOVE_NOTE}`",
            ],
        )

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


# The shape of codeql-analysis.yml: workflow-level settings, the analyze job
# (a block scalar with characters that would be YAML syntax outside one), then
# the gate.
GATE_WORKFLOW = """\
name: 'CodeQL'

# Header comment.
on:
  pull_request:
    branches:
      - trunk
  merge_group:
    branches:
      - trunk
  push:
    branches:
      - trunk
    paths-ignore:
      - '.github/**'

permissions:
  contents: read

jobs:
  analyze:
    name: Analyze
    # Never on a pull request.
    if: ${{ github.event_name != 'pull_request' }}
    runs-on: spiceai-macos-large
    permissions:
      actions: read
      contents: read
    strategy:
      matrix:
        language: ['rust']
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
      - name: Initialize CodeQL
        uses: github/codeql-action/init@33d7b85da1a04171e211befe2c739303b9a4c066 # v4.39.3
        with:
          languages: ${{ matrix.language }}
      - name: Show stats
        if: always() && env.SCCACHE_SETUP == 'true'
        run: |
          sccache --show-stats || echo "::warning::it's down {" &
          ls *.sarif   # not a YAML comment
      - name: Perform CodeQL analysis
        uses: github/codeql-action/analyze@33d7b85da1a04171e211befe2c739303b9a4c066 # v4.39.3
        with:
          upload: never
          output: ${{ runner.temp }}/codeql-sarif

  # The merge-queue gate.
  gate:
    name: CodeQL merge-queue gate
    needs: analyze
    if: ${{ !cancelled() && github.event_name == 'merge_group' }}
    runs-on: spiceai-dev-runners
    permissions:
      actions: read
      contents: read
    steps:
      - name: Require a successful analysis
        if: needs.analyze.result != 'success'
        run: exit 1
      - name: Fail on new CodeQL results
        env:
          QUEUE_SHA: ${{ github.event.merge_group.head_sha }}
        run: |
          set -euo pipefail
          python3 -I "${RUNNER_TEMP}/codeql-gate/codeql_new_alerts.py" gate
"""

SAME, CHANGED, UNSPLITTABLE = "analyze job only", "outside the analyze job", "fails closed"
ALL = "every occurrence"
PIN = "33d7b85da1a04171e211befe2c739303b9a4c066 # v4.39.3"
GATE_PERMISSIONS = (
    "    permissions:\n      actions: read\n      contents: read\n    steps:\n      - name: Require a successful analysis\n"
)
GATE_SECTION = GATE_WORKFLOW[GATE_WORKFLOW.index("\n  # The merge-queue gate.\n") :]
JOBS_SECTION = GATE_WORKFLOW[GATE_WORKFLOW.index("jobs:\n") :]

# (name, expected, edits, detail). An edit is (old, new), (old, new, ALL), or
# (None, appended). `detail` is the reason for a layout that fails closed, and
# otherwise whether a YAML parser sees the change at all (False for a comment):
# test_codeql_workflow.py checks each expectation against PyYAML.
WORKFLOW_EDITS = [
    ("codeql-action pin bump", SAME, [(PIN, "0123456789abcdef0123456789abcdef01234567 # v4.40.0", ALL)], True),
    ("analyze runner", SAME, [("    runs-on: spiceai-macos-large\n", "    runs-on: spiceai-macos\n")], True),
    (
        "analyze query config",
        SAME,
        [(
            "          languages: ${{ matrix.language }}\n",
            "          languages: ${{ matrix.language }}\n          queries: security-extended\n"
            "          config-file: ./.github/codeql/codeql-config.yml\n",
        )],
        True,
    ),
    (
        "analyze step with a run block",
        SAME,
        [(
            "      - name: Perform CodeQL analysis\n",
            "      - name: Debug\n        env: {A: '1', B: \"2\"}\n        run: |\n"
            "          echo \"it's {\" && ls *.sarif & wait\n          # a shell comment\n"
            "          \techo tab after the indentation\n\n      - name: Perform CodeQL analysis\n",
        )],
        True,
    ),
    ("analyze comment", SAME, [("    # Never on a pull request.\n", "    # Never on a pull request; see the header.\n")], False),
    (
        "gate condition",
        CHANGED,
        [("    if: ${{ !cancelled() && github.event_name == 'merge_group' }}\n", "    if: ${{ github.event_name == 'merge_group' }}\n")],
        True,
    ),
    ("gate step", CHANGED, [("        run: exit 1\n", "        run: exit 0\n")], True),
    (
        "gate permissions",
        CHANGED,
        [(GATE_PERMISSIONS, GATE_PERMISSIONS.replace("      contents: read\n", "      contents: read\n      security-events: write\n"))],
        True,
    ),
    ("gate removed", CHANGED, [(GATE_SECTION, "\n")], True),
    ("gate indented into the analyze job", CHANGED, [("\n  gate:\n", "\n    gate:\n")], True),
    ("workflow defaults", CHANGED, [("jobs:\n", "defaults:\n  run:\n    shell: sh\n\njobs:\n")], True),
    ("workflow env", CHANGED, [("jobs:\n", "env:\n  BASH_ENV: ./setup.sh\n\njobs:\n")], True),
    ("workflow permissions", CHANGED, [("permissions:\n  contents: read\n", "permissions:\n  contents: write\n")], True),
    (
        "workflow trigger",
        CHANGED,
        [("  merge_group:\n    branches:\n      - trunk\n", "  merge_group:\n    branches:\n      - trunk\n    paths-ignore:\n      - 'docs/**'\n")],
        True,
    ),
    ("workflow concurrency", CHANGED, [("jobs:\n", "concurrency:\n  group: codeql\n  cancel-in-progress: true\n\njobs:\n")], True),
    ("job added after the gate", CHANGED, [(None, "\n  extra:\n    runs-on: x\n    steps:\n      - run: echo\n")], True),
    ("job added before analyze", CHANGED, [("jobs:\n  analyze:\n", "jobs:\n  first:\n    runs-on: x\n    steps:\n      - run: echo\n  analyze:\n")], True),
    ("header comment", CHANGED, [("# Header comment.\n", "# An edited header comment.\n")], False),
    ("leading document marker", CHANGED, [("name: 'CodeQL'\n", "---\nname: 'CodeQL'\n")], False),
    ("analyze job missing", UNSPLITTABLE, [("  analyze:\n", "  scan:\n")], "no 'analyze' job"),
    ("analyze job twice", UNSPLITTABLE, [(None, "  analyze:\n    runs-on: x\n")], "a second 'analyze' job"),
    ("analyze job twice, in another case", UNSPLITTABLE, [(None, "  Analyze:\n    runs-on: x\n")], "a second 'Analyze' job"),
    ("analyze key off the jobs' indentation", UNSPLITTABLE, [("  analyze:\n", "   analyze:\n")], "indented less than the jobs"),
    ("tab in the indentation", UNSPLITTABLE, [("    runs-on: spiceai-macos-large\n", "  \truns-on: spiceai-macos-large\n")], "a tab in the indentation"),
    ("flow-style jobs", UNSPLITTABLE, [(JOBS_SECTION, "jobs: {analyze: {runs-on: x}, gate: {runs-on: y}}\n")], "a 'jobs:' key with a value"),
    ("flow-style analyze job", UNSPLITTABLE, [("  analyze:\n", "  analyze: {name: Analyze}\n  scan:\n")], "a job key that is not a plain 'id:'"),
    ("quoted job key", UNSPLITTABLE, [("\n  gate:\n", "\n  'gate':\n")], "a job key that is not a plain 'id:'"),
    ("job with an inline value", UNSPLITTABLE, [(None, "  extra: {runs-on: x}\n")], "a job key that is not a plain 'id:'"),
    (
        "flow collection swallowing the analyze key",
        UNSPLITTABLE,
        [("jobs:\n  analyze:\n", "jobs:\n  first:\n    steps: [\n  analyze:\n")],
        "a flow collection ('[' or '{') that continues onto the next line",
    ),
    (
        "quoted string swallowing the analyze key",
        UNSPLITTABLE,
        [("jobs:\n  analyze:\n", "jobs:\n  first:\n    env:\n      X: \"abc\n  analyze:\n")],
        "a quoted string that continues onto the next line",
    ),
    (
        "anchor in the analyze job aliased by the gate",
        UNSPLITTABLE,
        [
            ("    runs-on: spiceai-macos-large\n", "    runs-on: &runner spiceai-macos-large\n"),
            ("    runs-on: spiceai-dev-runners\n", "    runs-on: *runner\n"),
        ],
        "a YAML anchor or alias",
    ),
    (
        "merge key in the gate",
        UNSPLITTABLE,
        [(GATE_PERMISSIONS, GATE_PERMISSIONS.replace("      actions: read\n", "      <<: {actions: read}\n"))],
        "a YAML merge key",
    ),
    ("YAML tag", UNSPLITTABLE, [("    runs-on: spiceai-dev-runners\n", "    runs-on: !!str spiceai-dev-runners\n")], "a YAML tag"),
    ("second top-level jobs key", UNSPLITTABLE, [(None, "jobs:\n  gate:\n    runs-on: x\n")], "a second top-level 'jobs' key"),
    ("second document", UNSPLITTABLE, [(None, "---\nname: other\n")], "a top-level line that is not a plain 'key:'"),
    ("CRLF line endings", UNSPLITTABLE, [("\n", "\r\n", ALL)], "the character U+000D"),
    ("bare CR inside the analyze job", UNSPLITTABLE, [("    name: Analyze\n", "    name: Analyze\r  extra:\r    runs-on: x\n")], "the character U+000D"),
    (
        "Unicode line separator inside the analyze job",
        UNSPLITTABLE,
        [("    name: Analyze\n", "    name: Analyze\u2028  extra:\u2028    runs-on: x\n")],
        "the character U+2028",
    ),
    ("complex mapping key", UNSPLITTABLE, [("permissions:\n  contents: read\n", "? permissions\n: {contents: read}\n")], "a complex mapping key"),
    (
        "flow value that opens a string after '?'",
        UNSPLITTABLE,
        [("    runs-on: spiceai-macos-large\n", "    a: [?']\n    runs-on: spiceai-macos-large\n    b: [?']\n")],
        "a '?' that starts a value inside a flow collection",
    ),
    (
        "flow value that opens a string after ':'",
        UNSPLITTABLE,
        [("    runs-on: spiceai-macos-large\n", "    a: [:\"]\n    runs-on: spiceai-macos-large\n    b: [:\"]\n")],
        "a ':' that starts a value inside a flow collection",
    ),
    ("block entry inside a flow collection", UNSPLITTABLE, [("    runs-on: spiceai-macos-large\n", "    runs-on: [- spiceai-macos-large]\n")], "a '-' that starts a value inside a flow collection"),
    ("explicit block indentation", UNSPLITTABLE, [("        run: |\n          sccache", "        run: |2\n          sccache")], "a block scalar header"),
]


def edited_workflow(name):
    _, _, edits, _ = next(case for case in WORKFLOW_EDITS if case[0] == name)
    text = GATE_WORKFLOW
    for edit in edits:
        old, new = edit[0], edit[1]
        if old is None:
            text += new
            continue
        expected = text.count(old) if len(edit) == 3 else 1
        if text.count(old) != expected or not expected:
            raise AssertionError(f"edit {name!r}: {old!r} occurs {text.count(old)} times")
        text = text.replace(old, new)
    return text


class GateRegionTest(unittest.TestCase):
    """The workflow check compares everything but the analyze job's body, and fails closed on any other layout."""

    base = gate.gate_region(GATE_WORKFLOW)

    def test_only_the_analyze_job_body_is_left_out(self):
        head, tail = self.base
        lines = GATE_WORKFLOW.split("\n")
        left_out = lines[len(head) : len(lines) - len(tail)]
        self.assertEqual(head[-1], "  analyze:")
        self.assertEqual(left_out[0], "    name: Analyze")
        self.assertEqual(left_out[-1], "          output: ${{ runner.temp }}/codeql-sarif")
        self.assertEqual(tail[:3], ("", "  # The merge-queue gate.", "  gate:"))

    def cases(self, expected):
        names = [case[0] for case in WORKFLOW_EDITS if case[1] == expected]
        self.assertGreater(len(names), 4)
        return names

    def test_edits_inside_the_analyze_job_keep_the_region(self):
        for name in self.cases(SAME):
            with self.subTest(name):
                self.assertEqual(gate.gate_region(edited_workflow(name)), self.base)

    def test_edits_outside_the_analyze_job_change_the_region(self):
        for name in self.cases(CHANGED):
            with self.subTest(name):
                self.assertNotEqual(gate.gate_region(edited_workflow(name)), self.base)

    def test_layouts_that_could_hide_the_gate_in_the_analyze_job_fail_closed(self):
        for name in self.cases(UNSPLITTABLE):
            reason = next(case[3] for case in WORKFLOW_EDITS if case[0] == name)
            with self.subTest(name):
                with self.assertRaises(gate.UnsplittableWorkflow) as caught:
                    gate.gate_region(edited_workflow(name))
                self.assertIn(reason, str(caught.exception))


REPO = "spiceai/spiceai"
RUN_ID = 100
QUEUE, BASE, PARENT, GRANDPARENT = ("1" * 40, "2" * 40, "3" * 40, "4" * 40)


def contents_entry(text):
    """A contents API response for a file, with git's blob id for its bytes."""
    data = text.encode("utf-8")
    return {
        "type": "file",
        "encoding": "base64",
        "size": len(data),
        "sha": hashlib.sha1(b"blob %d\x00" % len(data) + data).hexdigest(),
        "content": base64.encodebytes(data).decode("ascii"),
    }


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
        self.workflows = {
            QUEUE: GATE_WORKFLOW,
            BASE: GATE_WORKFLOW,
            "refs/heads/trunk": GATE_WORKFLOW,
            "refs/heads/release/2.4": GATE_WORKFLOW,
        }
        # Raw contents API responses that override `workflows` for a ref.
        self.entries = {}
        self.parents = {BASE: [PARENT], PARENT: [GRANDPARENT], GRANDPARENT: []}
        self.runs = {}
        self.artifacts = {RUN_ID: [{"id": 9000, "name": "codeql-sarif-rust", "expired": False}]}
        self.archives = {9000: archive(sarif())}
        self.calls = []

    def get_json(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        if path == f"/repos/{REPO}/contents/.github/workflows/codeql-analysis.yml":
            ref = params["ref"]
            return self.entries[ref] if ref in self.entries else contents_entry(self.workflows[ref])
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

    def test_batch_that_changes_the_gate_job_fails(self):
        github = FakeGitHub()
        edited = edited_workflow("gate condition")
        github.workflows[QUEUE] = edited
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        line = edited.split("\n").index("    if: ${{ github.event_name == 'merge_group' }}") + 1
        self.assertIn(
            "::error::This batch changes '.github/workflows/codeql-analysis.yml' outside its 'analyze' job, "
            f"compared with 'trunk' (blob {contents_entry(edited)['sha'][:12]} at the batch commit, "
            f"{contents_entry(GATE_WORKFLOW)['sha'][:12]} on 'trunk'; the first difference is at line {line} "
            "of the batch's copy).",
            out,
        )
        self.assertIn("No new results", out)

    def test_batch_that_changes_a_workflow_setting_fails(self):
        github = FakeGitHub()
        edited = edited_workflow("workflow env")
        github.workflows[QUEUE] = edited
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn(f"the first difference is at line {edited.split(chr(10)).index('env:') + 1} of the batch's copy", out)

    def test_batch_that_changes_only_the_analyze_job_passes(self):
        github = FakeGitHub()
        github.workflows[QUEUE] = edited_workflow("codeql-action pin bump")
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_PASS, out)
        self.assertIn(
            "This batch changes '.github/workflows/codeql-analysis.yml' only inside its 'analyze' job", out
        )
        self.assertNotIn("::error::", out)

    def test_batch_queued_behind_a_workflow_change_fails(self):
        # A queued group's base is the previous group's queue commit. When that
        # group edited the workflow, the base already carries the edit, so only
        # the branch shows the difference.
        github = FakeGitHub()
        github.workflows[QUEUE] = github.workflows[BASE] = edited_workflow("gate step")
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_BLOCKED, out)
        self.assertIn("outside its 'analyze' job, compared with 'trunk'", out)

    def test_batch_copy_that_cannot_be_split_fails_closed(self):
        github = FakeGitHub()
        edited = edited_workflow("anchor in the analyze job aliased by the gate")
        github.workflows[QUEUE] = edited
        github.add_baseline(BASE, 200, sarif())
        line = edited.split("\n").index("    runs-on: &runner spiceai-macos-large") + 1
        with self.assertRaisesRegex(
            gate.GateError,
            rf"The copy of '\.github/workflows/codeql-analysis\.yml' at the batch commit {QUEUE[:12]} cannot be split "
            rf"into its 'analyze' job and the rest \(a YAML anchor or alias, line {line}\)",
        ):
            self.run_gate(github)

    def test_branch_copy_that_cannot_be_split_fails_only_a_batch_that_edits_the_file(self):
        unsplittable = edited_workflow("YAML tag")
        github = FakeGitHub()
        github.workflows["refs/heads/trunk"] = github.workflows[QUEUE] = unsplittable
        github.add_baseline(BASE, 200, sarif())
        code, out = self.run_gate(github)
        self.assertEqual(code, gate.EXIT_PASS, out)

        github = FakeGitHub()
        github.workflows["refs/heads/trunk"] = unsplittable
        github.add_baseline(BASE, 200, sarif())
        line = unsplittable.split("\n").index("    runs-on: !!str spiceai-dev-runners") + 1
        with self.assertRaisesRegex(gate.GateError, rf"The copy of .* on 'trunk' cannot be split .*\(a YAML tag, line {line}\)"):
            self.run_gate(github)

    def test_workflow_content_must_match_its_blob(self):
        github = FakeGitHub()
        entry = contents_entry(edited_workflow("gate step"))
        # A body cut short: the blob id is the whole file's.
        entry["content"] = base64.encodebytes(edited_workflow("gate step").encode()[:-200]).decode()
        github.entries[QUEUE] = entry
        github.add_baseline(BASE, 200, sarif())
        with self.assertRaisesRegex(gate.GateError, rf"at {QUEUE} does not match its blob {entry['sha'][:12]}"):
            self.run_gate(github)

    def test_workflow_without_content_fails_closed(self):
        github = FakeGitHub()
        entry = contents_entry(edited_workflow("gate step"))
        entry.update(content="", encoding="none")
        github.entries[QUEUE] = entry
        github.add_baseline(BASE, 200, sarif())
        with self.assertRaisesRegex(gate.GateError, f"GitHub did not return the content of .* at {QUEUE}"):
            self.run_gate(github)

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
        args = ["gate", "--repository", REPO, "--run-id", "1", "--queue-sha", QUEUE, "--base-sha", BASE,
                "--base-ref", "refs/heads/trunk"]
        for code, expected in ((gate.EXIT_PASS, "pass"), (gate.EXIT_BLOCKED, None), (gate.EXIT_UNDECIDED, None)):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as tmp:
                verdict = Path(tmp) / "verdict"
                with unittest.mock.patch.dict("os.environ", {"GITHUB_TOKEN": "t"}), unittest.mock.patch.object(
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
