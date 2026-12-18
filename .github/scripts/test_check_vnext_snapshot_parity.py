#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tests for check_vnext_snapshot_parity.py."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import check_vnext_snapshot_parity as parity  # noqa: E402

TABLE = "  1 │ a\n  2 │ b\n"


def snap(source: str, rows: str = TABLE) -> str:
    return f'---\nsource: {source}\ndescription: "Query: q"\n---\n{rows}'


class ParityTest(unittest.TestCase):
    def run_check(self, files: dict[str, str]) -> parity.Report:
        with tempfile.TemporaryDirectory() as tmp:
            for name, text in files.items():
                (Path(tmp) / name).write_text(text)
            return parity.check(Path(tmp))

    def test_identical_bodies_pass_even_with_different_headers(self) -> None:
        r = self.run_check({"x-vnext_q1.snap": snap("a"), "x_q1.snap": snap("b")})
        self.assertTrue(r.ok)
        self.assertEqual(r.checked, 1)

    def test_different_rows_fail(self) -> None:
        r = self.run_check(
            {"x-vnext_q1.snap": snap("a", "  1 │ z\n"), "x_q1.snap": snap("a")}
        )
        self.assertEqual(r.mismatched, ["x-vnext_q1.snap"])

    def test_missing_counterpart_is_only_a_warning(self) -> None:
        r = self.run_check({"x-vnext_q1.snap": snap("a")})
        self.assertTrue(r.ok)
        self.assertEqual(r.no_counterpart, ["x-vnext_q1.snap"])

    def test_non_vnext_files_are_not_checked(self) -> None:
        r = self.run_check({"x_q1.snap": snap("a")})
        self.assertEqual(r.checked, 0)


if __name__ == "__main__":
    unittest.main()
