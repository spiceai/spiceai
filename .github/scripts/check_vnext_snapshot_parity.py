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
"""Check that `*-vnext` result snapshots equal their non-vnext counterparts.

A `<config>-vnext` benchmark must return the same rows as `<config>`, so for each
`results/*-vnext*.snap` the file with `-vnext` removed from its name must have the
same body (the insta header is ignored). Explain-plan snapshots are not checked:
plans can differ legitimately.

Exit status is 1 if any body differs. A vnext snapshot with no counterpart is
reported as a warning only, because a config may exist only as vnext.
"""
from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_DIR = Path("crates/test-framework/src/snapshot/snapshots/results")
HEADER_DELIMITER = "---\n"


@dataclass
class Report:
    checked: int = 0
    mismatched: list[str] = field(default_factory=list)
    no_counterpart: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.mismatched


def body(text: str) -> str:
    """Return the snapshot text after the `---` ... `---` insta header."""
    parts = text.split(HEADER_DELIMITER, 2)
    return parts[2] if len(parts) == 3 else text


def check(results_dir: Path) -> Report:
    report = Report()
    for vnext in sorted(results_dir.glob("*-vnext*.snap")):
        original = vnext.with_name(vnext.name.replace("-vnext", ""))
        if not original.exists():
            report.no_counterpart.append(vnext.name)
            continue
        report.checked += 1
        if body(vnext.read_text()) != body(original.read_text()):
            report.mismatched.append(vnext.name)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--results-dir", type=Path, default=DEFAULT_DIR)
    args = parser.parse_args(argv)

    report = check(args.results_dir)
    for name in report.no_counterpart:
        print(f"::warning::no non-vnext counterpart for {name}")
    for name in report.mismatched:
        print(f"::error::{name} differs from its non-vnext counterpart")
    print(
        f"checked={report.checked} mismatched={len(report.mismatched)} "
        f"no_counterpart={len(report.no_counterpart)}"
    )
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
