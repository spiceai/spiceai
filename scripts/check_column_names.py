#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Keep DataFusion `col()` away from column names that come from data.

`col(name)` parses `name` as a SQL identifier: it lowercases it (`Id` becomes `id`)
and splits it on `.` (`a.b` becomes column `b` of relation `a`). A name that comes
from a schema, a Spicepod or a user must keep its exact spelling, or a query on a
column such as `Id` fails with "No field named id". Build it with `ident(name)`, or
with `Expr::Column(column)` when you already hold a `Column`.

In non-test code, a DataFusion `col()` call may only take a string literal with no
uppercase letters. Not checked: test code (`#[cfg(test)]` modules, `tests/`,
`benches/`, `tests.rs`, `*_tests.rs`), `crates/vendor/`, the physical-plan
`col(name, &schema)`, and other crates' own `col` (Vortex) unless the file imports
DataFusion's `col` or a DataFusion `prelude`/`logical_expr`/`expr_fn` glob.

Known gap: `.into()` and `Column::from(String)` (which also parse the name), and
names formatted into SQL text, are not detected.

Usage: check_column_names.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TEST_MODULE = re.compile(
    r"^\s*#\[cfg\((?:test|all\(test\b[^\n]*)\)\]\s*\n\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{", re.M
)
USE_STMT = re.compile(r"\buse\s+([^;]+);", re.S)
DF_ROOT = re.compile(r"^(?:::)?(?:datafusion|datafusion_expr)\b")
QUALIFIED_COL = re.compile(r"\b(?:datafusion|datafusion_expr)(?:::(?:logical_expr|prelude|expr_fn))*::col\(")
BARE_COL = re.compile(r"(?<![\w.:])col\(")
# Lowercase identifiers, optionally qualified (`table.column`, up to four parts), are text a reader
# sees `col()` keep as written. Anything else it rewrites: it lowercases, unquotes `"x"`/`` `x` ``,
# trims spaces, cuts at `--`, and keeps five or more parts unsplit.
LITERAL_OK = re.compile(r'^"[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*){0,3}"$')


def is_test_path(rel: Path) -> bool:
    parts = rel.parts
    return (
        "tests" in parts[:-1]
        or "benches" in parts[:-1]
        or rel.name in {"tests.rs", "test_utils.rs"}
        or rel.stem.endswith("_tests")
        or rel.stem.endswith("_test")
    )


def production_text(text: str) -> str:
    match = TEST_MODULE.search(text)
    return text[: match.start()] if match else text


def strip_line_comment(line: str) -> str:
    in_string = False
    i = 0
    while i < len(line):
        ch = line[i]
        if in_string and ch == "\\":
            i += 2
            continue
        if ch == '"':
            in_string = not in_string
        elif not in_string and line.startswith("//", i):
            return line[:i]
        i += 1
    return line


def strip_comments(text: str) -> str:
    # Keeps line numbering; a `//` inside a string literal (`"s3://..."`) is not a comment.
    return "\n".join(strip_line_comment(line) for line in text.splitlines())


def datafusion_col_in_scope(text: str) -> bool:
    for stmt in USE_STMT.findall(text):
        flat = re.sub(r"\s+", "", stmt)
        if not DF_ROOT.match(flat):
            continue
        if re.search(r"[{,:]col[,}]|::col$", flat) or re.search(r"(?:prelude|logical_expr|expr_fn)::\*", flat):
            return True
    return False


def call_argument(text: str, open_paren: int) -> str:
    depth = 0
    for i in range(open_paren, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren + 1 : i]
    return text[open_paren + 1 :]


def has_top_level_comma(arg: str) -> bool:
    depth = 0
    for ch in arg:
        if ch in "([{<":
            depth += 1
        elif ch in ")]}>":
            depth -= 1
        elif ch == "," and depth == 0:
            return True
    return False


def findings(text: str) -> list[tuple[int, str]]:
    code = strip_comments(production_text(text))
    in_scope = datafusion_col_in_scope(code)
    out = []
    patterns = [QUALIFIED_COL] + ([BARE_COL] if in_scope else [])
    seen = set()
    for pattern in patterns:
        for m in pattern.finditer(code):
            paren = m.end() - 1
            if paren in seen:
                continue
            seen.add(paren)
            arg = call_argument(code, paren).strip().rstrip(",").rstrip()
            if has_top_level_comma(arg):  # physical `col(name, &schema)`
                continue
            if LITERAL_OK.match(arg):
                continue
            line = code.count("\n", 0, m.start()) + 1
            out.append((line, re.sub(r"\s+", " ", arg)[:90]))
    return out


def main(argv: list[str]) -> int:
    problems = []
    for base in ("crates", "bin", "tools"):
        for path in sorted((ROOT / base).rglob("*.rs")):
            rel = path.relative_to(ROOT)
            if rel.parts[:2] == ("crates", "vendor") or "target" in rel.parts or is_test_path(rel):
                continue
            for line, arg in findings(path.read_text(encoding="utf-8")):
                problems.append(f"{rel}:{line}: col({arg})")
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        print(
            f"\n{len(problems)} DataFusion col() call(s) take a column name that is not a lowercase literal. "
            "col() lowercases the name and splits it on '.', so `Id` becomes `id`. "
            "Fix: use `ident(name)` (datafusion::logical_expr::ident) for a name as written, "
            "or `Expr::Column(column)` for a `Column`.",
            file=sys.stderr,
        )
        return 1
    print("Column names: no DataFusion col() call takes a runtime or mixed-case name")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
