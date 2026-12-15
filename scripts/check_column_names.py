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
"""Keep names users write (columns, Spicepod SQL) from being lowercased.

`col(name)` parses `name` as a SQL identifier: it lowercases it (`Id` becomes `id`)
and splits it on `.` (`a.b` becomes column `b` of relation `a`). A name that comes
from a schema, a Spicepod or a user must keep its exact spelling, or a query on a
column such as `Id` fails with "No field named id". Build it with `ident(name)`, or
with `Expr::Column(column)` when you already hold a `Column`.

Rules:

- Non-test code: a DataFusion `col()` call takes only a lowercase literal,
  optionally qualified (`col("t.id")`).
- Test code (`#[cfg(test)]` modules, `tests/`, `benches/`, `tests.rs`, `*_tests.rs`):
  a `col()` literal is one `col()` keeps as written. `col("Id")` in a test builds
  the lowercased column the code under test may wrongly build too, so both agree
  and the bug passes.
- Non-test code: a file that parses SQL (`parse_sql_expr`, `.sql(`) does not build
  a session from DataFusion's defaults (`SessionContext::new()`,
  `util::session_state::session_context()`), which lowercase unquoted names, unless
  that function sets `enable_ident_normalization = false`. Spice SQL keeps them,
  so a Spicepod filter or function body naming `Amount` must too: parse it with the
  caller's session config or `runtime_datafusion::session_config::get_df_default_config()`.

Examples count as test code. Not checked: `crates/vendor/`, the physical-plan
`col(name, &schema)`, other crates' own `col` (Vortex) unless the file imports
DataFusion's `col` or a DataFusion `prelude`/`logical_expr`/`expr_fn` glob,
`.into()` and `Column::from(String)` (which also parse the name), names formatted
into SQL text, a default session built in one file and used to parse SQL in
another, and raw-string or non-ASCII literals in test code.

Usage: check_column_names.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# `#[cfg(test)]`, then only blank (comment-stripped) lines or attributes, then `mod name {`.
TEST_MODULE = re.compile(
    r"^\s*#\[cfg\((?:test|all\(test\b[^\n]*)\)\]\s*\n"
    r"(?:[ \t]*\n|[ \t]*#\[[^\[\]]*\][ \t]*\n)*"
    r"\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{",
    re.M,
)
USE_STMT = re.compile(r"\buse\s+([^;]+);", re.S)
DF_ROOT = re.compile(r"^(?:::)?(?:datafusion|datafusion_expr)\b")
QUALIFIED_COL = re.compile(r"\b(?:datafusion|datafusion_expr)(?:::(?:logical_expr|prelude|expr_fn))*::col\(")
BARE_COL = re.compile(r"(?<![\w.:])col\(")
# Lowercase identifiers, optionally qualified (`table.column`, up to four parts), are text a reader
# sees `col()` keep as written. Anything else it rewrites: it lowercases, unquotes `"x"`/`` `x` ``,
# trims spaces, cuts at `--`, and keeps five or more parts unsplit.
LITERAL_OK = re.compile(r'^"[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*){0,3}"$')
STRING_LITERAL = re.compile(r'^"(?:[^"\\]|\\.)*"$')
DEFAULT_SESSION = re.compile(
    r"\bsession_context\(\)|\bsession_config\(\)|SessionContext::(?:new|default)\(\)|SessionConfig::(?:new|default)\(\)"
)
PARSES_SQL = re.compile(r"\.(?:parse_sql_expr|sql|sql_with_options|create_logical_plan)\(")
KEEPS_CASE = re.compile(r"enable_ident_normalization\s*=\s*false")
FN_ITEM = re.compile(r"\bfn\s+(\w+)")
TEST_ATTR = re.compile(r"#\[(?:tokio::)?test\b|#\[cfg\(test\)\]")
# The attributes written directly above an item, then its qualifiers (`pub async`).
ITEM_PREFIX = re.compile(r"((?:\s*#\[[^\[\]]*\])*)\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?$")


def is_test_path(rel: Path) -> bool:
    parts = rel.parts
    return (
        "tests" in parts[:-1]
        or "benches" in parts[:-1]
        or "examples" in parts[:-1]
        or rel.name in {"tests.rs", "test_utils.rs"}
        or rel.stem.endswith("_tests")
        or rel.stem.endswith("_test")
    )


def production_text(text: str) -> str:
    match = TEST_MODULE.search(text)
    return text[: match.start()] if match else text


def test_start(text: str, test_file: bool) -> int:
    """Offset where test code starts: 0 for a test file, the first test module otherwise."""
    if test_file:
        return 0
    match = TEST_MODULE.search(text)
    return match.start() if match else len(text)


def col_rewrites_literal(arg: str) -> bool:
    """Whether `col()` turns this string literal into a name other than the one written."""
    if not STRING_LITERAL.match(arg):
        return False
    name = arg[1:-1]
    return (
        re.search(r"[A-Z]|(?:^|\.)\\?[\"`]", name) is not None
        or name != name.strip()
        or "--" in name
        or name.count(".") >= 4
    )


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


def col_calls(code: str, in_scope: bool):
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
            yield m.start(), arg


def default_session_parses(code: str):
    """Default sessions built in a file that parses SQL, unless their function keeps case."""
    if not PARSES_SQL.search(code):
        return
    fns = list(FN_ITEM.finditer(code))
    for m in DEFAULT_SESSION.finditer(code):
        owner = next((f for f in reversed(fns) if f.start() < m.start()), None)
        if owner is not None:
            end = next((f.start() for f in fns if f.start() > owner.start()), len(code))
            attrs = ITEM_PREFIX.search(code[max(0, owner.start() - 2000) : owner.start()]).group(1)
            if TEST_ATTR.search(attrs) or KEEPS_CASE.search(code[owner.start() : end]):
                continue
        yield m.start(), f"{m.group(0)}: builds a session that lowercases names in a file that parses SQL"


def findings(text: str, test_file: bool = False) -> list[tuple[int, str]]:
    code = strip_comments(text)
    split = test_start(code, test_file)
    line_of = lambda pos: code.count("\n", 0, pos) + 1  # noqa: E731
    out = []
    for pos, arg in col_calls(code, datafusion_col_in_scope(code[:split])):
        if pos < split and not LITERAL_OK.match(arg):
            shown = re.sub(r"\s+", " ", arg)[:90]
            out.append((line_of(pos), f"col({shown})"))
    for pos, arg in col_calls(code, datafusion_col_in_scope(code)):
        if pos >= split and col_rewrites_literal(arg):
            out.append((line_of(pos), f"col({arg}) in a test"))
    for pos, what in default_session_parses(code[:split]):
        out.append((line_of(pos), what))
    return out


def main(argv: list[str]) -> int:
    problems = []
    for base in ("crates", "bin", "tools"):
        for path in sorted((ROOT / base).rglob("*.rs")):
            rel = path.relative_to(ROOT)
            if rel.parts[:2] == ("crates", "vendor") or "target" in rel.parts:
                continue
            for line, what in findings(path.read_text(encoding="utf-8"), is_test_path(rel)):
                problems.append(f"{rel}:{line}: {what}")
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        print(
            f"\n{len(problems)} place(s) lowercase a name a user wrote, so `Id` becomes `id` and the column is not found. "
            "Fix: build a column with `ident(name)` (datafusion::logical_expr::ident), or `Expr::Column(column)` "
            "for a `Column`; parse a user's SQL with the caller's session config or `runtime_datafusion::session_config::get_df_default_config()`. "
            "See scripts/check_column_names.py.",
            file=sys.stderr,
        )
        return 1
    print("Column names: no code lowercases a name a user wrote")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
