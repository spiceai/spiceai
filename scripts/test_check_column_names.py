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
"""Tests for check_column_names.py: each rule fails on the input it guards."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_column_names as guard  # noqa: E402

DF = "use datafusion::logical_expr::col;\n"


class FlaggedTest(unittest.TestCase):
    def flagged(self, text):
        return [line for line, _ in guard.findings(text)]

    def test_variable_argument(self):
        self.assertEqual(self.flagged(DF + "fn f(n: &str) { col(n); }\n"), [2])

    def test_uppercase_literal(self):
        self.assertEqual(self.flagged(DF + 'fn f() { col("Id"); }\n'), [2])

    def test_column_argument(self):
        self.assertEqual(self.flagged(DF + "fn f(c: Column) { col(c); }\n"), [2])

    def test_qualified_call_without_import(self):
        self.assertEqual(self.flagged("fn f(n: &str) { datafusion::logical_expr::col(n); }\n"), [1])

    def test_multi_line_call(self):
        self.assertEqual(self.flagged(DF + "fn f(n: &str) {\n    col(\n        n,\n    );\n}\n"), [3])

    def test_message_puts_a_multi_line_argument_on_one_line(self):
        text = DF + "fn f(a: &str, b: &str) {\n    col(\n        a\n            .to_string()\n            + b,\n    );\n}\n"
        self.assertEqual(guard.findings(text), [(3, "col(a .to_string() + b)")])

    def test_call_after_url_literal_on_same_line(self):
        self.assertEqual(self.flagged(DF + 'fn f(n: &str) { let u = "s3://b"; col(n); }\n'), [2])

    def test_literals_col_would_rewrite(self):
        # Each is a literal `col()` turns into a different column than `ident()`.
        for literal in ['"t.Id"', '"a.b.c.d.e"', '"`id`"', '"id "', '"a--b"', '"\\"id\\""']:
            with self.subTest(literal=literal):
                self.assertEqual(self.flagged(DF + f"fn f() {{ col({literal}); }}\n"), [2])

    def test_glob_import(self):
        self.assertEqual(self.flagged("use datafusion::prelude::*;\nfn f(n: &str) { col(n); }\n"), [2])

    def test_rewritten_literal_in_test_module(self):
        for literal in ['"User_Id"', '"\\"Id\\""', '"t.`id`"', '" id"']:
            with self.subTest(literal=literal):
                text = DF + f"#[cfg(test)]\nmod tests {{\n    fn t() {{ col({literal}); }}\n}}\n"
                self.assertEqual(self.flagged(text), [4])

    def test_rewritten_literal_in_test_file(self):
        self.assertEqual([line for line, _ in guard.findings(DF + 'fn t() { col("Id"); }\n', test_file=True)], [2])

    def test_default_session_parses_sql(self):
        for session in ("util::session_state::session_context()", "SessionContext::new()"):
            with self.subTest(session=session):
                text = f"fn parse(sql: &str, s: &DFSchema) {{\n    let ctx = {session};\n    ctx.parse_sql_expr(sql, s);\n}}\n"
                self.assertEqual(self.flagged(text), [2])

    def test_default_session_built_in_another_function(self):
        text = (
            "fn ctx() -> SessionContext {\n    SessionContext::default()\n}\n"
            "fn plan(sql: &str) {\n    ctx().sql(sql);\n}\n"
        )
        self.assertEqual(self.flagged(text), [2])

    def test_production_mod_after_test_item(self):
        # Only attributes may sit between `#[cfg(test)]` and a test module; production code after
        # a `#[cfg(test)]` item stays checked.
        for item in ("trait T {}", "macro_rules! m { () => {} }", "pub(crate) async fn h() {}", "use a::b;"):
            with self.subTest(item=item):
                text = f'#[cfg(test)]\n{item}\nmod x {{\n    fn p() {{ SessionContext::new().sql("x"); }}\n}}\n'
                self.assertEqual(self.flagged(text), [4])

    def test_test_attribute_on_other_item_nearby(self):
        text = '#[cfg(test)]\nuse a::b;\nfn p() {\n    SessionContext::new().sql("x");\n}\n'
        self.assertEqual(self.flagged(text), [4])

    def test_session_that_turns_lowercasing_on(self):
        text = (
            "fn parse(sql: &str) {\n    let mut c = SessionConfig::new();\n"
            "    c.options_mut().sql_parser.enable_ident_normalization = true;\n"
            "    SessionContext::new_with_config(c).sql(sql);\n}\n"
        )
        self.assertEqual(self.flagged(text), [2])

    def test_test_module_after_attributes(self):
        text = (
            "fn a() {}\n#[cfg(test)]\n// a comment\n#[expect(\n    clippy::x,\n    reason = \"r\"\n)]\nmod tests {\n"
            "    fn b(sql: &str) { SessionContext::new().sql(sql); }\n}\n"
        )
        self.assertEqual(self.flagged(text), [])


class NotFlaggedTest(unittest.TestCase):
    def flagged(self, text):
        return guard.findings(text)

    def test_qualified_lowercase_literal(self):
        self.assertEqual(self.flagged(DF + 'fn f() { col("rank.offset"); col("c.s.t.id"); }\n'), [])

    def test_lowercase_literal(self):
        self.assertEqual(self.flagged(DF + 'fn f() { col("id"); }\n'), [])

    def test_physical_two_argument_col(self):
        self.assertEqual(self.flagged(DF + "fn f(n: &str, s: &Schema) { col(n, s); }\n"), [])

    def test_cfg_all_test_module(self):
        self.assertEqual(
            self.flagged(DF + '#[cfg(all(test, feature = "x"))]\nmod tests {\n    fn f(n: &str) { col(n); }\n}\n'), []
        )

    def test_test_module(self):
        text = DF + "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn b(n: &str) { col(n); }\n}\n"
        self.assertEqual(self.flagged(text), [])

    def test_other_crates_col(self):
        self.assertEqual(self.flagged("use vortex::expr::col;\nfn f(n: &str) { col(n); }\n"), [])

    def test_ident(self):
        self.assertEqual(self.flagged(DF + "fn f(n: &str) { ident(n); }\n"), [])

    def test_test_code_keeps_lowercase_and_runtime_names(self):
        text = DF + '#[cfg(test)]\nmod tests {\n    fn t(n: &str) { col(n); col("id"); col("a\\"b"); col("col-st"); }\n}\n'
        self.assertEqual(self.flagged(text), [])

    def test_case_preserving_session(self):
        text = "fn parse(sql: &str, s: &DFSchema) {\n    let ctx = SessionContext::new_with_config(runtime_datafusion::session_config::get_df_default_config());\n    ctx.parse_sql_expr(sql, s);\n}\n"
        self.assertEqual(self.flagged(text), [])

    def test_default_session_in_test_fn(self):
        for attr in ("#[tokio::test]", "#[cfg(test)]"):
            with self.subTest(attr=attr):
                text = f"{attr}\nasync fn t() {{\n    let ctx = SessionContext::new();\n    ctx.sql(\"SELECT 1\");\n}}\n"
                self.assertEqual(self.flagged(text), [])

    def test_case_preserving_config(self):
        text = (
            "fn parse(sql: &str) {\n    let mut c = SessionConfig::new();\n"
            "    c.options_mut().sql_parser.enable_ident_normalization = false;\n"
            "    SessionContext::new_with_config(c).sql(sql);\n}\n"
        )
        self.assertEqual(self.flagged(text), [])

    def test_comment(self):
        self.assertEqual(self.flagged(DF + "// col(n) lowercases\nfn f() {}\n"), [])


class PathTest(unittest.TestCase):
    def test_test_paths_are_skipped(self):
        for name in (
            "crates/a/tests/x.rs",
            "crates/a/benches/x.rs",
            "crates/a/examples/x.rs",
            "crates/a/src/tests.rs",
            "crates/a/src/x_tests.rs",
        ):
            self.assertTrue(guard.is_test_path(Path(name)), name)
        self.assertFalse(guard.is_test_path(Path("crates/a/src/x.rs")))


if __name__ == "__main__":
    unittest.main()
