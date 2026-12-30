# sqlparser (spiceai vendored fork)

The SQL lexer and parser behind DataFusion.

## Why this is vendored

This is a local, minimally modified fork of [`sqlparser`] **v0.63.0**
(upstream: <https://github.com/apache/datafusion-sqlparser-rs>), pulled into the spiceai tree via
`[patch.crates-io]` in the workspace root `Cargo.toml`. It carries the Spice changes below, which
upstream does not have.

Queries also rely on [apache/datafusion-sqlparser-rs#2436], which 0.63.0 contains: the right
operand of `IS [NOT] DISTINCT FROM` ends at `AND` and `OR`, so `a IS DISTINCT FROM b OR c` parses
as `(a IS DISTINCT FROM b) OR c`, as in PostgreSQL. A parser without it returns wrong rows.

## What changed vs. upstream 0.63.0

Three Spice changes that are not upstream:

- `src/ast/mod.rs`, `impl Display for Ident`: a quoted identifier writes every quote character in
  its name twice. Upstream skips a quote character that follows a backslash or
  another quote character, so a name such as `a\"b` closes the identifier early, and the rest of
  the name is read as SQL by the engine that receives it. Federated queries send column aliases
  and column names to the source this way.

- `src/ast/value.rs`, `impl Display for EscapeQuotedString`: a string literal (and every other
  quoted value written through `escape_quoted_string`) writes every quote character in the value
  twice. Upstream skips a quote character that follows a backslash or another
  quote character. An engine that reads a backslash as a plain character, such as PostgreSQL or
  SQLite, then ends a literal that holds `\'` early, and reads `a''b` back as `a'b`. Federated
  queries send client filter values to the source this way. An engine that reads a backslash as an
  escape needs its dialect to write the backslash as well.

- `src/ast/mod.rs`, `impl Display for Expr`, `Expr::UnaryOp`: a minus sign before an operand that
  starts with a minus sign, such as DataFusion's `-(-x)`, is written as `- -x`. Upstream
  writes `--x`, which most engines read as a comment to the end of the line, so the
  engine fails to parse the query or runs a different one. Federated queries send client filters
  to the source this way.

Three more Spice changes, not upstream, that keep deep trees from overflowing the stack:

- `src/parser/mod.rs`, `Parser::parse_subexpr`, `Parser::parse_query_body` and
  `Parser::parse_remaining_set_exprs`: the parser tracks the depth of each expression and
  set-operation tree it builds and returns `ParserError::RecursionLimitExceeded` once a tree would
  be deeper than `MAX_AST_DEPTH` (2048). Upstream bounds only nested calls with
  `recursion_limit`; a flat chain of binary operators (`1+1+…`) or set operations
  (`SELECT 1 UNION SELECT 1 …`) is built in a loop with no nesting, so ~62 KiB of SQL makes a tree
  31,000 levels deep. Dropping such a tree recurses once per level, and it overflowed the 2 MiB
  worker stack and aborted the process even when Spice rejected the statement before planning it.
  2048 is four times Spice's own expression depth limit (`MAX_SQL_EXPR_DEPTH`, 512), so every
  statement that limit admits still parses and gets that limit's error instead. The same bound
  applies to the array dimensions after a data type (`INT[][]…`, in `parse_data_type_helper`),
  which wrap the type once each in a loop, and to the `ARRAY` keyword after it (`INT ARRAY`); a
  nested type (`ARRAY<INT[]…>[]…`) counts toward the same depth as the type around it. A parse
  that fails leaves the depth count as it was, and `Parser::try_parse` restores it with the token position, so an attempt that `maybe_parse` rolls
  back counts nothing, even the trees it completed. `test_ast_depth_bound` and
  `test_failed_parse_restores_ast_depth` in `src/parser/mod.rs` fail if this is lost.
- `src/ast/spans.rs`, `Spanned for SetExpr`: the span of a set-operation chain is computed by
  walking its left spine in a loop; upstream recurses once per operation. DataFusion takes that
  span at every level while planning the chain, inside a 256 KiB stack red zone, and a chain at
  the bound above needs 256–512 KiB to span recursively, so planning it overflowed the stack.
  `test_set_operation_chain_span` in that file fails if this is lost.
- `src/ast/spans.rs`, `Spanned for Expr`: `span` grows the stack as it recurses, like the parser's
  own recursive methods. DataFusion takes the span of every `WHERE` and `JOIN … ON` expression, and
  a chain of about 250 `OR` terms overflowed a 2 MiB worker stack in a debug build.
  `chains_at_the_caps_plan_on_the_worker_stack` in
  `crates/runtime/src/datafusion/sql_depth_guard_tests.rs` fails if this is lost.

The rest of the crate is byte-for-byte the published 0.63.0 (`src/`, `Cargo.toml` apart from a
header comment, `LICENSE.TXT`).

Five tests of upstream's own suite fail against this copy, because they expect a quote character
that follows a backslash or another quote character to be written once: `parse_literal_string`,
`parse_escaped_single_quote_string_predicate_with_no_escape`, `check_roundtrip_of_escaped_string`,
`parse_escaped_backticks_with_no_escape` and `parse_escaped_quote_identifiers_with_no_escape`.

To re-sync with a newer upstream release, drop this directory and the `[patch.crates-io]` entry
once DataFusion depends on a sqlparser release that writes every quote character of a quoted
identifier and of a string literal twice and a space between two minus signs, and that bounds the
depth of the trees it builds. These tests fail if a fix is
lost:
`crates/runtime-datafusion/tests/is_distinct_from_precedence.rs`, the spicescript
`test/spicescript/sql-is-distinct-from-precedence.yaml`,
`crates/runtime-datafusion/tests/quoted_identifier_escaping.rs`,
`crates/runtime-datafusion/tests/string_literal_escaping.rs`,
`crates/runtime-datafusion/tests/unary_minus_spacing.rs`, the string values of
`test/spicescript/postgres-literals.yaml`, and the parser-bound tests in
`crates/runtime/src/datafusion/sql_depth_guard_tests.rs`.

[`sqlparser`]: https://crates.io/crates/sqlparser
[apache/datafusion-sqlparser-rs#2436]: https://github.com/apache/datafusion-sqlparser-rs/pull/2436
