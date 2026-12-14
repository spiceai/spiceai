---
name: verify-fts-and-not
description: Drive a real `spiced` over HTTP to prove `text_search` and `POST /v1/search` treat `AND NOT` the same as the `-` form. Use when changing full-text query parsing, `parse_user_query`, or the Tantivy BooleanQuery rewrite in `crates/search`.
---

# Verify FTS `AND NOT` against a running `spiced`

Tantivy parses `a AND NOT b` as `+a +(-b)`. A `BooleanQuery` of only `MustNot` clauses matches nothing ([quickwit-oss/tantivy#1980](https://github.com/quickwit-oss/tantivy/issues/1980)). Without the rewrite in `crates/search/src/generation/text_search/negative_query.rs`, documented query syntax returns zero rows. `a -b` and `a AND -b` already parse as `+a -b` and are correct.

This skill is the pstack-style proof: the same `spiced` HTTP surface a user calls, not a unit test. Run it against the candidate binary and against a baseline built without the rewrite, and keep both outputs.

A compile, `cargo test`, or an in-process runtime test is not this proof.

## Build

File connector, Cayenne, and `text_search` are always linked. `POST /v1/search` is only registered when `spiced` is built with the `models` feature (`if cfg!(feature = "models")` in `crates/runtime-http/src/routes.rs`). To check both paths:

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features --features models
```

A `--no-default-features` binary still proves the bug through `text_search`, which shares `parse_user_query` with `/v1/search`; run the helper on it with `SEARCH=skip`, and its output says `/v1/search` was not checked.

```bash
CC=cc CXX=g++ cargo build -p spiced --no-default-features
```

Both builds write `target/debug/spiced`, so run the helper on each build before making the next, or give each its own `CARGO_TARGET_DIR`. For a before/after, build the baseline in a separate worktree (or a separate `CARGO_TARGET_DIR`) — do not switch this checkout off the candidate branch.

## Run

```bash
.agents/skills/verify-fts-and-not/helpers/verify-fts-and-not.sh target/debug/spiced
# a binary without the models feature:
SEARCH=skip .agents/skills/verify-fts-and-not/helpers/verify-fts-and-not.sh target/debug/spiced
```

The helper:

1. Writes a six-row CSV (the same comments/titles as the `search` crate rewrite tests) and a Spicepod with Cayenne `mode: memory` plus `en_stem` FTS on `title` and `comment` under a fresh `mktemp -d` (override with `WORK_DIR`, which must be empty or new).
2. Refuses to run if anything already answers on `HTTP_ADDR`, then starts only this `spiced` on `HTTP_ADDR` (default `127.0.0.1:18493`) plus side ports, logging to `$WORK_DIR/spiced.log`, and records its pid.
3. Waits for `GET /v1/ready` to answer a whole HTTP 200 `ready` (90s) while that `spiced` still runs (bash still lists it as its own unreaped child, so its pid cannot name another process), and fails unless it then holds the listening socket on `HTTP_ADDR` (`/proc/net/tcp` on Linux, `lsof` on macOS): a `spiced` that lost the port keeps running for about a second while another process answers. `HTTP_ADDR` must be one IPv4 address and port. It then polls `text_search(docs, 'dolphins', comment)` until it returns 3 rows (index built) or 60s.
4. Prints `git_head`, binary identity, then one line per query: SQL `COUNT(*)` / ids from `text_search`.
5. Checks each SQL query in the table below against its exact ids and count, and marks the line `PASS` or `FAIL`. Ids, not counts: on this fixture a leading `NOT furiously` that returns the term's hits (`2,4,6`) has as many rows as the right answer (`1,3,5`).
6. Prints a `compare` line per SQL pair (`AND NOT` vs `-`); each pair must return the same non-empty ids.
7. Sends `dolphins AND NOT furiously`, `dolphins -furiously`, `title:(spice OR runtime) AND NOT title:draft`, and `title:(spice OR runtime) -title:draft` to `POST /v1/search`, and checks each against its exact ids (`1,3` and `1,3,6`), one id per result, duplicates counted. A 404 (no `models` feature), any other non-200 status, or a result without an integer `id` fails the run. With `SEARCH=skip` it sends none and prints `search | not run (SEARCH=skip)`.
8. Ends with `result | PASS` (exit 0), or `result | FAIL` (exit 1) when any id check or pair differs, or when the launched `spiced` exited or released `HTTP_ADDR` during the run. A SQL query that fails, returns an error body, or returns anything but one integer count and integer ids prints `error: ...` in place of its count or ids, and a `/v1/search` request that fails prints `FAIL the request failed`; either fails the run, which continues to the result line.
9. Stops the pid it started (never `pkill`), with `TERM` and then `KILL` if it still runs 10 s later, each only while bash still lists it as its own unreaped child, and removes the work directory it created unless `KEEP=1`, or the run started `spiced` and did not pass (it failed or was interrupted); such a run keeps it and prints its path. One still running 5 s after `KILL` is left, with its work directory, and named in a warning, and the run fails: it exits 1, or with its own status if it had already failed. A `WORK_DIR` you pass is never removed.

To point it at an already-running instance, pass `--url http://host:port` instead of a binary; it then skips launch and teardown.

## Expected counts (6-row fixture, `en_stem`)

| query | expected rows (ids) |
|---|---|
| `dolphins AND NOT furiously` | 2 (`1,3`) — same as `dolphins -furiously` and `dolphins AND -furiously` |
| `dolphins AND (NOT furiously)` | 2 (`1,3`) |
| `comment:(dolphins OR pearls) AND NOT furiously` | 3 (`1,3,5`) — same as `comment:(dolphins OR pearls) -furiously` |
| `title:(spice OR runtime) AND NOT draft` | 3 (`1,3,6`) — the documented form; same as `title:(spice OR runtime) -draft` |
| `NOT furiously` | 3 (`1,3,5`) — every document except the term; same as `-furiously` |

The ids follow from the fixture: `dolphins` is in rows 1-3, `furiously` in 2, 4 and 6, `pearls` in 3-5; titles 1, 2, 3 and 6 contain `spice` or `runtime`, and 2 and 4 contain `draft`. `/v1/search` runs the query once per indexed column and merges the hits, so an unqualified excluded term only excludes rows within the column it runs against: `title:(spice OR runtime) -draft` returns `1,2,3,6` there, because row 2's comment has no `draft`. The HTTP title probes therefore name `title:draft`. The helper prints `dolphins NOT furiously` without checking it.

A binary without the rewrite returns no rows for every `AND NOT` query, and the term's own hits (`2,4,6`) for a leading `NOT furiously` or `-furiously`. The `a -b` forms return the expected rows either way.

## Proof

Trunk already has the rewrite (#16900), so a trunk run cannot show that the helper catches its loss. Run the helper on the candidate, which must end `result | PASS`, and on a baseline without the rewrite: `crates/search` from before #16900, or with `git show 083fa43f12 -- crates/search | git apply -R`. The baseline must fail the way the section above describes; on a `models` build its `AND NOT` search probes return no rows. Keep both outputs. Paste the `sql` / `search` / `compare` lines into the PR, and say when the run used `SEARCH=skip`. A compile or the unit tests alone are not proof.
