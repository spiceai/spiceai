# How we would like patches made

## Size and scope of a fix

- Fix the root cause at the place where the input is first trusted. Keep the patch narrow: no refactoring, renaming or unrelated clean-up.
- The same check often exists once per protocol. If the flaw is in one of HTTP, Flight, Flight SQL, MCP or the cluster service, look at the others, fix every one that has it in the same patch, and say which were checked.
- Fail closed. An error on the way to an authentication, access-mode or egress decision denies the request.
- Do not weaken, skip or delete an existing check or test to make the patch pass.

## Code style

- Rust 2024, formatted with `cargo fmt`. The gate is `make lint-rust` (pedantic clippy over libraries, binaries and tests).
- Errors are SNAFU enums, propagated with `?`, `.context(...)` and `ensure!`. No `unwrap()`, `expect()`, `assert!` or `panic!` outside tests. See `docs/dev/style_guide.md` and `docs/dev/error_handling.md`.
- Never interpolate input into SQL. Use parameters, or quote identifiers and literals with the helpers the crate already has.
- Never block an async runtime thread, and never hold a lock across an `.await`.
- Keep secrets out of logs and error messages; `crates/redact` has the helpers.
- Suppress a lint only where unavoidable, with `#[expect(...)]` and a reason, never `#[allow(...)]`.
- Comments say how or why the code works, not what it used to do.
- A new `.rs` file starts with the `Copyright 2024-2026 The Spice.ai OSS Authors` Apache-2.0 header that the files beside it carry.

## Tests

- Add a regression test that fails without the fix and passes with it. Assert the exact outcome (status code, error variant, rows returned), not only that the call failed.
- Prefer a test that drives the real boundary: the crate's `tests/integration` binary, or a scenario under `test/spicescript/`. Use a unit test when the flaw is in a pure function such as a parser or a validator.
- For an authentication or access fix, cover an anonymous caller, a read-only key and a read-write key.
- `docs/dev/testing.md` describes the test tiers.

## Branch and commit message

- Against the `trunk` branch.
- Subject line in the form `fix(<crate or area>): what changed`, for example `fix(runtime-auth): reject an empty API key on Flight`.
