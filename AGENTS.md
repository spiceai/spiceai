# Spice.ai Agent Instructions

Spice is a Rust engine for data apps and agents: federated SQL, acceleration, vector/keyword/full-text search, and LLM inference over industry-standard APIs. CLI `bin/spice`, daemon `bin/spiced`; built on Apache DataFusion and Arrow; configured by Spicepods (YAML). Developer experience first: bring data and AI to the application.

## Data correctness — absolute top priority

Query results must never be wrong; correctness beats performance, DX, and velocity. Verify transformations preserve row counts and key values. Test NULLs, empty sets, boundaries, coercions, overflow, mixed-case column names, and large datasets. When unsure, return a structured error, never possibly-wrong data. Never corrupt data or drop errors silently.

## Simplicity at scale — product and architecture direction

Spice sells the simplest data and AI infrastructure to use and operate at massive scale, from first result through production, growth, failure, recovery, and upgrades. Correctness stays first.

- **Absorb complexity inside Spice.** Build the best UX and operating experience, not the easiest implementation. Count simplicity in required decisions, dependencies, concepts, and operator interventions, not lines of code or settings hidden under "advanced".
- **Shared durable state goes in object storage** (where available) through atomic conditional writes, primarily behind one small common K/V state-store contract. Reuse primitives; add no database or coordination service the contract can replace. Keep execution traffic and hot counters off the durable path, batch durable updates, and keep bulk data in immutable objects or files.
- **Local and on-prem are first-class**: no cloud credentials, object-store service, or separately operated metadata service needed. Local storage *is* the object-store interface (an internal storage choice, not an accelerator option): one implementation whose conditional writes and durable publication hold locally. Keep memory/local/object differences explicit.
- **OCC and MVCC through a conditional-write WAL.** Stage immutable WAL records, then conditionally publish the transaction domain's head; an uploaded record alone is not a commit. Keep the versions and commit evidence readers, recovery, and uncertain writes need, through checkpointing and reclamation. Per-key compare-and-exchange is a foundation, not the transactional store.
- **Durability matches the deployment.** Object-backed: acknowledged state survives losing any instance's disk or memory. File-backed: files may be authoritative, with storage, backup, recovery, and ownership defined. A local filesystem or embedded database alone promises no failover or disk-loss survival. Memory mode is volatile. Routine recovery is automatic within each mode's guarantees.
- **Keep the correctness contract across the storage transition.** Conditional writes are per-object, so design explicit commit boundaries (including multi-table atomicity), fence stale writers at publication, handle ambiguous outcomes and retries, and protect readers and restore points from reclamation. Never acknowledge a source checkpoint before its state is as durable as promised. Prove it through the real engine and fault injection.
- **One obvious operating path**: automatic placement, maintenance, tuning, and recovery. Expose intent and budgets (freshness, resources), not internals (metastore, compaction thresholds, lease timing). Keep status truthful and diagnostics actionable.
- **Cayenne is the sole target accelerator** (memory and file/object modes). The Arrow, DuckDB, SQLite, Turso, and PostgreSQL engines are removed, and setting one fails with a migration error. Other uses of their dependencies stay: Arrow as a format, the data-source connectors, and useful differential oracles.
- **One metastore**: the object-native one, on the object-store interface (local or remote). SQLite stays Cayenne's metastore only until the object-native one covers its capabilities on both backends. Don't grow a second implementation of a metastore contract the object-native one will own.
- **Delete scope.** Each proposal names the decisions, procedures, or infrastructure it removes. Consolidate duplicates. No new engines, modes, or knobs without a concrete user need. Remove an implementation only after coverage, migration, compatibility, and recovery are shown; never strand data.
- **Prove it at scale**: configuration, dependencies, operator actions in failures and upgrades, recovery, request cost, representative load. Never trade durability, transactions, resource bounds, or observability for a simpler demo.

## Evidence — no claim without a reproduction

Reading the code explains *why*; a run shows *that* it happens. Every bug, concern, regression, or performance claim you make (PR, issue, review, message) carries both: the reasoning, and output from *running* something outside the code you read. An unobserved claim is a hypothesis: label it "unverified, code inspection only", with the repro attempt and why it failed, and never call it a bug, or a change driven by it a fix. **No one model's reading is trusted either**: when a claim is load-bearing (correctness or data loss, concurrency, lifetimes, can't reproduce), get an adversarial read from a second model (*Git & PRs*), and the PR records what it found and what you did about it.

Evidence, matched to the claim:

- **A spicescript scenario** (preferred; *Testing*) or **a real `spiced` run**, with the output, log line, or wrong count pasted.
- **A benchmark or harness run** (`testoperator`, `cbench`, CH-benCH lab): before/after on one rig. Required for performance, memory, and lag claims. Keep per-query timings, `--validate` output, the run directory, and the rows with the PR.
- **Artifacts from a running system**: `EXPLAIN [ANALYZE]`, `runtime.metrics`/`runtime.query_history`/`runtime.task_history`, a `/metrics` scrape, profiles, flamegraphs, RSS traces, stack dumps, backtraces. Often one `SELECT` away.
- **A differential, E2E, or integration test** that fails before and passes after on the real wired path, or **a targeted experiment** (fuzz test, SQL session, `curl`, `psql` CDC feed).

Wrong results → the rows. Pushdown, join order, partitioning, statistics → the plan (`EXPLAIN ANALYZE`). Latency, throughput, lag → same-rig metrics or a profile at P99/P99.9, never mean, P50, or stopwatch. Memory → RSS under `runtime.query.memory_limit` or a heap profile. Hang → stack dump. Crash → backtrace. Race or flaky-test fix → a stress run, reporting failures per iteration on the base and on the branch; one green run proves nothing about a race.

**Expected values come from a spec, an independent oracle, or a reference — never from running the code under test.** A new or changed snapshot names the independent source it was checked against.

**A unit test alone is not evidence.** It is written from the same reading, so it shares the misunderstanding and misses wrapper no-ops, feature gates, real I/O, concurrency, and stubs. Prove the bug outside it, and land that repro as the regression guard.

- Paste the command and its actual output. Each of these words needs its artifact beside it: verified, confirmed, tested, fixed, passes, green, no regression, faster.
- Report every check in scope as run, with its output, or as `Not run — <reason>`. Never leave one out silently.
- Show the failure before the fix and its absence after, with the same command. A check that never went red proves nothing.
- **Report bugs with a spicescript repro**: the script plus the failing step, expected, seen, and `spiced` commit. To keep it, land it in `test/spicescript/known-failing/<group>/` with `--record-failures` (no issue needed); CI then requires it to keep failing that way, and the fixing PR moves it to `test/spicescript/`. Use another form only when a script can't reach the state, and say why.
- A run that contradicts your reading withdraws the claim.
- Defects reported by reviewers, bots, issues, or other agents are hypotheses until you reproduce them, whether you fix them or dismiss them.
- Evidence describes the commit it names: record the SHA, the exact command, and the date; run on a clean tree (or record the diff); re-run after any later commit that touches the same paths, and label older evidence stale.
- Evidence goes in the PR or issue (pasted, a CI link, an attachment), never committed. The diff carries the change and its regression guard, a test CI runs; no run outputs or one-off drivers. A PR that changes shipped code fills in the template's *Evidence* section, which Attestation checks (`docs/dev/ci_signoff.md`).
- **Never make a check pass by weakening it**: loosening an assertion or tolerance, regenerating snapshots, fixtures, or expected rows, skipping, `#[ignore]`, quarantining, or retrying. If the check is wrong, say why, with evidence, and fix it on its own merits.
- "Flaky" and "unrelated" are claims. A failure is real until the same commit re-runs green *and* the first failure's cause is named from its log.
- Re-query CI, PR, and issue state before acting on it or reporting it, and confirm "done" by reading the result back (`git ls-remote`, `gh pr checks`), not from a write command's exit code.
- The bar scales with the cost of being wrong, never to zero: correctness and data-loss claims need an engine run.

## User-facing surface — Enhancement with PM and UX/DX review first

Surface is a contract users depend on. Changing it is a product decision made in an Enhancement issue, not in a PR.

**The bar is the simplest experience that could exist, not parity with peers**: the shortest golden path; a zero-config common case with defaults right for most users; one obvious way; consensus names (Snowflake, ClickHouse, Databricks, Kubernetes); a few composable concepts instead of knobs; power that costs the simple case nothing; errors that name the exact fix; no implementation detail in names (`storage_size_gb`, not `storage_claim_size_gb`). Count concepts. Question the requirement, delete scope, and try a smarter default or a generalized existing field first (*The Algorithm* in the template). A field on an existing resource beats a new resource, endpoint, or param. A new concept is *no* until shown necessary. Propose the better experience even when it costs more, and name the cost.

**Surface is anything a user configures, calls, reads, or depends on**, including:

- **Spicepod** (`.schema/spicepod.schema.json`): fields, `params` keys, values, defaults, validation, and `${ secrets:… }`/`${ env:… }`.
- **APIs**: HTTP (`/v1/*`, `/health`, `/v1/ready`, `/v1/status`), the OpenAI-compatible API, Flight and Flight SQL (with actions), OTel ingest, and `/metrics`, down to paths, verbs, shapes, status codes, headers (`Cache-Control`, `Spice-Cache-Key`), and error bodies (`.schema/openapi.json`). Also the SQL dialect, UDFs and their signatures, `runtime.*` tables, `information_schema`, and result column names and types.
- **Metrics**: names, labels and label values, units, instrument types, semantics, absent vs `0`.
- **CLI and runtime**: `spice` commands, flags, prompts, output, and exit codes; `spiced` flags, default ports and bind addresses (`docs/decisions/002-default-ports.md`), startup, shutdown, and failure output, health and readiness, exit codes.
- **Logs, env vars, files**: log wording, level, and fields; `SPICE_*`/`SPICED_*` env vars and their precedence; on-disk layout and file names (`.spice/`, acceleration files); Docker images and entrypoints; docs and cookbook recipes.

**Not surface**: internal dev tooling (`spicescript`, `testoperator`, `tools/*`, `test/` Spicepods, `Makefile`, `scripts/`, CI). Change it in the PR that needs it, update its README, and keep its errors and docs clear. It becomes surface when it ships to users: a release binary, a Docker image, or a file the docs or cookbook tell users to use. Internal traits, crate layout, plan shapes, and performance work are not surface until users see the effect (rows, types, metrics, log lines). **When unsure, it is surface.**

**A change** adds, removes, renames, or deprecates; or changes a default, type, values, format, precedence, status or exit code, semantics, or a log line's presence, level, or meaning. Restoring documented behavior or rewording to meet *Logging* is not a change; changing documented behavior is.

**The gate** is an Enhancement issue (`.github/ISSUE_TEMPLATE/enhancement.md`) whose *Specification* shows the exact surface (YAML, request/response, CLI transcript, metric names, log lines) and whose `PM/Design Review` and `DX/UX Review` boxes are ticked. Reviewers judge it against the bar and flag anything settling for parity. Run the review with the `enhancement-pm-ux-review` skill, or by hand, recording the PM and UX/DX calls in the issue.

- No sign-off, no surface: in review, surface without a signed-off Enhancement blocks the PR. Stop before the user-visible part and build the rest meanwhile, so reviewers judge a design, not a finished implementation.
- The PR ships exactly the reviewed surface and links the Enhancement. Changes found while building go back through the issue. Fill in *Breaking Changes* (with the `breaking change` label) and *Docs* when they apply. CI regenerates `.schema/*.json` from the Rust types, `ParameterSpec`s, and OpenAPI annotations; check the diff matches the sign-off.

## Build, test, lint (expensive — read first)

Full workspace and release builds take 20–35 minutes.

- **Batch edits, then run one build/lint/test pass**, scoped to touched crates: `cargo check -p <crate>`, `cargo test -p <crate> --lib <filter>`, `cargo clippy -p <crate> --no-deps`. Run `cargo build --release -p spiced` once, when green.
- **Keep one feature set, profile, and env for the session** (`RUSTFLAGS`, wrapper, sccache bypass): Cargo fingerprints them all and unifies features across the graph, so a switch forces a full rebuild. A crate's own defaults are not what it ships with (`runtime` declares no `default`), so take `--features` from the workspace `cargo metadata` resolve, as `make signoff` does, and scope the gate to match: `make lint-rust-fix PACKAGES="<crates>" FEATURES="<same set>"`.
- **One cargo invocation at a time**: a second waits on the target-dir lock and skews benchmarks.
- **Lint covers tests.** `make lint-rust` (the gate) runs pedantic clippy over `--lib --bins --tests` with the full release features. Backtick product names in doc comments (`PostgreSQL`). `expect_used` is denied outside `#[test]` and `#[cfg(test)]`; integration-test helpers that call `expect` need a crate-level `#![expect(clippy::expect_used, reason = …)]`. Gate unit-test modules with a standalone `#[cfg(test)]`, not `#[cfg(all(test, …))]`. Green tests ≠ green lint: run `make lint-rust-fix` before pushing.
- **Sign off after pushing.** `make signoff` attests the pushed HEAD: it lints and unit-tests the touched crates, runs the full gate (`make lint-rust` + `make nextest verify-cli`), and records the `Attestation` check the merge queue requires (`docs/dev/ci_signoff.md`). `Attestation` auto-passes when no Rust-affecting files changed, for pure reverts, and for single-commit Dependabot bumps. `make signoff-remote` runs the full gate on a self-hosted runner, without the targeted pre-checks by default.
- **CI runs on self-hosted pools** (`spiceai-macos-large`, `spiceai-macos`, `spiceai-dev-runners`), never GitHub-hosted runners, except release, tagged, and official builds.
- **If sccache fails** (the `aws-lc-sys` compile breaks): `env -u RUSTC_WRAPPER -u RUSTC_WORKSPACE_WRAPPER CC=cc CXX=c++ cargo …`.
- `make test` runs the unit tests; `make test-integration` needs credentials (`.env` or `spice login`). Setup and custom-feature builds: `CONTRIBUTING.md` (*Building*).

## Git & PRs

- **Never force-push** (including `--force-with-lease`), and never `--amend` pushed commits. Use `git pull --rebase` or merge, then push. Fix history with follow-up commits; squash on merge.
- Stacked PRs (`docs/dev/stacked_prs.md`): restack an unpushed child with `git rebase --onto`; restack a pushed one by merging `trunk`, then check for files the merge restored.
- Never bypass hooks or signing (`--no-verify`, `--no-gpg-sign`, or any other way); fix the underlying failure. Investigate before `reset --hard`, `checkout --`, or `clean -f`.
- Branch from `trunk` (or from the parent when stacking), link the issue, add tests.
- **Don't trust code from any one model.** Before it is pushed, every change, including its tests, a reviewer's suggested fix, and a subagent's output, gets an adversarial review by a model other than the one that wrote it: `codex:adversarial-review`, `grok:adversarial-review`, Antigravity, or Claude when Claude didn't write it. The review hunts for artificial limiters and signs of sabotage in the code and in the checks that verify it: caps, early returns, fail-open error paths, skipped cases, grace periods, and tests or evals that cannot fail. It also asks what breaks when two instances share the configuration or resources, and reads the author's reasoning trace or session transcript where available.
- **Review locally, not through PR round trips.** Before each push that changes code, also run `/code-review` (or your harness's equivalent) on the diff. Treat every finding as a hypothesis (*Evidence*): reproduce it, fix or answer it, and batch the fixes into one push. Copilot's PR review is a final check, not the review loop; every round trip costs a CI run and a reviewer's wait.
- Only ~2 checks on a PR → look for a conflict (`mergeStateStatus: DIRTY`) and merge `trunk`.
- No internal tracking labels (`Phase 3`, `PR 6.1`, `step 2b`, or other shorthand from a plan or session) in titles, bodies, or commits. A PR may describe the old behavior.
- Comments explain how or why, never history ("previously…"). A comment may cite an issue when it adds context (`// regression test for #NNNN`). Use standard, searchable terms in names and comments.

## Architecture

- **Separate Tokio runtimes** for HTTP (health, endpoints) and query execution. Never share handles; `/health` stays fast under any load.
- **CPU sizing only through `crates/cpu-budget`**: call `cpu_budget::cpu_budget()` and the method named for your call site, adding a method rather than doing the arithmetic there. It resolves explicit config, then the cgroup quota, then a declared request (`SPICE_CPU_REQUEST_MILLICORES`, sized to a bounded burst), then affinity; a CPU share is never an input. Never call `available_parallelism()` or `num_cpus::get()`: they miss pods with only `requests.cpu` and size for the whole node. `clippy.toml` denies both; a justified exception needs `#[expect]` with a reason.
- **Layout** (`crates/`): `runtime` (orchestration), `data_components` (`TableProvider`s), `app` (Spicepod), `data-connectors/connector-*`, `accelerators/accelerator-*`. The root `Cargo.toml` `members` list is the full map.
- **Crate layering (CI-enforced; `docs/dev/crate_layering.md`)**: tiers, low to high, are `foundation` → `shared-utility` → `accelerator`, `connector` (siblings) → `model-engine` → `runtime` → `extension-utility` → `extension` → `binary`. Normal dependencies point down only, and `runtime` must not depend on connectors, accelerators, or model engines (`layers.toml`, checked by `scripts/check_crate_layers.py`). A new crate follows that doc's new-crate checklist: `[lints]\nworkspace = true` (a crate cannot also override `[lints.*]`), an entry in `layers.toml`, and a name for the subsystem that satisfies the contract. When a lower tier needs something from a higher one, push the type or trait down.
- **A capability is a crate, not a `[feature]`.** `cfg(feature)` and `dep:` gates belong only in `spiced` and `spice`. Don't add capability features to library crates (the ones in `runtime` and `data_components` are legacy).
- **Cayenne's metastore and data path follow the object-native design.** Before changing how Cayenne commits, stores, finds, reads, maintains, or reclaims its state or data files (`crates/cayenne`: metastore, catalog, writes, scans, compaction, orphan sweep, warm tier; `object_store_occ`, `object-store-cache`, `cayenne-metastore-actions`, `cayenne-metastore-model`), read `docs/design/object-native-metastore.md` and `docs/design/object-native-metastore-technical.md`, plus `docs/design/object-native-warm-tier-technical.md` for the warm tier. A change to the commit, lease, recovery, or GC protocol updates the design and the protocol model in the same PR, and the design cites the model runs that check it (`cayenne-metastore-model cite-check` checks in CI that cited runs exist).
- Extension points: `docs/EXTENSIBILITY.md`, which also has the steps for adding a data connector (model: `crates/data-connectors/connector-dynamodb`). A new feature checks whether it needs a new extension point, and updates the user docs. Acceleration wraps `AcceleratedTable` → `FederatedTable` → connector `TableProvider`.
- Update `docs/cayenne/cayenne.md` in separate documentation-only PRs, batched to avoid merge conflicts with functionality PRs.

## Rust standards

Edition 2024, Rust 1.100.1: use stable features and modern std. `usize` is at least 64 bits; never assume exactly 64. New `.rs` files start with `Copyright 2024-2026 The Spice.ai OSS Authors` (`crates/vendor/` exempt). Style: `docs/dev/style_guide.md`.

### Errors (critical)

- Define errors as SNAFU enums with `pub type Result<T, E = Error> = std::result::Result<T, E>;`, and propagate with `?`, `.context(...)`, and `ensure!` (preferred over `if` + `return Err`).
- No `.unwrap()`/`.expect()` outside tests. Tests use `.expect("descriptive message")`, never `.unwrap()`.
- No `assert!` in non-test code (use `debug_assert!` or an error; compile-time assertions are fine). `unreachable!`/`todo!`/`unimplemented!` only where provably unreachable; an unfinished but callable path returns a typed error (`DataFusionError::NotImplemented`).
- Fix lints in production code rather than suppressing them. Where suppression is unavoidable, use `#[expect(...)]`, never `#[allow(...)]`. Justified suppressions are fine in tests, benches, examples, and build scripts.
- **User-facing messages**: `Failed to {action} {resource} {name} ({connector}): {specific_error}`. Name the dataset, model, or catalog; give an actionable fix with a docs link; use no internal concepts ("read provider"). Full guide: `docs/dev/error_handling.md`.

### Async & blocking (critical)

Reach an `.await` at least every ~100µs. A blocked runtime thread stalls every task, including `/health`, and Kubernetes then kills spiced.

- Use `tokio::time::sleep`, `tokio::fs`, and pooled async DB clients. Send blocking I/O to `spawn_blocking`, CPU-bound work to `rayon::spawn` with a `oneshot` reply, and long-running work to `std::thread::spawn`.
- Never hold a lock across `.await`.
- Async trait methods use `#[async_trait]` (traits used as `Arc<dyn Trait>` need it); native async fn in traits only for non-dyn helpers.
- Avoid `stream!`; prefer manual `Stream` impls, and say why when you can't.
- Shut down with `CancellationToken` (`crates/runtime-async/src/cancellable_task.rs`). New lazy globals use `LazyLock`/`OnceLock`; existing `once_cell` can stay.

### Locking, performance, memory

- Use `parking_lot` locks; `RwLock` when reads ≫ writes. Prefer atomics, `DashMap`, and sharding by key. Document lock order.
- **Zero-copy Arrow**: `RecordBatch::slice()`, `ArrayRef`, `downcast_ref`. Avoid `.to_data()`, `.clone()`, and collecting values into `Vec`s. Use `arrow::compute` kernels, and Vortex arrays when memory ≫ compute.
- **Stay streaming**: process batch by batch (8192-row default). `try_collect()` materializes everything (OOM). Push down filters and projections; partition to the core count.
- **Propagate statistics through every layer where possible.** Implement `TableProvider::statistics()` and `ExecutionPlan` statistics, and forward them through accelerated, federated, view, and partition wrappers; one `None` degrades plans. Report stats as exact only when provably exact (`statistics_to_inexact` for mutable or overlay data), because DataFusion may put exact stats into results.
- Always use connection pools (`deadpool`, `r2d2`). Creating a pool never fails; errors surface on `.get()`.
- Lock scope, allocation, and hot-loop habits: `docs/dev/style_guide.md` (*Performance habits*).

### SQL & data safety

- Prefer DataFusion `DataFrame` APIs over raw SQL for internal queries. Never interpolate user input into SQL; parameterize or escape it.
- Validate transformations (`ensure!` row counts match). NULLs follow SQL semantics through `Option<T>`; an unexpected NULL is a structured error, never a panic.
- Make coercions explicit and preserve fidelity. Test aggregations on empty sets, NULLs, and overflow; JOINs on NULL keys and duplicate rows. Document sort stability for equal values.

### Logging

Use `tracing::` only (never `log::`), one line per message. Every user-visible `error!`/`warn!`/`info!` is surface and follows the error-message rules above, with the resource named in the message text, not only in a field. Before adding or rewording one, read `docs/dev/error_handling.md` (*Log messages*). In brief: state one problem, then its impact (`failed to {action}, so {what the user can no longer do}. Cause: {source}`); a degrade-and-continue `warn!` says what the user will observe; single-quote names users chose (`catalog 'pg'`) and backtick config keys and system identifiers (`` `pg_host` ``).

### Metrics

New or changed instruments are surface; shared ones live in `crates/runtime-metrics`. Before adding or changing one, read `docs/dev/metrics.md` (naming, *Choosing an instrument*). In brief:

- **Event** (infrequent, read one at a time): log it with the dataset, why, and the fix; a metric carries only its quantities (time, rows, bytes, lag), never a bare "it happened" count. **Rate** (frequent, read as a trend): a metric from the start.
- Break down rates, never events, by a small closed label set from an exhaustive enum, never from user data or error text. "None yet" → publish `0` up front; "not applicable" → no series.

### User-facing configuration

- **No booleans in user config** (Spicepod fields, `params`, CLI flags): a bool can't grow a third state and hides which value means "on". Use `#[serde(rename_all = "snake_case")]` enums named for behavior (`on_zero_results: return_empty|use_source`, `unsupported_type_action: error|warn|ignore|string`), with the conservative, back-compatible variant as `#[default]`. Booleans in internal code are fine.
- When behavior depends on the connector or engine, add a capability method that defaults to the universally safe modes. Validate config against it, and return a structured config error for an unsupported mode instead of ignoring it. Forward the method through every wrapper.

## Trait evolution & wrapper delegation (critical)

A new defaulted trait method silently no-ops in wrapper impls: it compiles, then regresses at runtime (#10460: three wrappers never forwarded `DataConnector::register_object_stores`, and cluster executors hit `BareRedirect` S3 errors). When adding or changing a trait method:

1. Find every wrapper impl: `rg -n "impl\s+(\w+\s+for\s+)?<TraitName>\b" crates/`. Wrapped traits: `DataConnector`, `TableProvider`, `Index`, `Chat`, `Embed`, `Read`, `ReadWrite`, `CatalogConnector`, `SecretStore`; *Wrapped traits* in `docs/EXTENSIBILITY.md` lists the known wrappers of each. For `TableProvider`, forward in `SpiceTable` (`crates/spice-table/src/layer.rs`), not in each `TableLayer`, whose methods default to the layer beneath; direct impls that wrap another provider still forward by hand, **including `statistics()`**.
2. Forward the method explicitly in each wrapper. Inheriting even a no-op default is almost always a bug, because the inner type may have meaningful behavior.
3. Put `#[deny(clippy::missing_trait_methods)]` on every wrapper impl. It turns "forgot to forward" into a compile error, the only check that catches this class mechanically. A `TableLayer` impl does not need it: its defaults forward by design.
4. Prefer no default impl on wrapped traits, so the compiler finds the wrappers. If back-compat forces a default, document the forwarding requirement on the method.
5. Add an integration test on the wrapped path. Unit tests do not catch defaulted no-ops.

## Testing

**Read `docs/dev/testing.md` before writing, changing, or debugging a test, or benchmarking**: the full guide (oracles, unit-test criteria, commands, mechanics). In brief:

- **Prefer differential, then E2E, then integration**; write a unit test only when it qualifies. Hand-written expected values share the change's blind spots. A differential test runs Spice against an oracle that shares none of the code under test and diffs schema and row multisets; keep the oracle independent by rewriting queries on the parsed statement, never through DataFusion. E2E drives a built `spiced` on a real Spicepod as a user would.
- **Prefer spicescript for differential and E2E tests**, and extend the existing script for the area before writing a new one.
- **Every test** is watched failing (break the behavior, see red, then green) and asserts exact outcomes (rows, values, error variants, plan nodes, or metrics), never only `is_ok()`, non-empty, or no-panic. A tolerance is only for floating-point and computed decimal values where engines legitimately differ in the last digits. Tests are non-vacuous (assert the path ran; two empty answers are not a pass) and deterministic: seeded (print the seed), and polling with a bounded timeout instead of sleeping.
- **Test more than one instance.** When a change affects how a component gets, caches, or releases something outside itself (credentials, token files, secrets, caches, connections, ports, files), test two components that share that resource and two that differ only in it, at overlapping times, asserting each one's exact outcome.
- **Unit tests** must be critical, high-value, or checkable from data or a snapshot (never mocks or call counts). Strengthen a weak test, or delete it once a higher tier covers it, never blind. Never prune performance, round-trip, or benchmark tests.
- **Performance is always tested.** A change shipping in `spiced` or `spice` carries before/after numbers from one rig, with each arm's commit: release builds, the same data, arms interleaved (A, B, B, A), and an A/A run for the noise floor; a delta inside it is no change. Report P99/P99.9 with the sample count. A percentile needs at least 10 samples beyond it; with fewer, report the count and the maximum, never a P99. Any query or scale factor that regresses blocks the change. Docs, CI, and test-only changes say so instead of giving numbers.
- spicescript (Docker): `cargo build -p testoperator && target/debug/testoperator script --spiced dev=target/release/spiced test/spicescript/<script>.yaml`. A new script commits its `duration:` line (`--record-durations`).

## Dependencies

- Git dependencies pin a full 40-character SHA. Forks live in the spiceai org and carry a `# branch:` comment.
- **Moving a fork pin re-audits its patches.** A patch not carried across an upstream re-cut is lost silently (#13524). Update `docs/dev/fork_patches.md`; `scripts/check_fork_patches.py` fails the build otherwise. A new fork patch adds its row in the same change, plus a test in this repo that fails without the patch.

## References

Skills live in `.agents/skills/<name>/SKILL.md` (`.claude/skills` is a symlink to it). Add new skills there, not as harness-specific prompt files.

Docs: `docs/` (`PRINCIPLES.md`, `dev/`, `decisions/`, `threat_models/`), [spiceai.org/docs](https://spiceai.org/docs), [cookbook](https://github.com/spiceai/cookbook).
