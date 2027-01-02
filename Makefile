################################################################################
# Target: all                                                                 #
################################################################################
.PHONY: all
all: build

.PHONY: build-cli
build-cli:
	cargo build --locked --release -p spice

.PHONY: build-cli-dev
build-cli-dev:
	cargo build --locked $(CARGO_PROFILE) -p spice

.PHONY: build-spiced
build-spiced:
	make -C bin/spiced

# A spiced that records its Tokio runtimes, in target/dial9. See docs/dev/profiling_with_dial9.md
.PHONY: build-spiced-dial9
build-spiced-dial9:
	make -C bin/spiced dial9

.PHONY: build-spiced-dev
build-spiced-dev:
	cargo build --locked -p spiced

.PHONY: build-validator
build-validator:
	cargo build --locked --release -p spicepod-validator

.PHONY: build
build: build-cli build-spiced

.PHONY: build-dev
build-dev:
	cargo build --locked -p spice
	export DEV=true; make -C bin/spiced

.PHONY: build-testoperator-dev
build-testoperator-dev:
	cargo build --locked -p testoperator --all-features

.PHONY: build-testoperator
build-testoperator:
	cargo build --locked --release -p testoperator --all-features

.PHONY: build-spidapter-dev
build-spidapter-dev:
	cargo build --locked -p spidapter --all-features

.PHONY: build-spidapter
build-spidapter:
	cargo build --locked --release -p spidapter --all-features

.PHONY: build-cayenne-flightsql-dev
build-cayenne-flightsql-dev:
	cargo build --locked -p cayenne-flightsql --all-features

.PHONY: build-cayenne-flightsql
build-cayenne-flightsql:
	cargo build --locked --release -p cayenne-flightsql --all-features

.PHONY: ci
ci:
	make -C bin/spice
	make -C bin/spiced

# Local CI attestation ("developer sign-off"). Skips Rust lint/build/tests when
# the branch has no Rust-affecting files vs trunk (sources, fixtures, build
# inputs, and gate configuration); otherwise target-lints changed crates, then full
# lint + unit tests. Posts a `signoff` commit status on HEAD so the PR can enter
# the merge queue. See scripts/signoff and docs/dev/ci_signoff.md.
.PHONY: signoff
signoff:
	@./scripts/signoff

# Remote sign-off for the current branch: dispatch the self-hosted GitHub Actions
# signoff.yml workflow. Supports Git and JJ via scripts/signoff remote. Skips
# Rust lint/build/tests when the branch has no Rust-affecting files vs trunk
# (same as local signoff).
.PHONY: signoff-remote
signoff-remote:
	@./scripts/signoff remote

# Sign-off in your own Amber box: run the checks there on the pushed HEAD, then
# post the `signoff` status from this machine. See scripts/signoff-amber.
.PHONY: signoff-amber
signoff-amber:
	@./scripts/signoff-amber

.PHONY: test
test:
	@cargo test --locked --all --lib

# Indent these with spaces, never a tab: this block follows the `test` recipe, so
# a tab-indented line is parsed as another command in that recipe instead of an
# assignment — which both breaks `make test` and silently empties the variable.
ifdef RUST_PROFILE
    CARGO_PROFILE := --profile $(RUST_PROFILE)
    NEXTEST_CARGO_PROFILE := --cargo-profile $(RUST_PROFILE)
else
    CARGO_PROFILE := --profile dev
    NEXTEST_CARGO_PROFILE := --cargo-profile dev
endif

# `libnfs` binds a system library, and on a modern glibc its generated bindings
# carry a layout assertion for a type the headers only forward-declare, so the
# crate fails to compile at all (spiceai/spiceai#12130). `lint-rust` already
# excludes it via `_LINT_WORKSPACE_FLAGS`; excluding it here too keeps both halves
# of the gate agreeing on which crates need system libraries, so a sign-off on
# such a host fails only for reasons in the branch under test. The crate has no
# unit tests of its own.
#
# One cargo invocation, not one per test group: under `resolver = "2"` the
# resolved feature set of every crate is a function of which packages are
# selected, so `--all`, `-p cayenne` and `-p runtime` each resolve a different
# dependency graph and none of them can reuse another's artifacts
# (spiceai/spiceai#12337). One selection resolves once, and a nextest filterset
# decides which of the built tests actually run.
#
# Integration-test targets are named one by one (`--test <name>`) rather than
# with `--tests`, which builds and links every test target in the workspace,
# including the dozens the filterset never runs. The names are not kept by hand:
# `scripts/nextest_build_targets.py` derives them from the filterset itself, so a
# new test file the filterset selects (any new cayenne test, for example) is
# built without an edit here. That script builds a target whenever the filterset
# cannot rule it out before the build, and falls back to `--tests` when it cannot
# evaluate something, so it can widen the build but never drop a selected test.
#
# `metrics` is a `tests/` binary rather than a `--lib` test because it needs its
# own process to control the OTel meter-provider install order. Every metrics
# test lives in that one binary, so selecting it by name here covers all of them:
# naming individual binaries is what left two of them built but never run.
#
# `kind(=proc-macro)` is the other half of what `--lib` used to select: nextest
# labels a proc-macro crate's unit tests `proc-macro`, not `lib`, so leaving it
# out would silently drop runtime-parameters-derive's tests from the gate.
# `--bins` builds every bin target as a unit-test harness, and
# `kind(=bin)` below runs them: the `spice` CLI's `main.rs` tests (argument
# normalization, `--cloud`/`--cloud-region` validation, machine-mode output)
# live only there, and a filterset that selects no bin target leaves them
# built and never run. None needs excluding today; one whose tests could not
# run in the gate would be excluded by name here, with the reason beside it.
#
# Shared so `nextest` and `verify-cli` cannot drift onto different selections:
# a different selection resolves different features, which would make verify-cli
# recompile instead of reading the build nextest just did.
#
# `runtime-cloud-connect`'s integration tests are selected for the same reason
# cayenne's are: they stand their whole control plane up in-process — a TLS
# enroll mock and a tonic gateway on ephemeral ports — so unlike the suites in
# `integration*.yml` they need no credentials and no external service. They are
# also the only coverage of the enrollment, reconnect, command-dispatch and
# heartbeat wire paths; `--lib` cannot reach a running client at all.
#
# The credential-free Spice CLI integration binaries exercise the shipped
# command surface. `cloud_integration` needs live credentials and remains in
# the nightly gate, so select the other two binaries by name rather than every
# integration test in the `spice` package.
#
# `spiced`'s integration tests are modules of its `integration` binary.
# `dependency_logging` uses a loopback S3 endpoint to exercise Iceberg retries
# through the runtime's dependency logger without credentials, so the gate
# checks the diagnostic emitted by the pinned storage dependency as well as the
# formatter's unit tests; `build_logging` and `cpu_budget` start `spiced` or
# build its runtime with no external service. `cloud_connect_bootstrap` is left
# out: spiced's enrollment client does not trust the test's HTTPS mock, on Linux
# or macOS, because nothing gives it the test's certificate authority.
#
# `llms`'s `bedrock_nova_reasoning`, `anthropic_stream_errors`, and
# `list_models_errors` modules are
# selected for the same reason: each stands a local one-shot HTTP server up on an
# ephemeral port and drives a provider adapter against it, so they exercise the
# real client's error mapping with no credentials and no external service.
# `embeddinggemma2`, `ggml` and `local_model_files` load local checkpoints.
# `ggml`, `model2vec_hf_cache`, `safetensors_hf_cache` and `gguf_hf_cache`
# use a local Hugging Face cache. They are modules
# of `llms`'s `integration` binary; its `llms` module calls the live provider
# APIs and needs a `.env`, so it stays in the nightly gate.
#
# `vortex-datafusion`'s integration tests are offline: they install the
# process-wide segment cache and measure the footer cache's heap through a
# counting allocator, so select every `kind(=test)` binary in the package.
#
# `--features` here, not a per-crate default, because the result-correctness
# lanes are the only reason the gate links an engine at all. Cargo skips a test
# target whose `required-features` are unmet *without saying so*, so before this
# the filterset below selected `result_correctness_vs_duckdb_test` and cargo
# silently never built it — selection looked complete while three lanes never
# ran. See `crates/cayenne/tests/correctness/README.md`.
#
# The chDB lane is deliberately not here. `chdb-rust` needs libchdb, which its
# build script fetches over the network, so folding it into the gate would make
# every sign-off depend on that fetch and on a machine that can link it. CI runs
# it instead (`.github/workflows/correctness_chdb.yml`). Because cargo drops a
# target whose required-features are unmet *without saying so* — the very way
# three lanes once went unbuilt — the `nextest` target says out loud that this
# one did not run.
# Lint, test compilation, and CLI verification must enable the same capabilities.
# The differential-test feature also belongs in lint's resolve so the two gates
# check the same Cayenne implementation.
RUST_GATE_FEATURES := adbc,aws-secrets-manager,keyring-secret-store,models,odbc,release,mcp,snapshots,elasticsearch,http-functions,wasm-functions,rate-control,spicebench,cayenne/result-correctness-duckdb
NEXTEST_SELECTION := --all --exclude libnfs \
	--features $(RUST_GATE_FEATURES)

.PHONY: print-rust-gate-features
print-rust-gate-features:
	@printf '%s\n' '$(RUST_GATE_FEATURES)'

# `kind(=bin)` selects the unit tests of every bin target: the `spice` CLI's
# `main.rs` tests, `spice-substrait-compliance`'s fork-ledger guards
# (docs/dev/fork_patches.md), `testoperator`'s dispatch-file oracle guard,
# `spidapter`, `spicepodschema` and `cayenne-flightsql`. `kind(=lib)` reaches
# none of them. `testoperator`'s oracle guard is still named on its own as
# well: nextest's `test(=…)` is an exact match on the rustc `--test` name,
# which is module-qualified (`commands::tests::…`), and the guard's own test
# asserts that exact clause so a filter edit cannot drop it unnoticed.
#
# The last three are fork-ledger guards as well, in integration-test targets
# `kind(=lib)` cannot reach, and they ran nowhere before being named here:
# `json_semantics` holds the three `datafusion-functions-json` guards,
# `adbc_cancellation` the one guard shared by the `arrow-adbc` fork PR #4 and #65
# rows, and `spiced`'s `cpu_budget` module the guard for vortex's `set_available_parallelism` —
# six ledger rows across the three. Each is self-contained — a fake
# in-process ADBC driver, a spicepod written to a temp dir, arrow built in
# memory — needing no credentials and no service. The gate then built every test
# target whether or not it was selected, so leaving them out saved only the
# seconds of running them and cost the coverage the ledger claimed.
# `runtime`'s `rate_control` binary holds the HTTP rate-control tests, which are
# self-contained and gate the parameter validation and shared-origin rules.
# `runtime`'s `cayenne_runtime_tuning` binary loads real Spicepods from a temp dir
# and gates `runtime.adaptive_tuning` / `target_*` resolution and the
# warnings for the retired `cayenne_tuning` / `cayenne_goal_*` names.
# They need `runtime/rate-control`, which `rate-control` in RUST_GATE_FEATURES
# enables for NEXTEST_SELECTION, to be built at all —
# the target's `required-features` drops it otherwise. They are kept out of
# `runtime`'s `integration` binary on purpose: selecting any test there makes
# nextest execute that binary to list it, and its debug build on macOS is too
# large to load (dyld aborts before `main`, failing the whole run).
# `runtime-http`'s `chat_tool_use` binary drives `/v1/chat/completions` through the
# tool-use loop against an in-process mock of the Anthropic Messages API.
# `duckdb-oracle`'s `integration` binary checks the installed-libduckdb driver
# every DuckDB result-correctness lane compares against: Arrow types, NULLs and
# settings round-trip through ADBC, and a database file reopens. It loads the
# libduckdb `nextest` installs, needing no credentials and no service.
# `runtime-datafusion`'s `is_distinct_from_precedence` binary is self-contained
# (in-memory SessionContext, no credentials) and gates the vendored sqlparser
# fix that binds `IS [NOT] DISTINCT FROM` tighter than `AND` / `OR`.
# `data_components`' `avro_decode_allocation` binary measures, with a counting
# allocator, the heap a CDC Avro body with oversized array and map counts claims.
# `accelerator-cayenne`'s `integration` binary opens Cayenne accelerations through
# the accelerator registry on temp dirs: stored data files, partitioning, lookup
# indexes, snapshot restore and source acknowledgement. It needs no service.
# `ingest-wal`'s `integration` binary checks recovery against real files, including
# missing and foreign segments. It needs no service.
# `cloud-connect-crypto`'s `integration` binary holds the sealed-secret wire
# contract's checks: the committed conformance vectors, the X-Wing draft's own
# vectors, and the heap-residue probes that fail if a private key is freed
# unwiped. Each runs in milliseconds and needs no service.
# `named_options_are_never_confused` plans and runs the SQL decision functions with named
# arguments against a mock model, so it needs no service.
NEXTEST_FILTER := kind(=lib) + kind(=proc-macro) + kind(=bin) + (package(=runtime) & binary(=rate_control)) + (package(=runtime) & binary(=cayenne_runtime_tuning)) + (package(=cayenne) & kind(=test)) + (package(=ingest-wal) & kind(=test)) + (package(=runtime-acceleration) & binary(=optional_snapshot_files)) + (package(=vortex-datafusion) & kind(=test)) + (package(=runtime-cloud-connect) & kind(=test)) + (package(=spice) & binary(=cli_integration)) + (package(=spice) & binary(=connect_service_cli)) + binary(=metrics) + (package(=testoperator) & (test(=commands::tests::benchmark_dispatches_validate_results_against_an_oracle) | test(=commands::tests::nextest_filter_selects_the_oracle_dispatch_guard_by_its_rustc_name))) + (package(=runtime-udfs-api) & binary(=json_semantics)) + (package(=connector-adbc) & binary(=adbc_cancellation)) + (binary_id(=llms::integration) & test(/^(bedrock_nova_reasoning|anthropic_stream_errors|openai_errors|spiceai_errors|xai_errors|google_chat|list_models_errors|embeddinggemma2|model2vec_hf_cache|safetensors_hf_cache|ggml|gguf_hf_cache|local_model_files)::/)) + (binary_id(=llms-llamacpp::integration) & test(/^(ggml|load_errors)::/)) + binary_id(=llama-cpp::integration) + binary_id(=duckdb-oracle::integration) + (binary_id(=spiced::integration) - test(/^cloud_connect_bootstrap::/)) + (package(=runtime) & binary(=results_cache_growth)) + (package(=runtime-http) & binary(=chat_tool_use)) + (package(=runtime-datafusion) & (binary(=is_distinct_from_precedence) | binary(=quoted_identifier_escaping) | binary(=string_literal_escaping) | binary(=unary_minus_spacing))) + binary_id(=accelerator-cayenne::integration) + (package(=data_components) & binary(=avro_decode_allocation)) + binary_id(=cloud-connect-crypto::integration) + (package(=runtime-decide) & binary(=decisions) & test(=named_options_are_never_confused))
# Tests that run after merge, in `trunk_tests.yml` (`make nextest-post-merge`),
# and not in the gate that sign-off and the merge queue run. Each is slow, and
# none has caught a defect in the gate:
#
# - The SF1 result-correctness lanes: Cayenne against standalone DuckDB and
#   SQLite over TPC-H, TPC-DS, ClickBench, CH-benCHmark and SpiceBench. They run
#   a few at a time (the `result-correctness` group in `.config/nextest.toml`),
#   so in the merge queue they finished last: from 2026-11-20 to 11-22 they ran a
#   median 589s after every other test had finished, 62% of the run. In the
#   merge queue from 2026-09-23 and the failed sign-offs from 2026-10-06, their
#   only failures were time-limit kills on one runner. The micro, SQLancer and
#   SSB lanes take seconds and stay in the gate.
# - `sim_regret_report`, which prints a report of the tuning simulation and
#   asserts nothing.
# - The two lookup-index readiness checks, that a first bulk load with repeated
#   keys and a large overwrite are fully indexed when they become visible. Each
#   has to write more than the 1,048,576 rows a write may leave for its index to
#   finish in the background, so each spent 141-316s in a contended sign-off
#   (35s and 19s alone). They guard when a write becomes fully indexed, not
#   query results: a lookup scans a file its index does not cover yet, and the
#   other lookup-index tests, which stay in the gate, compare lookup results
#   with an unindexed table. No issue records a gate failure of either.
#
# Only `test(=…)` terms: nextest rejects a `binary_id(=…)` that matches no built
# binary, which a narrowed run (NEXTEST_FILTER_EXTRA) that does not build
# `cayenne` would hit. The names are module-qualified and unique in the
# workspace. They are exact, so a renamed test leaves this filter and runs in the
# gate again; `nextest-post-merge` fails when the filter selects fewer tests
# than it names. `nextest-packages`, sign-off's targeted pre-check, leaves them
# out too: `sim_regret_report` is a `cayenne` unit test, which it would
# otherwise run whenever a branch touches `cayenne`.
NEXTEST_POST_MERGE_FILTER := test(=result_correctness_vs_duckdb_test::chbench_sf1_load_mode_matrix_vs_duckdb) | test(=result_correctness_vs_duckdb_test::tpcds_and_clickbench_parity_vs_duckdb) | test(=result_correctness_vs_duckdb_test::spicebench_sf1_tpch_scenario_parity_vs_duckdb) | test(=result_correctness_vs_duckdb_test::tpch_full_result_parity_vs_duckdb) | test(=result_correctness_vs_sqlite_test::tpcds_full_result_parity_vs_sqlite) | test(=result_correctness_vs_sqlite_test::tpch_full_result_parity_vs_sqlite) | test(=result_correctness_vs_sqlite_test::chbench_full_result_parity_vs_sqlite) | test(=provider::tuning_sim::sim_regret_report) | test(=bulk_load_index_coverage_test::bulk_load_with_repeats_is_indexed_when_it_returns_impl_on_data_store) | test(=lookup_index_test::a_large_overwrite_is_covered_when_it_becomes_visible)
# Extra narrowing for callers that can't run everything (CI lacks credentials
# for some tests). It has to *intersect* the expression above rather than sit
# beside it: nextest unions repeated `-E` flags, so a second `-E 'not (…)'` would
# match everything the first one excluded and widen the run instead.
ifneq ($(strip $(NEXTEST_FILTER_EXTRA)),)
_NEXTEST_FILTER := (($(NEXTEST_FILTER)) - ($(NEXTEST_POST_MERGE_FILTER))) & ($(NEXTEST_FILTER_EXTRA))
else
_NEXTEST_FILTER := ($(NEXTEST_FILTER)) - ($(NEXTEST_POST_MERGE_FILTER))
endif
# A filterset smuggled in through NEXTEST_FLAG would silently widen the run for
# the reason above, and a gate that runs more than it was asked to reads as green.
ifneq (,$(findstring -E,$(NEXTEST_FLAG))$(findstring --filterset,$(NEXTEST_FLAG)))
$(error NEXTEST_FLAG carries a nextest filterset — pass it as NEXTEST_FILTER_EXTRA instead, which intersects the gate's own filterset rather than being unioned with it)
endif
# Prints the cargo target flags (`--lib --bins --test …`) for the targets the
# filterset can select; see the `--test <name>` note above. Shared by `nextest`
# and `verify-cli` so both build the same graph.
_NEXTEST_TARGETS_CMD = $(PYTHON) scripts/nextest_build_targets.py --filter '$(_NEXTEST_FILTER)' -- $(NEXTEST_SELECTION) $(NEXTEST_FLAG)
.PHONY: nextest
# The DuckDB result-correctness lane loads an installed libduckdb through ADBC
# rather than a DuckDB built into the test binaries. `scripts/libduckdb.py` installs the newest release
# `test/duckdb_versions.json` lists, checked against its recorded SHA-256 and
# cached under ~/.cache/spice/libduckdb, so only a machine's first sign-off for a
# release downloads it. Its manifest goes first on ADBC_DRIVER_PATH, so every
# sign-off and merge-queue run tests the same release whatever else is installed
# (LIBDUCKDB_VERSION picks another listed one). A failed install stops the gate:
# a lane that cannot load its oracle must not pass by not running.
_WITH_LIBDUCKDB = libduckdb="$$($(PYTHON) scripts/libduckdb.py)" || exit $$?; \
	export ADBC_DRIVER_PATH="$$libduckdb$${ADBC_DRIVER_PATH:+:$$ADBC_DRIVER_PATH}";

nextest:
	@echo 'note: the chDB result-correctness lane is not in this run (it needs libchdb; CI runs it in correctness_chdb.yml).' >&2
	@echo '      to run it here: cargo test -p cayenne --features result-correctness-chdb --test result_correctness_vs_chdb_test' >&2
	@$(_WITH_LIBDUCKDB) \
	targets="$$($(_NEXTEST_TARGETS_CMD))" || exit $$?; \
	cargo nextest run --locked $(NEXTEST_SELECTION) $$targets $(NEXTEST_CARGO_PROFILE) $(NEXTEST_FLAG) -E '$(_NEXTEST_FILTER)'

# The tests the gate leaves to after merge (NEXTEST_POST_MERGE_FILTER above), run
# by `trunk_tests.yml`. Only `cayenne` holds them, so this builds that package
# alone, with the gate's DuckDB result-correctness feature. It lists the
# selection first and fails unless every test the filter names is in it, so a
# renamed test cannot quietly drop out of both runs.
# The listing is JSON because CI's cargo-nextest (.github/actions/setup-nextest)
# predates `--message-format oneline`; this counts the tests the filter matched.
_COUNT_LISTED_MATCHES = import json, sys; d = json.load(sys.stdin); print(sum(t['filter-match']['status'] == 'matches' for s in d['rust-suites'].values() for t in s['testcases'].values()))
_POST_MERGE_SELECTION = -p cayenne --features cayenne/result-correctness-duckdb --lib --test integration $(NEXTEST_CARGO_PROFILE) $(NEXTEST_FLAG)
.PHONY: nextest-post-merge
nextest-post-merge:
	@$(_WITH_LIBDUCKDB) \
	named=$$(printf '%s' '$(NEXTEST_POST_MERGE_FILTER)' | grep -o 'test(=' | wc -l | tr -d ' '); \
	listed=$$(cargo nextest list --locked $(_POST_MERGE_SELECTION) --message-format json -E '$(NEXTEST_POST_MERGE_FILTER)') || exit $$?; \
	count=$$(printf '%s' "$$listed" | $(PYTHON) -c "$(_COUNT_LISTED_MATCHES)") || exit $$?; \
	if [ "$$count" != "$$named" ]; then \
	  echo "nextest-post-merge: NEXTEST_POST_MERGE_FILTER names $$named tests but selects $$count, so a named test was renamed or removed. Update the filter in the Makefile." >&2; \
	  exit 1; \
	fi; \
	cargo nextest run --locked $(_POST_MERGE_SELECTION) -E '$(NEXTEST_POST_MERGE_FILTER)'

# Unit tests for named packages — the fail-fast pre-check scripts/signoff runs on
# the crates a branch touched, before the full workspace gate. Same lib-only
# scope and profile as `nextest`, so its test binaries carry into that run.
# Callers must filter out packages without a library target: `--lib` is a fatal
# `no library targets found` on bin-only crates.
# --no-tests=pass because a scoped selection legitimately covers crates with no
# unit tests (29 workspace libraries have none). nextest exits 4 on "no tests to
# run" by default, which would abort the sign-off for a branch that only touched
# one of them; the full `nextest` run still gates the workspace.
# The gate does not build the `spice` CLI on its own, because `nextest`'s build
# already emits it: cargo builds a package's bins alongside that package's
# integration tests, and the gate selects two of `spice`'s. A CLI link error therefore fails
# `nextest` itself, and a separate `cargo build -p spice` only re-resolved the
# whole graph at a selection no other phase in the gate shares.
#
# That is an assumption about cargo's target selection, and it is the quiet kind
# to lose: removing `spice`'s `tests/` targets would stop its bin from being built,
# and the gate would drop CLI coverage without a single failure. So ask cargo
# whether the bin is in that build graph, rather than looking for the file — a warm
# `target/` would still hold a stale binary from an earlier build, so a file check
# would pass at exactly the moment coverage was lost. Same selection as `nextest`,
# so after it this is a fingerprint scan (measured ~2s), not a build.
.PHONY: verify-cli
verify-cli:
	@out="$(TARGET_DIR)/verify-cli-artifacts.json"; \
	mkdir -p "$(TARGET_DIR)"; \
	targets="$$($(_NEXTEST_TARGETS_CMD))" || exit $$?; \
	cargo test --no-run --locked --message-format json $(CARGO_PROFILE) $$targets \
	  $(NEXTEST_SELECTION) $(NEXTEST_FLAG) > "$$out" || exit $$?; \
	$(PYTHON) scripts/verify_cli_build.py "$$out" version.txt

.PHONY: nextest-packages
nextest-packages:
	@test -n "$(strip $(PACKAGES))" || { echo 'nextest-packages requires PACKAGES="crate1 crate2"' >&2; exit 1; }
	@$(_WITH_LIBDUCKDB) \
	cargo nextest run --locked --no-tests=pass $(_LINT_PKG_FLAGS) --lib $(_FEATURES_FLAGS) $(NEXTEST_CARGO_PROFILE) $(NEXTEST_FLAG) -E 'not ($(NEXTEST_POST_MERGE_FILTER))'

# Also update .github/workflows/integration.yml with changes to this target
.PHONY: test-integration
test-integration:
	# Test if .env file exists, and login to Spice if not
	@test -f .env || (`spice login`)
	@cargo nextest run --locked -p runtime -p runtime-http --test integration --features runtime/postgres,runtime/mysql,runtime/delta_lake,runtime/adbc,runtime-http/postgres,runtime-http/adbc --no-capture

.PHONY: test-integration-without-spiceai-dataset
test-integration-without-spiceai-dataset:
	@cargo nextest run --locked -p runtime -p runtime-http --test integration --features runtime/postgres,runtime/mysql,runtime/delta_lake,runtime/adbc,runtime-http/postgres,runtime-http/adbc --no-capture -E 'not test(spiceai_integration_test)'

.PHONY: test-integration-models
test-integration-models:
	@cargo test --locked -p runtime-http --test integration_models --features models -- --nocapture

.PHONY: test-integration-models-without-openai
test-integration-models-without-openai:
	@cargo test --locked -p runtime-http --test integration_models --features models -- --nocapture --skip openai_test

.PHONY: test-bench
test-bench:
	@cargo bench --locked -p runtime --features postgres,spark,mysql

## Optional: PACKAGES="pkg1 pkg2" to lint specific packages instead of the whole workspace
## Optional: FEATURES="feat1,feat2" to override features
## Feature defaults: when FEATURES is unset, uses the full release feature set for
## workspace-wide linting (unless PACKAGES is set, then uses package defaults —
## workspace features like `models` are not valid on every crate).
## Example: make lint-rust PACKAGES="runtime data_components"
## Example: make lint-rust-fix PACKAGES="runtime data_components" FEATURES="adbc,postgres"
PACKAGES ?=
FEATURES ?=
# Use strip non-empty checks (not bare ifdef): PACKAGES/FEATURES are always
# assigned via ?=, and empty command-line overrides (PACKAGES= FEATURES=) must
# fall through to workspace defaults — not emit `-p`/`--features` with no value.
ifneq ($(strip $(PACKAGES)),)
_LINT_PKG_FLAGS := $(foreach p,$(PACKAGES),-p $(p))
_LINT_WORKSPACE_FLAGS := $(_LINT_PKG_FLAGS)
# `cargo fmt -p` takes a bare member name, not the `name@version` spec that
# scripts/signoff passes when a dependency shares a member's name.
_FMT_FLAGS := $(foreach p,$(PACKAGES),-p $(firstword $(subst @, ,$(p))))
# Scoped runs pass --lib only when a selected package has a library: it is a
# fatal `no library targets found` when every selected package is bin-only
# (e.g. testoperator alone), which would break the targeted pre-lint that
# scripts/signoff derives for such branches. Recursive (`=`) so `cargo metadata`
# runs only for the lint recipes, not for every target that reads PACKAGES. If
# the metadata cannot be read, --lib is left out: --tests still lints each
# library through its unit-test build, and the full workspace lint follows.
_LINT_LIB_FLAG = $(shell cargo metadata --no-deps --format-version 1 2>/dev/null | $(PYTHON) -c 'import json, sys; wanted = {spec.split("@")[0] for spec in sys.argv[1:]}; packages = json.load(sys.stdin)["packages"]; lib_kinds = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}; print("--lib" if any(p["name"] in wanted and lib_kinds & set(t["kind"]) for p in packages for t in p["targets"]) else "")' $(PACKAGES) 2>/dev/null)
_LINT_TARGET_FLAGS = $(_LINT_LIB_FLAG) --bins --tests
else
_LINT_WORKSPACE_FLAGS := --workspace --exclude libnfs --exclude lopdf --exclude ttf-parser --exclude pdf-extract
_FMT_FLAGS := --all
_LINT_TARGET_FLAGS := --lib --bins --tests
endif

# One clippy pass over library, binary and test code: separate passes with
# different flags each re-check every library, because the clippy arguments are
# part of cargo's fingerprint. `expect_used` stays denied in test builds too;
# `allow-expect-in-tests` (clippy.toml) exempts `#[test]` functions and
# `#[cfg(test)]` modules, and an integration test crate whose helpers use
# `expect` says so with a crate-level `#![expect(clippy::expect_used)]`.
_CLIPPY_LINT_FLAGS := \
	-Dwarnings \
	-Dclippy::pedantic \
	-Dclippy::unwrap_used \
	-Dclippy::expect_used \
	-Dclippy::clone_on_ref_ptr \
	-Aclippy::module_name_repetitions \
	-Aclippy::large_futures \
	-Aclippy::too_many_lines \
	-Dclippy::equatable_if_let \
	-Dclippy::needless_collect \
	-Dclippy::redundant_clone \
	-Dclippy::todo \
	-Dclippy::assertions_on_result_states \
	-Dclippy::allow_attributes
# Apply FEATURES if provided, otherwise default to hardcoded features only for workspace-wide linting
ifneq ($(strip $(FEATURES)),)
_FEATURES_FLAGS := --features $(FEATURES)
else ifneq ($(strip $(PACKAGES)),)
_FEATURES_FLAGS :=
else
_FEATURES_FLAGS := --features $(RUST_GATE_FEATURES)
endif

## The guard scripts below need Python 3.11+ (stdlib `tomllib`). The sign-off
## runners carry more than one interpreter and bare `python3` does not resolve to
## the same one on every run: github-runner-02 passed this recipe at 03:36 and
## failed it at 06:58 the same morning on `found 3.9`, which fails the whole
## sign-off in ~9s with nothing wrong in the branch. Resolve an interpreter that
## is actually new enough instead of trusting PATH order. Falls back to plain
## `python3` so a host with nothing newer still gets check_crate_layers.py's own
## "needs Python 3.11+" message rather than a missing-command error.
## Override with `make lint-rust PYTHON=python3.12` to pin a specific one.
ifeq ($(strip $(PYTHON)),)
PYTHON := $(shell for p in python3.14 python3.13 python3.12 python3.11 python3; do \
		command -v $$p >/dev/null 2>&1 || continue; \
		$$p -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)' 2>/dev/null && { echo $$p; exit 0; }; \
	done; echo python3)
endif

.PHONY: lint lint-rust
lint: lint-rust

# Full workspace lint (default), or scoped via PACKAGES=… for a fast fail-first pass.
lint-rust:
	cargo fmt $(_FMT_FLAGS) -- --check
	## Shared guard helpers (fast, no compile): each guard below that reads `cargo metadata` must exit 2, never 1, when cargo cannot answer — 1 would report a broken toolchain as a violation
	$(PYTHON) scripts/test_rust_guard_common.py
	## Crate-layering guard (fast, no compile): no crate may depend on a higher tier. See docs/dev/crate_layering.md
	$(PYTHON) scripts/check_crate_layers.py
	## Table-layer guard (fast, no compile): a provider-wrapping TableProvider silently stops every layer walk. See docs/dev/crate_layering.md
	$(PYTHON) scripts/check_table_layers.py
	## runtime-http feature guard (fast, no compile): a build that turns a feature on in `runtime` must turn it on in `runtime-http`, or it ships without the routes that feature gates
	$(PYTHON) scripts/test_check_runtime_http_features.py
	$(PYTHON) scripts/check_runtime_http_features.py
	## Rust-gate path-list guard (fast, no compile): the sign-off, Attestation, and merge-queue path lists must agree. See docs/dev/ci_signoff.md
	## Its derivation is exercised first: the live-tree scan only covers the paths today's workspace happens to contain, so a derivation that stopped working would pass unnoticed on a clean tree
	$(PYTHON) scripts/test_check_rust_gate_paths.py
	$(PYTHON) scripts/check_rust_gate_paths.py
	## Unreachable-module guard (fast, no compile): every file under a crate's src/ must be reachable from its crate root, or nothing compiles it
	## Its parser is exercised first: the live-tree scan only covers the shapes today's workspace happens to contain, so a parser regression for any other shape would pass unnoticed
	$(PYTHON) scripts/test_check_module_reachability.py
	$(PYTHON) scripts/check_module_reachability.py
	## Cayenne data-path guard (fast, no compile): data files go through each dataset's ObjectStore, so no new std::fs/tokio::fs call may enter crates/cayenne/src/provider
	$(PYTHON) scripts/test_check_cayenne_data_path_fs.py
	$(PYTHON) scripts/check_cayenne_data_path_fs.py
	## Column-name guard (fast, no compile): DataFusion col() lowercases and splits a name on '.', so a name from a schema or user must use ident(name)
	$(PYTHON) scripts/test_check_column_names.py
	$(PYTHON) scripts/check_column_names.py
	## Fork-pin guard (fast, no compile): a moved fork pin must come with a re-audit of that fork's patches. See docs/dev/fork_patches.md
	## Its parsers are exercised first: with both sides empty the guard would report agreement, so a regex regression would pass unnoticed
	$(PYTHON) scripts/test_check_fork_patches.py
	$(PYTHON) scripts/check_fork_patches.py
	## MySQL bench-loader NULL guard (fast, no compile): a pipe-delimited bench file spells NULL as an empty field, which MySQL's LOAD DATA reads as 0 unless it is rendered as `\N` first
	## Its parser is exercised first, together with the transform itself: nothing else in CI executes that sed program, and a guard matching no loader would report success
	$(PYTHON) scripts/test_check_bench_mysql_load_nulls.py
	$(PYTHON) scripts/check_bench_mysql_load_nulls.py
	## Nextest build-target generator (fast, no compile): it decides which test binaries `nextest` builds, so a parser regression would drop selected tests from the build
	$(PYTHON) scripts/test_nextest_build_targets.py
	## All except metal, cuda, nfs (nfs requires system libnfs library)
	cargo clippy --locked $(CARGO_PROFILE) --keep-going $(_LINT_TARGET_FLAGS) $(_FEATURES_FLAGS) $(_LINT_WORKSPACE_FLAGS) -- $(_CLIPPY_LINT_FLAGS)

lint-rust-fix:
	cargo fmt $(_FMT_FLAGS)
	## All except metal, cuda, nfs (nfs requires system libnfs library)
	cargo clippy --locked $(CARGO_PROFILE) $(_LINT_TARGET_FLAGS) --fix --allow-dirty $(_FEATURES_FLAGS) $(_LINT_WORKSPACE_FLAGS) -- $(_CLIPPY_LINT_FLAGS)

check-rust-features:
	cargo check --locked $(CARGO_PROFILE) --no-default-features
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features adbc
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features postgres
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features mysql
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features keyring-secret-store
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features flightsql
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features http-functions
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features wasm-functions
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features aws-secrets-manager
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features databricks
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features delta_lake
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features dremio
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features clickhouse
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features cosmosdb
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features debezium
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features runtime/openapi
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features dynamodb
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features oracle
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features mongodb
	cargo check --locked $(CARGO_PROFILE) --no-default-features --features snapshots

.PHONY: fmt-toml
fmt-toml:
	taplo fmt

.PHONY: run
run:
	~/.spice/bin/spiced

.PHONY: docker
docker:
	docker buildx build --build-arg RUST_PROFILE=release -t spiceai-rust:local-dev .

.PHONY: docker-run
docker-run:
	docker stop spiceai && docker rm spiceai || true
	docker run --name spiceai -p 8090:8090 -p 50051:50051 spiceai-rust:local-dev

.PHONY: docker-local
docker-local:
	cp ~/.spice/bin/spiced .spiced-local-tmp
	docker build -f Dockerfile.local -t spiceai.org/spiceai:local .
	rm .spiced-local-tmp

.PHONY: deps-licenses
dep-licenses:
	@cargo install --locked cargo-license --quiet
	@cargo license -d

.PHONY: display-deps
display-deps:
	@cargo install --locked cargo-license --quiet
	@cargo license -d  --tsv --direct-deps-only --all-features | grep -v "github.com/spiceai"


################################################################################
# Target: install                                                              #
################################################################################
# Honour CARGO_TARGET_DIR if set (e.g. for custom build directories / sccache setups),
# otherwise fall back to the default Cargo output directory.
TARGET_DIR := $(or $(CARGO_TARGET_DIR),target)

# Default install includes models. Use -data suffix variants to build without models.
#
# The feature set the -data variants build with. It is NOT derived from bin/spiced's `default`,
# and it is not `default` minus `models`: it is an independent list maintained by hand right here,
# so a feature added to `default` does not reach `make install-data-only` until it is added below
# too, and no check reports the omission. The two currently differ in both directions, which is why
# reading this list as "default, less the model bits" is wrong: -data is also a build
# without any of the three feature-gated secret stores `default` turns on (aws-secrets-manager,
# azure-keyvault and keyring-secret-store) — the env and Kubernetes stores are not feature-gated
# at all, so a -data build still reads secrets from both of those — and it carries the PostgreSQL
# accelerator and acceleration snapshots, which `default` does not. Recompute the difference
# before relying on it rather than trusting a comment, from this list and the
# `default = [...]` array in bin/spiced/Cargo.toml.
SPICED_DATA_FEATURES := adbc,postgres,mysql,flightsql,delta_lake,databricks,dremio,clickhouse,cosmosdb,sharepoint,snapshots,snowflake,spark,ftp,sftp,debezium,kafka,anonymous_telemetry,mssql,dynamodb,imap,alloc-snmalloc,oracle,runtime/s3_vectors,mongodb,iceberg-write,smb

.PHONY: install
install: build
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/spice ~/.spice/bin/spice
	install -m 755 $(TARGET_DIR)/release/spiced ~/.spice/bin/spiced

.PHONY: install-dev
install-dev: build-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/spice ~/.spice/bin/spice
	install -m 755 $(TARGET_DIR)/debug/spiced ~/.spice/bin/spiced

# Data-only variants (without models)
.PHONY: install-data-only
install-data-only:
	make install SPICED_CUSTOM_FEATURES="$(SPICED_DATA_FEATURES)"

.PHONY: install-data-only-dev
install-data-only-dev:
	make install-dev SPICED_CUSTOM_FEATURES="$(SPICED_DATA_FEATURES)"

# Metal variants (with GPU acceleration)
.PHONY: install-metal
install-metal:
	make install SPICED_NON_DEFAULT_FEATURES="metal"

.PHONY: install-metal-dev
install-metal-dev:
	make install-dev SPICED_NON_DEFAULT_FEATURES="metal"

.PHONY: install-data-only-metal
install-data-only-metal:
	make install SPICED_CUSTOM_FEATURES="$(SPICED_DATA_FEATURES),metal"

.PHONY: install-data-only-metal-dev
install-data-only-metal-dev:
	make install-dev SPICED_CUSTOM_FEATURES="$(SPICED_DATA_FEATURES),metal"

# CUDA variants
.PHONY: install-cuda
install-cuda:
	make install SPICED_NON_DEFAULT_FEATURES="cuda"

.PHONY: install-data-only-cuda
install-data-only-cuda:
	make install SPICED_CUSTOM_FEATURES="$(SPICED_DATA_FEATURES),cuda"

# ODBC variants
.PHONY: install-odbc
install-odbc:
	make install SPICED_NON_DEFAULT_FEATURES="odbc"

# NFS variants
.PHONY: install-nfs
install-nfs:
	make install SPICED_NON_DEFAULT_FEATURES="nfs"

# ScyllaDB variants
.PHONY: install-scylladb
install-scylladb:
	make install SPICED_NON_DEFAULT_FEATURES="scylladb"

# Install from a CI build artifact (branch or commit SHA)
# Usage:
#   make install-build              # Latest build from trunk
#   make install-build REF=<branch> # Latest build from a branch
#   make install-build REF=<sha>    # Build for a specific commit
REF ?= trunk

.PHONY: install-build
install-build:
	./install/install-build.sh $(REF)

.PHONY: install-testoperator-dev
install-testoperator-dev: build-testoperator-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/testoperator ~/.spice/bin/testoperator

.PHONY: install-testoperator
install-testoperator: build-testoperator
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/testoperator ~/.spice/bin/testoperator

.PHONY: install-spidapter-dev
install-spidapter-dev: build-spidapter-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/spidapter ~/.spice/bin/spidapter

.PHONY: install-spidapter
install-spidapter: build-spidapter
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/spidapter ~/.spice/bin/spidapter

.PHONY: install-cayenne-flightsql-dev
install-cayenne-flightsql-dev: build-cayenne-flightsql-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/cayenne-flightsql ~/.spice/bin/cayenne-flightsql

.PHONY: install-cayenne-flightsql
install-cayenne-flightsql: build-cayenne-flightsql
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/cayenne-flightsql ~/.spice/bin/cayenne-flightsql

.PHONY: install-cli
install-cli: build-cli
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/spice ~/.spice/bin/spice

.PHONY: install-spiced
install-spiced: build-spiced
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/release/spiced ~/.spice/bin/spiced

.PHONY: install-cli-dev
install-cli-dev: build-cli-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/spice ~/.spice/bin/spice

.PHONY: install-spiced-dev
install-spiced-dev: build-spiced-dev
	mkdir -p ~/.spice/bin
	install -m 755 $(TARGET_DIR)/debug/spiced ~/.spice/bin/spiced

################################################################################
# Target: distributed                                                          #
################################################################################
.PHONY: distributed
distributed:
	make install SPICED_NON_DEFAULT_FEATURES="vortex"
	./scripts/distributed.sh

.PHONY: distributed-dev
distributed-dev:
	make install-dev SPICED_NON_DEFAULT_FEATURES="vortex"
	./scripts/distributed.sh

################################################################################
# Target: generate-acknowledgements                                            #
################################################################################
ACKNOWLEDGEMENTS_PATH := acknowledgements.md

.PHONY: generate-acknowledgements
generate-acknowledgements:
	echo "# Open Source Acknowledgements\n\nSpice.ai acknowledges the following open source projects for making this project possible:\n\n" > $(ACKNOWLEDGEMENTS_PATH)
	make generate-acknowledgements-rust
	make generate-acknowledgements-formatting

.PHONY: generate-acknowledgements-rust
generate-acknowledgements-rust:
	@echo "\n## Rust Crates\n" >> "$(ACKNOWLEDGEMENTS_PATH)"
	@make display-deps 2>/dev/null | awk -F'\t' 'NR>1 {printf "- %s %s, %s %s\n  <br/>%s\n\n", $$1, $$2, $$5, $$6, $$4}' >> "$(ACKNOWLEDGEMENTS_PATH)"


.PHONY: generate-acknowledgements-formatting
generate-acknowledgements-formatting:
	@if [[ "$(UNAME)" -eq "Darwin" ]]; then\
		sed -i '' 's/\"//g' $(ACKNOWLEDGEMENTS_PATH); \
		sed -i '' 's/,/, /g' $(ACKNOWLEDGEMENTS_PATH); \
		sed -i '' 's/,  /, /g' $(ACKNOWLEDGEMENTS_PATH); \
	else\
		sed -i 's/\"//g' $(ACKNOWLEDGEMENTS_PATH); \
		sed -i 's/,/, /g' $(ACKNOWLEDGEMENTS_PATH); \
		sed -i 's/,  /, /g' $(ACKNOWLEDGEMENTS_PATH); \
	fi

-include Makefile.local
