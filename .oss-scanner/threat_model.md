# Threat model for security scanning

This is the short form of the Spice.ai OSS threat model, written for automated scanners. The full model, with every numbered threat and its mitigations, is the newest `docs/threat_models/v*.md`. Where the two disagree about what Spice does or is meant to do, the full model wins. Its table rates threats; the scale under "How we rate severity" rates a confirmed finding, and is the one to use in a report.

## What this project does and where untrusted input enters

Spice.ai OSS is a data and AI runtime written in Rust. One binary, `spiced`, federates SQL across external databases, object stores and files, keeps local materialized copies of them ("accelerations"), and serves search, embeddings and LLM inference. A second binary, `spice`, is the command-line client.

**The Spicepod is the root of trust.** The operator who writes `spicepod.yaml`, the command line, the environment, the secret stores and the host's files has full control by design. The runtime's job is to do what that configuration says and nothing more. A vulnerability is the runtime doing more than it was configured to do, for someone who is not the operator.

Untrusted input enters in four places:

1. **Clients of the public listeners.** HTTP (default `127.0.0.1:8090`: `/v1/sql`, `/v1/queries`, `/v1/search`, `/v1/chat/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/nsql`, `/v1/tools`, `/v1/mcp`, the Iceberg REST catalog under `/v1/namespaces`, and the dataset and status routes) and gRPC (default `127.0.0.1:50051`: Arrow Flight, Flight SQL and OpenTelemetry ingestion). A client is either unauthenticated, or holds an API key that is read-only (`key:ro`) or read-write (`key:rw`), or a client certificate when public mTLS is on. SQL text, request bodies, headers, Flight tickets and descriptors, and OTLP payloads are all attacker-controlled.
2. **Peers on the cluster port** (distributed mode only: internal gRPC on `--node-bind-address`, default `0.0.0.0:50052`). It requires mutual TLS. A peer with no valid certificate is untrusted. A compromised executor that holds a valid certificate is a modelled attacker too: it must not be able to read secrets or data beyond the work it was given.
3. **Content from configured sources.** The operator chooses the sources, but not every byte they return. Files (Parquet, CSV, JSON, ORC, Vortex, and PDF and DOCX documents), rows and wire-protocol replies from remote databases, object listings, HTTP redirects, and the replies of model providers and MCP tool servers must not corrupt memory, run code, expose credentials, or cause writes or requests outside what the Spicepod configured.
4. **Model output.** SQL and tool calls that an LLM produces are untrusted (prompt injection). They run read-only unless the operator opted in to writes.

What the runtime protects: the credentials it holds for upstream sources and model providers, the confidentiality and integrity of upstream data outside the configured datasets, the integrity of local accelerations and of Cayenne's on-disk state, API keys and client-certificate identities, and its own availability to authenticated users.

## Components that matter most / least

Most important, roughly in order:

- The network boundary and authentication: `crates/runtime-http` (routes and their auth gates in `src/routes.rs`, MCP in `src/mcp_transport.rs`, mTLS in `src/mtls.rs`), `crates/runtime/src/flight` (Flight and Flight SQL), `crates/runtime-auth`, `crates/runtime-tls`, `crates/http-body-limit`, `crates/runtime-request-context`. Every public protocol must enforce `runtime.auth` and the same read-only and read-write distinction. The cluster port has its own authentication, mutual TLS, and public credentials do not authorize a cluster node.
- The SQL boundary: `crates/runtime-query-engine` (the read-only gate), `crates/datafusion-ddl`, `crates/datafusion-dml`, `crates/datafusion-flightsql`, `crates/runtime-datafusion`, `crates/runtime-datafusion-udfs`, and the SQL each connector generates for its backend (`crates/data-connectors`, `crates/data_components`). A query must reach only the datasets and catalogs the Spicepod exposes, with the access mode it gives them.
- Secrets and outbound requests: `crates/runtime-secrets`, `crates/redact`, `crates/token_provider`, `crates/http-egress` (the one policy for where outbound HTTP may go), `crates/runtime-object-store` (including URL tables, off by default).
- The cluster control plane: `crates/runtime-cluster`, `crates/runtime/src/cluster`, `crates/runtime-proto`.
- AI and tools: `crates/runtime-tools`, `crates/llms`, `crates/runtime-http/src/v1`.
- Parsers and storage that read bytes the operator did not write: `crates/cayenne` and its metastore crates, `crates/dataformat-json`, `crates/dataformat-orc`, `crates/document_parse`, `crates/otlp-logs-decode`, `crates/vortex`.
- The CLI (`bin/spice`) and the install scripts (`install/`), which download and run release binaries.

In scope but less important: the Helm chart in `deploy/`, the GitHub Actions workflows in `.github/` (a workflow that lets a pull request from a fork run code with repository secrets is a real finding), and vendored third-party code in `vendor/` and `crates/vendor/` where Spice reaches it.

Out of scope: `tools/` (benchmark and test drivers), `test/`, `crates/test-framework`, `examples/`, `book/`, `docs/`, `monitoring/`. The keys and certificates under `test/tls/` are test fixtures, not secrets.

## How to exercise it

`.oss-scanner/Dockerfile` builds the image. `spiced` and `spice` are on `PATH` (`/src/target/debug`), built with a release's default features in cargo's `dev` profile: debug assertions and overflow checks are on, Spice's own crates are not optimized, and its dependencies are at `opt-level = 1` (`.oss-scanner/cargo-config.toml`). A release build has neither check and is fully optimized. When a finding is a panic from a debug assertion or an overflow check, or depends on stack depth or timing, say so, and say what a release build does at that point.

Start a runtime over one local file:

```bash
mkdir -p /tmp/app && cd /tmp/app
printf 'id,name\n1,alice\n2,bob\n' > people.csv
cat > spicepod.yaml <<'EOF'
version: v1
kind: Spicepod
name: app
runtime:
  auth:
    api-key:
      enabled: true
      keys:
        - reader:ro
        - writer:rw
datasets:
  - from: file:people.csv
    name: people
EOF
spiced > spiced.log 2>&1 &
if timeout 60 sh -c 'until curl -sf -m 2 http://127.0.0.1:8090/v1/ready; do sleep 1; done'; then
  curl -s -H 'X-API-Key: reader' -d 'SELECT * FROM people' http://127.0.0.1:8090/v1/sql
else
  tail spiced.log
fi
```

`/v1/ready` succeeds once every dataset has loaded; until then `spiced.log` says which one is failing. Without a key the query answers `401`. HTTP takes the key in `X-API-Key`. Flight and Flight SQL take it as `authorization: Bearer <key>`, or as the password of a Flight basic-auth handshake, and do not read `x-api-key`. Remove the `runtime.auth` block to get the default, anonymous runtime.

More that works with no network:

- `acceleration: {enabled: true}` on a dataset materializes it in Cayenne, the storage engine in `crates/cayenne`.
- `from: duckdb:read_csv('/tmp/app/people.csv')` reads through DuckDB, a real SQL backend for the queries Spice pushes down (`libduckdb` is installed, with its `icu`, `ducklake` and `httpfs` extensions).
- `params: {file_format: pdf}` on a `file:` dataset over a directory parses each PDF file in it with PDFium (`/opt/pdfium`) into `location` and `content` columns.
- `spice sql --api-key reader --query '<sql>'` runs a query over Arrow Flight. `/opt/flight-client/bin/python3` has `pyarrow.flight` and `adbc_driver_flightsql` for scripted Flight and Flight SQL clients.
- The same Python opens `libduckdb` itself, with `adbc_driver_manager.dbapi.connect(driver="/usr/local/lib/libduckdb.so", entrypoint="duckdb_adbc_init")`, for example to create the lake behind `catalogs: [{from: ducklake, name: lake, params: {ducklake_connection_string: /tmp/lake/meta.ducklake}}]`.
- `test/tls/` has a certificate, key and root for TLS and mTLS runs (`spiced --help` lists the `--tls-*` flags).
- `test/spicepods/` has many more Spicepods; most need a network.

`.oss-scanner/unit-tests` runs the unit tests of the small boundary crates (authentication, TLS, body limits, outbound HTTP rules, redaction, the YAML and `.env` parsers); they are already compiled. Run `cargo` from `/src` and in the default profile: every crate in `Cargo.lock` is there to build offline. `cargo build -p spiced -p spice` reuses everything the image built. The tests of another crate (`cargo test -p <crate> --lib`) reuse part of it and compile the rest, because cargo chooses features per command. `--release` or another profile compiles everything from scratch, and `cargo` run from outside `/src` does not read the repository's `.cargo/config.toml`. A change to `crates/runtime` still takes many minutes to rebuild on a small machine, so prefer the built binaries, and a small standalone reproduction where one will do.

## How we rate severity

The scale rates a confirmed finding by what it was shown to allow. The table in the full model rates threats before any finding exists, so a finding on one of its threats can rate higher or lower here.

- **Critical**: code execution or memory corruption reachable by an unauthenticated client; bypass of configured authentication (`runtime.auth`, or mTLS in `required` mode) on any protocol; a network client reading upstream credentials or secret-store values; an unauthenticated client writing to or dropping upstream data.
- **High**: an authenticated client exceeding its grant: reading a table, catalog or file the Spicepod does not expose (including SQL passed through to a backend), writing with a read-only key or to a read-only dataset or catalog, or DDL without `read_write_create`. Server-side request forgery or local file reads through SQL, functions, tools or redirects that the configuration did not enable. API keys, tokens or connection secrets in logs, error messages, telemetry, traces or task history. Any action on the cluster port without a valid certificate. LLM-generated SQL or a tool call that writes without the operator's opt-in. Memory corruption reachable by an authenticated client. A download in `install/` or the CLI that runs without integrity verification.
- **Medium**: one small request that takes the whole process down or hangs it (abort, stack overflow, unbounded allocation from a length field, a blocked runtime thread that fails `/health`), before or after authentication. Memory corruption or a process crash that needs attacker-controlled content in an operator-configured source. Infrastructure details (host names, paths, connection strings without their credentials) in errors returned to clients. A bypass of request-body or rate limits.
- **Low**: missing defense in depth with no demonstrated path to the above.

A panic that fails one request and leaves the process serving is a bug, not a vulnerability; report it only if it can be turned into one of the above. Rate a finding by what holds in a release build: debug assertions and overflow checks are off there.

## Anything to leave alone

- Anything that needs the operator's position: editing the Spicepod, flags, environment, secret stores or files on the host.
- The defaults and accepted risks the full threat model already records: a runtime with no `runtime.auth` serves anonymous callers on most routes (`/v1/tools` and `/v1/mcp` answer `401` until `runtime.auth` is configured, so reaching them anonymously is a finding); mTLS `request` mode admits callers without a certificate (threat 75; `required` is the mode that enforces); anonymous usage telemetry is on in the default build; `--allow-insecure-connections` turns cluster mTLS off for development; the metrics listener, when enabled, has no runtime auth.
- Features that do what they say once the operator turns them on: URL tables, HTTP and WASM functions, write access for the SQL tool, read-write and `read_write_create` access modes.
- Resource use by valid but expensive SQL (large joins, cross products, huge results). That is ordinary database behaviour, bounded by `runtime.query.memory_limit` and infrastructure limits.
- Vulnerabilities in dependencies that Spice does not reach. Forks under `github.com/spiceai` (DataFusion, arrow-rs and others, pinned in `Cargo.toml`) are in scope where `spiced` reaches the code.
- Hosted services (Spice Cloud, `telemetry.spiceai.io`, model providers) and Spice.ai Enterprise are not part of this repository.
