# spicescript

`testoperator script` runs scenario scripts against a prebuilt `spiced`; this crate
is the library behind it. A script is a YAML file that:
1. starts the sources the scenario needs (PostgreSQL, MySQL, ClickHouse, an
   object store, any Docker image, a mock HTTP server);
2. starts `spiced` on a spicepod;
3. changes things while it runs: source writes, restarts, kills, upgrades,
   refreshes, outages;
4. checks every answer against an oracle that shares no code with Spice.

The scripts live in `test/spicescript/`; see its README for their layout.

## Approach

- **End to end.** Every script drives the shipped `spiced` binary the way a user
  does: SQL over Flight and HTTP, the `spice` CLI, signals, spicepod edits. So
  it exercises what only exists in the binary — the linked crates and
  features, wrappers in their real order, spicepod parsing and defaults,
  startup, readiness and shutdown.
- **Differential.** Answers are checked against an independent oracle:
  - the source itself (the same SQL sent straight to PostgreSQL, MySQL,
    ClickHouse or DuckDB);
  - another engine reading the same rows;
  - a literal answer;
  - Spice's own earlier answer.

  Every variant and every binary in a run must also agree with the others.
- **No rebuild to change a test.** Scripts are data. Changing a scenario
  means editing YAML; the runner and `spiced` are built once.
- **Exact and non-vacuous.** Rows are compared as a multiset (in order under
  `ORDER BY … LIMIT`). Two empty answers fail unless the script says empty is
  the point. Scripts check that the path under test ran (a plan fragment, a
  metric, a log line), not just that nothing failed.
- **Deterministic.** Generated data is seeded, waits poll a condition with a
  bound (`eventually`, `wait-metric`) rather than sleeping, and every instance
  gets its own database so instances never see each other's writes.

## Running

```bash
cargo build -p testoperator
# Every script in a directory, against the installed spiced (~/.spice/bin/spiced):
target/debug/testoperator script test/spicescript
# The whole suite, eight spiced processes at a time:
target/debug/testoperator script --jobs 8 --spiced trunk=target/release/spiced test/spicescript
# One script, against two builds; they must agree:
target/debug/testoperator script --jobs 4 \
  --spiced release=$HOME/.spice/bin/spiced --spiced dev=target/release/spiced \
  test/spicescript/postgres-cdc-parity.yaml
# Upgrade scripts start on the release their `from:` names, downloaded once, and move
# to the build under test at each `upgrade` step; --from replaces that release:
target/debug/testoperator script --spiced dev=target/release/spiced test/spicescript/cayenne-upgrade.yaml
target/debug/testoperator script --from $HOME/.spice/bin/spiced \
  --spiced dev=target/release/spiced test/spicescript/cayenne-upgrade.yaml
# Every instance as a scheduler with one executor, over node mTLS:
target/debug/testoperator script --cluster test/spicescript/query-coverage.yaml
# Known-failing scripts of one group, without waiting out every limit:
target/debug/testoperator script --max-wait 20s test/spicescript/known-failing/clickhouse
# One matrix combination and one variant of a script:
target/debug/testoperator script --matrix src=clickhouse --variant cayenne test/spicescript/full-refresh-chaos.yaml
# Parse only:
target/debug/testoperator script --check test/spicescript
```

Docker must be running. The `aws` CLI is needed for object-store sources, and
`duckdb` for Iceberg sources and `dbgen`. `duckdb` and `ducklake` sources
fetch the DuckDB release they use into `~/.cache/spicescript/` (see
**DuckDB releases** below).

Every container a script starts, a source's or an executor's, runs from an
image pinned in `test/container_images.json`: it is pulled and run as
`registry/repository:tag@sha256:<digest>`, with the digest recorded for that
tag, so a tag that moves cannot change what a run starts. An image the file
does not pin is refused before Docker is asked for it, here as in CI; record
one with `.github/scripts/pin_container_images.py --write <image>`.

Under a rootless Docker daemon, every running container holds one kernel key
charged to the daemon's uid. That uid's quota (`kernel.keys.maxkeys` and
`kernel.keys.maxbytes`, 200 keys and 20000 bytes by default) is shared with
everything else running as it on the host, and when it is full runc refuses
to start a container ("unable to join session keyring … disk quota
exceeded"). On Linux the runner reads the quota from `/proc/key-users`. Before
a matrix combination takes its `--jobs` slots, it reserves room for every
container it starts (its sources, and its executors when they run in
containers), so it never holds slots while it waits for room. Every container
start also waits for room, and a start refused for the quota is retried. A
wait is reported in the script's output. After 15 minutes without room the
script fails, naming the quota and the fix; time spent waiting on room that
this run's other combinations have reserved does not count toward that.

| Option | Meaning |
| --- | --- |
| `<SCRIPTS>…` | Script files, or directories of `*.yaml` scripts (not their subdirectories, except that `known-failing/` includes its group directories). |
| `--spiced [NAME=]PATH` | A `spiced` to test; repeat it to run every script on several binaries, which must give identical answers. Default: `~/.spice/bin/spiced`. |
| `--from PATH` | Start every instance on this binary instead of the release its script's `from:` names (see [Upgrades](#upgrades)); each `upgrade` step moves it to the binary under test, over the same data. Combine it with `--matrix from=…` to run one base version. |
| `--from-release FROM=VERSION` | Start the runs whose `from:` is `FROM` (such as `2.3.x`) on release `VERSION` (such as `2.3.2`) instead of the one it resolves to (see [Upgrades](#upgrades)). Repeat it for several. |
| `--cluster` | Run every instance as a scheduler plus one executor over node mTLS. Scripts that can't run distributed (memory-mode Cayenne, DuckDB or SQLite accelerations) are skipped, as are instances whose `spiced-args` choose a `--role` other than `server`, such as `sidecar`; a `--role server` gives way to the scheduler role. |
| `--executor-image IMAGE` | The image a script's `cluster: { containers: true }` runs each executor in, with the `spiced` under test mounted in (default `ubuntu:26.04`; also `SPICESCRIPT_EXECUTOR_IMAGE`). The default has only the base libraries a Linux `spiced` built with the default features needs; a build that links more, such as unixODBC with the `odbc` feature, needs an image that has them, or every executor exits at start with `error while loading shared libraries`. A local image is used as is; another is pulled. |
| `--jobs N` | Run up to N `spiced` processes at once (default 1). Every instance of every matrix combination is a job of its own, taking a slot per process, executors and sidecar included, and freeing it when it finishes. A combination that stops and starts a source its instances share, or whose variants work together (`run-variants: side-by-side`), runs its instances a step at a time as one job; a script with `defaults.exclusive` runs alone. Scripts ask for slots longest first, from recorded durations. Each script's output is printed when it finishes, with progress lines and the slowest scripts at the end. |
| `--only-tag TAG` | Select only scripts with any of these tags (see [`tags:`](#scripts)); repeat for several. Applies to explicit files too, before `--partition`. |
| `--exclude-tag TAG` | Exclude scripts with any of these tags, and variants tagged with them (see [variants](#instances-variants-and-the-matrix)); repeat for several. Exclusion wins over `--only-tag`. Tag flags print the selected and total counts; selecting zero scripts is an error, but an empty partition share is allowed. |
| `--runs-per-script N` | Run each selected script N times (default 1, at least 1), with fresh sources, namespaces, ports and work directories. Repetitions share the `--jobs` budget; exclusive scripts still run alone. Matrix combinations and selected variants run normally within each repetition, including comparisons and side-by-side execution. `--partition` selects scripts before repeating them. For N > 1, output identifies every repetition and ends with per-script pass rates and failure groups (including expected failures); pass rates and exit status use the expected-failures ledger independently for each repetition. `--log-capture` keeps each failing repetition separately, and `--results` adds repetition indices and script summaries. Cannot combine N > 1 with `--record-durations` or `--record-failures`, which would overwrite recordings. |
| `--partition I/N` | Run only share I of N (1-based), for splitting a suite across CI jobs. Scripts go longest first, by recorded duration, to the share with the least work so far, so every job computes the same split and the shares take about as long. |
| `--record-durations` | Write each script's run time, in whole seconds, to its `duration:` line. A script without a recorded duration is refused unless this is set, so a new script gets one when it's added. Record from a `--jobs 1` run. CI shards by these times, so refresh them from CI's own runs with `python3 test/spicescript/update_durations.py`, which writes each script's median over the newest merge-queue and `trunk_tests.yml` runs. |
| `--max-wait DURATION` | Cap every check's wait (`eventually`, refreshes) at this length. For known-failing scripts, which otherwise wait out every limit. Readiness after `start`, `restart` and `upgrade` keeps its own limit (`ready-timeout`, default 3 min): it is setup, and capping it only fails a start that is slow on a loaded host. |
| `--matrix KEY=VALUE` | Choose which **runs** happen: only the matrix combinations with this value of a key under `matrix:` (as `${matrix.KEY}` prints it), such as `src=clickhouse`; repeat a key for several values. Scripts without the key or any of the values are skipped. Expected failures of the combinations left out are neither required to fail nor dropped by `--record-failures`. |
| `--variant NAME` | Choose which **instances** start in each run: only this name under `variants:`, such as `cayenne`; repeat it for several. Scripts with none of them are skipped. Expected failures of the variants left out, and of comparisons between variants (the run compares a different set), are neither required to fail nor dropped by `--record-failures`. Neither option combines with `--record-durations`. |
| `--work-dir DIR` | Where instances keep their spicepods, data and `spiced.log` (default `target/spicescript`). |
| `--cell-width CHARS` | The widest a value is drawn in a mismatch report's tables (default 40): a longer one keeps its start and end around `…`. The report's first line still names the first mismatched value in full. `0` draws every value whole, for when you need the whole of a large value. |
| `--log-capture DIR` | Leave each script with a failure's logs in `DIR/<script>/` (see **Logs and cleanup** below). CI uploads it from a failed shard as `spicescript-logs-<n>`. |
| `--results PATH` | Write every script's outcome to this JSON file, passes included: its file, `outcome` (`passed`, or `failed` when anything failed other than as the ledger expects), run time, checks passed, every failed check with its `ledger` status (`expected`, `changed`, `new`, or `recorded` under `--record-failures`), the ledger entries that no longer fail, the problems and notes the run prints, and under `timings` every timed step that passed (`times:` steps, `stop-background`, `load`) with each latency it measured (`samples_ms`, in order), so separate runs can be pooled for a percentile one run has too few samples for. The file is rewritten as each script finishes, so an interrupted run leaves the scripts it finished; `complete` is set once the run reaches the end. CI uploads it from every shard as `spicescript-results-<n>`. |
| `--keep` | Leave source containers running after the run, for debugging. |
| `--spice-cli PATH` | The `spice` CLI that `spice` steps run. |
| `--record-failures` | Rewrite each run script's entries in its directory's `recordings/expected-failures.json` with the failures this run saw (see [Expected failures](#expected-failures)). |
| `--duckdb-version VERSION` | The DuckDB release `duckdb` and `ducklake` sources use when their spec names no `version` (also `SPICESCRIPT_DUCKDB_VERSION`); defaults to the newest in `test/duckdb_versions.json`. A release that file lists under `below_minimum` is refused. `--record-failures` refuses any other, since the ledger is recorded at the default. |
| `--require-all-env` | Fail the run when a selected script is not run because a variable its `requires-env` names is unset. Without it such a script is listed as not run (in the output and under `not_run` in `--results`), never counted as passed, and does not change the exit status. For CI jobs meant to hold every credential. |
| `--check` | Parse every script, including its corpora, and stop. Also fails on an `avoid:` whose defect no longer fails anywhere. |

**Logs and cleanup.** Each failure prints the step, what was expected and what
was seen, and the instance's `spiced.log` path. With
`--log-capture DIR`, every script with a failure, expected or not, also
leaves its logs in a directory of its own:

```text
DIR/<script>/script.yaml                  the script as run
DIR/<script>/output.txt                   what the run printed for it
DIR/<script>/[<combination>/]<source>.log each source container's output
DIR/<script>/[<combination>/]<instance>/  its spiced.log (executors' and sidecar's too), spicepod, slt and random-query reports
```

`<combination>` is the matrix combination (`src_postgres`), for a script with
a matrix; combinations whose values differ only in case or punctuation also
get their position in the matrix (`k_a_b-1`, `k_a_b-2`). A container that fails to start or become healthy puts its last lines
of output in the error either way. Processes a script starts inside a container
(Debezium Server under `source-exec`) write to the container's output,
`/proc/1/fd/1`, so its log has them too.

A run removes the containers, networks and `spiced` processes it started,
including after SIGINT or SIGTERM and after a failed or interrupted start. A
runner killed with SIGKILL can't clean up, so the next run reaps what dead
runners left: `spiced` processes recorded in `spiced.pid`, and containers and
networks named after the dead runner's pid.

## Scripts

```yaml
name: orders-cdc
duration: 95s                        # recorded run time (--record-durations); CI shards by it
tags: [long]
description: >
  What the script shows, in a sentence or two.
sources:
  src: { kind: postgres }            # started in Docker; version from test/source_versions.json
matrix:                              # every combination is a separate run: ${matrix.mode}
  mode: [file, memory]
variants:                            # instances that must give identical answers
  federated: { datasets: { '*': { acceleration: null } } }
  cayenne: {}
  duckdb: duckdb-file                # a shared variant from variants.yaml: DuckDB, file mode
spicepod:                            # the spicepod, as YAML
  version: v1
  kind: Spicepod
  name: orders-cdc
  datasets:
    - from: postgres:public.orders
      name: orders
      params: ${sources.src.params}  # a whole-value placeholder takes the mapping
      acceleration: { enabled: true, engine: cayenne, mode: '${matrix.mode}', refresh_mode: changes }
defaults:
  expect: { oracle: src }            # every query is checked against the source
steps:
  - source-exec: { src: "CREATE TABLE orders (...); INSERT INTO orders ..." }
  - start: {}
  - query: SELECT * FROM orders
    eventually: 60s
```

`requires-env:` lists the environment variables a script needs, such as a
provider's credentials (`requires-env: [SPICE_OPENAI_API_KEY]`). When any is
unset or empty the script is not run: the run prints `not run: <script>
(<file>): <VARIABLES> unset` before it starts and again beside the totals, and
`--results` lists it under `not_run`, apart from the scripts that ran. A
developer can run `live/` with one provider's key and see the rest listed;
`--require-all-env` turns any not-run script into a failure, as the trunk
`spicescript: live` job runs.

`tags:` is optional. `long` means the script is too slow for the
run before every merge, for what it catches there, so the merge queue skips it
(`--exclude-tag long`) and it runs after merge, on trunk, in
`trunk_tests.yml`. A script without it runs before every merge. Leave a new
script untagged unless it is slow; tag it `long` when its CI time is high and
its failure history low. A PR that edits a `long` script runs it in the merge
queue too; a PR that only changes its `tags:` line does not. `macos-smoke`
also runs the script against the macOS build, in E2E Test CI's `spicescript:
macOS smoke` job (`--only-tag macos-smoke`); those runners have no Docker, so
every source of such a script must be `files`, `mock-http` or `duckdb` (which
run on the host), and the parser refuses any other. Keep that set small: it is
the macOS coverage of what differs by platform (file-mode acceleration on its
filesystem, loading the host's DuckDB library, the CLI, the protocols), not a
second copy of the suite. `manual` marks a `live/` script that needs a
resource CI starts only on request because it costs money while it runs (the
Databricks Spark Connect cluster): the scheduled `spicescript: live` job runs
`--exclude-tag manual`, and `gh workflow run trunk_tests.yml -f manual_live=true`
starts the resource and runs those scripts too. Write the list on
one line with plain names (`tags: [long]`), since CI selects those scripts by
that line; a block list, a list over several lines, a quoted or escaped name,
and unknown or duplicate tags are rejected.

`duration:` is the script's run time in whole seconds, every combination
included (`duration: 95s`). `--partition` deals scripts to CI shards by it and
`--jobs` starts the longest first. The runner writes it (`--record-durations`)
and `test/spicescript/update_durations.py` refreshes it from CI, so it stays
one line after `name:` in that form. A PR that only changes it does not count
as changing the script.

### Sources

| Kind | What it is |
| --- | --- |
| `postgres`, `mysql`, `clickhouse` | A database in Docker. Each instance gets its own database inside it. `${sources.<name>.params}` holds the connector parameters. A run's `mysql` sources share a Docker network, where `${sources.<name>.peer_host}` and `${sources.<name>.peer_port}` reach one from another, so one can replicate from another. |
| `kafka` | Redpanda (`v26.1.6`), with a topic prefix per instance. Tables are `<namespace>_<table>`, created with three partitions on first write. Connector params include bootstrap servers and PLAINTEXT security. |
| `mongodb` | MongoDB (`9.0`) single-node replica set, with a database per instance. Connector params include its connection string. |
| `dynamodb` | LocalStack (`4.9`), with a table-name prefix per instance. Tables are `<namespace>_<table>`, created on first write with a numeric or string HASH key and `NEW_AND_OLD_IMAGES` streams. Connector params include endpoint, region and test credentials. |
| `rustfs` | An S3-compatible store with conditional writes, with a bucket per instance, managed with the `aws` CLI. `${sources.<name>.params}` holds the `s3_*` parameters. `.bucket`, `.endpoint`, `.key` and `.secret` serve other uses, such as a Cayenne data tier or a state location. `.shared_bucket` is one bucket every instance shares, for two variants that act as replicas over one state location. `latency: 20ms` puts a toxiproxy in front of the store that delays every response by that long; `.endpoint` and `.params` then go through it, while the harness's own requests (`assert-objects`) go to the store directly, as does `.direct_endpoint`. `.fault_endpoint` reaches the store through a proxy that forwards every request until `fail-writes` names objects to fail (see `source-exec`). `source-exec` lines `proxy-disable` and `proxy-enable` cut every connection through the toxiproxy and refuse new ones, then allow them again, so an instance given `.endpoint` loses the store while one given `.direct_endpoint` keeps it. `latency: s3-standard` puts an Envoy there instead that delays each request as S3 Standard does: GET and HEAD by 10-30 ms, every other method (PUT, conditional PUT, POST, DELETE) by 40-80 ms. Every delay is inside those ranges, with no tail, so the profile models typical S3 latency, not its worst case; it cannot cut connections. The Envoy writes one JSON line per request to its stdout (the proxy container's log: `t` start time in seconds, `m` method, `p` path, `r` Range, `c` status, `in` and `out` bytes, `d` duration in ms), flushed every second, so the last second of requests can be missing when the container stops. |
| `files` | A directory per instance (`${sources.<name>.path}`) holding generated Parquet or CSV part files and literal text fixtures written by `source-exec`. |
| `iceberg` | An Iceberg REST catalog over rustfs. `source-exec` and oracle queries run through the `duckdb` CLI attached to the catalog, so a script writes Iceberg with plain SQL and checks Spice against DuckDB reading the same tables. `stop-source`, `start-source`, `pause-source` and `unpause-source` act on the S3 store while the REST catalog stays running. |
| `sqlite` | A SQLite file per instance, seeded with `source-exec` and queried by the independent `sqlite3` CLI (`-json`, SQLite 3.35+). Install `adbc-driver-sqlite` and set `SPICESCRIPT_SQLITE_DRIVER` to its shared library. `.path` is the file and `.params` / `.adbc_params` hold the SQLite ADBC parameters. The oracle encodes values positionally with SQLite `typeof()` and `hex()`, preserving duplicate aliases, embedded NULs and BLOB bytes. |
| `duckdb` | A DuckDB file per instance, written before `start` or while Spice is stopped. `${sources.<name>.params}` holds `duckdb_open`; `.path` is the file path and `.adbc_params` holds the DuckDB ADBC parameters. CLI and library are one DuckDB release (see **DuckDB releases**). |
| `ducklake` | A DuckLake lake with its catalog in PostgreSQL, written with the CLI of one DuckDB release (see **DuckDB releases**). `version` is that release; the catalog runs the default PostgreSQL image. |
| `docker` | Any image: `image`, `ports`, `env` (`${port.N}` is the host port of container port N), `command`, and `ready` (a shell command that succeeds once the container is ready). `source-exec` runs a shell command inside it and `source-query` returns the lines it prints. `host-network: true` lets the container reach `spiced` and the other sources on the host: on Linux it shares the host's network, elsewhere Docker routes to the host, and `${sources.<name>.host_from_container}` is the host's address from inside the container either way. Its `ports` are then free host ports, probed on every interface when the container shares the host network: elsewhere each is published to the container port as usual, while on Linux nothing is published and the container must listen on `${port.N}` itself, so a container that listens on both N and `${port.N}` is reachable at `${sources.<name>.port.N}` on every platform, except from `spiced` under a rootless daemon, whose host network is its own namespace (a container `spiced` must reach stays on the bridge; see `container_ip` below). Useful for services such as Debezium Server. |
| `mock-http` | An HTTP server whose routes the script sets with `source-exec`: `path`, and optionally `method`, `query`, `headers-match`, `status`, `headers`, `body`, `delay-ms`, `times`, `repeat` (the body is `body` that many times over, with any `{i}` in it replaced by each copy's index, so the copies differ as real records do) and `encoding: gzip` or `encoding: zstd` (the body is sent compressed, gzip at its best level or zstd at level 3, with `Content-Encoding`, for a response small on the wire that decodes to many times its size); `reset` removes them all. `source-query` reads what it received: `count <path>`, `log <path>`, `header <path> <name>`, and `json <path> <pointer>`: per request, the values a JSON Pointer (`*` fans out) reaches in its body, as one JSON array (`[]` when none; no value when the body is not JSON); `json <path> <pointer> last` for the last request only. `${sources.<name>.url}` is the instance's base URL; `.port` and `.prefix` build one that names the server another way (`http://localhost:${sources.api.port}${sources.api.prefix}`). |

`partitionable: true` on a `mysql` source puts only `spiced`'s connector path through an in-process TCP proxy; harness traffic remains direct.
During a partition, the proxy holds bytes in both directions, delays new upstream connections, and loses a source close.
After healing, a client that writes on a connection the source closed gets a TCP RST; a client that does not write stays connected and silent.
The proxy terminates the client TCP connection, so it answers keepalive probes and keepalive cannot detect the lost source close.
It does not model TCP retransmission or backpressure; it holds up to 1 MiB per direction, then stops reading that side until healing.
`stall-source` stops relaying on every open connection for the rest of the run, like a relay that keeps the source side alive but stops delivering; new connections relay normally. `throttle-source` caps the rate of bytes from the source to `spiced`.

**A source shared by every instance.** `shared: true` on a source gives every
instance of a run the same namespace (database) instead of one each, for
instances that act as replicas of one acceleration over one source and so
share its replication slot, binlog or stream. A step that changes the source
runs once per instance it reaches, so give such steps `only:`. A script whose
instances share state (a `shared: true` source, a `rustfs` source's
`.shared_bucket`, or `${instances.<name>.id}`) runs one `--spiced` target at a
time, since every target's instances would join one replica set: compare builds
with one run per build.

**Reaching one source's container from another.** For a source that runs in a
container on Docker's bridge, `${sources.<name>.container_ip}` is that
container's address there: another bridge container reaches the source's own
ports at it (`${sources.lake.container_ip}:9000`), on every daemon, rootless
ones included, without going through the ports published on the host. A
source on the host's network, or sharing another container's, has none.

**DuckDB releases.** `spiced` reads `duckdb:` and `ducklake:` through the
DuckDB library installed on the host, so each `duckdb` or `ducklake` source
writes its data and checks answers with the `duckdb` CLI of one release and
lends `spiced` that release's library. The release is the source's `version`
(which may be a `${matrix.<key>}` placeholder, so a script can run each
release as a combination of its own), else `--duckdb-version`, else the
newest release `test/duckdb_versions.json` lists. `spiced` loads one DuckDB
library, so the `duckdb` and `ducklake` sources of one run must resolve to
the same release; the runner refuses the run before starting any source
otherwise. The CLI and library are downloaded once into `~/.cache/spicescript/duckdb-<version>/`.
Each archive is checked against the SHA-256 `test/duckdb_versions.json` records for it
(`cli_sha256` and `sha256`, by platform) before anything is unpacked from it, and is kept
beside what was taken from it; a later run hashes the kept archive again and takes the
file from it afresh, so a file or archive changed in the cache between runs is never run.
That does not cover a change made while a run is using the file: another job on the same
host, as the same user, can still replace it then. A release or platform with no recorded
checksum is refused. A release older than the minimum Spice accepts, which a script starts
only to show that Spice refuses it, is recorded under `below_minimum` in the same file: it
is checked the same way, and only a source that names it starts it (`--duckdb-version`
refuses it). Download and unpack directories that a killed run left behind are
removed once they are older than four times the longest a download may take.
`SPICESCRIPT_DUCKDB_CLI` (`duckdb` sources), `SPICESCRIPT_DUCKLAKE_DUCKDB`
(`ducklake` sources) and `SPICESCRIPT_DUCKDB_LIBRARY` name local builds
instead.

For `duckdb` and `ducklake` sources, the runner adds the library directory to the
`spiced` process's `LD_LIBRARY_PATH` (Linux) or `DYLD_FALLBACK_LIBRARY_PATH`
(macOS), keeping existing search paths. This lets `duckdb:` load `libduckdb`
by name. Its read-only file connection can coexist with CLI oracle queries.
Direct `adbc:` opens read-write and holds the file lock: check the CLI oracle
before `start` or after `stop`, or mirror the data to another source.

Files and object stores answer no queries themselves, so a script mirrors their
rows into a database to have an oracle (`generate: … mirror: <source>`).

### Instances, variants and the matrix

A script has two axes, and they mean different things:

| | `matrix:` | `variants:` |
| --- | --- | --- |
| What it varies | the setup: a source, a format, a mode | the spicepod: an engine, a refresh mode, a setting |
| What one value gets | a separate **run**, with its own sources and containers | an **instance** (`spiced`) within each run, sharing that run's sources |
| Compared? | no: each run is checked on its own | yes: every variant of a run must give the same answers |
| Placeholder / step filter | `${matrix.<key>}`, `when:` | `${variant.name}`, `only:` / `except:` |
| Ledger `run` / `who` | `name[key=value,…]` | the variant's name |
| Select from the command line | `--matrix KEY=VALUE` | `--variant NAME` |

Use the matrix when the sources themselves differ (PostgreSQL vs MySQL); use
variants when the same sources are read in different ways (Cayenne vs Arrow),
so their answers can be compared with each other.

A run is every `--spiced` binary crossed with every variant, separately for
each matrix combination. Each instance has its own ports, working directory,
`SPICE_INSTANCE_ID`, and its own database inside each source. Writes must
therefore be deterministic (no `now()`, no `random()`): variants are compared
with each other, and each ran the writes separately.

**Variants** are [JSON merge patches](https://www.rfc-editor.org/rfc/rfc7386).
`spicepod:` patches the whole spicepod, and `datasets:` patches datasets by name
(`*` for all), since a merge patch replaces a list wholesale. A variant may also
set `env:` for `spiced`, whose values take the same placeholders, `listen: every-interface` to
bind its HTTP, Flight, metrics and OpenTelemetry listeners to `0.0.0.0` instead of loopback (for
what a listener beyond loopback serves; the runner still reaches it at loopback, and adds no
`runtime.auth`), and `when: { <matrix key>: <value> }` to exist only in some
combinations. A variant may also run differently from the others: `cluster:`
(the shape of `defaults.cluster`) runs its instance as a scheduler with
executors, and `sidecar:` (the shape of the script's; see
[Sidecars](#sidecars)) puts a `spiced` of its own in front of it, so one
script compares a single node with a cluster read through a sidecar. A
step's `cluster:` then matches each instance on its own. `tags: [long]` on a
variant leaves that variant out under `--exclude-tag long` (the merge queue)
while the script's other variants run, and `--only-tag long` runs only the
`long` variants of a script that is not itself `long`; a script with every
variant left out does not run. `manual` works the same way, and `macos-smoke`
selects whole scripts only. A `patch:` or `edit-spicepod`, which has a
variant's shape, cannot set `cluster:`, `sidecar:` or `tags:`. Variants run
in alphabetical order, and the first is the one the others are compared with.

A variant may name a shared variant instead of writing the patch:
`cayenne: cayenne-file`. Shared variants are defined, each as its full patch, in
the `variants.yaml` in the script's directory or the nearest directory above it
([`test/spicescript/variants.yaml`](../../test/spicescript/variants.yaml) for the
suite): `federated` (the spicepod as written), and `cayenne-file` and
`cayenne-memory`, which set `acceleration: { enabled: true, engine: cayenne,
mode }` on every dataset. A name the file does not define
fails `--check`. A variant used by one script only is written in that script.

`$merge: '${…}'` spreads a mapping placeholder into a mapping, with the
mapping's own keys winning: `params: { $merge: '${sources.lake.params}',
file_format: parquet }`.

**Placeholders**: `${sources.<name>.<field>}`, `${matrix.<key>}`,
`${variant.name}`, `${instance.name}`, `${instance.id}` (its `SPICE_INSTANCE_ID`; `${instances.<variant>.id}` names another instance's), `${instance.dir}`, `${instance.port}`
(a free port for the script's own use), `${instance.http_port}` (the port
`spiced` serves HTTP on, for a container that posts to it),
`${instance.flight_port}` (the port it serves Flight on, for a
[sidecar](#sidecars) to read from), `${instance.host_from_container}` (the
host such a container reaches `spiced` at: `host.docker.internal`, or this machine's routable address
when a rootless Docker daemon runs a `host-network` source, since its containers cannot reach this
machine's loopback; `spiced` then serves HTTP on every interface. When the script has a
`host-network` source and this is `host.docker.internal`, which `spiced` refuses as a `Host` unless
it is in its host list or `spiced` requires authentication, `spiced` is given a spicepod that lets it
in on `${instance.http_port}`: `host.docker.internal:<port>` joins `runtime.allowed_hosts` (or the
deprecated `runtime.mcp.allowed_hosts`, when only that is set), or starts it. A spicepod that already
lets it in, or whose `Host` policy a `--set-runtime` override decides, is given as written, and so
is every `spiced` whose `--version` is before 2.5, which has no such policy and refuses
`runtime.allowed_hosts`, whether it is a `--spiced` target or the release `from:` or `--from` names),
`${instance.api_key}` (a read-write API key of the instance's own, for a client the runner cannot
hand the script's key, such as a CDC sink in a container), `${script.dir}`, `${pki.dir}` (this run's node mTLS CA and certificates: `ca.crt`, `scheduler.crt`/`.key`, `executor.crt`/`.key`, generated when the run starts).
Spice's own `${secrets:…}` and `${env:…}` pass through to `spiced`.

When the runner itself binds `spiced` beyond loopback (for a rootless Docker daemon, or in a
bridge container), `spiced` serves a caller without credentials read-only there, so a spicepod
without `runtime.auth` gets one: `${instance.api_key}` as its only, read-write, key, which every
step that names no other key sends. Elsewhere the key is unused, and a spicepod without
`runtime.auth` stays without it. A client in a container must send the key too. Debezium Server
3.1's HTTP sink cannot (a header set with the `InsertHeader` transform arrives JSON-encoded, and
its JWT option sends `Bearer: <token>`), so the scripts that run it (`debezium-direct.yaml`,
`debezium-offset-recovery.yaml`, `feed-chaos.yaml`) start a small relay in the Debezium container
(`ApiKeyRelay.java`, which the container's `command` writes): Debezium posts to the relay on the
container's loopback, and the relay forwards to `spiced` with `X-API-Key` added, as a sidecar
proxy adding a credential would. A request the relay cannot forward is dropped, so Debezium sees
the connection fail, as it would posting to `spiced` directly.

### Steps

| Step | Does |
| --- | --- |
| `start: {}` | Start `spiced` and wait for `/v1/ready` and the Flight port (`ready-timeout:` to change the wait). Fails early if a dataset stays in `Error` while not ready. `{ ready: false }` waits only for HTTP, for datasets expected to fail. `{ wait: false }` waits for nothing, for a `spiced` expected not to serve yet; a later `wait-ready` waits for it. `patch:` (shaped like a variant) changes the spicepod for this and every later start. `exits: <pattern>` expects `spiced` to refuse to start instead: it must exit with a failure, without answering `/health`, and its log must match the pattern; the steps after it run with `spiced` stopped. |
| `stop: {}` | SIGTERM, then SIGKILL after 45 s; fails if the shutdown wasn't clean. |
| `kill-spiced: {}` | SIGKILL; `{ signal: STOP-then-KILL }` freezes it first. |
| `restart: {}` | Stop (or `{ kill: KILL }`) and start again; takes `start`'s options. Prints how long after the start it was ready. |
| `upgrade: {}` | Like `restart`, but starts the binary under test (see [Upgrades](#upgrades)). |
| `downgrade: {}` | Like `restart`, but starts the binary the instance started on, the release `from:` or `--from` names: a rollback after an `upgrade`. |
| `wait-ready: { timeout }` | Wait for `/v1/ready`. |
| `pause-spiced: {}`, `resume-spiced: {}` | Freeze `spiced` where it is (SIGSTOP, or `docker pause` for a container), as a long pause in the process would: it keeps its connections, locks and leases and does nothing until `resume-spiced`. A `stop` lets a paused `spiced` go first; `kill-spiced` kills it where it stopped. `pause-spiced: { while-locked: <path>, timeout }` freezes it at a moment a matching file is locked, by pausing and resuming until an outside lock attempt is refused (2 minutes by default); `while-unlocked: <path>` at a moment none is. The path is absolute and `*` matches within one component. The attempt cannot see who holds the lock, only that it stays held for half a second, so name a file no other process locks for that long. In a cluster this pauses the scheduler. |
| `edit-spicepod: <patch>` | Rewrite the running instance's spicepod (for `--pods-watcher-enabled`). |
| `start-source`, `stop-source`, `pause-source`, `unpause-source: <name>` | Control a source container; it keeps its host port across a stop. On a `rustfs` source with `latency:`, a stop and start take its proxy with it, configured again; a pause freezes the store alone, so connections through the proxy open and get no answer. Each may also be a `load` fault. |
| `partition-source`, `heal-source: <name>` | Partition or restore a `partitionable` source's connector path; see the MySQL source description above. |
| `stall-source: <name>`, `throttle-source: { <name>: <bytes per second> }`, `unthrottle-source: <name>` | Stall the open connections, or cap or uncap the bandwidth, of a `partitionable` source's connector path. |
| `source-exec: { <name>: <sql, list, or { file }> }` | Run statements on a source, in this instance's database. On an object store (`rustfs`), one command per line in the instance's bucket: `delete-first <prefix> <contains>` and `truncate-first <prefix> <contains>` delete, or keep the first half of, the first key in key order under the prefix that contains the text (add `shared` after the arguments to make `delete-first` use the shared bucket); `copy <from-prefix> <to-prefix>` copies every object under a prefix, and `delete-prefix <prefix>` deletes them. `replicate <from-prefix> <to-prefix> [exclude=<substring>]…` runs one synchronous pass between two disjoint prefixes in the shared bucket. It copies missing objects and objects with different ETags, and deletes destination-only objects. An excluded substring protects matching relative keys from copies and deletes; `proxy-disable` and `proxy-enable` control a `latency:` store's proxy. `fail-writes <contains> <suffix> refused\|lost [after=<count>]` fails, for a `spiced` given `.fault_endpoint`, the objects in the instance's own bucket whose key contains the first text and ends with the second: it forwards the first `<count>` PUTs to them (0 when unset), then answers each PUT and read of them with a 503. `refused` keeps the PUT from the store; `lost` lets the store apply it and loses the response. `clear-fault` ends it, and fails if no PUT had failed that way (for `lost`, one the store applied). `source-query` on an object store answers `lease-holders <bucket> <prefix> [<dataset>,<dataset>...]...`: how many Cayenne write units each instance holds in the state location at that prefix of that bucket (pass `${sources.<name>.shared_bucket}`), one `writes` row per holder, largest first. After the prefix, name each change source's consumer that several datasets share (such as one replication slot) and its datasets as `<consumer>=<dataset>,<dataset>...`, where `<consumer>` is the slug in its lease's file name (`postgres-slot-<slot>`, with `_` as `-`): the consumer's lease is their one unit while one instance holds it and every member's own lease, and otherwise each of those leases counts as a unit, so a split, half-handed or incomplete consumer never looks balanced. |
| `write: { <source>: <sql or list> }` | Execute PostgreSQL DML on the required `mirror: <postgres source>` and apply its row images to the target. `key: <column>` defaults to `id`. |
| `source-query: { <name>: <sql> }` | Ask a source directly and check `expect: { rows }` or `expect: { count }` (an exact number, `'>=N'`, or `'<=N'`). On `rustfs`, `keys-only-in <prefix> <other-prefix> [contains=<substring>] [instance]` returns the sorted relative keys present under the first prefix and absent under the second. It compares prefixes in the shared bucket by default. Add `instance` to compare prefixes in the instance's own bucket. Swap the prefixes to check the reverse direction. |
| `generate: { <source>: <table spec> }` | Create a table of seeded generated rows (see below); `mirror: <source>` loads the same rows into a database. |
| `dbgen: { scale, into: [<source>…] }` | Load TPC-H, generated with the `duckdb` CLI and cached. |
| `query: <sql>` | Run SQL over Flight and check the answer (see Checking answers). |
| `spice-exec: <sql>` | Run a statement through `/v1/sql` (accepts `BEGIN; …; COMMIT;`); `expect-error`. `times: n` runs it n times in a row, `${i}` in it the run's number from 1, and prints the [latency](#latency). |
| `flight-put: { dataset, rows \| from-source }` | Write rows with Flight `DoPut`; `times: n` repeats it. `dataset` takes placeholders, for a catalog's table (`ice.${sources.ice.namespace}.t`). |
| `flight-exec: <sql>` | Flight SQL `ExecuteUpdate`; `count: n` affected rows. `times: n` as for `spice-exec`, with `count` checked on each run. |
| `http: { path, method, query, headers, body, body-hex, api-key }` | One request; `query:` maps URL parameters, which are encoded and appended to `path`. `body-hex:` gives a body that is not text (protobuf, for one) as hexadecimal digits, two per byte, with white space allowed between them; it is sent as it is, with no placeholder expanded, in place of `body:`. `expect: { status, headers, headers-match, lacks-headers, body-contains, body-matches, body-lacks, body-hex, json }`; an expected header holds when a value of it contains the text given (placeholders expanded), so `''` requires only that it is sent; `headers-match: { <name>: <pattern> }` requires a value matching the pattern (`'^1$'` for an exact value); `body-hex` requires the body to be exactly the bytes given, as hexadecimal digits like the request's `body-hex`, for a body that is not text: the other body checks read a byte that is not text as U+FFFD, whichever byte it is. The body is the response's content, so a response sent with `Content-Encoding: gzip` is checked as the bytes it inflates to; `json` checks the body as JSON (see [JSON responses](#json-responses)). `expect: { refused: true }` requires that nothing accepts the connection. `capture: { <name>: <JSON Pointer> }` keeps one value of the JSON body, once the expectations hold, for later steps to use as `${captured.<name>}` in a path, query, header or body: `capture: { id: /queries/0/query_id }`, then `path: '/v1/queries/${captured.id}/cancel'`. `background: <id>` sends the request once and goes on without waiting for the response, so later steps can act while it is outstanding (kill the instance it waits on, for one); `stop-background: <id>` then waits for the response (up to 10 min) and checks `expect` (no `eventually`, `consistently`, `refused` or `capture`). |
| `spice: [args…]` | Run the `spice` CLI against the instance, in the instance's directory (so `spice dataset configure` edits its `spicepod.yaml`); `input` is written to its standard input, for an interactive command's prompts; `output-contains`, `expect-error`. A spicepod the command changes becomes that of the tier the step reaches (the upstream's, or the sidecar's on `on: sidecar`), so a later `start` or `restart` keeps the change. |
| `refresh: <dataset>` | Trigger a refresh and wait for it to finish; `expect-error`; `wait: false` only triggers it. `times: n` refreshes n times in a row and prints the [latency](#latency) of each, from the trigger until it is seen finished (polled every 10 ms); `drive: { <source>: <sql> }` beside it runs a statement on the source before each, untimed, `${i}` in it the refresh's number, so each refresh has new rows to load. |
| `explain: <sql>` | `EXPLAIN` (`analyze: true`), requiring `contains:` fragments or the absence of `omits:` ones; `eventually`/`consistently` retry the check, for a plan that changes as background work finishes. |
| `assert-status: { dataset, status, message-contains, ready, has, lacks, fields }` | Check a dataset's status from `/v1/datasets`; `fields: { writer: '${instances.a.id}' }` requires fields to equal these strings. |
| `assert-log: { contains, lacks, count, clean, allow, executors, executor }` | Check the instance's `spiced.log` with regular expressions; `count: { <pattern>: N \| '>=N' }`. `executors: true` also checks each cluster executor's log, every one of which must pass the same checks (on a cluster the instance's own log is the scheduler's). `executors: sum` checks the executors' logs taken together instead, so a `count` counts the matching lines of all of them. `executor: <executor>` checks one executor's log instead (see [Executors](#executors)). |
| `assert-files: { contains, lacks, lacks-dirs, unchanged-since }` | Check files under the instance's directory, by path relative to it (files only, not empty directories); `lacks-dirs` checks directories, empty ones included, as `<path>/`; `unchanged-since: <id>` requires every file a `mark-files: <id>` recorded to still be there with the same contents (files added since are allowed). |
| `wipe-instance-dir: { keep }` | Delete everything `spiced` wrote in the instance's directory (`.spice/`, data and metastore files), as if the instance had lost its disk, keeping the spicepod, `spiced.log` and the `keep` paths (relative to the directory, such as a local state location). Refused while `spiced` or an executor runs; put `stop` or `kill-spiced` before it. |
| `assert-objects: { source, prefix, contains, min, max, last-max-bytes }` | Require objects under a prefix of an object store or files source; `contains` counts only keys containing that text. `min` defaults to 1, or to 0 when `max` is given (`max: 0` requires none). `last-max-bytes` also requires the last matching key in key order to be at most that many bytes: the newest of objects named by a zero-padded number, such as a Cayenne log's `checkpoints/<commit>`. |
| `sample-objects: { source, prefix, contains, every, for, max-objects, max-bytes }` | Sample the count and total bytes of the objects under a prefix every `every` for `for` (at least six samples), as a series printed with the step. Fails when a sample is over `max-objects` or `max-bytes`, or when the series trends upward: the peak of its last third is more than a quarter (and at least one) above the peak of its middle third. Pair it with a `background` writer for a fixed-rate run. |
| `mark-metrics: <id>` | Keep a `/metrics` scrape for a later `wait-metric … since:`. `spiced` allows 1,200 scrapes a minute, and `wait-metric` scrapes every 50 ms. A scrape `spiced` refuses (`429`) waits out `Retry-After` and scrapes again, for up to 90 s, even past a shorter `timeout:`; any other failure status fails the step rather than reading as a scrape with no series. |
| `mark-files: <id>` or `{ id, matching }` | Record the size and contents of every file under the instance's directory (but `spicepod.yaml` and `spiced.log`), or of those whose relative path matches a `matching` pattern, for a later `assert-files: { unchanged-since: <id> }`. Fails when it records nothing. |
| `wait-metric: { name, labels, executor, above \| below \| increases \| increased-by \| increased-at-most \| absent, since, timeout, drive }` | Wait for a series to meet a condition. `increases: true` waits for the series to rise above its value at `mark-metrics: since`, an absent series there counting as 0 (or above its value when the step started); `increased-by: n` waits for a rise of exactly `n` since `mark-metrics: since` (or since the step started); `increased-at-most: n` checks once that the series rose by at most `n` since its required `since` mark, an absent series counting as 0 at either end; `absent: true` waits until no matching series is published. Rise conditions print the rise beside the value (`reads = 14 (+4 since \`mark-metrics: before\`)`). `drive` writes new data each round while waiting, for conditions (such as a compaction) that need new data rather than time; `increased-at-most` takes none. `executor: <executor>` reads only that cluster executor's series from the scheduler's `/metrics?scope=cluster`, which labels them with the executor's `SPICE_INSTANCE_ID` as `node_id` and with `node_role: executor` (see [Executors](#executors)); its `since` mark must be taken on that instance after its executors started (`mark-metrics` then also records the cluster scrape). |
| `background: { id, query \| source-exec \| lag \| otlp-logs \| otlp-metrics, concurrency, every, expect, measure }` | Loop a query or a source write until `stop-background: <id>`. `otlp-logs: { exports, records }` instead sends `exports` OTLP/HTTP log exports (JSON, to `/v1/logs`) of `records` records each, shared out among the `concurrency` loops; each record's body is `<variant>/<id>/<export>/<record>`, unique in the script. Its `stop-background` waits for all of them (up to 10 min) instead of stopping them, and fails on any export not accepted unless `allow` or `known` matches its error (a `known` match still fails the step, with the known-failure message), so without them a passing one means the instance acknowledged exactly `exports` x `records` records. It then sets `${captured.<id>_acked_records}` (records acknowledged) and `${captured.<id>_acked_exports}` (the acknowledged exports' numbers, comma-separated, `-1` for none) for later checks. `otlp-metrics: { exports, points }` sends OTLP/HTTP metric exports (JSON, to `/v1/metrics`) the same way, each one gauge named `<variant>/<id>/<export>` with `points` data points numbered by their `point` attribute, and sets `${captured.<id>_acked_points}` instead of `_acked_records`. `expect: { column: value }` is an invariant every answer must keep. `measure: <column>` (or `{ column, below }`) samples a numeric column of every answer of a `query`; `stop-background` prints the samples' count, P99, P99.9 (each `n/a` below 1,000 and 10,000 samples, as for latencies) and maximum, and fails when one reached `below`. `${round}` counts iterations, and `${now_us}` is the host's time in microseconds as each starts, for a writer to stamp rows with. `lag: <sql>` polls Spice every `every` for [change lag](#change-lag). |
| `stop-background: { id, allow, known, expect-samples, writer }` | For an `http` step's `background`, wait for its response and check it. Otherwise stop it; fails on any error not matching `allow`. `known` patterns name a known defect, for a known-failing script: an error matching one is set aside like an allowed one, so any other error still fails the step first, and when there is no other, the step fails once with `<n> of <m> iterations failed with the known failure; first: …`, which its ledger entry records. Prints the iteration count, the [latency](#latency) of every iteration and the commonest allowed errors. For a `lag` sampler, `expect-samples: { <source>: <sql> }` is the number of changes it must have sampled, and `writer: <id>` a background stopped before it whose iteration latencies it prints. |
| `load: { queries \| corpus, clients, duration \| count, expect, faults, recover-within, … }` | Queries from many clients at once, every answer checked, with faults applied while they run (see [Load](#load)). |
| `kill-executor: <executor>`, `start-executors: {}`, `add-executor: {}` | Cluster: kill an executor, restart the stopped ones, or start a spare (`defaults.cluster.spare`). |
| `pause-executor: <executor>`, `resume-executors: {}` | Cluster: freeze an executor where it is (SIGSTOP, or `docker pause` for a container), as a long pause in the process would: it keeps its connections and leases and does nothing until `resume-executors` lets every paused executor run again. A `kill-executor`, `stop` or the run's end lets a paused executor go first. |
| `wait-writer: { dataset, not, timeout }` | Cluster, object-native metastore: wait (2 minutes by default) until a running executor that is not paused holds the dataset's writer lease and, with `not: <executor>`, is not that one. |
| `corpus: <file.sql>` | One `query` per statement in the file (see Corpora). |
| `slt-setup` / `slt: { file, source }` | Run a sqllogictest file: statements on the source, then its queries through Spice against the recorded answers. |
| `tlp: { table, seed, queries, depth, aggregate, oracle, avoid }` | Ternary logic partitioning over random predicates. |
| `random-queries: { tables, joins, seed, queries, depth, oracle, protocols, avoid }` | Random nested-subquery queries checked against an oracle or across protocols. |
| `sleep: 5s` | Wait; prefer `eventually`, `consistently` and `drive`. |

Any step takes `only: <variant>` or `except: <variant>` (or a list),
`when: { <matrix key>: <value> }`, and `cluster: true` (only when the
instance runs as a cluster: `--cluster`, `defaults.cluster` or
`defaults.executor-args`) or `cluster: false` (only when it does not), so
one script can run in both topologies. With a [sidecar](#sidecars),
`on: sidecar | upstream` chooses which `spiced` the step reaches. A failed
lifecycle step (`start`, `stop`, `restart`, `upgrade`, `kill-spiced`,
`wait-ready`, `wipe-instance-dir`) skips the rest of that instance; any other
failure is a failed check and the script goes on.

`protocols` on `query`, `corpus`, and inside `random-queries` selects the
transports to compare: `flight`, `flightsql`, and `http` (`/v1/sql`, JSON).
Existing queries retain their current path; random queries default to `[flight]`.
Without a random-query `oracle`, select at least two distinct protocols,
including `flight` or `flightsql` to supply the Arrow result schema. HTTP JSON
requires unique result column names. Queries must be deterministic and read
unchanging data. Every selected transport must succeed and return the same
rows, including duplicates and NULLs; empty results are also compared.
An optional random-query `oracle` additionally checks those results against a source.
Explicit protocol comparisons check values exactly after normalizing unordered
rows and signed zero. The protocol fixture uses one execution core to keep
floating aggregate evaluation stable between independent requests. Flight SQL checks the advertised schema against every
stream, including decimal precision/scale, nullability, and metadata. HTTP is
decoded from its raw JSON text using the Arrow schema, retaining decimal digits.
Prepared queries (`parameters` or `flight-session`) support an explicit
`protocols: [flightsql]`; the existing prepared path is retained when omitted.

[`query-protocols.yaml`](../../test/spicescript/query-protocols.yaml) compares
Flight SQL with HTTP using the generated SQL reference corpus and seeded
random queries over local Parquet files. One seed also exercises plain Flight:

```bash
target/debug/testoperator script --spiced target/release/spiced test/spicescript/query-protocols.yaml
```

The [SQL surface generator](../../test/spicescript/corpus/sql_surface.py) maintains
an inventory pinned to a revision of `spiceai/docs`, explicit function arguments,
and the generated [coverage index](../../test/spicescript/corpus/sql-surface-coverage.json).
It includes documented aliases, operators, query clauses, optional argument
forms, and literal-sensitive decimal schema cases. Core scalar cases use typed
literals, columns with NULLs and duplicate rows, and empty inputs. This is
representative surface coverage, not an exhaustive enumeration of SQL programs
or a proof of each function's semantics. Existing oracle suites keep checking
results independently of protocol parity.

```bash
python3 test/spicescript/corpus/sql_surface.py
python3 test/spicescript/corpus/sql_surface.py --check
# Audit against a checkout of the documentation repository:
python3 test/spicescript/corpus/sql_surface.py --check --docs-dir /path/to/docs/website/docs/reference/sql
```

Reproduced failures remain generated and executable in
[`known-failing/sql-protocols`](../../test/spicescript/known-failing/sql-protocols).
Their case identifiers, reasons, documentation revision, source commit and
runtime binary hash are recorded in `corpus/sql-surface-known-failures.json`
and `corpus/sql-surface-known-values.json`. They are not counted as passing
surface coverage. Remove resolved entries and regenerate to return those
cases to the passing suite; the failure ledger also detects when a case stops
failing or changes its symptom.

When the reference changes, refresh its inventory with `--docs-dir ...
--refresh-inventory`, add cases for new entries, and regenerate. CI checks the
generated files and alias parsing without requiring network access. AI,
embeddings, indexed search, prepared statements and writes have separate
fixtures named in the coverage index. The prepared decimal and NULL cases also
run in `sql-schema-protocols.yaml`, and `sql-operator-values.yaml` checks
operator semantics against literal expected answers. They are not counted as deterministic
core protocol cases. `sql-explain-protocols.yaml` exercises documented EXPLAIN
options independently on HTTP and Flight SQL because live plan metrics vary.

ADBC is a client API; its Flight SQL driver uses the Flight SQL protocol.
This scenario exercises Flight SQL directly, rather than an ADBC driver.

### Upgrades

```yaml
name: orders-upgrade
matrix:
  from: [2.3.x, 2.4.x]               # one run per base release: name[from=2.4.x]
from: '${matrix.from}'               # or one release: from: 2.4.x, from: 2.4.0
steps:
  - start: {}                        # on the base release
  - query: SELECT * FROM orders
  - upgrade: {}                      # on the binary under test, over the same data
  - query: SELECT * FROM orders
```

`from:` names the release a script's instances start on, as `X.Y.Z` or `X.Y.x`,
the newest X.Y release with a `spiced` build for this host that
[`.github/release-digests.json`](../../.github/release-digests.json) records.
That file holds the digest of each recorded release's `spiced` archives; only a
reviewed trunk change edits it, and `publish_release.yml` opens that change when
it publishes a release. spicescript downloads each release the selected runs
need (`spiced_<os>_<arch>.tar.gz` from the GitHub release) once into
`~/.cache/spicescript/verified/v<version>/`, and runs it only once the archive
is verified:

- the archive must match the digest the file records;
- a release that publishes `SHA256SUMS` must also be listed in it with the same
  digest, and `SHA256SUMS` and the archive must each carry a build attestation
  from `build_release.yml` on a release branch, for the commit the tag names
  (`gh attestation verify`, so the GitHub CLI must be installed);
- off trunk, outside a job with the full CI roles, an exact release the file
  does not record may run on its `SHA256SUMS` and those attestations alone. A
  GitHub Actions run on trunk, or with `CI_ROLE_FULL=true`, refuses it.

A cached archive is verified again each time, and `spiced` is unpacked from it
into a new directory of the run's own under `RUNNER_TEMP` (or the system
temporary directory), with a random name that only this run creates, readable
by its user alone. spicescript trusts the path to that temporary directory as
it trusts the checkout, so `RUNNER_TEMP` and `TMPDIR` must not be on a path
where other users can rename entries. The directory is removed when the run
ends, on SIGINT or SIGTERM too. A second signal exits at once, or within 2
seconds when a directory is being removed at that moment; if the removal has
not finished by then, part of the directory can remain. A run killed outright
(SIGKILL) always leaves it behind. An older cache,
`~/.cache/spicescript/spiced-<version>/`, is never used. The binary's
`--version` is checked too. The output names the release behind each `from:`,
and each run the release it starts on:

```
from 2.3.x: v2.3.4 (newest recorded), $RUNNER_TEMP/spicescript-<random>/spiced-2.3.4/spiced
from 2.4.x: v2.4.3 (newest recorded), $RUNNER_TEMP/spicescript-<random>/spiced-2.4.3/spiced
== orders-upgrade[from=2.3.x]: …
   from   v2.3.4 (2.3.x)
```

Executors start on the release too, and `upgrade` moves the scheduler and
executors to the binary under test. Because `X.Y.x` follows the recorded
releases, recording a new patch release changes what the same commit upgrades from.

- Without `from:`, instances start on the binary under test and `upgrade` is a
  restart. A `from:` on a script with no `upgrade` step is rejected.
- `--from-release 2.3.x=2.3.2` starts the runs whose `from:` is `2.3.x` on
  v2.3.2 instead; repeat it for several. With `--matrix from=2.3.x` it narrows
  the run to that one base release.
- `--from PATH` starts every instance on that binary instead, whatever the
  script names.
- OSS release builds have only the `release` and `models` features. A release
  asked for another one (acceleration snapshots, for one) starts anyway and
  logs that the feature is in the Enterprise distribution. spicescript fails
  the start on that line, naming the release, rather than letting a later
  check fail for a reason it can't see.

### Sidecars

```yaml
spicepod:                            # the upstream: a server, or with --cluster a scheduler
  datasets:
    - { from: 'postgres:public.orders', name: orders, params: '${sources.src.params}' }
sidecar:
  spicepod:                          # the application's sidecar; omitted, it reads each upstream dataset
    datasets:
      - from: spice.ai:orders
        name: orders
        params: { spiceai_endpoint: 'http://127.0.0.1:${instance.flight_port}' }
  role: sidecar                      # or server
  args: []                           # after --role
  env: {}
  api-key: ~                         # what the runner presents to the sidecar
steps:
  - start: {}                        # the upstream, then the sidecar
  - query: SELECT count(*) AS n FROM orders               # through the sidecar
  - query: SELECT count(*) AS n FROM orders
    on: upstream                                          # straight to the upstream
```

`sidecar:` runs a second `spiced` beside every instance, with `--role sidecar`
and its own spicepod, whose datasets read the instance (the *upstream*).
`role: server` runs it with `--role server` instead: an ordinary runtime in
front of the upstream, whose `spice.ai:` datasets federate each query to it
as SQL over Flight SQL rather than as a Substrait plan. A variant's own
`sidecar:` replaces the script's for that variant, and the rest of this
section holds for it too. Without a `spicepod`, the sidecar reads every
dataset of the upstream's spicepod by the same name, as a `spice.ai:`
dataset presenting the key the upstream requires; it is made once, from the
spicepod the instance starts with, so a dataset a later `patch:` adds is not
in it. A shared variant can then name the sidecar alone (`cluster-flight`
and `cluster-sidecar` in `variants.yaml`). In the sidecar's spicepod,
`${instance.flight_port}` is the port the upstream serves Flight on (the
scheduler's on a cluster), and every other placeholder resolves as in
the upstream's spicepod. The sidecar always runs the binary under test, also
before an `upgrade`, since a release may have no sidecar role. It keeps its
directory, log (`<instance>/sidecar/spiced.log`) and ports across restarts,
and counts as one more process toward `--jobs`.

Steps reach the sidecar, as the application would, except the ones that
start, stop or wait on processes (`start`, `stop`, `kill-spiced`, `restart`,
`upgrade`, `wait-ready`, `kill-executor`, `pause-executor`,
`resume-executors`, `wait-writer`, `start-executors`, `add-executor`,
`edit-spicepod`), which reach the upstream and keep their
meaning there:

| Step | With a sidecar |
| --- | --- |
| `start` | Starts the upstream (and executors), then the sidecar, waiting for each as the step asks. |
| `stop` | Stops the sidecar, then the upstream. |
| `kill-spiced` | Kills the upstream; the sidecar keeps running, as an application's would. |
| `restart`, `upgrade` | Restart the upstream under the running sidecar, then start the sidecar if a `stop` stopped it. |
| `kill-executor`, `pause-executor`, `resume-executors`, `wait-writer`, `start-executors`, `add-executor` | Act on the upstream's executors. |

A query's `sends`, `keeps` and `plan-*` checks read the plan of the
`spiced` the query reaches: through a sidecar, the sidecar's, which sends its
reads to the upstream rather than SQL to a source. Name the variants a
`sends` or `keeps` check is for (`-- sends backend=postgres&default: …`)
when others read through a sidecar. `on: upstream` sends any other step to the upstream instead: a query there is
an oracle for the same query through the sidecar (`id:` on one, `expect: {
same-as }` on the other). `on: sidecar` makes `start`, `stop`, `kill-spiced`,
`restart` and `wait-ready` act on the sidecar alone. A step that reaches no
`spiced` (`source-exec`, `generate`, …) takes no `on:`.

Authentication: the runner presents `defaults.api-key` to the upstream and
`sidecar.api-key` (none by default) to the sidecar. A `spice.ai:` dataset
presents the `spiceai_api_key` its spicepod gives it; an upstream without
auth refuses a key with `Unauthorized`, so give the upstream and the
dataset a key both or neither. The sidecar does not inherit
`SPICEAI_API_KEY` from the runner's environment, which a dataset without a
key would otherwise pick up, unless `sidecar.env` sets it. Nor does it read a
`.env` or `.env.local` above its directory, such as the checkout's: its
directory gets empty files of both names.

### Load

```yaml
- load:
    corpus: corpus/sidecar.sql       # or queries: [SQL, { sql, oracle-sql, expect, expect-empty }, …]
    clients: 128                     # each on a Flight connection of its own (default 8)
    duration: 30s                    # or count: 100000, across all clients
    expect: { oracle: src }          # each query's, unless it names its own; default defaults.expect
    query-timeout: 30s               # a query slower than this is an error (default defaults.query-timeout)
    min-qps: 100                     # optional bounds, off by default: CI hosts vary
    max-p99: 250ms
    max-p999: 1s
- load:
    corpus: corpus/sidecar.sql
    clients: 32
    duration: 75s
    recover-within: 30s              # errors allowed until this long after each fault ends
    faults:                          # steps run while the load goes on, at their offsets
      - { at: 10s, kill-executor: 0, cluster: true }
      - { at: 15s, start-executors: {}, cluster: true }
      - { at: 10s, restart: { kill: KILL }, cluster: false }
```

A `load` runs its queries from `clients` concurrent clients, each taking the
load's next query in turn, until `duration` has passed or `count` queries
have started. It reaches the sidecar when the script has one, else the
instance (`on:` chooses).

- **Every answer is checked.** Each query's expected answer is asked of the
  oracle once, before the load starts (so the queries must read data that
  does not change during it), typed with the schema of the first answer,
  and compared with every answer exactly as a `query` step compares one.
  A query needs an expectation (`oracle`, `rows` or `same-as`); a corpus
  takes `-- expect-empty` and `-- oracle-sql:` and nothing else. A wrong
  answer fails the step, faults or not, naming the query, its SQL and the
  first mismatch.
- **Errors.** Without faults, any error fails the step. With faults, an
  error is allowed only for a query in flight between a fault's start and
  `recover-within` after its end; the step also fails unless some query
  that started after the last such window answered right, so a load that
  ends before recovery shows nothing. A client waits 100 ms after an error
  before its next query, as a retrying application would, and keeps its
  connection, which reconnects by itself.
- **Faults** are steps (`start`, `stop`, `kill-spiced`, `restart`,
  `upgrade`, `wait-ready`, `kill-executor`, `pause-executor`,
  `resume-executors`, `start-executors`,
  `add-executor`, `start-source`, `stop-source`, `pause-source`,
  `unpause-source`) with an `at:` offset, run in order of `at` (or once the
  one before finishes), on the instance as the steps around the load see it;
  each takes `cluster:`, `when:`, `only:` and `except:`, and those that reach
  a `spiced` take `on:`. A source fault acts on the source the instances
  share, as its step does, so a script with one runs its instances in
  lockstep; when several instances run the load at once, the first to reach
  the fault changes the source and the rest find it changed. Faults need a
  `duration` and `recover-within`. A fault that fails stops the load and
  fails the step.
- **Output.** The step reports its queries, right answers per second, and
  the P99 and P99.9 latency of the right answers with their count; a
  percentile needs ten answers beyond it (1,000 for P99, 10,000 for P99.9)
  and reads `n/a` without them. A load of several queries then prints a line
  per query, named after its corpus file (`q1`) or by its place (`#3`), with
  its right answers, P99, P99.9 and maximum under the same rule. With faults
  it adds each fault's time and window, and the right answers and errors of
  the queries started before, during and after the windows. The three commonest errors follow, numbers
  masked:

```text
   ok   default               26 load: corpus/sidecar.sql from 32 clients, for 75s, 3 faults (75.0s) 32 clients over 75.0s: 194458 queries, 2548.2 right answers/s, p99 25.7ms, p99.9 48.0ms (of 191130 right answers), 0 wrong, 3328 errors (3328 within fault windows)
        fault kill-executor 0 at +10.0s took 0.0s; errors allowed until +40.0s
        fault start-executors at +15.0s took 6.2s; errors allowed until +51.2s
        before faults +0.0s..+10.0s: 36521 right answers (3651.6/s), 25 errors
        fault windows +10.0s..+51.2s: 77332 right answers (1877.2/s), 3303 errors
        after faults +51.2s..+75.0s: 77277 right answers (3245.6/s), 0 errors
        2129× Tonic error: code: 'Internal error', message: "Query execution failed. Cannot query orders: no ready executor serves # of its # partitions; retry the query": co…
```

- **Bounds** (`min-qps`, `max-p99`, `max-p999`) fail the step when missed;
  one whose percentile has too few answers fails rather than passes.

### Latency

A `spice-exec`, `flight-exec` or `refresh` step with `times: n` runs n times
in a row, each run waiting for the one before, and prints their count, P99,
P99.9 and maximum, under the same rule as a load: a percentile needs ten
samples beyond it and reads `n/a` without them. Every run must succeed, so
`times` does not combine with `expect-error`; the first failure fails the
step and names its run. `${i}` in the statement is the run's number, from 1,
so each run can write different rows:

```yaml
  - spice-exec: >
      INSERT INTO lineitem_w SELECT * FROM lineitem
      WHERE l_orderkey > (${i} - 1) * 6000 AND l_orderkey <= ${i} * 6000
    times: 1000
```

```text
   ok   flag-off               6 spice-exec: INSERT INTO lineitem_w SELECT * FROM lineitem WHERE l_orderkey > (${i} - 1) … (10.3s) 1000 runs: p99 26.1ms, p99.9 n/a (needs 10000 runs), max 35.0ms
```

`stop-background` and `load` print the same percentiles, with their right
answers per second. A load's rate is over its window: from its start, with
every client already connected, until its last answer, the queries in flight
when it ends included. A background's is over the time from its start to its
`stop-background`; with `every:` its loops are paced, so its rate is that pace
(the line says `paced at one per …`), not what the runtime could serve. A
`stop-background` whose loops never succeeded fails: it measured nothing.
Each of these steps, when it passes, also writes every
sample to `--results` (`timings`; for a load or a background, also
`answers_per_s`, for a load `by_query`, and for a paced background
`paced_every_ms`), so the
samples of several runs (`--runs-per-script`, or separate runs) can be pooled
for a percentile no one run has the samples for. The steps set no bounds: the
hosts that run them vary too much for a fixed one, so judging a number is left
to whoever reads it.

**Performance scripts** live in
[`test/spicescript/perf/`](../../test/spicescript/perf/), one per workload,
each with its arms as variants. No CI job runs them: CI passes
`test/spicescript` and `test/spicescript/known-failing`, and a directory
expands to the scripts directly in it. Run one arm, keeping every sample:

```bash
target/debug/testoperator script --jobs 1 --variant flag-off \
  --spiced target/release/spiced --results perf-results.json \
  test/spicescript/perf/perf-object-native-append.yaml
```

The ingest scripts (appends and full refreshes) run point lookups (100 a
second) and an analytical join (20 a second) beside every write phase and
report the latency of both. The load is fixed, so every arm carries the same
one; capacity is what the queries script's sweep measures.

Throughput is a sweep of `load` steps over the same queries, each a closed
loop of `clients` for a fixed `duration`, read off each step's right answers
per second and P99:

```yaml
  - load: { queries: *lookups, clients: 1, duration: 30s }
  - load: { queries: *lookups, clients: 8, duration: 30s }
  - load: { queries: *lookups, clients: 32, duration: 30s }
```

For numbers to quote, run with `--jobs 1` on an otherwise idle machine and
interleave the arms; pool the `--results` samples of several runs for a
percentile one run has too few samples for.

### Change lag

A `background` with `lag: <sql>` measures how long each change takes to
become visible in Spice, on the host's clock alone. A writer stamps every row
it changes with `${now_us}`; the sampler's query returns the changed rows with
that stamp as `stamp_us`, and filters on `${since}`, the greatest stamp it has
seen (at first, the time it started). Each answer row not seen before is one
change, sampled from its stamp to the answer that first showed it, so a
change needs columns that tell its versions apart (a version counter). The
lag is overstated by at most that poll's window, from the previous poll's
send to this answer, and by the writer's time from its stamp to the commit,
at most its iteration (for a `source-exec` on MySQL, the `docker exec` of the
client too); `writer: <id>` on the sampler's `stop-background` prints that
writer's iteration latencies beside the lags. Both clocks read one monotonic
base, so a step of the wall clock does not move a lag. A change overwritten
or deleted before a poll sees it is never sampled, so a deletion is not
measured, and a writer should change no key twice within a run, or a lag
longer than the gap is missed rather than measured; `expect-samples` on the
`stop-background` catches any change missed. The sampler polls once more as
it stops. For a Cayenne `refresh_mode: changes` dataset, a scan reuses a
view of the table up to 1 s old by default, so the lag is the freshness a
reader sees, up to 1 s of reuse included; `CAYENNE_SCAN_VIEW_FRESHNESS_MS=0`
in `spiced`'s environment (a variant's `env:`) captures a view for every
scan, for the time to apply.

```yaml
  - background: { id: lag, lag: 'SELECT id, ver, stamp_us FROM orders WHERE stamp_us >= ${since}', every: 25ms }
  - background:
      id: writer
      every: 200ms
      source-exec: { src: 'UPDATE orders SET ver = ver + 1, stamp_us = ${now_us} WHERE id > (${round} - 1) * 100 AND id <= ${round} * 100' }
  - sleep: 180s
  - stop-background: writer
  - query: SELECT * FROM orders
    eventually: 120s
  - stop-background: { id: lag, writer: writer, expect-samples: { src: SELECT sum(ver) FROM orders } }
```

The `stop-background` prints the lags' P99, P99.9 and maximum, the poll
windows' and the writer's, and writes every lag to `--results`.

### Source-neutral writes

```yaml
sources:
  src: { kind: '${matrix.src}' }
  ref: { kind: postgres }
matrix:
  src: [kafka, mongodb, dynamodb, postgres, mysql]
steps:
  - generate:
      src:
        table: t
        rows: 100
        primary-key: id
        columns:
          - { name: id, sequence: 1 }
          - { name: s, choice: [start] }
    mirror: ref
  - write: { src: "UPDATE t SET s = 'x' WHERE id <= 10" }
    mirror: ref
    key: id
```

`write` accepts one or more `INSERT`, `UPDATE` or `DELETE` statements, either
in a SQL string or a list. The mirror must be a separate PostgreSQL source.
Each statement runs there with `RETURNING *`; full INSERT/UPDATE after-images
become target upserts, and DELETE images become deletes by key. Statements
apply in order. The key must be present and non-NULL in every row image and
uniquely identify a row in both sources. The mirror requires a single-column
PRIMARY KEY or UNIQUE constraint on that key; a composite or partial index
does not establish this. Key-changing updates and explicit
RETURNING clauses are rejected; use DELETE then INSERT
to change a key. Use unqualified table names for Kafka, MongoDB and DynamoDB.
Tables must already exist on PostgreSQL and MySQL (for example via `generate`).

PostgreSQL and MySQL use their own upsert dialects. Kafka emits keyed JSON and
tombstones; MongoDB replaces documents with `_id` equal to the key; DynamoDB
puts or deletes items. Signed integer values in MongoDB use BSON Long; larger positive integers
use Decimal128 so they cannot wrap at the signed boundary. Numeric and boolean mirror columns become JSON numbers
and booleans, NULL stays null, and other columns become strings. Non-finite
numbers fail rather than silently changing their value. MongoDB adds `_id`
when the key has another name: use `key: _id` and a matching generated primary
key to keep `SELECT *` identical to the mirror.

`generate` also seeds these three kinds with typed upserts. It requires at
least one row, since the document schema is inferred from data; an empty
generation is rejected before clearing the existing table. `primary-key`
selects their key (default `id`); replace mode clears the existing collection,
topic or table first. `${sources.src.from_prefix}t${sources.src.from_suffix}`
selects a table for any of these built-in kinds, including across a matrix.
Their `source-exec` and `source-query` steps run container shell commands.
`version` overrides the image tag, which must be pinned in `test/container_images.json`.

The mirror statement commits before target application. A target failure fails
the step and reports that the mirror has committed; there is no cross-source
transaction or automatic retry. Connector refresh semantics still apply:
Kafka append acceleration does not promise UPDATE/DELETE parity with a SQL
mirror. Choose the connector's supported refresh mode in the spicepod.

`feed-chaos.yaml` shares mutation and restart phases across these feeds and
PostgreSQL through Debezium. Its MongoDB source-restart check retains the
known, timing-dependent failure tracked in #15544. Kafka append receives only
inserts and runs without a primary key so deduplication cannot hide replayed
messages. `debezium-offset-recovery.yaml` separately keeps the stress case
that kills the supervisor while background mutations are in flight.

### Checking answers

`expect:` takes one of:

- `oracle: <source>` — the same SQL run directly on the source in this
  instance's database (`oracle-sql:` gives different text for the source's
  dialect). The source's text answer is typed with the column types of Spice's
  answer, so this checks values, not type mapping.
- `rows: [[...], ...]` — a literal answer, cells as strings, `null` for NULL.
- `same-as: <id>` — this instance's own earlier answer to the query with that
  `id:`, for "the old data is still served" while the source is down.
- `{}` — record the answer without checking it.

Rows are compared with `crates/result-compare`, the comparator testoperator
and the Cayenne correctness lanes use: as a multiset, or in order under a
top-level `ORDER BY … LIMIT`, with ties at the cutoff allowed and floats within
0.1%.

- **Timing.** None checks once; `eventually: 30s` retries until it matches;
  `consistently: 10s` must match on every attempt for the whole time. On a
  `corpus`, `eventually` is one limit for all its queries, counted from the
  first: each retries until then, and one reached after it gets one attempt.
- **Empty answers.** `expect-empty: true` is required for an empty answer.
- **Errors.** `expect-error: true` or `"<text>"` expects a rejection. Placeholders (`${instances.b.id}`, …) in the text are expanded as in the SQL, as they are in an `http` step's `body-contains` and expected `headers`.
- **Prepared statements.** `parameters: [...]` (including `{binary: "00ff"}` for bytes in hexadecimal) runs the query as a Flight SQL
  prepared statement; `flight-session: <name>` keeps a Flight SQL session.

Defaults (`defaults:`):
- **Expectations and timing:** `expect`, `eventually`, `query-timeout` (default 120 s), `ready-timeout`.
- **Comparing variants:** `compare-variants: false` turns off agreement between variants; `compare-to: <variant>` compares every variant with one.
- **Protocols and auth:** `also-http: true` also asks every query over HTTP JSON and requires the same answer; `also-async: true` also runs every query as a `/v1/queries` job (a distributed job on a cluster) and requires the same answer; `api-key`; `tls: { ca }`.
- **Running spiced:** `spiced-args`, `executor-args`.
- **Clusters:** `single-node: <reason>` makes `--cluster` skip the script with that reason, for what it cannot see in the spicepod up front (datasets a `spice` step adds while the script runs); `cluster: { executors, spare, containers }`, and `cluster-partition-by: { <dataset or *>: <column> }` for `--cluster` runs. `containers: true` runs each executor in a container of its own on the host's network (Linux only; elsewhere the script is skipped), with the work and script directories mounted, from `ubuntu:26.04` or the image `--executor-image` names. Behind a rootless Docker daemon, whose host network is not this machine's, the executors run on the bridge network instead: their ports and the script's object store sources are published on every interface, which reaches them at this machine's routable address as well as loopback, the nodes advertise that address, and the spicepod names the sources at it. Each object store then has a secret of its own. The spicepod of such a script may name only `rustfs`, `files` and `duckdb` sources; its other sources, such as an oracle, stay on loopback, and a spicepod that names one is refused. Each executor writes shuffle output to its own `/tmp`, so a stage reads another executor's output over the network, as on separate hosts; a spicepod that sets `runtime.query.temp_directory` to a shared path undoes this, since an executor reads a peer's shuffle file from disk wherever its path exists.
- **Scheduling:**
  - `exclusive: true` runs the script alone, its instances one after another;
  - `run-variants: side-by-side` runs variants that work together (object-native replicas on one state location) a step at a time, as one job.

After the run, every instance's final answer to each query is compared with the
first instance's, so variants and binaries must agree even where a query names
no oracle.

A query can set `comparison: exact` (or `-- comparison: exact` in a corpus)
to compare stored floating-point values without numeric tolerance. The default
`approximate` comparison retains tolerance for computed results. Exact comparison
still checks SQL ordering and empty-answer rules.

### JSON responses

`json:` under an `http` step's `expect` holds assertions on the response body
parsed as JSON, for any endpoint that answers JSON (`/v1/sql`, `/v1/datasets`,
`/v1/status`). Each names the values it checks with a JSON Pointer
([RFC 6901](https://www.rfc-editor.org/rfc/rfc6901)), where a `*` segment stands
for every element of an array or every member of an object:

```yaml
- http:
    path: /v1/sql
    headers: { content-type: text/plain }
    body: SELECT task, span_id, labels FROM runtime.task_history
  expect:
    status: 200
    json:
      - { pointer: '', type: array, length: '>=1' }      # the whole body
      - { pointer: /*/task, equals: sql_query }          # every row
      - { pointer: /*/span_id, matches: '^[0-9a-f]{16}$' }
      - { pointer: /*/labels/protocol, equals: http, count: '>=1' }
      - { pointer: /0/missing, exists: false }
```

| Key | The values must |
| --- | --- |
| `equals` | equal this JSON value; numbers compare by value, so `7` equals `7.0` |
| `matches` | match this regular expression (a non-string is matched as its JSON text) |
| `type` | be `null`, `boolean`, `number`, `integer`, `string`, `array` or `object` |
| `length` | have this many elements, members or characters: `3`, `'>=3'` or `'<=3'` |
| `above`, `below` | be numbers strictly above or below this bound |
| `exists: false` | not exist: the pointer reaches nothing |

An assertion's keys all apply to each value. Without `count`, every value the
pointer reaches must satisfy them, and it must reach at least one, so a pointer
that matches nothing fails instead of passing vacuously. `count: N`, `'>=N'` or
`'<=N'` instead requires that many of the reached values to satisfy them:
`count: '>=1'` is "some row", `count: 0` is "no row". Like the other
expectations, `json` retries under `eventually` and `consistently`.

Strings and mapping keys in `equals` expand `${…}` placeholders, as a path or body does:
`{ pointer: /0/writer, equals: '${instances.b.id}' }`. When any assertion
fails, the failure ends with the whole body, pretty-printed and cut at 16,000
characters, so it shows everything the assertions saw.

### Structural plan checks

A `query` or `corpus` step can require every source to read Cayenne or the
whole query to federate. These checks examine every operator and source leaf,
rejecting an unexpected local operator or a source outside the acceleration:

```yaml
- corpus: corpus/queries.sql
  sent:
    - { place: [federated], evaluation: federated, fragment: '', sent: true }
    - { place: [accelerated], evaluation: cayenne, fragment: '', sent: true }
```

`evaluation: federated` permits only remote scans and transparent wrappers.
Its `fragment`, when nonempty, names the one expression permitted to remain
local; it must appear locally and never in remote SQL. `evaluation: cayenne`
requires every leaf to be under `CayenneAccelerationExec`, or a constant
`PlaceholderRowExec` / `EmptyExec` derived from statistics.

### Corpora

A `corpus: <file.sql>` step runs each statement in the file (relative to the
script) as a `query`, with the step's other keys. Comment lines before a
statement apply to it:

| Comment | Meaning |
| --- | --- |
| `-- expect-empty`, `-- expect-error` | As on a query. |
| `-- oracle-sql: <sql>` | Different text for the oracle's dialect. |
| `-- sends <place>: <fragment>` / `-- keeps <place>: <fragment>` | At that place, the SQL sent to the source contains, or lacks, the fragment. |
| `-- plan-has`, `-- plan-lacks`, `-- plan-count <place>: <n> <fragment>` | The same over the whole `EXPLAIN` output. |

Corpora for literal matrices are generated by Python scripts beside them
(`corpus/postgres_literals.py` and others); regenerate after editing the script.

### Literal files

For a `files` source, `source-exec` takes a YAML mapping of relative file paths
(to stay inside that instance's directory) to text contents. It creates parent
directories and replaces the named files. This supports JSON arrays, JSONL,
single objects, SODA documents and text fixtures without encoding them through
Spice's own readers. For example:

```yaml
- source-exec:
    src: |
      people.json: |
        [{"id":1,"name":"alice"},{"id":2,"name":null}]
```

### Generated tables

```yaml
- generate:
    src:
      table: orders
      rows: 2000000
      seed: 7
      primary-key: OrderId
      columns:                                     # a list: the table keeps this order
        - { name: OrderId, sequence: 1 }
        - { name: cust,   int: [1, 50000] }
        - { name: status, choice: [O, F, P] }
        - { name: total,  decimal: { range: [0, 10000], scale: 2 }, nulls: 0.01 }
        - { name: placed, timestamp: ['2024-01-01', '2025-01-01'] }
        - { name: note,   text: [5, 40], nulls: 0.1 }
```

The generator quotes column names in each source's dialect (double quotes,
backticks for MySQL and ClickHouse), so `OrderId` keeps its case.

Kinds: `sequence`, `int`, `bigint`, `float`, `decimal`, `choice`, `text`,
`bool` (probability of true), `date`, `timestamp`; any column takes `nulls`.
For a `files` source a spec also takes `format: parquet|csv`, `files: N` and
`mode: replace|append`. Rows come from a SplitMix64 stream per column, seeded
from the table's seed and the column's name. So every instance and machine
gets the same rows, and adding a column leaves the others unchanged. The
runner loads them in bulk (`COPY` on PostgreSQL, multi-row `INSERT` elsewhere).

### Executors

A step that acts on one cluster executor names it as:

- `<n>` or `{ index: <n> }`: its position, from 0;
- `{ writer: <dataset> }`: the executor holding the dataset's writer lease in
  the object-native metastore, read from the lease of the dataset's newest
  folder in a `file://` or `s3://` `runtime.state.location` (an S3 bucket is
  read with the `aws` CLI and the location's `s3_endpoint`, `s3_key`,
  `s3_secret` and `s3_region`) and matched whole against
  each executor's `SPICE_INSTANCE_ID` (`<instance>-executor-<n>`), so another
  instance's executor on the same location is none of this instance's. The
  folder is found by the name Cayenne gives it (lowercased, other characters
  than letters, digits and `_` as `-`, cut to 40), so a script names no two
  datasets that share one, such as `sales.orders` and `sales-orders`;
- `{ replica: <dataset> }`: the first running executor, not paused, that does
  not hold that lease;
- `{ named: <name> }`: the executor an earlier `kill-executor` or
  `pause-executor` named with `as: <name>`, such as the writer before its lease
  moved.

A role is read when the step runs. For example, a paused writer's fencing:

```yaml
- pause-executor: { writer: acct, as: frozen }
- wait-writer: { dataset: acct, not: { named: frozen }, timeout: 3m }
- resume-executors: {}
- assert-log: { executor: { named: frozen }, lacks: 'panicked' }
```

## Writing a script

- Name what the script shows in `description`, as a sentence a reader can
  check against the steps.
- Prefer an oracle to literal rows, and a corpus to many `query` steps.
- Give key, time, partition, and searched columns mixed-case names, quoted in
  each source's dialect, with `oracle-sql:` where the oracle quotes differently
  (MySQL's backticks); see *Mixed-case names* in `docs/dev/testing.md`.
- Show that the path under test ran: an `explain` fragment, a `wait-metric`, an
  `assert-log`, or `expect-empty: false` where the feature might fall back.
- Wait on conditions (`eventually`, `wait-metric`, `drive`), never on `sleep`,
  unless time itself is under test.
- Record the new script's duration (`--record-durations`), which adds its
  `duration:` line, and commit it. Once CI has run it, the CI time
  can replace the local one (`test/spicescript/update_durations.py`).
- A script that reproduces an open bug goes in
  `test/spicescript/known-failing/<group>/`. It moves to `test/spicescript/`
  once the bug is fixed. The merge queue runs a known-failing script only in
  the PR that adds or changes it; the rest of `known-failing/` runs after
  merge in `trunk_tests.yml`. A PR that fixes a bug without touching its
  script learns from the next trunk tests run, so run the script yourself in that
  PR.

## Expected failures

Every check runs everywhere; `recordings/expected-failures.json` beside the
scripts says which failures are known. Each entry names a check (the run,
the instance, the step as `action: argument`, and for generated queries the
query number), the failure's kind and **signature** (its first line with
ports, paths, times, ids and durations normalized), and its issue **group**.
A run fails on:

- a failure the ledger doesn't list;
- a listed check that fails with another signature (an error became a wrong
  answer, a row count moved);
- a listed check that passes: if it is fixed, re-record and move the script
  out of `known-failing/` (for a script in `known-failing/`, this shows up in
  the post-merge run of `trunk_tests.yml`, unless the PR changes the
  script);
- an entry with no group.

When a run fails before its steps (a source or instance that did not start),
its listed checks may never have run: they are reported in one line as not
run, not as fixed. Fix the setup failure; don't re-record from that run.

`--record-failures` writes the ledger from a run, keeping the group and
`may-pass` of entries that are still there. A new entry's group is the
generated query's defect labels, else its `known-failing/<group>/`
directory, else `unassigned`, which must be set by hand. Three fields
handle failures that depend on timing:

- `may-pass: true`: the check may also pass, but must not fail any other
  way. When every expected failure of such a script passes, the run prints a
  note instead of failing.
- `varies: true`: the bug shows several symptoms; recording adds each new
  signature to `also`, and any listed one is expected.
- `pattern: <regex>`: the signature must match it, for a failure whose
  details vary too much to list around a stable core (which reader saw a
  torn read, which operator ran out of memory). It sees the failure's first
  line whole, normalized as a signature is, and nothing after it but the
  line on which `assert-status` repeats its first line with a long status
  message uncut (`uncut: expected status Ready, saw status=Error ready=false
  message=…`), so a pattern can pin the cause a dataset error ends with
  together with the status and readiness the step saw.

A fourth ties a failure to the one that causes it, which a signature alone
cannot do:

- `with: { key, capture, cause-capture }`: the failure is expected only when
  the check named by `key` (same run and instance) failed too, `capture`'s
  first group finds at least one value in this failure's message, and every
  value it finds is among those `cause-capture` finds in the other's. A
  rebuild that also reloads a dataset is one example: a reload is expected
  only for a dataset the rebuild names. A failed `assert-log` lists the whole
  lines each `lacks` or `count` matched (up to 20) under its problem for this;
  a failure that matched more than it lists is never explained by `with`. A
  failure that matches the signature but not `with` is reported as changed,
  with the reason; recording keeps `with`.

A generated query is labeled with the known defect shapes it uses (`not`,
`decimal-int`, …): the names `avoid:` takes. Passing scripts avoid them, the
same generators without `avoid:` in `known-failing/` record which queries
each defect breaks, and `--check` reports an `avoid:` whose defect no longer
fails anywhere.

## Code map

| File | Holds |
| --- | --- |
| `main.rs` | Command line, `--jobs` scheduling, progress and summaries. |
| `script.rs` | The script format: parsing, validation, durations. |
| `runner/mod.rs` | Running a script: instances, variants, the comparison of their answers. |
| `runner/steps.rs` | The dispatcher for every step, which `spiced` (sidecar or upstream) it reaches, and how steps appear in reports. |
| `runner/query.rs` | `query` and `explain`: answers, the SQL sent to sources, HTTP agreement. |
| `runner/checks.rs` | Status, log, file and metric assertions. |
| `runner/background.rs` | Background loops and their invariants. |
| `runner/load.rs` | Load steps: concurrent clients, every answer checked, faults and their windows, throughput and latency. |
| `runner/timing.rs` | Latency percentiles and their summary line, for every step that reports them. |
| `runner/api.rs` | Refreshes, the `spice` CLI, HTTP steps, source queries. |
| `json_assert.rs` | JSON Pointer predicates for the `http` step's `expect: { json }`. |
| `runner/generators.rs` | TLP, random queries, sqllogictest. |
| `runner/cluster.rs` | Scheduler and executors: arguments, readiness, spicepod changes. |
| `spiced.rs` | One `spiced` process, or container: start, readiness, stop, Flight and HTTP clients. |
| `source/write.rs` | PostgreSQL DML parsing, row-image typing, and SQL upsert generation. |
| `source/document.rs` | Kafka, MongoDB and DynamoDB containers and batched row application. |
| `source/` | One module per source kind; `mod.rs` holds the `Source` trait. |
| `docker.rs` | Containers on fixed host ports, so a restarted container keeps its address. |
| `keyquota.rs` | The kernel key quota a rootless Docker daemon's containers share: waiting for room before starting them. |
| `ledger.rs` | Expected failures: recording, signatures, judging a run against them. |
| `compare.rs`, `template.rs` | Answer comparison glue, placeholders and merge patches. |
| `generate.rs`, `tpch.rs` | Seeded generated tables, TPC-H loading. |
| `tlp.rs`, `rqg.rs`, `slt.rs` | Ternary logic partitioning, random queries, sqllogictest. |
| `cleanup.rs`, `reap.rs` | Teardown on signals and drops; reaping after a killed runner. |
