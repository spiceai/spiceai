# Embedded connector migration and coverage audit

The migration in #16995 uses shipped `spiced` processes and independent CLI
oracles. This inventory maps the retired tests and records gaps in the other
connector suites; a matching topic alone does not establish equivalent coverage.
Run outputs belong in the PR, not this file.

## Migrated tests

| Runtime integration case | Scenario / reference |
| --- | --- |
| ADBC SQLite reads, prepopulated table, filters, projections, limit | `adbc-sqlite.yaml`; `sqlite3` reads the same file independently |
| ADBC populated and empty schema, information_schema registration | `adbc-sqlite.yaml`; driver's value-based Arrow inference and literal DDL |
| ADBC connection pool options | `adbc-sqlite.yaml`; selects rows from the configured dataset |
| ADBC missing table, memory URI, missing driver, unknown driver, bad URI | `adbc-errors.yaml`; dataset Error and cause text beside a serving dataset |
| ADBC DuckDB file read | The original test was ignored and attempted DDL/DML through Spice; existing active `adbc-duckdb-catalog.yaml` and `federation-matrix.yaml` ADBC variant check file reads, not DDL/DML |
| DuckDB differential federation and Cayenne memory/file | `duckdb-connector.yaml`, `corpus/duckdb-connector.sql` and `corpus/duckdb-connector-like.sql`; same fixture and all 114 SQL cases, CLI oracle with structural operator/source checks |
| DuckDB CSV/JSON/Parquet FROM functions, local and remote | `duckdb-from-functions.yaml`; local literals and original public taxi fixture |
| DuckDB ORDER BY NULL / random | `duckdb-connector.yaml`; exact five-row subset invariants retain LIMIT 5 without relying on random or unspecified identity cutoffs |
| DuckDB regexp and JSON UDFs, local UDF evaluation | `corpus/duckdb-connector-json.sql` and `corpus/duckdb-connector-regexp.sql`, also run over CSV FROM-function scans in `duckdb-from-functions.yaml`; independent DuckDB equivalents and `keeps federated` checks |
| DuckDB non-finite inner product | `duckdb-connector.yaml`; explicit kernel NULL contract, including overflow, NaN and both infinities; plan requires `isfinite` |
| DuckDB binary filters, casts, projection, bound parameter | `duckdb-connector.yaml` and `corpus/duckdb-connector-binary.sql`; DuckDB `from_hex`, Binary Flight SQL parameter |
| DuckDB UNION branch bounds and formatted EXPLAIN | `duckdb-connector.yaml`; CLI answers and physical plan assertions |
| JSON array, JSONL, object, auto, SODA with/without metadata | `json-projection.yaml`; literal source documents, federated and Cayenne memory/file. Uses local files instead of the original public S3 fixture; this tests format readers without depending on that bucket |
| SQLite connector DECIMAL and btrim tests | No `runtime/tests/sqlite` module exists at the starting revision; do not recreate coverage for a removed connector/accelerator |
| Databricks `delta_lake` dataset: registration, 15-column schema, all-types row (`databricks_delta`) | `live/databricks-delta-lake.yaml`; the fixture's literal values. Static-token auth stays in `live/databricks-static-token.yaml` |
| Databricks `delta_lake` catalog: `include`, TPC-H and TPC-DS reads (`databricks_delta_catalog`) | `live/databricks-catalog.yaml`; TPC-H/TPC-DS spec rows and counts |
| Databricks `spark_connect` catalog and demo table, schema, registration (`databricks_spark`, `databricks_spark_catalog`) | `live/databricks-spark-connect.yaml` (tagged `manual`: runs on a `trunk_tests.yml` dispatch with `manual_live`, which starts the cluster, as `extended_tests` did); TPC-H and TPC-DS spec rows, whole-query pushdown in the plan. The mode-advertised guard is `databricks-credentials.yaml` (offline, on the shipped build) |
| Databricks `sql_warehouse` managed, external, foreign, materialized-view tables (`databricks_sql_warehouse`) | `live/databricks-sql-warehouse.yaml`; TPC-H spec rows for managed and foreign tables |
| Databricks `delta_lake` over the AWS default credential chain (`aws_sdk`'s `region_databricks_delta`) | `live/databricks-aws-default-chain.yaml`; a profile `credential_process` in `live/aws-default-chain.config` |
| Glue Iceberg and Hive datasets, federated join (`glue`) | `live/glue.yaml` |
| Spice Cloud dataset federation and catalogs with `include` (`spiceai`, `catalog`) | `live/spice-cloud.yaml`; TPC-H spec rows and table names, whole-query pushdown in the plan |

## File audit

Keep `runtime/tests/file`: the following is an inventory, not a claim that its
coverage is redundant.

| Integration behavior | Existing scenario coverage | Remaining gap |
| --- | --- | --- |
| General CSV/Parquet reads and projection | `files-coverage.yaml`, `file-tables-refresh.yaml`; `file-parquet-types.yaml` reads each Parquet type as DuckDB reads the same file, with the Arrow type each logical type names | The fixed datatype fixture's string, binary and nested Arrow types are not asserted; a UUID column cannot be accelerated (`known-failing/cayenne/file-parquet-uuid-acceleration.yaml`) |
| Partition-only listing, aliases and computed aliases, filter handling | `hive-null-partition.yaml`, `hive-null-partition-upgrade.yaml` cover Hive NULL semantics; `file-hive-partitions.yaml` reads a two-column tree with escaped directory names as DuckDB reads it, partition columns alone included, and checks that a partition filter opens only that partition's files | Aliased data column and computed alias need dedicated plan checks; an equality on a value the writer and the listing spell differently returns no rows (`known-failing/files-and-lakes/file-hive-partition-equality-escaped.yaml`) |
| First-record probe on partitioned JSON | `json-projection.yaml` covers unpartitioned JSON projections | Empty/nonempty files under Hive directories and first-record probing remain integration coverage |
| Metadata columns and projection | General projection in `files-coverage.yaml` | Metadata-only, data-only and mixed projection need exact rows and metadata column checks |
| Unknown format, log/text extensions and typo diagnostics | `config-errors.yaml` checks missing files | Exact unknown-format classification, inferred text extensions, and structured extension typos remain integration coverage |
| Secret validation and unresolved secret | No matching file-specific scenario | Canary absence from errors/logs and unresolved-secret Error remain integration coverage |

## HTTP audit

Keep `runtime-http/tests/http`, including its submodules. `http-connector.yaml` is
already broad; porting the whole module would duplicate most setup.

| Integration behavior | Existing scenario coverage | Remaining gap |
| --- | --- | --- |
| Static JSON/CSV, dynamic paths/query/headers, client-credentials OAuth | `http-connector.yaml` | Custom token header and refresh-token grant/partial configuration rejection need exact checks |
| Header filters from subquery and pagination | `known-failing/caching-http/http-headers-from-subquery.yaml`, paginated caching scenarios | Compare subquery pagination case explicitly before retiring its integration test |
| JSON decomposition, NULL/missing/nested/arrays, acceleration | `http-connector.yaml` | Nested-field view hot reload and accelerated view header propagation remain integration coverage |
| Result cache, Flight/HTTP encodings | `http-caching*.yaml`, `http-connector.yaml` | Check each edge-value wire type against integration assertions before removing them |
| Deferred source startup, first query and mismatch | `http-connector.yaml` | Existing integration tests also count requests; preserve them until every startup count is mapped |
| Basic auth from secrets, credential redaction, URL table other origin | `http-host-policy.yaml` and redirect scenarios exercise origin policy | File basic-auth success/refusal and exact canary absence remain integration coverage |
| Allowed-path escapes | `http-connector.yaml` allowed paths | Encoded traversal/path normalization matrix remains integration coverage |
| Server-Timing and trace ID | `http-connector.yaml` buffered/streamed headers and pinned trace | Raw HTTP/1 and HTTP/2 timing trailers and generated error trace IDs remain integration coverage |

## DuckLake audit

Keep `runtime/tests/ducklake`. Existing `ducklake-coverage.yaml`,
`ducklake-refresh.yaml` and `federation-matrix.yaml` exercise standalone reads,
SQL semantics, acceleration and refresh using the PostgreSQL-backed DuckLake
source. The integration tests use a local SQLite-backed catalog too.

| Integration behavior | Remaining gap |
| --- | --- |
| Catalog include lists, no filter and glob patterns | Catalog discovery and exact selected table lists, including read-only SQLite-backed metadata |
| Catalog cross-table joins | One remote plan for the catalog route and its installed DuckDB dialect |
| Standalone and catalog read/write inserts | SQL writes through Spice, read back independently, including access mode restrictions |
| Append counts and rejected writes | Exact affected rows, duplicate append histories and unchanged rows after a failed write |
| Quoted names and dialect translation via catalog | Exact escaped identifiers and emitted SQL on the catalog route |

These gaps are retained tests, not disabled cases. The audit does not delete
file, HTTP or DuckLake integration tests or weaken their assertions.
