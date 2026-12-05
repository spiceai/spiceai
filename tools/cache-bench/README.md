# cache-bench

A benchmark harness for node-local caches in front of object storage, on
Cayenne's scan path. Each run queries TPC-H `lineitem` (Vortex files) through
one arrangement of caches, an **arm**, and writes one JSON line per phase:
tail latencies and every raw latency, remote requests and bytes, cache
residency, and an order-insensitive digest of the rows returned. A **suite**
runs several arms on several workloads, repeated with the arm order rotated,
plus an A/A pair for the noise floor, into one results directory with the
sources of the binary and a report.

The `run` arms are `mem` and `local`. The block disk cache (`src/disk_cache.rs`,
a model, not the workspace's `object-store-cache` crate) fills on demand
only and is exercised by `selftest` and by the `a14` command's `disk` and
`disk-nopc` arms.

Removed in this port: the disk-cache `run` arm and its suites, the
segment-keyed disk tier and its arm (which needed `vortex` hooks this
workspace lacks), and every way the disk cache fetched without a request
asking for the bytes: background completion of touched files (including
budget-aware and column-aware completion), fetching at open or before the
first query, a protected class for footer and zone-map blocks, and readahead.

## What it models, and what it does not

It runs:

- the same `vortex-datafusion` crate Cayenne scans with (`crates/vortex`),
  under a DataFusion `ListingTable`, with Cayenne's process-wide segment cache
  (`--mem-mb`, default 512) and DataFusion's footer cache (64 MiB);
- per-file statistics computed once off the clock and given to the measured
  table, as Cayenne's metastore gives them to its scans, so a query opens only
  the files its predicate cannot prune;
- a remote store that is either a local directory behind a **modeled
  latency** (default) or a real **S3-compatible endpoint**.

The latency model (`src/modeled.rs`), per request:

| profile | first byte (log-normal) | transfer |
|---|---|---|
| `s3` (default) | median 25 ms, P99 100 ms | 90 MB/s per request, one 1,250 MB/s link shared by all requests, reserved from each request's first byte in call order |
| `s3tail` | as `s3`, and 1 % of GETs draw their first byte uniformly from 2–10 s | same |
| `express` | median 4 ms, P99 10 ms | same |
| `none` | nothing added | nothing added (for a real store) |

HEAD and LIST pay the first-byte latency only. The random stream is seeded by
`--seed`, so a run repeats. The model has no throttling, retries or
connection setup, so it is kinder than real S3 at the tail. `s3tail` adds a
heavy tail (the hang rate StarRocks measured on cold scans, 1.3 %, with the
stall shortened from ~59 s to 2–10 s so runs finish). A GET whose first byte
is unusual (a slow draw, or a retried or hedged request) reserves the shared
link when its first byte arrives rather than when it is sent, so a stalled
request does not hold up the requests behind it and an attempt cancelled
before its first byte transfers nothing; every other GET keeps the
call-order reservation, so `s3` and `express` are unchanged. The model also
has client policies for slow first bytes (checked by `selftest`; no kept
`run` arm sets one): `retry` times the first attempt out after 200 ms without a first byte and
sends a fresh one (ClickHouse's adaptive timeouts), later attempts wait;
`hedge` sends a second attempt after the observed P95 first byte (a running
estimate over the last 2,000 requests), at most 10 % of requests, and takes
whichever first byte arrives first. Second attempts draw from their own
seeded stream. Every attempt counts as a GET. Ranges of one
`get_ranges` call are fetched concurrently, one request each, with every
backend.

It does **not** run `spiced`: no Cayenne table provider, metastore, deletion
handling, CDC or query planning beyond DataFusion's. The caches under test sit
at the object store, below those layers. It runs on **one machine**: with the
`dir` store, "remote" bytes come from local disk (and the OS page cache) with
latency added; only `--store s3` against a real endpoint puts a network in the
path. The bucket directory and the disk cache (`a14 disk`) share the OS page
cache, so a disk-cache hit is a page-cache-warm local read, like the `local`
arm.

## Quick start

```bash
cargo build --release -p cache-bench
B=target/release/cache-bench

# Data: TPC-H SF10 lineitem (~60 M rows) from DuckDB's dbgen, sorted by
# l_orderkey, as Vortex files of 256 MB. Needs the DuckDB CLI on PATH.
$B generate --sf 10 --data-dir cache-bench-data

$B selftest --dir cache-bench-work/selftest      # must print ALL PASS
$B run --arm mem --workload point-hot --phases warm --samples 1000 \
  --out cache-bench-results/mem.jsonl            # one run, one JSON line per phase
$B report cache-bench-results/mem.jsonl          # suites write report.md themselves
```

`generate` runs this DuckDB statement, then `load`:

```sql
INSTALL tpch; LOAD tpch; CALL dbgen(sf=10);
COPY (SELECT * FROM lineitem ORDER BY l_orderkey, l_linenumber)
  TO '<data-dir>/lineitem_sf10.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000);
```

On macOS, wrap long runs in `caffeinate -i` so the machine does not sleep.

## Configuration

Machine-specific settings are arguments with environment variables; the suite
file holds only the experiment.

| argument | environment | default | meaning |
|---|---|---|---|
| `--data-dir` | `CACHE_BENCH_DATA_DIR` | `cache-bench-data` | holds `<table>/*.vortex`: the bucket for `--store dir`, the copy the `local` arm reads, the source of `upload` |
| `--store` | `CACHE_BENCH_STORE` | `dir` | `dir` or `s3` |
| `--endpoint` | `CACHE_BENCH_S3_ENDPOINT` | none | S3 endpoint, e.g. `http://127.0.0.1:9000`; omit for AWS |
| `--bucket` | `CACHE_BENCH_S3_BUCKET` | none | bucket |
| `--prefix` | `CACHE_BENCH_S3_PREFIX` | empty | key prefix above `<table>/` |
| `--out-dir` (suite) | `CACHE_BENCH_RESULTS_DIR` | the suite's `output`, else `cache-bench-results` | parent of the results directory |
| `--profile` | – | `s3` for `--store dir`, `none` for `--store s3` | latency added to the remote |

S3 credentials come from the usual `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_REGION` (default `us-east-1`). Relative paths
resolve against the working directory.

### An S3-compatible store

```bash
docker run -d --name cache-bench-rustfs -p 9000:9000 \
  -e RUSTFS_ACCESS_KEY=cachebench -e RUSTFS_SECRET_KEY=cachebench-secret \
  rustfs/rustfs:1.0.1 /data
export AWS_ACCESS_KEY_ID=cachebench AWS_SECRET_ACCESS_KEY=cachebench-secret AWS_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://cache-bench
export CACHE_BENCH_STORE=s3 CACHE_BENCH_S3_ENDPOINT=http://127.0.0.1:9000 \
  CACHE_BENCH_S3_BUCKET=cache-bench CACHE_BENCH_S3_PREFIX=sf10
$B upload --data-dir cache-bench-data            # puts sf10/lineitem/*.vortex; skips objects already there
$B run --arm mem --workload point-hot --phases warm --samples 1000 \
  --out cache-bench-results/mem-s3.jsonl         # profile none: the endpoint's own latency
```

Put a latency proxy (toxiproxy) in front of the endpoint and point
`--endpoint` at the proxy to add network latency; `--profile s3` on top adds
the model as well. The `local` arm still reads `--data-dir`.

## Commands

| command | does |
|---|---|
| `generate` | TPC-H `lineitem` via the DuckDB CLI, then `load` |
| `load --parquet F` | writes a Parquet file as Vortex files under `<data-dir>/<table>/`; `--pad-column-bytes N` appends a column `l_pad` of N hex characters per row derived from the row key (an unread heavy column, plan A2) |
| `upload` | puts `<data-dir>/<table>/*.vortex` into the S3 bucket |
| `selftest --dir D` | the disk cache's correctness rules against a scratch directory |
| `columns --table T [--cols a,b]` | per-column bytes of a table's Vortex files from their footers, the footer and zone-map bytes (and the blocks holding them), and the bytes of `--cols` plus file metadata and footers (raw and in blocks) |
| `arms` | lists arms, workloads and profiles |
| `run` | one arm, one workload, its phases, in this process |
| `suite FILE` | a suite into one results directory (`--dry-run` prints the runs) |
| `report PATH...` | Markdown report of a results directory or `.jsonl` files |
| `a14 gen\|fill\|run\|cells` | plan Task A14 Step 2: synthetic metastore objects (checkpoint root, tail batches, pages, deletion vectors, PK-index pages) and Vortex footer regions of the counts and sizes `a14-non-vortex-reads.md` derives, as sparse files; `run` reads one cell with the cold-open request pattern (head; root and batches in parallel; pages; deletion vectors; 16 in flight) through `--arm modeled` (no cache), `disk` (a disk cache of 1 MiB blocks filled by `fill`, reopened per open), or `disk-nopc` (the same with the page cache bypassed), one JSON line per open |

`run` options: `--arm`, `--workload` (`point-uniform`, `point-hot`,
`partkey`, `q6`, `q1`, `scan-all` (one aggregate over every column),
`maint-read` (one GET of the table's largest file through the arm's store: a
modeled maintenance read), `idle` (one second of sleep per sample; requests
made meanwhile are counted)), `--phases` (comma-separated; `warm` runs
`--warmup` queries first, the other names only label the phase: `cold`,
`first`, `restart`, `restart-fresh`; a phase written `name=workload` or
`name=workload:N` runs that workload, N measured queries, so one process can
run `warm,scan=scan-all:1,hot2`), `--samples` and `--warmup` (per client),
`--seed`, `--concurrency N` (N clients at once, each with its own seeded
query stream; client 0's stream is the single-client stream), `--disk-mb`
(recorded in the result line; the kept arms keep no disk cache), `--mem-mb`,
`--profile`, `--table`, `--out`, `--label`, `--tag`.

## Arms

| arm | parameters (default first) | caches under test |
|---|---|---|
| `mem` | `reader_depth=0` | the remote under the memory caches only: Cayenne today; `reader_depth=N` sets the Vortex scan concurrency of the measured table (`ScanConcurrency::Explicit(N)`: splits in flight per opened file; 0 keeps the default `Auto`) |
| `local` | `page_cache=on\|off` | the data directory read from local disk, under the memory caches: the reference; `page_cache=off` bypasses the OS page cache (below) |

`page_cache=off` on `local`, and the `a14 disk-nopc` arm (macOS only), model a
working set larger than RAM: the data directory (or the disk-cache entries)
is read through `F_NOCACHE` descriptors,
and files that may already be resident are evicted first with
`msync(MS_INVALIDATE)`, because `F_NOCACHE` alone still serves pages that are
already in the page cache (checked with `mincore`). Reads are split at
1 MiB-aligned offsets: a single `F_NOCACHE` read spanning more than 1 MiB of
pages is cached anyway. For `disk-nopc`, the cache directory must have a
path component ending in `.noindex` (the disk cache refuses otherwise): on a
volume Spotlight indexes, Spotlight reads every new entry into the page
cache.

Write an arm as `name[:key=value,...]`, e.g. `--arm mem:reader_depth=32`.
Its result lines carry the name with only the non-default parameters
(`mem:reader_depth=32`) and every parameter in `arm_params`.

## Suites

```toml
name = "example"
output = "cache-bench-results"   # parent of <name>-<timestamp>/
repetitions = 3
first_rep = 1                    # labels rep1.. and the seeds below
arms = ["mem", "mem:reader_depth=32", "local"]
aa = "mem"                       # run twice per repetition (tag "aa"): the noise floor
reference = "local"              # the report compares every arm with this one
profile = "s3"                   # for --store dir; --store s3 uses none unless --profile
table = "lineitem_engine"        # default "lineitem"
mem_mb = 512
disk_mb = 0
concurrency = 1

[[step]]
workload = "point-hot"
phases = "warm"
samples = 1000
warmup = 1000
seed = 0                         # seed = seed + rep
# table = "lineitem"             # per-step overrides: table, profile (--store dir;
# profile = "express"            #   --profile on the command line wins), disk_mb, concurrency
  [[step.then]]                  # same arm, new process
  phases = "restart-fresh"
  warmup = 0
  seed = 100

[[step]]
workload = "q6"
phases = "first"
samples = 1
processes = 10                   # 10 fresh processes; seed = seed + 10 * rep + i
```

Per repetition, each step runs on every arm (and the A/A copy) in an order
rotated by the repetition number, each run in a fresh process. The results
directory holds `results.jsonl`, `suite.toml`, `commands.txt` (every run's
command line), `runs.log`, `src-<hash>/` and `report.md`.

The suites kept are batch 4a's Vortex reader split-concurrency runs on `mem`:
`suites/b4-depth-point-mem.toml` (point rows) and
`suites/b4-depth-first-mem.toml`, `suites/b4-depth-first-mem30.toml`,
`suites/b4-depth-first-mem100.toml` (first Q6 and Q1 from empty caches, at
different repetition counts). They run on `lineitem_engine` (below).

`lineitem_engine` is not generated by `generate`: it is a copy of the cold
files a `spiced` load wrote (the calibration's Spicepod, `refresh_mode:
append`, datalake tier on an S3-compatible store), put under
`<data-dir>/lineitem_engine/`.

## Sources with every result

`build.rs` embeds this crate's files in the binary, plus `BUILD` (the
workspace commit) and `engine.diff` (uncommitted changes to `crates/vortex`,
`Cargo.toml` and `Cargo.lock`). Every run writes them next to its results as
`src-<hash>/`, and every result line carries the hash (`src`, and the label
suffix `@<commit>+src<hash>`). The hash is the first 8 hex digits of SHA-256
over the files in path order, each as `path NUL contents NUL`; `report`
recomputes it from the snapshot and marks a mismatch.

## Reading a report

- **Sources**: each hash in the results, its snapshot, and the recomputed
  hash; anything but "matches" means the results cannot be tied to sources.
- **Result digests**: runs of the same workload, phase and seed (on any arm,
  repetition, budget or store) must return the same rows. Any "DIFFER" line
  is a correctness failure of an arm, not noise.
- **Tail latency**: per group (workload, profile, store, budget, clients),
  P99 and P99.9 of each repetition. A percentile is shown only with at least
  10 samples beyond it (1,000 samples give P99, not P99.9); where P99 lacks
  them the table shows P90, marked. Also: queries slower than 20 ms per
  repetition, remote GETs and MiB per query, disk-hit MiB per query, and
  cache residency.
- **Noise floor (A/A)**: the largest P99 difference between the A/A arm and
  its second run in the same repetition, per group and phase.
- **Comparisons**: each arm against the reference: the median over
  repetitions of each repetition's P99, and "no change" when the difference
  is inside that cell's noise floor; otherwise lower or higher by how much.
- **First query**: `first` phases, one fresh process per sample: min and max
  (10 samples give no tail percentile).
- **Per-client P99** with `--concurrency` above 1: the overall P99 and the
  lowest and highest client P99.

Each result line also carries `arm_info` (arm-specific counters; `null` for
`mem` and `local`) and the disk-cache fields `disk_*` and `open_secs` (zero or
`null` for arms without a disk cache), so result files keep one schema. Every
line also carries `started_unix_ms`, the wall-clock start of the phase, so
runs can be lined up with system activity.

The disk cache keeps cumulative counters in `DiskCache::stats`: bytes served
from resident blocks and from fills, bytes fetched, fallback and bypass
reads, large reads, probation fill bytes, bytes served without admission,
promotions, and entry writes (`fill_writes`, `fill_write_us`,
`fill_write_max_us`: count, total and longest time in microseconds). `a14
run` reports the fetched bytes and residency per open.

Diagnostic: with `CACHE_BENCH_REFETCH_LOG=<file>` set, the disk cache appends one JSON line per block it fetches a second time in the process (file, block, the earlier and the current request range, `gap_bytes`: bytes fetched in between). Only fills through the block path are logged (not reads served without admission).

GETs are also counted by the file region they touch, from the footers read
off the clock: `remote_gets_footer` (the range overlaps the bytes after the
last segment), `remote_gets_stats` (it overlaps a zone-map segment: a
segment under a layout child named `zones`), `remote_gets_data` (neither),
with `remote_bytes_footer` and `remote_bytes_stats`. With a heavy-tail
profile or a tail policy: `remote_slow_draws` (first attempts drawn from the
slow range), `remote_extra_attempts` (retries and hedges) and
`remote_second_wins`.

A request is served from the bytes its fill downloaded (and from resident
entries for the rest), never by reading back entries the fill just wrote:
under a budget smaller than one large read, W-TinyLFU can reject or evict
those entries before the read-back, which made earlier builds fetch the same
bytes twice (a full scan at 512 MiB fetched 3.1–3.5 GiB of a 1.79 GB table).

## Adding an arm

1. Create `src/arms/<name>.rs` with a type implementing `Arm`
   (`src/arms/mod.rs`):
   - `from_params(&mut Params) -> Result<Box<dyn Arm>>` reads its parameters
     with `Params::u64` / `Params::choice` (the first choice is the default);
     unknown keys are rejected for you.
   - `name()` returns the arm name with only non-default parameters, and
     `params()` every parameter, so result lines group by configuration.
   - `build(&ArmContext) -> BuiltArm`: `store` is what queries read
     (usually a wrapper around `ctx.remote`, the counted, latency-modeled
     remote); `setup_store` the same objects without latency
     (`ctx.raw_remote`), read off the clock for the schema and statistics.
2. Report through `ArmStats`: `counters()` (bytes served from resident
   entries, bytes served from fills, bytes fetched to fill, fallback reads
   served from the store after a cache failure, reads that bypassed the
   cache), `residency()` (resident bytes and entries), `open_secs()` (index
   rebuild). An arm without a cache returns `NoCache`. Remote GETs and bytes
   are counted for you. `ArmStats::info` adds arm-specific counters to the
   result line as `arm_info`.
3. Register it in `ARMS` in `src/arms/mod.rs`.
4. Checks it must pass: `cache-bench selftest` (ALL PASS) if it reuses the
   disk cache, or equivalent rules of its own (mutable head never cached,
   bytes equal across block boundaries, restart, truncated entry, unwritable
   directory, store in the key); and identical digests with `mem` and
   `local` in a suite that runs all three on the same workloads and seeds
   (`report` shows "0 differ").
