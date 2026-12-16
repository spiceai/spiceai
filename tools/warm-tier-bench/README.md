# warm-tier-bench

Measures the Cayenne warm tier (local disk) as it ships: `object_store_cache::NodeCache`,
bound to a location the way `spiced` binds it (`cayenne::disk_cache::DiskCacheBinding`:
data files and deletion vectors are cached, everything else passes through),
in front of an object store. Every disk arm runs the shipped code; nothing in
this crate models the cache.

- `workload <kind>` drives the cache through its `ObjectStore` interface:
  reads with `get_range`, uploads with `put` and multipart, so read-through and
  write-through both run as in `spiced`. Load is open loop at a fixed offered
  rate. One JSON line per phase.
- `a14` reads synthetic metastore objects and footer regions with the cold-open
  request pattern, from the modeled store or a filled cache.
- `suite` runs a TOML suite (arms × steps × repetitions, with an A/A pair) into
  a results directory; `report` turns results into Markdown tables with ranges
  and the A/A noise floor.
- `generate`, `ingest` and `upload` write TPC-H `lineitem` as Vortex files and
  put them in a bucket (no workload here reads them yet).

`spiced` runs remain the evidence for a change to the product; this tool
explains them, sweeps settings that are not user surface, and repeats a
scenario in minutes.

## Quick start

Build it one way only, so results compare (the report flags builds that
differ):

```bash
cargo build -p warm-tier-bench --release
B=target/release/warm-tier-bench

# Point lookups: cold (first lookup of each key), warm, after a restart.
$B workload lookup --store mem --files 8 --file-mib 32 --keys 4096 --secs 10

# Hot lookups with scans of other files running during them, cache 256 MiB.
$B workload scan-hot --store mem --file-mib 64 --disk-mb 256 --phase-scale 0.3

# The mixed workload at a tenth of its size.
$B workload mix --store mem --size-scale 0.1 --warm-secs 10 --secs 20 --disk-mb 768

# A recorded access log, 4× faster than recorded.
$B workload replay --store mem --speed 4 \
  --log /path/to/access.log

# A suite with its report.
$B suite tools/warm-tier-bench/suites/canary-slow-read.toml --store mem
```

Add `--out results.jsonl` to append the lines to a file (stdout always gets
them), and `--name`, `--label`, `--tag` to label them. A run whose result
line cannot be written fails. `warm-tier-bench report DIR|FILE...` finds
`suite.toml` beside the results; for results not written by `suite`, name
the reference arm with `--reference <arm>`.

## The store

| `--store` | objects live in | latency added (`--profile`, default) |
|---|---|---|
| `mem` | process memory, written at the start of each run | `s3` |
| `dir` | `--data-dir` (`WARM_TIER_BENCH_DATA_DIR`); kept across runs, rewritten only when a size differs | `s3` |
| `s3` | an S3-compatible bucket (`--endpoint`, `--bucket`, `--prefix`, `AWS_*` credentials) | `none` |

The latency model (`src/modeled.rs`), per GET: first byte log-normal, then the
payload at 90 MB/s per request on one 1,250 MB/s link shared in call order.

| profile | first byte | note |
|---|---|---|
| `s3` | median 25 ms, P99 100 ms | |
| `s3tail` | as `s3`, and 1 % of GETs wait 2–10 s | heavy tail |
| `express` | median 4 ms, P99 10 ms | |
| `none` | nothing | for a real endpoint, or for counting only |

HEAD and LIST pay the first byte; PUT and multipart carry no modeled latency
(they take only the in-memory or disk write), so upload latency on `mem` and
`dir` measures the cache's write path alone. The
model has no throttling, retries or connection setup, so it is kinder than S3
at the tail. The store layer counts GETs, bytes, HEADs, PUTs, and refetches: a
GET of a block (at the cache's block size) an earlier GET already fetched.

The cache's volume is fixed and roomy (1 PiB free), so `--disk-mb` alone sets
its capacity whatever the machine's free space. Its directory is a fresh
temporary directory per run unless `--cache-dir` is given.
The warm tier keeps open at most half the shell's open-file limit of slab files (`ulimit -n`); `spiced` raises its own limit at startup, so run the tool with `ulimit -n` of at least 16384 to measure what `spiced` would do.

### Against RustFS

```bash
docker run -d --name warm-tier-bench-rustfs -p 9000:9000 \
  -e RUSTFS_ACCESS_KEY=cachebench -e RUSTFS_SECRET_KEY=cachebench-secret \
  rustfs/rustfs:1.0.0 /data
export AWS_ACCESS_KEY_ID=cachebench AWS_SECRET_ACCESS_KEY=cachebench-secret AWS_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://warm-tier-bench
$B workload mix --store s3 --endpoint http://127.0.0.1:9000 --bucket warm-tier-bench \
  --size-scale 0.1 --warm-secs 10 --secs 20 --disk-mb 768
```

The first run writes the workload's objects (skipped later when the sizes
match). Profile `none` is the default on `s3`; put a latency proxy (toxiproxy)
in front of the endpoint for network latency, or add `--profile s3` for the
model on top.

## Workloads

Every object's bytes follow from its path, so every byte read is checked
against the source; a run with a wrong byte fails. Reads above 64 KiB are checked on the blocking pool, so the check does not hold a worker of the runtime under test. Objects are named as
Cayenne names them (`<root>/cayenne/v1/datasets/<table>/data/g<gen>/<n>.vortex`,
deletion vectors under `deletions/…arrow`), so the shipped binding decides
what is cached. A request's latency counts from when it was due, not when it
was sent. Lookup reads of 4–64 KiB are lookup-class; requests slower than
`--timeout-ms` (10 s) are counted as timeouts, not samples: percentiles come
from completed requests only, so a timeout makes them look better, not worse.
The report names the timeouts beside every latency comparison and flags any.

### `lookup`: first and warm lookups

`--keys` (16,384) fixed positions of 4–64 KiB (`--read-kib-min/max`) in
`--files` (16) files of `--file-mib` (64). Phases:

- `cold`: each key once, in a fresh cache, at `--rate` (2,000/s): every lookup is a first lookup (block-size question: what a miss costs);
- `warm`: random keys for `--secs` (30);
- `restart` (`--restart on`): the cache is closed and opened again on its directory (`open_secs`), then as `warm`. `--page-cache evict` drops the cache's files from the OS page cache first (macOS).

Budget default 2,048 MiB.

### `scan-hot`: a scan during hot lookups, cache smaller than the data

`--files` (8) of `--file-mib` (184); 16,384 hot positions of 4–64 KiB in the
first `--hot-files` (2) files, looked up at `--rate` (2,000/s) from `hot-warm`
to the end. Phases: `scan-0` (a cold scan of the other files, no lookups),
`hot-warm` (30 s), `hot-steady` (30 s), then `--scans` (3) times: `scan-<i>`
(a full scan of the other files, 16 MiB reads, 8 in flight, lookups running),
`after-<i>` (15 s) and `late-<i>` (30 s). `--phase-scale` multiplies the
timed phases. Budget default 512 MiB. Refetched MiB per scan phase is the hot
data the scan pushed out.

### `mix`: several tables, reads and writes together

The layout study's mixed workload. At `--size-scale 1`:

| table | files × size | role |
|---|---|---|
| `a` | 12 × 128 MiB | analytical reads (2 of 3 queries) |
| `b` | 8 × 64 MiB | lookups, analytical reads (1 of 3 queries) |
| `c`, `d`, `g` | 8 × 64, 16 × 16, 64 × 2 MiB | lookups |
| `e` | 8 × 32 MiB | lookups; replaced every `--refresh-secs` (15) by uploads through the cache, then the old generation evicted (`evict_unreferenced`) and deleted |
| `f` | grows | ingest: a 256 KiB data file and a 24 KiB deletion vector per tick, through the cache; lookups read the newest file old enough and not read yet (class `fresh`), else one of the 16 files read first most recently (class `lookup`) |
| `h` | 8 × 128 MiB | one cold full scan at a third of the measured window |

Lookups at `--lookup-rate` (2,000/s) pick one of `b c d e f g` uniformly and a
file 90 % of the time in its first quarter; a pick of `f` reads the newest
committed file at least `--fresh-min-age-secs` (0) old that no lookup has read
yet, class `fresh` (its age since the commit is recorded, `fresh_age`), and
when there is none, one of the 16 files read first most recently, class
`lookup`; before any file was read, a file of `g`. A repeat read takes only a
file already read, so `fresh` is each file's first read whatever the write
rate, and repeat reads of `f` count as `lookup`. With `--fresh-min-age-secs N`
a first read takes the newest file at least N seconds old, which measures a
new file first queried after the warm tier had time to free its copy; files
younger than N are not read at all. With 0 the repeat files are the newest
ones whenever every file was read. Sizes follow the recorded mix (62 %
4–64 KiB, 35 % 64 KiB–1 MiB, 3 % 1–8 MiB), or 4–64 KiB with `--lookup-sizes
small`. Analytical queries at `--query-rate` (0.5/s) read 4 runs of 1–16 MiB
per file of their table, 8 in flight; class `query` is the whole query, class
`analytical` each read; the reads of a query, and of the scan of `h`, each run
as their own task, so one read's byte check does not delay the others.
Uploads share `--write-mib-s` (32; the layout study's high rate was 256),
half each to `e` and `f`, open loop. Phases `warm`
(`--warm-secs`, 30) and `measured` (`--secs`, 60). Budget default 6,144 MiB.

### `replay`: a recorded access log

`--log` is an Envoy access log, one JSON object per line (`t` start time in
seconds, `m`, `p` as `/<bucket>/<key>[?query]`, `r` Range, `in`, `out`, `c`):
the format of the write-through study's logs
(`/Volumes/envoy_ssd/agent-tasks/15971-node-disk-cache/write-through/runs/*/access*.log`).
Replayed at their recorded start times divided by `--speed`: successful
requests on data files and deletion vectors (ranged, open-ended `bytes=N-`,
suffix `bytes=-N` and whole GETs, HEADs, PUTs, multipart uploads with each
part at its time, DELETEs). Metastore requests are left out. Bulk deletes
(`POST /<bucket>?delete`) carry their keys in the request body, which the log
does not record, so they are counted (`bulk_deletes_not_replayed`, and a
warning; as `reader` the replay then never evicts the files the recorded run
retired) but not replayed. Objects read before the log uploads them are
written first, sized by the furthest byte read; a read sees an object at the
size the latest upload before it left it. `--role writer` uploads through the
cache; `--role reader` uploads past it (another node's files) and evicts
deleted files as the reconciler does. `--limit-secs` replays the start only.
Reads up to 1 MiB are class `lookup`, larger ones `analytical`; HEADs and
DELETEs are class `metadata`. Class `upload` mixes single PUTs (latency of
one request) and multipart uploads (latency from the first part's due time to
the completion), so its percentiles depend on the log's mix of the two. Limits: a log
taken with the cache off holds what reached the store below that run's memory
cache; open-loop replay cannot slow the requests that depended on a slow one,
so queueing is understated.

## Knobs (one at a time)

| option | default | changes |
|---|---|---|
| `--arm disk\|none` | `disk` | `none`: the store alone, the no-cache baseline |
| `--disk-mb` | per workload | the cache budget |
| `--block-kib` | 1024 | block size |
| `--slab-mib` | 16, or an eighth of a budget under 128 MiB | slab size, of both write streams |
| `--eviction value-per-byte\|least-recently-read` | `value-per-byte` | which slab a reclaim takes first: least worth per byte by the read-frequency sketch (shipped), or the slab whose newest read is oldest |
| `--write-through on\|off` | `on` | `off`: uploads through the cache are not copied into it |
| `--single-flight on\|off` | `on` | `off`: concurrent reads of a missing block each fetch it, and a read does not take a block from the queue of local copies of a new file |
| `--merge on\|off` | `on` | `off`: one block per GET and one GET in flight (no merging of adjacent misses, no read-ahead) |
| `--write-through-backlog-mib` | 256 | uploaded bytes held for write-through; past it an upload's bytes are not cached |
| `--write-queue` | 256 (blocks) | read fills queued for their entry writes; past it a GET's fills are dropped |
| `--concurrent-writes` | 4 | entry writes running at once |

They set `object_store_cache::testing::Tuning` (feature `test-util`); the
defaults are the shipped behaviour. This crate enables `test-util` on
`object-store-cache` as a normal dependency, so a workspace-wide build, lint
or test compiles `object-store-cache` with it for every crate, `spiced`
included. Release builds (`cargo build -p spiced`, the workspace's default
member) do not, and with the feature on every knob still defaults to the
shipped behaviour.

## Canaries

`--canary slow-read` adds 100 µs to every blocking read of the cache's disk
(the slab store's read hook; a lookup reads one block per hook call). The
delay is a spin to a deadline, since an OS sleep of 100 µs takes about 160 µs
on macOS; each phase line reports the delay actually planted
(`run_canary_planted`), which preemption on a loaded machine can lengthen.
A spin occupies a core for the whole delay, so with several reads in flight
the canary's effect includes CPU contention between them, not only the added
disk latency; it overstates a real 100 µs device delay under concurrency.
`--canary refetch` sends every 1,000th lookup to the store past the cache: one
extra refetch per 1,000 lookups, exactly. Run a suite's canary
(`suites/canary-*.toml`) before using the suite to decide anything smaller:
a suite whose canary does not read HIGHER cannot see the effect.

## Output

One JSON line per run and phase:

| field | meaning |
|---|---|
| `kind`, `name`, `arm`, `label`, `tag`, `seed`, `run_id`, `step` | the run (`run_id`: start time and process id; `step`: the suite step, set by `suite`) |
| `bin_sha256` | SHA-256 of the binary that ran, so arms built differently never share an identity |
| `run_end` | `true` on the run's last line, written once it finished without wrong reads, panics or failed writes |
| `git`, `src` | the workspace commit and this crate's source hash |
| `store`, `profile`, `disk_mb`, `knobs` | the configuration (`knobs`: block, slab, eviction, write-through, single flight, merge, write-through backlog, write queue, concurrent writes, canary) |
| `phase`, `secs` | |
| `classes.<class>` | per request class (`lookup`, `fresh`, `analytical`, `query`, `scan`, `upload`, `metadata`): `offered` (requests sent), `completed` (= `n`, the latency samples), `errors` (of them `errors_not_found`), `timeouts`, `panicked`, `unfinished` (none of these when the line was written); `offered_rps` over the span of due times and `achieved_rps` over the span of completions (neither counts drain or settle; null below two requests; meaningful for the open-loop classes `lookup`, `fresh`, `query`, `upload`, not for the closed-loop `scan` and `analytical` reads, sent as soon as one in flight ends); `p50_ms`, `p99_ms` (null below 1,000 samples), `p999_ms` (null below 10,000), `max_ms`, `over_20ms`; `send_late_p99_ms`, `send_late_max_ms` (how late the load generator sent requests after they were due); `mib` |
| `store_gets`, `store_get_bytes`, `store_heads`, `store_puts`, `store_put_bytes` | requests that reached the store in the phase |
| `refetched_blocks`, `refetched_bytes` | of those GETs, blocks an earlier GET had fetched |
| `cache` | the cache's counters in the phase (`null` on `--arm none`): `accesses`, `hits`, `hit_ratio` (blocks), `fetched_bytes`, `inserted_read_bytes`, `inserted_write_bytes`, `evicted_size_bytes`, `evicted_unreferenced_bytes`, `dropped_queue_full_bytes`, `dropped_no_room_bytes`, `dropped_changed_bytes`, errors and timeouts by kind; and at the phase's end `resident_bytes`, `used_bytes`, `capacity_bytes`, `entries` |
| `run_verified_bytes`, `run_wrong_reads` | run-wide so far, not per phase: bytes checked against the source, reads that did not match (must be 0) |
| `drained` | the phase's requests all ended before its line was written |
| `run_canary_planted` | `--canary slow-read`, run-wide so far: `reads` delayed, `mean_us` and `max_us` of the delay actually planted (`null` without the canary) |
| `open_secs` | `restart` phases: the reopen |
| `table_e_refreshes_failed` | `mix`: refreshes not published because an upload failed |
| `fresh_age`, `fresh_store_reads`, `fresh_never_read` | `mix`, with `fresh` reads: the files' age at their first read (`n`, `min_ms`, `p50_ms`, `p99_ms`, `max_ms`); first reads that reached the store (a GET of the file; a repeat read racing the first can add one); old-enough files dropped unread after 4,096 waited |
| `write_path` | the cache's write path in the phase (`null` on `--arm none`), from `object_store_cache::testing::take_write_path` (feature `test-util`; no metric or log carries it): queue-full drops by where (`dropped_fill_queue_bytes`: a read's fills, the fill queue full; `dropped_backlog_full_bytes`: uploaded bytes, the write-through backlog full; `dropped_partial_after_gap_bytes`: the rest of a block a backlog gap cut short; `dropped_other_queue_full_bytes`: the cache's queue-full count less those three, 0 unless a site is missed), `backlog_held_bytes` at the phase's end and `backlog_peak_bytes` since the previous phase's line, `upload_lane_waits` and `upload_lane_wait_ms` (upload blocks that found the upload lane, 64 blocks, full), and `commit_to_insert` (per upload whose last block was inserted: `n`, `p50_ms`, `p99_ms`, `max_ms` from the store's answer to that insert) |
| `bulk_deletes_not_replayed`, `role`, `requests` | `replay` |

A phase's line is written once the requests scheduled in it end, so a slow
request is counted, not dropped at the boundary. Store and cache counters run
from the later of the phase's start and the end of the previous phase's
drain (its last request) to the end of this phase's drain. They are counted
per store and cache, not per request, so the next phase's requests sent while
this phase drains have their GETs and cache accesses counted in this phase,
and this phase's requests still in flight after its drain limit count in the
next one. Each boundary moves counts one way only, so totals over a run are
exact; a phase's counters are exact when the previous phase drained before
this one's first request. The cache counts a read's accesses when the read starts
and its hits when it ends, so a read in flight across a boundary can still put
a phase's `hit_ratio` slightly above 1 (seen: 1.0003). Any request task that
panics fails the run.

Requests are sent from a timing thread per load generator: an OS sleep to
150 µs before each due time, then a spin, so it spins at most 150 µs per
request (at 2,000 requests/s, 30 % of a core) and no Tokio worker spins.
Tokio's timer would fire up to 1 ms late and add that to every open-loop
latency. `send_late_*` shows the lateness that remains: P99 0.07 ms at
2,000/s on a lightly loaded laptop, and milliseconds when the machine is
saturated, which then shows in the latencies too.

## Suites

```toml
name = "slab-size"
repetitions = 5          # runs per arm; seeds are `seed + rep`
aa = "shipped"           # this arm runs twice per repetition: an A/A check
reference = "shipped"    # the arm the others are compared with

[[arm]]
name = "shipped"

[[arm]]
name = "slab64"
args = ["--slab-mib", "64"]
# bin = "/path/to/other/warm-tier-bench"   # another build: A/B of a code change

[[step]]
kind = "scan-hot"
args = ["--disk-mb", "2048"]
seed = 1
```

`warm-tier-bench suite FILE [--store …] [--profile …] [--out-dir …] [--dry-run]`
runs every step on every arm per repetition, the arm order rotated each
repetition, one fresh process per run, into
`<out-dir>/<name>-<timestamp>/`: `results.jsonl`, `suite.toml`,
`commands.txt`, `runs.log`, `src-<hash>/` and `report.md`.
`suites/` holds the two canaries and an A/B template (`ab-build.toml`).

## Reading a report

- **Sources**: each source hash in the results against its snapshot, with
  how that binary was compiled; "BUILD SETTINGS DIFFER" when arms were
  compiled differently.
- **Wrong reads**: anything but 0 invalidates the results.
- **PROBLEMS** (at the end): wrong reads in any line; `a14` opens whose
  digest differs from the `modeled` arm's, or that have no `modeled` run to
  check against; lines missing a field a correctness check reads; lines whose
  `bin_sha256` is `unknown` (the binary could not be hashed); and runs
  `suite.toml` plans (arm, step, repetition) with no complete result (a run
  is complete with its `run_end` line). `report` still prints the report and
  then exits 1. A run with wrong reads itself fails, so `suite` stops at that
  run and writes no report; `report` on its directory then shows why.
- **Tail latency and counters**: per workload group, phase, class, arm and
  repetition.
- **Write path** (lines with `write_path`): per phase, arm and repetition,
  MiB inserted from uploads, queue-full drops by where, the backlog at the
  end and its peak, upload-lane waits, commit → insert P50/P99, and `fresh`
  first reads with their age and how many reached the store. Values only, no
  verdicts.
- **Comparisons**: per phase, class and metric (P99, P99.9 when it has 10,000
  samples, max, refetched MiB, store GETs, P50; timeouts, errors not found
  and other, panicked, unfinished requests, undrained phases), each arm's
  median over repetitions (and range) against the reference's. A metric is
  HIGHER or LOWER only when every repetition of the arm lies outside the
  reference's range (touching ranges overlap); otherwise "inconclusive", with
  the change of the medians, since overlapping ranges do not show the arms
  are the same. "No change" only for a value equal in every repetition of
  both arms, or failure counts of 0 in both. Below 5 repetitions of either
  arm the verdict is "insufficient repetitions". Failure counts per run
  follow the same rule (MORE or FEWER only when the ranges separate) and are
  flagged whenever either arm has any. Latency rows name the timed-out
  requests their percentiles leave out and the phase's other failures
  (errors, panicked or unfinished requests, undrained phases). The `reps`
  column is repetitions with a value over repetitions expected (the suite's
  `repetitions`), for the arm and the reference; INCOMPLETE when some have
  no value (under the sample gate, or a run that never finished), so the
  survivors give no verdict. MISSING: one arm has no value at all for the
  metric in the phase. The P50 row is a sensitivity check (can the suite see
  the effect at all), not a tail-latency result.
- **Reading many rows**: identical arms read HIGHER or LOWER 2 / C(10, 5) =
  0.8 % of the time per row at 5 repetitions, and a report has dozens of rows
  per arm, so one flagged row among many is expected by chance (about one in
  three reports of 46 rows has one). Trust a difference that shows in related
  rows together (P50, P99 and P99.9 of a phase, or GETs and refetched MiB)
  and not in the A/A copy's rows; rerun to confirm a lone flagged row.
- **A/A differences**: per metric, the median and largest difference between
  an arm and its A/A copy in the same repetition, for reference only: as a
  floor for the difference of medians, it flags identical arms 25–35 % of the
  time.

Two result lines for one arm, repetition and phase stop the report: two runs
were written to one `--out` with the same arm and `--label`.

Counters (store GETs, refetched MiB) are deterministic per seed up to timing
and are the primary signal for a code A/B; latency is secondary.

## `a14`: cold opens

`a14 gen --dir D` writes synthetic metastore objects (checkpoint root, tail
batches, pages, deletion vectors, PK-index pages) and Vortex footer regions as
sparse files; `a14 fill --dir D --cell C --cache-dir X` fills a cache with a
cell (data files and deletion vectors only, as `spiced` caches);
`a14 run --dir D --cell C --arm modeled|disk|disk-nopc --opens N --out F`
reads the cell with the cold-open pattern (head; root and batches in
parallel; pages; deletion vectors; 16 in flight), one JSON line per open.
Each line's `digest` sums one digest per read that binds its bytes to the
object and offset; the report checks every arm's digest against the
`modeled` arm's (the store read directly) for the same cell, seed and open,
so run `modeled` beside the cache arms.
`disk` reopens the filled cache per open; `disk-nopc` drops its files from the
page cache first. `a14 cells` lists the cells. Unlike `workload`, `a14` opens the cache on
the real volume, as `spiced` does: on a nearly full disk the cache gives
itself no room and `fill` reports everything dropped, so put `--cache-dir` on
a volume with free space.

```bash
$B a14 gen --dir /tmp/a14 --cell footers-1tb-170
$B a14 fill --dir /tmp/a14 --cell footers-1tb-170 --cache-dir /tmp/a14-cache
$B a14 run --dir /tmp/a14 --cell footers-1tb-170 --arm disk --cache-dir /tmp/a14-cache --opens 3 --out /tmp/a14.jsonl
```

## Test data (`generate`, `ingest`, `upload`)

```bash
$B generate --sf 10                                   # DuckDB CLI on PATH
$B ingest --parquet lineitem.parquet --table lineitem # alias: load
$B upload --store s3 --endpoint http://127.0.0.1:9000 --bucket warm-tier-bench --table lineitem
```

## Sources with every result

`build.rs` embeds this crate's files in the binary, plus `BUILD` (the
workspace commit and `dirty=yes|no|unknown`), `uncommitted.diff` (`git diff
HEAD` over the whole workspace) and `untracked.txt` (SHA-256, size and path
of each untracked, not ignored file; files over 64 MiB by size only, nested
repositories by name; `warm-tier-bench-data/` and `warm-tier-bench-results/` are
gitignored, at any depth), and in `BUILD` the profile (named by the output
directory, so `release-lto` is not `release`), opt level, debug info,
target, `RUSTFLAGS` and rustc version; features are not recorded, since a
build script sees only its own crate's. The build script runs on every
build, since any path in the workspace can change the diff: each cargo
command that builds warm-tier-bench recompiles it (about 1 s checked, 17 s
release). `workload --out`, `a14 run`
and `suite` write them next to their results as `src-<hash>/`, and every
result line carries the hash (`src`). `report` recomputes it and stops when
a line has no hash, a snapshot is missing or does not match, a build did not
know whether its tree was dirty, or one arm's lines come from two builds (a
build: the source hash and the binary's SHA-256). Arms from different builds
(an A/B of a code change) are expected, and each arm's build is listed.
