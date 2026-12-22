# Indexed upsert validation

A dataset that takes gated transactional writes (`write_mode: acceleration`, a
sink source, or durable write-back) gets an internal lookup index on a single
non-nullable primary key, without a Spicepod setting, when the table is an
unpartitioned file-mode upsert table with conflict detection on and is not
pinned to `deletion_mode: position`. The same runs
serve point queries and build a batch-sized existence view for the off-lock
staged upserts those transactions write. Other tables keep no automatic index:
their writes validate under the write lock against the shared key cache and
would pay the index's memory and backfill for nothing. The developer-only
`without_indexed_upsert_validation()` control selects the ordinary validator
for comparisons, and `with_automatic_primary_key_index()` enables the index
on a table built outside the accelerator.

Supported keys are Int64, UInt64, Int32, UInt32, Utf8, LargeUtf8 and Utf8View.
Integer index words are exact. String words identify candidates whose stored
Vortex values are read and compared before classifying conflicts. Probing the
index runs on the blocking pool; reading the stored values stays async.
Existing key encodings, persisted index formats and object-native commit
publication are unchanged. No key migration or user index declaration is
required.

Staged validation requires full captured warm/protected file coverage, effective
key deletion mode (`auto` keeps a small table on local disk on position deletes
until it outgrows them), and no inline or memory-tier rows, cold files, or unpublished
staged keys. Ineligible states and insufficient probe budgets use the ordinary
validator. Missing coverage requests the existing background backfill. When the
only key missing runs is the automatic primary key, as on the first open after
an upgrade, the backfill runs in the background; explicit indexes keep their
blocking startup catch-up. The pinned view includes deletion state and retention
protection; candidates are checked for position and sequence visibility.
Commit-time OCC is unchanged.

```sh
cargo nextest run --cargo-profile release -p cayenne --test integration indexed_upsert
cargo bench -p cayenne --bench indexed_upsert
```

The benchmark uses the object-native catalog and real Vortex files in an
in-memory object store. Both arms share the same indexed table; only validation
differs. It records 1,000 A/A and 1,000 alternating A/B pairs at two table sizes,
in freshly loaded and fully compacted states, with 256 incoming rows (half
existing keys). The compacted state also exercises the existing persisted
primary-key checkpoint path when available. Each timed operation stages a write
and checks its row count, then rolls it back outside the timer. The committed
rows are checked against the fixture after the run, and an acknowledged
upsert checks publication. These numbers measure staging, **not acknowledged
end-to-end ingestion throughput**. Point-query measurements compare both the same existing index with indexed validation and a primary-key-only table with no lookup index. The latter measures
the benefit of sharing the existing lookup index across reads and writes; it is
not a new query algorithm. Each comparison includes an A/A noise run.

A separate acknowledged-upsert comparison uses two independent indexed tables
starting at 65,536 rows. Each receives 1,024 identical 256-row transactions,
half updating existing keys and half adding new keys. It runs A/A, then A/B,
with alternating order. A full compaction every 64 transactions is included in
the timed operation; ordinary-upsert P99 is also reported over 1,008 samples.
All final rows are compared with an ordered-map oracle.
The inclusive timer includes maintenance after acknowledgement; it measures a
serial write/maintenance cycle rather than API acknowledgement latency. The
in-memory object store measures engine and coordination work without remote
network latency; these results are not a production object-storage throughput
claim. Native-batch counts show how often indexed validation was eligible.

Keep timings, plans, returned rows, hardware, exact commands, base SHA and the
working diff outside the repository. Do not run builds during timing. Production qualification still needs persistent-index memory, recovery and
committed ingestion under concurrent queries. It introduces no user
configuration or coordination service.

The larger query case uses 4,194,304 rows in a deterministic shuffled key order,
with the same 1,000-sample A/A and A/B point-query checks. It repeatedly probes
one fixed key after warmup; it does not measure a random-key cache workload. This complements the
small ordered-file cases rather than replacing them. Run it alone with
`cargo bench -p cayenne --bench indexed_upsert -- --query-scale`.

For sustained ingestion through the staged transaction interface, run one arm
per process and order fresh processes A/B/B/A:

```sh
cargo bench -p cayenne --bench indexed_upsert -- --throughput 32768 256 mixed none int 0
cargo bench -p cayenne --bench indexed_upsert -- --throughput 32768 256 mixed automatic int 0
```

Arguments are batch rows, transaction count, `insert|mixed|update`,
`none|automatic|index-only|backfill`, `int|string`, and concurrent point-query
clients.
`none` has no lookup index and the ordinary validator: what such a table does
without this change. `automatic` creates and maintains the automatic index
from the first write, so its seed and ingestion rates include the index's cost.
`index-only` maintains the same index but validates the ordinary way, which
isolates what keeping the index costs from what validating through it saves.
`backfill` seeds without the index, as an older release wrote the table, then
reopens with it and reports the time and memory until every file is covered.

Seed data is 1,048,576 rows. Each synthetic row has an Int64 key (or a 16-byte
string key that does not sort with the integer), an Int64 version, and 240
varied binary payload bytes: 256 logical bytes per row for integer keys and 264
for string keys (Arrow offsets and storage encoding are excluded). `insert`
means all-new keys through staged upsert transactions, not the separate CDC
append path. Mixed traffic updates existing seed keys for half its rows
(rounded up for odd batch sizes) and inserts new keys for the remainder.
Update-only traffic cycles through a deterministic permutation of the seed
keys.

Query clients run point lookups of random seed keys while the writes run; each
lookup must return exactly its key, once. After the writes drain, one client
runs 20,000 lookups of random seed keys (after a 1,000-lookup warmup) for P99
and P99.9, and the plan of one is printed. `INDEXED_UPSERT_QUIET_QUERIES=<n>`
changes the count, for an arm without an index whose lookups scan the table
(P99 needs at least 1,000, P99.9 at least 10,000). `INDEXED_UPSERT_PACE_MS=<ms>`
gives each transaction a minimum period, from batch construction through any
wait, to compare arms at one ingest rate. A paced run's rates measure the pace,
not what the arm can sustain, and its `throughput` line prints `pace_ms`. A
faster arm otherwise builds a larger maintenance backlog, and with it more
memory, in the same number of transactions. The run reports peak RSS through
the writes and drain, and the RSS, live and protected files, and index bytes
at each quarter of the writes and at each phase. `INDEXED_UPSERT_STOP_AFTER_DRAIN=1` ends
the run after the drain, for a heap profile of the writes alone: it skips the
lookups and both row validations, and prints `validation=skipped`, so its
numbers are not validated results.

The durable local object store lives in a fresh temporary directory. Set
`TMPDIR` to the desired persistent filesystem and record its mount; do not use
a memory filesystem for a disk-throughput claim. CPU sizing follows
`cpu-budget`; pin both arms to the same CPUs. Default inline buffering settings
are retained and compaction remains enabled, with key deletion mode and a 4 GiB
engine memory pool. It uses the engine's default configuration, not the
runtime's adaptive tuning or connector ingestion pipeline. One writer issues
sequential transactions; this is not a writer-concurrency saturation sweep.

The acknowledgement timer includes batch construction, the small key/version
oracle update, and every transaction through commit. Neither timer includes the
catalog state read at each quarter of the writes. The second rate includes
end-of-run catalog/metric observations and draining queued maintenance. It does
not promise all future periodic maintenance, retention or index persistence is
finished. Inspect quarter-window rates, live/protected files, retirement
counts, persisted runs and compaction outcomes for sustained maintenance.
Rates use decimal MB/s and committed logical input bytes. Percentiles are
reported only with enough samples (1,000 for P99, 10,000 for P99.9).

Every final key, version and payload is checked through a streaming SQL scan,
including duplicate rejection, against the generated history, both before and
after quiescing and reopening the catalog/provider. These checks are outside
timing. A graceful reopen is not a crash or power-loss durability test.
