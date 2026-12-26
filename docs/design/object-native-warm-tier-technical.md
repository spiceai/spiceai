# Cayenne object-native warm tier: technical design

Status: implemented, on by default
([#16893](https://github.com/spiceai/spiceai/pull/16893)). User-facing surface:
Enhancement [#15971](https://github.com/spiceai/spiceai/issues/15971).

## Summary

- Each Spice instance keeps the Cayenne data files it reads from an `s3://`
  `runtime.state.location` in a warm tier on local disk, so reads of data not
  in memory are served at local-disk speed, across restarts and (on the
  writer) through a store outage, a file the instance uploaded
  included (its modification time reads as the Unix epoch).
- It fills two ways: **read-through** (a block a read fetches is kept) and
  **write-through** (a file the instance uploads is kept as it is written).
- It is a generic `ObjectStore` wrapper that stores 1 MiB byte blocks of
  write-once files. It knows nothing about Vortex; one path rule decides what
  it may hold, and each table's committed state decides what it keeps.
- It is on wherever it applies (an `s3://`
  location under `cayenne_vnext: enabled`, outside a cluster), with no
  switch. Size and directory are automatic; `cayenne_warm_tier_mb` and
  `cayenne_warm_tier_path` set them ([Sizing](#sizing)).
- The object store (the cold tier) holds every byte and serves the reads the
  warm tier cannot. Results are identical with it on or off.

The warm tier is the tier as a whole: its directory, that directory's volume
and its size. The blocks are one component of it, kept in `blocks/`; the lock
in the tier's root is held for the whole tier.

Code: the `object-store-cache` crate is the warm tier's block component (block
store, read and write paths, freeing space); `crates/cayenne/src/disk_cache.rs`, the
table provider and `crates/accelerators/accelerator-cayenne/src/disk_cache.rs`
decide whether it is on, what it may hold, and reconcile it with committed
state.

## Where a read is served from

A Cayenne query reads data through three places. Hot, warm and cold name how
fast a copy is reached. The object store holds every byte; memory and
local disk hold copies of the parts read.

| Where | Holds | Size | After a restart | Point lookups, data 5.7× what memory holds |
|---|---|---|---|---|
| **Memory (hot):** footer cache and segment cache | Decoded Vortex footers and column segments | Segment cache 1/64 of memory, 256 MiB–2 GiB by default | Empty | 4,509 q/s with all data in memory |
| **Local disk (warm):** the warm tier | Raw 1 MiB blocks of data files and deletion vectors | GiB to TB, automatic ([sizing](#sizing)) | Kept | 3,908 q/s, P99 6.4 ms |
| **Object store (cold):** the location | Every file; the only authoritative copy | Unbounded | Kept | 646 q/s, P99 35 ms |

*Lookups: an earlier version of the warm tier, a local S3-compatible store behind a proxy adding 20 ms, 16 clients,
one run per arm, every answer checked. Details under
[Performance](#performance).*

```mermaid
flowchart TB
  Q["Query: Vortex reader"] --> F["Footer cache (memory)"]
  Q --> S["Segment cache (memory)"]
  F -- "not in memory" --> DS
  S -- "not in memory" --> DS["DatasetScopedStore (dataset prefix)"]
  W["Writer: put, upload, delete"] --> DS
  DS --> C["Warm tier wrapper"]
  C -- "resident" --> D[("Slabs on local disk")]
  C -- "not resident: merged ranged GET" --> M["MeteredStore (cayenne_data)"]
  C -- "HEAD, conditions the tier cannot answer, other paths" --> M
  M --> O[("Object store: runtime.state.location")]
  R["Reconciler per table"] -. "remove what the table no longer names" .-> C
```

The warm tier sits between each dataset's scoped store and the metered location
store, so it sees only byte-range reads and writes of objects; the Vortex
reader and its memory caches are unchanged. Because the warm tier sits above the
meter, `state_store_request_duration_ms{feature="cayenne_data"}` and the
`state_store_read_bytes_total` and `state_store_write_bytes_total` counters
for that feature count only real store traffic: for reads of files the
warm tier may hold, only the blocks not on local disk; writes,
deletes, listings, HEADs and other paths pass through unchanged. The metastore's own store (heads, batches,
checkpoints) is separate and does not pass through the warm tier.

One warm tier serves the whole process: one directory, one budget and one
read-frequency estimate, shared by every dataset. It sits between memory (hot)
and the object store (cold). In the code its types and modules are named
`NodeCache` and `disk_cache`.

## Goals and non-goals

Goals, in priority order:

1. **Same rows, always.** Identical results with the warm tier on or off. A file
   the table no longer names is never served. A warm tier error never fails a
   read the store can serve.
2. **One warm tier for every write-once file Cayenne reads from the store:** data
   files with their footers, deletion vectors, and the files this instance
   just wrote; checkpoint pages later, without a second one.
3. **Data larger than memory at close to local-disk speed**, for lookups and
   analytical queries, also while rows are inserted, updated and deleted. The
   yardstick is reading the same files from local disk; through `spiced`
   that comparison is not measured yet ([Performance](#performance)).
4. **A restart keeps the warm tier.** The first queries after a restart are served
   from disk.
5. **Lookups on data in the warm tier keep answering while the store is slow or down**
   (on the writer in v1). A file this instance uploaded reports the Unix epoch
   as its modification time ([Limitations](#limitations)).
6. **Nothing to set in the common case.** Disk and memory are bounded, and
   warm tier work stays off the query path.

Non-goals for v1:

- **A format-aware warm tier** (Vortex segments on disk). See
  [Decisions](#decisions).
- **Prefetch on a new node or reader.** Held until measured through `spiced`.
- **Keeping a dataset fully local** ("keep-local"). Needs its own
  Enhancement.
- **A warm tier shared between instances**, peer fetch, or a faster second bucket.
- **`file://` locations.** Already local disk; no warm tier is installed.
- **Cluster mode.** A cluster scheduler or executor keeps Cayenne data on
  local disk, so there is nothing for a warm tier to hold.

## Decisions

| Decision | Chosen over | What decided it | Section |
|---|---|---|---|
| **One generic warm tier of raw bytes under the object-store interface** | A cache of Vortex segments inside the reader; the two side by side | It holds data, footers, deletion vectors and uploaded files in one place, and can take checkpoint pages later; a segment cache holds Vortex data only and needs a second cache for the rest. 9 of 15 systems reviewed keep raw bytes on disk; 3 of them add a format-aware cache in memory, as Cayenne does. Cost: about 8 % fewer warm lookups per second than a segment cache with data 5.7× memory (3,908 against 4,236 q/s, one run each) and 16–24 % fewer at 92× (2,833–2,943 against 3,516–3,735, three runs each), through `spiced` on prototypes. A reader change that asks the warm tier for exact segments recovers most of it: 3,419–3,530 q/s at 92×. The first analytical scan is faster: 1,373 against 2,430 ms, 439 against 1,522 requests (prototype harness, three repetitions) | [What the warm tier holds](#what-the-warm-tier-holds) |
| **Blocks packed into append-only 16 MiB slab files** | One file per block, one sparse file per object, fixed slots | Layout benchmark (storage layer, macOS): all four layouts passed the crash gate and read equally fast; fixed slots took 2.5× the disk per useful byte; one file per block or per object means 1.9–2.6 M files per TB against about 70,000 slabs (the benchmark ran 256 MiB slabs). Kept on one condition: uploads and read fills must write to separate slabs, or a mixed workload refetches 3–5× more. Each writes to its own active slab | [On-disk format](#on-disk-format) |
| **1 MiB blocks** | 256 KiB, 2 MiB, whole files | First-lookup P99 125 / 126 ms at 1 MiB, 137 / 158 at 256 KiB, 143 / 127 at 2 MiB, noise 12.7 / 10.4 ms (prototype harness, S3 Standard profile). Whole files: first lookup 304–633 ms, and thrashing under a 512 MiB budget | [Read path](#read-path) |
| **Write-through: uploads are kept as they are written** | Read-through only | CH-benCH SF1 (a mixed transactional and analytical benchmark) data-file reads from the store per 15 min 3,811 / 3,506 → 281 / 388; first join after a full refresh 28–56 → 7–16 ms; 8 of 22 queries faster, none slower (write-through prototype, two runs per arm) | [Write path](#write-path) |
| **Remove a file from the warm tier at the first reconcile after it leaves the snapshot** | A retention clock in the warm tier; leaving it to the freeing of space when full | What the warm tier holds follows committed state, with no clock to tune. A scan of an older snapshot still reads a retired file from the store | [Reconciliation](#reconciliation) |
| **Free space a whole slab at a time, the slab worth least per byte by a read-frequency estimate** | Per-block LRU or W-TinyLFU (`moka`) | Slabs can only be freed whole, so per-block verdicts would be advice. Frequency and LRU were within noise (refetch ratio 1.127 against 1.125, spread 0.013; prototype harness) | [Budget and freeing space](#budget-and-freeing-space) |
| **Admit every block a read fetches** | A scan rule that streams large reads past the warm tier | A read streams in 8 MiB chunks, so admission does not hold a large read in memory; a new node that runs only analytical queries still warms. Cost through `spiced`: after a full scan through a 512 MiB warm tier, the next hot phase refetched 100–121 GETs; P99 unchanged, P99.9 about 28 ms for about one second | [Budget and freeing space](#budget-and-freeing-space) |
| **No prefetch in v1** | Footers, deletion vectors or whole files fetched when a table opens | Read-through plus write-through cover the cases measured through `spiced`; prefetch is held until measured through `spiced` | |
| **On by default, no switch** | Off by default behind a switch, as first shipped in #16893 | A switch is one more decision for every user; a size of `0` already disables the warm tier, and one that cannot hold data reports capacity `0` | [#15971](https://github.com/spiceai/spiceai/issues/15971) |

## How it works

### What the warm tier holds

It holds committed data files (`.vortex`, outside any `_staging*`
directory) and deletion vectors (`.arrow` under `deletions/`) under a dataset
folder's data path, `<location>/cayenne/v1/datasets/<folder>/data/`.
Everything else passes to the store unchanged. A block is named by store,
path, block size and block number ([keys](#identity-and-keys)). These
files are written once under unique names, so a resident block never needs
checking against the store again.

The rule is one predicate, `DiskCacheBinding::cacheable` in
`crates/cayenne/src/disk_cache.rs`. It classifies only the part of a path
under a dataset's data path (`DataFileKind::of`), so the location's own prefix
never makes an object eligible. It relies on three things Cayenne already
guarantees:

- **Unique names.** Each write mints a fresh UUIDv7 write id; deletion vectors
  take UUIDv7 names; a recreated dataset takes a new folder; a retry writes
  new keys.
- **Committed state lists the files.** A scan reads its file set from
  manifests and never lists, and the same state gives reconciliation the live
  and retired sets.
- **One store per dataset.** Every data read, put and delete goes through the
  dataset's `DatasetScopedStore`, which refuses paths outside its prefix.

Never held, passed to the store unchanged:

| Request | Why |
|---|---|
| HEAD | Metadata is the store's answer. A HEAD always goes to the store, including for a file this instance wrote |
| Reads with `If-None-Match`, modified-since, unmodified-since or a version | Only a single `If-Match` can be answered from the recorded ETag |
| Heads, manifests, batches, checkpoints, staged files | Rewritten, conditionally replaced, or not committed |
| Lookup-index runs (`_lookup_index/**/*.run`) | Written with an unconditional `put` under a name not derived from their bytes, so a path can hold other bytes later |
| Lists, and empty or invalid ranges | The store returns its own result or error |
| Any location that is not `s3://` | No warm tier is opened |

### Read path

What happens: a read is split into 1 MiB blocks. Blocks on disk are read and
verified; missing blocks are fetched from the store in merged GETs, handed to
the query, and written to disk afterwards. Two reads of one block cost one
GET. A slow or failing warm tier disk sends the read to the store.

1. **Size.** The object's size comes from its record, which every entry
   carries and which survives a restart. With no size on record, the read
   sends the block-aligned GET it would send anyway, the store clamps it, and
   the answer's size becomes the read's; it looks blocks up first only when
   another read recorded the size while this one was claiming them. A cold
   read sends no HEAD. `get_opts` also returns a modification time; a read served
   wholly from disk whose record has none (an upload reports none) returns the
   Unix epoch for it and sends no HEAD. Only a read with no record at all sends one.
2. **Ticket and claim.** The read takes a ticket recording the object's
   removal generation (`generation` in `node_cache.rs`), then claims every block in the process's in-flight
   map before looking any up. A block another read holds is awaited. Query
   reads count each block in the frequency sketch.
3. **Look up.** Claimed blocks are read from the slab store in one batch:
   adjacent entries with one `pread` of only the 64 KiB chunks that cover the
   range, independent runs as up to 16 jobs on the warm tier's reader threads.
   Each warm tier has one reader thread per core of the CPU budget, 16 to 64,
   which is also the most of its reads a stalled disk holds. They take jobs from their own
   bounded queue, which takes no lock while the threads are busy, not from
   Tokio's blocking pool, whose single queue mutex every `spawn_blocking` in
   the process contends on. Each entry's header,
   key, length and per-chunk CRC32C are checked; a corrupt entry is tombstoned
   and refetched. A lookup the disk does not answer within 1 s is counted in
   `cayenne_tier_errors{operation="read_timeout"}` and those blocks are read from the store,
   not written again.
4. **Fetch.** Missing blocks are grouped into runs of consecutive blocks, each
   one ranged GET of at most 8 MiB, 16 GETs in flight per read, each GET its
   own task so a cancelled query does not cancel a fetch others wait on. The
   store must report the size the blocks are keyed by and return exactly the
   bytes asked; otherwise the size is forgotten and the read goes to the
   store. A store error is returned as the store's own error.
5. **Shared waits.** Blocks claimed by other reads are awaited until one
   shared deadline, 1 s. A block whose fetch failed or did not finish in time
   is read from the store directly, without writing an entry.
6. **Write after return.** Fetched blocks are queued for writing and the read
   returns at once. The queue holds 256 blocks (twice one read's 16 × 8 MiB
   burst) and four writes run at once; a GET's blocks are queued all or none,
   and a GET with no room is dropped and counted in the warm tier's statistics
   (not published as a metric). The queue and writers hold at most
   256 × 1 MiB + 5 × 8 MiB = 296 MiB. A block stays in the in-flight map until
   its write finishes, so a read in between gets it from memory.

**Large reads.** A `get_opts` read of any size streams in chunks of one GET
(8 MiB): it reads the first before returning and keeps up to 16 ahead of the
caller, so a slow consumer stops further fetches and memory stays bounded.
Every read is pinned to one version of the object (e-tag or version, sent as
`If-Match` or a version); if the object changes through the wrapper or around
it, the stream ends with an error rather than mixing bytes of two versions. A
reconcile that removes the file from the warm tier, or the warm tier turning off, is not a change:
the stream finishes from the store, still pinned, and admits nothing more.
`get_ranges` serves its ranges four at a time under the same checks.

**Compaction** reads data files through the same wrapped store as queries, so
on the writer it is served, fills the warm tier and counts in the sketch like a
query.

### Write path

What happens: deletes, renames, copies and uploads through the wrapper remove
the path from the warm tier durably before the store sees them, so a deleted file is never
served, even after a restart. An upload's bytes are written to the warm tier as
it runs and served only once the store holds the file. Neither the upload nor
any read waits on the warm tier's disk.

**Remove before delete.** For each batch of a `delete_stream` (at most 1,024
paths), the paths the warm tier may hold are removed durably (taken out of the index,
fenced, tombstoned) before the batch goes to the store, and no fill of them
lands until the store reports them deleted. Every data delete reaches
`delete_stream`: the retirement sweep, the orphan sweep, dropped folders and
`file_create` reloads. A crash between the two leaves an object still in the
store and not resident: one refetch. Puts, uploads and copies remove their
target, and renames their source and target, the same way.

**If a durable removal fails**, the warm tier turns itself off for that namespace,
writes and syncs `<warm tier dir>/blocks/DISCARD`, and forwards the change. The next open
finds the marker and starts empty. If the marker cannot be written either,
the failure is counted and the change still goes ahead: the warm tier never
blocks a delete or overwrite. It then relies on write-once names: entries left
behind belong to a path never written again, and the next reconcile or
reclaim removes them.

**Write-through.**

- **Begin.** The path is removed and held; the upload's ticket owns the hold,
  so only its own entries are admitted and reads go to the store.
- **Feed.** A multipart upload feeds each part as `put_part` is called; a put
  feeds its payload once the store returned `Ok`. Each payload reserves its
  length in a 256 MiB write-through backlog and is handed, as a refcounted
  clone, to the upload's task; the caller never waits. The task cuts blocks
  and queues them on an upload lane of 64 blocks that takes turns with the
  read-fill lane. A payload with no room in the backlog is dropped and
  counted; the whole blocks around it are still written.
- **Complete.** When the store reports the upload done (every part `Ok`), one
  step releases the hold and gives the object's record the size, e-tag and
  version the store reported, so reads use the blocks at once. This happens
  only if no other change of the path started or ended meanwhile.
- **Fail.** A refused put, a failed or dropped part, an abort, a dropped
  upload, or an overlapping delete, rename or copy removes the path again,
  removing the blocks queued and written.
- **Crash.** Blocks written before a crash have no size on record, so they
  are not served until a read learns the object's size from the store. The
  next reconcile removes them if the catalog does not record the file; a file
  whose upload completed and committed keeps them, and its write-once name
  means they hold its bytes. An overwrite of the path followed by a crash
  mid-upload could serve stale blocks once a read learns the new size;
  Cayenne's write-once names exclude it.

Uploads claim no blocks, so a read during an upload fetches from the store
rather than wait. A reconcile leaves alone a path still uploading.

**Out-of-band changes.** A read the store answers with `NotFound` forgets the
object. A read that sees another size or version removes the path from the warm tier. A rewrite
around the wrapper whose reads are all served from disk is not seen, which is
why the path rule admits only write-once files. The warm tier never deletes from
the store; readers never delete data files at all.

### Reconciliation

What happens: each table periodically compares the warm tier with its committed
state and removes every held file its current snapshot does not name, except
files a commit is about to make readable.

The table reads its files from the object-native catalog
(`cacheable_files`): live data files and deletion vectors. It adds the files
its own writes hold (`uncommitted_files.rs`) and those the catalog records for
a snapshot that is not live yet, such as a compaction's output. Both were
written through the warm tier before the commit that makes them readable, and
removing them would leave that commit's first queries to the object store. A
write holds its files once all of them are uploaded, so a round that overlaps
that moment can still remove them. A cancelled write or an interrupted
commit can leave files kept with no commit to come; their blocks leave when
their space is needed. The crate's
`evict_unreferenced` takes the namespace, the dataset prefix and that keep
set, walks only the objects under the prefix (resident or with reads in
progress), and removes the rest durably. Objects of other datasets are left
alone. A retired file is removed at the first round after it retires: its
retention (`DATA_FILE_RETENTION`, one hour) keeps it in the store for scans
of older snapshots, which read it from there and may admit it again until
the next round. The warm tier keeps no retention clock
(`CayenneTableProvider::reconcile_disk_cache` in
`crates/cayenne/src/provider/table.rs`, `reconcile_rounds` in
`crates/cayenne/src/disk_cache.rs`).

| Round | Typical node |
|---|---|
| When the table opens | Writer after a restart, or a reader |
| After every reload of the table's state from the catalog | Reader |
| 5 minutes after the last round, when no reload came | Both |

Rounds start at most once a second and stop when the table is dropped. A
round does nothing while committed state is unsettled (a change applied but
not committed, a commit of unknown outcome, a transaction that reserves the
table). A failed round removes nothing and logs a WARN at most once a minute
per dataset. Removals missed while the warm tier was off are caught by the round
each table runs when it next opens with the warm tier.

### Budget and freeing space

What happens: the warm tier grows until it reaches its budget or the volume's
free space falls to a reserve, whichever comes first. When it must shrink, it
deletes whole slabs, starting with the slab whose live blocks are read least
per byte.

#### Sizing

`cayenne_warm_tier_mb`, when set, is the budget on any mount; `0` disables the
warm tier. Otherwise:

| Where the warm directory is | Nothing set | `cayenne_warm_tier_path` set, no size |
|---|---|---|
| Not in a container | Half the volume | The whole volume less the reserve |
| In a container, on a volume of its own | Half the volume | The whole volume less the reserve |
| In a container, on its root filesystem or an `emptyDir`, storage limit declared | Half of the limit | Half of the limit |
| The same, no storage limit declared | Disabled | An eighth of memory, clamped to 2–16 GiB |
| Volume size unreadable | An eighth of memory, clamped to 2–16 GiB | An eighth of memory, clamped to 2–16 GiB |
| In-memory or network filesystem | Disabled | Disabled |

A container sees the node's disk, not its own storage limit, so on its root
filesystem or an `emptyDir` the budget comes from the limit the deployment
declares in `SPICE_EPHEMERAL_STORAGE_LIMIT_BYTES`. The deployment sets it
only when the pod has an ephemeral-storage limit, as the Helm chart does: for
a container without one, the Kubernetes downward API reports the node's
allocatable storage. An `emptyDir` with its own `sizeLimit` is not visible to
Spice; when that limit is below the size Spice would pick (half of the pod's
ephemeral-storage limit, or an eighth of memory for a path with no limit
declared), set `cayenne_warm_tier_mb`. The rules are under
[Sizing and mount rules](#sizing-and-mount-rules); the parameters and log
texts are in [#15971](https://github.com/spiceai/spiceai/issues/15971).

`cayenne_warm_tier_blocks_file_size_mb` (expert tuning, a whole number of MiB
from 2 to an eighth of the budget; unset, the size is automatic) sets the size
of new files under `blocks/slabs/`. Each file holds up to this many MiB of
blocks, and the warm tier frees space a whole file at a time: smaller files
free fewer recently read blocks at once but mean more files on disk. Files already on disk keep their size. A value outside
the range is ignored with one WARN, and the automatic size applies. Keep the size
well below the disk's free space: a file with writes pending cannot be freed.

Where it applies but cannot hold data (a size of `0`, a refused or locked
directory, an unsupported platform), the warm tier publishes
`cayenne_capacity_bytes{tier="warm"}` and `cayenne_resident_bytes{tier="warm"}`
at `0` and no other series, and logs one line with the reason: INFO when Spice
chose it or a size of `0` asked for it, WARN when a setting the user gave could not be honoured. A warm tier
that opened but has no room now (free space below the reserve) keeps every
series, with capacity `0`, and grows when space frees up. Where it does not
apply it publishes and logs nothing, unless a warm tier setting was given and the
size is not `0`, which gets one WARN.

A reason the settings give at startup (a size of `0` or not a number, an
empty path) publishes the two zeros from the start. Otherwise no series is published before the first Cayenne catalog
opens the warm tier: from then on, every series if it opened, or the two
zeros if it could not.

Where it holds data it also publishes `cayenne_read_bytes`, the bytes reads
were served, by tier:

- `warm` and `cold` start at `0`: the bytes each read of a data file or
  deletion vector asked for that came from resident blocks (`warm`) or from
  the store (`cold`, including bytes taken from another read's fetch in
  flight and reads passed to the store). Footers count here too. A range read
  is counted when it returns, a streamed body one chunk (up to 8 MiB) at a
  time as it reaches each chunk, so a body dropped early can count up to one
  chunk more than was read; a body passed to the store is counted as each of
  its pieces is read.
- `hot` counts the bytes the Vortex segment cache served in the process since
  it started, in whole segment buffers, so it is not `0` when the series first
  appears. The segment cache is one per process: `hot` includes reads it
  served of Vortex files outside the location, and those of a format's private segment
  cache, which stay in the total after that cache is dropped. It never
  includes file footers.

Two numbers judge the warm tier:

1. The hot share, `hot / (hot + warm + cold)`: how much memory already serves.
2. The cold share of what memory did not serve, `cold / (warm + cold)`. Low
   means the warm tier holds the working set. If it stays high, compare
   `cayenne_resident_bytes` with `cayenne_capacity_bytes`: at capacity, the
   data in use is larger than the warm tier; below capacity and growing, it
   is still filling.

#### Watermarks

The budget follows the volume (`watermarks` in
`crates/object-store-cache/src/volume.rs`):

- `reserve = max(4 GiB, min(15 % of the volume, 64 GiB))`; under a container
  runtime's mark, or a memory limit on an image root,
  `max(4 GiB, 15 % of the volume)`, since the kubelet evicts pods from a
  node whose shared disk is under pressure.
- `high = min(budget, warm tier bytes on disk + volume free bytes − reserve)`.
- `low = 90 % × high`; while free space is below the reserve, lower by up to
  `min(5 % of the volume, 10 % of high)`, so a warm tier other writers pushed
  under the reserve gives back that much more.

"Bytes on disk" counts whole slab files, including headers, padding and
removed entries not yet reclaimed. The volume is re-read every 5 s, by a
background task and by entry writes. A write that would cross `high`, or a
check that finds the warm tier above it, reclaims down to `low`. Admission is
checked and reserved in one step. A volume whose space cannot be read keeps
the last watermarks, or, before the first measurement, holds the warm tier at its
current size: it never assumes the budget is free. The
reserve exists because acceleration files, logs and spill files share the
volume.

#### Reclaiming by slab

Space is freed by deleting a whole slab, never by reusing space inside one,
so every byte on disk is written once and an index never names a rewritten
region. A reclaim takes the slab with no write pending, sealed or active,
whose live entries are worth least per byte, where an entry is worth
`data length × (1 + estimated reads)`, oldest first on ties; an active slab
taken is sealed first. A slab whose entries are all dead is deleted at once.

The estimate is a count-min sketch, TinyLFU's frequency filter: four rows of
counters that saturate at 15, a byte each, indexed by the block digest, sized
to the budget in blocks (at most 16 MiB). Every query read counts each block; after `10 × width` reads
every counter is halved on a blocking thread, so the estimate follows recent
reads. It remembers blocks that are not resident, so a block removed and read
again is valued at once. Hot blocks are not moved before their slab goes: a
hot block lost to a reclaim costs one GET and lands in the newest slab.

#### Why not W-TinyLFU or `moka`

An earlier prototype kept a per-block W-TinyLFU index (`moka`). With slabs,
space can only be freed a slab at a time, so per-block verdicts would only be
advice, and a second per-block index would duplicate the slab index's
memory. On the prototype harness, freeing space by read frequency and by LRU
were within noise (refetch ratio 1.127 against 1.125, spread 0.013); that run
streamed scans past the warm tier, which the current code does not. Among the
analytics engines' disk caches studied (ClickHouse, StarRocks, Doris, Velox,
Trino, Alluxio), none uses W-TinyLFU on disk; they use LRU, SLRU or region
scores, and rely on a read-path hint to keep scans out. This design keeps the
cheap part, a frequency estimate; it has no scan rule, and every fetched
block is admitted.

### Failures

What happens: every warm tier failure turns into a read from the object store,
never a failed query or a wrong row.

| Failure | What happens |
|---|---|
| Directory unwritable, locked by another warm tier in this or another process, or unreadable at open | The warm tier is disabled for the run; one WARN with the cause; reads go to the store. An unreadable slab keeps every file, so the next start opens it again |
| Filesystem type of the directory unknown (Linux, `/proc/self/mountinfo` unreadable or silent) | The warm tier is disabled for the run, one WARN even for the default: the volume may be in memory or remote |
| Directory unwritable or deleted while running | Entry writes fail and are counted; reads go to the store |
| Disk full, or volume filled by another writer | The write fails and is counted, or the next check (within 5 s) lowers the watermarks and reclaims. One WARN when the capacity falls below the budget, one below half of it and one at 0; one INFO when the whole budget has been available again for 5 minutes, and only then can the WARNs repeat |
| Slow or stuck disk | Writes are off the query path; a lookup not answered within 1 s goes to the store and counts in `cayenne_tier_errors{operation="read_timeout"}` |
| Shared fetch stalls | The waiter gives up after 1 s and reads the store |
| Corrupt entry | Fails its CRC, length or key check: counted, tombstoned, refetched |
| Corrupt index or tombstone file at open | That slab is dropped; the others open; one WARN counts them |
| Store returns another size or version | The read goes to the store; the object is removed from the warm tier |
| Store outage | Resident blocks are served with their size from disk and no HEAD, including a file this instance uploaded, whose modification time reads as the Unix epoch. Blocks not resident fail with the store's error. Writer only in v1 |
| Live file deleted from the store out of band | A resident copy is still served until reconciliation removes it; a node without it fails with the existing missing-file error |
| Crash or kill | The two active slabs are rescanned and their torn tails dropped; those blocks are read from the store again |
| A removal cannot be made durable | The warm tier turns off for that namespace and writes the discard marker; the change proceeds |
| Close at shutdown fails or takes over 30 s | One WARN; the next open rescans the slabs without an index |

## Performance

All `spiced` figures: release builds against a local S3-compatible store
(RustFS) with added latency, on one Apple Silicon machine (16 cores, 64 GiB),
every answer checked against an independent source (0 wrong in every run).
None is real S3. Both arms of every measurement include #16862 (a node keeps
the footer of a file it did not write).

Figures marked "prototype harness" come from a benchmark of an earlier
prototype of this design, outside `spiced`, before the slab format and the
current rule for freeing space. They are kept only where no newer figure exists.

**Read-through**, an earlier version of the warm tier (before the current on-disk
format and write-through), 20 ms added latency, 20 M rows in 8 files (1,468 MiB),
memory segment cache 256 MiB (data about 5.7× larger), one run per arm:

| Case | No warm tier | Warm tier | All data in memory |
|---|---|---|---|
| Point lookups, 16 clients, q/s (P99) | 646 (35 ms) | 3,908 (6.4 ms) | 4,509 (6.5 ms) |
| Analytical queries under about 2,100 inserts, updates and deletes per second, writer / reader, q/s | 6.3 / 5.1 | 98 / 37 | not measured |
| Store reads on the writer, lookup and analytical phases of that run | 69,899 | 3,456 (−95 %) | |

With the segment cache at 16 MiB (data 92× larger),
four runs per arm: 372 → 2,466 q/s, P99 63.7 → 10.8 ms, store reads
117,136 per minute → 0.

A lookup workload modelled on a production one (eight tables refreshed in full
every 5 minutes, about 400 requests per second, 256 MiB segment cache): store
reads 310,000 → 7,200 per 5 min (−98 %). Throughput and P99 did not change:
that workload is CPU-bound on filtering whole files, not on storage.

**Write-through**, a prototype (which also admitted at most 64 MiB
per upload and answered HEAD locally; the shipped code does neither), S3
Standard latency, two runs per arm:

| Case | Read-through only | With write-through |
|---|---|---|
| CH-benCH SF1 (CDC from PostgreSQL), per-query P99 faster beyond the run-to-run spread | | 8 of 22, none slower |
| CH-benCH data-file reads from the store per 15 min | 3,811 / 3,506 | 281 / 388 |
| First join after a full refresh | 28–56 ms | 7–16 ms |
| First point lookup after a refresh | no change | no change |

All store requests in that CH-benCH run (900 s, one run per arm): no warm tier
41,172; read-through 24,038 (−42 %); with write-through 20,563 (−50 %). The
warm tier removes only data-file reads; leases, heads, checkpoints, WAL,
lookup-index runs, lists and writes are the same in every arm.

**Scans and freeing space**, 512 MiB budget, 1,468 MiB of
data: each full scan writes about 1,280 MiB through the warm tier. The next hot
lookup phase refetched 100–121 GETs (118–140 MiB of a 325–372 MiB hot set);
P50 and P99 did not move; P99.9 was 27.8 ms over the 15 s after the scan
against 12.8 ms later, the cost confined to about the first second. At
1,024 MiB the loss fell to 33–77 GETs but did not vanish: a slab mixing
refilled hot blocks with scan blocks is lost at each scan.

**Index at scale** (index benchmark of the `object-store-cache` crate, APFS SSD,
one run per size):

| Entries | Reopen with index | Index lost (full rescan) | Process RSS after reopen |
|---|---|---|---|
| 1,000,000 | 0.06 s | 1.5 s | 245 MiB |
| 10,500,000 | 0.99 s | 78 s | 1,797 MiB |

The index costs about 32 bytes per entry on disk and at most about 170 bytes
per entry in memory (RSS includes allocator retention; no heap profile). At
1 MiB blocks, 1 TiB is about 1 M entries; counts grow large only with many
small files.

**Layout** (storage-layer benchmark, macOS APFS, page cache bypassed): scans
5.1–5.5 GiB/s and small lookups P99 3–6 ms in every layout; 0 wrong bytes
after 5 kills per layout; a flipped byte fails its check and is read from the
store.

**Against local files**, prototype harness only (Vortex reader on TPC-H SF10
`lineitem`, simulated S3 latency): warm point-lookup P99 2.3–2.8 ms with the
warm tier against 2.1–2.5 ms reading the same files from local disk; with
the page cache bypassed, 0.85–1.13× of local files at P99.

## Limitations

- **The slowest queries speed up only when the hot data fits in the warm tier.**
  When the data queries keep returning to is larger than the warm tier, some of
  those reads still go to the store, so P99 stays at store latency; typical
  queries still get faster.
- **A full scan can push hot blocks out.** Every fetched block is admitted;
  after a scan through a 512 MiB warm tier the hot set refetched 100–121 GETs.
  Not measured on the current code at larger budgets.
- **A file this instance did not write is fetched on its first read**: on a
  new node, a reader, or after starting on an empty disk.
- **Restarts need a volume that outlives the process.** On an `emptyDir` or
  a container's writable layer a pod restart starts cold.
- **Outage benefit is writer-only.** A replica confirms the dataset head on
  the metastore before it serves, so a store outage stops a replica's queries
  whatever is resident. Every instance on a shared location other than the
  writer lease's holder is a replica.
- **A file this instance uploaded reports the Unix epoch as its modification
  time**, because an upload records none. Query reads reach the warm tier through
  `get_opts` (the Vortex reader's ranged reads), which uses only the size and
  the bytes, so they need no HEAD, during a store outage too. A HEAD still
  returns the store's own time.
- **Nodes can differ for a file deleted out of band** until reconciliation.
- **Compaction reads fill the writer's warm tier**, and its retired inputs hold
  budget until the next reconcile.
- **Startup waits for the index.** The first object-native catalog waits for
  the warm tier to open: about 1 s at 10.5 M entries, 78 s if the index files
  were lost.
- **Index memory is not bounded by the instance's memory** (about 170 bytes
  per entry).
- **Platforms.** Unix only; elsewhere the warm tier reports it is unsupported.
  Filesystem detection is Linux-only. A second runtime in one process keeps
  the first runtime's warm tier.
- **Backups** of `.spice/data` should exclude `warm/`.

## Reference

### Identity and keys

**Namespace.** A block key starts with a namespace naming the backend: the
hex BLAKE3 hash of scheme, endpoint, bucket and prefix, each length-prefixed,
never credentials (`StoreIdentity::namespace` in
`crates/runtime-state-location/src/lib.rs`). The endpoint is taken from the
effective S3 settings (`s3_endpoint`, or `AWS_ENDPOINT_URL` /
`AWS_ENDPOINT`), lowercased with a trailing `/` trimmed, so a bucket of the
same name on another backend never reuses old blocks. Only `s3://` locations
get a namespace in v1.

**Key.** `(namespace, path, block size, block index)`, encoded as
length-prefixed strings and two little-endian `u64`s. The in-memory index and
the sketch use a 128-bit digest (the first 16 bytes of its BLAKE3 hash); the
full encoding is stored in the entry and compared on every read, so a digest
collision is read from the store, never served as another block.

**Size and version.** Each object's record keeps its size, e-tag,
modification time and version, stored with every entry and in every slab
index. A block is served only when the record holds a size, and only for that
size; a rewrite at another size never matches old blocks. A read's GETs are
pinned to one version, and the block store refuses an entry of another
version than the object's resident ones.

**Block math.** A read of `[start, end)` touches blocks `start / 1 MiB`
through `(end − 1) / 1 MiB`; the last block of an object is short. Products
saturate before they are capped at the size, so the math is exact for any
`u64` size. A read returns one slice per block without copies; a fetched part
of at most 64 KiB is copied, so a caller keeping a small range does not hold
the GET's buffer.

### On-disk format

Under `.spice/data/warm/` by default (or `cayenne_warm_tier_path`). If the
directory is deleted while Spice is stopped, the next open starts empty:

```text
<dir>/lock                           exclusive lock for the whole tier, taken before anything else
<dir>/blocks/DISCARD                 present: the next open removes every slab
<dir>/blocks/slabs/slab-<id>.dat     packed entries, append-only
<dir>/blocks/slabs/slab-<id>.idx     index of a sealed slab
<dir>/blocks/slabs/slab-<id>.del     tombstones for entries removed from the slab
```

The root holds the tier's lock and one folder per component; besides the
lock, the blocks touch nothing outside `blocks/`.

`<id>` is a zero-padded `u32`, never reused. A slab holds up to 16 MiB, or an
eighth of the budget when that is less, so the two active slabs leave room for
sealed ones to reclaim. Slabs of another size already in this folder stay
readable. Uploads and read fills each append to
their own active slab; a full one is sealed and never appended to again. The
directory and its folders are mode `0700` and every file `0600`, whatever the
umask.

`cayenne_warm_tier_blocks_file_size_mb` (expert tuning) sets another size for
new slabs; see [Sizing](#sizing) for its range.

**Entry.** A 4 KiB header page, then the block's bytes padded to 4 KiB, so
data is page-aligned; one positional write covers the entry.

| Bytes | Field |
|---|---|
| 0..4 | Magic `OSCB` |
| 4..6 | Version (4) |
| 6..8 | Metadata length |
| 8..10 | Key length |
| 10 | Log2 of the chunk size: 16 (64 KiB) for blocks up to 4 MiB, larger so the table holds at most 64 chunks |
| 11 | Zero |
| 12..16 | Data length |
| 16..20 | CRC32C of the data |
| 20..24 | CRC32C of bytes 0..20, the key, the metadata and the chunk table |
| 24.. | Canonical key, object metadata (e-tag, modification time, version, size), one CRC32C per data chunk, zero padding |
| 4096.. | Data, zero padding to a 4 KiB boundary |

A read from the warm tier verifies only the chunks it reads; the whole-data CRC is what a rescan
verifies. Metadata that does not fit beside the key is left out (the object
then reads back without a modification time); an e-tag or version over
65,535 bytes is not stored, so it reads as unknown. A directory of an earlier
entry or index version is not served: its slabs are quarantined.

**Slab index.** Written once a sealed slab's last write completes, to a
temporary name and renamed into place:

```text
magic "OSCI", version u16 (5), reserved u16, entry count u32, object count u32
objects: namespace, path, block size u64, metadata (with the size)
entries: digest [16], offset u64, data length u32, object ordinal u32
CRC32C of everything before it
```

The object table gives a restarted warm tier each object's size and metadata
without the store, and lists a namespace's objects for removal.

**Tombstones.** Removing an entry (an object removed from the warm tier, a
freed or corrupt entry, a superseded copy) appends its offset to the slab's `.del`: 12-byte records, an
offset and its CRC32C, each append followed by `fsync` of the file and its
directory. The bytes stay until the whole slab is reclaimed. Only tombstones
are synced: an entry that did not reach disk is read from the store, because
every entry is verified before it is served.

### Recovery

Opening the warm tier rebuilds the in-memory index from the slabs:

1. **Lock** `<dir>/lock` (non-blocking, exclusive). A second warm tier, in this
   or another process, fails with "locked". The lock dies with the process. A
   `blocks/DISCARD` marker empties `blocks/slabs` first.
2. **List.** `*.tmp` files are removed, and any `.idx` or `.del` whose `.dat`
   is gone, so a later slab never inherits it.
3. **Load each slab**, eight at once. A sealed slab reads its `.idx`. A slab
   active at a crash is scanned from its start; an entry is listed only if its
   header, key and data CRC verify and it lies inside the file, and the scan
   stops at the first entry that does not (past a torn write, boundaries
   cannot be trusted). It is sealed and given an `.idx` once step 6 has
   tombstoned what it drops; if that cannot be written, the slab is served
   from the scan and rescanned next time.
4. **Apply tombstones.** Every `.del` record must be whole and verify; one
   that does not discards the whole slab (fail closed).
5. **Quarantine** a slab whose `.idx` or `.del` does not verify: delete it,
   `.dat` first. If the `.dat` cannot be deleted, its `.idx` and `.del` stay
   so the next open quarantines it again. A slab whose files cannot be read
   fails the open and keeps every file.
6. **Resolve duplicates.** An object whose entries name more than one version
   (a crash beat a refused entry's tombstone) keeps none: slab numbers and
   offsets follow reservation, not admission, so neither tells which version
   was admitted. So does an object with two copies of a block not proven
   to be of one version: the slabs holding them must record the same e-tag
   or version id for the object (a slab records one set of metadata per
   object, and an upload's blocks have none until the upload completes). Otherwise a block in two slabs keeps its newest copy. Dropped entries and
   older copies are tombstoned (or their slab quarantined). A second crash
   part way through these tombstones can leave one version listed, possibly
   the refused one; an object never lists two.

A clean close skips queued writes, waits for running ones, seals the active
slabs and writes their indexes, so the next open reads indexes only. The runtime
closes the warm tier at shutdown, after compaction drains and the catalogs close,
within up to 30 s (the runtime's default shutdown timeout). A kill skips the close and the next open rescans
the slabs without an index: the two active ones (at most 16 MiB each) and any
sealed one whose index was not yet written.

### Sizing and mount rules

A container sees the node's disk, not its own ephemeral-storage limit, and a
pod over that limit, or on a node under disk pressure, is evicted by the
kubelet; hence the memory-based default there (read from the Kubernetes
documentation, not observed on a cluster). In a container, a warm directory
on a mount of its own (a persistent volume, host path or Docker volume) is
sized from that volume. On the container's root filesystem (`/` when it is
`overlay` or `aufs`, or any root when a container runtime left its mark) or a
Kubernetes `emptyDir`, both the node's disk, the warm tier takes half of the
storage limit `SPICE_EPHEMERAL_STORAGE_LIMIT_BYTES` declares (a positive
number of bytes; unset, empty, `0` or not a number declares none); with no
limit declared the default warm tier is disabled with one INFO line, and a path
without a size gets the eighth of memory. The limit never raises or caps a
configured size. In-memory
filesystems (tmpfs, ramfs) and network or remote filesystems (NFS, SMB, Ceph,
Lustre, 9p, virtiofs, and FUSE, `fuse` or `fuse.<subtype>` such as
`fuse.fuse-overlayfs`, but not `fuseblk`) are refused, with a WARN when the
warm tier was configured explicitly. Detection reads `/proc/self/mountinfo` and is
Linux-only: on other platforms no filesystem is refused and the size comes
from the volume. On Linux, when it cannot tell the directory's filesystem
type, the warm tier is disabled, with a WARN. A
container is recognised by `KUBERNETES_SERVICE_HOST`, `/.dockerenv`,
`/run/.containerenv`, or a cgroup memory limit; under a memory limit alone,
`/` counts as the container's root only when it is an image filesystem, so a
host's ext4 or XFS root is a volume of its own. The decision
is made once at startup (`disk_cache_decision`, `budget_for_mount` and
`install` in `crates/accelerators/accelerator-cayenne/src/disk_cache.rs`;
mount classification in `disk_cache_volume`,
`crates/data-accelerator-api/src/storage.rs`) and the warm tier opens when the
first object-native catalog is created. The parameters, defaults and log
texts are specified in [#15971](https://github.com/spiceai/spiceai/issues/15971).

### Concurrency

| Lock or primitive | Guards | Rule |
|---|---|---|
| Slab store `index` (read-write lock) | Digest → slab, offset, length | Taken before `objects`; a reclaim takes it per slab |
| Slab store `objects` (mutex) | Resident block digests and metadata per object | Taken after `index` |
| Slab store `slabs` (mutex) | Active slab per stream, reserved ends, pending writes | Neither of the above held while taking it; offsets reserved under it, written outside it |
| Descriptor cache | Up to 8,192 open slab files (128 GiB of 16 MiB slabs), or half the process's open-file limit when that is less; least recently used closed first | A reclaim unlinks the `.dat` before dropping its descriptor |
| In-flight map | Blocks being fetched | A block leaves only after its entry write finishes |
| Gates (per object) | Read tickets, running puts, removal generation | A removal advances the generation, then waits for running puts |
| Admission counter | Bytes admitted, not yet written | Check and reserve in one step |
| Reclaim mutex (async) | One reclaim at a time | Held across the reclaim's awaits on purpose |
| Directory lock | The directory, across processes | Released only after the last task that can touch its files is gone |

No synchronous lock is held across an `.await`; file I/O and CPU work
(encoding, CRC, sketch halving) run on blocking threads.

**Fences.** A read's ticket records the object's removal generation. A write
starts only if the generation is unchanged, and registers as running. A
removal advances the generation, waits until no write of the object is
running, then removes the object's blocks, so no write that started before a
removal lands after it.

**Single flight.** Claiming every block before looking it up makes "one fetch
per block" hold: a later read either waits on the fetch in progress or finds
the entry written.

### Alternatives also measured

| Alternative | Why not |
|---|---|
| Memory only, no warm tier | 646 against 3,908 q/s with data 5.7× memory; every restart refetches the working set |
| A full mirror of the location | No size bound; a node holds every dataset, hot or not |
| Foyer as the disk engine | Dropped 99.8 % of a burst of puts in its default mode and kept nothing after SIGKILL; capacity fixed at build time (prototype harness) |
| A shared S3 Express tier | Adds infrastructure and a user decision; point P99 31–80 ms without a disk tier, so it does not replace one (prototype harness) |
| Compressed blocks | Vortex files compress only a further ×1.04 (lz4) to ×1.15 (zstd) |
| A protected class for footers | Within noise (148 against 141 ms after a scan, noise 16.5 ms; prototype harness) |
| Reader range merging tuned for files in the warm tier | 2–3 % gain, inside the 4 % run-to-run spread (`spiced`) |

### Invariants

Each names what keeps it.

1. **Never serve bytes for a path whose content differs from the store's.**
   Only allowlisted, write-once kinds are held; the key carries the backend
   namespace; a block is served only for the size its object's record holds;
   the full key is compared on read; a fill checks the size the store
   reports.
2. **Never serve unverified bytes.** Every read from the warm tier verifies its header, key,
   length and the CRC32C of every chunk it returns; a rescan lists only
   entries that verify in full.
3. **A removed block never returns after a restart.** Tombstones are synced
   before removal completes; an unverifiable tombstone file discards its
   slab; older copies of a block are tombstoned at open.
4. **A deleted object is never served after a restart.** `delete_stream`
   makes each batch's removal durable before it forwards the batch; if it
   cannot, the discard marker empties the warm tier at the next open; if the
   marker cannot be written either, write-once names keep the left-behind
   entries from being served as another object's bytes.
5. **No write that started before a removal lands after it.** Generation
   fences per object.
6. **At most one fetch per block in flight**, unless a waiter's bounded wait
   expires.
7. **A warm tier error never fails a read the store can serve**, and entry writes
   never delay a read.
8. **Disk use stays at or under the high watermark** for writes the warm tier
   admits; admission is atomic.
9. **Two warm tiers never share a directory.** An exclusive lock, held until the
   last task that can touch the files is gone.
10. **No HEAD or non-allowlisted path is served from the warm tier**. A
    conditional read can hit only when its sole condition is `If-Match` and the
    recorded ETag matches. No read holds more than 16 chunks in memory, and no read hands
    out bytes of two versions of an object.
11. **An index or tombstone file never outlives its slab**, and slab numbers
    are never reused.
12. **A crash at any point is recovered at the next open**: blocks it dropped
    are read from the store again.
13. **The warm tier never deletes from the store.**
