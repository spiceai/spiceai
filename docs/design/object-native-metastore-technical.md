# Cayenne object-native metastore: technical design

This is the technical companion to the
[direction document](object-native-metastore.md), which holds the goals, the
scopes, the decisions, and every rejected
alternative. This document describes the design: the stored objects, the rules
each component follows, and where maintenance beside the writer and concurrent writers take them. It is not a
full specification. Exact rules and their proofs live in the protocol model,
[`crates/cayenne-metastore-model`](../../crates/cayenne-metastore-model/README.md);
`cayenne-metastore-model serve <run>` opens any cited run's counterexample or
witness in the [Stateright Explorer](../../crates/cayenne-metastore-model/README.md#exploring-runs-in-the-stateright-explorer).
The user-facing surface, the rollout and its status are tracked in Enhancement
[#16979](https://github.com/spiceai/spiceai/issues/16979).

**How to read it.** The [Summary](#summary) gives the whole picture. The
mechanism follows: the [head and the write path](#the-head-and-the-write-path),
[readers](#readers), [dataset state](#dataset-state-and-checkpoints),
[data files](#data-files) and [GC](#garbage-collection). The
[stored format](#stored-format) is reference material. Then come
[concurrent writers](#concurrent-writers) and one list of
[open decisions](#open-decisions). Where a rule is designed but not built yet,
the text says so.

**Where the numbers come from.** The few measurements kept here still inform a
choice. "A prototype measured" means a prototype of a candidate protocol, run
against RustFS behind a proxy that injects a 20 ms median request latency (P99
five times the median), arms interleaved. These numbers compare designs on one
rig. They are not S3 performance.

**How model runs are cited.** A section ends with a line that starts with
"Model:" and names, in backticks, the runs that check it. A run named for a
removed safeguard, such as `retention-list-date`, is a negative control and
must fail. The model README gives each run's bounds and limits.
`dataset-lifecycle` composes the single-writer mechanisms for one dataset, and
its siblings add a transaction, query expiry and the head's byte budget. The
model calls the head's inline records the *window* and its checkpoint commit
the *floor*, as the code does.

**Terms.** The *location* is `runtime.state.location`. The *mem-tier* is
Cayenne's in-memory write buffer. A *file group* (a protected snapshot in the
code) is a set of files that share a delete fence; the *bake* merges file
groups. A dataset's *data path* is the folder its data files live under; in the
location it is `datasets/<folder>/data`
([Placement and the data path](#placement-and-the-data-path)).

## Summary

Each dataset has one small mutable object, the **head**. It carries the most
recent commit records themselves, the *window*, not a pointer to them. A commit
is one conditional replace of the head: a compare-and-swap (CAS) on its ETag.
Older records move out of the head into immutable **batch** objects, many
records per object, before the head drops them. The head and its batches are
the dataset's commit log. A **checkpoint** holds the whole dataset state at one
commit, and the head's *floor* names it. Data files and other bulk content are
immutable objects that records reference.

| Component | Why it is needed |
|---|---|
| **Head, changed only by CAS**: the commit point; success is acceptance | One write orders and accepts a commit, and fails for a writer whose view is stale. Guards are checked once, locally, against the exact version the CAS replaces. A failed or lost CAS is ambiguous, even after an identical resend, and is resolved from the head ([Uncertain writes](#uncertain-writes)). The [store contract](#appendix-the-store-contract) lists what this needs from the store. |
| **The window: recent records inline in the head, under a byte budget** | A reader no further behind than the window polls with one GET, and a commit is its uploads, then one CAS. A prototype on RustFS made 59,999 polls of 1,000 datasets with 59,999 requests, 593 of them changed, and its commits averaged one CAS and 0.05 batch creates. With one object per commit, a changed poll k commits behind costs 1 + k requests in two dependent steps. The budget bounds what a changed poll downloads. |
| **Commit numbers** name each accepted record and the state after it | Maintenance and schema changes alter state without drawing a `seq`, so naming states by `seq` gives two states one name. |
| **Batches, listed in the head**, hold the records no longer inline | A cold open fetches a few objects in parallel. Batch lengths vary, so readers fetch exactly what the head lists, without a LIST. A LIST is a slower, paged request that would add a dependent step to every cold open, and it shows objects no commit references, such as a late or duplicate batch create. |
| **The copy rule**: when a batch is sealed, by whom, and when the head may drop its records | Each part keeps a lagging reader from losing or misreading records, and each is checked in the model with a negative control ([The copy rule](#the-copy-rule)). |
| **The floor in the head** | Readers and GC learn where to start and what is reclaimable from the same atomic object as the commits. |
| **Lease generation in the head** | A new writer's takeover CAS makes every older writer's next CAS fail, and tells it to stop rather than retry. With several writers, each leased unit's generation is in the dataset state, and a takeover fences only that unit's older holder. |
| **GC by rule, never by listing what is live** | Log objects below the floor are deleted after a retention on the store's clock; data files leave through a retirement record and a timed sweep; only the orphan sweep lists, and only to find garbage. Readers write nothing. |

How the stored objects of one dataset relate. Each box is one object, with its
path and fields; an arrow leaves the field that holds a reference and enters the
object it names.

![The stored objects of one dataset: the lease, the head, batches, records, the checkpoint, blobs and data files, with their paths, fields and references](object-native-metastore-objects.svg)

*Diagram 1: the stored objects of one dataset. Only the head and the lease are ever rewritten. Every other object is written once and becomes visible when the head or a record references it. The data side is described under [Data files](#data-files). The dataset state is these objects folded by `apply`, in memory.*

## The components

- **The head log,** `object_store_occ::headlog`: `Writer` (commits, sealing,
  checkpoints and the resolution of uncertain writes), `Reader` (opens and
  polls) and `Collector` (deletes log objects below the floor). It knows
  nothing of Cayenne: a record's payload is opaque bytes.
- **The lease,** `object_store_occ::lease`: a JSON record changed by CAS, which
  names the holder and its generation.
- **The record format,** `cayenne-metastore-actions`: typed actions in
  Protocol Buffers, the dataset state, the deterministic `apply`, and the
  encoding of a state as a checkpoint (`state_as_root`).
- **The catalog,** `ObjectNativeCatalog`
  (`crates/cayenne/src/metastore/object_native/`): implements Cayenne's
  `MetadataCatalog` over one head log per dataset and one for the catalog's
  name registry, with no SQL. `runtime.params.cayenne_vnext` selects it in
  place of the SQLite metastore (`MetastoreBackend`), which it replaces once
  it covers SQLite's uses ([direction document](object-native-metastore.md#single-writer)).

The older transactional WAL in `object_store_occ::wal` (`WalStateStore`) is a
separate K/V library with one object per commit; the metastore does not use
it.

## Storage primitives

The design needs two conditional primitives, which `object_store` and
`object_store_occ` provide on S3, GCS, Azure, a local directory and memory:

- **Create-if-absent** for the log's immutable objects (batches, checkpoints,
  spilled records) and for transaction decisions: S3 `If-None-Match: *`, GCS
  `ifGenerationMatch=0`, and locally a staged file, then `link`. A create that
  fails, even with a transport error, reads the object back and accepts equal
  bytes. The head log uses `put_immutable` for these exclusively immutable
  keys. Locally this bypasses mutable publication locks; an equal-byte retry
  establishes file and directory durability before it succeeds. Ordinary
  `PutMode::Create` remains on the guarded mutable path.
- **Compare-and-swap on a version** for the head and leases. At open,
  `probe_conditional_writes` refuses a store that accepts conditions but ignores
  them. It sends a write again when the connection is cut before the answer, and
  reads the probe object back after a refusal to tell whether an earlier copy
  landed; nothing else writes that object.

Blobs (schemas, statistics, NDV sketches, PK-index objects, cold files'
statistics and bloom filters) are stored under their table's directory with a
name unique to the upload, `blobs/<uuidv7>`, and created once
(`put_immutable`), like a data file.

**A version never repeats.** Once the head moves from version V, no later write
may produce V's ETag again, or a delayed CAS conditioned on V could apply. The
head's bytes never repeat, because its commit number, lease generation and
floor only grow. This is required: one S3-compatible store returned the same
ETag for rewritten identical bytes, then accepted a delayed CAS conditioned on
the first version.

**Uploads and the head CAS proceed independently;** only writes to one path need
ordering. A prototype that funnelled every put through one writer measured head
CAS P99 rising from 12 ms to 175 ms behind 16 concurrent 1 MiB uploads.

## The head and the write path

### The head

The head is a small Protocol Buffers object (`headlog/format.rs`, `Head`),
bounded by the byte budget H:

| Field | Meaning | Why it is there |
|---|---|---|
| `format` | The encoding version of the head, records and batches. | A reader that does not know it refuses the dataset (I11), and every sealer must produce identical batch bytes. |
| `features` | The named features the records use, beyond those `format` implies. Today one: `newest-payload`, listed from the first head that holds its newest record's payload. | A reader refuses a dataset listing a feature it does not know (I11), so a change in meaning can ship without a new `format`. |
| `incarnation` | A random 16-byte id fixed when the log is created. | A dataset recreated under the same name never mixes with the old one's objects or attempts. |
| `commit` | The commit number of the newest accepted record. | Names the current state. Readers, recovery and GC compare commit numbers. |
| `window` | The newest accepted records, ending at `commit`, oldest first, each as its original bytes. | One-request polls, two-round-trip commits, and records leave in batches. |
| `batches` | The last commit number of each sealed batch, in order, covering `floor + 1` to the window's first commit − 1. A batch is named by its first commit. | Variable-length batches cannot be named by arithmetic, and readers fetch only what is listed. |
| `floor` | The commit number of the newest published checkpoint. | Readers start from it, and GC reclaims below it. |
| `floor_checkpoint` | The BLAKE3 digest of the floor's checkpoint object. | A collector and a reader trust only that object: once a collection deletes a checkpoint, a fenced writer's delayed upload can create it again with other bytes. |
| `newest_payload` | The payload of the newest record, when that record stores its payload as an object and the payload is within a size bound. Set only in the head that commits the record, and outside H. | That head's CAS need not wait for the payload's object: the two are written side by side, and a reader takes the payload from the head, since the object may not exist yet. |
| `lease` | The generation of the dataset's writer lease. Whoever takes the lease raises it, with one CAS of the head. | A stale writer learns it must stop, and a takeover changes the head even with nothing committed. Other leased units, such as maintenance units, keep their generations in the dataset state ([Ownership and fencing](#ownership-and-fencing)). |

Each record holds the attempt id, the writer's lease generation, and its
payload: the Cayenne actions, with their guards, and the BLAKE3 digest and
length of every blob they reference, and its key under the table's directory.
A record above a size bound stores its
payload as an object, `records/<commit>-<attempt>`, verified by its digest. A
payload within a second bound is also held by the head that commits its record
(`newest_payload`), and the object is written beside that head's CAS instead of
before it. The next head holds no payload, so whoever prepares it first makes
sure the object exists: the writer waits for the write it started, or writes
the object from the head's copy when that write failed, and a writer taking the
log over writes it before its own CAS. A version that does not know
`newest-payload` would drop the field on its next head and leave a reference to
an object that may never have been written, so it refuses the log.
Per-table `seq` high-water marks, unresolved `Prepare` reservations and source
positions live in the dataset state, so the head does not grow with tables,
partitions or transactions.

### Protocol constants

Internal constants, not head fields and not user settings:

| Constant | Meaning | Value |
|---|---|---|
| H | Head byte budget, without the newest record's payload | 128 KiB |
| B, K | Batch byte budget and record-count limit | 64 KiB, 64 records |
| R | Largest record | 32 KiB; a record above 16 KiB stores its payload as an object |
| Newest payload bound | Largest payload stored as an object that the head committing its record also holds | 4 MiB |
| M | Head content outside the window (fields, envelopes, the batch index at its largest, 1,024 entries) | Derived |
| Checkpoint cadence | Batches above the floor before the writer checkpoints | 8 |
| Checkpoint page uploads | Pages of one checkpoint uploaded at once | 32 to an object store, 2 to a local directory |
| Log retention | How long log objects stay after the floor passes them | 10 minutes |
| T | Retention of data files and deletion vectors | 1 hour |
| S | Replica view lag: a replica query serves every commit acknowledged at least S before it started, except during a version switch that loads lookup indexes | The dataset's scan view lag (`CAYENNE_SCAN_VIEW_FRESHNESS_MS`; by default 1 s, or an eighth of the freshness goal the tuner runs toward when shorter), counted from the confirming GET's send; 0 is strict |
| G | Head-read deadline: how long a query waits for its confirming GET | 10 s, counted from the GET's send |
| Evidence horizon | Retention of attempt ids in checkpoints, measured on the store time of the batch each checkpoint ends at | 1 hour |
| Lease duration | How long a writer lease lasts without renewal; renewed every third of it | 30 s |

The budgets must satisfy R ≤ B and H ≥ B + R + M, which `HeadLogConfig::validate`
checks; otherwise the record that makes a batch final may not fit beside it. At
H = 32, 128 and 512 KiB, a prototype sealed 1.0, 0.2 and 0.04 batches per commit
and downloaded 24, 99 and 391 KB per changed poll.

### The write path

Writes accumulate in the writer's buffer and become durable in one remote commit
at the next acknowledgement point (decision L2): a CDC apply's changes and its
source position share one record (`with_deferred_commits`,
`commit_at_acknowledgement` in `crates/cayenne/src/catalog.rs`).
A buffered write is queryable on the writing node once applied; other nodes see
it once the commit succeeds and they confirm the head. A writer holds the state
at commit n, the head version V that carries it, and V's ETag. A commit:

1. Uploads new objects in parallel. Data files and blobs go to fresh keys.
2. Evaluates the record's guards locally against the state at V, including the
   `seq` rule. The CAS succeeds only on V, so this is exactly the state before
   the record.
3. If the window would exceed its byte or count budget, ensures the oldest
   final batch exists, drops its records and appends its end to `batches`.
4. CASes the head from V to the new head. **Success is acceptance.** The writer
   applies its own record and acknowledges.
5. In the background, seals any batch that has just become final, and stages a
   checkpoint at a batch end; the next commit publishes its floor.

**Acknowledgement.** A CDC source position or a SQL `COMMIT` is returned only
after the head CAS covering it has succeeded. A staged object or buffered change
never justifies one.

**Group commit.** Each head version can be replaced by exactly one successful
CAS; there is no lock and no leader. A writer's next CAS needs the version its
previous one produced, so commits that arrive meanwhile can fold into the next
record: throughput grows with commits per record, and a commit waits for at most
one CAS ahead of its own. The head log takes a group of payloads in one record
(`Writer::prepare_group`); Cayenne commits one record per CAS today. Across
several writers, one CAS wins each version and the rest re-read and
retry, so a dataset completes about one head replacement per round trip.

**Local directories: each durable write does its own full flush.** A local
directory is the local and on-prem path, for development, testing and getting
started. Its state survives a process crash or kill, with no promise for an OS
crash or a power loss. An explicit immutable create syncs its staged file,
links it into place, then syncs the directory. A mutable put or CAS also
persists the timestamp floor that protects native inode/time/size ETags from
reuse; its floor and staged-file syncs run concurrently before publication.
Cold floor names and directory ancestry require additional synchronization.
All use `sync_all`, which Rust's standard library implements with
`F_FULLFSYNC` on macOS. These syncs run outside publication locks. A short
reservation precedes them; the final per-object lock protects the version
recheck and rename/link. Contended acquisition is rescheduled and bounded,
but this does not revoke a frozen holder or bound filesystem I/O. See
[`object_store_occ` concurrency control](../../crates/object_store_occ/README.md#concurrency-control)
for compatibility and stable-directory requirements.
These barriers implement the local backend's conditional-write contract; they
do not extend Cayenne's deployment guarantee to OS crashes or power loss.

A head is written only after every object it references has returned, except
the object of a payload the head itself holds, which is written beside it and
exists before any later head. Local
reads used to resolve commit evidence sync the returned file descriptor and
its directory ancestry before accepting a visible head after an uncertain
write. These backend rules implement the store contract below; the head CAS,
lease fencing, and log recovery protocol remain the same. A `file://` location
uses the same store, as do local data files
([Storage](#storage-one-store-per-dataset)). An earlier two-flush prototype's
durable local CAS measured P99 14.4 ms and P99.9 19.3 ms
(n = 10,000), less than an S3 PUT, so Cayenne has to perform well at
object-store latency anyway. The cost is cut by committing less often, not by a
faster flush.

```mermaid
sequenceDiagram
    autonumber
    participant SRC as CDC source / SQL client
    participant W as Writer (Cayenne)
    participant M as In-memory state
    participant S as Location

    SRC->>W: change bursts / INSERT …
    loop each burst until an acknowledgement point
        W->>W: draw seqs as today (per write operation)
        W->>M: publish locally (mem-tier, deletion index, PK keyset)
        Note over M: queryable on this node, not yet committed
    end
    Note over W: commit trigger: a CDC position to acknowledge, a SQL COMMIT, a refresh or maintenance step finishing. Nothing is acknowledged yet
    W->>S: PUT data/<table_id>/<write_id>_<n>.vortex and data/<table_id>/blobs/<uuidv7> (parallel)
    W->>W: guards against the state at head version V
    opt window full
        W->>S: ensure wal/<first commit> exists (usually already sealed)
    end
    W->>S: PUT head (If-Match: V): window + record
    alt 200
        S-->>W: new ETag
        W->>M: mark the buffered writes committed
        W->>SRC: ack source position / return COMMIT
    else 412 or another failure
        W->>S: GET head and resolve the attempt
        Note over W: one writer: fenced, or resolve and continue<br/>several writers: check guards and footprints against the winners, retry
    end
    W-->>S: background: PUT wal/<first commit> when a batch becomes final, then checkpoints/<commit>
    Note over W,S: never ack before the head CAS succeeds
```

*Diagram 2: writing. Bursts publish locally as they arrive, and one head CAS per acknowledgement point makes them durable. The acknowledgement follows the commit, never precedes it.*

Model: `commits-commit*`, `commit-guards`, `commit-no-cas`, `commits-etag`, `commits-etag-repeat`.

### The copy rule

Every record above the floor that is no longer inline is in a batch the head
lists, and that batch existed before the head stopped carrying the record.
Records at or below the floor are in the checkpoint and may be reclaimed. Commit
numbers are dense: each accepted CAS raises `commit` by exactly one. Three rules
rely on it. A writer resolving an uncertain write looks for its record at
exactly n + 1, instead of searching. The batch index stores only each batch's
last commit, because the next batch starts one later. And a reader can tell a
lost record from one that never existed, because every number from the floor to
`commit` must be present.

- **Deterministic cut.** The batch starting at the window's first commit `a`
  ends at `c = min(a + K − 1, largest c whose records a..c fit B)`. The cut
  depends only on the immutable records `a..`, never on which head a sealer
  read. A batch may be sealed only once final: the head holds record `c + 1`
  inline, or `c = a + K − 1`. So every write of a batch carries identical bytes.
- **Anyone may seal** a final batch from a head they observed, by
  create-if-absent; a duplicate or late create writes identical bytes. A batch
  is never built from a planned, unpublished head: two sealers could race
  different bytes into one name, and a reader would see the losing proposal.
- **Drop only after the batch exists,** and list exactly the dropped range.
  Otherwise a lagging reader finds neither the record nor its batch, or the
  index and the batch disagree.
- **Sizes** count the encoded record within the
  [budgets](#protocol-constants). A sealer copies each record's original bytes.
- **The floor moves only to a batch end,** so a batch is wholly retained or
  wholly reclaimable.
- **A checkpoint bounds the batch index.** The writer checkpoints once the
  head lists eight sealed batches, or half of what it can list when that is
  fewer, well before the index reaches its 1,024 entries.

Model: `window-storage*`, `commits-commit-no-copy-2-exhaust`, `commits-commit-no-observed-2-exhaust`, `window-storage-no-exists-5-exhaust`, `window-storage-no-stable-cut-5-exhaust`, `window-storage-no-final-5-exhaust`, `window-storage-no-range-5-exhaust`.

### Uncertain writes

A record holds a unique attempt id, fixed before the CAS is sent. Every failed
CAS is ambiguous, `412 Precondition Failed` included: the `object_store` crate
re-sends a conditional PUT after a 5xx, and the re-send fails its own condition.
A writer resolves every failed CAS from the head before it retries or re-plans.
There are three outcomes: **accepted**, **rejected**, **unresolved**. Two kinds
of retry differ: a **resend** repeats the identical CAS, the same attempt, while
a **new attempt** has a fresh id and may carry re-planned bytes.

| Head found | Outcome |
|---|---|
| Past commit n, and record n + 1 (inline or in a listed batch) is ours | accepted |
| Past commit n, and record n + 1 is another attempt | rejected |
| Still at version V | **resend the identical CAS** (same bytes, same condition); a success is acceptance, and a failure is as ambiguous as the first and is resolved again from the head |
| At commit n, but a version other than V (a takeover changed the head) | rejected: V can never hold again |
| Record n + 1 below the floor | accepted if the attempt ids the checkpoint keeps name our attempt, else unresolved |
| Unreadable | unresolved: read the head again later; never resend or send a new attempt meanwhile |

- **A resend needs the original bytes and condition** (`PreparedAttempt`). A
  writer that does not hold them treats a head still at commit n as
  unresolved, never as a reason to send a new attempt.
- **A CAS without an answer is resent beside itself.** A writer waits two
  seconds for the answer. It then reads the head back and, while the head is
  still at version V, resends the identical CAS and leaves the first in flight,
  up to three copies. At most one copy lands, and one that arrives after the
  head moved fails its condition. A read of the head not answered within five
  seconds counts as unreadable. Only a commit's first try has these limits. Its
  retries wait for each answer as long as the object store client does, so a
  store that answers nothing does not use them up in seconds.
- **Never send a new attempt until the attempt has resolved as rejected.** A new
  attempt while the head is unreadable, after a failed resend, or while the
  outcome is unresolved can apply an acknowledged write twice: the original may
  still land.
- **An unresolved attempt is reported at once and settled in the background.**
  While an attempt is unresolved, for example because the location did not
  respond, Spice logs **commit outcome unknown**, accepts no change to the
  dataset, and resolves it in the background; the source is not acknowledged
  meanwhile. Without a writer lease, the background resolution reads the head
  and never resends: its caller was told the outcome is unknown and may have
  dropped what it wrote. An attempt the head shows accepted, with the head still
  at this writer's commit and generation, resumes the log with nothing
  replayed; any other finding, the head still at version V included, reopens
  the log, taking it over at a new generation so that a copy of the attempt
  still in flight fails its condition, and replays what committed. Under a
  writer lease, the log follows what committed and the lease takes it over
  again at a new generation, which settles the attempt the same way. Catalog
  reads on that node wait for the resolution meanwhile, for up to a minute
  (`READ_BACK_WAIT`), and the write learns its outcome from it (see
  *Consistency* in the direction document). Model:
  `unknown-outcome-wait-2-exhaust`; resuming without moving the head lets a
  copy still in flight land afterwards: `unknown-outcome-no-fence-2-exhaust`.
- **Evidence expires at the horizon.** Checkpoints keep each accepted attempt
  id with the store time of the batch that first carried it, and drop ids
  older than the evidence horizon, which bounds their size. Past it, resolution
  reports unresolved, never rejected, so any horizon is safe. That batch is
  immutable, so a checkpoint's bytes are a function of the log: a writer that
  stages a checkpoint again, after one that landed without being recorded,
  finds an equal object. Nothing is lost by an attempt that stays unresolved:
  it was never acknowledged, and a CDC position commits with its data, so a
  new owner resumes from the head and the source re-delivers the rest.

Model: `commits-retry`, `commits-no-resolve-before-retry`, `commits-restart-turnover`, `commits-restart-no-persist-before-send`, `commit-no-identical`, `commits-failed-resend-rejects` (a failed resend read as rejection applies a write twice); evidence expiring at the horizon: `commits-retry-expiry` (reading missing evidence as rejection applies a write twice: `commits-retry-expiry-no-horizon`).

### Ownership and fencing

The writer holds its write unit's lease. A unit is one dataset, leased at its
`leases/writer.json`, or every dataset that names one PostgreSQL replication slot
(`pg_replication_slot`), leased together at
`<catalog root>/leases/consumer-<slot>-<digest>.json` because one replication
connection consumes them all; the groups are derived from the Spicepod and hold
only datasets this metastore opens (`metastore/object_native/unit.rs`). A new
owner takes the lease at generation g + 1, above every member head it has opened,
as a writer or a replica, then CASes the head to `lease: g + 1`, on every member
of the unit; the unit's data writes open only once every member is taken over,
and a unit still missing a member waits without taking the others over again.
The holder of a slot's unit also holds each member's own `leases/writer.json`,
all or none, so instances that disagree on the grouping never both write one
dataset: the one that finds a member's own lease held elsewhere releases its own
and writes none of the unit (model: `write-units-grouping`).
An instance asks for a unit by writing `<lease>-request.json` beside it, naming
the holder it asks; only that holder answers, so a unit that moved since the
requester read its holder stays put. On its first successful check in each
lease generation, the holder marks any request it finds as handled without
answering it. It hands the unit over for a new request at a commit boundary,
naming the requester in the lease.
Every older writer's CAS is conditioned on an earlier version and fails; on
re-reading the head, the generation tells it to stop. Nothing about ownership is
checked at replay, and the old writer's unacknowledged buffer is discarded.

- **Every committer carries the generation,** background tasks included:
  statistics, compaction and cold promotion commit through the writer's handle. A
  handle is closed when its session ends (a dataset reloaded or recreated in the
  same process), even if a task still holds it.
- **The writer's gate.** The writer answers from its own state and accepts
  writes only while its lease, timed from the renewal's send on a clock that
  keeps counting through a host suspend, cannot have lapsed; the gate closes a
  twelfth of the lease duration early to cover clock-rate differences
  (direction document, decision G1). Past the gate, writes are refused with
  an error naming the writer. The runtime is told this instance stopped
  writing only if no renewal lands within one more lease duration. The holder
  renews from the moment it takes the lease, while its logs still load at
  startup or as it takes them over from another instance, so a load that
  outlasts the lease does not lapse it (`standby-slow-load`; the
  `standby-slow-load-renew-after-load` control renews only after the takeover,
  and a healthy holder loses its lease). Each renewal is due a renewal period
  after the previous one started, however long that one took, and at once when
  it leaves less than a period; an open that finds a renewal due makes it
  first. A renewal moves the gate's deadline only once the unit's lease and
  every member's own lease are renewed, and the keeper's pass moves writes
  already open to it as it lands. A standby that takes members over renews the
  lease while each log loads again, under the same lock as every other change
  to the lease state. No renewal waits for a commit in flight: each log
  publishes the generation it is written at whenever its state is returned.
- **With several writers,** the head's `lease` stays the
  ingest writer's generation. Each other unit, a maintenance unit or a source
  partition, has its own lease and its generation in the dataset state; a
  turnover is a head commit that raises it, and `apply` refuses a record whose
  unit generation is below the state's. A takeover therefore fences only that
  unit's older owner; writers of other units just lose one race and retry
  ([decision C2](object-native-metastore.md#concurrency)).
- **Safety comes from the head, not from lease timing.** A new generation in the
  head fences every older writer, so an instance told it is the writer, such as a
  restarted pod or a replacement node, takes over at once. A standby is not told:
  it takes over only once the holder's lease has lapsed or been handed back,
  which keeps two live instances from fencing each other back and forth. The
  lapse is judged on the observer's monotonic clock, so skew cannot expire a
  live holder.
- **A restart takes its own lease over at once.** A lease names the instance
  identity (`SPICE_INSTANCE_ID`, else the host name) and the process. The first
  time a process decides on a unit's lease, or on a member dataset's own lease,
  it takes over a live lease under its own identity that another process wrote
  and that names no other instance as its handoff target. It does not wait for
  that lease to lapse. That process is the instance's previous run, such as a
  pod restarted after a crash, or a live process misconfigured with the same
  identity. The takeover raises the generation in the head, so the other
  process commits nothing after it. A live duplicate finds the lease changed at
  its next renewal. It has seen that lease before, so it stands by and logs the
  duplicate identity rather than take the lease back. Each process takes a lease
  over this way at most once, so two duplicates cannot flap. Only one of them
  ever commits, which is the "never both write" guarantee
  ([#16977](https://github.com/spiceai/spiceai/issues/16977)).
  A live duplicate keeps uploading until it learns. Its uploads have unique keys
  and no commit names them, so they are orphans. Its other effects wait for a
  commit:
  - Sources acknowledge only after a commit.
  - The orphan sweep retires files only through a commit.
  - A PostgreSQL slot admits one active consumer.
  "Decides" covers any acquisition that reads the lease and gets an answer.
  A failed read or write, or conflicts on every attempt, leaves the first
  sight for the next acquisition. The sight is kept per process, per state
  location and per lease path. Snapshot writer leases keep waiting for the
  lapse, as their uploads are not fenced by a head generation. The model
  checks the safety of such takeovers, not the at-most-once rule:
  - It lets a restarted instance take over its identity's live lease at any
    point until it first acquires a lease, which allows more than the code
    does.
  - `standby-restart` keeps every timed property.
  - `standby-restart-dup` lets every instance share one identity and stays
    safe.
  - `standby-restart-dup-no-generation` drops the head generation and accepts
    a stale commit.
  Lease unit tests check the at-most-once rule and that no lease flaps.
- **Lease timing affects availability only.** A standby that takes the lease
  early, while the holder still renews, makes two instances ingest briefly, but
  the generation in the head fences the old one, and no safety property breaks.
  After the holder fails, a standby takes the lease once it has seen the lease
  unchanged for the lease duration, which starts at most a renewal period after
  the failure, and ingests once its logs load. A holder whose logs load for
  longer than the lease keeps the lease meanwhile, so no standby takes over a
  slow load.

Model: `commit-no-lease`, `commits-commit*`; standbys: `standby`, `standby-three`, `standby-early-safety` (early acquisition stays safe), `standby-no-generation` (fencing by the lease object alone accepts a stale commit), `standby-restart`, `standby-restart-dup`, `standby-restart-dup-no-generation` (restart takeover, above), `standby-early-acquire`, `standby-no-renew`, `standby-slow-load`, `standby-slow-load-renew-after-load` (renewal while the logs load, above).

### Instances sharing a location

Instances that run the same Spicepod on one location share its accelerations.
Every dataset outside the instance's own catalog (see
[Placement](#placement-and-the-data-path)) opens under a writer lease: the
holder consumes the source and writes; the others serve queries as replicas
from shared state and take over when the lease lapses or is handed back. Each
source follows three rules:

- *consume only while holding the lease:* a PostgreSQL standby does not attach
  to the slot, and an SQS standby does not poll;
- *acknowledge the source only after the commit* (decision L2);
- *replay after takeover:* PostgreSQL resumes from the committed position; SQS
  redelivers undeleted messages, so the new holder skips files the log already
  records.

The name registry is a unit of its own, never balanced, and only its holder
registers a dataset. Instances started together with one Spicepod all load
each dataset, and the holder creates it. So an instance that loads a dataset
the registry does not name waits while the registry still gains datasets, and
one renewal period after the last one, for up to four lease durations. When the
registry stays the same that long, or keeps changing longer, the holder may not
load the dataset at all. That happens in a rolling
update that adds a dataset, while the holder still runs the previous Spicepod.
So the instance asks for the registry with a handoff request, repeated each
lease duration, naming the holder it last read. If the request is present at
the holder's first check, the instance asks again up to a lease duration later.
The holder hands the registry over at renewal, at a commit boundary.
The instance then opens every dataset registered meanwhile
and creates the dataset under its own lease. After four lease durations without
the dataset, the registry, or a dataset newly registered within the first four,
the load fails with an error that names the holder.

Each request has its own id. When the instance stops waiting, also when the
wait is cancelled, it withdraws every request it wrote that may still be
stored, and a graceful shutdown retries a withdrawal that failed.
A request another instance writes between the withdrawal's read
and its delete is deleted too, and its requester asks again a lease duration
later. A request left by an instance that stopped is ignored once the holder's
generation changes. If the requester stops between its request and the holder's
next renewal, or its write lands after the holder's first check and the
requester is gone, the handoff can still pause writes once, until the lease
lapses and a standby takes over.
Balancing requests have the same bound.

A drop commits to the dataset's log and then removes the name from the
registry, and the two leases can come free seconds apart after their holder
stops. So an instance that writes the dataset, but not the registry, first asks
for the registry the same way, for up to two lease durations, and refuses the
drop before the log changes when it still cannot write it. A registry that moves
to another instance between the two commits leaves the dataset named without its
table until the drop is repeated.

A create's registration commits only while the registry still names no folder
for the dataset, and holds exactly the bookkeeping the create moved into its
log. Both are checked against the state the commit applies to. A create on an
instance that no longer holds the registry is fenced by the registry head's
generation, and the instance starts the create again in a new folder, since the
log it created keeps its own, waiting for the dataset or the registry. A create
that began before the registry changed writer can also resume after its instance
holds the registry again. It then finds the dataset registered and opens that
copy, as a create that loses the race does. Either way, and whenever the create
fails after creating its log, that log stays unnamed: its write unit stops
counting it and hands its lease back, so the folder ages, and a later open
reclaims it. The `registry-create` run moves the registry between two instances,
up to three times, while either creates the dataset, in a rolling update and
with one Spicepod on both. A registered folder is never replaced, and every
serving instance reads it. Its control `registry-create-unconditional` registers
without the check and replaces the folder the other instance registered (model:
`registry-create`, `registry-create-unconditional`; the handoff itself:
`standby-handoff`, `standby-handoff-three`). The integration test
`a_create_resumed_after_the_registry_moved_away_and_back_opens_the_registered_copy`
replays that schedule through the catalog, and
`a_create_fenced_by_a_registry_handoff_starts_again_in_a_new_folder` the one
where the other instance does not load the dataset.

A replica opens a dataset from the head, follows commits it did not write
(scans union their files, and the PK and deletion indexes merge their state),
and rebuilds derived sidecar indexes, such as full-text search, from the
committed state it follows. A write on a replica is refused with an error that
names the writer.

**Clusters.** A cluster's executors share the location as the instances
above do, one log per dataset (decision L3): the executor holding a dataset's
writer lease runs its refresh or change stream for all of it, and every other
executor follows the dataset as a replica. Write units spread across the
executors and move on takeover and handoff as they do between instances, so
a cluster adds no lease, record or object. The scheduler's partition
assignment only routes reads: a scheduler reads each partition from a ready
executor with a filter for that partition, preferring the executor assigned
it, and from any ready executor when none is, so an executor that leaves
costs no reload from the source. A scan's filter on a partition expression
skips the other keys' files by their recorded key. The scheduler opens no
dataset's acceleration, in the location or in its own directory, and writes
nothing to the location.

**One query reads each executor's own commit.** Each executor follows a
dataset's head on its own, so a query that reads a dataset's partitions from
several executors can read them at different commits: a change that moves a
row between partitions can show it twice or not at all (#17904). A snapshot
token the scheduler sends with each executor scan closes this; it is an open
question below.

**PostgreSQL consumer identity.** A dataset's generated slot is named for the
dataset and the identity recorded in its state location, so instances sharing
that location share the slot and another location has its own consumer. The
SQLite copy kept for rollback used an instance-scoped generated slot; once the
location-scoped slot is in place, the attaching writer drops that slot if it is
inactive, so the source does not retain WAL for it
([#16917](https://github.com/spiceai/spiceai/pull/16917)). A rollback finds the
slot missing and creates it again, past the position the rollback copy recorded,
so it rebuilds from the source (`rebuild_cause=acknowledged_past`). An
explicitly configured `pg_replication_slot` is shared by both copies, so a
rollback after the object-native copy has acknowledged past it rebuilds the
same way; see
[PostgreSQL logical replication](../features/postgres-replication.md#the-previous-slot-after-an-upgrade).

## Readers

- **A replica confirms the head when a query needs it.** Every query serves at
  least each commit acknowledged S (the view lag) before it started, except
  during a version switch that loads lookup indexes. The switch publishes the
  index together with the file list, schema, and statistics. A bounded replica
  serves the previous version until the switch completes, even past S, and
  `dataset_acceleration_replica_lag_ms` reports the gap. The previous version
  keeps its original confirmation time. A run that cannot load leaves its
  files readable in full at the new version. A load with no bytes received or
  run decoded for G drops its unfinished runs. S = 0 waits for the switch to
  the confirmed version, even if a newer version is already loading. G limits
  the confirming GET and serves as the run's idle window.
  Bounding the switch by the freshness target is a possible follow-up.
  A query reuses a scan view whose head read was sent at most S before the query arrived, or
  else waits for the first view whose head read was sent after it arrived, and
  shares that read with the queries around it. S is the lag a read-only
  `changes` dataset's writer reuses a view for, and it applies to every
  dataset a replica follows, whatever its refresh mode. While queries use the
  table, a background refresh confirms the head every S/2, so a queried table
  costs a replica about two head reads per S whatever its query rate. With
  S = 0 every query waits for a read sent after it arrived, and a write
  statement's reads always do, so a write never reads a view older than a
  commit acknowledged before it started. A replica reuses a view only at its
  own current state, so an instance whose writer lease lapsed still serves its
  own acknowledged writes. A confirmation is a conditional GET
  (`If-None-Match`); a 304 means nothing changed, and a 200 carries the window. A
  node further behind fetches the listed batches it needs, in parallel. The
  writer never polls its own datasets. A table that a reload of the dataset
  replaced follows the same way, so what still queries it serves the
  replacement's commits; while the instance holds the lease, the state it
  committed is the head, and a confirmation reads nothing. Until the replacement
  has opened or changes the dataset, the replaced table answers from the state it
  loaded, which is still the committed one while the instance holds the lease, so
  an open that the store fails does not by itself fail its queries. Once the
  replacement is registered, each `localpod` dataset that read the replaced table
  directly or through another, and has loaded, is registered over the replacement
  in one step, as the Spicepod in force defines it. One that cannot be keeps the
  replaced table, and one that has its own acceleration, embeddings or full-text
  search is left as it is. On a replicated copy, only the
  follower reads the dataset head. Queries use the version it last published.
  Freshness on the copy depends on the follow period. Lag behind the writer
  can be longer while objects replicate ([Future: multi-region](#future-multi-region)).
- **Freshness counts from when the GET was sent,** not when the response arrived,
  so a stalled response cannot make an old head look fresh. A query whose
  confirming read has not returned within G of its send fails rather than answer
  from a state it could not confirm (`HEAD_CONFIRM_DEADLINE`). Model:
  `reads-bounded` (S = 1), `reads-linearizable` (S = 0); counting from the response fails:
  `reads-response-time`, and with S = 0 so does serving a GET sent before the
  query started: `reads-tick-only`.
- **A replica's query stops at its read deadline:** T after the confirming
  GET's send, on its own clock. While serving the previous version during an
  index load, it keeps that version's deadline. A read error after that is
  reported as the query having outlived its files
  ([Data files: retirement and orphans](#data-files-retirement-and-orphans)).
- **Cost.** An unchanged head costs one GET with no body. Readers outnumber
  writers, which is why a poll is one GET. Every system surveyed (SlateDB, Lance,
  Delta Lake, Iceberg) polls; writers never hint.
- **Cold open: two dependent steps,** whatever the tail length: GET the head;
  then, in parallel with bounded concurrency, the checkpoint the floor names and
  the batches above it (Diagram 3). Then apply the window. The checkpoint
  cadence keeps the batch count small. On a replicated copy, the dataset
  remains unready until cold open finds a read commit whose whole state is
  present. It serves the newest such commit.
- **The state lives in memory.** Queries never fetch from the metastore's
  storage; they read data files.
- **A referenced object that is missing is an error, never an empty result**
  (I4). A listed batch missing above the floor is an error, never an empty
  range. A cold open that finds a listed object gone while the floor has moved
  starts over from the newer head; it returns that head's state, never a mix.
  A replica on a replicated copy treats a missing listed batch, spilled
  record or checkpoint page as pending replication. It retries at the gap,
  leaving the read position at the last commit it has read. A payload its
  head carries (`newest_payload`) is read from that head, so the replica
  waits for that record's object only under a later head. It ignores a
  head with a lower commit or floor in the same
  incarnation, and handles incarnation changes as in the shared location.
- **A data file the committed state names and the store cannot serve fails the
  query** with a typed error: `DataFileError::Missing` for a data file or
  deletion vector that is not in the store, `DataFileError::Unreadable` for one
  that cannot be read as committed, such as one shorter than its commit
  recorded (`dataset_storage.rs`). The message names the dataset, the file and
  the data path, says the query fails rather than return partial rows (or rows
  the dataset deleted), and gives the recovery: start the dataset once with
  `acceleration.mode: file_create`, which reloads it from its source into a new
  folder. Spice does not reload on its own: a reload re-reads the whole source
  and replaces the copy, which the user decides. The scenario
  `object-native-data.yaml` truncates a data file, then deletes it, and checks
  the error each time. A replicated copy reports missing files with the same
  error as any instance.
- **Readers consult only the head and what it lists,** so a late write elsewhere,
  such as a stale batch create, cannot change what they read.
- **A record whose guards fail on apply** is a corruption error that refuses the
  dataset, never a skipped record.
- **A replica serves the schema its writer committed** and commits none of its
  own: on following the log it takes up a stored schema that widens the one it
  serves (an added column, a widened type, relaxed nullability), and refuses
  queries on any other until it loads the dataset again. A query planned before
  the change answers in its planned schema, by column name with checked casts,
  and a cached plan is reused only while its tables keep the columns it was
  planned against. A writer never drops a shared copy to apply a schema change
  or a settings rebuild; it fails the dataset instead (model: `schema` and its
  controls). `docs/cayenne/cayenne.md` has the details.

Model: `retention-readers-response-time`, `commits-storage-no-missing-2-exhaust`, `concurrent-floor-aligned*`.

## Dataset state and checkpoints

Everything Cayenne's catalog holds becomes **dataset state** (`DatasetState`,
`cayenne-metastore-actions/src/state.rs`): one value per dataset, the result of
applying every committed record in log order to an empty state. A deterministic
`apply(state, record)` is the only code that changes it: the writer runs it
after its own commit, readers while following the log, and recovery on open.
Guards are checked inside `apply`, so all three agree. Nothing in storage is
updated in place.

### State is a checkpoint plus a tail

A checkpoint at commit n is one immutable object, `checkpoints/<n>`, holding:

- **the root:** the whole dataset state at n, encoded as one record of actions
  that rebuilds it from an empty state (`state_as_root`), so loading a
  checkpoint is applying one record. The root is cut into pages; the object
  holds the pages this checkpoint writes, and the checkpoint lists the older
  checkpoint objects that hold the rest, with the positions it uses in each,
  and the order of its pages ([Checkpoint pages](#checkpoint-pages));
- **attempt evidence:** the accepted attempt ids within the evidence horizon,
  each with the store time it was first seen;
- the log's incarnation and the commit n.

The tip is that checkpoint, plus the records in listed batches, then the window.

```mermaid
flowchart LR
    HEAD["head<br/>floor = 40 · batches [42] · window [43–44]"]
    CKPT["checkpoints/40<br/>root: the state at 40 as one record<br/>attempt evidence"]
    B41["wal/41<br/>records 41–42"]
    BLOB["data/&lt;table_id&gt;/blobs/&lt;uuidv7&gt;<br/>schemas · statistics · PK index"]
    VX["data/&lt;table_id&gt;/&lt;write_id&gt;_&lt;n&gt;.vortex<br/>data/&lt;table_id&gt;/deletions/delete_&lt;uuidv7&gt;.arrow"]

    HEAD -->|"1 · GET head"| APPLY
    HEAD -->|"2 · names checkpoint and batches"| CKPT
    HEAD -->|"2 · in parallel"| B41
    CKPT -->|"3 · root"| APPLY["apply(state, record)<br/>in commit order"]
    B41 -->|"3 · records 41–42, then the window 43–44"| APPLY
    APPLY -->|"4 · state ready, queries start"| MEM["in-memory dataset state<br/>(what queries read)"]
    MEM -.->|"5 · on first use"| BLOB
    MEM -.->|"6 · scans read files"| VX
```

*Diagram 3: dataset state. The head names a checkpoint and the batches after it, and holds the newest records inline; `apply` folds them into the in-memory state queries read. Edge numbers give the load order: queries can start at step 4, and blobs and data files load when first used.*

**Writing a checkpoint at commit n,** a batch end: encode the state at n, write
the checkpoint object, with its new pages, by create-if-absent, and record its floor
in the next commit's CAS, which also trims the batch index. A writer's
checkpoint costs no CAS of its own; a separate maintenance process would need
one. Two checkpoints at one commit hold the same state, because `apply` is
deterministic and a commit number names one state. The encoding and upload run
beside the commits, on a blocking thread, and one checkpoint uploads at a time:
its floor is recorded at the first commit after the upload finishes, and a
commit waits for it only once the head lists half its batch index (at most 32
batches) above its floor.

A checkpoint uploads every page that changed since the last one, and a table's
write buffer is state: its entries hold the rows of appends not yet in data
files, and a flush replaces them all every few dozen commits. A checkpoint after
each batch would therefore write most buffered rows a second time, so the writer
checkpoints after eight batches: one upload per 512 commits at the batch record
limit. A log that opens replays the batches above its floor: eight in the steady
state, and up to the 32 a commit lets an upload fall behind. A writer whose head
can list fewer than sixteen batches checkpoints at half of what it can list, so
the batch index never fills first. Each commit still folds the records of the
batch it sealed into the state the next checkpoint encodes, also while a
checkpoint uploads, so a commit folds one batch (the first after an open, every
batch the open replayed) and no record is held in memory past its batch.

#### Checkpoint pages

A checkpoint that rewrote the whole state would grow with the dataset's file
count, not with what changed (decision S1). The root is cut into pages
instead, and a checkpoint writes only the pages its floor's checkpoint does
not use, all of them in its own object, so its upload is one write whatever
the number of pages: a store that takes its durable writes a few at a time (a
local directory syncs each file) never queues one write per page.

- **Pages are cut by content.** The root is a run of items (its actions, with
  each collection's entries one action apiece, `cayenne-metastore-actions/src/pages.rs`).
  A page ends after an item with probability item bytes over 16 KiB, drawn from
  the item's BLAKE3 hash, so the same run of items always cuts into the same
  pages, and a change perturbs only the pages around it. Each page encodes a
  record of its items, and the pages concatenated decode as one record. Items
  are applied in order (a table before its files), so page order matters.
- **Encoding is incremental.** The writer keeps, from the state it last
  encoded, each item's draw and length and each page's digest, and finds the
  entries a collection changed with `imbl`'s diff, which skips the subtrees two
  versions share. It re-encodes only changed items and the items of the pages
  they fall in. A failed upload or a replaced floor state resets it, and the
  next checkpoint encodes every page.
- **One object per checkpoint, which packs its pages.** `checkpoints/<at>` is
  an 8-byte magic, the index's length (8 bytes, little endian), the index (each
  page's BLAKE3 digest and length, in order), the pages, then the checkpoint
  encoded, its length and an 8-byte magic. The bytes up to the end of the
  pages are the object's *pack*: one ranged read fetches an index with its
  pages. The index is written once, with the pages.
- **A checkpoint lists packs, not pages.** For each object it uses pages of
  (its own last), it lists the object's commit, the BLAKE3 digest and length
  of its index, the length of its pages, and a roaring bitmap of the positions
  it uses. Its root is a list of runs, each "the next `count` used pages of
  pack `slot`", taken in ascending position. A page kept from an older object
  keeps its order relative to the other pages kept from it (the walk order of
  items is fixed), so the runs grow with the pages that changed, not with the
  root. The writer checks this rather than trust it: a kept page that would
  come before one kept ahead of it from the same object is written again
  instead. A reader checks that the runs take every used position exactly
  once, and refuses any other checkpoint.
- **A page is kept only from the floor.** A page whose digest and length the
  floor's checkpoint uses is kept where it is; any other is written into the
  new object. A page found present in an older object but not used by the
  floor is never kept, since a collector may be deleting the object. A page
  given without bytes that the floor does not use fails the upload. The writer
  reads the index of each object the floor lists, checked against its digest,
  to match pages. It keeps the indexes of the objects its last checkpoint
  lists, so in the steady state it reads only the floor's object; a writer
  that takes a log over reads each other index once, with one ranged read.
- **Sparse objects are written again.** A checkpoint that would use fewer than
  half of an older object's pages (the bitmap's cardinality against the
  index's length) or pages holding fewer than half its page bytes, so a reader
  fetches at most about twice the bytes it uses, or that would list more than
  `MAX_PACKS` (16) objects, its own included, writes those pages into its own
  object instead, oldest objects first, from the bytes the caller gave or with
  ranged reads of only those pages: one read per run of adjacent pages, at
  most `MAX_PACKS` at once, so no byte between them is read. A reader makes at
  most `MAX_PACKS` reads of checkpoint objects, and an object is not kept for
  the sake of a few pages. Which pages are written again depends only on the
  floor's checkpoint and the new root, so every attempt at `at` on the same
  floor writes the same bytes.
- **Readers check everything they read.** A reader reads the floor's object,
  then each other pack it lists with one ranged read, in parallel; it checks
  each index against its digest and each page against the digest and length
  its index lists, and refuses any that does not match.
- **Other forms are refused.** An object without the pack's header and
  trailer, such as a checkpoint that holds a whole root, is refused rather
  than read.
- **Collection keeps the objects the floor lists**
  ([Log objects below the floor](#log-objects-below-the-floor)).

What is left of decision S1 is loading pages when first needed and keeping
each collection in key order, so a reader fetches only what it uses; today a
reader fetches every page at open. That remains an [open decision](#open-decisions).

Model: `checkpoint-packs` (holds), and the controls
`checkpoint-packs-collect-below-floor` (deletes every checkpoint object below
the floor), `checkpoint-packs-reuse-found-present` (keeps a page from any
object found present), `checkpoint-packs-reuse-older-floor`,
`checkpoint-packs-collect-ignores-floor` and
`checkpoint-packs-collect-trusts-recreated` (a collector that trusts a
checkpoint a fenced writer created again at its floor), which each fail
"retained checkpoints are whole".

The model leaves which used pages are written again to the writer's choice, so
it covers the half-used and object-count rules. Page order and the index
checks are outside it; the head log's tests cover them, a seeded sweep of
chained checkpoints among them.

Model: `naming`, `naming-no-commit-number`, `commits-storage-no-published-2-exhaust`, `dataset-byte-window-metadata-prefix*`.

### What the state holds

The record format mirrors Cayenne's catalog: each `MetadataCatalog` change
becomes one or more typed actions (`cayenne-metastore-actions/src/proto.rs`),
and one record carries every action of one catalog transaction or
acknowledgement point. Per dataset, the state holds its tables, unresolved
`Prepare`s and source positions; per table:

- **The table entry:** name, schema (a blob reference), primary key and
  on-conflict settings, the data path (relative to the location when it is
  under it, [decision D4](object-native-metastore.md#data-files)), the
  current snapshot id and the `seq` high-water mark. `CreateTable`,
  `SetSchema`, `SetConfig`, `SetCurrentSnapshot` and `DropTable` change it,
  each guarded (the name is free, the table exists, the snapshot pointer is
  still the expected one), so a racing or stale writer has no effect.
  `AdvanceSeq` moves the high-water mark forward only.
- **Live files,** keyed by (snapshot, path): path, rows, bytes, min/max `seq`,
  digest, optional ETag from the write, the footer statistics its writer
  recorded, and the order a compaction wrote it in ([Compaction in
  place](#compaction-in-place)) (`FileEntry`). Reads use `If-Match` when the
  ETag is present, except on read-only copies or with
  `cayenne_integrity_checksums: false`.
  `AddFiles` adds them under a snapshot, `RemoveFiles` removes a snapshot's
  files, and `ReplaceFiles` swaps a compaction's inputs for its outputs in the
  current snapshot ([Compaction in place](#compaction-in-place)). A file's
  statistics live only in its entry: no scan saves any apart
  from it, so they leave with the entry. A file recorded without them (its
  statistics failed to serialize, or a rebuild listed a file this process did
  not write) reads its footer.
- **File groups** (protected snapshots): each group's delete fence, set by
  `SetGroup` and removed by `RemoveGroups`.
- **Deletion vectors:** path, kind (key or position), the target file of a
  position delete, `seq`, reinsert `seq`, count and size. `AddDeleteFiles` adds
  vectors stored as objects, and `AddInlineDeleteFiles` adds small vectors whose
  deletes the entry carries itself ([Deletion vectors under CDC](#deletion-vectors-under-cdc));
  `RemoveDeleteFiles` removes either by id or at and below a `seq` cutoff.
  A cutoff clear is safe only under **coverage**: every live file, cold files
  included, that could hold a row the deletes hide has applied them, and no
  inline row they hide remains. `apply` does not
  check coverage; the maintenance that writes the clear must hold it.
  - *Coverage includes inline rows.* A seal's shadow is an inline record, not a
    file, and a later seal's delete is what hides a superseded shadow row. If a
    clear dropped that delete while the shadow still held the row, recovery would
    read the key twice. The clear waits for the checkpoint that moves the shadow
    into a file. The engine's bake prunes at the lowest of the delete fence, the
    highest `seq` it folds and its cold-tier cap, which keeps the delete.
  - *A key-list delete hides inline rows without rewriting them.* A delete whose
    key vectors name every key of its filter (a change stream's `pk IN (...)`)
    leaves the small writes' inline entries as they were; the vectors hide
    those keys' inline rows, and the writer takes them out of its cached inline
    view when it publishes the delete. Rewriting each entry that held a deleted
    row instead copied those entries whole into the record: about 38 entries
    per commit in a CDC churn, and in the churn measured under
    [Deletion vectors under CDC](#deletion-vectors-under-cdc), leaving them
    cut the bytes a commit uploads from 239 KB to 125 KB and change lag P99.9
    from about 436 ms to about 337 ms. So the orphaned-vector sweep, the bake
    and the cold tier's clear each cap their cutoff one below the lowest `seq`
    of an inline row (`inline_rows_floor`) or at the `seq` the inline rows are
    settled through, whichever is higher, and a flush writes only the rows
    the vectors leave visible. Inside a same-record scope the delete publishes
    only after the scope's record commits, so the scope's later writes read its
    unpublished key deletes as applied at their sequence, as readers will: a
    later exact `DELETE` of a key the scope already deleted counts nothing. A
    delete found by scanning the data files, a position-based table, and an
    `on_conflict: do nothing` table still rewrite the entries: the scan does
    not see inline rows, positions cannot address them, and that table's key
    set must stay exact. Model:
    `delete-coverage-inline` holds; `delete-coverage-inline-no-inline-floor`
    finds a cleared delete bringing an inline row back.
  - *A bake settles the inline rows before it prunes.* The inline tier flushes
    by its size, so one small write followed only by writes too large to be
    inline would hold every later prune below its `seq`. Before a bake takes the
    compaction lock, which returned merges share, it takes the table's write
    lock while no change to the inline rows is unpublished. If the deletion index
    hides any inline row, one record drops those rows from the inline entries. The
    visible rows stay inline at their `seq`. The rows are then settled through the
    newest published delete, and an inline write takes its `seq` under the same lock,
    so an inline row written after the settle is above it. No vector at or below it
    then hides an inline row, and the prune, the sweep and the cold tier's clear may
    pass the rows left. The prune goes no higher than the settled `seq` or the
    floor. The writer keeps the settled `seq` in memory only: a
    reopened table starts again from the floor. A bake does not advance
    it while the mem tier or a seal's shadow is in use (their
    deletes are not all in the deletion index), after a write whose outcome is
    unknown, or when the inline rows need a memory reservation to read. The
    model checks this rule, not the engine's locks, and assumes that deletes
    publish in `seq` order:
    `delete-coverage-inline-settle` holds;
    `delete-coverage-inline-settle-keeps-rows`, which records the sequence
    without dropping the rows, and `delete-coverage-inline-settle-unpublished`,
    which settles past a durable delete the index does not hold yet, each find a
    cleared delete bringing an inline row back.
  - *A merge's cutoff stays below the deletes of a staged update.* An update takes
    its delete `seq` when it is staged and publishes it later, and a later write can
    publish first. The newest published delete is then above deletes the merge did not
    apply, and a merge recorded there would hide them from its rows for good: both
    versions of a key would show. So the writer keeps the delete `seq` of every staged
    update until it publishes or fails, and a bake or a size-tier merge, its own or
    handed out, records a cutoff below the oldest. Snapshots above that cutoff are
    left out, and the end of the update asks for the pass that takes them. An update
    that committed without publishing counts until the deletes are loaded from the
    catalog again. The settle stops at the same place. In the model's terms the update is an upsert in the
    publisher's memory: `compaction-handout-protected` holds, and
    `compaction-handout-protected-cutoff-ignores-memory` and
    `compaction-handout-protected-hands-out-above-cutoff` each find wrong rows.
  - *A bake takes the snapshots in the order of the `seq` they are clean through.*
    Equal ones go by id. Creation order would put a merge that a staged update held
    back after newer snapshots, where it blocks the prune. The order only decides how
    much one bake merges and prunes: that model merges any two runs, and no prune
    passes the check of the live snapshots. Only the writer orders them; another
    instance merges the snapshots it is named.
  - *A merge's cutoff counts deletes it no longer holds in memory.* A bake
    drops the deletes it applied from the in-memory index, while their vectors
    stay until a clear or the deletion-vector sweep removes them. A later merge
    that took its cutoff from the emptied index would record one below those
    vectors, and the next open would apply them to its rows, hiding a key
    deleted and then upserted again. Its cutoff starts at the newest delete any
    earlier prune applied (`mem-tier-no-pruned-floor`, #16706).
  - *An unresolved `Prepare` caps the cutoffs.* A `Prepare`'s deletes take effect
    only at `Resolve`, so while one touching a table is unresolved, every cutoff
    a maintenance record writes for that table stays below the lowest `seq`
    among its actions there. Otherwise a covered clear after the `Resolve` would
    bring a deleted row back. An abort leaves no trace in coverage or cutoffs.
  - The deletion index is derived on open.
- **Write-back markers:** keys written but not yet delivered to the source.
  `MarkDirty` is in **the same record** as the write it tracks; `ClearDelivered`
  removes a marker only if no newer one exists for that key ("latest wins").
- **Table statistics:** the column statistics (carried in the record up to
  8 KiB, else a blob reference), a blob reference to the NDV sketches, the
  row count and an exact flag (`SetTableStats`, `ClearTableStats`). See
  [Statistics](#statistics).
- **Unsketched files:** the keys of the data files whose rows are in no
  published NDV sketch. A new file's entry marks its key
  (`FileEntry.sketch_pending`); a `SetTableStats` whose sketches hold its rows
  names it (`sketched`) and clears it; it leaves with its file. A record that
  retires an unsketched file marks the data files it makes live, which may hold
  that file's rows: the files it adds, and the files of a snapshot an earlier
  record added and this one makes current, as a compaction commits. A
  `ClearTableStats` marks every live data file, since no published sketch is
  left. A checkpoint states the set (`MarkUnsketched`).
- **The PK index:** a blob reference recorded with the snapshot it describes
  (`SetPkIndex`, `ClearPkIndex`).
- **The cold tier:** its file list, inline in the state (`AddColdFiles`,
  `ClearColdFiles`, `ClearColdStats`).
- **Index runs and partitions:** `AddIndexRun`, `RemoveIndexRun` and
  `AddPartition`. A write can upload its lookup-index run before publishing
  the data. The record that makes the files live then carries `AddIndexRun`
  for the uploaded run, alongside any full-text run. A replica can load those
  runs as soon as it follows the data commit. Read-back builds and background
  merges register their runs in a separate record. A run up to 8 MiB uses one
  PUT, and larger runs use multipart upload with at most four parts in flight.
  If the upload for the data commit fails, the record is not published.
  If the lookup build cannot complete, the data can commit without coverage
  and uncovered files are read in full. If memory is refused during upload,
  the writer retains its coverage and registers the runs later. Until then,
  replicas read the files in full. The model checks that a registered run's
  object exists and that every file covered by a data commit's run is live in
  that record. Its control registers a run before its files go live
  (model: `index-runs`, `index-runs-register-before-files-live`).
- **Small writes:** the inline tier's rows and deletes, and the insert records
  that track re-inserted keys (`AddInlinedData`, `UpdateInlinedData`,
  `RemoveInlinedData`, `AddInlinedDelete`, `SetInlinedDeletesPublished`,
  `RemoveInlinedDeletes`, `AddInsertRecords`, `ClearInsertRecords`), carried
  over from the SQLite tables until decision S2 retires the inline tier
  ([Small writes](#small-writes)).
- **Retired files:** the keys of data files, deletion vectors and blobs that
  left the live set and are not deleted yet, each with its size in bytes.
  `apply` retires every key that was live before a record and is not after it,
  at the size its entry, deletion vector or blob reference recorded, so no
  action has to name them; `RetireFiles` adds orphans the sweep found and
  lookup-index run files, at the size the writer knows (the store's listing, or
  the run's registration; 0 for a run kept after it was unregistered), and
  `ForgetRetired` removes keys once they are deleted. No record may make a
  retired key live again
  ([Data files: retirement and orphans](#data-files-retirement-and-orphans)).
- **Source positions,** keyed by (source, partition): `AdvanceSourcePosition`,
  in the same record as the state it covers (decision L5). The connectors'
  checkpoint stores read this state and write into the next commit, so their
  API does not change.

Every guarded operation is actions plus guards in one record: a compaction
replaces its inputs with its outputs in the current snapshot, and a full
compaction replaces the table's statistics with them ([Statistics](#statistics)
has the one exception); an overwrite removes every
live file and adds the new ones; on-conflict deletions add deletion vectors and
files together; a schema change that invalidates statistics sets the schema and
clears them together.

**Where it is going: file-level actions** (decision S3). Most actions are
scoped by snapshot, as the SQLite catalog is. A compaction's commit names files
(`ReplaceFiles`, guarded by its inputs being live); running maintenance beside
the writer also needs per-file group membership and applied cutoffs, so that a
compaction conflicts only with commits that touch its inputs.

Model: `delete-coverage`, `delete-coverage-no-cold`, `dataset-prepare-cutoff-cap`, `dataset-prepare-no-cutoff-cap`, `pk-index*`, `pk-index-checkpoint-no-refresh`, `cold-promotion`, `cold-promotion-no-input-removal`.

**From the SQLite tables:**

| SQLite | Here |
|---|---|
| `cayenne_table` | The table entry |
| `cayenne_snapshot_file`, `cayenne_snapshot_file_statistics` | Live files, with their statistics |
| `cayenne_snapshot_sequence` (protected snapshots) | File groups |
| `cayenne_delete_file` | Deletion vectors |
| `cayenne_insert_record` | Insert records |
| `cayenne_pending_write_back` | Write-back markers |
| `cayenne_table_statistics` | Table statistics |
| `cayenne_pk_index` | The PK index |
| `cayenne_inlined_data`, `cayenne_inlined_delete` | Inline rows and deletes |
| `cayenne_cold_tier_file` | The cold tier |
| `spice_sys_*` (through `runtime-checkpoint-sqlite`) | Source positions |
| `cayenne_partition`, `cayenne_index_run` | Partitions and index runs |

## Commit numbers and sequence numbers

Two numbers order things, and they are kept apart (decision L4):

| | Commit number (`commit`) | Sequence number (`seq`) |
|---|---|---|
| Counts | Every accepted record: data, maintenance, schema changes, `Resolve` | Mutations: an upsert draws a delete `seq` and a higher insert `seq`; an append draws one |
| Density | Dense | Sparse: a buffer lost in a crash leaves a gap |
| Scope | Per dataset (one head) | Per table: the parent and each partition child have their own allocator |
| Assigned by | The CAS that accepts the record | Cayenne's allocator, while buffering |
| Used for | Naming states in the log: batches, checkpoints, the floor, polls and unknown-outcome resolution; when a retired file's cached segments may be released. A table's caches track a separate in-memory revision of the catalog, not the commit number | Visibility, and compaction and bake cutoffs |

`seq`s are `i64`s drawn per write operation, per table, while buffering, and
stamped into the mem-tier, the deletion index, the PK keyset, and file and
deletion-vector metadata. The object-native metastore changes neither
allocation nor stamping.

- **The rule: within each table, every `seq` in a record is above every `seq` of
  that table in earlier records.** Each table entry holds its high-water mark,
  and `AdvanceSeq` may only raise it. With one writer, each allocator is
  monotonic and each commit carries everything drawn since the last.
  Maintenance (compaction, the bake, cold promotion) draws no `seq`: its outputs
  keep their inputs' ranges and record the cutoff they applied, the committed
  `seq` they read. A new owner allocates above each high-water mark. With
  concurrent writers, a writer that loses a race restores the rule before retrying
  ([Lost races and `seq` order](#lost-races-and-seq-order)).
- **Why per table.** A dataset-wide rule compares different allocators: when one
  partition's allocator is behind, a correctly allocated record touching both is
  refused, and retrying cannot help.

**What the rule guarantees.** Per-key visibility compares one key's `seq`s in
one table, so a row with data `seq` s is hidden by a delete with `seq ≥ s`, and a
re-inserted row is visible iff its insert `seq` exceeds the delete's. Only the
files in no file group read a reinsert `seq`, and only while the table has no
file group. A re-inserted row is read from the newer file that holds it, so
honoring the re-insert over an older file's version of the key would serve both.
That rule is also why a checkpoint's insert records need not be stamped at the
checkpoint's own `seq` (`mem-tier-late-stamp` holds within its bounds, and so
does `mem-tier-no-insert-records`, which leaves them out). Cross-key cutoffs
within a table equal commit order: the bake's cutoff, compaction's "clear
deletes at or below the cutoff", the deletion-vector sweep's floor, file-group
fences, and the transaction begin token `sequence_high_water()`.

**An example.** Table T, one writer:

| Commit | Record | T's `seq` high-water |
|---|---|---|
| 7 | Upserts drawing `seq`s 100–140 | 140 |
| 8 | Compaction of files A and B with cutoff 140; outputs keep A's and B's ranges and applied deletes through 140. Cold file C still holds rows at or below 140, so those deletes stay. | 140 |
| 9 | Cold promotion rewrites C through 140. Every file that could hold a hidden row has applied the deletes, so the record clears them. | 140 |
| 10 | A schema change | 140 |

Commits 8, 9 and 10 are three states with one `seq` high-water, which is why
states are named by commit number.

Model: `seq-order*`, `seq-order-maintenance-draw`, `seq-order-drawn-cutoff`, `table-seq`, `table-seq-no-table-scope`, `naming`.

## Transactions and source positions

### Multi-table transactions across datasets

Within a dataset, a transaction is one record. Across datasets, it is two-phase
commit, each participant's records written by its own head CAS
(`metastore/object_native/transactions.rs`):

1. Write `transactions/<id>/intent`, listing each participant with the lease
   generation the coordinator holds on it, and a deadline.
2. **Prepare:** a record on each participant, written only by the coordinator
   under the generation the intent names. A takeover fences it, so no other
   process ever prepares the transaction.
3. **Decide** by create-if-absent of `transactions/<id>/decision`: `commit`
   from the coordinator, or `abort` from the coordinator when its deadline
   passes with no commit recorded, from anyone after the deadline, or once
   every participant's head lease is past the one the intent names (no
   `Prepare` can land any more). Exactly one outcome. Clock skew moves only
   when an abort can happen, and the deadline bounds how long a coordinator,
   live or dead, holds a reservation.
4. **Resolve:** a record on each participant, by the coordinator or any process
   that finds the decision.
5. **Remove the records**, intent first, then decision. The coordinator removes
   them once every participant it prepared has resolved and none of its
   `Prepare`s is in flight. Any other process removes them once storage shows a
   decision, every participant's head lease past the one the intent names, and
   no participant holding the transaction prepared, so whoever finishes a dead
   coordinator's transaction also removes its records, with no clock involved.
   A decision created after the removal (a late abort) has no intent and no
   prepared participant, so nothing applies it, and it is removed the same way.

The critical path is 4 round trips to the decision and 5 to both `Resolve`s
(counted, not measured). This path is rare.

**The coordinator's answer.** `COMMIT` answers within the deadline plus a few
attempts to record an abort, whatever storage does:

- The coordinator retries recording its commit until the deadline, an internal
  constant of 60 s, not a setting. Then it records an abort instead. An attempt
  still in flight at the deadline is abandoned. If it lands later, the recorded
  abort refuses it. If it lands after the records are removed, it is a decision
  with no intent, which nothing applies.
- It reports the decision it reads while the intent exists. The intent is
  written once, before any decision, and removed before the decision. So a
  decision read before the intent is seen is the transaction's only one. A
  decision read once the intent is gone may have been created after the
  removal. Without this check, a coordinator whose delayed commit lands after
  another process aborted the transaction, resolved it and removed its records
  reports a commit that never happened (model control
  `transactions-txn-no-intent-check-1-exhaust`).
- The answers are:
  - *committed*;
  - *aborted*: an abort is recorded, or the coordinator never tried to commit,
    since only it records a commit;
  - *outcome unknown*: storage confirmed no decision in time, or another
    process finished the transaction. The error names the transaction and tells
    the client to check whether its changes are visible before retrying.
- An unknown outcome leaves the participants prepared. The process keeps their
  reservations, so other changes to those datasets wait rather than fail. Once
  storage answers, it finishes the transaction in the background: it records
  an abort unless a decision exists, resolves each participant, and removes the
  records. A `Resolve` that fails stops the dataset until a restart applies it,
  like any uncertain commit, and the recorded outcome stands.
- **Not planned:** a lookup of a transaction's outcome by id, for the case the
  data cannot answer: a blind update such as `balance = balance - 30` that the
  client cannot safely retry. It needs decisions kept for a retention window
  after the records are removed. See
  [Future work](object-native-metastore.md#future-work-not-planned).

The rules each record follows:

- **Visibility changes only through the head.** Prepared actions become visible
  only at the `Resolve` record, and readers never consult the decision object, so
  the state at every commit is a function of the records up to it. Reads are not
  atomic across datasets (decision L3).
- **Accepting a `Prepare`:** its CAS succeeds and its full guard set held at its
  base: its own guards plus **no unresolved `Prepare` whose footprint
  intersects it**. Committing requires every participant's accepted `Prepare`.
- **The reservation.** `Resolve` does not re-run mutable guards, so what a
  `Prepare` depends on must stay valid. While it is unresolved, any later record
  whose footprint intersects it is rejected before its CAS and retries after the
  `Resolve`. This applies across transaction ids, to ordinary writes and other
  `Prepare`s. Maintenance continues under the cutoff cap.
- **`Resolve`** carries no lease-generation guard; anyone may write it. It is
  accepted iff the base holds an unresolved `Prepare` with the same transaction
  id **and** footprint, is exempt from that `Prepare`'s reservation and nothing
  else, and copies the decision into the record so replay never reads the
  decision object.
- **Rejected and late `Prepare`s.** A rejected `Prepare` leads to abort. One that
  lands after the abort (the coordinator's, under its lease) keeps its
  reservation and roots until a matching abort `Resolve`, and the records stay
  until then. Recovery resolves every unresolved id against its decision. A
  participant that holds a transaction prepared while its records are gone is
  an error, not an abort: its outcome is unknown.
- **GC and checkpoints.** An unresolved `Prepare`'s files are kept as referenced
  and block the orphan sweep, and `Resolve` adds no references. Checkpoints
  carry unresolved `Prepare`s.
- **A begin snapshot is kept by the retention,** like a query's. A transaction
  open longer than T may fail and is retried.
- **Ownership changes** do not invalidate an accepted `Prepare`. The new owner
  inherits every unresolved one, resolves each from its decision, and may abort
  one past its deadline or once every participant has been taken over.

CDC applies each dataset separately, and this path serves SQL
`BEGIN … COMMIT`. Making a CDC transaction that spans datasets atomic is an
[open decision](#open-decisions). A faster path is verified in the model as an
optional capability: when one writer, or one writer per source partition, owns
every key a transaction writes, it can commit the first dataset's record with an
intent for the others and roll it forward, never abort. It needs the intent in
the same record as the actions and the source position, an apply checked by
transaction id, each writer's generation in every participant's head, a
key-overlap check before rebasing a lost race, every transaction's keys in one
partition, and recovery that drains pending intents before ingesting again.
Another writer on the same keys breaks it, which is the case two-phase commit
serves (model: `intent-roll-forward*`, `intent-roll-forward-partitioned*`).

Model: `transactions-txn*`, `transactions-three-participants*`, `window-txn*`, `concurrent-txn-overlap*`, `concurrent-txn-disjoint*`, `dataset-prepare-*`, `transactions-txn-no-reservation-0-exhaust`, `transactions-txn-no-roots-0-exhaust`, `transactions-txn-no-fence-check-0-exhaust`, `transactions-txn-no-prepared-check-1-exhaust`, `transactions-txn-no-coordinator-wait-0-exhaust`, `transactions-txn-no-intent-check-1-exhaust`, `transactions-txn-no-matching-0-exhaust`, `transactions-txn-no-create-once-0-exhaust`, `transactions-txn-no-reader-log-0-exhaust`.

### Source positions and backfill

Some sources keep their position source-side, such as PostgreSQL's
`confirmed_flush_lsn`; with the SQLite metastore the consumer-side ones live in
the `spice_sys_*` tables, written separately from data. Here
`AdvanceSourcePosition{source, partition, position}` rides in the same record as
the state it covers (decision L5):

- recovery resumes from the position in the log, and the source is acknowledged
  as [the write path](#the-write-path) says;
- a source-side position may trail the log, so on restart the source replays a
  little, and changes at or below the logged position are skipped, including
  changes already buffered at recovery or any head refresh;
- with concurrent writers, each source partition's position lives in its writer's records.

**Backfill versus live CDC.** A backfill (an initial snapshot, a re-bootstrap
after slot loss, a repair) reflects the source as of its snapshot position P.
With one writer it commits before streaming resumes, so commit order is correct.
Once a backfill runs alongside live CDC, commit order is wrong, so backfill
output carries P and, for any key, a live change after P wins over backfilled
data, whichever committed first. This is a narrow, internal form of
source-version ordering, not the user-selected version column concurrent
writers defer. It must be specified before parallel loaders exist.

Model: `source-positions`, `source-ack-before-acceptance`, `source-position-before-data`, `source-position-after-data`, `source-no-redelivery-skip`.

### Local ingest log

For a local directory, the writer of an eligible append-only OpenTelemetry
dataset takes an exclusive lock on its `ingest-wal/` directory. Before
accepting writes it creates and syncs an empty segment, then publishes the
`ingest-log` head feature. The segment distinguishes an empty log from a
missing log after a crash. A reader that
does not support the feature must refuse the head. Keep the feature across
a crash, an ambiguous commit, or a shutdown with outstanding records. Remove
it only after sealing admission and establishing that every append completed
and the dataset committed the entire log. This removes the need for an
operator to coordinate a separate checkpoint store.

Each export fits in one record or follows the existing staged commit path
as a whole. An oversized export waits for the dataset commit before its
acknowledgement. Splitting a single export across independent syncs would
let a later failure leave a retryable prefix.

The writer syncs a group of numbered records, holds the rows by position
and invalidates cached reads before acknowledging. A scan captures held
rows before taking its file view. Under the listing fence the view records
both the published prefix and any committing ranges already in its file
set. The scan adds only the uncovered rows. A view behind the position
already released by the log cannot serve that snapshot.

A staged batch carries the contiguous range `(after, position]`. The
publisher validates `after` against the `ingest-wal` counter under
`spice_sys_staged_checkpoints/<dataset>`, including preceding batches in
the same commit. It advances the counter in the record that adds the rows,
under the normal lease generation check. Reclaim only records covered by
that committed position. On a lost reply or failed stage, read the durable
position and reassemble the remaining records in sequence order. A delayed
send and its retry cannot both advance the same prefix.

Closing admission stops retries between staged sends and drops staged batches
that have not been sent during removal, redefinition, shutdown, or log reopen.
Close itself does not cancel a send already in progress. Removal and
redefinition wait for its definite answer or deadline; shutdown may return
after its budget while the send retains the directory lock. If the outcome
remains unknown, the log keeps its acknowledged suffix and feature marker for
recovery by the next table instance. An unresolved send can publish after
close; its checkpoint then fences replay of the same prefix. A repair waiting
for the log's readable prefix to commit exits when that log closes, releasing
its directory lock. Removal retires the old stager before inspecting its
attachment, so a repair cannot reopen it after removal; a replacement uses a
new stager generation. Retired ordinary lanes refuse queued and unsent exports,
stop retries, and stop waiting for unresolved sends already underway.
Definitely unsent exports retain the existing retryable stopped-stager response;
an unresolved send reports its unknown outcome and warns that retrying can
duplicate rows.
The OTLP `UNAVAILABLE` status remains retryable to exporters, so this warning
is for operators and an unacknowledged export can be duplicated by an
automatic retry. A definitively uncommitted front batch prevents later
batches of its slice from committing; retirement releases their send turns.
After retirement, no retry starts against the replacement dataset. A retired
generation releases exports still waiting for an admission place. Successive
stager generations share their export admission and in-flight batch budgets;
retirement releases the old generation's permits after outstanding exports
receive definite or unknown answers. A commit already admitted to the
publisher may still finish after the exporter receives an unknown answer.
An old send's completion wakes the replacement lanes. The active-lane gauge
includes retiring generations until their sends finish.

The staged-batch wire version distinguishes the index runs from the source
checkpoint. Format 1 uses field 12 for full-text runs. Format 2 uses that
field for a source checkpoint. Format 3 uses field 12 for full-text runs and
field 13 for the checkpoint. A reader decodes field 12 according to the
format and rejects an unsupported format before publishing any rows. A
format-3 batch advances its source checkpoint with its data and index runs.

On restart, replay records after the committed position. The writer claims
both the directory and the position file before delivering replay records
to its caller. A failed owner claim cannot leave rows in a retry's replay
buffer. A read-only walk checks the synced position before a writer repairs or
reclaims any segment; a refused open leaves the files available for repair. A
busy log or a failed open must keep the writer from reporting ready.
Each group first syncs
its records, then writes and syncs a checksummed witness stating its final
sequence number, before acknowledging the group. One copy follows the
records in the same group area, with space reserved even in a full segment.
A second copy occupies a known position in the segment header, so recovery
can find it when a damaged record header loses its length. This ordering
prevents a torn, unacknowledged group from leaving a durable
claim about records that were not synced. Recovery follows the stated frame
lengths past a damaged record to find its witness, including when a previous
group's padding precedes the damaged record. If a damaged header no longer
states its length, recovery searches aligned frame positions for the
checksummed witness. If a checksum failure leaves an acknowledged gap,
preserve the affected segment and refuse queries and new exports for that
dataset until repair. The recovery reader may identify intact rows on either
side of the gap for replay, but no query may present that incomplete set as a
full answer. A table whose committed head says its log may hold acknowledged
exports refuses queries from registration until the log has been inspected
and every readable export has been installed. Each installed table has its
own recovery check, shared with its write handle. A replica's earlier
snapshot cannot satisfy the check for a new writer. A failed open keeps
both reads and readiness blocked through registration retries. Only the
exclusive log owner publishes a corruption error shared by all tables
for the directory. A successful replica inspection after a repair can
retire the specific error present when the table opened. It cannot
clear a later failure, even one with an identical message. A failed replica inspection blocks that
replica independently. The live read-only owner publishes a cursor so replicas name the
same unreadable record instead of treating the absent writer as a torn cursor.
An unsupported segment format requires an intact header checksum for that
format. When the version field and checksum are damaged, recovery reads the
checksummed record frames before deciding whether the segment is usable.
If a record header has lost its length, later bytes in that group cannot be
trusted as record boundaries and remain on disk for repair. The
idle witness may use the reserved end of the header block when the log
fills. Before erasing a released segment, sync a header marker bound to the
log identity and the minimum replay position at which its contents may be
discarded. Erase the body, then the marker. Recovery resumes an interrupted
clear only when the caller's replay position is at or beyond that bound;
an older checkpoint is refused. This prevents a torn cleanup from making an
adopted copy's sealed-prefix checksum look like damage to live rows.
A recovery copy uses the reserved header space even when a
partial block remains.
The writer retains the released position across an idle witness roll and
reclaims a preceding segment as soon as the roll supplies its successor.
An earlier release need not be repeated to make room for the next export.
If recovery finds a synced but unwitnessed append after an adopted copy's
sealed prefix, the writer keeps it eligible for an idle witness. Once that
witness syncs, later media damage to the recovered record is reported instead
of being mistaken for an unacknowledged tail.

A replica pins a table view and reads the suffix after its committed
checkpoint, both before readiness and when planning a query. A live writer
publishes a checksummed position in `ingest-wal/SNAPSHOT` after each
successful group sync and before replying. Each open gets a fresh random
epoch. The writer keeps an exclusive lock on this file while publishing.
The 48-byte position contains the epoch, the log identity, the last
acknowledged sequence and a checksum. The writer checks that identity in a
read-only walk before changing a segment, so a segment restored from another
dataset cannot satisfy the position even when its sequence number matches.
If a position update fails, the writer refuses that group's acknowledgements
and further appends. The synced group may still be adopted during recovery,
so a failed export has an ambiguous outcome. A replica requires a
live publisher while the writer owns the directory. Its SQL result cache
cannot observe a remote invalidation, so it excludes results that depend
on this table, including search function results.

A replica reads up to the captured position and checks continuity and
ownership before installing the rows. It can reuse a contiguous suffix
held in memory. A paused reader holds no lock needed by the appender.
A missing segment, unreadable record or ownership change during capture
fails the read. The replica checks the pinned view against concurrent
releases before serving rows.
Updates serialize per dataset before an `UPDATE` reserves the dataset's
acknowledgement permits and waits
for the rows already acknowledged at the log to commit. Each append holds
one permit from before its log write until its acknowledgement is present
in the held-row set. Ordinary appends run concurrently outside an update;
exporters wait before admission while the update holds all permits. The
update then takes the table's write lock for its source scan, delete and
insert. A keyless update holds its delete and replacement insert outside
the dataset log, hands them to the log as one change, and publishes both
only after that record commits. A crash
before the commit leaves the old rows visible; a crash after it recovers the
replacement. A keyed update that changes no key or partition column uses its
single upsert commit. Cancellation before the held change reaches the log
discards both staged legs and releases the permits. Once the change reaches
the log, a lost commit answer marks the table's publication outcome unknown
before readers can pass its scan fences. A committed change completes both
publishes even if the client disconnects. The held change cannot reach the
log until the replacement is staged. A failed replacement drops the held
change without publishing the delete. An inline replacement's publication
guard checks the held change's log handover before marking the table's outcome
unknown, so cancellation while its catalog change is still buffered leaves
the acknowledged rows queryable without a reload.
This prevents a new acknowledgement
from entering the scan after the drain while the corresponding staged commit
waits for the same write lock. The engine scenario
`otlp-ingest-wal-update.yaml` checks the exact rows before and after an update
with a delayed staged commit; `otlp-ingest-wal-update-recovery.yaml` kills the
writer between delete staging and the replacement, then checks the
acknowledged row after recovery. `otlp-ingest-wal-update-cancel.yaml` checks
that disconnecting before handover, including while its delete is buffered,
leaves the old row immediately readable and durable. The buffered delete
cannot mark the live table's outcome unknown because it has not reached the
log. The
`otlp-ingest-wal-update-postcommit-recovery.yaml` kills the writer after the
atomic head commit, then checks that recovery finds the replacement.
The ingest-update models show the atomicity requirement and the split-delete
counterexample. The held-change model separates the committed head from the
detached publisher, client cancellation, and replacement opening. Its
no-publisher-admission control lets replacement open after the client
disconnects and releases its admission, but before the committed rows publish.
Model: `ingest-update-design-1-exhaust`,
`ingest-update-split-delete-1-exhaust`, `ingest-update-shared-buffer-1-exhaust`,
`ingest-update-failed-abort-1-exhaust`, `held-update-held-exhaust`,
`held-update-no-publisher-admission-exhaust`.
When the dataset head names an ingest log, every query requires evidence of
its segment, even if the requested suffix is empty. A writer checks the WAL's
numbered segment list under the directory lock before replay or admission;
an unrelated file ending in `.seg` is not evidence. This also applies to a
replica that was already running when the head first named the log. A follower
uses the current head's feature so a cluster takeover that drains and clears
the feature can serve committed rows without the retired log.

The position file is a synced high-water mark, published before an
acknowledgement. Opening a writer preserves the old position until it has
checked the log and publishes the next position before creating an empty
segment. An empty, invalid position with no segment can be reinitialized. Its
file is resized to the encoded position before the new position is synced, so
trailing bytes cannot make a later open reject an acknowledged export; one
with segments refuses recovery. The cursor's log identity anchors a retry after
the first segment's header
was not created. A valid cursor with no acknowledged records can therefore
recover an empty non-required log. A required log with no segment still refuses
recovery because its committed head names that log. An inactive replica reads
every intact record
and uses the position as a required floor, so a stale position cannot hide
readable rows. A kept copy adopted after an explicit discard records the exact
sequence ranges it skipped. Its format-2 header records the boundary and
checksum of the copied prefix and the last sequence the discard can cover.
Later appends may use only space after that prefix. A changed copied prefix
still needed after the checkpoint, or a new gap beyond the recorded sequence,
fails recovery rather than becoming
another implicit discard. An inactive reader accepts the original skipped
ranges as coverage, but refuses any other gap through the published position. An invalid
cursor or missing newest acknowledged segment
refuses a partial result. A power loss while rewriting this single position
can leave it invalid; recovery then refuses a partial result until the file
is restored. A
replica cannot repair files, change the head feature
or admit writes. A takeover that installs a new table but fails to acquire
the log retries against that table while the same definition is installed.
Once the dataset checkpoint passes a kept or adopted copy's last copied
sequence, recovery does not require that copy's body or witness. It starts an
adopted copy at the sealed boundary and verifies only the suffix it still
needs. Damage to an already committed copied record cannot block a later
intact acknowledged export. The checksummed header and the published position
still bind the suffix to the log identity and its committed floor.
Recovery reads only from an adopted segment's sealed boundary when the caller
has committed the copied prefix. It does not read the body of a kept copy
whose entire range is committed. A read fault in either copied body therefore
cannot block a later intact required suffix.
The adopted segment's header is still read because its fixed-position witness
can prove that a damaged later export was acknowledged even when that export's
own frame and inline witness cannot be read.
If a later record in an adopted segment is damaged, recovery keeps that
segment for repair instead of making another kept copy. The adopted segment
may contain intact copied records before the new damage; a second copy from
only its readable suffix could make those records appear discardable after
the adopted file is moved out. Restore the segment from backup before
resuming the affected suffix.
When a live follower stages a batch before promotion, its delayed send can
reach the promoted table during ingest-log recovery. The staged commit checks
the current table's recovery refusal under its write lock, after recognizing
already-committed retries. It refuses an uncommitted batch while recovery is
incomplete. A writer that discovers a damaged record may still commit the
readable records it verified under the exclusive log lock, through the last
verified record before damage. The permission is stored on that table and
requires its log owner's unique staged-slice prefix and a checkpoint within
the verified range. A skipped record within that range need not have held
rows. Several batches may advance the checkpoint within that same grant,
including a batch that follows a skipped record. This lets the checkpoint
advance through verified records before the writer closes and reopens the
repaired log. A follower's old snapshot cannot
extend the new writer's permission. The same refusal covers
late batches from the former writer and new exports until recovery succeeds.
Model: `ingest-log-recovery-staged-design-2-exhaust`, `ingest-log-recovery-staged-unfenced-2-exhaust`, `ingest-log-recovery-staged-no-owner-2-exhaust`, `ingest-log-recovery-staged-no-bound-2-exhaust`, `ingest-log-recovery-staged-require-contiguous-2-exhaust`, `ingest-log-recovery-staged-omit-readable-2-exhaust`.

Recovery errors direct restoration for any unreadable segment. They do not
offer removal as a default action, because removing a segment can lose
acknowledged exports and cannot recover an adopted segment.

Format 1 was written only by builds of this unmerged preview. Format 2 does
not open those directories. Before replacing a preview build, stop admission,
let that build drain and stop cleanly, and verify in its catalog that the
`ingest-wal` checkpoint covers the old position file and the dataset head no
longer lists the ingest-log feature. Archive the old `ingest-wal` directory
before starting the format-2 build, which creates a new log. If either check
cannot be made, keep the old build and directory for recovery; removing the
directory could discard acknowledged exports.
A valid format-1 position remains a refusal even when every segment is gone:
that position may be the sole evidence of acknowledged exports.

Native full-text search uses the same view and uncovered rows as a scan.
A query builds a temporary run for those rows, applies retention and
ranks the run together with the published index. No replica writes an
index file or waits for the writer to publish one.

The two-record model covers writer and follower replay, a delayed
declaration racing a retry, and downgrade eligibility. It models the
record sync before the witness sync and acknowledgement. The engine can adopt
a readable unwitnessed tail on restart. Retrying a failed export can therefore
duplicate its rows without an idempotency key; the exactly-once guarantee is
for acknowledged exports. An attempted payload write, sync, position update
or append task failure after admission has an unknown outcome; the OTLP error
says retrying may duplicate rows. A refusal before admission, or proof that
the writer never attempted an export, says the export was not stored.
A writer that explicitly refuses an unwritten queued append reports that
definite refusal. A reply lost when the writer stops unexpectedly has an
unknown outcome, even if no reply reached the caller.
A later append refused after the writer has failed is definitely unwritten;
the append attempted at the failure retains its unknown outcome.
When an idle witness fails before a waiting append is attempted, that append
is definitely unwritten. If publishing a group's position fails, attempted
records have unknown outcomes and the group's unattempted suffix is refused.
A group write failure applies to the records selected for that device write;
records left beyond the group limit were not attempted and are refused.
A segment setup failure before the payload write refuses every queued export.
The log serializes append admission with a clean stop. Appends sent before
the stop are answered after sync or explicitly refused as unwritten; ones
attempted after the stop are refused without entering the writer channel.
The writer and follower model does not explore tail adoption. Its
cursor-lock case holds a reader's shared position-file lock across a writer's
failed reopen and retry. No replay callback may escape the failed owner claim.
The `inherit-ready` control lets a blocked takeover serve the old replica
snapshot, omitting a later acknowledgement.
Delivering callbacks before the claim duplicates a record in the
`replay-before-claim` control. Segment filename parsing and media damage are
checked by real-file and engine tests. The recovery model abstracts the
original copied prefix, later acknowledgements, a foreign segment, release
capacity, interrupted clearing, a released copied prefix, a recovered
append's idle witness, recopy of an adopted segment, and ambiguous failures. Its committed-prefix coverage
requires an actual later acknowledged record to be returned by the read; a
successful empty read does not satisfy it. A successful read of an intact
copy is also required. Its ten negative controls each violate the
corresponding invariant. Real-file and engine tests check these states against
the WAL implementation. This is an abstract protocol model; it does not
execute the WAL, compute byte checksums, or simulate cursor-file I/O.
Acknowledging before either sync violates the durable
acknowledgement invariants. A replica captures a position and reads the suffix
while publication, further syncs and restart can interleave. The model
checks the captured prefix exactly once. Media damage, lease transfer
and query planning are outside the model. The missing-tail case removes the
last record's segment after a crash and checks that the preserved cursor
refuses the shortened log; controls show that ignoring the cursor or
acknowledging before publishing it violates this requirement.

Model: `ingest-log-design-2-exhaust`, `ingest-log-close-pending-2-exhaust`, `ingest-log-cursor-lock-2-exhaust`, `ingest-log-inherit-ready-2-exhaust`, `ingest-log-replay-before-claim-2-exhaust`, `ingest-log-ack-before-data-2-exhaust`, `ingest-log-ack-before-witness-2-exhaust`, `ingest-log-ack-before-cursor-2-exhaust`, `ingest-log-missing-tail-2-exhaust`, `ingest-log-ignore-cursor-2-exhaust`, `ingest-log-miss-live-2-exhaust`, `ingest-log-stale-follower-2-exhaust`, `ingest-log-stale-retry-2-exhaust`, `ingest-log-unordered-retry-2-exhaust`, `ingest-log-early-ready-2-exhaust`, `ingest-log-early-downgrade-2-exhaust`, `ingest-log-recovery-design-2-exhaust`, `ingest-log-recovery-refuse-read-2-exhaust`, `ingest-log-recovery-no-prefix-hash-2-exhaust`, `ingest-log-recovery-unbounded-adoption-2-exhaust`, `ingest-log-recovery-unbound-identity-2-exhaust`, `ingest-log-recovery-forget-release-2-exhaust`, `ingest-log-recovery-definite-error-2-exhaust`, `ingest-log-recovery-no-clear-marker-2-exhaust`, `ingest-log-recovery-forget-recovered-witness-2-exhaust`, `ingest-log-recovery-verify-released-prefix-2-exhaust`.
Additional recovery control: `ingest-log-recovery-recopy-adopted-2-exhaust`.

## Data files

Decisions D1 to D4 set how data files are written and found, and decision
G1 reclaims them. This section gives the rules and the evidence for them;
reclamation is under
[Garbage collection](#data-files-retirement-and-orphans). The node warm tier
in front of the location is
[a design of its own](object-native-warm-tier-technical.md).

### Storage: one store per dataset

- **A handle per dataset.** A dataset's storage is `{store, prefix,
  local_root}` (`crates/cayenne/src/dataset_storage.rs`, `DatasetStorage`). The
  store refuses every path outside the prefix. `local_root` is set only for a
  local directory.
- **Registered under a URL of its own.** DataFusion finds the store for a scan
  or a write by the URL's scheme and host, so the dataset's store is registered
  in each `RuntimeEnv` the table uses under `cayenne://<table id>/`, and the
  table addresses its files as `cayenne://<table id>/<object path>`
  (`DatasetStorage::register`). Nothing is process-wide: two datasets in one
  bucket, a source that registered a store for that bucket, and the session's
  shared `file://` store each keep their own entry.
- **Every data operation goes through the store.** Every read, write, copy,
  rename, delete and list of a data file or a deletion vector uses it, on S3 and
  on a local directory. Only host features that need a filesystem path read
  `local_root`: the free-space probe, storage-class detection, the
  `mode: file_create` safety checks and page-cache hints.
- **Local files are flushed as the metastore's are.** A data file needs no
  more durability than the commit that names it, so both use one tier. A local
  data file is written through a store that syncs the file and every directory
  the write created, with `sync_all` (`F_FULLFSYNC` on macOS), before the call
  returns (`LocalConditionalPut::new_durable_keyed_by_absolute_path`,
  `object_store_occ/src/local_conditional_put.rs`). `object_store` 0.14 adds
  the same syncs as an option (`with_fsync`).
- **The minimum is one file flush and one directory flush.** At a final key in
  an existing folder, each file needs a flush of the file and of its directory
  before the commit names it. The files of one commit in one folder could share
  one directory flush, but only a flush at commit can share it, not a store
  whose `put` returns durable. Not built; part of the
  [open decision](#open-decisions) on the local store.
- **The local store's leftovers.** A local `put` writes `<key>#<n>` and renames
  it into place. A crash leaves that temp file, and listings hide it; a delete
  leaves its emptied folder. The store removes neither, and the orphan sweep
  does not see the temp files (unverified, code inspection only). Sweeping both
  is the store's job, not the data path's.
- **The location's credentials.** Data in the location uses the location's
  store and credentials (`runtime.state.params`). Datasets are kept apart by
  prefix.

**Historical prototype evidence, before the timestamp-floor durability barrier.** A
microbenchmark wrote one 1 MiB data file per operation under each design,
arms interleaved, n = 10,000 per arm, on a macOS APFS SSD:

| Arm | P50 ms | P99 ms |
|---|---|---|
| `std::fs` temp file and rename, no sync | 0.66 | 2.35 |
| `LocalFileSystem::put` at the final key, no sync | 0.78 | 2.05 |
| Hand-written temp file, `sync_all`, rename, `sync_all` of the directory | 9.92 | 19.46 |
| The durable store's `put` at the final key (the same syncs) | 9.48 | 19.74 |
| Final key, `F_BARRIERFSYNC` of file and directory | 2.27 | 4.51 |
| Final key, plain `fsync(2)` of file and directory | 1.05 | 2.78 |
| The staged write with a plain `fsync(2)` | 1.69 | 4.03 |
| The staged write through the durable store (about six full flushes, a copy and two deletes) | 26.26 | 50.77 |

The store adds nothing measurable over the same calls made by hand. A full flush
adds about 9 ms at P50 and 17 ms at P99 per file on macOS, whatever the code
path, and a staged write multiplies it. Linux (ext4, XFS) is not measured; it
matters only for a production local mode, which is not planned.

### Placement and the data path

- **Which datasets.** With an `s3://` or `file://` location, a file-mode
  dataset whose `refresh_mode` is `full`, `append`, `changes`, `caching` or
  `disabled`, with or without a primary key, keeps its data under
  `datasets/<folder>/data`, beside its log. `<folder>` is a slug of the
  dataset's name and a UUIDv7. A `caching` dataset lives in the instance's own
  catalog in the location, which no other instance writes or reads.
- **What is refused.** Under the flag a dataset fails to load, with an error
  that names the setting and the fix, when it sets `refresh_mode: snapshot`,
  `cayenne_s3_zone_ids`, `cayenne_datalake_location` or an
  object-store `cayenne_file_path`, or when the location is neither `s3://` nor
  `file://`. A local `cayenne_file_path` is ignored with a warning: it names
  where an earlier release kept the acceleration, which is left there.
  `mode: memory` keeps its data and its metastore in memory.
- **The table path is the placement record** (decision D4). The table entry
  stores `datasets/<folder>/data` relative to the location
  (`path_is_relative`), and a reader resolves it against the URL the catalog was
  opened at (`state_reader::stored_path`, `resolved_path`). Any other data path
  is stored as given and keeps working where it is.
- **Flat per table** (decision D1). Files are under `<table_id>/` and
  deletion vectors under `<table_id>/deletions/`, not in a folder per snapshot.
  A manifest row stores the path relative to the table; a row written by an
  earlier build as `<snapshot_id>/<name>` keeps resolving. **Why:** a folder per
  snapshot makes every subset compaction copy the files it does not rewrite
  (about one copy per file in the table), copy its picked files into a scratch
  folder, and copy late appends while writers wait. On S3 the copies run one at
  a time, and the copied files' caches go cold. Position deletes name their
  file, so a subset commit must point each carried file's deletes at its copy;
  a flat table keeps them as they are
  ([decision D1](object-native-metastore.md#data-files)).

### The live set is committed state

- **The rule** (decision D2). For a dataset in the location, the committed
  snapshot manifests are the only record of its files. Scans, compaction's
  choice of inputs, sizing, and every manifest a write records take their files
  from committed state or from what the writer itself wrote
  (`scans_from_manifest`, `snapshot_files_from_state` in `provider/table.rs`). A
  manifest that cannot be read fails the scan, as does a current or protected
  snapshot the state no longer keeps (never written, or forgotten after T);
  an empty manifest is an empty table. None falls back to a listing, and no
  manifest is rebuilt from one.
- **The writer's record.** What this process wrote and no commit names yet is
  in the table's uncommitted-files record (`provider/uncommitted_files.rs`):
  each file the Vortex sink closes, under its snapshot or under the write's own
  key, and each deletion vector by name from before its upload. A writer reads
  a snapshot it is still building from that record. The record is also what
  keeps the [orphan sweep](#data-files-retirement-and-orphans) away from a
  write in flight. Another instance cannot commit these files: its takeover
  raised the lease, which fences every commit of this one.
- **Where listing remains.** Only the orphan sweep lists the data path.

**Evidence: listing adopts files no commit wrote.** An integration test planted
a valid Vortex file of 1,000 rows, named by no manifest row, in the live
snapshot folder, then drove each path. With listing, on all 9 configurations,
the next append's rebuilt manifest adopted it (2,200 rows instead of 1,200),
subset compaction merged its rows into the output, and with an empty manifest
the scan's listing fallback showed its rows. With manifest scans and no further
write, the object-native placement did not show the file. The same test counted
5 LIST requests per append and maintenance pass under listing.

### Partitioned datasets

- **One table, files tagged with their key.** A dataset that sets `partition_by`
  is one table in its dataset's log, as any other dataset is. Every write that
  produces files (refresh, append, SQL writes, CDC, checkpoints, compaction)
  splits its rows by the key and writes each key's rows to files of their own. A
  small write kept inline in the log may hold rows of several keys; they are
  split when they flush to files. The record that adds a file carries its key
  (`FileEntry.partition`), and the record that creates the table carries the
  key's spec (`SetPartitionSpec`). A scan skips the files of keys its filters
  exclude. A file whose key value does not convert to its expression's type, or
  holds more than the reported-key limit, is recorded untagged, with a warning:
  every scan reads it and compaction does not merge it. A write across
  partitions is therefore one record, with no transaction across logs, and a CDC
  source position commits in the same record as the rows it covers in every
  partition. The SQLite metastore's child table per partition
  (`cayenne_partition`) has no counterpart.
- **The key is part of the table's identity.** A different key, or none,
  rebuilds a dataset that rebuilds on a settings change and refuses any other
  with the fix.
- **Staged batches keep their keys.** A keyless partitioned table takes staged
  batches like an unpartitioned one ([Writing at final
  keys](#writing-at-final-keys)). The publisher commits a batch's tags only
  under the spec the batch was staged under, and treats any other spec as a
  conflict, so a scan never skips a file by a key computed another way. Keyless
  batches never conflict with each other, whichever partitions they write, so
  the publisher checks no more than that.
- **Intended direction: keyed writes staged, each source partition in one
  stager.** Keyed writes (CDC, upserts) and partition overwrites still go
  through the dataset's one writer. The intended way to scale them is the staged
  path, not more writers on the head. Each source partition lands in exactly one
  stager at a time, which holds that source partition's lease and stages its
  batches with their source position, in source order; a stager may hold many
  source partitions. So the batches of one source partition never race each
  other. Batches from different stagers can still touch the same rows, so the
  publisher commits a group of batches only once it has verified their key
  independence: disjoint key footprints (decision C3) across the group and
  against every commit since each batch was staged. Disjoint partition keys are
  a cheaper proof only when the primary key determines the partition key: every
  `partition_by` expression reads primary-key columns only and is deterministic
  (no `now()`, random or other volatile or session-dependent function, which
  could give one key two partitions on two stagers), so equal primary keys
  always share a partition; a row whose key moves partitions counts against
  both. With primary key `id` and `partition_by: [region]`, batches for
  `(1, 'us')` and `(1, 'eu')` write different partitions and the same key. A batch
  that is not independent is a conflict, and its stager re-plans it. This keeps
  one publisher per head (decision C5's writers become stagers), and, if the
  publisher reserves each batch's `seq`s at commit as it does for a keyless
  batch, it would not need decision C6's rule for a writer that loses a race.
  Not built; listed in [Open decisions](#open-decisions).

### Writing at final keys

- **An append writes once** (decision D1). An append into the current
  snapshot (a refresh append, an `INSERT`) writes each Vortex file at
  `<table_id>/<write_id>_<n>.vortex` and commits by naming it in the current
  snapshot's manifest (`writes_at_final_keys`, `begin_final_key_write`,
  `commit_final_key_write`). Until the commit, the files are held under the
  write's own key in the writer's record, so another writer that records the
  same snapshot (an inline flush, a mem-tier checkpoint) never commits them. A
  retry after an unknown outcome writes new keys.
- **Other writes write once too.** Overwrites, compaction outputs and
  deletion vectors write under new names. A compaction names only the files it
  read and wrote ([Compaction in place](#compaction-in-place)), so nothing is
  copied.
- **A keyed write into a new protected snapshot commits once.** A write that
  may replace rows (an upsert-mode write, a CDC burst into a keyed table, or
  any write into a table that holds tombstones) goes into a new protected
  snapshot, in two stages:
  - *Stage A* writes the data files and deletion vectors at their final keys
    under the table, reserves the sequences, and prepares the record. It
    commits nothing, and it makes nothing visible. The files are in the
    writer's record, so the orphan sweep keeps away from them.
  - *Stage B* commits one record. The record carries the snapshot's file
    names, its sequence, the deletes that hide the rows it replaces, its inline
    tombstone, and the source position. Then it publishes the rows to queries,
    and then the source is acknowledged.
- **Ordering rules for a keyed write.** Nothing a write prepares is committed
  before its own record. The data goes into the record with the source
  position, so a position never covers rows that are not there. The record is
  durable before the rows are visible. Burst N+1 commits only after burst N's
  record is accepted. If burst N fails, burst N+1 is refused and its prepared
  state is dropped, never committed alone.
- **The pipeline stays.** Stage A of burst N+1 runs while burst N's Stage B
  commits. A scan reads committed state only through the snapshot set it
  captured, so the listing fence is held only for the in-memory publish.
- **Staging a keyless batch takes no table lock**, the listing fence
  included. Its record names the snapshot current at its commit, not the one
  current when the batch was staged. The stager's write begins before its
  first upload, so the orphan sweep keeps each file the write closes by name
  and each upload still open as open. So neither a compaction's flip nor the
  orphan sweep needs to order against it.
- **A staged batch is checked by the table that commits it.** A batch staged
  on another instance arrives with a stamp, a store time no later than its
  files'. The publisher holds the files from arrival, so its own sweeps keep
  them, and refuses the batch when the stamp trails the newest head time its
  sweeps measured ages against in the current writer generation by more than
  the age floor's margin. Another instance's sweep does not know the hold: if
  another instance takes the dataset over, sweeps, and this instance takes it
  back, the files may be gone while the check still passes. The check is
  therefore bound to the table that made it. The round reserves the batch's
  sequence through that table's write gate, which allows a write only while
  the instance writes at the generation the table opened at, and records the
  files only if the gate still allows the write, checked under the log. A
  takeover by this instance holds the log while it closes the gate and drops
  every change buffered before it, so a recorded batch saw no takeover since
  its check. Model: `staged-stamps-gate-2-exhaust`, and its controls
  `staged-stamps-reservation-gate-only-2-exhaust` (the gate checked only at
  the reservation), `staged-stamps-gate-unbound-2-exhaust` (the record checks
  only that the instance writes, not its generation),
  `staged-stamps-gate-ignores-generation-2-exhaust` (the swept time kept
  across generations) and `staged-stamps-takeover-keeps-buffer-2-exhaust`
  (a takeover keeping the changes buffered before it), each of which names a
  deleted file.
  A batch that carries its rows in place of files is recorded under the same
  gate. No sweep can remove its rows, but the other instance may have
  committed the same batch and written its inline entry to a data file: the
  table then holds no entry under the batch's id, a slice's position only
  moves up, and a record made after the take-back would store the rows a
  second time.
- **A keyless commit round holds the listing fence only to publish.** The
  round holds the write lock and the visibility lock throughout. On a keyless
  table every change to the current snapshot or its files takes one of them,
  so nothing else changes them during the round. The round records and
  commits without the fence, so scans do not wait on its storage requests.
  Once the head accepts the record, the catalog's manifest names the round's
  files, so a scan that lists the snapshot then (a cold listing) reads those
  committed rows before the round's in-memory publish. Every fact a scan
  derives from the file set must therefore change before the record is
  buffered, because any commit of the log may carry a buffered change. Two
  such facts name the snapshot or an epoch rather than the files: the claim
  that the snapshot is one sorted run, and the maintained aggregates'
  currency. The round withdraws both before it records anything. A failed
  commit costs only the claim, until the next sorted rewrite, and an
  aggregate rebuild.
  A round whose batches all carry their rows adds no file: it holds neither
  the visibility lock nor the fence until its record committed, and takes
  both to publish its inline entries, which no scan reads before that. A
  round that holds batches of files and batches that carry their rows commits
  one record for each run of one kind, in the slices' number order, and
  publishes each and answers its batches before it records the next: one
  record holding both would show a scan its files without its inline rows, or
  keep the fence, and every query that starts meanwhile, through its commit.
  When a record does not commit, the round records nothing after it.
- **Recovery has nothing to finish.** After a crash, a keyed write is either in
  a committed record or not at all. Files it uploaded with no record are
  orphans. At open, an inactive tombstone stays inactive, because no record
  commits one without its replacement rows.
- **Why not staging and a copy** (the SQLite metastore's path, with a
  `_staging/` folder and a write-ahead file). Per staged file, a staged write
  costs a `CopyObject`, a `DeleteObject`, and the write-ahead file's write,
  listing and delete: about ten billable requests and eight sequential round
  trips after the upload, against about five at the final key (counted from the
  code). The store copies every byte, so the copy time grows with the file size,
  and the source acknowledgement waits for it. A copy and the delete that
  follows it are not an atomic move, which is the only reason the write-ahead
  file and its recovery code exist. On S3 in us-east-1, sequential `CopyObject`
  requests within one bucket took P50 / P99 139 / 403 ms at 1 MB and
  1,428 / 2,235 ms at 128 MB on S3 Standard (1,000 per size, from a client about
  85 ms away), and 95 / 109 and 785 / 808 ms on S3 Express One Zone.
- **Why not two commits for a keyed write.** With files at final keys, a crash
  between a commit of the snapshot and its deletes and a commit of its file
  names leaves the deletes without their replacement rows. A fault-injection
  test killed a change-stream upsert at every storage request and reopened the
  table from the store: with two commits, a kill before the second left neither
  all the rows from before the write nor all from after it; with one record,
  every kill point leaves one or the other.
- **An UPDATE commits once.** An UPDATE of a dataset without an upsert key
  removes the rows it matches and adds their new versions. Both changes are
  held back in the statement's held change (`with_one_change_commits` in
  `crates/cayenne/src/catalog.rs`) and handed to the log as one record,
  conditional on the table not having changed since the UPDATE read it. A
  change in between refuses the attempt, which committed nothing, and the
  UPDATE re-runs on the new head, up to three attempts, as decision C7's
  re-run does (any change to the table is a conflict until read validation
  lands). Then it reports the write conflict. A refused attempt that kept an
  in-memory hold stops the statement instead, since its outcome is unknown
  until the table reloads; each attempt's removal and addition also refuse to
  stage while the outcome is unknown. Readers see the table before or after
  the UPDATE, never between. Rows a change stream holds only in memory are made
  durable in their own record before the held change opens, so the UPDATE never
  carries them and no source position is acknowledged for rows only the
  UPDATE's record would make durable.
  - **Cancellation.** The in-memory holds an UPDATE takes are counted and
    released when dropped. An UPDATE cancelled before its record was handed to
    the log, with every hold released, changed nothing anywhere: its uploads
    are orphans and the table is not reloaded. Any other unfinished UPDATE (its
    record handed over, or a hold not released) marks its outcome unknown: the
    table refuses queries until it reloads from the head. This cancellation
    rule requires a catalog that holds the two legs as one change; a local
    SQLite catalog finishes a split update after client disconnect once its
    delete commits, even when its data path resembles an object-native path.
    A committed change's detached publisher carries its own write admission,
    taken before the commit while the caller is admitted. A replacement table
    provider waits for that publisher to finish before opening over its pins.
    If publication ends early, it marks the outcome unknown before releasing
    its scan fences and write admission.
  - **A volatile WHERE clause is refused.** The rows an UPDATE changes are
    chosen once to compute their new versions and again to remove them. A
    WHERE clause that calls a volatile function, such as `random()`, could
    choose different rows each time, so the UPDATE is refused before it writes.
    A volatile function in `SET` is computed once and is allowed.
  - **A file the delete leg empties is taken out in the same record.** As for
    a position delete that commits on its own (see *Lost races* below), a
    file of the current snapshot left with no row gets no vector: the held
    record takes it out of the snapshot and retires it, together with the
    leg's vectors and the insert leg's new files. A delete in another deferred scope still writes
    the vector, because the removal must be published under the scan fences
    held from before the commit, and only the held UPDATE, which takes them
    before it hands its change over and runs its publishes under them,
    commits under that hold. A crash after the record lands leaves the
    removal and the replacements durable together, so a restart lists
    neither the emptied file nor the rows twice.
  - Not covered: an UPDATE of SQLite-metastore partition children,
    memory mode, and a table whose data is outside the object-native location.
    There the insert leg renames its files into the snapshot's directory,
    where a listing finds them before the change commits, so the legs commit
    one after the other. An object-native dataset with `partition_by` keeps
    one table whose data files carry their partition key, and uses the held
    UPDATE for a statement that needs both legs when its data is inside the
    object-native location.

  Model: `held-update-held-exhaust`, and the controls `held-update-no-publisher-admission-exhaust` (replacement opens after the head commits but before its detached publisher finishes), `held-update-two-commits-exhaust` (two records tear the head), `held-update-no-mark-after-hand-over-exhaust` and `held-update-no-mark-for-holds-exhaust` (skipping the mark serves rows the head does not hold), `held-update-retry-after-leaked-hold-exhaust` (running again after a refusal that leaked a hold, past the retry's outcome check and the attempt's own, reads a table missing the matched row and reports success without applying it), and `held-update-retry-after-lost-answer-exhaust` (running again after a lost answer, past both checks, applies twice an UPDATE whose rows still match after it, such as one that adds 1 to a column: once the table reloads the landed record, the retry reads a revision that includes it. The publication's condition fences only the earlier attempt's own copies, so the outcome checks are what keep the UPDATE from applying twice). The held run includes maintenance commits beside the UPDATE, refusals and the retries; it checks that the UPDATE applies at most once and that one reporting success applied once.
- **S3 Express One Zone `RenameObject`** is not used. It renames an object
  atomically and moves no data, but only in directory buckets, and the
  `object_store` client does not expose it. With every write at its final key,
  no write needs a rename.
- **Uploads that never commit** are orphans for the
  [orphan sweep](#data-files-retirement-and-orphans), and so are multipart
  uploads that never complete.

The model's `data-files*` runs check the rules ([Data-files model](#data-files-model)).

### Compaction in place

A small-file compaction of a table in the object-native location commits one
`ReplaceFiles` action on the table's current snapshot: its inputs leave the
snapshot's manifest, its outputs join it, and the position deletes the outputs
already apply retire with the inputs. The snapshot id does not change, and no
other file's entry does. A full rewrite, an overwrite, a reload and cold
promotion still commit a new snapshot.

**Why.** A compaction that committed a new snapshot restated every live file in
it, carried the files appended during its encode into it, and held writers from
that carry until its head CAS. Its manifest also gave every file a new
`(snapshot, path)` key and one merged `seq` range, so most checkpoint pages
changed at each compaction and uploaded again, and the replaced snapshot's delta
repeated most live files (#17333). In place, the record names only the files
the compaction read and wrote, appends commute with it, and the checkpoint
pages of files it did not touch keep their bytes.

**The action and its guards.** `ReplaceFiles { table_id, snapshot_id, inputs,
outputs, applied_deletes }` applies only when:

- `snapshot_id` is the table's current snapshot;
- every input is a file of that snapshot's manifest, and of no protected
  snapshot's: the applied vectors retire table-wide, so a protected snapshot
  naming an input would lose its deletes;
- the position deletes whose target file is an input, matched by file name, are
  exactly `applied_deletes`: a delete that landed on an input after the
  compaction read it names rows the outputs still hold, and a vector the
  compaction applied that was replaced since names other rows;
- each output is a new file, as for `AddFiles`, and is not an input, and no
  retired file becomes live again (the guards every record keeps).

Every output keeps the `seq` range its writer recorded, which covers the rows of
its inputs only. `apply` retires the inputs and the applied vectors because
they leave the live set, as for every record, and rebases the kept deltas of
replaced snapshots that resolve through the current one, as any change in place
does ([Replaced snapshots](#data-files-retirement-and-orphans)). A build that
does not know the action refuses the record.

**A race is not a corruption.** A guard that fails while a writer applies a
record it built is otherwise a defect of the writer's own checks, and stops the
log until the process restarts. The guards above meet ordinary races instead:
a delete or an overwrite applied since the compaction read the table. `apply`
reports them as lost (`ApplyError::Lost`); the writer then changes nothing,
answers `ChangeOvertaken`, and keeps the log running. The compaction drops its
outputs, which no record names, and a later pass picks again, so a lost replace
leaves its inputs live and none of its outputs. Only these race guards, and the
writer's source-live check of a delete below, report lost; every other guard,
of this record or any other, still stops the log.

**A position delete names a live file.** A delete is planned against the files
a scan listed. If a compaction retired its target file since, the rows are in
the compaction's outputs, and a vector on the retired file would leave them
visible. So the writer refuses a record whose new deletion vector, in an object
or inline, targets a file that no live snapshot names, as lost, and the delete
is planned again against the outputs. A `Prepare`'s deletes are checked at the
`Prepare`: its tables stay reserved until the `Resolve`, which must then
commit. The check is the writer's, not `apply`'s. `apply` also replays the log
and loads checkpoints, where a refusal fails the dataset's open: a record an
older build committed, or a checkpoint that keeps a vector whose file has gone,
must still load. A committed record passed the check when its writer applied
it. The model checks the same split: the writer refuses the delete, and
replaying the committed log, where an older build's vector on a retired file
may sit, accepts it and reaches the writer's rows. Remapping a lost delete onto the outputs instead of planning it again is
the next step ([Lost races](#lost-races)).

**The commit.** The pass encodes its outputs at final keys with no table lock
held, as before; the files stay in the writer's uncommitted set, so the orphan
sweep keeps away from them. Then it holds the table's writers (the write lock,
then the visibility lock) and checks: the snapshot it read is still current,
its inputs are still listed, the picked files' delete vectors have the lengths
it applied, the catalog's delete rows for them are those vectors, no
earlier commit's outcome is unknown, and the table has no protected snapshot.
A protected snapshot can name a file under an input's path, and retiring the
applied vectors table-wide would drop its deletes. A table without a primary
key publishes none (its staged writes clone into a new snapshot, which the
first check catches), and the pass is not picked while one exists; the last
check keeps that true if a write path ever publishes one during an encode. A
table with a primary key differs in what it holds and checks (*With a primary
key*, below). It withdraws the sorted-run claim, but not the maintained
aggregates, since the outputs hold the rows the inputs showed. Then it buffers
the record and commits it by its own head CAS. Without a primary key it holds
the writers through the commit, as the snapshot commit did: a delete that
planned against an input while the CAS was in flight would be refused as lost, and the delete path does not yet plan
again on that error. Accepted, it publishes the change to the in-memory
listing under the listing fence: the inputs out, the outputs in, a new listing
generation, the applied vectors retired. Refused as lost, it drops the outputs:
the guard ran on the writer's state before anything was sent, so no copy of
the record can land. Any other failure is an unknown outcome, even a refusal
that follows a lost answer.
An unknown outcome is read back once the log has recovered: the recovery takes
the log over at a new generation, so no copy of the record still in flight can
land after the read. The record landed if the head names the outputs; it did
not if the head still names every input, and the pass then deletes its
outputs, which the head does not name. Anything else (outputs and inputs both
gone, as when a later replace by another writer retired the outputs) leaves
the table reloading from its catalog, with the outputs kept.

**With a primary key.** The deletes of such a table name keys, not files. A scan
hides a row of the current snapshot when any key tombstone names its key, so a
tombstone recorded during the encode hides the row in the output as it did in the
input, and the pass has no delete to check or retire:

- *It retires no tombstone.* The output lacks the rows the tombstones hid at the
  capture, but a file the pass left may still hold a row that one of them hides.
  A tombstone goes only with a bake or a full rewrite.
- *Its outputs keep the `seq` range of their inputs.* A bake prunes a tombstone
  only when every row of the current snapshot was written after it, which it reads
  from those ranges. An output that recorded a range starting at its landing would
  let a bake prune the tombstone of a delete that landed during the encode, and the
  output still holds that row.
- *It commits beside protected snapshots and leaves them.* An upsert publishes its
  row as one, under a tombstone for the version it replaces. The pass changes only
  the files it names, and the guard on an input that a protected snapshot names
  still applies.
- *It holds neither the writers nor the listing fence through the commit.* The pass
  does not wait for a write in flight to finish, commits beside an append that finished
  during its encode, and takes the fence only to publish, so no scan waits on its storage
  requests, and a write waits for the pass only when it needs a commit while one that the
  pass began is in flight. The record's guards refuse it if the snapshot was replaced or an
  input is gone. A scan that lists the snapshot between the commit and the publish reads
  the inputs or the outputs, which show the same rows. An overwrite that lands in between
  has replaced the snapshot by then, and the publish only expires its listing.
- *It leaves its record for a write's commit to carry.* The log commits one record at a
  time, so a commit of the pass's own makes a write that arrives meanwhile wait for one
  more round trip. When a write ran beside the pass, it buffers its record and waits up
  to a second for another commit of the dataset to take it, then commits it itself; with
  no write beside it, it commits at once. Until then a write whose own changes have
  committed acknowledges without waiting for that record or beginning a commit for it,
  since nothing it acknowledges depends on it; a write whose changes are still buffered
  carries the record along. One that asks in the instant between the buffering and the
  wait does wait for the record, which can cost it a round trip. A table without a
  primary key holds its writers, so no such commit can come and the pass commits at
  once. A buffered record is taken back when its commit is known not to have landed, and
  the snapshot keeps its id, so a read that sees buffered changes (a held change's legs)
  neither answers from nor fills the table's cached listing of the snapshot, nor
  publishes a scan view other scans reuse, either of which would otherwise name the
  pass's outputs after it deletes them. Model:
  `commit-joining-ordered-3-exhaust` holds;
  `commit-joining-marks-scope-2-exhaust` (a pass run in a write's scope lets that
  write's change join as well) finds a write acknowledged before its change commits, and
  `commit-joining-keeps-dependents-2-exhaust` (a failed commit leaves the changes
  buffered on top of it) finds one committed without what it was applied on.

A table with a primary key that holds position deletes does not compact in place:
its key tombstones and position deletes cannot be retired apart.

**Which pass runs.** The small-file pass rewrites the files it picked, in place, and
takes the full rewrite only for a table with `cayenne_cluster_by`, for a table sorted
by inferred columns that has no primary key, for a keyed table with position deletes,
and for a pick of every file of a keyed table while key deletes are pending, other than
to lay the table out: the full rewrite encodes the same rows and drops those deletes.
The full rewrite also runs on its own trigger, to drop the key deletes of rows in the
current snapshot, which no bake reaches and no pass in place frees: once their vectors
pile up, or once they hold more than a quarter of the query memory pool. On a
`deletion_mode: key` table those runs take at most a tenth of the time, except that an
index over its share of the pool waits only after a run that left it there. A pass in
place leaves the protected snapshots, so the trigger that ran it goes on to merge them.

**Layout.** An unpartitioned keyed table whose sort columns are inferred is laid out in
place too, so a steady append does not discard the pass. One pass over every file writes
the table by the columns its queries filter on; later merges write their outputs in the
same order. Each file's entry records the order its compaction wrote it in
(`FileEntry.layout`: the columns, and whether they sort the rows or place them on a
Hilbert curve), and the table's layout is the one most of its bytes record. So it commits
with the files, survives a restart, and is right whichever pass wrote them, a full
rewrite included; an entry without one, as an append or an older build writes it, counts
as in no order.

- *It is advisory.* A compaction reads it to choose the order it writes, and nothing
  else does: a scan never takes it as evidence of a file's order, and a build that does
  not know the field skips it, which costs a pass and no rows. So it needs no `format`
  or `features` change ([Encoding](#encoding)), and adds no guard to any action.
- *It is in the entry, not the file's footer.* A compaction needs the layout of every
  file to know the table's, and after a restart it would read every footer to learn it;
  the statistics are in the entry for the same reason. It takes 48 bytes for two
  20-character column names, beside an entry of about 1.1 KB for a table of 10 numeric
  columns, most of it statistics. The files only a replaced snapshot names keep neither.
- *It changes on evidence.* A layout prunes on some columns: the first of a sort, all of a
  curve's. It is replaced only for a column it does not prune on, with at least 64 filtered
  scans in this process, and more than twice those of the coldest column it prunes on, or,
  where the new layout prunes on all of its columns too, half those of the hottest. A table
  whose files record none takes the filtered columns at once. Filter counts are not stored:
  after a restart they start at zero, and the layout stands until they pass that floor.
- *It is paced.* A small-file pass that has files to merge may lay the whole table out
  instead. Those passes take at most a tenth of a table provider's time, so alternating
  filters cannot keep the table rewriting. One is also due once less than half of the
  table's bytes are in its layout, unless that is the inferred order, which only merges
  bring files into. After one fails, the picker's own choice of files is merged first, so
  a table too large to sort whole still merges some of its files. A full rewrite, which
  runs for its own reasons, picks the layout by the same evidence and is not counted.
- *It does not wait for key deletes.* The pass runs while they are pending and keeps them;
  their own trigger drops them. Otherwise a table with steady upserts would never be laid
  out.

**Index runs.** A full-text search reads every run its scan captured and fails
when a live file has no run covering it, so the record that makes the outputs
live also registers their runs: the outputs' full-text and lookup-index runs,
uploaded during the encode, are `AddIndexRun` actions in the same record as
`ReplaceFiles`, and land or are lost with it. The writer stages the full-text
runs over exactly the files the outputs' manifest rows were built from, so the
pass fails when any of them has no full-text observation, and it refuses to
buffer the record unless the runs index as many rows as those manifest rows
hold. The inputs' full-text runs stay registered, as after a compaction that
commits a new snapshot; a search reads only the rows of live files, so they
cost storage, not results. Full-text runs are never retired while a reader can
reach a view that needs them: retiring one needs every file it covers gone from
the current and every protected snapshot, and no reachable scan view that
captured it. That rule is the same for both compaction paths and is not part of
this record.

**Readers capture their version.** A snapshot id names a logical version of the
table, not a file set: a compaction in place changes the files under the same
id. A scan's consistency comes from the state it captured. Its listing reads
each snapshot's manifest rows, and for a table with a full-text index the
table's index runs, from one committed state of the log, and the scan view
carries them with each file. The view also captures whether those files are
one sorted run: it reads the sorted-run claim after the listing, and a write
that adds files withdraws the claim before the catalog names them, so a claim
still naming the snapshot then describes the listed files. Everything the scan
reads afterwards (row counts, runs, statistics, deletes, the sorted-run claim)
comes from that capture, never from a second read by snapshot id, which can
name other files. Caches that outlive a view are keyed
by immutable objects (a data file, a run) or by the listing generation an
in-place commit bumps. The release of a retired input's cached segments waits
for every view whose files were listed before the commit that retired it,
whatever snapshot the view names
([Data files: retirement and orphans](#data-files-retirement-and-orphans)).

With a primary key, model: `replace-in-place-keyed` holds;
`replace-in-place-keyed-no-tombstones-kept` (the pass retires the tombstones it
applied, and a row in a file it left comes back) and
`replace-in-place-keyed-range-from-landing` (a bake prunes the tombstone of a delete
that landed during the encode) each find a violation.
`replace-in-place-keyed-range-from-capture` holds: an output may record that it starts
above every sequence at its capture, whose deletes it applied. The engine records the
inputs' lower range, so a bake prunes less than it could.

Model: `replace-in-place`, `replace-in-place-overwrite`,
`replace-in-place-two-passes`, `replace-in-place-carry-switch` hold;
`replace-in-place-two-passes-no-input-guard` (two passes over one file both
land), `replace-in-place-no-applied-deletes-guard` (a delete that landed during
the pass comes back), `replace-in-place-delete-no-source-live-guard` (a delete
on a retired input leaves its row in the output),
`replace-in-place-carry-switch-no-snapshot-guard` (after a switch that carries
the inputs, the replace edits the replaced snapshot's manifest and its output
is stranded), `replace-in-place-readback-ignores-head` (a pass deletes a
live output), `replace-in-place-readback-unfenced` (a read-back runs while
a copy of the record is in flight, which then lands over the deleted output)
and `replace-in-place-refused-resend-deletes` (after a lost answer, a refusal of
a later copy is taken to mean the record did not land, though the first copy
did) each find a violation. `replace-in-place-overwrite-no-snapshot-guard`
holds: an overwrite retires every input, so the input guard alone refuses the
replace; the snapshot guard is needed only once a snapshot switch carries files
while a compaction runs, which no switch does today (cold promotion and full
rewrites hold the compaction lock). `replace-in-place-no-output-name-guard`
holds: a resent record's inputs were retired by its first copy.
`replace-in-place-legacy-log` holds with an older build's deletion vector on a
retired file in the log; `replace-in-place-legacy-log-check-in-replay`, which
applies the source-live check in replay too, finds a committed log that no
longer replays. With a scan that captures the head in one read,
`replace-in-place-reader` holds, and so does
`replace-in-place-reader-retire-runs-after-readers`, which retires a run only
once no snapshot names its file and no scan holds a capture naming it, and
retires a run a scan captured once that scan has finished. No engine path
retires a full-text run yet: this run checks the rule that retirement must keep,
with one scan; the change that adds retirement models it with several.
`replace-in-place-reader-rereads-manifest` (the scan reads its files back by
the captured snapshot id, which a replace has since changed),
`replace-in-place-reader-no-output-runs` (a replace lands without its output's
run, and a later scan finds a live file no run covers) and
`replace-in-place-reader-retire-input-runs` (a replaced file's run is retired
while a scan that captured it can still reach it) each find a violation.

### Deletion vectors under CDC

A change stream writes deletion vectors at every checkpoint of the mem-tier, so
their count, not their bytes, sets the cost of commits and of opening a table.

- **One merged key file per checkpoint or seal.** A checkpoint or a seal holds
  one group of key deletes per mem-tier segment. A table with a dataset store
  writes them as one file with the columns `row_key`, `deleted_at` and
  `delete_sequence`, so each key keeps its own sequence, and records the file at
  the highest one (`write_key_deletion_vectors_by_sequence`). Pure deletes and
  re-inserted keys commit separately, so a checkpoint writes at most two files.
  A reader without the `delete_sequence` column would read every key at the
  file's highest sequence, so the merged file is written only for data with a
  dataset store, which no release without the flag reads.
- **Small sets inline in the record.** A set whose encoding is at most 4 KiB
  (`INLINE_DELETES_MAX_BYTES`) has no object: its `DvEntry` carries the deletes
  (`InlineDeletes`, an encoding and a payload), and a reader decodes them
  instead of fetching. Keys are encoded sorted and distinct, each as a varint
  length and its bytes; positions as varint deltas. A decoder refuses a payload
  that is not exactly that, and a set whose keys carry their own sequences is
  always an object. An inline vector's path (`inline:<uuid>`) names it but
  locates nothing, so it is never a live key, never retired, and never deleted:
  removing its entry is its reclamation. Only the object-native metastore
  records one; the SQLite metastore refuses it.
  - *Its own action.* An inline vector is added by `AddInlineDeleteFiles`, never
    by `AddDeleteFiles`, and `apply` refuses an entry in the other form's action
    or an encoding it does not know. A build that predates inline vectors
    refuses the unknown action ([Encoding](#encoding)) instead
    of reading the path as an object it cannot find.
  - *Why inline.* Under CDC most sets are small: in a churn of 20,000 rows, 363
    of 365 sets held at most 256 keys, with a median of 34. As objects, each
    cost a PUT at commit and a GET at every cold open. Measured with a
    PostgreSQL source into a state location behind S3 Standard latency, 300 s
    of churn at 4 rounds/s (about 1,400 commits, 245,000 changed rows per run,
    four interleaved runs per arm): change lag P99 680 to 698 ms as objects,
    302 to 332 ms inline, and P99.9 771 to 818 ms against 336 to 387 ms; PUTs
    per commit 3.27 to 3.29 against 2.33 to 2.35; the head's P99 size 103 KB
    against 8.8 KB; and a cold open made 2,561 to 2,726 requests against 1,214
    to 1,382.
- **Read concurrently at open.** A table with a dataset store fetches up to 64
  deletion vectors at a time from an object store, and 8 from local disk, and
  decodes them in catalog order (`read_deletion_vectors`,
  `provider/delete/vector_io.rs`). A read that receives fewer files than the
  catalog lists is an error, never fewer deletes.
- **A full rewrite once 64 key deletion vectors exist.** A key-delete table that
  holds 64 key deletion vectors (`DELETION_VECTOR_RECLAIM_TRIGGER`) rewrites its
  current snapshot whole, paced, and the compaction's commit drops the vectors
  at or below its cutoff, so the count stays bounded under a steady stream.
- **A merge when no rewrite can apply them.** A table whose current snapshot
  holds no rows (every row an `INSERT INTO` writes to a keyed table is in a
  protected snapshot) has nothing for that rewrite to apply its vectors to.
  At the same trigger it merges its pure key vectors (no data file, no
  re-insert sequence) into one merged key file, in one record that removes
  them and adds it (`merge_key_deletion_vectors`, `replace_key_delete_files`).
  The merged file holds each key at its highest delete sequence, which is what
  a reader takes when it merges vectors, so the deletion index and every row's
  visibility stay the same, and no delete is cleared. The record applies only
  while every input is still live, checked under the writer's lock, so a
  removal by an overwrite, a rewrite or a sweep after the merge read its list
  makes the merge change nothing. A vector that holds a key with a re-insert
  record (an insert record, or a key of a re-inserting vector) is not merged: a
  tombstone clear at a sequence between that key's delete and the merged
  vector's recorded sequence would remove the record and keep the tombstone,
  and hide the row. The sweep and the clear remove the re-inserting vector by
  its own recorded sequence, so the same holds for them. A re-insert can
  publish after the merge listed the table: a pipelined upsert reserves its
  sequences, and commits its deletes with its data later. So the merge lists
  with no lock held and checks its inputs again before it commits: no input
  key has an insert record or is in a re-inserting vector it did not list,
  and no input is at or above a delete still in the mem tier. It runs the
  check first with no lock held, reading the keys of each re-inserting vector
  committed since the listing. It then runs the check again from the
  catalog's in-memory state alone, with no object read, under `write_lock`
  (taken once no staged write is between reserving and publishing) and
  `mem_checkpoint_lock` (after `write_lock`). There a re-inserting vector the
  first check did not read stops the merge. It commits under the same locks.
  If any check fails, it commits nothing and deletes the merged object. A
  write that starts later takes sequences above every input. If the commit
  reports an error, the merge reads the catalog back. When the catalog does
  not name the merged vector, the merge deletes it. When the read fails too,
  the outcome stays unknown, as after any commit whose outcome is unknown. A vector that holds more deletes than all the
  smaller inputs together stays out of the merge, so each delete is rewritten
  about log2(deletes) times. The record retires the inputs like any removal.
  - *No prune splits a key vector that spans sequences.* A bake prunes
    the in-memory index by each key's sequence, but the deletion-vector sweep
    removes a vector by its recorded sequence, the highest of its keys. A merged
    vector, and a mem-tier checkpoint's vector for several sequences, hold keys
    below that sequence. A cutoff between such a vector's lowest key and its
    recorded sequence would drop the lower keys from memory and keep them on
    disk: an insert of such a key then finds no tombstone and records no
    re-insert, and the next open hides the row. So the table keeps the span
    (lowest key, recorded sequence) of each such vector in memory
    (`KeyVectorSpans`), by the vector's path: the path names the vector from
    its write on, while the catalog assigns its delete file id only when it
    commits it. It adds a span before the commit that makes the vector
    live: at the vector's write (merge or checkpoint), and at each load of the
    deletion index (open, refresh, recovery), before the loaded index is
    published. The bake lowers its prune cutoff to the highest one that splits
    no span (`UnsplitCutoff`), and checks again under the listing fence, where
    it publishes the prune, that no span added since splits it; if one does,
    it drops the prune and a later bake makes it. Pruning less than a bake may
    is always sound, as the bake keeps every tombstone above its cutoff anyway.
    A span leaves the set when a published prune covers it whole. The guard is
    in the bake, not in the merge, so it holds for every cutoff source: the
    prefix's data sequences, the delete fence and the oldest delete still in
    the mem tier, the cold cap and the inline floor, including a source that
    appears after the merge, such as a write that reserved its sequence before
    the merge and publishes after it.
  - *Clears that remove vectors and the index together use the same rule.* On
    a table with a cold tier, three paths remove vectors (and insert records)
    at or below a cutoff in the catalog and drop the keys at or below it from
    the index: the tombstone clear after a datalake compaction, a promotion
    that keeps the tombstones above a cutoff without rewriting them, and a
    current-snapshot rewrite capped at the oldest datalake file. Each lowers
    its cutoff to one that splits no span before it uses it, and uses that one
    value for the catalog and for the index. Clearing less in both alike is
    sound: the cutoff was chosen so that no tombstone at or below it hides a
    row. A promotion that rewrites the tombstones it keeps replaces every
    vector, one per sequence, so it splits none. A mem-tier checkpoint or seal
    adds its vector's span, commits the vector and publishes its keys all
    under `mem_checkpoint_lock`, and with one shard it takes no `write_lock`.
    So the clear after a datalake compaction holds `mem_checkpoint_lock`
    (after `write_lock`, the order every holder of both uses) from its span
    read to its prune: no vector its read did not see can publish keys the
    prune would drop. The current-snapshot rewrite reads its cap, commits and
    clears the index under `listing_fence`, under which a checkpoint
    publishes its keys, so a checkpoint's keys reach the index only after the
    clear. A promotion holds `write_lock`, which every apply takes, and
    checkpoints the mem tier before it reads anything, so no checkpoint has
    deletes to publish while it runs.
  - *Merge groups keep the bake from pruning less.* The merge reads, under the
    writer's lock, every sequence a cutoff is taken from (protected snapshot
    tags, each data file's sequence range, each inline entry, insert records,
    and the other vectors' sequences), and merges only vectors between the same
    two of them; a vector whose own keys span one is not merged, nor is a
    vector at or above the oldest delete still in the mem tier. This is not
    what keeps a prune from splitting a merged vector; it keeps the bake from
    having to lower its cutoff. Without a cold tier, the current-snapshot
    rewrite clears at a sequence high-water mark, at or above every vector's
    recorded sequence, so it splits no vector. A table with a cold tier does
    not merge: its datalake retention reads single keys, and merged vectors
    would make its clears lower their cutoffs more often. Each group commits
    as its own record.
- **Sealed rows stay inline in the log.** A seal makes the mem-tier's rows
  durable as an inline record. Writing them as a data file instead makes the
  log smaller but the reopen and the commits slower (measured below), and a
  sealed row is durable but not yet published, which a data file would need a
  new state, recovery rules and reclamation for. The log's growth is bounded by
  deleting log objects below the floor.

**Evidence**, from integration tests over an in-memory store with 20 ms added to
every request:

- A checkpoint of 40 transactions wrote 80 deletion-vector objects with one file
  per group, and 2 with merged files, with the same rows before and after a
  reopen.
- Opening a table with 200 deletion vectors took 4,717 ms with sequential reads
  and 237 ms with concurrent reads.
- One minute of a source at 2,000 rows/s, durable every 2 s (30 commits):

  | Seal | Log per minute | Slowest commit | Reopen |
  |---|---|---|---|
  | Rows inline in the log | 11.0 MB | 40 ms | 240 ms |
  | Rows as a data file | 2.2 MB | 135 ms | 1,787 ms |

### The in-memory tier's seal and checkpoint

- **Seal.** A seal writes the mem-tier's rows as an unpublished inline record,
  the *shadow*, which only recovery reads, and its tombstones as key deletion
  vectors. Its changes and the source position it acknowledges commit as one
  record. The shadow's rows carry one `seq`, reserved while the capture still
  holds the mem-tier, so every apply after the capture deletes at a higher
  `seq`. A later seal acknowledges such an apply, and the source does not
  re-deliver it, so its delete must hide the shadow row after a restart.
  Reserving after the capture lets the shadow row outrank that delete and leaves
  the key twice (`mem-tier-no-capture-reservation`, replayed against the engine
  by `mem_tier_model_replay_control_capture_reservation`).
- **Checkpoint.** A checkpoint writes the same rows into a new protected
  snapshot (keyed tables) or into the current snapshot (position-based tables)
  and records the files in the manifest from the writer's record
  (`checkpoint_mem_tier_inner`). **The commit that registers the snapshot also
  clears the seal's shadow of those rows** (I16), in one record with the source
  position it covers. If the two were separate commits, a crash between them
  would leave every sealed row twice, in the shadow and in the snapshot, and the
  source would not re-deliver them, because the seal already acknowledged them.

**Evidence.** A spicescript scenario that kills `spiced` during a compaction
under CDC found duplicate keys in 9 of 22 sessions with two separate commits,
and in 0 of 12 with one commit. Two engine tests that reopen the table between
the two commits read keys `[1, 1, 2, 2, 3, 3, 4, 5]` with separate commits and
`[1, 2, 3, 4, 5]` with one.

### Statistics

Statistics let the planner prune files and answer some aggregates without
reading data. A statistic marked exact can become a query's answer, so
exactness is claimed only when it can be proven; otherwise every statistic is a
hint (`statistics_to_inexact`).

- **Per file:** row count, byte size, and per column the min and max, null
  count, NaN handling, sum and uncompressed size, all from the Vortex footer.
  The writer records them in the file's entry (`FileEntry.stats`) from the
  footer it has just written, so they ride the checkpoint with the file, and a
  scan writes nothing: readers need only read access and make no commit that
  competes with ingest. They describe the file as written, with no deletes
  applied, so they never go stale, and they leave with the file's entry. A file
  whose entry has no statistics, such as one written by an earlier build, is
  read from its footer, and nothing is written back.
- **Per table:** the aggregated min and max, the live row count with an exact
  flag, and NDV sketches (HyperLogLog) that the writer builds from the rows it
  writes (`SetTableStats`). The NDV sketches (4 KiB per sketched column) are
  a blob. The min and max and the null counts change with nearly every
  record, so the record carries them itself (`ObjRef.inline`) up to 8 KiB
  (`INLINE_TABLE_STATS_MAX_BYTES`, at most half the head log's spill
  threshold, so a record of one statistics update usually stays in the log's
  window; one that also names many files its NDV sketches newly cover can
  still spill), and a record that replaces them leaves no object; a table
  too wide for that
  stores them as a blob. They describe the latest state
  only, as DuckLake's do; a scan of an older snapshot uses per-file statistics.
  A schema change that invalidates them clears them in the same record.
- **Publishing NDV sketches.** A record republishes the published sketches
  until some column's estimate moves by 10%, or the oldest unpublished write is
  ten minutes old; the writer carries the merged sketches in memory meanwhile,
  and publishes them when it quiesces, unless another statistics record is
  being written or the dataset's log is reading its state back as it
  quiesces: the quiesce does not wait for either, and the next open sketches
  the files. HyperLogLog merges are idempotent
  unions, so a skipped or repeated merge changes nothing. The files a write
  adds stay unsketched until the record that publishes their sketches names
  them, so a writer that stops without publishing loses nothing for good: the
  writer that opens the table next reads its unsketched files, sketches them
  again and publishes the result. A re-sketch adds the files' sketches and
  widens the bounds, and leaves the row and null counts as they are: the
  record that left the files unsketched already counted their rows, and a
  writer that stopped before any record left the count marked not exact (see
  below). An inline flush's file is a write's: the
  record that adds the flushed rows' sketches to the published ones names it.
  A batch staged on any instance and committed by the table's publisher is a
  write too: the record that publishes the batch's sketches names its files.
  A batch that arrives without sketches, on a table that sketches a column,
  leaves its files unsketched, since its sender may have failed to serialize
  them.
  The writer does not wait for a write or an open to converge: each background
  wake (the compaction interval, 30 s by default) publishes sketches carried
  for ten minutes, then sketches the unsketched files whose rows a record it
  wrote counts and no carried sketch holds (a staged batch that arrived
  without sketches), so the statistics reach a steady state with no further
  write or restart. It sketches no file whose count it does not know: a
  write's files whose record has not landed are named only by that record,
  and naming them sooner would leave a short count exact for the next open
  to trust; files left by an earlier instance are the next open's, which
  distrusts the count first. A wake skips this while a write's statistics
  are queued, while another record is being written, or while the log reads
  its state back, and stops reading files once the table quiesces; the next
  wake tries again. A table whose compaction interval is 0 has no
  background wake, and converges only on its next write or open.
  A subset compaction records no statistics, and marks none of its own files
  as sketched. A full compaction replaces the
  statistics in the record that commits it, so a stop never leaves the new
  snapshot with the statistics of the rows it replaced: it sketches every row
  it rewrites, and the record names the compaction's own files. Inline rows that
  land during it are in memory, and the record holds them too. A write that
  lands during it with files of its own is not read before the commit, which
  would delay the commit while more writes land; the commit then merges the
  rewritten rows onto the existing statistics, whose bounds stay wide but
  hold every row it rewrote; the write's own rows are in the record already, or
  its file is unsketched and the next open adds them. That record publishes the merged sketches, however little
  they moved: the compaction's own files hold the rows of any unsketched file it
  read, and a stop here would otherwise make the next open read them all
  again. The compaction reads
  the late files once it has released the fence and replaces the statistics in
  a second record; if it cannot read them, the commit's record
  stands. A checkpoint of the in-memory tier commits its snapshot and
  statistics before it publishes the snapshot in memory; a compaction that
  commits between the two counts that snapshot among the writes it keeps. The
  process drops the queued statistics a commit counted once it has published
  the snapshot in memory. A compaction cancelled before that leaves the
  commit's outcome unknown; statistics recorded after it, until the table is
  loaded again, merge onto the stored record rather than the cached one, and
  their count is not exact, since the commit may hold the same rows. The NDV
  sketches are uploaded before the compaction takes the listing fence, from the
  record as it would be then; a statistics record written after that can change
  them, and the commit uploads those itself. A
  compaction that keeps no row, or that an overwrite's count has overtaken,
  records no statistics. Model: `rewrite-statistics-one-record-3-exhaust`, and
  its controls `rewrite-statistics-after-commit-3-exhaust` (the statistics
  always follow the commit),
  `rewrite-statistics-ignores-late-writes-3-exhaust`,
  `rewrite-statistics-keeps-captured-deltas-3-exhaust` (statistics queued for
  the rows it read are still added),
  `rewrite-statistics-exact-after-cancel-3-exhaust` (a count stays exact
  when queued statistics are recorded after a cancelled compaction) and
  `rewrite-statistics-published-only-3-exhaust` (it misses the unpublished
  checkpoint). A staged append (dual-write, partitioned) records its rows'
  statistics once they are visible, as a direct write does. Carrying sketches
  in memory needs the open at the next start to find the unsketched files, so
  a table outside the object-native location publishes every change. The
  sketch at open records nothing if an overwrite or full rewrite recorded its
  count while it read (the counted statistics epoch moved), however early that
  rewrite began. A write's files are unsketched until a statistics record
  names them, so an instance that opens a table with unsketched files cannot
  trust that the record counts their rows: it stops serving the count as
  exact before serving a query, and the writer records that, until a
  compaction or overwrite sets an authoritative count.
- **Deletes.** A scan lowers each file's row count by its position deletes and
  makes its bounds inexact. A key delete hides rows by key, not by position, so
  no per-file count can know which rows it hides: the delete filter above the
  scan marks its output inexact and subtracts an estimate from the table's row
  count.
- **Where it is going.** A scan should apply position deletes from its own
  captured snapshot rather than a live cache, so that a compaction committing
  between a scan's capture and its plan cannot change its answer; and a table's
  exact flag should be tied to the commit it describes, so that an exact count
  cannot outlive the data it counted. Neither is built.

## Garbage collection

GC removes what no state within its retention needs, and uploads that never
committed (decision G1). As Delta Lake's `VACUUM` and Iceberg's snapshot
expiry are separate from orphan cleanup, GC has parts for the log, for data
files, and for orphans. **Readers write nothing** in any of them.

### Log objects below the floor

When a checkpoint's floor is published, the batches it covers, the payloads
their records spilled and the previous checkpoint leave the head. The head log's
`Collector` (`crates/object_store_occ/src/headlog/collect.rs`) deletes them
once no log reader can still need them, by a rule that needs no durable removal
list:

- It notes each floor it has not seen with the head's commit, and stamps it
  with the `LastModified` of a later head with a higher commit: that head was
  written on a base holding the floor, so after the floor was published. (The
  head that first shows the floor can carry an earlier time: a store may set
  `LastModified` when an upload starts, and the local store stamps the staged
  file before its rename.) It deletes below the floor once a later head's
  `LastModified` is the log retention past the stamp. A reader that read an
  older head read it before the floor was published, so it has had at least the
  retention to fetch what that head lists.
- A restarted collector knows no stamps; it stamps the current floor afresh.
  That stamp is later than the lost ones, so a restart delays deletion by at
  most a retention and never hastens it.
- It deletes by name: batches starting at or below the floor (a floor is a
  batch end), and spilled payloads at or below it. The current checkpoint
  carries the attempt evidence, so resolving an uncertain commit never needs a
  deleted object.
- It deletes the checkpoint objects below the floor that the floor's
  checkpoint does not list ([Checkpoint pages](#checkpoint-pages)): those only
  older checkpoints list, and those of attempts that never recorded. Every
  recorded checkpoint was staged on the floor below it and keeps only pages
  that floor uses, so an old object any later checkpoint lists is listed by
  every floor between, the one collected at included. An object above the
  floor may belong to an upload still running. If the floor's checkpoint is
  gone, a collection at a higher floor deleted it, and deletes these objects
  too, so the collector skips them that time.
- A checkpoint is created only if absent, which holds only while it exists:
  after a collection at a higher floor deletes it, a fenced writer's delayed
  upload can create it again, listing other objects, and a collector whose
  floor is older than another collector's can read that one. So the head
  publishes each floor with its checkpoint object's BLAKE3 digest
  (`floor_checkpoint`). A collector keeps the digest from the head it first
  saw the floor in, and reads the floor's checkpoint only if it matches;
  otherwise it deletes no checkpoint object, as for a checkpoint that is gone.
  A reader refuses a floor checkpoint that does not match its head's digest.
- Only cold opens and polls read these objects, so the log retention (ten
  minutes) is shorter than T. A cold open that finds a listed object gone while
  the floor has moved starts over from the newer head. The catalog runs one
  collection per log at a time beside its commits, after each checkpoint.

Model: `window-storage-7-exhaust` (deletion, a reader of an older head, a collector restart) and the `window-storage-gc-early-5-exhaust` control, which deletes without waiting and fails I7. Their traces replay against the collector. Checkpoint objects: `checkpoint-packs`, which collects at any recorded floor up to the current one, and its controls ([Checkpoint pages](#checkpoint-pages)).

**Blobs retire as data files do.** A table's blobs (its schema, statistics
too large to carry in the record, NDV sketches, PK index, and each cold
file's statistics and bloom filter) are
objects under its directory, `blobs/<uuidv7>`, each written once under a name
unique to the upload, and the state's reference to each carries that key. The
table's live keys (`TableState::live_keys`) include every blob key the state
references, so the record that replaces or drops a reference (`SetSchema`,
`SetTableStats`, `ClearTableStats`, `SetPkIndex`, `ClearPkIndex`,
`AddColdFiles`, `ClearColdFiles`, `ClearColdStats`) retires the key in that
record (a record that changes no data file's liveness compares only the
table's blob keys, so a statistics record costs nothing per file), and the retirement sweep deletes it once T has passed, as it does a
data file (decision G1): never by a listing of what is live. A reference
that carries its bytes has no key, so no record retires it and no object
is left behind. A record that names the same bytes again (statistics republishing unchanged NDV sketches)
reuses the stored reference instead of uploading, and keeps it live. A reuse
decided before the writer takes the log's state is decided again on that
state, since a commit in between may have retired the blob; naming a retired
key again is refused. The orphan sweep treats a blob as it does a data file:
an object under `blobs/` that no committed reference names, live or retired,
and that the store dates older than the age floor is retired by a commit. An
upload made before the writer takes the state (table statistics, so a commit
never waits for one) is held in the process from before its upload until its
commit returns, and counts as named whatever its age. A dropped dataset's
blobs go with its folder. A table whose data path is not a dataset folder's data
in the location (`holds_data_at`) has no directory in the location's store,
even when the path is a URL: a key derived from a path in another bucket or
directory would put the blob outside every dataset folder, where no sweep and
no drop reaches it, or, in a local location's store, at a path from the
filesystem root. Its blobs are named by their BLAKE3 digest under its log's
`objects/blobs/`, as an earlier build named every blob. They are not reclaimed
while the dataset lives, and go with the log's folder when it is dropped.

A reader reads a blob lazily, on first use, from the state it holds: a replica
or a query whose state is older than T can find a replaced blob deleted, as it
can a replaced data file, and reads its state again.

Model: blob retirement is the data-file retirement the `data-files-retire*` runs check, a blob reference being a file key. A reuse decided from an older state and checked on the state the commit is sent on: `data-files-retire-lean-staged-carry`, and its control `data-files-retire-lean-staged-carry-unchecked`, which carries the reused file unchecked and names a file the sweep deletes.

### What a query is guaranteed

A query normally starts from a state confirmed current within max(S, G),
**counted from when the confirming GET was sent**. A reused view's GET was sent at most S
before the query arrived, and a query that waits for a GET is answered within
G of its send. Every data file that state references was live at the
confirmation, so the sweep deletes it no earlier than T after a later removal,
and the query can read for at least T − max(S, G). During a switch that
loads lookup indexes, a bounded query keeps the previous version's
confirmation time. A strict query's wait for the switch counts against
retention from the confirming GET's send. After its deadline a query gets its rows or an error,
never other rows ([Readers](#readers)). A query that outlives the
retention may fail with an error saying to rerun it, on every node alike.
Compaction is never blocked; the retention only delays deleting its inputs.

Model: `retention`, `retention-readers`, `retention-readers-response-time`, `retention-readers-stale-start`, `retention-readers-no-retention`, `retention-readers-missing-as-empty`, `dataset-lifecycle-no-query-log-retention`.

### Data files: retirement and orphans

Data files and deletion vectors of datasets in the location follow a timed
retention (decision G1). Their retirement record is the pending-removal list,
the sweep deletes by name rather than a listing, and orphans have a sweep of
their own (decision D2). The sweeps run in the writer's process.

**The retirement record: per file.**

- Each table's state holds `retired`: the keys of files that left the live set
  and are not deleted yet. `apply` retires every key that was live before a
  record and not after it. A compaction, an overwrite and a merge of protected
  snapshots therefore retire exactly the files they remove. A file they carry
  stays live and is never retired, so files shared between snapshots need no
  rule of their own. Delta Lake (`remove` tombstones), DuckLake (`end_snapshot`,
  then scheduled for deletion) and Iceberg ("the snapshot in which it was
  deleted") retire files the same way.
- Checkpoints carry the retired set, each key with its size: forgetting a file
  can forget the replaced snapshots whose entries named other retired files,
  and the sweep still counts their bytes. `ForgetRetired` takes keys out of it: the
  sweep commits it after deleting them, in one record with the removal of their
  entries and statistics. `apply` does not check that the files are gone; the
  sweep's order does.
- A retired file keeps its entry while a kept replaced snapshot names it, so a
  scan that captured it just before the commit still reads it. Forgetting the
  file forgets those snapshots (see the replaced snapshots below).

**The retention.**

- T is a fixed internal constant of one hour (`DATA_FILE_RETENTION`), not a
  setting. The sweep deletes a retired file T plus a twelfth after it first
  observes the removal (`data_file_reclaim_after`), timed on the sweeping
  process's clock and kept in memory. A replica's query stops reading at T
  after its confirming GET's send, so a read already in flight, and a
  difference in clock rate between instances up to a twelfth, never meet a
  deleted file.
- A restart or takeover reads the retired set from the state and restarts every
  timer, which only delays a delete. A writer that restarts more often than T
  never reaches T, so its retired files are not deleted until it stays up for
  T; a durable removal time is deferred.
- Scans hold nothing back: T alone protects a query, on the sweeping instance as
  on any other. A restore point holds the table's file deletions.
- **A retired file leaves the process's caches at its retirement, not at its
  deletion,** once no scan that may still open it runs (#17365). Released while
  such a scan runs, the file is read from the store again and its segments are
  cached again until it is deleted. The rule uses the log's commit numbers.
  Each state the catalog serves carries the commit of the last record it
  holds: a writer's state the commit its last accepted record carries (records
  joined into one commit arrive as one), a replica's the last entry it followed,
  a copy's the version it switched to, and a reload or takeover the last record
  it replayed. Each table's state also carries the commit at which its retired
  set last changed; commits that leave the set alone, of appends, positions or
  other tables, do not move it. A listing of a snapshot carries the commit of
  the state it was read from, taken from the same state as its files, and only
  when that state holds the snapshot live: a state can still resolve a
  snapshot it replaced, and that listing carries none. A scan, or a cached scan
  view, pins the lowest commit of the listings it captured, or none if one
  carries none. A release carries the commit at which the retired set changed,
  read with the retired keys. A file retired by commit c is in no listing of a
  live snapshot read at c or later, since a later state holds every record of
  an earlier one and a retired file is never live again. So the release waits
  only for pins below c or without a commit, whatever snapshot they name: a
  compaction committed in place retires files from a snapshot that stays
  current ([Compaction in place](#compaction-in-place)). Every in-memory
  source a capture can read from holds the release the same way, at its
  stamp: the listing cached for reuse at the commit it was read at, a
  replica's adopted state at its commit, and a current or protected snapshot
  memory names that is not live in the state unstamped, as between a commit
  and its publish. A capture takes its pin when it starts, unstamped until it
  records what it listed, and a replica's reload of a table holds unstamped
  from before it reads the catalog until it has published what it read, as
  does a writer's recovery of a commit whose in-memory publication was cut
  short. The reload and the recovery publish what they read only if memory's
  protected snapshots and deletes have not changed since they read them, and
  otherwise read them again. Otherwise a merge that committed and published in
  between would have the snapshots it retired put back in memory, and scans
  would read them after their files are deleted at T; and the deletes of a
  checkpoint that published in between would be lost from memory, and the rows
  they deleted would show again.
  The release is due once no holder is below c. Scans and
  views listed at c or later never hold the release, so a steady query load
  does not defer it. A release with no commit, of a retired snapshot directory
  on local disk, keeps the pin order: it fixes a boundary, the next pin
  number, under the listing fence, and waits for the pins before it that name a
  snapshot neither current nor protected. Either way the release is made at T
  at the latest. Only what the caches hold waits; query results do not depend
  on it, and deletion at T is unchanged, so the protocol model does not cover
  it.
- **Snapshots share files.** A record that makes a new snapshot keeps the files
  it carries in place, so several snapshots can name one file. A compaction
  committed in place makes no snapshot ([Compaction in place](#compaction-in-place)).
  Per-file retirement needs nothing more:
  a carried file is never removed, so it is never retired. A snapshot-level rule
  that keeps only the files live snapshots reference is not enough once files
  are shared ([Data-files model](#data-files-model)).

**Replaced snapshots: kept as deltas, forgotten after T.**

A query captures a snapshot and resolves its manifest (each file's entry and the
commit-sequence range the snapshot tags it with) for up to T. So the state keeps
a snapshot a record replaces until T has passed. Keeping it as a full manifest
grows the state, and every checkpoint, with replaced snapshots times live files
(#17333): a compaction that made a new snapshot carried most files into it and
stamped one merged range on all of them, so each replaced snapshot repeated
nearly every live file's entry with an older range. A compaction committed in
place replaces no snapshot ([Compaction in place](#compaction-in-place)), but
overwrites, full rewrites and cold promotion still do. And since only files are retired,
nothing ever forgot a replaced snapshot's entries for files still live.

- **Live snapshots keep full manifests.** A record that replaces snapshot S
  keeps S as a delta from the table's current snapshot N after the record: the
  paths N names that S does not (`added`), S's range for the files both name
  with the same entry, and S's whole entry for every other file S names (`own`:
  the files the record retires and those whose entry N changed). The ranges are
  one default plus per-file exceptions, or, when that needs fewer exceptions,
  N's own range for each file plus exceptions: a compaction stamps one range on
  what it carries, and a restat keeps each file's range. S resolves through N,
  and N may be replaced later, so through a chain of deltas to a live manifest.
  A delta's maps are shared like the state's, so rebasing one copies only what
  changes. A protected snapshot shares few files with N, so its delta keeps
  most of its entries until it is forgotten.
- **A change in place rebases the deltas.** Appends, upserts and removals
  change the current snapshot's manifest in place. For each such record, `apply`
  rebases every older delta that resolves through that snapshot, for the files
  whose entry the record changed (it compares the manifest before and after
  the record, so a removal that re-adds the files it keeps rebases only the
  one it removed): a file it adds goes into the delta's `added`, and a file
  whose entry it replaces or removes goes into the delta's `own` with the
  delta's range. No later record changes what a replaced snapshot resolves to.
- **A record that adds a snapshot carries what it shares with the current
  one.** Before it commits a record, the writer replaces each `AddFiles` of a
  new snapshot that is not an upsert with `AddFilesFrom`: a delta from the
  table's current snapshot, in the same form as a kept delta, holding only
  the entries and ranges that differ. It encodes each against a copy of its
  state advanced action by action, which is the state the record applies to,
  and keeps the `AddFiles` unless the delta resolves to exactly its files.
  Buffered commits publish joined into one record, whose own steps (restoring
  a replaced snapshot made current, rebasing deltas) run once around the whole
  record, so a later commit could resolve its source otherwise on replay than
  where the writer encoded it: only a commit that publishes first for its
  tables is carried. So a carried compaction record holds only what changed. A build
  that does not know the action refuses the record.
- **Next: a carry planned on another node.** A compaction planned remotely
  publishes `AddFiles` today. A carry it builds would name the source's
  version, which each in-place change bumps, and `apply` would refuse a stale
  one, so a plan made before an append re-plans: carried as `apply` finds the
  snapshot, a file appended after the plan would take a range that does not
  cover its sequence.
- **A replaced snapshot made live again** (protected, or made current) is
  refused while it names a retired file, as before; otherwise `apply` restores
  its rows from its delta as it resolved before the record, and drops the
  delta. Each departure keeps its delta under a new generation, a per-table
  counter the checkpoint states, so a snapshot replaced a second time is timed
  afresh.
- **A record that writes a replaced snapshot's files** (adds them, or removes
  them by snapshot, as clearing a snapshot's cached metadata does) first
  restores its rows from its delta, so it changes the manifest the snapshot
  resolves to; `apply` then rebases the deltas that resolve through it and
  keeps it again as a delta from N, under the generation it was kept under,
  since it has not been live since. Removing every snapshot's files, or all
  but some, forgets the kept snapshots it selects, as it drops their rows; a
  kept snapshot it leaves out that resolves through one it selects is
  restored to rows first and kept again from N, so it keeps its manifest. A
  record restores all the snapshots it touches from the state before any is
  restored, so one restore never cuts another's chain, and a kept delta that
  does not resolve refuses the record.
- **The sweep forgets a replaced snapshot after T.** It observes replaced
  snapshots like retired files, on in-memory timers keyed by snapshot and
  generation, and once T plus a twelfth has passed it commits
  `ForgetSnapshots`, for a snapshot still kept under the generation it timed.
  A table whose files the sweep does not delete by name still forgets them. `apply` also forgets every kept
  snapshot that resolves through a forgotten one, so no delta names a missing
  snapshot. The snapshot pass alone never needs that cascade, because a
  snapshot that resolves through S was replaced before S. The sweep forgets
  retired files in a separate pass with its own timers, which may come due
  before the snapshot pass observes a snapshot whose delta names the file.
  Forgetting a retired file therefore also forgets every kept snapshot whose
  `own` names it, with the snapshots that resolve through it (a file an
  in-place change retired may be named only by a later snapshot's delta, which
  earlier ones resolve through, so here the cascade is required): without the file
  it would resolve to a manifest it never had, and a scan of it would miss
  rows. That is safe, because a query of such a snapshot started before the
  file was retired, more than T ago. `apply` refuses a record that forgets a
  file of a snapshot the same record changes or makes live, and the writer
  commits the forget only while no change to the table is buffered, so the
  forget is never joined to one. The rule applies when a log is replayed; a
  checkpoint written by a build without it already states the snapshot
  without the file, and nothing can tell. No release has that format: 2.5.0
  is the first stable object-native one. A replaced
  snapshot keeps its own entries (the files only it names) without their
  recorded statistics, which were most of a checkpoint's bytes: the files it
  shares with its successor resolve with the successor's. A scan plans on a
  live snapshot, so one of a replaced snapshot is rare; it reads those files'
  footers, as for a file recorded without statistics, or loses only pruning.
  A replaced snapshot made live again keeps those entries without statistics
  too, and its scans read the same footers.
- **Checkpoints state each kept delta** (`SetSnapshotDelta`), so a checkpoint
  grows with live files plus what changed within T. Protected snapshots still
  repeat the files they share with the current one.
- *Alternative, not taken yet: entry ids.* The state could hold each file
  entry once, by id, and a snapshot as runs of ids with their ranges. That
  would drop the deltas' chains, rebases and cascades, but each snapshot would
  list a run per gap in its ids, and in a long-lived table with scattered
  compactions the gaps may approach its live files, which brings back
  snapshots times live files. Keeping deltas bounds the size by what changed
  within T; ids are worth revisiting if a simulation of a mature table shows
  their lists stay small.

Model: `snapshot-deltas`, `snapshot-deltas-revival`,
`snapshot-deltas-forget-at-departure`,
`snapshot-deltas-forget-ignores-retention`, `snapshot-deltas-drops-ranges`,
`snapshot-deltas-drops-changed`, `snapshot-deltas-no-rebase`,
`snapshot-deltas-carry-no-version-check`, `snapshot-deltas-timer-by-id`,
`snapshot-deltas-file-forget-keeps-snapshot`,
`snapshot-deltas-no-cascade` and `snapshot-deltas-no-cascade-revival`.

**The retirement sweep.**

- It runs after the table's commits. It does nothing while the table's
  retirement record is not settled: the log is stopped, a change to the table
  is not committed yet, or a transaction across datasets reserves the table.
- It deletes only the files that the retired set names, by name, never by a
  listing or a prefix, and counts each deleted file at the size the retired set
  holds for it (`cayenne_maintenance_reclaimed_bytes_total`), not from entries a
  snapshot forget may already have taken. A file it deleted whose forget did
  not commit (a failed delete in its batch, a deferred forget) is deleted again
  by a later pass but counted once, by the process that deleted it; a restart
  in between counts it again.
- **Deletes are batched.** They go through `delete_stream`, which an S3 store
  sends as `DeleteObjects` requests of up to 250 keys (`DELETE_BATCH`,
  `dataset_storage.rs`). The sweep forgets each batch in one record.
- **A restart finishes a sweep.** A crash between the deletes and the record
  leaves the files retired. The next pass deletes what is left, counts an
  object already gone as deleted, and forgets them.

**One delete path; no prefix deletes.**

- No write, rollback or cleanup deletes a data prefix. A failed write deletes
  its own uploads by name, or leaves them to the orphan sweep. In a flat layout
  a prefix could reach the whole table.
- Every data-file and deletion-vector delete goes through one check: no live
  entry and no unresolved `Prepare` names the key. The file's own retired entry
  does not block it; the retention and the holds above do. Only dropping a
  dataset and `mode: file_create` delete a folder, the dataset's own, after T.
- A compaction's carried files never enter the writer's record of uncommitted
  files. They are committed already, and the record protects only uploads not
  yet committed.

**Dropping a dataset.**

- Dropping a dataset writes a `dropped` marker in its folder and removes its
  name. The instance that dropped it then deletes its folder, data and log, in
  batches, once T plus a twelfth has passed and no restore point or export
  holds its tables' deletions. Running scans do not extend this wait. `mode: file_create` deletes the previous folder the
  same way.
- If that instance stops first, the next instance that opens the catalog
  deletes a folder that no name refers to once its marker is older than an
  hour, comparing the marker's store time with the registry head's
  `LastModified`, so no machine's clock is involved.
- A folder holds one log ever. A create mints the folder it uses, whatever data
  path its caller gives, because that path may have been read before a drop. So a
  replica that still follows a dropped log never finds another at its path.
  Nor does a log take a table again once its dataset is dropped: a create on an
  opened log commits only while the log's state still holds the dataset. An
  instance that opened the log before another one dropped it then forgets the log,
  and opens the dataset's new one or creates it in a new folder. A registered log
  without its dataset is one whose drop stopped before it unregistered the name:
  the next create marks the folder and unregisters the name first. An unregistration
  commits only while the registry still names the folder that was dropped. A
  dropped folder that the instance dropping it does not delete is deleted by a later
  open. The `dataset-drop` run drops and creates a dataset on two instances while its
  log and the registry move between them and drops stop halfway: no deletion removes
  the dataset, and the registry names the log that holds it. Its controls let a
  dropped log take the table again (`dataset-drop-takes-a-table-again`: the deletion
  removes it) and unregister the name whatever folder it names
  (`dataset-drop-unregisters-any-folder`: the new dataset loses its name). A drop that
  finds no dataset on the log an instance has open drops the one the registry names,
  so a load that starts over starts empty; its control
  (`dataset-drop-misses-the-new-dataset`) reports that there is none. An open that
  finds a registered log missing unregisters the name under the same check.

**Orphans.**

- An orphan is a file that no commit names: an upload whose writer crashed, was
  fenced or discarded its write, or a deletion vector whose write failed. It
  never becomes visible.
- The orphan sweep (`provider/orphan_sweep.rs`) lists the dataset's data path,
  the only listing of a dataset's data in normal operation. It judges an object
  an orphan only when no committed entry names it, live or retired, no write of
  this process holds it in the writer's record, and it is older than one hour
  on the store's clock.
- **It retires; it does not delete.** The sweep commits one `RetireFiles`
  record naming its orphans, through the dataset's log, and the retirement
  sweep deletes them after T like any retired file. The judgment comes from the
  process's view of the dataset. A writer that another instance has taken over
  from, and that has not learned it yet, has a view that predates the new
  writer's commits, so the judgment alone can name a file the new writer
  committed. The record is what licenses acting on the judgment: its
  publication is conditional on the lease generation, so that writer is refused,
  retires nothing, and learns it was fenced. A record that would name a file
  live at the head leaves it out. No delete of an orphan therefore depends on
  lease timing or on any machine's clock.
- **Every key is classified by file.** A data file or deletion vector anywhere
  under the data path is a candidate, flat or under a folder from an earlier
  build. A lookup-index run file under `_lookup_index/` that no run is
  registered for is retired only once a data file it covers is gone, because a
  run's name derives from the files it covers and the same run built again
  reuses it.
- **Age is read against the head.** An object's age is the dataset head's
  `LastModified` minus the object's own. No machine's clock and no time in a
  name is used, and an object dated after the head counts as young. A crash's
  leftovers are newer than the last head and wait for the next commit or open,
  which delays them and leaks nothing.
- **No writer age check.** Only a sweep whose `RetireFiles` record commits
  under the current lease retires anything, the lease holder's record holds
  every key it has not committed, and the lease fences every other writer's
  commit, so no commit can name a file the sweep retires. The model checks this
  with the record and the lease alone (`data-files-intent`; with a fenced writer
  that keeps sweeping from its stale view, `data-files-retire`, and the control
  `data-files-retire-orphan-deletes-directly`), and the floor is a backstop.
- **Unfinished multipart uploads are aborted.** A write that stops between
  starting a multipart upload and completing it (a crash, a kill, a lost
  connection) leaves the upload's parts in the store. A listing of objects
  does not show them, yet they cost storage until the upload is aborted
  ([#16688](https://github.com/spiceai/spiceai/issues/16688)). After its
  listing of objects, the sweep lists the dataset's unfinished uploads (on S3,
  `ListMultipartUploads` under the table's prefix; in a local directory, the
  `<key>#<n>` staging files with `n` ≥ 1, never the `#0` lock) and aborts each
  that is older than the floor, measured from its start date on the store's
  clock (in a local directory, the staging file's last write) to the head's
  `LastModified`. It keeps an upload that a write of this process holds open:
  every multipart upload is registered in the writer's record before its first
  request and leaves it when its handle drops, completed or not, so a write
  slower than the floor keeps its uploads. A single PUT is registered too,
  while its caller awaits it, because a local directory stages it the same way
  as a multipart upload, under a `<key>#<n>` name the listing returns. A
  metastore blob's PUT is not registered there: one made without the log's
  state is held from before its PUT until the commit that names it, and the
  sweep keeps the upload of a held key, read after the committed keys; one made
  under the state has finished before the sweep can read the committed keys,
  or begins after them and is younger than the floor. A caller that drops a PUT or an upload's handle unfinished gives the write up,
  and the sweep may abort what it left once that is older than the floor. Only
  the instance that writes the table aborts: its write gate must be open
  before each abort, and before its first, one read of the dataset's head must
  still show this instance's lease generation. The sweep takes the uploads as
  the store lists them, a page of `ListMultipartUploads` or one local
  directory at a time, and aborts each before it lists the next page, so it
  holds one page (locally, one directory's uploads and the paths of the
  directories still to read) and a count of what it aborted, however large the
  backlog. A directory bucket's page continues by key alone; a truncated page
  with no key marker, or one that repeats the last, stops the pass with an
  error rather than skipping the rest.
- **A stopped write aborts its own uploads.** An upload handle dropped before
  it completed or was aborted (a write that failed, or a refresh a graceful
  shutdown cancelled) aborts the upload from a task, and the upload stays open
  in the writer's record until that abort ends. An upload counts for the
  shutdown's wait until it completes, is aborted, or that abort ends. A
  graceful shutdown waits, after the runtime has stopped its writes and before
  the catalogs close, for every upload of this process to end, for at most 10
  seconds; it aborts nothing itself, so a write still running keeps its
  uploads. An upload still open at the bound, or left by a process that was
  killed, is the sweep's, once it is older than the floor. This is an abort by
  the uploading process of an upload whose completion it never saw, which the
  model's abort by any process at any time already covers
  (`data-files-retire-abort-uploads`).
- **An abort needs no fence.** An abort can only make an upload fail to
  complete: an upload that has completed is an object, which an abort leaves
  whole (S3 answers `NoSuchUpload`, and the local abort removes only the
  staging file). A commit names a file only after its upload completed, so no
  abort can remove a committed file; the worst case is a write that fails and
  retries. The model checks this with an abort by any process at any time,
  lease or not (`data-files-retire-abort-uploads`; the control
  `data-files-retire-abort-removes-object` lets an abort remove an upload that
  completed). The checks only keep an instance from failing writes: the
  writer's record keeps its own, and the gate and the head read keep it off
  the uploads of an instance that has taken the table over, including when
  its own clock stood still while its lease lapsed. A takeover that publishes
  between the head read and an abort can still fail one of the new writer's
  writes, which retries.
- **Failures.** A store that cannot list or abort uploads (missing
  `s3:ListBucketMultipartUploads` or `s3:AbortMultipartUpload`) gets one
  warning per table naming the permissions, or a bucket lifecycle rule as the
  alternative, and the rest of the sweep still runs. Memory mode has no
  uploads.
- **When it runs.** Once when the table opens, then at most once every 15
  minutes per table, after a commit or on the maintenance tick. It does not run
  while the table's state cannot be read, while a commit's outcome is unknown,
  while a transaction across datasets is prepared on the table, while a restore
  point or another sweep holds the table's file deletions, or while the
  retirement record is not settled. A read error during a pass stops it before
  it deletes.

**Deletion vectors: retired like data files.** Deletion vectors at or below
the table's surviving-sequence floor hide no row in the current state, but a
query on an older state can still read the files they hide rows in. For a
dataset in the location, removing them retires them, and the retirement sweep
deletes them after T. So a deletion vector that is referenced and missing is
always the [data-file error](#readers), never tolerated.

**Metrics.** Reclaimed files are counted in
`cayenne_maintenance_reclaimed_files_total`, `…_bytes_total` and `…_rows_total`,
labelled `{table, op}`: the retirement sweep and the deletion of a dropped
folder as `op="retired_dir_sweep"` (for a drop, `table` is the dataset's name),
the orphan sweep's reclaims as `op="orphan_file_sweep"`, and the deletion-vector
sweep as `op="orphan_dv_sweep"`. Requests to the location are in the
`state_store_*` metrics.

Model: the `data-files*` runs ([Data-files model](#data-files-model)).

### Uploads outside the retirement record

Decision G1 also gives a rule for uploads that never committed and that no
retirement record or orphan sweep covers: every object has a fresh name, a
writer refuses its own upload once its CAS base's store time is T_O (about a
day) minus a margin past the upload's, and GC deletes an unreferenced object
once the head's `LastModified` is T_O past it, making an empty commit on an
idle head so ages advance. It needs no head move or recheck, and no machine's
clock. Nothing needs it today: data files use the orphan sweep under the lease,
log objects are created by name from the commit they hold, and blobs, like
data files, are retired by the commit that drops them. It applies to GC on a node other than the writer.

Model: `retention-remote-gc`, `retention-readers-remote-gc`, `retention-remote-gc-blind-commit` (an unconditional empty commit resurrects a removed object); pending removals rebuilt from a checkpoint: `retention-readers-checkpoint`, `retention-readers-remote-gc-checkpoint`, `retention-readers-checkpoint-root-omits`, `retention-readers-checkpoint-tail-only`, `retention-readers-remote-gc-keep-timestamps`; and `retention-writer-clock`, `retention-list-date`, `retention-reref-published`, `retention-readers-volatile-removals`, `retention-readers-sweep-removed`, `retention-readers-keep-timestamps`, `retention-no-age-check`, `retention-no-margin`, `retention-reuse-found`, `commits-storage-no-published-2-exhaust`.

### Versioned buckets and replication

- **Data objects replicate in any direction.** Immutable and freshly named, a
  copy is absent or exactly the referenced object.
- **The state has one writable copy.** It may replicate one way, to a copy
  nothing writes. Writers, the lease and GC use the source, and failing over to
  the copy is not supported: a conditional write is atomic only within a
  bucket, so a merge drops acknowledged commits, a replica's head may name
  objects that never arrived, and a lease cannot fence across buckets.
- **On a versioned bucket, GC deletes without a version id,** so the delete
  marker removes the replica's copy when it replicates. A copy that serves
  read replicas requires delete-marker replication. That leaves noncurrent
  versions and delete markers in the bucket; removing them is not built, and
  how is an [open decision](#open-decisions).

## Small writes

Decision S2 sets the direction: small writes are buffered in the mem-tier and
written at the next commit, and the SQL inline tier, which the object-native
state still carries as inline rows and deletes, is retired once its
replacement meets the bar measured against it.

- **Buffering.** Small writes accumulate in the mem-tier and are written out at
  the next commit, at most one level-0 file per table per commit, so the file
  count is bounded by cadence, not write rate. Compaction merges them. Recent
  data stays in the mem-tier for queries, so small-file read amplification
  affects only replicas, until compaction runs.
- **Small commits carry their rows inline.** A one-row `INSERT; COMMIT` must be
  durable at its commit, and a few-KiB CDC batch gains little from a separate
  upload. Such a commit carries its rows in its record, below the record bound,
  and the next checkpoint moves them into a file (DuckLake's metadata inlining,
  in log form). The commit is the CAS alone.
- **Inline payloads cost bandwidth, not requests:** a reader re-downloads one in
  every changed poll while it is inline. That is what bounds H.
- **Caching writes** need no durable acknowledgement, since the origin can
  re-supply them, and their replacements are keyed tombstones that leave the
  base data in place. Rewriting instead caused a cache-rebuild herd in
  release-candidate testing.
- **The bar for retiring the inline tier,** from release-candidate testing with
  a caching dataset (string primary key, about 500 random lookups/s, about 99%
  misses): caching writes commit at the freshness and size bounds of decision
  L2, not per 500 ms batch per table; replacements add at most one
  deletion-vector file per table per commit; level-0 files and mem-tier
  segments are pruned in one batched pass per query; and point lookups on
  random string keys do not scan every file's key column.

Model: `window-storage*`.

## Stored format

### Layout

```text
<runtime.state.location>/cayenne/v1/
  catalog/                                 # the name registry: a log of the same shape
    head
    wal/… checkpoints/…
  leases/consumer-<slot>-<digest>.json     # the lease of the datasets on one replication slot, and its -request.json
  transactions/<id>/intent                 # cross-dataset transactions: participants, their leases, deadline
  transactions/<id>/decision               # create-if-absent
  datasets/<slug>-<uuidv7>/                # the dataset's folder (new_dataset_folder)
    head                                   # mutable, CAS only: commit, window, batch index, floor, lease generation
    wal/<first commit>                     # batches: immutable records first..last, in order
    records/<commit>-<attempt>             # a record's payload above the spill bound; the head holds the newest one too, up to its bound
    checkpoints/<commit>                   # its new pages behind their index, then the checkpoint: packs used, runs, attempt evidence
    objects/blobs/<blake3>                 # blobs of a table whose data path is not in the location, by content hash
    leases/writer.json                     # the dataset's writer lease, and its -request.json
    consumer.json                          # the change-source consumer the log is written with
    dropped                                # written when the dataset is dropped; its time starts the drop's retention
    data/                                  # the data path, recorded relative to the location
      <table_id>/<write_id>_<n>.vortex     # flat per table; manifest rows store table-relative paths
      <table_id>/deletions/delete_<uuidv7>.arrow
      <table_id>/blobs/<uuidv7>            # schema, statistics, NDV sketches, PK index, cold statistics and blooms
      <table_id>/_lookup_index/…           # lookup-index runs
```

- **Names never repeat.** Commit numbers in names are zero-padded to 20 digits,
  so lexical order is numeric order. A batch or checkpoint name is a commit
  number, and the commit's bytes are fixed by the time it is written, so every
  write of a name carries identical bytes. A spilled payload adds the attempt
  id, a blob by an id unique to its upload, and a data file by a write id. Names
  never contain instance, host, disk or source identifiers.
- **References check their bytes.** A blob reference and a spilled payload
  carry the object's BLAKE3 digest and length; a reader refuses bytes that do
  not match.
- **Data files keep their names.** They are not content-addressed: hashing a
  large file means reading it back, and the names are already unique. The
  dataset folder starts with a slug of the dataset's name, so datasets are
  recognizable in the bucket and dropping one is one prefix. A file becomes
  visible when a record references it. No write moves or copies a file after
  its upload ([Writing at final keys](#writing-at-final-keys)).
- **A data path outside the location is a full URL** (decision D4). No file
  reference carries a location id. Today a dataset's data lives in one place;
  storage tiers, where data moves between locations, are where the design is
  going, with each file outside the location recorded by its full URL, as
  cold-tier files already are (`ColdEntry.url`).
- **The root folder** `cayenne/v1/` sits beside `results-cache/`,
  `rate-control/`, `cluster/` and `snapshots/`. Its name is on-disk surface
  ([#16979](https://github.com/spiceai/spiceai/issues/16979)).

**Where it is going: owners in names.** With several writers on one dataset
two units could create objects at once. Each would then
name its objects with an owner, `<kind><unit>.<generation>`: the leased unit
that created the object and that unit's lease generation, so successive holders
and different units never write one name (model: `object-names`, and controls
`object-names-generation-only`, `object-names-no-generation`,
`object-names-reuse-unit-id`).

```mermaid
flowchart LR
    W2["spiced instance<br/>(leased writer)"]
    subgraph DEST["location: s3:// · file:// · mem://"]
        D2["data/&lt;table_id&gt;/&lt;write_id&gt;_&lt;n&gt;.vortex<br/>data/&lt;table_id&gt;/deletions/delete_&lt;uuidv7&gt;.arrow"]
        OBJ["data/&lt;table_id&gt;/blobs/&lt;uuidv7&gt;"]
        HEAD["head<br/>window, batch index, floor"]
        WAL["wal/&lt;first commit&gt;<br/>batches"]
        CK["checkpoints/&lt;commit&gt;"]
    end
    R2["replacement instance<br/>or replica"]
    W2 -->|"W1 · data files"| D2
    W2 -->|"W2 · schemas, stats, …"| OBJ
    W2 -->|"W3 · CAS the head:<br/>the commit point"| HEAD
    W2 -.->|"later, in background"| WAL
    W2 -.->|"later, in background"| CK
    HEAD -->|"R1 · head"| R2
    CK -->|"R2 · checkpoint"| R2
    WAL -->|"R2 · batches, in parallel"| R2
    D2 -->|"R3 · scan files"| R2
```

*Diagram 4: where a commit's pieces live and in what order they are written and read. Edge numbers give each actor's order (W = writer, R = reader). Files and objects are written before the record that references them, and the head CAS is the commit point.*

### Encoding

The head, records, batches and checkpoints are **Protocol Buffers**, through
`prost`, and so are a transaction's intent and decision, which recovery reads to
decide what to resolve and remove. Leases and the consumer record are JSON.
Numbered fields give explicit evolution rules (add fields, never renumber,
reserve removed numbers), digests and payloads are bytes, and the head must fit
H.

- **A record is encoded once.** The encoding is not canonical (`prost` encodes a
  `HashMap` field in hash order), so the head and batches carry each record as
  its original bytes, and a sealer copies them, never re-encodes. Protocol
  messages use no map fields (sorted repeated entries instead) and no
  floating-point values.
- **Unknown fields are skipped, so meaning changes fail closed.** An older node
  ignores fields it does not know, and `prost` drops them on re-encode. Skipping
  an action or guard returns wrong rows (I11). So a change in what a reader must
  do bumps `format` or adds a named entry to the head's `features`, which a
  reader that does not know it refuses, as Delta's reader and writer features
  and Iceberg's `format-version` do. An unknown field may carry only advisory
  data. No node re-encodes another node's message.
- **Zero and absent are the same value.** A field whose 0 differs from "not
  set" is `optional`.
- **Unknown actions are an error.** A reader refuses the dataset with the
  "upgrade Spice or clear the acceleration" message, the role SQLite's
  `user_version` gate plays. Retired tags stay reserved. Readers recognize
  `SetFileStats` (9) and `RemoveFileStats` (10) as no-ops because per-file
  statistics come from the file entry or its [footer](#statistics).
- **Upgrade compatibility:** a feature is read by release N and
  written from N+1. Before the format freezes at 2.5.0, a new action may be
  read and written from the same release: `ReplaceFiles` (49) is, so a build
  without it refuses a dataset a newer build compacted, with the message above.
- **A new check on an existing action runs where a writer builds records, not
  in `apply`.** `apply` replays logs older builds wrote and loads checkpoints,
  and must accept every record they committed; a record that fails the newer
  check there would make the dataset fail to open. The writer checks each
  record it builds, so no record it commits fails the check
  ([Compaction in place](#compaction-in-place)).

Model: `unknown-action-refusal`, `unknown-action-skip`, `unknown-action-upgrade`,
`unknown-action-upgrade-check-in-apply`.

## Concurrent writers

The single-writer design assumes one writer only where it must. Each commit is a
head CAS guarded against the exact version it replaces; unknown actions are
refused ([Encoding](#encoding)), so later actions and footprints cannot silently
downgrade; leases are keyed by name; each dataset is its own log; and within a
table `seq` order is commit order. Maintenance beside the writer adds file-level actions
([What the state holds](#what-the-state-holds)), per-unit generations in the
dataset state, and owners in object names ([Layout](#layout)).

No table needs a declared layout for write safety: writers prove independence
at commit time, and partitioning and sort order become read-layout choices
compaction can change.

### Maintenance beside the writer

One ingest writer per dataset stays. Today a merge runs on another instance only
when [the writer hands it out](#merges-the-writer-hands-out). Next, where the
writer's commits become the limit, compaction, the bake and cold promotion run
on any node and commit by CAS, racing the writer, under leases over file sets: a
compaction group in one key range, or a file-group range for the bake. They need
the lost-race classes below, but not key footprints or the lost-race `seq` rule:
maintenance draws no `seq`s and raises no high-water mark, so the writer's
buffered `seq`s stay above everything committed even when it loses a race to a
compaction, and a remote compaction's applied cutoff is at most the committed
high-water mark, below every buffered delete. Coverage needs no cap beyond the
`Prepare` cap.

A maintenance record that loses a race re-validates against the new head (inputs
live, coverage on its outputs, the `Prepare` cap, its lease) and retries, or
re-plans. Once compactions carry files by reference (next, see
[replaced snapshots](#data-files-retirement-and-orphans)), such a record must
name the version it read, so a writer's append to that snapshot is never
compatible with it. A losing ingest writer retries its unchanged actions with their
original `seq`s. File-set leases avoid duplicate work; correctness rests on the
publication-time guards. Fencing follows decision C2: a unit's lease turnover
is a head commit, a retry checks the unit's generation in the head it lost to,
and the publication itself reads nothing but the head. The model's
`remote-maintenance-minimal-lease-outside-head` and
`remote-maintenance-no-retry-lease-check` show why a lease outside the head is
not enough. GC on another node holds a GC lease for its empty commits
([Uploads outside the retirement record](#uploads-outside-the-retirement-record)).

Model: `remote-maintenance`, `remote-maintenance-prepare`, `remote-maintenance-minimal-lease-outside-head`, `remote-maintenance-no-retry-lease-check`, `remote-maintenance-no-stable-high-water`, `remote-maintenance-no-committed-cutoff`, `remote-maintenance-no-file-set-lease-no-guard-revalidation`.

### Merges the writer hands out

A merge of protected snapshots, or of the small files of a table without a
primary key, runs on any instance that shares the location, and the writer
commits it. The writer keeps the one place that commits, so a
merge needs no lease and no CAS of its own, and never makes an ingest commit
lose the head: its swap rides in the writer's next record.

1. **Ask.** Each replica asks each dataset's writer for a merge every 5 seconds
   (`TakeMerge` on the internal `PublisherService`), and runs up to four at a
   time, one for each six of its cores and at least one. An ask says how many
   bytes of files the instance can merge now, so that its merges together stay
   within the budget of one compaction pass, whether it can bake, so that it
   runs one handed-out bake at a time, and whether it merges
   [small files](#small-files-of-a-table-without-a-primary-key). It asks again
   after each merge that commits.
2. **Hand out.** The writer chooses inputs as for a merge of its own, or for its
   own [bake](#the-bake-on-another-instance) when one is due, claims
   them in memory, commits what it holds buffered, and then answers with the
   inputs, their files and deletion thresholds, the id of the merged snapshot,
   and the merge's *cutoff*: the
   newest delete it saw, below any delete still only in its memory.
3. **Merge.** The replica reads the head after the answer arrived, so its state
   holds every delete up to the cutoff that is still in the location. It merges
   the inputs only if it holds exactly the files named, and the newest delete the
   writer saw when that one is at or below the cutoff and can hide a row of theirs. The writer drops a delete
   from the location once no live file needs it, and can keep it in memory for
   longer. The replica uploads the outputs with create-only `PUT`s, and
   returns their names, sizes and statistics (`Publish` with `replace_files`).
   When every row was deleted it returns none, and the merge commits empty.
   It deletes nothing, since a merge whose answer was lost may have committed.
4. **Commit.** The writer takes only a merge it has on record, with the inputs and
   the cutoff it handed out. It holds the outputs against its orphan sweep, then
   checks them: each is in the store with its declared size and is too young for
   an earlier sweep to have taken, their rows add up to the rows the merge
   wrote, and the rows written and deleted add up to the rows the inputs'
   entries record. It swaps the snapshots under its buffered state with the
   cutoff as the output's threshold, and waits up to a second for a write's
   commit to carry the swap.

The guard is that every input is still live when the swap is applied; claims
only avoid duplicate work. Deletes committed after the cutoff stay in the
index and apply to the output when it is read. An input may have a threshold
above the cutoff when no delete is only in the writer's memory, since an insert
of a new key records no delete. Every later delete then has a higher sequence
than the inputs. The writer checks that again just before the swap, and drops
the merge if a delete surfaced between the cutoff and an input's threshold, as
it would hide rows the input was exempt from.

**A merge that does not come back.** A claim lasts one compaction interval, at
least 30 seconds, and the time to merge its bytes at 16 MiB/s, at most 20
minutes, well within the orphan sweep's age floor. Past it the writer merges
those snapshots itself, as it does a merge that no replica takes within one
interval, and one it refused. A late result still commits if the writer has not
merged its inputs yet, for up to 20 minutes more, when the writer drops its
record. The record is also lost with the writer: its successor hands
out anew and takes no merge the old writer handed out, whose files the orphan
sweep removes. A return the writer has no record of, or that comes while an
earlier one of the same merge commits, gets an error, not a refusal, since the
merge may have committed or may yet.

**Several at once.** A dataset has as many merges out as its snapshots allow, a
bake among them: a merge of any size goes out beside the others, to the same
instance or to another, as long as no two share an input. The rules that keep
the writer's own merges apart, one merge for each size and one pass budget for
all, protect the encoders and the memory of one process, so a merge that another
instance runs is outside them. They commit in any order, except that a bake
waits for the commits under way and holds back others until it has pruned. A
dataset has one bake out at a time, since every bake takes the oldest snapshots.
While merges that are out hold those, a due bake waits for them and no other
merge goes out. An instance without room for a due bake is given a merge of the
snapshots the bake does not need. After a merge that it did not get back to the
writer, an instance asks that writer for none of the dataset until the writer has
stopped waiting for it, and for at least 30 seconds, so one that cannot reach the
location does not take every merge. It pauses for 30 seconds when it cannot know
how long the writer waits, as after an ask that timed out.

Returned merges have places of their own in the writer's queue of commits, so
merges that wait for storage never keep a staged batch waiting.

#### Small files of a table without a primary key

Such a table has no protected snapshots: its appends add files to the current
snapshot, and its deletes name a file and its rows. The writer hands out merges
of those files by the same steps, with these differences:

- The writer picks as for a merge of its own and holds the names of the picked
  files, in memory. Merges that run at the same time, its own included, read
  different files.
- The replica applies the position deletes that the head it read holds on the
  files, and returns with the outputs how many rows of each file they hid.
- The swap is the record of the writer's own pass: one `ReplaceFiles` in the
  current snapshot, which retires the inputs and the deletes the merge applied.
  The outputs keep the inputs' sequence range. The writer commits it with writes
  held off, not in a write's commit, because a delete that loses to a merge does
  not plan again. With writes held off it checks that the deletes on the inputs
  are the ones the merge applied, in memory and in the catalog, and it holds
  writes off from that check until the record is written. A delete that came
  after the replica read drops the merge.
- A merge that lost an input or gained a delete, before the replica read or
  after, is answered as overtaken by another change, never as refused, so that the
  replica asks again at once. An expiry each hour would otherwise pause every
  replica.
- While other instances ask, the writer merges its own share the same way: it
  holds the files, merges without the compaction lock, and takes the lock shared
  for the commit. A pass that held the lock alone for its whole merge would keep
  every returned merge waiting. While none asks, that pass runs.
- Wherever it ran, a merge that wrote one file and dropped no row hands that file
  the partial aggregates the writer has cached for its inputs, as that pass does.
  Repeated aggregates on the writer then do not read the merged rows again.

A table whose layout only a whole rewrite keeps (`cayenne_cluster_by`, inferred
sort columns) or with a datalake tier merges its small files on the writer.

An instance says in its ask whether it merges such files. One of a build that
does not is handed none, and a writer of such a build ignores what the ask says
and answers with none.

Tables with a lookup or full-text index stay on the writer.

Model: `compaction-handout-protected`, `compaction-handout-protected-reached`, `compaction-handout-protected-no-input-guard`, `compaction-handout-protected-checks-committed`, `compaction-handout-protected-cutoff-ignores-memory`, `compaction-handout-protected-cutoff-at-landing`, `compaction-handout-protected-hands-out-above-cutoff`, `compaction-handout-protected-reads-older-head`; small files, where the writer's own share is one more worker: `compaction-handout`, `compaction-handout-reached`, `compaction-handout-work`, `compaction-handout-no-input-guard`, `compaction-handout-no-applied-deletes-guard`; the holds, the sweep and lost answers: `compaction-handout-keyed`, `compaction-handout-sweep-ignores-hold`, `compaction-handout-holds-retired-output`, `compaction-handout-delete-on-refusal`.

#### The bake on another instance

An object-native table links no file into a snapshot, so its bake is a merge of
the oldest protected snapshots, followed by a prune of the deletes that merge
applied from the writer's in-memory index. The other instance runs the merge, and
the writer prunes.

- **Hand out.** A bake that is due goes out before any other merge. The writer
  chooses it as it chooses its own: the oldest snapshots but the newest few, up to
  the pass budget, below any delete still only in its memory, and only when every
  other live snapshot has applied the deletes up to the *prefix*, the newest row
  in the inputs, or holds no row that old. The inputs also end before the first
  snapshot that another merge holds. The writer keeps the prefix in its record.
- **Commit.** As for any merge, but with the compaction lock held alone, as the
  writer holds it for a bake of its own: no merge of its own or another
  instance commits between the check below and the prune.
- **Prune.** The writer checks the live snapshots against the prefix again, with
  those of the time of the commit. If they pass, it prunes the deletes up to the
  lowest of the prefix, the merge's cutoff, the oldest datalake file and what the
  inline rows allow. If they do not, the merge stands and nothing is pruned.
- **Inline rows.** The other instance does not merge them, so the writer settles
  them (*A bake settles the inline rows before it prunes*) before it takes the
  compaction lock for the commit, as before a bake of its own. The settle can wait
  for writes, and other returned merges commit meanwhile. If it cannot settle them, the bake
  commits all the same and the prune stays below the oldest inline row.
- **When none comes back.** The writer leaves a due bake while an instance runs
  it, and otherwise for one interval, as for a merge. Then it bakes itself.
  After a bake that ran out of time or was not valid, the next is the writer's:
  it hands out none, and no merge of those snapshots, until it has tried, or has
  put its bake off because its writes are behind. A table without a periodic
  compactor tries again on a timer when a due bake did not start or failed. The
  writer does not leave a bake when the index is over its memory ceiling. An
  instance runs one bake at a time, its own included, and drops a handed-out
  merge that it cannot start by about when the writer takes it back.
- **When it does not fit in memory.** A bake that runs out of memory on the writer
  pauses the writer's bakes, so that its merges go on. The bake is not handed out
  during the pause either: a claim would keep the merges off its snapshots.

The model needs no run of its own for this: it hands out any two snapshots, and
its prune can come at any step, right after a bake's swap included.

### Lost races

A loser reads the winners and checks its guards and footprint against theirs
(decision C1). If nothing intersects, it takes the new head with the same
actions. This is safe because actions never carry values computed from what was
read: derived pointers are assigned at application, and every read dependency is
a declared guard or read footprint. `seq`s, stamped while buffering, are the
exception. Outcomes fall in four classes, as in Lance's transaction model:
**compatible** (retry unchanged), **rebasable** (transform the actions to apply
after the winner), **retryable** (re-plan) and **incompatible** (report the
conflict).

A position delete always has a higher `seq` than its target file, because the
target committed earlier:

| mine \\ theirs | append | keyed write | maintenance (replacing files) | position delete |
|---|---|---|---|---|
| append | commute | commute | commute | commute |
| keyed write | commute | blind upserts: commute (the later commit's `seq`s win); a write whose form depended on a read: retryable | commute (outputs inherit input sequences) | commute |
| maintenance | commute | commute | conflict iff inputs intersect | retryable: the applied-deletes guard refuses me and I re-plan; later rebasable (remap its positions onto my outputs) |
| position delete | commute | commute | retryable: the live-target check refuses me and I am planned again; later rebasable (remap onto its outputs) | commute |

A position delete that leaves no row in a file takes the file out of the
snapshot in the same record instead of writing a vector for it. Against
maintenance that read that file it is retryable, not rebasable: there are no
positions to remap, so the maintenance re-plans without the file. Until a
removal names only the files it takes out, its record restates the files it
keeps, read from the manifest, so it is never replayed unchanged after a lost
race: the delete fails and the table reloads from the head.

**Remapping a position delete.** A position delete that loses to a compaction
follows the compaction's row mapping from (input file, position) to the same
row's output position, keeping its `seq`. If the mapping shows an earlier
accepted delete removed the row, the delete is done. A missing or expired mapping
is a conflict, never a silent success. If the delete commits first, the
compaction applies it or re-plans. Compactions keep mappings while any position
delete planned before them can still retry.

A compaction committed in place takes the retryable class today, both ways
([Compaction in place](#compaction-in-place)).

Model: `position-delete*`, `replace-in-place*`.

### Concurrent ingest writers

**Key footprints** (decision C3), checked cheapest first: PK hash buckets, when
writers are assigned them; per-file min/max of each key column; and the commit's
keys as sorted 64-bit digests, compared by one linear merge, O(n + m). Small
digest lists ride in the record; larger ones are an object counted against the
head budget only by reference. Any uncertainty is a conflict, and a digest
collision can only report a false conflict. Appenders' key ranges rarely
overlap, so min/max decides the metric-appender case. Overlapping keys are
resolved by abort and re-plan, or key-range ownership with a lease per range
(decision C4).

**Read-dependent writes are serializable** (decision C7). `UPDATE … WHERE`,
`DELETE … WHERE`, `INSERT … ON CONFLICT`, `INSERT … SELECT` from a dataset it
writes, and every `BEGIN … COMMIT` are read-dependent; change-feed upserts,
deletes and appends are blind. The guarantee (I12): **the state at every commit
equals running the accepted writes one at a time in commit order.**

- **Read footprint:** the keys a write looked up, absent ones included, and the
  predicate of each scan that is not a key lookup, aggregates included. Every
  record publishes every key it inserts, replaces or deletes, including deletes
  that add no rows.
- **Validation** against every record committed after the write's snapshot, not
  only the newest. A record conflicts if it wrote a key the write wrote or looked
  up, or changed a row that matches a predicate before or after the change (the
  before image from the write's snapshot, the after image from the winner's added
  rows).
- **Retry and re-plan.** No conflict: keep snapshot, actions and footprint and
  retry under the `seq` rule. A conflict: discard the actions and re-run the
  statement on the new head, up to a bounded number of attempts. Implemented
  so far for an UPDATE of a dataset without an upsert key, which treats any
  change to its table as a conflict (`apply_update` in
  `crates/cayenne/src/provider/update_exec.rs`; see *An UPDATE commits once*).
- **A transaction validates as one unit.** `BEGIN` fixes one snapshot, each
  statement reads it plus the transaction's earlier writes, and `COMMIT`
  publishes one record whose footprint is the union over every statement,
  intermediate writes included. Any conflict re-runs the whole transaction.

Rows a winner changed that match no predicate never conflict, so unrelated
ingestion causes no conflicts. A predicate that cannot be evaluated at
validation, such as a non-deterministic function, conflicts with any change to
the table. A single ingest writer needs none of this: it holds the table write
lock, and maintenance changes no row a predicate can see (unverified, code
inspection only). It extends the transaction OCC in `provider/transaction.rs` to
single statements, replacing its rule that a scan without a key predicate
conflicts with any commit to the table. Until then, any commit to a table the
write read is a conflict.

Model: `read-rule2*`, `read-widened-*`, `read-delivery-*`, `read-same-key*`, `read-progress*`, `read-transaction-*`.

**Partitioned CDC handoff.** When keys move between source partitions (a shard
split, a repartition), the new owner writes a moved key only after the old owner
has committed everything before the source's handoff point (parent shard closed,
partition drained). A handoff action records that point.

**Several writers on one head.** The protocol is optimistic, for mostly
non-conflicting writes. The CAS serializes writers, and any writer may seal a
final batch. A lost race costs one GET and a retry CAS; the window holds the
records to check. At a 2 s cadence and about 50 ms per conditional write, about
10% of commits race with 4 writers and about 40% with 20. A race between
independent writers costs a retry, not an abort, but only with randomized backoff
and group commit. A prototype measured 6.0–6.1 and 11.8–12.6 requests per commit
with 2 and 4 writers appending back to back, and without backoff some writers
starved: up to 207 attempts for one commit, and commit P99 of 2.5–7.6 s at 4
writers. Concurrent writers therefore need randomized backoff and group commit,
or route a dataset's commits through one committer. Footprints count against
the head budget.

```mermaid
flowchart LR
    W["writers<br/>appenders (log ingest)<br/>CDC writer per source partition"]
    M["maintenance node"]
    Q["readers on any node"]

    subgraph DEST["location"]
        L["leases<br/>one per source partition: CDC writers<br/>one per file set: maintenance"]
        DF["data/&lt;table_id&gt;/… Vortex + deletion files<br/>objects/…"]
        LOG["head + wal/…<br/>… │ 41 │ 42 │ 43 │ …"]
        CK["checkpoints/…"]
    end

    W -.->|"W0 · CDC writers: hold source-partition lease"| L
    W -->|"W1 · data files + objects"| DF
    W -->|"W2 · head CAS: added files or keyed writes + footprint"| LOG
    M -.->|"M1 · lease a file set"| L
    M -->|"M2 · write compacted outputs"| DF
    M -->|"M3 · head CAS: replace files, guarded by inputs live"| LOG
    Q -->|"R1 · checkpoint"| CK
    Q -->|"R2 · head and batches"| LOG
    Q -->|"R3 · scan files"| DF
```

*Diagram 5: Concurrent writers. Maintenance nodes and, with concurrent ingest, several writers commit to one dataset head; each commit carries the footprint that proves its independence. Edge numbers give each actor's order (W = writer, M = maintenance, R = reader). Leases come first, then files and objects, then the record.*

### Lost races and `seq` order

Decision C6, open until measured. A writer that loses to independent winners
holds buffered `seq`s below theirs in shared tables, and the per-table rule must
still hold. (A conflicting race re-plans instead.) Two options:

**(a) Shift the buffer.** In each table the winner touched, move every `seq` in
the window up by one amount, to start above the winner's highest. A uniform
shift keeps the window's order; no shift, or a non-uniform renumbering, breaks
I9. Stamping does not change. The shift touches:

| Structure | How it holds `seq` | Shift cost |
|---|---|---|
| Mem-tier segments (`provider/mem_tier.rs`) | One `delete_sequence` and one `data_sequence` per segment | O(segments in the window), O(1) each |
| PK keyset OCC stamps (`provider/pk_index.rs`) | Per key, a monotonic max | Re-record the window's keys at the higher value |
| Deletion index (`provider/deletion_index.rs`) | Per key, `{delete_seq, insert_seq}`, active tier and frozen runs | Re-insert the window's tombstones at the higher values into the active tier |
| File and deletion-vector metadata | Per file | Free: the record is re-encoded for the retry |

The window is one commit interval of the writer's mutations, about 2 s. Buffered
writes are locally queryable, so the shift must be atomic with respect to local
reads, as the mem-tier's publish lock makes a burst's stamps.

**(b) Coalesce eagerly and stamp at commit.** The window keeps the set of keys it
affected and the rows it inserted, one per key; a key affected but not inserted
is deleted. Local reads put the window on top of committed state: a committed row
is hidden if its key is affected, and the window's rows are added. That needs no
`seq` and matches the outcome, since a commit after a lost race lands after the
winners. Final `seq`s are stamped once, into the PK keyset and deletion index,
when the commit succeeds. Appends need no coalescing; position deletes are kept
as hidden positions, remapped if a compaction rewrites their files. It changes
the mem-tier's apply path and may shrink the tier for hot keys (not measured).

Either is independent of publishing at commit. What decides it: shift time at
P99 and P99.9 for 10k, 100k and 1M-key windows against a retry's GET plus CAS
(about 50–200 ms on S3 Standard). Choose the shift unless it is a material
fraction of that, then eager coalescing
(`crates/cayenne/src/provider/seq_shift_bench.rs` measures the shift).

Model: `seq-order*`, `seq-order-no-shift`, `seq-order-non-uniform`, `read-rule2-stamp-at-commit`.

## Future: multi-region

Replicating data, and the state one way, works with a single writer
([Versioned buckets and replication](#versioned-buckets-and-replication)).

- **Regional readers of replicated data** confirm the source head and read files
  from the nearest replica. Retention is unchanged. A file missing from both is
  an error.
- **Regional readers of one-way replicated state.** The writer records the
  state location's address in `_spice/format.json`. At startup, an instance
  whose configured address differs from the recorded one opens the location
  as a read replica. A location without a recorded address opens normally,
  and the writer fills in the address. Replication must deliver the format
  file with its recorded address before the replica starts. The replica uses only
  the copy and does not connect to the datasets' sources. It creates or
  deletes nothing, takes no lease, and runs no recovery or collector.
  A replica opens a dataset's log on its first lookup. A dataset whose head
  has not arrived stays unready while other datasets open, and so does one whose
  head has arrived without the writer's record of a completed initial load
  (`spice_sys_initial_load`), which the writer commits to the dataset's log
  after the load. A copy holds no
  cold-tier files because the writer refuses `cayenne_datalake_location` with
  a state location.
- **Read and served positions.** The read position is the newest commit whose
  log records the replica has read. The served position is the state queries
  use. On each poll the follower reads up to the newest available commit,
  stops at a missing log object and retries it, and ignores lower heads.
  When it has no target, it selects the newest read commit ahead of the served
  position. Queries keep using the served state while the target waits.
  The follower checks the target's whole state because it can skip commits.
  The check includes data files, deletion vectors, index runs, and metadata
  blobs stored by digest or under the table's directory. Inline payloads
  arrive with their records. The follower serves the target when its objects
  are present and selects the newest read commit if one is still ahead.
  A target is never given up: the follower waits for it however long its
  objects take, and a long wait only logs the warning described under lag.
  It checks presence on every poll during the first minute of a wait and at
  most once every 10 seconds after that, and can serve the target on any poll
  once its objects are confirmed.
  On cold open or after the log floor passes the served position, the follower
  loads the checkpoint and the records after it, and retries while a listed
  log object is missing. A later record can retire a checkpoint file that the
  writer has already deleted.
  A target chosen before the floor moved is kept. Otherwise the newest read
  commit in that window becomes the target and is served as soon as its whole
  state is present. Until then the dataset stays unready at cold open, and
  queries keep the old state after the floor passes the served position.
  A dataset that commits more often than the copy's delay can trail by up to
  about twice that delay. A replica that starts while the newest version is
  still arriving stays unready until it can serve its target, and a complete
  commit behind an incomplete target waits until that target is served.
  A target with an object that never arrives, because the writer deleted it
  before it was copied, is never served: the replica keeps its served state,
  warns, and reports growing lag until it restarts and selects the newest
  commit.
- **Replica lag.** For every replica, `dataset_acceleration_replica_lag_ms`
  reports the time since the writer committed the oldest read commit that is
  waiting to be served. When a commit becomes served, the gauge holds its
  commit-to-serve delay until another version starts waiting. A switch that
  serves several commits holds the delay of the newest, the version it
  serves. The gauge starts
  at zero. For legacy records without a commit time, waiting lag uses the head's
  publication time. Only recorded commit times contribute to the settled delay.
  A newer head that arrives before its log record counts as a waiting version,
  so lag grows from its publication time if no newer commit has been read and
  the same 15-minute warning applies. Lag keeps growing if following fails
  while a version is waiting. On a replicated copy, when the head cannot be
  read and no version is waiting, lag grows from the first failed read until a
  read succeeds. The follower logs one warning per error streak.
  It also warns once when the target's commit is 15 minutes old and objects
  are still missing, and can warn again after the served position advances.
- **Retention.** The writer can delete a replaced file after T, and replicated
  deletes can reach a copy that still serves a state using that file. The
  follower checks each object once and remembers it, so an adopted state can
  hold a file that a replicated delete hid after the check: one carried
  forward from the served state, or one of the target found present while
  the target waited for the rest. A query that finds a missing
  file fails with the same error as any instance, without returning partial rows.
  From query start, protection lasts for the writer's retention minus the
  copy's lag, if positive. A query that pins an old state can outlive its
  files even if the follower catches up within T. An older head version
  shown last can hide unread final commits until the writer commits again.
- **Reclaiming the replica.** The source collector deletes from the source.
  Delete-marker replication removes the corresponding object from the copy,
  without a replica collector or a source check by the reader.
- **Writers in several regions** over disjoint keys use one bucket and pay
  cross-region latency; overlapping keys need key ownership; one atomic commit
  across regions is out of scope.

Model: `replicated-copy` checks the background follower, read-only access,
rows or an error, and catch-up when the final head remains visible or was read.
The `replicated-copy-retired-tail` run checks the same rule when the checkpoint
contains a deleted file and a later record leaves a complete state. Both runs
reach a target that waits for an object a replicated delete has hidden, the
one case catch-up excludes.
The controls test the object checks, monotonic serving, and missing reads
(model: `replicated-copy-no-frontier`, `replicated-copy-adopt-lower`,
`replicated-copy-missing-as-empty`, `replicated-copy-unchecked-checkpoint`).
The limits on all-object presence at adoption and catch-up after mere delivery
have counterexamples (model: `replicated-copy-adoption-all-present`,
`replicated-copy-every-final-head`).

## Open decisions

The direction document links here; this is the one list.

| Decision | What decides it |
|---|---|
| Concurrent keyed writers on one dataset: keyed batches staged, each source partition in one stager, with the publisher verifying the key independence of the batches it commits together (see [Partitioned datasets](#partitioned-datasets)) | A use case where one publisher committing keyless staged batches and one keyed writer per dataset is too slow, then a design for the independence check with its protocol model |
| What replaces per-dataset `mode: memory` (preferred: nothing; Cayenne holds a small table in memory) | Small tables against `mode: memory` on the same data and hardware (load time, resident memory, query P99 and P99.9), then [#16979](https://github.com/spiceai/spiceai/issues/16979) |
| Checkpoint pages loaded on demand: whether pages keep each collection in key order so a reader fetches only what it uses (decision S1) | Open time and bytes fetched at open, as file counts grow |
| Whether sealed rows move from inline records to data files (about 11 MB of log per minute at 2,000 rows/s inline, against 2.2 MB with a 7× slower reopen as files) | Log bytes per minute under CDC |
| One durable local store for data and the metastore: its flush tier, a shared directory flush per commit, and whether its flushes survive a power loss | Commit latency at P99 and P99.9 on macOS and Linux; a power-loss promise only with a production local mode |
| An S3 Express directory bucket as the location | Request cost, latency and prefix count on real S3 Express ([#16135](https://github.com/spiceai/spiceai/issues/16135)) |
| Decision C6: shift the buffer or stamp at commit | Shift time at P99 and P99.9 against a retry ([Lost races and `seq` order](#lost-races-and-seq-order)) |
| Small-file format: Vortex only, or also Arrow IPC | The full ingest-and-query workload, counting replicas and compaction debt |
| An exact-key PK index on by default for caching datasets | The caching workload of [Small writes](#small-writes); a behavior change, so an Enhancement |
| Versioned buckets: GC removes noncurrent versions by version id once replicated (preferred), or the docs require a lifecycle rule | Design review |
| The backfill rule alongside live CDC | Specification, before parallel loaders exist |
| One snapshot for a cluster query that reads a dataset's partitions from several executors (#17904) | Specified as a snapshot token the scheduler chooses from the head; implementation follows |
| Source-version ordering (deferred, decision C4) | A use case: backfill alongside CDC, unpartitioned latest-state ingest, active-active upstreams |
| Atomic CDC transactions across datasets: two-phase commit per checkpoint, an exclusive-writer roll-forward fast path (two head writes, no decision object), or one log for the datasets a CDC stream feeds (atomic reads too, at the cost of sharing one head's throughput) | Needed only once CDC transactions across tables are supported; the fast path, single-writer and per-partition, is verified in the model under its preconditions (model: `intent-roll-forward*`, `intent-roll-forward-partitioned*`) |
| Multi-region readers of replicated data: whether replicated objects keep their ETags under every encryption mode, or the head carries its commit number for the source check | Measurement per mode |
| Storage tiers (decision D4): when data moves between tiers, the sweep of files outside the location, whether footprint digests count as data for residency, and the surface | A design for storage tiers, with its protocol model |
| Model coverage gaps | The model README's Limits |

## Considered

Approaches considered and not adopted. Rejected alternatives to the decisions
themselves are in the direction document.

1. **Shadowing the SQL catalog** with the native one and comparing them call by
   call: the two catalogs diverge internally, so the comparison is the wrong
   check. Checks that share no code with the native catalog take that role:
   Cayenne's suites run against it, model traces replay against the code,
   and spicescript variants compare answers with SQLite and the source.
2. **A shared flush per group of local writes:** a plain `fsync` per file,
   then one `F_FULLFSYNC` (macOS) or `syncfs` (Linux) before the head and another
   before the acknowledgement. A prototype built it and reverted it before any
   measurement. Its power-loss safety rests on one full flush also flushing other
   files' earlier writes from the drive cache, which nothing has shown, and no
   power-loss test was run (unverified, code inspection only).
3. **A per-write publication id in the head.** Not included: the head's bytes
   never repeat without it (model: `commits-etag-repeat`).
4. **A checkpoint inside a batch**, with that batch still listed and readers
   skipping its records at or below the checkpoint. Not proposed: it complicates
   the decoder. Moving the floor only to batch ends is a simplification, not a
   safety rule.
5. **FlatBuffers**, as SlateDB's manifest uses: zero-copy reads do not help a
   head decoded once per poll.
6. **Dense `seq`s, one per commit,** with an internal counter for coalescing.
   Not planned; no gain expected (code inspection only): files carry only
   per-file min/max `seq`, a mem-tier segment already carries one, and the
   allocator hands out blocks of 262,144 (`SEQ_RESERVE_BLOCK`). It would change
   the allocator and every stamping site. Option (b) of decision C6 is the
   closest step.
7. **Other `seq` schemes** beyond decision L4's: maintenance drawing a fresh
   `seq` (breaks the rule while the buffer holds lower ones; model:
   `seq-order-maintenance-draw`); packing a commit position and in-commit counter
   into the `i64` (a 2^20-per-commit limit, re-stamping after every commit);
   assigning `seq`s at `apply` from relative slots (PK keyset and deletion-index
   stamps rewritten after every commit); one shared counter object CASed per write
   (a round trip per write, one point of contention).
8. **Blocking maintenance on keys an unresolved `Prepare` reserves,** instead of
   the cutoff cap: it blocks compacting those files until the `Resolve`.
9. **Stamping a `Prepare`'s actions with fresh `seq`s at `Resolve`:** it moves
   buffered writes below them through the lost-race shift. The cap blocks no
   rewrite and re-stamps nothing.
10. **Iceberg's form for clearing deletes** (`use-starting-sequence-number`,
   `remove-dangling-deletes`): it changes the `seq` on compaction outputs, which
   Cayenne's visibility code reads.

## Appendix: invariants

The model, the deterministic simulation and the tests refer to these by number;
the model README maps each to its runs.

| # | Invariant |
|---|---|
| I1 | Each head version is followed by at most one accepted record, so each commit number is given to exactly one record. |
| I2 | Nothing is acknowledged (a source position, a SQL `COMMIT`) unless the record covering it is accepted. |
| I3 | No record from a lease generation older than the head's is accepted. |
| I4 | No object referenced by the current state or by an unresolved `Prepare` is deleted, and none that a state within the retention references. A referenced object that is missing is an error, never an empty result. |
| I5 | Resolution of an uncertain write never reports *accepted* for a rejected attempt or *rejected* for an accepted one; *unresolved* is always allowed. |
| I6 | A cross-dataset transaction is accepted in all participants or in none, and the state at each `(dataset, commit)` depends only on the records up to that commit. |
| I7 | A query that starts from a state confirmed current within the staleness bound S reads that state for at least the retention T minus S; after that it gets its rows or an error. |
| I8 | Replay is deterministic: applying the same records gives the same state, a commit number names exactly one state, and a checkpoint at commit n equals replaying the records up to n, derived collections such as the PK index included. |
| I9 | Per key within a table, visibility follows commit order: a later accepted write to a key wins, and a delete hides exactly the earlier versions of its keys. |
| I10 | A source position becomes durable only together with the state it covers. |
| I11 | A reader that meets an action it does not understand refuses the dataset; it never skips the action. |
| I12 | The state at every commit equals running the accepted writes one at a time in commit order, read-dependent writes included, and each key has at most one live row. |
| I13 | Every data file the committed state names exists in the store; a commit names only files whose upload has returned. |
| I14 | A reader sees only data files committed at its head version, and an upload whose commit was aborted or abandoned never becomes visible. An unknown outcome resolves all-or-nothing: either every file of the attempt is committed or none is. |
| I15 | A data file or deletion vector is deleted only after the record that removed it from the live set, and no earlier than T after the sweep observed that removal; never while a restore point holds the table's deletions; and a forgotten file leaves nothing behind. |
| I16 | A row the mem-tier's seal made durable is in exactly one durable place at every commit: the commit that registers a checkpoint's snapshot also clears the seal's shadow of the same rows, so no crash leaves a row both in the shadow and in the snapshot ([The in-memory tier's seal and checkpoint](#the-in-memory-tiers-seal-and-checkpoint)). |

### Data-files model

The `data-files*` runs of the protocol model
(`crates/cayenne-metastore-model/src/data_files.rs`) check I13 to I15:
committed files exist; a reader sees only committed files; an aborted or
abandoned upload is never visible; an unknown outcome resolves all-or-nothing;
a scan finds every file it needs; a restore point copies every file; and a
forgotten file leaves nothing behind. Each property has a negative control with
one safeguard removed, which the checker must reject.

- **Why retirement is per file.** With files shared between snapshots,
  retiring whole snapshots can delete a file a later snapshot carries;
  retiring exactly the files a record removes avoids that (model:
  `data-files-retire-3`, with the controls `data-files-retire-3-retires-carried`
  and `data-files-retire-whole-snapshot`).
- **The retention across instances.** A reader on another instance finds every
  file it needs within T − S (model: `data-files-retire-remote`,
  `data-files-retire-remote-3`, and the control
  `data-files-retire-remote-ignores-retention`).
- **Still to model**, each with a negative control: statistics that exist only
  for live or retired files; and dataset drop and the deletion-vector sweep.
- **I16** is checked by engine tests and a spicescript scenario, not by the
  model. The mem-tier model's "recovered reads match the source" catches a row
  in both the shadow and a snapshot only while that row is visible: once a later
  delete hides both copies, the reads still match. The model always commits the
  shadow clear with the snapshot, and checking I16 itself needs a property over
  the durable copies, with a control that separates the two
  ([The in-memory tier's seal and checkpoint](#the-in-memory-tiers-seal-and-checkpoint)).

## Appendix: the store contract

Everything the design assumes about a store, numbered so that tests and review
can cite them. Each requirement needs a conformance test, and a store wrapper
that breaks it (ignoring conditions, reissuing versions, delaying writes,
losing unsynced writes) must fail that test. Today `probe_conditional_writes`
checks C3 at open, and the head log's suites cover the rest in part; a
conformance suite with a test and a negative control per requirement is not
built yet.

| # | The store must | Why | Tested by |
|---|---|---|---|
| C1 | Accept exactly one of concurrent creates of one name and keep the first bytes. | Immutable objects never change; sealers race safely | Many clients create one name at once, over many rounds: one succeeds, the rest conflict, and a read returns the winner's bytes |
| C2 | Apply a write conditioned on version V only while the object is at V, accept exactly one of concurrent writes on V, and return the new version | The head CAS is the commit point | Concurrent CASes on one version, over many rounds: one winner each; a stale CAS is refused; the returned version conditions the next CAS |
| C3 | Enforce conditions, not accept and ignore them | Otherwise commits are lost silently | `probe_conditional_writes` at open, and a store wrapper that drops conditions must fail C1 and C2 |
| C4 | Never reissue a version for different bytes | A delayed CAS conditioned on V must fail once the head has moved | Rewrite an object with different bytes, then CAS on the first version: refused |
| C5 | Evaluate a delayed or retried conditional write against the version at the time it applies | A lost response leaves a write in flight | A proxy holds a CAS while a competing write lands, then releases it: refused |
| C6 | Return a write, or a later one, to every GET once the write has succeeded | A missing referenced object is an error, never an empty result | After each successful write, a second client's GET returns it or a later version |
| C7 | Answer `If-None-Match` with the current version with 304, and with an older one with the body | One-request polls | Conditional GETs with the current and an older version |
| C8 | Set `LastModified` from the store's clock, with skew between its servers within the margin | GC compares the head's and an object's ages on the store's clock | Writes in sequence from several clients: `LastModified` never goes back by more than the margin |
| C9 | For a local directory: keep every write whose call returned through a crash | Acknowledged state survives a restart | A process-kill suite: kill between operations, reopen, and every returned write is present |

GC needs nothing from LIST beyond eventual completeness: an object a LIST misses
is a leak a later sweep collects.
