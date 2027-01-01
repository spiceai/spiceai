# Cayenne object-native metastore

Status: **draft design for discussion.** This document states the direction:
the product problem, the three scopes of the design, and the key decisions with their
alternatives. It is not a specification. The
[technical design](object-native-metastore-technical.md) holds the stored
objects, the components and the protocol details. The
[protocol model](../../crates/cayenne-metastore-model/README.md) holds the
model checks, cited here by run name; any cited run can be stepped through in the
[Stateright Explorer](../../crates/cayenne-metastore-model/README.md#exploring-runs-in-the-stateright-explorer)
with `cayenne-metastore-model serve <run>`.
[Enhancement #16979](https://github.com/spiceai/spiceai/issues/16979) holds the
user-facing surface, the rollout and its status. All of them evolve together as implementation proceeds and unknowns are worked out.

---

# What and why

## The product problem

Every Cayenne acceleration depends on a metastore. Today that is an embedded
SQLite database holding every table's snapshot pointers, file manifests,
deletion state, statistics and the small-write tier. That choice shapes what
Spice can offer:

- **State is tied to one machine.** The catalog lives on an instance's disk.
  A replacement instance cannot pick up where the old one left off, and nodes
  cannot share an acceleration without exporting and importing metastore
  slices.
- **One writer.** SQLite serializes every write in a process, and nothing lets
  a second instance write the same table. Ingest from many instances,
  per-partition CDC and distributed maintenance are out of reach.
- **More to choose and operate.** Users meet modes, metastore backends and
  SQLite failure modes (busy timeouts, WAL growth, freelist vacuum), none of
  which describe what they want.

## What we are building

**One metastore for Spice and Cayenne that is native to object storage** and
runs unchanged on a local directory.

- **One storage decision.** The user chooses where durable state lives (`runtime.state.location`): a bucket, a local directory, or
  `mem://` for tests. There is no metastore choice, no tuning knob, and no
  external coordination service or database.
- **Durability is the destination's.** With an object store, acknowledged
  state survives losing any instance and its disk, and any instance can
  recover or read it. A local directory is the local and on-prem path: it
  needs no object store or credentials and runs the same code path as a
  bucket. It is for development, testing and getting started: its state
  survives a process crash or kill, with no promise for an OS crash, a power
  loss or the loss of the disk.
- **Local OpenTelemetry ingest.** A local writer can acknowledge append-only
  telemetry once its local ingest log has synced and the rows are readable.
  It commits those rows and their source position together. On restart it
  replays the suffix beyond that position before reporting ready. The
  [ingest log protocol](object-native-metastore-technical.md#local-ingest-log)
  describes recovery and the feature check for older readers.
- **The data moves too.** Today a file-mode dataset keeps its Vortex and
  deletion files on the instance's disk, or in S3 Express where configured.
  Here every file a commit references is in the destination before the
  commit, and local disk becomes a cache. A commit that referenced one
  instance's disk could not be recovered without that disk. And because a file
  is invisible until a record references it, one conditional write of the
  record commits both; no commit spans local disk and the destination.
  Decisions D1 to D4 say how data files are written and found, and
  G1 reclaims them like every other object.
- **Every existing guarantee holds.** Guarded commits are atomic, and so are a
  write across a dataset's partitions, a transaction across tables, and a CDC
  source position with the state it covers, which commits in the same record.

**Scope.** This document covers data files only where the metastore depends on
them: a file is durable before a commit references it, the metastore records
where each file lives and which files are live, and files leave storage only by
rules the metastore can enforce (decisions D1 to D4 and G1).

### Consistency

- **Commits to one dataset are serializable.** One compare-and-swap (CAS) of
  the dataset's head orders every commit, and each commit's guards are checked
  against the exact state it follows.
- **Every read sees a consistent snapshot** of committed state, and a node's
  view only moves forward.
- **A replica's query sees every commit acknowledged at least S (the view
  lag) before it started, except while a lookup index load is in progress.**
  Loading the lookup index is part of switching to a new version. A bounded
  replica serves the previous version until the switch completes, even past S,
  and `dataset_acceleration_replica_lag_ms` reports the gap. The previous version
  keeps its original confirmation time. A run that fails to load or makes no
  progress for G leaves its files readable in full at the new version. With
  S = 0, a query waits for the switch to the version it confirmed after it
  arrived, even if a newer version is already loading.
  Bounding the switch by the freshness target is a possible follow-up.
  S is the dataset's scan view lag, the one a read-only `changes` dataset's
  writer reuses a view for
  (`CAYENNE_SCAN_VIEW_FRESHNESS_MS`; by default 1 s, or an eighth of the
  freshness goal the tuner runs toward when that is shorter), and it applies
  to every dataset a replica follows. A query normally serves a state confirmed
  by a conditional GET of the head sent at most S before the query arrived, or
  else sent after it arrived and shared with the
  queries around it. A write statement's reads always take the second path. A
  background refresh confirms the head every S/2 while the table is queried,
  so a queried table costs each replica about two head reads per S, however
  many queries it serves. A query with no such state whose GET has not
  returned within G (the head-read deadline, 10 s) of its send fails with an
  error rather than answer from a state it could not confirm, so while the
  destination is unreachable replicas without a confirmed head awaiting its
  index fail queries once their state is older than S (model: `reads-bounded`, a staleness
  bound of one tick, and `reads-linearizable`, S = 0). A query that runs past
  the retention T may find a file reclaimed and fails with an error, never
  other rows (model: `dataset-query-expiry*`).
- **On the node that writes, a catalog read waits for an unknown commit
  outcome.** While a dataset's log resolves a commit whose outcome is unknown,
  a read of its catalog state waits for the resolution, for up to a minute,
  rather than answer the state from before that commit: that state may lack a
  commit that landed, and a write that reads back whether its own commit
  landed would read that it did not and be retried, applying the commit twice.
  The wait sends nothing to the destination; a read still waiting after a
  minute fails with an error. A query of the table meanwhile answers the rows
  the table has published, which never include the commit whose outcome is
  unknown: the write publishes them once it has read back that its commit
  landed (model: `unknown-outcome-wait-2-exhaust`; a write that reads back the
  earlier state applies a landed batch twice:
  `unknown-outcome-stale-read-2-exhaust`).
- **Read-your-writes can be provided, and so can weaker levels.** A node that
  confirms the latest head before it serves sees every write acknowledged
  before the query started, wherever it was made; replicas do this with a zero
  view lag, and by default serve every write acknowledged at least the lag
  before the query, subject to the lookup index load above. The writing node
  serves its own state, including buffered
  writes, which are queryable before they commit, as today. So a read there
  can see a value that a crash, a fence or an unresolved commit then drops; that
  value was never acknowledged. The writer could serve only committed state
  too, by excluding its buffer or publishing at commit (decision L2). Levels
  that trade freshness for fewer head reads, such as a bounded delay on the
  scan view, are possible as well.

**Not goals of the current work:**

- **Linearizable reads on the writing node.** Its queries may include buffered
  writes (above). See [Future work](#future-work-not-planned).
- **Atomic reads across datasets.** Writes across datasets are atomic
  (decision L3), but a query sees each dataset at its own snapshot, as today,
  so it can see one dataset's side of a transaction before the other's. Decision
  L3 keeps a consistent read possible later.
- **Highly contended writes.** Writes are assumed mostly non-conflicting;
  heavy contention on shared keys needs a coordinated commit layer (Future
  work).
- **One atomic commit across regions**, and **source-version ordering** for
  overlapping keys (decision C4).
- **An interchange table format.** This is Cayenne's internal format.

## How it works

- **The head and its CAS.** Each dataset has one small mutable object, the
  head, carrying its newest commit records. A commit is a CAS of the head,
  which succeeds only if no one replaced it first. Success is acceptance, and
  only an accepted commit is acknowledged. Older records leave the head in
  immutable batches that the head lists.
- **The lease and the generation.** With a single writer, one instance at a
  time is a dataset's writer and holds its writer lease. Taking the lease raises the
  lease generation, which the head records, so a former writer's next commit
  fails. The lease decides who writes; the generation in the head makes a stale
  writer harmless. Maintenance beside the writer leases maintenance units, and
  concurrent writers lease source partitions, the same way, each fenced by a
  generation in the head.
- **Actions and immutable objects.** Records carry typed, file-level actions
  ("add these files", "replace these files with their compaction"). Data files
  and bulk content, such as file manifests and the primary-key (PK) index, are
  immutable objects that actions reference.
- **Lookup indexes follow the data commit.** An append or rewrite that builds a
  lookup-index run uploads its file before committing and records the run with
  the files it indexes. The first reader of that version can load the run as
  it follows the head. The model checks that registered run objects exist and
  the files covered by a data commit's run are live in that record (model:
  `index-runs`, `index-runs-register-before-files-live`). Read-back
  builds and runtime merges register their runs separately.
- **Full-text runs leave with their last readable file.** A full-text run
  covers the files of one commit and records which. One commit unregisters it
  and retires its object once none of those files is readable, and the
  retirement sweep deletes the object after the retention. A run key is
  never registered and retired at once. The model checks that a readable file
  always has a registered run, that a run is deleted only after its files,
  and that a scan's runs exist until its deadline (model: `full-text-runs`,
  `full-text-runs-retire-one-gone`, `full-text-runs-run-clock-first`,
  `full-text-runs-delete-before-reclaim`).
- **A text search reads its view's runs.** A native full-text search reads
  the runs and row counts its scan view captured with its files, never the
  catalog's later state, and stops at the view's read deadline as a scan
  does (model: `text-search-reads`, `text-search-reads-runs-at-read`,
  `text-search-reads-no-deadline`).
- **Acknowledgement points.** Writers buffer changes and commit only when
  something must be acknowledged: a CDC source position every ~2 s, a SQL
  `COMMIT`, or a freshness bound. Remote writes scale with acknowledgements,
  not ingest volume.
- **Readers and checkpoints.** A reader learns of new commits, and reads them,
  with one conditional read of the head. Incremental checkpoints bound the
  cost of opening a dataset and of recovery.

## How the design is checked

The commit, lease, recovery and GC rules are specified as a
[Stateright](https://github.com/stateright/stateright) model of the protocol
([protocol model](../../crates/cayenne-metastore-model/README.md)). It is a
finite abstraction, not the engine or a real object store. A run explores the
interleavings of writers, readers, maintenance, GC, crashes, takeovers and
lost or late store responses, exhaustively within a stated bound or by
sampling, and checks the design's properties on every state it reaches: no
change applied twice or acknowledged without a commit, no commit accepted from
a fenced writer, no read that returns rows other than a committed state's.
Each run is one of five kinds:

- **holds:** the properties hold, exhaustively within the bound, or on the
  sampled paths of a simulation run, which cannot show they hold everywhere;
- **rule-required:** a safeguard or assumption is removed and the run must
  find the named failure. This is what supports a claim that the design needs
  a rule;
- **rule-not-required:** a safeguard is removed and every property still
  holds, so the rule is not needed for safety in that graph;
- **stronger-property:** the run checks a property stronger than the design
  promises and must find a failure, which shows where the guarantee stops;
- **current-defect:** the run follows today's code rather than the design and
  reproduces a known defect.

**Checking the code against the model.** The model checks the design; trace
replay checks that the code follows it. A run writes its witnesses, its
counterexamples and seeded random walks as traces: sequences of model actions.
A replay test maps the actions to real operations (a commit, a lease
takeover, a checkpoint, a GC pass, a query, a restart, a file retirement) and
drives them through the real code: the head log, leases and data-file
retirement in `object_store_occ`, and the catalog, cross-dataset transactions,
schema changes, source positions and the mem tier in Cayenne. After every
action it checks the guarantees that harness covers; some harnesses also
compare the code's state with the model's at each step, and others only at the
end of a trace. Coverage differs by harness: some actions are counted or checked
against the model's state rather than driven, the stores are an in-memory one
and a durable local directory, and some harnesses put a fault-injecting store
in front that loses responses, delivers a request twice, holds reads and
offsets the store clock. Each harness's mapping is in its README
([head log](../../crates/object_store_occ/tests/traces/README.md),
[Cayenne](../../crates/cayenne/tests/traces/README.md)).

Replays also run the controls. A control's failing trace, the failure the
model finds once a safeguard is removed, replayed against the code must be
refused or must not reach that failure. The head-log replays also run each
control with the matching safeguard removed from the replay harness and require
the failure to appear, which shows those replays can fail.
`cayenne-metastore-model list replayed` names the replayed runs, and a test
keeps that list equal to the runs the trace files name. The replays run with
those crates' tests.

Replay has limits. Traces are files, regenerated by hand when the model
changes. A restart is simulated at the storage boundary (tasks cancelled,
handles dropped, state rebuilt from persisted bytes), not by killing the
process. And only the replayed runs check the code; every other run checks
only the design, so a rule the code does not replay is held by its other tests
and by review.

A statement here or in the
[technical design](object-native-metastore-technical.md) that rests on the
model names its runs, as `(model: <run>)`. `cayenne-metastore-model cite-check`
is a syntactic lint in CI: it fails when a cited run does not exist, or when a
paragraph claims model checking in one of the few phrases it recognizes and
cites no run. It cannot tell that an uncited sentence rests on the
model, so review still has to. The
trunk tests run every run twice a day; the merge queue runs none, so dispatch
`cayenne_object_native.yml` on a branch that changes the model. A change to the protocol updates this design and the model
together.

## Scopes

The design has three scopes, each removing the main limit the one before it
leaves. The single writer is built, behind a flag and for the placements
the technical design lists
([Placement and the data path](object-native-metastore-technical.md#placement-and-the-data-path));
the rest of its scope below is the target. Maintenance beside the writer and
concurrent writers are settled in direction; what is open waits on a
measurement or a model check, not a new design
([Open decisions](#open-decisions)). Delivery is tracked in
[#16979](https://github.com/spiceai/spiceai/issues/16979).

### Single writer

Enhancement [#16979](https://github.com/spiceai/spiceai/issues/16979) rolls the work out to users behind a flag,
`runtime.params.cayenne_vnext`, that the rollout removes.

**What:** every accelerated dataset's metastore and data files live in the
destination, for every deployment: a laptop, an on-prem server with a local
directory, a node on S3, GCS or Azure. One writer per dataset holds a lease;
any number of instances read.

**Why:** the metastore is what ties acceleration state to one machine. One
object-native implementation for every destination is the prerequisite for
everything else.

**What the user sees:** nothing new to configure. A restarted or replacement
instance pointed at the same bucket recovers the acceleration without a full
reload.

**What it removes:**

- SQLite as a metastore, with the metastore choice and its knobs, once the new
  path has proven its durability, re-bootstrap and operating behavior. The Turso
  metastore is already removed.
- A database inside every instance, with its locking, tuning and upkeep (busy
  timeouts, write queueing, checkpointing, vacuum).
- Copying acceleration state between instances, and the acceleration
  snapshots that do it: a replacement reads the destination directly.
- A metastore round trip on every write: writes commit once per
  acknowledgement point.
- The small-write tier inside the database, once its replacement is measured
  (decision S2).
- The staging directory, its write-ahead file and the copy of every written
  file (decision D1), and every listing of a dataset's files on writes,
  scans and maintenance (decision D2).
- A second code path for local data: local directories and buckets use one
  store interface (decision D3).

**Delivers, beyond the metastore itself:**

- **Standbys behind a lease.** Instances run the same Spicepod on one
  destination. The holder consumes the source and writes; the others
  serve queries from shared state and take over when the lease lapses.
  Fencing, durable resume (decision L5) and shared reads make this possible.
  It is required before the object-native metastore replaces SQLite, so two
  instances started on one destination by accident never both consume the
  source. Each source consumes only while holding the lease, acknowledges
  after the commit, and replays after takeover
  ([Instances sharing a location](object-native-metastore-technical.md#instances-sharing-a-location)).

**Limits it leaves:**

- **One writer per dataset** caps a dataset's ingest at what one node can
  decode, encode and commit.
- **Maintenance shares the writer's node.** Compaction and the bake (merging
  file groups) compete with ingest for its CPU and I/O.
- **Failover waits for the lease.** Safety never depends on lease timing,
  because the generation in the head fences the old writer. A standby waits for
  the holder's lease to lapse, so ingestion pauses for up to the lease duration
  while reads continue.

### Maintenance beside the writer

**What:** one ingest writer per dataset, while compaction, the bake and cold
promotion run on any node.

**Why:** maintenance competing with ingest is the single writer's sharpest
operational limit, and it needs much less than many writers do. Maintenance records only rewrite files and draw no
new sequence numbers (decision L4), so with one ingest writer they need no
key footprints and no answer to decision C6 (model: `remote-maintenance*`).

**Built:** the writer hands merges of protected snapshots to other instances and
commits what they return in its next commit, so those merges leave its CPU and
I/O without racing its commits.
*Details:* [Merges the writer hands out](object-native-metastore-technical.md#merges-the-writer-hands-out).

**Delivers:**

- **Maintenance on any node,** under leases over file sets, racing the writer
  on the head with guards (decisions C1, C2). A writer that loses to a
  compaction of other files retries on the new head.
**Limits it leaves:** one ingest writer per dataset, and read-dependent writes
stay on the writer.

### Concurrent writers

**What:** many writers commit to one dataset wherever their data is
independent, without the user declaring a layout.

**Delivers:** many appenders to one table (so SQS replicas share the work
instead of standing by); writers over disjoint key sets; one ordered CDC
writer per source partition; distributed query writes that commit once per
job; writers in several regions over disjoint keys, against one bucket; and
`UPDATE`/`DELETE … WHERE`, `INSERT … SELECT` and transactions from any
writer, serializable in commit order (decision C7). Without read validation
(decision C7), a read-dependent write re-plans whenever another commit wrote a
table it reads: safe, but it can report a conflict under heavy ingestion.

**Limits it leaves:**

- **One log per dataset caps its commit rate** at about `1 / (conditional-write
  latency)`: on the order of 20 per second on S3 Standard, hundreds on S3
  Express or a local disk. At a 2 s cadence, tens of writers per dataset
  approach it, and each lost race adds a read and a write.
- **Cross-region writers pay cross-region latency per commit** and depend on
  the bucket's home region.
- **Overlapping keys still need a resolution:** abort and retry, or key
  ownership.

### Future work (not planned)

None of these is scheduled. They are listed so the planned scopes keep
them possible.

- **Coordinated commits for contended keys:** a lease-elected committer
  batches writers' changes into single records, with no external service
  (Delta Lake's coordinated commits use a separate coordinator). Kept possible
  by decision C2.
- **Atomic reads across datasets** through a catalog frontier of mutually
  consistent `(dataset, commit)` vectors. Kept possible by decision L3.
- **Commit tokens and strict reads on the writer.** Commit numbers returned
  with acknowledgements could serve as read-your-writes tokens (decision L4): a
  replica that waits for the head to reach a token sees that write without a
  GET per query, but may miss later commits that completed before the query
  started (model: `reads-token-wait`). A strict read on the writing node
  excludes the buffer, or the dataset publishes at commit (decision L2).
- **A lookup of a transaction's outcome by id.** When a transaction across
  datasets ends with *outcome unknown*, the client checks its own data, which
  works whenever the transaction wrote something it can find. A blind update
  such as `balance = balance - 30` leaves nothing to check, and a retry may
  apply it twice. A lookup would answer from the decision object, which
  would then be kept for a retention window after the transaction's other
  records are removed. Whether it is a system table or an API is a surface
  decision for its Enhancement.
- **Tiered storage beneath the destination:** ephemeral disk, then persistent
  disk, then S3, acknowledged once data reaches the first object store tier.
  Kept possible by acknowledgement points (decision L2).

---

# Key decisions

Decisions are numbered within their topic: L for commits and the log, S for
dataset state, D for data files, G for garbage collection and C for
concurrency. A new decision takes the next number in its topic, so no other
decision is renumbered.

## Commits and the log

**L1. One conditional write commits: a CAS of the dataset's head.** The head
carries the newest commit records, so a CAS on its version both orders and
accepts a commit, and a stale writer's CAS fails. Guards are checked locally
against the exact version the CAS replaces, and acceptance is all-or-nothing.
A lost response resolves to *accepted*, *rejected* or *unresolved* by reading
the head, or by resending the identical CAS while the head is still at the
version it replaces; a failed resend is resolved again from the head. While
the head is unreadable, the writer retries the read, never the write. Older records move into immutable
batches the head lists. This extends the commit point of the existing
`object_store_occ` WAL so that a poll is one request and a cold open is two
dependent steps: the head, then the checkpoint root and batches in parallel.
Apache Iceberg commits the same way, and S3's conditional writes (2024) let
the object store itself coordinate.
*Details:* [The write path](object-native-metastore-technical.md#the-write-path).

- *Considered: a numbered log* (`log/<pos>` per commit, as in Delta Lake and
  SlateDB). Prototyped and timed. A create orders a commit
  without accepting it, so it needs a GC boundary checked after every create,
  no-op fill and fence records, about twice the reader requests per poll and
  slower cold opens. Rejected.
- *Considered: append to a log object.* Supported on S3 Express, Azure and GCS
  zonal buckets but not S3 Standard or most S3-compatible stores, and billed
  as a write everywhere. Rejected.

**L2. Commit when something must be acknowledged, not on every write.** Writes
accumulate in the mem-tier, Cayenne's existing in-memory write buffer, and
commit as one record at an *acknowledgement point*: a CDC position to
acknowledge (~2 s), a SQL `COMMIT`, a freshness bound, or a buffer size or age
bound. The acknowledgement is sent only after the commit succeeds; losing the
buffer loses only unacknowledged work, which the source replays. On a local
directory each write is flushed before it returns. Committing every CDC burst
would cost a dataset about 20 head writes per second; a 2 s cadence costs 0.5,
and 60 s one a minute. The single writer keeps today's local visibility:
buffered writes are queryable on the writing node once applied.

Local file-backed OpenTelemetry exports have a separate durability
boundary. The dataset syncs each export to its ingest log before
acknowledgement and keeps it until the table publishes its files and
checkpoint together. An export larger than a log record instead waits
for a single staged commit. A reader on the same directory combines that checkpoint with the
remaining records, including while the writer is down. This requires no
external checkpoint service and provides no protection against loss of
the directory. See the [ingest protocol](object-native-metastore-technical.md#local-ingest-log).

- *Option: publish at commit.* No read sees an uncommitted value, at the cost
  of up to one commit interval plus the CAS of freshness on the ingesting node
  (about 2 s plus 30–100 ms on S3 Standard). Independent of decision C6.
- *Alternative: a persistent disk-backed buffer.* Shorter replay after a
  crash, but not needed for correctness, and a second log format. Not
  planned; its general form is tiered storage (Future work).

**L3. A transaction domain per dataset.** One log per accelerated dataset, so a
commit across its partitions is one record. A small catalog log holds the
name registry. The rare transaction across datasets uses a create-if-absent
decision object, and its outcome becomes visible only through a `Resolve`
record in each dataset's log. Because each dataset's states are named by
commit number, a snapshot token can be a `(dataset, commit)` vector, so a
consistent cross-dataset read stays possible. This gives the most
concurrency maintenance beside the writer and concurrent writers can use.
*Details:* [Multi-table transactions across datasets](object-native-metastore-technical.md#multi-table-transactions-across-datasets).

- *Alternative: one head per catalog.* Cross-dataset transactions and reads
  become atomic, but one head takes about 20 commits per second on S3 Standard
  for the whole catalog (100 datasets at 2 s need 50), any second writer races
  on every commit, every poll downloads every dataset's records, and one lease
  owns the catalog. Rejected; adopting it later would be a migration.
- *Alternative: one log per transaction group.* Rejected: the groups need
  configuration or inference.
- *Alternative: one log per partition.* Rejected: fan-out writes and
  partitioned overwrites would need distributed transactions, table-wide state
  would have no home, readers would merge logs from day one, and concurrency
  would depend on declared layout.

**L4. Two numbers: commit numbers name states, `seq`s order mutations.** Every
accepted record, data or maintenance, gets the next commit number, which names
the state after it. Today the log uses it: batches and checkpoints are named by
it, readers poll from it, and an unknown outcome resolves to it. Snapshot and
read-your-writes tokens would use it too; none is built yet.
Cayenne's sequence numbers (`seq`s) stay as they are, drawn per write per
table while buffering. Within each table, every `seq` in a record is above
every `seq` in earlier records, so `seq` order is commit order and the single
writer changes no allocation or stamping code. Iceberg splits snapshot and data
sequence numbers the same way.
*Details:* [Commit numbers and sequence numbers](object-native-metastore-technical.md#commit-numbers-and-sequence-numbers).

- *Alternative: name states by `seq`.* Compaction and schema changes draw no
  `seq`, so two states and their checkpoints would share a name (the model
  finds both). Rejected.
- *Alternative: one `seq` rule per dataset.* It refuses correctly allocated
  records that span partitions, which have their own allocators (the model
  finds it); one allocator per dataset changes code per-table transactions
  depend on. Rejected.
- *Alternative: `seq` blocks reserved per writer.* `seq` order would diverge
  from commit order, and every cross-key comparison would be rewritten.
  Rejected.

**L5. Source positions commit with the state they cover.** CDC positions live
today in `spice_sys_*` sidecar tables, written separately from data. Here an
`AdvanceSourcePosition` action rides in the same record as its state, so a
replacement resumes without the old instance's disk. A backfill beside live
CDC adds one rule: a live change after the backfill's snapshot position wins.
*Details:* [Source positions and backfill](object-native-metastore-technical.md#source-positions-and-backfill).

**L6. Not SlateDB.** SlateDB is a well-built LSM on object storage with one
writer per database ("SlateDB ensures a single writer through a formally
verified manifest fencing protocol, but supports multiple readers",
[slatedb.io](https://slatedb.io/), read 2026-10-26), no published plan for
multiple writers, and no atomic commit across databases. Concurrent writers
would each need a database, breaking cross-partition commits and remote
maintenance, or a funnel process, an added service. It also does not fsync on
a local directory, and its compaction of a large mutable keyspace solves a problem
decision S1 avoids. Its fencing and GC primitives (`slatedb-txn-obj`) informed
the GC design.

## Dataset state

**S1. Bulk data out of the log; checkpoints chunked and incremental.** Records
carry small typed actions. The exception is the inline tier for small writes
(decision S2): its rows and deletes ride in records, and in the checkpoint,
until they are written to a file. Large values (schemas, table statistics, the PK index) are
immutable blobs under their table's directory, each written once under a name
unique to its upload; each reference carries the object's key and BLAKE3
digest, which checks its bytes. A blob is one of the table's files: the record
that drops its reference retires it, and GC reclaims it like a data file
(decision G1). Per-file statistics are part of each
file's entry, not objects of their own. Opening a dataset reads the latest
checkpoint plus the records after it. A checkpoint lists the state as
content-defined pages of about 16 KiB and uploads only the pages its floor's
checkpoint does not list, so it never needs history GC has removed. Pages
sorted by collection, with the PK index as one of them and loaded when first
needed, are an [open decision](object-native-metastore-technical.md#open-decisions).
*Details:* [What the state holds](object-native-metastore-technical.md#what-the-state-holds).

**S2. Small writes are buffered; the inline tier is retired once its
replacement is measured.** Today small writes are Arrow IPC rows inside
SQLite. Here they accumulate in the mem-tier and are written at the next
commit, so file count follows commit cadence, not write rate. A small commit
(a one-row `INSERT; COMMIT`, a CDC batch of a few KiB) carries its rows inline
in its record until the next checkpoint writes them as a level-0 file, so it
is one round trip. The SQL inline tier goes only once this meets the bar
measured against it, including a caching workload that depends on it today.
*Details:* [Small writes](object-native-metastore-technical.md#small-writes).

**S3. File-level actions before concurrent maintenance.** Records carry typed
actions, never SQL. Today's actions mirror the catalog they replace and are
scoped by snapshot (`AddFiles`, `RemoveFiles`, `AddDeleteFiles`,
`SetCurrentSnapshot`), which is enough for one writer. Maintenance beside the writer
needs file-level actions, such as replacing a compaction's input files with its
outputs, guarded by the inputs being live, so that compaction can run beside
other writers and conflict only with commits that touch its inputs. A
compaction commits this way: `ReplaceFiles` swaps its inputs for its outputs in
the current snapshot, appends commute with it, and it does not restate the
table's other files. It holds a table's writers for the commit alone, and on a
table with a primary key, whose deletes name keys rather than files, it holds
neither writers nor scans through its commit.
*Details:* [Compaction in place](object-native-metastore-technical.md#compaction-in-place).

## Data files

**D1. Staged writes are removed: data files are written once, at their final
keys, and the commit names them, in one record.** With the SQLite metastore, an
append or a keyed write puts its files in a staging folder with a write-ahead file, then copies
them into the snapshot folder. This decision removes the staging folder, the
write-ahead file, the copy and the recovery code that finishes an interrupted
move. Every write puts each data file and deletion vector at a unique key in
its table's folder, flat, not in a folder per snapshot. The record that names
the file is its commit, and a keyed write, such as an upsert or a CDC burst,
commits its files, the deletes that hide the rows it replaces, and its source
position in that one record. A crash leaves the whole write or none of it, so
recovery has nothing to finish. A retry after an unknown outcome writes new
keys, so no key is written twice. A compaction names only its inputs and
outputs, and a record that makes a new snapshot names the files it carries
unchanged, so snapshots share files. Delta Lake, Iceberg, Hudi, Lance, DuckLake
and SlateDB all write data files this way.
*Details:* [Writing at final keys](object-native-metastore-technical.md#writing-at-final-keys).

- *Alternative: a folder per snapshot,* as Cayenne keeps today. Rejected: it
  makes each compaction copy every file it does not rewrite, about one copy per
  file in the table, and the copies run one request at a time (a 128 MB copy
  measured P99 2.2 s on S3 Standard). Copied files lose their caches, and
  each copy's position deletes must be pointed at it. None of Iceberg, Delta Lake,
  DuckLake, Lance, Hudi or Paimon keeps a folder per version.
- *Alternative: keep staging and copying.* Correct, but each staged file adds a
  write-ahead file, a copy, two deletes and about eight sequential round trips,
  and keyed CDC waits for them before it acknowledges the source. Rejected.
- *Alternative: final keys with two commits for a keyed write.* A crash between
  the two leaves the deletes without their replacement rows, as a
  fault-injection test showed. Rejected.
- *Alternative: declare each key in the log before its upload,* as Hudi's
  markers do. It adds a head write to every write. Rejected: decision D2
  protects writes in flight without it.
- *Alternative: S3 Express `RenameObject`.* It moves no data, but only
  directory buckets have it, and nothing needs a rename once files are at
  their final keys. Rejected.
- *Alternative: staging on local disk only.* Two protocols to prove. Rejected.
- *Alternative: the writer's lease generation in each key,* so a sweep can
  recognize a fenced writer's upload without a clock. Not adopted: the lease
  already keeps such an upload out of every commit, and the orphan sweep
  reclaims it (decision D2).

**D2. The metastore is the only record of a dataset's live files; a listing
only finds garbage.** Scans, compaction's choice of inputs, sizing, and every
file list a write records take their files from committed state or from the
files the writer itself wrote. A manifest that cannot be read is an error,
never a reason to list. A listing treats "under the prefix" as "committed": with
files at their final keys, any path that lists would adopt a crashed or fenced
upload into committed state. Listing also costs requests on every write.
*Details:* [The live set is committed state](object-native-metastore-technical.md#the-live-set-is-committed-state).

- *Orphans.* An upload that no commit names is an orphan: it never becomes
  visible. One periodic sweep lists the dataset's data path and deletes an
  object only when no committed state names it, no write of this process holds
  it, and it is older than a floor of one hour on the store's clock: the
  head's `LastModified` against the object's own.
- *What protects a write in flight is the writer's record, not the floor.* The
  writer keeps, in its process, the keys it has written and not committed, and
  only the lease holder sweeps. The floor is a backstop.
- *Alternative: the manifest as a mirror of a listing,* rebuilt after each
  write. Rejected: the listing decides what is live.
- *Alternative: a floor alone,* as Delta Lake, Iceberg and Lance use. Rejected:
  an upload that stalls longer than any floor is deleted before its commit, the
  failure SlateDB documents.
- *Alternative: intent records in the log.* Rejected in decision D1.

**D3. One object-store interface for every data operation, with a store per
dataset.** Every read, write, copy, rename, delete and list of a data file goes
through an `ObjectStore`, for a local directory as for a bucket. Each dataset
has its own store, scoped to its data path and registered under a URL of its
own. A local directory is also given to the few host features that need a
filesystem path. Local data files are flushed as the metastore's local writes
are. One path removes a class of defects in which the object-store branch is
the one less tested, and the interface itself adds no measurable cost.
*Details:* [Storage: one store per dataset](object-native-metastore-technical.md#storage-one-store-per-dataset).

- *Alternative: the filesystem on local disk, a store on S3.* Two
  implementations of every write and lifecycle step. Rejected.
- *Alternative: one process-wide store router keyed by bucket or by
  `file://`.* A dataset in the same bucket as a source would share or replace
  the source's store, and replacing the session's `file://` store changes it
  for every other reader of local files. Rejected.
- *Alternative: no local directory on the handle.* A host feature would have
  to ask a store for free space or a folder to archive, which a bucket does not
  have. Rejected.

**D4. The table path in the metastore is the placement record, stored
relative to the location.** A dataset in the location records
`datasets/<folder>/data`, which is resolved against `runtime.state.location`
when it opens, so a copied or restored location stays self-contained. A restore
in place can change file ETags. After checking the restored files, use
`cayenne_integrity_checksums: false` to read them without the ETag check. A data
path outside the location is recorded as given and keeps working where it is;
it is never moved. Every table entry already holds its path, and a second field
could disagree with it.

**Where it is going: storage tiers.** Data will be able to move between
storage tiers, replacing today's datalake tier (see
[The datalake tier](#the-datalake-tier)). A file in another tier is not under
the location, so its entry records its full URL, as cold-tier files already do
(`ColdEntry.url`); files in the location stay relative.

- *Alternative: a location id on each file reference.* A second way to say
  where a file is, beside the URL a file in another tier records. Rejected.
- *Alternative: absolute URLs for files in the location.* A copy of the
  location at another URL would read the original's files. Rejected.

## Garbage collection

**G1. GC deletes removed objects, data files and deletion vectors included,
after a fixed retention, collects uploads that never committed by age on the
store's clock, and readers never write.**
A read returns the object it references or fails the query, so GC's timing
decides only which long queries can fail, never which rows a query returns.

- *Removed objects* are deleted a fixed retention T (one hour) after GC
  observes the removal. The log says what left, so no LIST is needed, as in
  Delta Lake and Iceberg. Log objects below the checkpoint are read only by
  opens and polls, so they keep a shorter retention (ten minutes), timed on the
  store's clock.
- *Pending removals are durable:* checkpoint roots carry them until the
  delete, and a takeover restarts their timers.
- *Readers write nothing.* A query normally starts from a head whose GET was
  sent at most max(S, G) earlier (the view lag, or the head-read deadline
  when it waits for a GET), so every object it needs survives at least
  T − max(S, G). While a switch loads lookup indexes, a bounded query may
  start from an older confirmation and a strict query may spend part of the
  retention window waiting for the switch. A query that outlives its files
  may fail with an error saying to rerun it. A read-only node needs only read access. A replica's scan
  stops before any read once T has passed on its own clock since its GET was
  sent, and reports any read error after that as having outlived its files; GC
  waits T plus a twelfth after first observing a removal, so a read meets a
  deleted file only past the reader's deadline, even on clocks whose rates
  differ, and then fails as outlived. The writer answers from its own state
  only while its gate, timed from the renewal's send, keeps any other instance
  from committing. That relies on the gate's clock running on while the writer
  is paused and at the other instances' rate within the gate's margin: the gate
  is timed on a clock that keeps counting through a host suspend and closes a
  twelfth of the lease duration early. A clock that stops during a suspend, or
  a rate difference beyond that margin, breaks it. Model: `retention-deadline`,
  `standby-reads*`.
- *Uploads that never committed* are collected by age on the store's clock.
  Every object has a fresh name: a commit number, an attempt id, a content hash
  or a write id, and with several writers also its owner, the leased unit that
  created it and that unit's generation. GC deletes an unreferenced upload once the head's
  `LastModified` is T_O (about a day) past the upload's. A writer references
  only objects live in its CAS base or its own never-published uploads, and
  refuses an upload once its base's store time is T_O minus a margin past the
  upload's, uploading again instead. So a commit landing after GC read the
  head would have refused the upload. No head move or recheck is needed for
  safety; GC's empty commit on an idle head only lets ages advance.
- *No clock is compared across machines.* Ages are differences of store
  timestamps; GC times removals on its own clock.
- *Versioned buckets and one-way replication* are supported.
  Data replicates in any direction. The state has one writable copy, because a
  conditional write is atomic only within one bucket; it may replicate one way,
  to a copy nothing writes, with no failover to it. On a versioned bucket, GC
  deletes without a version id so the delete marker replicates. Removing the
  noncurrent versions this leaves is not built; how is an open decision.
- T and T_O are internal constants. Data files need no T_O: the orphan sweep
  under the writer lease protects their uploads (decision D2). An upload that cannot commit within T_O is
  split across commits; if that binds, a `PREPARE_UPLOAD` record can protect it
  by reference until it commits or a `RELEASE_UPLOAD` drops it.

Model: `retention*`; with any rule removed, a committed state references a
deleted object or a query within the retention fails.
*Details:* [Garbage collection](object-native-metastore-technical.md#garbage-collection).

- *Alternative: leased reader pins,* as SlateDB's readers keep checkpoints
  alive. Rejected: a paused reader fails past its lease anyway, and pins cost
  every reader write access, renewals and a recheck. Delta Lake, Iceberg and
  Hudi protect readers with a retention bound, and none has readers register.
- *Alternative: object generations* that GC lists only once no live writer uses
  them. Rejected: it avoids listing the whole prefix, but needs generation closes across nodes, an interlock, an
  admission guard for reused addresses and repeated sweeps.
- *Alternative: the writer ages uploads on its own clock, and GC waits for the
  head to move and rechecks.* Rejected: a store clock running ahead lets GC
  delete an upload the writer thinks young.
- *Alternative: GC times candidates from the first LIST that saw them.*
  Rejected: GC would remember listings, and a restart restarts every wait.

**Data files and deletion vectors follow the same rule.**

- *A record that removes a file retires it.* `RemoveFiles`, `ReplaceFiles`,
  `RemoveDeleteFiles` and `ClearDeleteFiles` name exactly the files that leave
  the live set, and checkpoint roots carry them as retired until they are
  deleted. A file that a compaction carries is never removed, so files shared
  between snapshots need no extra rule, as in Delta Lake, DuckLake and Iceberg.
- *A retired file is deleted T after the sweep observes its removal,* by name,
  never by a listing or a prefix, and one record then forgets it. Its own
  retired entry does not block the delete; a live or prepared entry that names
  the key does. The timer is in memory: a restart restarts it from the retired
  set, which only delays a delete. A known limitation of the first version: a
  writer that restarts more often than T never reaches T, so its retired files
  are not deleted until it stays up for T. A durable removal time is deferred.
- *Every instance polls its heads,* so a query on any instance, the writer's or
  another's, reads its files for at least T − max(S, G).
- *A retired file leaves an instance's caches before its delete,* once every
  scan that listed its files from a state before the commit that retired it
  has ended, whatever snapshot the scan reads: a compaction committed in place
  retires files from a snapshot that stays current. Deletion at T is unchanged.
- *Orphans* follow decision D2, not T_O.
- *Why about an hour.* Delta Lake keeps removed files for 7 days and Iceberg
  keeps snapshots for 5 days by default, because both serve time travel. Here
  no query reads an old snapshot on purpose, and a restore point holds the
  deletes it needs. The cost is about T × the bytes retired per hour: a 10 GB
  table refreshed in full every 5 minutes keeps about 120 GB more (arithmetic,
  not measured).
- *Alternative: local pins and a short grace only.* Rejected: it protects only
  scans on the writing instance, so a query on another instance, such as the
  old one during a rolling restart, could lose its files at once.

*Details:* [Data files: retirement and orphans](object-native-metastore-technical.md#data-files-retirement-and-orphans).

## Concurrency

Decisions C1 and C2 are what maintenance beside the writer needs; C3 to C7
come with concurrent writers.
*Details:* [Concurrent writers](object-native-metastore-technical.md#concurrent-writers).

**C1. A writer that loses a race retries if the winners did not touch what it
depends on.** It checks its guards and footprint against the winners, with
four classes: compatible (retry unchanged), rebasable (transform the actions,
such as remapping a position delete onto a compaction's outputs), retryable
(re-plan) or incompatible (return the conflict). This is safe because actions
never carry values computed from what was read.

**C2. Leases coordinate work; guards guarantee correctness.** CDC writers hold
one lease per source partition, and maintenance nodes lease a deterministic
unit. A lost lease or a racing node fails its guard and wastes work; it cannot
corrupt state. A lease turnover is a head commit, because the unit's
generation is in the dataset's state, so a plan from an older generation loses
its CAS. A retry checks the unit's generation in the head it lost to before
rebasing, and an expired unit re-plans. Model: `remote-maintenance*`.

**C3. Commits publish key footprints,** checked cheapest first: PK hash buckets
and per-file min/max, then the keys as sorted 64-bit digests compared by one
linear merge. A digest collision can only report a false conflict. Bloom
filters are not used: at 1% per key, a 1,000-key commit almost always matches,
so they decide only small commits and the digests are needed anyway.

**C4. Overlapping keys are resolved by the writers:** abort-and-re-plan or
key-range ownership. Disjoint writers need neither. Source-version ordering is
deferred until a concrete use case justifies its semantics and surface.

**C5. Distributed execution writes by source partition, not table partition.**
A distributed query commits once with every successful task's output;
distributed ingest gives each executor source partitions, as an independent
writer. The intended form of that writer is a stager: each source partition
lands in one stager at a time, which stages its batches for the dataset's one
publisher, and the publisher commits batches together only once it has verified
their key independence (disjoint key footprints, or disjoint partition keys
when the primary key determines the partition key). Not built.
*Details:* [Partitioned datasets](object-native-metastore-technical.md#partitioned-datasets).

**C6. Open: how a writer that loses a race keeps `seq` order.** Its buffered
`seq`s are below the winner's, and decision L4's per-table rule must hold.
*(a) Shift the buffer* above the winner's in each shared table: no stamping
change, but it re-stamps the window's keys in the in-memory indexes, bounded by one commit
interval of the writer's own work. *(b)
Coalesce eagerly and stamp at commit:* the buffer tracks affected keys and
inserted rows, local reads treat it as newest, and `seq`s are stamped when the
commit succeeds; it changes the mem-tier's apply path. (a) unless measuring
the shift against a retry's round trips shows it is expensive. Independent of
publishing at commit.

**C7. Read-dependent writes validate what they read.** An `UPDATE … WHERE`,
`DELETE … WHERE`, `INSERT … SELECT` or transaction records the keys it looked
up and the predicates it scanned. On a lost race it conflicts only with
winners that wrote one of those keys or changed a row matching one of those
predicates, before or after the change, and re-runs on the new head. Every
commit's state then equals running the accepted writes one at a time in
commit order. Checking written keys alone is not enough: with rows
`r(a=0, b=1)` and `s(a=1, b=0)`, `UPDATE t SET b = b + 1 WHERE a = 1` writes
only `s` and `UPDATE t SET a = a + 1 WHERE b = 1` writes only `r`. Their written
keys are disjoint, yet both commit to `r(1, 1), s(1, 1)`, where either serial
order gives `s(2, 1)` or `r(1, 2)`. Until this lands, any commit to a table the write read is a
conflict.

- *Alternative: one read-dependent write at a time,* with blind writes checked
  only by footprints. Rejected: a blind upsert can turn a row into one the
  predicate matches, so validation against blind writers is needed anyway.

---

# Related storage

## The datalake tier

The datalake tier (`cayenne_datalake_location`) is to retire as part of the
object-native work; under the flag it is refused. In its place, data will be
able to move between storage tiers, with each file outside the location
recorded by its full URL in the metastore (decision D4). A move is one record,
the new files plus the removal of the files they replace, and GC reclaims the
replaced files like any other removal (decision G1). How users express tiers is
surface for [#16979](https://github.com/spiceai/spiceai/issues/16979).

## Acceleration snapshots

Acceleration snapshots (`snapshots`, and `refresh_mode: snapshot`) are to
retire as part of the object-native work. They copy an instance's acceleration
to object storage so another instance can start from it. With the object-native
metastore, a dataset's data files and state are already in the destination,
so a new or replacement instance reads them where they are. Under the flag,
`refresh_mode: snapshot` is refused and the object-native path takes no
snapshots.

## PostgreSQL CDC slots across the upgrade

A dataset that uses a **generated** PostgreSQL logical replication slot (no
`pg_replication_slot`) names that slot for the acceleration's state location
once object-native Cayenne is in use. The SQLite copy kept for rollback used an
instance-scoped generated slot, which nothing consumes after the upgrade. Spice
drops it once the location-scoped slot is in place, so a busy source does not
retain WAL for it. Rolling back creates the slot again, starting past the
position the rollback copy recorded, so it rebuilds the acceleration from the
source (`rebuild_cause=acknowledged_past`): it costs a first load, not data. An explicitly
configured slot is shared by both copies; rolling back after the object-native
copy has acknowledged past it forces a full re-read
(`rebuild_cause=acknowledged_past`). Operator guidance is in
[PostgreSQL logical replication](../features/postgres-replication.md#the-previous-slot-after-an-upgrade);
the drop landed in [#16917](https://github.com/spiceai/spiceai/pull/16917).

## Multi-region

Replicating data, and the state one way, works with a single writer
(decision G1).

- **Write in one region, read in others.** An instance whose configured state
  location differs from the address recorded in the format file serves as a
  read replica. Writers, the lease and GC use the source. The replica serves
  the copy as the objects arrive and the source's deletes reclaim it through
  replication. The replica waits for one version at a time: the newest commit
  it has read, served once its whole state is present.
  A query is protected from source deletion for the writer's retention minus
  the copy's lag, if positive. An older head version shown last can hide
  unread final commits until the writer commits again. See the
  [technical design](object-native-metastore-technical.md#future-multi-region).
- **Writers in several regions** over disjoint keys use one bucket; overlapping
  keys need key ownership; no commit is atomic across regions.

---

## Open decisions

The open decisions, with what decides each and the step that needs it, are one
list in the
[technical design](object-native-metastore-technical.md#open-decisions).

## User-facing surface

The surface (the flag, the folder layout, defaults, deprecations, the upgrade
import, errors, logs and metrics) is in
[Enhancement #16979](https://github.com/spiceai/spiceai/issues/16979). Nothing
in this design adds a user decision beyond `runtime.state.location`; the
rollout flag goes once the rollout ends.
