# Cayenne metastore protocol model

Manual Stateright 0.31.0 checks of the [object-native metastore design](../../docs/design/object-native-metastore-technical.md).
The design and this model capture the current direction, not a frozen
specification; both are updated as implementation teaches us more.
It is a finite protocol abstraction, not the Spice engine or an object-store implementation.
Lifecycle and coverage start with one live row per key, with two valid tier
placements preserving warm-subset and cold-file witnesses. Live-row counts are
checked independently of value selection and count identical physical rows.
No model check runs through `cargo test`; it runs the Explorer render test and
the mem-tier trace replays.
The `seq-order-two-writers-*` runs are the concurrent-ingest scenarios of
concurrent writers.

```sh
nice -n 10 cargo run --release -p cayenne-metastore-model -- list
nice -n 10 cargo run --release -p cayenne-metastore-model -- quick
EXHAUST=1 nice -n 10 cargo run --release -p cayenne-metastore-model -- all
nice -n 10 cargo run --release -p cayenne-metastore-model -- run seq-order-two-writers-2-exhaust
EXHAUST=1 nice -n 10 cargo run --release -p cayenne-metastore-model -- run seq-order-no-shift
```

## Run kinds

Every run demonstrates one of five things; `list` prints the kind first, and
`RESULT` lines carry `kind=`:

| Kind | What the run shows | How it is declared |
|---|---|---|
| `holds` | The design's properties hold: exhaustively within the bound, or not violated on a simulation run's sampled paths (a sampled run has a seed and cannot establish exhaustive safety) | No expected failure |
| `rule-required` | A safeguard or an assumption is removed and the run must find the named failure, so the design needs it | An expected failure |
| `rule-not-required` | A safeguard or an assumption is removed and every property still holds, so the design does not need it for safety in that graph | `RULE_NOT_REQUIRED` in `src/lib.rs` |
| `stronger-property` | The run checks a property stronger than the design guarantees and must find the named failure; no safeguard is removed, so the failure is not evidence that the design needs a rule | `STRONGER_PROPERTIES` in `src/lib.rs` |
| `current-defect` | The model follows the current code, not the design, and reproduces a known defect in it | `CURRENT_DEFECTS` in `src/lib.rs` |

Separately, a run is `replayed` when the implementation's own tests replay its
traces: the trace files under `crates/cayenne/tests/traces` and
`crates/object_store_occ/tests/traces`, and the runs `crates/cayenne`'s mem-tier
replay names. Those runs check the code; every other run checks the design.
`REPLAYED_AGAINST_CODE` lists them, and a test keeps that list equal to the runs
the replay files name. Another test requires every run whose mode names a
removal (`-no-`, `-ignores-` or `-without-`) and still holds to be listed as
`rule-not-required`; removals named otherwise, such as `standby-early-safety`,
are listed by hand.

```sh
target/release/cayenne-metastore-model list rule-not-required
target/release/cayenne-metastore-model list current-defect
target/release/cayenne-metastore-model list replayed
```

`cite-check` checks the design documents' model citations: every code span
after `Model:` (in any case) names a run (`prefix*` must match one), to the end
of the paragraph, row or item when the marker opens it, to the closing
parenthesis inside parentheses, and otherwise to the end of the sentence; and
every claim of model checking cites a run in its paragraph or table row, or
links to a section that does.

```sh
cargo run --release -p cayenne-metastore-model -- cite-check docs/design/object-native-metastore.md docs/design/object-native-metastore-technical.md
```

Retirement graphs have a 30-minute watchdog for the combined scan, restore-point
and retention-clock interleavings, and `standby-reads-install-recreate-lease` has
one for its two leases; other graphs keep the 9-minute watchdog.
A watchdog timeout is incomplete, never an exhaustive safety result.

## Exploring runs in the Stateright Explorer

`serve <run> [address]` checks a run as `run` does, then serves the
[Stateright Explorer](https://docs.rs/stateright/0.31.0/stateright/struct.CheckerBuilder.html#method.serve)
on `address` (default `127.0.0.1:3000`) until stopped. Use it to walk someone
through a counterexample or a witness, or to step a model by hand.

```sh
cargo build --release -p cayenne-metastore-model
target/release/cayenne-metastore-model serve mem-tier-current-3-exhaust
target/release/cayenne-metastore-model serve standby 127.0.0.1:3001
```

For each failed or reached property the run prints an `EXPLORE` line whose link
opens the minimized trace in the Explorer:

```text
EXPLORE FAIL recovered reads match the source http://127.0.0.1:3000/#/steps/0/6/6/3/1/7/6/6/2/2/2/2/2/2
```

From any step the Explorer lists the enabled actions, so a trace can be extended
by hand. Controls do not need `EXHAUST=1` when served, since their counterexample
is usually what is worth showing. The Explorer's own "Run to completion"
re-explores the graph without the run's symmetry reduction or early stop, so on
large runs prefer the printed links.

**What the Explorer shows.** Every model names its actions in plain language
(the path and the next-action list) and, under "Current State", summarizes the
facts its drawing leaves out: the serial history or source, what a reader sees
next to what the source says, and the witness and violation flags that are set.
"Complete State?" still shows the raw `Debug` state. Most models also draw their
state; the drawings live in `src/explorer.rs` and come in three kinds: Action labels describe the protocol's own step. Where a control changes what a
step visibly publishes (a split staging call, a late stamp, a takeover without a
head generation, an A record with no intent, data and position in two commits),
the label says so; where a control only removes a guard inside the step, the label
is the protocol's, and the control's run and its row in the controls tables below
say what it removes. Red never depends on a label: it comes from the model's own
properties.

| Drawing | What it shows | Families |
|---|---|---|
| Object store | The head (floor, batch index, inline window) with arrows to the batch objects it indexes and the checkpoint root; staged roots, observed cuts and unreferenced or collected batches; a running query's or reader's captured head and the batches it still needs | `window`, `floors`, `commits`, `transactions`, `concurrent`, the byte window of `lifecycle-composed` |
| Table layout | The dataset head (sequence highs, delete vectors, key page, prepared operations) with arrows to each file by tier, the files each delete vector hides, and stored objects the head does not reference (or references but are missing); in-flight maintenance plans, checkpoints and queries | `dataset-lifecycle`, `remote-maintenance`, `cold-promotion`, `lifecycle-composed`; `mem-tier` draws its durable catalog, memory tier and restart result the same way |
| Trace timeline | One lane per actor (instances, writers, the lease object, heads, GC, replication, readers) and one row per step, with the current state in boxes above | `standby`, `intent-roll-forward` (with each intent in A pointing at the record that applies it in B), `reads`, `retention`, `replicas`, `source-positions`, `seq-order`, `read-programs`, `mem-tier`; `object-names` draws head references pointing at named objects, and `data-files` draws the head's live and retired files pointing at the stored files (orphans, deletes in flight, and missing files in red) above a timeline of writers, the store, readers and the sweep |

Colors: white is committed (referenced by the authoritative head), dashed yellow
is written but not referenced or in flight, grey is collected or superseded, red
is missing or violated (a duplicate live key, a reference to a missing object, a
restart that disagrees with the source) or a crash or pause in a timeline, and
green is an actor. Red follows the properties: an outcome a property allows, such
as a query error once its retention has passed or live rows that lag the source
while recovery redelivers it, is not drawn red, and a red read says which property
it breaks (a failure within the window, or wrong rows from a missing object read
as empty). In every timeline, a step after which one of the model's `always`
properties no longer holds is drawn red with `BREAKS <property>`, evaluated by the
model's own property, not by the drawing. `position-deletes`,
`state-rules`, `read-delivery`, `predicate-progress` and `action-compatibility`
show text only.

The drawings read state fields and call the model's own functions (`visible`,
`recovered_rows`, `reference`); they never re-derive the protocol, and the
checker never calls them, so they cannot change what is checked.
`cargo test -p cayenne-metastore-model` walks every run along seeded random
paths and renders each step as the Explorer does (every enabled action's label
and text, and the drawing), failing on a panic, an empty label, malformed SVG,
or a family that stops drawing.

Checkers use 6 threads by default; set `MODEL_THREADS` to change it. Results do not depend on the thread count, and the binary uses mimalloc, because cloning states dominates checking. Models list candidate actions and reject disabled ones in `next_state`, so each successor is computed once; simulation runs, whose checker cannot replay a rejected pick, list only enabled actions. Every run whose kind is not `holds` requires `EXHAUST=1`; the README calls these controls. A control stops once it has found its expected failure and every witness it must reach; its other safety properties print `NOT_FOUND`, not `HOLDS`, because the rest of its graph is not explored. A wrong outcome, missing
required control failure, invalid witness, or checker timeout makes the command fail.
A sampled run reports `NOT_FOUND`, which does not establish exhaustive safety.
New exhaustive safe graphs require their essential reachability witnesses; missing
one fails the run.

## Traces for replay

`TRACE_JSON=<file>` appends one JSON line per witness or counterexample a run
reports (run, family, mode, property, status and the minimized actions);
`WALK=<seed>:<count>:<max_steps>` replaces the check with seeded random walks,
one JSON line each with the safety properties that failed along it. A replay
harness maps a trace's actions to real operations through `transaction_steps`
(`transactions` runs) or `data_file_steps` (`data-files` runs), which return
`None` for an action the run does not enable where it occurs. The `data-files`
traces in `crates/cayenne/tests/traces/` were generated serially from the
repository root:

```sh
cargo build --release -p cayenne-metastore-model
TRACE_JSON=crates/cayenne/tests/traces/data-files.jsonl target/release/cayenne-metastore-model run data-files
WALK=42:20:40 TRACE_JSON=crates/cayenne/tests/traces/data-files-walk.jsonl target/release/cayenne-metastore-model run data-files
```

Delete both files first: `TRACE_JSON` appends. The retirement traces in
`crates/object_store_occ/tests/traces/` are generated the same way; see that
directory's README. `data_file_replay.rs` replays them with per-file records
(`AddFiles`, `RemoveFiles`, `ReplaceFiles` with carried files,
`ForgetRetired{files}`), the retired set as files with the record that removed
each, the local `EndScan` action, and the `Tick` and `Remote*` actions.

## Compositions and bounds

The shared core provides exact conditional-head identity and immutable byte-window
storage: records, stable batch cuts, create-if-absent sealing, the batch index,
checkpoint publication, aligned floors and collection. There is no publication
nonce, speculative ETag, numbered log, pipeline, or clipped-floor format.
The commit composition specializes storage to equal-size symbolic records; the
transaction and byte-storage compositions use the same variable-size `Store`.

| Run prefix | Protocol components and checked properties | Bounds |
|---|---|---|
| `remote-maintenance*` | Maintenance beside the writer: one ingest writer, remote file-set maintenance plans, guarded CAS retries without sequence shifting, warm subsets, warm-to-cold promotion, cold rewrites, coverage and PK checkpoints; optional Prepare cap; I4/I6/I8/I9 and multiplicity | 2 tables/keys, 2 drawn operations (minimal: 1), 3 accepted records (Prepare: 4), 1 or 2 maintainers; 2 plans/node, at most 2 commits with one maintainer or 1/node with two; one lease turnover/node; directed clear-retry uses 4 records |
| `read-transaction-*` | BEGIN, two explicit statements over the BEGIN snapshot plus own overlay, one publication with union footprints, whole-transaction validation/re-plan, independent transaction-program replay; I9 and multiplicity | Fixed necessity pairs; widened pairs of 28 programs per dependent writer against 15 two-table blind programs, 2 writers plus blind, exhaustive 1/2 selected transactions or blind records, 3 attempts; 3 selections sampled |
| `position-delete*` | Position deletes racing one compaction with changed output positions; either winner order, retained row mapping, exact target visibility and multiplicity; proven prior deletion completes as a no-op | 1 input/output file, 3 row identities, 2 output permutations, 1 position delete; optional prior deletion, every committed version |
| `read-widened-*` | Full modeled program-family selection per statement, two sequential statements per writer, rule 2 / stamping at commit; program replay, I9 and live-row multiplicity | Exhaustive 2/3 total selected statements, 3 planning attempts per statement, 2 tables, 3 keys and columns 0..=2; six-selection samples |
| `read-widened-delivery-*` / `read-delivery-*` | Immutable conditional requests, unknown outcomes, head-read resolution and delayed identical retries; program replay, I2/I5/I9 and multiplicity | Widened positives 1/2 selections; unknown-as-loss/exact-base controls 1, unknown-as-win 1/2; fixed single-writer comparisons; 1 explicit unknown event, 2 copies per request |
| `cold-promotion` | Atomically remove live warm inputs and add cold outputs, checkpoint plus tail recovery, delayed duplicate publication; multiplicity and I8/I9 | 2 valid initial placements, 1 staged record, 2 deliveries, 1 checkpoint; tombstone-free inputs |
| `dataset-lifecycle` | One dataset (parent and child), buffered per-table upserts/deletes, acknowledgement commits, arbitrary warm subsets, promotion-only cold rewrites, coverage, commit naming, checkpoint PK collection and tail recovery, log collection that keeps running queries' states, removal retirement, two queries within retention, takeover, a fresh-named upload, orphan collection and a late fenced upload; I4/I7/I8/I9 | Exhaustive 2 total accepted records, 2 total buffered operations, 2 keys per table, 2 initial files in each of 2 tier placements, one checkpoint, one takeover and one upload; samples 4 records, seeds 7, 42, 20261024 |
| `dataset-prepare-*` | Lifecycle file/deletion state and prepared keyed deletes/upserts, external decision and logged Resolve; I4/I6/I8/I9; cutoff cap with ordinary-write reservations | 6 accepted records, 2 buffered operations on parent table, 1 arbitrary warm subset, 1 cold promotion, 1 standalone clear, 1 checkpoint; no lease/staging actions |
| `dataset-query-expiry*` | Lifecycle maintenance/checkpoint/log collection with a query whose retention expires, delayed GET and GC selection/deletion; rows or error | 2 accepted records, 2 clock advances, 1 query, scan in key/file order |
| `dataset-prepare-query-expiry*` | Prepared actions, maintenance and checkpoint/log collection with a query that may start during a prepared transaction and whose retention expires; the `-byte-window` sibling adds byte batches, sealing and floor publication | 3 accepted records (5 with the byte window's 2-record metadata prefix), 2 clock advances, 1 query |
| `dataset-byte-window-metadata-prefix*` | Lifecycle actions in shared byte-window Store, delayed sealing, aligned floors, checkpoint PK pages and retention of every running query's state | 5 total records including 2 initial metadata records, 2 buffered operations, 2 warm rewrites, 1 promotion, 1 metadata removal, 2 checkpoint pages, 1 storage collection; early-floor controls use 3 total records |
| `source-positions` | Numbered append stream, buffered/grouped data and positions, ambiguous CAS, identical retry, acknowledgement, crash reacquisition, takeover, redelivery and skip; I10/I2 | 2 source changes, 4 attempt identities, 1 crash and 1 external takeover, up to 2 generation advances |
| `source-positions-idle` | The `source-positions` graph plus source positions with nothing to apply (a shared replication slot carrying WAL for other tables): the writer credits its volatile applied floor past an idle position at once, a separate record pass commits the applied floor as the source position, the pump acknowledges the source at the applied floor capped at the recorded position, and a replication connection reconnects at the acknowledged position, seeding its acknowledgement from that start and never lowering it; a crash or takeover resets the applied floor to the recorded position. I10/I2 over data positions only; witness: a recorded idle position acknowledged | 3 source positions, each data or idle |
| `commits-restart-turnover` | Existing commit composition plus volatile buffer/handle clearing, persist-before-send receipts, restore, delayed requests and takeover; I1–I5 and existing replay checks | 1 logical writer, 2 attempt identities, original/retry delivery, 1 restart, up to 3 lease generations; no checkpoint/filler actions |
| `unknown-action-refusal` | Older reader refuses an action the serial append oracle understands; I11 | 2 records, one unsupported action kind |
| `transactions-three-participants` | Three identical participant heads; Prepare/decision/Resolve, ordinary writes, checkpoint/GC and uncertain CAS; full participant values sorted by derived `Ord` for symmetry | Exhaustive symmetry bound 0; original bound-1 samples unchanged |
| `commits-commit` | Two writers, delayed original/retry deliveries, exact-base CAS, lease takeover, folded checkpoint; I1–I5, I8 | Exhaustive bound 2: K=2, two attempts per writer, up to three leases; samples bound 4: K=3 |
| `commits-retry` | Unavailable head read, fresh-id retry, delayed deliveries and acknowledgement; exactly-once logical write, I5 | Exhaustive/control 2; one writer, two attempts |
| `commits-retry-expiry` | The retry graph plus a head store clock that advances with every head write, including takeovers, and checkpoints that drop attempt ids older than the evidence horizon; resolution consults only retained evidence, and an attempt past the horizon resolves unresolved and is reported as commit outcome unknown, never retried; I2/I5, no double apply, unknown never retried | Exhaustive/control 2; one writer, two attempts, horizon 2 store-time units, up to three leases |
| `standby` / `standby-three` | Two or three instances of one Spicepod on one location: a lease object with an expiry on a discrete clock, renewal by the holder, crash, restart, pause and resume, acquisition only after expiry, and takeover by a head commit that raises the generation; only the generation in the head fences writers; the ingester commits source changes by exact-head CAS and then acknowledges them; standbys serve head reads. No change applied twice or acknowledged without commit, no stale-generation commit accepted, one committing instance per head generation, lease exclusivity, no lease loss by a healthy holder, and an ingester again within the lease duration of a holder failure | Exhaustive: lease duration 3 ticks, 2 source changes, 1 crash, 1 pause, at most 4 lease epochs; a running holder renews and a running standby acquires or takes over before the next tick |
| `standby` reads | Every instance serves reads, and only committed rows: a writer from its local table up to its last commit; any other instance from the committed head. A writer still holds the change it applied but has not committed, and discards it the moment it is demoted (renewal refused, takeover refused, commit fenced, or a newer lease or generation seen). Every read is a source prefix with no row twice, and no read shows a row beyond the committed head; witnesses: a writer serves committed rows from its table, and a demoted writer that discarded its buffer serves committed rows | The standby bounds |
| `standby-partition` | The standby graph with one instance cut off from the location but not the source: it cannot renew, acquire, take over or commit, and keeps reading the source. Ingesting needs the source's single exclusive consumer, held from the first read until crash, demotion (including on reaching the location again and finding a newer lease or generation), or self-fencing: an instance that cannot renew releases the consumer once its own lease has expired by its own clock, before the next tick. Adds: an ingester is never blocked from the consumer for more than a grace of 1 tick (the clocks do not drift, so the design never waits); availability counts only ticks with a running instance that reaches the location. Pausing is left out: a paused process cannot release the consumer, and the source's own timeout of a silent consumer is not modeled | Standby bounds with 1 partition in place of the pause |
| `standby-early-safety` | The standby graph with acquisition allowed before expiry; checks only the safety properties, which do not depend on lease timing | Same bounds |
| `write-units-grouping` | Two datasets on one replication slot, the second of which may never open in the metastore, and two instances that each group the slot's datasets or lease each on its own (Spicepods mid-rollout): a unit lease, each dataset's own lease, renewals that take what they may, and bounded releases. At most one instance has data writes open on each dataset, and every dataset that opens has a writer once the leases settle | Exhaustive: every grouping and opening, 2 releases |
| `write-units-grouping-declined` | The same, with instance 0 refused one member's copy: it never takes the unit and opens no data writes, and it operates on one dataset alone (a drop, or the rebuild after it) under that dataset's own lease. No other instance has data writes open on a dataset while it is operated on alone, and every dataset is written once the leases settle | Exhaustive: every grouping and opening, 2 releases, 2 operations |
| `standby-reads` | Queries on two instances of one location. The writer answers from its local committed state while its data-write gate is open, which closes at `renewal_sent + D` on its own clock; every other instance, and a writer whose gate has closed, answers only after confirming the head, read no earlier than the query's start. A renewal is sent, applied by the store as a conditional write on the version the writer last wrote, and answered arbitrarily late; another instance takes the lease over by a conditional write only after one version has stayed unchanged for D counted from when it first received it, then opens the log as its writer, which raises the head's generation, installs that writer in a later step, and commits; until the install it answers as a replica. A pause freezes an instance while its clock and its gate's deadline run on. A query sees every commit acknowledged before it started, and no two instances' gates are open at once; witnesses include a local answer on the writer, a writer paused before a takeover that resumes and confirms the head, and its query seeing the new writer's commit | Exhaustive: 2 instances, lease duration 3, 2 changes, 1 pause, 1 takeover, 7 ticks; one clock rate |
| `standby-reads-reclaim` | `standby-reads` with data files and their reclamation: each commit adds a file, the writer may rewrite the live files into one, and the writer that retired a file deletes it after a wait on its own clock (a new writer restarts the timers when it raises the head's generation). A query on the writer decides at its start to answer locally and later builds its view from local state and reads those files, with no deadline, so a pause between the two can span a takeover, the new writer's rewrite and the delete. Adds rows or an error; witness: such a query meets a deleted file and fails | As `standby-reads`, 1 rewrite, delete wait 2, 6 ticks |
| `standby-reads-install` | `standby-reads` with a second takeover, by the other instance before the first installs the writer it opened: the first may follow the later writer's commit in between, and then discards its own writer. Adds two properties, checked in every `standby-reads*` graph and reachable only in the `install` ones: an instance's local state never goes back, and a takeover discards its writer only after its instance followed a later writer or a later state of the log (no needless refusal); witness: a takeover is overtaken before its install | As `standby-reads`, 2 takeovers |
| `standby-reads-install-recreate` | `standby-reads-install` with a log that is dropped and created again once while a takeover is in progress: a new incarnation with no commits and no writer. A replica follows the head it reads into the new incarnation (as the code does when it reads the log again from the head, after a checkpoint passed the replica's cursor or a batch failed to apply; a poll from the cursor refuses the new incarnation, so there the model allows more than the code). The install follows the code: in the same incarnation, the writer's generation and commit are no lower than those the replica followed; in another incarnation neither compares, and the replica must still be on the incarnation it followed when the attempt began. Same properties; witnesses: a takeover installs a writer on the log created again while its instance still follows the dropped one, and one discards a writer on the dropped log after its instance followed the new one | As `standby-reads-install`, 1 recreate |
| `standby-reads-install-recreate-lease` | `standby-reads-install-recreate` where the lease is dropped with the log, as a dataset's own lease is, so its generations start over: a takeover of the log created again may have a lower generation than the replica followed on the dropped one. Same properties and witnesses | As `standby-reads-install-recreate` |
| `standby-reads-boot-clock` | `standby-reads` with instance clocks that drift in rate by up to 1 tick over the run, and a host suspend that stops an instance's process clock while real time and the other instances' clocks run on. The gate is timed on a boot clock that keeps counting through a suspend and closes at `renewal_sent + D - 2`; the lease lapse stays on the taker's process clock. Same properties; witness: a writer suspended before a takeover wakes and confirms the head | As `standby-reads`, one pause or one suspend, 6 ticks |
| `object-names` | Immutable object names when several leased units create objects: the writer `w0` and maintenance units, each with its own lease generation raised by a head commit when a node takes it; create-if-absent under `<kind><unit>.<generation>-<counter>`, identical retries of a lost upload, references committed under a guard on the unit's generation, and maintenance units retired and created with ids never reused. No name created with different bytes, and every referenced object reads back with its digest; witnesses include two units at one generation, successive holders of one unit, a unit created after another retired, and a fenced holder | Exhaustive: 2 nodes, 3 lease takeovers, 2 objects per holding, 1 unit created, 1 retry |
| `data-files` / `data-files-3` | Data files uploaded to fresh final keys `<generation>-<id>` under the dataset prefix before the commit that names them: a commit is an exact-base conditional head publication guarded by the lease generation and names only files whose upload returned; readers read the head's committed file set and fetch each file, never listing; a lost response leaves an unknown outcome, resent identically and resolved from the head alone (committed when the head names the files, aborted once the head moved past the request's base); a takeover is a head commit that fences the previous holder, whose uploads still land; a crash forgets the writer's state while its sends still land; an unnamed file of a fenced generation is swept. Committed files exist, a reader sees only files committed at its head version, an aborted or abandoned upload is never visible, and an unknown outcome resolves all-or-nothing; witnesses include an accepted commit, an orphan after an aborted commit, a fenced commit refused, a fenced writer's upload landing after a takeover, unknown outcomes resolved both ways, a reader fetch and an orphan reclaimed | Exhaustive: 2 writers, 2 uploads (`-3`: 3), 3 commit attempts, 2 takeovers, 1 crash, 1 identical resend, 2 head reads |
| `data-files-intent` | The `data-files` graph with the sweep run by the lease holder and no generation in its rule: a writer records each key before it uploads it and holds it until its commit's outcome resolves, in its own process (a crash or takeover loses the record); the sweep deletes an unnamed file only when the holder's record does not hold it. Same properties and witnesses as `data-files` | As `data-files` |
| `data-files-retire` / `data-files-retire-3` | Per-file retirement of committed data files (I15), carried files, retention T, local scan with S = 0, restore-point holds, late/failed deletes and `ForgetRetired`. Any writer that believes it holds the lease runs the orphan sweep, including one a takeover fenced unknown to it, which judges from its view as of the takeover; its `RetireFiles` commit is refused by the lease generation (witness: fenced writer's orphan sweep refused). The holder's own retire-then-delete is collapsed into one step that deletes a file no head has named, which reaches the same states of every checked property; `data-files-retire-lean-orphan-commits` models it in full. Local scans never hold back the sweep; every fetch within T succeeds, and later fetches may fail but cannot return another file’s rows. See [reader protection](#data-file-retirement-and-reader-protection). | 2 uploads, 1 takeover, 1 scan, 1 failed delete, 1 restore point, 3 ticks; `-3`: 3 uploads, no restore point, 2 ticks |
| `data-files-retire-remote` / `data-files-retire-remote-3` | The `data-files-retire` graph with a logical clock and a reader on another instance instead of local scans and restore points: the sweep starts an in-memory timer when it first observes a retired file (a crash or takeover loses it, and the next holder restarts it) and deletes the file once T has passed on it; the remote reader confirms the head with a GET, starts its query within S of the GET, and fetches its files, late ones included. Adds: a data file is deleted no earlier than T after the record that removed it, and the remote reader finds every file it fetches within T − S of its start; witnesses add the remote reader reading a file removed after its confirmation, and a fetch past T − S finding its file deleted (the bound is reached) | Exhaustive: T = 2 and S = 1 ticks, one remote query; the clock advances only while a holder timer or the query runs; 2 uploads and 3 ticks (`-3`: 3 uploads, 2 ticks, no crash) |
| `data-files-retire-prepared` / `data-files-retire-prepared-lean-3` | The `data-files-retire` graph where a commit can record a prepared transaction (a compaction of every live file, applied when a later resolve commits it and retiring those files then, or discarded); while it is unresolved the table refuses other changes and both sweeps decline. Witnesses add a transaction committed and aborted. Prepared graphs omit restore points; the base `data-files-retire` graph and `data-files-retire-ignores-restore-hold` control cover the deletion hold. `lean` also omits scans | Exhaustive: 2 uploads; `lean-3`: 3 uploads |
| `data-files-retire-lean-orphan-commits` | The `data-files-retire` graph without scans, restore points or remote readers, with the lease holder's orphan sweep modelled in full: a `RetireFiles` commit conditional on the lease generation, then the retirement sweep's timer, delete and forget. Witnesses add an orphan retired by a commit and then reclaimed, and a fenced writer's orphan sweep refused | Exhaustive: 2 uploads |
| `data-files-retire-lean-staged-carry` | The `lean` retirement graph where the lease holder chooses the file a compaction carries before it prepares the commit (`StageCarry`), from the head as it was then, as Cayenne reuses a stored blob reference for table statistics before it takes the log's state. Other records can retire the file in between, and the sweep delete and forget it. The commit checks the choice against the head it is sent on and carries the file only if that head names it. Only the holder stages (a fenced writer's commit is refused), and a choice whose file has left the head is merged into one `Gone` state, since no file rejoins the head | Retirement bounds, lean |
| `index-runs` | Persisted lookup-index runs whose file names are a function of the data files they cover, so a run built again has the same name and file. Data files go absent, uploaded (held only in its writer's process's record of uploads), manifested (named by a snapshot not yet live) or discarded, live or abandoned, retired, gone; a writer's crash or a takeover loses its uploads; a build can finish after one of its files is gone; a run file can be retired at any point its rule allows, as the orphan sweep can between a sync's write and registration; a writer fenced by a takeover keeps uploading and deleting; deletes can land late or twice. A file is gone, as a writer judges it, once no manifest, live set or retired set names it and its own process does not hold it as an upload. An indexed write uploads its run before committing its data and registers the run in the record that makes the data files live. A background run registers in its own commit. A background registration is accepted only while none of the run's data files is gone and its name is not retired; a run file is retired (with its unregistration) only once one of its data files is gone, then deleted and forgotten. A run registered by a data commit covers live files, and a registered run's file exists; witnesses: data going live with its uploaded run, a run registered again under its name and file, a build finishing after a file is gone, a run built over a file of a snapshot not yet live, a delete landing after its name was forgotten, a fenced commit refused | Exhaustive: 2 data files, 3 builds, 2 deletes, 1 takeover, 1 crash |
| `data-files-retire-prepared-lean-3-retire-ignores-reservation` | Not a control: the `lean-3` graph with the retirement sweep running while a transaction is prepared (reached); every property still holds, so in this graph the retirement sweep's reservation check is not what keeps data safe (the orphan sweep's is, and the reserved table's refusal of the forget record) | As `lean-3` |
| `reads-linearizable` / `reads-bounded` | Read freshness against real time: a writer completes commits on a discrete clock; a reader caches the head with the time its GET was sent, answers queries from it while it is fresh for the staleness bound S and otherwise waits for a newer GET; queries share GETs, a GET observes the head when sent, and responses arrive late and out of order. With S = 0, events within a tick are ordered, so a commit that completes earlier in a query's tick counts as before it; with S > 0, times compare by tick. The version switch includes loading the lookup index. Strict queries wait for the switch, including when the load makes progress for longer than the idle window. Failed or stalled runs leave their files to be read in full. A query includes every commit completed more than S before it started, except that while an index load is pending and S > 0 it may answer from the previous cache even past S; with S = 0 the property is linearizability for one dataset's committed state, and a query also includes the client's own acknowledged write. Witnesses: a query waits for a GET, two queries share one, a late response is ignored, a commit completes while a GET is in flight, a query is served while a newer commit exists, a query serves a new head after its index load fails, and (S > 0) a query is answered from the cache and a query serves past S during an index load | Exhaustive: 2 commits, 3 GETs, 2 queries, 4 clock ticks; S = 0 and S = 1 |
| `commits-etag` | Explicit store-version CAS and delayed retry across head changes; I1–I3, I5 | Exhaustive/control 1; one writer, one original/retry pair |
| `commits-storage` | Checkpoint parts/root before head publication, delayed GC, a query kept by retention, lagging reopen, late seal; I4, I7, I8 | Bound 2; samples 4 |
| `transactions-txn` | Two datasets, one transaction, competing ordinary writes, reservations, commit/abort create race, helper Resolve, uncertain CAS, checkpoint/GC; one participant writes other keys while prepared so the Prepare can reach a checkpoint; I3–I6, I8 | Exhaustive 1 (two lease generations), controls 0 except owner restriction 1; samples 2, 3 (two outstanding handles per dataset) |
| `intent-roll-forward*` (single writer) | Proposed single-writer alternative to two-phase commit: one writer holding both datasets' leases commits A's actions, the source position and a pending intent for B in one A record, applies the intent to B under the transaction id, optionally marks it done in A; the next lease holder rolls pending intents forward. Maintenance on either head, delayed/duplicate CAS, lost responses resolved by attempt id, crash, pause and fencing; atomicity, at-most-once B apply, acknowledged/positioned transactions in both datasets at quiescence, I2, no retraction, B values in commit-point order, I5 | 1 or 2 source transactions on one key; one maintenance commit per dataset; one turnover and one crash (`two-takeovers`: two each); 2 copies per request; `disjoint-writer` adds one keyed write to another key of B |
| `intent-roll-forward-partitioned*` | Optional capability: the same fast path with one exclusive writer per source partition over shared A and B heads. Each head records every partition's writer generation, so a partition turnover is a head commit on A and then on B; each transaction writes only its partition's key in both datasets; each partition writer commits its intent with its partition's source position in A, then applies it to B by transaction id; a lost CAS on either head is rebased after a footprint check of the winners against the intent's keys. Crash, pause, turnover and handoff are per partition; the partition's next owner rolls only that partition's intents forward before ingesting it, while the other partition keeps committing. Delayed/duplicate CAS and lost responses resolved by attempt id; atomicity, at-most-once B apply, acknowledged and per-partition positioned transactions in both datasets at quiescence, I2 per partition, per-key B values in commit-point order, no stale-generation commit accepted per partition (an older generation of a partition commits on either dataset after its next owner recorded its generation in both heads), I5 | Partitions p0 and p1; 1 source transaction per partition, or 2 in p0 (`without-done`: no done markers, so recovery always checks B by transaction id); one turnover and one crash in total, in either partition (`handoff`: the turnover may be a handoff by a live owner at any point between its protocol steps); 2 copies per request; no maintenance commits. `each-partition` samples one turnover and one crash per partition with 2 transactions in p0 |
| `window-storage` | Canonical inline bytes, byte/count pressure, copy rule, cold replay, checkpoint objects, and deletion below the floor as the head log's collector does it: each new floor stamped with the head's store time at a later collection that sees a higher commit than the one it was first seen at (the collector's clock is the time of the last head write, which stays put while nothing writes the head), its batches and older checkpoints deleted once the store clock is a retention past the stamp, a collector restart that forgets its stamps (a required witness has it discard a stamp and still delete afterwards), and a reader that reads a head and fetches what it lists later. I4, I8, and I7 for that reader: within its retention it reads exactly its snapshot, after it its snapshot or a missing object, never other rows | Exhaustive 7 records, 2 checkpoints, 5 collections, 2 retention ticks, 1 restart; controls 5; samples 7, 9 |
| `retention` / `retention-readers` | Readers never write and GC has no generations: removed objects deleted a fixed retention after GC observes the removal, which stays in durable state until the delete (timers restarted at takeover); never-committed uploads deleted once the head's store time is T_O past theirs; GC's empty commit on an idle head; fresh object names; a writer references only base-live objects or its own never-published uploads, while its base's store time is less than T_O minus a margin past the upload's; object timestamps that lag the writer's lower bound; deletes and commits that land arbitrarily late. `retention-readers` adds one query whose head GET responds late, and stops once the query settles. No dangling reference, rows or an error, and a query within the retention never fails | Exhaustive: 2 object names, 9 clock ticks, 6 head versions, retention 3, staleness 1, upload age 4, timestamp error 1, two sweeps, one takeover; the writer graph adds timestamp skew, the reader graph one query |
| `retention-remote-gc` / `retention-readers-remote-gc` | GC on another node under its own lease: its empty commit is a CAS on the head version it read that can lose to the writer's commits (and they to it) and is retried; a second GC node takes the lease over, rebuilds the pending removals and restarts every timer, while the first node's issued deletes (removal deletes and selected orphan deletes) land later; the writer's takeover leaves GC's timers alone. Same properties as `retention` / `retention-readers` | As `retention` / `retention-readers`, with one GC lease takeover in place of the writer takeover; the reader graph stops at clock 7 |
| `retention-readers-checkpoint` / `retention-readers-remote-gc-checkpoint` | Removals durable only as records after the floor and as the checkpoint root's pending-removals list: one checkpoint moves the floor, writes every removal not yet deleted into the root and drops the records below the floor; a takeover (the writer's with GC in process, or the GC lease takeover) rebuilds the pending set from the root with the later records applied and restarts every timer. Same properties as `retention-readers` | As `retention-readers` with one checkpoint; clock 7, or 6 with remote GC |
| `retention-deadline` | A replica query's scan deadline against GC's reclamation, as the code does it: the query confirms the head with a GET served when sent and answered within S, and stops before each read once its own clock reaches `confirm_sent + T`; a read is issued and served arbitrarily later, and a read that meets a deleted object is an error, reported as outlived when it arrives at or after the deadline. GC deletes a removed object `T + SKEW` after first observing the removal, on its own clock, while the reader's clock measures intervals within SKEW of GC's. Rows or an error, and a query fails only past `confirm_sent + T`, as outlived; witnesses include a query stopping at its deadline, a removed object collected under a query that started before its removal, a read served after another object's delete was issued, and a read in flight across the deadline that meets a delete and fails as outlived | Exhaustive: 2 objects, retention 3, staleness 1, skew 1, margin 1, 7 ticks, one query |
| `replicas` / `replicas-readers` | Regional read-only replicas: writers and the source GC use only the source location; one-way replication copies objects and head versions to the replica one at a time in any order, with no delete replication and nothing committed to the replica; the replica head key holds whichever version arrived last. A replica reader adopts only a newer replicated head whose newly referenced objects are present in the replica, confirms it with a conditional GET on the source head timed from the request, starts a query from a head confirmed within S and reads only the replica. The source GC deletes a removed object T after its removal and an aged never-committed upload, after which the writer cannot commit it. The replica GC deletes a copy T after it reads the removal in the replica head, and a copy no replicated head mentions once the source returns 404. Checks that a head confirmed current references only replica objects, no lower head is adopted, a query within T - S never fails, rows or an error, and the replica GC never deletes an object the source head references | Exhaustive: 5 head versions, 8 clock ticks, retention 3, staleness 1, upload age 4; the GC graph has 2 objects and no reader, the reader graph 1 object and one query and stops once it settles; `replicas-orphan-head-age` keeps 4 versions |
| `replicated-copy` | The reader polls only the copy and stops at a missing log object. It checks the whole state of one target at a time and never gives it up, selecting the newest read commit at cold open, when idle, or after serving a target. Checks monotonic serving, read-only access, complete rows or an error, and catch-up when the final head remains visible or was read and the target can still arrive. Reaches a target that waits for an object a replicated delete has hidden | Exhaustive: 4 heads, 2 data objects, 1 log object per head, 1 query, retention T = 3 ticks, 4 ticks after retirement. 5,332,397 unique states |
| `replicated-copy-retired-tail` | Same reader rule with the original checkpoint and a final tail record that retires A. Cold open reaches the final commit even after a replicated delete hides A. | Exhaustive: same bounds as `replicated-copy`. 3,836,081 unique states |
| `window-txn` | Transaction resolution composed with explicit delayed byte-batch sealing and eviction; I3–I6, I8 | Exhaustive 0; samples 2, 3 |
| `concurrent-txn-overlap`, `concurrent-txn-disjoint` | Two transaction identities, overlapping/disjoint footprints, ordinary writer, rejected and late Prepare, opposite reservations, cleanup, checkpointed pending ids; I4, I6, I8 | Exhaustive/control 0; samples 1, 2 |
| `concurrent-floor-aligned` | Published floor at batch boundaries, reader reopen, a query kept by retention and delayed deletion; I4, I7, I8 | Exhaustive 6 records; samples 7, 9 |
| `publisher` | Stagers submit batches to the one publisher: each of 2 stagers owns a slice and stages its batches in order (batch `b` carries source position `b`), sends each to the current lease generation's publisher and resends it while unacknowledged; messages are delivered in order per stager and can be lost. The publisher commits its queue as one record: it drops batches the log already holds (batch ids are in the log), holds a batch back until its slice predecessor is committed, assigns sequence numbers at commit, records each slice's position with its rows, and acknowledges only after the record is accepted. A takeover starts a publisher at a new generation that reads the batch ids from the log. An acknowledged batch is committed, at most once, in slice order; a slice's position never passes its committed rows; sequence numbers rise in commit order. Controls: `no-dedup`, `no-dedup-read` (batch ids only in memory), `stamp-at-staging`, `ack-before-accept`, `position-apart` (positions in one record, rows in the next) | Exhaustive: 2 slices × 2 batches, 2 resends, 1 lost message, 1 takeover |
| `publisher-conflicts` | Staged batches carry conflict hints: the sequence they were staged against and what they depend on (nothing, the keys read, or the whole table). The publisher commits any prefix of its queue as one record and refuses a batch when a commit after its base, or a batch accepted ahead of it into the same record, wrote what it depends on; the stager stages it again. Batches reach the queue in any order; a source change waits for its slice's previous batch. Writers: two increments of `k0` (`Keys{k0}`), a sum reading `k0` and `k1` into `k1` (`WholeTable`), a blind append (no dependencies), two source changes of one key through one slice. A committed batch read the values current at its commit (stated over the values read, not the hint); the source's last change holds; an append is never refused. Controls: `no-check`, `no-buffered-check` (log only, not the same record), `incomplete-footprint` (the sum names only `k1`), `shared-key-slices` (the two changes come through different slices) | Exhaustive: 6 writers, 1 restage each |
| `publisher-retirement` | The publisher retires idle, ephemeral slices: idle by its own clock, marked in the store's. A stager stages its units in order as batches of its current slice, each carrying a stamp (a store time no later than its files were written), sends each and resends it once per tick while unanswered, until its resend deadline (4 ticks); it opens a new slice when its slice has had nothing staged for a while, and after an `expired` answer. Messages arrive within the tick, or are lost, or held back to any later time; a takeover loses in-flight submissions and the publisher's memory. The publisher keeps per-slice counters (count, the latest stamp among its committed batches; it only advances) and a per-table mark in the log, and in memory when it last committed each slice (a slice not committed since a takeover counts from the takeover). It acknowledges a batch the counter covers and drops one out of order; otherwise it answers `expired` for a batch written before the mark and commits it when it is not. It retires the slices it has not committed for `delay` ticks, dropping their counters and raising the mark past their file times in the same record. A batch commits at most once; an acknowledged batch is committed; no batch written before the mark in force commits; every batch has an answer by its deadline; an `expired` batch is never committed. The retirement delay is the deadline plus the stamp's lag; `any-stamp` (any stamp, even a later one; 2 units) still commits no batch twice and none below the mark, and answers no committed batch `expired`, though a stamp far behind can expire a fresh batch. Controls: `delay-equals-deadline` (no margin for the stamp's lag: a slice retires while a copy of its batch is still being resent, and that copy, now out of order, gets no answer by its deadline), `stamp-at-arrival` (the publisher stamps each copy on arrival: a held copy commits twice), `stale-floor` (a stamp trailing by the retirement delay expires a fresh batch), `counter-overwrites` (a slice's counter keeps its last batch's stamp, not its latest: a held copy commits twice), `expire-without-mark`, `mark-apart` (counters dropped in one record, mark in the next), `deadline-after-retirement` (delay two ticks short of the deadline), `no-roll` (the stager keeps an idle slice) | Exhaustive: 3 units, 3 faults (loss, hold, takeover), horizon 10 ticks |
| `staged-files` | The data file of each batch staged on one instance and committed by the dataset's one publisher, against the publisher's orphan sweep. The stager writes a batch's file into the shared directory and sends its declaration (resent while unanswered; any order; lost); it holds nothing once it sends. The publisher holds the file from arrival to the end of its commit, which answers a batch the log names as committed, refuses one whose record would name a retired file or whose file is missing (the arrival read trusted only while its process deleted nothing since), and otherwise names the file. The sweep plans from its process's view (written, unnamed, unretired, unheld) and commits the plan as a fenced retirement that leaves out files named since; a retired file may be deleted at any later time. A takeover keeps the former publisher's view and plan; its arrivals are lost. No age floor: every file is old enough, so the properties do not rest on it. A named file is never retired or deleted; an acknowledged batch's file is named. Controls: `no-retired-check`, `retire-stale-view`, `unfenced-sweep` | Exhaustive: 2 batches, 1 loss, 2 resends, 1 takeover |
| `group-commit` | Concurrent inline upserts of one key committed together by one writer: each write applies to the buffered state in order (taking the next sequence number) and holds the entry it replaces; one flight at a time takes every buffered write and is accepted or fails (failing every buffered write, which releases its hold); a committed write publishes, releasing its hold and advancing the watermark. Readers take the committed state, keep held entries as they were and show entries at or below the watermark. A reader sees the key exactly once and only committed writes; witnesses: a flight carrying several writes, every write published, a failed flight's writes leaving the key as it was. `unordered` (publish as soon as committed) must find a reader seeing the key twice; `buffered-reads` (readers take the buffered state) holds | Exhaustive: 4 writes (`unordered`: 3), one failed flight |
| `rewrite-statistics` | The table statistics a full compaction records, against writes that land while it runs, their queued statistics, and a stop at any point. The commit replaces the statistics in its own record when the compaction has read every write it keeps, and otherwise merges the rows it read onto them and replaces them in a second record. One write may be a checkpoint of the in-memory tier, which commits with its statistics and is published in memory later. Committed statistics hold every live row's value or leave its file unsketched, an exact count is the live row count, and a compaction that read every write it kept leaves no replaced row's value. Controls: statistics always recorded after the commit, late writes ignored, the queued statistics of captured rows kept, a count kept exact when queued statistics are recorded after a compaction cancelled between its commit and its publish in memory, a committed checkpoint not yet published ignored | Exhaustive 3 writes, 1 compaction |
| `seq-order` | Per-key versions, buffered upserts/deletes, committed-prefix readers, compaction, CAS loser uniform shift and conflict re-plan; I8, I9, inherited file ranges | Two keys; one writer: 2 operations; two writers: 2 each, 2 maintenance commits; samples 3 each, seeds 7, 42, 20261024 |
| `naming` | Retained state and checkpoint names versus files, tombstones and schema; naming by sequence versus a dense commit number | Exhaustive 3 mutation/maintenance/metadata records; arbitrary checkpoint writes |
| `table-seq` | Two per-table allocators under one head, upserts/deletes, a two-table record and an atomic partition key move; refusal safety predicate, I9 values versus serial oracle, per-table ranges | Exhaustive 3 accepted records, 2 keys, initial high-water marks [4, 0] |
| `delete-coverage` | Arbitrary nonempty warm-file subsets, one cold file rewritten only by promotion, fresh upserts, coverage-aware later tombstone clearing; I9 existence versus serial oracle, including a separate cold-file predicate | Exhaustive 4 records, 2 keys, 2 initial files in each of 2 tier placements; samples 6 records, seeds 7, 42, 20261024 |
| `pk-index` | PK-existence index, checkpoint collection, record collection and reopen; recovered keys equal full state (I8) | Exhaustive 3 mutations, 2 keys; checkpoint-aligned index |

`commit-guards` and its three controls use one writer, one attempt, an original/retry
pair, three lease generations, and no checkpoint/filler actions. They isolate
CAS, lease and identical-byte obligations at exhaustive bound 1.

`commits-retry-expiry` adds a store clock to the retry graph: every head write,
including the commit that raises the lease generation at a takeover, advances
it, and each accepted position keeps the store time it landed at. A checkpoint
may at any time drop the attempt ids of positions at least the horizon older
than the head. Resolution looks up the attempt's exact position in retained
evidence: a retained id decides accepted or rejected, and a dropped one yields
unresolved even though the head has moved, so the writer reports the commit
outcome unknown and never retries. The control instead classifies a moved head
without evidence as rejection, retries a fresh id, and applies the logical write
twice.

`standby` models instances of one Spicepod on one location with relative
time: each lease holds a count of ticks left, so the clock needs no bound.
Ticks wait for urgent steps: a running holder renews before its lease runs
out, a running instance acquires an expired lease, and a new holder commits its
takeover. These are the timing assumptions availability rests on; safety needs
none of them. Acquisition is a conditional write on the lease object; the
takeover is a CAS on the head that requires a lower generation and raises it;
ingest commits are exact-head CASs, so a writer whose generation is no longer in
the head fails and steps down. An in-flight commit survives pause and step-down,
which is how a resumed writer reaches the head with a stale base. Availability
counts ticks since the latest holder failure during which some instance runs and
none ingests; it reaches the lease duration and never exceeds it. Ingest CAS
responses are never lost here; uncertain outcomes are covered by `commits-*` and
`source-positions`.

The `source-positions` family models reconnect only with no attempt in flight
and clears the buffer; reconnect during an outstanding commit is not modeled.
Position 0 is an established durable source prefix, not the implementation's
`AckSlot::recorded() == 0` sentinel for no recorded position, where the code
holds the slot at the committed floor. Idle witnesses require a record pass
followed by acknowledgement without an intervening data commit, and a reconnect
below the recorded position or applied floor followed by skipping a redelivered
change already covered by the recorded position.

`commits-retry` and `commits-no-resolve-before-retry` extend the commit
composition with an unavailable head read: safe classification stays unresolved;
the control reports rejection and permits a fresh attempt id for the same logical
write. Both use one writer, two attempts, bound 2, three lease generations and no
checkpoint/filler actions. `commits-etag` / `commits-etag-repeat` use the guard
graph at bound 1 with explicit store tags captured at issue time. CAS compares
the tag; safe tags increase, while the control lets a later lease-head version
reuse the initial tag. No new composition is needed.

Positions in the byte model are zero-based and ranges are half-open; the
specification uses inclusive one-based positions.

The byte model uses K=3 records, batch budget B=3 symbolic bytes, maximum record
R=2 and head budget H=5. Samples visit at least 100,000 states at depth at most 200,
with seeds 7, 42 and 20261024. The transaction-resolution profile completes sealing
as part of planning and omits post-Resolve filler records; `window-txn` schedules
seals separately. Checkpoints retain symbolic prefix bytes and acceptance evidence;
they do not encode real checkpoint pages. A checkpoint names a batch end or the
record before the window, never a position inside a batch or the window. In
`window-storage` and `concurrent-*` the writer writes the root and the next
commit publishes the floor; `transactions-*` publishes it with a CAS of its own,
as a separate maintenance process does.

## Negative controls

`list` prints every individual bound, seed and expected downstream failure. Rows below
that hold are `rule-not-required` runs. The replica runs marked as stronger
properties below are `stronger-property` runs. `standby-partition-current` is a
`current-defect` run, and the rest are
`rule-required`.

| Control suffix | Removed safeguard and required downstream failure |
|---|---|
| `remote-maintenance-minimal-lease-outside-head` | The lease turnover writes only a separate lease object, so the publication CAS cannot see it: an expired unit still publishes; I3 |
| `remote-maintenance-no-retry-lease-check` | A retry after a lost CAS rebases without checking the unit's generation in the new head: an expired unit publishes; I3 |
| `remote-maintenance-no-stable-high-water` / minimal pair | Maintenance advances high water over a buffered operation: its original stamps are refused |
| `remote-maintenance-no-committed-cutoff` / minimal pair | Apply through an allocator value that includes uncommitted deletes: later covered clearing resurrects an old row |
| `remote-maintenance-no-file-set-lease` / minimal pair | Overlapping plans with input guards retained: holds; leases avoid redundant work, not required for safety in this graph |
| `remote-maintenance-no-guard-revalidation` / minimal pair | Skip the retry's input, coverage and cap guards but keep its lease check and full file-set exclusion: holds in this graph |
| `remote-maintenance-no-file-set-lease-no-guard-revalidation` / minimal pair | Remove both exclusions: two replacements of the same input leave duplicate live rows |
| `read-transaction-*-no-union-footprint` | Validate only s2: stale s1 actions violate whole-transaction program replay |
| `read-transaction-*-no-overlay-read-keys` | Omit s2 lookup keys already written by s1: holds because the union still includes s1 written keys |
| `position-delete-*-no-position-remap*` | Silently complete without changing output positions: targeted row remains visible |
| `position-delete-*-no-row-identity-mapping` | Shift to another output position: wrong row deleted; prior-deleted target must not consume a survivor |
| `read-widened-after-image-only` / `-before-image-only` / `-no-absent-lookup` / `-no-delete-keys` / `-no-conflict-replan` / `-previous-winner-only` | The corresponding rule2 safeguard removed across nondeterministic programs and sequential statements: program replay |
| `read-widened-no-inserted-keys` | Omit inserted keys from footprints: two live physical rows |
| `read-delivery-no-resolve-before-replan` / widened counterpart | Treat unknown as rejection and re-plan: relative UPDATE applied twice |
| `read-delivery-no-acceptance-evidence` / widened counterparts | Report unknown as accepted: acknowledgement without acceptance |
| `read-delivery-no-exact-base` / widened counterpart | Ignore the original condition at duplicate delivery: two live physical rows |
| `cold-promotion-no-input-removal` / `dataset-lifecycle-no-warm-input-removal` / `-no-cold-input-removal` | Keep replaced inputs live while adding outputs: multiplicity fails despite equal maximum values |
| `dataset-prepare-no-cutoff-cap` | Omit the cutoff cap while Prepare is unresolved: I9 resurrection |
| `dataset-prepare-no-index-checkpoint` / `dataset-byte-window-metadata-prefix-no-index-checkpoint` | Keep the initial PK collection at a later checkpoint: I8 |
| `dataset-prepare-no-prepare-roots` | Collect prepared upsert objects: I4 |
| `dataset-prepare-no-write-reservation` | Admit an ordinary write on a reserved key: I9 |
| `dataset-prepare-no-reader-record` | Reader applies external decision before logged Resolve: I6 |
| `dataset-query-expiry-missing-as-empty` | Missing GET contributes no rows to the lifecycle scan: wrong snapshot result |
| `dataset-query-expiry-no-delete-selection` | Selection honors an expired query but deletion recomputes candidates without it; rows or error remains the required outcome |
| `dataset-query-expiry-no-log-expiry` | Log retention includes expired queries: safety-preserving excess retention |
| `dataset-prepare-query-expiry-missing-as-empty` | Missing GET contributes no rows while a transaction is prepared: wrong snapshot result |
| `dataset-prepare-query-expiry-byte-window-no-query-batch` | Storage collection ignores the running query's batches with prepared actions and query expiry also present: I7 byte query recovery |
| `dataset-byte-window-metadata-prefix-no-query-batch` | Drop an old batch needed by a running query's state: I7 |
| `dataset-byte-window-metadata-prefix-no-sealed-floor` | Complete checkpoint and floor cross an unsealed batch: current recovery can succeed while an intermediate protected state is lost; I7 |
| `dataset-byte-window-metadata-prefix-no-sealed-floor-without-readers` | Same early floor with no query registration: checks the separate complete-checkpoint case |
| `transactions-two-participants-symmetry-no-create-once` | Decision overwrite still finds participant disagreement with symmetry enabled |
| `intent-roll-forward-no-intent` | A's record omits the intent: a turnover after A commits finds nothing to roll forward, while the position in A skips redelivery; eventual atomicity |
| `intent-roll-forward-no-idempotency` | Apply to B without checking the transaction id: the previous owner's apply landed before turnover and recovery applies it again; at-most-once B apply |
| `intent-roll-forward-second-writer` | A second writer commits a keyed write to a key the intent writes: the intent's B actions no longer rebase, so roll-forward is blocked with A already committed and acknowledged; eventual atomicity |
| `intent-roll-forward-second-writer-blind-rebase` | Same second writer, with the conflict ignored: the intent overwrites a write committed after the transaction's commit point; B values in commit-point order |
| `intent-roll-forward-abort-recovery` | Recovery undoes A's actions and position instead of rolling forward: an acknowledged transaction can no longer be redelivered; acknowledged transactions in both datasets |
| `intent-roll-forward-ingest-before-recovery` | A new owner ingests the next transaction before recovering a pending intent on the same key: the older intent then conflicts and is blocked; eventual atomicity |
| `intent-roll-forward-partitioned-a-only-generation` | A partition's generation is recorded only in A's head, so its turnover never moves B: the previous owner's in-flight B apply lands after the next owner has acquired the partition; no stale-generation commit accepted per partition |
| `intent-roll-forward-partitioned-cross-partition` | Partition 1's transactions also write partition 0's key, breaking the routing assumption: partition 0's intent finds an overlapping winner in B and is blocked with A committed and acknowledged; eventual atomicity |
| `intent-roll-forward-partitioned-cross-partition-blind-rebase` | Same cross-partition key, rebased without the footprint check: partition 0's intent overwrites partition 1's write committed after it; B keyed values follow commit order |
| `intent-roll-forward-partitioned-handoff-no-drain` | The next owner after a handoff ingests without rolling the partition's pending intents forward: an intent the old owner left in A at the handoff point never reaches B; eventual atomicity |
| `intent-roll-forward-partitioned-ingest-before-recovery` | A partition's next owner ingests that partition's next transaction before rolling its pending intent forward: the older intent conflicts on the partition's key and is blocked; eventual atomicity |
| `dataset-lifecycle-no-coverage` | Clear without coverage in the composed graph: I9 resurrected row |
| `dataset-lifecycle-no-upload-age` | The orphan sweep takes an upload before it has aged, while the writer can still stage it: I4 |
| `dataset-lifecycle-no-table-scope` | Dataset-wide comparison of independent allocators: valid child record refused (accepted rows still satisfy I9) |
| `dataset-lifecycle-no-commit-number` | Name maintenance states by mutation high water: I8 one name has different physical states |
| `dataset-lifecycle-no-query-log-retention` | Reclaim metadata history below the floor despite an older running query: I7 reconstruction fails even with data files present |
| `dataset-lifecycle-no-index-checkpoint` | Omit PK collection refresh in checkpoint recovery: I8 |
| `retention-no-age-check` / `-no-margin` | The writer references an old upload, or checks its age without allowing for timestamp error: a committed state references a deleted object |
| `retention-writer-clock` | The writer ages its upload on its own clock while the store's clock jumps ahead: GC deletes it after the head move and the commit lands |
| `retention-list-date` | GC ages uploads by the LIST's time instead of the head's: a commit based on an older head lands after the delete |
| `retention-reref-published` | A writer references its own upload again after publishing and removing it: GC's delete of the removed object lands under the new commit |
| `retention-reuse-found` | The writer reuses an object it finds present instead of a fresh name: a committed state references a deleted object |
| `retention-readers-no-retention` / `-stale-start` | Retention zero, or a query starts from a state confirmed longer ago than the staleness bound: a query within the retention fails |
| `retention-readers-keep-timestamps` | A takeover keeps removal times from the predecessor's clock: a query within the retention fails |
| `retention-readers-volatile-removals` | Removals live only in GC's memory: after a takeover the orphan sweep deletes a recently removed object a query still reads |
| `retention-readers-sweep-removed` | The orphan sweep ignores recorded removals: it deletes a recently removed, old upload a query still reads |
| `retention-readers-response-time` | A head confirmation is timed from its response instead of its request: a late response admits a query whose objects are already deleted |
| `retention-readers-missing-as-empty` | A missing object reads as empty: wrong rows instead of an error |
| `retention-remote-gc-blind-commit` | GC's empty commit is an unconditional write of the head it read: it lands over the writer's removal and resurrects the object, whose removal timer then deletes it under the committed state |
| `retention-readers-remote-gc-keep-timestamps` | The new GC node keeps the old node's removal times, read on a clock one tick ahead: a query within the retention fails |
| `retention-readers-checkpoint-root-omits` / `retention-readers-remote-gc-checkpoint-root-omits` | The checkpoint root omits the pending removals: after the takeover the removal is forgotten and the orphan sweep deletes an object a query still reads |
| `retention-readers-checkpoint-tail-only` | The takeover rebuilds pending removals from the records after the floor only: the same failure |
| `retention-deadline-no-margin` | GC deletes at exactly `T` after observing the removal: a reader whose clock runs slow meets a deleted object before its own deadline and fails with a missing object |
| `retention-deadline-missing-as-empty` | A read that meets a deleted object returns no rows instead of an error: wrong rows |
| `retention-deadline-all-present` | `stronger-property`: every read issued before the deadline finds its object. A read may stay in flight arbitrarily long, so no margin gives this; the failure is reported as outlived, which the design allows |
| `retention-deadline-from-start` / `-response-time` | The deadline counts from the query's start, or from the GET's response, instead of its send: a read past `confirm_sent + T` meets a deleted object before the later deadline and fails with a missing object instead of as outlived |
| `retention-deadline-ignores-deadline` | The reader never checks its deadline: a late read meets a deleted object and fails with a missing object |
| `replicas-readers-adoption-all-present` | Checks the stronger property that an adopted head references only objects present in the replica: it fails under the incremental frontier check (see below), not a removed safeguard |
| `replicas-readers-no-frontier` | The reader adopts a replicated head without checking its new objects are in the replica: a head confirmed current references a missing object |
| `replicas-readers-adopt-lower` | The reader adopts whatever the replica head shows: after an out-of-order arrival it adopts a lower head |
| `replicas-readers-replica-time` | Freshness taken from the replica head's own `LastModified` instead of a source confirmation: a head that arrived long after the source moved on starts a query whose object the replica GC already deleted |
| `replicas-readers-missing-as-empty` | A missing replica object reads as empty: wrong rows instead of an error |
| `replicas-eu-age-only` | The replica GC deletes copies by age alone, without a removal record or source check: it deletes an object the source head references |
| `replicas-eu-orphan-no-source-check` | The replica GC deletes a copy no replicated head mentions once the replica's clock is T_O past it, without a source HEAD: it deletes an object the source head references, both after an unreplicated commit and before the writer's commit of an upload on an idle head (a required witness) |
| `replicated-copy-no-frontier` | Skip the warm target's presence check. A tail commit becomes served before its new file arrives. 118,151 unique states |
| `replicated-copy-adopt-lower` | Adopt a lower head when it arrives out of order. The served position decreases. 42,057 unique states |
| `replicated-copy-missing-as-empty` | A query reads a file hidden by a replicated delete as empty and returns partial rows. 560,274 unique states |
| `replicated-copy-unchecked-checkpoint` | Serve the newest read commit at open without checking its whole state. Cold open can serve a state with a file still in flight. 4,228 unique states |
| `replicated-copy-adoption-all-present` | Stronger property: every file of a newly served state is present at adoption. A carried file is hidden by a replicated delete before the next commit is adopted. 1,139,633 unique states |
| `replicated-copy-every-final-head` | Stronger property: delivery of all versions alone guarantees catch-up. An older head arrives last and permanently hides the unread final head. 3,308,041 unique states |
| `source-ack-before-acceptance` | Acknowledge buffered changes before CAS acceptance: I2 |
| `source-position-before-data` | Separate offset record lands first: logged prefix lacks rows (I10) |
| `source-position-after-data` | Separate data record lands first, crash/redelivery appends it again: I10 |
| `source-no-redelivery-skip` | Reapply changes already covered by logged position: I10 duplicate append |
| `source-idle-ack-applied` | Acknowledge the source at the applied floor instead of capping it at the recorded position: an idle position credited but not yet recorded is acknowledged (I2) |
| `source-idle-reconnect-applied` | Start a replication connection at the applied floor instead of the acknowledged position: the client seeds its acknowledgement from the start and acknowledges past the recorded position (I2) |
| `commits-restart-no-persist-before-send` | Send without persisted attempt identity; restart forgets it and applies the logical write again: I2 |
| `unknown-action-skip` | Ignore unsupported append: replay differs from serial oracle (I11) |
| `commit-no-copy` / `storage-no-exists` | Evict before the immutable batch exists: I4 |
| `commit-no-observed` | Seal a planned head: I8 replay equality |
| `storage-no-stable-cut` | Head-dependent cut: I4/I8 exact bytes |
| `storage-no-final` | Seal a non-final batch: I4/I8 exact bytes |
| `storage-no-range` | Index a different range from the dropped records: I4/I8 exact bytes |
| `storage-gc-early` | Delete below a floor as soon as the collector stamps it, without waiting a retention: a reader of an older head, still within its retention, finds its batch or checkpoint gone (I7) |
| `storage-no-published` | GC uses an unpublished checkpoint: I7 |
| `storage-no-missing` | Skip missing history instead of reopening: I8 |
| `txn-no-reservation` / `txn-overlap-no-reservation` | Allow conflicting records or other transaction ids through reservations: visible replay divergence (I6/I8) |
| `txn-no-roots` | Collect unresolved Prepare objects: I4 |
| `txn-no-matching` / `txn-overlap-no-match` | Resolve without the matching pending identity: visible replay divergence (I6/I8) |
| `txn-no-create-once` | Overwrite the durable decision: I6 participant disagreement |
| `txn-no-reader-log` | Interpret a prefix using the external decision: I6/I8 |
| `commit-no-cas` | Publish against a changed base: I1 |
| `commit-no-lease` | Rebase a stale owner's condition without its lease check: I3 |
| `commit-no-identical` | Retry different bytes with the original condition: I5 |
| `commits-no-resolve-before-retry` | Treat an unreadable head as rejection and retry a fresh id: I2 acknowledged logical write exactly once |
| `commits-failed-resend-rejects` | Read a failed identical resend as rejection and send a new attempt: the original landed, so I5 resolution is unsound and the write is applied twice (I2) |
| `commits-retry-expiry-no-horizon` | Treat no retained evidence past the horizon as rejection and retry a fresh id: logical write never applied twice (I5 also fails) |
| `standby-no-generation` | Takeover acquires the lease object and reads the head without raising its generation: a paused writer resumes and its stale-generation commit is accepted; two instances also commit under one head generation |
| `standby-early-acquire` | A standby acquires before expiry while the holder renews: two instances hold unexpired leases (and a healthy holder loses its lease). `standby-early-safety` shows the generation in the head still prevents stale commits and double application |
| `standby-no-renew` | The holder never renews: a healthy holder loses its lease; availability also fails when the standby pauses |
| `standby-slow-load` | A new holder loads its logs for any number of ticks before it takes the head over, renewing meanwhile: it keeps its lease, and safety holds. Availability then waits for the load, so the lease-duration bound is not checked |
| `standby-slow-load-renew-after-load` | The slow-load holder renews only after its takeover: a load that outlasts the lease lets a healthy holder lose its lease |
| `standby-local-files` | Leave committed data files on the committing instance's disk: a standby read or a takeover needs a file it cannot read |
| `write-units-grouping-groups-unopened` | Group a dataset that never opens: the unit never completes and no instance writes the dataset that opens |
| `write-units-grouping-partial-own-lease` | Take a unit's members' own leases one by one and keep those taken: an instance holding one dataset's own lease and the unit's holder holding another's each wait for the other, and a dataset that opens is never written |
| `write-units-grouping-no-own-lease` | Write a unit's members under the unit lease alone: an instance that leases a member on its own writes it too |
| `write-units-grouping-declined-no-own-lease` | An instance whose copy of one member is refused operates on another member alone (a drop, or the rebuild after it) without that dataset's own lease: the unit's holder writes the dataset's data meanwhile |
| `standby-reads-response-time` | The writer's gate counts D from its renewal's response instead of its send: a late response keeps the gate open after another instance took over and committed, and the old writer answers without that commit |
| `standby-reads-install-unchecked` | A takeover installs the writer it opened without comparing it with what the instance has followed since: its local state goes back behind the later writer's commit |
| `standby-reads-install-recreate-any-incarnation` | A takeover installs its writer whenever the writer's incarnation differs from the one its instance follows: a writer opened on the dropped log replaces the log created again, which the instance had already served, and its local state goes back |
| `standby-reads-install-recreate-refuse-incarnation` | A takeover discards its writer whenever the writer's incarnation differs from the one its instance follows: a replica that has not read the log created again refuses a writer that is ahead of it, a needless refusal that recurs at every attempt until the replica reads the new log |
| `standby-reads-install-recreate-lease-compare-generation` | A takeover compares generations across incarnations too: a replica that followed the dropped log at a higher generation refuses the writer of the log created again, a needless refusal that recurs until the new log's generations pass the old one's |
| `standby-reads-no-gate` | The writer answers locally whenever it believes it holds the lease: after a missed renewal and a takeover it answers without the new writer's commit |
| `standby-reads-from-written` | The taker counts D from the version's store timestamp, which may lag by 1 against its own clock, instead of from first receipt: it takes over while the old writer's gate is still open. With an exact timestamp this rule would hold, since a version is written no earlier than its renewal was sent |
| `standby-reads-clock-rate` | The instances' clocks differ in rate by 1 tick over a lease duration and the gate has no margin: the taker's D ends before the old writer's, so their gates overlap and a local answer misses the new writer's commit |
| `standby-reads-reclaim-missing-as-empty` | A local read that meets a deleted file returns no rows for it instead of an error: wrong rows |
| `standby-reads-boot-clock-suspend-monotonic` | The gate is timed on the process clock, which stops while the host is suspended: the writer wakes after a takeover believing its gate open and answers without the new writer's commit |
| `standby-reads-boot-clock-no-rate-margin` / `-short-rate-margin` | The boot-clock gate closes at `renewal_sent + D`, or one tick short of the margin: the writer's slow clock and the taker's fast one overlap their gates and a local answer misses the new writer's commit |
| `standby-partition-no-self-fence` / `standby-partition-current` | A writer cut off from the location keeps the source consumer until it reaches the location again: the new lease holder takes over but cannot ingest past the grace (availability fails too). `standby-partition-current` is the same graph declared `current-defect`: the current code releases the consumer only once the old writer learns it was demoted (#16757) |
| `standby-serves-buffer` | A writer serves the change it applied but has not committed (the visibility #16238 removed): a read shows rows beyond the committed head |
| `standby-demoted-keeps-buffer` | A demoted writer keeps its uncommitted buffer and serves it beside the head (#16931): after the new writer commits the same change, the read shows it twice |
| `object-names-generation-only` | Name objects by generation and counter only: two units at one generation create one name with different bytes |
| `object-names-no-generation` | Name objects by unit and counter only: successive holders of one unit create one name with different bytes |
| `object-names-reuse-unit-id` | Give a retired unit's id to a new unit, whose generation restarts: the new unit creates a name the retired one already holds |
| `data-files-no-upload-before-commit` | A commit names files whose upload has not returned: the head names a file the store does not hold; committed files exist |
| `data-files-no-committed-read` | The reader lists the store instead of reading the head: it fetches an uploaded, uncommitted file; reader sees only committed files |
| `data-files-no-resolve-by-head` | An unknown outcome resolves as aborted when the head lacks its files, without waiting for the head to move past the request's base: the request lands afterwards; unknown outcome resolves all-or-nothing |
| `data-files-intent-sweep-ignores-intent` | The lease holder's sweep deletes an unnamed file its own write still holds: the write's commit then names a file the store no longer holds; committed files exist |
| `data-files-intent-adopt-by-listing` | A commit names every unnamed file the store lists, as a maintenance pass that derives its file set from a listing would: it publishes an upload a crashed writer abandoned, and the reader fetches it; aborted or abandoned upload never visible to a reader |
| `data-files-retire-whole-snapshot` | Retiring a still-live carried file starts its timer before its actual removal; a later removal can therefore delete it within T of a local scan’s start |
| `data-files-retire-3-retires-carried` | A compaction also retires the file it carries in place: the sweep deletes a file the live set still names; carried or shared file never deleted while live (committed files exist and the I15 timing check also fail) |
| `data-files-retire-local-ignores-retention` | The sweep ignores T for a local scan: its next fetch within T finds the file gone; local scan within T finds every file (the I15 timing check also fails) |
| `data-files-retire-remote-ignores-retention` | The sweep deletes a retired file as soon as it observes the removal: a remote reader confirms a head naming the file, the removal commits, the sweep deletes it, and the reader's first fetch, within T − S of its start, finds it gone; remote reader within T − S finds every file (the I15 timing check also fails) |
| `data-files-retire-forget-early` | The sweep commits `ForgetRetired` before its deletes return: a file the forget took out of the retired set is still stored, and nothing will delete it if the delete then fails; forgotten file leaves nothing behind |
| `data-files-retire-ignores-restore-hold` | The sweep runs while a restore point copies: it deletes a file the restore point has yet to copy; restore point copies every file |
| `data-files-retire-sweep-uncommitted` | The sweep plans from its process's view with its own removal in flight applied, as if the record had committed: the removal has not landed, and the deleted file is still live; committed files exist |
| `data-files-retire-prepared-orphan-ignores-reservation` | The orphan sweep runs while a prepared transaction reserves the table: after the Prepare's response clears the writer's intent, the transaction's upload is named only by the prepared record, and the sweep retires it; the resolve makes it live while it stays retired, and the retirement sweep deletes it; committed files exist |
| `data-files-retire-orphan-deletes-directly` | The orphan sweep deletes what its writer's view does not name instead of retiring it by a commit: a writer fenced by a takeover it has not learned of, whose view predates the new holder's commits, deletes a file the new holder committed; committed files exist |
| `data-files-retire-lean-staged-carry-unchecked` | The compaction carries its staged file without checking it against the head it is sent on: a record removes the file, the sweep plans its delete, the compaction names it again, and the delete lands; committed files exist |
| `index-runs-register-before-files-live` | A data commit registers the uploaded run before its data files go live. The run must cover files that are live in that record |
| `index-runs-delete-while-live` | A run file is retired while its data files are live (a merged-away or stray run deleted at once) and a registration checks nothing: the run is built again under the same name, rewritten and registered, and the delete then lands; registered run's file exists |
| `index-runs-skip-retired` | A run file is retired while its data files are live, and a registration is refused only while the name is retired: the delete removes the rewritten file, the name is forgotten, and the run is registered with no file; registered run's file exists |
| `index-runs-manifest-not-readable` | A file named only by the manifest of a snapshot not yet live counts as gone: a run over it is retired, the snapshot goes live, the run file is deleted and forgotten, and the run is registered with no file; registered run's file exists |
| `index-runs-in-flight-unseen` | A writer judges a file its own process holds as an upload gone, as a provider that does not share the record of the provider it replaced would: a run over the upload is retired, the upload is committed, the run file is deleted and forgotten, and the run is registered with no file; registered run's file exists |
| `index-runs-persist-forgotten` | Retirement waits for a gone data file, but a registration does not check for one: a build that finished after its file was gone rewrites a name a delete in flight then removes, and is registered; registered run's file exists |
| `reads-token-wait` | Answer a query from any cached head at or past the client's commit number: read-your-writes holds, but a commit that completed before the query started is missing |
| `reads-response-time` | Count freshness from the GET response's arrival: a late response to an old GET looks fresh and misses a completed commit |
| `reads-tick-only` | Compare freshness by tick alone with S = 0: a head fetched earlier in the query's tick answers it and misses a commit that completed before the query started |
| `commits-etag-repeat` | Reuse an earlier store tag for a later head: I1 unique accepted position |
| `seq-order-maintenance-draw` | Maintenance draws ahead of the buffer and publishes first, then permits the lower buffered record: I9 resurrected row after a later compaction |
| `seq-order-no-shift` | Independent CAS loser retries its unchanged lower sequences: I9 resurrected row after compaction |
| `seq-order-drawn-cutoff` | Compaction clears deletes through an allocated sequence rather than its captured committed cutoff: I9 resurrected row |
| `seq-order-non-uniform` | Independent writer wins; loser assigns separate operation blocks in reverse buffer order (upserts keep delete < insert): I9 earlier value wins |
| `naming-no-commit-number` | Name distinct retained states/checkpoints by mutation `seq`: state identity and I8 |
| `table-seq-no-table-scope` | Compare independently allocated table sequences dataset-wide: valid record refused; accepted records still satisfy I9 |
| `delete-coverage-no-cold` | Omit cold files from coverage: I9 resurrection |
| `pk-index-checkpoint-no-refresh` | Retain an older PK-index reference after checkpoint/record GC: I8 recovered keys disagree |

`txn-no-owner-resolve` is a safety-preserving restriction: its required outcome is
no safety failure and no non-owner-after-turnover witness. It checks a lost helper
capability, not a temporal liveness theorem. Other `sometimes` properties document
reachable schedules, not fairness.

Different participants may expose their Resolve records at different times, as
the specification permits; these checks do not promise atomic cross-dataset reads.

I1–I9 refer to the specification's table, with descriptive suffixes narrowing each
check. Model-specific predicates include reservation diagnostics, well-formed
transaction prefixes, cleanup possibility, and visible/reader/recovery replay
comparisons against an independently filtered serial prefix. Exact-byte comparisons
also cover payload preservation. The commit model’s I2 predicate strengthens the
specification’s acknowledgement rule to exactly one accepted attempt per
acknowledged logical write. Replay checks correspond to I8; transaction prefix
independence corresponds to I6. This is not full coverage of every clause of I1–I8.

The `seq-order` composition compares sequence-based row/tombstone visibility to
an independent serial oracle that assigns each key its last logically committed
value. Upserts draw a delete sequence and a higher insert sequence; deletes draw
one. A buffer can contain repeated keys and is published as one `[seq_lo, seq_hi]`
record only after exact-base CAS acceptance. Readers cover the current state and
every retained committed prefix; buffers never enter reader state. I8 compares
incremental physical state to cold replay at every prefix (shared physical apply
helpers, separate from the logical I9 oracle).

Compaction captures committed rows and cutoff, retains each visible key's latest
version, inherits symbolic input-file ranges, then replaces only its captured
inputs and clears tombstones at or below that cutoff. Tail files survive. Its
publication abstracts atomic rebase, current-input validation and successful CAS;
stale maintenance CAS delivery is not separately scheduled. Two maintenance rounds
allow an out-of-order buffered delete to encounter a later committed cutoff.
Maintenance ranges are inherited metadata, not fresh mutation sequences; they do
not advance the head high-water mark in safe runs. The maintenance-draw control
also admits the resulting lower buffered record instead of blocking or shifting it.
The non-uniform control demonstrates that independent renumbering can lose operation
order; it does not establish that every order-preserving non-uniform mapping is unsafe.

This is bounded I9 coverage for absolute-value upserts/deletes on two keys with
buffering, maintenance and independent/conflicting writer races. It does not model
relative updates or predicate-read conflicts in that composition, real files or PK/deletion-index stamping,
sequence overflow, persistent snapshot-token reopen, or combine I9 with the separate
transaction, lease, byte-storage and GC compositions. Conflict re-planning redraws
sequences for the same absolute-value logical operations. Safety does not prove
fairness or eventual completion of every buffered window.

Identity separates commit numbering from mutation sequences;
checkpoint creation itself is an object write, not an accepted state change.
The table model checks actual per-key values, per-table record ranges and
high-water marks; it has one writer and no buffered CAS losers. A refused record
is a safety counterexample, not a fairness theorem.

Coverage tracks one symbolic row per file, with an inherited minimum sequence
and a deletes-applied-through cutoff (absent on fresh files). Warm compaction
never rewrites the cold file. Promotion applies deletes. Clearing checks all
live files whose minimum sequence is at or below the tombstone. The graph does
not model stale asynchronous rewrite publication.

The PK index refreshes as a checkpoint collection.
The graph does not model asynchronous index construction or real index bytes.

`retention` and `retention-readers` are the only single-location reader and
garbage-collection protocol. Readers never write: a query starts from a head confirmed within the
staleness bound S of when its GET was sent, and every object it needs survives at
least T - S, because each was live at that confirmation and GC deletes a removed
object only T after observing its removal. The removal stays recorded in durable
state until the delete, so a new GC after a takeover still knows it, and the
orphan sweep skips it. Every read returns the referenced object or fails the query.
Uploads that never committed are collected by age instead of by generation, and
every age is a difference of two store timestamps: GC deletes an unreferenced
upload once the head it read is T_O past the upload's `LastModified`, and the
writer refuses its own upload once its CAS base is T_O minus a margin past a lower
bound on that upload's time. A commit landing after GC's read is based on that head
or a newer one, so the writer would have refused it. GC's empty commit lets an idle
head's time advance; it is needed for progress, not for safety. A writer references
an upload of its own only until it is published; after that, only while it is live
in the base. Every object has a fresh name, so nothing is reused by finding it
present. Removal timers are GC's local durations and restart at takeover; no
other clock is compared across machines. The graph is split in two to stay
tractable: the writer graph checks references with timestamp skew, and the reader
graph adds one query with a late GET response and stops once that query settles.
Other graphs abstract this contract: a query is protected from its start until it
expires, and the orphan sweep takes only an upload that has aged, which the writer
can no longer reference.

The remote-GC siblings move GC to another node. Its empty commit is a CAS on the
head version GC read, so it loses to any commit that lands first and is retried
from the new head; the writer's commits likewise lose to it. A blind empty commit
overwrites the head GC read and can resurrect an object the writer removed in
between, whose removal timer then deletes it under the committed state. A second
GC node takes over the GC lease, rebuilds the pending removals from durable state
and restarts every timer on its own clock; the first node's issued deletes land
afterwards and are harmless, because each was already safe when it was decided.
GC observing a removal is modelled at the commit that records it, the earliest it
can happen. The checkpoint siblings make removals durable only as records after
the floor and as each checkpoint root's pending-removals list. A checkpoint writes
every removal whose object is not yet deleted into the root and drops the records
below the floor; a takeover rebuilds the pending set from the root with the later
records applied. A root that omits pending removals, or a rebuild from the records
after the floor alone, forgets a removal, and the orphan sweep then deletes an
object a query still reads. The reader graphs of these siblings stop the clock
earlier (7, or 6 with both) to stay tractable.

`retention-deadline` checks the replica side of that contract where GC and the
reader each time on their own clock. The query stamps its state with when its
head GET was sent and stops before any read once `sent + T` has passed on its
clock; GC waits `T + margin` from first observing the removal on its clock.
GC's clock is the time axis, and the reader's measures every interval within
SKEW of it, gaining by jumping ahead and losing by holding while GC's ticks.
The head GET is served when it is sent, the earliest it can be, so the removal
may commit at once. A read is issued and served arbitrarily later, as nothing
in the code bounds it; one that meets a deleted object fails, and the scan
reports any input error arriving at or after its deadline as outlived. The
margin is SKEW, the smallest that works: GC's delete lands no earlier than
`sent + T + SKEW` on its clock, when the reader's clock, slow by at most SKEW,
has reached `sent + T`, so every read that meets a delete is reported as
outlived, however long it was in flight. With no margin a slow reader clock
meets a delete first (`-no-margin`). That every read issued before the
deadline finds its object is stronger than the design promises and fails
(`-all-present`).

`replicas` and `replicas-readers` add a read-only replica location. Nothing commits
to the replica and source deletes do not replicate, so only the replica GC removes a
copy. Replication copies each object and each head version independently, so a head
can arrive before its objects and a newer head before an older one; the replica head
key then regresses to the older version. A reader adopts a head only if it is newer
than the one it holds and every object it newly references answers a HEAD in the
replica; it waits otherwise. A replica alone cannot show its lag, so freshness is a
conditional GET on the source head, timed from when it was sent. A head confirmed
current was live at the source at that time, so every object it references was
neither removed nor deleted there, and the replica GC has no removal or 404 to act
on: the query is protected for T - S from its start, as in the retention graph.
Replication lag does not shorten that window; it consumes S instead, because a
reader whose replicated head is behind the source cannot confirm it and cannot start
a query until a newer head and its objects arrive. The replica GC starts a removal's
timer when it reads the removal in the replica head, which is no earlier than the
removal at the source, and sweeps a copy no replicated head mentions only once the
source returns 404, which is permanent because names are never reused. An orphan the
source has not swept may still be committed, so the replica's own clock cannot age
it: on an idle head the writer commits an upload the replica's clock calls old.

The model also checks two simplifications. `replicas-readers-source-404-only`
deletes any copy the source returns 404 for, with no removal timers: queries stay
protected, because the source deletes a removed object only T after its removal.
`replicas-orphan-head-age` sweeps an unmentioned copy once the replica head's
`LastModified` is T_O past it, the source sweep's rule applied to the replicated
head: the writer's base is at least as new as any replicated head, so it would refuse
that upload, and no HEAD to the source is needed.

The design's frontier check covers only newly referenced objects, and
`replicas-readers-adoption-all-present` shows it does not ensure every object of an
adopted head is in the replica. The reader adopts v1 holding o; v3, which removes o,
arrives before v2; the replica GC deletes o T after reading the removal; v2 arrives,
the replica head regresses to it, and the reader adopts v2, which carries o from v1
and so is not checked. The head is already superseded at the source, so it can never
be confirmed and no query reads it: the checked guarantee is that a head confirmed
current references only replica objects. HEADing every referenced object at adoption
would restore the stronger property at one request per object.

### Read replicas on a replicated copy

`replicated-copy` uses no source GET or replica collector. The writer and
collector use the source, and replication delivers the source delete after it
is issued. Data and log objects, heads and the delete marker arrive
independently. A delivered marker hides the older data version even if its
copy arrives later. A log object represents a batch, spilled record or
checkpoint page. The graph models one incarnation, data-file retirement,
and two checkpoint floors. It keeps log objects once delivered and treats
one poll or presence check as atomic.

The bounded writer starts at a checkpoint containing A, commits an empty
record, adds B, and removes A. In the main run the last commit is also a
checkpoint. The reader reads a head's listed log objects all or none, at
an open and at a poll, and retries while one is missing. At cold open, or
after the floor passes the served commit with no target, it checks only the
newest read commit in the new window. It stays unready at cold open, or
keeps serving the old state after a floor jump, until its target's whole
state is present. The retired-tail run keeps the original checkpoint and
reaches the final commit after A has been deleted.
During following, the reader serves its current state while checking one
target. It selects the newest read commit ahead of the served position
when it has no target or after adopting one, and keeps a target across a
floor jump. A target is never given up, so one that waits for an object a
replicated delete has hidden is never served. Both held runs reach that
state and check eventual catch-up for every other path where the final
head remains visible or was read.
In the `replicated-copy-every-final-head` control, an older head version
shown last hides the unread final commit until the writer commits again.

The presence check covers the target's whole state. During ordinary following,
a carried file can already be missing if its source deletion has replicated.
The main run reaches an error from a query on a state adopted
with a missing carried object. Queries check their pinned version's files and
return full rows or an error. From query start, protection lasts for the writer's
retention minus the copy's lag, if positive. The main run also reaches an error
from a query that keeps an older version pinned after the replica catches up
within T.

## Data-file retirement and reader protection

The `data-files-retire*` runs check per-file retirement of committed data
files (I15). Data files sit flat per table, and a record changes the live set
by name: `RemoveFiles` and `ReplaceFiles` remove files, and a compaction names
the files it carries in place, so several commits can name one file. The
record that removes a file retires it, in the same record; a carried file is
never removed, so it is never retired, and shared files need no rule of their
own. Only the lease holder sweeps, and only from committed state: it declines
while its own commit is outstanding (its view would include a change that may
not land), while a prepared transaction reserves the table, and while a
restore point holds deletions. It deletes a retired file by name, never by
listing, once T has passed on the timer it
started when it first observed the removal; it commits `ForgetRetired` for
those files only after every delete it sent has returned. Deletes of a sweep
that crashed, was taken over or had a delete fail can land later; the files
stay retired, and a later pass deletes again (a missing key is a no-op) and
forgets them. A local scan captures the head in one step (S = 0) and is
protected only by T, like the remote reader’s T − S window. Later reads may
fail; any bytes returned must still match the captured committed file. The orphan sweep (the `data-files-intent` rule) treats a retired
file as named until its forget, and declines while a transaction is prepared.
It deletes nothing itself: it retires a file it judges unnamed by a
`RetireFiles` commit, conditional on the lease generation, and the retirement
sweep deletes it after T. The judgment comes from the sweeping writer's view,
which for a writer fenced by a takeover it has not learned of predates the new
holder's commits; the commit's refusal is what keeps that judgment from
deleting anything (`data-files-retire-orphan-deletes-directly` is the control).

The properties, per file:

| Property | Checked as |
|---|---|
| A data file is deleted only after the record that removed it, and not before T has passed since then | When a delete or orphan sweep removes a committed file from the store, the record that retired it exists, the file had left the live set, and the clock is at least T past the tick it left (a ghost kept apart from the sweep's own timers) |
| A carried or shared file is never deleted while live | No delete lands on a file the live set names |
| A local scan within T finds every file | Every fetch before T after local head capture returns its file; later fetches may fail |
| A remote reader within T − S finds every file | Every fetch of the remote query less than T − S after it started returns its file; later fetches may fail |
| A restore point copies every file | Every copy returns its file |
| A forgotten file leaves nothing behind | No file whose `ForgetRetired` committed is still stored |
| Retired files reclaimed at quiescence once T has passed | Bounded, not a liveness proof under fairness: when a lease holder runs with no commit outstanding, no local scan, restore point, remote query or prepared transaction, and only new work, faults or the clock remain enabled, every retired file is waiting out T on the holder's timer. It assumes an unknown commit outcome is eventually resolved; a holder whose outcome stays unknown never sweeps |

All retirement graphs have retention T and a logical clock. The local graphs
(`data-files-retire`, `-3`, `-prepared*`) capture a scan with S = 0 and include
restore points; `remote` graphs instead include a reader on another instance
with staleness S. The clock advances while a holder timer or either query runs.
At three uploads the restore point is omitted; the remote graph also omits
crashes. The two-upload graphs cover both.

Findings and limits:

- Retiring whole snapshots (`data-files-retire-whole-snapshot`) can start a
  carried file’s timer while it is still live. A later removal can then delete
  it within T of a local scan’s capture. Per-file retirement starts the timer
  only after the sweep observes the actual removal.
- With the retirement sweep running while a transaction is prepared
  (`data-files-retire-prepared-lean-3-retire-ignores-reservation`), every
  property still holds: a prepared record applies nothing to the retired set
  until its resolve, and no prepared action makes a retired file live again.
  The reservation matters for the orphan sweep and for the forget record,
  which a reserved table refuses.
- One process sweeps at a time; local scans, restore points and the sweep
  share a process. A reader on another instance is modeled only through T and
  S; holds of another instance (a standby's restore point) are not. Files are
  never made live again once removed. Local head capture is one step; file reads
  may happen later and are guaranteed only within T. The orphan sweep has no age floor here. Deletes go one
  key per request; batching and forgetting per batch are not modeled.

## Compactions handed out by the publisher

`compaction-handout` checks a proposal the engine does not implement: the
publisher hands files of the current snapshot to other instances, claims them in
its own memory, and commits the swaps they send back under the `ReplaceFiles`
guards. It has four files at the start, two workers and two hand-outs. `bound` is
the number of disturbances on one path: at most one append, one full rewrite, one
expiry, one crash and one takeover, two deletes, and one second send per
hand-out. It checks safety only: no run shows that a backlog drains. It has no
merges of protected snapshots (`compaction-handout-protected` does), no bake, and no
deletion of a replaced file's object.

| Run | Changes | Fails |
|---|---|---|
| `compaction-handout` | Nothing: deletes name a file and a row, and commit at once | Nothing |
| `compaction-handout-keyed` | Deletes name keys and are buffered before they commit | Nothing |
| `compaction-handout-reached`, `compaction-handout-keyed-reached` | Record what each path went through; every witness must be reached | Nothing |
| `compaction-handout-no-claims` | No claims | Nothing: the guards alone keep the rows |
| `compaction-handout-work` | Adds that no swap loses its inputs to another without a fault | Nothing |
| `compaction-handout-work-no-claims` | The same, without claims | That property: two workers merge the same files |
| `compaction-handout-no-input-guard` | The commit does not check that every input is live | A row is visible twice, or comes back |
| `compaction-handout-no-applied-deletes-guard` | The commit does not compare the deletion vectors the output applied | A deleted row comes back |
| `compaction-handout-sweep-ignores-hold` | The orphan sweep retires a received swap's output | A live file's object is gone |
| `compaction-handout-holds-retired-output` | The publisher takes a swap whose output the sweep already retired | A live file's object is gone |
| `compaction-handout-sweep-deletes-directly` | The orphan sweep deletes with no record in the log | A live file's object is gone |
| `compaction-handout-delete-on-refusal` | A worker deletes its output when a swap is refused | A live file's object is gone |
| `compaction-handout-keyed-reads-buffered` | A worker applies a delete that is not committed | A row is gone while its delete may still be dropped |

`compaction-handout-protected` checks the merges of protected snapshots the engine
hands out, whose swaps are buffered and ride on the commit of the publisher's next
writes. It has three protected snapshots at the start and two hand-outs. `bound` is
the number of deletes, upserts, and inserts that record no delete because their key
has no live row. A write waits in the publisher's memory and can
commit after later ones, everything buffered can be lost once (a failed commit or a
takeover), and the bake's prune can run at any step. It has no objects, holds, claims
or answers, which `compaction-handout` has: any two protected snapshots can be handed
out, and their swap can arrive at any time and any number of times.

| Run | Changes | Fails |
|---|---|---|
| `compaction-handout-protected` | Nothing | Nothing |
| `compaction-handout-protected-reached` | Records what each path went through; every witness must be reached | Nothing |
| `compaction-handout-protected-no-input-guard` | The publisher does not check that every input is live | A row is visible twice, or comes back |
| `compaction-handout-protected-checks-committed` | It checks the inputs in the committed state, without the swaps it has buffered | One record carries two swaps of one input: a row is visible twice |
| `compaction-handout-protected-cutoff-ignores-memory` | The cutoff can be above a delete that is only in the publisher's memory | The deleted row comes back |
| `compaction-handout-protected-cutoff-at-landing` | The output's watermark is the newest delete when it lands | A row deleted during the merge comes back |
| `compaction-handout-protected-hands-out-above-cutoff` | An input's watermark can be above the cutoff while a delete is in the publisher's memory | A live row is hidden by its own upsert's tombstone |
| `compaction-handout-protected-reads-older-head` | The worker reads the deletes of a head older than the hand-out | A deleted row comes back |
| `compaction-handout-protected-prunes-unchecked` | The bake prunes deletes without checking the live snapshots | A deleted row comes back |

## Checkpoint packs

The `checkpoint-packs*` runs check how a checkpoint keeps the pages of older
checkpoint objects, and how the collector deletes those objects. The writer
stages a checkpoint from the floor's: a page whose content the floor's
checkpoint uses is kept by reference (the object that holds it), and every
other page goes into the new checkpoint's own object, which is created in one
write. The writer may also write a used page again into its own object
(repacking), which covers the implementation's rules for sparse objects and
objects beyond `MAX_PACKS`; it may abandon an attempt before or after the
write. Recording a checkpoint moves the floor. The collector chooses a floor
that came due and deletes the objects written at or below it, other than the
floor's own, that the floor's checkpoint does not reference. A fenced
writer's delayed upload can create a deleted object again with other content
(`Recreate`); its digest is not the one the head published with the floor, so
the collector treats it as gone. A reader polls the floor and later reads its
checkpoint's objects; one whose checkpoint is below the floor collected at
polls again, which the `window` family's retention covers.

| Property | Checked as |
|---|---|
| Retained checkpoints are whole | Every object the checkpoint collected at, or any recorded checkpoint above it, needs (its own and those it references) is present with the content it saw |
| A retained checkpoint reads whole | A reader of a retained checkpoint finds all its objects |
| A page is listed again, a listed page is repacked, an object below the collected floor is kept for its pages, an abandoned attempt's object is collected | Reachable (`sometimes`) |

Bounds: three attempts, two page contents. `checkpoint-packs` holds
exhaustively (304,554 states). Controls, each failing "retained checkpoints
are whole":

| Run | Removes |
|---|---|
| `checkpoint-packs-reuse-found-present` | keep only what the floor uses: a page is kept from any object found present, though the collector may have chosen it |
| `checkpoint-packs-reuse-older-floor` | the chain: a page an older recorded checkpoint uses is kept though the floor's does not use it, so the floor collected at does not protect its object |
| `checkpoint-packs-collect-below-floor` | the references: every checkpoint object below the floor is deleted, as if each held only its own checkpoint |
| `checkpoint-packs-collect-ignores-floor` | the floor bound: objects written above the floor, by an upload still running, are collected |
| `checkpoint-packs-collect-trusts-recreated` | the digest check: a collector reads a checkpoint object created again at its floor as the floor's, and collects objects later checkpoints use |

Limits: one writer, besides a fenced one re-creating a deleted object;
staging, uploads and recording are one attempt at a time, as the catalog runs
them; page order, byte ranges and index checks are not modeled (the headlog
tests and the seeded pack sweep cover them); time is not modeled, the
`window` family covers it.

## Replaced snapshots as deltas

The `snapshot-deltas*` runs check how a table's state keeps a snapshot that a
record replaced (#17333). Live snapshots keep full manifests; a replaced one is
a delta from the current snapshot after the record (its own entries, the files
it lacks, and its ranges as a default plus exceptions), and resolves through a
chain of deltas to a live manifest. Appends, upserts and removals change the
current manifest in place, after rebasing the deltas that resolve through it,
and bump its version. A compaction is planned, possibly on another node, then
published as a carry of the planned snapshot that names the version it read;
`apply` refuses a stale one and the node re-plans. A replaced snapshot may be
protected again (refused while it names a retired file) and replaced again
when the protection is dropped; each departure keeps its delta under a new
generation, and the sweep times and forgets a snapshot by snapshot and
generation.
The sweep forgets a replaced snapshot strictly after T on its own timer, with
the snapshots that resolve through it. A separate file pass, on its own timers,
forgets a retired file strictly after T, with every kept snapshot whose delta
names it and those resolving through them. A restart loses the timers.

The oracle is each snapshot's manifest when a record replaced it, recorded by
that record and never derived from a delta. A query of a snapshot protected
again checks that manifest exactly, since nothing changes it in place. A query
of the current snapshot checks that each file it captured keeps its entry,
since appends grow it in place; an in-place upsert or removal of a file drops
that one file from what the current snapshot's queries captured.

| Property | Checked as |
|---|---|
| A query resolves its snapshot's manifest exactly within T | In every state, every query started at most T ago resolves its snapshot: a replaced or protected-again one to exactly its manifest when it was replaced, and every one to every entry it captured that no in-place change has touched since. A query is dropped once T has passed, and the running queries are kept sorted, so the order they started in is not state |
| Every kept replaced snapshot resolves | No delta's chain reaches a forgotten snapshot |
| Every kept replaced snapshot resolves to the manifest it had when replaced | In every state, every kept replaced snapshot resolves to exactly the oracle recorded when it was replaced |
| A live file's range covers its commit sequences | Every file of a live snapshot carries a range that contains its own sequences (an append's `seq`, a merge's inputs' range) |

Bounds: three files, four snapshots, three ticks with T = 2, one in-place
upsert or removal, and one compaction plan at a time. A restart and a revival
together do not fit the checker's time cap, so the runs that must hold split
them: `snapshot-deltas` has two queries and one restart, and
`snapshot-deltas-revival` has one query and one replaced snapshot protected
again. A restart only clears the sweep's timers, which delays a forget; a
revival keeps the snapshot under a new generation, which restarts its timer;
neither shortens the other's wait. The controls, which fail fast, have two
queries, one restart and one revival. With three ticks and T = 2, only what a
pass observed at tick 0 can be forgotten, so each run has one forget epoch and
nothing happens after it. `snapshot-deltas-file-forget-keeps-snapshot` fails
only the kept-manifest property, not the query property: no query within T
reads the snapshot left without its file. The route by which production read
one, memory naming a snapshot older than T, is not modeled.
`snapshot-deltas` holds exhaustively (72,521,203 unique states, about 76
seconds), and so does `snapshot-deltas-revival` (61,880,401 unique states,
about 65 seconds). Controls:

| Run | Removes | Fails |
|---|---|---|
| `snapshot-deltas-forget-at-departure` | the delta: a replaced snapshot is dropped by the record that replaces it | resolve: two appends, plan, query, publish |
| `snapshot-deltas-forget-ignores-retention` | the timer: the sweep forgets a replaced snapshot when it first sees it | resolve: query, append, restat, sweep |
| `snapshot-deltas-drops-ranges` | ranges: carried files take the successor's range | resolve: three appends, plan, query, publish |
| `snapshot-deltas-drops-changed` | own entries for files the successor changed | resolve: three appends, restat, query, restat |
| `snapshot-deltas-no-rebase` | the rebase before an in-place change | resolve: query, append, restat, append to the successor |
| `snapshot-deltas-carry-no-version-check` | the carry's version check | range: two appends, plan, append, publish |
| `snapshot-deltas-timer-by-id` | the generation in the sweep's timer key | resolve: append, restat, sweep, protect again, three ticks, query, unprotect, sweep |
| `snapshot-deltas-file-forget-keeps-snapshot` | forgetting the kept snapshots whose deltas name a forgotten retired file | kept: append, restat, remove, file pass, three ticks, file pass |
| `snapshot-deltas-no-cascade`, `snapshot-deltas-no-cascade-revival` | the cascade on forget | resolves: two appends, two restats, remove, file pass, three ticks, file pass. The snapshot pass alone never needs the cascade (one that resolves through S was replaced before S, so it is due no later), but a file an in-place change retired may be named only by a later snapshot's delta, which earlier snapshots resolve through |

Limits: one table; one compaction plan at a time, which merges the two oldest
files and stamps one range on the rest; leases and the head CAS are not
modeled (`remote-maintenance*` covers them); a delta's successor is always the current snapshot after the
replacing record, and a protected snapshot is never changed in place; checkpoint encoding is not modeled, the state is.
At these bounds no delta needs a range exception: a compaction leaves one
shared file, which either range choice covers, so "a delta keeps a range
exception" is not reached. Exceptions are checked by
`cayenne-metastore-actions`' `replaced_snapshots_resolve_exactly` (seeded,
against manifests recorded when each snapshot was replaced) and
`checkpoint_growth_does_not_scale_with_live_files` (which counts them).

## Composition boundaries and liveness

`dataset-lifecycle` is one graph with shared head, committed versions, file/deletion
collections, object presence, the oldest running query and retention decisions. Both tables
share acceptance but allocate sequences independently. Buffered values enter the
serial oracle only at acknowledgement acceptance. Maintenance draws no sequences;
its one-row outputs inherit sequence metadata and apply the captured committed
cutoff. Cold inputs can only be rewritten by promotion. Checkpoints copy the full
physical collections and a PK-existence collection; recovery uses only a published
checkpoint and the contiguous surviving tail. With one new checkpoint, the initial
checkpoint and its whole tail remain until the protected low water reaches the new
checkpoint. I4 reconstructs every state at/above the floor; I7 reconstructs every
state from the oldest running query onward and compares metadata, keys and object presence
with the audit versions. Audit versions are not recovery inputs. Physical replay shares `apply`; the row oracle uses
logical buffer operations without physical sequence comparisons. A metadata page
staged from the writer's own fresh-named upload exercises staged references and
delayed retirement alongside the row files. `Age` marks an upload past the age
limit, after which the writer cannot stage it and the orphan sweep may take it; the
retention graphs check that the writer's age check and GC's head-relative age
give exactly that. A fenced predecessor may finish an upload after the orphan sweep; nothing
references it, and a later sweep collects it.

The small exhaustive bound reaches warm subset compaction, cold promotion,
standalone covered clearing, parent/child records, maintenance while buffering,
two queries, log collection/recovery, retirement deletion and late upload.
These are separate required witnesses; it does not claim every action happens
in one two-record history. In particular delete + warm rewrite + cold promotion
requires three records and is sampled in this composition; the existing focused
four-record delete-coverage graph remains exhaustive. Larger samples permit four records but still only two
buffered operations. The graph abstracts a successful local single-owner commit
and its acknowledgement as one step; it does not add asynchronous compaction
planning/CAS, real checkpoint page bytes, byte-window sealing or multi-dataset
Prepare roots. Those existing graphs remain separate. Checkpoint roots are symbolic
complete metadata objects; their byte/page encoding and asynchronous construction
are not modeled.

The expiry graph separates head validation/GET dispatch from GET completion, so
GC can delete an object while a read is outstanding. Clock steps stand for the
retention running out; a query cannot extend it. Errors discard partial results.
With immutable object identity and missing-object errors, a read after expiry
returns its snapshot's rows or an error.

The restart profile retains network requests separately from volatile handles.
`Persist` records the symbolic attempt id before `Send`; restart clears buffer and
handles, and `Restore` recovers persisted identities for resolution. The network
can finish old requests throughout. Full request bytes remain only as network requests. A restored identity scans
retained acceptance evidence; absence remains unresolved, and it cannot resend
using a lost condition or payload. This checks identity retention, not a real
receipt serialization/reconstruction format or eventual completion of unresolved
operations. New `Issue` actions denote the current owner after a lease change;
ownership election is modeled separately by `standby`. Source restarts explicitly
acquire a new generation, reconcile buffered positions with the logged prefix,
and re-read redelivery from the source acknowledgement. Stream payloads are unique
append numbers so duplicates and gaps are observable. There is no backfill, multiple
source partitions, evidence-retention expiry (see `commits-retry-expiry`) or real connector integration.

## Single-writer cross-dataset intents

`intent-roll-forward*` checks a proposal, not an accepted design: when one
writer holds the writer leases of both datasets a source transaction touches,
it skips Prepare and the decision object. A's record carries A's actions, the
source position and a pending intent (B's actions, the transaction id and the B
position they were planned against); the writer acknowledges the source once
that record is accepted. It then applies the intent to B under the transaction
id and may record the intent done in A. Each lease turnover is a head update
on A and then on B, so a paused or fenced predecessor's requests lose their
CAS. The next owner, holding both leases, scans A for intents without a done
marker and applies each one B does not already hold, before ingesting anything
else. It only rolls forward.

B's CAS can lose to maintenance, which changes no keyed value; the writer
re-reads B, checks the transaction id and re-plans on the new head. A loss to a
keyed write on a key the intent writes is a conflict that cannot be rebased.
Responses are never trusted: the writer reads the head and looks for its attempt
id (epoch and base position) at the base position, resends an identical request
while the outcome is unknown, and a request whose base is behind the head can no
longer land. Readers see each dataset at its own snapshot, so A before B is
visible and checked as a witness. The commit-order oracle orders B's writers by
commit point: A's acceptance for a source transaction, its own CAS for the
second writer.

Atomicity, the acknowledged transactions and the source position are checked
at quiescence: the latest owner is alive with both leases and no protocol step
is enabled (crashes, turnovers, maintenance and the second writer are
environment events and may still be pending). Safety holds in every exhaustive
graph, including two turnovers and two crashes over two transactions. Under
these preconditions the fast path is safe in the graph: the intent is in the
same record as A's actions and the position; B's apply is idempotent by
transaction id; turnover fences both heads; recovery completes before new
ingest and only rolls forward; and no other writer commits a keyed write to
the keys an intent writes between planning and applying it. The two
second-writer controls show the last is required: a conflicting write either
blocks roll-forward forever after A is acknowledged, or is overwritten out of
commit order. That case needs two-phase commit.

### Optional capabilities

The `intent-roll-forward*` runs verify fast single-writer cross-dataset
transactions and, in `intent-roll-forward-partitioned*`, fast partitioned
cross-dataset transactions, where each source partition has its own exclusive
writer over the same two dataset heads. Neither capability is
planned; two-phase commit remains the general path.

In the partitioned graphs both partition writers race on both heads, so a
writer's CAS loses to the other partition's records and to its turnovers and is
rebased; one partition's writer crashes, pauses, is fenced or hands off while
the other keeps committing, and its next owner rolls forward only that
partition's intents. Every safety property holds in the exhaustive graphs and
every witness is reached: both partitions' transactions pending in B at once
and then complete, a crashed partition recovered while the other commits, a
B CAS lost to the other partition and rebased, and a turnover fencing the old
writer on B. The preconditions found, each removed by a control except where
noted:

1. All of the single-writer preconditions, per partition: the intent is in the
   same A record as A's actions and the partition's source position; B's apply
   is idempotent by transaction id; recovery only rolls forward.
2. Each source transaction's keys belong to one partition, the same partition
   in both datasets (`cross-partition`: blocked roll-forward).
3. A lost CAS is rebased only after the winners' key footprints are checked
   disjoint from the intent's (`cross-partition-blind-rebase`: overwrite out
   of commit order).
4. Each partition's generation is recorded in both heads and a turnover moves
   both (`a-only-generation`: a fenced writer's B apply lands). A full run of
   that control found no data property failing at bounds 1 and 2: the stale
   apply is always an intent already in A, applied once by transaction id and
   guarded by the footprint check. The B-recorded generation is what fences
   the stale writer; it becomes necessary for data whenever B's actions
   depend on more than the intent and B's head.
5. A partition's next owner, after a failure or a handoff, applies the
   partition's pending intents to B before ingesting that partition
   (`ingest-before-recovery`, `handoff-no-drain`). A handoff needs no
   coordination with the old owner beyond the turnover: the old owner may
   stop with an intent pending, and the new owner drains it.

## Limits

Not covered: real HTTP/object storage; ETag collision probabilities; canonical
serialization and hashes; real file/index bytes; multipart checkpoint pages;
arbitrary transaction footprints; incarnation changes; sequence overflow;
unbounded predicate/program domains; real PK/deletion-index stamping;
source backfill concurrency; cross-dataset atomic reads; end-to-end Spice correctness;
or unbounded safety and liveness. The three-participant symmetry run exhausts bound 0. Bound 1 remains sampled only. The three-participant graph has one transaction,
not three concurrent transactions. Its bound-one samples have one outstanding
request per dataset and reach all-three commit, all-three abort, helper resolution
after turnover, and checkpointed pending state at every seed. They do not reach
Resolve batch eviction or a second outstanding handle per dataset. The original single-writer graph retains its existing bounds. The new lifecycle siblings share its physical apply, rewrite, coverage and recovery helpers, and most compose one additional mechanism. Two combine them: `dataset-prepare-query-expiry` (prepared actions with queries bounded by retention, bound 3) and `dataset-prepare-query-expiry-byte-window` (prepared actions, query expiry and byte batches together, bound 5), where a query started during a prepared transaction must return its snapshot without the prepared rows. The prepared sibling abstracts the other participant and durable decision to a nondeterministic commit/abort; it does not recheck the existing multi-participant decision race. The child table stays unchanged in these siblings; parent/child allocation remains covered by the original graph. Their smaller action alphabets omit lease turnover, staging and the predecessor upload race. In the expiry sibling, terminal errors ignore late GET completions. Byte tokens stand for complete immutable action payloads: metadata-only records cost one symbolic byte and file/delete mutations two; the journal is an encoding dictionary and audit oracle, never a fallback for a missing batch. Store.root is a symbolic prefix descriptor rather than retained physical WAL; old-state recovery uses actual checkpoint pages and tail tokens. Pages include physical state and the checkpoint PK collection; recovery of protected states requires actual retained pages plus contiguous batch/window tokens.

The single-writer `intent-roll-forward*` runs have one key, at most two source
transactions, one maintenance commit per dataset and at most two turnovers.
Neither graph models
A's checkpoint or log collection, which must retain a pending intent until B
holds it; intent payload size; transactions over more than two datasets;
lease expiry timing; a second writer's own retries; or re-planning B before A
commits (a conflicting write that lands before A's commit also blocks, which
is conservative). Liveness is quiescence-based, not a fairness proof.
`intent-roll-forward-partitioned*` has two partitions with one key each, at
most two transactions in one partition and one in the other, and one turnover
and one crash in total; a turnover and a crash in each partition, with done
markers, exceed the exhaustive budget and are only sampled. It has no
maintenance commits (the other partition's records and turnovers are the
lost-CAS winners), no other writer, done markers in the exhaustive graphs only
with one transaction per partition, a handoff only between protocol steps, and no repartitioning:
partitions are fixed, and a key never moves between partitions. Its
stale-generation property is a ghost check against the newest owner's
acquisition, not a consequence derived from the data properties.

Existing focused models retain their original bounds and controls. Their narrow
limits above still apply: in particular only the restart profile clears caller
state, and the retention graphs have one writer at a time: several concurrent
writers are not modelled, and with remote GC the writer takes over only in the
in-process graph. Remote GC has two GC nodes and one lease takeover; after it the
old node issues nothing new (deletes it already decided and its pending empty
commit still land), GC has one empty commit in flight at a time, and two GC
nodes both sweeping concurrently are not modelled. Only one checkpoint is taken,
records below the floor are not kept for readers, and the checkpoint writer knows
which removed objects are already deleted. Evidence expiry is modeled only in the
single-writer retry graph (`commits-retry-expiry`), with one horizon value and
symbolic store times; it is not composed with checkpoint bytes, transactions or
source positions, and an unresolved attempt stays unresolved: the model does not
check how the caller recovers the logical write. `standby` has one dataset, one
source partition, at most one crash and one pause, never-lost ingest CAS
responses, a single global clock (no clock drift between instances or against
the lease object), and no retention, checkpoints or GC; its availability bound
holds only under the urgent-step timing assumptions above. `standby-reads` is a
separate graph of the same family for queries: one pause and one takeover, no
crash, no ingest beyond two commits, lease reads that return the current version
in one step (the earliest a version can first be received), and one clock rate
for every instance. `standby-reads-install*` add a second takeover;
`standby-reads-install-recreate*` add one drop and creation of the log during a
takeover, take the attempt's start and its open as one step (with one recreate
that loses no case), and leave out a writer answering from a log dropped under
it, which this rule does not change. They also leave out a takeover that spans
two recreations, and a recreated lease that is absent: in the graph it is a
record that must stay unchanged for D, while the code takes an absent lease at
once. The writer's local reads rest on its gate clock running on
while it is paused and at the other instances' rate within the gate's margin:
`standby-reads-clock-rate` (a rate difference with no margin) and
`standby-reads-boot-clock-suspend-monotonic` (a process clock that stops during
a host suspend) both break them. `standby-reads-boot-clock` times the gate on a
clock that keeps counting through a suspend and closes it `2 * RATE` early,
since each of the two clocks may misjudge a lease duration by RATE in opposite
directions; D/12 is that margin for clocks whose rates differ by up to a
twelfth. Its graph has one pause or one suspend and stops at 6 ticks, as does
`standby-reads-reclaim`. The replica graphs have one source writer that
commits atomically, one source GC, one replica GC whose timers are never lost, and
one reader with one query; the reader graph has one object. They abstract the
writer's in-flight commits and timestamp skew to the retention graph's age rule, and
copies to atomic steps that read the source. Readers read the replica head key, so a
regressed key can hide an arrived newer head until the next source commit
replicates; reading the highest-numbered replicated version would avoid that, and
neither is checked for liveness. Reclaiming every copy the source deleted is a
reachable witness, not a bounded-growth property under fairness. Results are symbolic protocol
evidence, not observations of the Spice engine or a storage provider.

All checkers use a 540-second watchdog. Incomplete budget probes establish no
exhaustive outcome; sampled results mean no violation found, not exhaustive safety.

`dataset-prepare-cutoff-cap` caps delete application/clearing below the oldest unresolved sequence across that table. Ordinary writes reserve prepared logical keys. Abort applies no prepared mutation and changes no coverage; allocated sequence gaps remain.

The projection run mechanically checks every enabled outgoing transition of each sampled three-participant state against each two-participant projection, allowing stutters. It uses bound 0, where the global helper witness is false. This is sampled transition evidence, not an exhaustive projection theorem or a proof for arbitrary participant counts, global liveness, or atomic cross-dataset reads.


## Read-dependent programs and live-row multiplicity

The retained fixed-program profiles execute snapshot programs over two tables, three keyed slots per
table, and two non-null integer columns in 0..=3. Initial table 0 contains
r=(0,1), s=(1,0); table 1 is empty. Every writer starts at most one successful
statement; conflicts permit at most three complete planning attempts. Each full
profile has two read-dependent writers and one blind writer whose record touches
both tables. Fixed program profiles exhaust every enabled interleaving, rather than
claiming arbitrary SQL or arbitrary program combinations. The statement families are:

- `read-rule2`: the two relative UPDATEs from the specification, with a two-table
  blind upsert; `read-rule2-delete` substitutes a predicate DELETE.
- `read-rule2-select`: INSERT SELECT into another table;
  `read-rule2-select-same-table` uses `(key+1)%3` as the destination key in the
  source table, with statement errors on occupied destinations. `read-rule2-cross-table`
  also includes a lookup-dependent write in the opposite direction.
- `read-rule2-gate`: SUM(col)+1 <= 2 followed by INSERT, with same-table and
  cross-table destinations; an assertion failure is a statement error.
- `read-rule2-absent`: a lookup of an absent key gates a write in another table.
- `read-rule2-delete-keys`: UPDATE and DELETE of the same selected key.
- `read-rule2-history`: one read-dependent statement and two blind winners, so
  validation must cover a winner hidden behind a later unrelated commit.
- `read-rule2-append`: two relative UPDATEs plus an append stream assigning unique
  source keys in both tables. `read-same-key` separately races two guarded INSERTs
  of one absent key.

A statement computes actions at its snapshot and CASes its observed head. A known
CAS rejection enables validation. Compatible retries preserve actions and uniformly
shift each touched table's sequences above its new high water. Conflicts release
admission, discard actions, then re-admit and evaluate the program at a new snapshot;
exhaustion reports a conflict. `read-rule2-stamp-at-commit` instead retains logical
actions and allocates their stamps at acceptance. It checks the second specified
sequence choice on the same main graph, not local mem-tier implementation costs.

The independent logical interpreter re-executes accepted programs in commit order
and compares every committed version. Separate assertions compare the exact generated plan with the planning snapshot
and compare action/program result states at publication, compare physical
sequence visibility with recorded keyed actions (I9), enforce per-table stamp order,
and count live physical rows before choosing a value. Live-row counts include
identical rows in distinct files; no max-by-key or set conversion hides them.
The original sequence, lifecycle (including all siblings), table-sequence, coverage
and source-replay compositions also assert live-row multiplicity. Boolean-only
PK sets and symbolic object/transaction counters have no physical keyed row bag.

### Necessity and controls

Every new safeguard was first removed in a smaller profile before the full
profiles were added. All controls require their named downstream counterexample.

| Control | Hazard demonstrated |
|---|---|
| `read-rule2-select-after-image-only`, `read-rule2-select-same-table-after-image-only` | A deleted source row is copied by a stale INSERT SELECT |
| `read-rule2-minimal-blind-before-image-only` | A winner moves a previously skipped row into the predicate |
| `read-rule2-absent-no-absent-lookup` | An absent lookup becomes present but its dependent write is still accepted |
| `read-rule2-delete-keys-no-delete-keys` | A DELETE publishes no keys; a stale UPDATE recreates the row |
| `read-rule2-minimal-no-conflict-replan` | A detected predicate conflict still publishes old computed actions |
| `read-rule2-history-previous-winner-only` | A later unrelated winner hides a relevant winner since the snapshot |
| `read-same-key-no-inserted-keys` | Both INSERTs publish, leaving two live rows for the absent key |

The smaller safe comparisons `read-rule2-minimal` and `read-same-key` keep their
matching graph shapes.
Rule 2 uses exact written/lookup keys (including absence) and before/after predicate
checks against every winner since the planning snapshot. Deleted keys must be in
the winner's footprint so validation can retrieve their snapshot before images.
Unsupported or non-deterministic predicates, real digest collisions, source partition handoff,
maintenance, leases, recovery, GC, NULL/type semantics and joins are outside these
statement profiles; multi-statement transactions are checked separately below. The existing focused graphs retain their
bounds and controls for the mechanisms they model.

### Progress and model work counts

`read-progress` is a separate specialized finite fair-service abstraction; it reuses program planning but does not invoke the main model’s conflict/Retry/CAS path. It is not a progress theorem for the full concurrent graph. It runs with a three-attempt budget.
In each round, a blind stream commits one or two changes to a row matching no
predicate, then validation and the compatible rebased CAS are serviced before the
next round. Thus it assumes bounded publication service, stronger than merely
scheduling every writer: weak fairness alone cannot bound CAS losses. Predicate
validation commits in the first planning attempt.
This establishes bounded progress, not starvation freedom under
arbitrary continuous contention or an unbounded eventual-success theorem.

The progress model includes full action history to avoid DAG joins. Stateright
0.31 DFS checks `Property::eventually` on terminal paths of this finite tree;
it does not detect arbitrary lassos or supply scheduler fairness.

`MODEL_COUNTS` prints the maximum winners examined and row images evaluated per
successful rule-2 statement, including its failed plans and repeated validations.
`COMMIT_COST_PROFILES` prints all distinct (writer, commit, planning snapshot,
winners examined, row images evaluated) tuples reached at successful publication.
Counts include evaluation of nonmatching before and added-row after images and
multiple predicates, if present; they exclude initial statement execution,
key merges, I/O bytes and runtime. They are symbolic work counts, not performance
measurements. Rule 2 obtains winner additions and evaluates predicates while
allowing independent read-dependent programs to stay in flight.

### Program choice, sequential statements and uncertain delivery

`read-widened-*` retains the original fixed-program profiles and adds program
selection at each statement admission. Each read-dependent writer chooses among
28 programs: relative UPDATE, predicate DELETE, INSERT SELECT into the same or
other table, absent-key conditional write, and aggregate gate plus INSERT.
Predicates use either non-key column and each constant in 0..=2. Updates that
leave that three-value domain report a statement error. The blind writer chooses
among 15 two-table keyed upserts, keyed deletes and appends. Appends target
key 2 in both tables; an occupied slot reports an error, so this family does not
establish two distinct successful appends by that writer. Each writer selects up to two sequential statements,
with at most three planning attempts per statement. The exhaustive profiles use total bounds 2 and 3. Their
bound limits total selected statements, errors included; it is separate from
the two-statement limit per writer. Larger six-statement profiles are sampled.

The safety profiles check optimistic rule 2 and rule 2 with stamping at commit.
Each rule-2 safeguard-removal control also runs with nondeterministic choices.
Required witnesses include two statements by one writer and, at total bounds
of at least three, a commit by each distinct writer.

`read-delivery-*` schedules immutable conditional requests separately from their
original and identical-retry deliveries. Responses are lost; head reads classify
attempts using retained accepted identities and the shared resolution primitive.
A delayed original or duplicate retains its exact base, program, plan and stamps.
There is at most one explicit unknown-outcome event globally and two deliveries
per immutable attempt. Every caller otherwise still resolves through a head read.
The caller remains undecided until its head read resolves the attempt.
Widened positive profiles use total selection bounds 1 and 2. Unknown-as-loss
and exact-base controls use bound 1; unknown-as-win also completes at bound 2.
The two-selection unknown-as-loss candidate exceeded the watchdog; larger
delivery bounds remain budget probes rather than completed declarations. The oracle
executes each logical statement once and compares every committed version;
I9, physical row multiplicity, I5 and acknowledgement coverage are separate checks.
Controls remove resolution before re-planning, evidence before reporting a win,
or the exact-base condition. The relative-update control must reach a doubled
update, not merely an incorrect classification.

`cold-promotion` explicitly stages warm inputs and cold outputs, then removes
and adds them in one exact-base head record. Two deliveries share the original
condition. It checks row multiplicity and checkpoint-plus-tail recovery on tombstone-free inputs, and
requires promotion, delayed retry and checkpoint-tail witnesses. Removing input
removal leaves two physical rows despite unchanged maximum-value observations.
The lifecycle's warm- and cold-input-removal controls independently exercise its
existing rewrite helper at one accepted record.

These remain finite abstractions. Two statements are separate sequential
statements, not one multi-statement SQL transaction. Exhaustive total bounds do
not establish safety for six successful statements, arbitrary SQL, NULLs,
unbounded retries, leases, evidence reclamation, or real object-store/engine
implementations. Delivery and maintenance are covered in separate compositions.

## Measured manual suite

On 2026-10-31, `EXHAUST=1 ... all` matched 310/310 declarations; checker time
summed to 1097 s (about 18 minutes) with the default 6 threads, peak memory
footprint 2.9 GB. The profile rows below are from the 2026-10-29 run of 299
declarations.

| Representative exhaustive profile | Bound | Visits / unique states | Wall s |
|---|---:|---:|---:|
| `read-widened-rule2-3` | 3 | 18,802,544 / 10,664,682 | 20.507 |
| `read-widened-delivery-2` | 2 | 138,138,251 / 35,851,190 | 232.903 |
| `transactions-three-participants-symmetry-0-exhaust` | 0 | 235,261,889 / 35,204,308 | 311.349 |
| `remote-maintenance` | 3 | 20,332,538 / 11,941,276 | 44.043 |
| `remote-maintenance-prepare` | 4 | 4,145,606 / 2,804,816 | 9.593 |
| `remote-maintenance-no-file-set-lease` | 3 | 25,444,930 / 14,662,520 | 54.460 |
| `read-transaction-widened-2` | 2 | 24,753,751 / 18,566,591 | 30.190 |
| `read-transaction-widened-stamp-at-commit-2` | 2 | 24,753,751 / 18,566,591 | 29.009 |
| `position-delete` | 1 | 62 / 53 | 0.000 |
| `remote-maintenance-clear-retry` | 4 | 3,492 / 2,637 | 0.012 |

The exhaustive `data-files*` set runs in CI's nightly model job, which records
each declaration's state count and time.

The longest completed checker on 2026-10-31 was
`dataset-prepare-query-expiry-byte-window` at 268.241 s. All exhaustive declarations completed below the 540-second watchdog.
The original four-selection statement, three-selection delivery and two-selection
unknown-as-loss budget probes remain incomplete evidence at their captured source;
they are not declarations silently marked safe. New transactions exhaust two
selected transactions/blind records; three-selection transaction runs are samples.
Counts and wall times describe finite model exploration, not engine performance
or a proof at larger bounds. Program replay and multiplicity correspond to I12.

## Concurrent maintenance, transactions and position identity

Remote maintenance captures its own snapshot, output objects and exact head base.
CAS loss either re-validates all input, coverage, Prepare-cap and lease guards or
releases its unit and re-plans. Maintenance retains sequence ranges and advances
no table high water. The ingest acknowledgement seals a record; compatible retries
retain every originally drawn stamp. The graph counts physical live rows and
compares every committed prefix with the logical oracle, replay and checkpoint
plus tail (including PK keys). Both tables can be acknowledged together.

Leases exclude overlapping file sets until release or turnover. A turnover
records the unit's new generation in the head, so a plan from the old generation
loses its CAS, and its retry finds the new generation and re-plans. The
publication itself reads nothing else. With live-input guards retained,
overlapping unleased plans remain safe. With full lease exclusion and the retry's
lease check, skipping the other retry guards also remains safe in the finite graph. Removing
both leaves two output copies. The two-safeguard diagnostic names both removals.
`remote-maintenance-clear-retry` isolates a delete, cold rewrite, warm rewrite and
an unrelated child-table commit. It requires the same nonempty covered clear to
survive a CAS loss and publish, with coverage checked before removing the candidate
deletes. It uses one valid initial placement, two directed ingest operations,
four records, two maintainers, and no checkpoint or lease-turnover transitions.
The publication-fence necessity pair permits one turnover even at its minimal bound.

I4 checks admission and retained reference presence: this graph has no object GC,
readers, byte windows, unavailable storage or uncertain outcomes. Checkpoints capture
an immutable named state and PK collection; a stale checkpoint recovers via the
tail and never replaces current state with its older contents.

Transactions retain one BEGIN snapshot. Each statement has its own enabled step
and updates a private overlay. External publication can occur between statements.
A final record contains the ordered mutations and the union of every statement's
written keys, lookup keys and predicates, including intermediate writes. Conflicts
discard both statements; compatible retries shift the whole buffer per table.
The stamp-at-commit profile checks the other sequence choice. A separate interpreter
replays each accepted transaction as a unit at every committed version. A failed
second statement publishes nothing. Omitting a lookup of a key already written
in the transaction does not remove the union's write conflict for that key; the
matching control is deliberately expected to hold. The broader three-selection
runs are samples, not exhaustive results. These transactions are not joined to
Prepare, delivery uncertainty, maintenance, leases or GC.

A position delete names an immutable file identity and row position. Rebase uses
the accepted replacement's row mapping, preserving the targeted row identity as
positions change. A complete mapping entry may instead prove prior deletion; the
operation then completes as a no-op. Missing/expired mappings
are not modeled and cannot be treated as proof of deletion. Retain mapping evidence
until outstanding operations can resolve or re-plan. The graph covers one rewrite,
not chains, multiple output files, keyed replacements or mapping reclamation.

## Mem-tier seal, checkpoint, full rewrite, and recovery

The initial durable write is ONE protected snapshot at S=1, containing keys 0
and 1 (values 1 and 2), with an empty current snapshot and durable high-water 1.
`mem-tier-current-3-exhaust` documents the current seal's known duplicate-key
failure: `failure = "recovered reads match the source"`. It requires `EXHAUST=1`.
`mem-tier-seal-delete-only` is the candidate positive, expecting `holds`, and is
included in `quick`. Its seal writes only pure delete vectors, because its shadow
rows live inline and their visibility ignores insert sequences. Checkpoints still
write their usual reinsert vector stamps and precomputed insert records.
`mem-tier-seal-delete-only-sqlite` uses the same protocol with immediate
publication of every staged catalog call. Its `Flush` is idempotent and has no
durability effect; the object-native run also accepts an empty `Flush`.

`Cancel` stops a seal or checkpoint while the process runs on. It is enabled
only where the engine leaves the operation's outcome unknown when it stops (a
seal after its stage step until it ends, a checkpoint from its stage step until
it publishes, `table.rs::CommitOutcomeGuard`), because only there does the
table reload. The table first commits everything it buffered
(`registry.rs::reopen_table_once_readable`), then reloads from what committed,
and the source replays from its last acknowledged position. A full rewrite in
flight belongs to the table being replaced, whose outcome the cancel marked
unknown; the rewrite checks that mark under the listing fence before it commits
(`table.rs::rewrite_current_snapshot_holding_bounded`), so a `Cancel` that
lands before that check ends it without committing. Each run must reach
`cancel during a full rewrite`, and the replay harness asserts the engine's
rewrite then returns without committing
(`mem_tier_model_replay_cancel_during_full_rewrite` goes red with that check
removed). A cancel that lands after the check, while the rewrite holds the
fence on its way to its catalog commit, lets the rewrite commit: that schedule
is the model's `FullRewrite` then `Cancel`, and
`mem_tier_model_replay_cancel_after_the_rewrites_outcome_check` replays it with
the cancel parked between the check and the commit, also with the replacement
table opened while the old rewrite is still paused, against the model's live
reads, recovered rows and catalog. `Cancel` and
`Crash` draw on one shared budget, because each ends with the same reload from
committed state. That narrows the default runs, which allow one of the two per
history: a cancel followed by a crash is explored only by the deep runs, whose
budget of two covers every pair. Each run must reach `cancel after staging` (a cancel
that drops staged changes), except the SQLite runs, whose engine stages none.

All six mutations are based on `mem-tier-seal-delete-only`. Three are negative
controls: they keep requiring their named downstream failure even if exhaustive
exploration finds none, and a missing failure is reported rather than relabeled
safe or hidden. `mem-tier-cancel-no-flush` reloads after a cancel without committing what the
table buffered, so a later commit carries the cancelled operation's changes
into a catalog the reloaded table never read; it requires `recovered reads
match the source`. The other three, `mem-tier-late-stamp`, `mem-tier-no-insert-records`
and `mem-tier-no-one-call`, are `rule-not-required` runs: they expect to hold.
The first two mutate insert stamps, which is
unobservable rather than unexplored: an insert stamp makes a row
visible only on the current snapshot's scan, and only while no protected
snapshot exists (`table.rs`, `InsertRecordHandling`), and every
checkpoint that writes
insert records also publishes a protected snapshot. A full rewrite removes that
snapshot only together with every stamp at or below its cutoff. The runs check
that a late or missing stamp stays safe under that rule; the
[object-native design](../../docs/design/object-native-metastore-technical.md#commit-numbers-and-sequence-numbers)
records why a design that read the stamp elsewhere would make it required
again. `mem-tier-no-one-call` splits two calls. A crash inside a split seal leaves
its applies unacknowledged, and their redelivery repairs what the first call wrote. A
crash inside a split checkpoint loses its insert records, which nothing reads, as in
`mem-tier-no-insert-records`. Bounds
are three source applies, two seals, two explicit checkpoints, two bakes,
one full-rewrite attempt and one crash/recovery, with budgets retained across
restart. The second seal is what lets a later seal acknowledge an apply that
landed while an earlier seal was in flight; with one seal, the source redelivers
that apply after a restart and `no-capture-reservation` has nothing to break.
The second bake is what reads the first bake's residue: the first prunes a delete
from the RAM index while its vector stays in the catalog, and a key upserted
again after that delete writes no tombstone of its own. With one bake,
`no-pruned-floor` has nothing to break (#16706). Six threads and the shared 540-second watchdog apply.

`mem-tier-seal-delete-only-deep` and `mem-tier-seal-delete-only-sqlite-deep` run
the same protocols with two crash/recoveries and two full-rewrite attempts. A
second of each is reachable, and each alone multiplies the graph several times
over: about 97 million states in 53 s and 29 million in 17 s on an M-series
Mac, against 7.0 million in 4 s and 2.3 million in 1 s for the default runs. They are not in `quick`, so a pull request does not run them; `all` (the
scheduled run) does. Each must reach `second crash` and `second full rewrite
committed`.

```sh
nice -n 10 cargo build --release -p cayenne-metastore-model
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-current-3-exhaust
nice -n 10 target/release/cayenne-metastore-model run mem-tier-seal-delete-only
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-seal-delete-only-deep
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-seal-delete-only-sqlite-deep
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-no-one-call
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-no-insert-records
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-no-capture-reservation
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-no-pruned-floor
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-cancel-no-flush
EXHAUST=1 nice -n 10 target/release/cayenne-metastore-model run mem-tier-late-stamp
nice -n 10 cargo clippy -p cayenne-metastore-model --release --tests --no-deps -- -D warnings
nice -n 10 cargo test -p cayenne-metastore-model --release --test mem_tier_steps -- --nocapture
```

The logical oracle replays source key/value assignments without physical
sequences. State identity includes the live catalog, a separately materialized
durable catalog, the pending actions and all protocol/visibility/witness state.
Historical record grouping is audit-only: histories with identical state in all
those fields have identical successors and property verdicts, so their old record
boundaries are excluded from equality/hashing. Witness flags that mark a single
step (a floor raised by this step's tag, a checkpoint flushed, a stage crashed)
are cleared at the start of every step, so two histories that differ only in
an earlier event share one state; `full rewrite interleaves apply` stays set
until its rewrite ends, because it marks an overlap rather than one step. The
trace API keeps the actual
path's records and folds them independently to check the materialized durable
catalog on every replayed step. Every scan keeps physical multiplicity, including identical copies.
The safety properties are unchanged: live rows equal the source outside recovery;
crash/recover/replay equals the complete source at every state; acknowledged keys
without a later source mutation are durable, including their absence/multiplicity.
The last predicate permits newer durable writes to supersede older acknowledged
values. Recovery rebuilds only committed actions and redelivers the unacknowledged
source suffix through ordinary applies before permitting new source operations.
The committed source position also bounds redelivery.

`FullRewriteCapture` pins the current and protected rows with their deletion view,
records their exact folded set and the allocator high-water cutoff, and releases
the capture lock. `FullRewrite` commits the output as current and atomically
publishes its RAM view. Applies and seal/checkpoint steps can interleave between
these actions; later protected snapshots remain registered. This matters because
post-capture mutations must survive the cutoff prune and a concurrent seal can
become durable before the rewrite removes the last protected snapshot. Bake and
another full rewrite are serialized by the maintenance path.

The engine first drains the mem tier and published inline corpus before capturing
a full rewrite. The model requires an empty tier, empty published inline corpus,
and no seal shadow at `FullRewriteCapture`; explicit checkpoints supply that
prerequisite within their two-checkpoint budget. This omits the engine's implicit
drain scheduling, not its data effects. Empty rewrite output models the reclaim
arm; ordinary compaction with zero output returns without publication. No cold
tier, replacement writer or append-to-current writer is modeled, so the cold cap,
current-directory generation guard and replacement CAS cannot change in flight.

The full rewrite's durable fenced
commit removes delete-vector catalog entries with DELETE sequence <= cutoff
(including each removed vector's reinsert stamp), removes standalone insert
records with INSERT sequence <= cutoff, unregisters exactly the folded protected
snapshots and switches the current snapshot. RAM prunes the two index sides
independently when the index has a delete side, and removes exactly that folded
set. `prune_deletion_index_at_or_below` returns early for an insert-only index
(`table.rs:31338`); the model preserves that detail even though insert-only entries
do not hide rows. Vectors and standalone insert
records are stored separately in the symbolic catalog so this distinction also
holds during recovery. Unreferenced physical file reclamation is not modeled.

The bake merges all protected snapshots using partial deletion filters, tags the
output with the capped delete fence, and prunes only the RAM index, at or below
the lower of that fence and the highest sequence among the snapshots it folds
(`table.rs::bake_seq_prefix_protected_snapshots_inner`; the engine also caps it
below its cold-tier files, which the model does not have). A tombstone above the
folded snapshots may still hide an inline seal shadow, which the bake does not
fold.
It retains durable vectors and insert records. The tag starts from the RAM
index's delete max raised to the pruned-delete floor, the newest delete a bake or
full rewrite has pruned from that index, clamped to a delete the index held
(`table.rs::protected_merge_delete_fence`, `pruned_through`); the cap below a
pending delete applies after it. The floor is in-process state: a crash resets it,
and recovery reloads the pruned deletes from their vectors instead. The replay configures the
existing `compaction_trigger_protected_snapshots` threshold to 2, so the engine
keeps zero recent snapshots. The model enables `Bake` only with at least two
eligible inputs and a clean physical current-file prefix. The all-protected
scope still excludes partial-prefix and pass-budget selection. Current files start empty, making prune/reinsert schedules
reachable; a later full rewrite can leave physical old ranges that block baking.
Snapshot file minimum sequences are modeled separately from their read cutoffs.

`mem_tier_steps` / `MemTierStep` accept the shared Debug/JSON action grammar,
including both full-rewrite actions. They expose live rows, availability, logical
reference, acknowledgement, committed action lists, hypothetical recovery/replay
rows, and the durable current/protected rows, vectors and standalone insert
records. `pending_changes` exposes the staged changes; `durable` and
`durable_plus_pending` expose modeled data-content projections (physical
current/protected/inline row multisets, vector entries, and standalone insert
stamps), with a recovery result for each. The replay compares one coherent
projection and recovery result, never independent per-field alternatives. An
observed whole-buffer early flush becomes a `Flush` in subsequent model prefixes,
so its durability survives a later crash. Parsing and enablement follow
`transaction_steps`. The shared
`TRACE_JSON`/`WALK` driver remains usable. Trace API tests run finite schedules,
not exhaustive checks during `cargo test`.

Mandatory positive witnesses cover checkpoint stage/flush, stage/crash before
publish, recovered seal shadow, bake/prune/reinsert/checkpoint, a bake whose tag
the pruned-delete floor raises, full rewrite,
an apply overlapping rewrite, and a later protected snapshot retained by rewrite.

| Control | Mutation | Required failure |
|---|---|---|
| `mem-tier-no-one-call` | Stage seal shadow before pure vectors; stage checkpoint insert records after snapshot/vectors/clear, allowing flush/crash between | none: holds (see above) |
| `mem-tier-no-insert-records` | Omit checkpoint insert records and hidden-key RAM upgrade, retaining checkpoint vector stamps | none: holds (see above) |
| `mem-tier-no-capture-reservation` | Reserve the pure-delete seal's shadow sequence after releasing capture | `recovered reads match the source` |
| `mem-tier-no-pruned-floor` | Tag a bake from the RAM index's delete max alone, without the pruned-delete floor | `recovered reads match the source` |
| `mem-tier-late-stamp` | Reserve a fresh insert-record stamp at checkpoint staging after a post-capture apply | none: holds (see above) |

Control names retain their original API; their modes have the
`mem-tier-seal-delete-only-no-` prefix (`no-early-stamp` for late stamping).
A failure must actually exercise the mutation to establish necessity. In
particular, split staging needs a flush/crash between stages, and late reservation
needs an intervening apply. Source replay remains enabled in all controls: an
unacknowledged partial publication may be repaired by redelivery. Trace tests
compare the known-defect and candidate seal schedule, check fenced durable cleanup
and later-write retention, exercise every mutation, and compare the candidate and
no-insert-records prune/reinsert/checkpoint schedule. Run results and counterexample
artifacts belong in the report/PR, not the repository.

The replay models the reserve-ahead allocator's logical handouts without forcing
an unrelated pending catalog buffer to flush at each apply. Physical allocator
gaps are normalized by the replay from observed reservation boundaries, rather
than equating a persisted block high-water with the model's next logical sequence.
The PK existence cache is separate from visible rows: it filters durable inputs
by the file deletion view, includes all tier keys, retains keys across absorbed
deletes and bake, and is discarded by full rewrite and recovery. A retained key
can produce a redundant supersede tombstone. The logical source oracle remains
independent of these physical bookkeeping rules.

Split staging and omitted insert records are checked as catalog-content
properties in replay even when reinsert vectors or source redelivery preserve the
logical rows. A trace that preserves rows is not a data-loss reproduction. A
control whose required row failure is missing is reported, never relabeled or hidden;
the `rule-not-required` runs have none. Historical control JSONL
schedules remain useful for driving partial-publication interleavings, but their
old FAIL labels are not a verdict of a revised model.

Rules checked against the source at `43bee9dd8bb653926ce8bc836cb48a7d3cb6ba35`
plus the existing worktree changes (locations relative to `crates/cayenne/src/`):

| Modeled rule | Code |
|---|---|
| One allocator; reserve before handing out; pairs for applies | `provider/table.rs:1413` (`reserve_sequences_in`), `:13114`, `:35480`, `:35537`, `:36027` |
| Upsert existing-key or delete-side probe; delete always; tier has no inserts | `provider/table.rs:16901`, `:17147`, `:35344`, `:35537`, `:36027` |
| Independent delete/insert max, delete-side-only tombstone probe | `provider/deletion_index.rs:253` (`merged_entry`), `:1528`; `provider/delete/filter_exec.rs:193` |
| Main applies reinserts only without protected plans; protected cutoff ignores reinserts | `provider/table.rs:43328`, `:41553`; `provider/delete/filter_exec.rs:156` |
| Separate memory filters | `provider/table.rs:33630`, `:34869`, `:34935` |
| Merge tier tombstones by delete max into file-side scan index | `provider/table.rs:33868` (`merged_deletions_for_build`) |
| Seal capture/reservation, shadow and grouped vectors, mark/ack | `provider/table.rs:37249`–`:37434`; `metastore/object_native.rs:1891` |
| Checkpoint capture, empty/data arms, precomputed insert records, atomic visibility publish | `provider/table.rs:36381`, `:36481`, `:36682`, `:36923`, `:37001`; `:18294` and `:18348` |
| Buffered catalog-live state, table flush, position commit before ack | `metastore/object_native.rs:595`, `:642`, `:712`; `provider/table.rs:37878` |
| Bake fence, clean-prefix gate, partial-filter scan, per-side RAM prune | `provider/table.rs:30780`, `:28799`, `:29210`, `:29430`, `:31338`; `provider/deletion_index.rs:843` |
| Bake tag raised to the pruned-delete floor, clamped to the index's delete max (#16706) | `provider/table.rs` `protected_merge_delete_fence`, `pruned_through`, `raise_pruned_delete_floor` |
| Recovery merges vector and record inserts; inline watermark; protected reload | `provider/table.rs:39454`, `:39571`, `:39709`; `provider/delete/vector_io.rs:657`; `provider/table.rs:33190` |
| Full rewrite capture, drain and fenced publication | `provider/table.rs:25608`, `:25912`, `:25950`, `:26325`, `:26401` |
| Fenced catalog commit removes vectors/records by separate cutoffs and only folded snapshots | `provider/table.rs:6795`, `:6832`; `metastore/object_native.rs:1433`; `../cayenne-metastore-actions/src/state.rs:478`, `:615` |
| RAM full-rewrite prune and folded-set removal | `provider/table.rs:30962`, `:31338`; `provider/deletion_index.rs:843` |

The allocator reserves ahead in physical blocks. Logical handouts from an
already claimed block do not call the metastore and therefore do not publish an
unrelated checkpoint buffer. The model records logical high-water with the next
publication; reopening resumes from that logical committed high-water. Replay
maps actual handout boundaries to logical sequences, preserving their order while
abstracting unused physical block tails. `CatalogView` is the modeled data-content
projection: it excludes allocator block high-water, source-position records,
manifest min/max ranges and optimizer statistics. Acknowledgement and recovered
rows are checked separately. The bake scope requires all protected inputs eligible;
partial-prefix bakes retaining an above-fence suffix are outside this model.
The requested protected S=1 genesis supersedes the original brief's current-file
genesis. Bake scans read the protected snapshots alone; using the query visibility
helper for them would misrepresent their materialized rows.
The engine's full rewrite drains memory before capture, and its fenced catalog
commit does remove old durable vectors and insert records; bake retains them.
Source acknowledgement also includes a committed source-position action in the
existing object-native worktree implementation, rather than only an external ack.

Other abstractions: files are symbolic immutable rows; successful per-table
publication is atomic. No torn object I/O, uncertain CAS, source transport failure,
multishard torn capture, NULL/schema changes, overflow, cold storage, statistics
correctness or resource accounting is modeled. Statistics/file-stat cleanup do
not affect row visibility and are omitted. Inline tombstone state is empty here:
seals append unpublished shadow rows, and checkpoints clear all inline state.
Protected rows use only their registered read cutoff; seal shadows receive their
seal sequence. Insert records use maxima, as the original brief permits. Source
position stage/flush/ack is one end action, with earlier flush/crash opportunities.
The full rewrite's current-pointer/catalog commit and RAM swap form one action;
crash between them has the same durable recovery state as crash just after it.
The mem-tier family uses DFS, including controls, so a control with no failure can
exhaust without retaining a breadth-first frontier. All safety predicates remain
unchanged. These are bounded symbolic protocol checks, not additional engine
reproductions.
