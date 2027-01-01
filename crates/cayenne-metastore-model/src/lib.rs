// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

use stateright::{Checker, Expectation, Model};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
mod action_compatibility;
mod checkpoint_packs;
mod commit_joining;
mod commits;
mod compaction_handout;
mod compaction_handout_protected;
mod concurrent;
mod core;
mod data_files;
mod dataset_create;
mod dataset_drop;
mod dataset_lifecycle;
mod definitions;
mod explorer;
mod floors;
mod full_text_runs;
mod group_commit;
mod held_update;
mod index_runs;
mod ingest_log;
mod ingest_log_recovery;
mod ingest_update;
mod intent_partitioned;
mod intent_roll_forward;
mod mem_tier;
mod object_names;
mod position_deletes;
mod publisher;
mod publisher_conflicts;
mod publisher_retirement;
mod read_programs;
mod reads;
mod registry_create;
mod replace_in_place;
mod replace_in_place_keyed;
mod replicas;
mod retention;
mod rewrite_statistics;
mod schema;
mod seq_order;
mod snapshot_deltas;
mod source_positions;
mod staged_files;
mod staged_stamps;
mod standby;
mod state_rules;
mod text_search_reads;
mod transactions;
mod unknown_outcome;
mod window;
mod write_units;

/// A finite checker invocation with an explicit expected downstream failure.
#[derive(Clone, Copy, Debug)]
pub struct Run {
    pub name: &'static str,
    family: &'static str,
    mode: &'static str,
    bound: usize,
    seed: Option<u64>,
    failure: &'static str,
}

/// What a run demonstrates. A run that expects no failure is [`Kind::Holds`]
/// and one that expects a failure is [`Kind::RuleRequired`], unless it is
/// listed in [`RULE_NOT_REQUIRED`], [`STRONGER_PROPERTIES`] or
/// [`CURRENT_DEFECTS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// The design's properties hold: exhaustively within the run's bound, or
    /// not violated on the sampled paths of a simulation run.
    Holds,
    /// A safeguard or an assumption is removed and the run must find the named
    /// failure, which shows the design needs it.
    RuleRequired,
    /// A safeguard or an assumption is removed and every property still holds,
    /// which shows the design does not need it for safety in this graph.
    RuleNotRequired,
    /// The run checks a property stronger than the design guarantees and must
    /// find the named failure: the design does not promise that property, and
    /// no safeguard is removed.
    StrongerProperty,
    /// The model follows the current code rather than the design and must
    /// find the named failure: a known defect, not a design rule.
    CurrentDefect,
}
impl Kind {
    pub const ALL: [Kind; 5] = [
        Kind::Holds,
        Kind::RuleRequired,
        Kind::RuleNotRequired,
        Kind::StrongerProperty,
        Kind::CurrentDefect,
    ];
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Kind::Holds => "holds",
            Kind::RuleRequired => "rule-required",
            Kind::RuleNotRequired => "rule-not-required",
            Kind::StrongerProperty => "stronger-property",
            Kind::CurrentDefect => "current-defect",
        }
    }
}

/// Runs that remove a safeguard or an assumption and still hold.
const RULE_NOT_REQUIRED: [&str; 21] = [
    // The watermark and the holds alone keep inline rows correct; readers
    // take the committed state for catalog state they do not cover.
    "group-commit-buffered-reads-4-exhaust",
    "transactions-txn-no-owner-resolve-1-exhaust",
    "dataset-byte-window-metadata-prefix-no-sealed-floor-without-readers",
    "dataset-query-expiry-no-delete-selection",
    "dataset-query-expiry-no-log-expiry",
    "remote-maintenance-minimal-no-file-set-lease",
    "remote-maintenance-no-file-set-lease",
    "remote-maintenance-no-guard-revalidation",
    "remote-maintenance-minimal-no-guard-revalidation",
    "read-transaction-minimal-no-overlay-read-keys",
    "read-transaction-widened-no-overlay-read-keys",
    "mem-tier-late-stamp",
    "mem-tier-no-one-call",
    "mem-tier-no-insert-records",
    "data-files-retire-prepared-lean-3-retire-ignores-reservation",
    "standby-early-safety",
    "intent-roll-forward-partitioned-without-done-2-exhaust",
    // A commit that would register a retired run is refused, so the orphan
    // sweep retiring a run over a file a write holds only aborts that write.
    "full-text-runs-orphan-ignores-in-flight",
    // An overwrite retires every live file, so a replace planned before it
    // fails the input guard without the snapshot guard. The snapshot guard is
    // required only after a switch that carries the inputs into the new
    // snapshot (`replace-in-place-carry-switch-no-snapshot-guard`).
    "replace-in-place-overwrite-no-snapshot-guard",
    // A resent replace's inputs were retired by its first copy, so the input
    // guard alone refuses it: the output-name guard is the generic `AddFiles`
    // one, not a rule of the in-place commit.
    "replace-in-place-no-output-name-guard",
    // The commit's guards keep the rows; the claims only save work
    // (`compaction-handout-work-no-claims`).
    "compaction-handout-no-claims",
];

/// Runs that check a property stronger than the design guarantees, and fail it.
const STRONGER_PROPERTIES: [&str; 4] = [
    "replicas-readers-adoption-all-present",
    "replicated-copy-adoption-all-present",
    "replicated-copy-every-final-head",
    "retention-deadline-all-present",
];

/// Runs that model the current code and reproduce a known defect in it.
const CURRENT_DEFECTS: [&str; 2] = [
    "mem-tier-current-3-exhaust",
    // A writer cut off from the location keeps the source consumer until it
    // reaches the location again and learns it was demoted (#16757).
    "standby-partition-current",
];

/// Runs whose traces are replayed against the implementation: the trace files
/// under `crates/cayenne/tests/traces` and `crates/object_store_occ/tests/traces`
/// (including the data-file replay),
/// and the runs `crates/cayenne`'s mem-tier replay names directly. A test keeps
/// this list equal to the runs those files name.
const REPLAYED_AGAINST_CODE: [&str; 55] = [
    "commits-restart-no-persist-before-send",
    "commits-restart-turnover",
    "data-files",
    "data-files-retire",
    "data-files-retire-3",
    "data-files-retire-3-retires-carried",
    "data-files-retire-forget-early",
    "data-files-retire-ignores-restore-hold",
    "data-files-retire-lean-orphan-commits",
    "data-files-retire-local-ignores-retention",
    "data-files-retire-orphan-deletes-directly",
    "data-files-retire-prepared",
    "data-files-retire-prepared-orphan-ignores-reservation",
    "data-files-retire-remote",
    "data-files-retire-remote-ignores-retention",
    "data-files-retire-sweep-uncommitted",
    "data-files-retire-whole-snapshot",
    "mem-tier-cancel-no-flush",
    "mem-tier-current-3-exhaust",
    "mem-tier-no-capture-reservation",
    "mem-tier-no-one-call",
    "mem-tier-no-pruned-floor",
    "mem-tier-seal-delete-only",
    "mem-tier-seal-delete-only-sqlite",
    "schema",
    "schema-no-adopt",
    "schema-no-conform",
    "schema-positional",
    "schema-recreate-drops",
    "schema-replica-commits",
    "schema-stale-plan",
    "schema-takeover-narrows",
    "schema-takeover-trusts-checkpoint",
    "source-ack-before-acceptance",
    "source-no-redelivery-skip",
    "source-position-before-data",
    "source-positions",
    "standby-handoff",
    "standby-handoff-three",
    "standby-retake",
    "standby-retake-split-generations",
    "transactions-txn-1-exhaust",
    "transactions-txn-no-coordinator-wait-0-exhaust",
    "transactions-txn-no-create-once-0-exhaust",
    "transactions-txn-no-fence-check-0-exhaust",
    "transactions-txn-no-intent-check-1-exhaust",
    "transactions-txn-no-matching-0-exhaust",
    "transactions-txn-no-prepared-check-1-exhaust",
    "transactions-txn-no-reservation-0-exhaust",
    "unknown-outcome-no-fence-2-exhaust",
    "unknown-outcome-stale-read-2-exhaust",
    "unknown-outcome-wait-2-exhaust",
    "window-storage-7-exhaust",
    "window-storage-gc-early-5-exhaust",
    "window-storage-no-exists-5-exhaust",
];

impl Run {
    /// What this run demonstrates.
    #[must_use]
    pub fn kind(&self) -> Kind {
        if CURRENT_DEFECTS.contains(&self.name) {
            Kind::CurrentDefect
        } else if RULE_NOT_REQUIRED.contains(&self.name) {
            Kind::RuleNotRequired
        } else if STRONGER_PROPERTIES.contains(&self.name) {
            Kind::StrongerProperty
        } else if self.failure.is_empty() {
            Kind::Holds
        } else {
            Kind::RuleRequired
        }
    }
    /// Whether the implementation's tests replay this run's traces.
    #[must_use]
    pub fn replayed(&self) -> bool {
        REPLAYED_AGAINST_CODE.contains(&self.name)
    }
    /// A sampled (simulation) run, which cannot establish exhaustive safety.
    #[must_use]
    pub fn sampled(&self) -> bool {
        self.seed.is_some()
    }
}
/// Checker threads unless `MODEL_THREADS` says otherwise. Results do not depend
/// on it; past about six, the shared state set gains little.
const DEFAULT_THREADS: usize = 6;
/// All runs of the design, including safeguard-removal controls.
#[must_use]
pub fn runs() -> Vec<Run> {
    let mut declared = vec![
        Run {
            name: "mem-tier-current-3-exhaust",
            family: "mem-tier",
            mode: "mem-tier-current",
            bound: 3,
            seed: None,
            failure: "recovered reads match the source",
        },
        Run {
            name: "mem-tier-seal-delete-only",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-seal-delete-only-sqlite",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-sqlite",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-seal-delete-only-deep",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-deep",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-seal-delete-only-sqlite-deep",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-sqlite-deep",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-cancel-no-flush",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-cancel-no-flush",
            bound: 3,
            seed: None,
            failure: "recovered reads match the source",
        },
        Run {
            name: "mem-tier-no-one-call",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-no-one-call",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-no-insert-records",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-no-insert-records",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "mem-tier-no-capture-reservation",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-no-capture-reservation",
            bound: 3,
            seed: None,
            failure: "recovered reads match the source",
        },
        Run {
            name: "mem-tier-no-pruned-floor",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-no-pruned-floor",
            bound: 3,
            seed: None,
            failure: "recovered reads match the source",
        },
        Run {
            name: "mem-tier-late-stamp",
            family: "mem-tier",
            mode: "mem-tier-seal-delete-only-no-early-stamp",
            bound: 3,
            seed: None,
            // A late stamp never makes a row visible while the snapshot it
            // describes is live, so this mutation must hold (see the mem-tier
            // README).
            failure: "",
        },
        Run {
            name: "dataset-lifecycle",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "dataset-lifecycle-no-query-log-retention",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-query-log-retention",
            bound: 2,
            seed: None,
            failure: "I7 composed query snapshots",
        },
        Run {
            name: "dataset-lifecycle-no-index-checkpoint",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-index-checkpoint",
            bound: 2,
            seed: None,
            failure: "I8 composed checkpoint and PK recovery",
        },
        Run {
            name: "dataset-lifecycle-no-coverage",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-coverage",
            bound: 2,
            seed: None,
            failure: "I9 composed table rows",
        },
        Run {
            name: "dataset-lifecycle-no-upload-age",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-upload-age",
            bound: 2,
            seed: None,
            failure: "I4 composed retained objects",
        },
        Run {
            name: "dataset-lifecycle-no-table-scope",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-table-scope",
            bound: 2,
            seed: None,
            failure: "per-table composed allocation admitted",
        },
        Run {
            name: "dataset-lifecycle-no-commit-number",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle-no-commit-number",
            bound: 2,
            seed: None,
            failure: "I8 composed commit names one state",
        },
        Run {
            name: "dataset-lifecycle-4-simulation-7",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle",
            bound: 4,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "dataset-lifecycle-4-simulation-42",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle",
            bound: 4,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "dataset-lifecycle-4-simulation-20261024",
            family: "dataset-lifecycle",
            mode: "dataset-lifecycle",
            bound: 4,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "dataset-create",
            family: "dataset-create",
            mode: "dataset-create",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "dataset-create-folder-in-definition",
            family: "dataset-create",
            mode: "dataset-create-folder-in-definition",
            bound: 0,
            seed: None,
            failure: "an instance fails only for a different definition",
        },
        Run {
            name: "dataset-drop",
            family: "dataset-drop",
            mode: "dataset-drop",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "dataset-drop-takes-a-table-again",
            family: "dataset-drop",
            mode: "dataset-drop-takes-a-table-again",
            bound: 0,
            seed: None,
            failure: "no deletion removes the dataset",
        },
        Run {
            name: "dataset-drop-unregisters-any-folder",
            family: "dataset-drop",
            mode: "dataset-drop-unregisters-any-folder",
            bound: 0,
            seed: None,
            failure: "the registry names the log that holds the dataset",
        },
        Run {
            name: "dataset-drop-misses-the-new-dataset",
            family: "dataset-drop",
            mode: "dataset-drop-misses-the-new-dataset",
            bound: 0,
            seed: None,
            failure: "a drop reports no dataset only when there is none",
        },
        Run {
            name: "registry-create",
            family: "registry-create",
            mode: "registry-create",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "registry-create-unconditional",
            family: "registry-create",
            mode: "registry-create-unconditional",
            bound: 0,
            seed: None,
            failure: "a registered folder is never replaced",
        },
        Run {
            name: "dataset-create-keeps-own-folder",
            family: "dataset-create",
            mode: "dataset-create-keeps-own-folder",
            bound: 0,
            seed: None,
            failure: "every serving instance reads the registered folder",
        },
        Run {
            name: "definitions",
            family: "definitions",
            mode: "definitions",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "definitions-no-connection",
            family: "definitions",
            mode: "definitions-no-connection",
            bound: 0,
            seed: None,
            failure: "an instance reads only its own source's rows",
        },
        Run {
            name: "definitions-app-name",
            family: "definitions",
            mode: "definitions-app-name",
            bound: 0,
            seed: None,
            failure: "an instance fails only for a different definition",
        },
        Run {
            name: "definitions-rebuild",
            family: "definitions",
            mode: "definitions-rebuild",
            bound: 0,
            seed: None,
            failure: "an instance reads only its own source's rows",
        },
        Run {
            name: "definitions-no-check",
            family: "definitions",
            mode: "definitions-no-check",
            bound: 0,
            seed: None,
            failure: "an instance reads only its own source's rows",
        },
        Run {
            name: "definitions-unrecorded",
            family: "definitions",
            mode: "definitions-unrecorded",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "definitions-no-recheck-after-acquire",
            family: "definitions",
            mode: "definitions-no-recheck-after-acquire",
            bound: 0,
            seed: None,
            failure: "a copy's writer serves it",
        },
        Run {
            name: "definitions-unrecorded-admits",
            family: "definitions",
            mode: "definitions-unrecorded-admits",
            bound: 0,
            seed: None,
            failure: "an instance reads only its own source's rows",
        },
        Run {
            name: "definitions-reload-without-check",
            family: "definitions",
            mode: "definitions-reload-without-check",
            bound: 0,
            seed: None,
            failure: "an instance reads only its own source's rows",
        },
        Run {
            name: "definitions-failed-takes-lease",
            family: "definitions",
            mode: "definitions-failed-takes-lease",
            bound: 0,
            seed: None,
            failure: "a copy's writer serves it",
        },
        Run {
            name: "schema",
            family: "schema",
            mode: "schema",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "schema-positional",
            family: "schema",
            mode: "schema-positional",
            bound: 0,
            seed: None,
            failure: "a replica never serves rows misaligned with its schema",
        },
        Run {
            name: "schema-recreate-drops",
            family: "schema",
            mode: "schema-recreate-drops",
            bound: 0,
            seed: None,
            failure: "no instance drops a copy another serves",
        },
        Run {
            name: "schema-takeover-narrows",
            family: "schema",
            mode: "schema-takeover-narrows",
            bound: 0,
            seed: None,
            failure: "a copy's schema never narrows below its data",
        },
        Run {
            name: "schema-replica-commits",
            family: "schema",
            mode: "schema-replica-commits",
            bound: 0,
            seed: None,
            failure: "an instance fails only for a change it cannot apply",
        },
        Run {
            name: "schema-stale-plan",
            family: "schema",
            mode: "schema-stale-plan",
            bound: 0,
            seed: None,
            failure: "a query answers in the schema its instance serves",
        },
        Run {
            name: "schema-no-conform",
            family: "schema",
            mode: "schema-no-conform",
            bound: 0,
            seed: None,
            failure: "a replica never serves rows misaligned with its schema",
        },
        Run {
            name: "schema-takeover-trusts-checkpoint",
            family: "schema",
            mode: "schema-takeover-trusts-checkpoint",
            bound: 0,
            seed: None,
            failure: "a copy's schema never narrows below its data",
        },
        Run {
            name: "schema-no-adopt",
            family: "schema",
            mode: "schema-no-adopt",
            bound: 0,
            seed: None,
            failure: "a replica that followed the log serves the committed schema",
        },
        Run {
            name: "source-positions",
            family: "source-positions",
            mode: "source",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "source-ack-before-acceptance",
            family: "source-positions",
            mode: "source-ack-before-acceptance",
            bound: 2,
            seed: None,
            failure: "I2 source acknowledgement covered",
        },
        Run {
            name: "source-position-before-data",
            family: "source-positions",
            mode: "source-position-before-data",
            bound: 2,
            seed: None,
            failure: "I10 logged source position has its rows",
        },
        Run {
            name: "source-position-after-data",
            family: "source-positions",
            mode: "source-position-after-data",
            bound: 2,
            seed: None,
            failure: "I10 source append prefix exactly once",
        },
        Run {
            name: "source-no-redelivery-skip",
            family: "source-positions",
            mode: "source-no-redelivery-skip",
            bound: 2,
            seed: None,
            failure: "I10 source append prefix exactly once",
        },
        Run {
            name: "source-positions-idle",
            family: "source-positions",
            mode: "source-idle",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "source-idle-ack-applied",
            family: "source-positions",
            mode: "source-idle-ack-applied",
            bound: 3,
            seed: None,
            failure: "I2 source acknowledgement covered",
        },
        Run {
            name: "source-idle-reconnect-applied",
            family: "source-positions",
            mode: "source-idle-reconnect-applied",
            bound: 3,
            seed: None,
            failure: "I2 source acknowledgement covered",
        },
        Run {
            name: "object-names",
            family: "object-names",
            mode: "object-names",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "object-names-generation-only",
            family: "object-names",
            mode: "object-names-generation-only",
            bound: 2,
            seed: None,
            failure: "no name created with different bytes",
        },
        Run {
            name: "object-names-no-generation",
            family: "object-names",
            mode: "object-names-no-generation",
            bound: 2,
            seed: None,
            failure: "no name created with different bytes",
        },
        Run {
            name: "object-names-reuse-unit-id",
            family: "object-names",
            mode: "object-names-reuse-unit-id",
            bound: 2,
            seed: None,
            failure: "no name created with different bytes",
        },
        Run {
            name: "reads-linearizable",
            family: "reads",
            mode: "reads-index-load",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "reads-bounded",
            family: "reads",
            mode: "reads-index-load",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "reads-token-wait",
            family: "reads",
            mode: "reads-token-wait",
            bound: 0,
            seed: None,
            failure: "query includes every commit completed more than S before it started",
        },
        Run {
            name: "reads-response-time",
            family: "reads",
            mode: "reads-response-time",
            bound: 1,
            seed: None,
            failure: "query includes every commit completed more than S before it started",
        },
        Run {
            name: "reads-tick-only",
            family: "reads",
            mode: "reads-tick-only",
            bound: 0,
            seed: None,
            failure: "query includes every commit completed more than S before it started",
        },
        Run {
            name: "standby",
            family: "standby",
            mode: "standby",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-three",
            family: "standby",
            mode: "standby-three",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-early-safety",
            family: "standby",
            mode: "standby-early-safety",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-no-generation",
            family: "standby",
            mode: "standby-no-generation",
            bound: 0,
            seed: None,
            failure: "no stale-generation commit accepted",
        },
        Run {
            name: "standby-restart",
            family: "standby",
            mode: "standby-restart",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-restart-dup",
            family: "standby",
            mode: "standby-restart-dup",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-restart-dup-no-generation",
            family: "standby",
            mode: "standby-restart-dup-no-generation",
            bound: 0,
            seed: None,
            failure: "no stale-generation commit accepted",
        },
        Run {
            name: "standby-early-acquire",
            family: "standby",
            mode: "standby-early",
            bound: 0,
            seed: None,
            failure: "lease exclusive until expiry",
        },
        Run {
            name: "standby-local-files",
            family: "standby",
            mode: "standby-local-files",
            bound: 0,
            seed: None,
            failure: "standbys and new owners read every committed file",
        },
        Run {
            name: "standby-no-renew",
            family: "standby",
            mode: "standby-no-renew",
            bound: 0,
            seed: None,
            failure: "healthy holder keeps its lease",
        },
        Run {
            name: "standby-slow-load",
            family: "standby",
            mode: "standby-slow-load",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-slow-load-renew-after-load",
            family: "standby",
            mode: "standby-slow-load-renew-after-load",
            bound: 0,
            seed: None,
            failure: "healthy holder keeps its lease",
        },
        Run {
            name: "standby-handoff",
            family: "standby",
            mode: "standby-handoff",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-handoff-three",
            family: "standby",
            mode: "standby-handoff-three",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-handoff-release-first",
            family: "standby",
            mode: "standby-handoff-release-first",
            bound: 0,
            seed: None,
            failure: "no data write below the head's generation",
        },
        Run {
            name: "standby-handoff-unnamed",
            family: "standby",
            mode: "standby-handoff-unnamed",
            bound: 0,
            seed: None,
            failure: "a handed-over lease is taken without a lapse",
        },
        Run {
            name: "standby-retake",
            family: "standby",
            mode: "standby-retake",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-retake-split-generations",
            family: "standby",
            mode: "standby-retake-split",
            bound: 0,
            seed: None,
            failure: "a head takeover carries its lease's generation",
        },
        Run {
            name: "standby-reads",
            family: "standby",
            mode: "standby-reads",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-reads-response-time",
            family: "standby",
            mode: "standby-reads-response-time",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-no-gate",
            family: "standby",
            mode: "standby-reads-no-gate",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-from-written",
            family: "standby",
            mode: "standby-reads-from-written",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-clock-rate",
            family: "standby",
            mode: "standby-reads-clock-rate",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-reclaim",
            family: "standby",
            mode: "standby-reads-reclaim",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-reads-reclaim-missing-as-empty",
            family: "standby",
            mode: "standby-reads-reclaim-missing-as-empty",
            bound: 0,
            seed: None,
            failure: "rows or an error",
        },
        Run {
            name: "standby-reads-boot-clock",
            family: "standby",
            mode: "standby-reads-boot-clock",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-reads-boot-clock-suspend-monotonic",
            family: "standby",
            mode: "standby-reads-boot-clock-suspend-monotonic",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-boot-clock-no-rate-margin",
            family: "standby",
            mode: "standby-reads-boot-clock-no-rate-margin",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-reads-boot-clock-short-rate-margin",
            family: "standby",
            mode: "standby-reads-boot-clock-short-rate-margin",
            bound: 0,
            seed: None,
            failure: "a query sees every commit acknowledged before it started",
        },
        Run {
            name: "standby-partition",
            family: "standby",
            mode: "standby-partition",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "standby-partition-no-self-fence",
            family: "standby",
            mode: "standby-partition-no-self-fence",
            bound: 0,
            seed: None,
            failure: "new lease holder not blocked from the source consumer",
        },
        // The same graph as `standby-partition-no-self-fence`, declared as the
        // current code: a cut-off writer releases the consumer only on
        // reaching the location again (#16757).
        Run {
            name: "standby-partition-current",
            family: "standby",
            mode: "standby-partition-no-self-fence",
            bound: 0,
            seed: None,
            failure: "new lease holder not blocked from the source consumer",
        },
        // A writer that serves the changes it applied but has not committed:
        // a read shows rows beyond the committed head.
        Run {
            name: "standby-serves-buffer",
            family: "standby",
            mode: "standby-serves-buffer",
            bound: 0,
            seed: None,
            failure: "every instance reads only committed rows",
        },
        // It also keeps that buffer after demotion (#16931): once the new
        // writer commits the same change, a read shows it twice.
        Run {
            name: "standby-demoted-keeps-buffer",
            family: "standby",
            mode: "standby-demoted-keeps-buffer",
            bound: 0,
            seed: None,
            failure: "every instance reads a source prefix, with no row twice",
        },
        Run {
            name: "commits-restart-turnover",
            family: "commits",
            mode: "commit-restart",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-restart-no-persist-before-send",
            family: "commits",
            mode: "commit-restart-no-persist-before-send",
            bound: 2,
            seed: None,
            failure: "I2 acknowledged logical write exactly once",
        },
        Run {
            name: "checkpoint-packs",
            family: "checkpoint-packs",
            mode: "checkpoint-packs",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "checkpoint-packs-reuse-found-present",
            family: "checkpoint-packs",
            mode: "checkpoint-packs-reuse-found-present",
            bound: 2,
            seed: None,
            failure: "retained checkpoints are whole",
        },
        Run {
            name: "checkpoint-packs-collect-below-floor",
            family: "checkpoint-packs",
            mode: "checkpoint-packs-collect-below-floor",
            bound: 2,
            seed: None,
            failure: "retained checkpoints are whole",
        },
        Run {
            name: "checkpoint-packs-reuse-older-floor",
            family: "checkpoint-packs",
            mode: "checkpoint-packs-reuse-older-floor",
            bound: 2,
            seed: None,
            failure: "retained checkpoints are whole",
        },
        Run {
            name: "checkpoint-packs-collect-ignores-floor",
            family: "checkpoint-packs",
            mode: "checkpoint-packs-collect-ignores-floor",
            bound: 2,
            seed: None,
            failure: "retained checkpoints are whole",
        },
        Run {
            name: "checkpoint-packs-collect-trusts-recreated",
            family: "checkpoint-packs",
            mode: "checkpoint-packs-collect-trusts-recreated",
            bound: 2,
            seed: None,
            failure: "retained checkpoints are whole",
        },
        Run {
            name: "unknown-action-refusal",
            family: "action-compatibility",
            mode: "refuse",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "unknown-action-skip",
            family: "action-compatibility",
            mode: "skip",
            bound: 2,
            seed: None,
            failure: "I11 compatible replay or refusal",
        },
        Run {
            name: "unknown-action-upgrade",
            family: "action-compatibility",
            mode: "refuse-upgrade",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "unknown-action-upgrade-check-in-apply",
            family: "action-compatibility",
            mode: "refuse-upgrade-check-in-apply",
            bound: 2,
            seed: None,
            failure: "a newer reader opens every committed log",
        },
        Run {
            name: "transactions-three-participants-1-simulation-7",
            family: "transactions",
            mode: "resolution-txn-three-participants",
            bound: 1,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "transactions-three-participants-1-simulation-42",
            family: "transactions",
            mode: "resolution-txn-three-participants",
            bound: 1,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "transactions-three-participants-1-simulation-20261024",
            family: "transactions",
            mode: "resolution-txn-three-participants",
            bound: 1,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "retention",
            family: "retention",
            mode: "retention",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-readers",
            family: "retention",
            mode: "retention-readers",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-no-age-check",
            family: "retention",
            mode: "retention-no-age-check",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-no-margin",
            family: "retention",
            mode: "retention-no-margin",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-writer-clock",
            family: "retention",
            mode: "retention-writer-clock",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-list-date",
            family: "retention",
            mode: "retention-list-date",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-reref-published",
            family: "retention",
            mode: "retention-reref-published",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-reuse-found",
            family: "retention",
            mode: "retention-reuse-found",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-readers-no-retention",
            family: "retention",
            mode: "retention-readers-no-retention",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-stale-start",
            family: "retention",
            mode: "retention-readers-stale-start",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-keep-timestamps",
            family: "retention",
            mode: "retention-readers-keep-timestamps",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-volatile-removals",
            family: "retention",
            mode: "retention-readers-volatile-removals",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-sweep-removed",
            family: "retention",
            mode: "retention-readers-sweep-removed",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-response-time",
            family: "retention",
            mode: "retention-readers-response-time",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-missing-as-empty",
            family: "retention",
            mode: "retention-readers-missing-as-empty",
            bound: 0,
            seed: None,
            failure: "rows or an error",
        },
        Run {
            name: "retention-remote-gc",
            family: "retention",
            mode: "retention-remote-gc",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-readers-remote-gc",
            family: "retention",
            mode: "retention-readers-remote-gc",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-readers-checkpoint",
            family: "retention",
            mode: "retention-readers-checkpoint",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-readers-remote-gc-checkpoint",
            family: "retention",
            mode: "retention-readers-remote-gc-checkpoint",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-readers-remote-gc-checkpoint-root-omits",
            family: "retention",
            mode: "retention-readers-remote-gc-checkpoint-root-omits",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-remote-gc-blind-commit",
            family: "retention",
            mode: "retention-remote-gc-blind-commit",
            bound: 0,
            seed: None,
            failure: "committed state references only present objects",
        },
        Run {
            name: "retention-readers-remote-gc-keep-timestamps",
            family: "retention",
            mode: "retention-readers-remote-gc-keep-timestamps",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-checkpoint-root-omits",
            family: "retention",
            mode: "retention-readers-checkpoint-root-omits",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-readers-checkpoint-tail-only",
            family: "retention",
            mode: "retention-readers-checkpoint-tail-only",
            bound: 0,
            seed: None,
            failure: "a query within the retention never fails",
        },
        Run {
            name: "retention-deadline",
            family: "retention",
            mode: "retention-deadline",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "retention-deadline-no-margin",
            family: "retention",
            mode: "retention-deadline-no-margin",
            bound: 0,
            seed: None,
            failure: "a query fails only past confirm_sent + T, as outlived",
        },
        Run {
            name: "retention-deadline-from-start",
            family: "retention",
            mode: "retention-deadline-from-start",
            bound: 0,
            seed: None,
            failure: "a query fails only past confirm_sent + T, as outlived",
        },
        Run {
            name: "retention-deadline-response-time",
            family: "retention",
            mode: "retention-deadline-response-time",
            bound: 0,
            seed: None,
            failure: "a query fails only past confirm_sent + T, as outlived",
        },
        Run {
            name: "retention-deadline-ignores-deadline",
            family: "retention",
            mode: "retention-deadline-ignores-deadline",
            bound: 0,
            seed: None,
            failure: "a query fails only past confirm_sent + T, as outlived",
        },
        Run {
            name: "retention-deadline-missing-as-empty",
            family: "retention",
            mode: "retention-deadline-missing-as-empty",
            bound: 0,
            seed: None,
            failure: "rows or an error",
        },
        Run {
            name: "retention-deadline-all-present",
            family: "retention",
            mode: "retention-deadline-all-present",
            bound: 0,
            seed: None,
            failure: "a replica read never finds a deleted object",
        },
        Run {
            name: "naming",
            family: "state-rules",
            mode: "identity-design",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicated-copy",
            family: "replicas",
            mode: "replicated-copy",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicated-copy-no-frontier",
            family: "replicas",
            mode: "replicated-copy-no-frontier",
            bound: 0,
            seed: None,
            failure: replicas::COPY_ADOPTION,
        },
        Run {
            name: "replicated-copy-adopt-lower",
            family: "replicas",
            mode: "replicated-copy-adopt-lower",
            bound: 0,
            seed: None,
            failure: replicas::COPY_MONOTONE,
        },
        Run {
            name: "replicated-copy-missing-as-empty",
            family: "replicas",
            mode: "replicated-copy-missing-as-empty",
            bound: 0,
            seed: None,
            failure: replicas::COPY_ROWS,
        },
        Run {
            name: "replicated-copy-unchecked-checkpoint",
            family: "replicas",
            mode: "replicated-copy-unchecked-checkpoint",
            bound: 0,
            seed: None,
            failure: replicas::COPY_COLD,
        },
        Run {
            name: "replicated-copy-adoption-all-present",
            family: "replicas",
            mode: "replicated-copy-adoption-all-present",
            bound: 0,
            seed: None,
            failure: replicas::COPY_FULL_STATE,
        },
        Run {
            name: "replicated-copy-every-final-head",
            family: "replicas",
            mode: "replicated-copy-every-final-head",
            bound: 0,
            seed: None,
            failure: replicas::COPY_CATCH_UP,
        },
        Run {
            name: "replicated-copy-retired-tail",
            family: "replicas",
            mode: "replicated-copy-retired-tail",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicas",
            family: "replicas",
            mode: "replicas",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicas-readers",
            family: "replicas",
            mode: "replicas-readers",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicas-readers-source-404-only",
            family: "replicas",
            mode: "replicas-readers-source-404-only",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicas-readers-adoption-all-present",
            family: "replicas",
            mode: "replicas-readers-adoption-all-present",
            bound: 0,
            seed: None,
            failure: "an adopted head references only objects in the replica",
        },
        Run {
            name: "replicas-readers-no-frontier",
            family: "replicas",
            mode: "replicas-readers-no-frontier",
            bound: 0,
            seed: None,
            failure: "a head confirmed current references only objects in the replica",
        },
        Run {
            name: "replicas-readers-adopt-lower",
            family: "replicas",
            mode: "replicas-readers-adopt-lower",
            bound: 0,
            seed: None,
            failure: "a reader never adopts a lower head",
        },
        Run {
            name: "replicas-readers-replica-time",
            family: "replicas",
            mode: "replicas-readers-replica-time",
            bound: 0,
            seed: None,
            failure: "a query within the protection window never fails",
        },
        Run {
            name: "replicas-readers-missing-as-empty",
            family: "replicas",
            mode: "replicas-readers-missing-as-empty",
            bound: 0,
            seed: None,
            failure: "rows or an error",
        },
        Run {
            name: "replicas-orphan-head-age",
            family: "replicas",
            mode: "replicas-orphan-head-age",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "replicas-eu-age-only",
            family: "replicas",
            mode: "replicas-eu-age-only",
            bound: 0,
            seed: None,
            failure: "replica GC never deletes an object the source head references",
        },
        Run {
            name: "replicas-eu-orphan-no-source-check",
            family: "replicas",
            mode: "replicas-eu-orphan-no-source-check",
            bound: 0,
            seed: None,
            failure: "replica GC never deletes an object the source head references",
        },
        Run {
            name: "naming",
            family: "state-rules",
            mode: "identity-design",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "naming-no-commit-number",
            family: "state-rules",
            mode: "identity-design-no-number",
            bound: 3,
            seed: None,
            failure: "state name determines physical state",
        },
        Run {
            name: "table-seq",
            family: "state-rules",
            mode: "tables-design",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "table-seq-no-table-scope",
            family: "state-rules",
            mode: "tables-design-no-table-scope",
            bound: 3,
            seed: None,
            failure: "per-table allocated record never refused",
        },
        Run {
            name: "delete-coverage",
            family: "state-rules",
            mode: "coverage-design",
            bound: 4,
            seed: None,
            failure: "",
        },
        Run {
            name: "delete-coverage-no-cold",
            family: "state-rules",
            mode: "coverage-design-no-cold",
            bound: 4,
            seed: None,
            failure: "I9 coverage equals serial oracle",
        },
        Run {
            name: "delete-coverage-inline",
            family: "state-rules",
            mode: "coverage-design-inline",
            bound: 4,
            seed: None,
            failure: "",
        },
        Run {
            name: "delete-coverage-inline-no-inline-floor",
            family: "state-rules",
            mode: "coverage-design-inline-no-inline-floor",
            bound: 4,
            seed: None,
            failure: "I9 coverage equals serial oracle",
        },
        Run {
            name: "pk-index-checkpoint",
            family: "state-rules",
            mode: "index-design",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "pk-index-checkpoint-no-refresh",
            family: "state-rules",
            mode: "index-design-no-refresh",
            bound: 3,
            seed: None,
            failure: "I8 recovered index equals full key set",
        },
        Run {
            name: "delete-coverage-6-simulation-7",
            family: "state-rules",
            mode: "coverage-design",
            bound: 6,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "delete-coverage-6-simulation-42",
            family: "state-rules",
            mode: "coverage-design",
            bound: 6,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "delete-coverage-6-simulation-20261024",
            family: "state-rules",
            mode: "coverage-design",
            bound: 6,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "seq-order-2-exhaust",
            family: "seq-order",
            mode: "single",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "seq-order-two-writers-2-exhaust",
            family: "seq-order",
            mode: "two-writers",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "seq-order-maintenance-draw",
            family: "seq-order",
            mode: "single-maintenance-draw",
            bound: 1,
            seed: None,
            failure: "I9 per-key visibility equals commit-order reference",
        },
        Run {
            name: "seq-order-no-shift",
            family: "seq-order",
            mode: "two-writers-no-shift",
            bound: 2,
            seed: None,
            failure: "I9 per-key visibility equals commit-order reference",
        },
        Run {
            name: "seq-order-drawn-cutoff",
            family: "seq-order",
            mode: "single-drawn-cutoff",
            bound: 1,
            seed: None,
            failure: "I9 per-key visibility equals commit-order reference",
        },
        Run {
            name: "seq-order-non-uniform",
            family: "seq-order",
            mode: "two-writers-non-uniform",
            bound: 2,
            seed: None,
            failure: "I9 per-key visibility equals commit-order reference",
        },
        Run {
            name: "seq-order-two-writers-3-simulation-7",
            family: "seq-order",
            mode: "two-writers",
            bound: 3,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "seq-order-two-writers-3-simulation-42",
            family: "seq-order",
            mode: "two-writers",
            bound: 3,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "seq-order-two-writers-3-simulation-20261024",
            family: "seq-order",
            mode: "two-writers",
            bound: 3,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "commits-retry",
            family: "commits",
            mode: "commit-retry",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-failed-resend-rejects",
            family: "commits",
            mode: "commit-retry-failed-resend-rejects",
            bound: 2,
            seed: None,
            failure: "I5 resolution sound",
        },
        Run {
            name: "commits-no-resolve-before-retry",
            family: "commits",
            mode: "commit-retry-no-resolve-before-retry",
            bound: 2,
            seed: None,
            failure: "I2 acknowledged logical write exactly once",
        },
        Run {
            name: "commits-retry-expiry",
            family: "commits",
            mode: "commit-retry-expiry",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-retry-expiry-no-horizon",
            family: "commits",
            mode: "commit-retry-expiry-no-horizon",
            bound: 2,
            seed: None,
            failure: "logical write never applied twice",
        },
        Run {
            name: "commits-etag",
            family: "commits",
            mode: "commit-etag",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-etag-repeat",
            family: "commits",
            mode: "commit-etag-repeat",
            bound: 1,
            seed: None,
            failure: "I1 unique accepted position",
        },
        Run {
            name: "commit-guards",
            family: "commits",
            mode: "commit-guards",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-commit-2-exhaust",
            family: "commits",
            mode: "commit",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-commit-4-simulation-20261024",
            family: "commits",
            mode: "commit",
            bound: 4,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "commits-commit-4-simulation-42",
            family: "commits",
            mode: "commit",
            bound: 4,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "commits-commit-4-simulation-7",
            family: "commits",
            mode: "commit",
            bound: 4,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "commits-commit-focus-copy-2-exhaust",
            family: "commits",
            mode: "commit-focus-copy",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-commit-focus-observed-2-exhaust",
            family: "commits",
            mode: "commit-focus-observed",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-commit-no-copy-2-exhaust",
            family: "commits",
            mode: "commit-no-copy",
            bound: 2,
            seed: None,
            failure: "I4 missing is error and retained references live",
        },
        Run {
            name: "commits-commit-no-observed-2-exhaust",
            family: "commits",
            mode: "commit-no-observed",
            bound: 2,
            seed: None,
            failure: "I8 replay equality",
        },
        Run {
            name: "commits-storage-2-exhaust",
            family: "commits",
            mode: "storage",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "commits-storage-4-simulation-20261024",
            family: "commits",
            mode: "storage",
            bound: 4,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "commits-storage-4-simulation-42",
            family: "commits",
            mode: "storage",
            bound: 4,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "commits-storage-4-simulation-7",
            family: "commits",
            mode: "storage",
            bound: 4,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "commits-storage-no-missing-2-exhaust",
            family: "commits",
            mode: "storage-no-missing",
            bound: 2,
            seed: None,
            failure: "I8 replay equality",
        },
        Run {
            name: "commits-storage-no-published-2-exhaust",
            family: "commits",
            mode: "storage-no-published",
            bound: 2,
            seed: None,
            failure: "I4 missing is error and retained references live",
        },
        Run {
            name: "transactions-txn-1-exhaust",
            family: "transactions",
            mode: "resolution-txn",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "transactions-txn-2-simulation-20261024",
            family: "transactions",
            mode: "resolution-txn",
            bound: 2,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "transactions-txn-2-simulation-42",
            family: "transactions",
            mode: "resolution-txn",
            bound: 2,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "transactions-txn-2-simulation-7",
            family: "transactions",
            mode: "resolution-txn",
            bound: 2,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "transactions-txn-3-simulation-20261024",
            family: "transactions",
            mode: "resolution-txn",
            bound: 3,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "transactions-txn-3-simulation-42",
            family: "transactions",
            mode: "resolution-txn",
            bound: 3,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "transactions-txn-3-simulation-7",
            family: "transactions",
            mode: "resolution-txn",
            bound: 3,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "transactions-txn-no-create-once-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-create-once",
            bound: 0,
            seed: None,
            failure: "I6 participants never disagree",
        },
        Run {
            name: "transactions-txn-no-matching-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-matching",
            bound: 0,
            seed: None,
            failure: "I8 visible replay equality",
        },
        Run {
            name: "transactions-txn-no-owner-resolve-1-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-owner-resolve",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "transactions-txn-no-reader-log-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-reader-log",
            bound: 0,
            seed: None,
            failure: "I8 visible replay equality",
        },
        Run {
            name: "transactions-txn-no-reservation-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-reservation",
            bound: 0,
            seed: None,
            failure: "I8 visible replay equality",
        },
        Run {
            name: "transactions-txn-no-fence-check-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-fence-check",
            bound: 0,
            seed: None,
            failure: "a prepared participant keeps its transaction's records",
        },
        Run {
            name: "transactions-txn-no-prepared-check-1-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-prepared-check",
            bound: 1,
            seed: None,
            failure: "a prepared participant keeps its transaction's records",
        },
        Run {
            name: "transactions-txn-no-intent-check-1-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-intent-check",
            bound: 1,
            seed: None,
            failure: "the coordinator reports the transaction's decision",
        },
        Run {
            name: "transactions-txn-no-coordinator-wait-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-coordinator-wait",
            bound: 0,
            seed: None,
            failure: "a prepared participant keeps its transaction's records",
        },
        Run {
            name: "transactions-txn-no-roots-0-exhaust",
            family: "transactions",
            mode: "resolution-txn-no-roots",
            bound: 0,
            seed: None,
            failure: "I4 Prepare and visible objects survive",
        },
        Run {
            name: "window-storage-7-exhaust",
            family: "window",
            mode: "storage",
            bound: 7,
            seed: None,
            failure: "",
        },
        Run {
            name: "window-storage-7-simulation-20261024",
            family: "window",
            mode: "storage",
            bound: 7,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "window-storage-7-simulation-42",
            family: "window",
            mode: "storage",
            bound: 7,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "window-storage-7-simulation-7",
            family: "window",
            mode: "storage",
            bound: 7,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "window-storage-9-simulation-20261024",
            family: "window",
            mode: "storage",
            bound: 9,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "window-storage-9-simulation-42",
            family: "window",
            mode: "storage",
            bound: 9,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "window-storage-9-simulation-7",
            family: "window",
            mode: "storage",
            bound: 9,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "window-storage-no-exists-5-exhaust",
            family: "window",
            mode: "storage-no-exists",
            bound: 5,
            seed: None,
            failure: "I8 recovery replay equality including payload bytes",
        },
        Run {
            name: "window-storage-gc-early-5-exhaust",
            family: "window",
            mode: "storage-gc-early",
            bound: 5,
            seed: None,
            failure: "I7 query within retention reads its snapshot",
        },
        Run {
            name: "window-storage-no-final-5-exhaust",
            family: "window",
            mode: "storage-no-final",
            bound: 5,
            seed: None,
            failure: "I8 recovery replay equality including payload bytes",
        },
        Run {
            name: "window-storage-no-range-5-exhaust",
            family: "window",
            mode: "storage-no-range",
            bound: 5,
            seed: None,
            failure: "I8 recovery replay equality including payload bytes",
        },
        Run {
            name: "window-storage-no-stable-cut-5-exhaust",
            family: "window",
            mode: "storage-no-stable-cut",
            bound: 5,
            seed: None,
            failure: "I8 recovery replay equality including payload bytes",
        },
        Run {
            name: "window-txn-0-exhaust",
            family: "transactions",
            mode: "txn",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "window-txn-2-simulation-20261024",
            family: "transactions",
            mode: "txn",
            bound: 2,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "window-txn-2-simulation-42",
            family: "transactions",
            mode: "txn",
            bound: 2,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "window-txn-2-simulation-7",
            family: "transactions",
            mode: "txn",
            bound: 2,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "window-txn-3-simulation-20261024",
            family: "transactions",
            mode: "txn",
            bound: 3,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "window-txn-3-simulation-42",
            family: "transactions",
            mode: "txn",
            bound: 3,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "window-txn-3-simulation-7",
            family: "transactions",
            mode: "txn",
            bound: 3,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "publisher-design-2-exhaust",
            family: "publisher",
            mode: "design",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "publisher-no-dedup-2-exhaust",
            family: "publisher",
            mode: "no-dedup",
            bound: 2,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-no-dedup-read-2-exhaust",
            family: "publisher",
            mode: "no-dedup-read",
            bound: 2,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-stamp-at-staging-2-exhaust",
            family: "publisher",
            mode: "stamp-at-staging",
            bound: 2,
            seed: None,
            failure: "sequence numbers rise in commit order",
        },
        Run {
            name: "publisher-ack-before-accept-2-exhaust",
            family: "publisher",
            mode: "ack-before-accept",
            bound: 2,
            seed: None,
            failure: "an acknowledged batch is committed",
        },
        Run {
            name: "publisher-position-apart-2-exhaust",
            family: "publisher",
            mode: "position-apart",
            bound: 2,
            seed: None,
            failure: "a slice's position never passes its committed rows",
        },
        Run {
            name: "publisher-conflicts-design-1-exhaust",
            family: "publisher-conflicts",
            mode: "design",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "publisher-conflicts-no-check-1-exhaust",
            family: "publisher-conflicts",
            mode: "no-check",
            bound: 1,
            seed: None,
            failure: "a committed batch read the values current at its commit",
        },
        Run {
            name: "publisher-conflicts-no-buffered-check-1-exhaust",
            family: "publisher-conflicts",
            mode: "no-buffered-check",
            bound: 1,
            seed: None,
            failure: "a committed batch read the values current at its commit",
        },
        Run {
            name: "publisher-conflicts-incomplete-footprint-1-exhaust",
            family: "publisher-conflicts",
            mode: "incomplete-footprint",
            bound: 1,
            seed: None,
            failure: "a committed batch read the values current at its commit",
        },
        Run {
            name: "publisher-conflicts-shared-key-slices-1-exhaust",
            family: "publisher-conflicts",
            mode: "shared-key-slices",
            bound: 1,
            seed: None,
            failure: "the source's last change of a key is the one that holds",
        },
        Run {
            name: "publisher-retirement-design-3-exhaust",
            family: "publisher-retirement",
            mode: "design",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "publisher-retirement-delay-equals-deadline-3-exhaust",
            family: "publisher-retirement",
            mode: "delay-equals-deadline",
            bound: 3,
            seed: None,
            failure: "every batch has an answer by its resend deadline",
        },
        Run {
            name: "publisher-retirement-expire-without-mark-3-exhaust",
            family: "publisher-retirement",
            mode: "expire-without-mark",
            bound: 3,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-retirement-mark-apart-3-exhaust",
            family: "publisher-retirement",
            mode: "mark-apart",
            bound: 3,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-retirement-deadline-after-retirement-3-exhaust",
            family: "publisher-retirement",
            mode: "deadline-after-retirement",
            bound: 3,
            seed: None,
            failure: "an expired batch is never committed",
        },
        Run {
            name: "publisher-retirement-no-roll-3-exhaust",
            family: "publisher-retirement",
            mode: "no-roll",
            bound: 3,
            seed: None,
            failure: "every batch has an answer by its resend deadline",
        },
        Run {
            name: "publisher-retirement-any-stamp-2-exhaust",
            family: "publisher-retirement",
            mode: "any-stamp",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "publisher-retirement-stamp-at-arrival-3-exhaust",
            family: "publisher-retirement",
            mode: "stamp-at-arrival",
            bound: 3,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-retirement-counter-overwrites-3-exhaust",
            family: "publisher-retirement",
            mode: "counter-overwrites",
            bound: 3,
            seed: None,
            failure: "a batch is committed at most once",
        },
        Run {
            name: "publisher-retirement-stale-floor-3-exhaust",
            family: "publisher-retirement",
            mode: "stale-floor",
            bound: 3,
            seed: None,
            failure: "only a batch staged no later than a retired slice's last batch, give or take the stamp's lag, is expired",
        },
        Run {
            name: "ingest-log-design-2-exhaust",
            family: "ingest-log",
            mode: "design",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-log-close-pending-2-exhaust",
            family: "ingest-log",
            mode: "close-pending",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-update-design-1-exhaust",
            family: "ingest-update",
            mode: "design",
            bound: 1,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-update-split-delete-1-exhaust",
            family: "ingest-update",
            mode: "split-delete",
            bound: 1,
            seed: None,
            failure: "an acknowledged row survives an update and recovery",
        },
        Run {
            name: "ingest-update-shared-buffer-1-exhaust",
            family: "ingest-update",
            mode: "shared-buffer",
            bound: 1,
            seed: None,
            failure: "an acknowledged row survives an update and recovery",
        },
        Run {
            name: "ingest-update-failed-abort-1-exhaust",
            family: "ingest-update",
            mode: "failed-abort",
            bound: 1,
            seed: None,
            failure: "an acknowledged row survives an update and recovery",
        },
        Run {
            name: "ingest-log-miss-live-2-exhaust",
            family: "ingest-log",
            mode: "miss-live",
            bound: 2,
            seed: None,
            failure: "a live query covers its captured prefix exactly once",
        },
        Run {
            name: "ingest-log-cursor-lock-2-exhaust",
            family: "ingest-log",
            mode: "cursor-lock",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-log-recovery-staged-design-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-design",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-log-recovery-staged-unfenced-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-unfenced",
            bound: 2,
            seed: None,
            failure: "a former writer cannot commit during recovery",
        },
        Run {
            name: "ingest-log-recovery-staged-no-owner-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-no-owner",
            bound: 2,
            seed: None,
            failure: "a former writer cannot commit during recovery",
        },
        Run {
            name: "ingest-log-recovery-staged-no-bound-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-no-bound",
            bound: 2,
            seed: None,
            failure: "a commit cannot pass the verified log prefix",
        },
        Run {
            name: "ingest-log-recovery-staged-require-contiguous-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-require-contiguous",
            bound: 2,
            seed: None,
            failure: "a verified skipped prefix can complete repair",
        },
        Run {
            name: "ingest-log-recovery-staged-omit-readable-2-exhaust",
            family: "ingest-log",
            mode: "recovery-staged-omit-readable",
            bound: 2,
            seed: None,
            failure: "a committed prefix keeps every verified row",
        },
        Run {
            name: "ingest-log-recovery-design-2-exhaust",
            family: "ingest-log",
            mode: "recovery-design",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-log-recovery-refuse-read-2-exhaust",
            family: "ingest-log",
            mode: "recovery-refuse-read",
            bound: 2,
            seed: None,
            failure: "an intact adopted copy can be readied",
        },
        Run {
            name: "ingest-log-recovery-no-prefix-hash-2-exhaust",
            family: "ingest-log",
            mode: "recovery-no-prefix-hash",
            bound: 2,
            seed: None,
            failure: "a changed adopted prefix cannot be readied",
        },
        Run {
            name: "ingest-log-recovery-unbounded-adoption-2-exhaust",
            family: "ingest-log",
            mode: "recovery-unbounded-adoption",
            bound: 2,
            seed: None,
            failure: "post-adoption damage cannot be discarded",
        },
        Run {
            name: "ingest-log-recovery-unbound-identity-2-exhaust",
            family: "ingest-log",
            mode: "recovery-unbound-identity",
            bound: 2,
            seed: None,
            failure: "a foreign segment cannot be readied",
        },
        Run {
            name: "ingest-log-recovery-forget-release-2-exhaust",
            family: "ingest-log",
            mode: "recovery-forget-release",
            bound: 2,
            seed: None,
            failure: "an idle roll retains released capacity",
        },
        Run {
            name: "ingest-log-recovery-definite-error-2-exhaust",
            family: "ingest-log",
            mode: "recovery-definite-error",
            bound: 2,
            seed: None,
            failure: "an ambiguous write is not reported unstored",
        },
        Run {
            name: "ingest-log-recovery-no-clear-marker-2-exhaust",
            family: "ingest-log",
            mode: "recovery-no-clear-marker",
            bound: 2,
            seed: None,
            failure: "an interrupted clear can resume",
        },
        Run {
            name: "ingest-log-recovery-forget-recovered-witness-2-exhaust",
            family: "ingest-log",
            mode: "recovery-forget-recovered-witness",
            bound: 2,
            seed: None,
            failure: "post-adoption damage after idle is reported",
        },
        Run {
            name: "ingest-log-recovery-verify-released-prefix-2-exhaust",
            family: "ingest-log",
            mode: "recovery-verify-released-prefix",
            bound: 2,
            seed: None,
            failure: "a committed copied prefix cannot block the intact suffix",
        },
        Run {
            name: "ingest-log-recovery-recopy-adopted-2-exhaust",
            family: "ingest-log",
            mode: "recovery-recopy-adopted",
            bound: 2,
            seed: None,
            failure: "an intact copied export is not discarded by a second kept copy",
        },
        Run {
            name: "ingest-log-inherit-ready-2-exhaust",
            family: "ingest-log",
            mode: "inherit-ready",
            bound: 2,
            seed: None,
            failure: "ready reads include acknowledged records",
        },
        Run {
            name: "ingest-log-replay-before-claim-2-exhaust",
            family: "ingest-log",
            mode: "replay-before-claim",
            bound: 2,
            seed: None,
            failure: "an open delivers each replay record once",
        },
        Run {
            name: "ingest-log-ack-before-witness-2-exhaust",
            family: "ingest-log",
            mode: "ack-before-witness",
            bound: 2,
            seed: None,
            failure: "acknowledgements have durable witnesses",
        },
        Run {
            name: "ingest-log-ack-before-data-2-exhaust",
            family: "ingest-log",
            mode: "ack-before-data",
            bound: 2,
            seed: None,
            failure: "acknowledgements have durable records",
        },
        Run {
            name: "ingest-log-missing-tail-2-exhaust",
            family: "ingest-log",
            mode: "missing-tail",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "ingest-log-ignore-cursor-2-exhaust",
            family: "ingest-log",
            mode: "ignore-cursor",
            bound: 2,
            seed: None,
            failure: "a missing acknowledged tail never readies",
        },
        Run {
            name: "ingest-log-ack-before-cursor-2-exhaust",
            family: "ingest-log",
            mode: "ack-before-cursor",
            bound: 2,
            seed: None,
            failure: "acknowledgements have a published cursor",
        },
        Run {
            name: "ingest-log-stale-follower-2-exhaust",
            family: "ingest-log",
            mode: "stale-follower",
            bound: 2,
            seed: None,
            failure: "ready reads include acknowledged records",
        },
        Run {
            name: "ingest-log-stale-retry-2-exhaust",
            family: "ingest-log",
            mode: "stale-retry",
            bound: 2,
            seed: None,
            failure: "checkpoint covers the exact log prefix",
        },
        Run {
            name: "ingest-log-unordered-retry-2-exhaust",
            family: "ingest-log",
            mode: "unordered-retry",
            bound: 2,
            seed: None,
            failure: "checkpoint covers the exact log prefix",
        },
        Run {
            name: "ingest-log-early-ready-2-exhaust",
            family: "ingest-log",
            mode: "early-ready",
            bound: 2,
            seed: None,
            failure: "ready reads include acknowledged records",
        },
        Run {
            name: "ingest-log-early-downgrade-2-exhaust",
            family: "ingest-log",
            mode: "early-downgrade",
            bound: 2,
            seed: None,
            failure: "downgrade requires a drained log",
        },
        Run {
            name: "staged-files-design-2-exhaust",
            family: "staged-files",
            mode: "design",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "staged-files-no-retired-check-2-exhaust",
            family: "staged-files",
            mode: "no-retired-check",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-files-retire-stale-view-2-exhaust",
            family: "staged-files",
            mode: "retire-stale-view",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-files-unfenced-sweep-2-exhaust",
            family: "staged-files",
            mode: "unfenced-sweep",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-stamps-reservation-gate-only-2-exhaust",
            family: "staged-stamps",
            mode: "reservation-gate-only",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-stamps-gate-2-exhaust",
            family: "staged-stamps",
            mode: "gate",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "staged-stamps-gate-unbound-2-exhaust",
            family: "staged-stamps",
            mode: "gate-unbound",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-stamps-gate-ignores-generation-2-exhaust",
            family: "staged-stamps",
            mode: "gate-ignores-generation",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "staged-stamps-takeover-keeps-buffer-2-exhaust",
            family: "staged-stamps",
            mode: "takeover-keeps-buffer",
            bound: 2,
            seed: None,
            failure: "a named file is never retired or deleted",
        },
        Run {
            name: "group-commit-ordered-4-exhaust",
            family: "group-commit",
            mode: "ordered",
            bound: 4,
            seed: None,
            failure: "",
        },
        Run {
            name: "group-commit-unordered-3-exhaust",
            family: "group-commit",
            mode: "unordered",
            bound: 3,
            seed: None,
            failure: "a reader sees the key exactly once",
        },
        Run {
            name: "commit-joining-ordered-3-exhaust",
            family: "commit-joining",
            mode: "ordered",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "commit-joining-marks-scope-2-exhaust",
            family: "commit-joining",
            mode: "marks-scope",
            bound: 2,
            seed: None,
            failure: "an acknowledged write and all it was applied on have committed",
        },
        Run {
            name: "commit-joining-keeps-dependents-2-exhaust",
            family: "commit-joining",
            mode: "keeps-dependents",
            bound: 2,
            seed: None,
            failure: "no change commits without what it was applied on",
        },
        Run {
            name: "group-commit-buffered-reads-4-exhaust",
            family: "group-commit",
            mode: "buffered-reads",
            bound: 4,
            seed: None,
            failure: "",
        },
        Run {
            name: "rewrite-statistics-one-record-3-exhaust",
            family: "rewrite-statistics",
            mode: "one-record",
            bound: 3,
            seed: None,
            failure: "",
        },
        Run {
            name: "rewrite-statistics-after-commit-3-exhaust",
            family: "rewrite-statistics",
            mode: "after-commit",
            bound: 3,
            seed: None,
            failure: "a compaction that read every write it kept leaves no replaced row's value",
        },
        Run {
            name: "rewrite-statistics-ignores-late-writes-3-exhaust",
            family: "rewrite-statistics",
            mode: "ignores-late-writes",
            bound: 3,
            seed: None,
            failure: "statistics hold every live row's value or leave its file unsketched",
        },
        Run {
            name: "rewrite-statistics-keeps-captured-deltas-3-exhaust",
            family: "rewrite-statistics",
            mode: "keeps-captured-deltas",
            bound: 3,
            seed: None,
            failure: "an exact count with every file sketched is the live row count",
        },
        Run {
            name: "rewrite-statistics-exact-after-cancel-3-exhaust",
            family: "rewrite-statistics",
            mode: "exact-after-cancel",
            bound: 3,
            seed: None,
            failure: "an exact count with every file sketched is the live row count",
        },
        Run {
            name: "rewrite-statistics-published-only-3-exhaust",
            family: "rewrite-statistics",
            mode: "published-only",
            bound: 3,
            seed: None,
            failure: "statistics hold every live row's value or leave its file unsketched",
        },
        Run {
            name: "unknown-outcome-wait-2-exhaust",
            family: "unknown-outcome",
            mode: "wait",
            bound: 2,
            seed: None,
            failure: "",
        },
        Run {
            name: "unknown-outcome-stale-read-2-exhaust",
            family: "unknown-outcome",
            mode: "stale-read",
            bound: 2,
            seed: None,
            failure: "logical write never applied twice",
        },
        Run {
            name: "unknown-outcome-no-fence-2-exhaust",
            family: "unknown-outcome",
            mode: "no-fence",
            bound: 2,
            seed: None,
            failure: "unknown commit never lands after the log resumes",
        },
        // A keyless UPDATE's removal and addition in one record (#17673).
        Run {
            name: "held-update-held-exhaust",
            family: "held-update",
            mode: "held",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "held-update-no-publisher-admission-exhaust",
            family: "held-update",
            mode: "no-publisher-admission",
            bound: 0,
            seed: None,
            failure: "a replacement waits for committed UPDATE publication",
        },
        Run {
            name: "held-update-two-commits-exhaust",
            family: "held-update",
            mode: "two-commits",
            bound: 0,
            seed: None,
            failure: "the head holds the rows before or after the UPDATE",
        },
        Run {
            name: "held-update-no-mark-after-hand-over-exhaust",
            family: "held-update",
            mode: "no-mark-after-hand-over",
            bound: 0,
            seed: None,
            failure: "a query served after the UPDATE answers the head",
        },
        Run {
            name: "held-update-no-mark-for-holds-exhaust",
            family: "held-update",
            mode: "no-mark-for-holds",
            bound: 0,
            seed: None,
            failure: "a query served after the UPDATE answers the head",
        },
        Run {
            name: "held-update-retry-after-lost-answer-exhaust",
            family: "held-update",
            mode: "retry-after-lost-answer",
            bound: 0,
            seed: None,
            failure: "the UPDATE applies at most once",
        },
        Run {
            name: "held-update-retry-after-leaked-hold-exhaust",
            family: "held-update",
            mode: "retry-after-leaked-hold",
            bound: 0,
            seed: None,
            failure: "an UPDATE that reports success applied once",
        },
        // A replaced snapshot kept as a delta from its successor (#17333).
        Run {
            name: "snapshot-deltas",
            family: "snapshot-deltas",
            mode: "snapshot-deltas",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "snapshot-deltas-revival",
            family: "snapshot-deltas",
            mode: "revival",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "snapshot-deltas-forget-at-departure",
            family: "snapshot-deltas",
            mode: "forget-at-departure",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-forget-ignores-retention",
            family: "snapshot-deltas",
            mode: "forget-ignores-retention",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-no-cascade",
            family: "snapshot-deltas",
            mode: "no-cascade",
            bound: 0,
            seed: None,
            failure: "every kept replaced snapshot resolves",
        },
        Run {
            name: "snapshot-deltas-no-cascade-revival",
            family: "snapshot-deltas",
            mode: "no-cascade-revival",
            bound: 0,
            seed: None,
            failure: "every kept replaced snapshot resolves",
        },
        Run {
            name: "snapshot-deltas-drops-ranges",
            family: "snapshot-deltas",
            mode: "drops-ranges",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-drops-changed",
            family: "snapshot-deltas",
            mode: "drops-changed",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-no-rebase",
            family: "snapshot-deltas",
            mode: "no-rebase",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-carry-no-version-check",
            family: "snapshot-deltas",
            mode: "carry-no-version-check",
            bound: 0,
            seed: None,
            failure: "a live file's range covers its commit sequences",
        },
        Run {
            name: "snapshot-deltas-timer-by-id",
            family: "snapshot-deltas",
            mode: "timer-by-id",
            bound: 0,
            seed: None,
            failure: "a query resolves its snapshot's manifest exactly within T",
        },
        Run {
            name: "snapshot-deltas-file-forget-keeps-snapshot",
            family: "snapshot-deltas",
            mode: "file-forget-keeps-snapshot",
            bound: 0,
            seed: None,
            failure: "every kept replaced snapshot resolves to the manifest it had when replaced",
        },
        Run {
            name: "concurrent-floor-aligned-6-exhaust",
            family: "floors",
            mode: "floor-aligned",
            bound: 6,
            seed: None,
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-7-simulation-20261024",
            family: "floors",
            mode: "floor-aligned",
            bound: 7,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-7-simulation-42",
            family: "floors",
            mode: "floor-aligned",
            bound: 7,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-7-simulation-7",
            family: "floors",
            mode: "floor-aligned",
            bound: 7,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-9-simulation-20261024",
            family: "floors",
            mode: "floor-aligned",
            bound: 9,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-9-simulation-42",
            family: "floors",
            mode: "floor-aligned",
            bound: 9,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-floor-aligned-9-simulation-7",
            family: "floors",
            mode: "floor-aligned",
            bound: 9,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-0-exhaust",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-1-simulation-20261024",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 1,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-1-simulation-42",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 1,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-1-simulation-7",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 1,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-2-simulation-20261024",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 2,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-2-simulation-42",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 2,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-txn-disjoint-2-simulation-7",
            family: "concurrent",
            mode: "txn-disjoint",
            bound: 2,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-0-exhaust",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 0,
            seed: None,
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-1-simulation-20261024",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 1,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-1-simulation-42",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 1,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-1-simulation-7",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 1,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-2-simulation-20261024",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 2,
            seed: Some(20_261_024),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-2-simulation-42",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 2,
            seed: Some(42),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-2-simulation-7",
            family: "concurrent",
            mode: "txn-overlap",
            bound: 2,
            seed: Some(7),
            failure: "",
        },
        Run {
            name: "concurrent-txn-overlap-no-match-0-exhaust",
            family: "concurrent",
            mode: "txn-overlap-no-match",
            bound: 0,
            seed: None,
            failure: "I6 each applied outcome equals its own decision",
        },
        Run {
            name: "concurrent-txn-overlap-no-reservation-0-exhaust",
            family: "concurrent",
            mode: "txn-overlap-no-reservation",
            bound: 0,
            seed: None,
            failure: "I8 visible effects equal serial admissible prefix",
        },
        Run {
            name: "commit-no-cas",
            family: "commits",
            mode: "commit-guards-no-cas",
            bound: 1,
            seed: None,
            failure: "I1 unique accepted position",
        },
        Run {
            name: "commit-no-lease",
            family: "commits",
            mode: "commit-guards-no-lease",
            bound: 1,
            seed: None,
            failure: "I3 CAS fencing",
        },
        Run {
            name: "commit-no-identical",
            family: "commits",
            mode: "commit-guards-no-identical",
            bound: 1,
            seed: None,
            failure: "I5 resolution sound",
        },
    ];
    declared.push(Run {
        name: "transactions-three-participants-projection-simulation-7",
        family: "transactions",
        mode: "resolution-txn-three-participants-projection",
        bound: 0,
        seed: Some(7),
        failure: "",
    });
    declared.extend(additional_runs());
    for (name, mode) in [
        ("read-rule2-minimal-blind", "rule2-minimal-blind"),
        ("read-rule2-select-minimal", "rule2-select"),
        ("read-rule2-absent-minimal", "rule2-absent"),
        ("read-rule2-delete-keys-minimal", "rule2-delete-keys"),
        (
            "read-rule2-select-same-table-minimal",
            "rule2-select-same-table",
        ),
        (
            "read-rule2-select-same-table",
            "rule2-full-select-same-table",
        ),
    ] {
        declared.push(Run {
            name,
            family: "read-programs",
            mode,
            bound: 3,
            seed: None,
            failure: "",
        });
    }

    declared.push(Run {
        name: "read-rule2-select-same-table-after-image-only",
        family: "read-programs",
        mode: "rule2-select-same-table-after-image-only",
        bound: 3,
        seed: None,
        failure: "commit-order program serializability",
    });

    for (name, mode, failure) in [
        ("read-rule2", "rule2-full", ""),
        (
            "read-rule2-stamp-at-commit",
            "rule2-full-stamp-at-commit",
            "",
        ),
        ("read-rule2-delete", "rule2-full-delete", ""),
        ("read-rule2-select", "rule2-full-select", ""),
        ("read-rule2-gate", "rule2-full-gate", ""),
        ("read-rule2-absent", "rule2-full-absent", ""),
        ("read-rule2-delete-keys", "rule2-full-delete-keys", ""),
        ("read-rule2-history", "rule2-history", ""),
        ("read-rule2-append", "rule2-full-append", ""),
        ("read-rule2-cross-table", "rule2-cross-table", ""),
        ("read-same-key", "rule2-same-key", ""),
    ] {
        declared.push(Run {
            name,
            family: "read-programs",
            mode,
            bound: 3,
            seed: None,
            failure,
        });
    }
    declared.push(Run {
        name: "read-progress",
        family: "predicate-progress",
        mode: "predicate",
        bound: 3,
        seed: None,
        failure: "",
    });

    for (name, mode, failure) in [
        ("read-rule2-minimal", "rule2-minimal", ""),
        (
            "read-rule2-select-after-image-only",
            "rule2-select-after-image-only",
            "commit-order program serializability",
        ),
        (
            "read-rule2-minimal-blind-before-image-only",
            "rule2-minimal-blind-before-image-only",
            "commit-order program serializability",
        ),
        (
            "read-rule2-absent-no-absent-lookup",
            "rule2-absent-no-absent-lookup",
            "commit-order program serializability",
        ),
        (
            "read-rule2-delete-keys-no-delete-keys",
            "rule2-delete-keys-no-delete-keys",
            "commit-order program serializability",
        ),
        (
            "read-rule2-minimal-no-conflict-replan",
            "rule2-minimal-no-conflict-replan",
            "commit-order program serializability",
        ),
        (
            "read-rule2-history-previous-winner-only",
            "rule2-history-previous-winner-only",
            "commit-order program serializability",
        ),
        (
            "read-same-key-no-inserted-keys",
            "rule2-same-key-no-inserted-keys",
            "at most one live row per table key",
        ),
    ] {
        declared.push(Run {
            name,
            family: "read-programs",
            mode,
            bound: 3,
            seed: None,
            failure,
        });
    }
    declared.extend(program_family_runs());
    declared.extend(concurrent_maintenance_runs());
    declared
}

fn concurrent_maintenance_runs() -> Vec<Run> {
    let mut runs = Vec::new();
    for (name, family, mode, bound, failure) in [
        (
            "remote-maintenance-minimal",
            "remote-maintenance",
            "minimal",
            3,
            "",
        ),
        (
            "remote-maintenance-minimal-no-stable-high-water",
            "remote-maintenance",
            "minimal-no-stable-high-water",
            3,
            "writer original sequences accepted",
        ),
        (
            "remote-maintenance-minimal-no-committed-cutoff",
            "remote-maintenance",
            "minimal-no-committed-cutoff",
            3,
            "I9 remote maintenance table rows",
        ),
        (
            "remote-maintenance-minimal-no-file-set-lease",
            "remote-maintenance",
            "minimal-no-file-set-lease",
            3,
            "",
        ),
        (
            "remote-maintenance-minimal-no-file-set-lease-no-guard-revalidation",
            "remote-maintenance",
            "minimal-two-maintainers-no-file-set-lease-no-guard-revalidation",
            3,
            "at most one live row per table key",
        ),
        (
            "remote-maintenance",
            "remote-maintenance",
            "two-maintainers",
            3,
            "",
        ),
        (
            "remote-maintenance-prepare",
            "remote-maintenance",
            "prepare",
            4,
            "",
        ),
        (
            "remote-maintenance-no-stable-high-water",
            "remote-maintenance",
            "no-stable-high-water",
            3,
            "writer original sequences accepted",
        ),
        (
            "remote-maintenance-no-committed-cutoff",
            "remote-maintenance",
            "no-committed-cutoff",
            3,
            "I9 remote maintenance table rows",
        ),
        (
            "remote-maintenance-no-file-set-lease",
            "remote-maintenance",
            "two-maintainers-no-file-set-lease",
            3,
            "",
        ),
        (
            "remote-maintenance-no-guard-revalidation",
            "remote-maintenance",
            "two-maintainers-no-guard-revalidation",
            3,
            "",
        ),
        (
            "read-transaction-minimal",
            "read-programs",
            "rule2-transaction",
            3,
            "",
        ),
        (
            "read-transaction-minimal-no-union-footprint",
            "read-programs",
            "rule2-transaction-no-union-footprint",
            3,
            "commit-order program serializability",
        ),
        (
            "read-transaction-minimal-no-overlay-read-keys",
            "read-programs",
            "rule2-transaction-no-overlay-read-keys",
            3,
            "",
        ),
        (
            "read-transaction-widened-1",
            "read-programs",
            "rule2-transaction-widened",
            1,
            "",
        ),
        (
            "read-transaction-widened-2",
            "read-programs",
            "rule2-transaction-widened",
            2,
            "",
        ),
        (
            "read-transaction-widened-no-union-footprint",
            "read-programs",
            "rule2-transaction-widened-no-union-footprint",
            2,
            "commit-order program serializability",
        ),
        (
            "read-transaction-widened-no-overlay-read-keys",
            "read-programs",
            "rule2-transaction-widened-no-overlay-read-keys",
            2,
            "",
        ),
        (
            "position-delete-minimal",
            "position-deletes",
            "minimal",
            1,
            "",
        ),
        (
            "position-delete-minimal-no-position-remap",
            "position-deletes",
            "minimal-no-position-remap",
            1,
            "I9 position delete exact target",
        ),
        (
            "position-delete-minimal-no-row-identity-mapping",
            "position-deletes",
            "minimal-no-row-identity-mapping",
            1,
            "I9 position delete exact target",
        ),
        ("compaction-handout", "compaction-handout", "base", 5, ""),
        (
            "compaction-handout-reached",
            "compaction-handout",
            "reached",
            2,
            "",
        ),
        (
            "compaction-handout-keyed-reached",
            "compaction-handout",
            "keyed-reached",
            2,
            "",
        ),
        (
            "compaction-handout-no-claims",
            "compaction-handout",
            "no-claims",
            5,
            "",
        ),
        (
            "compaction-handout-work",
            "compaction-handout",
            "work",
            5,
            "",
        ),
        (
            "compaction-handout-work-no-claims",
            "compaction-handout",
            "work-no-claims",
            5,
            "no swap loses its inputs to another without a fault",
        ),
        (
            "compaction-handout-no-input-guard",
            "compaction-handout",
            "no-input-guard",
            5,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-no-applied-deletes-guard",
            "compaction-handout",
            "no-applied-deletes-guard",
            5,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-sweep-ignores-hold",
            "compaction-handout",
            "sweep-ignores-hold",
            5,
            "every live file's object exists",
        ),
        (
            "compaction-handout-holds-retired-output",
            "compaction-handout",
            "holds-retired-output",
            5,
            "every live file's object exists",
        ),
        (
            "compaction-handout-sweep-deletes-directly",
            "compaction-handout",
            "sweep-deletes-directly",
            5,
            "every live file's object exists",
        ),
        (
            "compaction-handout-delete-on-refusal",
            "compaction-handout",
            "delete-on-refusal",
            5,
            "every live file's object exists",
        ),
        (
            "compaction-handout-keyed",
            "compaction-handout",
            "keyed",
            5,
            "",
        ),
        (
            "compaction-handout-keyed-reads-buffered",
            "compaction-handout",
            "keyed-reads-buffered",
            5,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected",
            "compaction-handout-protected",
            "base",
            4,
            "",
        ),
        (
            "compaction-handout-protected-reached",
            "compaction-handout-protected",
            "reached",
            3,
            "",
        ),
        (
            "compaction-handout-protected-no-input-guard",
            "compaction-handout-protected",
            "no-input-guard",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-checks-committed",
            "compaction-handout-protected",
            "checks-committed",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-cutoff-ignores-memory",
            "compaction-handout-protected",
            "cutoff-ignores-memory",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-cutoff-at-landing",
            "compaction-handout-protected",
            "cutoff-at-landing",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-hands-out-above-cutoff",
            "compaction-handout-protected",
            "hands-out-above-cutoff",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-reads-older-head",
            "compaction-handout-protected",
            "reads-older-head",
            3,
            "the visible rows equal the serial history's",
        ),
        (
            "compaction-handout-protected-prunes-unchecked",
            "compaction-handout-protected",
            "prunes-unchecked",
            3,
            "the visible rows equal the serial history's",
        ),
        ("replace-in-place", "replace-in-place", "base", 1, ""),
        (
            "replace-in-place-overwrite",
            "replace-in-place",
            "overwrite",
            1,
            "",
        ),
        (
            "replace-in-place-two-passes",
            "replace-in-place",
            "two-passes",
            1,
            "",
        ),
        (
            "replace-in-place-two-passes-no-input-guard",
            "replace-in-place",
            "two-passes-no-input-guard",
            1,
            "visible rows match the serial history",
        ),
        (
            "replace-in-place-no-applied-deletes-guard",
            "replace-in-place",
            "no-applied-deletes-guard",
            1,
            "visible rows match the serial history",
        ),
        (
            "replace-in-place-delete-no-source-live-guard",
            "replace-in-place",
            "delete-no-source-live-guard",
            1,
            "visible rows match the serial history",
        ),
        (
            "replace-in-place-overwrite-no-snapshot-guard",
            "replace-in-place",
            "overwrite-no-snapshot-guard",
            1,
            "",
        ),
        (
            "replace-in-place-no-output-name-guard",
            "replace-in-place",
            "no-output-name-guard",
            1,
            "",
        ),
        (
            "replace-in-place-carry-switch",
            "replace-in-place",
            "carry-switch",
            1,
            "",
        ),
        (
            "replace-in-place-carry-switch-no-snapshot-guard",
            "replace-in-place",
            "carry-switch-no-snapshot-guard",
            1,
            "an accepted replace's output is live or retired",
        ),
        (
            "replace-in-place-readback-ignores-head",
            "replace-in-place",
            "readback-ignores-head",
            1,
            "no pass deletes a file the head names",
        ),
        (
            "replace-in-place-readback-unfenced",
            "replace-in-place",
            "readback-unfenced",
            1,
            "no pass deletes a file the head names",
        ),
        (
            "replace-in-place-legacy-log",
            "replace-in-place",
            "legacy-log",
            1,
            "",
        ),
        (
            "replace-in-place-legacy-log-check-in-replay",
            "replace-in-place",
            "legacy-log-check-in-replay",
            1,
            "every committed log replays to the writer's state",
        ),
        (
            "replace-in-place-refused-resend-deletes",
            "replace-in-place",
            "refused-resend-deletes",
            1,
            "no pass deletes a file the head names",
        ),
        (
            "replace-in-place-reader",
            "replace-in-place",
            "reader",
            1,
            "",
        ),
        (
            "replace-in-place-reader-rereads-manifest",
            "replace-in-place",
            "reader-rereads-manifest",
            1,
            "a scan reads the files it captured",
        ),
        (
            "replace-in-place-reader-no-output-runs",
            "replace-in-place",
            "reader-no-output-runs",
            1,
            "a scan reads the files it captured",
        ),
        (
            "replace-in-place-reader-retire-input-runs",
            "replace-in-place",
            "reader-retire-input-runs",
            1,
            "a scan's captured runs stay readable",
        ),
        (
            "replace-in-place-reader-retire-runs-after-readers",
            "replace-in-place",
            "reader-retire-runs-after-readers",
            1,
            "",
        ),
        (
            "replace-in-place-keyed",
            "replace-in-place-keyed",
            "base",
            1,
            "",
        ),
        (
            "replace-in-place-keyed-no-tombstones-kept",
            "replace-in-place-keyed",
            "no-tombstones-kept",
            1,
            "a scan sees each key's last written version once",
        ),
        (
            "replace-in-place-keyed-range-from-landing",
            "replace-in-place-keyed",
            "range-from-landing",
            1,
            "a scan sees each key's last written version once",
        ),
        (
            "replace-in-place-keyed-range-from-capture",
            "replace-in-place-keyed",
            "range-from-capture",
            1,
            "",
        ),
        ("position-delete", "position-deletes", "positions", 1, ""),
        (
            "position-delete-no-position-remap-silent-drop",
            "position-deletes",
            "no-position-remap-silent-drop",
            1,
            "I9 position delete exact target",
        ),
        (
            "position-delete-no-position-remap-silent-reject",
            "position-deletes",
            "no-position-remap-silent-reject",
            1,
            "I9 position delete exact target",
        ),
        (
            "position-delete-no-row-identity-mapping",
            "position-deletes",
            "no-row-identity-mapping",
            1,
            "I9 position delete exact target",
        ),
        (
            "position-delete-already-dropped",
            "position-deletes",
            "already-dropped",
            1,
            "",
        ),
        (
            "position-delete-already-dropped-no-row-identity-mapping",
            "position-deletes",
            "already-dropped-no-row-identity-mapping",
            1,
            "I9 position delete exact target",
        ),
        (
            "remote-maintenance-minimal-two-maintainers",
            "remote-maintenance",
            "minimal-two-maintainers",
            3,
            "",
        ),
        (
            "remote-maintenance-minimal-no-guard-revalidation",
            "remote-maintenance",
            "minimal-two-maintainers-no-guard-revalidation",
            3,
            "",
        ),
        (
            "remote-maintenance-no-file-set-lease-no-guard-revalidation",
            "remote-maintenance",
            "two-maintainers-no-file-set-lease-no-guard-revalidation",
            3,
            "at most one live row per table key",
        ),
        (
            "read-transaction-overlay-read-keys",
            "read-programs",
            "rule2-transaction-overlay-read-keys",
            3,
            "",
        ),
        (
            "read-transaction-widened-stamp-at-commit-2",
            "read-programs",
            "rule2-transaction-widened-stamp-at-commit",
            2,
            "",
        ),
        (
            "remote-maintenance-clear-retry",
            "remote-maintenance",
            "clear-retry-two-maintainers",
            4,
            "",
        ),
        (
            "remote-maintenance-minimal-publication-fence",
            "remote-maintenance",
            "minimal-publication-fence",
            3,
            "",
        ),
        (
            "remote-maintenance-no-retry-lease-check",
            "remote-maintenance",
            "two-maintainers-no-retry-lease-check",
            3,
            "I3 remote maintenance publication fenced",
        ),
        (
            "remote-maintenance-minimal-lease-outside-head",
            "remote-maintenance",
            "minimal-publication-fence-lease-outside-head",
            3,
            "I3 remote maintenance publication fenced",
        ),
    ] {
        runs.push(Run {
            name,
            family,
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    for (name, seed) in [
        ("read-transaction-widened-3-simulation-7", 7),
        ("read-transaction-widened-3-simulation-42", 42),
        ("read-transaction-widened-3-simulation-20261024", 20_261_024),
    ] {
        runs.push(Run {
            name,
            family: "read-programs",
            mode: "rule2-transaction-widened",
            bound: 3,
            seed: Some(seed),
            failure: "",
        });
    }
    runs
}

fn program_family_runs() -> Vec<Run> {
    let mut runs = Vec::new();
    for (name, mode, bound, failure) in [
        ("read-widened-rule2-2", "rule2-widened", 2, ""),
        ("read-widened-rule2-3", "rule2-widened", 3, ""),
        (
            "read-widened-stamp-at-commit-3",
            "rule2-widened-stamp-at-commit",
            3,
            "",
        ),
        (
            "read-widened-after-image-only",
            "rule2-widened-after-image-only",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-before-image-only",
            "rule2-widened-before-image-only",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-no-absent-lookup",
            "rule2-widened-no-absent-lookup",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-no-delete-keys",
            "rule2-widened-no-delete-keys",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-no-conflict-replan",
            "rule2-widened-no-conflict-replan",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-previous-winner-only",
            "rule2-widened-previous-winner-only",
            3,
            "commit-order program serializability",
        ),
        (
            "read-widened-no-inserted-keys",
            "rule2-widened-no-inserted-keys",
            3,
            "at most one live row per table key",
        ),
    ] {
        runs.push(Run {
            name,
            family: "read-programs",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    for (name, mode, bound, failure) in [
        (
            "read-delivery-single-writer",
            "rule2-minimal-single-writer-delivery",
            3,
            "",
        ),
        (
            "read-delivery-no-resolve-before-replan",
            "rule2-minimal-single-writer-delivery-no-resolve-before-replan",
            3,
            "commit-order program serializability",
        ),
        (
            "read-delivery-no-acceptance-evidence",
            "rule2-minimal-single-writer-delivery-no-acceptance-evidence",
            3,
            "I2 acknowledged program accepted exactly once",
        ),
        (
            "read-delivery-no-exact-base",
            "rule2-minimal-single-writer-delivery-no-exact-base",
            3,
            "at most one live row per table key",
        ),
    ] {
        runs.push(Run {
            name,
            family: "read-delivery",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    for (name, mode, bound, failure) in [
        ("read-widened-delivery-1", "rule2-widened-delivery", 1, ""),
        ("read-widened-delivery-2", "rule2-widened-delivery", 2, ""),
        (
            "read-widened-delivery-no-acceptance-evidence-2",
            "rule2-widened-delivery-no-acceptance-evidence",
            2,
            "I2 acknowledged program accepted exactly once",
        ),
        (
            "read-widened-delivery-no-resolve-before-replan",
            "rule2-widened-delivery-no-resolve-before-replan",
            1,
            "commit-order program serializability",
        ),
        (
            "read-widened-delivery-no-acceptance-evidence",
            "rule2-widened-delivery-no-acceptance-evidence",
            1,
            "I2 acknowledged program accepted exactly once",
        ),
        (
            "read-widened-delivery-no-exact-base",
            "rule2-widened-delivery-no-exact-base",
            1,
            "at most one live row per table key",
        ),
    ] {
        runs.push(Run {
            name,
            family: "read-delivery",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    for (name, mode, failure) in [
        ("cold-promotion", "cold-promotion", ""),
        (
            "cold-promotion-no-input-removal",
            "cold-promotion-no-input-removal",
            "at most one live row per table key",
        ),
    ] {
        runs.push(Run {
            name,
            family: "cold-promotion",
            mode,
            bound: 1,
            seed: None,
            failure,
        });
    }
    for (name, seed) in [
        ("read-widened-rule2-6-simulation-7", 7),
        ("read-widened-rule2-6-simulation-42", 42),
        ("read-widened-rule2-6-simulation-20261024", 20_261_024),
    ] {
        runs.push(Run {
            name,
            family: "read-programs",
            mode: "rule2-widened",
            bound: 6,
            seed: Some(seed),
            failure: "",
        });
    }
    for (name, mode) in [
        (
            "dataset-lifecycle-no-warm-input-removal",
            "dataset-lifecycle-no-warm-input-removal",
        ),
        (
            "dataset-lifecycle-no-cold-input-removal",
            "dataset-lifecycle-no-cold-input-removal",
        ),
    ] {
        runs.push(Run {
            name,
            family: "dataset-lifecycle",
            mode,
            bound: 1,
            seed: None,
            failure: "at most one live row per table key",
        });
    }
    runs
}

fn additional_runs() -> Vec<Run> {
    let mut runs = vec![];
    for (name, mode, bound, failure) in [
        (
            "dataset-prepare-no-index-checkpoint",
            "prepare-cutoff-cap-no-index-checkpoint",
            6,
            "I8 lifecycle recovered state and PK",
        ),
        (
            "dataset-byte-window-metadata-prefix-no-index-checkpoint",
            "byte-window-metadata-prefix-no-index-checkpoint",
            5,
            "I8 byte checkpoint PK collection",
        ),
        (
            "dataset-byte-window-metadata-prefix-no-sealed-floor-without-readers",
            "byte-window-metadata-prefix-no-sealed-floor-without-readers",
            3,
            "",
        ),
        (
            "dataset-prepare-no-prepare-roots",
            "prepare-cutoff-cap-no-prepare-roots",
            6,
            "I4 lifecycle objects",
        ),
        (
            "dataset-prepare-no-write-reservation",
            "prepare-cutoff-cap-no-write-reservation",
            6,
            "I9 lifecycle logical rows",
        ),
        (
            "dataset-prepare-no-reader-record",
            "prepare-cutoff-cap-no-reader-record",
            6,
            "I6 lifecycle prefix visibility",
        ),
        ("dataset-prepare-cutoff-cap", "prepare-cutoff-cap", 6, ""),
        (
            "dataset-prepare-no-cutoff-cap",
            "prepare-no-cutoff-cap",
            6,
            "I9 lifecycle logical rows",
        ),
        ("dataset-query-expiry", "expiry", 2, ""),
        // Queries during prepared transactions, with and without byte batches.
        (
            "dataset-prepare-query-expiry",
            "prepare-cutoff-cap-expiry",
            3,
            "",
        ),
        (
            "dataset-prepare-query-expiry-missing-as-empty",
            "prepare-cutoff-cap-expiry-missing-as-empty",
            3,
            "snapshot rows or error",
        ),
        (
            "dataset-prepare-query-expiry-byte-window",
            "prepare-cutoff-cap-expiry-byte-window-metadata-prefix",
            5,
            "",
        ),
        (
            "dataset-prepare-query-expiry-byte-window-no-query-batch",
            "prepare-cutoff-cap-expiry-byte-window-metadata-prefix-no-query-batch",
            5,
            "I7 byte lifecycle query recovery",
        ),
        (
            "dataset-query-expiry-missing-as-empty",
            "expiry-missing-as-empty",
            2,
            "snapshot rows or error",
        ),
        (
            "dataset-query-expiry-no-delete-selection",
            "expiry-no-delete-selection",
            2,
            "",
        ),
        (
            "dataset-query-expiry-no-log-expiry",
            "expiry-no-log-expiry",
            2,
            "",
        ),
        (
            "dataset-byte-window-metadata-prefix",
            "byte-window-metadata-prefix",
            5,
            "",
        ),
        (
            "dataset-byte-window-metadata-prefix-no-query-batch",
            "byte-window-metadata-prefix-no-query-batch",
            5,
            "I7 byte lifecycle query recovery",
        ),
        (
            "dataset-byte-window-metadata-prefix-no-sealed-floor",
            "byte-window-metadata-prefix-no-sealed-floor",
            3,
            "I7 byte lifecycle query recovery",
        ),
    ] {
        runs.push(Run {
            name,
            family: "lifecycle-composed",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    for (name, mode, bound, failure) in [
        (
            "transactions-two-participants-0-exhaust",
            "resolution-txn",
            0,
            "",
        ),
        (
            "transactions-two-participants-symmetry-0-exhaust",
            "resolution-txn-symmetry",
            0,
            "",
        ),
        (
            "transactions-two-participants-symmetry-no-create-once",
            "resolution-txn-symmetry-no-create-once",
            0,
            "I6 participants never disagree",
        ),
        (
            "transactions-three-participants-symmetry-0-exhaust",
            "resolution-txn-three-participants-symmetry",
            0,
            "",
        ),
    ] {
        runs.push(Run {
            name,
            family: "transactions",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    // One writer holding both datasets' leases commits a source transaction
    // to A with a pending intent for B, then applies the intent to B.
    for (name, mode, bound, failure) in [
        ("intent-roll-forward-1-exhaust", "intent", 1, ""),
        ("intent-roll-forward-2-exhaust", "intent", 2, ""),
        (
            "intent-roll-forward-two-takeovers-2-exhaust",
            "intent-two-takeovers",
            2,
            "",
        ),
        (
            "intent-roll-forward-disjoint-writer-1-exhaust",
            "intent-disjoint-writer",
            1,
            "",
        ),
        (
            "intent-roll-forward-no-intent",
            "intent-no-intent",
            1,
            "eventual atomicity at quiescence",
        ),
        (
            "intent-roll-forward-no-idempotency",
            "intent-no-idempotency",
            1,
            "B applies each transaction at most once",
        ),
        (
            "intent-roll-forward-second-writer",
            "intent-second-writer",
            1,
            "eventual atomicity at quiescence",
        ),
        (
            "intent-roll-forward-second-writer-blind-rebase",
            "intent-second-writer-blind-rebase",
            1,
            "B keyed values follow commit order",
        ),
        (
            "intent-roll-forward-abort-recovery",
            "intent-abort-recovery",
            1,
            "acknowledged transactions in both datasets at quiescence",
        ),
        (
            "intent-roll-forward-ingest-before-recovery",
            "intent-ingest-before-recovery",
            2,
            "eventual atomicity at quiescence",
        ),
        // The same fast path run by one exclusive writer per source partition:
        // an optional capability that is not planned.
        (
            "intent-roll-forward-partitioned-1-exhaust",
            "intent-partitioned",
            1,
            "",
        ),
        (
            "intent-roll-forward-partitioned-without-done-2-exhaust",
            "intent-partitioned-without-done",
            2,
            "",
        ),
        (
            "intent-roll-forward-partitioned-handoff-1-exhaust",
            "intent-partitioned-handoff",
            1,
            "",
        ),
        (
            "intent-roll-forward-partitioned-a-only-generation",
            "intent-partitioned-a-only-generation",
            1,
            "no stale-generation commit accepted per partition",
        ),
        (
            "intent-roll-forward-partitioned-cross-partition",
            "intent-partitioned-cross-partition",
            1,
            "eventual atomicity at quiescence",
        ),
        (
            "intent-roll-forward-partitioned-cross-partition-blind-rebase",
            "intent-partitioned-cross-partition-blind-rebase",
            1,
            "B keyed values follow commit order",
        ),
        (
            "intent-roll-forward-partitioned-handoff-no-drain",
            "intent-partitioned-handoff-no-drain",
            1,
            "eventual atomicity at quiescence",
        ),
        (
            "intent-roll-forward-partitioned-ingest-before-recovery",
            "intent-partitioned-ingest-before-recovery",
            2,
            "eventual atomicity at quiescence",
        ),
    ] {
        runs.push(Run {
            name,
            family: "intent-roll-forward",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    // A turnover and a crash in each partition exceed the exhaustive budget;
    // these runs sample that graph.
    for (name, seed) in [
        (
            "intent-roll-forward-partitioned-each-partition-2-simulation-7",
            7,
        ),
        (
            "intent-roll-forward-partitioned-each-partition-2-simulation-42",
            42,
        ),
    ] {
        runs.push(Run {
            name,
            family: "intent-roll-forward",
            mode: "intent-partitioned-each-partition",
            bound: 2,
            seed: Some(seed),
            failure: "",
        });
    }
    // Data files uploaded before the commit that names them.
    for (name, mode, bound, failure) in [
        ("data-files", "data-files", 2, ""),
        ("data-files-3", "data-files", 3, ""),
        (
            "data-files-no-upload-before-commit",
            "data-files-no-upload-before-commit",
            2,
            "committed files exist",
        ),
        (
            "data-files-no-committed-read",
            "data-files-no-committed-read",
            2,
            "reader sees only committed files",
        ),
        (
            "data-files-no-resolve-by-head",
            "data-files-no-resolve-by-head",
            2,
            "unknown outcome resolves all-or-nothing",
        ),
        ("data-files-intent", "data-files-intent", 2, ""),
        (
            "data-files-intent-sweep-ignores-intent",
            "data-files-intent-sweep-ignores-intent",
            2,
            "committed files exist",
        ),
        (
            "data-files-intent-adopt-by-listing",
            "data-files-intent-adopt-by-listing",
            2,
            "aborted or abandoned upload never visible to a reader",
        ),
        // Per-file retirement of committed data files and reader protection.
        ("data-files-retire", "data-files-intent-retire", 2, ""),
        ("data-files-retire-3", "data-files-intent-retire", 3, ""),
        // The clock, the retention T and a reader on another instance.
        (
            "data-files-retire-remote",
            "data-files-intent-retire-remote",
            2,
            "",
        ),
        (
            "data-files-retire-remote-3",
            "data-files-intent-retire-remote",
            3,
            "",
        ),
        (
            "data-files-retire-whole-snapshot",
            "data-files-intent-retire-whole-snapshot",
            2,
            "local scan within T finds every file",
        ),
        (
            "data-files-retire-3-retires-carried",
            "data-files-intent-retire-retires-carried",
            3,
            "carried or shared file never deleted while live",
        ),
        (
            "data-files-retire-local-ignores-retention",
            "data-files-intent-retire-local-ignores-retention",
            2,
            "local scan within T finds every file",
        ),
        (
            "data-files-retire-remote-ignores-retention",
            "data-files-intent-retire-remote-ignores-retention",
            2,
            "remote reader within T - S finds every file",
        ),
        (
            "data-files-retire-forget-early",
            "data-files-intent-retire-forget-early",
            2,
            "forgotten file leaves nothing behind",
        ),
        (
            "data-files-retire-ignores-restore-hold",
            "data-files-intent-retire-ignores-restore-hold",
            2,
            "restore point copies every file",
        ),
        (
            "data-files-retire-sweep-uncommitted",
            "data-files-intent-retire-sweep-uncommitted",
            2,
            "committed files exist",
        ),
        // The lease holder's orphan sweep modelled in full: a `RetireFiles`
        // commit, then the retirement sweep's timer, delete and forget.
        (
            "data-files-retire-lean-orphan-commits",
            "data-files-intent-retire-lean-orphan-commits",
            2,
            "",
        ),
        // A writer another instance's takeover fenced, unaware of it, deletes
        // what its own stale view does not name instead of retiring it by a
        // commit the lease generation would refuse.
        (
            "data-files-retire-orphan-deletes-directly",
            "data-files-intent-retire-orphan-deletes-directly",
            2,
            "committed files exist",
        ),
        // Aborting unfinished multipart uploads. Any process aborts any
        // in-flight upload, lease or not, alongside the lease holder's orphan
        // sweep; the control lets an abort remove an upload that completed.
        (
            "data-files-retire-abort-uploads",
            "data-files-intent-retire-lean-orphan-commits-abort-uploads",
            2,
            "",
        ),
        (
            "data-files-retire-abort-removes-object",
            "data-files-intent-retire-lean-orphan-commits-abort-uploads-abort-removes-object",
            2,
            "committed files exist",
        ),
        (
            "data-files-retire-prepared",
            "data-files-intent-retire-prepared",
            2,
            "",
        ),
        (
            "data-files-retire-prepared-lean-3",
            "data-files-intent-retire-prepared-lean",
            3,
            "",
        ),
        (
            "data-files-retire-prepared-orphan-ignores-reservation",
            "data-files-intent-retire-prepared-orphan-ignores-reservation",
            2,
            "committed files exist",
        ),
        // A carried file chosen before the commit is prepared, from an older
        // head, as Cayenne stages the blobs of table statistics before it
        // takes the log's state: the choice is checked against the head the
        // commit is sent on. The control carries it unchecked.
        (
            "data-files-retire-lean-staged-carry",
            "data-files-intent-retire-lean-staged-carry",
            2,
            "",
        ),
        (
            "data-files-retire-lean-staged-carry-unchecked",
            "data-files-intent-retire-lean-staged-carry-carry-unchecked",
            2,
            "committed files exist",
        ),
        // Not a control: the retirement sweep's reservation check is not
        // needed for these properties (see the README).
        (
            "data-files-retire-prepared-lean-3-retire-ignores-reservation",
            "data-files-intent-retire-prepared-lean-retire-ignores-reservation",
            3,
            "",
        ),
    ] {
        runs.push(Run {
            name,
            family: "data-files",
            mode,
            bound,
            seed: None,
            failure,
        });
    }
    // Datasets that share a change source's consumer, leased as one unit.
    for (name, failure) in [
        ("write-units", ""),
        (
            "write-units-per-dataset",
            "the slot never stalls on a change its consumer cannot apply",
        ),
    ] {
        runs.push(Run {
            name,
            family: "write-units",
            mode: name,
            bound: 0,
            seed: None,
            failure,
        });
    }
    // Instances that may disagree on a write unit's members.
    for (name, failure) in [
        ("write-units-grouping", ""),
        (
            "write-units-grouping-groups-unopened",
            "every dataset that opens is written once the leases settle",
        ),
        (
            "write-units-grouping-no-own-lease",
            "at most one instance has data writes open on each dataset",
        ),
        (
            "write-units-grouping-partial-own-lease",
            "every dataset that opens is written once the leases settle",
        ),
        ("write-units-grouping-declined", ""),
        (
            "write-units-grouping-declined-no-own-lease",
            "a dataset operated on alone has no data writes open elsewhere",
        ),
    ] {
        runs.push(Run {
            name,
            family: "write-units-grouping",
            mode: name,
            bound: 0,
            seed: None,
            failure,
        });
    }
    // Persisted lookup-index runs, named for the data files they cover.
    for (name, failure) in [
        ("index-runs", ""),
        (
            "index-runs-register-before-files-live",
            "a data commit's run covers live files",
        ),
        (
            "index-runs-delete-while-live",
            "registered run's file exists",
        ),
        ("index-runs-skip-retired", "registered run's file exists"),
        (
            "index-runs-persist-forgotten",
            "registered run's file exists",
        ),
        (
            "index-runs-manifest-not-readable",
            "registered run's file exists",
        ),
        (
            "index-runs-in-flight-unseen",
            "registered run's file exists",
        ),
    ] {
        runs.push(Run {
            name,
            family: "index-runs",
            mode: name,
            bound: 0,
            seed: None,
            failure,
        });
    }
    // Full-text runs: each covers the files of one commit, and leaves the
    // registry once none of them is readable.
    for (name, failure) in [
        ("full-text-runs", ""),
        (
            "full-text-runs-retire-one-gone",
            "a file a scan can read has a registered run",
        ),
        (
            "full-text-runs-ignores-protected",
            "a file a scan can read has a registered run",
        ),
        (
            "full-text-runs-delete-before-reclaim",
            "a run a scan captured exists while the scan may read",
        ),
        (
            "full-text-runs-run-clock-first",
            "a run is deleted only after every file it covers",
        ),
        ("full-text-runs-orphan-ignores-in-flight", ""),
        (
            "full-text-runs-orphan-ignores-in-flight-no-register-guard",
            "no run is registered and retired at once",
        ),
        ("full-text-runs-orphan-stale-registry", ""),
        (
            "full-text-runs-orphan-stale-registry-no-retire-guard",
            "no run is registered and retired at once",
        ),
        (
            "full-text-runs-retire-unlogged",
            "registered run's object exists",
        ),
    ] {
        runs.push(Run {
            name,
            family: "full-text-runs",
            mode: name,
            bound: 0,
            seed: None,
            failure,
        });
    }
    // A native text search over a scan view: the runs it reads with its
    // files, and its read deadline.
    for (name, failure) in [
        ("text-search-reads", ""),
        (
            "text-search-reads-runs-at-read",
            "every file a text search reads has a run in its view",
        ),
        (
            "text-search-reads-no-deadline",
            "a text search reads only objects that exist",
        ),
        (
            "text-search-reads-confirm-ignores-runs",
            "a text search reads only objects that exist",
        ),
    ] {
        runs.push(Run {
            name,
            family: "text-search-reads",
            mode: name,
            bound: 0,
            seed: None,
            failure,
        });
    }
    runs
}

/// Appends one JSON line to the file named by `TRACE_JSON`, if set: the
/// action sequences that trace replay maps onto real storage code.
fn trace_json(line: &str) {
    use std::io::Write as _;
    let Ok(path) = std::env::var("TRACE_JSON") else {
        return;
    };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(file, "{line}");
    }
}

fn json_string(value: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_actions<A: std::fmt::Debug>(actions: &[A]) -> String {
    let items: Vec<String> = actions
        .iter()
        .map(|action| json_string(&format!("{action:?}")))
        .collect();
    format!("[{}]", items.join(","))
}

/// Seeded random walks over `model` (`WALK=<seed>:<count>:<max_steps>`), each
/// written as a JSON line with the properties that failed along it, if any.
fn walk<M>(model: &M, run: &Run, spec: &str) -> bool
where
    M: Model,
    M::State: Clone + std::fmt::Debug,
    M::Action: Clone + PartialEq + std::fmt::Debug,
{
    let mut parts = spec.split(':').map(|part| part.parse::<u64>().unwrap_or(0));
    let seed = parts.next().unwrap_or(1).max(1);
    let count = parts.next().unwrap_or(100);
    let max_steps = parts.next().unwrap_or(50);
    let mut rng = seed;
    let mut next = move |bound: usize| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        usize::try_from(rng % (bound as u64).max(1)).unwrap_or(0)
    };
    let properties = model.properties();
    let initials = model.init_states();
    let mut good = true;
    for walk_index in 0..count {
        let initial_index = next(initials.len());
        let mut state = initials[initial_index].clone();
        let mut actions = Vec::new();
        let mut failed: Vec<&str> = Vec::new();
        for _ in 0..max_steps {
            // A model may list an action its `next_state` then refuses (the
            // standby model lists every action of every instance), so the walk
            // picks among the transitions that step, and ends only where none
            // does, rather than at the first refused pick.
            let mut listed = vec![];
            model.actions(&state, &mut listed);
            let mut enabled: Vec<(M::Action, M::State)> = listed
                .into_iter()
                .filter_map(|action| {
                    let after = model.next_state(&state, action.clone())?;
                    Some((action, after))
                })
                .collect();
            if enabled.is_empty() {
                break;
            }
            let (action, after) = enabled.swap_remove(next(enabled.len()));
            state = after;
            actions.push(action);
            for p in &properties {
                if p.expectation == Expectation::Always
                    && !(p.condition)(model, &state)
                    && !failed.contains(&p.name)
                {
                    failed.push(p.name);
                }
            }
        }
        good &= failed.is_empty() || !run.failure.is_empty();
        let failed: Vec<String> = failed.iter().map(|name| json_string(name)).collect();
        trace_json(&format!(
            "{{\"kind\":\"walk\",\"run\":{},\"family\":{},\"mode\":{},\"seed\":{seed},\"walk\":{walk_index},\"initial_index\":{initial_index},\"failed\":[{}],\"actions\":{}}}",
            json_string(run.name),
            json_string(run.family),
            json_string(run.mode),
            failed.join(","),
            json_actions(&actions)
        ));
    }
    println!(
        "WALKS {} seed={seed} count={count} max_steps={max_steps} good={good}",
        run.name
    );
    good
}

fn replay<M: Model>(model: &M, initial: &M::State, actions: &[M::Action]) -> Option<M::State>
where
    M::Action: Clone + PartialEq,
    M::State: Clone,
{
    let mut state = initial.clone();
    for action in actions {
        let mut listed = vec![];
        model.actions(&state, &mut listed);
        if !listed.contains(action) {
            return None;
        }
        state = model.next_state(&state, action.clone())?;
    }
    Some(state)
}
/// Set while a simulation run is checked. Models list candidate actions and
/// reject the disabled ones in `next_state`, which the exhaustive checkers
/// handle at no extra cost. Stateright's simulation checker records a
/// rejected pick in the path, so a reported path cannot be reconstructed; it
/// gets only the enabled actions.
static SIMULATING: AtomicBool = AtomicBool::new(false);

pub(crate) fn prune_for_simulation<M: Model>(
    model: &M,
    state: &M::State,
    actions: &mut Vec<M::Action>,
) where
    M::Action: Clone,
{
    if SIMULATING.load(Ordering::Relaxed) {
        actions.retain(|action| model.next_state(state, action.clone()).is_some());
    }
}

struct Simulating;
impl Simulating {
    fn start(on: bool) -> Self {
        SIMULATING.store(on, Ordering::Relaxed);
        Self
    }
}
impl Drop for Simulating {
    fn drop(&mut self) {
        SIMULATING.store(false, Ordering::Relaxed);
    }
}

/// Whether any listed action has a next state. Models list candidate actions and
/// reject the disabled ones in `next_state`, so the list alone can be non-empty
/// at a terminal state.
fn has_next<M: Model>(model: &M, state: &M::State) -> bool
where
    M::Action: Clone,
{
    let mut listed = vec![];
    model.actions(state, &mut listed);
    listed
        .into_iter()
        .any(|action| model.next_state(state, action).is_some())
}
fn minimize<M: Model>(
    model: &M,
    initial: &M::State,
    mut action: Vec<M::Action>,
    test: fn(&M, &M::State) -> bool,
    want: bool,
) -> Vec<M::Action>
where
    M::Action: Clone + PartialEq,
    M::State: Clone,
{
    loop {
        let mut changed = false;
        'outer: for size in (1..=action.len()).rev() {
            for start in 0..=action.len() - size {
                let mut b = action.clone();
                b.drain(start..start + size);
                if replay(model, initial, &b).is_some_and(|state| test(model, &state) == want) {
                    action = b;
                    changed = true;
                    break 'outer;
                }
            }
        }
        if !changed {
            return action;
        }
    }
}
type Representative<S> = fn(&S) -> S;
fn check_with_symmetry<M>(
    model: M,
    run: Run,
    representative: Option<Representative<M::State>>,
    explore: Option<&str>,
) -> Result<bool, String>
where
    M: Model + Clone + Send + Sync + 'static,
    M::State: Clone + std::fmt::Debug + Send + Sync + std::hash::Hash + PartialEq,
    M::Action: Clone + PartialEq + std::fmt::Debug + Send + Sync,
{
    if let Ok(spec) = std::env::var("WALK") {
        return Ok(walk(&model, &run, &spec));
    }
    println!("START {}", run.name);
    let _simulating = Simulating::start(run.seed.is_some());
    let start = Instant::now();
    // A timed-out Stateright broker is closed too. Terminate rather than using
    // broker closure as evidence that the search exhausted its graph.
    let (finished, watch) = std::sync::mpsc::channel::<()>();
    let name = run.name;
    // Retirement composes local scans and restore points with the retention clock.
    // Keep the complete graph's bounds while allowing its extra interleavings.
    let timeout = if run.family == "data-files" && run.mode.contains("retire") {
        std::time::Duration::from_mins(30)
    } else {
        std::time::Duration::from_mins(9)
    };
    let watchdog = std::thread::spawn(move || {
        if matches!(
            watch.recv_timeout(timeout),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            eprintln!(
                "INCOMPLETE {name}: checker exceeded {} seconds",
                timeout.as_secs()
            );
            std::process::exit(1);
        }
    });
    // A control is done once its expected failure and every witness it must
    // reach are found; exhausting the rest of its graph checks nothing more.
    let targets = if run.failure.is_empty() || run.seed.is_some() {
        std::collections::BTreeSet::default()
    } else {
        model
            .properties()
            .iter()
            .filter(|p| {
                p.name == run.failure
                    || p.expectation == Expectation::Sometimes
                        && required_witness(&run, p.name, &p.expectation)
            })
            .map(|p| p.name)
            .collect()
    };
    let finish = if targets.is_empty() {
        stateright::HasDiscoveries::AnyOf(targets)
    } else {
        stateright::HasDiscoveries::AllOf(targets)
    };
    let threads = std::env::var("MODEL_THREADS")
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or(DEFAULT_THREADS);
    let explorer_model = explore.map(|_| model.clone());
    let builder = model.checker().threads(threads).finish_when(finish);
    let builder = if let Some(f) = representative {
        builder.symmetry_fn(f)
    } else {
        builder
    };
    let result = if let Some(seed) = run.seed {
        output(
            &builder
                .target_state_count(100_000)
                .target_max_depth(200)
                .spawn_simulation(seed, stateright::UniformChooser)
                .join(),
            &run,
            start,
            explore,
        )
    } else if run.failure.is_empty()
        || run.family == "dataset-lifecycle"
        || run.family == "lifecycle-composed"
        || run.family == "read-programs"
        || run.family == "read-delivery"
        || run.family == "remote-maintenance"
        || run.family == "position-deletes"
        || run.family == "compaction-handout"
        || run.family == "compaction-handout-protected"
        || run.family == "replace-in-place"
        || run.family == "replace-in-place-keyed"
        || run.family == "mem-tier"
        || run.family.ends_with("-progress")
        || run.mode.contains("symmetry")
    {
        output(&builder.spawn_dfs().join(), &run, start, explore)
    } else {
        output(&builder.spawn_bfs().join(), &run, start, explore)
    };
    drop(finished);
    let joined = watchdog.join().is_ok();
    if let (Some(address), Some(model)) = (explore, explorer_model) {
        // The check can run for minutes after `serve` first tried the address,
        // so try it again just before serving. Stateright binds the address
        // itself and panics if that fails; this leaves only the instant between
        // the two binds for another process to take it.
        if let Err(error) = std::net::TcpListener::bind(address) {
            return Err(format!("Cannot serve the Explorer on {address}: {error}"));
        }
        println!(
            "EXPLORER {} ({}) serving http://{address}/ (Ctrl-C to stop)",
            run.name,
            run.kind().name()
        );
        model.checker().threads(threads).serve(address);
    }
    Ok(result && joined)
}
/// Whether a run must reach the `sometimes` property `name`.
fn required_witness(run: &Run, name: &str, expectation: &Expectation) -> bool {
    let symmetry_required = run.mode.contains("symmetry")
        && run.failure.is_empty()
        && matches!(
            name,
            "both participants commit"
                | "both participants abort"
                | "all three participants commit"
                | "all three participants abort"
                | "checkpoint rebuilds unresolved Prepare"
                | "identical retry accepted"
        );
    let composed_required = run.family == "lifecycle-composed"
        && match name {
            "prepared commit visible"
            | "prepared abort discarded"
            | "maintenance while prepared"
            | "ordinary write while prepared"
            | "prepared delete commits"
            | "prepared upsert commits"
            | "two actions prepared together"
            | "abort after maintenance"
            | "GC while prepared" => run.mode.contains("prepare"),
            "checkpoint retains prepared actions" => {
                run.mode.contains("prepare") && !run.mode.contains("byte-window")
            }
            "byte checkpoint retains prepared actions" => {
                run.mode.contains("prepare") && run.mode.contains("byte-window")
            }
            "query while prepared returns its snapshot" => {
                run.mode.contains("prepare") && run.mode.contains("expiry")
            }
            "higher cutoff while prepared" => run.mode == "prepare-no-cutoff-cap",
            "warm subset rewrite" | "cold promotion" => true,
            "row object collected" => {
                run.failure.is_empty() && !run.mode.contains("no-sealed-floor")
            }
            "missing delayed object errors" => {
                run.mode.contains("expiry") && !run.mode.contains("missing-as-empty")
            }
            "expired delayed read completes" | "object deleted during dispatched read" => {
                run.mode.contains("expiry")
            }
            "query replay batch retained"
            | "checkpoint page collected"
            | "byte budget evicts records"
            | "count budget evicts records" => run.mode == "byte-window-metadata-prefix",
            _ => false,
        };
    let read_required = run.failure.is_empty()
        && match (run.family, name) {
            (
                "read-programs",
                "two read-dependent writers and blind commit"
                | "conflict replans statement"
                | "independent loser retries",
            ) => run.mode.contains("full"),
            _ => false,
        };
    let widened_required = run.failure.is_empty()
        && run.mode.contains("widened")
        && match (run.family, name) {
            ("read-programs", "all three writers commit") => run.bound >= 3,
            ("read-programs", "writer commits two statements") => {
                run.bound >= 2 && !run.mode.contains("transaction")
            }
            ("read-programs", "conflict replans statement" | "independent loser retries") => {
                run.bound >= 2
            }
            (
                "read-delivery",
                "lost response resolved by head read" | "delayed duplicate of accepted request",
            ) => true,
            _ => false,
        };
    // The remote-GC and checkpoint retention graphs must reach every witness,
    // including the lost GC commit, the stale delete and the root rebuild.
    let remote_retention_required = run.family == "retention"
        && run.failure.is_empty()
        && (run.mode.contains("remote-gc")
            || run.mode.contains("checkpoint")
            || run.mode.contains("deadline"))
        && *expectation == Expectation::Sometimes;
    let standby_required = matches!(
        run.family,
        "compaction-handout"
            | "compaction-handout-protected"
            | "standby"
            | "object-names"
            | "reads"
            | "data-files"
            | "unknown-outcome"
            | "text-search-reads"
            | "held-update"
    ) && run.failure.is_empty()
        && *expectation == Expectation::Sometimes;
    let promotion_required = run.family == "cold-promotion"
        && run.failure.is_empty()
        && *expectation == Expectation::Sometimes;
    let delivery_required = run.family == "read-delivery"
        && (run.failure.is_empty()
            && matches!(
                name,
                "lost response resolved by head read" | "delayed duplicate of accepted request"
            )
            || run.mode.contains("no-resolve-before-replan")
                && name == "unknown relative update applied twice");
    let added_required = run.failure.is_empty()
        && run.seed.is_none()
        && match (run.family, name) {
            (
                "transactions",
                "the coordinator removes the records"
                | "another process removes the records after a takeover"
                | "a decision object recreated after removal"
                | "the coordinator aborts at its deadline and reports it",
            ) => run.mode == "resolution-txn" && run.bound >= 1,
            (
                "remote-maintenance",
                "writer retries original stamps then commits" | "maintenance retries guards",
            )
            | ("position-deletes", "compaction remaps winning position delete")
            | (
                "replace-in-place",
                "replace lands over an append committed after its capture"
                | "a refused delete plans again and lands"
                | "replace refused by a delete on an input"
                | "a resent replace is refused after its first copy landed",
            )
            | (
                "commit-joining",
                "a write's commit carries the record"
                | "the record commits alone"
                | "a cancelled pass's record commits"
                | "a committed write asks and leaves the joining record",
            )
            | (
                "replace-in-place-keyed",
                "a pass lands over an append committed after its capture"
                | "a pass lands over a delete of a row its output holds"
                | "a pass lands beside a protected snapshot"
                | "a pass leaves a file whose row a tombstone hides"
                | "a bake prunes after a pass landed",
            ) => true,
            (
                "replace-in-place-keyed",
                "a bake prunes while the snapshot holds a file a pass wrote",
            ) => run.mode == "range-from-capture",
            ("replace-in-place", "replace refused after an overwrite") => {
                run.mode.contains("overwrite") && !run.mode.contains("no-snapshot-guard")
            }
            ("replace-in-place", "replace refused after a carrying switch") => {
                run.mode.contains("carry-switch") && !run.mode.contains("no-snapshot-guard")
            }
            (
                "replace-in-place",
                "a log with an older build's delete on a retired file replays",
            ) => run.mode.contains("legacy-log"),
            ("replace-in-place", "an unknown outcome reads back as landed") => {
                !run.mode.contains("readback-ignores-head")
            }
            ("replace-in-place", "a scan reads across an accepted replace") => {
                run.mode.contains("reader")
            }
            ("replace-in-place", "a run is retired") => run.mode.contains("retire"),
            ("replace-in-place", "a run a scan captured is retired after the scan") => {
                run.mode.contains("retire-runs-after-readers")
            }
            ("remote-maintenance", "covered clear retries and publishes") => {
                run.mode.contains("clear-retry")
            }
            ("remote-maintenance", "checkpoint published") => !run.mode.contains("clear-retry"),
            (
                "remote-maintenance",
                "two tables acknowledged together"
                | "maintenance lease fenced"
                | "cold promotion publishes",
            ) => !run.mode.contains("minimal") && !run.mode.contains("clear-retry"),
            (
                "remote-maintenance",
                "maintenance while Prepare unresolved" | "Prepare committed" | "Prepare aborted",
            ) => run.mode.contains("prepare"),
            (
                "remote-maintenance",
                "overlapping maintenance planned" | "maintenance replans invalid guards",
            ) => run.mode.contains("no-file-set-lease"),
            ("read-programs", "winner commits between transaction statements") => {
                run.mode.contains("transaction-widened") && run.bound >= 2
            }
            (
                "read-programs",
                "transaction reads its own writes" | "transaction commits two nonempty statements",
            ) => run.mode.contains("transaction-widened"),
            ("position-deletes", "position delete remapped after compaction") => {
                !run.mode.contains("already-dropped")
            }
            ("position-deletes", "already deleted target consumed") => {
                run.mode == "already-dropped"
            }
            _ => false,
        };
    // Each reuse, repack, kept-below-floor and orphan-collection witness must
    // be reached, so a safe checkpoint-packs run cannot pass by never
    // sharing or collecting anything.
    let full_text_runs_required = run.family == "full-text-runs"
        && run.failure.is_empty()
        && *expectation == Expectation::Sometimes;
    let packs_required = run.family == "checkpoint-packs"
        && run.failure.is_empty()
        && *expectation == Expectation::Sometimes;
    let intent_required = run.family == "intent-roll-forward"
        && run.failure.is_empty()
        && run.seed.is_none()
        && match name {
            "crash between A and B then recovery completes B"
            | "B CAS lost to maintenance and retried"
            | "lost response resolved by attempt id"
            | "paused writer's request fenced"
            | "reader sees A before B"
            | "both partitions commit concurrently and both complete"
            | "partition crash recovered while the other commits"
            | "B CAS lost to the other partition and rebased"
            | "partition turnover fences its old writer on B" => true,
            "B CAS lost to disjoint writer and rebased" => run.mode.contains("disjoint-writer"),
            "two transactions applied to both"
            | "two transactions of one partition applied to both" => run.bound >= 2,
            "handoff drained before the new owner ingests" => run.mode.contains("handoff"),
            _ => false,
        };
    // The positive window graph must delete below the floor, collect while a
    // reader of an older head is still within its retention, and collect again
    // after the collector restarts.
    let window_required = run.family == "window"
        && run.failure.is_empty()
        && run.seed.is_none()
        && matches!(
            name,
            "batches and a checkpoint collected"
                | "collection deletes while a reader of an older head is within retention"
                | "expired reader of an older head finds an object collected"
                | "collector restarted after losing a stamp collects"
        );
    window_required
        || (run.family == "mem-tier"
            && run.failure.is_empty()
            && matches!(
                name,
                "flush between checkpoint stage and end"
                    | "crash between checkpoint stage and publish"
                    | "bake prunes then reinsert checkpoints"
                    | "bake tag raised to the pruned-delete floor"
                    | "seal shadow recovered"
                    | "full rewrite committed"
                    | "full rewrite interleaves apply"
                    | "full rewrite retains later protected snapshot"
                    | "cancel during a full rewrite"
            ))
        || (run.family == "mem-tier"
            && run.failure.is_empty()
            && run.mode.contains("deep")
            && matches!(name, "second crash" | "second full rewrite committed"))
        || (run.family == "mem-tier"
            && run.failure.is_empty()
            && !run.mode.contains("sqlite")
            && name == "cancel after staging")
        || intent_required
        || packs_required
        || full_text_runs_required
        || added_required
        || standby_required
        || remote_retention_required
        || promotion_required
        || delivery_required
        || widened_required
        || read_required
        || symmetry_required
        || composed_required
        || run.seed.is_none()
            && match run.name {
                "dataset-lifecycle"
                | "dataset-create"
                | "dataset-drop"
                | "registry-create"
                | "definitions"
                | "schema"
                | "source-positions"
                | "source-positions-idle"
                | "ingest-log-design-2-exhaust"
                | "ingest-log-close-pending-2-exhaust"
                | "ingest-log-recovery-staged-design-2-exhaust"
                | "ingest-log-missing-tail-2-exhaust"
                | "retention"
                | "replicas"
                | "replicated-copy"
                | "replicated-copy-retired-tail"
                | "replicas-readers"
                | "replicas-readers-source-404-only"
                | "replicas-orphan-head-age"
                | "unknown-action-refusal"
                | "unknown-action-upgrade" => *expectation == Expectation::Sometimes,
                "definitions-unrecorded" => {
                    name == "the other Spicepod's instance is refused the copy"
                }
                "commits-retry-expiry" => name == "unresolved past evidence horizon",
                "replicas-eu-orphan-no-source-check" => {
                    name == "writer commits an upload the replica already deleted"
                }
                "commits-restart-turnover" => matches!(
                    name,
                    "restart and lease turnover" | "persisted attempt restored"
                ),
                _ => false,
            }
}
fn output<M: Model, C: Checker<M>>(c: &C, run: &Run, start: Instant, explore: Option<&str>) -> bool
where
    M::State: Clone + PartialEq + std::fmt::Debug,
    M::Action: Clone + PartialEq + std::fmt::Debug,
{
    println!(
        "CONFIG {} mode={} bound={} seed={} states={} unique_or_sampled_visits={} depth={}",
        run.name,
        if run.seed.is_some() {
            "SIMULATION"
        } else {
            "EXHAUSTIVE"
        },
        run.bound,
        run.seed.unwrap_or(0),
        c.state_count(),
        c.unique_state_count(),
        c.max_depth()
    );
    let discoveries = c.discoveries();
    let complete = run.seed.is_some() || c.is_done();
    let mut good = complete;
    if !complete {
        println!("INCOMPLETE checker reached time limit");
    }
    let properties = c.model().properties();
    if run.name == "ingest-log-recovery-staged-design-2-exhaust"
        && !properties.iter().any(|property| {
            property.name == "split replay commits across a skipped record"
                && property.expectation == Expectation::Sometimes
        })
    {
        good = false;
        println!("MISSING_REQUIRED_PROPERTY split replay commits across a skipped record");
    }
    let mut expected_found = run.failure.is_empty();
    for p in properties {
        let found = discoveries.get(p.name);
        let required = required_witness(run, p.name, &p.expectation);
        if required && found.is_none() {
            good = false;
            println!("MISSING_REQUIRED_WITNESS {}", p.name);
        }
        let status = match (&p.expectation, found.is_some()) {
            (Expectation::Always | Expectation::Eventually, true) => "FAIL",
            (Expectation::Always | Expectation::Eventually, false)
                if run.seed.is_none() && complete && run.failure.is_empty() =>
            {
                "HOLDS"
            }
            (Expectation::Always | Expectation::Eventually, false) => "NOT_FOUND",
            (Expectation::Sometimes, true) => "REACHED",
            _ => "NOT_REACHED",
        };
        println!("PROPERTY {status} {}", p.name);
        if p.expectation != Expectation::Sometimes && found.is_some() {
            if run.failure.is_empty() {
                good = false;
            }
            if p.name == run.failure {
                expected_found = true;
            }
        }
        if let Some(path) = found {
            let initial = &path.clone().into_states()[0];
            let initial_index = c.model().init_states().iter().position(|s| s == initial);
            println!("TRACE_INITIAL index={initial_index:?}");
            let action = if p.expectation == Expectation::Eventually {
                path.clone().into_actions()
            } else {
                minimize(
                    c.model(),
                    initial,
                    path.clone().into_actions(),
                    p.condition,
                    p.expectation == Expectation::Sometimes,
                )
            };
            let valid = replay(c.model(), initial, &action).is_some_and(|state| {
                if p.expectation == Expectation::Eventually && has_next(c.model(), &state) {
                    return false;
                }
                (p.condition)(c.model(), &state) == (p.expectation == Expectation::Sometimes)
            });
            good &= valid;
            println!(
                "MINIMIZED enabled={valid} steps={} {action:?}",
                action.len()
            );
            if let Some(address) = explore
                && let Some(path) =
                    stateright::Path::from_actions(c.model(), initial.clone(), &action)
            {
                println!(
                    "EXPLORE {status} {} http://{address}/#/steps/{}",
                    p.name,
                    path.encode(c.model())
                );
            }
            trace_json(&format!(
                "{{\"kind\":\"witness\",\"run\":{},\"family\":{},\"mode\":{},\"property\":{},\"status\":{},\"valid\":{valid},\"initial_index\":{},\"actions\":{}}}",
                json_string(run.name),
                json_string(run.family),
                json_string(run.mode),
                json_string(p.name),
                json_string(status),
                initial_index.map_or_else(|| "null".to_string(), |i| i.to_string()),
                json_actions(&action)
            ));
            if (run.family.ends_with("-progress")
                || run.family == "read-programs"
                || run.family == "read-delivery"
                || run.family == "remote-maintenance"
                || run.family == "position-deletes"
                || run.family == "compaction-handout"
                || run.family == "compaction-handout-protected"
                || run.family == "replace-in-place"
                || run.family == "replace-in-place-keyed"
                || run.family == "cold-promotion"
                || run.family == "seq-order"
                || run.family == "mem-tier"
                || run.family == "lifecycle-composed"
                || run.family == "state-rules"
                || run.name.starts_with("dataset-lifecycle")
                || run.name.starts_with("source-")
                || run.family == "retention"
                || run.family == "standby"
                || run.family == "object-names"
                || run.family == "reads"
                || run.family == "data-files"
                || run.family == "intent-roll-forward"
                || run.family == "replicas"
                || run.mode.contains("restart")
                || run.family == "action-compatibility")
                && p.expectation != Expectation::Sometimes
            {
                println!("WITNESS {:?}", replay(c.model(), initial, &action));
            }
        }
        if run.mode.ends_with("txn-no-owner-resolve")
            && p.name == "non-owner Resolve after turnover"
        {
            good &= found.is_none();
        }
    }
    good &= expected_found;
    println!(
        "RESULT {} kind={} expected={} matched={good} seconds={:.3}",
        run.name,
        run.kind().name(),
        if run.failure.is_empty() {
            "holds"
        } else {
            run.failure
        },
        start.elapsed().as_secs_f64()
    );
    good
}
/// Run a named configuration. Controls require `EXHAUST=1`.
///
/// # Errors
/// Returns an error for an unknown run, missing control opt-in, or an unexpected result.
pub fn run(name: &str) -> Result<(), String> {
    run_checks(name, None)
}

/// Check a named configuration as [`run`] does, print a Stateright Explorer
/// link for each counterexample and witness it finds, then serve the Explorer
/// on `address` until the process is stopped. Controls do not need
/// `EXHAUST=1`: their counterexample is usually what is worth showing.
///
/// # Errors
/// Returns an error for an unknown run or an address that cannot be bound.
pub fn serve(name: &str, address: &str) -> Result<(), String> {
    // The Explorer panics on a bind failure; check the address first so a busy
    // port is an error rather than a panic after the check has run.
    drop(
        std::net::TcpListener::bind(address)
            .map_err(|e| format!("Cannot serve the Explorer on {address}: {e}"))?,
    );
    run_checks(name, Some(address))
}

fn run_checks(name: &str, explore: Option<&str>) -> Result<(), String> {
    let r = runs()
        .into_iter()
        .find(|r| r.name == name)
        .ok_or_else(|| format!("Unknown run {name}; use list"))?;
    if explore.is_none()
        && r.kind() != Kind::Holds
        && std::env::var("EXHAUST").as_deref() != Ok("1")
    {
        return Err("Controls require EXHAUST=1".into());
    }
    let mut checker = CheckRun {
        explore,
        serve_error: None,
    };
    let good = dispatch(r, &mut checker).unwrap_or(false);
    if let Some(error) = checker.serve_error {
        return Err(error);
    }
    if good {
        Ok(())
    } else {
        Err(format!("Unexpected outcome for {name}"))
    }
}

/// Builds the model a run names and hands it to `visitor`; `None` for a run
/// of an unknown family.
fn dispatch(r: Run, v: &mut impl Visitor) -> Option<bool> {
    Some(match r.family {
        "remote-maintenance" => v.visit(
            dataset_lifecycle::remote_maintenance::Protocol::new(r.mode, r.bound),
            r,
            None,
        ),
        "position-deletes" => v.visit(position_deletes::Protocol::new(r.mode), r, None),
        "compaction-handout" => {
            v.visit(compaction_handout::Protocol::new(r.mode, r.bound), r, None)
        }
        "compaction-handout-protected" => v.visit(
            compaction_handout_protected::Protocol::new(r.mode, r.bound),
            r,
            None,
        ),
        "replace-in-place" => v.visit(replace_in_place::Protocol::new(r.mode), r, None),
        "replace-in-place-keyed" => v.visit(replace_in_place_keyed::Protocol::new(r.mode), r, None),
        "lifecycle-composed" => v.visit(
            dataset_lifecycle::composed::Protocol::new(r.mode, r.bound),
            r,
            Some(dataset_lifecycle::composed::Protocol::representative),
        ),
        "dataset-lifecycle" => v.visit(dataset_lifecycle::Protocol::new(r.mode, r.bound), r, None),
        "source-positions" => v.visit(source_positions::Protocol::new(r.mode, r.bound), r, None),
        "dataset-create" => v.visit(dataset_create::Protocol::new(r.mode), r, None),
        "dataset-drop" => v.visit(dataset_drop::Protocol::new(r.mode), r, None),
        "registry-create" => v.visit(registry_create::Protocol::new(r.mode), r, None),
        "definitions" => v.visit(definitions::Protocol::new(r.mode), r, None),
        "standby" if r.mode.contains("reads") => v.visit(
            standby::reads::Protocol::new(r.mode),
            r,
            (r.mode == "standby-reads-boot-clock")
                .then_some(standby::reads::Protocol::representative),
        ),
        "schema" => v.visit(schema::Protocol::new(r.mode), r, None),
        "standby" => v.visit(standby::Protocol::new(r.mode), r, None),
        "write-units" => v.visit(write_units::Protocol::new(r.mode), r, None),
        "write-units-grouping" => v.visit(write_units::grouping::Protocol::new(r.mode), r, None),
        "object-names" => v.visit(object_names::Protocol::new(r.mode, r.bound), r, None),
        "reads" => v.visit(reads::Protocol::new(r.mode, r.bound), r, None),
        "data-files" => v.visit(data_files::Protocol::new(r.mode, r.bound), r, None),
        "index-runs" => v.visit(index_runs::Protocol::new(r.mode), r, None),
        "full-text-runs" => v.visit(full_text_runs::Protocol::new(r.mode), r, None),
        "text-search-reads" => v.visit(text_search_reads::Protocol::new(r.mode), r, None),
        "action-compatibility" => v.visit(action_compatibility::Protocol::new(r.mode), r, None),
        "checkpoint-packs" => v.visit(checkpoint_packs::Protocol::new(r.mode), r, None),
        "retention" if r.mode.contains("deadline") => {
            v.visit(retention::deadline::Protocol::new(r.mode), r, None)
        }
        "retention" => v.visit(retention::Protocol::new(r.mode), r, None),
        "replicas" => v.visit(replicas::Protocol::new(r.mode), r, None),
        "commits" => v.visit(commits::Protocol::new(r.mode, r.bound), r, None),
        "transactions" => v.visit(
            transactions::Protocol::new(r.mode, r.bound),
            r,
            r.mode
                .contains("symmetry")
                .then_some(transactions::Protocol::representative),
        ),
        "intent-roll-forward" if r.mode.contains("partitioned") => {
            v.visit(intent_partitioned::Protocol::new(r.mode, r.bound), r, None)
        }
        "intent-roll-forward" => {
            v.visit(intent_roll_forward::Protocol::new(r.mode, r.bound), r, None)
        }
        "window" => v.visit(window::Protocol::new(r.mode, r.bound), r, None),
        "floors" => v.visit(floors::Protocol::new(r.mode, r.bound), r, None),
        "snapshot-deltas" => v.visit(snapshot_deltas::Protocol::new(r.mode), r, None),
        "unknown-outcome" => v.visit(unknown_outcome::Protocol::new(r.mode, r.bound), r, None),
        "held-update" => v.visit(held_update::Protocol::new(r.mode), r, None),
        "commit-joining" => v.visit(commit_joining::Protocol::new(r.mode, r.bound), r, None),
        "group-commit" => v.visit(group_commit::Protocol::new(r.mode, r.bound), r, None),
        "rewrite-statistics" => {
            v.visit(rewrite_statistics::Protocol::new(r.mode, r.bound), r, None)
        }
        "publisher" => v.visit(publisher::Protocol::new(r.mode, r.bound), r, None),
        "ingest-log" if r.mode.starts_with("recovery-") => {
            v.visit(ingest_log_recovery::Protocol::new(r.mode, r.bound), r, None)
        }
        "ingest-log" => v.visit(ingest_log::Protocol::new(r.mode, r.bound), r, None),
        "ingest-update" => v.visit(ingest_update::Protocol::new(r.mode), r, None),
        "staged-files" => v.visit(staged_files::Protocol::new(r.mode, r.bound), r, None),
        "staged-stamps" => v.visit(staged_stamps::Protocol::new(r.mode, r.bound), r, None),
        "publisher-conflicts" => {
            v.visit(publisher_conflicts::Protocol::new(r.mode, r.bound), r, None)
        }
        "publisher-retirement" => v.visit(
            publisher_retirement::Protocol::new(r.mode, r.bound),
            r,
            None,
        ),
        "concurrent" => v.visit(concurrent::Protocol::new(r.mode, r.bound), r, None),
        "state-rules" => v.visit(state_rules::Protocol::new(r.mode, r.bound), r, None),
        "mem-tier" => v.visit(mem_tier::Protocol::new(r.mode, r.bound), r, None),
        "seq-order" => v.visit(seq_order::Protocol::new(r.mode, r.bound), r, None),
        "predicate-progress" => v.visit(read_programs::PredicateProgress::new(r.bound), r, None),
        "cold-promotion" => v.visit(dataset_lifecycle::promotion::Protocol::new(r.mode), r, None),
        "read-delivery" => v.visit(
            read_programs::delivery::Protocol::new(r.mode, r.bound),
            r,
            None,
        ),
        "read-programs" => {
            let model = read_programs::Protocol::new(r.mode, r.bound);
            let good = v.visit(model.clone(), r, None);
            println!("COMMIT_COST_PROFILES {} {:?}", r.name, model.profiles());
            println!(
                "MODEL_COUNTS {} max_winners={} max_rows_evaluated={}",
                r.name,
                model.counts()[0],
                model.counts()[1]
            );
            good
        }
        _ => return None,
    })
}

/// What to do with a run's model: check it, serve it, or (in tests) render it.
trait Visitor {
    fn visit<M>(
        &mut self,
        model: M,
        run: Run,
        representative: Option<Representative<M::State>>,
    ) -> bool
    where
        M: Model + Clone + Send + Sync + 'static,
        M::State: Clone + std::fmt::Debug + Send + Sync + std::hash::Hash + PartialEq,
        M::Action: Clone + PartialEq + std::fmt::Debug + Send + Sync;
}

/// Checks a run, then serves it in the Explorer when `explore` names an address.
struct CheckRun<'a> {
    explore: Option<&'a str>,
    /// Why serving the Explorer failed after the check, if it did.
    serve_error: Option<String>,
}
impl Visitor for CheckRun<'_> {
    fn visit<M>(
        &mut self,
        model: M,
        run: Run,
        representative: Option<Representative<M::State>>,
    ) -> bool
    where
        M: Model + Clone + Send + Sync + 'static,
        M::State: Clone + std::fmt::Debug + Send + Sync + std::hash::Hash + PartialEq,
        M::Action: Clone + PartialEq + std::fmt::Debug + Send + Sync,
    {
        check_with_symmetry(model, run, representative, self.explore).unwrap_or_else(|error| {
            self.serve_error = Some(error);
            false
        })
    }
}

/// The head the window run named `run` leaves after `actions`: each listed batch's
/// end (commit numbers count from 1) and each inline record's symbolic size.
/// `None` for an unknown run, a run of another family, or an action the run does
/// not enable at that point.
#[must_use]
pub fn window_outcome_after(run: &str, actions: &[String]) -> Option<WindowOutcome> {
    let run = runs()
        .into_iter()
        .find(|r| r.name == run && r.family == "window")?;
    window::outcome_after(run.mode, run.bound, actions)
}
pub use window::Outcome as WindowOutcome;

pub use mem_tier::{CatalogView as MemTierCatalogView, Step as MemTierStep};

/// Per-action live rows, durable action lists and crash/recover/replay rows.
/// Returns `None` for an unknown family/run or a disabled/unknown action.
#[must_use]
pub fn mem_tier_steps(run: &str, actions: &[String]) -> Option<Vec<MemTierStep>> {
    let run = runs()
        .into_iter()
        .find(|r| r.name == run && r.family == "mem-tier")?;
    mem_tier::steps(run.mode, run.bound, actions)
}

/// The `schema` family, for a replay of its traces through the real code
/// (`crates/cayenne/tests/object_native_schema_replay_test.rs`).
pub use schema::{
    Action as SchemaAction, Copy as SchemaCopy, INCOMPATIBLE as SCHEMA_INCOMPATIBLE,
    INSTANCES as SCHEMA_INSTANCES, Instance as SchemaInstance, Protocol as SchemaProtocol,
    State as SchemaState, Status as SchemaStatus,
};

/// The `unknown-outcome` family, for a replay of its traces through the real
/// code (`crates/cayenne/tests/object_native_commit_fault_test.rs`,
/// `unknown_outcome_replay`).
pub use unknown_outcome::{
    Action as UnknownOutcomeAction, Protocol as UnknownOutcomeProtocol,
    State as UnknownOutcomeState,
};

pub use transactions::Step as TransactionStep;

/// What each action of a `transactions` trace from `run` does in the model:
/// the record that lands or the delivery refused, the decision and every
/// participant's log after it. `None` for an unknown run, a run of another
/// family, or an action the run does not enable at that point.
#[must_use]
pub fn transaction_steps(run: &str, actions: &[String]) -> Option<Vec<TransactionStep>> {
    let run = runs()
        .into_iter()
        .find(|r| r.name == run && r.family == "transactions")?;
    transactions::steps(run.mode, run.bound, actions)
}

pub use data_files::{
    CommitKind as DataFileCommitKind, File as DataFile, Key as DataFileKey, Op as DataFileOp,
    Prepared as DataFilePrepared, Retired as DataFileRetired, Step as DataFileStep,
};

/// What each action of a `data-files` trace from `run` does in the model, for a
/// replay through real storage. `None` for an unknown run, a run of another
/// family, or an action the run does not enable at that point.
///
/// Each action maps to one real operation (see [`DataFileOp`]):
/// `StartUpload(w)` sends writer `w`'s PUT of a fresh data file to its final
/// key under the dataset prefix, and `FinishUpload(i)` lands the `i`-th PUT in
/// flight (acknowledged to the writer only if it still knows the upload).
/// `Commit(w)` sends the conditional head publication, on the head version the
/// writer read and its lease generation, naming every file whose upload has
/// returned; `Deliver(i)` has the store evaluate the `i`-th commit request in
/// flight, and `Drop(i)` loses it. `Timeout(w)` loses the response, leaving an
/// unknown outcome; `Retry(w)` resends the identical request; `Resolve(w)`
/// reads the head and resolves the outcome (committed when the head names the
/// files, aborted once the head moved past the request's base). `Takeover(w)`
/// is the head commit that raises the lease generation; `Crash(w)` restarts the
/// writer process. `Read` reads the head's committed file set; `Fetch` GETs the
/// next file of it. `Sweep(i)` deletes the `i`-th stored file, which no
/// committed head names and whose generation is fenced. The `retire` runs add
/// records that remove files by name and retire them (`Compact`,
/// `CompactCarry`, `Remove`, `Prepare` with `CommitTx`/`AbortTx`), the
/// holder's sweep (`Plan`, `DeleteLand`, `DeleteFail`, `Forget`), a logical
/// clock (`Tick`), local scan pins (`Unpin`), restore points and a reader on
/// another instance (`RemoteConfirm`, `RemoteStart`, `RemoteFetch`). Each step
/// also carries the head (version, lease, files), the store's files, and in
/// the `retire` runs the retired set and the clock after the action, the state
/// a replay checks after every operation.
#[must_use]
pub fn data_file_steps(run: &str, actions: &[String]) -> Option<Vec<DataFileStep>> {
    let run = runs()
        .into_iter()
        .find(|r| r.name == run && r.family == "data-files")?;
    data_files::steps(run.mode, run.bound, actions)
}

pub use standby::{
    CommitOutcome as StandbyCommitOutcome, Step as StandbyStep, StepKind as StandbyStepKind,
};

/// The steps of the `standby` run `run` through `actions`, as a trace prints
/// them: what each action did (a lease acquired or advanced, a head taken over
/// or refused, a commit accepted, rebased or fenced) and the lease generation,
/// head generation and committed changes after it, for a replay to compare
/// with the implementation. `None` for an unknown run or an action that is not
/// enabled.
#[must_use]
pub fn standby_steps(run: &str, actions: &[String]) -> Option<Vec<StandbyStep>> {
    let run = runs()
        .into_iter()
        .find(|r| r.name == run && r.family == "standby")?;
    standby::steps(run.mode, actions)
}

/// Problems with the model citations in design documents: a cited run that does
/// not exist, or a claim of model checking with no run cited. Runs are cited as
/// backticked names after `Model:` or inside `(model: …)`, and `prefix*` must
/// match at least one run. A claim ("model-checked", "checked in the model",
/// "verified in the model") must cite a run in its paragraph or table row, or
/// link to a section that does; "not yet checked in the model" is not a claim.
#[must_use]
pub fn cite_check(docs: &[(String, String)]) -> Vec<String> {
    let names: Vec<&str> = runs().iter().map(|r| r.name).collect();
    let known = |c: &str| match c.strip_suffix('*') {
        Some(prefix) => names.iter().any(|n| n.starts_with(prefix)),
        None => names.contains(&c),
    };
    let mut problems = Vec::new();
    for (path, text) in docs {
        let blocks = blocks(text);
        let cited_sections: Vec<String> = sections(&blocks)
            .into_iter()
            .filter(|(_, b)| b.iter().any(|p| !citations(p).is_empty()))
            .map(|(anchor, _)| anchor)
            .collect();
        for (line, block) in &blocks {
            for c in citations(block) {
                if !known(&c) {
                    problems.push(format!("{path}:{line}: cites `{c}`, which is not a run"));
                }
            }
            let lower = block.to_lowercase();
            let claims = [
                "model-checked",
                "checked in the model",
                "verified in the model",
            ]
            .iter()
            .any(|phrase| {
                lower
                    .match_indices(phrase)
                    .any(|(i, _)| !lower[..i].ends_with("not yet "))
            });
            let linked = block
                .split("](#")
                .skip(1)
                .filter_map(|rest| rest.split(')').next())
                .any(|anchor| cited_sections.iter().any(|a| a == anchor));
            if claims && citations(block).is_empty() && !linked {
                problems.push(format!(
                    "{path}:{line}: claims model checking but cites no run"
                ));
            }
        }
    }
    problems
}
/// Paragraphs, with each table row and list item on its own, and the line each starts on.
fn blocks(text: &str) -> Vec<(usize, String)> {
    let mut out: Vec<(usize, String)> = Vec::new();
    let mut open = false;
    let mut fenced = false;
    for (i, line) in text.lines().enumerate() {
        let t = line.trim_start();
        if t.starts_with("```") {
            fenced = !fenced;
            open = false;
            continue;
        }
        if fenced {
            continue;
        }
        let starts = t.starts_with('|')
            || t.starts_with('#')
            || t.starts_with("- ")
            || t.starts_with("* ")
            || t.split_once(". ")
                .is_some_and(|(n, _)| n.chars().all(|c| c.is_ascii_digit()));
        if t.is_empty() {
            open = false;
        } else if open && !starts {
            if let Some(last) = out.last_mut() {
                last.1.push(' ');
                last.1.push_str(t);
            }
        } else {
            out.push((i + 1, t.to_string()));
            open = !t.starts_with('|') && !t.starts_with('#');
        }
    }
    out
}
/// Each heading's GitHub anchor and the blocks under it, up to the next heading.
fn sections(blocks: &[(usize, String)]) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (_, b) in blocks {
        if let Some(title) = b.strip_prefix('#') {
            let anchor: String = title
                .trim_start_matches('#')
                .trim()
                .to_lowercase()
                .chars()
                .filter_map(|c| match c {
                    ' ' => Some('-'),
                    c if c.is_alphanumeric() || c == '-' || c == '_' => Some(c),
                    _ => None,
                })
                .collect();
            out.push((anchor, Vec::new()));
        } else if let Some(last) = out.last_mut() {
            last.1.push(b.clone());
        }
    }
    out
}
/// Run names cited in one block.
fn citations(block: &str) -> Vec<String> {
    // ASCII lowercasing keeps byte offsets, so they index `block` too.
    let lower = block.to_ascii_lowercase();
    let mut scopes = Vec::new();
    for (i, _) in lower.match_indices("model:") {
        let starts_word = block[..i]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric() && c != '-');
        if !starts_word {
            continue;
        }
        // A citation inside parentheses ends at their close, one opening the
        // block runs to its end, and one within a sentence ends with it.
        let rest = &block[i..];
        let open = block[..i].matches('(').count() > block[..i].matches(')').count();
        let opens_block = block[..i].trim_start_matches(['-', '*', ' ']).is_empty();
        scopes.push(if open {
            rest.split_once(')').map_or(rest, |(s, _)| s)
        } else if opens_block {
            rest
        } else {
            rest.split_once(". ").map_or(rest, |(s, _)| s)
        });
    }
    let mut out = Vec::new();
    for scope in scopes {
        // Every code span in a citation names a run.
        for (k, part) in scope.split('`').enumerate() {
            if k % 2 == 1 {
                out.push(part.to_string());
            }
        }
    }
    out
}

#[cfg(test)]
mod explorer_tests {
    use super::{Representative, Run, Visitor, dispatch, runs};
    use stateright::{Model, Path};
    use std::collections::BTreeSet;

    /// Families that show text only; every other family draws its state.
    const TEXT_ONLY: [&str; 25] = [
        "held-update",
        "action-compatibility",
        "checkpoint-packs",
        "commit-joining",
        "compaction-handout",
        "compaction-handout-protected",
        "group-commit",
        "publisher",
        "publisher-conflicts",
        "publisher-retirement",
        "ingest-log",
        "staged-files",
        "staged-stamps",
        "index-runs",
        "full-text-runs",
        "position-deletes",
        "predicate-progress",
        "read-delivery",
        "replace-in-place",
        "replace-in-place-keyed",
        "rewrite-statistics",
        "schema",
        "state-rules",
        "text-search-reads",
        "unknown-outcome",
    ];

    /// Walks each run's model along seeded random paths and renders every
    /// step the way the Explorer does: every enabled action's label and
    /// outcome text, and the drawing of the path so far.
    #[derive(Default)]
    struct Render {
        families: BTreeSet<&'static str>,
        drawn: BTreeSet<&'static str>,
        steps: usize,
    }
    impl Visitor for Render {
        fn visit<M>(&mut self, model: M, run: Run, _: Option<Representative<M::State>>) -> bool
        where
            M: Model + Clone + Send + Sync + 'static,
            M::State: Clone + std::fmt::Debug + Send + Sync + std::hash::Hash + PartialEq,
            M::Action: Clone + PartialEq + std::fmt::Debug + Send + Sync,
        {
            self.families.insert(run.family);
            for seed in 1..=3_u64 {
                let mut rng = seed;
                let mut next = |bound: usize| {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    usize::try_from(rng % u64::try_from(bound).unwrap_or(1)).unwrap_or(0)
                };
                let inits = model.init_states();
                let init = inits[next(inits.len())].clone();
                let mut state = init.clone();
                let mut actions = vec![];
                for _ in 0..30 {
                    let mut candidates = vec![];
                    model.actions(&state, &mut candidates);
                    let enabled: Vec<M::Action> = candidates
                        .into_iter()
                        .filter(|a| {
                            assert!(
                                !model.format_action(a).is_empty(),
                                "{}: empty label",
                                run.name
                            );
                            model.next_state(&state, a.clone()).is_some()
                        })
                        .collect();
                    if enabled.is_empty() {
                        break;
                    }
                    for a in &enabled {
                        let text = model.format_step(&state, a.clone());
                        assert!(
                            text.is_some_and(|t| !t.is_empty()),
                            "{} seed {seed}: no step text for {a:?}",
                            run.name
                        );
                    }
                    let action = enabled[next(enabled.len())].clone();
                    state = model
                        .next_state(&state, action.clone())
                        .expect("an enabled action has a successor");
                    actions.push(action);
                    let path = Path::from_actions(&model, init.clone(), &actions)
                        .expect("the walk replays");
                    if let Some(svg) = model.as_svg(path) {
                        assert!(
                            svg.starts_with("<svg ") && svg.ends_with("</svg>"),
                            "{} seed {seed}: not an SVG document",
                            run.name
                        );
                        assert_eq!(
                            svg.matches("<text").count(),
                            svg.matches("</text>").count(),
                            "{} seed {seed}: unbalanced text elements",
                            run.name
                        );
                        assert!(svg.contains("<rect"), "{}: draws nothing", run.name);
                        self.drawn.insert(run.family);
                    }
                    self.steps += 1;
                }
            }
            true
        }
    }

    #[test]
    fn every_run_renders_in_the_explorer() {
        let mut render = Render::default();
        for run in runs() {
            assert_eq!(dispatch(run, &mut render), Some(true), "{}", run.name);
        }
        let expected: BTreeSet<&str> = render
            .families
            .iter()
            .copied()
            .filter(|f| !TEXT_ONLY.contains(f))
            .collect();
        assert_eq!(render.drawn, expected);
        assert!(render.families.contains("ingest-log"));
        assert!(render.families.contains("ingest-update"));
        assert!(render.families.contains("held-update"));
        assert_eq!(render.families.len(), 53, "{:?}", render.families);
        assert!(
            render.steps > 10_000,
            "only {} steps rendered",
            render.steps
        );
    }
}

#[cfg(test)]
mod run_kind_tests {
    use super::{
        CURRENT_DEFECTS, Kind, REPLAYED_AGAINST_CODE, RULE_NOT_REQUIRED, STRONGER_PROPERTIES, runs,
    };
    use std::collections::BTreeSet;
    use std::path::Path;

    /// Every quoted name after `marker` in `text`.
    fn quoted_after<'a>(text: &'a str, marker: &str) -> Vec<&'a str> {
        text.match_indices(marker)
            .filter_map(|(at, _)| {
                let rest = &text[at + marker.len()..];
                rest.find('"').map(|end| &rest[..end])
            })
            .collect()
    }

    #[test]
    fn listed_runs_exist_and_match_their_expected_outcome() {
        let all = runs();
        let find = |name: &str| {
            all.iter()
                .find(|r| r.name == name)
                .unwrap_or_else(|| panic!("{name} is listed but is not a run"))
        };
        for name in RULE_NOT_REQUIRED {
            assert!(find(name).failure.is_empty(), "{name} expects a failure");
            assert_eq!(find(name).kind(), Kind::RuleNotRequired);
        }
        for name in STRONGER_PROPERTIES {
            assert!(!find(name).failure.is_empty(), "{name} expects no failure");
            assert_eq!(find(name).kind(), Kind::StrongerProperty);
        }
        for name in CURRENT_DEFECTS {
            assert!(!find(name).failure.is_empty(), "{name} expects no failure");
            assert_eq!(find(name).kind(), Kind::CurrentDefect);
        }
        for name in REPLAYED_AGAINST_CODE {
            assert!(find(name).replayed());
        }
    }

    /// A run whose mode names a removal (`-no-`, `-ignores-` or `-without-`) and
    /// still holds must be classified, so a new one cannot pass as a plain
    /// positive. Removals named otherwise are listed by hand.
    #[test]
    fn every_holding_safeguard_removal_is_rule_not_required() {
        let unclassified: Vec<&str> = runs()
            .iter()
            .filter(|r| {
                ["-no-", "-ignores-", "-without-"]
                    .iter()
                    .any(|marker| r.mode.contains(marker))
                    && r.failure.is_empty()
            })
            .filter(|r| r.kind() != Kind::RuleNotRequired)
            .map(|r| r.name)
            .collect();
        assert_eq!(unclassified, Vec::<&str>::new());
    }

    /// The replayed list equals the runs the implementation's replay tests name:
    /// a missing entry or a stale one fails.
    #[test]
    fn replayed_runs_are_the_runs_the_replay_tests_name() {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("crates directory");
        let mut named = BTreeSet::new();
        for dir in ["cayenne/tests/traces", "object_store_occ/tests/traces"] {
            let entries =
                std::fs::read_dir(crates.join(dir)).unwrap_or_else(|e| panic!("{dir}: {e}"));
            for entry in entries {
                let path = entry.expect("trace directory entry").path();
                if path.extension().is_some_and(|e| e == "jsonl") {
                    let text = std::fs::read_to_string(&path).expect("trace file");
                    named.extend(
                        quoted_after(&text, "\"run\":\"")
                            .into_iter()
                            .map(String::from),
                    );
                }
            }
        }
        let replay = std::fs::read_to_string(
            crates.join("cayenne/src/provider/table/tests/mem_tier_model_replay.rs"),
        )
        .expect("mem-tier replay source");
        for call in [
            "mem_tier_steps(\"",
            "transaction_steps(\"",
            "window_head_after(\"",
        ] {
            named.extend(quoted_after(&replay, call).into_iter().map(String::from));
        }
        let listed: BTreeSet<String> = REPLAYED_AGAINST_CODE
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        assert_eq!(listed, named);
    }
}

#[cfg(test)]
mod representative_tests {
    use super::{Representative, dataset_lifecycle::composed, runs, standby::reads};
    use stateright::{Expectation, Model};
    use std::collections::hash_map::{DefaultHasher, Entry};
    use std::collections::{BTreeSet, HashMap, HashSet};
    use std::hash::{Hash, Hasher};

    fn hash<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    /// The representatives one step reaches, except `state`'s own and its own
    /// without witness flags.
    fn next<M>(
        model: &M,
        state: &M::State,
        representative: Representative<M::State>,
        without_witnesses: fn(&M::State) -> M::State,
        mut reached: impl FnMut(M::State),
    ) -> BTreeSet<u64>
    where
        M: Model,
        M::State: Hash,
    {
        let mut actions = vec![];
        model.actions(state, &mut actions);
        let mut next = BTreeSet::new();
        for action in actions {
            if let Some(after) = model.next_state(state, action) {
                next.insert(hash(&representative(&after)));
                reached(after);
            }
        }
        next.remove(&hash(&representative(state)));
        next.remove(&hash(&representative(&without_witnesses(state))));
        next
    }

    /// Visits `limit` states of the graph without the reduction, alternating
    /// seeded picks among all pending states and among the latest, and returns
    /// how many shared a representative with an earlier one. Asserts that:
    /// - states with one representative have the same properties and `next`;
    /// - dropping a state's witness flags changes neither its `next` nor an
    ///   `always` property, and reaches no `sometimes` property.
    fn joined<M>(
        name: &str,
        model: &M,
        representative: Representative<M::State>,
        without_witnesses: fn(&M::State) -> M::State,
        limit: usize,
    ) -> usize
    where
        M: Model,
        M::State: Clone + std::fmt::Debug + Hash,
    {
        let properties = model.properties();
        let holds = |state: &M::State| -> Vec<bool> {
            properties
                .iter()
                .map(|p| (p.condition)(model, state))
                .collect()
        };
        let mut pending = model.init_states();
        let mut seen: HashSet<u64> = pending.iter().map(hash).collect();
        let mut classes = HashMap::new();
        let (mut visited, mut joined, mut rng) = (0, 0, 1_u64);
        while visited < limit && !pending.is_empty() {
            visited += 1;
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let among = if visited % 2 == 0 {
                pending.len()
            } else {
                pending.len().min(1_000)
            };
            let back = usize::try_from(rng).unwrap_or(0) % among;
            let state = pending.swap_remove(pending.len() - 1 - back);
            let steps = next(model, &state, representative, without_witnesses, |after| {
                if seen.insert(hash(&after)) {
                    pending.push(after);
                }
            });
            let held = holds(&state);
            let cleared = without_witnesses(&state);
            if hash(&cleared) != hash(&state) {
                let class = hash(&representative(&state));
                let mut cleared_steps =
                    next(model, &cleared, representative, without_witnesses, |_| {});
                cleared_steps.remove(&class);
                assert_eq!(
                    steps, cleared_steps,
                    "{name}: a step reads a witness flag of {state:?}"
                );
                for ((p, held), cleared) in properties.iter().zip(&held).zip(holds(&cleared)) {
                    assert!(
                        *held == cleared || p.expectation == Expectation::Sometimes && *held,
                        "{name}: '{}' needs a witness flag of {state:?}",
                        p.name
                    );
                }
            }
            match classes.entry(hash(&representative(&state))) {
                Entry::Vacant(entry) => {
                    entry.insert(hash(&(held, steps)));
                }
                Entry::Occupied(entry) => {
                    joined += 1;
                    assert_eq!(
                        *entry.get(),
                        hash(&(held, steps)),
                        "{name}: a state with an earlier representative behaves differently: {state:?}"
                    );
                }
            }
        }
        joined
    }

    #[test]
    fn standby_reads_boot_clock_representative_joins_equivalent_states() {
        let name = "standby-reads-boot-clock";
        let joined = joined(
            name,
            &reads::Protocol::new(name),
            reads::Protocol::representative,
            reads::State::without_witnesses,
            500_000,
        );
        assert!(joined > 0, "no states joined");
    }

    #[test]
    fn composed_representative_joins_equivalent_states() {
        let joined: usize = runs()
            .iter()
            .filter(|r| r.family == "lifecycle-composed" && r.seed.is_none())
            .map(|r| {
                joined(
                    r.name,
                    &composed::Protocol::new(r.mode, r.bound),
                    composed::Protocol::representative,
                    composed::State::without_witnesses,
                    5_000,
                )
            })
            .sum();
        assert!(joined > 0, "no states joined");
    }
}
