// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The cost of applying records to a table that holds many files: a compaction
//! that commits every file into a new snapshot, one that replaces two files in
//! place, an append of one file, a statistics record that replaces the table's
//! statistics blobs, and a position delete, applied as a reader replays it and
//! as a writer checks it (its source data file must be live). The
//! state copy each iteration starts from shares its structure, so it costs
//! almost nothing; the time is the apply.

#![expect(clippy::expect_used, reason = "a bench's setup fails loudly")]

use cayenne_metastore_actions::proto::{
    AddDeleteFiles, AddFiles, CreateTable, DELETION_OBJECT_FORMAT, DvEntry, FileEntry, ObjRef,
    ReplaceFiles, SetCurrentSnapshot, SetTableStats,
};
use cayenne_metastore_actions::{Action, DatasetState, Kind, Record};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use std::hint::black_box;

const TABLE: &str = "t";
const FILES: u64 = 30_000;

fn file(n: u64) -> FileEntry {
    FileEntry {
        path: format!("{n:016x}_00000.vortex"),
        rows: 100,
        // Sizes spread over small, mid and settled files.
        size: i64::try_from(1_000 + (n * 7_919) % 300_000_000).expect("fits"),
        ..FileEntry::default()
    }
}

fn add(snapshot: &str, files: impl Iterator<Item = u64>) -> Action {
    Action::new(Kind::AddFiles(AddFiles {
        table_id: TABLE.into(),
        snapshot_id: snapshot.into(),
        files: files.map(file).collect(),
        upsert: false,
    }))
}

fn record(actions: Vec<Action>) -> Record {
    Record {
        committed_unix_ms: 0,
        actions,
    }
}

/// A table whose current snapshot `s0` holds [`FILES`] files.
fn table_of_many_files() -> DatasetState {
    let mut state = DatasetState::default();
    state
        .apply(&record(vec![
            Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                current_snapshot_id: "s0".into(),
                ..CreateTable::default()
            })),
            add("s0", 0..FILES),
        ]))
        .expect("seed the table");
    state
}

fn apply(c: &mut Criterion) {
    let seeded = table_of_many_files();
    let compaction = record(vec![
        add("s1", FILES..2 * FILES),
        Action::new(Kind::SetCurrentSnapshot(SetCurrentSnapshot {
            table_id: TABLE.into(),
            snapshot_id: "s1".into(),
            ..SetCurrentSnapshot::default()
        })),
    ]);
    let append = record(vec![add("s0", std::iter::once(2 * FILES))]);
    let statistics = |blob: &[u8]| {
        Action::new(Kind::SetTableStats(SetTableStats {
            table_id: TABLE.into(),
            blob: Some(ObjRef::of(blob)),
            num_rows: i64::try_from(FILES * 100).expect("fits"),
            ndv: Some(ObjRef::of(&[blob, b"-ndv"].concat())),
            exact: true,
            sketched: vec![file(0).path],
        }))
    };
    let mut with_statistics = seeded.clone();
    with_statistics
        .apply(&record(vec![statistics(b"first")]))
        .expect("seed the statistics");
    let republish = record(vec![statistics(b"second")]);
    let replace = record(vec![Action::new(Kind::ReplaceFiles(ReplaceFiles {
        table_id: TABLE.into(),
        snapshot_id: "s0".into(),
        inputs: vec![file(0).path, file(1).path],
        outputs: vec![file(2 * FILES + 1)],
        applied_deletes: Vec::new(),
    }))]);
    let delete = vec![Action::new(Kind::AddDeleteFiles(AddDeleteFiles {
        table_id: TABLE.into(),
        files: vec![DvEntry {
            id: "dv".into(),
            path: "deletions/dv.arrow".into(),
            format: DELETION_OBJECT_FORMAT.into(),
            source: Some(format!("t/{}", file(FILES / 2).path)),
            count: 1,
            seq: 1,
            ..DvEntry::default()
        }],
    }))];
    let mut group = c.benchmark_group("apply");
    group.bench_function("compaction_of_30k_files", |b| {
        b.iter_batched(
            || seeded.clone(),
            |mut state| {
                state.apply(&compaction).expect("apply");
                black_box(state)
            },
            BatchSize::LargeInput,
        );
    });
    group.bench_function("append_of_one_file_beside_30k", |b| {
        b.iter_batched(
            || seeded.clone(),
            |mut state| {
                state.apply(&append).expect("apply");
                black_box(state)
            },
            BatchSize::SmallInput,
        );
    });
    group.bench_function("statistics_record_beside_30k", |b| {
        b.iter_batched(
            || with_statistics.clone(),
            |mut state| {
                state.apply(&republish).expect("apply");
                black_box(state)
            },
            BatchSize::SmallInput,
        );
    });
    group.bench_function("replace_of_two_files_beside_30k", |b| {
        b.iter_batched(
            || seeded.clone(),
            |mut state| {
                state.apply(&replace).expect("apply");
                black_box(state)
            },
            BatchSize::SmallInput,
        );
    });
    group.bench_function("position_delete_beside_30k_replayed", |b| {
        b.iter_batched(
            || delete.clone(),
            |mut actions| black_box(seeded.applied(&mut actions, false).expect("apply")),
            BatchSize::SmallInput,
        );
    });
    group.bench_function("position_delete_beside_30k_written", |b| {
        b.iter_batched(
            || delete.clone(),
            |mut actions| black_box(seeded.applied_written(&mut actions, false).expect("apply")),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

criterion_group!(benches, apply);
criterion_main!(benches);
