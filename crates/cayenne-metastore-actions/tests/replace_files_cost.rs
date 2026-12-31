// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Applying a merge's record costs what the record names, not how many files
//! the table holds. The metastore applies each record while other commits wait, so one
//! that reads every live file holds them up longer the more files there are.
//!
//! Counts allocations with a `#[global_allocator]`, so it is its own test
//! binary with one test.

#![expect(clippy::expect_used, reason = "a test's setup fails loudly")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

use cayenne_metastore_actions::proto::{AddFiles, CreateTable, FileEntry, ReplaceFiles};
use cayenne_metastore_actions::{Action, DatasetState, Kind, Record};

struct CountingAllocator;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

const INPUTS: usize = 20;

fn file(n: usize) -> FileEntry {
    FileEntry {
        path: format!("{n:016x}_00000.vortex"),
        rows: 100,
        size: 1_000,
        // As a table that keeps writing has them: in no published sketch yet.
        sketch_pending: true,
        ..FileEntry::default()
    }
}

fn record(actions: Vec<Action>) -> Record {
    Record {
        committed_unix_ms: 0,
        actions,
    }
}

/// The allocations of one merge of [`INPUTS`] files in a table of `files`.
fn allocations_of_a_merge(files: usize) -> u64 {
    let mut state = DatasetState::default();
    state
        .apply(&record(vec![
            Action::new(Kind::CreateTable(CreateTable {
                table_id: "t".into(),
                name: "t".into(),
                current_snapshot_id: "s".into(),
                ..CreateTable::default()
            })),
            Action::new(Kind::AddFiles(AddFiles {
                table_id: "t".into(),
                snapshot_id: "s".into(),
                files: (0..files).map(file).collect(),
                upsert: false,
            })),
        ]))
        .expect("seed the table");
    let merge = record(vec![Action::new(Kind::ReplaceFiles(ReplaceFiles {
        table_id: "t".into(),
        snapshot_id: "s".into(),
        inputs: (0..INPUTS).map(|n| file(n * files / INPUTS).path).collect(),
        outputs: vec![file(files)],
        applied_deletes: Vec::new(),
    }))]);
    let before = ALLOCATIONS.load(Ordering::Relaxed);
    state.apply_in_place(&merge).expect("merge");
    let allocations = ALLOCATIONS.load(Ordering::Relaxed) - before;
    assert_eq!(state.tables["t"].files.len(), files - INPUTS + 1);
    assert_eq!(state.tables["t"].retired.len(), INPUTS);
    allocations
}

#[test]
fn a_merge_costs_the_same_in_a_table_of_ten_times_the_files() {
    let (small, large) = (
        allocations_of_a_merge(1_000),
        allocations_of_a_merge(10_000),
    );
    eprintln!("allocations of one merge: {small} beside 1,000 files, {large} beside 10,000");
    // The tree the files are kept in is a level deeper at most.
    assert!(
        large < 2 * small,
        "{small} allocations beside 1,000 files, {large} beside 10,000"
    );
}
