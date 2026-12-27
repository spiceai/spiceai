/*
Copyright 2025 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Deletion logic for Cayenne tables.
//!
//! This module provides deletion filtering strategies:
//!
//! - **Position-based**: For tables WITHOUT a primary key.
//!   Uses per-file deletion vectors with `RoaringBitmap`. Deletions are pushed down
//!   directly to Vortex scan via `Selection::ExcludeRoaring` for efficient row skipping.
//!
//! - **Int64 PK-based (`Int64PkDeletionFilterExec`)**: For tables with a single-column
//!   Int64 primary key. Bloom-prefilters each row's PK, then probes the cached fused
//!   `DeletionIndex` (`LayeredRuns`) — no per-row serialization. The most efficient
//!   deletion strategy for the common case.
//!
//! - **RowConverter-based (`KeyBasedDeletionFilterExec`)**: For tables with composite
//!   or non-integer primary keys. Uses Arrow's `RowConverter` to create deterministic
//!   byte keys. More overhead but handles all PK types.
//!
//! Also provides:
//! - `CayenneDeletionSink`: Handles writing deletion vectors to storage
//!
//! # Module Structure
//!
//! - [`vector_io`]: Deletion vector file I/O - reads/writes Arrow IPC files containing deleted row identifiers
//! - [`filter_exec`]: Query-time deletion filters - execution plans that exclude deleted rows during scans
//! - [`sink`]: Deletion orchestration - scans for matching rows, persists deletion vectors, updates caches

mod filter_exec;
pub(crate) mod inline_deletes;
mod sink;
pub(crate) mod vector_io;

// Public API - re-exported in provider/mod.rs
pub use sink::CayenneDeletionSink;
#[cfg(test)]
pub(crate) use sink::ShownFilterAsks;
#[cfg(test)]
pub(crate) use sink::file_based::FooterLookups;
pub(crate) use sink::{
    AnsweredForNoRow, CaptureLocks, DeleteScanSource, DeleteScanTable, DeletedRows, InlineRemoval,
    PreparedDeletionPublish, ShownFilter, ShownFilterShape, StatementShownFilter,
    file_based::FileBasedDeletionSink, uncounted_retention_filter_warning,
};

// Crate-internal types used by table.rs
pub(crate) use filter_exec::{
    ColdDeletionFilterExec, ColdTombstones, InsertRecordHandling, Int64PkDeletionFilterExec,
    KeyBasedDeletionFilterExec, is_pk_visible_i64, is_pk_visible_row_key,
};
pub(crate) use vector_io::{
    DeletionIdentifier, DeletionVectorReadResult, DeletionVectorWriteResult,
    DeletionVectorWriteSpec, DeletionVectorWriter, MissingKeyDeletionVector,
    cleanup_uncommitted_delete_paths, read_deletion_vectors, remove_dropped_deletion_vector_files,
};
