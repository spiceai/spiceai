/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! A keyless append split into staging and commit, so one instance can write
//! the data files and the table's single publisher can commit them.
//!
//! [`CayenneTableProvider::stage_append_files`] writes the rows once, at their
//! final keys in the current snapshot's directory, as a plain append on a
//! table that writes at final keys does, and returns the [`StagedBatch`] that
//! declares its files. It takes no lock, draws no sequence and validates
//! nothing: a table without a primary key has no key to check.
//!
//! [`CayenneTableProvider::commit_staged_files`] commits a declared batch under
//! the table's write lock. Other stagers write into the same directory, so no
//! listing can tell this batch's files from theirs: the commit reads each
//! declared file's size from the store by name, and refuses the batch unless
//! every one is there at its declared size (a sweep or a partial upload leaves
//! the batch incomplete). It then draws one sequence and names the files in
//! the manifest of the snapshot current at the commit, each tagged
//! `[sequence, sequence]`, in one commit, as a final-key append commits
//! ([`CayenneTableProvider::commit_final_key_write`]), with the same read-back
//! when the commit reports a failure. Batches are therefore ordered by when
//! they commit, not by when they were staged.
//!
//! A table in the object-native location is flat: every snapshot's files are
//! directly under the table's directory, and a snapshot carries a file by
//! naming it. So a batch does not depend on the snapshot current when it was
//! staged: a compaction or an overwrite that replaces the current snapshot
//! before the batch commits leaves its files where they are, and the commit
//! names them in whichever snapshot is current then, as an append made after
//! that replacement.
//!
//! The stager holds a batch's files as its own uncommitted files, so its
//! orphan sweep keeps them, only until it hands the batch off: when the batch
//! is encoded for the publisher ([`StagedBatch::encode`]), passed to another
//! table's commit, or dropped uncommitted. From then on the publisher holds
//! them while it commits, and a batch that never commits is left to the
//! orphan sweep. A batch crosses the wire as its declaration alone: its files
//! with their sizes and recorded footer statistics, and the rows' serialized
//! NDV sketches. The publisher rebuilds the batch's column statistics from
//! those, so a batch decoded from bytes commits exactly as one handed over in
//! process.
//!
//! Each batch commits exactly once. A stager numbers the batches of each of
//! its slices (a source partition or key range) 1, 2, ..., and the commit
//! records the batch's number as its slice's position, an
//! `AdvanceSourcePosition` counter in the dataset's log, in the same record
//! that names its files. Under the write lock, before it checks or names
//! anything, the commit reads the slice's committed position from the log: a
//! batch at or below it is already committed and adds nothing
//! ([`StagedCommit::AlreadyCommitted`]); a batch more than one past it is
//! refused until its predecessors commit ([`Error::StagedBatchOutOfOrder`]).
//! The positions are read from the log, so a publisher that takes over, or
//! restarts, knows every batch committed before it, as the
//! `cayenne-metastore-model` `publisher` family requires (its
//! `no-dedup-read` and `position-apart` controls lose or duplicate rows).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::execution::SendableRecordBatchStream;
use object_store::ObjectStoreExt;
use prost::Message;
use snafu::ensure;

use super::column_stats::ColumnStatsAccumulator;
use super::delta_encoding::WritePolicy;
use super::table::CayenneTableProvider;
use super::uncommitted_files::UncommittedFiles;
use super::{
    Error, Result, StagedAppendUnsupportedSnafu, StagedBatchOutOfOrderSnafu,
    StagedBatchRefusedSnafu,
};
use crate::metadata::RecordedFileStatistics;
use crate::metastore::object_native::ObjectNativeCatalog;

/// The bookkeeping key, before `/<dataset>`, under which a dataset's log keeps
/// each stager slice's position: the number of the slice's last committed
/// batch, one counter per slice.
const STAGED_BATCHES_KEY: &str = "spice_sys_staged_batches";

/// Which batch a [`StagedBatch`] is: its stager's slice and its number in
/// that slice, from 1. A slice's batches commit in number order, each once.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StagedBatchId {
    /// The stager's slice, unique among the dataset's stagers; not empty.
    pub slice: String,
    /// The batch's number in its slice, from 1.
    pub number: u64,
}

/// What [`CayenneTableProvider::commit_staged_files`] did with a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedCommit {
    /// The batch committed now.
    Committed {
        /// The rows it added.
        rows: u64,
    },
    /// The dataset already holds the batch: its slice's position is
    /// `position`, at or past the batch's number. Nothing was added, and the
    /// batch's files are left as they are: a resent batch names the files of
    /// the commit that holds it.
    AlreadyCommitted {
        /// The number of the slice's last committed batch.
        position: u64,
    },
}

/// A slice's position, advanced in the record that names its batch's files.
pub(crate) struct SlicePosition<'a> {
    key: String,
    slice: &'a str,
    number: i64,
}

/// One data file of a [`StagedBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedFile {
    /// The file's name in the batch's directory.
    pub name: String,
    /// The file's size in bytes, as its writer closed it.
    pub size: u64,
    /// The footer statistics its writer computed, recorded with the file so no
    /// scan reads its footer to learn them. A batch commits only when every
    /// file has them.
    pub statistics: Option<RecordedFileStatistics>,
}

/// The data files of a keyless append, written and not yet committed. Only
/// [`CayenneTableProvider::commit_staged_files`] makes its rows part of the
/// table.
pub struct StagedBatch {
    /// Which batch of which slice this is.
    pub id: StagedBatchId,
    /// The key the files are held under until they commit, unique to the batch.
    pub write_key: String,
    /// Every file of the batch, sorted by name.
    pub files: Vec<StagedFile>,
    /// The rows the files hold.
    pub rows: u64,
    /// The rows' NDV sketches, serialized as
    /// [`crate::hll::NdvSketches::serialize`] writes them; `None` when no
    /// column has one.
    pub ndv_sketches: Option<bytes::Bytes>,
    /// The stager's hold on the files, until the batch is handed off.
    hold: Option<StagedHold>,
}

impl std::fmt::Debug for StagedBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedBatch")
            .field("id", &self.id)
            .field("write_key", &self.write_key)
            .field("files", &self.files.len())
            .field("rows", &self.rows)
            .field("held", &self.hold.is_some())
            .finish_non_exhaustive()
    }
}

/// The stager's hold on a staged batch's files: while it lasts the stager's
/// orphan sweep keeps them. Dropping it ends the hold without deleting
/// anything.
struct StagedHold {
    /// The stager's uncommitted files; `None` once a commit of the stager's
    /// own table has taken the hold over.
    files: Option<Arc<UncommittedFiles>>,
    write_key: String,
}

impl StagedHold {
    /// Hand the batch to the commit of the table whose uncommitted files are
    /// `publisher`: the stager's own table keeps holding the files under the
    /// commit, which ends the hold itself; any other ends the stager's hold
    /// now.
    fn hand_to(mut self, publisher: &Arc<UncommittedFiles>) {
        if self
            .files
            .as_ref()
            .is_some_and(|files| Arc::ptr_eq(files, publisher))
        {
            self.files = None;
        }
    }
}

impl Drop for StagedHold {
    fn drop(&mut self) {
        if let Some(files) = self.files.take() {
            files.end_final_key_write(&self.write_key);
        }
    }
}

/// The format of an encoded [`StagedBatch`] this build writes and reads.
const STAGED_BATCH_FORMAT: u32 = 1;

/// A [`StagedBatch`] on the wire. Numbered fields are a contract between
/// instances of a cluster. Tag 2 once named the snapshot the batch was staged
/// into; a commit no longer depends on it, so a record that carries it still
/// decodes, and the tag is never reused. Tags 7 and 8 carry the batch's
/// [`StagedBatchId`]; a record without them decodes with no id, which a
/// commit refuses.
#[derive(Clone, PartialEq, Message)]
struct StagedBatchRecord {
    #[prost(uint32, tag = "1")]
    format: u32,
    #[prost(string, tag = "3")]
    write_key: String,
    #[prost(message, repeated, tag = "4")]
    files: Vec<StagedFileRecord>,
    #[prost(uint64, tag = "5")]
    rows: u64,
    #[prost(bytes = "bytes", optional, tag = "6")]
    ndv_sketches: Option<bytes::Bytes>,
    #[prost(string, tag = "7")]
    slice: String,
    #[prost(uint64, tag = "8")]
    number: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StagedFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(message, optional, tag = "3")]
    statistics: Option<RecordedStatisticsRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct RecordedStatisticsRecord {
    #[prost(int64, tag = "1")]
    rows: i64,
    #[prost(bytes = "bytes", tag = "2")]
    blob: bytes::Bytes,
    #[prost(uint64, tag = "3")]
    schema: u64,
}

impl StagedBatch {
    /// The batch as bytes for the publisher, which reads it back with
    /// [`Self::decode`]. Encoding hands the batch off: the stager no longer
    /// holds its files.
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let Self {
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
            hold,
        } = self;
        drop(hold);
        StagedBatchRecord {
            format: STAGED_BATCH_FORMAT,
            write_key,
            files: files
                .into_iter()
                .map(|file| StagedFileRecord {
                    name: file.name,
                    size: file.size,
                    statistics: file.statistics.map(|statistics| RecordedStatisticsRecord {
                        rows: statistics.rows,
                        blob: statistics.blob,
                        schema: statistics.schema,
                    }),
                })
                .collect(),
            rows,
            ndv_sketches,
            slice: id.slice,
            number: id.number,
        }
        .encode_to_vec()
    }

    /// Read a batch [`Self::encode`] wrote, for this instance to commit.
    ///
    /// # Errors
    ///
    /// [`Error::StagedBatchUndecodable`] for bytes that are not an encoded
    /// batch, or one of a format this build cannot read.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let record =
            StagedBatchRecord::decode(bytes).map_err(|error| Error::StagedBatchUndecodable {
                reason: format!("it is not an encoded batch: {error}"),
            })?;
        ensure!(
            record.format == STAGED_BATCH_FORMAT,
            super::StagedBatchUndecodableSnafu {
                reason: format!(
                    "it has format {}, which this version of Spice cannot read",
                    record.format
                ),
            }
        );
        Ok(Self {
            id: StagedBatchId {
                slice: record.slice,
                number: record.number,
            },
            write_key: record.write_key,
            files: record
                .files
                .into_iter()
                .map(|file| StagedFile {
                    name: file.name,
                    size: file.size,
                    statistics: file.statistics.map(|statistics| RecordedFileStatistics {
                        rows: statistics.rows,
                        blob: statistics.blob,
                        schema: statistics.schema,
                    }),
                })
                .collect(),
            rows: record.rows,
            ndv_sketches: record.ndv_sketches,
            hold: None,
        })
    }
}

impl CayenneTableProvider {
    /// Write `data` at its final keys in the table's directory, for
    /// [`Self::commit_staged_files`] to commit. Nothing is visible until then.
    ///
    /// Takes no lock and draws no sequence, so any number of batches stage at
    /// once. `target_partitions` caps the files written in parallel. `id`
    /// names the batch for its exactly-once commit.
    ///
    /// # Errors
    ///
    /// [`Error::StagedAppendUnsupported`] for a table outside the object-native
    /// location or not in a store, whose metastore cannot record a batch's
    /// position with its files, with a primary key, or with a partition
    /// column; the write's error otherwise, after the files written
    /// so far are deleted.
    pub async fn stage_append_files(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
        id: StagedBatchId,
    ) -> Result<StagedBatch> {
        self.ensure_stages_files()?;
        let write_key = Self::new_staging_snapshot_id();
        // Any snapshot's directory is the table's own (the table is flat): the
        // current one is where its appends write.
        ensure!(
            self.begin_final_key_write(&write_key, &self.get_current_snapshot_id()),
            StagedAppendUnsupportedSnafu {
                table: self.table_name(),
                reason: "it does not write its appends at their final keys",
            }
        );
        let written = self
            .write_to_snapshot(
                data,
                self.target_file_size_bytes(),
                &write_key,
                target_partitions.max(1),
                None,
                WritePolicy::DELTA,
            )
            .await;
        let (rows, _, stats) = match written {
            Ok(written) => written,
            Err(error) => {
                self.discard_staged_files(&write_key).await;
                return Err(error);
            }
        };
        // The write's observer recorded each file it closed, with its size and
        // footer statistics, under the write's key.
        let files = self
            .uncommitted_files()
            .files(&write_key)
            .into_iter()
            .map(|(name, size)| StagedFile {
                statistics: self.uncommitted_files().statistics(&name),
                name,
                size,
            })
            .collect();
        let ndv_sketches = stats.to_ndv_sketches().serialize().map(bytes::Bytes::from);
        Ok(StagedBatch {
            hold: Some(StagedHold {
                files: Some(self.uncommitted_files_shared()),
                write_key: write_key.clone(),
            }),
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
        })
    }

    /// Commit `batch`, staged by [`Self::stage_append_files`], at a sequence
    /// drawn now, in the snapshot current now, with its slice's position in
    /// the same record, unless the dataset already holds it.
    ///
    /// A batch whose number is at or below its slice's committed position is
    /// [`StagedCommit::AlreadyCommitted`]: nothing is added and nothing is
    /// deleted. A batch more than one past it is refused, its files left as
    /// they are for the stager to send it again after its predecessors.
    ///
    /// Refuses a batch whose files the store does not hold exactly as declared,
    /// that declares other files than this process wrote for it, or whose
    /// files' recorded statistics are missing, not for the table's schema or
    /// not of the batch's rows; the table's rows are then unchanged and the
    /// batch's files are deleted.
    /// The table's statistics take the batch's from its files' recorded
    /// statistics and its NDV sketches.
    ///
    /// The stager's hold on the files ends here, unless this table staged the
    /// batch: then this commit takes the hold over.
    ///
    /// # Errors
    ///
    /// [`Error::StagedAppendUnsupported`] for a table that cannot stage
    /// appends ([`Self::stage_append_files`]),
    /// [`Error::StagedBatchRefused`] for an incomplete or inconsistent batch,
    /// or one without a valid [`StagedBatchId`],
    /// [`Error::StagedBatchOutOfOrder`] for a batch whose slice predecessor
    /// has not committed, and the commit's error otherwise.
    pub async fn commit_staged_files(&self, batch: StagedBatch) -> Result<StagedCommit> {
        let StagedBatch {
            id,
            write_key,
            files,
            rows,
            ndv_sketches,
            hold,
        } = batch;
        // Until the batch is checked, a stager's hold ends whenever this
        // returns or is cancelled, leaving the files to the orphan sweep.
        self.ensure_stages_files()?;
        let number = self.staged_batch_number(&id, rows)?;
        let write_guard = super::write_lock_held::acquire_or_share(&self.write_lock_arc()).await;
        let held_write_lock = super::write_lock_held::held_guard();
        self.ensure_no_incomplete_write().await?;
        // Under the write lock, which every staged commit holds through its
        // record's commit, so no other commit of the slice lands between this
        // read and that record. Before any check that could delete the
        // batch's files: a resent batch names the files already committed.
        let position = self.staged_slice_position(&id.slice).await?;
        if number <= position {
            return Ok(StagedCommit::AlreadyCommitted { position });
        }
        ensure!(
            number == position + 1,
            StagedBatchOutOfOrderSnafu {
                table: self.table_name(),
                slice: id.slice,
                number,
                position,
            }
        );
        let stats = match self
            .hold_staged_batch(&write_key, &files, rows, ndv_sketches.as_deref())
            .await
        {
            Ok(stats) => stats,
            Err(error) => {
                drop(write_guard);
                self.discard_staged_files(&write_key).await;
                // After the discard, which finds the files of a batch this
                // table staged by the stager's hold.
                drop(hold);
                return Err(error);
            }
        };
        let mut declared: Vec<(String, u64)> = files
            .into_iter()
            .map(|file| (file.name, file.size))
            .collect();
        declared.sort_unstable();
        // This table now holds the files: from here this commit ends the hold.
        if let Some(hold) = hold {
            hold.hand_to(&self.uncommitted_files_shared());
        }
        // From here the commit runs to its end in its own task, holding the
        // write lock, even when the caller stops waiting: a commit whose
        // outcome is unknown must still read it back.
        let table = self.clone_for_write();
        let table_name = self.table_name().to_string();
        tokio::spawn(async move {
            let _write_guard = write_guard;
            let _held_write_lock = held_write_lock;
            table
                .publish_staged_files(&write_key, &declared, rows, stats, &id.slice, number)
                .await
        })
        .await
        .map_err(|source| Error::TaskPanicked {
            table: table_name,
            source,
        })?
    }

    /// Names the files of the staged batch `write_key` in the current
    /// snapshot's manifest at one new sequence, with `slice`'s position
    /// advanced to `number` in the same record, and makes its rows visible.
    /// Runs under the write lock. `declared` is the batch's `(name, size)`,
    /// sorted: the commit names the files held under `write_key`, so it
    /// refuses unless they are exactly those, rather than commit fewer rows
    /// than it reports. A batch of no rows records its position alone.
    async fn publish_staged_files(
        &self,
        write_key: &str,
        declared: &[(String, u64)],
        rows: u64,
        stats: Arc<ColumnStatsAccumulator>,
        slice: &str,
        number: u64,
    ) -> Result<StagedCommit> {
        let position = SlicePosition {
            key: self.staged_batches_key(),
            slice,
            number: i64::try_from(number).map_err(|_| {
                StagedBatchRefusedSnafu {
                    table: self.table_name(),
                    rows,
                    reason: format!("its batch number {number} is out of range"),
                }
                .build()
            })?,
        };
        if rows == 0 {
            self.uncommitted_files().end_final_key_write(write_key);
            self.native_catalog()?
                .advance_sidecar_counters(
                    &position.key,
                    &[(position.slice.to_string(), position.number)],
                )
                .await
                .map_err(|source| Error::Catalog { source })?;
            return Ok(StagedCommit::Committed { rows: 0 });
        }
        ensure!(
            self.uncommitted_files().files(write_key) == declared,
            StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows,
                reason: "its files are no longer held for its commit",
            }
        );
        let _visibility = self.visibility_lock_arc().lock_owned().await;
        let _fence = self.lock_listing_fence_write_owned().await;
        let reserved_delta = self.reserve_live_rows_delta();
        let sequence = match self.reserve_sequences_local(1).await {
            Ok(sequence) => sequence,
            Err(source) => {
                self.discard_staged_files(write_key).await;
                return Err(Error::Catalog { source });
            }
        };
        // Read under the write lock and the listing fence, so the snapshot
        // named here stays current until this commit is published: an
        // overwrite or a reload replaces it under the write lock, and a
        // compaction commits its replacement under the fence, only if no
        // append was published since it began. The batch's files are in this
        // snapshot's directory as in every other's: the table is flat.
        let current = self.get_current_snapshot_id();
        self.commit_final_key_write(
            write_key,
            &current,
            &current,
            Some(sequence),
            Some(&position),
        )
        .await?;
        self.uncommitted_files().end_final_key_write(write_key);
        self.publish_current_snapshot_files_changed_under_held_fence();
        self.mark_maintained_aggregates_stale();
        let published = reserved_delta.published(self.statistics_epoch());
        let retention = self.has_retention_delete_filters();
        self.schedule_post_write_maintenance(
            Some(stats),
            false,
            retention,
            i64::try_from(rows).unwrap_or(i64::MAX),
            published,
        );
        if retention {
            self.clear_cached_pk_keyset();
        }
        Ok(StagedCommit::Committed { rows })
    }

    /// Record `files` of `snapshot_id`'s directory in its manifest, tagged as
    /// [`Self::record_files_in_manifest`] tags them, and advance `position`'s
    /// slice to its number, in one commit: a slice's position never commits
    /// without the rows of its batch, nor the rows without the position.
    pub(crate) async fn commit_files_at_slice_position(
        &self,
        snapshot_id: &str,
        files: &[(String, u64)],
        sequence: Option<i64>,
        position: &SlicePosition<'_>,
    ) -> Result<()> {
        let rows = self
            .snapshot_file_rows(snapshot_id, files, sequence)
            .await?;
        self.native_catalog()?
            .upsert_snapshot_files_and_advance_counters(
                &rows,
                &position.key,
                &[(position.slice.to_string(), position.number)],
            )
            .await
            .map_err(|source| Error::Catalog { source })
    }

    /// The key under which the dataset's log keeps its slices' positions.
    fn staged_batches_key(&self) -> String {
        format!("{STAGED_BATCHES_KEY}/{}", self.table_name())
    }

    /// The object-native catalog that keeps the dataset's log.
    fn native_catalog(&self) -> Result<&ObjectNativeCatalog> {
        self.catalog()
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .ok_or_else(|| {
                StagedAppendUnsupportedSnafu {
                    table: self.table_name(),
                    reason: "its metastore cannot record a batch's position with its files",
                }
                .build()
            })
    }

    /// The number of the last batch of `slice` the dataset committed, `0`
    /// for none, as its log holds it.
    async fn staged_slice_position(&self, slice: &str) -> Result<u64> {
        let stored = self
            .native_catalog()?
            .sidecar_counters(&self.staged_batches_key())
            .await
            .map_err(|source| Error::Catalog { source })?
            .into_iter()
            .find_map(|(name, position)| (name == slice).then_some(position))
            .unwrap_or(0);
        // A slice's position is a batch number, which is never negative.
        Ok(u64::try_from(stored).unwrap_or(0))
    }

    /// `id`'s number, once `id` names a slice and a number this dataset can
    /// record as its position.
    fn staged_batch_number(&self, id: &StagedBatchId, rows: u64) -> Result<u64> {
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table: self.table_name(),
                rows,
                reason,
            }
            .build()
        };
        if id.slice.is_empty() {
            return Err(refused("it names no slice".to_string()));
        }
        if id.number == 0 || i64::try_from(id.number).is_err() {
            return Err(refused(format!(
                "its batch number {} is not between 1 and {}",
                id.number,
                i64::MAX
            )));
        }
        Ok(id.number)
    }

    /// Deletes the files of the staged batch `write_key` that never committed.
    async fn discard_staged_files(&self, write_key: &str) {
        if let Err(error) = self.clear_staging_snapshot_dir(write_key).await {
            tracing::debug!(
                table = self.table_name(),
                %error,
                "Failed to delete the files of a staged batch that did not commit; the orphan sweep reclaims them"
            );
        }
    }

    /// Refuse a table whose appends cannot be staged on one instance and
    /// committed on another: only a keyless table in the object-native
    /// location names its files from its writers' declarations, and only a
    /// keyless append needs no validation against the table's rows.
    fn ensure_stages_files(&self) -> Result<()> {
        let table = self.table_name();
        ensure!(
            self.data_in_object_native_location(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "its data is not in the object-native location",
            }
        );
        ensure!(
            self.metadata().primary_key.is_empty(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "it has a primary key, so each append is checked against its rows",
            }
        );
        ensure!(
            self.metadata().partition_column.is_none(),
            StagedAppendUnsupportedSnafu {
                table,
                reason: "it has a partition column",
            }
        );
        self.native_catalog()?;
        Ok(())
    }

    /// Hold `files`, declared for the batch `write_key`, as this process's
    /// uncommitted files, once they are exactly the batch's files this process
    /// holds and exactly what the store holds under their names, and carry
    /// statistics for the table's schema that account for `rows`. Returns the
    /// batch's column statistics, rebuilt from its files' and `ndv_sketches`.
    async fn hold_staged_batch(
        &self,
        write_key: &str,
        files: &[StagedFile],
        rows: u64,
        ndv_sketches: Option<&[u8]>,
    ) -> Result<Arc<ColumnStatsAccumulator>> {
        let table = self.table_name();
        let refused = |reason: String| {
            StagedBatchRefusedSnafu {
                table,
                rows,
                reason,
            }
            .build()
        };
        let declared: BTreeMap<&str, u64> = files
            .iter()
            .map(|file| (file.name.as_str(), file.size))
            .collect();
        if declared.len() != files.len() {
            return Err(refused("it declares a file twice".to_string()));
        }
        if (rows == 0) != files.is_empty() {
            return Err(refused(format!(
                "it declares {} file(s) for {rows} row(s)",
                files.len()
            )));
        }
        let uncommitted = self.uncommitted_files();
        // Staged in this process: the files its write closed are the batch.
        if uncommitted.final_key_directory(write_key).is_some() {
            let held = uncommitted.files(write_key);
            if held.len() != declared.len()
                || held
                    .iter()
                    .any(|(name, size)| declared.get(name.as_str()) != Some(size))
            {
                return Err(refused(
                    "its declared files differ from the files written for it".to_string(),
                ));
            }
        } else {
            // Staged elsewhere: from now on this process holds its files, in
            // the table's directory.
            uncommitted.begin_final_key_write(write_key, &self.get_current_snapshot_id(), None);
            for file in files {
                uncommitted.note(write_key, &file.name, file.size, file.statistics.clone());
            }
        }
        let mut recorded = Vec::with_capacity(files.len());
        for file in files {
            let Some(statistics) = &file.statistics else {
                return Err(refused(format!(
                    "its file '{}' carries no statistics",
                    file.name
                )));
            };
            recorded.push(statistics);
        }
        let declared_rows = recorded.iter().fold(0_i64, |total, statistics| {
            total.saturating_add(statistics.rows)
        });
        if u64::try_from(declared_rows).ok() != Some(rows) {
            return Err(refused(format!(
                "its files hold {declared_rows} row(s), not the {rows} it declares"
            )));
        }
        let Some(stats) = ColumnStatsAccumulator::from_recorded_files(
            &self.table_schema(),
            recorded,
            ndv_sketches,
        ) else {
            return Err(refused(
                "its files' statistics are not for the dataset's current schema".to_string(),
            ));
        };
        for (name, size) in declared {
            match self.staged_file_size(name).await? {
                Some(stored) if stored == size => {}
                Some(stored) => {
                    return Err(refused(format!(
                        "its file '{name}' is {stored} bytes in storage, not the {size} declared"
                    )));
                }
                None => {
                    return Err(refused(format!("its file '{name}' is not in storage")));
                }
            }
        }
        Ok(Arc::new(stats))
    }

    /// The size of the data file `name` in storage, or `None` when there is
    /// no such file.
    async fn staged_file_size(&self, name: &str) -> Result<Option<u64>> {
        let directory = self.get_current_snapshot_id();
        let Some(prefix) = self.data_files_prefix(&directory)? else {
            let path = self.snapshot_dir_path_for(&directory).join(name);
            return match tokio::fs::metadata(&path).await {
                Ok(metadata) => Ok(Some(metadata.len())),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(source) => Err(Error::IoError { source }),
            };
        };
        let config = self.require_object_store()?;
        match config.store.head(&crate::object_child(&prefix, name)).await {
            Ok(meta) => Ok(Some(meta.size)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(source) => Err(Error::ObjectStore {
                operation: "read the size of a staged data file",
                table: self.table_name().to_string(),
                source,
            }),
        }
    }
}
