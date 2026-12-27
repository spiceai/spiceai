// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Spice.ai OSS Authors

//! Reports where each written batch lands, so a caller can build a row-address
//! index during the write instead of reading the finished files back.

use std::fmt::Debug;

use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::RecordBatch;
use object_store::path::Path;
use vortex::file::Footer;

/// Observes the placement of every batch a Vortex write emits.
///
/// The writer knows which file a batch is appended to and how many rows precede
/// it there; without this hook that pairing is discarded and a caller that needs
/// row addresses has to re-derive it by scanning the finished files.
///
/// # Position contract
///
/// `first_row_position` is the file-local physical position of the batch's first
/// row, counted from zero over the rows written to `file_path`. It is exact for
/// the whole batch because a batch is appended whole and never straddles two
/// files: the writer rolls to a new file only after the current batch has been
/// handed to the active writer.
///
/// These are the same positions a full unfiltered scan of the finished file
/// yields in order, which is what makes them usable as
/// `Selection::IncludeByIndex` inputs. That equivalence rests on the writer
/// appending batches in arrival order, so a caller that treats the positions as
/// authoritative should verify a sample against the written file rather than
/// trust the invariant silently.
///
/// Called from the shard writer task, so implementations must be cheap and must
/// tolerate concurrent calls from every shard.
pub trait VortexWriteObserver: Debug + Send + Sync + 'static {
    /// A batch of `batch.num_rows()` rows is being appended to `file_path`,
    /// occupying positions `first_row_position .. first_row_position + num_rows`.
    fn batch_written(&self, file_path: &Path, first_row_position: u64, batch: &RecordBatch);

    /// `file_path` is complete: the write closed it at `size` bytes with
    /// `footer`. Called once per file the write produced, after the last batch
    /// it holds and before the write returns, so a caller can name exactly the
    /// files it wrote, and describe them, without listing or reading them.
    ///
    /// `partition` is the partition key every row of the file has, one value per
    /// key expression, when the write splits its rows by partition key; `None`
    /// otherwise, when a file may hold rows of any key, and for a file whose key
    /// is too large to report ([`crate::MAX_REPORTED_PARTITION_KEY_BYTES`]).
    ///
    /// `digest` is the XXH3-128 digest of the file's `size` bytes
    /// (`hash_index::hash_key_128` of them), hashed as the writer handed them
    /// to the store, or `None` when the writer cannot vouch for it.
    /// The store's `ETag` identifies the published bytes without a separate lookup.
    fn file_written(
        &self,
        file_path: &Path,
        size: u64,
        footer: &Footer,
        partition: Option<&[ScalarValue]>,
        digest: Option<u128>,
        e_tag: Option<&str>,
    );

    /// `file_path` is encoded and staged with `footer`, before the write publishes its
    /// files. [`Self::file_written`] is called for every file only once the whole write
    /// is done, so an observer that holds per-file state while a file is written can
    /// finish or release that state here, file by file. Called at most once per file, on
    /// the file's writer task; not called for a file the write abandons.
    fn file_staged(&self, _file_path: &Path, _footer: &Footer) {}
}
