// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use super::sorted_file::FileRowOrder;
use super::sorted_file::RowOrderChecker;
use super::write_observer::VortexWriteObserver;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::Array;
use datafusion_common::arrow::array::ArrayRef as ArrowArrayRef;
use datafusion_common::arrow::array::RecordBatch;
use datafusion_common::arrow::array::RecordBatchOptions;
use datafusion_common::arrow::array::UInt32Array;
use datafusion_common::arrow::compute::SortColumn;
use datafusion_common::arrow::compute::SortOptions;
use datafusion_common::arrow::compute::concat;
use datafusion_common::arrow::compute::interleave_record_batch;
use datafusion_common::arrow::compute::kernels::cmp::gt;
use datafusion_common::arrow::compute::lexsort_to_indices;
use datafusion_common::arrow::compute::sort_to_indices;
use datafusion_common::arrow::compute::take;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::arrow::datatypes::i256;
use datafusion_common::arrow::row::OwnedRow;
use datafusion_common::arrow::row::Row;
use datafusion_common::arrow::row::RowConverter;
use datafusion_common::arrow::row::SortField;
use datafusion_common::exec_datafusion_err;
use datafusion_common::utils::memory::get_record_batch_memory_size;
use datafusion_common_runtime::{JoinSet, SpawnedTask};
use datafusion_datasource::ListingTableUrl;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::sink::DataSink;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::get_writer_schema;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::MemoryConsumer;
use datafusion_execution::memory_pool::MemoryPool;
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_plan::DisplayAs;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::metrics::MetricsSet;
use datafusion_physical_plan::metrics::Time;
use datafusion_physical_plan::repartition::BatchPartitioner;
use futures::FutureExt;
use futures::SinkExt;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::Error as ObjectStoreError;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use tokio::task::JoinHandle;
use uuid::Uuid;
use vortex::aggregates::stat_aggregate_fn;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::error::vortex_err;
use vortex::expr::stats::Stat;
use vortex::file::VortexWriteOptions;
use vortex::file::WriteOptionsSessionExt;
use vortex::file::WriteSummary;
use vortex::io::VortexWrite;
use vortex::layout::LayoutStrategy;
use vortex::session::VortexSession;
use vortex_utils::aliases::hash_set::HashSet;

use crate::persistent::cache::CachedVortexMetadata;
use crate::persistent::cache::cache_footer;
use crate::persistent::cache::synthetic_object_meta;
use crate::persistent::encode_lease::EncodeLease;
use crate::persistent::encode_lease::ShardEncoding;
use crate::persistent::encode_lease::ShardsEncoding;
use crate::persistent::upload::FileUpload;
use crate::persistent::upload::StagedObjectWrite;
use crate::persistent::upload::StagingBudget;

/// Encoders a write split by partition key ([`ShardSpec::Partitioned`]) takes
/// beyond the files it starts with: one for each key file it opens past them.
///
/// A write splits its rows into one file per key, so the files it keeps open
/// at once decide how many keys encode and upload side by side, not how many
/// files it writes. A write that meets more keys than it has encoders for
/// takes another for each when one is free, and holds it while it has files to
/// encode, so a write of few keys holds few encoders.
///
/// Every file writer of the write holds the value it takes encoders from until
/// the writer stops, so what that value holds for the write, such as the
/// encoders the write was granted, outlasts both the write and every writer it
/// pays for. The write holds them until it ends, whether it publishes its files
/// or aborts them, so the writes publishing or cleaning up at once, and the
/// staged bytes they hold, stay within the budget.
pub trait PartitionEncoders: Send + Sync + std::fmt::Debug {
    /// One more encoder, held until the value returned is dropped, or `None`
    /// when none is free now. Never waits: the write asking holds encoders
    /// already, and a write that waits for more while holding some could wait
    /// on a write that waits for its.
    fn try_take(&self) -> Option<Box<dyn std::any::Any + Send>>;
}

/// How [`VortexSink`] fans a single input stream into N concurrent file writers.
///
/// `Single` reproduces the historical one-writer-per-statement behavior. The
/// parallel variants spawn one [`ActiveFileWriter`] per shard so Vortex column
/// compression runs concurrently across cores within a single write. The input
/// stream is always a single (coalesced) partition — `DataSinkExec` requires
/// `SinglePartition` — so the fan-out is performed here, in the sink.
#[derive(Debug, Clone)]
pub(super) enum ShardSpec {
    /// One writer; byte-for-byte identical to the pre-sharding behavior.
    Single,
    /// `n` writers, batches distributed round-robin (parallel encode, no clustering).
    RoundRobin(usize),
    /// `n` writers, rows RANGE-partitioned by `expr` on `bounds` (parallel
    /// encode + range-clustered files).
    ///
    /// `bounds` holds the `n - 1` ascending split points: a row goes to shard
    /// `i` when its key is greater than exactly `i` of them. Each output file
    /// therefore covers a disjoint, contiguous slice of the key domain, so its
    /// min/max zone maps stay narrow and a predicate on that key prunes — where
    /// `Hash` and `RoundRobin` both scatter, giving every file a range that
    /// spans the whole write.
    ///
    /// Like `Hash`, this splits every batch row-wise, so all `n` encoders are
    /// fed from the first batch onward. That is the property that makes it
    /// usable: routing whole batches to one shard at a time would idle the other
    /// encoders, because the sink's shard and file channels are depth-1 and the
    /// demux cannot run ahead of the encoder it is currently feeding.
    ///
    /// `run_sort_bytes` additionally orders each shard's rows by `expr` and then
    /// the rest of `hash_exprs` in runs of at most that many uncompressed bytes
    /// before they are encoded. A range file then carries a handful of sorted
    /// runs instead of arrival order, so the zone maps INSIDE it are narrow too
    /// and an equality on the key reads about one zone per run — at a memory
    /// cost of one run per shard, rather than the whole write a global sort
    /// would buffer. Sorting on the whole key, not `expr` alone, is what keeps
    /// the zones narrow on every key column: rows that share a value of `expr`
    /// (all of them, in a range that holds one value of a low-cardinality key)
    /// would otherwise stay in arrival order, and a lookup that pins the rest of
    /// a composite key would read every zone of that value. The runs are charged
    /// to the task's memory pool and cut short when it refuses (see
    /// [`RunSorter`]), so the sort never takes memory the pool does not have.
    ///
    /// `hash_fallback` marks bounds estimated from a sample that may not describe
    /// the rows still to come. If one shard then receives far more than its share
    /// (see [`RangeImbalanceGuard`]), the rest of the write hashes `hash_exprs`
    /// instead, so one encoder is not left with the remainder of the write.
    /// `hash_exprs` is the full shard key: a single-column key is `[expr]`; a
    /// composite key that range-routed on its leading column keeps every column
    /// so the fallback can rebalance when the unsampled remainder is one value
    /// of `expr`. The guard checks at most every
    /// `RangeImbalanceGuard::SLICE_ROWS` rows, slicing larger batches, so it can
    /// act inside a batch as well as between batches.
    Range {
        expr: PhysicalExprRef,
        hash_exprs: Vec<PhysicalExprRef>,
        bounds: Vec<ScalarValue>,
        partitions: usize,
        run_sort_bytes: Option<u64>,
        hash_fallback: bool,
    },
    /// `n` writers, rows hash-partitioned by `exprs` (parallel encode + key-clustered files).
    ///
    /// A hash split gives every file the whole key domain, so file statistics
    /// cannot prune an equality on the key. `run_sort_bytes` orders each
    /// shard's rows by the key expressions, leading one first, in runs of at
    /// most that many uncompressed bytes, exactly as for [`ShardSpec::Range`],
    /// so the zone maps inside each file are narrow and an equality on the key
    /// reads about one zone per run of every file instead of every zone.
    Hash {
        exprs: Vec<PhysicalExprRef>,
        partitions: usize,
        run_sort_bytes: Option<u64>,
    },
    /// One file per distinct value of the partition key `exprs`: every file the
    /// write produces holds rows of exactly one key, and reports that key to the
    /// observer, so a reader can skip a file from its key alone.
    ///
    /// Each key has its own encoder task, so a write that spans several keys
    /// encodes them concurrently; rows of one key are encoded by one task. At
    /// most `max_open_files` files are open or finishing at once, which bounds
    /// the encode and upload buffers a write holds. A key that arrives when they
    /// all are takes one more encoder from `encoders` for its file, when one is
    /// free, up to `max_encoders` files in all. Otherwise its rows are held in
    /// memory, up to `max_buffered_bytes` and while the write's memory pool
    /// grants them; past that the largest held key gets a file, closing the
    /// least recently written one first. A write whose batches interleave more
    /// keys than it keeps open so writes each key in pieces of about
    /// `2 * max_buffered_bytes / keys` held at once, never in a file per key per
    /// batch, and never mixes keys in a file.
    Partitioned {
        exprs: Vec<PhysicalExprRef>,
        max_open_files: usize,
        max_encoders: usize,
        encoders: Option<Arc<dyn PartitionEncoders>>,
        max_buffered_bytes: usize,
    },
}

impl ShardSpec {
    /// Number of output shards (concurrent writers) this spec requests.
    #[must_use]
    fn partitions(&self) -> usize {
        match self {
            ShardSpec::Single | ShardSpec::Partitioned { .. } => 1,
            ShardSpec::RoundRobin(n) => *n,
            ShardSpec::Range { partitions, .. } | ShardSpec::Hash { partitions, .. } => *partitions,
        }
    }

    /// Build the router that assigns each input batch to one of `num_shards`
    /// shards according to this spec.
    fn router(&self, num_shards: usize) -> DFResult<ShardRouter> {
        let timer = Time::default();
        match self {
            ShardSpec::Hash { exprs, .. } => Ok(ShardRouter::Partitioned(
                BatchPartitioner::new_hash_partitioner(exprs.clone(), num_shards, timer)?,
            )),
            ShardSpec::Range { expr, bounds, .. } => Ok(ShardRouter::Range {
                expr: Arc::clone(expr),
                // More bounds than the shard count would address a shard that
                // does not exist; the extras are dropped rather than folded, so
                // the retained split points stay the ascending prefix.
                bounds: bounds
                    .iter()
                    .take(num_shards.saturating_sub(1))
                    .cloned()
                    .collect(),
            }),
            ShardSpec::Single | ShardSpec::RoundRobin(_) => Ok(ShardRouter::Partitioned(
                BatchPartitioner::new_round_robin_partitioner(num_shards, timer, 0, 1),
            )),
            ShardSpec::Partitioned { .. } => Err(exec_datafusion_err!(
                "A partitioned Vortex write routes rows by partition key, not by shard"
            )),
        }
    }
}

/// Watches a range split whose bounds were estimated from a sample
/// ([`ShardSpec::Range`] with `hash_fallback`), and reports when one shard has
/// received far more than its share of the rows routed so far — the sign that
/// the sample did not describe the rows that followed it.
///
/// "Far more" is more than twice a fair share (half the rows at four shards),
/// capped at three quarters so a two-shard split can trip it too. Nothing is
/// judged before [`Self::MIN_ROWS`] rows, which keeps a batch or two of
/// clustered keys from tripping it.
struct RangeImbalanceGuard {
    hash_exprs: Vec<PhysicalExprRef>,
    rows: Vec<u64>,
    total: u64,
}

impl RangeImbalanceGuard {
    const MIN_ROWS: u64 = 262_144;

    /// Most rows routed between two checks while the guard is armed. A larger
    /// batch is routed in zero-copy slices of this many rows, so a batch holding
    /// most of the input cannot be placed whole by the estimated bounds before
    /// the guard has seen any of it.
    const SLICE_ROWS: usize = 65_536;

    fn new(hash_exprs: Vec<PhysicalExprRef>, shards: usize) -> Self {
        Self {
            hash_exprs,
            rows: vec![0; shards],
            total: 0,
        }
    }

    fn record(&mut self, shard: usize, rows: usize) {
        let rows = u64::try_from(rows).unwrap_or(u64::MAX);
        if let Some(slot) = self.rows.get_mut(shard) {
            *slot = slot.saturating_add(rows);
        }
        self.total = self.total.saturating_add(rows);
    }

    fn is_imbalanced(&self) -> bool {
        let shards = u64::try_from(self.rows.len()).unwrap_or(u64::MAX);
        if shards < 2 || self.total < Self::MIN_ROWS {
            return false;
        }
        let busiest = self.rows.iter().copied().max().unwrap_or(0);
        // busiest / total > min(2 / shards, 3 / 4)
        busiest.saturating_mul(shards).saturating_mul(4)
            > self.total.saturating_mul(shards.saturating_mul(3).min(8))
    }
}

/// Assigns input batches to shard writers.
///
/// Split out from [`ShardSpec`] because the contiguous-run policy is stateful
/// (it tracks how much has been routed to the current shard) and whole-batch,
/// which `BatchPartitioner` cannot express — its round-robin advances on every
/// batch.
enum ShardRouter {
    /// Delegate to `DataFusion`'s partitioner: round-robin over whole batches,
    /// or a row-wise hash split on the key expressions.
    Partitioned(BatchPartitioner),
    /// Split each batch row-wise on ascending range bounds.
    Range {
        expr: PhysicalExprRef,
        bounds: Vec<ScalarValue>,
    },
}

impl ShardRouter {
    /// Append this batch's `(shard, batch)` assignments to `routed`.
    ///
    /// Collected rather than sent directly because `BatchPartitioner::partition`
    /// invokes its closure synchronously, so the sends must be awaited after it
    /// returns.
    fn route(
        &mut self,
        batch: RecordBatch,
        routed: &mut Vec<(usize, RecordBatch)>,
    ) -> DFResult<()> {
        match self {
            ShardRouter::Partitioned(partitioner) => partitioner.partition(batch, |idx, sub| {
                routed.push((idx, sub));
                Ok(())
            }),
            ShardRouter::Range { expr, bounds } => range_partition(batch, expr, bounds, routed),
        }
    }
}

/// Split `batch` row-wise onto `bounds.len() + 1` shards, appending each
/// non-empty shard's rows to `routed`.
///
/// A row lands on shard `i` when its key is greater than exactly `i` of the
/// ascending `bounds`, so shard `i` owns `(bounds[i-1], bounds[i]]` and the
/// shards tile the key domain in order. NULLs compare false against every bound
/// and therefore land on shard 0, which keeps them together rather than
/// scattered — the same place a `NULLS FIRST` ordering would put them.
///
/// The bucket index is built with one vectorized comparison per bound rather
/// than a per-row search, so the cost is `O(bounds * rows)` of SIMD work on a
/// contiguous array instead of a branch-heavy scan.
fn range_partition(
    batch: RecordBatch,
    expr: &PhysicalExprRef,
    bounds: &[ScalarValue],
    routed: &mut Vec<(usize, RecordBatch)>,
) -> DFResult<()> {
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(());
    }
    if bounds.is_empty() {
        routed.push((0, batch));
        return Ok(());
    }

    let key = expr.evaluate(&batch)?.into_array(rows)?;
    let mut bucket = vec![0_u32; rows];
    for bound in bounds {
        // The comparison kernel needs both sides in one type; bounds read off an
        // earlier snapshot can carry a sibling string or binary representation.
        let scalar = if bound.data_type() == *key.data_type() {
            bound.to_scalar()?
        } else {
            bound.cast_to(key.data_type())?.to_scalar()?
        };
        let greater = gt(&key, &scalar)?;
        for (index, slot) in bucket.iter_mut().enumerate() {
            // `value()` is only defined where the comparison produced a
            // non-NULL result; a NULL key advances no bucket, so it stays on 0.
            if greater.is_valid(index) && greater.value(index) {
                *slot += 1;
            }
        }
    }

    let shards = bounds.len() + 1;
    let mut per_shard: Vec<Vec<u32>> = vec![Vec::new(); shards];
    for (index, &shard) in bucket.iter().enumerate() {
        let Ok(index) = u32::try_from(index) else {
            return Err(exec_datafusion_err!(
                "Vortex range sharding cannot address a batch of {rows} rows"
            ));
        };
        // `bucket` counts how many bounds the key exceeded, which is at most
        // `bounds.len()`, so the index is in range by construction.
        per_shard[shard as usize].push(index);
    }

    for (shard, indices) in per_shard.into_iter().enumerate() {
        if indices.is_empty() {
            continue;
        }
        // The whole batch belongs to one shard — forward it untouched rather
        // than paying a full `take`, which is the steady state for a stream
        // already clustered on the key.
        if indices.len() == rows {
            routed.push((shard, batch));
            return Ok(());
        }
        let indices = UInt32Array::from(indices);
        let columns = batch
            .columns()
            .iter()
            .map(|column| take(column.as_ref(), &indices, None))
            .collect::<Result<Vec<_>, _>>()?;
        routed.push((
            shard,
            RecordBatch::try_new(batch.schema(), columns).map_err(|e| {
                exec_datafusion_err!("Vortex range sharding failed to build a shard batch: {e}")
            })?,
        ));
    }
    Ok(())
}

struct WriteOutputOptions<'a> {
    base_output_path: &'a ListingTableUrl,
    target_file_size: Option<u64>,
    extension: &'a str,
    write_id: &'a str,
    partition_column_names: &'a [String],
    keep_partition_by_columns: bool,
    shard_spec: &'a ShardSpec,
    /// Charged for the rows a range shard buffers to sort.
    memory_pool: &'a Arc<dyn MemoryPool>,
    write_observer: Option<&'a Arc<dyn VortexWriteObserver>>,
    /// Released once every shard has encoded its last file (see
    /// [`EncodeLease`]).
    encode_lease: Option<&'a EncodeLease>,
}

/// Length of the Vortex file header magic written before any data segment.
const VORTEX_MAGIC_BYTES_LEN: u64 = 4;

/// Below this target size, Vortex's internal block buffering may hold the
/// entire file until EOF without flushing a segment, so an uncalibrated first
/// file falls back to the uncompressed byte estimate until a segment flushes.
const SMALL_TARGET_UNCOMPRESSED_FALLBACK_BYTES: u64 = 4 * 1024 * 1024;

/// Maximum uncompressed-to-target multiplier tolerated on an uncalibrated first
/// file before forcing rotation, bounding in-flight memory if object-store
/// uploads stall behind the encoder.
const MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER: u64 = 8;

#[derive(Clone, Copy)]
struct CompressionEstimate {
    prev_compressed_bytes: u64,
    prev_uncompressed_bytes: u64,
    learned: bool,
}

impl CompressionEstimate {
    fn identity() -> Self {
        Self {
            prev_compressed_bytes: 1,
            prev_uncompressed_bytes: 1,
            learned: false,
        }
    }

    fn from_file_sizes(compressed_bytes: u64, uncompressed_bytes: u64) -> DFResult<Self> {
        if uncompressed_bytes == 0 {
            return Err(exec_datafusion_err!(
                "Cannot derive compression estimate from zero uncompressed bytes"
            ));
        }

        Ok(Self {
            prev_compressed_bytes: compressed_bytes,
            prev_uncompressed_bytes: uncompressed_bytes,
            learned: true,
        })
    }

    fn estimate_compressed_size(self, uncompressed_bytes: u64) -> DFResult<u64> {
        if self.prev_uncompressed_bytes == 0 {
            return Err(exec_datafusion_err!(
                "Compression estimate denominator must be non-zero"
            ));
        }

        let estimated = u128::from(uncompressed_bytes)
            .checked_mul(u128::from(self.prev_compressed_bytes))
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Compressed size estimate overflow for {} * {}",
                    uncompressed_bytes,
                    self.prev_compressed_bytes
                )
            })?
            / u128::from(self.prev_uncompressed_bytes);

        u64::try_from(estimated).map_err(|_| {
            exec_datafusion_err!("Compressed size estimate does not fit in u64: {estimated}")
        })
    }

    /// Whether the active file has reached `target` compressed bytes.
    ///
    /// Combines live compressed bytes (`bytes_written + buffered_bytes`) with
    /// the learned compression ratio once a prior file has finished. On the
    /// uncalibrated first file, once Vortex accounts for compressed bytes past
    /// the 4-byte file header, live compressed bytes govern rotation so
    /// compressible inputs do not rotate prematurely at 1:1 raw Arrow bytes,
    /// bounded by a `MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER * target` raw-byte
    /// backstop.
    fn should_rotate(
        self,
        observed_compressed_bytes: u64,
        uncompressed_bytes_in_file: u64,
        target: u64,
    ) -> DFResult<bool> {
        if observed_compressed_bytes >= target {
            return Ok(true);
        }
        if self.learned {
            return Ok(self.estimate_compressed_size(uncompressed_bytes_in_file)? >= target);
        }
        if uncompressed_bytes_in_file
            >= target.saturating_mul(MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER)
        {
            return Ok(true);
        }
        if observed_compressed_bytes > VORTEX_MAGIC_BYTES_LEN {
            return Ok(false);
        }
        Ok(target < SMALL_TARGET_UNCOMPRESSED_FALLBACK_BYTES
            && uncompressed_bytes_in_file >= target)
    }
}

struct ActiveFileWriter {
    path: Path,
    sender: futures::channel::mpsc::Sender<RecordBatch>,
    backpressure: vortex::io::Backpressure,
    task: JoinHandle<DFResult<StagedFile>>,
    /// Fires once the file is encoded, before its last upload step; dropped
    /// unfired when the task ends without encoding it.
    encoded: futures::channel::oneshot::Receiver<()>,
}

impl ActiveFileWriter {
    fn observed_compressed_bytes(&self) -> u64 {
        self.backpressure
            .written_bytes()
            .saturating_add(self.backpressure.buffered_bytes())
    }

    fn rotation_bytes(&self, input_bytes: u64) -> u64 {
        // A segment stays buffered until its last buffer is written. During that handoff,
        // don't estimate more than the input unless the output itself has already exceeded it.
        self.observed_compressed_bytes()
            .min(input_bytes)
            .max(self.backpressure.written_bytes())
    }
}

/// A fully written, staged output file that is not yet visible at `path`.
struct StagedFile {
    path: Path,
    summary: WriteSummary,
    write: StagedObjectWrite,
    /// The XXH3-128 digest of the file's bytes, hashed as they were written.
    digest: Option<u128>,
}

/// A failed upload of a Vortex file. It keeps the store's error as its source,
/// so the refresh can tell a store that throttled or dropped the connection,
/// which a later attempt gets past, from one that refused the request.
#[derive(Debug)]
struct UploadError {
    action: &'static str,
    path: Path,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl std::fmt::Display for UploadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Failed to {} '{}': {}",
            self.action, self.path, self.source
        )
    }
}

impl std::error::Error for UploadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

fn upload_error(
    action: &'static str,
    path: &Path,
    source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::External(Box::new(UploadError {
        action,
        path: path.clone(),
        source: source.into(),
    }))
}

/// Abort every staged upload so a failed write publishes nothing, at most
/// [`PUBLISH_CONCURRENCY`] at once.
async fn abort_staged_files(files: Vec<StagedFile>) {
    futures::stream::iter(files)
        .for_each_concurrent(PUBLISH_CONCURRENCY, |file| async move {
            if let Err(e) = file.write.abort().await {
                tracing::warn!(path = %file.path, error = %e, "Failed to abort a staged Vortex sink upload");
            }
        })
        .await;
}

/// Uploads published at once when a write commits.
const PUBLISH_CONCURRENCY: usize = 16;

/// Publish every staged file once the whole write has succeeded.
///
/// Object stores have no multi-object commit, so if one file fails to publish
/// after a sibling already did, the published siblings are deleted and the
/// first error is returned.
///
/// `destination` is the exact path of a single-file write, which may already
/// hold an object and which size-based rolling can give numbered siblings
/// (`out.vortex`, `out_00001.vortex`, ...). It is published only after every
/// sibling did, so a failed sibling aborts it rather than deleting it, and the
/// object it would have replaced stays intact.
///
/// A single-file write's numbered siblings are not unique to the write either:
/// an earlier write to the same destination can have left `out_00001.vortex`
/// in place. So with a `destination`, a sibling whose publish fails is not
/// deleted (`clean_failed` false), and the object it would have replaced stays
/// intact too. Only a write-unique path (`{write_id}_{index}`) is cleaned
/// after a failed publish.
async fn publish_staged_files(
    object_store: &Arc<dyn ObjectStore>,
    files: Vec<StagedFile>,
    destination: Option<&Path>,
) -> DFResult<Vec<WrittenFile>> {
    let (last, files): (Vec<StagedFile>, Vec<StagedFile>) = files
        .into_iter()
        .partition(|file| destination.is_some_and(|destination| &file.path == destination));
    // Paths of a single-file write may hold objects from an earlier write.
    let clean_failed = destination.is_none();
    let mut published = match publish_concurrently(object_store, files, clean_failed).await {
        Ok(published) => published,
        Err(err) => {
            abort_staged_files(last).await;
            return Err(err);
        }
    };
    if last.is_empty() {
        return Ok(published);
    }
    match publish_concurrently(object_store, last, false).await {
        Ok(destination) => {
            published.extend(destination);
            Ok(published)
        }
        Err(err) => {
            delete_published(object_store, published).await;
            Err(err)
        }
    }
}

/// Delete files a write published before a sibling failed to.
async fn delete_published(object_store: &Arc<dyn ObjectStore>, published: Vec<WrittenFile>) {
    for WrittenFile { path, .. } in published {
        match object_store.delete(&path).await {
            Ok(()) | Err(ObjectStoreError::NotFound { .. }) => {}
            Err(e) => {
                tracing::warn!(path = %path, error = %e, "Failed to delete a published Vortex file after a sibling failed to publish");
            }
        }
    }
}

/// Publish `files` concurrently; if any fails, delete the ones that were
/// published and return the first error.
///
/// A `complete` or PUT can make its object visible and still return an error,
/// so with `clean_failed` the paths whose publish failed are deleted too. That
/// is right only for paths unique to this write: the exact destination of a
/// single-file write and its numbered siblings are published with
/// `clean_failed` false, because deleting one could remove the object a failed
/// overwrite left in place.
async fn publish_concurrently(
    object_store: &Arc<dyn ObjectStore>,
    files: Vec<StagedFile>,
    clean_failed: bool,
) -> DFResult<Vec<WrittenFile>> {
    let results: Vec<_> = futures::stream::iter(files.into_iter().map(|file| async move {
        let StagedFile {
            path,
            summary,
            write,
            digest,
        } = file;
        let result = write.publish().await;
        (path, summary, digest, result)
    }))
    .buffer_unordered(PUBLISH_CONCURRENCY)
    .collect()
    .await;

    let mut published = Vec::with_capacity(results.len());
    let mut failed = Vec::new();
    let mut first_err = None;
    for (path, summary, digest, result) in results {
        let mut file = WrittenFile {
            path,
            summary,
            partition: None,
            digest,
            e_tag: None,
        };
        match result {
            Ok(e_tag) => {
                file.e_tag = e_tag;
                published.push(file);
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(upload_error("publish Vortex file", &file.path, e));
                }
                if clean_failed {
                    failed.push(file);
                }
            }
        }
    }

    if let Some(err) = first_err {
        published.extend(failed);
        delete_published(object_store, published).await;
        return Err(err);
    }

    Ok(published)
}

/// What each Vortex file of a write is written with.
#[derive(Clone)]
pub(super) struct FileWriterConfig {
    pub(super) expected_etags: bool,
    /// Converts batches to Vortex arrays and drives the writer.
    pub(super) session: VortexSession,
    /// Replaces the writer's default layout strategy when set.
    pub(super) strategy: Option<Arc<dyn LayoutStrategy>>,
    /// How each file reaches the object store.
    pub(super) upload: FileUpload,
    /// The memory the staged small files of this write may hold until it
    /// publishes them.
    pub(super) staging_budget: StagingBudget,
    /// When set, every file of the write must hold its rows in this order: the
    /// writer checks each row and fails the write on one out of order, and
    /// records the order in the file's footer (see [`super::sorted_file`]).
    pub(super) sorted: Option<Arc<dyn FileRowOrder>>,
}

impl FileWriterConfig {
    /// The options every file is written with.
    ///
    /// Each column records its default file statistics plus `Sum`, which Vortex leaves out by
    /// default and Cayenne answers whole-table `SUM` and `AVG` from. A chunk whose sum overflows
    /// leaves the file sum absent rather than wrong.
    fn write_options(&self) -> VortexWriteOptions {
        let options = self
            .session
            .write_options()
            .with_additional_file_statistics(stat_aggregate_fn(Stat::Sum).into_iter().collect());
        let options = match &self.strategy {
            Some(strategy) => options.with_strategy(Arc::clone(strategy)),
            None => options,
        };
        match &self.sorted {
            Some(order) => options.with_metadata_segment(
                order.metadata_key(),
                ByteBuffer::from(order.describe().into_bytes()),
            ),
            None => options,
        }
    }
}

pub struct VortexSink {
    config: FileSinkConfig,
    schema: SchemaRef,
    writer: FileWriterConfig,
    target_file_size: Option<u64>,
    shard_spec: ShardSpec,
    write_observer: Option<Arc<dyn VortexWriteObserver>>,
    encode_lease: Option<EncodeLease>,
}

impl VortexSink {
    pub(super) fn new(
        config: FileSinkConfig,
        schema: SchemaRef,
        writer: FileWriterConfig,
        target_file_size: Option<u64>,
        shard_spec: ShardSpec,
        write_observer: Option<Arc<dyn VortexWriteObserver>>,
        encode_lease: Option<EncodeLease>,
    ) -> Self {
        Self {
            config,
            schema,
            writer,
            target_file_size,
            shard_spec,
            write_observer,
            encode_lease,
        }
    }

    fn base_output_path(&self) -> DFResult<&ListingTableUrl> {
        self.config
            .table_paths
            .first()
            .ok_or_else(|| exec_datafusion_err!("Vortex sink requires at least one table path"))
    }
}

impl std::fmt::Debug for VortexSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VortexSink").finish()
    }
}

impl DisplayAs for VortexSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "VortexSink")
            }
        }
    }
}

#[async_trait]
impl FileSink for VortexSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    /// Drains the per-partition `(path, batches)` streams produced by
    /// `DataFusion`'s Hive-partition demuxer (see [`DataSink::write_all`]), writing
    /// one Vortex file per partition value at the demuxer-chosen path
    /// (e.g. `table/c1=hello/<id>.vortex`). Each partition file is written
    /// concurrently — the demuxer interleaves sends across partition channels, so
    /// draining them serially would deadlock once a non-active channel fills.
    async fn spawn_writer_tasks_and_join(
        &self,
        _context: &Arc<TaskContext>,
        demux_task: SpawnedTask<DFResult<()>>,
        mut file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> DFResult<u64> {
        let dtype = writer_dtype(&self.writer.session, &get_writer_schema(&self.config))?;
        let mut write_tasks: JoinSet<DFResult<(u64, Option<StagedFile>)>> = JoinSet::new();

        while let Some((file, mut rx)) = file_stream_rx.recv().await {
            let writer_config = self.writer.clone();
            let object_store = Arc::clone(&object_store);
            let dtype = dtype.clone();
            write_tasks.spawn(async move {
                let mut writer = Some(start_file_writer(
                    &writer_config,
                    object_store,
                    file.path,
                    dtype,
                    None,
                    None,
                ));
                let mut rows: u64 = 0;
                while let Some(batch) = rx.recv().await {
                    rows = rows
                        .checked_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX))
                        .ok_or_else(|| {
                            exec_datafusion_err!("Row count overflow in partitioned Vortex write")
                        })?;
                    send_batch_to_active_writer(&mut writer, batch).await?;
                    if let Some(writer) = &writer {
                        file.size.store(
                            writer.observed_compressed_bytes(),
                            std::sync::atomic::Ordering::Relaxed,
                        );
                    }
                }
                let staged = match writer.take() {
                    Some(writer) => {
                        let staged = finish_file_writer(writer).await?;
                        file.size
                            .store(staged.summary.size(), std::sync::atomic::Ordering::Relaxed);
                        Some(staged)
                    }
                    None => None,
                };
                Ok((rows, staged))
            });
        }

        // Each partition file is only staged. The demuxer closes every
        // partition channel when its input fails too, so a writer finishing
        // says nothing about the input: publish only after `demux_task`
        // succeeds, and abort every staged file on any error.
        let mut staged_files = Vec::new();
        let mut row_count = 0_u64;
        let mut first_err = None;
        while let Some(result) = write_tasks.join_next().await {
            match result {
                Ok(Ok((rows, staged))) => {
                    staged_files.extend(staged);
                    match row_count.checked_add(rows) {
                        Some(total) => row_count = total,
                        None => {
                            first_err.get_or_insert_with(|| {
                                exec_datafusion_err!(
                                    "Row count overflow aggregating partitioned Vortex writes"
                                )
                            });
                        }
                    }
                }
                Ok(Err(err)) => {
                    first_err.get_or_insert(err);
                }
                Err(join_err) => {
                    if join_err.is_panic() {
                        abort_staged_files(staged_files).await;
                        std::panic::resume_unwind(join_err.into_panic());
                    }
                    first_err.get_or_insert_with(|| {
                        exec_datafusion_err!(
                            "Vortex partitioned write task failed to join: {join_err}"
                        )
                    });
                }
            }
        }

        let demux_result = demux_task
            .join_unwind()
            .await
            .map_err(|e| exec_datafusion_err!("Vortex partition demux task failed: {e}"))
            .and_then(|result| result);
        // A failed input closes every partition channel, which writers see
        // as a clean end, so a writer error is its own failure. When a writer
        // fails it drops its receiver and the demuxer's next send to it fails
        // with a generic send error: keep the writer's error, and use the
        // demuxer's (such as the input's own error) only when no writer failed.
        let first_err = first_err.or_else(|| demux_result.err());
        if let Some(err) = first_err {
            abort_staged_files(staged_files).await;
            return Err(err);
        }

        publish_staged_files(&object_store, staged_files, None).await?;
        Ok(row_count)
    }
}

#[async_trait]
impl DataSink for VortexSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    /// Returns the sink schema
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> DFResult<u64> {
        // Hive-partitioned writes must demux rows into `col=value/`
        // sub-directories. DataFusion 54 performs that demux only inside
        // `FileSink::write_all` (its `start_demuxer_task` is crate-private), so
        // route partitioned writes through the `FileSink` path. Non-partitioned
        // writes keep the sharded single-statement path below, which
        // parallelizes Vortex encode across shards (the framework demuxer does
        // not).
        if !self.config.table_partition_cols.is_empty() {
            // No write-time footer caching on this path: partitioned tables are
            // listed with real store mtimes, so an epoch-stamped entry (see
            // `synthetic_object_meta`) could never validate.
            return FileSink::write_all(self, data, context).await;
        }

        let object_store = context
            .runtime_env()
            .object_store(&self.config.object_store_url)?;
        let writer_schema = get_writer_schema(&self.config);
        let dtype = writer_dtype(&self.writer.session, &writer_schema)?;
        let write_id = Uuid::now_v7().simple().to_string();
        let base_output_path = self.base_output_path()?;
        let partition_column_names = self
            .config
            .table_partition_cols
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();

        let summaries = write_record_batch_stream_to_files(
            self.writer.clone(),
            object_store,
            dtype,
            data,
            &WriteOutputOptions {
                base_output_path,
                target_file_size: self.target_file_size,
                extension: &self.config.file_extension,
                write_id: &write_id,
                partition_column_names: &partition_column_names,
                keep_partition_by_columns: self.config.keep_partition_by_columns,
                shard_spec: &self.shard_spec,
                memory_pool: context.memory_pool(),
                write_observer: self.write_observer.as_ref(),
                encode_lease: self.encode_lease.as_ref(),
            },
        )
        .await?;

        let mut row_count = 0_u64;
        let file_metadata_cache = context
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        for WrittenFile {
            path,
            summary,
            partition,
            digest,
            e_tag,
        } in summaries
        {
            row_count = row_count.checked_add(summary.row_count()).ok_or_else(|| {
                exec_datafusion_err!(
                    "Row count overflow while aggregating sink summaries (current={}, file={})",
                    row_count,
                    summary.row_count()
                )
            })?;
            // Cache the just-written footer so the first post-write scan skips
            // the cold footer read. Only readers that list from recorded
            // metadata can hit this entry (see `synthetic_object_meta`);
            // listings carrying real store mtimes miss and read the footer as
            // before.
            if let Some(observer) = self.write_observer.as_ref() {
                observer.file_written(
                    &path,
                    summary.size(),
                    summary.footer(),
                    partition.as_deref(),
                    digest,
                    e_tag.as_deref(),
                );
            }
            let mut meta = synthetic_object_meta(path.clone(), summary.size());
            if self.writer.expected_etags {
                meta.e_tag = e_tag;
            }
            cache_footer(
                &file_metadata_cache,
                meta,
                Arc::new(CachedVortexMetadata::from_footer(summary.footer().clone())),
                "write",
            );
            tracing::debug!(path = %path, "Successfully written file");
        }

        Ok(row_count)
    }
}

/// A file a write produced.
struct WrittenFile {
    path: Path,
    summary: WriteSummary,
    /// The partition key every row of the file has, in the order of the
    /// [`ShardSpec::Partitioned`] expressions; `None` for a write that is not
    /// split by partition, and for a file whose key is too large to report
    /// ([`MAX_REPORTED_PARTITION_KEY_BYTES`]).
    partition: Option<Arc<[ScalarValue]>>,
    /// The XXH3-128 digest of the file's bytes (`hash_index::hash_key_128`),
    /// hashed as the writer wrote them; `None` when the writer could not vouch
    /// for it.
    digest: Option<u128>,
    e_tag: Option<String>,
}

/// Write batches from a single input stream to one or more output files,
/// fanning the work across `ShardSpec::partitions()` concurrent shard writers.
///
/// `DataSinkExec` always hands us a single (coalesced) input partition, so the
/// parallelism is created here: the input is demuxed (round-robin or hashed by
/// key) across N shards, each shard runs an independent [`run_shard_writer`]
/// task, and Vortex column compression therefore runs concurrently across
/// cores. Single-file output and Hive-partitioned writes stay on one shard.
///
/// For collection paths, files are emitted using the
/// `{write_id}_{file_index:05}.{extension}` scheme for a single shard, or
/// `{write_id}_p{shard:03}_{file_index:05}.{extension}` when sharded.
async fn write_record_batch_stream_to_files(
    writer: FileWriterConfig,
    object_store: Arc<dyn ObjectStore>,
    dtype: DType,
    mut data: SendableRecordBatchStream,
    output_options: &WriteOutputOptions<'_>,
) -> DFResult<Vec<WrittenFile>> {
    let write_observer = output_options.write_observer.map(Arc::clone);
    let target = output_options.target_file_size.map(|t| t.max(1));
    let single_file_output = !output_options.base_output_path.is_collection()
        && output_options.base_output_path.file_extension().is_some();

    if let ShardSpec::Partitioned {
        exprs,
        max_open_files,
        max_encoders,
        encoders,
        max_buffered_bytes,
    } = output_options.shard_spec
    {
        // One file per key needs a directory to name the files in, and a
        // Hive-partitioned write already splits rows into directories by value.
        if single_file_output || !output_options.partition_column_names.is_empty() {
            return Err(exec_datafusion_err!(
                "A Vortex write split by partition key writes a directory of files, so it cannot write to the single file '{}' or to Hive partition directories",
                output_options.base_output_path
            ));
        }
        return write_partitioned_files(
            PartitionedWrite {
                writer,
                object_store,
                dtype,
                exprs,
                max_open_files: (*max_open_files).max(1),
                max_encoders: *max_encoders,
                encoders: encoders.clone(),
                max_buffered_bytes: *max_buffered_bytes,
                memory_pool: output_options.memory_pool,
                target,
                base_output_path: output_options.base_output_path,
                extension: output_options.extension,
                write_id: output_options.write_id,
                write_observer,
            },
            data,
        )
        .await;
    }

    // Single-file output (an exact target path) and Hive-partitioned writes
    // stay on one writer to preserve their path / sub-directory contracts.
    let num_shards = if single_file_output || !output_options.partition_column_names.is_empty() {
        1
    } else {
        output_options.shard_spec.partitions().max(1)
    };

    // Owned copies for the spawned shard tasks.
    let write_id = output_options.write_id.to_string();
    let extension = output_options.extension.to_string();
    let base_output_path = output_options.base_output_path.clone();

    // One writer task per shard, each fed by a bounded channel so a slow shard
    // exerts backpressure on the demux loop (peak buffer ~= 2 * N batches).
    let mut senders = Vec::with_capacity(num_shards);
    let mut handles = Vec::with_capacity(num_shards);
    // Run sorting orders each shard's rows by the whole key the rows were routed
    // on, leading with the column that chose the shard: the range key and then
    // the rest of the shard key, or every column of a hash key. Round-robin and
    // single-writer writes have no key to sort by.
    let run_sort_key = match output_options.shard_spec {
        ShardSpec::Range {
            expr,
            hash_exprs,
            run_sort_bytes: Some(bytes),
            ..
        } => Some((run_sort_exprs(expr, hash_exprs), *bytes)),
        ShardSpec::Hash {
            exprs,
            run_sort_bytes: Some(bytes),
            ..
        } => (!exprs.is_empty()).then(|| (exprs.clone(), *bytes)),
        _ => None,
    };
    // Each shard spends its token once it has encoded its last file, and the
    // last one releases the write's lease, before those files' last upload.
    let mut encoding_tokens = output_options
        .encode_lease
        .map_or_default(|lease| ShardsEncoding::tokens(num_shards, lease.clone()))
        .into_iter();
    let run_sort = run_sort_key.filter(|(_, bytes)| {
        num_shards > 1
            && *bytes > 0
            && data
                .schema()
                .fields()
                .iter()
                .all(|field| run_sort_supports(field.data_type()))
    });
    for shard_id in 0..num_shards {
        let (tx, rx) = futures::channel::mpsc::channel::<RecordBatch>(1);
        senders.push(tx);
        handles.push(tokio::spawn(run_shard_writer(
            writer.clone(),
            Arc::clone(&object_store),
            dtype.clone(),
            rx,
            target,
            write_id.clone(),
            base_output_path.clone(),
            extension.clone(),
            single_file_output,
            shard_id,
            num_shards,
            write_observer.clone(),
            run_sort.as_ref().map(|(exprs, bytes)| {
                RunSorter::new(
                    exprs.clone(),
                    *bytes,
                    MemoryConsumer::new(format!("VortexRunSort[{shard_id}]"))
                        .with_can_spill(true)
                        .register(output_options.memory_pool),
                )
            }),
            encoding_tokens.next(),
        )));
    }

    let mut router = (num_shards > 1)
        .then(|| output_options.shard_spec.router(num_shards))
        .transpose()?;
    let mut imbalance_guard = match output_options.shard_spec {
        ShardSpec::Range {
            expr,
            hash_exprs,
            hash_fallback: true,
            ..
        } if num_shards > 1 => {
            let hash_exprs = if hash_exprs.is_empty() {
                vec![Arc::clone(expr)]
            } else {
                hash_exprs.clone()
            };
            Some(RangeImbalanceGuard::new(hash_exprs, num_shards))
        }
        _ => None,
    };

    // A failed send means a shard writer already dropped its receiver — i.e. it
    // exited early with an error (the happy path holds the receiver open until
    // we drop the sender below). Record that and stop routing; the join loop
    // surfaces that shard's real error, so we never mask the root cause (a
    // disk-full write, a cancelled task on shutdown, etc.) behind a generic
    // "receiver is gone". Genuine upstream/transform failures still propagate
    // via `?` and take precedence.
    let mut shard_closed_early = false;
    let demux_result: DFResult<()> = async {
        while let Some(batch) = data.next().await.transpose()? {
            let batch = if output_options.keep_partition_by_columns
                || output_options.partition_column_names.is_empty()
            {
                batch
            } else {
                remove_partition_columns(&batch, output_options.partition_column_names)?
            };

            match router.as_mut() {
                None => {
                    if senders[0].send(batch).await.is_err() {
                        shard_closed_early = true;
                        break;
                    }
                }
                Some(router) => {
                    let rows = batch.num_rows();
                    let slices: Vec<RecordBatch> = if imbalance_guard.is_some()
                        && rows > RangeImbalanceGuard::SLICE_ROWS
                    {
                        (0..rows)
                            .step_by(RangeImbalanceGuard::SLICE_ROWS)
                            .map(|offset| {
                                batch.slice(
                                    offset,
                                    RangeImbalanceGuard::SLICE_ROWS.min(rows - offset),
                                )
                            })
                            .collect()
                    } else {
                        vec![batch]
                    };
                    for batch in slices {
                        let mut assignments: Vec<(usize, RecordBatch)> = Vec::new();
                        router.route(batch, &mut assignments)?;
                        if let Some(guard) = imbalance_guard.as_mut() {
                            for (idx, sub) in &assignments {
                                guard.record(*idx, sub.num_rows());
                            }
                            if guard.is_imbalanced() {
                                tracing::debug!(
                                    rows = guard.total,
                                    shard_rows = ?guard.rows,
                                    "Estimated range bounds left one shard with most rows; hashing the key for the rest of the write"
                                );
                                *router = ShardRouter::Partitioned(
                                    BatchPartitioner::new_hash_partitioner(
                                        guard.hash_exprs.clone(),
                                        num_shards,
                                        Time::default(),
                                    )?,
                                );
                                imbalance_guard = None;
                            }
                        }
                        for (idx, sub) in assignments {
                            if senders[idx].send(sub).await.is_err() {
                                shard_closed_early = true;
                                break;
                            }
                        }
                        if shard_closed_early {
                            break;
                        }
                    }
                    if shard_closed_early {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
    .await;

    // Close all senders so each shard finalizes its trailing file.
    drop(senders);

    // Join every shard, aggregating results and surfacing the first error.
    // Precedence: a real upstream/transform error from the demux, then any
    // shard writer's own error, then a defensive fallback if a shard closed its
    // receiver early yet somehow reported success.
    let mut results: Vec<StagedFile> = Vec::new();
    let mut first_err = demux_result.err();
    for handle in handles {
        match handle.await {
            Ok(Ok(shard_results)) => results.extend(shard_results),
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(join_err) => {
                if first_err.is_none() {
                    first_err = Some(exec_datafusion_err!(
                        "Vortex sink shard writer task failed to join: {join_err}"
                    ));
                }
            }
        }
    }

    if first_err.is_none() && shard_closed_early {
        first_err = Some(exec_datafusion_err!(
            "Vortex sink shard writer closed early before the input stream was fully routed"
        ));
    }

    // Every shard file is only staged so far. On any error abort them all, so
    // a failed write never exposes partial files or replaces an existing
    // single-file destination; publish only once every shard and the input
    // stream succeeded.
    if let Some(err) = first_err {
        abort_staged_files(results).await;
        return Err(err);
    }

    // A single-file write's exact destination is published last (see
    // `publish_staged_files`), so a failed numbered sibling never deletes it.
    let destination = single_file_output.then(|| output_options.base_output_path.prefix());
    publish_staged_files(&object_store, results, destination).await
}

/// What a write split by partition key ([`ShardSpec::Partitioned`]) writes with.
struct PartitionedWrite<'a> {
    writer: FileWriterConfig,
    object_store: Arc<dyn ObjectStore>,
    dtype: DType,
    exprs: &'a [PhysicalExprRef],
    /// Files the write may keep open or finishing at once with the encoders
    /// it was given.
    max_open_files: usize,
    /// Most files it may keep open or finishing at once by taking more
    /// encoders from `encoders`.
    max_encoders: usize,
    encoders: Option<Arc<dyn PartitionEncoders>>,
    /// Most bytes of rows held for keys with no open file.
    max_buffered_bytes: usize,
    /// The pool the held rows are reserved from.
    memory_pool: &'a Arc<dyn MemoryPool>,
    target: Option<u64>,
    base_output_path: &'a ListingTableUrl,
    extension: &'a str,
    write_id: &'a str,
    write_observer: Option<Arc<dyn VortexWriteObserver>>,
}

/// The open file of one partition key.
struct PartitionFile {
    /// The key to report for the file; `None` when it is too large to
    /// ([`reportable_partition_key`]).
    key: Option<Arc<[ScalarValue]>>,
    writer: ActiveFileWriter,
    /// Rows already appended, which is the file-local position of the next row.
    rows: u64,
    uncompressed_bytes: u64,
    /// When a batch was last appended, on the write's own clock.
    last_written: u64,
}

/// A partition file whose input is closed, once its encoder has finished.
struct FinishedPartitionFile {
    key: Option<Arc<[ScalarValue]>>,
    uncompressed_bytes: u64,
    staged: DFResult<StagedFile>,
}

/// A partition file the write staged, not yet visible, and the key it reports.
struct StagedPartitionFile {
    file: StagedFile,
    key: Option<Arc<[ScalarValue]>>,
}

/// Close `file`'s input and wait for its encoder to write the footer and stage
/// the file.
async fn finish_partition_file(file: PartitionFile) -> FinishedPartitionFile {
    FinishedPartitionFile {
        key: file.key,
        uncompressed_bytes: file.uncompressed_bytes,
        staged: finish_file_writer(file.writer).await,
    }
}

/// The rows of one partition key in a batch.
struct PartitionSlice {
    key: OwnedRow,
    /// Row of the batch the key's values are read from.
    first_row: usize,
    batch: RecordBatch,
}

/// The most variable-width key bytes a write split by partition key encodes in
/// the row format at once ([`key_row_runs`]).
///
/// The row format copies each row's key, so a batch whose rows share one wide
/// value, such as a view array whose rows all point at one long string, encodes
/// to that value's size once per row: 8,192 rows of a 64 KiB key encode to
/// more than 512 MiB, which no reservation would see. A batch whose keys hold
/// more is encoded in runs of rows that hold at most this much, so a write
/// encodes at most this many key bytes, or one row's key when that is larger,
/// beside the rows it already holds.
const MAX_ROUTED_KEY_BYTES: usize = 16 * 1024 * 1024;

/// Whether a write split by partition key routes rows by a key of `data_type`:
/// a primitive, boolean, string or binary type, whose row format copies each
/// row's own value and which [`row_value_bytes`] counts exactly. A nested,
/// dictionary or run-end encoded key copies values for each row that this does
/// not count, and no table's partition key has one.
fn routes_by_key_type(data_type: &DataType) -> bool {
    data_type.is_primitive()
        || matches!(
            data_type,
            DataType::Null
                | DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
        )
}

/// The variable-width bytes each row's value in `array` holds, which the row
/// format copies for that row; `None` for a fixed-width type, whose rows encode
/// to a few bytes each.
///
/// A write routes only by keys of the types [`routes_by_key_type`] admits. Any
/// other type charges each row the whole array, more than any one of its rows
/// can copy.
fn row_value_bytes(array: &dyn Array) -> Option<Vec<usize>> {
    use datafusion_common::arrow::array::AsArray;
    fn offset_lengths<O: datafusion_common::arrow::array::OffsetSizeTrait>(
        offsets: &[O],
    ) -> Vec<usize> {
        offsets
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_usize())
            .collect()
    }
    fn view_lengths(views: &[u128]) -> Vec<usize> {
        // The low 32 bits of a view are its value's length.
        views
            .iter()
            .map(|view| usize::try_from(*view & u128::from(u32::MAX)).unwrap_or(usize::MAX))
            .collect()
    }
    Some(match array.data_type() {
        DataType::Utf8 => offset_lengths(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => offset_lengths(array.as_string::<i64>().value_offsets()),
        DataType::Binary => offset_lengths(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => offset_lengths(array.as_binary::<i64>().value_offsets()),
        DataType::Utf8View => view_lengths(array.as_string_view().views()),
        DataType::BinaryView => view_lengths(array.as_binary_view().views()),
        DataType::FixedSizeBinary(width) => {
            vec![usize::try_from(*width).unwrap_or(0); array.len()]
        }
        data_type if data_type.is_primitive() || data_type == &DataType::Boolean => return None,
        DataType::Null => return None,
        _ => vec![array.get_array_memory_size(); array.len()],
    })
}

/// Runs of `num_rows` rows, in order and covering every row, whose key `arrays`
/// hold at most `budget` variable-width bytes together; a row whose key holds
/// more is a run of its own. A batch within `budget` is one run.
fn key_row_runs(
    arrays: &[ArrowArrayRef],
    num_rows: usize,
    budget: usize,
) -> Vec<std::ops::Range<usize>> {
    let lengths: Vec<Vec<usize>> = arrays
        .iter()
        .filter_map(|array| row_value_bytes(array.as_ref()))
        .collect();
    let row_bytes = |row: usize| -> usize {
        lengths
            .iter()
            .fold(0, |sum, rows| sum.saturating_add(rows[row]))
    };
    let total = (0..num_rows).fold(0_usize, |sum, row| sum.saturating_add(row_bytes(row)));
    if total <= budget {
        return std::iter::once(0..num_rows).collect();
    }
    let mut runs = Vec::new();
    let mut start = 0;
    let mut bytes = 0_usize;
    for row in 0..num_rows {
        let this = row_bytes(row);
        if row > start && bytes.saturating_add(this) > budget {
            runs.push(start..row);
            start = row;
            bytes = 0;
        }
        bytes = bytes.saturating_add(this);
    }
    runs.push(start..num_rows);
    runs
}

/// Split `batch` by the value of the partition key `arrays` (one per key
/// expression, evaluated over `batch`), keeping each key's rows in arrival order.
///
/// Rows are compared in the row format, so the grouping is exact for every type
/// the format encodes, NULL included (NULL is one key). A batch of one key is
/// returned whole, without a copy, which is the steady state for input already
/// clustered by time.
fn split_by_partition(
    batch: &RecordBatch,
    arrays: &[ArrowArrayRef],
    converter: &RowConverter,
) -> DFResult<Vec<PartitionSlice>> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(Vec::new());
    }
    let rows = converter.convert_columns(arrays)?;
    let mut groups: HashMap<Row<'_>, usize> = HashMap::new();
    let mut indices: Vec<Vec<u32>> = Vec::new();
    let mut previous: Option<(Row<'_>, usize)> = None;
    for index in 0..num_rows {
        let row = rows.row(index);
        let group = match previous {
            // Consecutive rows usually share a key; skip the hash then.
            Some((last, group)) if last == row => group,
            _ => *groups.entry(row).or_insert_with(|| {
                indices.push(Vec::new());
                indices.len() - 1
            }),
        };
        previous = Some((row, group));
        let position = u32::try_from(index).map_err(|_| {
            exec_datafusion_err!(
                "A Vortex write split by partition key cannot address a batch of {num_rows} rows"
            )
        })?;
        indices[group].push(position);
    }

    if indices.len() == 1 {
        return Ok(vec![PartitionSlice {
            key: rows.row(0).owned(),
            first_row: 0,
            batch: batch.clone(),
        }]);
    }
    indices
        .into_iter()
        .map(|group| {
            let first_row = group.first().copied().map_or(0, |row| row as usize);
            let take_indices = UInt32Array::from(group);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column.as_ref(), &take_indices, None))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PartitionSlice {
                key: rows.row(first_row).owned(),
                first_row,
                batch: RecordBatch::try_new(batch.schema(), columns).map_err(|e| {
                    exec_datafusion_err!(
                        "A Vortex write split by partition key failed to build the rows of one key: {e}"
                    )
                })?,
            })
        })
        .collect()
}

/// The next batch of a partitioned write's input. While it waits for one, it
/// records the files that finish and gives back the encoders their slots no
/// longer need, so an input that stalls holds none the write does not use, and
/// a file that fails ends the write without waiting for more input.
async fn next_input(
    data: &mut SendableRecordBatchStream,
    files: &mut PartitionFiles<'_, '_>,
) -> DFResult<Option<RecordBatch>> {
    loop {
        if files.finishing.is_empty() {
            return data.next().await.transpose();
        }
        match futures::future::select(data.next(), files.finishing.next()).await {
            futures::future::Either::Left((batch, _)) => return batch.transpose(),
            futures::future::Either::Right((Some(done), _)) => files.finished(done)?,
            futures::future::Either::Right((None, _)) => {}
        }
    }
}

/// Write `data` as files that each hold one partition key ([`ShardSpec::Partitioned`]).
///
/// Every key has at most one open file, and a file rolls at the target size,
/// like a shard's. At most `max_open_files` files are open or finishing at
/// once, and one more for each encoder the write takes for a key that arrives
/// when they all are, up to `max_encoders`. A key that arrives when no slot is
/// free and no encoder is free to take is held in memory rather than given a
/// file at once: up to `max_buffered_bytes`, and only while the
/// write's memory pool grants it. Past either bound the largest held key gets a
/// file, closing the least recently written open file first, and its rows go
/// to that file. So a write whose every batch holds more keys than it keeps
/// open still writes each key in large pieces, instead of a file per key per
/// batch. A closed file finishes in the background and counts against
/// `max_open_files` until it has.
///
/// Files are named `{write_id}_{index:05}.{extension}` with one index across the
/// write, so the names never collide whatever the keys are. Each file is only
/// staged until the whole write has succeeded, and then they are published
/// together (`publish_staged_files`); on any error every staged file is
/// aborted, so nothing of the write is visible.
async fn write_partitioned_files(
    write: PartitionedWrite<'_>,
    mut data: SendableRecordBatchStream,
) -> DFResult<Vec<WrittenFile>> {
    let schema = data.schema();
    let fields = write
        .exprs
        .iter()
        .map(|expr| {
            let data_type = expr.data_type(&schema)?;
            if !routes_by_key_type(&data_type) {
                return Err(exec_datafusion_err!(
                    "A Vortex write split by partition key cannot split rows by '{expr}', of type {data_type}: a partition key must be of a primitive, boolean, string or binary type"
                ));
            }
            Ok(SortField::new(data_type))
        })
        .collect::<DFResult<Vec<_>>>()?;
    if fields.is_empty() {
        return Err(exec_datafusion_err!(
            "A Vortex write split by partition key needs at least one key expression"
        ));
    }
    let converter = RowConverter::new(fields)?;
    let mut files = PartitionFiles::new(&write);

    let outcome: DFResult<()> = async {
        while let Some(batch) = next_input(&mut data, &mut files).await? {
            // Collect files that finished meanwhile, so their errors surface
            // early and their slots free up without waiting.
            files.collect_finished()?;
            let num_rows = batch.num_rows();
            if num_rows == 0 {
                continue;
            }
            let arrays = write
                .exprs
                .iter()
                .map(|expr| expr.evaluate(&batch)?.into_array(num_rows))
                .collect::<DFResult<Vec<_>>>()?;
            // Encoded in runs whose keys fit `MAX_ROUTED_KEY_BYTES`, in order,
            // so each key's rows still arrive in order.
            for run in key_row_runs(&arrays, num_rows, MAX_ROUTED_KEY_BYTES) {
                let rows = batch.slice(run.start, run.len());
                let keys: Vec<ArrowArrayRef> = arrays
                    .iter()
                    .map(|array| array.slice(run.start, run.len()))
                    .collect();
                for slice in split_by_partition(&rows, &keys, &converter)? {
                    files.write(slice, &keys).await?;
                }
            }
        }
        files.finish().await
    }
    .await;

    if let Err(err) = outcome {
        files.abort().await;
        return Err(err);
    }
    let staged = std::mem::take(&mut files.staged);
    let mut keys: HashMap<Path, Option<Arc<[ScalarValue]>>> = staged
        .iter()
        .map(|staged| (staged.file.path.clone(), staged.key.clone()))
        .collect();
    let mut published = publish_staged_files(
        &write.object_store,
        staged.into_iter().map(|staged| staged.file).collect(),
        None,
    )
    .await?;
    for file in &mut published {
        // A file reported without a key may hold rows of any key.
        file.partition = keys.remove(&file.path).flatten();
    }
    Ok(published)
}

/// The rows of one partition key a write holds because no file is open for it,
/// in arrival order.
struct HeldKey {
    key: Arc<[ScalarValue]>,
    batches: Vec<RecordBatch>,
    /// Memory the batches and the key hold: its values and its row encoding,
    /// which for a wide key (a long string) can outweigh its rows.
    bytes: usize,
    /// When the key was first held, on the write's own clock.
    since: u64,
}

/// The state of a write split by partition key: its open and finishing files,
/// the rows it holds for keys with no open file, and the files it wrote.
struct PartitionFiles<'w, 'a> {
    write: &'w PartitionedWrite<'a>,
    open: HashMap<OwnedRow, PartitionFile>,
    finishing: FuturesUnordered<futures::future::BoxFuture<'static, FinishedPartitionFile>>,
    held: HashMap<OwnedRow, HeldKey>,
    held_bytes: usize,
    /// The held rows' share of the write's memory pool.
    reservation: MemoryReservation,
    aborts: Vec<tokio::task::AbortHandle>,
    /// The files finished and staged, published once the whole write succeeds.
    staged: Vec<StagedPartitionFile>,
    compression_estimate: CompressionEstimate,
    file_index: usize,
    clock: u64,
    /// Files the write may keep open or finishing at once now: the files it
    /// started with, and one for each encoder it took since.
    slots: usize,
    /// The encoders taken beyond those the write started with, shared with
    /// every file writer it starts.
    taken: Arc<TakenEncoders>,
}

/// The encoders a write split by partition key took beyond those it started
/// with, and the [`PartitionEncoders`] it took them from. Its file writers hold
/// them too, so a write dropped before it ends gives them back only once the
/// last writer it started has stopped: an aborted writer runs on until its
/// task is next polled, and an encoder given back before then would let
/// another write encode alongside it.
struct TakenEncoders {
    taken: parking_lot::Mutex<Vec<Box<dyn std::any::Any + Send>>>,
    _source: Option<Arc<dyn PartitionEncoders>>,
}

impl TakenEncoders {
    fn new(source: Option<Arc<dyn PartitionEncoders>>) -> Self {
        Self {
            taken: parking_lot::Mutex::default(),
            _source: source,
        }
    }

    fn hold(&self, encoder: Box<dyn std::any::Any + Send>) {
        self.taken.lock().push(encoder);
    }

    /// Give back one encoder, if any is held.
    fn give_back_one(&self) -> bool {
        let encoder = self.taken.lock().pop();
        encoder.is_some()
    }
}

impl<'w, 'a> PartitionFiles<'w, 'a> {
    fn new(write: &'w PartitionedWrite<'a>) -> Self {
        Self {
            write,
            open: HashMap::new(),
            finishing: FuturesUnordered::new(),
            held: HashMap::new(),
            held_bytes: 0,
            reservation: MemoryConsumer::new("VortexPartitionedWrite")
                .with_can_spill(true)
                .register(write.memory_pool),
            aborts: Vec::new(),
            staged: Vec::new(),
            compression_estimate: CompressionEstimate::identity(),
            file_index: 0,
            clock: 0,
            slots: write.max_open_files,
            taken: Arc::new(TakenEncoders::new(write.encoders.clone())),
        }
    }

    /// Record the files that have finished, without waiting for any, and give
    /// back the encoders taken for slots no file uses now.
    fn collect_finished(&mut self) -> DFResult<()> {
        while let Some(Some(done)) = self.finishing.next().now_or_never() {
            record_finished_partition_file(done, &mut self.staged, &mut self.compression_estimate)?;
        }
        self.give_back_unused();
        Ok(())
    }

    /// Record a file that finished while the write waited for its input, and
    /// give back the encoder its slot no longer needs.
    fn finished(&mut self, done: FinishedPartitionFile) -> DFResult<()> {
        record_finished_partition_file(done, &mut self.staged, &mut self.compression_estimate)?;
        self.give_back_unused();
        Ok(())
    }

    /// Give back the encoders taken for slots no file uses now.
    fn give_back_unused(&mut self) {
        while self.open.len() + self.finishing.len() < self.slots && self.taken.give_back_one() {
            self.slots -= 1;
        }
    }

    /// Whether a file can open without closing another.
    fn has_free_slot(&self) -> bool {
        self.open.len() + self.finishing.len() < self.slots
    }

    /// Whether a file can open without closing another: a slot is free, or the
    /// write took one more encoder for it.
    ///
    /// It takes one only for a key that arrives while files of other keys fill
    /// every slot, and while it holds fewer than `max_encoders`. A slot held by
    /// a file that is finishing comes free without one: the key waits for it,
    /// as when no encoder is free, so a key whose file rolled at the target size
    /// takes none. Nor does it take one while the least recently written open
    /// file has gone a whole round of the open keys without a row: that key has
    /// likely moved on, as keys do in rows ordered by time, so its file is
    /// closed to make room instead. A key whose rows all arrive in one slice
    /// never shows that: until a key returns, keys that each arrive once cannot
    /// be told from the first round of keys that interleave, whose files closed
    /// early would each hold one slice. So they take an encoder each, up to
    /// `max_encoders`, and past it the least recently written file is closed.
    fn free_slot(&mut self) -> bool {
        if self.has_free_slot() {
            return true;
        }
        if self.open.len() < self.slots
            || self.slots >= self.write.max_encoders
            || self.least_recent_file_is_idle()
        {
            return false;
        }
        let Some(encoder) = self
            .write
            .encoders
            .as_ref()
            .and_then(|encoders| encoders.try_take())
        else {
            return false;
        };
        self.taken.hold(encoder);
        self.slots += 1;
        true
    }

    /// Whether the least recently written open file has had no row while more
    /// keys' rows were written than files are open: in a write whose batches
    /// interleave its keys, every open key gets rows within that many, so this
    /// one's key has likely moved on.
    fn least_recent_file_is_idle(&self) -> bool {
        let open = u64::try_from(self.open.len()).unwrap_or(u64::MAX);
        self.open
            .values()
            .map(|file| file.last_written)
            .min()
            .is_some_and(|last_written| self.clock.saturating_sub(last_written) > open)
    }

    /// Write the rows of one key in a batch: to the key's open file, or to a new
    /// one when a slot is free, else held until [`Self::relieve`] or
    /// [`Self::finish`] gives the key a file.
    async fn write(&mut self, slice: PartitionSlice, arrays: &[ArrowArrayRef]) -> DFResult<()> {
        self.clock += 1;
        if self.open.contains_key(&slice.key) {
            return self.append(&slice.key, slice.batch).await;
        }
        if self.free_slot() {
            // A held key's earlier rows go first, so its rows keep their order.
            let key = match self.held.remove(&slice.key) {
                Some(held) => {
                    let key = Arc::clone(&held.key);
                    self.send_held(&slice.key, held).await?;
                    key
                }
                None => key_values(arrays, slice.first_row)?,
            };
            return self.send(&slice.key, &key, slice.batch).await;
        }
        let mut bytes = slice.batch.get_array_memory_size();
        let since = self.clock;
        let held = match self.held.entry(slice.key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let key = key_values(arrays, slice.first_row)?;
                bytes = bytes.saturating_add(held_key_bytes(entry.key(), &key));
                entry.insert(HeldKey {
                    key,
                    batches: Vec::new(),
                    bytes: 0,
                    since,
                })
            }
        };
        held.batches.push(slice.batch);
        held.bytes = held.bytes.saturating_add(bytes);
        self.held_bytes = self.held_bytes.saturating_add(bytes);
        self.relieve().await
    }

    /// Give the largest held keys files until the held rows are within
    /// `max_buffered_bytes` and the memory pool grants them.
    async fn relieve(&mut self) -> DFResult<()> {
        loop {
            if self.held_bytes <= self.write.max_buffered_bytes
                && self.reservation.try_resize(self.held_bytes).is_ok()
            {
                return Ok(());
            }
            let Some(row) = self
                .held
                .iter()
                .max_by_key(|(_, held)| (held.bytes, std::cmp::Reverse(held.since)))
                .map(|(row, _)| row.clone())
            else {
                // Nothing is held, so nothing is reserved either.
                self.reservation.free();
                return Ok(());
            };
            self.flush_held(&row).await?;
        }
    }

    /// Stop counting `bytes` of held rows, and give their share of the memory
    /// pool back.
    fn release(&mut self, bytes: usize) {
        self.held_bytes = self.held_bytes.saturating_sub(bytes);
        let over = self.reservation.size().saturating_sub(self.held_bytes);
        self.reservation.shrink(over);
    }

    /// Write every row held for `row` to a file of its key.
    async fn flush_held(&mut self, row: &OwnedRow) -> DFResult<()> {
        let Some(held) = self.held.remove(row) else {
            return Ok(());
        };
        self.send_held(row, held).await
    }

    /// Write `held`'s rows to a file of its key, in order. Each batch stays
    /// counted, and reserved, until its file has it: opening that file can wait
    /// for another to finish uploading, and the rows are still in memory then.
    async fn send_held(&mut self, row: &OwnedRow, held: HeldKey) -> DFResult<()> {
        let HeldKey {
            key,
            batches,
            mut bytes,
            ..
        } = held;
        for batch in batches {
            let batch_bytes = batch.get_array_memory_size();
            self.send(row, &key, batch).await?;
            self.release(batch_bytes);
            bytes = bytes.saturating_sub(batch_bytes);
        }
        // What is left is the key's own share.
        self.release(bytes);
        Ok(())
    }

    /// Append `batch` to `row`'s file, opening one when none is open: closing
    /// the least recently written file first when every slot is taken.
    async fn send(
        &mut self,
        row: &OwnedRow,
        key: &Arc<[ScalarValue]>,
        batch: RecordBatch,
    ) -> DFResult<()> {
        if !self.open.contains_key(row) {
            self.make_room().await?;
            self.open_file(row.clone(), Arc::clone(key));
        }
        self.append(row, batch).await
    }

    /// Wait until a file can open, closing the least recently written open file
    /// when none is finishing.
    async fn make_room(&mut self) -> DFResult<()> {
        while !self.free_slot() {
            if self.finishing.is_empty() {
                let Some(oldest) = self
                    .open
                    .iter()
                    .min_by_key(|(_, file)| file.last_written)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                if let Some(file) = self.open.remove(&oldest) {
                    self.finishing.push(finish_partition_file(file).boxed());
                }
            }
            if let Some(done) = self.finishing.next().await {
                record_finished_partition_file(
                    done,
                    &mut self.staged,
                    &mut self.compression_estimate,
                )?;
            }
        }
        Ok(())
    }

    fn open_file(&mut self, row: OwnedRow, key: Arc<[ScalarValue]>) {
        let path = output_file_path(
            self.write.base_output_path,
            self.file_index,
            self.write.extension,
            false,
            self.write.write_id,
            0,
            1,
        );
        self.file_index += 1;
        let writer = start_file_writer(
            &self.write.writer,
            Arc::clone(&self.write.object_store),
            path,
            self.write.dtype.clone(),
            Some(Arc::clone(&self.taken)),
            self.write.write_observer.clone(),
        );
        self.aborts.push(writer.task.abort_handle());
        self.open.insert(
            row,
            PartitionFile {
                key: reportable_partition_key(key),
                writer,
                rows: 0,
                uncompressed_bytes: 0,
                last_written: self.clock,
            },
        );
    }

    /// Append `batch` to `row`'s open file, and close the file once it reaches
    /// the target size.
    async fn append(&mut self, row: &OwnedRow, batch: RecordBatch) -> DFResult<()> {
        let clock = self.clock;
        let file = self
            .open
            .get_mut(row)
            .ok_or_else(|| exec_datafusion_err!("Missing the open file of a partition key"))?;
        file.last_written = clock;
        let batch_bytes = batch_uncompressed_bytes(&batch)?;
        let batch_rows = batch.num_rows() as u64;
        // Report placement before the append, as a shard writer does.
        if let Some(observer) = self.write.write_observer.as_ref() {
            observer.batch_written(&file.writer.path, file.rows, &batch);
        }
        file.rows = file
            .rows
            .checked_add(batch_rows)
            .ok_or_else(|| exec_datafusion_err!("Row counter overflow for a partition file"))?;
        file.uncompressed_bytes = file
            .uncompressed_bytes
            .checked_add(batch_bytes)
            .ok_or_else(|| {
                exec_datafusion_err!("Uncompressed byte counter overflow for a partition file")
            })?;
        if file.writer.sender.send(batch).await.is_err() {
            let failed = self
                .open
                .remove(row)
                .ok_or_else(|| exec_datafusion_err!("Missing the open file of a partition key"))?;
            return Err(failed_send_error(failed.writer).await);
        }
        let observed_compressed_bytes = file.writer.rotation_bytes(file.uncompressed_bytes);
        if let Some(target) = self.write.target
            && self.compression_estimate.should_rotate(
                observed_compressed_bytes,
                file.uncompressed_bytes,
                target,
            )?
            && let Some(file) = self.open.remove(row)
        {
            self.finishing.push(finish_partition_file(file).boxed());
        }
        Ok(())
    }

    /// Write every held key, in the order the keys were first held, then close
    /// every file and wait for each to finish.
    async fn finish(&mut self) -> DFResult<()> {
        let mut held: Vec<(u64, OwnedRow)> = self
            .held
            .iter()
            .map(|(row, held)| (held.since, row.clone()))
            .collect();
        held.sort_unstable_by_key(|(since, _)| *since);
        for (_, row) in held {
            self.flush_held(&row).await?;
        }
        for (_, file) in self.open.drain() {
            self.finishing.push(finish_partition_file(file).boxed());
        }
        while let Some(done) = self.finishing.next().await {
            record_finished_partition_file(done, &mut self.staged, &mut self.compression_estimate)?;
        }
        // Every file is encoded and staged, and every writer has stopped, so
        // the encoders taken for them go back before the write publishes. The
        // ones it was granted stay until it ends ([`PartitionEncoders`]).
        self.give_back_taken();
        Ok(())
    }

    /// Give back the encoders the write took. Only once every file writer it
    /// started has stopped.
    fn give_back_taken(&mut self) {
        while self.taken.give_back_one() {
            self.slots = self.slots.saturating_sub(1);
        }
    }

    /// Stop every encoder and abort every file the write staged. Nothing of
    /// the write was published, so nothing is deleted.
    async fn abort(&mut self) {
        for abort in &self.aborts {
            abort.abort();
        }
        let mut staged: Vec<StagedFile> = std::mem::take(&mut self.staged)
            .into_iter()
            .map(|staged| staged.file)
            .collect();
        // The rows held for keys with no file are never written: their memory
        // goes back before the write waits for its writers to stop.
        self.held.clear();
        self.reservation.free();
        // Aborted encoders resolve at once. One that finished staging before
        // its abort landed holds an upload, aborted with the rest.
        while let Some(done) = self.finishing.next().await {
            if let Ok(file) = done.staged {
                staged.push(file);
            }
        }
        for (_, file) in self.open.drain() {
            if let Ok(Ok(file)) = file.writer.task.await {
                // The writer finished staging before its abort landed.
                staged.push(file);
            }
        }
        // Every writer has stopped, so the encoders taken for them go back
        // before the uploads are aborted, however long that takes. The ones
        // the write was granted stay until it ends ([`PartitionEncoders`]).
        self.give_back_taken();
        abort_staged_files(staged).await;
    }
}

impl Drop for PartitionFiles<'_, '_> {
    /// Stop the write's file writers when it is dropped before it ends, as
    /// when its caller is cancelled. The encoders it took go back once the
    /// last of them stops ([`TakenEncoders`]). A write that ended has no writer
    /// left to stop. Its staged files are never published: no commit lists
    /// them.
    fn drop(&mut self) {
        for abort in &self.aborts {
            abort.abort();
        }
    }
}

/// The most bytes the values of a file's partition key may hold besides their
/// fixed size (the contents of its strings and binaries, [`ScalarValue::size`])
/// for a write to report the key with the file. A file whose key is larger is
/// reported without one, as a file that may hold rows of any key: its caller
/// records no such key for each of its files, and the write keeps none for
/// every file it wrote until it returns. A key computed with `bucket` or
/// `date_trunc`, or a short column, is far smaller.
pub const MAX_REPORTED_PARTITION_KEY_BYTES: usize = 1024;

/// `key`, when its values are small enough to report with its file
/// ([`MAX_REPORTED_PARTITION_KEY_BYTES`]).
fn reportable_partition_key(key: Arc<[ScalarValue]>) -> Option<Arc<[ScalarValue]>> {
    let variable_bytes = key
        .iter()
        .map(|value| value.size().saturating_sub(std::mem::size_of_val(value)))
        .fold(0, usize::saturating_add);
    (variable_bytes <= MAX_REPORTED_PARTITION_KEY_BYTES).then_some(key)
}

/// Memory a held key's identity takes besides its rows: its row encoding and
/// its values.
fn held_key_bytes(row: &OwnedRow, key: &[ScalarValue]) -> usize {
    key.iter()
        .map(ScalarValue::size)
        .fold(row.row().as_ref().len(), usize::saturating_add)
}

/// The key values of the row `row` of a batch whose key expressions evaluated
/// to `arrays`.
fn key_values(arrays: &[ArrowArrayRef], row: usize) -> DFResult<Arc<[ScalarValue]>> {
    Ok(Arc::from(
        arrays
            .iter()
            .map(|array| ScalarValue::try_from_array(array, row))
            .collect::<DFResult<Vec<_>>>()?,
    ))
}

/// Record a finished partition file as staged, and learn the compression ratio
/// from it. Recorded first, so a failure here still aborts its upload with the
/// write's other files.
fn record_finished_partition_file(
    done: FinishedPartitionFile,
    staged: &mut Vec<StagedPartitionFile>,
    compression_estimate: &mut CompressionEstimate,
) -> DFResult<()> {
    let file = done.staged?;
    let size = file.summary.size();
    staged.push(StagedPartitionFile {
        file,
        key: done.key,
    });
    if done.uncompressed_bytes > 0 {
        *compression_estimate =
            CompressionEstimate::from_file_sizes(size, done.uncompressed_bytes)?;
    }
    Ok(())
}

/// Rows per batch a sorted run is written in: `DataFusion`'s default batch size,
/// so the file writer and its size-based roll see the same granularity they do
/// for an unsorted shard.
const RUN_SORT_OUTPUT_ROWS: usize = 8192;

/// The key a range shard's runs are sorted by: the range column, then every
/// other column of the shard key in its order.
fn run_sort_exprs(expr: &PhysicalExprRef, hash_exprs: &[PhysicalExprRef]) -> Vec<PhysicalExprRef> {
    std::iter::once(Arc::clone(expr))
        .chain(
            hash_exprs
                .iter()
                .filter(|other| other.as_ref() != expr.as_ref())
                .map(Arc::clone),
        )
        .collect()
}

/// Whether a column of this type can be emitted from a sorted run, which
/// interleaves rows from every batch the run buffered.
///
/// Types the kernel copies value by value qualify, and containers of them.
/// Dictionaries do not: interleaving merges the batches' dictionaries, which
/// fails once a narrow key type cannot address the merged values and otherwise
/// rescans every buffered dictionary for each emitted batch. Nor do run-end
/// encoded, union and list-view columns, or any type not named here. A write
/// carrying one still routes rows by range; it just writes each range unsorted.
fn run_sort_supports(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Timestamp(..)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => run_sort_supports(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| run_sort_supports(field.data_type())),
        _ => false,
    }
}

/// What `sort_to_indices` allocates per row of a key of `data_type`, beside the
/// key itself: its `(row index, sort value)` pair, and the row-index vectors it
/// partitions the rows into and emits, which overlap the pairs.
fn sort_scratch_bytes_per_row(data_type: &DataType) -> usize {
    use std::mem::size_of;

    let pair = match data_type {
        DataType::Decimal256(..) => size_of::<(u32, i256)>(),
        DataType::Decimal128(..) | DataType::Utf8View | DataType::BinaryView => {
            size_of::<(u32, u128)>()
        }
        DataType::FixedSizeBinary(_) => size_of::<(u32, &[u8])>(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
            size_of::<(u32, u32, u64)>()
        }
        // Every other key a range can be split on is a native of at most 8 bytes.
        _ => size_of::<(u32, u64)>(),
    };
    pair + 2 * size_of::<u32>()
}

/// Buffers one shard's rows up to a byte budget, then emits them sorted by the
/// shard key, lexicographically over its columns. See [`ShardSpec::Range`] and
/// [`ShardSpec::Hash`].
///
/// Each batch is charged to the task's memory pool on arrival, together with
/// the scratch its share of the sort will need, so a run that was admitted can
/// always be sorted. When the pool refuses a batch, the run is sealed with what
/// it holds and that batch is written as it arrived: a full pool shortens runs,
/// it never fails the write or holds rows the pool did not grant.
///
/// A sealed run is emitted a batch at a time, interleaved from the buffered
/// batches, so it never holds a second, sorted copy of itself.
struct RunSorter {
    /// The sort key's columns, most significant first.
    exprs: Vec<PhysicalExprRef>,
    max_bytes: usize,
    reservation: MemoryReservation,
    buffered: Vec<RecordBatch>,
    /// The sort key of each buffered batch, one array per key column.
    keys: Vec<Vec<ArrowArrayRef>>,
    /// Pool bytes of the buffered batches, which the byte budget counts.
    buffered_bytes: usize,
    /// Pool bytes reserved for sorting the buffered batches.
    scratch_bytes: usize,
    /// The run being emitted.
    sealed: Option<SortedRun>,
    /// Batches to emit as they arrived, after `sealed`.
    unsorted: VecDeque<RecordBatch>,
}

/// A run's batches with the order to emit their rows in.
struct SortedRun {
    batches: Vec<RecordBatch>,
    /// Row offset of each batch within the run, ascending from 0.
    starts: Vec<usize>,
    /// Rows of the run in key order, as offsets within the run.
    order: UInt32Array,
    emitted: usize,
}

impl SortedRun {
    fn next_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        let rows = self.order.len();
        if self.emitted >= rows {
            return Ok(None);
        }
        let end = rows.min(self.emitted.saturating_add(RUN_SORT_OUTPUT_ROWS));
        let positions = self.order.values()[self.emitted..end]
            .iter()
            .map(|&row| {
                let row = row as usize;
                // The batch holding `row` is the last one starting at or before
                // it; `starts[0]` is 0, so there always is one.
                let batch = self
                    .starts
                    .partition_point(|&start| start <= row)
                    .saturating_sub(1);
                (batch, row - self.starts[batch])
            })
            .collect::<Vec<_>>();
        let batches: Vec<&RecordBatch> = self.batches.iter().collect();
        let batch = interleave_record_batch(&batches, &positions)?;
        self.emitted = end;
        Ok(Some(batch))
    }
}

impl RunSorter {
    fn new(exprs: Vec<PhysicalExprRef>, max_bytes: u64, reservation: MemoryReservation) -> Self {
        Self {
            exprs,
            max_bytes: usize::try_from(max_bytes).unwrap_or(usize::MAX),
            reservation,
            buffered: Vec::new(),
            keys: Vec::new(),
            buffered_bytes: 0,
            scratch_bytes: 0,
            sealed: None,
            unsorted: VecDeque::new(),
        }
    }

    /// Adds `batch` to the current run, sealing the run once it reaches its byte
    /// budget or the pool refuses the batch. Drain [`Self::next_output`] before
    /// pushing again.
    fn push(&mut self, batch: RecordBatch) -> DFResult<()> {
        self.ensure_drained()?;
        let rows = batch.num_rows();
        let key = self
            .exprs
            .iter()
            .map(|expr| expr.evaluate(&batch)?.into_array(rows))
            .collect::<DFResult<Vec<_>>>()?;
        let bytes = get_record_batch_memory_size(&batch);
        // Sorting concatenates the keys, so each column is copied once; the sort's
        // own scratch per row is the most a single column of the key needs, which
        // covers the row-index vectors a sort over several columns allocates.
        let scratch = key.iter().fold(
            rows.saturating_mul(
                key.iter()
                    .map(|column| sort_scratch_bytes_per_row(column.data_type()))
                    .max()
                    .unwrap_or_default(),
            ),
            |scratch, column| scratch.saturating_add(column.get_array_memory_size()),
        );
        if self
            .reservation
            .try_grow(bytes.saturating_add(scratch))
            .is_err()
        {
            self.seal()?;
            self.unsorted.push_back(batch);
            return Ok(());
        }
        self.buffered.push(batch);
        self.keys.push(key);
        self.buffered_bytes = self.buffered_bytes.saturating_add(bytes);
        self.scratch_bytes = self.scratch_bytes.saturating_add(scratch);
        if self.buffered_bytes >= self.max_bytes {
            self.seal()?;
        }
        Ok(())
    }

    /// Seals whatever the current run holds; the input has ended.
    fn finish(&mut self) -> DFResult<()> {
        self.ensure_drained()?;
        self.seal()
    }

    /// Sealing replaces the emitted run, so one still being written would lose
    /// its rows; refuse rather than drop them.
    fn ensure_drained(&self) -> DFResult<()> {
        if self.sealed.is_some() || !self.unsorted.is_empty() {
            return Err(exec_datafusion_err!(
                "Vortex run sort received more rows before its previous run was written"
            ));
        }
        Ok(())
    }

    /// Next batch to write, or `None` once everything sealed has been emitted.
    fn next_output(&mut self) -> DFResult<Option<RecordBatch>> {
        if let Some(run) = self.sealed.as_mut() {
            if let Some(batch) = run.next_batch()? {
                return Ok(Some(batch));
            }
            self.sealed = None;
        }
        if let Some(batch) = self.unsorted.pop_front() {
            return Ok(Some(batch));
        }
        // Everything emitted belongs to the file writer now; only a run still
        // being buffered stays reserved.
        let held = self.buffered_bytes.saturating_add(self.scratch_bytes);
        self.reservation
            .shrink(self.reservation.size().saturating_sub(held));
        Ok(None)
    }

    /// Moves the buffered batches into `sealed` with their rows ordered by the
    /// key. NULL keys sort first in every column, which is where the range
    /// router put them.
    fn seal(&mut self) -> DFResult<()> {
        let batches = std::mem::take(&mut self.buffered);
        let keys = std::mem::take(&mut self.keys);
        let scratch = std::mem::take(&mut self.scratch_bytes);
        self.buffered_bytes = 0;
        if batches.is_empty() {
            return Ok(());
        }
        let mut starts = Vec::with_capacity(batches.len());
        let mut rows = 0_usize;
        for batch in &batches {
            starts.push(rows);
            rows = rows.saturating_add(batch.num_rows());
        }
        if u32::try_from(rows).is_err() {
            // More rows than a sort index can address: write them as they came.
            self.reservation.shrink(scratch);
            self.unsorted.extend(batches);
            return Ok(());
        }
        let order = {
            let columns = (0..self.exprs.len())
                .map(|column| {
                    let parts: Vec<&dyn Array> =
                        keys.iter().map(|key| key[column].as_ref()).collect();
                    concat(&parts)
                })
                .collect::<Result<Vec<_>, _>>()?;
            run_order(&columns)?
        };
        drop(keys);
        // The concatenated key and the sort's pairs are freed; the order is kept
        // until the run has been emitted.
        self.reservation
            .shrink(scratch.saturating_sub(order.get_array_memory_size()));
        self.sealed = Some(SortedRun {
            batches,
            starts,
            order,
            emitted: 0,
        });
        Ok(())
    }
}

/// The order to emit a run's rows in: ascending by each key column in turn,
/// NULLs first.
fn run_order(columns: &[ArrowArrayRef]) -> DFResult<UInt32Array> {
    let options = Some(SortOptions {
        descending: false,
        nulls_first: true,
    });
    let Some((leading, rest)) = columns.split_first() else {
        return Err(exec_datafusion_err!(
            "Vortex run sort needs at least one key column"
        ));
    };
    if rest.is_empty() {
        return Ok(sort_to_indices(leading, options, None)?);
    }
    let columns: Vec<SortColumn> = columns
        .iter()
        .map(|values| SortColumn {
            values: Arc::clone(values),
            options,
        })
        .collect();
    // A trailing key column the lexicographic comparator cannot order costs the
    // run its order on the trailing columns, never the write.
    match lexsort_to_indices(&columns, None) {
        Ok(order) => Ok(order),
        Err(_) => Ok(sort_to_indices(leading, options, None)?),
    }
}

/// A single shard writer: drains its receiver, rolling output files by
/// compressed size (tracked live on the first file, and combined with the
/// learned ratio thereafter, independent per shard), and returns the files it
/// wrote. On error it cleans up its own active + finished files before
/// returning; the caller aggregates across shards.
#[expect(clippy::too_many_arguments)]
async fn run_shard_writer(
    writer: FileWriterConfig,
    object_store: Arc<dyn ObjectStore>,
    dtype: DType,
    mut receiver: futures::channel::mpsc::Receiver<RecordBatch>,
    target: Option<u64>,
    write_id: String,
    base_output_path: ListingTableUrl,
    extension: String,
    single_file_output: bool,
    shard_id: usize,
    num_shards: usize,
    write_observer: Option<Arc<dyn VortexWriteObserver>>,
    mut run_sort: Option<RunSorter>,
    mut encoding: Option<ShardEncoding>,
) -> DFResult<Vec<StagedFile>> {
    let mut results: Vec<StagedFile> = Vec::new();
    let mut active_writer: Option<ActiveFileWriter> = None;
    let mut uncompressed_bytes_in_file = 0_u64;
    // Physical rows already appended to the ACTIVE file. Reset with the file, so
    // it is the file-local position of the next batch's first row.
    let mut rows_in_file = 0_u64;
    let mut file_index = 0_usize;
    let mut compression_estimate = CompressionEstimate::identity();

    let write_result: DFResult<()> = async {
        loop {
            let incoming = receiver.next().await;
            let drained = incoming.is_none();
            let mut arrived = None;
            match (run_sort.as_mut(), incoming) {
                (None, batch) => arrived = batch,
                (Some(sorter), Some(batch)) => sorter.push(batch)?,
                (Some(sorter), None) => sorter.finish()?,
            }

            loop {
                let next = match run_sort.as_mut() {
                    Some(sorter) => sorter.next_output()?,
                    None => arrived.take(),
                };
                let Some(batch) = next else {
                    break;
                };
                if active_writer.is_none() {
                    let file_path = output_file_path(
                        &base_output_path,
                        file_index,
                        &extension,
                        single_file_output,
                        &write_id,
                        shard_id,
                        num_shards,
                    );
                    active_writer = Some(start_file_writer(
                        &writer,
                        Arc::clone(&object_store),
                        file_path,
                        dtype.clone(),
                        None,
                        write_observer.clone(),
                    ));
                }

                let batch_bytes = batch_uncompressed_bytes(&batch)?;
                // Report placement BEFORE the append: the position is decided by
                // the order batches are written in, and a failed send fails the
                // whole write, so an observer can never be left holding positions
                // for rows that were not written.
                if let Some(observer) = write_observer.as_ref() {
                    let writer = active_writer.as_ref().ok_or_else(|| {
                        exec_datafusion_err!("Missing active file writer while observing a batch")
                    })?;
                    observer.batch_written(&writer.path, rows_in_file, &batch);
                }
                rows_in_file = rows_in_file
                    .checked_add(batch.num_rows() as u64)
                    .ok_or_else(|| {
                        exec_datafusion_err!("Row counter overflow for sink output file")
                    })?;
                send_batch_to_active_writer(&mut active_writer, batch).await?;
                let active_path = active_writer
                    .as_ref()
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "Missing active file writer while updating sink byte counter"
                        )
                    })?
                    .path
                    .as_ref();
                uncompressed_bytes_in_file = uncompressed_bytes_in_file
                    .checked_add(batch_bytes)
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "Uncompressed byte counter overflow for sink output file {active_path}"
                        )
                    })?;

                if let Some(target) = target {
                    let observed_compressed_bytes = active_writer.as_ref().map_or(0, |writer| {
                        writer.rotation_bytes(uncompressed_bytes_in_file)
                    });
                    if compression_estimate.should_rotate(
                        observed_compressed_bytes,
                        uncompressed_bytes_in_file,
                        target,
                    )? {
                        let writer = active_writer.take().ok_or_else(|| {
                            exec_datafusion_err!(
                                "Missing active file writer while finalizing rotated output file"
                            )
                        })?;
                        let file = finish_file_writer(writer).await?;
                        if uncompressed_bytes_in_file > 0 {
                            compression_estimate = CompressionEstimate::from_file_sizes(
                                file.summary.size(),
                                uncompressed_bytes_in_file,
                            )?;
                        }

                        results.push(file);
                        uncompressed_bytes_in_file = 0;
                        // Positions are file-local, so the counter resets with the file.
                        rows_in_file = 0;
                        file_index += 1;
                    }
                }
            }

            if drained {
                break;
            }
        }

        // The shard's last file: once it is encoded the shard is done
        // encoding, so it spends its token before the file's last upload step
        // (a rolled file above uploads while the shard still encodes).
        if let Some(writer) = active_writer.take() {
            results.push(finish_last_file_writer(writer, encoding.take()).await?);
        } else if let Some(encoding) = encoding.take() {
            encoding.encoded();
        }

        Ok(())
    }
    .await;

    if let Err(err) = write_result {
        abort_failed_write(active_writer.into_iter().collect(), results).await;
        return Err(err);
    }

    Ok(results)
}

/// Generate a numbered file path from an existing path for size-based splitting.
///
/// Given `base/file.vortex`, produces `base/file_00000.vortex`.
/// If the path has no recognized extension, appends `_00000.{extension}`.
fn numbered_path(original: &Path, index: usize, extension: &str) -> Path {
    let s = original.to_string();
    let suffix = format!(".{extension}");
    if let Some(stem) = s.strip_suffix(&suffix) {
        Path::from(format!("{stem}_{index:05}{suffix}"))
    } else {
        Path::from(format!("{s}_{index:05}.{extension}"))
    }
}
/// The Vortex dtype a file written with `schema` holds.
fn writer_dtype(session: &VortexSession, schema: &Schema) -> DFResult<DType> {
    session.arrow().from_arrow_schema(schema).map_err(|e| {
        exec_datafusion_err!("Failed to convert the write schema to a Vortex type: {e}")
    })
}

/// Start a task that encodes the batches sent to it into a Vortex file at
/// `path` and stages it. The task holds `encoders` until it ends or is
/// dropped, so they outlast the work they pay for. It reports the staged file to
/// `observer`.
fn start_file_writer(
    writer: &FileWriterConfig,
    object_store: Arc<dyn ObjectStore>,
    path: Path,
    dtype: DType,
    encoders: Option<Arc<TakenEncoders>>,
    observer: Option<Arc<dyn VortexWriteObserver>>,
) -> ActiveFileWriter {
    // Use a small bounded channel to enforce backpressure and avoid unbounded buffering.
    let (sender, receiver) = futures::channel::mpsc::channel::<RecordBatch>(1);
    let writer = writer.clone();
    let path_for_task = path.clone();
    let (encoded_tx, encoded) = futures::channel::oneshot::channel::<()>();
    let write_options = writer.write_options();
    let backpressure = write_options.backpressure();

    let task = tokio::spawn(async move {
        // Bound first, so it is dropped last: after the encoder and the upload,
        // whether the task ends or is aborted.
        let _encoders = encoders;
        let mut object_writer =
            StagedObjectWrite::new(object_store, path_for_task.clone(), writer.upload)
                .await
                .map_err(|e| upload_error("start the upload for", &path_for_task, e))?
                .with_staging_budget(writer.staging_budget.clone());

        let array_session = writer.session.clone();
        // A sorted write checks this file's rows as they pass to the encoder;
        // the footer's attestation is written only when every row was checked.
        let mut verifier: Option<Box<dyn RowOrderChecker>> = None;
        let sorted = writer.sorted.clone();
        let stream = receiver.map(move |rb| {
            if let Some(order) = &sorted {
                let verifier = match &mut verifier {
                    Some(verifier) => verifier,
                    None => verifier.insert(
                        order
                            .checker(&rb.schema())
                            .map_err(|e| vortex_err!("{e}"))?,
                    ),
                };
                verifier.check(&rb).map_err(|e| vortex_err!("{e}"))?;
            }
            let schema = rb.schema();
            // Vortex fills nulls in required columns with zero. Dictionary values can be
            // null even when all their keys are valid.
            for (field, column) in schema.fields().iter().zip(rb.columns()) {
                if !field.is_nullable() && column.logical_null_count() != 0 {
                    return Err(vortex_err!(
                        "Column '{}' is declared as non-nullable but contains null values",
                        field.name()
                    ));
                }
            }
            array_session.arrow().from_arrow_record_batch(rb, &schema)
        });
        let stream_adapter = ArrayStreamAdapter::new(dtype, stream);

        let summary = write_options
            .write(&mut object_writer, stream_adapter)
            .await
            .map_err(|e| upload_error("write Vortex file", &path_for_task, e))?;
        // Encoded: what is left is the upload's last step (the one PUT of a
        // small file, or a multipart upload's remaining parts and completion).
        // The receiver may be gone; the write is then not waiting on it.
        let _ = encoded_tx.send(());

        // Stage, but do not publish: the file stays invisible until the whole
        // write succeeds (see `publish_staged_files`).
        VortexWrite::shutdown(&mut object_writer)
            .await
            .map_err(|e| upload_error("stage Vortex file", &path_for_task, e))?;
        let digest = object_writer.digest(summary.size());
        if let Some(observer) = &observer {
            observer.file_staged(&path_for_task, summary.footer());
        }
        Ok(StagedFile {
            path: path_for_task,
            summary,
            write: object_writer,
            digest,
        })
    });

    ActiveFileWriter {
        path,
        sender,
        backpressure,
        task,
        encoded,
    }
}

/// Abort a failed write: cancel each active writer task (dropping its upload
/// aborts it) and abort every staged file. Nothing was published, so nothing
/// is deleted and an existing object at the destination survives.
async fn abort_failed_write(active_writers: Vec<ActiveFileWriter>, staged: Vec<StagedFile>) {
    for writer in active_writers {
        writer.task.abort();
        if let Ok(Ok(file)) = writer.task.await {
            // The task finished staging before the abort landed.
            abort_staged_files(vec![file]).await;
        }
    }
    abort_staged_files(staged).await;
}

/// Send a batch to the shard's active encoder task. A failed send means that
/// task already dropped its receiver — i.e. it exited, ~always with an error —
/// so finish the writer to surface that real error (e.g. a disk-full write)
/// instead of the generic "receiver is gone" send failure. Takes the writer
/// slot so the dead writer is consumed and its task joined exactly once, never
/// double-joined by later cleanup.
async fn send_batch_to_active_writer(
    active_writer: &mut Option<ActiveFileWriter>,
    batch: RecordBatch,
) -> DFResult<()> {
    let writer = active_writer
        .as_mut()
        .ok_or_else(|| exec_datafusion_err!("Missing active file writer for sink output"))?;
    if writer.sender.send(batch).await.is_ok() {
        return Ok(());
    }
    let writer = active_writer
        .take()
        .ok_or_else(|| exec_datafusion_err!("Missing active file writer after failed send"))?;
    Err(failed_send_error(writer).await)
}

/// The error behind a failed send to `writer`: its task already dropped the
/// receiver, so joining it yields the real error (e.g. a disk-full write).
async fn failed_send_error(writer: ActiveFileWriter) -> datafusion_common::DataFusionError {
    let path = writer.path.clone();
    match finish_file_writer(writer).await {
        Ok(file) => {
            abort_staged_files(vec![file]).await;
            exec_datafusion_err!(
                "Vortex writer task for '{path}' exited before consuming all input"
            )
        }
        Err(real) => real,
    }
}

/// [`finish_file_writer`] for a shard's last file: `encoding`, if any, is spent
/// once the file is encoded, before its last upload step, or once the task ends
/// without encoding it (it failed; the write fails with it).
async fn finish_last_file_writer(
    mut writer: ActiveFileWriter,
    encoding: Option<ShardEncoding>,
) -> DFResult<StagedFile> {
    if let Some(encoding) = encoding {
        writer.sender.close_channel();
        // `Err` means the task dropped the sender without encoding the file.
        let _ = (&mut writer.encoded).await;
        encoding.encoded();
    }
    finish_file_writer(writer).await
}

async fn finish_file_writer(mut writer: ActiveFileWriter) -> DFResult<StagedFile> {
    writer.sender.close_channel();
    match writer.task.await {
        Ok(result) => result,
        Err(e) => Err(exec_datafusion_err!(
            "Vortex writer task for '{}' failed to join: {e}",
            writer.path
        )),
    }
}

fn batch_uncompressed_bytes(batch: &RecordBatch) -> DFResult<u64> {
    // Measure the *logical* bytes of this batch's rows, not the footprint of the
    // backing buffers. `RecordBatch::get_array_memory_size` counts whole
    // buffers, so a sliced column — e.g. a hash-partitioned sub-batch that
    // shares its parent's buffers — reports the entire parent buffer regardless
    // of how many rows the slice actually covers. That over-counts the size-based
    // file-roll heuristic and rolls output files far below the target size (it
    // multiplied the merge's file count under DataFusion 54, where the merge
    // read hands the writer such sliced sub-batches). `slice_memory_size`
    // counts only the portion of each buffer the slice references, so the
    // estimate scales with the rows actually written.
    let total = arrow_tools::record_batch::slice_memory_size(batch);
    u64::try_from(total)
        .map_err(|_| exec_datafusion_err!("RecordBatch slice size does not fit in u64: {total}"))
}

fn remove_partition_columns(
    batch: &RecordBatch,
    partition_column_names: &[String],
) -> DFResult<RecordBatch> {
    let partition_name_set = partition_column_names
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let projection = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| {
            (!partition_name_set.contains(field.name().as_str())).then_some(index)
        })
        .collect::<Vec<_>>();

    if projection.is_empty() {
        let schema = Schema::empty();
        let options = RecordBatchOptions::default().with_row_count(Some(batch.num_rows()));
        return Ok(RecordBatch::try_new_with_options(
            Arc::new(schema),
            vec![],
            &options,
        )?);
    }

    Ok(batch.project(&projection)?)
}

/// Build the output path for a rolling write.
///
/// With a single shard (`num_shards <= 1`) the historical
/// `{write_id}_{file_index:05}` scheme is used; with multiple shards the path
/// gains a `_p{shard_id:03}` segment so concurrent shards never collide while
/// keeping a single `write_id` per statement.
fn output_file_path(
    base_output_path: &ListingTableUrl,
    file_index: usize,
    extension: &str,
    single_file_output: bool,
    write_id: &str,
    shard_id: usize,
    num_shards: usize,
) -> Path {
    if single_file_output {
        if file_index == 0 {
            return base_output_path.prefix().clone();
        }
        return numbered_path(base_output_path.prefix(), file_index, extension);
    }

    let mut base = base_output_path.prefix().to_string();
    if !base.ends_with('/') {
        base.push('/');
    }
    if num_shards > 1 {
        Path::from(format!(
            "{base}{write_id}_p{shard_id:03}_{file_index:05}.{extension}"
        ))
    } else {
        Path::from(format!("{base}{write_id}_{file_index:05}.{extension}"))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use datafusion::arrow::array::Int8Array;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::array::StringViewArray;
    use datafusion::assert_batches_sorted_eq;
    use datafusion::datasource::DefaultTableSource;
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::logical_expr::Values;
    use datafusion_common::ScalarValue;
    use datafusion_common::exec_datafusion_err;
    use datafusion_datasource::ListingTableUrl;
    use datafusion_datasource::file_format::format_as_file_type;
    use futures::TryStreamExt;
    use rstest::rstest;
    use tokio::sync::oneshot;
    use tokio::time::Duration;

    use std::collections::HashMap;
    use std::collections::HashSet;

    use arrow_schema::SchemaRef;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion_execution::SendableRecordBatchStream;
    use datafusion_execution::memory_pool::GreedyMemoryPool;
    use datafusion_execution::memory_pool::MemoryConsumer;
    use datafusion_execution::memory_pool::MemoryPool;
    use datafusion_execution::memory_pool::UnboundedMemoryPool;
    use datafusion_physical_expr::PhysicalExprRef;
    use datafusion_physical_expr::expressions::Column;
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path;
    use vortex::VortexSessionDefault;
    use vortex::file::WriteSummary;
    use vortex::session::VortexSession;

    use crate::common_tests::TestSessionContext;
    use crate::persistent::VortexFormatFactory;
    use crate::persistent::VortexTableOptions;
    use crate::persistent::sink::ActiveFileWriter;
    use crate::persistent::sink::RUN_SORT_OUTPUT_ROWS;
    use crate::persistent::sink::RangeImbalanceGuard;
    use crate::persistent::sink::RunSorter;
    use crate::persistent::sink::ShardSpec;
    use crate::persistent::sink::WriteOutputOptions;
    use crate::persistent::sink::WrittenFile;
    use crate::persistent::sink::batch_uncompressed_bytes;
    use crate::persistent::sink::finish_file_writer;
    use crate::persistent::sink::get_record_batch_memory_size;
    use crate::persistent::sink::range_partition;
    use crate::persistent::sink::run_sort_supports;
    use crate::persistent::sink::sort_scratch_bytes_per_row;
    use crate::persistent::sink::write_record_batch_stream_to_files;
    use crate::persistent::upload::FileUpload;
    use crate::persistent::upload::recording_store::RecordingStore as UploadRecordingStore;

    /// A file the sink writes records each numeric column's sum in its statistics, exactly,
    /// and a string column, which has no sum, keeps its bounds.
    ///
    /// Vortex leaves `Sum` out of a file's statistics by default; Cayenne answers
    /// whole-table `SUM` and `AVG` from it, so every write asks for it.
    #[tokio::test]
    async fn a_written_file_records_its_column_sums() -> anyhow::Result<()> {
        use datafusion_physical_plan::{StatisticsArgs, StatisticsContext};

        let ctx = TestSessionContext::new(true);
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE sums (n BIGINT NOT NULL, s VARCHAR NOT NULL) \
                 STORED AS vortex LOCATION '/sums/'",
            )
            .await?
            .collect()
            .await?;
        ctx.session
            .sql(
                "INSERT INTO sums SELECT value AS n, CAST(value AS VARCHAR) AS s \
                 FROM generate_series(1, 20000)",
            )
            .await?
            .collect()
            .await?;

        let provider = ctx.session.table_provider("sums").await?;
        let plan = provider.scan(&ctx.session.state(), None, &[], None).await?;
        let stats = StatisticsContext::new().compute(&*plan, &StatisticsArgs::new())?;
        assert_eq!(
            stats.column_statistics[0].sum_value,
            datafusion_common::stats::Precision::Exact(ScalarValue::Int64(Some(
                20_000 * 20_001 / 2
            ))),
            "the file's statistics carry the column's exact sum"
        );
        assert!(
            stats.column_statistics[1].max_value.get_value().is_some(),
            "the string column keeps its bounds"
        );
        Ok(())
    }

    /// The rows `sql` returns, rendered, or the error it fails with.
    async fn rendered_answer(ctx: &TestSessionContext, sql: &str) -> String {
        match async { ctx.session.sql(sql).await?.collect().await }.await {
            Ok(batches) => datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                .map_or_else(|e| format!("FORMAT ERROR {e}"), |t| t.to_string()),
            Err(e) => format!("ERROR {e}"),
        }
    }

    /// The sum a scan of the vortex table `table` reports for its first column.
    async fn reported_sum(
        ctx: &TestSessionContext,
        table: &str,
    ) -> anyhow::Result<datafusion_common::stats::Precision<ScalarValue>> {
        use datafusion_physical_plan::{StatisticsArgs, StatisticsContext};

        let provider = ctx.session.table_provider(table).await?;
        let plan = provider.scan(&ctx.session.state(), None, &[], None).await?;
        let stats = StatisticsContext::new().compute(&*plan, &StatisticsArgs::new())?;
        Ok(stats.column_statistics[0].sum_value.clone())
    }

    /// A column sum that overflows `BIGINT` is never reported as exact: not for a file whose
    /// own rows overflow it (`own`), nor for two files whose sums fit alone and overflow
    /// together (`pair`), right after the write or once the footers are read back from
    /// storage. Two files whose sums fit together (`fits`) do report their exact sum, so the
    /// `pair` check is not passing on sums that are never combined. `DataFusion` answers
    /// `SUM` from an exact sum, so `SUM` and `AVG` over each table have to answer as they do
    /// over the same rows in memory.
    #[tokio::test]
    async fn an_overflowing_column_sum_is_never_reported_exact() -> anyhow::Result<()> {
        use datafusion_common::stats::Precision;
        use object_store::{ObjectStore as _, ObjectStoreExt as _};

        const COLUMNS: &str = "(n BIGINT NOT NULL)";
        // One statement per file.
        let tables: [(&str, &[&str]); 3] = [
            ("own", &["(9223372036854775807), (1)"]),
            ("pair", &["(9223372036854775000)", "(1000)"]),
            ("fits", &["(5)", "(7)"]),
        ];
        let create = |session: &TestSessionContext, table: &str| {
            let sql = format!(
                "CREATE EXTERNAL TABLE {table} {COLUMNS} STORED AS vortex LOCATION '/{table}/'"
            );
            let session = session.session.clone();
            async move { session.sql(&sql).await?.collect().await }
        };
        let ctx = TestSessionContext::new(true);
        for (table, files) in tables {
            create(&ctx, table).await?;
            ctx.session
                .sql(&format!("CREATE TABLE m_{table} {COLUMNS}"))
                .await?
                .collect()
                .await?;
            for values in files {
                for target in [table.to_string(), format!("m_{table}")] {
                    ctx.session
                        .sql(&format!("INSERT INTO {target} VALUES {values}"))
                        .await?
                        .collect()
                        .await?;
                }
            }
        }

        // The same files, read back from storage in a session that has not cached them.
        let reopened = TestSessionContext::new(true);
        let mut listing = ctx.store.list(None);
        while let Some(meta) = futures::StreamExt::next(&mut listing).await {
            let meta = meta?;
            let bytes = ctx.store.get(&meta.location).await?.bytes().await?;
            reopened.store.put(&meta.location, bytes.into()).await?;
        }
        for (table, _) in tables {
            create(&reopened, table).await?;
        }

        for (table, _) in tables {
            for (stage, session) in [("after the write", &ctx), ("read back", &reopened)] {
                let sum = reported_sum(session, table).await?;
                if table == "fits" {
                    assert_eq!(
                        sum,
                        Precision::Exact(ScalarValue::Int64(Some(12))),
                        "{stage}: {table}"
                    );
                } else {
                    assert!(
                        !matches!(sum, Precision::Exact(_)),
                        "{stage}: {table}: an overflowing sum is reported as {sum:?}"
                    );
                }
            }
            for aggregate in ["SUM(n)", "AVG(n)"] {
                let oracle =
                    rendered_answer(&ctx, &format!("SELECT {aggregate} AS x FROM m_{table}")).await;
                for (stage, session) in [("after the write", &ctx), ("read back", &reopened)] {
                    let observed =
                        rendered_answer(session, &format!("SELECT {aggregate} AS x FROM {table}"))
                            .await;
                    assert_eq!(observed, oracle, "{stage}: {table}: {aggregate}");
                }
            }
        }
        Ok(())
    }

    fn split_path(
        base_path: &object_store::path::Path,
        file_index: usize,
        extension: &str,
    ) -> object_store::path::Path {
        let mut base = base_path.to_string();
        if !base.ends_with('/') {
            base.push('/');
        }
        let filename = format!("part-{file_index:05}.{extension}");
        object_store::path::Path::from(format!("{base}{filename}"))
    }

    #[tokio::test]
    async fn test_insert_into_sql() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                    (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/';",
            )
            .await?;

        ctx.session
            .sql("INSERT INTO my_tbl VALUES ('hello', 1), ('world', 2);")
            .await?
            .collect()
            .await?;

        let batches = ctx
            .session
            .sql("SELECT * from my_tbl")
            .await?
            .collect()
            .await?;

        assert_batches_sorted_eq!(
            &[
                "+-------+----+",
                "| c1    | c2 |",
                "+-------+----+",
                "| hello | 1  |",
                "| world | 2  |",
                "+-------+----+",
            ],
            &batches
        );

        Ok(())
    }

    /// Write-time footer-cache population: `write_all` caches each written
    /// file's footer, so the first post-write scan (e.g. right after an
    /// acceleration refresh) skips the cold footer read.
    #[tokio::test]
    async fn test_write_all_populates_file_metadata_cache() -> anyhow::Result<()> {
        use crate::persistent::cache::CachedVortexMetadata;

        let ctx = TestSessionContext::default();
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                    (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/';",
            )
            .await?;

        let cache = ctx
            .session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();

        ctx.session
            .sql("INSERT INTO my_tbl VALUES ('hello', 1), ('world', 2);")
            .await?
            .collect()
            .await?;

        let entries = cache.list_entries();
        assert!(
            !entries.is_empty(),
            "write_all must cache the written files' footers"
        );
        for path in entries.keys() {
            let entry = cache.get(path).expect("entry for listed path");
            // The cached footer is complete: usable without reading the file back.
            let footer = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedVortexMetadata>()
                .expect("cached entry holds Vortex footer metadata")
                .footer();
            assert_eq!(footer.row_count(), 2);
            // The validation meta carries the epoch mtime `synthetic_object_meta`
            // stamps, so recorded-metadata listings can match it.
            assert!(entry.meta.size > 0);
            assert_eq!(entry.meta.last_modified.timestamp(), 0);
            assert_eq!(entry.meta.e_tag, None);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_insert_into_logical_plan() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                    (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/';",
            )
            .await?;

        let my_tbl = ctx.session.table("my_tbl").await?;

        // It's valuable to have two insert code paths because they actually behave slightly differently
        let values = Values {
            schema: Arc::new(my_tbl.schema().clone()),
            values: vec![vec![
                Expr::Literal(ScalarValue::new_utf8view("hello"), None),
                Expr::Literal(42_i32.into(), None),
            ]],
        };

        let tbl_provider = ctx.session.table_provider("my_tbl").await?;

        let logical_plan = LogicalPlanBuilder::insert_into(
            LogicalPlan::Values(values.clone()),
            "my_tbl",
            Arc::new(DefaultTableSource::new(tbl_provider.clone())),
            datafusion::logical_expr::dml::InsertOp::Append,
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let batches = ctx.session.read_table(tbl_provider)?.collect().await?;

        assert_batches_sorted_eq!(
            [
                "+-------+----+",
                "| c1    | c2 |",
                "+-------+----+",
                "| hello | 42 |",
                "+-------+----+",
            ],
            &batches
        );

        Ok(())
    }

    /// A slice of string views keeps all of its parent's value buffers. Counting them would
    /// roll a file per slice.
    #[test]
    fn a_slice_of_string_views_weighs_only_its_views() -> anyhow::Result<()> {
        let values = StringViewArray::from_iter_values((0..100).map(|i| format!("{i:01000}")));
        let batch = RecordBatch::try_from_iter([("v", Arc::new(values) as _)])?;
        assert_eq!(batch_uncompressed_bytes(&batch.slice(40, 2))?, 2 * 16);
        Ok(())
    }

    /// Reproduction by <https://github.com/vortex-data/vortex/issues/4315>.
    /// Uses a 1MB target file size to exercise file splitting behavior.
    ///
    /// File-count lower bounds track the *logical* (slice-scoped) input size
    /// against the 1 MiB target — i.e. roughly one file per target's worth of
    /// data (5 MiB -> 5, 10 MiB -> ~9 after the writer recalibrates its size
    /// estimate from the first finished file). They are intentionally lower than
    /// `bytes / target` would naively suggest: `batch_uncompressed_bytes` now
    /// measures `slice_memory_size` rather than the backing buffers'
    /// `get_array_memory_size`, so sliced scan batches no longer over-count and
    /// roll files below the target size.
    #[rstest]
    #[case(1_000, 1)]
    #[case(5_000_000, 5)]
    #[case(10_000_000, 9)]
    #[tokio::test]
    async fn test_write_large_batch(
        #[case] entries: usize,
        #[case] expected_files: usize,
    ) -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        let opts = VortexTableOptions {
            target_file_size_mb: 1,
            ..Default::default()
        };

        let factory = VortexFormatFactory::new().with_options(opts);

        let values: Vec<i8> = (0..entries)
            .map(|i| i8::try_from(i % 127))
            .collect::<Result<_, _>>()?;

        let data = ctx.session.read_batch(RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int8, false)])),
            vec![Arc::new(Int8Array::from(values))],
        )?)?;

        let logical_plan = LogicalPlanBuilder::copy_to(
            data.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(factory)),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let result = ctx
            .session
            .sql("SELECT COUNT(*) as count FROM '/table/'")
            .await?
            .collect()
            .await?;

        assert_eq!(result.len(), 1);
        let count_batch = &result[0];
        assert_eq!(count_batch.num_rows(), 1);

        let count_value = count_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);

        assert_eq!(
            count_value, entries as i64,
            "Expected {} entries, but found {}",
            entries, count_value
        );

        let file_metas = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        assert!(
            file_metas.len() >= expected_files,
            "Expected at least {expected_files} files for {entries} values, got {}",
            file_metas.len()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_write_large_batch_default_target_is_128mb() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        let entries = 1_000_000;
        let values: Vec<i8> = (0..entries)
            .map(|i| i8::try_from(i % 127))
            .collect::<Result<_, _>>()?;

        let data = ctx.session.read_batch(RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int8, false)])),
            vec![Arc::new(Int8Array::from(values))],
        )?)?;

        let logical_plan = LogicalPlanBuilder::copy_to(
            data.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(VortexFormatFactory::new())),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let file_metas = ctx
            .store
            .list(Some(&"/table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(file_metas.len(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_write_partitioned() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        let _unused = ctx
            .session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                PARTITIONED BY (c1);",
            )
            .await?;

        ctx.session
            .sql("INSERT INTO my_tbl (c1, c2) VALUES ('world', 24), ('world', 25), ('hello', 42);")
            .await?
            .collect()
            .await?;

        let table = ctx.session.table("my_tbl").await?;
        assert_eq!(table.count().await?, 3);

        let location = object_store::path::Path::parse("table/")?;
        let file_metas = ctx
            .store
            .list(Some(&location))
            .try_collect::<Vec<_>>()
            .await?;

        for meta in file_metas.into_iter() {
            let location = meta.location;
            assert!(
                location.prefix_matches(&"c1=hello".into())
                    || location.prefix_matches(&"c1=world".into())
            );
        }

        Ok(())
    }

    #[test]
    fn test_split_path_basic() {
        let path = object_store::path::Path::from("data/output");
        assert_eq!(
            split_path(&path, 0, "vortex").to_string(),
            "data/output/part-00000.vortex"
        );
        assert_eq!(
            split_path(&path, 12, "vortex").to_string(),
            "data/output/part-00012.vortex"
        );
    }

    #[test]
    fn test_split_path_preserves_trailing_slash() {
        let path = object_store::path::Path::from("nested/path/");
        assert_eq!(
            split_path(&path, 3, "vx").to_string(),
            "nested/path/part-00003.vx"
        );
    }

    #[test]
    fn test_numbered_path() {
        use super::numbered_path;

        let path = object_store::path::Path::from("table/c1=alpha/abc123.vortex");
        assert_eq!(
            numbered_path(&path, 0, "vortex").to_string(),
            "table/c1=alpha/abc123_00000.vortex"
        );
        assert_eq!(
            numbered_path(&path, 5, "vortex").to_string(),
            "table/c1=alpha/abc123_00005.vortex"
        );
    }

    #[test]
    fn test_numbered_path_no_extension() {
        use super::numbered_path;

        let path = object_store::path::Path::from("table/output");
        assert_eq!(
            numbered_path(&path, 0, "vortex").to_string(),
            "table/output_00000.vortex"
        );
    }

    #[test]
    fn test_output_file_path_single_file_and_collection() {
        use super::output_file_path;

        let single = ListingTableUrl::parse("file:///tmp/output.vortex")
            .expect("single-file listing table URL should parse");
        assert_eq!(
            output_file_path(&single, 0, "vortex", true, "wid", 0, 1).to_string(),
            "tmp/output.vortex"
        );
        assert_eq!(
            output_file_path(&single, 2, "vortex", true, "wid", 0, 1).to_string(),
            "tmp/output_00002.vortex"
        );

        let collection = ListingTableUrl::parse("file:///tmp/table/")
            .expect("collection listing table URL should parse");
        // Single shard: historical naming (no shard segment).
        assert_eq!(
            output_file_path(&collection, 3, "vortex", false, "wid", 0, 1).to_string(),
            "tmp/table/wid_00003.vortex"
        );
        // Multiple shards: a `_p{shard}` segment disambiguates concurrent shards.
        assert_eq!(
            output_file_path(&collection, 3, "vortex", false, "wid", 1, 4).to_string(),
            "tmp/table/wid_p001_00003.vortex"
        );
    }

    #[tokio::test]
    async fn test_finish_file_writer_waits_for_task_completion() -> anyhow::Result<()> {
        let (sender, receiver) = futures::channel::mpsc::channel::<RecordBatch>(1);
        drop(receiver);

        let (gate_tx, gate_rx) = oneshot::channel::<()>();

        let writer = ActiveFileWriter {
            path: object_store::path::Path::from("table/pending.vortex"),
            sender,
            backpressure: vortex::io::Backpressure::default(),
            task: tokio::spawn(async move {
                let _ = gate_rx.await;
                Err(exec_datafusion_err!(
                    "synthetic writer failure after completion gate"
                ))
            }),
            encoded: futures::channel::oneshot::channel().1,
        };

        let mut finish_fut = Box::pin(finish_file_writer(writer));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut finish_fut)
                .await
                .is_err(),
            "finish_file_writer returned before writer task completed"
        );

        gate_tx
            .send(())
            .map_err(|_| anyhow::anyhow!("failed to release writer completion gate in test"))?;

        let err = match finish_fut.await {
            Ok(_) => {
                return Err(anyhow::anyhow!(
                    "finish_file_writer unexpectedly succeeded after gate release"
                ));
            }
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("synthetic writer failure"),
            "unexpected error: {err}"
        );

        Ok(())
    }

    #[test]
    fn test_remove_partition_columns() -> anyhow::Result<()> {
        use datafusion::arrow::array::ArrayRef;
        use datafusion::arrow::array::StringArray;

        use super::remove_partition_columns;

        let part_col = Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef;
        let val_col = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("part", DataType::Utf8, false),
                Field::new("val", DataType::Int64, false),
            ])),
            vec![Arc::clone(&part_col), Arc::clone(&val_col)],
        )?;

        let out = remove_partition_columns(&batch, &["part".to_string()])?;
        assert_eq!(out.num_columns(), 1);
        assert_eq!(out.schema().field(0).name(), "val");
        assert_eq!(out.num_rows(), 2);
        assert!(Arc::ptr_eq(out.column(0), &val_col));

        Ok(())
    }

    #[test]
    fn test_remove_partition_columns_all_columns_partitioned() -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;

        use super::remove_partition_columns;

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("part", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["x", "y", "z"]))],
        )?;

        let out = remove_partition_columns(&batch, &["part".to_string()])?;
        assert_eq!(out.num_columns(), 0);
        assert_eq!(out.num_rows(), 3);

        Ok(())
    }

    /// Generate `count` pseudo-random i64 values using a simple LCG.
    /// These values resist compression (unlike sequential or modular data),
    /// giving more realistic compressed file sizes.
    fn pseudo_random_i64s(count: usize, seed: i64) -> Vec<i64> {
        let mut v = seed;
        (0..count)
            .map(|_| {
                v = v
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                v
            })
            .collect()
    }

    /// Tests file splitting through the full DataFusion pipeline.
    ///
    /// Writes ~62MB of pseudo-random Int64 data (near 1:1 compression ratio)
    /// via COPY TO with a 16MB target file size. Verifies that exactly 4 files
    /// are produced and each file's compressed size is approximately 16MB.
    ///
    /// This exercises the complete COPY TO write path through DataFusion and
    /// VortexSink, unlike a direct `write_stream_to_files` call.
    #[tokio::test]
    async fn test_file_splitting_62mb_into_4_files() -> anyhow::Result<()> {
        use datafusion::datasource::MemTable;
        use datafusion_datasource::file_format::format_as_file_type;

        let ctx = TestSessionContext::default();

        let target_mb = 16_usize;
        let opts = VortexTableOptions {
            target_file_size_mb: target_mb,
            ..Default::default()
        };
        let factory = VortexFormatFactory::new().with_options(opts);

        let batch_rows = 8192_usize;
        let total_elements = 62 * 1024 * 1024 / 8; // ~8,126,464 i64 values ≈ 62MB Arrow memory
        let num_batches = total_elements / batch_rows;
        let expected_total_rows = (num_batches * batch_rows) as i64;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut batches = Vec::new();
        for i in 0..num_batches {
            let values = pseudo_random_i64s(batch_rows, (i * batch_rows) as i64);
            batches.push(RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?);
        }

        let table = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.session.register_table("source", Arc::new(table))?;

        let source = ctx.session.table("source").await?;
        let logical_plan = LogicalPlanBuilder::copy_to(
            source.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(factory)),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let file_metas = ctx
            .store
            .list(Some(&"/table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(
            file_metas.len(),
            4,
            "Expected 4 files for ~62MB data with {target_mb}MB target, got {} (sizes: {:?})",
            file_metas.len(),
            file_metas.iter().map(|m| m.size).collect::<Vec<_>>()
        );

        let target_bytes = u64::try_from(target_mb * 1024 * 1024)?;
        for meta in &file_metas {
            assert!(
                meta.size > target_bytes / 2,
                "File {} is {}B, expected at least {}B (target/2)",
                meta.location,
                meta.size,
                target_bytes / 2
            );
        }

        // Verify total row count.
        let result = ctx
            .session
            .sql("SELECT COUNT(*) as cnt FROM '/table/'")
            .await?
            .collect()
            .await?;

        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);

        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    /// Tests file splitting with compressible data through the full pipeline.
    ///
    /// Uses low-entropy Int64 values (repeating 0..255) which compress ~8:1 in
    /// Vortex. With the current code that compares Arrow memory size against
    /// `target_file_size`, files are split far too early, producing many tiny
    /// compressed files instead of files that are close to the target.
    ///
    /// For ~32MB of Arrow data (~4MB compressed at 8:1) with a 1MB target:
    ///   - **Correct**: 4 files of ~1MB compressed each
    ///   - **Bug**: 32 files of ~0.125MB compressed each
    #[tokio::test]
    async fn test_file_splitting_compressible_data() -> anyhow::Result<()> {
        use datafusion::datasource::MemTable;
        use datafusion_datasource::file_format::format_as_file_type;

        let ctx = TestSessionContext::default();

        let target_mb = 1_usize;
        let opts = VortexTableOptions {
            target_file_size_mb: target_mb,
            ..Default::default()
        };
        let factory = VortexFormatFactory::new().with_options(opts);

        // Generate low-entropy Int64 values: repeating 0..255.
        // Arrow memory: 4M × 8 bytes = 32MB.
        // Vortex compressed: each value only needs ~1 byte → ~4MB total.
        let total_elements = 4_000_000_usize;
        let batch_rows = 8192_usize;
        let num_batches = total_elements / batch_rows;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut batches = Vec::new();
        for i in 0..num_batches {
            let values: Vec<i64> = (0..batch_rows)
                .map(|j| ((i * batch_rows + j) % 256) as i64)
                .collect();
            batches.push(RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?);
        }

        let table = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.session.register_table("source", Arc::new(table))?;

        let source = ctx.session.table("source").await?;
        let logical_plan = LogicalPlanBuilder::copy_to(
            source.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(factory)),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let file_metas = ctx
            .store
            .list(Some(&"/table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        // With compressible data, there should be few files (not > 10).
        // The buggy code produces many tiny files because it splits on Arrow
        // memory (32MB / 1MB = 32 files) instead of compressed size (~4MB / 1MB = 4 files).
        let total_compressed: u64 = file_metas.iter().map(|m| m.size).sum();
        let target_bytes = u64::try_from(target_mb * 1024 * 1024)?;

        // We should have at most ~(total_compressed / target) + 1 files, not
        // ~(arrow_memory / target) files.
        let max_expected = usize::try_from(total_compressed / target_bytes + 2)?;
        assert!(
            file_metas.len() <= max_expected,
            "Too many files: got {} but total compressed is {}B with {}B target \
             (expected at most {max_expected}). Files are being split on Arrow memory \
             instead of compressed size. Sizes: {:?}",
            file_metas.len(),
            total_compressed,
            target_bytes,
            file_metas.iter().map(|m| m.size).collect::<Vec<_>>()
        );

        // Every file except the first should be reasonably sized. The first
        // file may be smaller because the compression ratio is unknown until
        // the first write completes.
        for meta in file_metas.iter().skip(1) {
            assert!(
                meta.size > target_bytes / 4,
                "File {} is {}B, far below target {}B — splitting on Arrow memory, not compressed size",
                meta.location,
                meta.size,
                target_bytes
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_write_large_batch_target_file_size_disabled() -> anyhow::Result<()> {
        use datafusion::datasource::MemTable;
        use datafusion_datasource::file_format::format_as_file_type;

        let ctx = TestSessionContext::default();

        let opts = VortexTableOptions {
            // Disable sink-side rolling/splitting.
            target_file_size_mb: 0,
            ..Default::default()
        };
        let factory = VortexFormatFactory::new().with_options(opts);

        let rows_per_partition = 300_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut partitions: Vec<Vec<RecordBatch>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            partitions.push(vec![RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?]);
        }

        let table = MemTable::try_new(schema, partitions)?;
        ctx.session.register_table("source", Arc::new(table))?;

        let source = ctx.session.table("source").await?;
        let logical_plan = LogicalPlanBuilder::copy_to(
            source.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(factory)),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let file_metas = ctx
            .store
            .list(Some(&"/table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = file_metas
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id with target size disabled; got {:?} from files: {:?}",
            unique_write_ids,
            file_metas
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );

        assert_eq!(
            file_metas.len(),
            1,
            "Expected exactly one output file when target size is disabled, got {}",
            file_metas.len()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) as cnt FROM '/table/'")
            .await?
            .collect()
            .await?;

        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);

        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    #[tokio::test]
    async fn test_target_file_size_uses_single_sink_input_partition() -> anyhow::Result<()> {
        use datafusion::datasource::MemTable;
        use datafusion_datasource::file_format::format_as_file_type;

        let ctx = TestSessionContext::default();

        let opts = VortexTableOptions {
            // Enable sink-side sizing, but make the threshold large enough
            // that all input data should fit in a single file.
            target_file_size_mb: 512,
            ..Default::default()
        };
        let factory = VortexFormatFactory::new().with_options(opts);

        let rows_per_partition = 300_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        // Build a MemTable with multiple physical input partitions to mimic
        // DataFusion's parallel writer inputs.
        let mut partitions: Vec<Vec<RecordBatch>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            partitions.push(vec![RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?]);
        }

        let table = MemTable::try_new(schema, partitions)?;
        ctx.session.register_table("source", Arc::new(table))?;

        let source = ctx.session.table("source").await?;
        let logical_plan = LogicalPlanBuilder::copy_to(
            source.logical_plan().clone(),
            "/table/".to_string(),
            format_as_file_type(Arc::new(factory)),
            Default::default(),
            vec![],
        )?
        .build()?;

        ctx.session
            .execute_logical_plan(logical_plan)
            .await?
            .collect()
            .await?;

        let file_metas = ctx
            .store
            .list(Some(&"/table".into()))
            .try_collect::<Vec<_>>()
            .await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = file_metas
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id (single sink stream), got {:?} from files: {:?}",
            unique_write_ids,
            file_metas
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );

        assert!(
            file_metas.len() < num_partitions,
            "Expected fewer output files than input partitions after coalescing; got {} files for {num_partitions} input partitions",
            file_metas.len()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) AS cnt FROM '/table/'")
            .await?
            .collect()
            .await?;

        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);
        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    #[tokio::test]
    async fn test_insert_sql_target_size_multi_partition_source_single_write_id()
    -> anyhow::Result<()> {
        use datafusion::datasource::MemTable;

        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (a BIGINT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                OPTIONS(target_file_size_mb '64');",
            )
            .await?;

        let rows_per_partition = 300_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut partitions: Vec<Vec<RecordBatch>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            partitions.push(vec![RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?]);
        }

        let source = MemTable::try_new(schema, partitions)?;
        ctx.session.register_table("source", Arc::new(source))?;

        ctx.session
            .sql("INSERT INTO my_tbl SELECT a FROM source")
            .await?
            .collect()
            .await?;

        let all_files = ctx.store.list(None).try_collect::<Vec<_>>().await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = all_files
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id, got {:?} from files: {:?}",
            unique_write_ids,
            all_files
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );
        assert!(
            all_files.len() < num_partitions,
            "Expected fewer files than input partitions; got {} files for {num_partitions} input partitions",
            all_files.len()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) AS cnt FROM my_tbl")
            .await?
            .collect()
            .await?;
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);
        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    #[tokio::test]
    async fn test_insert_sql_streaming_source_single_write_id() -> anyhow::Result<()> {
        use arrow_schema::SchemaRef;
        use datafusion::catalog::streaming::StreamingTable;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::streaming::PartitionStream;
        use futures::stream;

        #[derive(Debug)]
        struct StaticPartitionStream {
            schema: SchemaRef,
            batch: RecordBatch,
        }

        impl PartitionStream for StaticPartitionStream {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(
                &self,
                _ctx: Arc<datafusion::execution::TaskContext>,
            ) -> datafusion::physical_plan::SendableRecordBatchStream {
                let schema = Arc::clone(&self.schema);
                let batch = self.batch.clone();
                Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::iter(vec![Ok(batch)]),
                ))
            }
        }

        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (a BIGINT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                OPTIONS(target_file_size_mb '64');",
            )
            .await?;

        let rows_per_partition = 300_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))])?;

            partitions.push(Arc::new(StaticPartitionStream {
                schema: schema.clone(),
                batch,
            }));
        }

        let source = StreamingTable::try_new(schema, partitions)?;
        ctx.session
            .register_table("source_stream", Arc::new(source))?;

        ctx.session
            .sql("INSERT INTO my_tbl SELECT a FROM source_stream")
            .await?
            .collect()
            .await?;

        let all_files = ctx.store.list(None).try_collect::<Vec<_>>().await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = all_files
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id for streaming source insert, got {:?} from files: {:?}",
            unique_write_ids,
            all_files
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) AS cnt FROM my_tbl")
            .await?
            .collect()
            .await?;
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);
        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    #[tokio::test]
    async fn test_listing_table_direct_insert_into_streaming_exec_single_write_id()
    -> anyhow::Result<()> {
        use arrow_schema::SchemaRef;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::streaming::PartitionStream;
        use datafusion::physical_plan::streaming::StreamingTableExec;
        use datafusion_expr::dml::InsertOp;
        use futures::stream;

        #[derive(Debug)]
        struct StaticPartitionStream {
            schema: SchemaRef,
            batch: RecordBatch,
        }

        impl PartitionStream for StaticPartitionStream {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(
                &self,
                _ctx: Arc<datafusion::execution::TaskContext>,
            ) -> datafusion::physical_plan::SendableRecordBatchStream {
                let schema = Arc::clone(&self.schema);
                let batch = self.batch.clone();
                Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::iter(vec![Ok(batch)]),
                ))
            }
        }

        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (a BIGINT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                OPTIONS(target_file_size_mb '64');",
            )
            .await?;

        let table_provider = ctx.session.table_provider("my_tbl").await?;

        let rows_per_partition = 300_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))])?;

            partitions.push(Arc::new(StaticPartitionStream {
                schema: schema.clone(),
                batch,
            }));
        }

        let input = Arc::new(StreamingTableExec::try_new(
            schema,
            partitions,
            None,
            Vec::new(),
            false,
            None,
        )?) as Arc<dyn ExecutionPlan>;

        let plan = table_provider
            .insert_into(&ctx.session.state(), input, InsertOp::Append)
            .await?;
        let _count_batches = collect(plan, ctx.session.task_ctx()).await?;

        let all_files = ctx.store.list(None).try_collect::<Vec<_>>().await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = all_files
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id for direct insert_into streaming exec, got {:?} from files: {:?}",
            unique_write_ids,
            all_files
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) AS cnt FROM my_tbl")
            .await?
            .collect()
            .await?;
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);
        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    #[tokio::test]
    async fn test_listing_table_direct_insert_into_unbounded_streaming_exec_single_write_id()
    -> anyhow::Result<()> {
        use arrow_schema::SchemaRef;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::streaming::PartitionStream;
        use datafusion::physical_plan::streaming::StreamingTableExec;
        use datafusion_expr::dml::InsertOp;
        use futures::stream;

        #[derive(Debug)]
        struct StaticPartitionStream {
            schema: SchemaRef,
            batch: RecordBatch,
        }

        impl PartitionStream for StaticPartitionStream {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(
                &self,
                _ctx: Arc<datafusion::execution::TaskContext>,
            ) -> datafusion::physical_plan::SendableRecordBatchStream {
                let schema = Arc::clone(&self.schema);
                let batch = self.batch.clone();
                Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    stream::iter(vec![Ok(batch)]),
                ))
            }
        }

        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (a BIGINT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                OPTIONS(target_file_size_mb '64');",
            )
            .await?;

        let table_provider = ctx.session.table_provider("my_tbl").await?;

        let rows_per_partition = 100_000_usize;
        let num_partitions = 8_usize;
        let expected_total_rows = (rows_per_partition * num_partitions) as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));

        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        for p in 0..num_partitions {
            let values = pseudo_random_i64s(rows_per_partition, (p * rows_per_partition) as i64);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))])?;

            partitions.push(Arc::new(StaticPartitionStream {
                schema: schema.clone(),
                batch,
            }));
        }

        let input = Arc::new(StreamingTableExec::try_new(
            schema,
            partitions,
            None,
            Vec::new(),
            true,
            None,
        )?) as Arc<dyn ExecutionPlan>;

        let plan = table_provider
            .insert_into(&ctx.session.state(), input, InsertOp::Append)
            .await?;
        let _count_batches = collect(plan, ctx.session.task_ctx()).await?;

        let all_files = ctx.store.list(None).try_collect::<Vec<_>>().await?;

        let unique_write_ids: vortex_utils::aliases::hash_set::HashSet<_> = all_files
            .iter()
            .filter_map(|m| {
                m.location
                    .filename()
                    .and_then(|name| name.split_once('_'))
                    .map(|(prefix, _)| prefix.to_string())
            })
            .collect();

        assert_eq!(
            unique_write_ids.len(),
            1,
            "Expected one write_id for unbounded streaming insert, got {:?} from files: {:?}",
            unique_write_ids,
            all_files
                .iter()
                .map(|m| format!("{}: {}B", m.location, m.size))
                .collect::<Vec<_>>()
        );

        let result = ctx
            .session
            .sql("SELECT COUNT(*) AS cnt FROM my_tbl")
            .await?
            .collect()
            .await?;
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be an Int64Array")
            .value(0);
        assert_eq!(count, expected_total_rows, "Total row count mismatch");

        Ok(())
    }

    // ---- Intra-write sharding (parallel encode) ---------------------------
    //
    // Drive `write_record_batch_stream_to_files` directly with an explicit
    // `ShardSpec` — the same fan-out the Cayenne accelerator selects via
    // `VortexFormat::with_write_shard`. Covers the file-count / naming contract,
    // round-trip correctness, PK-hash clustering, per-shard rolling, and
    // cleanup-on-error.

    const SHARD_WRITE_ID: &str = "testwriteid";

    fn batches_to_stream(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> SendableRecordBatchStream {
        let stream = futures::stream::iter(
            batches
                .into_iter()
                .map(Ok::<RecordBatch, datafusion_common::DataFusionError>),
        );
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    async fn run_sharded_write(
        store: Arc<dyn object_store::ObjectStore>,
        schema: SchemaRef,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        shard_spec: ShardSpec,
    ) -> datafusion_common::Result<Vec<(Path, WriteSummary)>> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        run_sharded_write_with_pool(store, schema, data, target_file_size, shard_spec, &pool).await
    }

    async fn run_sharded_write_with_pool(
        store: Arc<dyn object_store::ObjectStore>,
        schema: SchemaRef,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        shard_spec: ShardSpec,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> datafusion_common::Result<Vec<(Path, WriteSummary)>> {
        run_sharded_write_uploading(
            store,
            schema,
            data,
            target_file_size,
            shard_spec,
            memory_pool,
            FileUpload::Multipart,
        )
        .await
        .map(without_digests)
    }

    fn without_digests(files: Vec<WrittenFile>) -> Vec<(Path, WriteSummary)> {
        files
            .into_iter()
            .map(|file| (file.path, file.summary))
            .collect()
    }

    async fn run_sharded_write_uploading(
        store: Arc<dyn object_store::ObjectStore>,
        schema: SchemaRef,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        shard_spec: ShardSpec,
        memory_pool: &Arc<dyn MemoryPool>,
        upload: FileUpload,
    ) -> datafusion_common::Result<Vec<WrittenFile>> {
        let session = VortexSession::default();
        let dtype = super::writer_dtype(&session, &schema)?;
        let base = ListingTableUrl::parse("file:///table/")
            .expect("file:///table/ should parse as a listing url");
        write_record_batch_stream_to_files(
            super::FileWriterConfig {
                expected_etags: false,
                session,
                strategy: None,
                upload,
                staging_budget: super::StagingBudget::default(),
                sorted: None,
            },
            store,
            dtype,
            data,
            &WriteOutputOptions {
                base_output_path: &base,
                target_file_size,
                extension: "vortex",
                write_id: SHARD_WRITE_ID,
                partition_column_names: &[],
                keep_partition_by_columns: false,
                shard_spec: &shard_spec,
                memory_pool,
                write_observer: None,
                encode_lease: None,
            },
        )
        .await
    }

    /// An [`object_store::ObjectStore`] that delegates to `inner` but fails
    /// every write whose path contains `fail_marker`. Used to make a single
    /// shard's writer error mid-write so we can assert the demux surfaces that
    /// writer's real error rather than the downstream "receiver is gone" send
    /// failure.
    #[derive(Debug)]
    struct FailWritesContaining {
        inner: Arc<dyn object_store::ObjectStore>,
        fail_marker: String,
    }

    impl std::fmt::Display for FailWritesContaining {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailWritesContaining({})", self.fail_marker)
        }
    }

    impl FailWritesContaining {
        fn injected(&self, location: &Path) -> Option<object_store::Error> {
            location
                .as_ref()
                .contains(self.fail_marker.as_str())
                .then(|| object_store::Error::Generic {
                    store: "FailWritesContaining",
                    source: "injected shard write failure".into(),
                })
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FailWritesContaining {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            match self.injected(location) {
                Some(e) => Err(e),
                None => self.inner.put_opts(location, payload, opts).await,
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            match self.injected(location) {
                Some(e) => Err(e),
                None => self.inner.put_multipart_opts(location, opts).await,
            }
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        // object_store 0.13 moved `delete`/`copy`/`copy_if_not_exists` to
        // `ObjectStoreExt`; the base trait requires `delete_stream` and
        // `copy_opts` instead — delegate both.
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// The `_p{shard:03}` segment of a sharded output path, if present.
    fn shard_segment(path: &Path) -> Option<String> {
        let marker = format!("{SHARD_WRITE_ID}_p");
        path.as_ref()
            .split(marker.as_str())
            .nth(1)
            .and_then(|rest| rest.get(..3).map(str::to_string))
    }

    fn one_col_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
    }

    fn one_col_batch(schema: &SchemaRef, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(values))])
            .expect("single-column i64 batch")
    }

    fn two_col_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Int64, false),
            Field::new("item", DataType::Int64, false),
        ]))
    }

    fn two_col_batch(schema: &SchemaRef, tenants: Vec<i64>, items: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(tenants)),
                Arc::new(Int64Array::from(items)),
            ],
        )
        .expect("two-column i64 batch")
    }

    /// Range partitioning must split EVERY batch across the shards it spans.
    ///
    /// This is the property that makes it usable where contiguous whole-batch
    /// runs are not: the sink's shard and file channels are depth-1, so a router
    /// that sent each batch to a single shard would leave the other encoders
    /// idle until the current one drained. Splitting row-wise feeds all of them
    /// from the first batch.
    #[test]
    fn range_partition_splits_one_batch_across_every_shard() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let batch = one_col_batch(&schema, (0..100_i64).collect());
        let expr: PhysicalExprRef = Arc::new(Column::new("a", 0));

        let mut assignments = Vec::new();
        range_partition(
            batch,
            &expr,
            &[
                ScalarValue::Int64(Some(25)),
                ScalarValue::Int64(Some(50)),
                ScalarValue::Int64(Some(75)),
            ],
            &mut assignments,
        )?;

        assert_eq!(
            assignments.len(),
            4,
            "one batch spanning the domain must reach all four encoders"
        );
        let total: usize = assignments.iter().map(|(_, b)| b.num_rows()).sum();
        assert_eq!(total, 100, "no row may be dropped or duplicated");

        // Each shard owns a disjoint, ascending slice — that is what keeps a
        // file's zone maps narrow enough to prune.
        let mut ranges: Vec<(usize, i64, i64)> = assignments
            .iter()
            .map(|(shard, b)| {
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("i64 column");
                let values: Vec<i64> = col.iter().flatten().collect();
                (
                    *shard,
                    *values.iter().min().expect("non-empty"),
                    *values.iter().max().expect("non-empty"),
                )
            })
            .collect();
        ranges.sort_by_key(|(shard, _, _)| *shard);
        assert_eq!(
            ranges,
            vec![(0, 0, 25), (1, 26, 50), (2, 51, 75), (3, 76, 99)],
            "shards must tile the key domain in ascending, disjoint slices"
        );
        Ok(())
    }

    /// A batch entirely inside one shard's slice is forwarded whole, and NULL
    /// keys collect on shard 0 rather than scattering.
    #[test]
    fn range_partition_handles_single_shard_batches_and_nulls() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let expr: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let bounds = [ScalarValue::Int64(Some(10))];

        let mut assignments = Vec::new();
        range_partition(
            one_col_batch(&schema, vec![50, 60, 70]),
            &expr,
            &bounds,
            &mut assignments,
        )?;
        assert_eq!(assignments.len(), 1);
        assert_eq!(
            assignments[0].0, 1,
            "all rows above the bound share a shard"
        );
        assert_eq!(assignments[0].1.num_rows(), 3);

        let nullable = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let with_nulls = RecordBatch::try_new(
            Arc::clone(&nullable),
            vec![Arc::new(Int64Array::from(vec![None, Some(99_i64), None]))],
        )?;
        let mut assignments = Vec::new();
        range_partition(with_nulls, &expr, &bounds, &mut assignments)?;
        let null_shard = assignments
            .iter()
            .find(|(_, b)| b.num_rows() == 2)
            .expect("the two NULL rows land together");
        assert_eq!(null_shard.0, 0, "NULL keys collect on shard 0");
        Ok(())
    }

    /// Routing changed, so pin the invariant that matters most: every input row
    /// reaches exactly one shard.
    #[tokio::test]
    async fn test_range_sharding_preserves_every_row() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        let batches: Vec<RecordBatch> = (0i64..12)
            .map(|i| one_col_batch(&schema, (i * 16..(i + 1) * 16).collect()))
            .collect();

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Range {
                expr: Arc::new(Column::new("a", 0)),
                hash_exprs: vec![Arc::new(Column::new("a", 0))],
                bounds: vec![
                    ScalarValue::Int64(Some(48)),
                    ScalarValue::Int64(Some(96)),
                    ScalarValue::Int64(Some(144)),
                ],
                partitions: 4,
                run_sort_bytes: None,
                hash_fallback: false,
            },
        )
        .await?;

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 12 * 16, "no row may be dropped or duplicated");

        let segments: HashSet<String> = results
            .iter()
            .filter_map(|(p, _)| shard_segment(p))
            .collect();
        assert_eq!(
            segments.len(),
            4,
            "a write spanning the bounds must reach all four shards, got files {:?}",
            results
                .iter()
                .map(|(p, _)| p.to_string())
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    fn int64_values(batches: &[RecordBatch]) -> Vec<Option<i64>> {
        batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("a column should be Int64Array");
                column.iter().collect::<Vec<_>>()
            })
            .collect()
    }

    fn run_sorter(max_bytes: u64, pool: &Arc<dyn MemoryPool>) -> RunSorter {
        RunSorter::new(
            vec![Arc::new(Column::new("a", 0))],
            max_bytes,
            MemoryConsumer::new("test run sort").register(pool),
        )
    }

    fn drain(sorter: &mut RunSorter) -> anyhow::Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        while let Some(batch) = sorter.next_output()? {
            out.push(batch);
        }
        Ok(out)
    }

    #[test]
    fn run_sorter_emits_each_run_sorted_with_nulls_first() -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let batch = |values: Vec<Option<i64>>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = run_sorter(u64::MAX, &pool);

        sorter.push(batch(vec![Some(5), None, Some(1)])?)?;
        assert!(drain(&mut sorter)?.is_empty(), "a run under budget is held");
        sorter.push(batch(vec![Some(3), Some(9), None])?)?;
        assert!(drain(&mut sorter)?.is_empty(), "a run under budget is held");
        assert!(pool.reserved() > 0, "held rows are charged to the pool");

        sorter.finish()?;
        assert_eq!(
            int64_values(&drain(&mut sorter)?),
            vec![None, None, Some(1), Some(3), Some(5), Some(9)]
        );
        assert_eq!(
            pool.reserved(),
            0,
            "an emitted run releases its reservation"
        );

        // The run is consumed: finishing again emits nothing.
        sorter.finish()?;
        assert_eq!(drain(&mut sorter)?, [] as [RecordBatch; 0]);
        Ok(())
    }

    #[test]
    fn run_sorter_emits_a_run_once_it_reaches_its_byte_budget() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let budget = get_record_batch_memory_size(&one_col_batch(&schema, (0..100).collect()))
            .saturating_mul(2);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = run_sorter(u64::try_from(budget)?, &pool);

        sorter.push(one_col_batch(&schema, (100..200).rev().collect()))?;
        assert_eq!(drain(&mut sorter)?, [] as [RecordBatch; 0]);
        sorter.push(one_col_batch(&schema, (0..100).rev().collect()))?;
        let out = drain(&mut sorter)?;
        assert_eq!(
            int64_values(&out),
            (0..200).map(Some).collect::<Vec<_>>(),
            "the second batch fills the budget and seals one sorted run"
        );
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// A run is emitted in `RUN_SORT_OUTPUT_ROWS` slices interleaved from every
    /// buffered batch, not as one sorted copy of the run.
    #[test]
    fn run_sorter_interleaves_a_large_run_in_output_sized_batches() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = run_sorter(u64::MAX, &pool);
        let total = i64::try_from(RUN_SORT_OUTPUT_ROWS * 2 + 7)?;
        // Scramble the keys across 64 batches so every output slice draws on many.
        let keys: Vec<i64> = (0..total).map(|i| (i * 7919) % total).collect();
        for chunk in keys.chunks(keys.len().div_ceil(64)) {
            sorter.push(one_col_batch(&schema, chunk.to_vec()))?;
            assert_eq!(drain(&mut sorter)?, [] as [RecordBatch; 0]);
        }
        sorter.finish()?;
        let out = drain(&mut sorter)?;
        assert_eq!(
            out.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![RUN_SORT_OUTPUT_ROWS, RUN_SORT_OUTPUT_ROWS, 7]
        );
        assert_eq!(int64_values(&out), (0..total).map(Some).collect::<Vec<_>>());
        Ok(())
    }

    /// When the pool refuses a batch, the rows already admitted are still sorted
    /// and the refused batch is written as it arrived — nothing is lost and
    /// nothing is held beyond the pool.
    #[test]
    fn run_sorter_writes_a_refused_batch_as_it_arrived() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let first = one_col_batch(&schema, vec![3, 1, 2]);
        let second = one_col_batch(&schema, vec![9, 7, 8]);

        // What one batch reserves, measured rather than re-derived.
        let probe: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = run_sorter(u64::MAX, &probe);
        sorter.push(first.clone())?;
        let one_batch = probe.reserved();

        // Room for one batch and its sort, not two.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(one_batch * 3 / 2));
        let mut sorter = run_sorter(u64::MAX, &pool);
        sorter.push(first)?;
        assert_eq!(drain(&mut sorter)?, [] as [RecordBatch; 0]);
        sorter.push(second)?;
        let out = drain(&mut sorter)?;
        assert_eq!(
            int64_values(&out),
            vec![Some(1), Some(2), Some(3), Some(9), Some(7), Some(8)],
            "the admitted run sorted, then the refused batch in arrival order"
        );
        assert_eq!(pool.reserved(), 0);

        // A pool too small for any batch passes every batch through.
        let empty: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
        let mut sorter = run_sorter(u64::MAX, &empty);
        sorter.push(one_col_batch(&schema, vec![6, 4, 5]))?;
        assert_eq!(
            int64_values(&drain(&mut sorter)?),
            vec![Some(6), Some(4), Some(5)]
        );
        sorter.finish()?;
        assert_eq!(drain(&mut sorter)?, [] as [RecordBatch; 0]);
        Ok(())
    }

    #[test]
    fn run_sorter_refuses_rows_while_a_run_is_unwritten() -> anyhow::Result<()> {
        let schema = one_col_schema();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = run_sorter(1, &pool);
        sorter.push(one_col_batch(&schema, vec![2, 1]))?;
        assert!(
            sorter.push(one_col_batch(&schema, vec![4, 3])).is_err(),
            "a sealed run that was not drained must not be replaced"
        );
        assert_eq!(int64_values(&drain(&mut sorter)?), vec![Some(1), Some(2)]);
        Ok(())
    }

    /// Range routing with run sorting must still write every row exactly once,
    /// and each shard's file must hold only its own slice of the key domain, in
    /// sorted runs.
    #[tokio::test]
    async fn test_range_sharding_with_run_sort_round_trips_every_row() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // 0..1000 in a scrambled arrival order, 100 rows per batch.
        let scrambled: Vec<i64> = (0..1000).map(|i| (i * 7919) % 1000).collect();
        let batches: Vec<RecordBatch> = scrambled
            .chunks(100)
            .map(|chunk| one_col_batch(&schema, chunk.to_vec()))
            .collect();
        let per_run = u64::try_from(get_record_batch_memory_size(&batches[0]) * 3)?;

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Range {
                expr: Arc::new(Column::new("a", 0)),
                hash_exprs: vec![Arc::new(Column::new("a", 0))],
                bounds: vec![ScalarValue::Int64(Some(499))],
                partitions: 2,
                run_sort_bytes: Some(per_run),
                hash_fallback: false,
            },
        )
        .await?;

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 1000, "no row may be dropped or duplicated");
        assert_eq!(results.len(), 2, "one file per range shard");

        let got = ctx
            .session
            .sql("SELECT a FROM '/table/' ORDER BY a")
            .await?
            .collect()
            .await?;
        assert_eq!(int64_values(&got), (0..1000).map(Some).collect::<Vec<_>>());

        for (path, _) in &results {
            let values = int64_values(
                &ctx.session
                    .sql(&format!("SELECT a FROM '/{path}'"))
                    .await?
                    .collect()
                    .await?,
            );
            let low_shard = path.as_ref().contains("_p000_");
            assert!(
                values
                    .iter()
                    .all(|v| v.is_some_and(|v| (v <= 499) == low_shard)),
                "{path} holds a key outside its range"
            );
        }
        Ok(())
    }

    /// Estimated range bounds that misdescribe the rows after the sample they
    /// came from — every later key above the last bound — must not leave one
    /// encoder with the rest of the write: with `hash_fallback` the writer
    /// hashes the key once the last shard holds most rows, so every shard
    /// receives keys from beyond the sampled range. Without it the last shard
    /// takes them all. Either way every row lands exactly once.
    #[tokio::test]
    async fn test_range_sharding_hash_fallback_rebalances_misestimated_bounds() -> anyhow::Result<()>
    {
        const SAMPLED: i64 = 40_000;
        const TOTAL: i64 = 400_000;
        let schema = one_col_schema();
        // The first SAMPLED keys are a shuffle of [0, SAMPLED), which the bounds
        // were cut from; the rest are all above it.
        let keys: Vec<i64> = (0..SAMPLED)
            .map(|i| (i * 7919) % SAMPLED)
            .chain(SAMPLED..TOTAL)
            .collect();
        let bounds = vec![
            ScalarValue::Int64(Some(SAMPLED / 4)),
            ScalarValue::Int64(Some(SAMPLED / 2)),
            ScalarValue::Int64(Some(SAMPLED * 3 / 4)),
        ];

        // (hash fallback, rows per input batch): `None` delivers the sampled head
        // as one batch and everything after it as another, so the fallback has to
        // act partway through a single batch.
        for (hash_fallback, batch_rows) in [(false, Some(8192)), (true, Some(8192)), (true, None)] {
            let ctx = TestSessionContext::default();
            let batches: Vec<RecordBatch> = if let Some(rows) = batch_rows {
                keys.chunks(rows)
                    .map(|chunk| one_col_batch(&schema, chunk.to_vec()))
                    .collect()
            } else {
                let (head, rest) = keys.split_at(usize::try_from(SAMPLED)?);
                vec![
                    one_col_batch(&schema, head.to_vec()),
                    one_col_batch(&schema, rest.to_vec()),
                ]
            };
            let results = run_sharded_write(
                ctx.store.clone(),
                Arc::clone(&schema),
                batches_to_stream(Arc::clone(&schema), batches),
                None,
                ShardSpec::Range {
                    expr: Arc::new(Column::new("a", 0)),
                    hash_exprs: vec![Arc::new(Column::new("a", 0))],
                    bounds: bounds.clone(),
                    partitions: 4,
                    run_sort_bytes: Some(64 * 1024 * 1024),
                    hash_fallback,
                },
            )
            .await?;

            let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
            assert_eq!(
                total_rows,
                u64::try_from(TOTAL)?,
                "no row may be dropped or duplicated"
            );
            let got = ctx
                .session
                .sql("SELECT a FROM '/table/' ORDER BY a")
                .await?
                .collect()
                .await?;
            assert_eq!(int64_values(&got), (0..TOTAL).map(Some).collect::<Vec<_>>());

            let mut shards_beyond_sample = 0;
            for (path, _) in &results {
                let values = int64_values(
                    &ctx.session
                        .sql(&format!("SELECT a FROM '/{path}'"))
                        .await?
                        .collect()
                        .await?,
                );
                if values.iter().any(|v| v.is_some_and(|v| v >= SAMPLED)) {
                    shards_beyond_sample += 1;
                }
            }
            if hash_fallback {
                assert_eq!(
                    shards_beyond_sample, 4,
                    "the fallback spreads keys beyond the sampled range over every shard \
                     (rows per input batch: {batch_rows:?})"
                );
            } else {
                assert_eq!(
                    shards_beyond_sample, 1,
                    "without the fallback every key above the last bound reaches the last shard"
                );
            }
        }
        Ok(())
    }

    /// Range routing on a composite key uses the leading column. When the
    /// unsampled remainder is one value of that column and many of the rest,
    /// hashing only the range column cannot rebalance — every remaining row
    /// still hashes to one shard. The fallback must hash the full key.
    ///
    /// The leading-only arm is the control: it is the previous fallback and
    /// leaves the remainder on at most two shards (the range shard that already
    /// held keys at or above the last bound, plus at most one hash bucket).
    #[tokio::test]
    async fn test_range_sharding_hash_fallback_uses_the_full_composite_key() -> anyhow::Result<()> {
        const HEAD: i64 = 280_000;
        const REST: i64 = 320_000;
        const REMAINDER_TENANT: i64 = 7;
        let schema = two_col_schema();
        let tenant_expr: PhysicalExprRef = Arc::new(Column::new("tenant", 0));
        let item_expr: PhysicalExprRef = Arc::new(Column::new("item", 1));
        // Strict greater-than: tenants 0,1,2,3 tile four shards only when the
        // split points are 0,1,2. Bounds of 1,2,3 would pile 0 and 1 onto
        // shard 0, and the remainder would fill the last shard after the guard
        // could still hash anything.
        let bounds = vec![
            ScalarValue::Int64(Some(0)),
            ScalarValue::Int64(Some(1)),
            ScalarValue::Int64(Some(2)),
        ];

        let mut head_tenants = Vec::with_capacity(usize::try_from(HEAD)?);
        let mut head_items = Vec::with_capacity(usize::try_from(HEAD)?);
        for i in 0..HEAD {
            head_tenants.push(i % 4);
            head_items.push(i);
        }
        let rest_tenants = vec![REMAINDER_TENANT; usize::try_from(REST)?];
        let rest_items: Vec<i64> = (0..REST).collect();

        let batches = vec![
            two_col_batch(&schema, head_tenants, head_items),
            two_col_batch(&schema, rest_tenants, rest_items),
        ];

        for (hash_exprs, expected_min_shards, expected_max_shards, label) in [
            (vec![Arc::clone(&tenant_expr)], 1, 2, "leading column only"),
            (
                vec![Arc::clone(&tenant_expr), Arc::clone(&item_expr)],
                4,
                4,
                "full composite key",
            ),
        ] {
            let ctx = TestSessionContext::default();
            let results = run_sharded_write(
                ctx.store.clone(),
                Arc::clone(&schema),
                batches_to_stream(Arc::clone(&schema), batches.clone()),
                None,
                ShardSpec::Range {
                    expr: Arc::clone(&tenant_expr),
                    hash_exprs,
                    bounds: bounds.clone(),
                    partitions: 4,
                    run_sort_bytes: Some(64 * 1024 * 1024),
                    hash_fallback: true,
                },
            )
            .await?;

            let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
            assert_eq!(
                total_rows,
                u64::try_from(HEAD + REST)?,
                "no row may be dropped or duplicated ({label})"
            );

            let mut shards_with_remainder = 0;
            for (path, _) in &results {
                let values = int64_values(
                    &ctx.session
                        .sql(&format!("SELECT tenant FROM '/{path}'"))
                        .await?
                        .collect()
                        .await?,
                );
                if values
                    .iter()
                    .any(|v| v.is_some_and(|tenant| tenant == REMAINDER_TENANT))
                {
                    shards_with_remainder += 1;
                }
            }
            assert!(
                (expected_min_shards..=expected_max_shards).contains(&shards_with_remainder),
                "{label}: remainder tenant should land on {expected_min_shards}..={expected_max_shards} shards, got {shards_with_remainder}"
            );
        }
        Ok(())
    }

    /// The imbalance guard trips only once enough rows have been routed and one
    /// shard holds far more than its share.
    #[test]
    fn range_imbalance_guard_trips_on_a_dominant_shard_only() {
        let expr: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let mut balanced = RangeImbalanceGuard::new(vec![Arc::clone(&expr)], 4);
        for _ in 0..100 {
            for shard in 0..4 {
                balanced.record(shard, 8192);
            }
        }
        assert!(!balanced.is_imbalanced(), "an even split is not imbalanced");

        let mut early = RangeImbalanceGuard::new(vec![Arc::clone(&expr)], 4);
        early.record(3, 100_000);
        assert!(
            !early.is_imbalanced(),
            "too few rows routed to judge the split yet"
        );

        let mut dominant = RangeImbalanceGuard::new(vec![Arc::clone(&expr)], 4);
        for shard in 0..4 {
            dominant.record(shard, 40_000);
        }
        dominant.record(3, 200_000);
        assert!(
            dominant.is_imbalanced(),
            "240,000 of 360,000 rows on one of four shards"
        );

        let mut two = RangeImbalanceGuard::new(vec![expr], 2);
        two.record(0, 100_000);
        two.record(1, 200_000);
        assert!(
            !two.is_imbalanced(),
            "two thirds on one of two shards is tolerated"
        );
        two.record(1, 700_000);
        assert!(
            two.is_imbalanced(),
            "nine tenths on one of two shards is not"
        );
    }

    /// Hash routing with run sorting must still write every row exactly once,
    /// and each shard's file must hold its rows in key order — one run here — so
    /// its zone maps are narrow although the hash gives every file the whole key
    /// domain.
    #[tokio::test]
    async fn test_hash_sharding_with_run_sort_writes_each_shard_in_key_order() -> anyhow::Result<()>
    {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // 0..1000 in a scrambled arrival order, 100 rows per batch.
        let scrambled: Vec<i64> = (0..1000).map(|i| (i * 7919) % 1000).collect();
        let batches: Vec<RecordBatch> = scrambled
            .chunks(100)
            .map(|chunk| one_col_batch(&schema, chunk.to_vec()))
            .collect();

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Hash {
                exprs: vec![Arc::new(Column::new("a", 0))],
                partitions: 4,
                run_sort_bytes: Some(64 * 1024 * 1024),
            },
        )
        .await?;

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 1000, "no row may be dropped or duplicated");
        assert_eq!(results.len(), 4, "one file per hash shard");

        let got = ctx
            .session
            .sql("SELECT a FROM '/table/' ORDER BY a")
            .await?
            .collect()
            .await?;
        assert_eq!(int64_values(&got), (0..1000).map(Some).collect::<Vec<_>>());

        for (path, _) in &results {
            let values = int64_values(
                &ctx.session
                    .sql(&format!("SELECT a FROM '/{path}'"))
                    .await?
                    .collect()
                    .await?,
            );
            assert!(values.len() > 1, "{path}: every shard receives rows");
            assert!(
                values.is_sorted(),
                "{path}: a run-sorted hash shard is written in key order: {values:?}"
            );
        }
        Ok(())
    }

    fn nullable_pair_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]))
    }

    fn nullable_pair_batch(schema: &SchemaRef, rows: &[(Option<i64>, Option<i64>)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(a, _)| *a).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, b)| *b).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("a two-column batch")
    }

    fn int64_pairs(batches: &[RecordBatch]) -> Vec<(Option<i64>, Option<i64>)> {
        batches
            .iter()
            .flat_map(|batch| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("a column should be Int64Array")
                        .iter()
                        .collect::<Vec<_>>()
                };
                column(0).into_iter().zip(column(1))
            })
            .collect()
    }

    /// A run is ordered by every key column in turn, not only the first, with
    /// NULLs first in each.
    #[test]
    fn run_sorter_orders_a_run_by_every_key_column() -> anyhow::Result<()> {
        let schema = nullable_pair_schema();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut sorter = RunSorter::new(
            vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))],
            u64::MAX,
            MemoryConsumer::new("test run sort").register(&pool),
        );
        sorter.push(nullable_pair_batch(
            &schema,
            &[(Some(1), Some(5)), (Some(0), None), (Some(1), None)],
        ))?;
        sorter.push(nullable_pair_batch(
            &schema,
            &[(Some(0), Some(3)), (Some(1), Some(2)), (None, Some(9))],
        ))?;
        sorter.finish()?;
        assert_eq!(
            int64_pairs(&drain(&mut sorter)?),
            vec![
                (None, Some(9)),
                (Some(0), None),
                (Some(0), Some(3)),
                (Some(1), None),
                (Some(1), Some(2)),
                (Some(1), Some(5)),
            ]
        );
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// A composite key whose leading column has few values: a range shard holds
    /// every row of a value, so sorting it by that column alone would leave the
    /// rest of the key in arrival order, and a lookup that pins the whole key
    /// would read every zone of the value. Each shard must come out in order of
    /// the whole key, for a range split and for a hash split alike.
    #[tokio::test]
    async fn test_sharding_with_run_sort_orders_each_shard_by_its_whole_key() -> anyhow::Result<()>
    {
        let schema = nullable_pair_schema();
        // (a, b) for a in 0..4 and b in 0..250, in a scrambled arrival order.
        let rows: Vec<(Option<i64>, Option<i64>)> = (0..1000_i64)
            .map(|i| (i * 7919) % 1000)
            .map(|k| (Some(k % 4), Some(k / 4)))
            .collect();
        let key = || -> Vec<PhysicalExprRef> {
            vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))]
        };
        let specs = [
            ShardSpec::Range {
                expr: Arc::new(Column::new("a", 0)),
                hash_exprs: key(),
                bounds: vec![ScalarValue::Int64(Some(1))],
                partitions: 2,
                run_sort_bytes: Some(64 * 1024 * 1024),
                hash_fallback: false,
            },
            ShardSpec::Hash {
                exprs: key(),
                partitions: 2,
                run_sort_bytes: Some(64 * 1024 * 1024),
            },
        ];
        for spec in specs {
            let ctx = TestSessionContext::default();
            let batches: Vec<RecordBatch> = rows
                .chunks(100)
                .map(|chunk| nullable_pair_batch(&schema, chunk))
                .collect();
            let results = run_sharded_write(
                ctx.store.clone(),
                Arc::clone(&schema),
                batches_to_stream(Arc::clone(&schema), batches),
                None,
                spec,
            )
            .await?;
            let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
            assert_eq!(total_rows, 1000, "no row may be dropped or duplicated");
            assert_eq!(results.len(), 2, "one file per shard");
            for (path, _) in &results {
                let pairs = int64_pairs(
                    &ctx.session
                        .sql(&format!("SELECT a, b FROM '/{path}'"))
                        .await?
                        .collect()
                        .await?,
                );
                let leading: std::collections::BTreeSet<_> =
                    pairs.iter().map(|(a, _)| *a).collect();
                assert!(
                    leading.len() > 1 && pairs.len() > leading.len(),
                    "{path}: the shard must hold several rows of several leading values, \
                     or its order says nothing: {pairs:?}"
                );
                assert!(
                    pairs.is_sorted(),
                    "{path}: a run-sorted shard is written in order of its whole key: {pairs:?}"
                );
            }
        }
        Ok(())
    }

    /// A memory pool with no room must cost the write its sort order only: every
    /// row still lands once, in the file for its range, and nothing stays
    /// reserved.
    #[tokio::test]
    async fn test_range_sharding_with_run_sort_under_an_exhausted_pool_writes_every_row()
    -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        let scrambled: Vec<i64> = (0..1000).map(|i| (i * 7919) % 1000).collect();
        let batches: Vec<RecordBatch> = scrambled
            .chunks(100)
            .map(|chunk| one_col_batch(&schema, chunk.to_vec()))
            .collect();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));

        let results = run_sharded_write_with_pool(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Range {
                expr: Arc::new(Column::new("a", 0)),
                hash_exprs: vec![Arc::new(Column::new("a", 0))],
                bounds: vec![ScalarValue::Int64(Some(499))],
                partitions: 2,
                run_sort_bytes: Some(1024 * 1024),
                hash_fallback: false,
            },
            &pool,
        )
        .await?;

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 1000, "no row may be dropped or duplicated");
        assert_eq!(
            pool.reserved(),
            0,
            "the write must release its reservations"
        );
        let got = ctx
            .session
            .sql("SELECT a FROM '/table/' ORDER BY a")
            .await?
            .collect()
            .await?;
        assert_eq!(int64_values(&got), (0..1000).map(Some).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn run_sort_supports_value_types_and_containers_of_them() {
        let utf8 = Arc::new(Field::new("item", DataType::Utf8, true));
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert!(run_sort_supports(&DataType::Decimal256(76, 10)));
        assert!(run_sort_supports(&DataType::List(Arc::clone(&utf8))));
        assert!(run_sort_supports(&DataType::Struct(
            vec![Field::new("s", DataType::Utf8View, true)].into()
        )));
        assert!(!run_sort_supports(&dictionary));
        assert!(!run_sort_supports(&DataType::List(Arc::new(Field::new(
            "item", dictionary, true
        )))));
        assert!(!run_sort_supports(&DataType::ListView(utf8)));
    }

    /// The scratch charged per row must cover the widest pair the sort builds
    /// for each key type, including `Decimal256`'s 32-byte native.
    #[test]
    fn sort_scratch_covers_the_pair_for_each_key_type() {
        use std::mem::size_of;

        use datafusion::arrow::datatypes::i256;

        let index = size_of::<u32>();
        for (data_type, pair) in [
            (DataType::Int64, size_of::<(u32, i64)>()),
            (DataType::Float64, size_of::<(u32, f64)>()),
            (DataType::Decimal128(38, 2), size_of::<(u32, i128)>()),
            (DataType::Decimal256(76, 2), size_of::<(u32, i256)>()),
            (DataType::Utf8, size_of::<(u32, u32, u64)>()),
            (DataType::Utf8View, size_of::<(u32, u128)>()),
            (DataType::FixedSizeBinary(16), size_of::<(u32, &[u8])>()),
        ] {
            assert!(
                sort_scratch_bytes_per_row(&data_type) >= pair + index,
                "{data_type}: {} bytes per row does not cover a {pair}-byte pair and its index",
                sort_scratch_bytes_per_row(&data_type)
            );
        }
    }

    /// A dictionary payload column must not fail a range-routed write. Emitting
    /// a sorted run interleaves its batches, which merges their dictionaries, and
    /// four batches whose `Int8` dictionaries hold 100 distinct values each put
    /// about 200 in each range: more than an `Int8` key can address. Such a
    /// write routes by range and leaves each range unsorted.
    #[tokio::test]
    async fn test_range_sharding_with_run_sort_writes_dictionary_payloads() -> anyhow::Result<()> {
        use datafusion::arrow::array::DictionaryArray;
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::Int8Type;

        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new(
                "label",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let batch = |offset: i64| -> anyhow::Result<RecordBatch> {
            let keys = Int8Array::from_iter_values((0..100).map(|i| i8::try_from(i).unwrap_or(0)));
            let values =
                StringArray::from_iter_values((0..100).map(|i| format!("v{}", offset + i)));
            let labels = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(values))?;
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (0..100).map(|i| (i * 7) % 200),
                    )),
                    Arc::new(labels),
                ],
            )?)
        };
        let batches = vec![batch(0)?, batch(100)?, batch(200)?, batch(300)?];

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Range {
                expr: Arc::new(Column::new("a", 0)),
                hash_exprs: vec![Arc::new(Column::new("a", 0))],
                bounds: vec![ScalarValue::Int64(Some(99))],
                partitions: 2,
                run_sort_bytes: Some(1024 * 1024),
                hash_fallback: false,
            },
        )
        .await?;

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 400, "no row may be dropped or duplicated");
        Ok(())
    }

    #[tokio::test]
    async fn test_round_robin_sharding_writes_one_file_per_shard() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // 8 batches, round-robin across 4 shards → 2 batches each → 4 files
        // (rolling disabled).
        let batches: Vec<RecordBatch> = (0i64..8)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::RoundRobin(4),
        )
        .await?;

        assert_eq!(results.len(), 4, "expected one file per shard");

        // One write_id, four distinct shard segments.
        let segments: HashSet<String> = results
            .iter()
            .filter_map(|(p, _)| shard_segment(p))
            .collect();
        assert_eq!(
            segments.len(),
            4,
            "expected 4 distinct shard segments, got files {:?}",
            results
                .iter()
                .map(|(p, _)| p.to_string())
                .collect::<Vec<_>>()
        );

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, 8 * 16);

        Ok(())
    }

    #[tokio::test]
    async fn test_round_robin_sharding_round_trips_all_rows() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // Values 0..50 across 5 batches; round-robin into 3 shards.
        let batches: Vec<RecordBatch> = (0i64..5)
            .map(|b| one_col_batch(&schema, (b * 10..b * 10 + 10).collect()))
            .collect();

        run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::RoundRobin(3),
        )
        .await?;

        let got = ctx
            .session
            .sql("SELECT a FROM '/table/' ORDER BY a")
            .await?
            .collect()
            .await?;
        let mut got_vals = Vec::new();
        for batch in &got {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a column should be Int64Array");
            for i in 0..col.len() {
                got_vals.push(col.value(i));
            }
        }
        assert_eq!(got_vals, (0..50).collect::<Vec<i64>>());

        Ok(())
    }

    #[tokio::test]
    async fn test_hash_sharding_clusters_keys_into_disjoint_files() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        // 100 distinct keys spread across 4 batches.
        let batches: Vec<RecordBatch> = (0i64..4)
            .map(|b| {
                let keys: Vec<i64> = (b * 25..b * 25 + 25).collect();
                let vals: Vec<i64> = keys.iter().map(|k| k * 2).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(keys)),
                        Arc::new(Int64Array::from(vals)),
                    ],
                )
                .expect("key/val batch")
            })
            .collect();

        let exprs: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("key", 0))];
        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Hash {
                exprs,
                partitions: 4,
                run_sort_bytes: None,
            },
        )
        .await?;

        // Every key must land in exactly one file (deterministic hash routing),
        // and all 100 keys must be present across the file set.
        let mut key_to_file: HashMap<i64, String> = HashMap::new();
        for (path, _) in &results {
            let url = format!("/{path}");
            let rows = ctx
                .session
                .sql(&format!("SELECT DISTINCT key FROM '{url}'"))
                .await?
                .collect()
                .await?;
            for batch in &rows {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("key column should be Int64Array");
                for i in 0..col.len() {
                    let key = col.value(i);
                    if let Some(prev) = key_to_file.insert(key, url.clone()) {
                        assert_eq!(
                            prev, url,
                            "key {key} appeared in two shard files: {prev} and {url}"
                        );
                    }
                }
            }
        }
        assert_eq!(
            key_to_file.len(),
            100,
            "all keys should be present exactly once"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_per_shard_rolling_rolls_each_shard_independently() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // ~8 MiB of incompressible data, round-robin across 2 shards, 1 MiB
        // target → each shard must roll into multiple files.
        let batch_rows = 8192usize;
        let num_batches = 128usize;
        let batches: Vec<RecordBatch> = (0..num_batches)
            .map(|i| {
                one_col_batch(
                    &schema,
                    pseudo_random_i64s(batch_rows, (i * batch_rows) as i64),
                )
            })
            .collect();

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            Some(1024 * 1024),
            ShardSpec::RoundRobin(2),
        )
        .await?;

        let mut files_per_shard: HashMap<String, usize> = HashMap::new();
        for (path, _) in &results {
            if let Some(seg) = shard_segment(path) {
                *files_per_shard.entry(seg).or_default() += 1;
            }
        }
        assert_eq!(
            files_per_shard.len(),
            2,
            "both shards should have written files"
        );
        for (seg, count) in &files_per_shard {
            assert!(
                *count >= 2,
                "shard {seg} rolled only {count} file(s), expected >= 2"
            );
        }

        let total_rows: u64 = results.iter().map(|(_, s)| s.row_count()).sum();
        assert_eq!(total_rows, (num_batches * batch_rows) as u64);

        Ok(())
    }

    #[tokio::test]
    async fn test_single_shard_keeps_unsuffixed_file_names() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        let batches: Vec<RecordBatch> = (0i64..3)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();

        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::Single,
        )
        .await?;

        assert_eq!(results.len(), 1, "Single shard writes exactly one file");
        let name = results[0].0.to_string();
        assert!(
            name.ends_with(&format!("{SHARD_WRITE_ID}_00000.vortex")),
            "unexpected single-shard file name: {name}"
        );
        assert!(
            shard_segment(&results[0].0).is_none(),
            "Single shard must not be _p-suffixed"
        );

        Ok(())
    }

    #[tokio::test]
    async fn rejects_a_null_dictionary_value_in_a_required_column() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array, DictionaryArray};
        use datafusion::arrow::datatypes::Int8Type;

        let column = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0, 1]),
            Arc::new(Int64Array::from(vec![Some(42), None])),
        )?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "OrderId",
            column.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(column)])?;
        let ctx = TestSessionContext::default();
        let err = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(schema, vec![batch]),
            None,
            ShardSpec::RoundRobin(1),
        )
        .await
        .err()
        .expect("a null in a required column must fail the write");
        assert!(
            err.to_string()
                .contains("Column 'OrderId' is declared as non-nullable but contains null values"),
            "{err}"
        );
        let files = ctx.store.list(None).try_collect::<Vec<_>>().await?;
        assert_eq!(files.len(), 0, "a refused write left files: {files:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_sharded_write_cleans_up_all_files_on_stream_error() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // Four good batches (one per shard) then an injected error.
        let mut items: Vec<datafusion_common::Result<RecordBatch>> = (0i64..4)
            .map(|i| Ok(one_col_batch(&schema, vec![i; 16])))
            .collect();
        items.push(Err(exec_datafusion_err!("injected mid-stream failure")));
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(items),
        ));

        let result = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            data,
            None,
            ShardSpec::RoundRobin(4),
        )
        .await;
        assert!(result.is_err(), "stream error should fail the write");

        let remaining = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "failed write must clean up every shard file, found {}",
            remaining.len()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_failed_shard_writer_surfaces_real_error_not_receiver_gone() -> anyhow::Result<()>
    {
        let schema = one_col_schema();
        // Writes to shard 2's file (`..._p002_...`) fail; every other shard
        // succeeds. The failing shard drops its receiver, which would make the
        // demux's next send report "receiver is gone" — assert we surface the
        // writer's real error instead of masking it behind the send failure.
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(FailWritesContaining {
            inner: Arc::new(object_store::memory::InMemory::new()),
            fail_marker: "_p002_".to_string(),
        });
        // 12 batches round-robin across 4 shards → shard 2 opens its file early
        // and fails, while the demux keeps routing further batches to it.
        let batches: Vec<RecordBatch> = (0i64..12)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();

        // `WriteSummary` is not `Debug`, so match rather than `expect_err`.
        let err = match run_sharded_write(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::RoundRobin(4),
        )
        .await
        {
            Ok(_) => panic!("a failing shard writer must fail the whole write"),
            Err(e) => e,
        };

        let msg = err.to_string();
        assert!(
            msg.contains("injected shard write failure"),
            "expected the shard writer's real error, got: {msg}"
        );
        assert!(
            !msg.contains("receiver is gone"),
            "must not mask the root cause behind the demux send failure, got: {msg}"
        );

        Ok(())
    }

    /// Each written file reports the XXH3-128 digest of the bytes stored for
    /// it, hashed as they were written: for a file sent as one PUT, one sent
    /// as a multipart upload, and one that outgrew its PUT buffer and turned
    /// into a multipart upload mid-write.
    #[tokio::test]
    async fn a_written_file_reports_the_digest_of_its_stored_bytes() -> anyhow::Result<()> {
        use object_store::ObjectStoreExt as _;

        let schema = one_col_schema();
        // Values that do not compress away, so the large files exceed a part.
        let batch = |seed: i64, rows: i64| {
            one_col_batch(
                &schema,
                (0..rows)
                    .map(|i| (seed * 1_000_003 + i).wrapping_mul(0x5851_F42D_4C95_7F2D))
                    .collect(),
            )
        };
        for (upload, rows, shards) in [
            (FileUpload::SinglePutWhenSmall, 64_i64, 4),
            (FileUpload::Multipart, 64, 2),
            (FileUpload::SinglePutWhenSmall, 40_000, 1),
            (FileUpload::Multipart, 40_000, 1),
        ] {
            let store = Arc::new(object_store::memory::InMemory::new());
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let batches: Vec<RecordBatch> = (0..8).map(|seed| batch(seed, rows)).collect();
            let results = run_sharded_write_uploading(
                Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
                Arc::clone(&schema),
                batches_to_stream(Arc::clone(&schema), batches),
                None,
                ShardSpec::RoundRobin(shards),
                &pool,
                upload,
            )
            .await?;
            assert_eq!(results.len(), shards, "one file per shard");
            let mut largest = 0;
            for super::WrittenFile {
                path,
                summary,
                digest,
                e_tag,
                ..
            } in &results
            {
                let object = store.get(path).await?;
                let stored = object
                    .meta
                    .e_tag
                    .as_ref()
                    .expect("in-memory store assigns an ETag");
                assert_eq!(e_tag.as_ref(), Some(stored), "{path}");
                let bytes = object.bytes().await?;
                assert_eq!(bytes.len() as u64, summary.size(), "{path}");
                assert_eq!(
                    *digest,
                    Some(hash_index::hash_key_128(&bytes)),
                    "{path} ({rows} rows per batch)"
                );
                largest = largest.max(bytes.len());
            }
            if rows == 40_000 {
                assert!(
                    largest > crate::persistent::upload::PART_SIZE,
                    "the file must outgrow one part ({largest} bytes)"
                );
            }
        }
        Ok(())
    }

    /// With single-PUT uploads, each small file of a sharded write is one PUT
    /// and no multipart request, and the files hold every row written.
    #[tokio::test]
    async fn test_single_put_upload_sends_each_small_file_as_one_put() -> anyhow::Result<()> {
        use object_store::ObjectStore as _;
        use object_store::ObjectStoreExt as _;

        let schema = one_col_schema();
        let store = Arc::new(UploadRecordingStore::default());
        let batches: Vec<RecordBatch> = (0i64..12)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let results = run_sharded_write_uploading(
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::RoundRobin(4),
            &pool,
            FileUpload::SinglePutWhenSmall,
        )
        .await?;

        assert_eq!(results.len(), 4, "one file per shard");
        for super::WrittenFile { path, .. } in &results {
            let requests = store.requests_for(path.as_ref());
            assert!(
                matches!(requests.as_slice(), [put] if put.starts_with("put ")),
                "{path} is one PUT: {requests:?}"
            );
        }
        assert_eq!(
            store.requests().len(),
            results.len(),
            "no request but one PUT per file: {:?}",
            store.requests()
        );

        // The files decode to every row written.
        let ctx = TestSessionContext::default();
        let stored = store
            .inner
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(stored.len(), results.len());
        for meta in stored {
            let bytes = store.inner.get(&meta.location).await?.bytes().await?;
            ctx.store.put(&meta.location, bytes.into()).await?;
        }
        let got = ctx
            .session
            .sql("SELECT count(*), sum(a) FROM '/table/'")
            .await?
            .collect()
            .await?;
        let value = |column: usize| {
            got[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 aggregate")
                .value(0)
        };
        assert_eq!((value(0), value(1)), (12 * 16, 16 * (0..12).sum::<i64>()));

        Ok(())
    }

    /// A single-PUT file whose PUT fails fails the write, and the write leaves
    /// no file of any shard behind. The store refuses only single PUTs, so the
    /// write fails only if its files go out as single PUTs.
    #[tokio::test]
    async fn test_failed_single_put_fails_the_write_and_leaves_no_file() -> anyhow::Result<()> {
        use object_store::ObjectStore as _;

        let schema = one_col_schema();
        let store = Arc::new(UploadRecordingStore::refusing_puts_containing("_p002_"));
        let batches: Vec<RecordBatch> = (0i64..12)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());

        // `WriteSummary` is not `Debug`, so match rather than `expect_err`.
        let err = match run_sharded_write_uploading(
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            ShardSpec::RoundRobin(4),
            &pool,
            FileUpload::SinglePutWhenSmall,
        )
        .await
        {
            Ok(_) => panic!("a failing PUT must fail the whole write"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("the put is refused"),
            "expected the PUT's error, got: {msg}"
        );
        let remaining = store
            .inner
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "a failed write leaves no file, found {:?}",
            remaining
                .iter()
                .map(|meta| meta.location.to_string())
                .collect::<Vec<_>>()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_hash_sharding_handles_null_keys() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        // Nullable key column with interleaved NULLs — NULL keys must hash
        // deterministically, not panic or drop rows.
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        let keys: Vec<Option<i64>> = (0i64..40)
            .map(|i| if i % 3 == 0 { None } else { Some(i) })
            .collect();
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))])
                .expect("nullable key batch");

        let exprs: Vec<PhysicalExprRef> = vec![Arc::new(Column::new("key", 0))];
        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), vec![batch]),
            None,
            ShardSpec::Hash {
                exprs,
                partitions: 4,
                run_sort_bytes: None,
            },
        )
        .await?;

        let mut total = 0usize;
        for (path, _) in &results {
            let url = format!("/{path}");
            total += ctx
                .session
                .sql(&format!("SELECT key FROM '{url}'"))
                .await?
                .count()
                .await?;
        }
        assert_eq!(total, 40, "every row including NULL keys must round-trip");
        Ok(())
    }

    #[tokio::test]
    async fn test_hash_sharding_composite_key_round_trips() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        // Composite (multi-column) key, as real PKs often are, e.g. (w_id, d_id).
        let schema = Arc::new(Schema::new(vec![
            Field::new("w", DataType::Int64, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let ws: Vec<i64> = (0i64..36).map(|i| i / 6).collect();
        let ds: Vec<i64> = (0i64..36).map(|i| i % 6).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ws)),
                Arc::new(Int64Array::from(ds)),
            ],
        )
        .expect("composite key batch");

        let exprs: Vec<PhysicalExprRef> =
            vec![Arc::new(Column::new("w", 0)), Arc::new(Column::new("d", 1))];
        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), vec![batch]),
            None,
            ShardSpec::Hash {
                exprs,
                partitions: 4,
                run_sort_bytes: None,
            },
        )
        .await?;

        let mut total = 0usize;
        for (path, _) in &results {
            let url = format!("/{path}");
            total += ctx
                .session
                .sql(&format!("SELECT w FROM '{url}'"))
                .await?
                .count()
                .await?;
        }
        assert_eq!(total, 36, "composite-key hash must round-trip every row");
        Ok(())
    }

    #[tokio::test]
    async fn test_sharded_write_with_empty_input_writes_no_files() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        // An empty stream must open no files on any shard (no empty artifacts).
        let results = run_sharded_write(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), vec![]),
            None,
            ShardSpec::RoundRobin(4),
        )
        .await?;

        assert!(
            results.is_empty(),
            "empty input must produce no files, got {}",
            results.len()
        );
        let listed = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            listed.is_empty(),
            "no objects should be written for empty input, found {}",
            listed.len()
        );
        Ok(())
    }

    /// Records every placement and closed file a write reports.
    #[derive(Debug, Default)]
    struct RecordingObserver {
        batches: parking_lot::Mutex<Vec<(String, u64, usize)>>,
        files: parking_lot::Mutex<Vec<RecordedFile>>,
        /// Each staged file's path and rows, and the number of files reported written
        /// when it was staged.
        staged: parking_lot::Mutex<Vec<(String, u64, usize)>>,
    }

    /// A closed file as a write reported it: its path, rows and partition key.
    type RecordedFile = (String, u64, Option<Vec<ScalarValue>>);

    impl super::VortexWriteObserver for RecordingObserver {
        fn batch_written(&self, file_path: &Path, first_row_position: u64, batch: &RecordBatch) {
            self.batches
                .lock()
                .push((file_path.to_string(), first_row_position, batch.num_rows()));
        }

        fn file_written(
            &self,
            file_path: &Path,
            _size: u64,
            footer: &vortex::file::Footer,
            partition: Option<&[ScalarValue]>,
            _digest: Option<u128>,
            _e_tag: Option<&str>,
        ) {
            self.files.lock().push((
                file_path.to_string(),
                footer.row_count(),
                partition.map(<[ScalarValue]>::to_vec),
            ));
        }

        fn file_staged(&self, file_path: &Path, footer: &vortex::file::Footer) {
            let written = self.files.lock().len();
            self.staged
                .lock()
                .push((file_path.to_string(), footer.row_count(), written));
        }
    }

    async fn run_partitioned_write(
        store: Arc<dyn object_store::ObjectStore>,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        exprs: Vec<PhysicalExprRef>,
        max_open_files: usize,
        observer: Option<Arc<dyn super::VortexWriteObserver>>,
    ) -> datafusion_common::Result<Vec<super::WrittenFile>> {
        run_partitioned_write_holding(
            store,
            data,
            target_file_size,
            exprs,
            max_open_files,
            PARTITION_HOLD_BYTES,
            observer,
        )
        .await
    }

    /// What the partitioned-write tests hold for keys with no open file, unless
    /// a test says otherwise: more than any of their writes.
    const PARTITION_HOLD_BYTES: usize = 64 * 1024 * 1024;

    async fn run_partitioned_write_holding(
        store: Arc<dyn object_store::ObjectStore>,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        exprs: Vec<PhysicalExprRef>,
        max_open_files: usize,
        max_buffered_bytes: usize,
        observer: Option<Arc<dyn super::VortexWriteObserver>>,
    ) -> datafusion_common::Result<Vec<super::WrittenFile>> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        run_partitioned_write_in(
            &pool,
            store,
            data,
            target_file_size,
            exprs,
            max_open_files,
            max_buffered_bytes,
            observer,
            None,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "test helper mirrors the write's options"
    )]
    async fn run_partitioned_write_in(
        pool: &Arc<dyn MemoryPool>,
        store: Arc<dyn object_store::ObjectStore>,
        data: SendableRecordBatchStream,
        target_file_size: Option<u64>,
        exprs: Vec<PhysicalExprRef>,
        max_open_files: usize,
        max_buffered_bytes: usize,
        observer: Option<Arc<dyn super::VortexWriteObserver>>,
        sorted: Option<Arc<dyn super::FileRowOrder>>,
    ) -> datafusion_common::Result<Vec<super::WrittenFile>> {
        run_partitioned_write_growing(
            pool,
            store,
            data,
            exprs,
            max_open_files,
            Growth {
                max_encoders: max_open_files,
                encoders: None,
            },
            max_buffered_bytes,
            WriteExtras {
                target_file_size,
                observer,
                sorted,
            },
        )
        .await
    }

    /// The encoders a test write may take beyond the files it starts with.
    struct Growth {
        max_encoders: usize,
        encoders: Option<Arc<dyn super::PartitionEncoders>>,
    }

    /// The rest of a test write's options.
    #[derive(Default)]
    struct WriteExtras {
        target_file_size: Option<u64>,
        observer: Option<Arc<dyn super::VortexWriteObserver>>,
        sorted: Option<Arc<dyn super::FileRowOrder>>,
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "test helper mirrors the write's options"
    )]
    async fn run_partitioned_write_growing(
        pool: &Arc<dyn MemoryPool>,
        store: Arc<dyn object_store::ObjectStore>,
        data: SendableRecordBatchStream,
        exprs: Vec<PhysicalExprRef>,
        max_open_files: usize,
        Growth {
            max_encoders,
            encoders,
        }: Growth,
        max_buffered_bytes: usize,
        WriteExtras {
            target_file_size,
            observer,
            sorted,
        }: WriteExtras,
    ) -> datafusion_common::Result<Vec<super::WrittenFile>> {
        let session = VortexSession::default();
        let dtype = super::writer_dtype(&session, &data.schema())?;
        let base = ListingTableUrl::parse("file:///table/")
            .expect("file:///table/ should parse as a listing url");
        write_record_batch_stream_to_files(
            super::FileWriterConfig {
                expected_etags: false,
                session,
                strategy: None,
                upload: FileUpload::Multipart,
                staging_budget: super::StagingBudget::default(),
                sorted,
            },
            store,
            dtype,
            data,
            &WriteOutputOptions {
                base_output_path: &base,
                target_file_size,
                extension: "vortex",
                write_id: SHARD_WRITE_ID,
                partition_column_names: &[],
                keep_partition_by_columns: false,
                shard_spec: &ShardSpec::Partitioned {
                    exprs,
                    max_open_files,
                    max_encoders,
                    encoders,
                    max_buffered_bytes,
                },
                memory_pool: pool,
                write_observer: observer.as_ref(),
                encode_lease: None,
            },
        )
        .await
    }

    fn tenant_hour_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]))
    }

    /// `tenant` and `ts / 3600`, the shape of a time-and-tenant partition key.
    fn tenant_hour_exprs(schema: &SchemaRef) -> Vec<PhysicalExprRef> {
        use datafusion_physical_expr::expressions::BinaryExpr;
        use datafusion_physical_expr::expressions::Literal;
        let tenant: PhysicalExprRef = Arc::new(Column::new(
            "tenant",
            schema.index_of("tenant").expect("tenant column"),
        ));
        let hour: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("ts", schema.index_of("ts").expect("ts column"))),
            datafusion_expr::Operator::Divide,
            Arc::new(Literal::new(ScalarValue::Int64(Some(3600)))),
        ));
        vec![tenant, hour]
    }

    /// Rows whose tenant cycles through `t0`..`t3` and NULL and whose time
    /// crosses hours, seeded so a failure reproduces.
    fn tenant_hour_batches(
        schema: &SchemaRef,
        seed: i64,
        batches: usize,
        rows: usize,
    ) -> Vec<RecordBatch> {
        let mut state = seed;
        (0..batches)
            .map(|b| {
                let mut tenants = Vec::with_capacity(rows);
                let mut times = Vec::with_capacity(rows);
                let mut payloads = Vec::with_capacity(rows);
                for r in 0..rows {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let pick = (state >> 33).rem_euclid(5);
                    tenants.push((pick < 4).then(|| format!("t{pick}")));
                    times.push(((state >> 17).rem_euclid(3 * 3600)) + 7200);
                    payloads.push(i64::try_from(b * rows + r).expect("row id fits i64"));
                }
                RecordBatch::try_new(
                    Arc::clone(schema),
                    vec![
                        Arc::new(datafusion::arrow::array::StringArray::from(tenants)),
                        Arc::new(Int64Array::from(times)),
                        Arc::new(Int64Array::from(payloads)),
                    ],
                )
                .expect("tenant/hour batch")
            })
            .collect()
    }

    /// The `(tenant, hour, payload)` rows of the file at `path`, read back
    /// through a Vortex scan.
    async fn partitioned_file_rows(
        ctx: &TestSessionContext,
        path: &Path,
    ) -> anyhow::Result<Vec<(Option<String>, i64, i64)>> {
        let batches = ctx
            .session
            .sql(&format!("SELECT tenant, ts / 3600, payload FROM '/{path}'"))
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let tenant = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
            let tenant = tenant
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("tenant column should be Utf8");
            let hour = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("hour column should be Int64");
            let payload = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("payload column should be Int64");
            for i in 0..batch.num_rows() {
                rows.push((
                    datafusion::arrow::array::Array::is_valid(tenant, i)
                        .then(|| tenant.value(i).to_string()),
                    hour.value(i),
                    payload.value(i),
                ));
            }
        }
        Ok(rows)
    }

    fn reported_key(partition: Option<&Arc<[ScalarValue]>>) -> (Option<String>, i64) {
        let key = partition.expect("a partitioned write reports each file's key");
        assert_eq!(key.len(), 2, "one value per key expression");
        let tenant = match &key[0] {
            ScalarValue::Utf8(value) => value.clone(),
            other => panic!("tenant key should be Utf8, got {other:?}"),
        };
        let hour = match &key[1] {
            ScalarValue::Int64(Some(hour)) => *hour,
            other => panic!("hour key should be a non-NULL Int64, got {other:?}"),
        };
        (tenant, hour)
    }

    /// Every file holds rows of exactly the key it reports, NULL tenants
    /// included, and the files together hold every row once.
    #[tokio::test]
    async fn a_partitioned_write_puts_each_key_in_its_own_files() -> anyhow::Result<()> {
        const SEED: i64 = 0x5EED_0001;
        println!("seed {SEED:#x}");
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let batches = tenant_hour_batches(&schema, SEED, 6, 2048);
        let observer = Arc::new(RecordingObserver::default());
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            tenant_hour_exprs(&schema),
            64,
            Some(Arc::clone(&observer) as Arc<dyn super::VortexWriteObserver>),
        )
        .await?;

        // 5 tenants (one NULL) x 3 hours, and nothing forces a roll.
        assert_eq!(files.len(), 15, "one file per key");
        let mut seen_keys = HashSet::new();
        let mut payloads = Vec::new();
        for file in &files {
            let key = reported_key(file.partition.as_ref());
            assert!(
                seen_keys.insert(key.clone()),
                "key {key:?} written to two files"
            );
            let rows = partitioned_file_rows(&ctx, &file.path).await?;
            assert_eq!(rows.len() as u64, file.summary.row_count());
            assert!(!rows.is_empty(), "a file holds at least one row");
            for (tenant, hour, payload) in rows {
                assert_eq!(
                    (tenant, hour),
                    key,
                    "file {} holds a row of another key",
                    file.path
                );
                payloads.push(payload);
            }
        }
        payloads.sort_unstable();
        assert_eq!(
            payloads,
            (0..6 * 2048).collect::<Vec<i64>>(),
            "every row exactly once"
        );
        assert!(
            seen_keys.iter().any(|(tenant, _)| tenant.is_none()),
            "NULL tenant is a key"
        );
        Ok(())
    }

    /// More interleaved keys than open files, with no rows held: each file
    /// still holds one key, and a key closed to make room starts a new file.
    #[tokio::test]
    async fn a_partitioned_write_over_its_open_file_bound_writes_more_files_never_mixed_ones()
    -> anyhow::Result<()> {
        const SEED: i64 = 0x5EED_0002;
        println!("seed {SEED:#x}");
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let batches = tenant_hour_batches(&schema, SEED, 4, 512);
        let files = run_partitioned_write_holding(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            tenant_hour_exprs(&schema),
            1,
            0,
            None,
        )
        .await?;

        assert!(
            files.len() > 15,
            "closing keys to stay under one open file, holding no rows, must split them, got {} files",
            files.len()
        );
        let mut payloads = Vec::new();
        let mut names = HashSet::new();
        for file in &files {
            assert!(
                names.insert(file.path.to_string()),
                "file name {} reused",
                file.path
            );
            let key = reported_key(file.partition.as_ref());
            for (tenant, hour, payload) in partitioned_file_rows(&ctx, &file.path).await? {
                assert_eq!(
                    (tenant, hour),
                    key,
                    "file {} holds a row of another key",
                    file.path
                );
                payloads.push(payload);
            }
        }
        payloads.sort_unstable();
        assert_eq!(
            payloads,
            (0..4 * 512).collect::<Vec<i64>>(),
            "every row exactly once"
        );
        Ok(())
    }

    /// `k` and `v` batches where every batch holds every one of `keys` keys,
    /// row `r` of batch `b` having key `r % keys` and value `b * rows + r`: the
    /// shape of time-ordered rows from many tenants at once.
    fn interleaved_key_batches(
        schema: &SchemaRef,
        keys: i64,
        batches: usize,
        rows: usize,
    ) -> Vec<RecordBatch> {
        key_batches(schema, batches, rows, &|_, r| r_key(r, keys))
    }

    /// Key `r % keys` of row `r`.
    fn r_key(r: usize, keys: i64) -> i64 {
        i64::try_from(r).expect("row fits i64").rem_euclid(keys)
    }

    /// `k` and `v` batches where row `r` of batch `b` has key `key_of(b, r)` and
    /// value `b * rows + r`.
    fn key_batches(
        schema: &SchemaRef,
        batches: usize,
        rows: usize,
        key_of: &dyn Fn(usize, usize) -> i64,
    ) -> Vec<RecordBatch> {
        (0..batches)
            .map(|b| {
                let keys_column: Vec<i64> = (0..rows).map(|r| key_of(b, r)).collect();
                let values: Vec<i64> = (0..rows)
                    .map(|r| i64::try_from(b * rows + r).expect("value fits i64"))
                    .collect();
                RecordBatch::try_new(
                    Arc::clone(schema),
                    vec![
                        Arc::new(Int64Array::from(keys_column)),
                        Arc::new(Int64Array::from(values)),
                    ],
                )
                .expect("interleaved batch")
            })
            .collect()
    }

    /// Check that every file of an [`interleaved_key_batches`] write holds rows of
    /// one key, and that each key's files, in the order the write named them,
    /// hold exactly its rows in arrival order. Returns each file's key.
    async fn assert_interleaved_key_files(
        ctx: &TestSessionContext,
        files: &[super::WrittenFile],
        keys: i64,
        batches: usize,
        rows: usize,
    ) -> anyhow::Result<Vec<i64>> {
        assert_key_files(ctx, files, keys, batches, rows, &|_, r| r_key(r, keys)).await
    }

    /// [`assert_interleaved_key_files`] for a write of [`key_batches`] keyed by
    /// `key_of`.
    async fn assert_key_files(
        ctx: &TestSessionContext,
        files: &[super::WrittenFile],
        keys: i64,
        batches: usize,
        rows: usize,
        key_of: &dyn Fn(usize, usize) -> i64,
    ) -> anyhow::Result<Vec<i64>> {
        let mut by_name: Vec<&super::WrittenFile> = files.iter().collect();
        by_name.sort_by(|a, b| a.path.as_ref().cmp(b.path.as_ref()));
        let mut file_keys = Vec::new();
        let mut values_by_key: HashMap<i64, Vec<i64>> = HashMap::new();
        for file in by_name {
            let key = file
                .partition
                .as_ref()
                .expect("a partitioned write reports each file's key");
            let ScalarValue::Int64(Some(key)) = key[0] else {
                panic!("k key should be a non-NULL Int64, got {key:?}");
            };
            file_keys.push(key);
            let read = ctx
                .session
                .sql(&format!("SELECT k, v FROM '/{}'", file.path))
                .await?
                .collect()
                .await?;
            let values = values_by_key.entry(key).or_default();
            for batch in &read {
                let ks = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("k is Int64");
                let vs = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("v is Int64");
                for i in 0..batch.num_rows() {
                    assert_eq!(
                        ks.value(i),
                        key,
                        "file {} holds a row of another key",
                        file.path
                    );
                    values.push(vs.value(i));
                }
            }
        }
        for key in 0..keys {
            // Key `key` is every row with that key, of every batch in turn.
            let expected: Vec<i64> = (0..batches)
                .flat_map(|b| {
                    (0..rows)
                        .filter(move |r| key_of(b, *r) == key)
                        .map(move |r| i64::try_from(b * rows + r).expect("value fits i64"))
                })
                .collect();
            assert_eq!(
                values_by_key.get(&key).cloned().unwrap_or_default(),
                expected,
                "key {key}: every row once, in arrival order"
            );
        }
        Ok(file_keys)
    }

    /// A write that holds less than the rows of the keys it has no file for
    /// gives the largest held key a file whenever it is over, so each key is
    /// still written whole, in order and unmixed, in pieces far larger than a
    /// batch's share: far fewer files than one per key per batch.
    #[tokio::test]
    async fn a_write_holding_less_than_its_interleaved_rows_writes_each_key_in_large_pieces()
    -> anyhow::Result<()> {
        const KEYS: i64 = 64;
        const BATCHES: usize = 40;
        const ROWS: usize = 1_024;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        const OPEN: usize = 8;
        const HOLD: usize = 512 * 1024;
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let batches = interleaved_key_batches(&schema, KEYS, BATCHES, ROWS);
        let bound = largest_first_file_bound(&batches, OPEN, KEYS, HOLD);
        let files = run_partitioned_write_holding(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            vec![k],
            OPEN,
            HOLD,
            None,
        )
        .await?;
        assert_interleaved_key_files(&ctx, &files, KEYS, BATCHES, ROWS).await?;
        println!(
            "{} files for {KEYS} keys in {BATCHES} batches, at most {bound}",
            files.len()
        );
        let per_batch = usize::try_from(KEYS).expect("small") * BATCHES;
        assert!(
            files.len() > usize::try_from(KEYS).expect("small"),
            "the hold binds: {} files for {KEYS} keys",
            files.len()
        );
        assert!(
            files.len() <= bound && bound < per_batch,
            "{} files, over the {bound} a write giving its largest held key a file opens (a file per key per batch is {per_batch})",
            files.len()
        );
        Ok(())
    }

    /// The most files a write of `batches` keyed by column 0 opens when it holds up
    /// to `hold_bytes` bytes with `open` files and no target size, if each time it is over
    /// its hold it gives the largest held key a file.
    ///
    /// The held key it writes then holds more than `hold_bytes / keys` bytes, so it
    /// writes fewer than `taken * keys / hold_bytes` times, where `taken` is every
    /// byte it holds, one file each; it opens at most `open` files for keys that
    /// find a free slot, and one per key still held at the end. `taken` counts each
    /// key's rows of each batch as the write holds them, taken out of the batch.
    fn largest_first_file_bound(
        batches: &[RecordBatch],
        open: usize,
        keys: i64,
        hold_bytes: usize,
    ) -> usize {
        let mut taken = 0_usize;
        for batch in batches {
            let k = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("k is Int64");
            let mut order: Vec<i64> = Vec::new();
            let mut rows: HashMap<i64, Vec<u32>> = HashMap::new();
            for (row, key) in k.values().iter().enumerate() {
                rows.entry(*key)
                    .or_insert_with(|| {
                        order.push(*key);
                        Vec::new()
                    })
                    .push(u32::try_from(row).expect("row fits u32"));
            }
            for key in order {
                let indices =
                    super::UInt32Array::from(rows.remove(&key).expect("each key has rows"));
                for column in batch.columns() {
                    taken += super::take(column.as_ref(), &indices, None)
                        .expect("take a key's rows")
                        .get_array_memory_size();
                }
            }
        }
        let keys = usize::try_from(keys).expect("keys fit usize");
        open + keys + taken * keys / hold_bytes + 1
    }

    /// What a partitioned write did, in order: each input batch it pulled, the
    /// end of its input, and each batch it appended to a file, by the input batch
    /// that batch's rows came from.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum WriteEvent {
        Pulled(usize),
        Ended,
        Appended { from_batch: usize },
    }

    /// Records each appended batch of a [`key_batches`] write as a [`WriteEvent`].
    #[derive(Debug)]
    struct EventObserver {
        events: Arc<parking_lot::Mutex<Vec<WriteEvent>>>,
        rows: usize,
    }

    impl super::VortexWriteObserver for EventObserver {
        fn batch_written(&self, _file_path: &Path, _first_row_position: u64, batch: &RecordBatch) {
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v is Int64");
            let from_batch =
                usize::try_from(values.value(0)).expect("v is not negative") / self.rows;
            self.events.lock().push(WriteEvent::Appended { from_batch });
        }

        fn file_written(
            &self,
            _file_path: &Path,
            _size: u64,
            _footer: &vortex::file::Footer,
            _partition: Option<&[ScalarValue]>,
            _digest: Option<u128>,
            _e_tag: Option<&str>,
        ) {
        }
    }

    /// `batches` as a stream that pauses before each batch after the first, long
    /// enough for the files a write closed to finish, and records each pull and the
    /// end of the input.
    fn paced_stream(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        events: Arc<parking_lot::Mutex<Vec<WriteEvent>>>,
    ) -> SendableRecordBatchStream {
        let stream = futures::stream::unfold(
            (batches.into_iter().enumerate(), events),
            |(mut batches, events)| async move {
                let Some((index, batch)) = batches.next() else {
                    events.lock().push(WriteEvent::Ended);
                    return None;
                };
                if index > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                events.lock().push(WriteEvent::Pulled(index));
                Some((Ok(batch), (batches, events)))
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    /// A held key that a closed file's slot is given to while the write runs
    /// writes the rows it holds before the batch that found the slot, so each of
    /// its files keeps its rows in arrival order: a sorted rewrite relies on each
    /// file of a key being sorted. Every append fills its file, so files close and
    /// free their slots as the write runs, and the keys come in a rotating order,
    /// so a held key is first to a freed slot.
    #[tokio::test]
    async fn a_held_key_given_a_freed_file_writes_its_held_rows_first() -> anyhow::Result<()> {
        const KEYS: i64 = 16;
        const BATCHES: usize = 40;
        const ROWS: usize = 256;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let rotating = |b: usize, r: usize| r_key(r + b, KEYS);
        let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observer: Arc<dyn super::VortexWriteObserver> = Arc::new(EventObserver {
            events: Arc::clone(&events),
            rows: ROWS,
        });
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let files = run_partitioned_write_holding(
            ctx.store.clone(),
            paced_stream(
                Arc::clone(&schema),
                key_batches(&schema, BATCHES, ROWS, &rotating),
                Arc::clone(&events),
            ),
            Some(1),
            vec![k],
            4,
            PARTITION_HOLD_BYTES,
            Some(observer),
        )
        .await?;
        assert_key_files(&ctx, &files, KEYS, BATCHES, ROWS, &rotating).await?;

        // The path ran: rows held past a later batch were written before the input
        // ended. Nothing else writes them then: the hold is never exceeded, and the
        // end of the input flushes what is still held only after `Ended`.
        let events = events.lock().clone();
        let mut pulled = 0;
        let mut given_a_freed_file = 0;
        for event in &events {
            match *event {
                WriteEvent::Pulled(index) => pulled = index,
                WriteEvent::Ended => break,
                WriteEvent::Appended { from_batch } => {
                    given_a_freed_file += usize::from(from_batch < pulled);
                }
            }
        }
        assert!(
            given_a_freed_file > 0,
            "held keys were given freed files while the write ran: {events:?}"
        );
        Ok(())
    }

    /// A write over its hold gives the largest held key a file, so each file it
    /// opens takes at least the hold's share per key: one hot key among many cold
    /// ones is written in large pieces, rather than every cold key in tiny ones.
    #[tokio::test]
    async fn a_write_over_its_hold_writes_its_largest_key_first() -> anyhow::Result<()> {
        const KEYS: i64 = 64;
        const BATCHES: usize = 40;
        const ROWS: usize = 1_024;
        const HOLD: usize = 256 * 1024;
        const OPEN: usize = 8;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        // Every other row is key 0; the rest cycle through the other keys.
        let skewed = |_: usize, r: usize| {
            if r.is_multiple_of(2) {
                0
            } else {
                1 + r_key(r / 2, KEYS - 1)
            }
        };
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let batches = key_batches(&schema, BATCHES, ROWS, &skewed);
        let bound = largest_first_file_bound(&batches, OPEN, KEYS, HOLD);
        let files = run_partitioned_write_holding(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            vec![k],
            OPEN,
            HOLD,
            None,
        )
        .await?;
        assert_key_files(&ctx, &files, KEYS, BATCHES, ROWS, &skewed).await?;
        println!(
            "{} files for {KEYS} keys in {BATCHES} batches, at most {bound}",
            files.len()
        );
        assert!(
            files.len() > usize::try_from(KEYS).expect("small") + OPEN,
            "the hold binds: {} files",
            files.len()
        );
        assert!(
            files.len() <= bound,
            "{} files, over the {bound} a write giving its largest held key a file opens",
            files.len()
        );
        Ok(())
    }

    /// A memory pool that records the most it ever had reserved.
    #[derive(Debug, Default)]
    struct PeakPool {
        inner: UnboundedMemoryPool,
        peak: std::sync::atomic::AtomicUsize,
    }

    impl PeakPool {
        fn note(&self) {
            self.peak
                .fetch_max(self.inner.reserved(), std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl std::fmt::Display for PeakPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PeakPool")
        }
    }

    impl MemoryPool for PeakPool {
        fn name(&self) -> &'static str {
            "PeakPool"
        }

        fn grow(
            &self,
            reservation: &datafusion_execution::memory_pool::MemoryReservation,
            additional: usize,
        ) {
            self.inner.grow(reservation, additional);
            self.note();
        }

        fn shrink(
            &self,
            reservation: &datafusion_execution::memory_pool::MemoryReservation,
            shrink: usize,
        ) {
            self.inner.shrink(reservation, shrink);
        }

        fn try_grow(
            &self,
            reservation: &datafusion_execution::memory_pool::MemoryReservation,
            additional: usize,
        ) -> datafusion_common::Result<()> {
            self.inner.try_grow(reservation, additional)?;
            self.note();
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    /// A file reports its key only while the key's strings hold at most
    /// `MAX_REPORTED_PARTITION_KEY_BYTES`: a larger key is reported as none, so
    /// neither the write nor its caller keeps one that large per file. Every
    /// file still holds the rows of one key.
    #[tokio::test]
    async fn a_file_reports_its_key_only_up_to_the_largest_reportable_key() -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let largest = "a".repeat(super::MAX_REPORTED_PARTITION_KEY_BYTES);
        let over = "b".repeat(super::MAX_REPORTED_PARTITION_KEY_BYTES + 1);
        let keys = vec![largest.clone(), over.clone(), "c".to_string(), over];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int64Array::from_iter_values(0..4)),
            ],
        )?;
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), vec![batch]),
            None,
            vec![k],
            4,
            None,
        )
        .await?;
        let mut reported: Vec<Option<String>> = files
            .iter()
            .map(|file| {
                file.partition.as_ref().map(|key| match key.as_ref() {
                    [ScalarValue::Utf8(Some(value))] => value.clone(),
                    other => panic!("a key of one string, not {other:?}"),
                })
            })
            .collect();
        reported.sort();
        assert_eq!(
            reported,
            vec![None, Some(largest), Some("c".to_string())],
            "a file per key; the key over the bound is reported as none"
        );
        let mut rows: Vec<u64> = files.iter().map(|file| file.summary.row_count()).collect();
        rows.sort_unstable();
        assert_eq!(
            rows,
            vec![1, 1, 2],
            "the unreported key's two rows share its file"
        );
        Ok(())
    }

    /// A write split by partition key refuses a key whose rows the row format
    /// would copy more of than [`super::row_value_bytes`] counts — a nested,
    /// dictionary or run-end encoded key — before it writes any file.
    #[tokio::test]
    async fn a_key_of_a_type_the_write_cannot_bound_is_refused() -> anyhow::Result<()> {
        use datafusion::arrow::array::{
            DictionaryArray, Int32Array, ListArray, RunArray, StringArray, StructArray,
        };
        use datafusion::arrow::datatypes::{Int32Type, Int64Type};
        let strings: super::ArrowArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let keys: Vec<(&str, super::ArrowArrayRef)> = vec![
            (
                "struct",
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("s", DataType::Utf8, false)),
                    Arc::clone(&strings),
                )])),
            ),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                    Some(vec![Some(1)]),
                    Some(vec![Some(2)]),
                ])),
            ),
            (
                "dictionary",
                Arc::new(DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 1]),
                    Arc::clone(&strings),
                )?),
            ),
            (
                "run-end encoded",
                Arc::new(RunArray::<Int32Type>::try_new(
                    &Int32Array::from(vec![2]),
                    &StringArray::from(vec!["a"]),
                )?),
            ),
        ];
        for (kind, key) in keys {
            let ctx = TestSessionContext::default();
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", key.data_type().clone(), true),
                Field::new("v", DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![key, Arc::new(Int64Array::from(vec![1, 2]))],
            )?;
            let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
            let outcome = run_partitioned_write(
                ctx.store.clone(),
                batches_to_stream(Arc::clone(&schema), vec![batch]),
                None,
                vec![k],
                4,
                None,
            )
            .await;
            let Err(error) = outcome else {
                panic!("a {kind} key is refused, not written");
            };
            assert!(
                error
                    .to_string()
                    .contains("cannot split rows by 'k@0', of type"),
                "a {kind} key is refused for its type: {error}"
            );
            let written: Vec<_> = futures::TryStreamExt::try_collect(ctx.store.list(None)).await?;
            assert!(
                written.is_empty(),
                "a refused {kind} key writes no file: {written:?}"
            );
        }
        Ok(())
    }

    /// A type the write does not route by charges each row the whole array,
    /// at least what any one row copies; fixed-width types charge nothing.
    #[test]
    fn a_key_type_not_counted_charges_each_row_the_whole_array() {
        use datafusion::arrow::array::{Array as _, Int32Array, RunArray, StringArray};
        use datafusion::arrow::datatypes::Int32Type;
        let wide = "w".repeat(1_000);
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![3]),
            &StringArray::from(vec![wide.as_str()]),
        )
        .expect("a run array");
        let charged = super::row_value_bytes(&runs).expect("a run array is charged");
        assert_eq!(charged.len(), 3, "a charge per row");
        assert!(
            charged.iter().all(|bytes| *bytes >= 1_000),
            "each row is charged at least the value it copies: {charged:?}"
        );
        assert_eq!(
            super::row_value_bytes(&Int32Array::from(vec![1, 2])),
            None,
            "a fixed-width key holds no variable-width bytes"
        );
        assert!(!super::routes_by_key_type(runs.data_type()));
    }

    /// Runs cut where the next row's key would take the run past the budget, a
    /// key wider than the budget is a run of its own, and a batch within the
    /// budget, or of fixed-width keys only, is one run.
    #[test]
    fn key_row_runs_cut_at_the_budget_and_give_a_wider_key_its_own_run() {
        use datafusion::arrow::array::StringArray;
        let lengths = [4, 4, 4, 10, 1, 1];
        let keys: super::ArrowArrayRef = Arc::new(StringArray::from(
            lengths
                .iter()
                .map(|len| "k".repeat(*len))
                .collect::<Vec<_>>(),
        ));
        let ints: super::ArrowArrayRef = Arc::new(Int64Array::from_iter_values(0..6));
        assert_eq!(
            super::key_row_runs(&[Arc::clone(&keys), Arc::clone(&ints)], 6, 8),
            vec![0..2, 2..3, 3..4, 4..6],
            "cut before the row that would pass 8 bytes; the 10-byte key alone"
        );
        assert_eq!(
            super::key_row_runs(&[Arc::clone(&keys)], 6, 24),
            vec![0..6],
            "24 bytes fit a budget of 24"
        );
        assert_eq!(
            super::key_row_runs(&[ints], 6, 0),
            vec![0..6],
            "fixed-width keys hold no variable-width bytes"
        );
        // A slice counts only its own rows' bytes.
        assert_eq!(
            super::key_row_runs(&[keys.slice(3, 3)], 3, 11),
            vec![0..2, 2..3],
            "the slice's 10-byte and 1-byte keys fit 11; its last key starts a run"
        );
        assert_eq!(
            super::key_row_runs(&[keys.slice(3, 2)], 2, 8),
            vec![0..1, 1..2],
            "a first key wider than the budget is a run of its own, with no empty run before it"
        );
    }

    /// The most memory this process has held at once, in bytes.
    fn peak_resident_bytes() -> u64 {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: `getrusage` fills the zeroed struct it is given, which outlives the call.
        let filled = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        assert_eq!(filled, 0, "getrusage reports this process's usage");
        // SAFETY: `getrusage` succeeded, so every field is initialized.
        let usage = unsafe { usage.assume_init() };
        let max_rss = u64::try_from(usage.ru_maxrss).expect("a resident size is not negative");
        // Linux reports KiB, macOS bytes.
        if cfg!(target_os = "macos") {
            max_rss
        } else {
            max_rss * 1024
        }
    }

    /// Set in the process a wide-key test runs itself in
    /// ([`in_own_process`]).
    const WIDE_KEY_PROBE: &str = "SPICE_VORTEX_TEST_WIDE_KEY_PROBE";

    /// Whether this is the process a wide-key test runs itself in. Otherwise
    /// runs the test `name` of this module in a new process and requires it to
    /// pass: a process's peak memory is shared by every test it has run, so
    /// one measured with another test, before or beside it, could be masked by
    /// that test's peak or charged with its memory.
    fn in_own_process(name: &str) -> bool {
        if std::env::var_os(WIDE_KEY_PROBE).is_some() {
            return true;
        }
        // libtest names a test by its path without the crate.
        let module = module_path!().split_once("::").map_or("", |(_, path)| path);
        let output =
            std::process::Command::new(std::env::current_exe().expect("the test binary's path"))
                .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
                .env(WIDE_KEY_PROBE, "1")
                .output()
                .expect("the test runs in its own process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        eprintln!("{stdout}{stderr}");
        assert!(
            output.status.success(),
            "{name} failed in its own process: {}",
            output.status
        );
        // A filter that names no test passes with none run.
        assert!(
            stdout.contains("test result: ok. 1 passed"),
            "{name} ran in its own process"
        );
        false
    }

    /// The `v` values of the Vortex file at `path` in `store`, in file order.
    async fn values_in_file_order(
        store: &Arc<dyn object_store::ObjectStore>,
        path: &Path,
    ) -> anyhow::Result<Vec<i64>> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use futures::StreamExt;
        use object_store::ObjectStoreExt as _;
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::ExecuteArrowExt;
        use vortex::file::OpenOptionsSessionExt;
        let bytes = store.get(path).await?.bytes().await?;
        let session = VortexSession::default();
        let file = session.open_options().open_buffer(bytes.to_vec())?;
        let stream = file.scan()?.into_array_stream()?;
        futures::pin_mut!(stream);
        let mut values = Vec::new();
        while let Some(chunk) = stream.next().await {
            let mut ctx = session.create_execution_ctx();
            let arrow = chunk?.execute_arrow(None, &mut ctx)?;
            let batch = RecordBatch::from(arrow.as_struct().clone());
            let column = batch
                .column_by_name("v")
                .ok_or_else(|| anyhow::anyhow!("the file holds no column v"))?;
            values.extend(column.as_primitive::<Int64Type>().values().iter().copied());
        }
        Ok(values)
    }

    /// Rows whose key shares one wide value: the key `k` of each row holds
    /// [`WIDE_KEY_BYTES`] bytes, all in one buffer.
    const WIDE_KEY_ROWS: usize = 8_192;
    const WIDE_KEY_BYTES: usize = 64 * 1024;

    /// Writes `keys` (every row of one wide key) split by `k`, with `v` the
    /// row's index, and requires the write's peak memory to stay far below the
    /// key's size times its rows and the key's one file to hold every row in
    /// order.
    async fn assert_a_shared_wide_key_encodes_in_bounded_runs(
        keys: super::ArrowArrayRef,
    ) -> anyhow::Result<()> {
        use datafusion::arrow::array::Array as _;
        let held = keys.get_array_memory_size();
        assert!(
            held < 4 * 1024 * 1024,
            "premise: the rows share one copy of the value ({held} bytes)"
        );
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", keys.data_type().clone(), false),
            Field::new("v", DataType::Int64, false),
        ]));
        let rows = i64::try_from(WIDE_KEY_ROWS)?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![keys, Arc::new(Int64Array::from_iter_values(0..rows))],
        )?;
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let before = peak_resident_bytes();
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), vec![batch]),
            None,
            vec![k],
            4,
            None,
        )
        .await?;
        let grew = peak_resident_bytes().saturating_sub(before);
        eprintln!("the write's peak memory grew {grew} bytes");
        // Encoding every row's copy at once takes 512 MiB.
        let encoded_whole = u64::try_from(WIDE_KEY_ROWS * WIDE_KEY_BYTES)?;
        assert!(
            grew < encoded_whole / 4,
            "the write's peak memory grew {grew} bytes; encoding every row's copy at once takes {encoded_whole}"
        );
        assert_eq!(files.len(), 1, "one file holds the one key");
        assert_eq!(
            values_in_file_order(&ctx.store, &files[0].path).await?,
            (0..rows).collect::<Vec<_>>(),
            "the key's file holds every row once, in arrival order"
        );
        Ok(())
    }

    /// Rows that share one wide key value (a view array whose rows all point at
    /// one long string) hold that value once, but the row format copies it for
    /// every row. The write encodes them in runs, so its memory stays near what
    /// the batch holds rather than the value's size times its rows, and every
    /// row still reaches the key's one file.
    #[tokio::test]
    async fn rows_sharing_one_wide_key_encode_it_in_bounded_runs() -> anyhow::Result<()> {
        use datafusion::arrow::array::StringViewBuilder;
        if !in_own_process("rows_sharing_one_wide_key_encode_it_in_bounded_runs") {
            return Ok(());
        }
        let wide = "w".repeat(WIDE_KEY_BYTES);
        let mut keys = StringViewBuilder::new().with_deduplicate_strings();
        for _ in 0..WIDE_KEY_ROWS {
            keys.append_value(&wide);
        }
        assert_a_shared_wide_key_encodes_in_bounded_runs(Arc::new(keys.finish())).await
    }

    /// A held key's own values count against the write's memory pool with its
    /// rows: a wide key (a long string) held for many narrow rows otherwise
    /// takes memory no reservation accounts for.
    #[tokio::test]
    async fn a_held_wide_key_counts_its_own_bytes_against_the_pool() -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;
        const KEYS: usize = 16;
        const WIDTH: usize = 64 * 1024;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let keys: Vec<String> = (0..KEYS)
            .map(|key| format!("{key:02}{}", "x".repeat(WIDTH)))
            .collect();
        // One row of every key: the write keeps one file open, so every key but
        // the one it opens a file for is held, each with one narrow row.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(keys.clone())),
                Arc::new(Int64Array::from_iter_values(0..i64::try_from(KEYS)?)),
            ],
        )?;
        // What each key would hold: its row, cut from the batch as the write
        // cuts it, and its value.
        let held: Vec<usize> = (0..KEYS)
            .map(|row| {
                let indices = super::UInt32Array::from(vec![u32::try_from(row).expect("small")]);
                let rows: usize = batch
                    .columns()
                    .iter()
                    .map(|column| {
                        super::take(column.as_ref(), &indices, None)
                            .expect("take a key's row")
                            .get_array_memory_size()
                    })
                    .sum();
                rows + ScalarValue::Utf8(Some(keys[row].clone())).size()
            })
            .collect();
        let at_least = held.iter().sum::<usize>() - held.iter().max().expect("keys");

        let pool = Arc::new(PeakPool::default());
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let files = run_partitioned_write_in(
            &(Arc::clone(&pool) as Arc<dyn MemoryPool>),
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), vec![batch]),
            None,
            vec![k],
            1,
            PARTITION_HOLD_BYTES,
            None,
            None,
        )
        .await?;
        assert_eq!(files.len(), KEYS, "a file per key");
        let peak = pool.peak.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            peak >= at_least,
            "the {} held keys reserved {peak} bytes at most, less than the {at_least} their rows and values hold",
            KEYS - 1
        );
        assert_eq!(
            pool.reserved(),
            0,
            "the write gave back every byte it reserved"
        );
        Ok(())
    }

    /// Hands out encoders: `free` of them, or any number when `None`, and
    /// counts those taken and those still held.
    #[derive(Debug, Default)]
    struct CountedEncoders {
        free: Option<usize>,
        taken: Arc<std::sync::atomic::AtomicUsize>,
        held: Arc<std::sync::atomic::AtomicUsize>,
        /// When set, each encoder records in `.1` the most `.0` held as it
        /// was given back: the file writers still running then.
        running_at_return: Option<(
            Arc<std::sync::atomic::AtomicUsize>,
            Arc<std::sync::atomic::AtomicUsize>,
        )>,
        /// The encoders the write was granted before it took any, as a budget
        /// that holds them for the write keeps them: given back when the
        /// budget is dropped.
        _grant: Option<CountedEncoder>,
    }

    /// One encoder [`CountedEncoders`] handed out; it counts itself returned
    /// when dropped.
    #[derive(Debug)]
    struct CountedEncoder {
        held: Arc<std::sync::atomic::AtomicUsize>,
        running_at_return: Option<(
            Arc<std::sync::atomic::AtomicUsize>,
            Arc<std::sync::atomic::AtomicUsize>,
        )>,
    }

    impl Drop for CountedEncoder {
        fn drop(&mut self) {
            use std::sync::atomic::Ordering::SeqCst;
            if let Some((running, most)) = self.running_at_return.as_ref() {
                most.fetch_max(running.load(SeqCst), SeqCst);
            }
            self.held.fetch_sub(1, SeqCst);
        }
    }

    impl super::PartitionEncoders for CountedEncoders {
        fn try_take(&self) -> Option<Box<dyn std::any::Any + Send>> {
            use std::sync::atomic::Ordering::SeqCst;
            if self
                .free
                .is_some_and(|free| self.taken.load(SeqCst) >= free)
            {
                return None;
            }
            self.taken.fetch_add(1, SeqCst);
            self.held.fetch_add(1, SeqCst);
            Some(Box::new(CountedEncoder {
                held: Arc::clone(&self.held),
                running_at_return: self.running_at_return.clone(),
            }))
        }
    }

    impl CountedEncoders {
        fn taken(&self) -> usize {
            self.taken.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn held(&self) -> usize {
            self.held.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// Writes `KEYS` keys interleaved in every batch, starting with one open
    /// file and holding no rows, so every key that finds no file open and no
    /// encoder to take closes another key's file.
    async fn write_interleaved_keys_growing(
        ctx: &TestSessionContext,
        max_encoders: usize,
        encoders: Option<Arc<CountedEncoders>>,
    ) -> anyhow::Result<Vec<super::WrittenFile>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_partitioned_write_growing(
            &pool,
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                interleaved_key_batches(&schema, GROWING_KEYS, GROWING_BATCHES, GROWING_ROWS),
            ),
            vec![k],
            1,
            Growth {
                max_encoders,
                encoders: encoders.map(|encoders| encoders as Arc<dyn super::PartitionEncoders>),
            },
            0,
            WriteExtras::default(),
        )
        .await?;
        // Whatever the write took, each key's files hold exactly its rows, in
        // arrival order.
        assert_interleaved_key_files(ctx, &files, GROWING_KEYS, GROWING_BATCHES, GROWING_ROWS)
            .await?;
        Ok(files)
    }

    const GROWING_KEYS: i64 = 16;
    const GROWING_BATCHES: usize = 6;
    const GROWING_ROWS: usize = 256;

    /// A write that meets more keys than the files it started with takes an
    /// encoder for each key's file while one is free, so every key gets one
    /// file, and gives every encoder back when it ends.
    #[tokio::test]
    async fn a_partitioned_write_takes_an_encoder_for_each_key_it_has_no_file_for()
    -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let encoders = Arc::new(CountedEncoders::default());
        let files = write_interleaved_keys_growing(&ctx, 64, Some(Arc::clone(&encoders))).await?;
        let keys = usize::try_from(GROWING_KEYS).expect("key count");
        assert_eq!(files.len(), keys, "one file per key");
        assert_eq!(
            encoders.taken(),
            keys - 1,
            "an encoder for each key past the first file"
        );
        assert_eq!(encoders.held(), 0, "the write gave back every encoder");
        Ok(())
    }

    /// The write takes no more encoders than `max_encoders` allows, nor more
    /// than are free, and with none to take writes exactly as a write that has
    /// no encoders to take.
    #[tokio::test]
    async fn a_partitioned_write_takes_no_encoder_past_its_bound_or_the_free_ones()
    -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let keys = usize::try_from(GROWING_KEYS).expect("key count");

        let bounded = Arc::new(CountedEncoders::default());
        let files = write_interleaved_keys_growing(&ctx, 4, Some(Arc::clone(&bounded))).await?;
        assert_eq!(bounded.taken(), 3, "three encoders past the first file");
        assert_eq!(bounded.held(), 0, "the write gave back every encoder");
        assert!(
            files.len() > keys,
            "with four files open for {keys} interleaved keys and nothing held, keys share \
             slots and write more than one file each: {} files",
            files.len()
        );

        let scarce = Arc::new(CountedEncoders {
            free: Some(2),
            ..CountedEncoders::default()
        });
        write_interleaved_keys_growing(&ctx, 64, Some(Arc::clone(&scarce))).await?;
        assert_eq!(scarce.taken(), 2, "only the two free encoders");
        assert_eq!(scarce.held(), 0, "the write gave back every encoder");

        let none_free = Arc::new(CountedEncoders {
            free: Some(0),
            ..CountedEncoders::default()
        });
        let starved =
            write_interleaved_keys_growing(&ctx, 64, Some(Arc::clone(&none_free))).await?;
        let alone = write_interleaved_keys_growing(&ctx, 64, None).await?;
        assert_eq!(none_free.taken(), 0, "no encoder was free");
        assert_eq!(
            starved.len(),
            alone.len(),
            "with no encoder free the write keeps the one file it started with"
        );
        assert!(
            alone.len() > keys,
            "premise: one file open and nothing held writes keys in pieces: {} files",
            alone.len()
        );
        Ok(())
    }

    /// A key whose file rolls at the target size waits for the rolled file to
    /// finish rather than taking an encoder: the encoders a write takes are for
    /// keys it meets, not for its files.
    #[tokio::test]
    async fn a_key_whose_file_rolls_takes_no_encoder() -> anyhow::Result<()> {
        const BATCHES: usize = 8;
        const ROWS: usize = 256;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = Arc::new(CountedEncoders::default());
        let files = run_partitioned_write_growing(
            &pool,
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                key_batches(&schema, BATCHES, ROWS, &|_, _| 0),
            ),
            vec![k],
            1,
            Growth {
                max_encoders: 64,
                encoders: Some(Arc::clone(&encoders) as Arc<dyn super::PartitionEncoders>),
            },
            PARTITION_HOLD_BYTES,
            WriteExtras {
                target_file_size: Some(1),
                ..WriteExtras::default()
            },
        )
        .await?;
        assert!(
            files.len() > 1,
            "premise: the key's file rolled: {} files",
            files.len()
        );
        assert_key_files(&ctx, &files, 1, BATCHES, ROWS, &|_, _| 0).await?;
        assert_eq!(encoders.taken(), 0, "one key takes no encoder");
        Ok(())
    }

    /// Keys whose rows arrive one after another, as rows ordered by time
    /// arrive for time keys, take at most one encoder: a key whose file has gone
    /// a round of the open keys without a row is closed to make room instead.
    #[tokio::test]
    async fn keys_that_arrive_one_after_another_take_at_most_one_encoder() -> anyhow::Result<()> {
        const BATCHES: usize = 16;
        const ROWS: usize = 256;
        const KEYS: i64 = 8;
        let key_of = |batch: usize, _row: usize| i64::try_from(batch).expect("batch fits i64") / 2;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = Arc::new(CountedEncoders::default());
        let files = run_partitioned_write_growing(
            &pool,
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                key_batches(&schema, BATCHES, ROWS, &key_of),
            ),
            vec![k],
            1,
            Growth {
                max_encoders: 64,
                encoders: Some(Arc::clone(&encoders) as Arc<dyn super::PartitionEncoders>),
            },
            0,
            WriteExtras::default(),
        )
        .await?;
        let mut keys = assert_key_files(&ctx, &files, KEYS, BATCHES, ROWS, &key_of).await?;
        keys.sort_unstable();
        assert_eq!(keys, (0..KEYS).collect::<Vec<_>>(), "one file per key");
        assert_eq!(
            encoders.taken(),
            1,
            "one encoder, for the key that arrives while the one before it may still have rows"
        );
        assert_eq!(encoders.held(), 0, "the write gave back every encoder");
        Ok(())
    }

    /// Keys that each arrive in one batch take an encoder for each new key up
    /// to the write's ceiling, and no more: a key seen once cannot be told from
    /// the first round of keys that interleave, whose files closed early would
    /// each hold one batch. Past the ceiling the least recently written file is
    /// closed to make room, and the write gives every encoder back by its end.
    #[tokio::test]
    async fn keys_that_each_arrive_in_one_batch_take_encoders_only_up_to_the_ceiling()
    -> anyhow::Result<()> {
        const BATCHES: usize = 16;
        const ROWS: usize = 256;
        const MAX_ENCODERS: usize = 4;
        let key_of = |batch: usize, _row: usize| i64::try_from(batch).expect("batch fits i64");
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = Arc::new(CountedEncoders::default());
        let files = run_partitioned_write_growing(
            &pool,
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                key_batches(&schema, BATCHES, ROWS, &key_of),
            ),
            vec![k],
            1,
            Growth {
                max_encoders: MAX_ENCODERS,
                encoders: Some(Arc::clone(&encoders) as Arc<dyn super::PartitionEncoders>),
            },
            0,
            WriteExtras::default(),
        )
        .await?;
        let keys = assert_key_files(
            &ctx,
            &files,
            i64::try_from(BATCHES)?,
            BATCHES,
            ROWS,
            &key_of,
        )
        .await?;
        assert_eq!(keys.len(), BATCHES, "one file per key");
        assert_eq!(
            encoders.taken(),
            MAX_ENCODERS - 1,
            "an encoder for each new key until the write holds its ceiling"
        );
        assert_eq!(encoders.held(), 0, "the write gave back every encoder");
        Ok(())
    }

    /// A write whose input waits after a file it took an encoder for finished
    /// gives that encoder back while it waits, not when the next batch
    /// arrives, so a stalled input holds none it does not use.
    #[tokio::test]
    async fn a_write_gives_back_a_finished_files_encoder_while_its_input_waits()
    -> anyhow::Result<()> {
        const ROWS: usize = 256;
        const KEYS: usize = 4;
        async fn wait_until(what: &str, done: impl Fn() -> bool) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !done() {
                assert!(std::time::Instant::now() < deadline, "timed out: {what}");
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch_of = |key: usize| {
            key_batches(&schema, 1, ROWS, &|_, _| {
                i64::try_from(key).expect("key fits i64")
            })
            .remove(0)
        };
        // A key's file rolls once it holds a second batch.
        let target = super::batch_uncompressed_bytes(&batch_of(0))? + 1;
        let (send, receive) = tokio::sync::mpsc::channel(KEYS);
        let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::StreamExt::map(
                tokio_stream::wrappers::ReceiverStream::new(receive),
                Ok::<RecordBatch, datafusion_common::DataFusionError>,
            ),
        ));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = Arc::new(CountedEncoders::default());
        let write = {
            let store = ctx.store.clone();
            let encoders = Arc::clone(&encoders) as Arc<dyn super::PartitionEncoders>;
            tokio::spawn(async move {
                run_partitioned_write_growing(
                    &pool,
                    store,
                    input,
                    vec![k],
                    1,
                    Growth {
                        max_encoders: 64,
                        encoders: Some(encoders),
                    },
                    PARTITION_HOLD_BYTES,
                    WriteExtras {
                        target_file_size: Some(target),
                        ..WriteExtras::default()
                    },
                )
                .await
            })
        };
        for key in 0..KEYS {
            send.send(batch_of(key)).await?;
        }
        wait_until(
            "premise: the write takes an encoder for each key past the first",
            || encoders.held() == KEYS - 1,
        )
        .await;
        // The first key's second batch rolls its file; then the input waits.
        send.send(batch_of(0)).await?;
        wait_until(
            "the write gives back the encoder its finished file freed while its input waits",
            || encoders.held() == KEYS - 2,
        )
        .await;
        assert_eq!(encoders.taken(), KEYS - 1, "the waiting write took no more");
        drop(send);
        let files = write.await??;
        assert_eq!(
            files.len(),
            KEYS,
            "one file per key, the first finished early with both its batches"
        );
        assert_eq!(encoders.held(), 0, "the write gave back every encoder");
        Ok(())
    }

    /// A partitioned write dropped before it ends, as when its caller is
    /// cancelled, stops its file writers, and gives back the encoders it was
    /// granted and those it took only once they have stopped: none is given
    /// back to another write while a writer it paid for still runs.
    #[tokio::test]
    async fn a_dropped_partitioned_write_gives_back_its_encoders_once_its_file_writers_stop()
    -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let running = Arc::new(AtomicUsize::new(0));
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(RecordingStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            events: Arc::new(UploadEvents::default()),
            fail_complete: None,
            fail_start: None,
            block_starts: Some(Arc::clone(&running)),
        });
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let running_at_return = Arc::new(AtomicUsize::new(0));
        let probe = Some((Arc::clone(&running), Arc::clone(&running_at_return)));
        let held = Arc::new(AtomicUsize::new(0));
        let granted = Arc::new(AtomicUsize::new(1));
        // Only the write holds the encoders, so the grant goes back when the
        // last of the write and its file writers lets go of them.
        let encoders: Arc<dyn super::PartitionEncoders> = Arc::new(CountedEncoders {
            held: Arc::clone(&held),
            running_at_return: probe.clone(),
            _grant: Some(CountedEncoder {
                held: Arc::clone(&granted),
                running_at_return: probe,
            }),
            ..CountedEncoders::default()
        });
        let write = tokio::spawn(async move {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            run_partitioned_write_growing(
                &pool,
                store,
                batches_to_stream(
                    Arc::clone(&schema),
                    interleaved_key_batches(&schema, 4, 2, 64),
                ),
                vec![k],
                1,
                Growth {
                    max_encoders: 8,
                    encoders: Some(encoders),
                },
                PARTITION_HOLD_BYTES,
                WriteExtras::default(),
            )
            .await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while running.load(SeqCst) < 4 {
            assert!(
                std::time::Instant::now() < deadline,
                "premise: every key's file writer started ({} did)",
                running.load(SeqCst)
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            (held.load(SeqCst), granted.load(SeqCst)),
            (3, 1),
            "premise: the write holds its grant and took encoders"
        );
        write.abort();
        match write.await {
            Err(join) => assert!(join.is_cancelled(), "the write was cancelled: {join}"),
            Ok(_) => panic!("the write finished though its file writers never do"),
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while held.load(SeqCst) > 0 || granted.load(SeqCst) > 0 || running.load(SeqCst) > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the dropped write still holds {} taken and {} granted encoders, and {} of its \
                 file writers run",
                held.load(SeqCst),
                granted.load(SeqCst),
                running.load(SeqCst)
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            running_at_return.load(SeqCst),
            0,
            "file writers of the dropped write still ran when it gave back an encoder"
        );
        Ok(())
    }

    /// A partitioned write gives back the encoders it took once its files are
    /// encoded, before it publishes them, which encodes nothing. The ones it
    /// was granted it holds until it ends, so the writes publishing at once,
    /// and the staged bytes they hold, stay within the budget.
    #[tokio::test]
    async fn a_partitioned_write_gives_back_the_encoders_it_took_before_it_publishes()
    -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        // The grant counts in `held` with the encoders taken.
        let held = Arc::new(AtomicUsize::new(1));
        let taken = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(UploadEvents {
            watch: Some(Arc::clone(&held)),
            ..UploadEvents::default()
        });
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(RecordingStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            events: Arc::clone(&events),
            fail_complete: None,
            fail_start: None,
            block_starts: None,
        });
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_partitioned_write_growing(
            &pool,
            store,
            batches_to_stream(
                Arc::clone(&schema),
                interleaved_key_batches(&schema, 4, 2, 64),
            ),
            vec![k],
            1,
            Growth {
                max_encoders: 8,
                encoders: Some(Arc::new(CountedEncoders {
                    held: Arc::clone(&held),
                    taken: Arc::clone(&taken),
                    _grant: Some(CountedEncoder {
                        held: Arc::clone(&held),
                        running_at_return: None,
                    }),
                    ..CountedEncoders::default()
                })),
            },
            PARTITION_HOLD_BYTES,
            WriteExtras::default(),
        )
        .await?;
        assert_eq!(files.len(), 4, "one file per key");
        assert_eq!(taken.load(SeqCst), 3, "premise: the write took encoders");
        assert_eq!(
            events.completes() + events.puts(),
            4,
            "premise: the write published each file"
        );
        assert_eq!(
            events.most_at_publish.load(SeqCst),
            1,
            "the write holds only the encoder it was granted while it publishes"
        );
        Ok(())
    }

    /// A partitioned write that fails after it staged files gives back the
    /// encoders it took once its file writers stop, before it aborts their
    /// uploads, but holds the ones it was granted until it has, so the writes
    /// cleaning up at once, and the staged bytes they hold, stay within the
    /// budget; it gives those back when it ends.
    #[tokio::test]
    async fn a_failed_partitioned_write_holds_its_grant_until_it_has_cleaned_up()
    -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        // The grant counts in `held` with the encoders taken.
        let held = Arc::new(AtomicUsize::new(1));
        let taken = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(UploadEvents {
            watch: Some(Arc::clone(&held)),
            ..UploadEvents::default()
        });
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(RecordingStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            events: Arc::clone(&events),
            fail_complete: None,
            fail_start: None,
            block_starts: None,
        });
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        // The write has one slot, one encoder to take and no room to hold rows:
        // the second key takes the encoder, and each key after it closes the
        // least recently written file and waits for it to be staged, so the
        // write holds an encoder it took and has staged files when its input
        // fails.
        let input = futures::StreamExt::chain(
            futures::stream::iter(
                interleaved_key_batches(&schema, 4, 2, 64)
                    .into_iter()
                    .map(Ok),
            ),
            futures::stream::once(async {
                Err(datafusion_common::DataFusionError::Execution(
                    "injected input failure".to_string(),
                ))
            }),
        );
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let written = run_partitioned_write_growing(
            &pool,
            store,
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), input)),
            vec![k],
            1,
            Growth {
                max_encoders: 8,
                encoders: Some(Arc::new(CountedEncoders {
                    free: Some(1),
                    held: Arc::clone(&held),
                    taken: Arc::clone(&taken),
                    _grant: Some(CountedEncoder {
                        held: Arc::clone(&held),
                        running_at_return: None,
                    }),
                    ..CountedEncoders::default()
                })),
            },
            0,
            WriteExtras::default(),
        )
        .await;
        match written {
            Err(error) => assert!(
                error.to_string().contains("injected input failure"),
                "the write failed with its input: {error}"
            ),
            Ok(files) => panic!(
                "the write succeeded though its input failed: {} files",
                files.len()
            ),
        }
        assert_eq!(taken.load(SeqCst), 1, "premise: the write took an encoder");
        assert!(
            events.aborts() > 0,
            "premise: the write aborted the uploads of files it staged"
        );
        assert_eq!(
            events.most_at_abort.load(SeqCst),
            1,
            "the write holds only the encoder it was granted while it aborts the uploads of its staged files"
        );
        assert_eq!(
            held.load(SeqCst),
            0,
            "the write gave back every encoder by the time it ended"
        );
        Ok(())
    }

    /// A write whose every batch holds more keys than it keeps files open for
    /// holds the rows of the keys it has no file for, rather than closing a
    /// file per key per batch: a write whose rows fit its buffer writes exactly
    /// one file per key, each with its key's rows in arrival order.
    #[tokio::test]
    async fn a_write_interleaving_more_keys_than_it_keeps_open_writes_one_file_per_key()
    -> anyhow::Result<()> {
        const KEYS: i64 = 64;
        const BATCHES: usize = 40;
        const ROWS: usize = 1_024;
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let k: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                interleaved_key_batches(&schema, KEYS, BATCHES, ROWS),
            ),
            None,
            vec![k],
            8,
            None,
        )
        .await?;

        let mut keys = assert_interleaved_key_files(&ctx, &files, KEYS, BATCHES, ROWS).await?;
        keys.sort_unstable();
        assert_eq!(
            keys,
            (0..KEYS).collect::<Vec<_>>(),
            "one file per key, {} files written",
            files.len()
        );
        Ok(())
    }

    /// One key past the target size rolls into several files of that key.
    #[tokio::test]
    async fn a_partitioned_write_rolls_a_key_at_the_target_size() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch_rows = 8192usize;
        let batches: Vec<RecordBatch> = (0..128)
            .map(|i| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![7_i64; batch_rows])),
                        Arc::new(Int64Array::from(pseudo_random_i64s(
                            batch_rows,
                            (i * batch_rows) as i64,
                        ))),
                    ],
                )
                .expect("k/v batch")
            })
            .collect();
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            Some(1024 * 1024),
            vec![Arc::new(Column::new("k", 0))],
            8,
            None,
        )
        .await?;
        assert!(
            files.len() >= 2,
            "8 MiB of one key at a 1 MiB target must roll, got {} file(s)",
            files.len()
        );
        for file in &files {
            assert_eq!(
                file.partition.as_deref(),
                Some(&[ScalarValue::Int64(Some(7))][..]),
                "every rolled file reports the key"
            );
        }
        let rows: u64 = files.iter().map(|file| file.summary.row_count()).sum();
        assert_eq!(rows, (128 * batch_rows) as u64);
        Ok(())
    }

    /// The observer sees each file's batches at contiguous positions from zero,
    /// covering exactly the rows the file holds, and the file's key.
    #[tokio::test]
    async fn a_partitioned_write_reports_positions_and_keys_per_file() -> anyhow::Result<()> {
        const SEED: i64 = 0x5EED_0003;
        println!("seed {SEED:#x}");
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let observer = Arc::new(RecordingObserver::default());
        let files = run_partitioned_write(
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                tenant_hour_batches(&schema, SEED, 3, 1000),
            ),
            None,
            tenant_hour_exprs(&schema),
            2,
            Some(Arc::clone(&observer) as Arc<dyn super::VortexWriteObserver>),
        )
        .await?;

        let mut next_position: HashMap<String, u64> = HashMap::new();
        for (path, first_row, rows) in observer.batches.lock().iter() {
            let expected = next_position.entry(path.clone()).or_default();
            assert_eq!(
                *first_row, *expected,
                "batch positions in {path} are not contiguous"
            );
            *expected += *rows as u64;
        }
        assert_eq!(
            next_position.len(),
            files.len(),
            "every file had batches reported"
        );
        for file in &files {
            assert_eq!(
                next_position.get(&file.path.to_string()).copied(),
                Some(file.summary.row_count()),
                "reported positions of {} cover its rows",
                file.path
            );
        }

        // Each file is reported staged once, with its rows, before any file is reported
        // written: an observer can finish a file's state as the file closes.
        let staged = observer.staged.lock().clone();
        assert_eq!(staged.len(), files.len(), "every file is staged once");
        for file in &files {
            let path = file.path.to_string();
            let rows: Vec<u64> = staged
                .iter()
                .filter(|(staged, ..)| *staged == path)
                .map(|(_, rows, _)| *rows)
                .collect();
            assert_eq!(rows, vec![file.summary.row_count()], "{path} staged once");
        }
        assert!(
            staged.iter().all(|(.., written)| *written == 0),
            "files are staged before the write reports them written"
        );
        Ok(())
    }

    /// A failed partitioned write deletes every file it started.
    #[tokio::test]
    async fn a_failed_partitioned_write_leaves_no_files() -> anyhow::Result<()> {
        const SEED: i64 = 0x5EED_0004;
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let mut items: Vec<datafusion_common::Result<RecordBatch>> =
            tenant_hour_batches(&schema, SEED, 3, 1000)
                .into_iter()
                .map(Ok)
                .collect();
        items.push(Err(exec_datafusion_err!("injected mid-stream failure")));
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(items),
        ));
        let error = run_partitioned_write(
            ctx.store.clone(),
            data,
            None,
            tenant_hour_exprs(&schema),
            4,
            None,
        )
        .await
        .err()
        .expect("a stream error fails the write");
        assert!(
            error.to_string().contains("injected mid-stream failure"),
            "unexpected error: {error}"
        );
        let remaining = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "failed write left {} file(s)",
            remaining.len()
        );
        Ok(())
    }

    fn ts_ascending() -> crate::persistent::SortedFileOrder {
        crate::persistent::SortedFileOrder::new(vec![crate::persistent::SortedColumn {
            name: "ts".to_string(),
            options: datafusion_common::arrow::compute::SortOptions::default(),
        }])
        .expect("one sort column")
    }

    /// `batches` as one stream in ascending `ts`, cut into batches of `rows`.
    fn sorted_by_ts(schema: &SchemaRef, batches: &[RecordBatch], rows: usize) -> Vec<RecordBatch> {
        let all = datafusion::arrow::compute::concat_batches(schema, batches).expect("concat");
        let ts = all.column(schema.index_of("ts").expect("ts column"));
        let order =
            datafusion::arrow::compute::sort_to_indices(ts, None, None).expect("sort indices");
        let sorted = datafusion::arrow::compute::take_record_batch(&all, &order).expect("take");
        (0..sorted.num_rows())
            .step_by(rows)
            .map(|start| sorted.slice(start, rows.min(sorted.num_rows() - start)))
            .collect()
    }

    /// A sorted write split by key, from a stream in the write's order whose keys
    /// interleave, more keys than it keeps files open for and no rows held: every
    /// file holds one key's rows in that order and records it, so a scan can read
    /// each file as a sorted run.
    #[tokio::test]
    async fn a_sorted_partitioned_write_records_the_order_in_each_keys_files() -> anyhow::Result<()>
    {
        const SEED: i64 = 0x5EED_0005;
        println!("seed {SEED:#x}");
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let batches = sorted_by_ts(&schema, &tenant_hour_batches(&schema, SEED, 4, 512), 256);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_partitioned_write_in(
            &pool,
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            tenant_hour_exprs(&schema),
            2,
            0,
            None,
            Some(Arc::new(ts_ascending())),
        )
        .await?;

        assert!(
            files.len() > 15,
            "closing keys to stay under two open files must split them, got {} files",
            files.len()
        );
        let order = ts_ascending();
        for file in &files {
            assert!(
                crate::persistent::sorted_file::footer_records(
                    file.summary.footer(),
                    order.metadata_key(),
                ),
                "file {} does not record the write's order",
                file.path
            );
        }
        let mut payloads = Vec::new();
        for file in &files {
            let key = reported_key(file.partition.as_ref());
            let batches = ctx
                .session
                .sql(&format!("SELECT tenant, ts, payload FROM '/{}'", file.path))
                .await?
                .collect()
                .await?;
            let mut last_ts = i64::MIN;
            for batch in &batches {
                let tenant = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
                let tenant = tenant
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .expect("tenant column should be Utf8");
                let ts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("ts column should be Int64");
                let payload = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("payload column should be Int64");
                for i in 0..batch.num_rows() {
                    let row_key = (
                        datafusion::arrow::array::Array::is_valid(tenant, i)
                            .then(|| tenant.value(i).to_string()),
                        ts.value(i) / 3600,
                    );
                    assert_eq!(
                        row_key, key,
                        "file {} holds a row of another key",
                        file.path
                    );
                    assert!(
                        ts.value(i) >= last_ts,
                        "file {} holds ts {} after {last_ts}",
                        file.path,
                        ts.value(i)
                    );
                    last_ts = ts.value(i);
                    payloads.push(payload.value(i));
                }
            }
        }
        payloads.sort_unstable();
        assert_eq!(
            payloads,
            (0..4 * 512).collect::<Vec<i64>>(),
            "every row exactly once"
        );
        Ok(())
    }

    /// A sorted write split by key fails, and leaves no file, when a key's rows
    /// arrive out of the write's order: no file records an order its rows break.
    #[tokio::test]
    async fn a_sorted_partitioned_write_fails_when_a_keys_rows_break_the_order()
    -> anyhow::Result<()> {
        const SEED: i64 = 0x5EED_0006;
        println!("seed {SEED:#x}");
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let error = run_partitioned_write_in(
            &pool,
            ctx.store.clone(),
            batches_to_stream(
                Arc::clone(&schema),
                tenant_hour_batches(&schema, SEED, 4, 512),
            ),
            None,
            tenant_hour_exprs(&schema),
            64,
            PARTITION_HOLD_BYTES,
            None,
            Some(Arc::new(ts_ascending())),
        )
        .await
        .err()
        .expect("rows out of order fail a sorted write");
        assert!(
            error.to_string().contains("Failed to write a sorted file"),
            "unexpected error: {error}"
        );
        let remaining = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "the failed write left {} file(s)",
            remaining.len()
        );
        Ok(())
    }

    /// A sorted write split by key checks a key's file across the batches it
    /// takes: two batches of one key, each in order, fail the write when the
    /// second starts before the first ends, and leave no file.
    #[tokio::test]
    async fn a_sorted_partitioned_write_checks_a_keys_rows_across_batches() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let batch = |times: Vec<i64>, payloads: Vec<i64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(datafusion::arrow::array::StringArray::from(vec![
                        Some("t0");
                        times.len()
                    ])),
                    Arc::new(Int64Array::from(times)),
                    Arc::new(Int64Array::from(payloads)),
                ],
            )
            .expect("one key's batch")
        };
        // One key (t0, hour 2): each batch ascends, the second starts at 7250,
        // before the first's last row at 7300.
        let batches = vec![
            batch(vec![7200, 7300], vec![0, 1]),
            batch(vec![7250, 7400], vec![2, 3]),
        ];
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let error = run_partitioned_write_in(
            &pool,
            ctx.store.clone(),
            batches_to_stream(Arc::clone(&schema), batches),
            None,
            tenant_hour_exprs(&schema),
            4,
            PARTITION_HOLD_BYTES,
            None,
            Some(Arc::new(ts_ascending())),
        )
        .await
        .err()
        .expect("a key's rows out of order across batches fail a sorted write");
        assert!(
            error.to_string().contains(
                "the first row of a batch sorts before the last row of the batch before it"
            ),
            "unexpected error: {error}"
        );
        let remaining = ctx
            .store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "the failed write left {} file(s)",
            remaining.len()
        );
        Ok(())
    }

    /// A partitioned write cannot target one exact file.
    #[tokio::test]
    async fn a_partitioned_write_to_a_single_file_is_refused() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = tenant_hour_schema();
        let session = VortexSession::default();
        let dtype = super::writer_dtype(&session, &schema)?;
        let base = ListingTableUrl::parse("file:///table/out.vortex").expect("file url");
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let result = write_record_batch_stream_to_files(
            super::FileWriterConfig {
                expected_etags: false,
                session,
                strategy: None,
                upload: FileUpload::Multipart,
                staging_budget: super::StagingBudget::default(),
                sorted: None,
            },
            ctx.store.clone(),
            dtype,
            batches_to_stream(Arc::clone(&schema), tenant_hour_batches(&schema, 1, 1, 10)),
            &WriteOutputOptions {
                base_output_path: &base,
                target_file_size: None,
                extension: "vortex",
                write_id: SHARD_WRITE_ID,
                partition_column_names: &[],
                keep_partition_by_columns: false,
                shard_spec: &ShardSpec::Partitioned {
                    exprs: tenant_hour_exprs(&schema),
                    max_open_files: 4,
                    max_encoders: 4,
                    encoders: None,
                    max_buffered_bytes: PARTITION_HOLD_BYTES,
                },
                memory_pool: &pool,
                write_observer: None,
                encode_lease: None,
            },
        )
        .await;
        let error = result.err().expect("a single-file target is refused");
        assert!(
            error
                .to_string()
                .contains("cannot write to the single file"),
            "unexpected error: {error}"
        );
        Ok(())
    }

    // ---- Failed writes publish nothing (vortex-data/vortex#11973) ---------

    /// Multipart completes, aborts, and puts seen by a [`RecordingStore`].
    #[derive(Debug, Default)]
    struct UploadEvents {
        completes: std::sync::atomic::AtomicUsize,
        aborts: std::sync::atomic::AtomicUsize,
        puts: std::sync::atomic::AtomicUsize,
        part_sizes: std::sync::Mutex<Vec<usize>>,
        /// When set, each publication records in `most_at_publish`, and each
        /// abort of an upload that has sent a part, as a staged file's has, in
        /// `most_at_abort`, the most this held then.
        watch: Option<Arc<std::sync::atomic::AtomicUsize>>,
        most_at_publish: std::sync::atomic::AtomicUsize,
        most_at_abort: std::sync::atomic::AtomicUsize,
    }

    impl UploadEvents {
        fn published(&self) {
            use std::sync::atomic::Ordering::SeqCst;
            if let Some(watched) = self.watch.as_ref() {
                self.most_at_publish.fetch_max(watched.load(SeqCst), SeqCst);
            }
        }

        fn aborted(&self) {
            use std::sync::atomic::Ordering::SeqCst;
            if let Some(watched) = self.watch.as_ref() {
                self.most_at_abort.fetch_max(watched.load(SeqCst), SeqCst);
            }
        }

        fn completes(&self) -> usize {
            self.completes.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn aborts(&self) -> usize {
            self.aborts.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn puts(&self) -> usize {
            self.puts.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn part_sizes(&self) -> Vec<usize> {
            self.part_sizes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }
    }

    /// An [`object_store::ObjectStore`] over `inner` that records every
    /// publication (a multipart complete or a single put) and every abort,
    /// and fails the complete of any path containing `fail_complete`, and
    /// the start of a multipart upload to any path containing `fail_start`.
    #[derive(Debug)]
    struct RecordingStore {
        inner: Arc<dyn object_store::ObjectStore>,
        events: Arc<UploadEvents>,
        fail_complete: Option<String>,
        fail_start: Option<String>,
        /// When set, every multipart upload start counts itself here and
        /// never finishes, which holds its file writer there.
        block_starts: Option<Arc<std::sync::atomic::AtomicUsize>>,
    }

    /// A [`RecordingStore`] over a fresh in-memory store, and its events.
    fn recording_store(
        fail_complete: Option<&str>,
    ) -> (Arc<dyn object_store::ObjectStore>, Arc<UploadEvents>) {
        let events = Arc::new(UploadEvents::default());
        let store = Arc::new(RecordingStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            events: Arc::clone(&events),
            fail_complete: fail_complete.map(str::to_string),
            fail_start: None,
            block_starts: None,
        });
        (store, events)
    }

    /// A [`RecordingStore`] over a fresh in-memory store that refuses to
    /// start an upload to any path containing `fail_start`.
    fn start_failing_store(fail_start: &str) -> Arc<dyn object_store::ObjectStore> {
        Arc::new(RecordingStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            events: Arc::new(UploadEvents::default()),
            fail_complete: None,
            fail_start: Some(fail_start.to_string()),
            block_starts: None,
        })
    }

    impl std::fmt::Display for RecordingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RecordingStore")
        }
    }

    #[derive(Debug)]
    struct RecordingUpload {
        inner: Box<dyn object_store::MultipartUpload>,
        events: Arc<UploadEvents>,
        fail_complete: bool,
        parts: usize,
    }

    /// An upload start [`RecordingStore`] holds forever, counted until
    /// dropped: dropped with the file writer that awaits it.
    struct BlockedStart(Arc<std::sync::atomic::AtomicUsize>);

    impl Drop for BlockedStart {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl object_store::MultipartUpload for RecordingUpload {
        fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
            self.parts += 1;
            self.events
                .part_sizes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(data.content_length());
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            if self.fail_complete {
                return Err(object_store::Error::Generic {
                    store: "RecordingStore",
                    source: "injected publish failure".into(),
                });
            }
            self.events.published();
            let result = self.inner.complete().await?;
            self.events
                .completes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(result)
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            if self.parts > 0 {
                self.events.aborted();
            }
            self.events
                .aborts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.abort().await
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for RecordingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.events.published();
            self.events
                .puts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            if self
                .fail_start
                .as_deref()
                .is_some_and(|marker| location.as_ref().contains(marker))
            {
                return Err(object_store::Error::Generic {
                    store: "RecordingStore",
                    source: "injected start failure".into(),
                });
            }
            if let Some(blocked) = self.block_starts.as_ref() {
                blocked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _start = BlockedStart(Arc::clone(blocked));
                std::future::pending::<()>().await;
            }
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(RecordingUpload {
                inner,
                events: Arc::clone(&self.events),
                parts: 0,
                fail_complete: self
                    .fail_complete
                    .as_deref()
                    .is_some_and(|marker| location.as_ref().contains(marker)),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Like [`run_sharded_write`], but writes to `base` (e.g. a single-file
    /// `file:///out.vortex` destination).
    async fn run_write_to(
        store: Arc<dyn object_store::ObjectStore>,
        schema: SchemaRef,
        data: SendableRecordBatchStream,
        base: &str,
        target_file_size: Option<u64>,
        shard_spec: ShardSpec,
    ) -> datafusion_common::Result<Vec<(Path, WriteSummary)>> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let session = VortexSession::default();
        let dtype = super::writer_dtype(&session, &schema)?;
        let base = ListingTableUrl::parse(base)?;
        write_record_batch_stream_to_files(
            super::FileWriterConfig {
                expected_etags: false,
                session,
                strategy: None,
                upload: FileUpload::Multipart,
                staging_budget: super::StagingBudget::default(),
                sorted: None,
            },
            store,
            dtype,
            data,
            &WriteOutputOptions {
                base_output_path: &base,
                target_file_size,
                extension: "vortex",
                write_id: SHARD_WRITE_ID,
                partition_column_names: &[],
                keep_partition_by_columns: false,
                shard_spec: &shard_spec,
                memory_pool: &pool,
                write_observer: None,
                encode_lease: None,
            },
        )
        .await
        .map(without_digests)
    }

    /// `good` batches of 16 rows each, then an injected upstream error.
    fn failing_stream(schema: &SchemaRef, good: i64) -> SendableRecordBatchStream {
        let mut items: Vec<datafusion_common::Result<RecordBatch>> = (0..good)
            .map(|i| Ok(one_col_batch(schema, vec![i; 16])))
            .collect();
        items.push(Err(exec_datafusion_err!("injected mid-stream failure")));
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(schema),
            futures::stream::iter(items),
        ))
    }

    #[tokio::test]
    async fn test_failed_single_file_write_keeps_existing_destination() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let schema = one_col_schema();
        let path = Path::from("out.vortex");

        run_write_to(
            ctx.store.clone(),
            Arc::clone(&schema),
            batches_to_stream(
                Arc::clone(&schema),
                vec![one_col_batch(&schema, vec![1, 2, 3])],
            ),
            "file:///out.vortex",
            None,
            ShardSpec::Single,
        )
        .await?;
        let original = ctx.store.get(&path).await?.bytes().await?;

        let result = run_write_to(
            ctx.store.clone(),
            Arc::clone(&schema),
            failing_stream(&schema, 2),
            "file:///out.vortex",
            None,
            ShardSpec::Single,
        )
        .await;
        assert!(result.is_err(), "the stream error must fail the overwrite");

        let current = ctx
            .store
            .get(&path)
            .await
            .map_err(|e| anyhow::anyhow!("failed overwrite lost the existing destination: {e}"))?
            .bytes()
            .await?;
        assert_eq!(
            current, original,
            "failed overwrite must leave the destination intact"
        );
        let rows = ctx
            .session
            .sql("SELECT a FROM '/out.vortex'")
            .await?
            .count()
            .await?;
        assert_eq!(rows, 3);
        Ok(())
    }

    /// The same guarantees on a real `LocalFileSystem`, whose multipart upload
    /// stages into a temporary file and renames it into place on complete.
    #[tokio::test]
    async fn test_failed_local_fs_write_keeps_destination_and_leaves_no_staging_files()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())?,
        );
        let schema = one_col_schema();
        let path = Path::from("out.vortex");

        run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(
                Arc::clone(&schema),
                vec![one_col_batch(&schema, vec![1, 2, 3])],
            ),
            "file:///out.vortex",
            None,
            ShardSpec::Single,
        )
        .await?;
        let original = store.get(&path).await?.bytes().await?;

        let result = run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            failing_stream(&schema, 2),
            "file:///out.vortex",
            None,
            ShardSpec::Single,
        )
        .await;
        assert!(result.is_err(), "the stream error must fail the overwrite");
        assert_eq!(store.get(&path).await?.bytes().await?, original);

        let result = run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            failing_stream(&schema, 8),
            "file:///table/",
            Some(1),
            ShardSpec::RoundRobin(4),
        )
        .await;
        assert!(result.is_err(), "stream error should fail the write");

        let mut entries = std::fs::read_dir(dir.path())?
            .map(|entry| entry.map(|e| e.file_name().to_string_lossy().into_owned()))
            .collect::<Result<Vec<_>, _>>()?;
        if dir.path().join("table").exists() {
            entries.extend(
                std::fs::read_dir(dir.path().join("table"))?
                    .map(|entry| {
                        entry.map(|e| format!("table/{}", e.file_name().to_string_lossy()))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        entries.retain(|name| name != "table");
        assert_eq!(
            entries,
            vec!["out.vortex".to_string()],
            "only the original destination may remain (no output or staging files)"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_write_never_publishes_partial_files() -> anyhow::Result<()> {
        let (store, events) = recording_store(None);
        let schema = one_col_schema();

        // A 1-byte target rolls a file after every batch, so every shard has
        // finished files when the input fails.
        let result = run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            failing_stream(&schema, 8),
            "file:///table/",
            Some(1),
            ShardSpec::RoundRobin(4),
        )
        .await;
        assert!(result.is_err(), "stream error should fail the write");

        assert_eq!(
            events.completes() + events.puts(),
            0,
            "a failed write must never publish a file, even briefly"
        );
        assert!(
            events.aborts() > 0,
            "the finished files' uploads must be aborted"
        );
        let remaining = store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(remaining.is_empty(), "found {remaining:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_successful_write_publishes_after_all_files_are_staged() -> anyhow::Result<()> {
        let (store, events) = recording_store(None);
        let schema = one_col_schema();
        let batches: Vec<RecordBatch> = (0i64..8)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();

        let results = run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            "file:///table/",
            Some(1),
            ShardSpec::RoundRobin(4),
        )
        .await?;

        assert_eq!(results.len(), 8, "one rolled file per batch");
        assert_eq!(events.completes(), 8, "every file is published");
        assert_eq!(events.aborts(), 0);
        let listed = store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(listed.len(), 8);
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_publish_removes_published_siblings() -> anyhow::Result<()> {
        let (store, events) = recording_store(Some("_p002_"));
        let schema = one_col_schema();
        let batches: Vec<RecordBatch> = (0i64..8)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();

        let err = match run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            "file:///table/",
            None,
            ShardSpec::RoundRobin(4),
        )
        .await
        {
            Ok(_) => anyhow::bail!("a failed publish must fail the write"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("injected publish failure"),
            "unexpected error: {err}"
        );
        let remaining = store
            .list(Some(&"table".into()))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            remaining.is_empty(),
            "published siblings of a failed file must be removed, found {remaining:?}"
        );
        assert!(
            events.aborts() >= 1,
            "the upload whose complete failed must be aborted, not left staged"
        );
        Ok(())
    }

    /// A single-file write that rolls into `out.vortex` and numbered
    /// siblings, whose sibling fails to publish, leaves the destination's
    /// existing object intact: the destination is published last, so it is
    /// aborted rather than published and then deleted.
    #[tokio::test]
    async fn test_failed_sibling_keeps_existing_single_file_destination() -> anyhow::Result<()> {
        let (store, events) = recording_store(Some("out_00001"));
        let schema = one_col_schema();
        let path = Path::from("out.vortex");

        run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(
                Arc::clone(&schema),
                vec![one_col_batch(&schema, vec![1, 2, 3])],
            ),
            "file:///out.vortex",
            None,
            ShardSpec::Single,
        )
        .await?;
        let original = store.get(&path).await?.bytes().await?;
        // An earlier write left a numbered sibling, the path whose publish fails below.
        let sibling = Path::from("out_00001.vortex");
        let sibling_bytes: &[u8] = b"an earlier write's sibling";
        store
            .put(
                &sibling,
                object_store::PutPayload::from(sibling_bytes.to_vec()),
            )
            .await?;

        // A 1-byte target rolls a file after every batch.
        let batches: Vec<RecordBatch> = (0i64..3)
            .map(|i| one_col_batch(&schema, vec![i; 16]))
            .collect();
        let err = match run_write_to(
            Arc::clone(&store),
            Arc::clone(&schema),
            batches_to_stream(Arc::clone(&schema), batches),
            "file:///out.vortex",
            Some(1),
            ShardSpec::Single,
        )
        .await
        {
            Ok(files) => anyhow::bail!(
                "a failed sibling must fail the write, wrote {} files",
                files.len()
            ),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("injected publish failure"),
            "unexpected error: {err}"
        );
        let current = store
            .get(&path)
            .await
            .map_err(|e| anyhow::anyhow!("a failed sibling deleted the destination: {e}"))?
            .bytes()
            .await?;
        assert_eq!(current, original, "the destination must keep its object");
        let current_sibling = store
            .get(&sibling)
            .await
            .map_err(|e| anyhow::anyhow!("a failed publish deleted an existing sibling: {e}"))?
            .bytes()
            .await?;
        assert_eq!(
            current_sibling.as_ref(),
            sibling_bytes,
            "the sibling whose publish failed must keep its existing object"
        );
        let mut listed: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await?;
        listed.sort();
        assert_eq!(
            listed,
            vec!["out.vortex".to_string(), "out_00001.vortex".to_string()],
            "no sibling this write published may remain, and the existing one must"
        );
        assert!(
            events.aborts() >= 1,
            "the unpublished destination is aborted"
        );
        Ok(())
    }

    /// Bytes reach the multipart upload in parts of exactly the part size,
    /// whatever the write sizes, with only the final part shorter.
    #[tokio::test]
    async fn test_staged_write_uploads_equal_non_final_parts() -> anyhow::Result<()> {
        use vortex::io::VortexWrite as _;
        const PART: usize = crate::persistent::upload::PART_SIZE;
        let (store, events) = recording_store(None);
        let path = Path::from("parts.vortex");
        let mut write =
            super::StagedObjectWrite::new(Arc::clone(&store), path.clone(), FileUpload::Multipart)
                .await?;
        // Irregular write sizes, none a multiple of the part size.
        for size in [PART * 5 / 8, PART * 5 / 8, PART * 9 / 8, PART * 3 / 8] {
            write.write_all(vec![7_u8; size]).await?;
            write.flush().await?;
        }
        write.shutdown().await?;
        write.publish().await?;
        assert_eq!(events.part_sizes(), vec![PART, PART, PART * 3 / 4]);
        assert_eq!(store.head(&path).await?.size, (PART * 11 / 4) as u64);
        Ok(())
    }

    fn register_copy_input(
        ctx: &TestSessionContext,
        name: &str,
        rows: &[&[(&str, &str)]],
    ) -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        let batches = rows
            .iter()
            .map(|batch| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(datafusion::arrow::array::StringArray::from(
                            batch.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
                        )),
                        Arc::new(datafusion::arrow::array::StringArray::from(
                            batch.iter().map(|(_, p)| *p).collect::<Vec<_>>(),
                        )),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let table = datafusion::datasource::MemTable::try_new(schema, vec![batches])?;
        ctx.session.register_table(name, Arc::new(table))?;
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_sql_upstream_error_keeps_existing_single_file() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        register_copy_input(&ctx, "good_input", &[&[("11", "x"), ("22", "x")]])?;
        register_copy_input(
            &ctx,
            "bad_input",
            &[&[("33", "x"), ("44", "x")], &[("not an integer", "x")]],
        )?;

        ctx.session
            .sql(
                "COPY (SELECT CAST(s AS BIGINT) AS a FROM good_input) \
                 TO 'file:///sql-output.vortex' STORED AS VORTEX",
            )
            .await?
            .collect()
            .await?;
        let path = Path::from("sql-output.vortex");
        let original = ctx.store.get(&path).await?.bytes().await?;

        let err = ctx
            .session
            .sql(
                "COPY (SELECT CAST(s AS BIGINT) AS a FROM bad_input) \
                 TO 'file:///sql-output.vortex' STORED AS VORTEX",
            )
            .await?
            .collect()
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("the failing COPY unexpectedly succeeded"))?;
        assert!(err.to_string().contains("not an integer"), "{err}");

        let current = ctx
            .store
            .get(&path)
            .await
            .map_err(|e| anyhow::anyhow!("failed COPY lost the existing destination: {e}"))?
            .bytes()
            .await?;
        assert_eq!(current, original);
        let batches = ctx
            .session
            .sql("SELECT a FROM '/sql-output.vortex'")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            ["+----+", "| a  |", "+----+", "| 11 |", "| 22 |", "+----+"],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_sql_single_file_overwrites_on_success() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        register_copy_input(&ctx, "first_input", &[&[("11", "x"), ("22", "x")]])?;
        register_copy_input(
            &ctx,
            "second_input",
            &[&[("33", "x"), ("44", "x")], &[("55", "x")]],
        )?;
        for table in ["first_input", "second_input"] {
            ctx.session
                .sql(&format!(
                    "COPY (SELECT CAST(s AS BIGINT) AS a FROM {table}) \
                     TO 'file:///sql-success.vortex' STORED AS VORTEX"
                ))
                .await?
                .collect()
                .await?;
        }
        let batches = ctx
            .session
            .sql("SELECT a FROM '/sql-success.vortex'")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq!(
            [
                "+----+", "| a  |", "+----+", "| 33 |", "| 44 |", "| 55 |", "+----+"
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_sql_partitioned_upstream_error_publishes_no_files() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        register_copy_input(
            &ctx,
            "partitioned_input",
            &[&[("1", "x"), ("2", "y")], &[("not an integer", "x")]],
        )?;

        let err = ctx
            .session
            .sql(
                "COPY (SELECT CAST(s AS BIGINT) AS a, p FROM partitioned_input) \
                 TO 'file:///part-output/' STORED AS VORTEX PARTITIONED BY (p)",
            )
            .await?
            .collect()
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("the failing COPY unexpectedly succeeded"))?;
        assert!(err.to_string().contains("not an integer"), "{err}");

        let files = ctx
            .store
            .list(Some(&Path::from("part-output")))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(
            files.is_empty(),
            "a failed partitioned COPY must publish no partition files, found {files:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_sql_partitioned_success_publishes_every_partition() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        register_copy_input(
            &ctx,
            "partitioned_ok",
            &[&[("1", "x"), ("2", "y")], &[("3", "x")]],
        )?;
        ctx.session
            .sql(
                "COPY (SELECT CAST(s AS BIGINT) AS a, p FROM partitioned_ok) \
                 TO 'file:///part-ok/' STORED AS VORTEX PARTITIONED BY (p)",
            )
            .await?
            .collect()
            .await?;
        let files = ctx
            .store
            .list(Some(&Path::from("part-ok")))
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(files.len(), 2, "one file per partition, found {files:?}");
        Ok(())
    }

    /// A partition writer that fails drops its receiver, so the demuxer's
    /// next send to it fails too: the write reports the writer's error, not
    /// the demuxer's generic send error.
    #[tokio::test]
    async fn test_copy_sql_partition_writer_error_is_surfaced() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        let store = start_failing_store("p=bad");
        ctx.session
            .register_object_store(&url::Url::parse("file://")?, Arc::clone(&store));
        let rows: Vec<[(&str, &str); 2]> = (0..32).map(|_| [("1", "bad"), ("2", "ok")]).collect();
        let rows: Vec<&[(&str, &str)]> = rows.iter().map(|batch| batch.as_slice()).collect();
        register_copy_input(&ctx, "partition_writer_fails", &rows)?;

        let err = ctx
            .session
            .sql(
                "COPY (SELECT CAST(s AS BIGINT) AS a, p FROM partition_writer_fails) \
                 TO 'file:///part-fail/' STORED AS VORTEX PARTITIONED BY (p)",
            )
            .await?
            .collect()
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("the failing COPY unexpectedly succeeded"))?;
        assert!(
            err.to_string().contains("injected start failure"),
            "the partition writer's error must surface: {err}"
        );
        let files = store
            .list(Some(&Path::from("part-fail")))
            .try_collect::<Vec<_>>()
            .await?;
        assert!(files.is_empty(), "found {files:?}");
        Ok(())
    }

    #[test]
    fn compression_estimate_uses_live_bytes_before_learning() -> anyhow::Result<()> {
        let est = super::CompressionEstimate::identity();
        let target = 64 * 1024 * 1024_u64;

        // Before compressed bytes are observed past the 4-byte Vortex header, a large target
        // does not rotate on 1:1 raw Arrow bytes, but still enforces the raw-byte backstop.
        assert!(!est.should_rotate(4, 128 * 1024 * 1024, target)?);
        assert!(est.should_rotate(
            4,
            target * super::MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER,
            target,
        )?);

        // Once compressed bytes are observed (buffered or flushed), live bytes control rotation,
        // and the raw-byte backstop still bounds the first file if uploads stall.
        assert!(!est.should_rotate(8 * 1024 * 1024, 128 * 1024 * 1024, target)?);
        assert!(est.should_rotate(
            8 * 1024 * 1024,
            target * super::MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER,
            target,
        )?);
        assert!(est.should_rotate(target, 128 * 1024 * 1024, target)?);

        // Small targets below segment flush granularity still rotate on uncompressed bytes
        // when no compressed chunk has been observed yet.
        let small_target = 1024 * 1024_u64;
        assert!(!est.should_rotate(4, small_target - 1, small_target)?);
        assert!(est.should_rotate(4, small_target, small_target)?);

        // Subsequent files use both the learned compression ratio and live compressed bytes.
        let learned =
            super::CompressionEstimate::from_file_sizes(16 * 1024 * 1024, 128 * 1024 * 1024)?;
        assert!(!learned.should_rotate(4, 256 * 1024 * 1024, target)?);
        assert!(learned.should_rotate(4, 512 * 1024 * 1024, target)?);
        assert!(learned.should_rotate(16 * 1024 * 1024, 512 * 1024 * 1024, target)?);
        assert!(learned.should_rotate(target, 64 * 1024 * 1024, target)?);
        Ok(())
    }

    #[tokio::test]
    async fn first_file_with_compressible_rows_does_not_split_at_uncompressed_target()
    -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let repeated = "repetitive-log-line-payload-for-compression-ratio-check-".repeat(8);
        let rows_per_batch = 2_048_usize;
        let rows_per_batch_i64 = i64::try_from(rows_per_batch)?;
        let batches: Vec<RecordBatch> = (0_i64..12)
            .map(|batch_idx| {
                let start = batch_idx * rows_per_batch_i64;
                let ids: Vec<i64> = (start..start + rows_per_batch_i64).collect();
                let values: Vec<&str> = vec![repeated.as_str(); rows_per_batch];
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(StringArray::from(values)),
                    ],
                )
                .expect("valid batch")
            })
            .collect();
        let uncompressed_total: usize =
            batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let target_bytes = 8 * 1024 * 1024_u64;
        assert!(
            u64::try_from(uncompressed_total)? > target_bytes,
            "fixture must exceed target uncompressed ({uncompressed_total} <= {target_bytes})"
        );

        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ));
        let memory_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_sharded_write_uploading(
            Arc::clone(&store),
            schema,
            stream,
            Some(target_bytes),
            ShardSpec::Single,
            &memory_pool,
            FileUpload::default(),
        )
        .await?;

        assert_eq!(
            files.len(),
            1,
            "compressible data below the compressed target stays in one file instead of rotating on raw Arrow bytes"
        );
        Ok(())
    }

    #[tokio::test]
    async fn first_file_with_incompressible_rows_rotates_at_compressed_target() -> anyhow::Result<()>
    {
        use datafusion::arrow::array::BinaryArray;

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        // Stream 32 batches x 2,048 rows (8 full 8,192-row blocks, ~32 MiB incompressible)
        // against a 6 MiB target so live compressed bytes trigger rotation well before EOF.
        let rows_per_batch = 2_048_i64;
        let schema_for_stream = Arc::clone(&schema);
        let batches = (0_i64..32).map(move |batch_idx| {
            let start = batch_idx * rows_per_batch;
            let ids: Vec<i64> = (start..start + rows_per_batch).collect();
            let values: Vec<Vec<u8>> = ids
                .iter()
                .map(|&id| {
                    let mut state = u64::from_ne_bytes(id.to_ne_bytes())
                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        ^ 0xA076_1D64_78BD_642F;
                    let mut buf = Vec::with_capacity(512);
                    for _ in 0..64 {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        buf.extend_from_slice(&state.to_le_bytes());
                    }
                    buf
                })
                .collect();
            let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
            Ok(RecordBatch::try_new(
                Arc::clone(&schema_for_stream),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(BinaryArray::from_vec(refs)),
                ],
            )
            .expect("valid batch"))
        });

        let target_bytes = 6 * 1024 * 1024_u64;
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(batches),
        ));
        let memory_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_sharded_write_uploading(
            Arc::clone(&store),
            schema,
            stream,
            Some(target_bytes),
            ShardSpec::Single,
            &memory_pool,
            FileUpload::default(),
        )
        .await?;

        assert!(
            (2..=8).contains(&files.len()),
            "incompressible data (~32 MiB) with a 6 MiB compressed target must rotate into 2..=8 files, got {}",
            files.len()
        );
        Ok(())
    }

    #[tokio::test]
    async fn first_file_rotates_at_uncompressed_cap_for_highly_compressible_input()
    -> anyhow::Result<()> {
        use datafusion::arrow::array::StringArray;

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        // Write ~40 MiB of repeated strings (tiny compressed size << 4 MiB target)
        // against a 4 MiB target (raw-byte backstop = 8 * 4 MiB = 32 MiB).
        // Rotation triggers once the first file reaches the 32 MiB raw backstop,
        // placing the remaining rows into the second file.
        let repeated =
            "constant-log-payload-for-raw-byte-backstop-check-0123456789abcde".repeat(16);
        let rows_per_batch = 1_024_usize;
        let rows_per_batch_i64 = i64::try_from(rows_per_batch)?;
        let batches: Vec<RecordBatch> = (0_i64..40)
            .map(|batch_idx| {
                let start = batch_idx * rows_per_batch_i64;
                let ids: Vec<i64> = (start..start + rows_per_batch_i64).collect();
                let values: Vec<&str> = vec![repeated.as_str(); rows_per_batch];
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(StringArray::from(values)),
                    ],
                )
                .expect("valid batch")
            })
            .collect();
        let target_bytes = 4 * 1024 * 1024_u64;
        let uncompressed_total: u64 = u64::try_from(
            batches
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>(),
        )?;
        assert!(
            uncompressed_total > target_bytes * super::MAX_FIRST_FILE_UNCOMPRESSED_MULTIPLIER,
            "fixture must exceed 8x raw cap ({uncompressed_total})"
        );

        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ));
        let memory_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let files = run_sharded_write_uploading(
            Arc::clone(&store),
            schema,
            stream,
            Some(target_bytes),
            ShardSpec::Single,
            &memory_pool,
            FileUpload::default(),
        )
        .await?;

        assert_eq!(
            files.len(),
            2,
            "40 MiB of highly compressible rows against a 4 MiB target (32 MiB raw cap) must produce 2 files"
        );
        let first_file_rows = files[0].summary.row_count();
        let second_file_rows = files[1].summary.row_count();
        assert_eq!(first_file_rows + second_file_rows, 40 * 1_024);
        assert!(
            first_file_rows >= 30 * 1_024 && second_file_rows <= 10 * 1_024,
            "first file must reach the 32 MiB raw backstop before rotating, got [{first_file_rows}, {second_file_rows}]"
        );
        Ok(())
    }
}
