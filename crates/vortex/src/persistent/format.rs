// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashSet;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Formatter;
use std::str::FromStr;
use std::sync::Arc;

use arrow_schema::DataType;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion_catalog::Session;
use datafusion_common::ColumnStatistics;
use datafusion_common::DataFusionError;
use datafusion_common::GetExt;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::Statistics;
use datafusion_common::config::ConfigField;
use datafusion_common::config_namespace;
use datafusion_common::internal_datafusion_err;
use datafusion_common::not_impl_err;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::stats::Precision;
use datafusion_common_runtime::SpawnedTask;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_format::FileFormatFactory;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::file_sink_config::FileSinkConfig;
use datafusion_datasource::sink::DataSinkExec;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_expr::dml::InsertOp;
use datafusion_physical_expr::LexRequirement;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::ExecutionPlanProperties;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use futures::FutureExt;
use futures::StreamExt as _;
use futures::TryStreamExt as _;
use futures::stream;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::path::Path;
use vortex::VortexSessionDefault;
use vortex::array::stats::StatsSet;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::DType;
use vortex::dtype::FieldName;
use vortex::dtype::FieldPath;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::expr::stats;
use vortex::expr::stats::Stat;
use vortex::file::EOF_SIZE;
use vortex::file::FileStatistics;
use vortex::file::Footer;
use vortex::file::MAX_POSTSCRIPT_SIZE;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::VORTEX_FILE_EXTENSION;
use vortex::file::VortexFile;
use vortex::file::WriteStrategyBuilder;
use vortex::io::InstrumentedReadAt;
use vortex::layout::LayoutStrategy;
use vortex::metrics::{DefaultMetricsRegistry, Label, MetricsRegistry};
use vortex::scalar::Scalar;
use vortex::scalar::ScalarValue as VortexScalarValue;
use vortex::session::VortexSession;

use super::access_plan::VortexAccessPlanProvider;
use super::access_plan::VortexRuntimeAccessPlanProvider;
use super::cache::CachedVortexMetadata;
use super::cache::cache_footer;
use super::encode_lease::EncodeLease;
use super::reader::{DefaultVortexReaderFactory, VortexReaderFactory as _, object_store_reader};
use super::segment_cache;
use super::segment_cache::SharedSegmentCache;
use super::sink::{FileWriterConfig, ShardSpec, VortexSink};
use super::sorted_file::SortedFileOrder;
use super::source::VortexSource;
use super::upload::FileUpload;
use super::upload::StagingBudget;
use super::write_observer::VortexWriteObserver;
use crate::PrecisionExt as _;
use crate::convert::TryToDataFusion;

/// How many bytes at the end of a file the first read of an open fetches: the
/// postscript and, for most files, the footer.
pub const DEFAULT_FOOTER_INITIAL_READ_SIZE_BYTES: usize = MAX_POSTSCRIPT_SIZE as usize + EOF_SIZE;

/// Footers [`VortexFormat::files_attest_sorted`] reads at once when they are
/// not cached.
const SORTED_ATTESTATION_READ_CONCURRENCY: usize = 16;
const DEFAULT_TARGET_FILE_SIZE_MB: usize = 128;

/// Controls projection-expression pushdown into Vortex scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProjectionPushdown {
    /// Evaluate all projection expressions after the scan.
    #[default]
    Off,
    /// Push safe projection expressions into the scan and evaluate unsafe fragments after the scan.
    On,
    /// Let Vortex choose the safe projection-pushdown behavior for the scan.
    Auto,
}

impl ProjectionPushdown {
    /// Returns whether this mode enables safe projection-expression pushdown.
    #[must_use]
    pub fn enabled(self) -> bool {
        matches!(self, Self::On | Self::Auto)
    }

    /// Converts a legacy boolean projection-pushdown setting into the enum mode.
    #[must_use]
    pub fn from_bool(enabled: bool) -> Self {
        if enabled { Self::On } else { Self::Off }
    }
}

impl Display for ProjectionPushdown {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => f.write_str("off"),
            Self::On => f.write_str("on"),
            Self::Auto => f.write_str("auto"),
        }
    }
}

impl ConfigField for ProjectionPushdown {
    fn visit<V: datafusion_common::config::Visit>(
        &self,
        v: &mut V,
        key: &str,
        description: &'static str,
    ) {
        v.some(key, self, description);
    }

    fn set(&mut self, key: &str, value: &str) -> DFResult<()> {
        if !key.is_empty() {
            return Err(DataFusionError::Configuration(format!(
                "Config field projection_pushdown is a scalar and does not have nested field {key}"
            )));
        }

        *self = match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Self::Auto,
            "on" | "enabled" | "true" | "1" => Self::On,
            "off" | "disabled" | "false" | "0" => Self::Off,
            value => {
                return Err(DataFusionError::Configuration(format!(
                    "Invalid projection_pushdown value {value:?}; expected 'auto', 'on', or 'off'"
                )));
            }
        };

        Ok(())
    }

    fn reset(&mut self, key: &str) -> DFResult<()> {
        if key.is_empty() {
            *self = Self::default();
            Ok(())
        } else {
            Err(DataFusionError::Configuration(format!(
                "Config field projection_pushdown is a scalar and does not have nested field {key}"
            )))
        }
    }
}

/// Controls intra-file Vortex scan concurrency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScanConcurrency {
    /// Derive per-file scan concurrency from `DataFusion` target partitions and planned file count.
    #[default]
    Auto,
    /// Force serial processing within each Vortex file scan.
    Off,
    /// Use an explicit concurrency value for every Vortex file scan.
    Explicit(usize),
}

impl Display for ScanConcurrency {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::Off => f.write_str("off"),
            Self::Explicit(value) => write!(f, "{value}"),
        }
    }
}

impl FromStr for ScanConcurrency {
    type Err = String;

    /// Parses `auto`, `off` (also `disabled`/`none`/`0`), or a positive integer.
    ///
    /// The single parser for this setting: `ConfigField::set` delegates here, so a
    /// caller reading the mode from its own configuration (e.g. a Spicepod
    /// parameter) accepts exactly the spellings a `DataFusion` `OPTIONS(...)`
    /// clause does.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Self::Auto,
            "off" | "disabled" | "none" | "0" => Self::Off,
            other => {
                let concurrency = other.parse::<usize>().map_err(|err| {
                    format!(
                        "Invalid scan_concurrency value {other:?}; expected 'auto', 'off', or a positive integer: {err}"
                    )
                })?;
                if concurrency == 0 {
                    Self::Off
                } else {
                    Self::Explicit(concurrency)
                }
            }
        })
    }
}

impl ConfigField for ScanConcurrency {
    fn visit<V: datafusion_common::config::Visit>(
        &self,
        v: &mut V,
        key: &str,
        description: &'static str,
    ) {
        v.some(key, self, description);
    }

    fn set(&mut self, key: &str, value: &str) -> DFResult<()> {
        if !key.is_empty() {
            return Err(DataFusionError::Configuration(format!(
                "Config field scan_concurrency is a scalar and does not have nested field {key}"
            )));
        }

        *self = value
            .parse::<Self>()
            .map_err(DataFusionError::Configuration)?;

        Ok(())
    }

    fn reset(&mut self, key: &str) -> DFResult<()> {
        if key.is_empty() {
            *self = Self::default();
            Ok(())
        } else {
            Err(DataFusionError::Configuration(format!(
                "Config field scan_concurrency is a scalar and does not have nested field {key}"
            )))
        }
    }
}

/// Programmatic write-time sharding configuration, set by the caller (e.g. the
/// Cayenne accelerator) via [`VortexFormat::with_write_shard`].
///
/// Absent (or `write_concurrency <= 1`) ⇒ a single serial writer, i.e. the
/// historical behavior. When present, `VortexSink` fans the write across
/// `write_concurrency` concurrent shard writers (clamped to the session's
/// `target_partitions`), routing rows round-robin or hashed by
/// `shard_key_columns`.
#[derive(Debug, Clone, Default)]
pub struct WriteShardConfig {
    /// Number of concurrent shard writers to fan a single write across.
    pub write_concurrency: usize,
    /// Optional key columns to hash-partition rows by (e.g. primary key or
    /// partition value), resolved by name against the write schema. Empty ⇒
    /// distribute whole batches instead of splitting them row-wise.
    pub shard_key_columns: Vec<String>,
    /// Ascending split points that RANGE-partition rows on the first
    /// `shard_key_columns` entry, giving each output file a disjoint, contiguous
    /// slice of that column's domain so a predicate on it prunes. `None` ⇒ hash
    /// the key instead, which spreads every key range across every file.
    ///
    /// Supply `write_concurrency - 1` bounds. Ignored when `shard_key_columns`
    /// is empty. A composite key still range-splits on its leading column —
    /// ordering every column would need a lexicographic comparison this does
    /// not implement — and the remaining columns ride on the spec so an
    /// estimated-bounds hash fallback can rebalance when the unsampled
    /// remainder is one value of that leading column.
    pub range_bounds: Option<Vec<ScalarValue>>,
    /// Sort each shard's rows by the shard key — every column, leading one
    /// first — in runs of at most this many uncompressed bytes before encoding
    /// them. Applies to range- and hash-partitioned writes; a round-robin or
    /// single-writer write has no key to sort by and ignores it. `None` ⇒ rows
    /// keep their arrival order within a shard.
    pub run_sort_bytes: Option<u64>,
    /// The `range_bounds` were estimated from a sample that may not describe
    /// every row the write will see (a table's first load samples the head of
    /// its own input). If one range shard then receives far more than its share
    /// of the rows, the writer hashes the key for the rest of the write instead
    /// of leaving one encoder the remainder. Bounds read off the rows being
    /// rewritten keep their split however the rows fall.
    pub range_bounds_estimated: bool,
    /// The table's partition key: one expression per field, each written over
    /// the table's columns. When set, every file the write produces holds rows of
    /// exactly one value of the key, and the write observer receives that value
    /// with the file (see [`crate::VortexWriteObserver::file_written`]). Each
    /// open file has an encoder of its own, so `max_open_partition_files`, not
    /// `write_concurrency`, is the write's encode fan-out, and the shard key
    /// does not apply.
    pub partition_by: Vec<datafusion_expr::Expr>,
    /// Most partition files a write keeps open or finishing at once with the
    /// encoders it starts with, which bound its encode and upload buffers. A
    /// caller that budgets encoders across writes sets it to the encoders this
    /// write was granted. At least 1; read only with `partition_by`.
    pub max_open_partition_files: usize,
    /// Most partition files a write keeps open or finishing at once in all,
    /// counting one more for each encoder it takes from `partition_encoders`
    /// for a key that arrives when the files it started with are all open.
    /// Read only with `partition_by` and `partition_encoders`.
    pub max_partition_encoders: usize,
    /// Where a write split by partition key takes encoders beyond the files it
    /// starts with (see [`crate::PartitionEncoders`]). `None` takes
    /// none. Read only with `partition_by`.
    pub partition_encoders: Option<Arc<dyn super::sink::PartitionEncoders>>,
    /// Most bytes of rows a write holds in memory, reserved from its memory
    /// pool, for keys that arrive when `max_open_partition_files` are open, so a
    /// write that interleaves more keys than that still writes each key in
    /// large pieces rather than a file per key per batch. 0 holds none. Read
    /// only with `partition_by`.
    pub max_buffered_partition_bytes: usize,
}

/// Vortex implementation of a `DataFusion` [`FileFormat`].
#[derive(Clone)]
pub struct VortexFormat {
    expected_etags: bool,
    session: VortexSession,
    opts: VortexTableOptions,
    access_plan_provider: Option<Arc<dyn VortexAccessPlanProvider>>,
    runtime_access_plan_provider: Option<Arc<dyn VortexRuntimeAccessPlanProvider>>,
    write_observer: Option<Arc<dyn VortexWriteObserver>>,
    segment_cache: Option<Arc<SharedSegmentCache>>,
    write_shard: Option<WriteShardConfig>,
    sorted_files: Option<SortedFileOrder>,
    write_strategy: Option<Arc<dyn LayoutStrategy>>,
    file_upload: FileUpload,
    encode_lease: Option<EncodeLease>,
}

impl Debug for VortexFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VortexFormat")
            .field("opts", &self.opts)
            .field(
                "access_plan_provider",
                &self.access_plan_provider.as_ref().map(|_| "configured"),
            )
            .field(
                "runtime_access_plan_provider",
                &self
                    .runtime_access_plan_provider
                    .as_ref()
                    .map(|_| "configured"),
            )
            .field(
                "write_observer",
                &self.write_observer.as_ref().map(|_| "configured"),
            )
            .field("segment_cache", &self.segment_cache)
            .field(
                "write_strategy",
                &self.write_strategy.as_ref().map(|_| "configured"),
            )
            .field("file_upload", &self.file_upload)
            .field("encode_lease", &self.encode_lease)
            .finish_non_exhaustive()
    }
}

config_namespace! {
    /// Options to configure the [`VortexFormat`].
    ///
    /// Can be set through a DataFusion [`SessionConfig`].
    ///
    /// [`SessionConfig`]: https://docs.rs/datafusion/latest/datafusion/prelude/struct.SessionConfig.html
    pub struct VortexTableOptions {
        /// The number of bytes to read when parsing a file footer.
        ///
        /// Values smaller than `MAX_POSTSCRIPT_SIZE + EOF_SIZE` will be clamped to that minimum
        /// during footer parsing.
        pub footer_initial_read_size_bytes: usize, default = DEFAULT_FOOTER_INITIAL_READ_SIZE_BYTES
        /// Target file size in megabytes for written Vortex files.
        ///
        /// When greater than 0 for non-partitioned writes, Vortex bypasses
        /// DataFusion's file demuxer and splits output files based on
        /// approximate byte size rather than row count.
        pub target_file_size_mb: usize, default = DEFAULT_TARGET_FILE_SIZE_MB
        /// Projection pushdown behavior for the underlying Vortex scan.
        ///
        /// Accepted values are `off`, `on`, or `auto`. `off` reads referenced columns
        /// and evaluates all projection expressions after the scan. `on` and `auto`
        /// push safe projection expressions into the scan while keeping unsafe
        /// fragments above the scan.
        pub projection_pushdown: ProjectionPushdown, default = ProjectionPushdown::Off
        /// The intra-file scan concurrency, controlling the number of row splits to process
        /// concurrently within each file.
        ///
        /// Accepted values are `auto`, `off`, or a positive integer. In `auto` mode, Vortex derives
        /// per-file scan concurrency from DataFusion's target partitions and the number of planned
        /// files in the scan.
        pub scan_concurrency: ScanConcurrency, default = ScanConcurrency::Auto
        /// Total byte capacity for a path-aware segment cache shared by scans using this format.
        pub segment_cache_size_bytes: Option<usize>, default = None
    }
}

impl Eq for VortexTableOptions {}

/// Minimal factory to create [`VortexFormat`] instances.
#[derive(Debug)]
pub struct VortexFormatFactory {
    session: VortexSession,
    options: Option<VortexTableOptions>,
    /// Names the segment cache a created format may size for itself, so its
    /// metrics identify the table rather than a bare sequence number.
    cache_name: Option<Arc<str>>,
}

impl GetExt for VortexFormatFactory {
    fn get_ext(&self) -> String {
        VORTEX_FILE_EXTENSION.to_string()
    }
}

impl VortexFormatFactory {
    /// Creates a new instance with a default [`VortexSession`] and default options.
    #[expect(
        clippy::new_without_default,
        reason = "FormatFactory defines `default` method, so having `Default` implementation is confusing"
    )]
    #[must_use]
    pub fn new() -> Self {
        Self {
            session: VortexSession::default(),
            options: None,
            cache_name: None,
        }
    }

    /// Creates a new instance with customized session and default options for all [`VortexFormat`] instances created from this factory.
    ///
    /// The options can be overridden by table-level configuration pass in [`FileFormatFactory::create`].
    #[must_use]
    pub fn new_with_options(session: VortexSession, options: VortexTableOptions) -> Self {
        Self {
            session,
            options: Some(options),
            cache_name: None,
        }
    }

    /// Override the default options for this factory.
    ///
    /// For example:
    /// ```rust
    /// use vortex_datafusion::{VortexFormatFactory, VortexTableOptions};
    ///
    /// let factory = VortexFormatFactory::new().with_options(VortexTableOptions::default());
    /// ```
    #[must_use]
    pub fn with_options(mut self, options: VortexTableOptions) -> Self {
        self.options = Some(options);
        self
    }

    /// Name the segment cache a created format may size for itself.
    ///
    /// Only reached when the table sets `segment_cache_size_bytes`; without a
    /// name such a cache reports under a sequence number, which tells an operator
    /// that a cache exists but not which table owns it.
    #[must_use]
    pub fn with_cache_name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.cache_name = Some(name.into());
        self
    }
}

impl FileFormatFactory for VortexFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        format_options: &std::collections::HashMap<String, String>,
    ) -> DFResult<Arc<dyn FileFormat>> {
        let mut opts = self.options.clone().unwrap_or_default();
        for (key, value) in format_options {
            if let Some(key) = key.strip_prefix("format.") {
                opts.set(key, value)?;
            } else {
                tracing::trace!("Ignoring options '{key}'");
            }
        }

        Ok(Arc::new(VortexFormat::new_with_options_named(
            self.session.clone(),
            opts,
            self.cache_name.clone(),
        )))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(VortexFormat::new_with_options_named(
            self.session.clone(),
            self.options.clone().unwrap_or_default(),
            self.cache_name.clone(),
        ))
    }
}

impl VortexFormat {
    /// Create a new instance with default options.
    #[must_use]
    pub fn new(session: VortexSession) -> Self {
        Self::new_with_options(session, VortexTableOptions::default())
    }

    /// Creates a new instance with configured by a [`VortexTableOptions`].
    ///
    /// Scans cache segments only when `segment_cache_size_bytes` asks for it. The
    /// process-wide cache is opt-in through [`Self::new_with_process_segment_cache`],
    /// because caching is only sound for a caller whose file paths are immutable.
    #[must_use]
    pub fn new_with_options(session: VortexSession, opts: VortexTableOptions) -> Self {
        Self::new_with_options_named(session, opts, None)
    }

    /// Like [`Self::new_with_options`], but a cache built from
    /// `segment_cache_size_bytes` reports under `name` instead of a bare
    /// sequence number. Callers that know which table they are opening — the
    /// listing connector does — should pass it.
    #[must_use]
    pub fn new_with_options_named(
        session: VortexSession,
        opts: VortexTableOptions,
        cache_name: Option<Arc<str>>,
    ) -> Self {
        let self_cache_name = cache_name;
        let segment_cache = opts
            .segment_cache_size_bytes
            .and_then(|bytes| u64::try_from(bytes).ok())
            .filter(|bytes| *bytes > 0)
            .map(|bytes| SharedSegmentCache::new_private(bytes, self_cache_name.clone()));

        Self {
            session,
            opts,
            expected_etags: false,
            access_plan_provider: None,
            runtime_access_plan_provider: None,
            write_observer: None,
            segment_cache,
            write_shard: None,
            sorted_files: None,
            write_strategy: None,
            file_upload: FileUpload::default(),
            encode_lease: None,
        }
    }

    /// Return the format specific configuration
    #[must_use]
    pub fn options(&self) -> &VortexTableOptions {
        &self.opts
    }

    /// Whether the Vortex file `object` stores each of `columns` of
    /// `table_schema` that it has as that column's own Vortex type, nullability
    /// aside, by the footer `DataFusion`'s file metadata cache in `runtime_env`
    /// holds for it. `infer_stats` leaves the footer of each file it reads
    /// there.
    ///
    /// A file that stores a column as another type has the column's values
    /// cast when it is read, and `infer_stats` casts the footer's bounds of the
    /// column to match. A caller that needs bounds no cast has touched asks
    /// here first.
    ///
    /// `None` when the cache holds no footer valid for `object`, the file is
    /// not a struct, or one of `columns` is not a column of `table_schema` with
    /// a Vortex type.
    #[must_use]
    pub fn cached_footer_stores_columns_as(
        &self,
        runtime_env: &RuntimeEnv,
        object: &ObjectMeta,
        table_schema: &Schema,
        columns: &[usize],
    ) -> Option<bool> {
        let entry = runtime_env
            .cache_manager
            .get_file_metadata_cache()
            .get(&object.location)?;
        if !entry.is_valid_for(object) {
            return None;
        }
        let cached = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedVortexMetadata>()?;
        let stored = cached.footer().dtype().as_struct_fields_opt()?;
        for &column in columns {
            let field = table_schema.fields().get(column)?;
            let Some(stored) = stored.field(field.name()) else {
                continue;
            };
            let own = self.session.arrow().from_arrow_field(field.as_ref()).ok()?;
            if !stored.eq_ignore_nullability(&own) {
                return Some(false);
            }
        }
        Some(true)
    }

    /// The footer of the Vortex file `object`: the one `DataFusion`'s file
    /// metadata cache in `runtime_env` holds for it when that entry is valid for
    /// `object`, else read from the file in `store`. A footer read here is not
    /// put in the cache: the caller reads a fact from it, and whether a scan
    /// keeps a footer is the scan's own decision.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be opened.
    pub async fn file_footer(
        &self,
        runtime_env: &RuntimeEnv,
        store: &Arc<dyn ObjectStore>,
        object: &ObjectMeta,
    ) -> DFResult<Footer> {
        if let Some(entry) = runtime_env
            .cache_manager
            .get_file_metadata_cache()
            .get(&object.location)
            && entry.is_valid_for(object)
            && let Some(cached) = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedVortexMetadata>()
        {
            return Ok(cached.footer().clone());
        }
        let reader = object_store_reader(
            Arc::clone(store),
            object,
            &self.session,
            self.expected_etags,
        );
        let file = self
            .session
            .open_options()
            .with_initial_read_size(self.opts.footer_initial_read_size_bytes)
            .with_file_size(object.size)
            .open_read(reader)
            .await
            .map_err(|e| {
                DataFusionError::Execution(format!(
                    "Failed to open Vortex file {}: {e}",
                    object.location
                ))
            })?;
        Ok(file.footer().clone())
    }

    /// Invalidates every cached artifact Vortex holds for the exact object-store
    /// paths — this format's decoded segments and the file footers in
    /// `DataFusion`'s shared
    /// [`FileMetadataCache`](datafusion_execution::cache::cache_manager::FileMetadataCache)
    /// — evicting the ones it can reach before returning.
    ///
    /// Callers pass the paths of files no committed snapshot reads any more:
    /// either retired files that are still kept for readers already running
    /// (Cayenne releases them when it retires them), or objects a retirement
    /// has confirmed absent.
    /// Neither cache has a TTL or any invalidation of its own, so a retired
    /// artifact leaves only when another `put` pushes it out under capacity
    /// pressure. Both outcomes cost something: pressure that does arrive
    /// reclaims the entry, but until then it holds a share of a budget every
    /// other table draws on and displaces a live artifact when it is finally
    /// evicted, and pressure that never arrives — an idle or generously sized
    /// cache — leaves it resident for the life of the process. This call is the
    /// only way to hand that share back without waiting on that pressure.
    ///
    /// The two halves are not equally ordered against reads already in flight.
    /// The segment half is: `SharedSegmentCache` registers per-path state and
    /// drains in-flight puts before enumerating keys. Both of those waits are
    /// bounded, so a host too saturated to finish them gives up rather than
    /// holding this caller — returning means the wait is over, not always that
    /// every segment is gone. Which segments stay has three outcomes, not two:
    ///
    /// - giving up on the key search leaves every key it would have found cached
    ///   until capacity evicts them;
    /// - giving up on an in-flight write whose put then **completes** costs only a
    ///   moment of residency, because that put removes its own entry once it sees
    ///   the path retired — that self-removal is what makes the bounded drain safe;
    /// - giving up on one that is then **cancelled between its insert and that
    ///   self-removal** leaves the entry cached until capacity evicts it, exactly
    ///   as the search case does. Closing that window needs the retirement
    ///   tombstone tracked in <https://github.com/spiceai/spiceai/issues/12963>.
    ///
    /// The footer half is not ordered against in-flight reads at all —
    /// `infer_schema` and `infer_stats` miss the cache, `await` the object-store
    /// read, and only then insert what they read, so a scan that missed before
    /// this call can insert after it and leave one entry per raced path behind,
    /// on the same terms as any other un-evicted entry above. Giving the footer
    /// side the same coordination is tracked in
    /// <https://github.com/spiceai/spiceai/issues/13447>.
    ///
    /// This call only removes entries, so it never makes a cached entry
    /// staler than it already was: what a raced read inserts after it is what
    /// that read just took from the file.
    ///
    /// Both caches key on the object-store location, so one path set addresses
    /// both; taking them together is what stops a caller releasing one and
    /// silently retaining the other. Evicting a path that turns out to still be
    /// live costs a re-read, not correctness: a stale footer was never servable,
    /// because every read site checks
    /// [`CachedFileMetadataEntry::is_valid_for`](datafusion_execution::cache::cache_manager::CachedFileMetadataEntry::is_valid_for)
    /// against the current object.
    pub async fn invalidate_cached_paths(
        &self,
        runtime_env: &RuntimeEnv,
        table: &str,
        paths: HashSet<Path>,
    ) {
        if paths.is_empty() {
            return;
        }

        // One set clone so the footer sweep below still has the paths after the
        // segment cache consumes them; that ordering is what keeps a failed join
        // from also costing the segment invalidation.
        let footer_paths = paths.clone();
        if let Some(cache) = self.segment_cache.as_ref() {
            cache.invalidate_paths(paths).await;
        }

        // This cache is shared by every table on the environment it belongs to,
        // its lock is taken by every format's `get`/`put`, and dropping an entry
        // deallocates a parsed footer — so a retirement spanning thousands of
        // files would hold a runtime worker for milliseconds against a lock every
        // other table's scans need. Same reasoning as the segment key scan, which
        // is on the blocking pool for it.
        //
        // "the environment it belongs to" is load-bearing: the cache hangs off
        // the `RuntimeEnv`, not the process. A deployment that carves a dedicated
        // Cayenne compaction environment has a second one, which compaction fills
        // and this sweep never reaches, because every retirement caller passes the
        // table context's query environment. Tracked in
        // spiceai/spiceai#13497 — the fix is in how the two environments are built,
        // not here.
        let footer_cache = runtime_env.cache_manager.get_file_metadata_cache();
        if let Err(error) = tokio::task::spawn_blocking(move || {
            for path in &footer_paths {
                footer_cache.remove(path);
            }
        })
        .await
        {
            tracing::error!(
                target: "vortex::footer_cache",
                "Failed to release the memory cached for the files table '{table}' has just retired, so the runtime keeps holding it until another table's reads push it out. Restart the runtime to reclaim it immediately. Cause: {error}. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            );
        }
    }

    /// Returns the current number of cached Vortex segments, or `None` when the
    /// segment cache is disabled.
    pub async fn segment_cache_entry_count(&self) -> Option<u64> {
        match self.segment_cache.as_ref() {
            Some(cache) => Some(cache.entry_count().await),
            None => None,
        }
    }

    /// Cache and require writer `ETag`s for manifests that record them.
    /// A listing reports the current `ETag` and supplies no such expectation.
    #[must_use]
    pub fn with_expected_etags(mut self, enabled: bool) -> Self {
        self.expected_etags = enabled;
        self
    }

    /// Creates a format that attaches access plans and adjusts footer-derived
    /// statistics using the provided provider.
    #[must_use]
    pub fn with_access_plan_provider(
        &self,
        access_plan_provider: Arc<dyn VortexAccessPlanProvider>,
    ) -> Self {
        Self {
            access_plan_provider: Some(access_plan_provider),
            ..self.clone()
        }
    }

    /// Creates a format whose scans also plan each file from the scan's runtime
    /// predicate as the file opens. See [`VortexRuntimeAccessPlanProvider`].
    #[must_use]
    pub fn with_runtime_access_plan_provider(
        &self,
        runtime_access_plan_provider: Arc<dyn VortexRuntimeAccessPlanProvider>,
    ) -> Self {
        Self {
            runtime_access_plan_provider: Some(runtime_access_plan_provider),
            ..self.clone()
        }
    }

    /// The session this format reads and writes files with.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    /// Opens `object`, one of this format's files in `store`, as a scan opens it: at its
    /// recorded size (no `HEAD`), from the footer `runtime_env` caches for it, and through
    /// this format's segment cache. `object_store_url` must be the URL that scans of `store`
    /// use, so that the two share cached footers and segments.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened.
    pub async fn open_file(
        &self,
        runtime_env: &RuntimeEnv,
        store: &Arc<dyn ObjectStore>,
        object_store_url: &ObjectStoreUrl,
        object: &ObjectMeta,
    ) -> DFResult<VortexFile> {
        let reader = DefaultVortexReaderFactory::new(Arc::clone(store), self.expected_etags)
            .create_reader(object, &self.session)?;
        let metrics: Arc<dyn MetricsRegistry> = Arc::new(DefaultMetricsRegistry::default());
        let reader =
            InstrumentedReadAt::new_with_labels(reader, metrics.as_ref(), Vec::<Label>::new());
        super::opener::open_vortex_file(
            &self.session,
            reader,
            &PartitionedFile::from(object.clone()),
            &metrics,
            Vec::new(),
            self.segment_cache.as_ref(),
            &Arc::from(object_store_url.as_str()),
            Some(&runtime_env.cache_manager.get_file_metadata_cache()),
        )
        .await
    }

    /// `statistics` of the file `object`, adjusted by this format's access plan
    /// provider for the rows it hides, as `infer_stats` adjusts a footer's.
    #[must_use]
    fn adjust_statistics(&self, object: &ObjectMeta, statistics: Statistics) -> Statistics {
        match self.access_plan_provider.as_ref() {
            Some(provider) => provider.adjust_statistics(object, statistics),
            None => statistics,
        }
    }

    /// Returns a format whose writes report the file and file-local row position
    /// of every batch they emit, so a caller can build a row-address index during
    /// the write rather than by reading the finished files back.
    #[must_use]
    pub fn with_write_observer(&self, write_observer: Arc<dyn VortexWriteObserver>) -> Self {
        Self {
            write_observer: Some(write_observer),
            ..self.clone()
        }
    }

    /// Returns a format that fans writes across `config.write_concurrency`
    /// concurrent shard writers (clamped to the session `target_partitions`),
    /// routing rows by `config.shard_key_columns` — range-partitioned on the
    /// first key column when `config.range_bounds` supplies split points,
    /// hashed otherwise, and round-robin when no key is set. Used by the Cayenne
    /// accelerator to parallelize the Vortex encode.
    #[must_use]
    pub fn with_write_shard(&self, config: WriteShardConfig) -> Self {
        Self {
            write_shard: Some(config),
            ..self.clone()
        }
    }

    /// Returns a format whose writes hold every file's rows in `order`: each
    /// row is checked as it is written, a row out of order fails the write, and
    /// each file's footer records the order (see
    /// [`SortedFileOrder::attested_by`]). The write's input must already be in
    /// `order`; splitting it across shard writers keeps each file's rows in it,
    /// but a shard's run sort would not, so this format runs none.
    #[must_use]
    pub fn with_sorted_files(&self, order: SortedFileOrder) -> Self {
        Self {
            sorted_files: Some(order),
            ..self.clone()
        }
    }

    /// Whether every file in `files` attests, in its footer, that its rows are
    /// in `order` (see [`SortedFileOrder::attested_by`]). Reads each footer from
    /// the session's file metadata cache, opening and caching the ones it lacks,
    /// up to [`SORTED_ATTESTATION_READ_CONCURRENCY`] at a time; returns on the
    /// first file without the attestation. An empty `files` attests nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when a footer that is not cached cannot be read.
    pub async fn files_attest_sorted(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        files: Vec<ObjectMeta>,
        order: &SortedFileOrder,
    ) -> DFResult<bool> {
        let file_metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        let mut any = false;
        let mut checks = stream::iter(files.into_iter().map(|object| {
            let store = Arc::clone(store);
            let session = self.session.clone();
            let footer_initial_read_size = self.opts.footer_initial_read_size_bytes;
            let file_metadata_cache = Arc::clone(&file_metadata_cache);
            let order = order.clone();
            async move {
                let cached = file_metadata_cache
                    .get(&object.location)
                    .filter(|entry| entry.is_valid_for(&object))
                    .and_then(|entry| {
                        entry
                            .file_metadata
                            .as_any()
                            .downcast_ref::<CachedVortexMetadata>()
                            .map(|m| order.attested_by(m.footer()))
                    });
                if let Some(attested) = cached {
                    return Ok(attested);
                }
                let reader = object_store_reader(store, &object, &session, self.expected_etags);
                let vxf = session
                    .open_options()
                    .with_initial_read_size(footer_initial_read_size)
                    .with_file_size(object.size)
                    .open_read(reader)
                    .await
                    .map_err(|e| {
                        DataFusionError::Execution(format!(
                            "Failed to open Vortex file {}: {e}",
                            object.location
                        ))
                    })?;
                let cached = Arc::new(CachedVortexMetadata::new(&vxf));
                let attested = order.attested_by(cached.footer());
                cache_footer(&file_metadata_cache, object, cached, "files_attest_sorted");
                Ok::<_, DataFusionError>(attested)
            }
        }))
        .buffer_unordered(SORTED_ATTESTATION_READ_CONCURRENCY);
        while let Some(attested) = checks.next().await {
            if !attested? {
                return Ok(false);
            }
            any = true;
        }
        Ok(any)
    }

    /// Returns a format whose writes use `strategy` in place of the writer's default layout
    /// strategy: how columns are compressed and how data blocks are sized. Scans are
    /// unaffected.
    #[must_use]
    pub fn with_write_strategy(&self, strategy: WriteStrategyBuilder) -> Self {
        Self {
            write_strategy: Some(strategy.build()),
            ..self.clone()
        }
    }

    /// Returns a format whose writes upload each file as `upload` says.
    #[must_use]
    pub fn with_file_upload(&self, upload: FileUpload) -> Self {
        Self {
            file_upload: upload,
            ..self.clone()
        }
    }

    /// Returns a format whose writes hold `lease` only while they encode: a
    /// write releases it once every one of its encode shards has encoded its
    /// last file, before that file's last upload step (see [`EncodeLease`]).
    /// Meant for a format built for one write, as Cayenne builds each.
    #[must_use]
    pub fn with_encode_lease(&self, lease: EncodeLease) -> Self {
        Self {
            encode_lease: Some(lease),
            ..self.clone()
        }
    }

    /// Serve this format's scans from the process-wide segment cache.
    ///
    /// **Opt-in, and only sound when this format's file paths are immutable.** The
    /// segment cache has no read-time validation: a file overwritten in place
    /// keeps serving the segments cached under its path. Cayenne qualifies —
    /// every data file is `{uuid7}_p{shard}_{index}.vortex` beneath a uuid7
    /// snapshot directory, so a path is written once and never reused, and
    /// retirement invalidates it explicitly. A listing table over externally
    /// managed files does not: those can be replaced under the same name at any
    /// time, which is why they keep the private, opt-in cache above.
    ///
    /// Falls back to whatever this format already had when the process made no
    /// caching decision (an embedded host that skips the runtime builder), and
    /// caches nothing when the decision was to disable it.
    #[must_use]
    pub fn new_with_process_segment_cache(
        session: VortexSession,
        opts: VortexTableOptions,
    ) -> Self {
        // Decide before constructing, so a caller that ends up on the shared
        // cache never builds — and immediately discards — a private one.
        if let Some(process) = segment_cache::process_segment_cache() {
            let mut format = Self::new_with_options_named(
                session,
                VortexTableOptions {
                    segment_cache_size_bytes: None,
                    ..opts
                },
                None,
            );
            format.segment_cache = Some(Arc::clone(process));
            return format;
        }
        if segment_cache::segment_caching_disabled() {
            return Self::new_with_options_named(
                session,
                VortexTableOptions {
                    segment_cache_size_bytes: None,
                    ..opts
                },
                None,
            );
        }
        // No decision: an embedded host that skipped the runtime builder keeps
        // the cache its own options asked for.
        Self::new_with_options_named(session, opts, None)
    }

    /// Byte capacity of the segment cache backing this format's scans, or `None`
    /// when scans run uncached.
    ///
    /// This is the whole cache's budget, not a share of it: the cache is
    /// process-wide, so every format reports the same figure.
    #[must_use]
    pub fn segment_cache_capacity_bytes(&self) -> Option<u64> {
        self.segment_cache
            .as_ref()
            .map(|cache| cache.capacity_bytes())
    }

    /// The configured intra-write shard config, if write sharding is enabled for
    /// this format (set via [`Self::with_write_shard`]). Read-only; primarily for
    /// inspection and tests.
    #[must_use]
    pub fn write_shard(&self) -> Option<&WriteShardConfig> {
        self.write_shard.as_ref()
    }

    /// The shard run sort, unless the write keeps its input's order: re-sorting
    /// a shard by its key would break the order a sorted write attests.
    fn shard_run_sort_bytes(&self, write_shard: &WriteShardConfig) -> Option<u64> {
        if self.sorted_files.is_some() {
            None
        } else {
            write_shard.run_sort_bytes
        }
    }

    /// Resolve the programmatic [`WriteShardConfig`] into a [`ShardSpec`] for
    /// the write schema. A partition key ⇒ `Partitioned`; `None` /
    /// `write_concurrency <= 1` ⇒ `Single`; an empty key list ⇒ `RoundRobin`;
    /// otherwise `Hash` on the named columns. Unknown shard key column names
    /// fall back to `RoundRobin` rather than failing the write, since sharding
    /// only spreads the encode; a partition key that does not plan over the
    /// write schema fails the write, since its files would not be split by key.
    fn build_shard_spec(
        &self,
        schema: &SchemaRef,
        target_partitions: usize,
    ) -> DFResult<ShardSpec> {
        let Some(write_shard) = self.write_shard.as_ref() else {
            return Ok(ShardSpec::Single);
        };
        if !write_shard.partition_by.is_empty() {
            let df_schema = datafusion_common::DFSchema::try_from(Arc::clone(schema))?;
            let props = datafusion_expr::execution_props::ExecutionProps::new();
            let exprs = write_shard
                .partition_by
                .iter()
                .map(|expr| {
                    datafusion_physical_expr::create_physical_expr(
                        expr,
                        &df_schema,
                        &props,
                        &datafusion_expr::physical_planning_context::PhysicalPlanningContext::default(),
                    )
                    .map_err(|e| {
                        internal_datafusion_err!(
                            "Failed to plan the partition expression '{expr}' over the written columns: {e}"
                        )
                    })
                })
                .collect::<DFResult<Vec<_>>>()?;
            let max_open_files = write_shard.max_open_partition_files.max(1);
            return Ok(ShardSpec::Partitioned {
                exprs,
                max_open_files,
                max_encoders: write_shard.max_partition_encoders.max(max_open_files),
                encoders: write_shard.partition_encoders.clone(),
                max_buffered_bytes: write_shard.max_buffered_partition_bytes,
            });
        }
        let partitions = write_shard
            .write_concurrency
            .clamp(1, target_partitions.max(1));
        if partitions <= 1 {
            return Ok(ShardSpec::Single);
        }
        if write_shard.shard_key_columns.is_empty() {
            return Ok(ShardSpec::RoundRobin(partitions));
        }
        let mut exprs: Vec<PhysicalExprRef> =
            Vec::with_capacity(write_shard.shard_key_columns.len());
        for name in &write_shard.shard_key_columns {
            if let Ok(idx) = schema.index_of(name) {
                exprs.push(Arc::new(Column::new(name, idx)));
            } else {
                // Defensive: the configured key column is absent from the write
                // schema. Degrade to round-robin rather than fail the write, but
                // warn — files silently lose key-clustering.
                tracing::warn!(
                    column = name.as_str(),
                    "Vortex write shard key column not found in output schema; \
                     falling back to round-robin sharding (files will not be key-clustered)"
                );
                return Ok(ShardSpec::RoundRobin(partitions));
            }
        }
        // Range-partition when the caller supplied bounds: same row-wise split
        // as `Hash`, so every encoder is fed from the first batch, but the
        // shards tile the first key column's domain in order instead of
        // scattering it, which is what lets a file's zone maps prune. Remaining
        // key columns are not part of the range comparison; they ride on
        // `hash_exprs` so an estimated-bounds fallback can still rebalance a
        // composite key.
        if let Some(bounds) = write_shard.range_bounds.as_ref()
            && !bounds.is_empty()
            && let Some(expr) = exprs.first()
        {
            return Ok(ShardSpec::Range {
                expr: Arc::clone(expr),
                hash_exprs: exprs,
                bounds: bounds.clone(),
                partitions,
                run_sort_bytes: self.shard_run_sort_bytes(write_shard),
                hash_fallback: write_shard.range_bounds_estimated,
            });
        }
        Ok(ShardSpec::Hash {
            exprs,
            partitions,
            run_sort_bytes: self.shard_run_sort_bytes(write_shard),
        })
    }
}

fn attach_access_plans_to_config(
    mut config: FileScanConfig,
    provider: &dyn VortexAccessPlanProvider,
) -> FileScanConfig {
    config.file_groups = config
        .file_groups
        .into_iter()
        .map(|file_group| {
            let files = file_group
                .into_inner()
                .into_iter()
                .map(|file| attach_access_plan_to_file(file, provider))
                .collect::<Vec<_>>();
            FileGroup::new(files)
        })
        .collect();

    config
}

fn attach_access_plan_to_file(
    file: PartitionedFile,
    provider: &dyn VortexAccessPlanProvider,
) -> PartitionedFile {
    if let Some(access_plan) = provider.access_plan_for_file(&file) {
        file.with_extension(Arc::unwrap_or_clone(access_plan))
    } else {
        file
    }
}

#[async_trait]
impl FileFormat for VortexFormat {
    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    fn get_ext(&self) -> String {
        VORTEX_FILE_EXTENSION.to_string()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> DFResult<String> {
        match file_compression_type.get_variant() {
            CompressionTypeVariant::UNCOMPRESSED => Ok(self.get_ext()),
            _ => Err(DataFusionError::Internal(
                "Vortex does not support file level compression.".into(),
            )),
        }
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> DFResult<SchemaRef> {
        let file_metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();

        let mut file_schemas = stream::iter(objects.iter().cloned())
            .map(|object| {
                let store = Arc::clone(store);
                let session = self.session.clone();
                let opts = self.opts.clone();
                let expected_etags = self.expected_etags;
                let cache = Arc::clone(&file_metadata_cache);

                SpawnedTask::spawn(async move {
                    // Check if we have cached metadata for this file
                    if let Some(entry) = cache.get(&object.location)
                        && entry.is_valid_for(&object)
                        && let Some(cached_vortex) = entry
                            .file_metadata
                            .as_any()
                            .downcast_ref::<CachedVortexMetadata>()
                    {
                        let inferred_schema = session
                            .arrow()
                            .to_arrow_schema(cached_vortex.footer().dtype())?;
                        return VortexResult::Ok((object.location, inferred_schema));
                    }

                    // Not cached or invalid - open the file
                    let reader = object_store_reader(store, &object, &session, expected_etags);

                    let vxf = session
                        .open_options()
                        .with_initial_read_size(opts.footer_initial_read_size_bytes)
                        .with_file_size(object.size)
                        .open_read(reader)
                        .await?;

                    // Cache the metadata
                    let cached_metadata = Arc::new(CachedVortexMetadata::new(&vxf));
                    cache_footer(&cache, object.clone(), cached_metadata, "infer_schema");

                    let inferred_schema = session.arrow().to_arrow_schema(vxf.dtype())?;
                    VortexResult::Ok((object.location, inferred_schema))
                })
                .map(|result| -> DFResult<_> {
                    result
                        .map_err(|e| {
                            DataFusionError::Execution(format!(
                                "Failed to join Vortex infer_schema task: {e}"
                            ))
                        })?
                        .map_err(|e| {
                            DataFusionError::Execution(format!("Failed to infer schema: {e}"))
                        })
                })
            })
            .buffer_unordered(usize::from(
                state.config_options().execution.meta_fetch_concurrency,
            ))
            .try_collect::<Vec<_>>()
            .await?;

        // Get consistent order of schemas for `Schema::try_merge`, as some filesystems don't have deterministic listing orders
        file_schemas.sort_by(|(l1, _), (l2, _)| l1.cmp(l2));
        let file_schemas = file_schemas.into_iter().map(|(_, schema)| schema);

        Ok(Arc::new(Schema::try_merge(file_schemas)?))
    }

    #[tracing::instrument(skip_all, fields(location = object.location.as_ref()))]
    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> DFResult<Statistics> {
        let object = object.clone();
        let object_for_adjustment = object.clone();
        let store = Arc::clone(store);
        let session = self.session.clone();
        let opts = self.opts.clone();
        let file_metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();

        let expected_etags = self.expected_etags;
        let statistics = SpawnedTask::spawn(async move {
            // The cached footer, if any; otherwise open the file and cache it.
            let cached = file_metadata_cache
                .get(&object.location)
                .filter(|entry| entry.is_valid_for(&object))
                .and_then(|entry| {
                    entry
                        .file_metadata
                        .as_any()
                        .downcast_ref::<CachedVortexMetadata>()
                        .map(|m| {
                            footer_statistics(&session, &object.location, m.footer(), &table_schema)
                        })
                });
            if let Some(statistics) = cached {
                return statistics;
            }
            let reader = object_store_reader(store, &object, &session, expected_etags);
            let vxf = session
                .open_options()
                .with_initial_read_size(opts.footer_initial_read_size_bytes)
                .with_file_size(object.size)
                .open_read(reader)
                .await
                .map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Failed to open Vortex file {}: {e}",
                        object.location
                    ))
                })?;
            let cached = Arc::new(CachedVortexMetadata::new(&vxf));
            let statistics =
                footer_statistics(&session, &object.location, cached.footer(), &table_schema);
            cache_footer(&file_metadata_cache, object.clone(), cached, "infer_stats");
            statistics
        })
        .await
        .map_err(|e| {
            DataFusionError::Execution(format!("Failed to join Vortex infer_stats task: {e}"))
        })??;

        Ok(self.adjust_statistics(&object_for_adjustment, statistics))
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        mut file_scan_config: FileScanConfig,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if let Some(provider) = self.access_plan_provider.as_ref() {
            file_scan_config = attach_access_plans_to_config(file_scan_config, provider.as_ref());
        }

        let mut source = file_scan_config
            .file_source()
            .downcast_ref::<VortexSource>()
            .cloned()
            .ok_or_else(|| internal_datafusion_err!("Expected VortexSource"))?;

        source = source
            .with_file_metadata_cache(state.runtime_env().cache_manager.get_file_metadata_cache());

        if let Some(provider) = self.runtime_access_plan_provider.as_ref() {
            source = source.with_runtime_access_plan_provider(Arc::clone(provider));
        }

        let conf = FileScanConfigBuilder::from(file_scan_config)
            .with_source(Arc::new(source))
            .build();

        Ok(DataSourceExec::from_data_source(conf))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if conf.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for Vortex");
        }

        let target_file_size = (self.opts.target_file_size_mb > 0)
            .then(|| {
                u64::try_from(self.opts.target_file_size_mb)
                    .map_err(|e| {
                        internal_datafusion_err!(
                            "target_file_size_mb cannot be represented as u64: {e}"
                        )
                    })
                    .map(|v| v.saturating_mul(1024 * 1024).max(1))
            })
            .transpose()?;

        // For non-partitioned writes, force a single input stream so VortexSink
        // performs one coordinated write per statement instead of one
        // independent write per CPU/input partition.
        //
        // Use coalescing rather than repartitioning to avoid introducing a
        // shuffle/dispatcher step that can interleave batches from different
        // input partitions.
        //
        // For partitioned writes, keep DataFusion's demuxer behavior.
        let input: Arc<dyn ExecutionPlan> = if conf.table_partition_cols.is_empty()
            && input.output_partitioning().partition_count() > 1
        {
            Arc::new(CoalescePartitionsExec::new(input))
        } else {
            input
        };

        let schema = Arc::clone(conf.output_schema());
        let target_partitions = state.config().target_partitions().max(1);
        let shard_spec = self.build_shard_spec(&schema, target_partitions)?;
        let sink = Arc::new(VortexSink::new(
            conf,
            schema,
            FileWriterConfig {
                expected_etags: self.expected_etags,
                session: self.session.clone(),
                strategy: self.write_strategy.clone(),
                upload: self.file_upload,
                staging_budget: StagingBudget::default(),
                sorted: self.sorted_files.clone(),
            },
            target_file_size,
            shard_spec,
            self.write_observer.clone(),
            self.encode_lease.clone(),
        ));

        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)) as _)
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        let mut source = VortexSource::new(table_schema, self.session.clone())
            .with_projection_pushdown(self.opts.projection_pushdown)
            .with_scan_concurrency(self.opts.scan_concurrency);

        source.expected_etags = self.expected_etags;
        if let Some(segment_cache) = self.segment_cache.clone() {
            source = source.with_segment_cache(segment_cache);
        }

        Arc::new(source) as _
    }
}

/// Whether a column's min, max and sum can be used as `DataFusion` statistics.
///
/// Vortex leaves NaN out of a float column's min, max and sum, while `DataFusion`
/// orders a NaN like any other value (`NaN = NaN`; a positive NaN sorts above
/// `+inf`, a negative one below `-inf`) and sums it to NaN. Bounds that left a NaN
/// out would let pruning skip the rows a NaN probe or an `x > c` matches, and let
/// `MIN`/`MAX`/`SUM` be answered from metadata without them, so a float column's
/// are usable only when its stats record that it holds no NaN.
#[must_use]
pub fn bounds_account_for_nan(stats: &StatsSet, dtype: &DType) -> bool {
    !dtype.is_float()
        || stats
            .get_as::<u64>(Stat::NaNCount, &PType::U64.into())
            .as_exact()
            == Some(0)
}

/// A copy of `file` whose `Inexact` min/max are marked `Exact`, for building a
/// `FilePruner` only.
///
/// Vortex footer statistics are the only min/max a Vortex file carries, and Vortex
/// defines an `Inexact` min as at most the true min and an `Inexact` max as at
/// least the true max (a truncated string max is rounded up). Footer bounds of
/// string and binary columns are `Exact` when they fit the default byte bound and
/// `Inexact` when truncated. `FilePruner` reads only `Exact`
/// bounds, because `DataFusion` treats `Inexact` as an estimate, so it would never
/// prune on those columns. A bound wider than the data only keeps more files.
///
/// Never give the result to the planner: it would answer `MIN`/`MAX` from a
/// truncated bound.
#[must_use]
pub fn file_with_footer_bounds_for_pruning(file: &PartitionedFile) -> PartitionedFile {
    let mut file = file.clone();
    if let Some(statistics) = file.statistics.as_mut() {
        let mut exact = (**statistics).clone();
        for column in &mut exact.column_statistics {
            for bound in [&mut column.min_value, &mut column.max_value] {
                if let Precision::Inexact(value) = &*bound {
                    *bound = Precision::Exact(value.clone());
                }
            }
        }
        *statistics = Arc::new(exact);
    }
    file
}

/// A `Min` or `Max` bound, tagged as the column's own Arrow type.
///
/// Bounds are compared against literals of the column's type. `FilterExec` builds
/// an `Interval` from the pair and asserts both endpoints share one type, taking
/// whichever end the file does not describe from the column, so a bound tagged
/// for another type fails planning for every query that projects that column,
/// rather than only costing pruning.
///
/// Vortex has one string dtype and one binary dtype where Arrow has several
/// representations, so a footer bound on a `LargeUtf8` column surfaces as `Utf8`.
/// The column's Vortex dtype is tried first because it reconstructs the types
/// Vortex models directly (dictionaries, temporal extensions); the fallback
/// converts on the value's own dtype and copies the column's tag onto the
/// payload. Decimal bounds also use the column's Arrow storage width: Vortex
/// chooses their width from precision, independently of the Arrow field's width.
/// A value that cannot carry the column's type is reported as no bound.
pub(crate) fn stat_bound_to_df(
    stat: Stat,
    value: stats::Precision<VortexScalarValue>,
    stats_dtype: &DType,
    target_dtype: &DType,
    column_type: &DataType,
) -> stats::Precision<datafusion_common::ScalarValue> {
    let Some(scalar_dtype) = stat.dtype(stats_dtype) else {
        return stats::Precision::Absent;
    };

    value.and_then(|value| {
        let scalar = Scalar::try_new(scalar_dtype, Some(value)).ok()?;
        scalar
            .cast(target_dtype)
            .ok()
            .and_then(|cast| cast.try_to_df().ok())
            .or_else(|| scalar.try_to_df().ok())
            .and_then(|bound| retag_bound_to_column(&bound, column_type))
    })
}

/// `value` as `column_type`, keeping the payload.
///
/// Arrow's string and binary families each hold several representations that
/// Vortex collapses to one dtype, and a bound recorded under one of them still
/// describes the other: bytes for a string column while they are valid UTF-8,
/// text for a binary column as its bytes. A bound with no value describes no
/// bound, so it is dropped rather than retagged.
fn retag_bound_to_column(value: &ScalarValue, column_type: &DataType) -> Option<ScalarValue> {
    if value.is_null() {
        return None;
    }
    let value_type = value.data_type();
    if &value_type == column_type {
        return Some(value.clone());
    }

    // Vortex uses the narrowest decimal width for its precision. Restoring the
    // Arrow field's width only widens storage, without rounding or rescaling.
    if matches!(
        (&value_type, column_type),
        (
            DataType::Decimal32(p, s),
            DataType::Decimal64(target_p, target_s)
                | DataType::Decimal128(target_p, target_s)
                | DataType::Decimal256(target_p, target_s),
        ) | (
            DataType::Decimal64(p, s),
            DataType::Decimal128(target_p, target_s)
                | DataType::Decimal256(target_p, target_s),
        ) | (
            DataType::Decimal128(p, s),
            DataType::Decimal256(target_p, target_s),
        ) if p == target_p && s == target_s
    ) {
        return value
            .cast_to(column_type)
            .ok()
            .filter(|bound| !bound.is_null());
    }

    match column_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let text = match value {
                ScalarValue::Utf8(text)
                | ScalarValue::LargeUtf8(text)
                | ScalarValue::Utf8View(text) => text.clone()?,
                ScalarValue::Binary(bytes)
                | ScalarValue::LargeBinary(bytes)
                | ScalarValue::BinaryView(bytes) => {
                    std::str::from_utf8(bytes.as_deref()?).ok()?.to_string()
                }
                _ => return None,
            };
            Some(match column_type {
                DataType::Utf8 => ScalarValue::Utf8(Some(text)),
                DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(text)),
                _ => ScalarValue::Utf8View(Some(text)),
            })
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let bytes = match value {
                ScalarValue::Binary(bytes)
                | ScalarValue::LargeBinary(bytes)
                | ScalarValue::BinaryView(bytes) => bytes.clone()?,
                ScalarValue::Utf8(text)
                | ScalarValue::LargeUtf8(text)
                | ScalarValue::Utf8View(text) => text.as_deref()?.as_bytes().to_vec(),
                _ => return None,
            };
            Some(match column_type {
                DataType::Binary => ScalarValue::Binary(Some(bytes)),
                DataType::LargeBinary => ScalarValue::LargeBinary(Some(bytes)),
                _ => ScalarValue::BinaryView(Some(bytes)),
            })
        }
        _ => None,
    }
}

fn scalar_stat_to_df(
    stat: Stat,
    value: stats::Precision<VortexScalarValue>,
    stats_dtype: &DType,
    target_dtype: &DType,
) -> stats::Precision<datafusion_common::ScalarValue> {
    let Some(scalar_dtype) = stat.dtype(stats_dtype) else {
        return stats::Precision::Absent;
    };

    value
        .map(|stat_value| {
            Scalar::try_new(scalar_dtype, Some(stat_value))?
                .cast(target_dtype)?
                .try_to_df()
        })
        .transpose()
        .unwrap_or(stats::Precision::Absent)
}

/// The statistics [`VortexFormat`]'s `infer_stats` reports for the file at
/// `location` whose footer is `footer`, laid out as `table_schema`, before an
/// access plan provider adjusts them for deleted rows. A writer that has just
/// written the file can record them without reading it back.
///
/// # Errors
///
/// The footer's type is not a struct, its row count does not fit in `usize`,
/// or a column of `table_schema` has no Vortex type.
pub fn footer_statistics(
    session: &VortexSession,
    location: &Path,
    footer: &Footer,
    table_schema: &Schema,
) -> DFResult<Statistics> {
    let dtype = footer.dtype();
    let row_count = footer.row_count();
    if dtype.as_struct_fields_opt().is_none() {
        return Err(DataFusionError::Execution(format!(
            "Failed to infer statistics for Vortex file {location}: file dtype is not a struct"
        )));
    }

    let num_rows = usize::try_from(row_count).map_err(|_| {
        DataFusionError::Execution(format!(
            "Failed to infer statistics for Vortex file {location}: row count {row_count} cannot be represented as usize"
        ))
    })?;

    // Evaluate the statistics for each column that we are able to return to DataFusion.
    let Some(file_stats) = footer.statistics() else {
        // If the file has no column stats, the best we can do is return a row count.
        return Ok(Statistics {
            num_rows: Precision::Exact(num_rows),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::default(); table_schema.fields().len()],
        });
    };

    let mut sum_of_column_byte_sizes = stats::Precision::exact(0_usize);
    let mut column_statistics = Vec::with_capacity(table_schema.fields().len());

    for field in table_schema.fields() {
        // If the column does not exist, continue. This can happen if the schema has evolved
        // but we have not yet updated the Vortex file.
        let Some((stats_set, stats_dtype)) = column_stats(file_stats, field.name()) else {
            // The default sets all statistics to `Precision<Absent>`.
            column_statistics.push(ColumnStatistics::default());
            continue;
        };
        let (stats_set, stats_dtype) = (&stats_set, &stats_dtype);

        // Update the total size in bytes.
        let column_size =
            stats_set.get_as::<usize>(Stat::UncompressedSizeInBytes, &PType::U64.into());
        sum_of_column_byte_sizes = sum_of_column_byte_sizes
            .zip(column_size)
            .map(|(acc, size)| acc + size);

        let target_dtype = session.arrow().from_arrow_field(field.as_ref()).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to infer statistics for Vortex file {location}: column '{}' has no Vortex type: {e}",
                field.name()
            ))
        })?;
        // Float bounds and sums leave NaN out; see `bounds_account_for_nan`.
        let bounds_usable = bounds_account_for_nan(stats_set, stats_dtype);
        let bound = |stat: Stat| {
            if bounds_usable {
                stat_bound_to_df(
                    stat,
                    stats_set.get(stat),
                    stats_dtype,
                    &target_dtype,
                    field.data_type(),
                )
            } else {
                stats::Precision::Absent
            }
        };
        let min = bound(Stat::Min);
        let max = bound(Stat::Max);

        let null_count = stats_set.get_as::<usize>(Stat::NullCount, &PType::U64.into());

        // Surface the column sum from the Vortex footer (`Stat::Sum`) so
        // whole-table `SUM`/`AVG` can be answered from metadata without a
        // scan. We deliberately keep the sum in its *own* widened dtype
        // (`Stat::Sum.dtype`) rather than casting down to the column's
        // arrow type: the sum of e.g. an `Int32` column is an `Int64` in
        // DataFusion, and narrowing here would lose width or overflow.
        let sum = match Stat::Sum.dtype(stats_dtype) {
            Some(sum_dtype) if bounds_usable => {
                scalar_stat_to_df(Stat::Sum, stats_set.get(Stat::Sum), stats_dtype, &sum_dtype)
            }
            _ => stats::Precision::Absent,
        };

        let null_count = null_count.to_df();
        let min_value = min.to_df();
        let max_value = max.to_df();
        let distinct_count = singleton_distinct_count(&min_value, &max_value, &null_count)
            .unwrap_or_else(|| {
                distinct_count_from_is_constant(
                    stats_set
                        .get_as::<bool>(Stat::IsConstant, &DType::Bool(Nullability::NonNullable)),
                )
            });
        column_statistics.push(ColumnStatistics {
            null_count,
            min_value,
            max_value,
            sum_value: sum.to_df(),
            distinct_count,
            // TODO(connor): Is this correct?
            byte_size: column_size.to_df(),
        });
    }

    let total_byte_size = sum_of_column_byte_sizes.to_df();

    Ok(Statistics {
        num_rows: Precision::Exact(num_rows),
        total_byte_size,
        column_statistics,
    })
}

/// The statistics a file records for its top-level column `name`, with the column's Vortex type,
/// or `None` if it records none.
///
/// The column is looked up by name rather than by position: a file can carry nested statistics,
/// which are stored in post-order over every field, so a position is not a top-level column.
#[must_use]
pub fn column_stats(file_stats: &FileStatistics, name: &str) -> Option<(StatsSet, DType)> {
    file_stats
        .get_by_path(&FieldPath::from_name(FieldName::from(name)))
        .map(|(aggregates, dtype)| (aggregates.to_stats_set(), dtype.clone()))
}

/// One distinct value when the exact bounds are equal and there is no null.
///
/// The bounds reach `DataFusion` only when they account for NaN (see
/// [`bounds_account_for_nan`]), so equal float bounds are not hiding a NaN. A null would be a
/// second distinct value, so its count has to be an exact zero. `-0.0` and `0.0` are not equal
/// here, so a column holding both is not counted as one value.
#[must_use]
pub fn singleton_distinct_count(
    min: &Precision<ScalarValue>,
    max: &Precision<ScalarValue>,
    null_count: &Precision<usize>,
) -> Option<Precision<usize>> {
    match (min, max, null_count) {
        (Precision::Exact(min), Precision::Exact(max), Precision::Exact(0))
            if !min.is_null() && min == max =>
        {
            Some(Precision::Exact(1))
        }
        _ => None,
    }
}

fn distinct_count_from_is_constant(is_constant: stats::Precision<bool>) -> Precision<usize> {
    match is_constant.as_exact() {
        Some(true) => Precision::Exact(1),
        Some(false) | None => Precision::Absent,
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    use crate::common_tests::TestSessionContext;
    use crate::convert::FromDataFusion;
    use datafusion_common::arrow::datatypes::i256;
    use datafusion_physical_plan::{StatisticsArgs, StatisticsContext};

    /// Pruning reads `Inexact` footer min/max as bounds; nothing else changes, and
    /// the file the planner keeps is left as it was.
    #[test]
    fn footer_bounds_for_pruning_mark_only_min_max_exact() {
        let string = |v: &str| ScalarValue::Utf8(Some(v.to_string()));
        let column = ColumnStatistics {
            null_count: Precision::Inexact(3),
            min_value: Precision::Inexact(string("apple")),
            max_value: Precision::Inexact(string("bb")),
            sum_value: Precision::Absent,
            distinct_count: Precision::Inexact(2),
            byte_size: Precision::Absent,
        };
        let file = PartitionedFile::new("f.vortex", 100).with_statistics(Arc::new(Statistics {
            num_rows: Precision::Inexact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![column.clone()],
        }));

        let pruning = file_with_footer_bounds_for_pruning(&file);
        let pruned_column = &pruning
            .statistics
            .as_ref()
            .expect("statistics")
            .column_statistics[0];
        assert_eq!(pruned_column.min_value, Precision::Exact(string("apple")));
        assert_eq!(pruned_column.max_value, Precision::Exact(string("bb")));
        assert_eq!(pruned_column.null_count, Precision::Inexact(3));
        assert_eq!(pruned_column.distinct_count, Precision::Inexact(2));
        assert_eq!(
            pruning.statistics.as_ref().expect("statistics").num_rows,
            Precision::Inexact(10)
        );
        assert_eq!(
            file.statistics
                .as_ref()
                .expect("statistics")
                .column_statistics[0],
            column
        );
    }

    /// Equal exact bounds and no null are one distinct value; anything less certain is not.
    #[test]
    fn equal_exact_bounds_without_nulls_are_one_distinct_value() {
        let int = |v: i64| Precision::Exact(ScalarValue::Int64(Some(v)));
        let float = |v: f64| Precision::Exact(ScalarValue::Float64(Some(v)));
        assert_eq!(
            singleton_distinct_count(&int(5), &int(5), &Precision::Exact(0)),
            Some(Precision::Exact(1))
        );
        assert_eq!(
            singleton_distinct_count(&int(5), &int(6), &Precision::Exact(0)),
            None
        );
        // A null is a second value, and an unknown null count may hide one.
        assert_eq!(
            singleton_distinct_count(&int(5), &int(5), &Precision::Exact(1)),
            None
        );
        assert_eq!(
            singleton_distinct_count(&int(5), &int(5), &Precision::Absent),
            None
        );
        // Inexact bounds only enclose the values.
        assert_eq!(
            singleton_distinct_count(
                &Precision::Inexact(ScalarValue::Int64(Some(5))),
                &int(5),
                &Precision::Exact(0)
            ),
            None
        );
        // The two signed zeros are distinct values.
        assert_eq!(
            singleton_distinct_count(&float(-0.0), &float(0.0), &Precision::Exact(0)),
            None
        );
    }

    #[test]
    fn decimal_bounds_preserve_arrow_width_and_statistical_precision() -> anyhow::Result<()> {
        for expected in [
            ScalarValue::Decimal32(Some(-4_200), 5, 2),
            ScalarValue::Decimal64(Some(-4_200), 5, 2),
            ScalarValue::Decimal128(Some(-4_200), 5, 2),
            ScalarValue::Decimal256(Some(i256::from_i128(-4_200)), 5, 2),
            ScalarValue::Decimal64(Some(4_200), 10, 2),
            ScalarValue::Decimal128(Some(4_200), 10, 2),
            ScalarValue::Decimal256(Some(i256::from_i128(4_200)), 10, 2),
            ScalarValue::Decimal128(Some(i128::from(i64::MAX) + 1), 20, 2),
            ScalarValue::Decimal256(Some(i256::from_i128(i128::from(i64::MAX) + 1)), 20, 2),
            ScalarValue::Decimal256(Some(i256::from_i128(i128::MAX)), 50, 10),
            ScalarValue::Decimal128(Some(99_999), 5, -2),
            ScalarValue::Decimal256(Some(i256::ZERO), 5, 2),
        ] {
            let scalar = Scalar::from_df(&expected)?;
            let raw = scalar
                .value()
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("expected a non-null decimal bound"))?;
            let column_type = expected.data_type();
            for stat in [Stat::Min, Stat::Max] {
                for value in [
                    stats::Precision::Exact(raw.clone()),
                    stats::Precision::Inexact(raw.clone()),
                ] {
                    let expected_stat = value.as_ref().map(|_| expected.clone());
                    assert_eq!(
                        stat_bound_to_df(stat, value, scalar.dtype(), scalar.dtype(), &column_type),
                        expected_stat,
                        "{stat:?} bound for {column_type:?}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn decimal_bounds_reject_narrowing_rescaling_and_nulls() {
        for (value, column_type) in [
            (
                ScalarValue::Decimal64(Some(42), 5, 2),
                DataType::Decimal32(5, 2),
            ),
            (
                ScalarValue::Decimal64(Some(4_200), 10, 2),
                DataType::Decimal128(10, 3),
            ),
            (
                ScalarValue::Decimal64(Some(4_200), 10, 2),
                DataType::Decimal128(12, 2),
            ),
            (
                ScalarValue::Decimal64(Some(i64::MAX), 9, 2),
                DataType::Decimal32(9, 2),
            ),
            (
                ScalarValue::Decimal32(None, 5, 2),
                DataType::Decimal128(5, 2),
            ),
            (ScalarValue::Int64(Some(42)), DataType::Decimal128(10, 2)),
        ] {
            assert_eq!(retag_bound_to_column(&value, &column_type), None);
        }
    }

    #[test]
    fn string_bounds_take_the_columns_representation() {
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::Utf8(Some("N".to_string())),
                &DataType::LargeUtf8
            ),
            Some(ScalarValue::LargeUtf8(Some("N".to_string()))),
            "a `Utf8` bound keeps its value as the `LargeUtf8` column's bound"
        );
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::LargeUtf8(Some("N".to_string())),
                &DataType::Utf8View
            ),
            Some(ScalarValue::Utf8View(Some("N".to_string()))),
            "and back the other way"
        );
        assert_eq!(
            retag_bound_to_column(&ScalarValue::Utf8(None), &DataType::LargeUtf8),
            None,
            "a bound with no value describes no bound"
        );
    }

    #[test]
    fn bounds_survive_the_string_and_binary_families_being_swapped() {
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::Binary(Some(b"Y".to_vec())),
                &DataType::LargeUtf8
            ),
            Some(ScalarValue::LargeUtf8(Some("Y".to_string()))),
            "a bound recorded as bytes is still the string column's bound"
        );
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::LargeUtf8(Some("Y".to_string())),
                &DataType::Binary
            ),
            Some(ScalarValue::Binary(Some(b"Y".to_vec()))),
            "and the same holds for a binary column whose bound came back as text"
        );
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::Binary(Some(vec![0xff, 0xfe])),
                &DataType::Utf8
            ),
            None,
            "bytes that are not text are not a bound for a string column"
        );
    }

    #[test]
    fn a_bound_of_another_family_is_dropped_rather_than_mistagged() {
        assert_eq!(
            retag_bound_to_column(&ScalarValue::Int32(Some(7)), &DataType::LargeUtf8),
            None,
            "a number is not a bound for a string column"
        );
        assert_eq!(
            retag_bound_to_column(
                &ScalarValue::LargeUtf8(Some("N".to_string())),
                &DataType::Int64
            ),
            None,
            "and text is not a bound for a numeric column"
        );
    }

    #[tokio::test]
    async fn create_table() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex  \
                LOCATION 'table/'",
            )
            .await?;

        assert!(ctx.session.table_exist("my_tbl")?);

        Ok(())
    }

    #[tokio::test]
    async fn configure_format_source() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl \
                (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex \
                LOCATION 'table/' \
                OPTIONS( footer_initial_read_size_bytes '12345', scan_concurrency '3' );",
            )
            .await?
            .collect()
            .await?;

        // The table's OPTIONS must reach the Vortex format the table reads with.
        let provider = ctx.session.table_provider("my_tbl").await?;
        let listing = provider
            .downcast_ref::<datafusion::datasource::listing::ListingTable>()
            .ok_or_else(|| anyhow::anyhow!("a Vortex external table is a listing table"))?;
        let format = listing
            .options()
            .format
            .downcast_ref::<VortexFormat>()
            .ok_or_else(|| anyhow::anyhow!("the table must read with the Vortex format"))?;
        assert_eq!(format.options().footer_initial_read_size_bytes, 12345);
        assert_eq!(
            format.options().scan_concurrency,
            ScanConcurrency::Explicit(3)
        );

        Ok(())
    }

    /// Verifies the Vortex -> DataFusion statistics boundary: a written
    /// Vortex file surfaces per-column byte sizes (from the footer's
    /// `UncompressedSizeInBytes`) into `ColumnStatistics.byte_size` — including for
    /// variable-width (`Utf8`) columns — and a projected scan reports only the
    /// projected columns' bytes rather than the full unprojected row width.
    #[tokio::test]
    async fn propagates_per_column_byte_size() -> anyhow::Result<()> {
        let ctx = TestSessionContext::new(true);

        // Wide schema: fixed-width Int, a narrow Utf8, and a FAT Utf8 (`data`)
        // standing in for a `VARCHAR(500)`-style column.
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE t \
                 (id INT NOT NULL, s VARCHAR NOT NULL, data VARCHAR NOT NULL) \
                 STORED AS vortex LOCATION 'table/'",
            )
            .await?
            .collect()
            .await?;

        // Write a known number of rows; `data` holds a long value so dropping it
        // via projection produces a large, unmistakable drop in total_byte_size.
        let n = 8usize;
        let wide = "x".repeat(200);
        let values = (1..=n)
            .map(|i| format!("({i}, 's{i}', '{wide}')"))
            .collect::<Vec<_>>()
            .join(", ");
        ctx.session
            .sql(&format!("INSERT INTO t VALUES {values}"))
            .await?
            .collect()
            .await?;

        let provider = ctx.session.table_provider("t").await?;
        let state = ctx.session.state();

        // --- All columns: per-column byte_size present, total == sum ---------
        let all_plan = provider.scan(&state, None, &[], None).await?;
        let all = StatisticsContext::new().compute(&*all_plan, &StatisticsArgs::new())?;
        assert_eq!(all.num_rows.get_value(), Some(&n), "row count");

        let id_bytes = *all.column_statistics[0]
            .byte_size
            .get_value()
            .expect("Int column byte_size must be populated");
        let s_bytes = *all.column_statistics[1]
            .byte_size
            .get_value()
            .expect("narrow Utf8 byte_size must be populated");
        let data_bytes = *all.column_statistics[2]
            .byte_size
            .get_value()
            .expect("wide Utf8 byte_size must be populated");

        assert!(
            id_bytes >= 4 * n,
            "Int32 byte_size should be >= 4*rows, got {id_bytes}"
        );
        assert!(
            data_bytes > s_bytes,
            "wide column must report more bytes than the narrow one ({data_bytes} vs {s_bytes})"
        );

        let all_total = *all
            .total_byte_size
            .get_value()
            .expect("all-columns total present");
        assert_eq!(
            all_total,
            id_bytes + s_bytes + data_bytes,
            "all-columns total_byte_size must equal the sum of per-column byte_size"
        );

        // --- Projected scans: total reflects ONLY the projected columns ------
        // Project [id] (fixed-width): total is just the int column.
        let proj_id_cols = vec![0usize];
        let proj_id_plan = provider
            .scan(&state, Some(&proj_id_cols), &[], None)
            .await?;
        let proj_id = StatisticsContext::new().compute(&*proj_id_plan, &StatisticsArgs::new())?;
        assert_eq!(
            proj_id.total_byte_size.get_value(),
            Some(&id_bytes),
            "projecting [id] must report only the id column's bytes"
        );

        // Project [s] (variable-width survives, fat `data` dropped).
        let proj_s_cols = vec![1usize];
        let proj_s_plan = provider.scan(&state, Some(&proj_s_cols), &[], None).await?;
        let proj_s = StatisticsContext::new().compute(&*proj_s_plan, &StatisticsArgs::new())?;
        assert_eq!(
            proj_s.total_byte_size.get_value(),
            Some(&s_bytes),
            "projecting [s] must report only the s column's bytes, not the full row"
        );
        assert!(
            *proj_s
                .total_byte_size
                .get_value()
                .expect("projected total present")
                < all_total,
            "projected total must drop the unprojected wide `data` column"
        );

        Ok(())
    }

    /// Footer eviction must not be conditional on this format owning a segment
    /// cache. The two caches are independent — a format with no segment cache
    /// still `put`s every footer it reads into the shared, process-wide
    /// `FileMetadataCache` — so gating the eviction on the segment cache would
    /// leave exactly those deployments unable to release anything.
    ///
    /// Also pins the blast radius: only the named paths are evicted.
    #[tokio::test]
    async fn invalidating_retired_paths_evicts_their_footers_with_no_segment_cache()
    -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();
        for table in ["retired", "live"] {
            ctx.session
                .sql(&format!(
                    "CREATE EXTERNAL TABLE {table} (id INT NOT NULL) \
                     STORED AS vortex LOCATION '{table}/'"
                ))
                .await?
                .collect()
                .await?;
            ctx.session
                .sql(&format!("INSERT INTO {table} VALUES (1), (2), (3)"))
                .await?
                .collect()
                .await?;
            // Reading is what caches the footers (`infer_schema` / `infer_stats`).
            ctx.session
                .sql(&format!("SELECT * FROM {table}"))
                .await?
                .collect()
                .await?;
        }

        let runtime_env = ctx.session.runtime_env();
        // `LOCATION 'retired/'` resolves against the process working directory,
        // so match the table's own directory rather than a leading prefix.
        let cached = |table: &str| {
            let dir = format!("/{table}/");
            runtime_env
                .cache_manager
                .get_file_metadata_cache()
                .list_entries()
                .into_keys()
                .filter(|path| path.as_ref().contains(&dir))
                .collect::<HashSet<Path>>()
        };

        let retired = cached("retired");
        let live_before = cached("live");
        assert!(
            !retired.is_empty() && !live_before.is_empty(),
            "reading both tables must cache both tables' footers"
        );

        let format =
            VortexFormat::new_with_options(VortexSession::default(), VortexTableOptions::default());
        assert_eq!(
            format.segment_cache_capacity_bytes(),
            None,
            "this test's whole point is a format with no segment cache of its own"
        );

        // Retire through the entry point production uses, so a footer eviction
        // reached only when a segment cache happens to exist fails here. The
        // extra path was never cached — it stands in for a retirement reporting
        // a file whose footer no scan ever read, which must pass harmlessly.
        let mut to_retire = retired.clone();
        to_retire.insert(Path::from("retired/never-opened.vortex"));
        format
            .invalidate_cached_paths(&runtime_env, "retired", to_retire)
            .await;
        assert!(
            cached("retired").is_empty(),
            "a retired file's footer must not survive its file, segment cache or not"
        );
        assert_eq!(
            cached("live"),
            live_before,
            "a table nothing retired must keep every footer it had"
        );

        Ok(())
    }

    #[test]
    fn format_plumbs_footer_initial_read_size() {
        let mut opts = VortexTableOptions::default();
        opts.set("footer_initial_read_size_bytes", "12345")
            .expect("setting footer_initial_read_size_bytes should succeed");

        let format = VortexFormat::new_with_options(VortexSession::default(), opts);
        assert_eq!(format.options().footer_initial_read_size_bytes, 12345);
    }

    fn schema_with(cols: &[(&str, arrow_schema::DataType)]) -> SchemaRef {
        Arc::new(Schema::new(
            cols.iter()
                .map(|(n, t)| arrow_schema::Field::new(*n, t.clone(), false))
                .collect::<Vec<_>>(),
        ))
    }

    fn shard_format(write_concurrency: usize, keys: &[&str]) -> VortexFormat {
        shard_format_with_bounds(write_concurrency, keys, None)
    }

    fn shard_format_with_bounds(
        write_concurrency: usize,
        keys: &[&str],
        range_bounds: Option<Vec<ScalarValue>>,
    ) -> VortexFormat {
        VortexFormat::new(VortexSession::default()).with_write_shard(WriteShardConfig {
            write_concurrency,
            shard_key_columns: keys.iter().map(|s| (*s).to_string()).collect(),
            range_bounds,
            run_sort_bytes: None,
            range_bounds_estimated: false,
            ..WriteShardConfig::default()
        })
    }

    #[test]
    fn build_shard_spec_without_write_shard_is_single() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        let format = VortexFormat::new(VortexSession::default());
        assert!(matches!(
            format.build_shard_spec(&schema, 8).expect("shard spec"),
            ShardSpec::Single
        ));
    }

    #[test]
    fn build_shard_spec_clamps_write_concurrency_to_target_partitions() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        // Asking for 100 shards with target_partitions=4 must clamp to 4.
        match shard_format(100, &["k"])
            .build_shard_spec(&schema, 4)
            .expect("shard spec")
        {
            ShardSpec::Hash { partitions, .. } => assert_eq!(partitions, 4),
            _ => panic!("expected Hash with clamped partitions=4"),
        }
    }

    #[test]
    fn build_shard_spec_one_partition_is_single() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        // write_concurrency 8 but target_partitions 1 → clamp to 1 → Single.
        assert!(matches!(
            shard_format(8, &["k"])
                .build_shard_spec(&schema, 1)
                .expect("shard spec"),
            ShardSpec::Single
        ));
    }

    #[test]
    fn build_shard_spec_no_keys_is_round_robin() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        assert!(matches!(
            shard_format(4, &[])
                .build_shard_spec(&schema, 8)
                .expect("shard spec"),
            ShardSpec::RoundRobin(4)
        ));
    }

    /// Bounds on a single key column select the range split, which tiles the
    /// key domain in order instead of scattering it like a hash.
    #[test]
    fn build_shard_spec_bounds_select_range() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        let bounds = vec![ScalarValue::Int64(Some(10)), ScalarValue::Int64(Some(20))];
        match shard_format_with_bounds(3, &["k"], Some(bounds))
            .build_shard_spec(&schema, 8)
            .expect("shard spec")
        {
            ShardSpec::Range {
                partitions, bounds, ..
            } => {
                assert_eq!(partitions, 3);
                assert_eq!(bounds.len(), 2);
            }
            other => panic!("expected Range, got {other:?}"),
        }
    }

    /// A composite key with bounds range-splits on the leading column and keeps
    /// every key column for a hash fallback. Ordering the full key would need a
    /// lexicographic comparison the range split does not implement.
    #[test]
    fn build_shard_spec_composite_key_with_bounds_ranges_on_the_leading_column() {
        let schema = schema_with(&[
            ("k", arrow_schema::DataType::Int64),
            ("j", arrow_schema::DataType::Int64),
        ]);
        let bounds = vec![ScalarValue::Int64(Some(10))];
        match shard_format_with_bounds(2, &["k", "j"], Some(bounds))
            .build_shard_spec(&schema, 8)
            .expect("shard spec")
        {
            ShardSpec::Range {
                expr, hash_exprs, ..
            } => {
                assert!(
                    expr.to_string().contains('k'),
                    "range routing uses the leading shard key column, got {expr}"
                );
                assert_eq!(
                    hash_exprs.len(),
                    2,
                    "the fallback must hash every shard key column"
                );
                let names: String = hash_exprs.iter().map(ToString::to_string).collect();
                assert!(
                    names.contains('k') && names.contains('j'),
                    "hash exprs must reference both key columns, got: {names}"
                );
            }
            other => panic!("expected Range on the leading column, got {other:?}"),
        }
    }

    /// Without bounds a keyed write hashes, which is the behavior that predates
    /// range partitioning.
    #[test]
    fn build_shard_spec_key_without_bounds_hashes() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        assert!(matches!(
            shard_format_with_bounds(4, &["k"], None)
                .build_shard_spec(&schema, 8)
                .expect("shard spec"),
            ShardSpec::Hash { .. }
        ));
    }

    #[test]
    fn build_shard_spec_unknown_key_falls_back_to_round_robin() {
        let schema = schema_with(&[("k", arrow_schema::DataType::Int64)]);
        // "missing" is absent from the schema → degrade to round-robin (warns),
        // never silently produce a Hash over a bogus column.
        assert!(matches!(
            shard_format(4, &["missing"])
                .build_shard_spec(&schema, 8)
                .expect("shard spec"),
            ShardSpec::RoundRobin(4)
        ));
    }

    #[test]
    fn build_shard_spec_composite_keys_hash_all_columns() {
        let schema = schema_with(&[
            ("w_id", arrow_schema::DataType::Int64),
            ("d_id", arrow_schema::DataType::Int64),
            ("payload", arrow_schema::DataType::Utf8),
        ]);
        match shard_format(4, &["w_id", "d_id"])
            .build_shard_spec(&schema, 8)
            .expect("shard spec")
        {
            ShardSpec::Hash {
                exprs, partitions, ..
            } => {
                assert_eq!(partitions, 4);
                assert_eq!(exprs.len(), 2, "composite key must hash both columns");
                let names: String = exprs.iter().map(ToString::to_string).collect();
                assert!(
                    names.contains("w_id") && names.contains("d_id"),
                    "hash exprs must reference both key columns, got: {names}"
                );
            }
            _ => panic!("expected Hash over the composite key"),
        }
    }

    /// A partition key selects the per-key split whatever the concurrency, and
    /// plans its expressions over the written columns by name.
    #[test]
    fn build_shard_spec_partition_key_selects_partitioned() {
        let schema = schema_with(&[
            ("payload", arrow_schema::DataType::Utf8),
            ("tenant", arrow_schema::DataType::Utf8),
        ]);
        let format =
            VortexFormat::new(VortexSession::default()).with_write_shard(WriteShardConfig {
                write_concurrency: 1,
                partition_by: vec![datafusion_expr::col("tenant")],
                max_open_partition_files: 0,
                ..WriteShardConfig::default()
            });
        match format.build_shard_spec(&schema, 8).expect("shard spec") {
            ShardSpec::Partitioned {
                exprs,
                max_open_files,
                max_encoders,
                encoders,
                max_buffered_bytes: _,
            } => {
                assert_eq!(max_encoders, 1, "no more files than it starts with");
                assert!(encoders.is_none(), "no encoders to take");
                assert_eq!(exprs.len(), 1);
                assert_eq!(exprs[0].to_string(), "tenant@1");
                assert_eq!(max_open_files, 1, "the bound is at least one file");
            }
            other => panic!("expected Partitioned, got {other:?}"),
        }
    }

    /// A partition key that names a column the write does not have fails the
    /// write: its files would not be split by key.
    #[test]
    fn build_shard_spec_unplannable_partition_key_fails() {
        let schema = schema_with(&[("payload", arrow_schema::DataType::Utf8)]);
        let format =
            VortexFormat::new(VortexSession::default()).with_write_shard(WriteShardConfig {
                partition_by: vec![datafusion_expr::col("tenant")],
                max_open_partition_files: 8,
                ..WriteShardConfig::default()
            });
        let error = format
            .build_shard_spec(&schema, 8)
            .expect_err("a partition key over a missing column must fail");
        assert!(
            error.to_string().contains(
                "Failed to plan the partition expression 'tenant' over the written columns"
            ),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn format_plumbs_target_file_size_mb() {
        let mut opts = VortexTableOptions::default();
        opts.set("target_file_size_mb", "123")
            .expect("setting target_file_size_mb should succeed");

        let format = VortexFormat::new_with_options(VortexSession::default(), opts);
        assert_eq!(format.options().target_file_size_mb, 123);
    }

    #[test]
    fn format_target_file_size_default_is_128mb() {
        let opts = VortexTableOptions::default();
        assert_eq!(opts.target_file_size_mb, 128);
    }

    #[test]
    fn format_scan_concurrency_default_is_auto() {
        let opts = VortexTableOptions::default();
        assert_eq!(opts.scan_concurrency, ScanConcurrency::Auto);
    }

    #[test]
    fn format_projection_pushdown_default_is_off() {
        let opts = VortexTableOptions::default();
        assert_eq!(opts.projection_pushdown, ProjectionPushdown::Off);
    }

    #[test]
    fn format_plumbs_projection_pushdown_modes() {
        let mut opts = VortexTableOptions::default();
        opts.set("projection_pushdown", "auto")
            .expect("setting projection_pushdown to auto should succeed");
        assert_eq!(opts.projection_pushdown, ProjectionPushdown::Auto);
        assert!(opts.projection_pushdown.enabled());

        opts.set("projection_pushdown", "on")
            .expect("setting projection_pushdown to on should succeed");
        assert_eq!(opts.projection_pushdown, ProjectionPushdown::On);
        assert!(opts.projection_pushdown.enabled());

        opts.set("projection_pushdown", "true")
            .expect("setting projection_pushdown to true should succeed");
        assert_eq!(opts.projection_pushdown, ProjectionPushdown::On);

        opts.set("projection_pushdown", "off")
            .expect("setting projection_pushdown to off should succeed");
        assert_eq!(opts.projection_pushdown, ProjectionPushdown::Off);
        assert!(!opts.projection_pushdown.enabled());
    }

    #[test]
    fn format_plumbs_scan_concurrency_modes() {
        let mut opts = VortexTableOptions::default();
        opts.set("scan_concurrency", "auto")
            .expect("setting scan_concurrency to auto should succeed");
        assert_eq!(opts.scan_concurrency, ScanConcurrency::Auto);

        opts.set("scan_concurrency", "off")
            .expect("setting scan_concurrency to off should succeed");
        assert_eq!(opts.scan_concurrency, ScanConcurrency::Off);

        opts.set("scan_concurrency", "00")
            .expect("setting scan_concurrency to 00 should succeed");
        assert_eq!(opts.scan_concurrency, ScanConcurrency::Off);

        opts.set("scan_concurrency", "3")
            .expect("setting scan_concurrency to 3 should succeed");
        assert_eq!(opts.scan_concurrency, ScanConcurrency::Explicit(3));
    }

    #[test]
    fn distinct_count_is_exact_only_for_exact_constant_true() {
        assert_eq!(
            distinct_count_from_is_constant(stats::Precision::exact(true)),
            Precision::Exact(1)
        );
        assert_eq!(
            distinct_count_from_is_constant(stats::Precision::exact(false)),
            Precision::Absent
        );
        assert_eq!(
            distinct_count_from_is_constant(stats::Precision::inexact(true)),
            Precision::Absent
        );
        assert_eq!(
            distinct_count_from_is_constant(stats::Precision::Absent),
            Precision::Absent
        );
    }
}
