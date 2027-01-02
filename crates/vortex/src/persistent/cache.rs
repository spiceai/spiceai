// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;
use std::sync::Weak;

use datafusion_execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion_execution::cache::cache_manager::FileMetadata;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::path::Path;
use vortex::buffer::ByteBuffer;
use vortex::dtype::StructFields;
use vortex::error::VortexResult;
use vortex::file::Footer;
use vortex::file::SegmentSpec;
use vortex::file::VortexFile;
use vortex::layout::layouts::zoned::{LegacyStats, Zoned};
use vortex::layout::segments::{NoOpSegmentCache, SegmentCache, SegmentId};
use vortex::session::VortexSession;

use super::format::DEFAULT_FOOTER_INITIAL_READ_SIZE_BYTES;

/// Cached Vortex file metadata for use with `DataFusion`'s [`FileMetadataCache`].
#[derive(Clone)]
pub struct CachedVortexMetadata {
    footer: Footer,
    // Lazy layout children hold a weak session. Written footers already own all their children.
    session: Option<VortexSession>,
    /// The store that holds the file, once the footer is cached. Weak, so a cached footer does
    /// not keep the store open; the address stays taken while the entry lives.
    store: Option<Weak<dyn ObjectStore>>,
    /// Fixed at construction: the cache adds this on insert and subtracts it
    /// on eviction by calling [`FileMetadata::memory_size`] each time, so a
    /// value that changed in between would corrupt its running total.
    memory_size: usize,
}

/// Fixed per-entry cost of a cached footer: the entry itself and the parts of
/// the layout tree that exist once per file.
const FOOTER_BASE_BYTES: usize = 4 * 1024;

/// Heap a cached footer retains per top-level column, once a scan has
/// materialized that column's layout subtree (its zone-map schema and
/// statistics are built per column).
const FOOTER_BYTES_PER_COLUMN: usize = 2_560;

/// Heap a file statistic's partial aggregate state retains. Only a footer cached
/// at write time holds partial state; one parsed from a file holds values alone.
const FOOTER_BYTES_PER_PARTIAL_STATISTIC: usize = 64;

/// Heap a cached footer retains per segment, once a scan has materialized the
/// layout node that owns it.
const FOOTER_BYTES_PER_SEGMENT: usize = 768;

/// The heap a cached footer can retain, for the file-metadata cache to evict on.
///
/// `Footer::approx_byte_size` counts only the serialized flatbuffers. The
/// footer also holds the deserialized segment map and file statistics, and its
/// layout tree materializes child layouts lazily and keeps them, so an entry
/// grows while scans read through it. Counting only the serialized bytes let
/// the cache hold several times its configured limit
/// (spiceai/spiceai#12917).
///
/// None of that is observable without materializing the tree, so this charges
/// the fully-expanded size up front, from quantities the footer already knows:
/// its column and segment counts. The constants are calibrated by
/// `tests/footer_cache_accounting.rs`, which measures the heap an entry
/// actually frees and fails if the estimate falls below it.
fn footer_memory_size(footer: &Footer) -> usize {
    let columns = footer
        .dtype()
        .as_struct_fields_opt()
        .map_or(1, StructFields::nfields);
    let segments = footer.segment_map().len();
    FOOTER_BASE_BYTES
        .saturating_add(footer.approx_byte_size().unwrap_or_default())
        .saturating_add(columns.saturating_mul(FOOTER_BYTES_PER_COLUMN))
        .saturating_add(segments.saturating_mul(FOOTER_BYTES_PER_SEGMENT))
        // The footer holds its segment table twice: as parsed, and with the metadata segments
        // appended, precomputed so a cached footer opens a file without copying the table.
        .saturating_add(segments.saturating_mul(size_of::<SegmentSpec>()))
        .saturating_add(
            partial_statistics(footer).saturating_mul(FOOTER_BYTES_PER_PARTIAL_STATISTIC),
        )
}

/// How many of a footer's file statistics carry partial aggregate state.
fn partial_statistics(footer: &Footer) -> usize {
    footer.statistics().map_or(0, |statistics| {
        statistics
            .aggregates()
            .iter()
            .flat_map(vortex::layout::layouts::file_stats::AggregateStats::iter)
            .filter(|aggregate| aggregate.partial().is_some())
            .count()
    })
}

impl std::ops::Deref for CachedVortexMetadata {
    type Target = Footer;

    fn deref(&self) -> &Footer {
        &self.footer
    }
}

// The segment source lives as long as the layout reader, even after footer cache eviction.
// Keep the decoder alive without switching the scan to the schema reader's runtime.
struct FooterSession {
    _session: VortexSession,
    cache: Arc<dyn SegmentCache>,
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl SegmentCache for FooterSession {
    async fn get(&self, id: SegmentId) -> VortexResult<Option<ByteBuffer>> {
        self.cache.get(id).await
    }

    async fn put(&self, id: SegmentId, buffer: ByteBuffer) -> VortexResult<()> {
        self.cache.put(id, buffer).await
    }
}

impl CachedVortexMetadata {
    /// Create a new cached metadata entry from a `VortexFile`.
    pub fn new(vortex_file: &VortexFile) -> Self {
        Self {
            session: Some(vortex_file.session().clone()),
            ..Self::from_footer(vortex_file.footer().clone())
        }
    }

    pub(super) fn retain_session(
        &self,
        cache: Option<Arc<dyn SegmentCache>>,
    ) -> Option<Arc<dyn SegmentCache>> {
        let Some(session) = &self.session else {
            return cache;
        };
        Some(Arc::new(FooterSession {
            _session: session.clone(),
            cache: cache.unwrap_or_else(|| Arc::new(NoOpSegmentCache)),
        }))
    }

    /// Create a cached metadata entry directly from a just-written file's footer,
    /// so the write path can populate the cache without reading the file back.
    #[must_use]
    pub fn from_footer(footer: Footer) -> Self {
        let memory_size = footer_memory_size(&footer);
        Self {
            footer,
            session: None,
            store: None,
            memory_size,
        }
    }

    /// Get the cached footer.
    #[must_use]
    pub fn footer(&self) -> &Footer {
        &self.footer
    }
}

impl FileMetadata for CachedVortexMetadata {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn memory_size(&self) -> usize {
        self.memory_size
    }

    fn extra_info(&self) -> datafusion_common::HashMap<String, String> {
        datafusion_common::HashMap::default()
    }
}

/// Manifest readers and writers must use the same epoch mtime and set the
/// same recorded `e_tag` for the cached footer to validate.
#[must_use]
pub fn synthetic_object_meta(location: Path, size: u64) -> ObjectMeta {
    ObjectMeta {
        location,
        last_modified: std::time::SystemTime::UNIX_EPOCH.into(),
        size,
        e_tag: None,
        version: None,
    }
}

/// Whether caching only the footer, for an open with no segment cache,
/// preserves the initial read's data I/O.
///
/// An open without a cached footer serves the complete segments covered by its
/// initial tail read from that read. With no segment cache to keep them, a later
/// open given only the footer would read them again, so keep the uncached open
/// when the tail supplies row data; zone-map statistics alone do not prevent
/// caching. Unrecognized segments are treated as data, and metadata that cannot
/// be inspected leaves the footer uncached.
/// The Vortex writer places footer metadata after all data segments, so reads
/// that expand to include that metadata cannot prefetch additional row data.
pub(super) fn can_cache_footer_after_open(footer: &Footer, file_size: u64) -> bool {
    let initial_read_size = DEFAULT_FOOTER_INITIAL_READ_SIZE_BYTES as u64;
    if file_size <= initial_read_size {
        return false;
    }
    let initial_offset = file_size - initial_read_size;
    let mut layouts = vec![Arc::clone(footer.layout())];
    while let Some(layout) = layouts.pop() {
        for id in layout.segment_ids() {
            let Ok(index) = usize::try_from(*id) else {
                return false;
            };
            let Some(segment) = footer.segment_map().get(index) else {
                return false;
            };
            if segment
                .offset
                .checked_add(u64::from(segment.length))
                .is_none_or(|end| end > file_size)
            {
                return false;
            }
            if segment.length > 0 && segment.offset >= initial_offset {
                return false;
            }
        }

        if layout.is::<Zoned>() || layout.is::<LegacyStats>() {
            // Only these layouts define slot 1 as zone-map statistics. Other
            // auxiliary children can hold row data, such as dictionary values.
            let Ok(Some(data)) = layout.slot(0) else {
                return false;
            };
            layouts.push(data);
        } else {
            let Ok(children) = layout.children() else {
                return false;
            };
            layouts.extend(children);
        }
    }
    true
}

/// The footers of one object store's files in the file-metadata cache every store shares.
///
/// The cache keys a footer by its path within the store, and no file attribute it validates tells
/// two stores apart: both can hold a file of the same size, time and `ETag`. A footer therefore
/// carries the store it describes and serves only that store.
///
/// The store object is the identity, not its URL: [`FileFormat::infer_schema`] and `infer_stats`
/// receive no URL. A store that is rebuilt reads its footers again.
///
/// [`FileFormat::infer_schema`]: datafusion_datasource::file_format::FileFormat::infer_schema
#[derive(Clone)]
pub struct StoreFooters {
    cache: Arc<FileMetadataCache>,
    store: Arc<dyn ObjectStore>,
}

impl StoreFooters {
    /// The footers of `store`'s files in `cache`.
    #[must_use]
    pub fn new(cache: Arc<FileMetadataCache>, store: Arc<dyn ObjectStore>) -> Self {
        Self { cache, store }
    }

    /// The cached footer of the file `meta` describes.
    #[must_use]
    pub fn get(&self, meta: &ObjectMeta) -> Option<CachedVortexMetadata> {
        let entry = self.cache.get(&meta.location)?;
        if !entry.is_valid_for(meta) {
            return None;
        }
        self.own_footer(&entry).cloned()
    }

    /// The footer `entry` holds, when it describes a file of this store.
    fn own_footer<'a>(
        &self,
        entry: &'a CachedFileMetadataEntry,
    ) -> Option<&'a CachedVortexMetadata> {
        let cached = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedVortexMetadata>()?;
        let store = cached.store.as_ref()?;
        std::ptr::addr_eq(store.as_ptr(), Arc::as_ptr(&self.store)).then_some(cached)
    }

    /// Carries the cached footer of a file this store moved from `from` to its new location,
    /// which `to` describes as later reads will. The entry at `from` is dropped in any case: with
    /// no `to`, or when it is another store's footer and so not the moved file's, the next read
    /// of the file reads its footer.
    pub fn relocate(&self, from: &Path, to: Option<ObjectMeta>) {
        let Some(entry) = self.cache.remove(from) else {
            return;
        };
        let Some(to) = to else {
            return;
        };
        // A move keeps the size, so another size is an older file's footer.
        if entry.meta.size != to.size || self.own_footer(&entry).is_none() {
            return;
        }
        let location = to.location.clone();
        self.cache.put(
            &location,
            CachedFileMetadataEntry::new(to, entry.file_metadata),
        );
    }

    /// Caches the footer of a file in this store. The accounted size it logs is what fills the
    /// cache budget; `src` names the caller.
    pub(crate) fn put(
        &self,
        meta: ObjectMeta,
        cached: CachedVortexMetadata,
        src: &'static str,
    ) -> CachedVortexMetadata {
        let cached = CachedVortexMetadata {
            store: Some(Arc::downgrade(&self.store)),
            ..cached
        };
        tracing::debug!(
            target: "vortex::footer_cache",
            path = %meta.location,
            footer_bytes = cached.memory_size(),
            src,
            "footer cached",
        );
        let location = meta.location.clone();
        let entry = CachedFileMetadataEntry::new(meta, Arc::new(cached.clone()));
        self.cache.put(&location, entry);
        cached
    }
}
