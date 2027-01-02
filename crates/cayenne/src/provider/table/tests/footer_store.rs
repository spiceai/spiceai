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

//! The file-metadata cache holds the footers of every object store by path alone,
//! so a footer of another store can sit at the path of one of a table's files. A
//! table moves and reads only the footers of its own store, and reads each of its
//! files' footers once.

use super::*;
use crate::metadata::{ObjectStoreConfig, StorageClass};
use arrow::array::{Int64Array, StringArray};
use datafusion_execution::cache::cache_manager::CachedFileMetadataEntry;
use object_store::ObjectStoreExt;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use parking_lot::Mutex;
use std::sync::atomic::AtomicUsize;
use tempfile::TempDir;

/// Rows of one file: enough that its data does not fit in the initial read of
/// the file's end, so a footer is cached by any read of it.
const ROWS: i64 = 40_000;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]))
}

/// `s` holds `distinct` values; a few are stored as a dictionary, one per row is not.
fn rows(ids: std::ops::Range<i64>, distinct: i64) -> RecordBatch {
    let strings = ids.clone().map(|id| {
        let value = id % distinct;
        format!(
            "{:016x}",
            value.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64.cast_signed())
        )
    });
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from_iter_values(strings)),
        ],
    )
    .expect("rows batch")
}

fn config() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        compaction_background_interval_ms: 0,
        compaction_trigger_files: usize::MAX,
        ..VortexConfig::default()
    }
}

/// A store, counting reads of data files.
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    /// Reads that reach the end of the file, where its footer is.
    footer_reads: AtomicUsize,
    reads: AtomicUsize,
    written: Mutex<Vec<ObjectStorePath>>,
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            footer_reads: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            written: Mutex::new(Vec::new()),
        })
    }

    /// `(footer reads, all reads)` since the last call.
    fn take(&self) -> (usize, usize) {
        (
            self.footer_reads.swap(0, Ordering::SeqCst),
            self.reads.swap(0, Ordering::SeqCst),
        )
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.written.lock().push(location.clone());
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.written.lock().push(location.clone());
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        if !head && location.extension() == Some("vortex") {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if result.range.end == result.meta.size {
                self.footer_reads.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A table in local files holding one file of `rows(.., distinct)`.
async fn table_of(
    name: &str,
    distinct: i64,
    ctx: &SessionContext,
) -> (Arc<CayenneTableProvider>, TempDir) {
    let (provider, dir) =
        create_cayenne_table_with_config(name, schema(), config(), vec![], ctx.runtime_env()).await;
    insert_batch(&provider, rows(0..ROWS, distinct)).await;
    (Arc::new(provider), dir)
}

/// The data files `provider`'s current snapshot holds, as its store lists them.
async fn data_files(provider: &CayenneTableProvider, store: &dyn ObjectStore) -> Vec<ObjectMeta> {
    let url = ListingTableUrl::parse(CayenneTableProvider::snapshot_dir_url(
        provider.data_root(),
        provider.table_id(),
        &provider.get_current_snapshot_id(),
    ))
    .expect("snapshot url");
    store
        .list(Some(url.prefix()))
        .try_filter(|meta| futures::future::ready(meta.location.extension() == Some("vortex")))
        .try_collect()
        .await
        .expect("list the snapshot")
}

/// Reads the footer of `file` from `store` as a scan does, which caches it, and
/// returns the cached metadata.
async fn cache_footer(
    provider: &CayenneTableProvider,
    ctx: &SessionContext,
    store: &Arc<dyn ObjectStore>,
    file: &ObjectMeta,
) -> Arc<dyn datafusion_execution::cache::cache_manager::FileMetadata> {
    provider
        .context()
        .file_format()
        .infer_stats(&ctx.state(), store, schema(), file)
        .await
        .expect("read the footer");
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    let entry = cache.get(&file.location).expect("the footer is cached");
    assert!(entry.is_valid_for(file), "cached for this file");
    entry.file_metadata
}

/// A footer another store cached at a staging path is dropped when a table moves
/// its own file from there. Moved along, it would describe that store's file at
/// the destination path, which holds other rows.
#[tokio::test]
async fn moving_a_staged_file_drops_another_stores_footer() {
    let ctx = SessionContext::new();
    let (provider, _dir) = table_of("footer_store_move", ROWS, &ctx).await;
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let file = data_files(&provider, local.as_ref()).await.remove(0);
    let bytes = local
        .get(&file.location)
        .await
        .expect("read the file")
        .bytes()
        .await
        .expect("read the bytes");

    // The other store holds a file at the staging path and, at the destination, a
    // file of other rows.
    let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let staged = ObjectStorePath::from("staging/part.vortex");
    let moved = ObjectStorePath::from("snapshot/part.vortex");
    let (small, _small_dir) = {
        let (small, dir) = create_cayenne_table_with_config(
            "footer_store_move_small",
            schema(),
            config(),
            vec![],
            ctx.runtime_env(),
        )
        .await;
        insert_batch(&small, rows(0..ROWS / 2, ROWS)).await;
        (small, dir)
    };
    let small_file = data_files(&small, local.as_ref()).await.remove(0);
    let small_bytes = local
        .get(&small_file.location)
        .await
        .expect("read the file")
        .bytes()
        .await
        .expect("read the bytes");
    other
        .put(&staged, bytes.into())
        .await
        .expect("put at the staging path");
    other
        .put(&moved, small_bytes.into())
        .await
        .expect("put at the destination");
    let staged_meta = other.head(&staged).await.expect("head");
    let moved_meta = other.head(&moved).await.expect("head");
    cache_footer(&provider, &ctx, &other, &staged_meta).await;

    provider.rekey_moved_footer_cache_entries(vec![(staged.clone(), Some(moved_meta.clone()))]);

    let served = provider
        .context()
        .file_format()
        .file_footer(&ctx.runtime_env(), &other, &moved_meta)
        .await
        .expect("the other store's footer at the destination");
    assert_eq!(
        served.footer().row_count(),
        u64::try_from(ROWS / 2).expect("rows"),
        "the other store reads its own file's footer"
    );
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    assert!(cache.get(&staged).is_none(), "nothing at the staging path");
    assert!(cache.get(&moved).is_none(), "nothing at the destination");

    let own = ctx
        .runtime_env()
        .object_store(datafusion_execution::object_store::ObjectStoreUrl::local_filesystem())
        .expect("the store the table reads through");
    // Neither check hides the other: another store's footer of the moved file's size, then the
    // table's own footer of an older file, which had another size.
    for (store, source, size) in [
        (&other, &staged_meta, staged_meta.size),
        (&own, &file, file.size + 1),
    ] {
        cache_footer(&provider, &ctx, store, source).await;
        let to = ObjectMeta {
            size,
            ..moved_meta.clone()
        };
        provider.rekey_moved_footer_cache_entries(vec![(source.location.clone(), Some(to))]);
        assert!(cache.get(&source.location).is_none(), "nothing at {size}");
        assert!(cache.get(&moved).is_none(), "nothing moved at {size}");
    }
    // The table's own footer of the moved file itself moves along.
    cache_footer(&provider, &ctx, &own, &file).await;
    let to = ObjectMeta {
        size: file.size,
        ..moved_meta
    };
    provider.rekey_moved_footer_cache_entries(vec![(file.location.clone(), Some(to))]);
    assert!(cache.get(&moved).is_some(), "the moved file's footer");
}

/// `provider`'s table opened again in `ctx`, whose first scan takes its statistics
/// from the persisted rows: nothing but a cached footer says how its file stores
/// a column.
async fn reopened_without_footers(
    provider: &CayenneTableProvider,
    dir: &TempDir,
    ctx: &SessionContext,
) -> Arc<CayenneTableProvider> {
    let first = SessionContext::new();
    first
        .register_table(
            "t",
            Arc::new(provider.clone_for_write()) as Arc<dyn TableProvider>,
        )
        .expect("register t");
    count_all(&first).await;
    provider.wait_for_scan_file_statistics_persistence().await;

    let reopened = Arc::new(
        CayenneTableProviderBuilder::new(Arc::clone(&provider.catalog), ctx.runtime_env())
            .create(CreateTableOptions {
                table_name: provider.table_name().to_string(),
                schema: schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: config(),
            })
            .await
            .expect("table reopened"),
    );
    ctx.deregister_table("t").expect("deregister t");
    ctx.register_table("t", Arc::clone(&reopened) as Arc<dyn TableProvider>)
        .expect("register t");
    count_all(ctx).await;
    assert_eq!(
        reopened.scan_file_statistics_counters().footer_reads,
        0,
        "the scan took its statistics from the persisted row"
    );
    assert!(
        reopened
            .scan_view_cache
            .latest_complete
            .load_full()
            .is_some(),
        "the scan left its view"
    );
    assert!(
        !reopened.files_store_dictionary("s"),
        "unknown before a footer is read"
    );
    reopened
}

async fn count_all(ctx: &SessionContext) {
    ctx.sql("SELECT COUNT(*) FROM t")
        .await
        .expect("count planned")
        .collect()
        .await
        .expect("count ran");
}

/// Whether a file stores a column as a dictionary is read from the footer its own
/// store cached, never from one another store cached at the same path for a file
/// of the same size and time.
#[tokio::test]
async fn another_stores_footer_does_not_say_how_a_file_stores_a_column() {
    let writer = SessionContext::new();
    let (distinct, distinct_dir) = table_of("footer_store_distinct", ROWS, &writer).await;
    let (repeated, repeated_dir) = table_of("footer_store_repeated", 8, &writer).await;
    // A compaction stores strings that repeat as a dictionary.
    assert!(
        repeated.force_full_compaction().await.expect("compaction"),
        "the compaction rewrote the table"
    );
    let ctx = SessionContext::new();
    let own = ctx
        .runtime_env()
        .object_store(ListingTableUrl::parse("file:///").expect("url"))
        .expect("local store");

    // The table's own footers answer.
    let repeated = reopened_without_footers(&repeated, &repeated_dir, &ctx).await;
    let repeated_files = data_files(&repeated, own.as_ref()).await;
    for file in &repeated_files {
        cache_footer(&repeated, &ctx, &own, file).await;
    }
    assert!(
        repeated.files_store_dictionary("s"),
        "the files store eight strings as dictionaries"
    );

    let other: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let other_footer = cache_footer(
        &repeated,
        &SessionContext::new(),
        &other,
        &repeated_files[0],
    )
    .await;
    let distinct = reopened_without_footers(&distinct, &distinct_dir, &ctx).await;
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    for file in data_files(&distinct, own.as_ref()).await {
        cache.put(
            &file.location.clone(),
            CachedFileMetadataEntry::new(file, Arc::clone(&other_footer)),
        );
    }
    assert!(
        !distinct.files_store_dictionary("s"),
        "another store's footer does not describe this table's file"
    );
}

/// A cold file's footer is looked up in the table's own cold store, also once
/// another table has registered its store for the same bucket, and another
/// store's footer at the file's path does not answer for it.
#[tokio::test]
async fn a_cold_files_footer_is_read_from_the_tables_own_cold_store() {
    let ctx = SessionContext::new();
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}/cayenne.db", dir.path().display()))
            .expect("catalog"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("catalog init");
    let bucket = url::Url::parse("s3://cold-footers").expect("url");
    let own: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let provider = Arc::new(
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .with_cold_object_store(ObjectStoreConfig {
                url: bucket.clone(),
                store: Arc::clone(&own),
            })
            .create(CreateTableOptions {
                table_name: "footer_store_cold".to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: VortexConfig {
                    cold_tier_location: Some("s3://cold-footers/root".to_string()),
                    cold_tier_warm_max_files: 1,
                    cold_tier_background_interval_ms: 3_600_000,
                    deletion_mode: crate::metadata::DeletionMode::Key,
                    cluster_by: vec!["id".to_string()],
                    ..config()
                },
            })
            .await
            .expect("table created"),
    );
    insert_batch(&provider, rows(0..ROWS, 8)).await;
    insert_batch(&provider, rows(ROWS..2 * ROWS, 8)).await;
    assert!(
        provider.promote_warm_to_cold().await.expect("promotion"),
        "the warm files moved to the cold tier"
    );
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register t");
    count_all(&ctx).await;
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    let cold_files: Vec<ObjectMeta> = own
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list the cold store")
        .into_iter()
        .filter(|file| file.location.extension() == Some("vortex"))
        .map(|file| vortex_datafusion::synthetic_object_meta(file.location, file.size))
        .collect();
    assert!(!cold_files.is_empty(), "the cold store holds the files");

    let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for file in &cold_files {
        let bytes = own
            .get(&file.location)
            .await
            .expect("read the file")
            .bytes()
            .await
            .expect("read the bytes");
        other
            .put(&file.location, bytes.into())
            .await
            .expect("copy the file");
    }
    ctx.runtime_env()
        .register_object_store(&bucket, Arc::clone(&other));

    for file in &cold_files {
        cache.remove(&file.location);
        cache_footer(&provider, &ctx, &other, file).await;
    }
    assert!(
        !provider.files_store_dictionary("s"),
        "the other store's footers do not describe this table's files"
    );
    for file in &cold_files {
        cache.remove(&file.location);
        cache_footer(&provider, &ctx, &own, file).await;
    }
    assert!(
        provider.files_store_dictionary("s"),
        "the table's own footers say its files store dictionaries"
    );
}

/// Runs a query that reads both columns twice and returns the reads of each run.
async fn read_twice(
    ctx: &SessionContext,
    store: &CountingStore,
    expected: i64,
) -> [(usize, usize); 2] {
    let mut reads = [(0, 0); 2];
    store.take();
    for run in &mut reads {
        let batches = ctx
            .sql("SELECT COUNT(*) FROM t WHERE id >= 0 AND s LIKE '%7%' OR s NOT LIKE '%7%'")
            .await
            .expect("query planned")
            .collect()
            .await
            .expect("query ran");
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0);
        assert_eq!(count, expected, "every row once");
        *run = store.take();
    }
    reads
}

/// Where a table keeps its data and commits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Placement {
    /// Local files and a `SQLite` metastore, compacted by the usual writer.
    Local,
    /// [`Self::Local`] on the storage class whose compactions write through a
    /// store of their own.
    LocalDirectWriter,
    /// An object store and a `SQLite` metastore.
    Bucket,
    /// The object-native location.
    ObjectNative,
}

/// An empty table in `placement`, its data read through the returned store.
async fn counted_table(
    placement: Placement,
    ctx: &SessionContext,
) -> (Arc<CayenneTableProvider>, Arc<CountingStore>, TempDir) {
    use crate::metastore::object_native::{
        NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
    };

    let dir = tempfile::tempdir().expect("temp dir");
    let local = matches!(placement, Placement::Local | Placement::LocalDirectWriter);
    let store = CountingStore::new(if local {
        Arc::new(LocalFileSystem::new())
    } else {
        Arc::new(InMemory::new())
    });
    let bucket = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let (catalog, base_path): (Arc<dyn MetadataCatalog>, String) =
        if placement == Placement::ObjectNative {
            let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&bucket),
                ObjectStorePath::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
                NativeCatalogConfig::default(),
            )
            .await
            .expect("object-native catalog");
            let path = format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                new_dataset_folder("footer_store_reuse")
            );
            (Arc::new(catalog), path)
        } else {
            let database = format!("sqlite://{}/cayenne.db", dir.path().display());
            let path = if local {
                dir.path().join("data").to_string_lossy().into_owned()
            } else {
                "s3://bucket/data".to_string()
            };
            (
                Arc::new(CayenneCatalog::new(database).expect("catalog")),
                path,
            )
        };
    catalog.init().await.expect("catalog init");
    let vortex_config = VortexConfig {
        data_storage_class: if placement == Placement::LocalDirectWriter {
            StorageClass::Ebs
        } else {
            StorageClass::default()
        },
        ..config()
    };
    let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "footer_store_reuse");
    let builder =
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env()).with_context(context);
    let builder = if local {
        ctx.runtime_env()
            .register_object_store(&url::Url::parse("file:///").expect("url"), bucket);
        builder
    } else {
        builder.with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&base_path).expect("url"),
            store: bucket,
        })
    };
    let provider = builder
        .create(CreateTableOptions {
            table_name: "footer_store_reuse".to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path,
            partition_column: None,
            vortex_config,
        })
        .await
        .expect("table created");
    (Arc::new(provider), store, dir)
}

/// A table reads the footer of each of its files once at most: the second of two
/// equal queries reads none, neither over inserted files, nor over staged files
/// moved into the snapshot, nor over compacted ones. The first query after a
/// staged append reads none either, where the footer cached as the file was
/// written is the one scans look up: a staged file's footer moves with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_query_reads_no_footer_again() {
    for placement in [
        Placement::Local,
        Placement::LocalDirectWriter,
        Placement::Bucket,
        Placement::ObjectNative,
    ] {
        let ctx = SessionContext::new();
        let (provider, store, _dir) = counted_table(placement, &ctx).await;
        ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
            .expect("register t");

        insert_batch(&provider, rows(0..ROWS, ROWS)).await;
        let inserted = read_twice(&ctx, &store, ROWS).await;

        store.written.lock().clear();
        provider
            .begin_staged_append(single_batch_stream(rows(ROWS..2 * ROWS, 2 * ROWS)), 1)
            .await
            .expect("stage the append")
            .commit()
            .await
            .expect("publish the append");
        let staged: Vec<_> = store
            .written
            .lock()
            .iter()
            .filter(|path| path.extension() == Some("vortex"))
            .cloned()
            .collect();
        assert!(!staged.is_empty(), "{placement:?}: a file was staged");
        let moves_staged_files =
            matches!(placement, Placement::Local | Placement::LocalDirectWriter);
        assert_eq!(
            store.inner.head(&staged[0]).await.is_err(),
            moves_staged_files,
            "{placement:?}: a table of local files moves its staged file"
        );
        let published = read_twice(&ctx, &store, 2 * ROWS).await;

        store.written.lock().clear();
        assert!(
            provider.force_full_compaction().await.expect("compaction"),
            "{placement:?}: the compaction rewrote the table"
        );
        let compacted_through_store = store
            .written
            .lock()
            .iter()
            .any(|path| path.extension() == Some("vortex"));
        assert_eq!(
            compacted_through_store,
            placement != Placement::LocalDirectWriter,
            "{placement:?}: the store the compaction wrote through"
        );
        let compacted = read_twice(&ctx, &store, 2 * ROWS).await;

        println!(
            "{placement:?} (footer reads, reads) of two equal queries: inserted {inserted:?}, published {published:?}, compacted {compacted:?}"
        );
        // A table on SQLite in a bucket lists its files with the store's own times,
        // which the footers cached as they were written do not carry.
        if placement != Placement::Bucket {
            assert_eq!(
                published[0].0, 0,
                "{placement:?}: the footer cached as the file was written serves its first read"
            );
        }
        for (step, [_, second]) in [
            ("inserted", inserted),
            ("published", published),
            ("compacted", compacted),
        ] {
            assert_eq!(second.0, 0, "{placement:?}, {step}: footers read again");
        }
    }
}
