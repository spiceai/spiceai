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

//! The orphan sweep aborts the multipart uploads a write that stopped
//! mid-upload left under a dataset's directory (`cayenne::provider::orphan_sweep`):
//! once the store dates one older than the floor, and only on the instance that
//! writes the dataset. A write of this process still in flight keeps its
//! upload whatever its age, and the rows are unchanged.
//!
//! The dataset is in an object-native test fixture whose store follows
//! `CAYENNE_TEST_DATA_STORE`: `rustfs` (S3 `ListMultipartUploads` and
//! `AbortMultipartUpload`) and `local-location` (a local directory's hidden
//! staging files) list and abort uploads; an in-memory store's uploads end with
//! the process, and the sweep says it cannot list them. Each test sets the floor
//! to zero instead of waiting an hour, so an upload counts as old once the
//! dataset's head is dated after it.

use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::Int64Array;
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::metastore::object_native::ObjectNativeCatalog;
use cayenne::provider::orphan_sweep::OrphanSweep;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    UploadPart,
};
use object_store_occ::{UnfinishedUpload, UnfinishedUploads};

use crate::common;

/// Holds the completion of every data-file upload while armed, so a write's
/// upload stays unfinished, as it does between its parts and its commit.
#[derive(Debug)]
struct HoldingStore {
    inner: Arc<dyn ObjectStore>,
    armed: Arc<std::sync::atomic::AtomicBool>,
    /// Whether PUTs of secondary index runs are held as well.
    hold_index_puts: Arc<std::sync::atomic::AtomicBool>,
    /// Whether PUTs of metastore blobs are held as well.
    hold_blob_puts: Arc<std::sync::atomic::AtomicBool>,
    /// The keys of the PUTs held now.
    held_puts: parking_lot::Mutex<Vec<Path>>,
    /// Uploads waiting to complete.
    waiting: tokio::sync::watch::Sender<usize>,
    released: tokio::sync::watch::Sender<bool>,
    /// Whether aborts of multipart uploads are held, until
    /// [`Self::release_aborts`].
    hold_aborts: Arc<std::sync::atomic::AtomicBool>,
    /// Aborts waiting to reach the store.
    aborting: tokio::sync::watch::Sender<usize>,
    aborts_released: tokio::sync::watch::Sender<bool>,
}

impl HoldingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            hold_index_puts: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            hold_blob_puts: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            held_puts: parking_lot::Mutex::new(Vec::new()),
            waiting: tokio::sync::watch::channel(0).0,
            released: tokio::sync::watch::channel(false).0,
            hold_aborts: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            aborting: tokio::sync::watch::channel(0).0,
            aborts_released: tokio::sync::watch::channel(false).0,
        }
    }

    /// Holds every abort of a multipart upload, before it reaches the store,
    /// until [`Self::release_aborts`].
    fn hold_aborts(&self) {
        self.aborts_released.send_replace(false);
        self.hold_aborts
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn wait_aborting(&self, aborts: usize) {
        let mut aborting = self.aborting.subscribe();
        tokio::time::timeout(Duration::from_secs(60), aborting.wait_for(|n| *n >= aborts))
            .await
            .expect("the held aborts reach the store within 60s")
            .expect("watch");
    }

    fn release_aborts(&self) {
        self.hold_aborts
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.aborts_released.send_replace(true);
    }

    fn arm(&self) {
        self.released.send_replace(false);
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn wait_held(&self) {
        let mut waiting = self.waiting.subscribe();
        tokio::time::timeout(Duration::from_secs(60), waiting.wait_for(|n| *n > 0))
            .await
            .expect("a held write reaches the store within 60s")
            .expect("watch");
    }

    /// Holds every PUT of a secondary index run, before it reaches the store,
    /// until [`Self::release`].
    fn arm_index_puts(&self) {
        self.released.send_replace(false);
        self.hold_index_puts
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Holds every PUT of a metastore blob, before it reaches the store, until
    /// [`Self::release`].
    fn arm_blob_puts(&self) {
        self.released.send_replace(false);
        self.hold_blob_puts
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn held_puts(&self) -> Vec<Path> {
        self.held_puts.lock().clone()
    }

    fn release(&self) {
        self.armed.store(false, std::sync::atomic::Ordering::SeqCst);
        self.hold_index_puts
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.hold_blob_puts
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.released.send_replace(true);
    }
}

impl Display for HoldingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "HoldingStore({})", self.inner)
    }
}

#[derive(Debug)]
struct HeldUpload {
    inner: Box<dyn MultipartUpload>,
    hold: bool,
    waiting: tokio::sync::watch::Sender<usize>,
    released: tokio::sync::watch::Receiver<bool>,
    hold_aborts: Arc<std::sync::atomic::AtomicBool>,
    aborting: tokio::sync::watch::Sender<usize>,
    aborts_released: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl MultipartUpload for HeldUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.hold {
            self.waiting.send_modify(|n| *n += 1);
            let _ = self.released.wait_for(|released| *released).await;
            self.waiting.send_modify(|n| *n -= 1);
        }
        self.inner.complete().await
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        if self.hold_aborts.load(std::sync::atomic::Ordering::SeqCst) {
            self.aborting.send_modify(|n| *n += 1);
            let _ = self.aborts_released.wait_for(|released| *released).await;
            self.aborting.send_modify(|n| *n -= 1);
        }
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for HoldingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let held = (self
            .hold_index_puts
            .load(std::sync::atomic::Ordering::SeqCst)
            && location.as_ref().contains("/_lookup_index/"))
            || (self
                .hold_blob_puts
                .load(std::sync::atomic::Ordering::SeqCst)
                && location.as_ref().contains("/blobs/")
                && !location.as_ref().contains("/objects/blobs/"));
        if held {
            self.held_puts.lock().push(location.clone());
            self.waiting.send_modify(|n| *n += 1);
            let _ = self
                .released
                .subscribe()
                .wait_for(|released| *released)
                .await;
            self.waiting.send_modify(|n| *n -= 1);
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(HeldUpload {
            inner,
            hold: self.armed.load(std::sync::atomic::Ordering::SeqCst)
                && location.as_ref().ends_with(".vortex"),
            waiting: self.waiting.clone(),
            released: self.released.subscribe(),
            hold_aborts: Arc::clone(&self.hold_aborts),
            aborting: self.aborting.clone(),
            aborts_released: self.aborts_released.subscribe(),
        }))
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// The location's unfinished uploads, recording each upload as its listing
/// yields it and each abort as it is sent, in order.
#[derive(Debug)]
struct RecordingUploads {
    inner: Arc<dyn UnfinishedUploads>,
    events: Arc<parking_lot::Mutex<Vec<String>>>,
}

#[async_trait]
impl UnfinishedUploads for RecordingUploads {
    fn list(&self, prefix: &Path) -> BoxStream<'static, object_store::Result<UnfinishedUpload>> {
        let events = Arc::clone(&self.events);
        futures::StreamExt::boxed(self.inner.list(prefix).inspect_ok(move |upload| {
            events.lock().push(format!("listed {}", upload.location));
        }))
    }

    async fn abort(&self, upload: &UnfinishedUpload) -> object_store::Result<()> {
        self.events
            .lock()
            .push(format!("aborted {}", upload.location));
        self.inner.abort(upload).await
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn vortex_config() -> VortexConfig {
    VortexConfig {
        // Every write becomes a data file, never rows inlined into the metastore.
        inline_max_rows: 0,
        inline_max_bytes: 0,
        compaction_trigger_files: 1_000,
        compaction_background_interval_ms: 0,
        // One writer, so a large write is one large file rather than a small
        // file per shard.
        write_concurrency: Some(1),
        ..VortexConfig::default()
    }
}

/// The rows an overwrite needs for its data file to go up as a multipart
/// upload: in a local directory every file does; in S3 only a file larger than
/// one 16 MiB part does, so the write there carries about 64 MB of values that
/// do not compress.
fn rows_for_a_multipart_file() -> i64 {
    match std::env::var("CAYENNE_TEST_DATA_STORE").as_deref() {
        Ok("rustfs") => 4_000_000,
        _ => 1_000,
    }
}

/// `first..=last`, with `v` a seeded pseudo-random value of `id`, so the file's
/// size is close to its raw size.
fn batch(first: i64, last: i64) -> arrow::record_batch::RecordBatch {
    let ids: Vec<i64> = (first..=last).collect();
    let values: Vec<i64> = ids.iter().map(|id| value(*id)).collect();
    arrow::record_batch::RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

/// `SplitMix64` of `id`.
fn value(id: i64) -> i64 {
    let mut z = u64::from_ne_bytes(id.to_ne_bytes()).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    i64::from_ne_bytes((z ^ (z >> 31)).to_ne_bytes())
}

/// `(count, sum of v)` of `first..=last`, wrapping like a SQL sum of `i64`s
/// would overflow: the test compares counts and wrapping sums from both sides.
fn expected(ranges: &[(i64, i64)]) -> (i64, i64) {
    ranges
        .iter()
        .fold((0, 0_i64), |(count, sum), (first, last)| {
            (
                count + (last - first + 1),
                (*first..=*last).fold(sum, |sum, id| sum.wrapping_add(value(id))),
            )
        })
}

struct Rig {
    label: String,
    raw: Arc<dyn ObjectStore>,
    holding: Arc<HoldingStore>,
    /// What the location's unfinished uploads were asked, in order.
    upload_events: Arc<parking_lot::Mutex<Vec<String>>>,
    fixture: common::TestFixture,
}

struct Table {
    name: String,
    provider: Arc<CayenneTableProvider>,
    ctx: SessionContext,
    /// `<data path>/<table id>`, the directory the sweep reclaims under.
    dir: Path,
    /// The table's recorded data path, a URL.
    data_url: String,
}

impl Rig {
    async fn new() -> Self {
        let kind = std::env::var("CAYENNE_TEST_DATA_STORE").unwrap_or_default();
        let mut holding = None;
        let upload_events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (fixture, raw) = common::TestFixture::object_native_through_uploads(
            |store| {
                let wrapper = Arc::new(HoldingStore::new(store));
                holding = Some(Arc::clone(&wrapper));
                wrapper
            },
            |uploads| {
                Arc::new(RecordingUploads {
                    inner: uploads,
                    events: Arc::clone(&upload_events),
                })
            },
        )
        .await
        .expect("object-native fixture");
        Self {
            label: if kind.is_empty() {
                "memory".to_string()
            } else {
                kind
            },
            raw,
            holding: holding.expect("the fixture wraps its store"),
            upload_events,
            fixture,
        }
    }

    fn native(&self) -> &ObjectNativeCatalog {
        self.fixture
            .catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native fixture's catalog")
    }

    /// The location's lister, as the catalog has it; `None` for a store that
    /// cannot list uploads.
    fn uploads(&self) -> Option<Arc<dyn UnfinishedUploads>> {
        self.native().unfinished_uploads().cloned()
    }

    async fn create(&self, name: &str) -> Table {
        self.create_with_indexes(name, vec![]).await
    }

    /// Creates `name` with a secondary index on each of `indexes`.
    async fn create_with_indexes(&self, name: &str, indexes: Vec<Vec<String>>) -> Table {
        let ctx = SessionContext::new();
        let provider = Arc::new(
            self.fixture
                .data_store
                .create_with(
                    Arc::clone(&self.fixture.catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    CreateTableOptions {
                        table_name: name.to_string(),
                        schema: schema(),
                        primary_key: vec![],
                        on_conflict: None,
                        base_path: self.fixture.data_store.base_path(name),
                        partition_column: None,
                        vortex_config: vortex_config(),
                    },
                    |builder| builder.with_secondary_indexes(indexes),
                )
                .await
                .expect("create the table"),
        );
        ctx.register_table(name, Arc::clone(&provider) as Arc<dyn TableProvider>)
            .expect("register");
        let stored = self.native().get_table(name).await.expect("stored table");
        let data = Path::from_url_path(url::Url::parse(&stored.path).expect("data url").path())
            .expect("data prefix");
        Table {
            name: name.to_string(),
            provider,
            ctx,
            dir: data.join(stored.table_id.as_str()),
            data_url: stored.path,
        }
    }

    /// Leaves an upload of a data-file key in `table`'s directory as a writer
    /// killed mid-upload does: begun, one part sent, neither completed nor
    /// aborted, and no destructor run.
    async fn leave_unfinished(&self, table: &Table) -> String {
        let file = format!("{}_p000_00000.vortex", uuid::Uuid::now_v7().simple());
        self.leave_unfinished_at(&table.dir.clone().join(file.as_str()))
            .await;
        file
    }

    /// Leaves an unfinished upload of `location`, as [`Self::leave_unfinished`].
    async fn leave_unfinished_at(&self, location: &Path) {
        let mut upload = self
            .raw
            .put_multipart(location)
            .await
            .expect("begin an upload");
        upload
            .put_part(PutPayload::from(vec![7_u8; 5 * 1024 * 1024]))
            .await
            .expect("send a part");
        std::mem::forget(upload);
    }

    /// The uploads under `table`'s directory the sweep aborted since the
    /// events were last cleared, by key relative to the directory, in order.
    fn aborted(&self, table: &Table) -> Vec<String> {
        let prefix = format!("aborted {}/", table.dir);
        self.upload_events
            .lock()
            .iter()
            .filter_map(|event| event.strip_prefix(&prefix).map(str::to_string))
            .collect()
    }

    async fn unfinished(&self, table: &Table) -> Vec<String> {
        let uploads = self.uploads().expect("a lister");
        let mut files: Vec<String> = uploads
            .list(&table.dir)
            .try_collect::<Vec<_>>()
            .await
            .expect("list unfinished uploads")
            .into_iter()
            .filter_map(|upload| {
                upload
                    .location
                    .as_ref()
                    .strip_prefix(&format!("{}/", table.dir))
                    .map(str::to_string)
            })
            .collect();
        files.sort();
        files
    }
}

impl Table {
    async fn insert(&self, first: i64, last: i64) -> datafusion::error::Result<u64> {
        common::insert_batch(&self.provider, batch(first, last)).await
    }

    /// Replace the table's rows with `first..=last`, as a full refresh does: a
    /// large write goes up as large files, where an append's are small.
    async fn overwrite(&self, first: i64, last: i64) -> datafusion::error::Result<u64> {
        common::write_batches(
            &self.provider,
            vec![batch(first, last)],
            datafusion::logical_expr::dml::InsertOp::Overwrite,
        )
        .await
    }

    async fn count_and_sum(&self) -> (i64, i64) {
        let batches = self
            .ctx
            .sql(&format!("SELECT count(*), sum(v) FROM {}", self.name))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        let column = |index: usize| {
            batches[0]
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an i64 column")
                .value(0)
        };
        (column(0), column(1))
    }

    async fn sweep(&self) -> OrphanSweep {
        self.provider
            .sweep_orphan_files_now()
            .await
            .expect("the orphan sweep")
    }
}

/// An upload a stopped writer left is kept while it is younger than the floor,
/// and aborted once it is older; the rows are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_a_stopped_writer_left_is_aborted_once_older_than_the_floor() {
    let rig = Rig::new().await;
    let table = rig.create("orders").await;
    table.insert(1, 1_000).await.expect("first write");
    if rig.uploads().is_none() {
        // An in-memory store's uploads end with the process.
        assert_eq!(rig.label, "memory");
        let swept = table.sweep().await;
        assert_eq!(
            swept.uploads_skipped.as_deref(),
            Some("the location's store cannot list unfinished uploads"),
            "{swept:?}"
        );
        return;
    }
    let left = rig.leave_unfinished(&table).await;
    assert_eq!(
        rig.unfinished(&table).await,
        vec![left.clone()],
        "{}",
        rig.label
    );

    // Younger than the head (dated by the last commit, before the upload).
    table.provider.set_orphan_age_floor(Duration::ZERO);
    let kept = table.sweep().await;
    assert_eq!(
        (kept.aborted_uploads, kept.uploads_kept_young),
        (0, 1),
        "{}: an upload begun after the head is young: {kept:?}",
        rig.label
    );
    // A store may date its head to the second.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    table.insert(1_001, 2_000).await.expect("second write");

    // Older than the head now, but not than an hour.
    table.provider.set_orphan_age_floor(Duration::from_hours(1));
    let kept = table.sweep().await;
    assert_eq!(
        (kept.aborted_uploads, kept.uploads_kept_young),
        (0, 1),
        "{}: an upload younger than the floor is kept: {kept:?}",
        rig.label
    );
    assert_eq!(rig.unfinished(&table).await, vec![left.clone()]);

    table.provider.set_orphan_age_floor(Duration::ZERO);
    rig.upload_events.lock().clear();
    let swept = table.sweep().await;
    assert_eq!(
        (
            swept.aborted_uploads,
            swept.uploads_skipped.clone(),
            rig.aborted(&table)
        ),
        (1, None, vec![left]),
        "{}: {swept:?}",
        rig.label
    );
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    assert_eq!(table.count_and_sum().await, expected(&[(1, 2_000)]));
    // Nothing is left to abort.
    let again = table.sweep().await;
    assert_eq!(again.aborted_uploads, 0, "{again:?}");
}

/// A write of this process whose upload is still unfinished keeps it, even
/// once the dataset's head is dated after it, and then commits its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_in_flight_keeps_its_unfinished_upload_whatever_its_age() {
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = Arc::new(rig.create("orders").await);
    table.insert(1, 1_000).await.expect("first write");
    table.provider.set_orphan_age_floor(Duration::ZERO);
    // An object no commit names, older than the head once the second write
    // commits: the first sweep retires it, and its commit dates the head after
    // the held upload began.
    let orphan = table
        .dir
        .clone()
        .join(format!("{}_p000_00000.vortex", uuid::Uuid::now_v7().simple()).as_str());
    rig.raw
        .put(&orphan, PutPayload::from_static(b"orphan"))
        .await
        .expect("plant an orphan");
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    table.insert(1_001, 2_000).await.expect("second write");

    rig.holding.arm();
    let rows = rows_for_a_multipart_file();
    let writer = {
        let table = Arc::clone(&table);
        tokio::spawn(async move { table.overwrite(10_001, 10_000 + rows).await })
    };
    rig.holding.wait_held().await;
    let in_flight = rig.unfinished(&table).await;
    assert!(
        !in_flight.is_empty(),
        "{}: the held write's upload is unfinished",
        rig.label
    );

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let first = table.sweep().await;
    assert!(
        first
            .retired
            .iter()
            .any(|key| orphan.as_ref().ends_with(key.as_str())),
        "{}: the first sweep retires the orphan, moving the head: {first:?}",
        rig.label
    );
    let second = table.sweep().await;
    assert_eq!(
        (second.aborted_uploads, second.uploads_kept_young),
        (0, 0),
        "{}: the held upload is older than the head and not aborted: {second:?}",
        rig.label
    );
    assert_eq!(
        second.uploads_kept_in_flight,
        in_flight.len(),
        "{}: kept because this process holds it: {second:?}",
        rig.label
    );
    assert_eq!(rig.unfinished(&table).await, in_flight);

    rig.holding.release();
    writer
        .await
        .expect("join the writer")
        .expect("the held write commits");
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    assert_eq!(
        table.count_and_sum().await,
        expected(&[(10_001, 10_000 + rows)])
    );
}

/// A PUT of this process still in flight keeps the upload a store lists for
/// its key, whatever its age: a local directory stages a PUT as it does a
/// multipart upload, under a name the listing returns until the PUT finishes.
/// The PUT is a secondary index run's, written through the dataset's store; a
/// planted upload of the same key stands for the PUT's own stage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_put_in_flight_keeps_the_unfinished_upload_of_its_key_whatever_its_age() {
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = Arc::new(
        rig.create_with_indexes("orders", vec![vec!["id".to_string()]])
            .await,
    );
    table.insert(1, 1_000).await.expect("first write");
    table.provider.set_orphan_age_floor(Duration::ZERO);
    // As in the multipart test: an orphan the first sweep retires, so its
    // commit dates the head after the held PUT began.
    let orphan = table
        .dir
        .clone()
        .join(format!("{}_p000_00000.vortex", uuid::Uuid::now_v7().simple()).as_str());
    rig.raw
        .put(&orphan, PutPayload::from_static(b"orphan"))
        .await
        .expect("plant an orphan");
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    rig.holding.arm_index_puts();
    let writer = {
        let table = Arc::clone(&table);
        tokio::spawn(async move {
            table.insert(1_001, 2_000).await?;
            drop(table.provider.persist_lookup_index_for_snapshot().await);
            Ok::<_, datafusion::error::DataFusionError>(())
        })
    };
    rig.holding.wait_held().await;
    let held = rig.holding.held_puts();
    let key = held.first().expect("a held index-run PUT").clone();
    rig.leave_unfinished_at(&key).await;
    let relative = key
        .as_ref()
        .strip_prefix(&format!("{}/", table.dir))
        .expect("the run is under the table's directory")
        .to_string();
    assert!(
        rig.unfinished(&table).await.contains(&relative),
        "{}: the held PUT's key lists as unfinished",
        rig.label
    );

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let first = table.sweep().await;
    assert!(
        first
            .retired
            .iter()
            .any(|retired| orphan.as_ref().ends_with(retired.as_str())),
        "{}: the first sweep retires the orphan, moving the head: {first:?}",
        rig.label
    );
    // Background commits may already date the head after the upload; the
    // sweep checks what this process holds before an upload's age.
    assert_eq!(
        (
            first.aborted_uploads,
            first.uploads_kept_young,
            first.uploads_kept_in_flight
        ),
        (0, 0, 1),
        "{}: the first sweep keeps the upload of the held PUT's key: {first:?}",
        rig.label
    );
    let second = table.sweep().await;
    assert_eq!(
        (
            second.aborted_uploads,
            second.uploads_kept_young,
            second.uploads_kept_in_flight
        ),
        (0, 0, 1),
        "{}: the upload of the held PUT's key is older than the head and kept: {second:?}",
        rig.label
    );
    assert!(rig.unfinished(&table).await.contains(&relative));

    rig.holding.release();
    writer
        .await
        .expect("join the writer")
        .expect("the held write finishes");
    rig.raw
        .head(&key)
        .await
        .expect("the held PUT wrote the index run");
    assert_eq!(table.count_and_sum().await, expected(&[(1, 2_000)]));
}

/// An upload a stopped writer left under the table's blob directory is aborted
/// once older than the floor, as a data file's is: no write of this process
/// holds its key. So is one left at a key the state names, which only a PUT
/// that completed can have, as a local directory's staging file its PUT left
/// behind. The blobs the table's state names, and its rows, are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfinished_blob_upload_is_aborted_and_the_named_blobs_are_kept() {
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = rig.create("orders").await;
    table.insert(1, 1_000).await.expect("first write");
    let blob_dir = table.dir.clone().join("blobs");
    let blobs = || async {
        let mut keys: Vec<String> = rig
            .raw
            .list(Some(&blob_dir))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .expect("list the blobs");
        keys.sort();
        keys
    };
    let named = blobs().await;
    assert!(
        !named.is_empty(),
        "{}: the write stores its schema and NDV sketches in blobs",
        rig.label
    );

    let id = uuid::Uuid::now_v7().to_string();
    let fresh = format!("blobs/{id}");
    rig.leave_unfinished_at(&blob_dir.clone().join(id.as_str()))
        .await;
    let committed = Path::from(named[0].as_str());
    let beside_committed = committed
        .as_ref()
        .strip_prefix(&format!("{}/", table.dir))
        .expect("a blob is under the table's directory")
        .to_string();
    rig.leave_unfinished_at(&committed).await;
    let mut left = vec![fresh, beside_committed];
    left.sort();
    let unfinished = rig.unfinished(&table).await;
    assert_eq!(
        unfinished, left,
        "{}: both blob uploads list as unfinished",
        rig.label
    );
    // A store may date its head to the second: the next write dates it after
    // the upload began.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    table.insert(1_001, 2_000).await.expect("second write");
    let named = blobs().await;

    table.provider.set_orphan_age_floor(Duration::ZERO);
    rig.upload_events.lock().clear();
    let swept = table.sweep().await;
    let mut aborted = rig.aborted(&table);
    aborted.sort();
    assert_eq!(
        (
            swept.aborted_uploads,
            aborted,
            swept.uploads_kept_in_flight,
            swept.uploads_skipped.clone()
        ),
        (2, left, 0, None),
        "{}: {swept:?}",
        rig.label
    );
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    assert_eq!(blobs().await, named, "{}: the named blobs stay", rig.label);
    assert_eq!(table.count_and_sum().await, expected(&[(1, 2_000)]));
}

/// A blob PUT in flight keeps the unfinished upload of its key whatever its
/// age, and then lands: a local directory stages a single PUT beside its key as
/// it does a multipart upload, so the listing shows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blob_put_in_flight_keeps_the_unfinished_upload_of_its_key_whatever_its_age() {
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = Arc::new(rig.create("orders").await);
    table.insert(1, 1_000).await.expect("first write");
    table.provider.set_orphan_age_floor(Duration::ZERO);
    // An orphan the first sweep retires, so its commit dates the head after
    // the held PUT began.
    let orphan = table
        .dir
        .clone()
        .join(format!("{}_p000_00000.vortex", uuid::Uuid::now_v7().simple()).as_str());
    rig.raw
        .put(&orphan, PutPayload::from_static(b"orphan"))
        .await
        .expect("plant an orphan");
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    rig.holding.arm_blob_puts();
    let writer = {
        let table = Arc::clone(&table);
        tokio::spawn(async move { table.insert(1_001, 20_000).await })
    };
    rig.holding.wait_held().await;
    let key = rig
        .holding
        .held_puts()
        .first()
        .expect("a held blob PUT")
        .clone();
    // The stage a local directory's PUT writes before its rename, or an
    // unfinished upload of the key on any store.
    rig.leave_unfinished_at(&key).await;
    let relative = key
        .as_ref()
        .strip_prefix(&format!("{}/", table.dir))
        .expect("the blob is under the table's directory")
        .to_string();
    assert!(
        relative.starts_with("blobs/") && rig.unfinished(&table).await.contains(&relative),
        "{}: the held PUT's key {relative} lists as unfinished",
        rig.label
    );

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let first = table.sweep().await;
    assert!(
        first
            .retired
            .iter()
            .any(|retired| orphan.as_ref().ends_with(retired.as_str())),
        "{}: the first sweep retires the orphan, moving the head: {first:?}",
        rig.label
    );
    let second = table.sweep().await;
    assert_eq!(
        (
            second.aborted_uploads,
            second.uploads_kept_young,
            second.uploads_kept_in_flight
        ),
        (0, 0, 1),
        "{}: the upload of the held blob PUT's key is older than the head and kept: {second:?}",
        rig.label
    );
    assert!(rig.unfinished(&table).await.contains(&relative));

    rig.holding.release();
    writer
        .await
        .expect("join the writer")
        .expect("the held write finishes");
    // The statistics publish runs after the insert returns: wait for its PUT.
    tokio::time::timeout(Duration::from_secs(60), async {
        while rig.raw.head(&key).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the held PUT writes the blob within 60s");
    assert_eq!(table.count_and_sum().await, expected(&[(1, 20_000)]));
}

/// A store lists unfinished uploads a page (S3) or a directory (a local
/// directory) at a time, and asks for the next only once the uploads it listed
/// are taken: an upload aborted after the listing began, past the page or
/// directory it holds, is never listed. So a sweep of a large backlog holds
/// one page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_asks_for_the_next_page_only_once_the_last_ones_uploads_are_taken() {
    let rig = Rig::new().await;
    let Some(uploads) = rig.uploads() else {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    };
    let table = rig.create("orders").await;
    // Five uploads, each in a directory of its own: the fixture's S3 lister
    // takes two a page, and a local directory lists one directory at a time.
    let mut planted = Vec::new();
    for directory in 0..5 {
        let location = table
            .dir
            .clone()
            .join(format!("d{directory}").as_str())
            .join("a.vortex");
        rig.leave_unfinished_at(&location).await;
        planted.push(location.to_string());
    }

    let mut listing = uploads.list(&table.dir);
    let first = listing
        .try_next()
        .await
        .expect("list")
        .expect("an upload")
        .location
        .to_string();
    let everything: Vec<UnfinishedUpload> =
        uploads.list(&table.dir).try_collect().await.expect("list");
    let mut listed: Vec<String> = everything
        .iter()
        .map(|upload| upload.location.to_string())
        .collect();
    listed.sort();
    assert_eq!(listed, planted, "{}", rig.label);
    for upload in &everything {
        uploads.abort(upload).await.expect("abort");
    }
    let rest: Vec<String> = listing
        .map_ok(|upload| upload.location.to_string())
        .try_collect()
        .await
        .expect("list the rest");
    match rig.label.as_str() {
        // The first page held the first two keys; the second, read after the
        // aborts, is empty.
        "rustfs" => assert_eq!(
            (first, rest),
            (planted[0].clone(), vec![planted[1].clone()]),
            "{}",
            rig.label
        ),
        // The first upload's directory held only it; the others, read after
        // the aborts, are empty.
        _ => assert_eq!(
            (planted.contains(&first), rest),
            (true, Vec::<String>::new()),
            "{}: first {first}",
            rig.label
        ),
    }
}

/// The sweep aborts each unfinished upload as the store lists it, before it
/// takes the next, rather than listing them all first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sweep_aborts_each_upload_before_it_takes_the_next_from_the_listing() {
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = rig.create("orders").await;
    table.insert(1, 1_000).await.expect("first write");
    let mut left = Vec::new();
    for _ in 0..5 {
        left.push(rig.leave_unfinished(&table).await);
    }
    left.sort();
    // A store may date its head to the second; the second write dates the
    // head after the uploads.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    table.insert(1_001, 2_000).await.expect("second write");
    table.provider.set_orphan_age_floor(Duration::ZERO);

    rig.upload_events.lock().clear();
    let swept = table.sweep().await;
    let aborted = rig.aborted(&table);
    let mut sorted = aborted.clone();
    sorted.sort();
    assert_eq!(
        (swept.aborted_uploads, swept.uploads_skipped.clone(), sorted),
        (5, None, left),
        "{}: {swept:?}",
        rig.label
    );
    let interleaved: Vec<String> = aborted
        .iter()
        .flat_map(|file| {
            let key = table.dir.clone().join(file.as_str());
            [format!("listed {key}"), format!("aborted {key}")]
        })
        .collect();
    assert_eq!(
        rig.upload_events.lock().clone(),
        interleaved,
        "{}",
        rig.label
    );
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    assert_eq!(table.count_and_sum().await, expected(&[(1, 2_000)]));
}

/// A write that stops mid-upload, as a refresh a graceful shutdown cancels
/// does, aborts the uploads it began, and the shutdown's wait for open uploads
/// ends only once those aborts have: until then the uploads are open, and
/// still listed. The rows are the last committed write's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_writes_uploads_are_aborted_and_the_shutdown_wait_ends_with_the_aborts() {
    common::require_process_per_test("it counts the multipart uploads open in the process");
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        // An in-memory store's uploads end with the process, and its writes
        // are held only where a data file goes up as a multipart upload.
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = Arc::new(rig.create("orders").await);
    table.insert(1, 1_000).await.expect("first write");
    assert_eq!(
        cayenne::dataset_storage::wait_for_open_uploads(Duration::ZERO).await,
        0,
        "{}: no upload is open between writes",
        rig.label
    );

    rig.holding.arm();
    let rows = rows_for_a_multipart_file();
    let writer = {
        let table = Arc::clone(&table);
        tokio::spawn(async move { table.overwrite(10_001, 10_000 + rows).await })
    };
    rig.holding.wait_held().await;
    assert_eq!(
        cayenne::dataset_storage::wait_for_open_uploads(Duration::ZERO).await,
        1,
        "{}: the write's upload is open while it waits to complete",
        rig.label
    );
    let in_flight = rig.unfinished(&table).await;
    assert_eq!(in_flight.len(), 1, "{}", rig.label);

    rig.holding.hold_aborts();
    writer.abort();
    let stopped = writer.await.expect_err("the write is stopped");
    assert!(stopped.is_cancelled(), "{stopped}");
    rig.holding.wait_aborting(1).await;
    // The abort is sent and held: the upload is still open, so the wait runs
    // out with it open.
    assert_eq!(
        cayenne::dataset_storage::wait_for_open_uploads(Duration::from_millis(300)).await,
        1,
        "{}: the wait does not end before the abort",
        rig.label
    );
    assert_eq!(rig.unfinished(&table).await, in_flight, "{}", rig.label);

    rig.holding.release_aborts();
    assert_eq!(
        cayenne::dataset_storage::wait_for_open_uploads(Duration::from_secs(30)).await,
        0,
        "{}: the wait ends once the abort has",
        rig.label
    );
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    rig.holding.release();
    assert_eq!(table.count_and_sum().await, expected(&[(1, 1_000)]));
}

/// An upload handle of a dataset's store dropped before it completed or was
/// aborted, by any caller, aborts its upload, and the shutdown's wait ends only
/// once that abort has. A handle kept after its upload completed no longer
/// holds the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_handle_dropped_unfinished_aborts_its_upload_before_the_shutdown_wait_ends() {
    common::require_process_per_test("it counts the multipart uploads open in the process");
    let rig = Rig::new().await;
    if rig.uploads().is_none() {
        eprintln!(
            "{}: the store cannot list uploads; the first test covers it",
            rig.label
        );
        return;
    }
    let table = rig.create("orders").await;
    let storage = cayenne::dataset_storage::DatasetStorage::new(
        "orders",
        &table.data_url,
        "orders-uploads",
        Arc::clone(&rig.holding) as Arc<dyn ObjectStore>,
        cayenne::catalog::DataWriteGate::open(),
    )
    .expect("dataset storage");
    let wait = cayenne::dataset_storage::wait_for_open_uploads;

    // Completed and kept: the upload has ended, so the wait does not count it.
    let mut completed = storage
        .store()
        .put_multipart(&table.dir.clone().join("completed.vortex"))
        .await
        .expect("begin an upload");
    completed
        .put_part(PutPayload::from(vec![1_u8; 5 * 1024 * 1024]))
        .await
        .expect("send a part");
    assert_eq!(wait(Duration::ZERO).await, 1, "{}", rig.label);
    completed.complete().await.expect("complete");
    assert_eq!(
        wait(Duration::ZERO).await,
        0,
        "{}: a completed upload has ended",
        rig.label
    );

    rig.holding.hold_aborts();
    let mut dropped = storage
        .store()
        .put_multipart(&table.dir.clone().join("dropped.vortex"))
        .await
        .expect("begin an upload");
    dropped
        .put_part(PutPayload::from(vec![2_u8; 5 * 1024 * 1024]))
        .await
        .expect("send a part");
    assert_eq!(
        rig.unfinished(&table).await,
        vec!["dropped.vortex".to_string()],
        "{}",
        rig.label
    );
    // Given up without an abort, as by a caller that stops between parts.
    drop(dropped);
    rig.holding.wait_aborting(1).await;
    assert_eq!(
        wait(Duration::from_millis(300)).await,
        1,
        "{}: the wait does not end before the dropped upload's abort",
        rig.label
    );
    assert_eq!(
        rig.unfinished(&table).await,
        vec!["dropped.vortex".to_string()]
    );
    drop(completed);
    rig.holding.release_aborts();
    assert_eq!(
        wait(Duration::from_secs(30)).await,
        0,
        "{}: the wait ends once the abort has",
        rig.label
    );
    assert!(rig.unfinished(&table).await.is_empty(), "{}", rig.label);
    rig.raw
        .head(&table.dir.clone().join("completed.vortex"))
        .await
        .expect("the completed upload's object is whole");
}
