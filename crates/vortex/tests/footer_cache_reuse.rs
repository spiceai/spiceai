/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Large-file scans retain their footers to avoid repeated footer requests.
//! Files that fit in the initial footer read retain a single full-file request
//! per scan, including when the segment cache is disabled.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_common::GetExt;
use futures::stream::BoxStream;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::Mutex;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::file::{
    EOF_SIZE, MAX_POSTSCRIPT_SIZE, OpenOptionsSessionExt, VortexWriteOptions,
    WriteOptionsSessionExt, WriteStrategyBuilder,
};
use vortex::io::VortexWrite;
use vortex::io::object_store::ObjectStoreWrite;
use vortex::session::VortexSession;
use vortex_datafusion::VortexFormatFactory;

const INITIAL_READ_SIZE: u64 = MAX_POSTSCRIPT_SIZE as u64 + EOF_SIZE as u64;

/// Records the byte range of every `GET`, as `(start, end)` with `None` for an
/// open end.
#[derive(Debug)]
pub(super) struct RecordingStore {
    inner: InMemory,
    gets: Mutex<Vec<(String, GetRange)>>,
    conditions: Mutex<Vec<Option<String>>>,
}

impl RecordingStore {
    pub(super) fn new() -> Self {
        Self {
            inner: InMemory::new(),
            gets: Mutex::new(Vec::new()),
            conditions: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn clear_gets(&self) {
        self.gets.lock().clear();
        self.conditions.lock().clear();
    }

    pub(super) fn gets(&self) -> Vec<(String, GetRange)> {
        self.gets.lock().clone()
    }
}

impl fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecordingStore")
    }
}

#[async_trait]
impl ObjectStore for RecordingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if let Some(range) = options.range.clone() {
            self.gets.lock().push((location.to_string(), range));
            self.conditions.lock().push(options.if_match.clone());
        }
        self.inner.get_opts(location, options).await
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

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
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

pub(super) async fn write_file(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    ids: &[i64],
    values: &[i64],
) -> u64 {
    let options = VortexSession::default().write_options();
    write_file_with(store, name, ids, values, options).await
}

async fn write_file_with(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    ids: &[i64],
    values: &[i64],
    options: VortexWriteOptions,
) -> u64 {
    let session = VortexSession::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids.iter().copied())),
            Arc::new(Int64Array::from_iter_values(values.iter().copied())),
        ],
    )
    .expect("batch matches schema");
    let array = session
        .arrow()
        .from_arrow_record_batch(batch, &schema)
        .expect("arrow batch converts to vortex");
    let dtype = array.dtype().clone();
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([Ok(array)]));
    let path = Path::from(name);
    let mut writer = ObjectStoreWrite::new(Arc::clone(store), &path)
        .await
        .expect("open vortex file for writing");
    options
        .write(&mut writer, stream)
        .await
        .expect("write vortex file");
    writer.shutdown().await.expect("finish vortex file");
    store.head(&path).await.expect("head written file").size
}

/// The row count, `sum(v)` and `max(id)` of the table. The filter keeps the
/// answer from being read off the file's statistics, and `max(id)` makes the
/// scan read `id` as well as `v`: the filter alone would not, since the file's
/// statistics prove `id >= 0` for every row and the scan leaves it out.
async fn aggregate(ctx: &SessionContext) -> (i64, i64, i64) {
    let batches = ctx
        .sql("SELECT count(*) AS n, sum(v) AS s, max(id) AS m FROM t WHERE id >= 0")
        .await
        .expect("plan aggregate")
        .collect()
        .await
        .expect("run aggregate");
    assert_eq!(batches.len(), 1, "aggregate returns one batch");
    assert_eq!(batches[0].num_rows(), 1, "aggregate returns one row");
    let value = |column| {
        batches[0]
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("aggregate is i64")
            .value(0)
    };
    (value(0), value(1), value(2))
}

async fn assert_exact_rows(ctx: &SessionContext, ids: &[i64], values: &[i64]) {
    let batches = ctx
        .sql("SELECT id, v FROM t WHERE id >= 0 ORDER BY id, v")
        .await
        .expect("plan rows")
        .collect()
        .await
        .expect("read rows");
    let actual = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is i64");
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v is i64");
            ids.iter().zip(values.iter())
        })
        .collect::<Vec<_>>();
    let mut expected = ids
        .iter()
        .zip(values)
        .map(|(id, value)| (Some(*id), Some(*value)))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected, "every row and value matches the fixture");
}

async fn setup(ids: &[i64], values: &[i64]) -> (Arc<RecordingStore>, SessionContext, u64) {
    setup_with(ids, values, VortexSession::default().write_options()).await
}

async fn setup_with(
    ids: &[i64],
    values: &[i64],
    options: VortexWriteOptions,
) -> (Arc<RecordingStore>, SessionContext, u64) {
    let recording = Arc::new(RecordingStore::new());
    let store = Arc::clone(&recording) as Arc<dyn ObjectStore>;
    let size = write_file_with(&store, "data/part-000.vortex", ids, values, options).await;

    // The ordinary factory has no segment cache unless one is requested.
    let factory = Arc::new(VortexFormatFactory::new());
    let mut builder = SessionStateBuilder::new()
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        )
        .with_object_store(
            &Url::try_from("file://").expect("file:// should parse as a URL"),
            Arc::clone(&store),
        );
    if let Some(file_formats) = builder.file_formats() {
        file_formats.push(factory as _);
    }
    let ctx = SessionContext::new_with_state(builder.build());
    ctx.sql("CREATE EXTERNAL TABLE t STORED AS VORTEX LOCATION '/data/'")
        .await
        .expect("create table");

    // Schema inference caches the footer; drop it so the scans below start from
    // the state of a file whose footer nothing has cached.
    ctx.runtime_env()
        .cache_manager
        .get_file_metadata_cache()
        .clear();

    (recording, ctx, size)
}

#[tokio::test(flavor = "multi_thread")]
async fn first_scan_with_the_written_etag_reuses_the_footer() -> anyhow::Result<()> {
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion_datasource::file_format::FileFormat;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_physical_plan::collect;
    use futures::TryStreamExt;
    use vortex_datafusion::{VortexFormat, synthetic_object_meta};

    let recording = Arc::new(RecordingStore::new());
    let store = Arc::clone(&recording) as Arc<dyn ObjectStore>;
    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::try_from("file://")?, Arc::clone(&store));
    let format = Arc::new(VortexFormat::new(VortexSession::default()).with_expected_etags(true));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let listing = ListingTableConfig::new(ListingTableUrl::parse("file:///data/")?)
        .with_listing_options(
            ListingOptions::new(Arc::clone(&format) as _).with_file_extension(".vortex"),
        )
        .with_schema(Arc::clone(&schema));
    ctx.register_table("t", Arc::new(ListingTable::try_new(listing)?))?;
    ctx.sql("INSERT INTO t VALUES (17), (29)")
        .await?
        .collect()
        .await?;

    let files = recording.list(None).try_collect::<Vec<_>>().await?;
    assert_eq!(files.len(), 1);
    let file = &files[0];
    let mut meta = synthetic_object_meta(file.location.clone(), file.size);
    meta.e_tag = Some(file.e_tag.clone().expect("in-memory store assigns an ETag"));
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        format.file_source(schema.into()),
    )
    .with_file(meta.into())
    .build();
    recording.clear_gets();
    let plan = format.create_physical_plan(&ctx.state(), config).await?;
    let batches = collect(plan, ctx.task_ctx()).await?;
    let ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("BIGINT column")
                .iter()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [Some(17), Some(29)]);
    let gets = recording.gets();
    assert!(!gets.is_empty(), "the scan must read the data");
    assert_eq!(
        *recording.conditions.lock(),
        vec![file.e_tag.clone(); gets.len()]
    );
    for (_, range) in gets {
        assert!(
            matches!(&range, GetRange::Bounded(bytes) if bytes.end < file.size),
            "only a footer read reaches EOF at {}: {range:?}",
            file.size
        );
    }
    // A manifest from an earlier build supplies no condition, even on the same reader.
    recording.clear_gets();
    let older = synthetic_object_meta(file.location.clone(), file.size);
    let footer = format
        .file_footer(&ctx.runtime_env(), &store, &older)
        .await?;
    assert_eq!(footer.row_count(), 2);
    assert_eq!(*recording.conditions.lock(), [None]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn small_file_scans_keep_one_full_file_read() {
    let ids = (0..4_096).collect::<Vec<i64>>();
    let values = ids.iter().map(|row| row * 3).collect::<Vec<_>>();
    let (recording, ctx, size) = setup(&ids, &values).await;
    assert!(size <= INITIAL_READ_SIZE, "fixture fits the initial read");
    let expected = (
        i64::try_from(values.len()).expect("row count fits i64"),
        values.iter().sum::<i64>(),
        *ids.iter().max().expect("ids are not empty"),
    );

    for scan in 1..=2 {
        recording.clear_gets();
        assert_eq!(aggregate(&ctx).await, expected);
        assert_eq!(
            *recording.conditions.lock(),
            [None],
            "a listing ETag is not a pin"
        );
        let gets = recording.gets.lock().clone();
        eprintln!("small-file scan {scan} GETs: {gets:?}");
        assert_eq!(
            gets.len(),
            1,
            "one request supplies the whole file: {gets:?}"
        );
        let full_file = match &gets[0].1 {
            GetRange::Bounded(range) => range.start == 0 && range.end == size,
            GetRange::Offset(offset) => *offset == 0,
            GetRange::Suffix(length) => *length >= size,
        };
        assert!(full_file, "the request includes every file byte: {gets:?}");
    }
    assert_exact_rows(&ctx, &ids, &values).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_layout_outlives_the_session_that_inferred_the_schema() -> anyhow::Result<()> {
    use datafusion_datasource::file_format::FileFormat;
    use futures::TryStreamExt;
    use vortex_datafusion::VortexFormat;

    let ids = [17, 29];
    let values = [42, -7];
    let (recording, ctx, _) = setup(&ids, &values).await;
    let store = Arc::clone(&recording) as Arc<dyn ObjectStore>;
    let files = store.list(None).try_collect::<Vec<_>>().await?;
    assert_eq!(files.len(), 1);
    // The next query shares the metadata cache with the schema reader, but has its own session.
    VortexFormat::new(VortexSession::default())
        .infer_schema(&ctx.state(), &store, &files)
        .await?;
    recording.clear_gets();
    assert_exact_rows(&ctx, &ids, &values).await;
    let gets = recording.gets();
    assert_ne!(gets.len(), 0, "the query read nothing");
    assert!(
        gets.iter().all(|(_, range)| {
            matches!(range, GetRange::Bounded(bytes) if bytes.end < files[0].size)
        }),
        "only data ranges should be read: {gets:?}"
    );

    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    cache.clear();
    VortexFormat::new(VortexSession::default())
        .infer_schema(&ctx.state(), &store, &files)
        .await?;
    let reader = VortexFormat::new(VortexSession::default());
    recording.clear_gets();
    let file = reader
        .open_file(
            &ctx.runtime_env(),
            &store,
            &datafusion_execution::object_store::ObjectStoreUrl::local_filesystem(),
            &files[0],
        )
        .await?;
    cache.clear();
    assert!(recording.gets().is_empty(), "open reused the cached footer");
    let children = file.footer().layout().children()?;
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].row_count(), 2);
    assert_eq!(children[1].row_count(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn large_file_second_scan_reuses_the_footer() {
    let ids = (0..32_768).collect::<Vec<i64>>();
    let values = random_values(32_768, 0);
    let (recording, ctx, size) = setup(&ids, &values).await;
    assert!(size > INITIAL_READ_SIZE, "fixture exceeds the initial read");
    let expected = (
        i64::try_from(values.len()).expect("row count fits i64"),
        values.iter().sum::<i64>(),
        *ids.iter().max().expect("ids are not empty"),
    );

    // A footer request reaches EOF; data segment requests stop before it.
    let footer_reads = |gets: &[(String, GetRange)]| {
        gets.iter()
            .filter(|(_, range)| match range {
                GetRange::Bounded(range) => range.end >= size,
                GetRange::Offset(_) | GetRange::Suffix(_) => true,
            })
            .count()
    };

    recording.gets.lock().clear();
    assert_eq!(aggregate(&ctx).await, expected);
    let first = recording.gets.lock().clone();
    eprintln!("large-file first scan GETs: {first:?}");
    assert_eq!(
        footer_reads(&first),
        1,
        "first scan reads the footer: {first:?}"
    );

    recording.gets.lock().clear();
    assert_eq!(aggregate(&ctx).await, expected);
    let second = recording.gets.lock().clone();
    eprintln!("large-file second scan GETs: {second:?}");
    assert_eq!(
        footer_reads(&second),
        0,
        "second scan reuses the footer: {second:?}"
    );
    assert_exact_rows(&ctx, &ids, &values).await;
}

/// A query for a value that no row has, and that no filter wrongly holds, reads no rows
/// from a file with filters, and all of the column's from one without.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_reads_the_filters_in_place_of_the_rows() {
    // Spread over the type's range, as hashes are: other integers get no filters.
    const SPREAD: u32 = 23;
    const ABSENT: i64 = 5 << (36 + SPREAD);
    let ids = (0..65_536).collect::<Vec<i64>>();
    let mut values = random_values(65_536, 0);
    for value in &mut values {
        *value <<= SPREAD;
    }
    assert!(!values.contains(&ABSENT), "no row has the value");
    let last = values[65_535];
    let session = VortexSession::default();
    let filters =
        cayenne_bloom_filter::with_zone_filters(WriteStrategyBuilder::from_session(&session), []);
    for (options, filtered) in [
        (session.write_options(), false),
        (filters.configure(session.write_options()), true),
    ] {
        let (recording, ctx, _) = setup_with(&ids, &values, options).await;
        let path = Path::from("data/part-000.vortex");
        let stored = recording.get(&path).await.expect("get the file");
        let file = session
            .open_options()
            .open_buffer(stored.bytes().await.expect("read the file").to_vec())
            .expect("open the file");
        let columns = cayenne_bloom_filter::filtered_columns(file.footer()).expect("filters");
        assert_eq!(columns.len(), usize::from(filtered), "the column of values");
        let column = &file.footer().layout().children().expect("columns")[1];
        let of_column = column.children().expect("rows and zone map")[0].segment_ids();
        let segment = usize::try_from(*of_column[0]).expect("small");
        let rows = file.footer().segment_map()[segment].byte_range();

        let count = async |value: i64| {
            recording.clear_gets();
            let query = format!("SELECT count(*) FROM t WHERE v = {value}");
            let batches = ctx.sql(&query).await.expect("plan").collect().await;
            let batches = batches.expect("count");
            let count = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a count")
                .value(0);
            let read_rows = recording.gets().iter().any(|(_, range)| match range {
                GetRange::Bounded(range) => range.start < rows.end && rows.start < range.end,
                GetRange::Offset(_) | GetRange::Suffix(_) => true,
            });
            (count, read_rows)
        };
        // The first query also reads the footer.
        assert_eq!(count(last).await.0, 1, "filtered: {filtered}");
        assert_eq!(count(last).await, (1, true), "filtered: {filtered}");
        assert_eq!(count(ABSENT).await, (0, !filtered), "filtered: {filtered}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_whose_footer_misplaces_its_filters_is_named_in_the_error() {
    let options = VortexSession::default()
        .write_options()
        .with_metadata_segment("spice.bloom_filter.sbbf.v1", ByteBuffer::from(vec![1_u8]));
    let (_, ctx, _) = setup_with(&[1, 2, 3], &[4, 5, 6], options).await;
    let query = ctx.sql("SELECT id FROM t WHERE v = 5").await.expect("plan");
    let error = query.collect().await.expect_err("the filters are missing");
    assert_eq!(
        error.to_string(),
        "Execution error: Failed to open Vortex file data/part-000.vortex: \
         the footer of a file of 3 rows does not describe its filters"
    );
}

fn random_values(rows: u64, seed: u64) -> Vec<i64> {
    // Mix each row into 40 bits so the column does not compress to a constant
    // or sequence. Bounded positive values keep the aggregate in i64.
    (0..rows)
        .map(|row| {
            let mut value = (row ^ seed).wrapping_add(0x9e37_79b9_7f4a_7c15);
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            i64::try_from((value ^ (value >> 31)) & ((1_u64 << 40) - 1))
                .expect("40-bit value fits i64")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn initial_tail_read_keeps_prefetched_column_data() {
    let ids = random_values(12_000, 0);
    let values = random_values(12_000, 1 << 32);
    let (recording, ctx, size) = setup(&ids, &values).await;
    assert!(size > INITIAL_READ_SIZE, "fixture exceeds the initial read");
    assert!(size < 2 * INITIAL_READ_SIZE, "one column fits in the tail");
    let expected = (
        i64::try_from(values.len()).expect("row count fits i64"),
        values.iter().sum::<i64>(),
        *ids.iter().max().expect("ids are not empty"),
    );

    for scan in 1..=2 {
        recording.gets.lock().clear();
        assert_eq!(aggregate(&ctx).await, expected);
        let gets = recording.gets.lock().clone();
        eprintln!("partial-file scan {scan} GETs: {gets:?}");
        assert_eq!(gets.len(), 2, "tail read supplies one column: {gets:?}");
        assert!(
            gets.iter().any(|(_, range)| matches!(
                range,
                GetRange::Bounded(range)
                    if range.start == size - INITIAL_READ_SIZE && range.end == size
            )),
            "scan retains the initial tail read: {gets:?}"
        );
    }
    assert_exact_rows(&ctx, &ids, &values).await;
}
