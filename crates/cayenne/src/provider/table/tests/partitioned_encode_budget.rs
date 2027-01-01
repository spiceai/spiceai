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

//! A write of a partitioned table encodes each open file with an encoder of its
//! own, so the files it keeps open at once are its encode fan-out. It starts
//! with the fan-out an unpartitioned write of its size gets, narrowed to the
//! encode permits the process-wide budget grants it, and takes one more permit
//! for each key it meets past those while one is free, so writes of many
//! partitioned tables cannot oversubscribe the encoders between them, and a
//! small write of many keys still encodes them side by side.

use std::collections::{HashMap, HashSet};

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::delta_encoding::WritePolicy;
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "events";
const KEYS: i64 = 16;
const BATCHES: i64 = 24;
const ROWS: i64 = 2048;
const WRITE_CONCURRENCY: usize = 4;
const GRANTED: usize = 2;
/// A size whose write fills one encode shard.
const SMALL_WRITE_BYTES: u64 = 64 * 1024;
/// A budget whose reserve, two permits, leaves a write room for one permit
/// past the one it starts with.
const WIDER_BUDGET: usize = 4;
const WIDER_BUDGET_GROWS_TO: usize = 2;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// Every batch holds rows of every key, so each key wants a file from the
/// first batch on.
fn batches() -> Vec<RecordBatch> {
    (0..BATCHES)
        .map(|batch| {
            let ids: Vec<i64> = (0..ROWS).map(|row| batch * ROWS + row).collect();
            RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .expect("a batch")
        })
        .collect()
}

/// Records, for each file, the first and last time a batch was appended to it.
///
/// The sink names its files to the observer only once the whole write is done,
/// so a file's open span is read off its appends: it is open at least from its
/// first append to its last. The most spans that overlap is therefore at most
/// the most files the write had open at once, and reaches it when the files
/// open together all keep receiving rows, as every key does here.
#[derive(Debug, Default)]
struct OpenFiles {
    state: parking_lot::Mutex<OpenFilesState>,
}

#[derive(Debug, Default)]
struct OpenFilesState {
    clock: u64,
    spans: HashMap<String, (u64, u64)>,
    completed: HashSet<String>,
    rows: u64,
}

impl OpenFiles {
    /// The most files appended to at overlapping times, the files completed,
    /// and the rows appended.
    fn peak_files_and_rows(&self) -> (usize, usize, u64) {
        let state = self.state.lock();
        let appended: HashSet<&String> = state.spans.keys().collect();
        let completed: HashSet<&String> = state.completed.iter().collect();
        assert_eq!(
            appended, completed,
            "every file appended to completed, and every completed file was appended to"
        );
        // Each span opens before it closes at the same instant, so a file with
        // one append counts while it is open.
        let mut events: Vec<(u64, u8)> = state
            .spans
            .values()
            .flat_map(|&(first, last)| [(first, 0), (last, 1)])
            .collect();
        events.sort_unstable();
        let (mut open, mut peak) = (0_usize, 0_usize);
        for (_, kind) in events {
            if kind == 0 {
                open += 1;
                peak = peak.max(open);
            } else {
                open -= 1;
            }
        }
        (peak, state.completed.len(), state.rows)
    }
}

impl VortexWriteObserver for OpenFiles {
    fn batch_written(
        &self,
        file_path: &object_store::path::Path,
        _first_row_position: u64,
        batch: &RecordBatch,
    ) {
        let mut state = self.state.lock();
        state.clock += 1;
        let now = state.clock;
        state
            .spans
            .entry(file_path.to_string())
            .and_modify(|span| span.1 = now)
            .or_insert((now, now));
        state.rows += u64::try_from(batch.num_rows()).expect("row count");
    }

    fn file_written(
        &self,
        file_path: &object_store::path::Path,
        _size: u64,
        _footer: &vortex::file::Footer,
        partition: Option<&[datafusion::scalar::ScalarValue]>,
        _digest: Option<u128>,
        _e_tag: Option<&str>,
    ) {
        assert!(
            partition.is_some(),
            "a partitioned write names each file's key"
        );
        self.state.lock().completed.insert(file_path.to_string());
    }
}

async fn partitioned_table() -> (CayenneTableProvider, Arc<dyn ObjectStore>) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .with_partition_key(vec![PartitionKeyField {
            name: "slot".to_string(),
            expression: format!("id % {KEYS}"),
            expr: col("id") % datafusion::prelude::lit(KEYS),
        }])
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                write_concurrency: Some(WRITE_CONCURRENCY),
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    (provider, bucket)
}

/// Writes every batch as one snapshot under `policy`, and reports the most
/// files the write had open at once.
async fn peak_open_files(
    provider: &CayenneTableProvider,
    snapshot_id: &str,
    policy: WritePolicy,
) -> usize {
    peak_open_files_sized(provider, snapshot_id, policy, None).await
}

/// [`peak_open_files`] for a write its caller sized at `estimated_bytes`.
async fn peak_open_files_sized(
    provider: &CayenneTableProvider,
    snapshot_id: &str,
    policy: WritePolicy,
    estimated_bytes: Option<u64>,
) -> usize {
    let observer = Arc::new(OpenFiles::default());
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(batches().into_iter().map(Ok)),
    ));
    let (rows, _writer_ops, _statistics) = provider
        .write_to_snapshot_with_schema(
            stream,
            provider.target_file_size_bytes(),
            snapshot_id,
            8,
            estimated_bytes,
            policy,
            None,
            Some(Arc::clone(&observer) as Arc<dyn VortexWriteObserver>),
            provider.table_schema(),
            None,
        )
        .await
        .expect("write the snapshot");
    let total = u64::try_from(BATCHES * ROWS).expect("row count");
    assert_eq!(rows, total, "the write reports every row it was given");
    let (peak, files, observed_rows) = observer.peak_files_and_rows();
    assert_eq!(observed_rows, total, "every row reached a file");
    assert!(
        files >= usize::try_from(KEYS).expect("key count"),
        "every key got a file of its own: {files} files, {peak} open at most"
    );
    peak
}

/// The installed budget's free and total permits, both main and maintenance:
/// once a write returns, it holds none, those it was granted included.
fn budget_permits() -> (u64, u64, u64) {
    let snapshot =
        crate::provider::write_budget::encode_budget_snapshot().expect("a budget is installed");
    (
        snapshot.available,
        snapshot.total,
        snapshot.maintenance_gate_available,
    )
}

/// Require nextest's process isolation before installing the process-wide
/// encode budget.
///
/// nextest runs every test in its own process; plain `cargo test` runs a
/// binary's tests on threads of one process, where every neighbouring test's
/// write would take its encoders from the budget this test installs, and this
/// test's write would be granted fewer than it counts on.
fn require_process_per_test(why: &str) {
    assert!(
        std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
        "{why}, so it must run in a process of its own. Run it with \
         `cargo nextest run -p cayenne <test name>`: plain `cargo test` runs \
         every test in the binary on threads of one process"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_write_keeps_open_only_the_files_its_encode_permits_pay_for() {
    struct InstalledBudget;
    impl Drop for InstalledBudget {
        fn drop(&mut self) {
            crate::provider::write_budget::clear_global_encode_budget();
        }
    }
    require_process_per_test("This test installs the process-wide encode budget");
    // The encode ceiling is the process's CPU budget. Installed here, before
    // anything reads it, it does not depend on the host's cores; a process
    // that has already sized itself keeps its own, and the premise below
    // names the shortfall.
    let _ = cpu_budget::CpuBudget::resolve(
        &cpu_budget::CpuConfig::from_sources(None, None, Some(&WRITE_CONCURRENCY.to_string())),
        &cpu_budget::HostReadings::detect(),
    )
    .map(cpu_budget::CpuBudget::install);
    let _serialized = crate::provider::write_budget::GLOBAL_ENCODE_BUDGET_TEST_LOCK
        .lock()
        .await;
    crate::provider::write_budget::clear_global_encode_budget();

    let (provider, _bucket) = partitioned_table().await;
    let sized = provider.snapshot_write_concurrency(8);
    assert_eq!(
        sized,
        WRITE_CONCURRENCY,
        "premise: the process's encode ceiling ({} cores) allows the configured write concurrency",
        cpu_budget::cpu_budget().cayenne_write_concurrency_ceiling()
    );

    // A write that takes no encode permits, as a cold promotion does, is
    // configured with the files its write concurrency sizes.
    let config = provider
        .write_shard_config(
            8,
            provider.target_file_size_bytes(),
            None,
            EncodeFanOut::Sized,
            crate::provider::delta_encoding::ShardRouting::Key,
            None,
        )
        .expect("a partitioned table always splits its writes by key");
    assert_eq!(
        config.max_open_partition_files, sized,
        "a partitioned write is configured to open {sized} files"
    );

    // Ungated, a write keeps open the files its write concurrency sizes, though
    // more keys than that want one from the first batch.
    let peak = peak_open_files(&provider, "ungated_delta", WritePolicy::DELTA).await;
    assert_eq!(
        peak, sized,
        "an ungated delta write encodes {sized} keys at once"
    );

    // A write sized as small starts with the one file its bytes fill, as an
    // unpartitioned write of its size would, and takes an encoder for each key
    // it meets past that, up to the table's write concurrency.
    let small = provider
        .write_shard_config(
            8,
            provider.target_file_size_bytes(),
            Some(SMALL_WRITE_BYTES),
            EncodeFanOut::Sized,
            crate::provider::delta_encoding::ShardRouting::Key,
            None,
        )
        .expect("a partitioned table always splits its writes by key");
    assert_eq!(
        (small.max_open_partition_files, small.max_partition_encoders),
        (1, sized),
        "a small write starts with one file and may take encoders up to {sized}"
    );
    let peak = peak_open_files_sized(
        &provider,
        "ungated_small_delta",
        WritePolicy::DELTA,
        Some(SMALL_WRITE_BYTES),
    )
    .await;
    assert_eq!(
        peak, sized,
        "a small ungated delta write of {KEYS} keys encodes {sized} keys at once"
    );

    // A write that needs one ordered sequence of files gets one per key
    // anyway, so it is sized the same rather than run on one encoder.
    let peak = peak_open_files(&provider, "ungated_serial", WritePolicy::MAINTENANCE_SERIAL).await;
    assert_eq!(
        peak, sized,
        "a serial rewrite of a partitioned table encodes {sized} keys at once"
    );

    // A refresh's append takes no permits however long its source sends, so it
    // encodes one key at a time.
    let peak = peak_open_files(&provider, "refresh_append", WritePolicy::REFRESH_APPEND).await;
    assert_eq!(peak, 1, "a refresh's append encodes one key at once");
    assert_eq!(
        unpack_write_shape(
            provider
                .last_write_shape
                .load(std::sync::atomic::Ordering::Relaxed)
        ),
        (1, WriteShapeDecision::SerialRequired),
        "the write shape names the one encoder, not the {sized} the table asks for"
    );

    // With the process-wide budget installed at fewer permits than that, the
    // write encodes only as many keys at once as it was granted, and holds the
    // rows of the rest.
    crate::provider::write_budget::set_global_encode_concurrency(GRANTED);
    let _installed = InstalledBudget;
    let peak = peak_open_files(&provider, "budgeted_delta", WritePolicy::DELTA).await;
    assert_eq!(
        peak, GRANTED,
        "a delta write granted {GRANTED} encode permits encodes {GRANTED} keys at once"
    );
    let free_after_write = budget_permits();
    assert_eq!(
        free_after_write.0, free_after_write.1,
        "the write gave back every permit it was granted: {free_after_write:?}"
    );

    // A small write starts with one permit. It takes more for its keys only
    // from what is free beyond the budget's reserve, which a budget this small
    // is all reserve.
    let peak = peak_open_files_sized(
        &provider,
        "budgeted_small_delta",
        WritePolicy::DELTA,
        Some(SMALL_WRITE_BYTES),
    )
    .await;
    assert_eq!(
        peak, 1,
        "a small delta write takes no permit of a {GRANTED}-permit budget's reserve"
    );

    // With a wider budget it takes permits for its keys until only the reserve
    // is free, short of the table's write concurrency.
    crate::provider::write_budget::set_global_encode_concurrency(WIDER_BUDGET);
    let peak = peak_open_files_sized(
        &provider,
        "wider_budget_small_delta",
        WritePolicy::DELTA,
        Some(SMALL_WRITE_BYTES),
    )
    .await;
    assert_eq!(
        peak, WIDER_BUDGET_GROWS_TO,
        "a small delta write takes the permits a {WIDER_BUDGET}-permit budget has beyond its reserve"
    );
    let free_after_write = budget_permits();
    assert_eq!(
        free_after_write.0, free_after_write.1,
        "the write gave back every permit it was granted or took: {free_after_write:?}"
    );
    assert!(
        WIDER_BUDGET_GROWS_TO < sized,
        "premise: the reserve, not the write concurrency, stops it"
    );
    crate::provider::write_budget::set_global_encode_concurrency(GRANTED);

    // A maintenance write is granted at most the maintenance class's share of
    // the budget, and encodes no more keys at once than that either.
    let maintenance = crate::provider::write_budget::maintenance_gate_cap(GRANTED).min(sized);
    assert!(
        maintenance < sized,
        "premise: the maintenance share is narrower than {sized}"
    );
    let peak = peak_open_files(
        &provider,
        "budgeted_serial",
        WritePolicy::MAINTENANCE_SERIAL,
    )
    .await;
    assert_eq!(
        peak, maintenance,
        "a maintenance write granted {maintenance} encode permits encodes {maintenance} keys at once"
    );
    assert_eq!(
        budget_permits(),
        (
            u64::try_from(GRANTED).expect("permits"),
            u64::try_from(GRANTED).expect("permits"),
            u64::try_from(crate::provider::write_budget::maintenance_gate_cap(GRANTED))
                .expect("permits"),
        ),
        "the maintenance write gave back every permit it was granted, of both semaphores"
    );
}
