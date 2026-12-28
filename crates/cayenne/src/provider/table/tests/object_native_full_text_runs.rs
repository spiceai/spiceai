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

//! Full-text runs leave the registry once no snapshot and no write names a
//! data file they cover, and their objects leave the store once the retention
//! has passed after that. A run keeps its registration while any of its files
//! is named. A run object that no commit registered is retired by the orphan
//! sweep once no file it covers is named, and kept while a write holds one. A
//! run registered before coverage was recorded gets its coverage from its
//! header, and is then retired the same way. A run key is never registered and
//! retired at once: a commit that would do so is refused, and the log goes on.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow_schema::Schema;
use cayenne_text_search::{FullTextColumn, IndexedFile, IndexedRow, encode_run};
use object_store::memory::InMemory;
use std::collections::BTreeSet;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "notes";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

struct Fixture {
    bucket: Arc<dyn ObjectStore>,
    catalog: Arc<dyn MetadataCatalog>,
    ctx: SessionContext,
    table: Arc<CayenneTableProvider>,
    data_url: String,
    full_text: bool,
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> Arc<dyn MetadataCatalog> {
    let native = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    Arc::new(native)
}

impl Fixture {
    async fn new(target_file_mb: usize, full_text: bool) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = open_catalog(&bucket).await;
        let native = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("object-native catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            native.datasets_prefix(),
            new_dataset_folder(TABLE)
        );
        let ctx = SessionContext::new();
        let table = Arc::new(
            Self::builder(&bucket, &data_url, &catalog, &ctx, full_text)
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
                        target_vortex_file_size_mb: target_file_mb,
                        compaction_trigger_files: 3,
                        compaction_max_levels: 3,
                        compaction_max_files_per_pick: 3,
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("create the table"),
        );
        ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register the table");
        Self {
            bucket,
            catalog,
            ctx,
            table,
            data_url,
            full_text,
        }
    }

    fn builder(
        bucket: &Arc<dyn ObjectStore>,
        data_url: &str,
        catalog: &Arc<dyn MetadataCatalog>,
        ctx: &SessionContext,
        full_text: bool,
    ) -> CayenneTableProviderBuilder {
        let builder = CayenneTableProviderBuilder::new(Arc::clone(catalog), ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(bucket),
            });
        if full_text {
            builder.with_full_text_write(crate::full_text_index::FullTextWrite::for_local_search(
                "body".to_string(),
            ))
        } else {
            builder
        }
    }

    /// Open the table again over a catalog read back from storage alone.
    async fn reopen(&mut self) {
        self.table
            .drain_in_flight_maintenance()
            .await
            .expect("drain before the reopen");
        let _ = self.ctx.deregister_table(TABLE);
        self.catalog = open_catalog(&self.bucket).await;
        self.ctx = SessionContext::new();
        self.table = Arc::new(
            Self::builder(
                &self.bucket,
                &self.data_url,
                &self.catalog,
                &self.ctx,
                self.full_text,
            )
            .open(TABLE)
            .await
            .expect("reopen the table"),
        );
        self.ctx
            .register_table(TABLE, Arc::clone(&self.table) as Arc<dyn TableProvider>)
            .expect("register the reopened table");
        self.table.wait_for_orphan_sweep().await;
    }

    fn native(&self) -> &ObjectNativeCatalog {
        self.catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("object-native catalog")
    }

    fn table_id(&self) -> String {
        self.table.table_id().to_string()
    }

    async fn run(&self, sql: &str) {
        self.ctx
            .sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
    }

    /// Insert ids `first..=last`, every third one about `fizz`.
    async fn insert(&self, first: i64, last: i64) {
        self.run(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, CASE WHEN value % 3 = 0 THEN 'fizz every' ELSE 'buzz every' END AS body FROM generate_series({first}, {last})"
        ))
        .await;
        self.table
            .drain_in_flight_maintenance()
            .await
            .expect("drain after the insert");
    }

    /// Insert ids `first..=last` while the compaction writes schedule is held
    /// off ([`Self::hold_off_scheduled_compaction`]). Waits for the write's
    /// maintenance but not for a compaction, which a held-off table never ends.
    async fn insert_without_compaction(&self, first: i64, last: i64) {
        self.run(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, CASE WHEN value % 3 = 0 THEN 'fizz every' ELSE 'buzz every' END AS body FROM generate_series({first}, {last})"
        ))
        .await;
        self.table
            .flush_pending_maintenance()
            .await
            .expect("the insert's maintenance");
    }

    /// Hold off the compaction that writes schedule once `compaction_trigger_files`
    /// files are small, so a test's own pass is the only one. Release it before
    /// any `drain_in_flight_maintenance`, which waits for that pass to end.
    fn hold_off_scheduled_compaction(&self, held: bool) {
        self.table.post_write_compaction_state.store(
            if held {
                super::super::COALESCED_TASK_RUNNING
            } else {
                super::super::COALESCED_TASK_IDLE
            },
            std::sync::atomic::Ordering::Release,
        );
    }

    /// The registered full-text runs, by the key their objects are retired by.
    async fn registered_runs(&self) -> BTreeSet<String> {
        self.catalog
            .list_index_runs(&self.table_id())
            .await
            .expect("list index runs")
            .into_iter()
            .filter(|run| crate::full_text_index::owns_index_key(&run.index_key))
            .map(|run| crate::full_text_index::retired_key(&run.index_key, &run.run_name))
            .collect()
    }

    /// The full-text run objects in the store, by the same keys.
    async fn run_objects(&self) -> BTreeSet<String> {
        let root = ObjectStorePath::from(
            self.table
                .snapshot_root_key_prefix()
                .expect("the table's directory"),
        );
        self.bucket
            .list(Some(&root.clone().join(cayenne_text_search::INDEX_DIR)))
            .try_collect::<Vec<_>>()
            .await
            .expect("list the run objects")
            .into_iter()
            .filter_map(|meta| crate::object_relative(&root, &meta.location).map(str::to_string))
            .collect()
    }

    async fn retired(&self) -> BTreeSet<String> {
        self.catalog
            .retired_files(&self.table_id())
            .await
            .expect("retired files")
            .unwrap_or_default()
            .into_iter()
            .collect()
    }

    async fn live_files(&self) -> BTreeSet<String> {
        let table_id = self.table_id();
        let snapshot = self
            .catalog
            .get_table(TABLE)
            .await
            .expect("table")
            .current_snapshot_id;
        self.catalog
            .get_snapshot_files(&table_id, &snapshot)
            .await
            .expect("current manifest")
            .into_iter()
            .map(|file| file.file_path)
            .collect()
    }

    async fn compact_small_files(&self) {
        let deadline = Instant::now() + std::time::Duration::from_secs(20);
        while !self
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction")
        {
            assert!(Instant::now() < deadline, "the compaction never ran");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        self.table
            .drain_in_flight_maintenance()
            .await
            .expect("drain after the compaction");
    }

    /// One pass of the retirement sweep, first ending the retention of every
    /// retired object this process has observed when `elapse` is set.
    async fn sweep(&self, elapse: bool) {
        if elapse {
            self.table.elapse_data_file_retention();
        }
        self.table.sweep_retired_files_now().await;
    }

    /// The ids `text_match` returns for `text`.
    async fn matching_ids(&self, text: &str) -> Vec<i64> {
        let matched = self
            .table
            .local_text_match(text)
            .expect("native text match");
        let batches = self
            .ctx
            .read_table(matched)
            .expect("read the match")
            .select_columns(&["id"])
            .expect("select id")
            .collect()
            .await
            .expect("run the match");
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("id array")
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Write a full-text run over `files` at its key under the table's
    /// directory, as a write uploads one before its commit. Returns the run's
    /// record and key.
    async fn plant_run(&self, files: &[&str]) -> (crate::metadata::IndexRunRecord, String) {
        let rows = [IndexedRow {
            byte_len: 0,
            tokens: &[],
        }];
        let indexed: Vec<IndexedFile<'_>> = files
            .iter()
            .map(|name| IndexedFile { name, rows: &rows })
            .collect();
        let run = encode_run(&indexed).expect("encode a run");
        let column = FullTextColumn {
            name: "body",
            analyzer: "planted-v1",
        };
        let record = crate::full_text_index::index_run_record(&self.table_id(), &column, &run);
        let key = crate::full_text_index::retired_key(&record.index_key, &record.run_name);
        let root = self
            .table
            .snapshot_root_key_prefix()
            .expect("the table's directory");
        self.bucket
            .put(
                &ObjectStorePath::from(format!("{root}{key}")),
                run.bytes.into(),
            )
            .await
            .expect("upload the run");
        (record, key)
    }
}

fn fizz(ids: impl Iterator<Item = i64>) -> Vec<i64> {
    ids.filter(|id| id % 3 == 0).collect()
}

/// A compaction that commits a new snapshot replaces three files, each with
/// its own run. The runs stay registered while the replaced files are retired
/// and not yet forgotten; the pass that forgets the files unregisters and
/// retires the runs; their objects are deleted only once their own retention
/// has passed. Searches stay exact throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_runs_leave_after_their_files_and_their_objects_after_the_retention() {
    let f = Fixture::new(1, true).await;
    // The third append reaches `compaction_trigger_files`; the pass it would
    // schedule is held off so the replaced runs are seen before it.
    f.hold_off_scheduled_compaction(true);
    for round in 0..3 {
        f.insert_without_compaction(round * 20 + 1, round * 20 + 20)
            .await;
    }
    let appended = f.registered_runs().await;
    assert_eq!(appended.len(), 3, "one run per append: {appended:?}");

    f.hold_off_scheduled_compaction(false);
    f.compact_small_files().await;
    let committed = f.registered_runs().await;
    let output: BTreeSet<String> = committed.difference(&appended).cloned().collect();
    assert_eq!(
        (committed.len(), output.len()),
        (4, 1),
        "the compaction registers its output's run and keeps the replaced ones: {committed:?}"
    );
    assert_eq!(f.matching_ids("fizz").await, fizz(1..=60));

    // The replaced files are retired, and the replaced snapshot still names
    // them: their runs stay.
    f.sweep(false).await;
    assert_eq!(f.registered_runs().await, committed);
    assert_eq!(f.run_objects().await, committed);

    // The pass that deletes and forgets them retires their runs.
    f.sweep(true).await;
    assert_eq!(f.registered_runs().await, output);
    let retired = f.retired().await;
    assert!(
        appended.iter().all(|key| retired.contains(key)),
        "the replaced runs are retired: {retired:?}"
    );
    assert_eq!(
        f.run_objects().await,
        committed,
        "a retired run object stays until its own retention has passed"
    );
    assert_eq!(f.matching_ids("fizz").await, fizz(1..=60));

    // Their retention passes.
    f.sweep(true).await;
    assert_eq!(f.run_objects().await, output);
    let retired = f.retired().await;
    assert!(
        appended.iter().all(|key| !retired.contains(key)),
        "the deleted run objects are forgotten: {retired:?}"
    );
    assert_eq!(f.matching_ids("fizz").await, fizz(1..=60));
    assert_eq!(f.matching_ids("buzz").await.len(), 40);
}

/// One insert large enough to write several files gets one run over all of
/// them. A compaction that replaces some of those files and keeps the others
/// keeps the run registered and its object stored, past every retention, and
/// searches stay exact. Retiring a run once one covered file is gone, as the
/// lookup index does, would leave the kept files with no run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_whose_files_are_partly_replaced_stays_registered() {
    let f = Fixture::new(1, true).await;
    let big = 60_000_i64;
    f.run(&format!(
        "INSERT INTO {TABLE} SELECT value AS id, CASE WHEN value % 3 = 0 THEN 'fizz ' ELSE 'buzz ' END || CAST(random() AS VARCHAR) || ' ' || CAST(random() AS VARCHAR) || ' ' || CAST(random() AS VARCHAR) || ' ' || CAST(random() AS VARCHAR) AS body FROM generate_series(1, {big})"
    ))
    .await;
    f.table
        .drain_in_flight_maintenance()
        .await
        .expect("drain after the insert");
    let spanning = f.registered_runs().await;
    let written = f.live_files().await;
    assert!(
        spanning.len() == 1 && written.len() >= 2,
        "precondition: one insert writes several files and one run: runs {spanning:?}, files {written:?}"
    );
    let run_key = spanning.iter().next().expect("one run").clone();

    // Small appends, then a compaction of the small files.
    f.insert(big + 1, big + 20).await;
    f.insert(big + 21, big + 40).await;
    f.compact_small_files().await;
    let live = f.live_files().await;
    let kept: BTreeSet<&String> = written.intersection(&live).collect();
    assert!(
        !kept.is_empty() && kept.len() < written.len(),
        "precondition: the compaction replaced part of the insert's files: written {written:?}, live {live:?}"
    );

    for elapse in [false, true, true] {
        f.sweep(elapse).await;
        assert!(
            f.registered_runs().await.contains(&run_key),
            "the run over files still live stays registered"
        );
    }
    assert!(f.run_objects().await.contains(&run_key));
    assert!(!f.retired().await.contains(&run_key));
    assert_eq!(f.matching_ids("fizz").await, fizz(1..=big + 40));
}

/// A run object that no commit registered, as an aborted compaction or a
/// failed write leaves, is kept while a write holds a file it covers or the
/// file is committed, and retired by the orphan sweep once no file it covers
/// is readable. The retirement sweep then deletes it after the retention.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unregistered_run_is_kept_while_a_file_it_covers_is_readable_and_then_reclaimed() {
    let f = Fixture::new(1, true).await;
    f.table.set_orphan_age_floor(std::time::Duration::ZERO);
    f.insert(1, 20).await;
    let committed = f.live_files().await;
    let committed_file = committed.iter().next().expect("one data file").clone();

    // One over a file a write holds and no commit names yet, one over a
    // committed file, and one over a file nothing names.
    let held = "01b0000000000000000000000000000d_00000.vortex";
    let files = f.table.uncommitted_files();
    files.begin_final_key_write("w-in-flight", "current", None);
    files.note(
        "w-in-flight",
        held,
        8,
        crate::provider::uncommitted_files::WrittenFileRecord::default(),
    );
    let (_, over_held) = f.plant_run(&[held]).await;
    let (_, over_committed) = f.plant_run(&[committed_file.as_str()]).await;
    let (abandoned_record, abandoned) = f
        .plant_run(&["01b0000000000000000000000000000e_00000.vortex"])
        .await;
    // A commit after the uploads, so the store dates them before its head.
    f.insert(21, 40).await;

    let swept = f.table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        swept.retired_full_text_orphans,
        vec![abandoned.clone()],
        "only the run over no readable file is retired: {swept:?}"
    );

    // The write gives its file up: its run is collected too.
    let _ = files.discard_final_key_write("w-in-flight");
    let swept = f.table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(swept.retired_full_text_orphans, vec![over_held.clone()]);
    let retired = f.retired().await;
    assert!(retired.contains(&abandoned) && retired.contains(&over_held));
    assert!(!retired.contains(&over_committed));

    // A retired run key is not registered again, and a registered run's key is
    // not retired: each commit is refused, and the log takes later changes.
    let refused = f
        .catalog
        .register_index_run(&abandoned_record)
        .await
        .expect_err("a retired run is not registered");
    assert!(refused.to_string().contains("is retired"), "{refused}");
    let registered = f
        .registered_runs()
        .await
        .into_iter()
        .next()
        .expect("a registered run");
    let refused = f
        .native()
        .retire_orphans(&f.table_id(), std::slice::from_ref(&registered))
        .await
        .expect_err("a registered run's key is not retired");
    assert!(
        refused.to_string().contains("stays registered"),
        "{refused}"
    );
    f.insert(41, 60).await;
    assert!(f.registered_runs().await.contains(&registered));

    // Deleted after the retention, and forgotten.
    f.sweep(false).await;
    assert!(f.run_objects().await.contains(&abandoned));
    f.sweep(true).await;
    let stored = f.run_objects().await;
    assert!(
        !stored.contains(&abandoned) && !stored.contains(&over_held),
        "the retired orphans are deleted: {stored:?}"
    );
    assert!(stored.contains(&over_committed));
    assert_eq!(f.matching_ids("fizz").await, fizz(1..=60));
}

/// A run registered the way a build that kept no coverage registered it
/// replays after the catalog is read back from storage. A sweep records its
/// coverage from its header; once its file is replaced and forgotten, the run
/// is unregistered and retired like any other. Without the coverage it would
/// never be retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_registered_without_coverage_gets_it_from_its_header_and_is_retired() {
    let mut f = Fixture::new(1, false).await;
    f.insert(1, 20).await;
    let file = f
        .live_files()
        .await
        .into_iter()
        .next()
        .expect("one data file");
    let (record, key) = f.plant_run(&[file.as_str()]).await;
    // `register_index_run` records no coverage: the record an older build wrote.
    f.catalog
        .register_index_run(&record)
        .await
        .expect("register the run as an older build did");
    // The log, read back from storage, replays the old registration.
    f.reopen().await;
    let table_id = f.table_id();
    assert_eq!(f.registered_runs().await, BTreeSet::from([key.clone()]));

    // While its file is live, a sweep records its coverage and keeps the run.
    f.sweep(false).await;
    assert_eq!(
        f.native()
            .full_text_runs_without_coverage(&table_id)
            .await
            .expect("runs without coverage"),
        Vec::new(),
        "the sweep recorded the run's coverage"
    );
    assert_eq!(f.registered_runs().await, BTreeSet::from([key.clone()]));

    // Its file is replaced, then deleted and forgotten: the run is retired.
    let deadline = Instant::now() + std::time::Duration::from_secs(20);
    while !f.table.force_full_compaction().await.expect("compaction") {
        assert!(Instant::now() < deadline, "the compaction never ran");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    f.table
        .drain_in_flight_maintenance()
        .await
        .expect("drain after the compaction");
    assert!(!f.live_files().await.contains(&file));
    f.sweep(false).await;
    assert_eq!(f.registered_runs().await, BTreeSet::from([key.clone()]));
    f.sweep(true).await;
    assert_eq!(f.registered_runs().await, BTreeSet::new());
    assert!(f.retired().await.contains(&key));
    f.sweep(true).await;
    assert!(!f.run_objects().await.contains(&key));
}
