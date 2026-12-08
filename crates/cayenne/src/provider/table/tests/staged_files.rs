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

//! A keyless append staged as data files at their final keys in the table's
//! directory and committed by the table's publisher: its rows appear only at
//! commit, every file of the batch carries the one sequence the commit drew in
//! the snapshot current at the commit, batches are ordered by commit, a batch
//! the store does not hold as declared adds nothing, a compaction or an
//! overwrite between staging and commit neither moves nor loses a batch, and
//! committed rows survive a restart. Expected rows are the rows each test
//! writes.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::provider::{StagedBatch, StagedBatchId, StagedCommit, StagedFile};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// A keyless table in the object-native location of an in-memory store.
struct Fixture {
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    name: &'static str,
    provider: CayenneTableProvider,
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    open_catalog_with(bucket, NativeCatalogConfig::default()).await
}

async fn open_catalog_with(
    bucket: &Arc<dyn ObjectStore>,
    config: NativeCatalogConfig,
) -> ObjectNativeCatalog {
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        config,
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    catalog
}

impl Fixture {
    async fn new(name: &'static str, ctx: &SessionContext) -> Self {
        Self::with_config(name, ctx, VortexConfig::default()).await
    }

    /// A table whose config is `config` with no inlined rows and no background
    /// compaction.
    async fn with_config(name: &'static str, ctx: &SessionContext, config: VortexConfig) -> Self {
        Self::in_bucket(
            name,
            ctx,
            config,
            Arc::new(InMemory::new()),
            NativeCatalogConfig::default(),
        )
        .await
    }

    /// [`Self::with_config`] in `bucket`, its writer's catalog opened with
    /// `catalog`.
    async fn in_bucket(
        name: &'static str,
        ctx: &SessionContext,
        config: VortexConfig,
        bucket: Arc<dyn ObjectStore>,
        catalog: NativeCatalogConfig,
    ) -> Self {
        let catalog = open_catalog_with(&bucket, catalog).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_object_store(Self::store_config(&bucket, &data_url))
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    compaction_background_interval_ms: 3_600_000,
                    ..config
                },
            })
            .await
            .expect("create the object-native table");
        assert!(
            provider.data_in_object_native_location(),
            "precondition: the table is in the object-native location"
        );
        Self {
            bucket,
            data_url,
            name,
            provider,
        }
    }

    fn store_config(bucket: &Arc<dyn ObjectStore>, data_url: &str) -> ObjectStoreConfig {
        ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store: Arc::clone(bucket),
        }
    }

    /// The table as a restarted process opens it: a new catalog read from the
    /// store, and a new provider.
    async fn reopen(&self, ctx: &SessionContext) -> CayenneTableProvider {
        self.provider.quiesce().await;
        CayenneTableProviderBuilder::new(
            Arc::new(open_catalog(&self.bucket).await),
            ctx.runtime_env(),
        )
        .with_object_store(Self::store_config(&self.bucket, &self.data_url))
        .open(self.name)
        .await
        .expect("reopen the table")
    }

    /// The table as another instance that does not write it opens it: a
    /// replica's catalog over the same store, and a new provider.
    async fn open_replica(&self, ctx: &SessionContext) -> CayenneTableProvider {
        self.provider.quiesce().await;
        self.open_replica_beside_the_writer(ctx).await
    }

    /// [`Self::open_replica`] while the writer keeps running its maintenance,
    /// as another instance opens the table in a cluster.
    async fn open_replica_beside_the_writer(&self, ctx: &SessionContext) -> CayenneTableProvider {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&self.bucket),
            ObjectStorePath::from(CATALOG_PREFIX),
            LOCATION,
            NativeCatalogConfig {
                access: Access::Replica,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the replica's catalog");
        catalog.init().await.expect("init the replica's catalog");
        let replica = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_object_store(Self::store_config(&self.bucket, &self.data_url))
            .open(self.name)
            .await
            .expect("open the replica's table");
        assert!(
            replica.serves_from_writer(),
            "precondition: the replica does not write the table"
        );
        replica
    }

    async fn stage(&self, ids: &[i64]) -> StagedBatch {
        stage_on(&self.provider, ids).await
    }

    /// The object key of the staged `file`: directly under the table's
    /// directory, `<data path>/<table id>/<name>`, whatever snapshot is
    /// current, as a table in the object-native location keeps every
    /// snapshot's files.
    fn file_key(&self, file: &StagedFile) -> ObjectStorePath {
        let data_path = url::Url::parse(&self.data_url)
            .expect("data url")
            .path()
            .trim_matches('/')
            .to_string();
        ObjectStorePath::from(format!(
            "{data_path}/{}/{}",
            self.provider.table_id(),
            file.name
        ))
    }

    /// The size of each of `batch`'s files in the store, by name, `None` for
    /// one the store does not hold.
    async fn stored_sizes(&self, batch: &StagedBatch) -> Vec<(String, Option<u64>)> {
        let mut sizes = Vec::with_capacity(batch.files.len());
        for file in &batch.files {
            let size = match self.bucket.head(&self.file_key(file)).await {
                Ok(meta) => Some(meta.size),
                Err(object_store::Error::NotFound { .. }) => None,
                Err(error) => panic!("head a staged file: {error}"),
            };
            sizes.push((file.name.clone(), size));
        }
        sizes.sort();
        sizes
    }

    /// The `(name, min_sequence, max_sequence)` of each of `files` the current
    /// snapshot's manifest names, sorted by name.
    async fn manifest_rows(&self, files: &[String]) -> Vec<(String, i64, i64)> {
        let mut rows: Vec<(String, i64, i64)> = self
            .provider
            .catalog()
            .get_snapshot_files(
                self.provider.table_id(),
                &self.provider.get_current_snapshot_id(),
            )
            .await
            .expect("read the manifest")
            .into_iter()
            .filter(|file| files.contains(&file.file_path))
            .map(|file| (file.file_path, file.min_sequence, file.max_sequence))
            .collect();
        rows.sort();
        rows
    }

    /// Commit `batch` and return the one sequence its files were tagged with,
    /// checking it is above every sequence drawn before the commit.
    async fn commit(&self, batch: StagedBatch) -> i64 {
        let rows = batch.rows;
        let declared = names(&batch);
        let before = self.provider.sequence_high_water().await;
        assert_eq!(
            self.provider
                .commit_staged_files(batch)
                .await
                .expect("commit the batch"),
            StagedCommit::Committed { rows },
            "the commit reports the batch's rows"
        );
        let after = self.provider.sequence_high_water().await;
        let manifest = self.manifest_rows(&declared).await;
        let sequence = manifest.first().map_or(-1, |(_, min, _)| *min);
        assert_eq!(
            manifest,
            declared
                .iter()
                .map(|name| (name.clone(), sequence, sequence))
                .collect::<Vec<_>>(),
            "the manifest names every declared file at one [sequence, sequence]"
        );
        assert!(
            before < sequence && sequence <= after,
            "the sequence {sequence} was drawn by the commit (high water {before} -> {after})"
        );
        sequence
    }
}

/// Stage rows `(id, id * 10)` for `ids` on `provider`, as the first batch of
/// a slice of its own.
async fn stage_on(provider: &CayenneTableProvider, ids: &[i64]) -> StagedBatch {
    static NEXT_SLICE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let slice = format!(
        "own-{}",
        NEXT_SLICE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    stage_as(provider, ids, &slice, 1).await
}

/// Stage rows `(id, id * 10)` for `ids` on `provider` as batch `number` of
/// `slice`.
async fn stage_as(
    provider: &CayenneTableProvider,
    ids: &[i64],
    slice: &str,
    number: u64,
) -> StagedBatch {
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let batch = id_value_batch(schema(), ids, &values);
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![Ok(batch)]),
    ));
    provider
        .stage_append_files(
            stream,
            1,
            StagedBatchId {
                slice: slice.to_string(),
                number,
            },
        )
        .await
        .expect("stage the batch")
}

fn rows_of(ids: impl IntoIterator<Item = i64>) -> Vec<(i64, i64)> {
    let mut rows: Vec<(i64, i64)> = ids.into_iter().map(|id| (id, id * 10)).collect();
    rows.sort_unstable();
    rows
}

fn names(batch: &StagedBatch) -> Vec<String> {
    let mut names: Vec<String> = batch.files.iter().map(|file| file.name.clone()).collect();
    names.sort();
    names
}

/// A staged batch is invisible until it commits; then its rows join the
/// table's, every file it declared is in the current snapshot's manifest at
/// the one sequence the commit drew, and a restart reads the same rows. A
/// delete then reaches the committed rows like any others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_batch_is_one_sequence_and_survives_a_restart() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_commit", &ctx).await;
    let name = fixture.name;
    insert_batch(
        &fixture.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;

    let staged_ids: Vec<i64> = (100..120).collect();
    let batch = fixture.stage(&staged_ids).await;
    assert_eq!(batch.rows, 20, "the batch holds the rows staged");
    assert!(!batch.files.is_empty(), "the batch declares its files");
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        rows_of([1, 2, 3]),
        "a staged batch is not visible before it commits"
    );

    fixture.commit(batch).await;
    let expected = rows_of([1, 2, 3].into_iter().chain(staged_ids.iter().copied()));
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected,
        "the committed batch's rows join the table's"
    );

    let restart_ctx = SessionContext::new();
    let reopened = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected,
        "a restart reads the same rows"
    );

    let delete = reopened
        .delete_from(
            &restart_ctx.state(),
            vec![
                col("id")
                    .gt_eq(lit_i64(100))
                    .and(col("id").lt(lit_i64(105))),
            ],
        )
        .await
        .expect("delete plan");
    collect(delete, restart_ctx.task_ctx())
        .await
        .expect("execute the delete");
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        rows_of([1, 2, 3].into_iter().chain(105..120)),
        "a delete reaches the committed batch's rows"
    );
}

/// Two batches staged A then B and committed B then A take their sequences in
/// commit order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_take_sequences_in_commit_order() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_commit_order", &ctx).await;
    let first_staged = fixture.stage(&[1, 2]).await;
    let second_staged = fixture.stage(&[3, 4, 5]).await;

    let second_sequence = fixture.commit(second_staged).await;
    let first_sequence = fixture.commit(first_staged).await;
    assert!(
        second_sequence < first_sequence,
        "the batch committed first has the lower sequence: {second_sequence} vs {first_sequence}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(1..=5)
    );
}

/// A batch the store no longer holds as declared, a file gone or a file of
/// another size, is refused and adds no row; the table then still commits a
/// complete batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incomplete_batch_is_refused_and_adds_no_rows() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_incomplete", &ctx).await;
    insert_batch(&fixture.provider, id_value_batch(schema(), &[1], &[10])).await;

    let swept = fixture.stage(&[10, 11, 12]).await;
    let file = swept.files.first().expect("the batch has a file").clone();
    fixture
        .bucket
        .delete(&fixture.file_key(&file))
        .await
        .expect("sweep a file of the batch");
    let error = fixture
        .provider
        .commit_staged_files(swept)
        .await
        .expect_err("a batch missing a file is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 3, reason, .. } if reason.contains("not in storage")),
        "refused as incomplete, got: {error}"
    );

    let resized = fixture.stage(&[20, 21]).await;
    let file = resized.files.first().expect("the batch has a file").clone();
    let key = fixture.file_key(&file);
    fixture
        .bucket
        .put(&key, bytes::Bytes::from_static(b"short").into())
        .await
        .expect("replace a file of the batch with one of another size");
    let error = fixture
        .provider
        .commit_staged_files(resized)
        .await
        .expect_err("a batch with a file of another size is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("is 5 bytes in storage")),
        "refused as not matching its declaration, got: {error}"
    );
    assert!(
        matches!(
            fixture.bucket.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "a refused batch's files are deleted"
    );

    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([1]),
        "a refused batch adds no rows"
    );
    let complete = fixture.stage(&[30]).await;
    fixture.commit(complete).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([1, 30])
    );
}

/// What replaces the table's current snapshot between a batch's staging and
/// its commit.
#[derive(Clone, Copy, Debug)]
enum Replacement {
    /// The small-file pass merges the table's raw appends.
    SmallFileCompaction,
    /// A full compaction rewrites the table.
    FullCompaction,
    /// An `INSERT OVERWRITE` replaces the table's rows with `(7, 70)`.
    Overwrite,
}

/// A batch staged on the writer and one staged on a replica and sent encoded,
/// both before `replacement` replaces the current snapshot, commit after it:
/// their files stay at the same keys directly under the table's directory,
/// the commit names them in the snapshot current then at the sequence it
/// draws, the rows are the replacement's plus the batches', and a restart
/// and the orphan sweep keep them (the sweep retires a batch staged beside
/// them and dropped uncommitted).
async fn a_batch_commits_into_the_snapshot_current_at_commit(
    name: &'static str,
    replacement: Replacement,
) {
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        name,
        &ctx,
        VortexConfig {
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;

    let staged_in = provider.get_current_snapshot_id();
    let own = fixture.stage(&[100, 101, 102]).await;
    let sent = stage_on(&replica, &[200, 201]).await;
    let (own_names, sent_names) = (names(&own), names(&sent));
    let own_sizes: Vec<(String, Option<u64>)> = own_names
        .iter()
        .map(|name| {
            let file = own
                .files
                .iter()
                .find(|file| &file.name == name)
                .expect("declared");
            (name.clone(), Some(file.size))
        })
        .collect();
    let sent_sizes: Vec<(String, Option<u64>)> = sent_names
        .iter()
        .map(|name| {
            let file = sent
                .files
                .iter()
                .find(|file| &file.name == name)
                .expect("declared");
            (name.clone(), Some(file.size))
        })
        .collect();
    assert_eq!(
        fixture.stored_sizes(&own).await,
        own_sizes,
        "the writer's batch is stored at <data>/<table id>/<name>, at its declared sizes"
    );
    assert_eq!(
        fixture.stored_sizes(&sent).await,
        sent_sizes,
        "the replica's batch is stored at <data>/<table id>/<name>, at its declared sizes"
    );
    let sent = sent.encode();
    // Never committed: the orphan sweep's control.
    let dropped_names = names(&fixture.stage(&[900, 901]).await);

    let mut expected_ids: Vec<i64> = match replacement {
        Replacement::SmallFileCompaction => {
            for id in [2, 3, 4] {
                insert_batch(provider, id_value_batch(schema(), &[id], &[id * 10])).await;
            }
            provider
                .flush_pending_maintenance()
                .await
                .expect("drain the writes' maintenance");
            drop(provider.compaction_lock.write().await);
            provider
                .compact_current_snapshot_small_files()
                .await
                .expect("compact the small files");
            assert_eq!(
                current_ranges(provider).await.len(),
                1,
                "precondition: the small-file pass merged the raw appends into one file"
            );
            vec![1, 2, 3, 4]
        }
        Replacement::FullCompaction => {
            insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
            assert!(
                provider
                    .force_full_compaction()
                    .await
                    .expect("compact the table"),
                "precondition: the full compaction committed"
            );
            vec![1, 2]
        }
        Replacement::Overwrite => {
            let source = MemorySourceConfig::try_new_exec(
                &[vec![id_value_batch(schema(), &[7], &[70])]],
                schema(),
                None,
            )
            .expect("overwrite source");
            let plan = provider
                .insert_into(&ctx.state(), source, InsertOp::Overwrite)
                .await
                .expect("overwrite plan");
            collect(plan, ctx.task_ctx()).await.expect("overwrite");
            vec![7]
        }
    };
    let replaced_by = provider.get_current_snapshot_id();
    assert_ne!(
        replaced_by, staged_in,
        "precondition: {replacement:?} replaced the snapshot the batches were staged in"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(expected_ids.iter().copied()),
        "precondition: the staged batches are not visible before they commit"
    );
    assert_eq!(
        fixture.stored_sizes(&own).await,
        own_sizes,
        "{replacement:?} leaves the writer's batch at the same keys"
    );

    let own_sequence = fixture.commit(own).await;
    let sent = StagedBatch::decode(&sent).expect("decode the replica's batch");
    assert_eq!(
        fixture.stored_sizes(&sent).await,
        sent_sizes,
        "{replacement:?} leaves the replica's batch at the same keys"
    );
    let sent_sequence = fixture.commit(sent).await;
    assert!(
        own_sequence < sent_sequence,
        "the batches take their commit order"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        replaced_by,
        "the commits name the files in the snapshot current at the commit"
    );
    expected_ids.extend([100, 101, 102, 200, 201]);
    let expected = rows_of(expected_ids.iter().copied());
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "after {replacement:?}, the committed batches' rows join the table's"
    );
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        expected,
        "the replica reads them too"
    );

    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, name).await,
        expected,
        "a restart reads the same rows"
    );
    restarted.wait_for_orphan_sweep().await;
    restarted.set_orphan_age_floor(std::time::Duration::ZERO);
    let sweep = restarted
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    let mut retired: Vec<String> = sweep
        .retired
        .iter()
        .filter(|key| {
            own_names.contains(key) || sent_names.contains(key) || dropped_names.contains(key)
        })
        .cloned()
        .collect();
    retired.sort();
    assert_eq!(
        retired, dropped_names,
        "the orphan sweep retires the files of the batch never committed, and keeps the committed batches'"
    );
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, name).await,
        expected,
        "the sweep keeps the rows"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_commits_after_a_small_file_compaction() {
    a_batch_commits_into_the_snapshot_current_at_commit(
        "staged_after_small_files",
        Replacement::SmallFileCompaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_commits_after_a_full_compaction() {
    a_batch_commits_into_the_snapshot_current_at_commit(
        "staged_after_full_compaction",
        Replacement::FullCompaction,
    )
    .await;
}

/// The batches commit after the overwrite, so they are appends to its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_commits_after_an_overwrite() {
    a_batch_commits_into_the_snapshot_current_at_commit(
        "staged_after_overwrite",
        Replacement::Overwrite,
    )
    .await;
}

/// A table with a primary key checks every append against its rows, so it
/// refuses to stage one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_table_refuses_to_stage() {
    let ctx = SessionContext::new();
    let (provider, _catalog, _store) = create_object_native_upsert_table(
        "staged_keyed",
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![Ok(id_value_batch(schema(), &[1], &[10]))]),
    ));
    let error = provider
        .stage_append_files(
            stream,
            1,
            StagedBatchId {
                slice: "keyed".to_string(),
                number: 1,
            },
        )
        .await
        .expect_err("a keyed table refuses to stage");
    assert!(
        matches!(&error, Error::StagedAppendUnsupported { reason, .. } if reason.contains("primary key")),
        "got: {error}"
    );
}

/// A replica stages a batch into the writer's current snapshot directory and
/// the writer commits it: both then read the batch's rows. The replica may
/// only create new data objects: it cannot delete a data file or overwrite
/// one, and a batch it staged that lost a file is refused by the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_stages_and_the_writer_commits() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_on_replica", &ctx).await;
    let name = fixture.name;
    insert_batch(
        &fixture.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;

    let staged_ids: Vec<i64> = (100..110).collect();
    let batch = stage_on(&replica, &staged_ids).await;
    assert_eq!(batch.rows, 10, "the replica's batch holds the rows staged");

    // The replica creates new objects only.
    let replica_store = Arc::clone(&replica.require_object_store().expect("a store").store);
    let file = batch.files.first().expect("the batch has a file").clone();
    let key = fixture.file_key(&file);
    let stored = fixture
        .bucket
        .get(&key)
        .await
        .expect("the staged file")
        .bytes()
        .await
        .expect("its bytes");
    assert_eq!(
        stored.len() as u64,
        file.size,
        "the staged file is stored whole"
    );
    let overwrite = replica_store
        .put(&key, bytes::Bytes::from_static(b"short").into())
        .await
        .expect_err("the replica cannot overwrite a data file");
    assert!(
        matches!(overwrite, object_store::Error::AlreadyExists { .. }),
        "an overwrite is refused as the file exists, got: {overwrite}"
    );
    let delete = replica_store
        .delete(&key)
        .await
        .expect_err("the replica cannot delete a data file");
    assert!(
        delete
            .to_string()
            .contains("so this instance stopped the write"),
        "a delete is refused as the replica does not write the table, got: {delete}"
    );
    assert_eq!(
        fixture
            .bucket
            .get(&key)
            .await
            .expect("the staged file")
            .bytes()
            .await
            .expect("its bytes"),
        stored,
        "the file is unchanged"
    );

    fixture.commit(batch).await;
    let expected = rows_of([1, 2, 3].into_iter().chain(staged_ids.iter().copied()));
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected,
        "the writer reads the batch the replica staged"
    );
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        expected,
        "the replica reads the batch it staged once the writer commits it"
    );

    // A replica-staged batch that lost a file before the commit adds nothing.
    let swept = stage_on(&replica, &[200, 201]).await;
    let file = swept.files.first().expect("the batch has a file").clone();
    fixture
        .bucket
        .delete(&fixture.file_key(&file))
        .await
        .expect("sweep a file of the batch");
    let error = fixture
        .provider
        .commit_staged_files(swept)
        .await
        .expect_err("a replica-staged batch missing a file is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("not in storage")),
        "refused as incomplete, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected,
        "a refused batch adds no rows"
    );
}

/// The `(min_sequence, max_sequence)` of every file the current snapshot's
/// manifest names, sorted.
async fn current_ranges(provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let mut ranges: Vec<(i64, i64)> = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("read the manifest")
        .into_iter()
        .map(|file| (file.min_sequence, file.max_sequence))
        .collect();
    ranges.sort_unstable();
    ranges
}

/// A committed batch's files are tagged `[s, s]` in the current snapshot, not
/// the `[0, current]` a raw append gets. A small-file compaction over raw and
/// staged files, deletes before and after a batch commits, a full compaction
/// and a bake then keep exactly the rows the deletes leave, also after a
/// restart; each compaction's files carry a range covering every sequence it
/// rewrote. The bake does not run on a keyless table: its deletes are
/// positional.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_and_bake_keep_committed_batches() {
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        "staged_compaction",
        &ctx,
        VortexConfig {
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let name = fixture.name;
    let provider = &fixture.provider;
    let delete = |from: i64, to: i64| {
        let provider = provider.clone_for_write();
        let state = ctx.state();
        let task = ctx.task_ctx();
        async move {
            let plan = provider
                .delete_from(
                    &state,
                    vec![
                        col("id")
                            .gt_eq(lit_i64(from))
                            .and(col("id").lt(lit_i64(to))),
                    ],
                )
                .await
                .expect("delete plan");
            collect(plan, task).await.expect("execute the delete");
        }
    };

    // Small files: two raw appends and four committed batches.
    insert_batch(
        provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    let mut sequences = Vec::new();
    for first in [100_i64, 200, 300, 400] {
        let ids: Vec<i64> = (first..first + 10).collect();
        let batch = fixture.stage(&ids).await;
        sequences.push(fixture.commit(batch).await);
    }
    insert_batch(provider, id_value_batch(schema(), &[4], &[40])).await;
    let mut expected_ids: Vec<i64> = [1, 2, 3, 4]
        .into_iter()
        .chain((1..=4).flat_map(|k| k * 100..k * 100 + 10))
        .collect();
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(expected_ids.iter().copied())
    );
    let before_small = provider.get_current_snapshot_id();
    assert_eq!(
        current_ranges(provider).await,
        [(0, 0), (0, 0)]
            .into_iter()
            .chain(sequences.iter().map(|sequence| (*sequence, *sequence)))
            .collect::<Vec<_>>(),
        "each batch's file is tagged with its own sequence; a raw append's with 0"
    );
    // The small files reach the count trigger: the writes' maintenance runs
    // the small-file pass, and an explicit pass covers a debounced one.
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    drop(provider.compaction_lock.write().await);
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("compact the small files");
    assert_ne!(
        provider.get_current_snapshot_id(),
        before_small,
        "precondition: a small-file compaction committed"
    );
    assert_eq!(
        current_ranges(provider).await,
        vec![(0, sequences[3])],
        "the compaction's one file carries the range of everything it merged"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(expected_ids.iter().copied()),
        "a small-file compaction keeps the rows"
    );

    // Deletes before and after a batch commits, then a full compaction.
    let staged_ids: Vec<i64> = (500..510).collect();
    let batch = fixture.stage(&staged_ids).await;
    // Committed after the batch staged and before it commits: does not reach
    // its rows, which are not in the table yet.
    delete(2, 3).await;
    delete(500, 510).await;
    let sequence = fixture.commit(batch).await;
    // Committed after the batch: reaches its rows.
    delete(500, 503).await;
    delete(100, 102).await;
    expected_ids.retain(|id| *id != 2 && !(100..102).contains(id));
    expected_ids.extend(503..510);
    let expected = rows_of(expected_ids.iter().copied());
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "the deletes leave the rows they do not match"
    );
    assert!(
        provider
            .force_full_compaction()
            .await
            .expect("compact the table"),
        "precondition: the full compaction committed"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "a full compaction keeps the rows"
    );
    let ranges = current_ranges(provider).await;
    assert!(!ranges.is_empty(), "the compacted snapshot names its files");
    assert!(
        ranges
            .iter()
            .all(|(min, max)| *min <= sequences[0] && sequence <= *max),
        "every compacted file's range covers the batches' sequences {sequences:?} and {sequence}: {ranges:?}"
    );

    assert!(
        provider.pk_deletion_strategy.is_position_based(),
        "precondition: a keyless table deletes by position"
    );
    assert!(
        !provider
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "the bake declines a table that deletes by position"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "the bake keeps the rows"
    );

    let restart_ctx = SessionContext::new();
    let reopened = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected,
        "a restart reads the same rows"
    );
}

/// What `provider`'s process holds as uncommitted files, by
/// `(directory, name)`.
fn held(provider: &CayenneTableProvider) -> std::collections::HashSet<(String, String)> {
    provider.uncommitted_files().held()
}

/// `(skipped, kept_in_flight, kept_young)` of an orphan sweep of `provider`
/// at its default age floor, once no background deletion of the table's
/// files (a write's maintenance) holds the sweep off; polls for 10 s at most.
async fn sweep_counts(provider: &CayenneTableProvider) -> (Option<&'static str>, usize, usize) {
    const BUSY: &str = "another sweep is deleting the table's files";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let sweep = provider
            .sweep_orphan_files_now()
            .await
            .expect("run the orphan sweep");
        if sweep.skipped != Some(BUSY) || std::time::Instant::now() >= deadline {
            return (sweep.skipped, sweep.kept_in_flight, sweep.kept_young);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// The stager holds the files of a batch it staged, which keeps them from
/// its orphan sweep, only until it hands the batch off: once the writer
/// commits it, once it is dropped uncommitted, and once it is encoded for the
/// publisher. A dropped or encoded batch's files are then judged by age alone:
/// on the writer staging its own batches, and on a restarted writer for the
/// batches a replica handed off (a replica's own sweep does not run, as it
/// cannot retire).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_off_batch_leaves_nothing_held_on_the_stager() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_hand_off", &ctx).await;
    let writer = &fixture.provider;
    insert_batch(writer, id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30])).await;
    let none = std::collections::HashSet::new();
    writer.wait_for_orphan_sweep().await;
    assert_eq!(
        sweep_counts(writer).await,
        (None, 0, 0),
        "precondition: the writer's sweep runs and finds nothing unnamed"
    );

    // The writer's own batches.
    let own = fixture.stage(&[400, 401, 402]).await;
    let own_files = own.files.len();
    assert!(own_files > 0, "the batch declares its files");
    assert_eq!(
        held(writer).len(),
        own_files,
        "the stager holds its batch's files"
    );
    assert_eq!(
        sweep_counts(writer).await,
        (None, own_files, 0),
        "the sweep keeps the files of a batch its process holds"
    );
    drop(own);
    assert_eq!(held(writer), none, "a dropped batch leaves nothing held");
    assert_eq!(
        sweep_counts(writer).await,
        (None, 0, own_files),
        "the sweep sees a dropped batch's files, kept only as younger than the floor"
    );
    let own_sent = fixture.stage(&[500, 501]).await;
    let own_sent_files = own_sent.files.len();
    let _bytes = own_sent.encode();
    assert_eq!(held(writer), none, "an encoded batch leaves nothing held");
    assert_eq!(
        sweep_counts(writer).await,
        (None, 0, own_files + own_sent_files),
        "the sweep sees an encoded batch's files, kept only as younger than the floor"
    );

    // A replica's batch: held on the replica until the writer commits it, or
    // until it is dropped or encoded.
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let batch = stage_on(&replica, &(100..110).collect::<Vec<_>>()).await;
    let staged: std::collections::HashSet<(String, String)> = batch
        .files
        .iter()
        .map(|file| (replica.get_current_snapshot_id(), file.name.clone()))
        .collect();
    assert!(!staged.is_empty(), "the batch declares its files");
    assert_eq!(
        held(&replica),
        staged,
        "the replica holds the files of the batch it staged"
    );
    fixture.commit(batch).await;
    assert_eq!(
        held(&replica),
        none,
        "the replica holds nothing once the writer commits its batch"
    );
    assert_eq!(
        held(writer),
        none,
        "the writer holds nothing once its commit ends"
    );
    let dropped = stage_on(&replica, &[200, 201]).await;
    let dropped_files = dropped.files.len();
    assert!(!held(&replica).is_empty(), "precondition: held");
    drop(dropped);
    assert_eq!(
        held(&replica),
        none,
        "a batch dropped uncommitted leaves nothing held on the replica"
    );
    let sent = stage_on(&replica, &[300, 301]).await;
    let sent_files = sent.files.len();
    assert!(!held(&replica).is_empty(), "precondition: held");
    let _bytes = sent.encode();
    assert_eq!(
        held(&replica),
        none,
        "a batch encoded for the publisher leaves nothing held on the replica"
    );
    assert_eq!(
        sweep_counts(&replica).await,
        (Some("the table's retired snapshots are not settled"), 0, 0),
        "a replica's sweep does not run"
    );

    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    restarted.wait_for_orphan_sweep().await;
    assert_eq!(
        sweep_counts(&restarted).await,
        (
            None,
            0,
            own_files + own_sent_files + dropped_files + sent_files
        ),
        "a restarted writer's sweep sees every batch never committed, kept only as young"
    );
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, fixture.name).await,
        rows_of([1, 2, 3].into_iter().chain(100..110)),
        "only the committed batch's rows are the table's"
    );
}

/// `provider`'s persisted table statistics, once its writes' maintenance has
/// run: `(rows, rows exact, each column's statistics, the id column's NDV)`.
async fn table_statistics(
    provider: &CayenneTableProvider,
) -> (i64, bool, Vec<ColumnStatistics>, Option<u64>) {
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the writes' statistics");
    let stats = provider
        .catalog()
        .get_table_statistics(provider.table_id())
        .await
        .expect("read the table statistics")
        .expect("the table has statistics");
    let footer = crate::stats::deserialize_file_statistics(&stats.statistics_blob, &schema())
        .expect("decode the statistics");
    let columns =
        crate::stats::file_statistics_to_df(&footer, &schema(), stats.num_rows).column_statistics;
    let ndv = stats
        .ndv_sketches
        .as_deref()
        .and_then(crate::hll::NdvSketches::deserialize)
        .and_then(|sketches| sketches.estimate(0));
    (stats.num_rows, stats.num_rows_exact, columns, ndv)
}

/// Each column's `(min, max, null count)` of `columns`.
fn bounds(
    columns: &[ColumnStatistics],
) -> Vec<(Option<ScalarValue>, Option<ScalarValue>, Option<usize>)> {
    columns
        .iter()
        .map(|column| {
            (
                column.min_value.get_value().cloned(),
                column.max_value.get_value().cloned(),
                column.null_count.get_value().copied(),
            )
        })
        .collect()
}

/// A batch a replica staged and encoded is decoded by the writer as it was
/// declared and commits there: both read its rows, and the table's
/// statistics, rebuilt from the files' recorded statistics, are those a local
/// insert of the same rows records (count, bounds, NDV), as the table's first
/// write and with a later write merged in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_encoded_batch_commits_on_the_writer_with_its_statistics() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_wire", &ctx).await;
    let name = fixture.name;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let staged_ids: Vec<i64> = (100..110).collect();
    let batch = stage_on(&replica, &staged_ids).await;
    assert!(
        batch.files.iter().all(|file| file.statistics.is_some()),
        "precondition: every staged file carries its recorded statistics"
    );
    assert!(
        batch.ndv_sketches.is_some(),
        "precondition: the batch carries its NDV sketches"
    );
    let declared = (
        batch.id.clone(),
        batch.write_key.clone(),
        batch.files.clone(),
        batch.rows,
        batch.ndv_sketches.clone(),
    );

    let bytes = batch.encode();
    // A record that also names the snapshot the batch was staged into (tag 2,
    // a string), as an earlier format 1 record did, decodes to the same batch.
    let mut naming_its_snapshot = bytes.clone();
    naming_its_snapshot.extend_from_slice(&[0x12, 3, b'a', b'b', b'c']);
    let legacy = StagedBatch::decode(&naming_its_snapshot).expect("decode the batch");
    assert_eq!(
        (
            legacy.id.clone(),
            legacy.write_key.clone(),
            legacy.files.clone(),
            legacy.rows,
            legacy.ndv_sketches.clone(),
        ),
        declared,
        "a record naming the snapshot it was staged into decodes to the batch declared"
    );
    let decoded = StagedBatch::decode(&bytes).expect("decode the batch");
    assert_eq!(
        (
            decoded.id.clone(),
            decoded.write_key.clone(),
            decoded.files.clone(),
            decoded.rows,
            decoded.ndv_sketches.clone(),
        ),
        declared,
        "the decoded batch is the batch declared"
    );
    fixture.commit(decoded).await;
    let expected = rows_of(staged_ids.iter().copied());
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected,
        "the writer reads the decoded batch's rows"
    );
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        expected,
        "the replica reads them too"
    );

    // Oracle: the same rows inserted locally into a table of its own.
    let local = Fixture::new("staged_wire_oracle", &ctx).await;
    let values: Vec<i64> = staged_ids.iter().map(|id| id * 10).collect();
    insert_batch(
        &local.provider,
        id_value_batch(schema(), &staged_ids, &values),
    )
    .await;
    let int = |value: i64| Some(ScalarValue::Int64(Some(value)));
    let committed = table_statistics(&fixture.provider).await;
    assert_eq!(
        (committed.0, committed.1, bounds(&committed.2)),
        (
            10,
            true,
            vec![
                (int(100), int(109), Some(0)),
                (int(1000), int(1090), Some(0))
            ]
        ),
        "the table's count and bounds are the committed batch's"
    );
    assert_eq!(
        committed,
        table_statistics(&local.provider).await,
        "the table's statistics are those a local insert of the same rows records"
    );

    for provider in [&fixture.provider, &local.provider] {
        insert_batch(
            provider,
            id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
        )
        .await;
    }
    let merged = table_statistics(&fixture.provider).await;
    assert_eq!(
        (merged.0, merged.1, bounds(&merged.2)),
        (
            13,
            true,
            vec![(int(1), int(109), Some(0)), (int(10), int(1090), Some(0))]
        ),
        "a later write merges into the committed batch's statistics"
    );
    assert_eq!(
        merged,
        table_statistics(&local.provider).await,
        "and the table's statistics are still those of the local inserts"
    );
}

/// A decoded batch whose files lack their recorded statistics, or carry them
/// for another schema, is refused and adds no row; bytes that are not a batch
/// do not decode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_without_usable_statistics_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_wire_refused", &ctx).await;
    insert_batch(&fixture.provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;

    let mut stripped =
        StagedBatch::decode(&stage_on(&replica, &[10, 11]).await.encode()).expect("decode");
    for file in &mut stripped.files {
        file.statistics = None;
    }
    let error = fixture
        .provider
        .commit_staged_files(stripped)
        .await
        .expect_err("a batch without statistics is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("carries no statistics")),
        "refused for its missing statistics, got: {error}"
    );

    let mut foreign =
        StagedBatch::decode(&stage_on(&replica, &[20, 21, 22]).await.encode()).expect("decode");
    for file in &mut foreign.files {
        if let Some(statistics) = file.statistics.as_mut() {
            statistics.schema = statistics.schema.wrapping_add(1);
        }
    }
    let error = fixture
        .provider
        .commit_staged_files(foreign)
        .await
        .expect_err("a batch with statistics for another schema is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 3, reason, .. } if reason.contains("not for the dataset's current schema")),
        "refused for its statistics' schema, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([1]),
        "a refused batch adds no rows"
    );

    let error = StagedBatch::decode(b"not a batch").expect_err("garbage does not decode");
    assert!(
        matches!(&error, Error::StagedBatchUndecodable { reason } if reason.contains("not an encoded batch")),
        "got: {error}"
    );
}

/// The positions `provider`'s dataset log holds for its stager slices:
/// `(slice, number of the slice's last committed batch)`, by slice. They are
/// kept as `AdvanceSourcePosition` counters under
/// `spice_sys_staged_batches/<dataset>`.
async fn slice_positions(provider: &CayenneTableProvider) -> Vec<(String, i64)> {
    let mut positions = provider
        .catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog")
        .sidecar_counters(&format!(
            "spice_sys_staged_batches/{}",
            provider.table_name()
        ))
        .await
        .expect("read the slices' positions");
    positions.sort();
    positions
}

fn slice_position(slice: &str, number: i64) -> (String, i64) {
    (slice.to_string(), number)
}

/// Commit the batch encoded as `bytes` on `provider`.
async fn commit_encoded(provider: &CayenneTableProvider, bytes: &[u8]) -> Result<StagedCommit> {
    provider
        .commit_staged_files(StagedBatch::decode(bytes).expect("decode the batch"))
        .await
}

/// Each slice's batches commit once, in order: a batch whose predecessor has
/// not committed is refused and its files are kept for its resend, a resent
/// batch that already committed adds nothing and deletes nothing, slices
/// advance independently, and a batch without a slice or numbered 0 is
/// refused. The rows are exactly the committed batches' rows, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_slice_commits_its_batches_once_in_order() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_exactly_once", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;

    let a1 = stage_as(provider, &[10, 11], "a", 1).await;
    let a2 = stage_as(provider, &[12], "a", 2).await;
    let a3 = stage_as(provider, &[13], "a", 3).await;
    let b1 = stage_as(provider, &[20], "b", 1).await;
    let b2 = stage_as(provider, &[21], "b", 2).await;
    let a2_sizes = fixture.stored_sizes(&a2).await;
    let a1_sizes = fixture.stored_sizes(&a1).await;
    let [a1, a2, a3, b1, b2] = [a1, a2, a3, b1, b2].map(StagedBatch::encode);

    let error = commit_encoded(provider, &a2)
        .await
        .expect_err("a batch before its predecessor is refused");
    assert!(
        matches!(&error, Error::StagedBatchOutOfOrder { slice, number: 2, position: 0, .. } if slice == "a"),
        "refused as out of order, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1]),
        "an out-of-order batch adds no rows"
    );
    let a2_batch = StagedBatch::decode(&a2).expect("decode");
    assert_eq!(
        fixture.stored_sizes(&a2_batch).await,
        a2_sizes,
        "an out-of-order batch's files are kept for its resend"
    );

    assert_eq!(
        commit_encoded(provider, &a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let error = commit_encoded(provider, &a3)
        .await
        .expect_err("a batch past a gap is refused");
    assert!(
        matches!(&error, Error::StagedBatchOutOfOrder { slice, number: 3, position: 1, .. } if slice == "a"),
        "refused as out of order, got: {error}"
    );
    assert_eq!(
        commit_encoded(provider, &b1).await.expect("commit b1"),
        StagedCommit::Committed { rows: 1 },
        "another slice's first batch commits whatever slice a's position"
    );
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("commit a2"),
        StagedCommit::Committed { rows: 1 },
        "the refused batch commits once its predecessor has"
    );
    assert_eq!(
        commit_encoded(provider, &a3).await.expect("commit a3"),
        StagedCommit::Committed { rows: 1 }
    );
    let committed = rows_of([1, 10, 11, 12, 13, 20]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        committed
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 3), slice_position("b", 1)]
    );

    for (resent, position) in [(&a1, 3), (&a2, 3), (&a3, 3), (&b1, 1)] {
        assert_eq!(
            commit_encoded(provider, resent)
                .await
                .expect("resend a committed batch"),
            StagedCommit::AlreadyCommitted { position },
            "a resent batch is already committed"
        );
    }
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        committed,
        "resent batches add no rows"
    );
    assert_eq!(
        fixture
            .stored_sizes(&StagedBatch::decode(&a1).expect("decode"))
            .await,
        a1_sizes,
        "a resent batch deletes none of the committed files it names"
    );
    assert_eq!(
        commit_encoded(provider, &b2).await.expect("commit b2"),
        StagedCommit::Committed { rows: 1 }
    );
    // A batch that declares no rows and no files records its position alone.
    let mut empty = StagedBatch::decode(&stage_as(provider, &[], "b", 3).await.encode())
        .expect("decode the batch");
    assert_eq!(empty.rows, 0, "precondition: no rows");
    empty.files.clear();
    assert_eq!(
        provider
            .commit_staged_files(empty)
            .await
            .expect("commit an empty batch"),
        StagedCommit::Committed { rows: 0 },
        "a batch of no rows commits its position, so the slice's next batch is not refused"
    );

    for (slice, number, reason) in [
        ("", 1, "names no slice"),
        ("c", 0, "its batch number 0 is not between 1 and"),
    ] {
        let error = provider
            .commit_staged_files(stage_as(provider, &[30], slice, number).await)
            .await
            .expect_err("a batch without a valid id is refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { rows: 1, reason: why, .. } if why.contains(reason)),
            "refused for its id, got: {error}"
        );
    }
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 12, 13, 20, 21])
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 3), slice_position("b", 3)]
    );
}

/// The slices' positions are read from the dataset's log: a restarted writer
/// and then another instance that takes the dataset over both know every
/// batch committed before them, so a resend adds nothing and the next batch
/// commits, and the writer it took over from can no longer commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn positions_survive_a_restart_and_a_takeover() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_takeover", &ctx).await;
    let provider = &fixture.provider;
    let batches: Vec<Vec<u8>> = {
        let mut batches = Vec::new();
        for (number, ids) in [(1, vec![10, 11]), (2, vec![12])] {
            batches.push(stage_as(provider, &ids, "a", number).await.encode());
        }
        batches
    };
    for bytes in &batches {
        commit_encoded(provider, bytes).await.expect("commit");
    }
    let b1 = stage_as(provider, &[20], "b", 1).await.encode();
    commit_encoded(provider, &b1).await.expect("commit b1");

    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        slice_positions(&restarted).await,
        vec![slice_position("a", 2), slice_position("b", 1)],
        "a restarted writer reads the positions from the log"
    );
    assert_eq!(
        commit_encoded(&restarted, &batches[1])
            .await
            .expect("resend a2"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    let a3 = stage_as(&restarted, &[13], "a", 3).await.encode();
    assert_eq!(
        commit_encoded(&restarted, &a3).await.expect("commit a3"),
        StagedCommit::Committed { rows: 1 }
    );
    let error = commit_encoded(
        &restarted,
        &stage_as(&restarted, &[15], "a", 5).await.encode(),
    )
    .await
    .expect_err("a gap is refused after a restart");
    assert!(
        matches!(
            &error,
            Error::StagedBatchOutOfOrder {
                number: 5,
                position: 3,
                ..
            }
        ),
        "got: {error}"
    );

    // A batch staged on a replica, then another instance takes the dataset
    // over while the restarted writer still runs.
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let a4 = stage_as(&replica, &[14], "a", 4).await.encode();
    let next_ctx = SessionContext::new();
    let next = CayenneTableProviderBuilder::new(
        Arc::new(open_catalog(&fixture.bucket).await),
        next_ctx.runtime_env(),
    )
    .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
    .open(fixture.name)
    .await
    .expect("another instance takes the dataset over");
    assert_eq!(
        slice_positions(&next).await,
        vec![slice_position("a", 3), slice_position("b", 1)],
        "the instance that took over reads the positions from the log"
    );
    for (resent, position) in [(&batches[0], 3), (&a3, 3), (&b1, 1)] {
        assert_eq!(
            commit_encoded(&next, resent).await.expect("resend"),
            StagedCommit::AlreadyCommitted { position },
            "a batch committed before the takeover is already committed"
        );
    }
    assert_eq!(
        commit_encoded(&next, &a4).await.expect("commit a4"),
        StagedCommit::Committed { rows: 1 }
    );
    let a5 = stage_as(&replica, &[15], "a", 5).await.encode();
    commit_encoded(&restarted, &a5)
        .await
        .expect_err("the writer taken over from commits nothing");
    let expected = rows_of([10, 11, 12, 13, 14, 20]);
    assert_eq!(
        collect_id_value_pairs(&next_ctx, &next, fixture.name).await,
        expected
    );
    assert_eq!(
        slice_positions(&next).await,
        vec![slice_position("a", 4), slice_position("b", 1)]
    );
    assert_eq!(
        commit_encoded(&next, &a5).await.expect("commit a5"),
        StagedCommit::Committed { rows: 1 },
        "the batch the old writer could not commit commits on the new one"
    );
    assert_eq!(
        collect_id_value_pairs(&next_ctx, &next, fixture.name).await,
        rows_of([10, 11, 12, 13, 14, 15, 20])
    );
}

/// A batch's rows and its slice's position commit in one record: when the
/// store refuses that record, the commit reads back that neither landed, and
/// the batch commits on its resend; when the store applies it but the answer
/// is lost, the commit reads back that both landed, and the resend adds
/// nothing. A restart reads the same rows and position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_and_its_position_commit_together() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_atomic",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        // No retry: the commit's first answer is its outcome.
        NativeCatalogConfig {
            publish_attempts: 0,
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let a1 = stage_as(provider, &[10, 11], "a", 1).await.encode();
    let a2 = stage_as(provider, &[12], "a", 2).await.encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let is_head = |path: &ObjectStorePath| path.as_ref().ends_with("/head");
    let head_commits = |from: usize| {
        faults.log()[from..]
            .iter()
            .filter(|applied| applied.op == Op::Cas && is_head(&applied.path))
            .map(|applied| applied.result.is_ok())
            .collect::<Vec<_>>()
    };

    // The log's writer sends a record's head three times before it gives
    // up: refuse all three.
    let refused_heads = || {
        faults
            .blocked()
            .iter()
            .filter(|(path, _, _)| is_head(path))
            .count()
    };
    let refused_before = refused_heads();
    for _ in 0..3 {
        faults.arm(Op::Cas, is_head, Fault::Fail);
    }
    let error = commit_encoded(provider, &a1)
        .await
        .expect_err("a commit the store refused fails");
    assert_eq!(
        refused_heads() - refused_before,
        3,
        "precondition: the batch's record was refused, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1]),
        "a refused record adds no rows"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "a refused record advances no position"
    );
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("resend a1"),
        StagedCommit::Committed { rows: 2 },
        "the resend of a batch whose record was refused commits"
    );

    let seen = faults.log().len();
    // The record lands and its answer is lost, and the log writer's own read
    // of the head fails too, so the commit reports a failure and the table
    // reads its outcome back from the recovered log.
    faults.arm(Op::Cas, is_head, Fault::DropResponse);
    faults.arm(Op::Get, is_head, Fault::Fail);
    assert_eq!(
        commit_encoded(provider, &a2)
            .await
            .expect("a record that landed commits"),
        StagedCommit::Committed { rows: 1 },
        "the commit reads back that its record landed"
    );
    assert_eq!(
        head_commits(seen).first(),
        Some(&true),
        "precondition: the batch's record was applied and its answer lost"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2)],
        "the position landed with the rows"
    );
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("resend a2"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    let expected = rows_of([1, 10, 11, 12]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        expected,
        "each batch's rows once"
    );

    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, fixture.name).await,
        expected
    );
    assert_eq!(
        slice_positions(&restarted).await,
        vec![slice_position("a", 2)]
    );
}
