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
use crate::provider::{
    INGEST_LOG_CHECKPOINT, StageAs, StagedBatch, StagedBatchId, StagedCheckpoint, StagedCommit,
    StagedFile, StagedRows,
};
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
    /// The partition key every instance opens the table with; empty when the
    /// table is unpartitioned.
    key: Vec<crate::provider::partition_key::PartitionKeyField>,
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
        Self::partitioned_in_bucket(name, ctx, config, bucket, catalog, Vec::new()).await
    }

    /// A table partitioned by `key` in the object-native location: each data
    /// file holds the rows of one key and records it.
    async fn partitioned(
        name: &'static str,
        ctx: &SessionContext,
        key: Vec<crate::provider::partition_key::PartitionKeyField>,
    ) -> Self {
        Self::partitioned_in_bucket(
            name,
            ctx,
            VortexConfig::default(),
            Arc::new(InMemory::new()),
            NativeCatalogConfig::default(),
            key,
        )
        .await
    }

    /// [`Self::in_bucket`], partitioned by `key` (unpartitioned when empty).
    async fn partitioned_in_bucket(
        name: &'static str,
        ctx: &SessionContext,
        config: VortexConfig,
        bucket: Arc<dyn ObjectStore>,
        catalog: NativeCatalogConfig,
        key: Vec<crate::provider::partition_key::PartitionKeyField>,
    ) -> Self {
        Self::build(
            name,
            ctx,
            Self::staging_every_append(config),
            bucket,
            catalog,
            key,
            Vec::new(),
        )
        .await
    }

    /// An unpartitioned table in `bucket` that keeps a small append's rows in
    /// its inline tier, as an accelerated dataset fed by small appends does,
    /// with no background compaction; its writer's catalog is opened with
    /// `catalog`.
    async fn keeping_rows_inline(
        name: &'static str,
        ctx: &SessionContext,
        bucket: Arc<dyn ObjectStore>,
        catalog: NativeCatalogConfig,
    ) -> Self {
        Self::keeping_rows_inline_with(name, ctx, VortexConfig::default(), bucket, catalog).await
    }

    /// [`Self::keeping_rows_inline`], with the rest of the table's config
    /// taken from `config`.
    async fn keeping_rows_inline_with(
        name: &'static str,
        ctx: &SessionContext,
        config: VortexConfig,
        bucket: Arc<dyn ObjectStore>,
        catalog: NativeCatalogConfig,
    ) -> Self {
        let config = VortexConfig {
            compaction_background_interval_ms: 3_600_000,
            ..config
        };
        assert!(
            config.inline_max_rows > 0 && config.inline_max_bytes > 0,
            "precondition: the table keeps small appends inline"
        );
        Self::build(name, ctx, config, bucket, catalog, Vec::new(), Vec::new()).await
    }

    /// [`Self::keeping_rows_inline`], maintaining `aggregates`.
    async fn keeping_rows_inline_maintaining(
        name: &'static str,
        ctx: &SessionContext,
        aggregates: Vec<MaintainedAggregateSpec>,
    ) -> Self {
        Self::build(
            name,
            ctx,
            VortexConfig {
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
            Arc::new(InMemory::new()),
            NativeCatalogConfig::default(),
            Vec::new(),
            aggregates,
        )
        .await
    }

    /// [`Self::with_config`], maintaining the aggregates `aggregates`.
    async fn with_aggregates(
        name: &'static str,
        ctx: &SessionContext,
        config: VortexConfig,
        aggregates: Vec<MaintainedAggregateSpec>,
    ) -> Self {
        Self::build(
            name,
            ctx,
            Self::staging_every_append(config),
            Arc::new(InMemory::new()),
            NativeCatalogConfig::default(),
            Vec::new(),
            aggregates,
        )
        .await
    }

    /// `config` for a table that keeps no append inline, so every staged
    /// batch is a batch of files, and that runs a background pass only in a
    /// test that asks for one by setting its own interval.
    fn staging_every_append(config: VortexConfig) -> VortexConfig {
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            compaction_background_interval_ms: if config.compaction_background_interval_ms
                == VortexConfig::default().compaction_background_interval_ms
            {
                3_600_000
            } else {
                config.compaction_background_interval_ms
            },
            ..config
        }
    }

    /// A table in the object-native location of `bucket` with exactly
    /// `vortex_config`, maintaining `aggregates`.
    async fn build(
        name: &'static str,
        ctx: &SessionContext,
        vortex_config: VortexConfig,
        bucket: Arc<dyn ObjectStore>,
        catalog: NativeCatalogConfig,
        key: Vec<crate::provider::partition_key::PartitionKeyField>,
        aggregates: Vec<MaintainedAggregateSpec>,
    ) -> Self {
        let catalog = open_catalog_with(&bucket, catalog).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
            .with_object_store(Self::store_config(&bucket, &data_url))
            .with_partition_key(key.clone())
            .with_maintained_aggregates(aggregates)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the object-native table");
        assert!(
            provider.data_in_object_native_location(),
            "precondition: the table is in the object-native location"
        );
        Self {
            bucket,
            data_url: provider.table_path_str().to_string(),
            name,
            key,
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
        .with_partition_key(self.key.clone())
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
            .with_partition_key(self.key.clone())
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
        self.stored_file_sizes(&batch.files).await
    }

    /// The size of each of `files` in the store, by name, `None` for one the
    /// store does not hold.
    async fn stored_file_sizes(&self, files: &[StagedFile]) -> Vec<(String, Option<u64>)> {
        let mut sizes = Vec::with_capacity(files.len());
        for file in files {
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

/// `batch` without its stamp, as a stager of an earlier release sends it: its
/// publisher reads its files to check them and to date them.
fn unstamped(mut batch: StagedBatch) -> StagedBatch {
    assert!(
        batch.written_not_before_ms.is_some(),
        "precondition: the batch was stamped when staged"
    );
    batch.written_not_before_ms = None;
    batch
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

/// A batch committed by a caller holding another table's write lock waits
/// for this table's own: the other table's hold excludes none of this
/// table's commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_committed_under_another_tables_lock_waits_for_its_own() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_other_lock", &ctx).await;
    let batch = fixture.stage(&[1, 2]).await;

    let own = fixture.provider.write_lock_arc().lock_owned().await;
    let other = Arc::new(tokio::sync::Mutex::new(()));
    let other_hold = Arc::new(Arc::clone(&other).lock_owned().await);
    let provider = fixture.provider.clone_for_write();
    let commit = tokio::spawn(async move {
        crate::provider::write_lock_held::scope(other_hold, provider.commit_staged_files(batch))
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([]),
        "the batch committed while another caller held the table's write lock"
    );
    drop(own);
    let committed = tokio::time::timeout(std::time::Duration::from_secs(20), commit)
        .await
        .expect("the batch commits once the table's lock is free")
        .expect("the commit's task")
        .expect("the batch commits");
    assert_eq!(committed, StagedCommit::Committed { rows: 2 });
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([1, 2])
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

/// An unstamped batch the store no longer holds as declared, a file gone or
/// a file of another size, is refused and adds no row; the table then still
/// commits a complete batch. (A stamped batch's files are trusted as
/// declared: [`a_stamped_batch_reads_none_of_its_files`].)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incomplete_batch_is_refused_and_adds_no_rows() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_incomplete", &ctx).await;
    insert_batch(&fixture.provider, id_value_batch(schema(), &[1], &[10])).await;

    let swept = unstamped(fixture.stage(&[10, 11, 12]).await);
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

    let resized = unstamped(fixture.stage(&[20, 21]).await);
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
    // A small-file pass on this table (object-native location, no primary key)
    // commits in place, keeping the snapshot; the others replace it.
    assert_eq!(
        replaced_by == staged_in,
        matches!(replacement, Replacement::SmallFileCompaction),
        "precondition: {replacement:?} replaced the snapshot the batches were staged in, or, \
         for a small-file pass, committed in place"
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

    // An unstamped replica-staged batch that lost a file before the commit
    // adds nothing.
    let swept = unstamped(stage_on(&replica, &[200, 201]).await);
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
    // The table is in the object-native location with no primary key, so the
    // pass commits in place: the snapshot keeps its id, and the one file below
    // shows the pass committed.
    assert_eq!(
        provider.get_current_snapshot_id(),
        before_small,
        "precondition: the small-file compaction committed in place"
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
        .and_then(|bytes| crate::hll::NdvSketches::deserialize(bytes).ok())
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
    let committed_files = fixture
        .provider
        .snapshot_rows_by_name(&fixture.provider.get_current_snapshot_id())
        .await
        .expect("committed files");
    assert_eq!(committed_files.len(), declared.2.len());
    assert_eq!(
        declared
            .2
            .iter()
            .map(|file| file.statistics.as_ref().expect("staged statistics").rows)
            .sum::<i64>(),
        10
    );
    for file in &declared.2 {
        let tag = fixture
            .bucket
            .head(&fixture.file_key(file))
            .await
            .expect("staged object")
            .e_tag
            .expect("store ETag");
        assert_eq!(file.e_tag.as_ref(), Some(&tag));
        assert_eq!(committed_files[&file.name].e_tag.as_ref(), Some(&tag));
    }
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

/// A committed batch's files are unsketched until the statistics record that
/// publishes its rows' sketches names them, whether this instance staged the
/// batch or another one did: a publisher stopped between the two leaves them
/// for the next open to sketch, and once the record lands none is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_batch_is_unsketched_until_its_statistics_record_names_its_files() {
    for (name, oracle, staged_here) in [
        ("staged_sketch_here", "staged_sketch_here_oracle", true),
        ("staged_sketch_wire", "staged_sketch_wire_oracle", false),
    ] {
        let ctx = SessionContext::new();
        let fixture = Fixture::new(name, &ctx).await;
        let replica_ctx = SessionContext::new();
        let batch = if staged_here {
            stage_on(&fixture.provider, &[100, 101, 102, 103]).await
        } else {
            let replica = fixture.open_replica(&replica_ctx).await;
            StagedBatch::decode(&stage_on(&replica, &[100, 101, 102, 103]).await.encode())
                .expect("decode the replica's batch")
        };
        let files = names(&batch);
        assert!(!files.is_empty(), "precondition: the batch declares files");
        let unsketched = || async {
            let mut files = fixture
                .provider
                .catalog()
                .unsketched_files(fixture.provider.table_id())
                .await
                .expect("read the unsketched files");
            files.sort();
            files
        };

        fixture
            .provider
            .flush_pending_maintenance()
            .await
            .expect("drain maintenance");
        let hold = fixture
            .provider
            .hold_post_write_maintenance()
            .expect("hold maintenance");
        fixture.commit(batch).await;
        assert_eq!(
            unsketched().await,
            files,
            "staged here: {staged_here}: the commit records its files as unsketched"
        );

        drop(hold);
        fixture
            .provider
            .flush_pending_maintenance()
            .await
            .expect("record the batch's statistics");
        assert_eq!(
            unsketched().await,
            Vec::<String>::new(),
            "staged here: {staged_here}: the statistics record names the batch's files"
        );
        assert_eq!(
            collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
            rows_of(100..104),
            "staged here: {staged_here}: the writer reads the batch's rows"
        );
        // Oracle: the same rows inserted locally into a table of its own.
        let local = Fixture::new(oracle, &ctx).await;
        insert_batch(
            &local.provider,
            id_value_batch(schema(), &[100, 101, 102, 103], &[1000, 1010, 1020, 1030]),
        )
        .await;
        assert_eq!(
            table_statistics(&fixture.provider).await,
            table_statistics(&local.provider).await,
            "staged here: {staged_here}: the published statistics are those of a local insert"
        );
    }
}

/// A batch that reaches the publisher without NDV sketches, on a dataset
/// that sketches its columns, commits with its files unsketched and stays so
/// after its statistics record: nothing shows its rows are in the published
/// sketches. The next open sketches them, and the count, bounds and distinct
/// count are then those of local inserts of the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_without_sketches_leaves_its_files_for_the_next_open_to_sketch() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_no_sketch", &ctx).await;
    insert_batch(
        &fixture.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    fixture
        .provider
        .flush_pending_maintenance()
        .await
        .expect("publish the first write's sketches");
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let mut batch = StagedBatch::decode(&stage_on(&replica, &[100, 101, 102, 103]).await.encode())
        .expect("decode the replica's batch");
    assert!(
        batch.ndv_sketches.is_some(),
        "precondition: the batch was staged with its sketches"
    );
    batch.ndv_sketches = None;
    let files = names(&batch);
    let unsketched = |provider: &CayenneTableProvider| {
        let catalog = Arc::clone(provider.catalog());
        let table_id = provider.table_id().to_string();
        async move {
            let mut files = catalog
                .unsketched_files(&table_id)
                .await
                .expect("read the unsketched files");
            files.sort();
            files
        }
    };

    fixture.commit(batch).await;
    fixture
        .provider
        .flush_pending_maintenance()
        .await
        .expect("record the batch's statistics");
    assert_eq!(
        unsketched(&fixture.provider).await,
        files,
        "the statistics record does not name files whose sketches it never had"
    );

    let reopened = fixture.reopen(&ctx).await;
    reopened
        .sketch_unsketched_files()
        .await
        .expect("sketch the unsketched files");
    reopened
        .flush_pending_maintenance()
        .await
        .expect("record the sketched statistics");
    assert_eq!(
        unsketched(&reopened).await,
        Vec::<String>::new(),
        "the open sketched the batch's files"
    );

    // Oracle: the same rows inserted locally into a table of its own.
    let local = Fixture::new("staged_no_sketch_oracle", &ctx).await;
    insert_batch(
        &local.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    insert_batch(
        &local.provider,
        id_value_batch(schema(), &[100, 101, 102, 103], &[1000, 1010, 1020, 1030]),
    )
    .await;
    let (rows, exact, columns, ndv) = table_statistics(&reopened).await;
    let (local_rows, local_exact, local_columns, local_ndv) =
        table_statistics(&local.provider).await;
    assert!(local_exact, "precondition: the local inserts count exactly");
    assert_eq!(
        (rows, columns, ndv),
        (local_rows, local_columns, local_ndv),
        "the count, bounds and distinct count are those of local inserts of the same rows"
    );
    // A re-sketch measures only the unsketched files, so the table no longer
    // claims its count exact.
    assert!(!exact, "the re-sketched count is not claimed exact");
}

/// On reopen the statistics pass reads files whose staged batch lost its
/// sketches. Closing maintenance must end a pending read and leave the file
/// for the next open, with all its rows still readable.
#[tokio::test]
async fn quiesce_ends_an_open_time_sketch_read() {
    use tokio::time::{Duration, timeout};

    let ctx = SessionContext::new();
    let (hold, mut reads) = tokio::sync::mpsc::channel(1);
    let store = Arc::new(SizeReadStore {
        hold_after_arm: Some(hold),
        ..SizeReadStore::new(Arc::new(InMemory::new()))
    });
    let fixture = Fixture::in_bucket(
        "staged_close_sketch",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let mut batch = stage_on(&fixture.provider, &[1, 2, 3]).await;
    batch.ndv_sketches = None;
    let files = names(&batch);
    assert_eq!(files.len(), 1);
    fixture.commit(batch).await;
    fixture.provider.quiesce().await;
    assert_eq!(
        fixture
            .provider
            .catalog()
            .unsketched_files(fixture.provider.table_id())
            .await
            .expect("read the unsketched files before reopening"),
        files
    );

    store.arm();
    let reopened = timeout(Duration::from_secs(10), fixture.reopen(&ctx))
        .await
        .expect("the open schedules the sketch without waiting for it");
    let release = timeout(Duration::from_secs(10), reads.recv())
        .await
        .expect("the open starts reading the unsketched file")
        .expect("the store holds the read");
    timeout(Duration::from_secs(1), reopened.quiesce())
        .await
        .expect("quiesce must not wait for the open-time sketch read");
    assert!(release.is_closed(), "the read ended before the handoff");
    store.reset();
    assert_eq!(
        reopened
            .catalog()
            .unsketched_files(reopened.table_id())
            .await
            .expect("read the unsketched files after quiesce"),
        files
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        rows_of(1..=3)
    );
}

/// The writer's periodic background pass sketches the files of a batch that
/// arrived without sketches, with no further write and no reopen: the files
/// leave the unsketched set, and the table's statistics are those of local
/// inserts of the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_background_pass_sketches_a_batch_that_arrived_without_sketches() {
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        "staged_backfill_pass",
        &ctx,
        VortexConfig {
            compaction_background_interval_ms: 50,
            ..VortexConfig::default()
        },
    )
    .await;
    insert_batch(
        &fixture.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let mut batch = StagedBatch::decode(&stage_on(&replica, &[100, 101, 102, 103]).await.encode())
        .expect("decode the replica's batch");
    batch.ndv_sketches = None;
    let files = names(&batch);
    let catalog = Arc::clone(fixture.provider.catalog());
    let table_id = fixture.provider.table_id().to_string();
    let unsketched = || {
        let catalog = Arc::clone(&catalog);
        let table_id = table_id.clone();
        async move {
            let mut files = catalog
                .unsketched_files(&table_id)
                .await
                .expect("read the unsketched files");
            files.sort();
            files
        }
    };

    // Background compaction, as the accelerator starts it for every table.
    let periodic = Arc::new(fixture.provider.clone_for_write());
    assert!(
        periodic.spawn_background_compaction(Arc::new(tokio::sync::Semaphore::new(1))),
        "background compaction"
    );
    fixture.commit(batch).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut left = unsketched().await;
    while left.iter().any(|file| files.contains(file)) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the background pass sketches the batch's files within 30 s; still unsketched: {left:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        left = unsketched().await;
    }
    assert_eq!(left, Vec::<String>::new(), "no file is left unsketched");

    // Oracle: the same rows inserted locally into a table of its own.
    let local = Fixture::new("staged_backfill_pass_oracle", &ctx).await;
    insert_batch(
        &local.provider,
        id_value_batch(schema(), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    insert_batch(
        &local.provider,
        id_value_batch(schema(), &[100, 101, 102, 103], &[1000, 1010, 1020, 1030]),
    )
    .await;
    assert_eq!(
        table_statistics(&fixture.provider).await,
        table_statistics(&local.provider).await,
        "the statistics are those of local inserts of the same rows"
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
        .expect_err("a batch with statistics for another schema is not committed");
    assert!(
        matches!(&error, Error::StagedBatchConflict { rows: 3, reason, .. } if reason.contains("not for the dataset's current schema")),
        "a conflict with the dataset's schema, got: {error}"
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
///
/// Each is also read by its slice's name alone, as a commit reads it, and
/// must agree; a slice the log holds no position for reads as none.
async fn slice_positions(provider: &CayenneTableProvider) -> Vec<(String, i64)> {
    let catalog = provider
        .catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog");
    let key = format!("spice_sys_staged_batches/{}", provider.table_name());
    let mut positions = catalog
        .sidecar_counters(&key)
        .await
        .expect("read the slices' positions");
    positions.sort();
    for (slice, position) in &positions {
        assert_eq!(
            catalog
                .sidecar_counter(&key, slice)
                .await
                .expect("read a slice's position"),
            Some(*position),
            "slice '{slice}' read by its name"
        );
        assert_eq!(
            catalog
                .sidecar_counter(&key, &format!("{slice}0"))
                .await
                .expect("read an unknown slice's position"),
            None,
            "a slice named after '{slice}' with no position"
        );
    }
    assert_eq!(
        catalog
            .sidecar_counter(&key, "")
            .await
            .expect("read the empty name"),
        None,
        "the empty name is not a counter"
    );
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
    .with_partition_key(fixture.key.clone())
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

/// A head write the store never answers delays its round by one resend: the
/// batch commits once, the round behind it follows, and the stalled write,
/// arriving after both, changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_head_write_delays_a_round_by_one_resend() {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_stalled_head",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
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
    faults.arm(
        Op::Cas,
        |path: &ObjectStorePath| path.filename() == Some("head"),
        Fault::Hold,
    );
    let rounds = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        [
            commit_encoded(provider, &a1).await.expect("commit a/1"),
            commit_encoded(provider, &a2).await.expect("commit a/2"),
        ]
    })
    .await
    .expect("the rounds do not wait for the stalled write's answer");
    assert_eq!(
        rounds,
        [
            StagedCommit::Committed { rows: 2 },
            StagedCommit::Committed { rows: 1 }
        ]
    );
    faults
        .deliver(faults.wait_held(None).await)
        .await
        .expect_err("the stalled write's condition no longer holds");
    let expected = rows_of([1, 10, 11, 12]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        expected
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

/// Every object under the table's directory, `<data path>/<table id>/`, by
/// key.
async fn table_objects(fixture: &Fixture) -> Vec<String> {
    use futures::TryStreamExt as _;
    let data_path = url::Url::parse(&fixture.data_url)
        .expect("data url")
        .path()
        .trim_matches('/')
        .to_string();
    let prefix = ObjectStorePath::from(format!("{data_path}/{}", fixture.provider.table_id()));
    let mut keys: Vec<String> = fixture
        .bucket
        .list(Some(&prefix))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .expect("list the table's objects");
    keys.sort();
    keys
}

/// A batch of no rows declares no files and stores nothing, and its commit
/// advances its slice's position alone, so the slice's next batch commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_batch_advances_its_slice_alone() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_empty", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let objects = table_objects(&fixture).await;

    let empty = stage_as(provider, &[], "e", 1).await;
    assert_eq!(empty.rows, 0, "the batch holds no rows");
    assert!(empty.files.is_empty(), "the batch declares no files");
    assert_eq!(
        table_objects(&fixture).await,
        objects,
        "staging no rows stores nothing"
    );
    assert_eq!(
        commit_encoded(provider, &empty.encode())
            .await
            .expect("commit the empty batch"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("e", 1)]
    );

    let next = stage_as(provider, &[5, 6], "e", 2).await;
    assert_eq!(
        commit_encoded(provider, &next.encode())
            .await
            .expect("commit the batch after the empty one"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("e", 2)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 5, 6])
    );
}

/// A table that does not write its dataset commits no batch, whatever the
/// batch: it answers that it is not the publisher before it reads or checks
/// anything, and the dataset is unchanged, so the batch commits once sent to
/// the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_refuses_to_commit_as_not_the_publisher() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_not_publisher", &ctx).await;
    let name = fixture.name;
    insert_batch(&fixture.provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;

    let batch = stage_as(&replica, &[7, 8], "r", 1).await.encode();
    // Already committed or out of order on the writer, it is still not the
    // replica's to answer.
    for bytes in [
        batch.clone(),
        stage_as(&replica, &[9], "r", 5).await.encode(),
    ] {
        let error = commit_encoded(&replica, &bytes)
            .await
            .expect_err("a replica commits no batch");
        assert!(
            matches!(&error, Error::StagedBatchNotPublisher { table } if table == name),
            "refused as not the publisher, got: {error}"
        );
    }
    let empty = stage_as(&replica, &[], "q", 1).await.encode();
    let error = commit_encoded(&replica, &empty)
        .await
        .expect_err("a replica commits no empty batch either");
    assert!(
        matches!(&error, Error::StagedBatchNotPublisher { .. }),
        "refused as not the publisher, got: {error}"
    );
    assert_eq!(slice_positions(&fixture.provider).await, Vec::new());
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        rows_of([1])
    );

    assert_eq!(
        commit_encoded(&fixture.provider, &batch)
            .await
            .expect("the writer commits the batch"),
        StagedCommit::Committed { rows: 2 }
    );
    let error = commit_encoded(&replica, &batch)
        .await
        .expect_err("a replica does not answer for a committed batch");
    assert!(
        matches!(&error, Error::StagedBatchNotPublisher { .. }),
        "refused as not the publisher, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        rows_of([1, 7, 8])
    );
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        rows_of([1, 7, 8])
    );
}

/// A writer whose replica tests count statistics collections: one file per
/// write, and no compaction that would rewrite them.
async fn listing_statistics_fixture(name: &'static str, ctx: &SessionContext) -> Fixture {
    Fixture::with_config(
        name,
        ctx,
        VortexConfig {
            compaction_trigger_files: usize::MAX,
            compaction_trigger_protected_snapshots: usize::MAX,
            compaction_trigger_snapshot_age_ms: u64::MAX,
            ..VortexConfig::default()
        },
    )
    .await
}

/// How many files' statistics `provider` has collected, from a recorded blob or
/// a footer, rather than taken from its cache or a previous listing.
fn statistics_collected(provider: &CayenneTableProvider) -> u64 {
    let counters = provider.scan_file_statistics_counters();
    counters.persisted_hits + counters.footer_reads
}

/// `sql`'s rows on `provider`, as text.
async fn rows_as_text(
    ctx: &SessionContext,
    provider: &CayenneTableProvider,
    name: &str,
    sql: &str,
) -> String {
    ctx.deregister_table(name).ok();
    ctx.register_table(name, Arc::new(provider.clone_for_write()))
        .expect("table registered");
    let batches = ctx
        .sql(sql)
        .await
        .expect("query planned")
        .collect()
        .await
        .expect("query ran");
    arrow::util::pretty::pretty_format_batches(&batches)
        .expect("rows format")
        .to_string()
}

/// A replica follows the writer's commits by reloading the table, which
/// expires its cached listing. The next listing takes the statistics of every
/// file it already listed from the expired one, so the replica collects only
/// the files a commit added, however few of the others its statistics cache
/// still holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_following_an_append_collects_only_the_new_files_statistics() {
    let ctx = SessionContext::new();
    let fixture = listing_statistics_fixture("replica_listing_append", &ctx).await;
    let name = fixture.name;
    for id in 0..4 {
        insert_batch(
            &fixture.provider,
            id_value_batch(schema(), &[id], &[id * 10]),
        )
        .await;
    }
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        rows_of(0..4)
    );

    replica.scan_file_statistics.clear();
    let before = statistics_collected(&replica);
    insert_batch(&fixture.provider, id_value_batch(schema(), &[4], &[40])).await;
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        rows_of(0..5),
        "the replica follows the append"
    );
    assert_eq!(
        statistics_collected(&replica) - before,
        1,
        "the replica collects only the appended file's statistics"
    );
}

/// A writer's position delete changes the deletion state a replica reloads
/// when it follows the delete. The statistics the replica holds, in its listing
/// and its statistics cache, are each file's before deletes, so it collects
/// none again: it applies the delete to them, they count the live rows, and
/// what its queries answer from them agrees with the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_following_a_delete_applies_it_to_the_statistics_it_holds() {
    use datafusion_common::ScalarValue;
    use datafusion_common::stats::Precision;

    let ctx = SessionContext::new();
    let fixture = listing_statistics_fixture("replica_listing_delete", &ctx).await;
    let name = fixture.name;
    for k in 0..4 {
        let ids: Vec<i64> = (k * 10..(k + 1) * 10).collect();
        let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
        insert_batch(&fixture.provider, id_value_batch(schema(), &ids, &values)).await;
    }
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        rows_of(0..40)
    );

    // The table's smallest and largest rows, each its file's bound.
    let delete = fixture
        .provider
        .delete_from(
            &ctx.state(),
            vec![col("id").eq(lit_i64(0)).or(col("id").eq(lit_i64(39)))],
        )
        .await
        .expect("delete plan");
    collect(delete, ctx.task_ctx())
        .await
        .expect("execute the delete");

    let before = statistics_collected(&replica);
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        rows_of(1..39),
        "the replica follows the delete"
    );
    assert_eq!(
        statistics_collected(&replica) - before,
        0,
        "the replica collects no file's statistics again"
    );
    // File `k` holds ids `10 * k ..= 10 * k + 9`; its maximum, a bound the
    // delete keeps, names it. The delete took one row from file 0 and one
    // from file 3.
    let listing = replica
        .unexpired_snapshot_listing()
        .expect("the replica's scan stored its listing");
    let mut counted: Vec<(i64, Precision<usize>)> = listing
        .files
        .iter()
        .map(|file| {
            let statistics = file.statistics.as_ref().expect("the file has statistics");
            let Some(ScalarValue::Int64(Some(max))) =
                statistics.column_statistics[0].max_value.get_value()
            else {
                panic!("the file has an id maximum");
            };
            (max / 10, statistics.num_rows)
        })
        .collect();
    counted.sort_by_key(|(file, _)| *file);
    assert_eq!(
        counted,
        vec![
            (0, Precision::Exact(9)),
            (1, Precision::Exact(10)),
            (2, Precision::Exact(10)),
            (3, Precision::Exact(9)),
        ],
        "each file's row count is its live rows"
    );
    assert_eq!(
        rows_as_text(
            &replica_ctx,
            &replica,
            name,
            &format!("SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi, SUM(value) AS total FROM {name}"),
        )
        .await,
        "+----+----+----+-------+\n| n  | lo | hi | total |\n+----+----+----+-------+\n| 38 | 1  | 38 | 7410  |\n+----+----+----+-------+",
        "the replica's aggregates count the live rows"
    );

    for sql in [
        format!("SELECT COUNT(*), MIN(id), MAX(id), SUM(value) FROM {name}"),
        format!("SELECT id FROM {name} WHERE id <= 1 OR id >= 38 ORDER BY id"),
        format!("SELECT COUNT(*) FROM (SELECT id FROM {name} LIMIT 38)"),
    ] {
        assert_eq!(
            rows_as_text(&replica_ctx, &replica, name, &sql).await,
            rows_as_text(&ctx, &fixture.provider, name, &sql).await,
            "the replica answers {sql} as the writer does"
        );
    }
}

/// `batch` declared again as batch `number` of `slice`, as a stager that
/// lost track of it, or one that forges a declaration, sends it.
fn redeclared(bytes: &[u8], slice: &str, number: u64) -> StagedBatch {
    let mut batch = StagedBatch::decode(bytes).expect("decode the batch");
    batch.id = StagedBatchId {
        slice: slice.to_string(),
        number,
    };
    batch
}

/// The size of the object `<data path>/<table id>/<relative>`, `None` when
/// the store does not hold it.
async fn stored_size(fixture: &Fixture, relative: &str) -> Option<u64> {
    let key = fixture.file_key(&StagedFile {
        e_tag: None,
        name: relative.to_string(),
        size: 0,
        statistics: None,
        partition_values: None,
    });
    match fixture.bucket.head(&key).await {
        Ok(meta) => Some(meta.size),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => panic!("head {key}: {error}"),
    }
}

/// The keys an orphan sweep of `provider` retires with no age floor, once no
/// background deletion of the table's files holds it off; polls for 10 s at
/// most.
async fn retire_unnamed_now(provider: &CayenneTableProvider) -> Vec<String> {
    const BUSY: &str = "another sweep is deleting the table's files";
    provider.wait_for_orphan_sweep().await;
    provider.set_orphan_age_floor(std::time::Duration::ZERO);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let sweep = provider
            .sweep_orphan_files_now()
            .await
            .expect("run the orphan sweep");
        if sweep.skipped != Some(BUSY) || std::time::Instant::now() >= deadline {
            assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
            let mut retired = sweep.retired;
            retired.sort();
            return retired;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A refused declaration deletes nothing: the publisher did not write the
/// files it names, so they may be another batch's, in flight or committed,
/// or no data file at all. A declaration that names another batch's staged
/// files, the table's committed files or a staging log, and is refused, leaves
/// every one of them in place: the batch it took the names from commits
/// whole afterwards, and the table's rows are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_declaration_deletes_no_file() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_refused_deletes_nothing", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;

    let committed = stage_on(&replica, &[10, 11]).await.encode();
    assert_eq!(
        commit_encoded(provider, &committed)
            .await
            .expect("commit the first batch"),
        StagedCommit::Committed { rows: 2 }
    );
    let in_flight = stage_on(&replica, &[20, 21, 22]).await.encode();
    let staging_log = "_staging/other-write/_wal.json";
    fixture
        .bucket
        .put(
            &fixture.file_key(&StagedFile {
                e_tag: None,
                name: staging_log.to_string(),
                size: 0,
                statistics: None,
                partition_values: None,
            }),
            bytes::Bytes::from_static(b"staging log").into(),
        )
        .await
        .expect("store another write's staging log");
    let committed_sizes = fixture
        .stored_sizes(&StagedBatch::decode(&committed).expect("decode"))
        .await;
    let in_flight_sizes = fixture
        .stored_sizes(&StagedBatch::decode(&in_flight).expect("decode"))
        .await;

    // Refused after the publisher took the names over: no statistics.
    for (bytes, slice) in [(&committed, "forged-1"), (&in_flight, "forged-2")] {
        let mut forged = redeclared(bytes, slice, 1);
        for file in &mut forged.files {
            file.statistics = None;
        }
        let error = provider
            .commit_staged_files(forged)
            .await
            .expect_err("a batch without statistics is refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { reason, .. } if reason.contains("carries no statistics")),
            "refused for its missing statistics, got: {error}"
        );
    }
    let mut forged = redeclared(&in_flight, "forged-3", 1);
    forged.files.truncate(1);
    forged.files[0].name = staging_log.to_string();
    forged.files[0].size = 11;
    forged.files[0].statistics = None;
    forged.rows = 1;
    let error = provider
        .commit_staged_files(forged)
        .await
        .expect_err("a batch naming a staging log is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { .. }),
        "refused, got: {error}"
    );

    assert_eq!(
        stored_size(&fixture, staging_log).await,
        Some(11),
        "another write's staging log is kept"
    );
    assert_eq!(
        fixture
            .stored_sizes(&StagedBatch::decode(&committed).expect("decode"))
            .await,
        committed_sizes,
        "the committed batch's files are kept"
    );
    assert_eq!(
        fixture
            .stored_sizes(&StagedBatch::decode(&in_flight).expect("decode"))
            .await,
        in_flight_sizes,
        "the batch in flight keeps its files"
    );
    assert_eq!(
        commit_encoded(provider, &in_flight)
            .await
            .expect("the batch whose names were declared commits"),
        StagedCommit::Committed { rows: 3 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 20, 21, 22])
    );
}

/// A declaration may name only plain data files of the table's directory:
/// a name with a `/`, one starting with `_` or `.`, or one not a `.vortex`
/// file is refused before the publisher holds or checks anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_naming_no_data_file_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_bad_names", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let staged = stage_as(provider, &[10], "a", 1).await.encode();
    for name in [
        "",
        "_wal.json",
        "_staging/w/_wal.json",
        "dir/x.vortex",
        ".hidden.vortex",
        "x.parquet",
        "..",
    ] {
        let mut forged = redeclared(&staged, "a", 1);
        forged.files[0].name = name.to_string();
        let error = provider
            .commit_staged_files(forged)
            .await
            .expect_err("a batch naming no data file is refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { rows: 1, reason, .. }
                if reason == &format!("its file '{name}' is not a data file of the dataset's directory")),
            "refused for the name {name:?}, got: {error}"
        );
    }
    assert_eq!(slice_positions(provider).await, Vec::new());
    assert_eq!(
        commit_encoded(provider, &staged)
            .await
            .expect("the batch as staged commits"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10])
    );
}

/// A batch whose files the table already names, under another slice or the
/// same slice's next number, is refused: its rows were acknowledged once,
/// and naming the files again would count them twice and rewrite their
/// sequence. Once a compaction has retired them, naming them is refused too,
/// and the table keeps taking writes. The rows, the row count, the slices'
/// positions and the files' sequences are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_naming_files_the_table_holds_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_named_again", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;

    let bytes = stage_as(&replica, &[10, 11], "a", 1).await.encode();
    let declared = names(&StagedBatch::decode(&bytes).expect("decode"));
    assert_eq!(
        commit_encoded(provider, &bytes).await.expect("commit a/1"),
        StagedCommit::Committed { rows: 2 }
    );
    let manifest = fixture.manifest_rows(&declared).await;
    assert_eq!(manifest.len(), declared.len(), "precondition: committed");
    assert_eq!(table_statistics(provider).await.0, 3);

    for (slice, number) in [("b", 1), ("a", 2)] {
        let error = provider
            .commit_staged_files(redeclared(&bytes, slice, number))
            .await
            .expect_err("a batch naming committed files is refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
                if reason == &format!("its file '{}' is already part of the dataset", declared[0])),
            "refused as already committed under {slice}/{number}, got: {error}"
        );
    }
    assert_eq!(fixture.manifest_rows(&declared).await, manifest);
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(table_statistics(provider).await.0, 3);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );

    assert!(
        provider
            .force_full_compaction()
            .await
            .expect("compact the table"),
        "precondition: the full compaction committed"
    );
    let error = provider
        .commit_staged_files(redeclared(&bytes, "c", 1))
        .await
        .expect_err("a batch naming compacted files is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason == &format!("its file '{}' is already part of the dataset", declared[0])),
        "refused as retired by the compaction, got: {error}"
    );
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 10, 11])
    );
}

/// A batch whose files the orphan sweep retired before it was sent is
/// refused, a definite answer: by its stamp, older than the sweep allows, or
/// unstamped, by its retired files' names, and the dataset keeps committing: an append
/// and another batch commit afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_whose_files_were_retired_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_retired", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;

    let late = stage_as(&replica, &[10, 11], "a", 1).await.encode();
    let declared = names(&StagedBatch::decode(&late).expect("decode"));
    // The sweep dates objects against the store time of the table's last
    // commit: commit once after the batch's files are stored, a store clock
    // tick later.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    assert_eq!(
        retire_unnamed_now(provider).await,
        declared,
        "precondition: the sweep retired the batch's files"
    );
    let error = commit_encoded(provider, &late)
        .await
        .expect_err("a batch whose files were retired is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason == "it was staged more than 0 minutes before the dataset's latest cleanup of files no commit names, so some of its files may have been removed; stage its rows again in a new slice"),
        "refused by its stamp, older than the sweep allows with no age floor, got: {error}"
    );
    let error = provider
        .commit_staged_files(unstamped(StagedBatch::decode(&late).expect("decode")))
        .await
        .expect_err("the same batch unstamped is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason == &format!("its file '{}' is already part of the dataset", declared[0])),
        "refused as retired, got: {error}"
    );
    assert_eq!(slice_positions(provider).await, Vec::new());

    // With no age floor a sweep may remove any file older than its time, so
    // even a fresh batch whose stamp trails that time is refused; under the
    // default floor the restaged batch's stamp is well within it.
    provider.set_orphan_age_floor(crate::provider::orphan_sweep::ORPHAN_AGE_FLOOR);
    insert_batch(provider, id_value_batch(schema(), &[3], &[30])).await;
    let next = stage_as(&replica, &[40], "a", 1).await.encode();
    assert_eq!(
        commit_encoded(provider, &next)
            .await
            .expect("the slice's batch, restaged, commits"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 3, 40])
    );
}

/// A commit that fails with its outcome definite (a file could not be
/// checked) leaves the batch's files for its resend: a resend that commits
/// while the failed attempt is still cleaning up keeps every file it
/// acknowledged. The failed attempt's deletes, if it issued any, are held
/// at the store until the resend commits, then delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_attempt_leaves_the_files_a_resend_commits() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_resend_race",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    // Unstamped, so its publisher reads its file.
    let bytes = unstamped(stage_as(provider, &[10, 11], "a", 1).await).encode();
    let batch = StagedBatch::decode(&bytes).expect("decode");
    let file = batch.files[0].name.clone();
    let sizes = fixture.stored_sizes(&batch).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    let of_batch = {
        let file = file.clone();
        move |path: &ObjectStorePath| path.as_ref().ends_with(&format!("/{file}"))
    };
    // Both reads of the file's size fail: the one when the batch arrives,
    // and the one its round then makes under the write lock.
    faults.arm(Op::Head, of_batch.clone(), Fault::Fail);
    faults.arm(Op::Head, of_batch.clone(), Fault::Fail);
    faults.arm(Op::Delete, of_batch, Fault::Hold);
    let first = {
        let table = provider.clone_for_write();
        let bytes = bytes.clone();
        tokio::spawn(async move { commit_encoded(&table, &bytes).await })
    };
    tokio::pin!(first);
    let held = tokio::select! {
        outcome = &mut first => {
            let error = outcome
                .expect("the first attempt's task")
                .expect_err("the first attempt fails as its file cannot be checked");
            assert!(
                matches!(&error, Error::ObjectStore { .. }),
                "fails reading the file's size, got: {error}"
            );
            None
        }
        id = faults.wait_held(None) => Some(id),
    };

    assert_eq!(
        commit_encoded(provider, &bytes)
            .await
            .expect("the resend commits"),
        StagedCommit::Committed { rows: 2 }
    );
    if let Some(id) = held {
        faults.deliver(id).await.expect("deliver the held delete");
        faults.respond(id).expect("answer the held delete");
        let outcome = first.await.expect("the first attempt's task");
        assert!(outcome.is_err(), "the first attempt failed");
    }
    assert_eq!(
        fixture.stored_sizes(&batch).await,
        sizes,
        "the resend's acknowledged files are in storage"
    );
    assert_eq!(
        held, None,
        "the failed attempt deleted nothing: the resend's files are its own"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );
}

/// A copy of `batch`'s declaration, as a resend of it carries it: the same
/// id, write key, files, rows and sketches, held by nobody.
async fn declaration_of(provider: &CayenneTableProvider, batch: &StagedBatch) -> StagedBatch {
    let mut copy = StagedBatch::decode(&stage_as(provider, &[], "copy-carrier", 1).await.encode())
        .expect("decode an empty batch");
    copy.id = batch.id.clone();
    copy.write_key = batch.write_key.clone();
    copy.files = batch.files.clone();
    copy.rows = batch.rows;
    copy.ndv_sketches = batch.ndv_sketches.clone();
    copy.written_not_before_ms = batch.written_not_before_ms;
    copy
}

/// A refused commit of a batch this table staged deletes the batch's files
/// under the write lock and to the end, even when its caller stops waiting
/// while a delete is in flight: a resend of the same declaration waits for
/// the delete, and is refused as its files are gone, rather than commit files
/// the delete then removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_refusal_finishes_its_delete_before_a_resend() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_cancelled_cleanup",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    // Unstamped, so its publisher reads its file.
    let staged = unstamped(stage_as(provider, &[10, 11], "a", 1).await);
    let files = staged.files.clone();
    assert_eq!(files.len(), 1, "precondition: the batch is one file");
    let file = files[0].name.clone();
    let sizes = fixture.stored_file_sizes(&files).await;
    let resend = declaration_of(provider, &staged).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    let of_batch = {
        let file = file.clone();
        move |path: &ObjectStorePath| path.as_ref().ends_with(&format!("/{file}"))
    };
    // Both reads of the file's size fail: the one when the batch arrives,
    // and the one its round then makes under the write lock.
    faults.arm(Op::Head, of_batch.clone(), Fault::Fail);
    faults.arm(Op::Head, of_batch.clone(), Fault::Fail);
    faults.arm(Op::Delete, of_batch, Fault::Hold);
    let first = {
        let table = provider.clone_for_write();
        tokio::spawn(async move { table.commit_staged_files(staged).await })
    };
    let held = tokio::time::timeout(std::time::Duration::from_secs(10), faults.wait_held(None))
        .await
        .expect("the refused commit deletes the files it staged");
    first.abort();
    let _ = first.await;

    let second = {
        let table = provider.clone_for_write();
        tokio::spawn(async move { table.commit_staged_files(resend).await })
    };
    tokio::pin!(second);
    let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut second)
        .await
        .ok();
    faults.deliver(held).await.expect("deliver the held delete");
    faults.respond(held).expect("answer the held delete");
    let outcome = match early {
        Some(outcome) => outcome,
        None => second.await,
    }
    .expect("the resend's task");
    if matches!(outcome, Ok(StagedCommit::Committed { .. })) {
        assert_eq!(
            fixture.stored_file_sizes(&files).await,
            sizes,
            "the files of the acknowledged resend are in storage"
        );
    }
    assert!(
        matches!(&outcome, Err(Error::StagedBatchRefused { rows: 2, reason, .. })
            if reason == &format!("its file '{file}' is not in storage")),
        "the resend waits for the delete and is refused, got: {outcome:?}"
    );
    assert_eq!(
        fixture.stored_file_sizes(&files).await,
        vec![(file.clone(), None)]
    );
    assert_eq!(slice_positions(provider).await, Vec::new());
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1])
    );
}

/// Whether a batch was staged by this table is bound to the stager's hold on
/// its own write key, not to the table alone: a batch whose declared write
/// key is another batch's is refused without deleting either batch's files,
/// and the other batch then commits whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_declaring_another_batchs_write_key_deletes_nothing() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_borrowed_key", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let mut borrowing = stage_as(provider, &[10, 11], "a", 1).await;
    let owner = stage_as(provider, &[20, 21, 22], "b", 1).await;
    let borrowing_files = borrowing.files.clone();
    let borrowing_sizes = fixture.stored_file_sizes(&borrowing_files).await;
    let owner_sizes = fixture.stored_sizes(&owner).await;
    assert!(
        borrowing_sizes
            .iter()
            .chain(&owner_sizes)
            .all(|(_, size)| size.is_some()),
        "precondition: both batches are in storage"
    );
    borrowing.write_key = owner.write_key.clone();

    let error = provider
        .commit_staged_files(borrowing)
        .await
        .expect_err("a batch declaring another batch's write key is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, .. }),
        "refused, got: {error}"
    );
    assert_eq!(
        fixture.stored_sizes(&owner).await,
        owner_sizes,
        "the batch that owns the key keeps its files"
    );
    assert_eq!(
        fixture.stored_file_sizes(&borrowing_files).await,
        borrowing_sizes,
        "the refused batch's files are left to the orphan sweep"
    );
    assert!(
        matches!(&error, Error::StagedBatchRefused { reason, .. }
            if reason == "its write key is held by another write of this instance"),
        "refused as the key is another write's, got: {error}"
    );
    assert_eq!(
        provider
            .commit_staged_files(owner)
            .await
            .expect("the batch that owns the key commits"),
        StagedCommit::Committed { rows: 3 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("b", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 20, 21, 22])
    );
}

/// A batch this table staged whose declaration names a write key no write
/// holds commits under that key, as a declaration from elsewhere does, and
/// the stager's hold on its own key still ends: once the commit returns,
/// nothing of the batch is held, so the files are judged by the orphan sweep
/// as any committed file is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_declaring_an_unused_write_key_releases_its_own_hold() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_unused_key", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let mut batch = stage_as(provider, &[10, 11], "a", 1).await;
    let own_key = batch.write_key.clone();
    assert!(
        provider
            .uncommitted_files()
            .final_key_directory(&own_key)
            .is_some(),
        "precondition: the stager holds the batch under its own key"
    );
    batch.write_key = "a-write-key-no-write-holds".to_string();

    assert_eq!(
        provider
            .commit_staged_files(batch)
            .await
            .expect("a batch declaring an unused key commits as a declaration"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        (
            provider.uncommitted_files().final_key_directory(&own_key),
            provider
                .uncommitted_files()
                .final_key_directory("a-write-key-no-write-holds"),
            held(provider),
        ),
        (None, None, std::collections::HashSet::new()),
        "nothing of the batch is held once its commit returns"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );
}

/// Which put of a [`PanicStore`], counted from 1 since it was armed, panics
/// the task that issued it: before the put reaches the store, or once the
/// store applied it. Or that head writes fail with an error instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PanicAt {
    BeforePut(usize),
    AfterPut(usize),
    /// The next `count` conditional writes of a head fail with an error:
    /// before they reach the store, or, when `applied`, once the store
    /// applied (or refused) them.
    FailHeadWrites {
        applied: bool,
        count: usize,
    },
}

/// A store that panics the task issuing one chosen put, or fails head
/// writes, and lists the puts issued since it was last armed or cleared.
#[derive(Debug)]
struct PanicStore {
    inner: Arc<dyn ObjectStore>,
    state: parking_lot::Mutex<(Option<PanicAt>, Vec<String>)>,
}

impl PanicStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            state: parking_lot::Mutex::new((None, Vec::new())),
        }
    }

    /// Panic at `at` (or never, for `None`), counting puts from now.
    fn arm(&self, at: Option<PanicAt>) {
        *self.state.lock() = (at, Vec::new());
    }

    /// The puts issued since the store was last armed, as `path mode`.
    fn puts(&self) -> Vec<String> {
        self.state.lock().1.clone()
    }
}

impl std::fmt::Display for PanicStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PanicStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PanicStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let is_head_write = matches!(opts.mode, object_store::PutMode::Update(_))
            && location.filename() == Some("head");
        let (number, armed) = {
            let mut state = self.state.lock();
            state.1.push(format!("{location} {:?}", opts.mode));
            let armed = state.0;
            if let Some(PanicAt::FailHeadWrites { applied, count }) = armed
                && is_head_write
            {
                state.0 = (count > 1).then_some(PanicAt::FailHeadWrites {
                    applied,
                    count: count - 1,
                });
            }
            (state.1.len(), armed)
        };
        if let Some(PanicAt::FailHeadWrites { applied, .. }) = armed
            && is_head_write
        {
            if applied {
                self.inner.put_opts(location, payload, opts).await?;
            }
            return Err(object_store::Error::Generic {
                store: "PanicStore",
                source: format!(
                    "injected failure of head write {number} to {location} (applied: {applied})"
                )
                .into(),
            });
        }
        if armed == Some(PanicAt::BeforePut(number)) {
            self.state.lock().0 = None;
            panic!("injected panic before put {number} to {location}");
        }
        let result = self.inner.put_opts(location, payload, opts).await;
        if armed == Some(PanicAt::AfterPut(number)) && result.is_ok() {
            self.state.lock().0 = None;
            panic!("injected panic after put {number} to {location}");
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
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
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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

/// A commit of a batch sent from elsewhere whose task panics at `at`, counted
/// in the puts of a like commit, is answered as `first_answer` (`None` for an
/// unknown outcome), and a resend of the same batch then resolves as
/// `resolved`: it commits the batch once, or finds it committed, nothing of it
/// stays held, and the table holds each row once.
async fn a_panicked_commit_resolves_on_resend(
    name: &'static str,
    at: impl Fn(usize) -> PanicAt,
    first_answer: Option<StagedCommit>,
    resolved: StagedCommit,
) {
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        name,
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let reference = stage_as(provider, &[2], "reference", 1).await.encode();
    let bytes = stage_as(provider, &[10, 11], "a", 1).await.encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    // The puts of a commit like the one that panics.
    store.arm(None);
    assert_eq!(
        commit_encoded(provider, &reference)
            .await
            .expect("the reference batch commits"),
        StagedCommit::Committed { rows: 1 }
    );
    let puts = store.puts();
    assert!(!puts.is_empty(), "precondition: a commit puts its record");
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the reference commit's maintenance");

    let at = at(puts.len());
    store.arm(Some(at));
    let first = {
        let table = provider.clone_for_write();
        let bytes = bytes.clone();
        tokio::spawn(async move { commit_encoded(&table, &bytes).await })
    }
    .await
    .expect("the first attempt's task");
    // The panic stops the commit of the record that carries the batch: the
    // record's outcome is read back from the head, and the batch is answered
    // as committed when its files are named, with its outcome unknown
    // otherwise.
    match first_answer {
        Some(committed) => assert_eq!(
            first.expect("the first attempt reads its commit back"),
            committed
        ),
        None => assert!(
            matches!(
                &first,
                Err(Error::Catalog { source }) if source.to_string().contains("is unknown")
                    && source.to_string().contains("the commit stopped while it was being sent")
            ),
            "the first attempt's outcome is unknown, got: {first:?}"
        ),
    }
    assert!(
        store.state.lock().0.is_none(),
        "precondition: the panic was injected at {at:?}; puts: {:#?}",
        store.puts()
    );
    store.arm(None);

    let resend = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        commit_encoded(provider, &bytes),
    )
    .await
    .expect("the resend is answered");
    assert_eq!(resend.expect("the resend resolves"), resolved);
    assert_eq!(
        commit_encoded(provider, &bytes)
            .await
            .expect("a further resend"),
        StagedCommit::AlreadyCommitted { position: 1 }
    );
    assert_eq!(
        held(provider),
        std::collections::HashSet::new(),
        "nothing of the batch is held once it resolved"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1), slice_position("reference", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 10, 11])
    );
}

/// [`a_panicked_commit_resolves_on_resend`], panicking before the commit's
/// first put: nothing of the batch is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_panicking_before_it_publishes_resolves_on_resend() {
    a_panicked_commit_resolves_on_resend(
        "staged_panic_before",
        |_| PanicAt::BeforePut(1),
        None,
        StagedCommit::Committed { rows: 2 },
    )
    .await;
}

/// [`a_panicked_commit_resolves_on_resend`], panicking once the commit's
/// last put is applied: the batch is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_panicking_after_it_publishes_resolves_on_resend() {
    a_panicked_commit_resolves_on_resend(
        "staged_panic_after",
        PanicAt::AfterPut,
        Some(StagedCommit::Committed { rows: 2 }),
        StagedCommit::AlreadyCommitted { position: 1 },
    )
    .await;
}

/// The conditional writes of the dataset's head among `store`'s puts since it
/// was last armed: one per record its log committed.
fn head_writes(store: &PanicStore) -> Vec<String> {
    store
        .puts()
        .into_iter()
        .filter(|put| put.contains("Update("))
        .collect()
}

/// Send each batch encoded in `sent` to `provider` from a task of its own
/// while this test holds the table's write lock, release the lock once every
/// batch is queued, so one round takes them all, and return each commit's
/// answer, in `sent`'s order.
async fn commit_together(
    provider: &CayenneTableProvider,
    sent: &[Vec<u8>],
) -> Vec<Result<StagedCommit>> {
    commit_together_after(provider, sent, async {}).await
}

/// [`commit_together`], running `before_release` once every batch is queued
/// and before the lock is released.
async fn commit_together_after(
    provider: &CayenneTableProvider,
    sent: &[Vec<u8>],
    before_release: impl std::future::Future<Output = ()>,
) -> Vec<Result<StagedCommit>> {
    let commits = send_together(provider, sent, before_release).await;
    let mut answers = Vec::with_capacity(commits.len());
    for commit in commits {
        answers.push(commit.await.expect("the commit's task"));
    }
    answers
}

/// Send each batch encoded in `sent` as [`commit_together`] does, run
/// `before_release` once every batch is queued, release the lock, and return
/// the commits' tasks, in `sent`'s order, without waiting for their answers.
async fn send_together(
    provider: &CayenneTableProvider,
    sent: &[Vec<u8>],
    before_release: impl std::future::Future<Output = ()>,
) -> Vec<tokio::task::JoinHandle<Result<StagedCommit>>> {
    let held = provider.write_lock_arc().lock_owned().await;
    let commits: Vec<_> = sent
        .iter()
        .map(|bytes| {
            let table = provider.clone_for_write();
            let bytes = bytes.clone();
            tokio::spawn(async move { commit_encoded(&table, &bytes).await })
        })
        .collect();
    // The commit that takes the lock next carries every batch queued by then.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while provider.staged_commits.queued() < sent.len() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("every batch is queued");
    before_release.await;
    drop(held);
    commits
}

/// Batches of several slices sent at once commit together: sent while
/// another write holds the table's write lock, they wait for it, and the
/// commit that takes it next records all of them in one record of the
/// dataset's log, one conditional write of its head, instead of one record
/// each. Each batch is answered as committed with its own rows, the table
/// holds each row once, and each slice's position is its batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_sent_together_commit_in_one_record() {
    const SLICES: i64 = 8;
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_together",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let mut sent = Vec::new();
    for slice in 0..SLICES {
        let ids = [100 + 2 * slice, 101 + 2 * slice];
        sent.push(
            stage_as(provider, &ids, &format!("s{slice}"), 1)
                .await
                .encode(),
        );
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    store.arm(None);
    let answers = commit_together(provider, &sent).await;
    for answer in answers {
        assert_eq!(
            answer.expect("each batch commits"),
            StagedCommit::Committed { rows: 2 }
        );
    }
    let records = head_writes(&store);
    assert_eq!(
        records.len(),
        1,
        "{SLICES} batches sent together commit in one record: {records:#?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        (0..SLICES)
            .map(|slice| slice_position(&format!("s{slice}"), 1))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of(std::iter::once(1).chain(100..100 + 2 * SLICES))
    );
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        rows_of(std::iter::once(1).chain(100..100 + 2 * SLICES)),
        "a restart reads the batches the one record committed"
    );
}

/// A slice's next batch sent with its predecessor commits behind it in the
/// same record, even when it reaches the publisher first, and the
/// predecessor sent twice commits once: its second copy is answered as
/// already committed through the batch committed ahead of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slices_next_batch_commits_behind_its_predecessor_in_one_record() {
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_behind",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let first = stage_as(provider, &[10, 11], "a", 1).await.encode();
    let second = stage_as(provider, &[20], "a", 2).await.encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    store.arm(None);
    let answers = commit_together(provider, &[second, first.clone(), first]).await;
    let answers: Vec<StagedCommit> = answers
        .into_iter()
        .map(|answer| answer.expect("each send is answered"))
        .collect();
    assert_eq!(answers[0], StagedCommit::Committed { rows: 1 });
    let mut copies = vec![answers[1], answers[2]];
    copies.sort_by_key(|answer| matches!(answer, StagedCommit::AlreadyCommitted { .. }));
    assert_eq!(
        copies,
        vec![
            StagedCommit::Committed { rows: 2 },
            StagedCommit::AlreadyCommitted { position: 1 }
        ]
    );
    let records = head_writes(&store);
    assert_eq!(records.len(), 1, "one record: {records:#?}");
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 20])
    );
}

/// `fresh`'s declaration with the files of the committed batch `named` added,
/// as batch `number` of `slice`: every file is in storage with its
/// statistics, so the batch passes the checks made before it is recorded,
/// and one of its files is already part of the dataset, so recording it
/// refuses it.
fn naming_a_committed_file(named: &[u8], fresh: &[u8], slice: &str, number: u64) -> StagedBatch {
    let named = StagedBatch::decode(named).expect("decode the committed batch");
    let mut batch = redeclared(fresh, slice, number);
    batch.rows += named.rows;
    batch.files.extend(named.files);
    batch.files.sort_by(|a, b| a.name.cmp(&b.name));
    batch.ndv_sketches = None;
    batch
}

/// The reason a batch naming `named`'s first file is refused with.
fn already_part_of_the_dataset(named: &[u8]) -> String {
    let named = StagedBatch::decode(named).expect("decode the committed batch");
    format!(
        "its file '{}' is already part of the dataset",
        names(&named)[0]
    )
}

/// Whether `answer` is one its sender cannot tell committed or not, and so
/// resolves by sending the batch again: an error that is not one of the
/// definite refusals.
fn outcome_unknown(answer: &Result<StagedCommit>) -> bool {
    matches!(
        answer,
        Err(error) if !matches!(
            error,
            Error::StagedAppendUnsupported { .. }
                | Error::StagedBatchRefused { .. }
                | Error::StagedBatchUndecodable { .. }
                | Error::StagedBatchOutOfOrder { .. }
                | Error::StagedBatchNotPublisher { .. }
        )
    )
}

/// Two copies of one batch sent together, the first refused when its record
/// is built (it names a file the dataset already holds): the second, never
/// checked on its own, is not answered as already committed, since nothing of
/// the batch committed. A resend of the batch as staged then commits it once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_a_batch_refused_in_its_record_is_not_answered_as_committed() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_copy_refused", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let named = stage_as(&replica, &[10, 11], "named", 1).await.encode();
    assert_eq!(
        commit_encoded(provider, &named)
            .await
            .expect("commit named/1"),
        StagedCommit::Committed { rows: 2 }
    );
    let fresh = stage_as(&replica, &[20], "a", 1).await.encode();
    let overlapping = naming_a_committed_file(&named, &fresh, "a", 1).encode();

    let answers = commit_together(provider, &[overlapping.clone(), overlapping]).await;
    eprintln!("answers: {answers:?}");
    let refused = already_part_of_the_dataset(&named);
    let (first, copy): (Vec<_>, Vec<_>) = answers.iter().partition(|answer| {
        matches!(answer, Err(Error::StagedBatchRefused { reason, .. }) if reason == &refused)
    });
    assert_eq!(first.len(), 1, "one copy is refused: {answers:?}");
    assert!(
        copy.len() == 1 && outcome_unknown(copy[0]),
        "the other copy is not answered as committed, nor refused unchecked: {answers:?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("named", 1)],
        "slice 'a' committed nothing"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );

    assert_eq!(
        commit_encoded(provider, &fresh)
            .await
            .expect("resend a/1 as staged"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1), slice_position("named", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 20])
    );
}

/// A slice's batch refused when its record is built (it names a file the
/// dataset already holds) stops the slice in that record: its next batch,
/// sent with it and accepted behind it, is not recorded, so the slice's
/// position never passes a batch that did not commit, and the next batch is
/// answered as out of order. Resent in order, the slice's batches then
/// commit once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_behind_one_refused_in_its_record_is_not_committed() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_behind_refused", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let named = stage_as(&replica, &[10, 11], "named", 1).await.encode();
    assert_eq!(
        commit_encoded(provider, &named)
            .await
            .expect("commit named/1"),
        StagedCommit::Committed { rows: 2 }
    );
    let fresh = stage_as(&replica, &[20], "a", 1).await.encode();
    let overlapping = naming_a_committed_file(&named, &fresh, "a", 1).encode();
    let second = stage_as(&replica, &[30], "a", 2).await.encode();

    let answers = commit_together(provider, &[overlapping, second.clone()]).await;
    eprintln!("answers: {answers:?}");
    let refused = already_part_of_the_dataset(&named);
    assert!(
        matches!(&answers[0], Err(Error::StagedBatchRefused { reason, .. }) if reason == &refused),
        "a/1 is refused for naming a committed file: {answers:?}"
    );
    assert!(
        matches!(
            &answers[1],
            Err(Error::StagedBatchOutOfOrder { slice, number: 2, position: 0, .. }) if slice == "a"
        ),
        "a/2 is not committed behind the refused a/1: {answers:?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("named", 1)],
        "slice 'a' committed nothing"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );

    for (bytes, expected) in [
        (&fresh, StagedCommit::Committed { rows: 1 }),
        (&second, StagedCommit::Committed { rows: 1 }),
        (&fresh, StagedCommit::AlreadyCommitted { position: 2 }),
        (&second, StagedCommit::AlreadyCommitted { position: 2 }),
    ] {
        assert_eq!(
            commit_encoded(provider, bytes)
                .await
                .expect("resend in order"),
            expected
        );
    }
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2), slice_position("named", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 20, 30])
    );
}

/// The tries one commit makes to write its record's head before its outcome
/// is unknown.
const HEAD_WRITE_TRIES: usize = 3;

/// Batches of several slices, a slice's next batch and a second copy of a
/// batch, sent together, whose one record fails to write the dataset's head
/// (before the write reaches the store, or once the store applied it, when
/// `applied`), with no retry of the write, so the record's outcome is read
/// back: every batch is answered by what its record did, read back,
/// or with an unknown outcome, never as committed when it is not, nor as
/// refused. Each batch sent again in order then commits exactly once.
async fn a_failed_record_of_several_batches_resolves_on_resend(name: &'static str, applied: bool) {
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        name,
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            publish_attempts: 0,
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let s0 = stage_as(&replica, &[100], "s0", 1).await.encode();
    let s1 = stage_as(&replica, &[101], "s1", 1).await.encode();
    let a1 = stage_as(&replica, &[110, 111], "a", 1).await.encode();
    let a2 = stage_as(&replica, &[120], "a", 2).await.encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let all = rows_of([1, 100, 101, 110, 111, 120]);

    // The record's head write fails on every try its commit makes, and no
    // retry of the record's publish follows, so its outcome is read back.
    // Applied, its first try is its commit, which the read back finds.
    store.arm(Some(PanicAt::FailHeadWrites {
        applied,
        count: if applied { 1 } else { HEAD_WRITE_TRIES },
    }));
    let sent = [s0.clone(), s1.clone(), a1.clone(), a2.clone(), a1.clone()];
    let started = std::time::Instant::now();
    let answers = commit_together(provider, &sent).await;
    eprintln!(
        "answers after {:?} (head write applied: {applied}): {answers:#?}",
        started.elapsed()
    );
    assert!(
        store.state.lock().0.is_none(),
        "precondition: the record's head writes failed as armed: {:#?}",
        store.puts()
    );
    store.arm(None);

    // Each batch sent again, in order, until its outcome is known, as a
    // sender does after an unknown outcome.
    let mut resent = Vec::new();
    for bytes in &sent {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let answer = commit_encoded(provider, bytes).await;
            if let Ok(answer) = answer {
                resent.push(answer);
                break;
            }
            assert!(
                outcome_unknown(&answer) && tokio::time::Instant::now() < deadline,
                "a resend resolves within 60 s, got: {answer:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    eprintln!("resent after {:?}: {resent:?}", started.elapsed());
    // One record: either it committed every batch, and every resend finds
    // its batch committed, or none, and every resend commits its batch.
    let record_landed = vec![
        StagedCommit::AlreadyCommitted { position: 1 },
        StagedCommit::AlreadyCommitted { position: 1 },
        StagedCommit::AlreadyCommitted { position: 2 },
        StagedCommit::AlreadyCommitted { position: 2 },
        StagedCommit::AlreadyCommitted { position: 2 },
    ];
    let record_lost = vec![
        StagedCommit::Committed { rows: 1 },
        StagedCommit::Committed { rows: 1 },
        StagedCommit::Committed { rows: 2 },
        StagedCommit::Committed { rows: 1 },
        StagedCommit::AlreadyCommitted { position: 2 },
    ];
    assert!(
        resent == record_landed || resent == record_lost,
        "the resends find the record committed whole or not at all: {resent:?}"
    );
    let landed = resent == record_landed;
    if applied {
        assert!(
            landed,
            "a head write the store applied is the record's commit"
        );
    }

    // Each first answer is the record's outcome or unknown: never committed
    // for a record that did not commit, nor refused.
    // s0/1, s1/1 and a/2 hold one row each.
    for index in [0, 1, 3] {
        let answer = &answers[index];
        assert!(
            outcome_unknown(answer)
                || (landed && answer.as_ref().ok() == Some(&StagedCommit::Committed { rows: 1 })),
            "batch {index} is answered by the record's outcome (landed: {landed}) or as unknown: {answers:#?}"
        );
    }
    let copies = [&answers[2], &answers[4]];
    let first_copy_committed = copies
        .iter()
        .any(|answer| answer.as_ref().ok() == Some(&StagedCommit::Committed { rows: 2 }));
    for answer in copies {
        assert!(
            outcome_unknown(answer)
                || (landed
                    && (answer.as_ref().ok() == Some(&StagedCommit::Committed { rows: 2 })
                        || (first_copy_committed
                            && answer.as_ref().ok()
                                == Some(&StagedCommit::AlreadyCommitted { position: 1 })))),
            "each copy of a/1 is answered by the record's outcome or as unknown, the second as already committed only when the first committed: {answers:#?}"
        );
    }

    assert_eq!(
        held(provider),
        std::collections::HashSet::new(),
        "nothing of the batches is held once they resolved"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![
            slice_position("a", 2),
            slice_position("s0", 1),
            slice_position("s1", 1)
        ]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        all
    );
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        all,
        "a restart reads each batch once"
    );
}

/// [`a_failed_record_of_several_batches_resolves_on_resend`], the head write
/// failing before it reaches the store: nothing committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_of_several_batches_failing_before_its_head_write_resolves_on_resend() {
    a_failed_record_of_several_batches_resolves_on_resend("staged_record_failed_before", false)
        .await;
}

/// [`a_failed_record_of_several_batches_resolves_on_resend`], the head write
/// failing once the store applied it: every batch committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_of_several_batches_failing_after_its_head_write_resolves_on_resend() {
    a_failed_record_of_several_batches_resolves_on_resend("staged_record_failed_after", true).await;
}

/// Removes the process-global encode budget a test installed, when dropped.
struct InstalledEncodeBudget;

impl Drop for InstalledEncodeBudget {
    fn drop(&mut self) {
        crate::provider::write_budget::clear_global_encode_budget();
    }
}

/// A store that holds the next PUT of a data file until released, and says
/// when that PUT has arrived.
#[derive(Debug)]
struct HeldDataPut {
    inner: Arc<dyn ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl HeldDataPut {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: std::sync::atomic::AtomicBool::new(false),
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }

    /// Hold the next PUT of a `.vortex` file.
    fn hold_next(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release(&self) {
        self.release.add_permits(1);
    }
}

impl std::fmt::Display for HeldDataPut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldDataPut")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldDataPut {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if location.extension() == Some("vortex")
            && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.arrived.notify_one();
            self.release
                .acquire()
                .await
                .expect("the release semaphore is never closed")
                .forget();
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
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
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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

/// An encode permit pays for encoding, not for the upload: on a budget of one
/// permit, a second staged write encodes and uploads while the first one's
/// file is still on its way to the store. Held across the upload, the permit
/// made the second wait out the first's PUT. Both batches then commit, and the
/// table holds each row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_write_holds_no_encode_permit_while_its_file_uploads() {
    // Dropped after `_installed`, which removes the budget first.
    let _serialized = crate::provider::write_budget::GLOBAL_ENCODE_BUDGET_TEST_LOCK
        .lock()
        .await;
    crate::provider::write_budget::set_global_encode_concurrency(1);
    let _installed = InstalledEncodeBudget;

    let ctx = SessionContext::new();
    let store = Arc::new(HeldDataPut::new(Arc::new(InMemory::new())));
    let fixture = Fixture::in_bucket(
        "staged_upload_holds_no_permit",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;

    store.hold_next();
    let first = fixture.stage(&[1, 2, 3]);
    tokio::pin!(first);
    tokio::select! {
        _ = &mut first => panic!("the first write finished while its file's PUT is held"),
        () = store.arrived.notified() => {}
    }
    let second = tokio::time::timeout(Duration::from_secs(10), fixture.stage(&[4, 5, 6]))
        .await
        .expect("the second write waited for the encode permit the first held while uploading");
    store.release();
    let first = tokio::time::timeout(Duration::from_secs(10), first)
        .await
        .expect("the first write finishes once its PUT is released");

    fixture.commit(first).await;
    fixture.commit(second).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(1..=6),
        "each staged row once"
    );
}

/// A staged batch is one encode stream, so one file, however large it is
/// next to the encode shard unit and however many encoders the table's writes
/// may use: the stager runs its batches side by side, and a batch split across
/// encoders would give compaction more, smaller files to merge (four per batch
/// under the default write concurrency).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_is_one_encode_stream_and_one_file() {
    let ctx = SessionContext::new();
    // The write concurrency a table's tuning sets (4 in a default deployment),
    // which a staged write ignores: it encodes on the one stream it is given.
    let fixture = Fixture::with_config(
        "staged_batch_one_file",
        &ctx,
        VortexConfig {
            write_concurrency: Some(4),
            ..VortexConfig::default()
        },
    )
    .await;
    assert_eq!(
        fixture.provider.snapshot_write_concurrency(1),
        4,
        "premise: the table's writes fan out to 4 encode shards at one target partition"
    );

    // 2.5 million rows of two `Int64`s in 10 record batches, as a staged batch
    // carries one per export: 40 MB in memory, more than two encode shard units
    // (16 MiB at the default target file size). A sized write deals the record
    // batches out to its encoders, so it would write a file per encoder.
    let count: i64 = 2_500_000;
    let ids: Vec<i64> = (0..count).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let chunk = ids.len() / 10;
    let batches: Vec<RecordBatch> = ids
        .chunks(chunk)
        .zip(values.chunks(chunk))
        .map(|(ids, values)| id_value_batch(schema(), ids, values))
        .collect();
    assert_eq!(batches.len(), 10, "premise: ten record batches");
    assert!(
        batches
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum::<usize>()
            > 2 * 16 * 1024 * 1024,
        "premise: the batch is more than two encode shard units"
    );
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(batches.into_iter().map(Ok)),
    ));
    // The shape the table's own last write recorded, which staging must leave
    // as it is, neither overwritten nor cleared.
    let table_write_shape = pack_write_shape(4, WriteShapeDecision::ConcurrencyBounded);
    fixture
        .provider
        .last_write_shape
        .store(table_write_shape, std::sync::atomic::Ordering::Relaxed);
    let staged = fixture
        .provider
        .stage_append_files(
            stream,
            StagedBatchId {
                slice: "large".to_string(),
                number: 1,
            },
        )
        .await
        .expect("stage the batch");

    assert_eq!(
        names(&staged).len(),
        1,
        "the batch is one file: {:?}",
        names(&staged)
    );
    assert_eq!(
        fixture
            .provider
            .last_write_shape
            .load(std::sync::atomic::Ordering::Relaxed),
        table_write_shape,
        "a staged write records no write shape: its one encoder says nothing about how the table's own writes are sharded"
    );
    fixture.commit(staged).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(ids),
    );
}

/// A staged write asks the encode budget for its one encoder's permit, not
/// the table's whole write concurrency: of a free budget of 4 it leaves 3, so
/// other writes can run beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_write_asks_for_one_encode_permit() {
    // Dropped after `_installed`, which removes the budget first.
    let _serialized = crate::provider::write_budget::GLOBAL_ENCODE_BUDGET_TEST_LOCK
        .lock()
        .await;
    crate::provider::write_budget::set_global_encode_concurrency(4);
    let _installed = InstalledEncodeBudget;

    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_small_write_shards", &ctx).await;
    assert_eq!(
        fixture.provider.snapshot_write_concurrency(4),
        4,
        "premise: the table's writes may fan out to 4 encode shards"
    );
    let rows = 500_000;
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![Ok(id_value_batch_for_range(schema(), 1, rows))]),
    ));
    let staged = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fewest_free = std::thread::spawn({
        let staged = Arc::clone(&staged);
        move || {
            let mut fewest = u64::MAX;
            while !staged.load(std::sync::atomic::Ordering::SeqCst) {
                let free = crate::provider::write_budget::encode_budget_snapshot()
                    .expect("the budget is installed")
                    .available;
                fewest = fewest.min(free);
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
            fewest
        }
    });
    let batch = fixture
        .provider
        .stage_append_files(
            stream,
            StagedBatchId {
                slice: "small".to_string(),
                number: 1,
            },
        )
        .await
        .expect("stage the batch");
    staged.store(true, std::sync::atomic::Ordering::SeqCst);

    assert_eq!(
        unpack_write_shape(
            fixture
                .provider
                .last_write_shape
                .load(std::sync::atomic::Ordering::Relaxed)
        )
        .0,
        0,
        "a staged write records no write shape: its one encoder says nothing about how the table's own writes are sharded"
    );
    assert_eq!(
        fewest_free.join().expect("the sampling thread"),
        3,
        "the write takes one permit of the 4"
    );
    assert_eq!(names(&batch).len(), 1, "one file: {:?}", names(&batch));
    fixture.commit(batch).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(1..=rows),
    );

    // And it does take that permit: with the whole budget held, it waits, and
    // once the budget is released the same write goes on to stage its batch.
    // A delta acquire takes what is free after a bounded wait, so the whole
    // budget is taken only once every permit is back.
    let free = || {
        crate::provider::write_budget::encode_budget_snapshot()
            .expect("the budget is installed")
            .available
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while free() < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every encode permit is returned once the commit is done");
    let all = crate::provider::write_budget::acquire_encode_permits(
        4,
        crate::provider::delta_encoding::WriteClass::Delta,
        false,
        crate::provider::write_budget::DELTA_FULL_WIDTH_WAIT,
    )
    .await
    .expect("the budget is installed");
    assert_eq!(free(), 0, "premise: the whole budget is held");
    let blocked_ids = [rows + 1];
    let blocked = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![Ok(id_value_batch(
            schema(),
            &blocked_ids,
            &[(rows + 1) * 10],
        ))]),
    ));
    let mut waiting = Box::pin(fixture.provider.stage_append_files(
        blocked,
        StagedBatchId {
            slice: "small".to_string(),
            number: 2,
        },
    ));
    assert!(
        tokio::time::timeout(
            crate::provider::write_budget::DELTA_FULL_WIDTH_WAIT * 3,
            &mut waiting
        )
        .await
        .is_err(),
        "a staged write with no encode permit free must wait for one, not encode without it"
    );
    drop(all);
    let staged = tokio::time::timeout(
        crate::provider::write_budget::DELTA_FULL_WIDTH_WAIT * 3,
        waiting,
    )
    .await
    .expect("the waiting write stages once a permit is free")
    .expect("stage the batch");
    assert_eq!(names(&staged).len(), 1, "one file: {:?}", names(&staged));
    fixture.commit(staged).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(1..=rows + 1),
    );
}

/// A table's write that asks for more encode permits than are free: into a table
/// without a primary key it starts at once on what is free, and into a keyed one
/// it waits `DELTA_FULL_WIDTH_WAIT` for the rest first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_keyed_tables_write_waits_for_its_full_width() {
    use crate::provider::write_budget::{DELTA_FULL_WIDTH_WAIT, LAST_DELTA_WIDTH_WAIT};

    let _serialized = crate::provider::write_budget::GLOBAL_ENCODE_BUDGET_TEST_LOCK
        .lock()
        .await;
    let _installed = InstalledEncodeBudget;
    let config = VortexConfig {
        // Encode shards of 1 MiB, so the write below asks for all 4.
        target_vortex_file_size_mb: 1,
        write_concurrency: Some(4),
        ..Fixture::staging_every_append(VortexConfig::default())
    };
    let ctx = SessionContext::new();
    let plain = Fixture::with_config("width_wait_plain", &ctx, config.clone()).await;
    let (keyed, _catalog, _tmp) =
        create_cdc_upsert_table_with_vortex_config("width_wait_keyed", ctx.runtime_env(), config)
            .await;
    let rows = 400_000;
    for (provider, name, waits) in [
        (&plain.provider, plain.name, Duration::ZERO),
        (&keyed, "width_wait_keyed", DELTA_FULL_WIDTH_WAIT),
    ] {
        // A write into an empty table is a bulk load, which has its own rules.
        insert_batch(provider, id_value_batch_for_range(schema(), 0, 1)).await;
        crate::provider::write_budget::set_global_encode_concurrency(4);
        let held = crate::provider::write_budget::acquire_encode_permits(
            1,
            crate::provider::delta_encoding::WriteClass::Maintenance,
            false,
            DELTA_FULL_WIDTH_WAIT,
        )
        .await
        .expect("the budget is installed");
        LAST_DELTA_WIDTH_WAIT.lock().take();
        insert_batch(provider, id_value_batch_for_range(schema(), 1, rows)).await;
        drop(held);
        assert_eq!(
            unpack_write_shape(
                provider
                    .last_write_shape
                    .load(std::sync::atomic::Ordering::Relaxed)
            )
            .0,
            4,
            "premise: the write into {name} asks for 4 permits"
        );
        assert_eq!(
            LAST_DELTA_WIDTH_WAIT.lock().take(),
            Some(waits),
            "the wait of the write into {name}"
        );
        let found = collect_id_value_pairs(&ctx, provider, name).await;
        let expected: Vec<(i64, i64)> = (0..=rows).map(|id| (id, id * 10)).collect();
        assert!(found == expected, "{name} holds every row once");
    }
}

/// A store that counts the size reads (`HEAD`s) of data files, each delayed
/// by [`SizeReadStore::DELAY`] as an object store's round trip is: those
/// issued before [`SizeReadStore::arm`] and those issued after it.
#[derive(Debug)]
struct SizeReadStore {
    inner: Arc<dyn ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    /// When armed, hand the test a handle that releases the pending size read.
    hold_after_arm: Option<tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>>,
    before: std::sync::atomic::AtomicUsize,
    after: std::sync::atomic::AtomicUsize,
}

impl SizeReadStore {
    const DELAY: std::time::Duration = std::time::Duration::from_millis(20);

    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: std::sync::atomic::AtomicBool::new(false),
            hold_after_arm: None,
            before: std::sync::atomic::AtomicUsize::new(0),
            after: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Count from zero, as reads before [`Self::arm`].
    fn reset(&self) {
        self.armed.store(false, std::sync::atomic::Ordering::SeqCst);
        self.before.store(0, std::sync::atomic::Ordering::SeqCst);
        self.after.store(0, std::sync::atomic::Ordering::SeqCst);
    }

    /// Count the reads from now on as after.
    fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// `(before, after)` [`Self::arm`].
    fn reads(&self) -> (usize, usize) {
        (
            self.before.load(std::sync::atomic::Ordering::SeqCst),
            self.after.load(std::sync::atomic::Ordering::SeqCst),
        )
    }
}

impl std::fmt::Display for SizeReadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SizeReadStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SizeReadStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if options.head && location.extension() == Some("vortex") {
            let counter = if self.armed.load(std::sync::atomic::Ordering::SeqCst) {
                if let Some(hold) = &self.hold_after_arm {
                    let (release, wait) = tokio::sync::oneshot::channel();
                    if hold.send(release).await.is_ok() {
                        let _ = wait.await;
                    }
                }
                &self.after
            } else {
                &self.before
            };
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Self::DELAY).await;
        }
        self.inner.get_opts(location, options).await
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
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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

/// A round of unstamped batches sent together reads none of their files'
/// sizes while it holds the write lock: each batch's sizes are read when it arrives,
/// before it queues for the lock, so the round costs its record and commit
/// whatever its number of batches. Every batch still commits, with its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_reads_no_file_size_under_the_write_lock() {
    const SLICES: i64 = 8;
    let ctx = SessionContext::new();
    let store = Arc::new(SizeReadStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_sizes_off_lock",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let mut sent = Vec::new();
    let mut files = 0;
    for slice in 0..SLICES {
        let ids = [100 + 2 * slice, 101 + 2 * slice];
        let batch = unstamped(stage_as(provider, &ids, &format!("s{slice}"), 1).await);
        files += batch.files.len();
        sent.push(batch.encode());
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    store.reset();
    let answers = commit_together_after(provider, &sent, async { store.arm() }).await;
    for answer in answers {
        assert_eq!(
            answer.expect("each batch commits"),
            StagedCommit::Committed { rows: 2 }
        );
    }
    let (before, under_lock) = store.reads();
    assert_eq!(
        (before, under_lock),
        (files, 0),
        "each of the {files} files' size is read once as its batch arrives, and none while the round holds the write lock"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of(std::iter::once(1).chain(100..100 + 2 * SLICES))
    );
}

/// A file of an unstamped batch removed by this process after the batch
/// arrived, while it waits for the write lock, is still seen at the commit: a batch whose file
/// was deleted is refused as incomplete and one whose file was replaced by
/// another size as not matching its declaration, neither adds a row, and a
/// batch sent with them whose files are untouched commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_removed_after_its_batch_arrived_is_still_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_removed_after_arrival", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let deleted = unstamped(stage_as(provider, &[10, 11, 12], "deleted", 1).await);
    let resized = unstamped(stage_as(provider, &[20, 21], "resized", 1).await);
    let kept = unstamped(stage_as(provider, &[30], "kept", 1).await);
    let deleted_key = fixture.file_key(deleted.files.first().expect("the batch has a file"));
    let resized_key = fixture.file_key(resized.files.first().expect("the batch has a file"));
    let sent = [deleted.encode(), resized.encode(), kept.encode()];
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    // Through the table's own store, as this process's sweeps and discards
    // delete, once every batch has arrived and waits for the lock.
    let table_store = Arc::clone(
        &provider
            .require_object_store()
            .expect("the table has a store")
            .store,
    );
    let answers = commit_together_after(provider, &sent, async {
        table_store
            .delete(&deleted_key)
            .await
            .expect("delete a file of the first batch");
        table_store
            .delete(&resized_key)
            .await
            .expect("delete a file of the second batch");
        table_store
            .put(&resized_key, bytes::Bytes::from_static(b"short").into())
            .await
            .expect("write the second batch's file again at another size");
    })
    .await;
    let [deleted, resized, kept]: [Result<StagedCommit>; 3] =
        answers.try_into().expect("three answers");
    let deleted = deleted.expect_err("a batch whose file was deleted is refused");
    assert!(
        matches!(&deleted, Error::StagedBatchRefused { rows: 3, reason, .. } if reason.contains("not in storage")),
        "refused as incomplete, got: {deleted}"
    );
    let resized = resized.expect_err("a batch whose file changed size is refused");
    assert!(
        matches!(&resized, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("is 5 bytes in storage")),
        "refused as not matching its declaration, got: {resized}"
    );
    assert_eq!(
        kept.expect("the untouched batch commits"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 30]),
        "the refused batches add no rows"
    );
}

/// A batch staged by this release carries its stamp and commits from its
/// declaration: none of its files' sizes is read, as it arrives or under the
/// write lock. The same number of batches sent unstamped, as a stager of an
/// earlier release sends them, have each file read once as they arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stamped_batch_reads_none_of_its_files() {
    const SLICES: i64 = 4;
    let ctx = SessionContext::new();
    let store = Arc::new(SizeReadStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_stamped_unread",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let mut stamped = Vec::new();
    let mut sent_unstamped = Vec::new();
    let mut unstamped_files = 0;
    for slice in 0..SLICES {
        let batch = stage_as(&replica, &[100 + slice], &format!("s{slice}"), 1).await;
        assert!(
            batch.written_not_before_ms.is_some(),
            "precondition: the replica stamps its batch"
        );
        stamped.push(batch.encode());
        let batch = unstamped(stage_as(&replica, &[200 + slice], &format!("u{slice}"), 1).await);
        unstamped_files += batch.files.len();
        sent_unstamped.push(batch.encode());
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    store.reset();
    for answer in commit_together_after(provider, &stamped, async { store.arm() }).await {
        assert_eq!(
            answer.expect("each stamped batch commits"),
            StagedCommit::Committed { rows: 1 }
        );
    }
    assert_eq!(store.reads(), (0, 0), "no stamped batch's file is read");
    // The first round is done, retirement step included, before the store
    // counts the reads of the second.
    after_the_round(provider).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the first round's maintenance");

    store.reset();
    for answer in commit_together_after(provider, &sent_unstamped, async { store.arm() }).await {
        assert_eq!(
            answer.expect("each unstamped batch commits"),
            StagedCommit::Committed { rows: 1 }
        );
    }
    assert_eq!(
        store.reads(),
        (unstamped_files, 0),
        "each of the {unstamped_files} unstamped files is read once, as its batch arrives"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of(
            std::iter::once(1)
                .chain(100..100 + SLICES)
                .chain(200..200 + SLICES)
        )
    );
}

/// A batch's stamp is when the store wrote the oldest of its files, read
/// from the store, on the writer and on a replica; a batch staged next within
/// `STAMP_REFRESH` carries a stamp from those reads, no later than the store
/// wrote its own files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_stamp_is_no_later_than_its_files() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_stamp_bound", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let written = |batch: &StagedBatch| {
        let keys: Vec<ObjectStorePath> = batch
            .files
            .iter()
            .map(|file| fixture.file_key(file))
            .collect();
        let bucket = Arc::clone(&fixture.bucket);
        async move {
            let mut times = Vec::new();
            for key in keys {
                times.push(
                    bucket
                        .head(&key)
                        .await
                        .expect("the batch's file is stored")
                        .last_modified
                        .timestamp_millis(),
                );
            }
            times
        }
    };
    for (stager, first, next) in [(provider, [10, 11], [12]), (&replica, [20, 21], [22])] {
        let batch = stage_on(stager, &first).await;
        let stamp = batch
            .written_not_before_ms
            .expect("a staged batch is stamped");
        let times = written(&batch).await;
        assert_eq!(
            Some(stamp),
            times.iter().copied().min(),
            "the first batch is stamped with when the store wrote its oldest file"
        );
        // A store clock tick between the two batches' files.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let following = stage_on(stager, &next).await;
        let next_stamp = following
            .written_not_before_ms
            .expect("a staged batch is stamped");
        let next_times = written(&following).await;
        assert!(
            next_times.iter().all(|written| next_stamp < *written),
            "the next batch's stamp {next_stamp} is before the store wrote its files at {next_times:?}"
        );
        assert!(
            next_stamp >= stamp,
            "the next batch's stamp {next_stamp} is no earlier than the first's {stamp}"
        );
        fixture.commit(batch).await;
        fixture.commit(following).await;
    }
}

/// A stamped batch is refused once its stamp trails the newest time an
/// orphan sweep of the writer measured file ages against by more than
/// `STAMP_MAX_AGE`, ten minutes under the sweep's age floor: its files may
/// be older than the floor, and swept. The refusal is definite, advances no
/// slice and adds no rows; the same batch stamped exactly that far behind
/// commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_stamped_too_long_before_a_sweep_is_refused() {
    const MAX_AGE_MS: i64 = 50 * 60 * 1000;
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_stamp_too_old", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let bytes = stage_as(&replica, &[10, 11], "a", 1).await.encode();
    // Another commit moves the log head on; the sweep then measures against it.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    provider.wait_for_orphan_sweep().await;
    let sweep = provider
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    assert_eq!(
        sweep.retired,
        Vec::<String>::new(),
        "precondition: no file is past the default age floor"
    );
    let swept = provider.swept_store_time().await.expect("the sweep's time");
    let stamp = StagedBatch::decode(&bytes)
        .expect("decode")
        .written_not_before_ms
        .expect("stamped");
    assert!(
        stamp < swept,
        "precondition: the sweep measured against a later log head ({stamp} < {swept})"
    );

    let mut late = StagedBatch::decode(&bytes).expect("decode");
    late.written_not_before_ms = Some(swept - MAX_AGE_MS - 1);
    let error = provider
        .commit_staged_files(late)
        .await
        .expect_err("a batch stamped too long before the sweep is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason == "it was staged more than 50 minutes before the dataset's latest cleanup of files no commit names, so some of its files may have been removed; stage its rows again in a new slice"),
        "refused as possibly swept, got: {error}"
    );
    assert_eq!(slice_positions(provider).await, Vec::new());
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2])
    );

    let mut at_limit = StagedBatch::decode(&bytes).expect("decode");
    at_limit.written_not_before_ms = Some(swept - MAX_AGE_MS);
    assert_eq!(
        provider
            .commit_staged_files(at_limit)
            .await
            .expect("a batch stamped at the limit commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 10, 11])
    );
}

/// The partition key each file of `provider`'s current snapshot records.
async fn file_keys(provider: &CayenneTableProvider) -> Vec<Option<Vec<String>>> {
    let mut keys: Vec<Option<Vec<String>>> = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("the current snapshot's files")
        .into_iter()
        .map(|file| file.partition_values)
        .collect();
    keys.sort();
    keys
}

/// A table partitioned by `id % 2`.
fn by_parity() -> Vec<crate::provider::partition_key::PartitionKeyField> {
    vec![crate::provider::partition_key::PartitionKeyField {
        name: "parity".to_string(),
        expression: "id % 2".to_string(),
        expr: datafusion::prelude::col("id") % datafusion::prelude::lit(2_i64),
    }]
}

/// A batch a replica stages for a partitioned table commits on the writer
/// with each file recording its key, as the writer's own append records it:
/// one file per key, the same keys, and every row read once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_staged_elsewhere_for_a_partitioned_table_keeps_each_files_key() {
    let ctx = SessionContext::new();
    let fixture = Fixture::partitioned("staged_partitioned", &ctx, by_parity()).await;
    insert_batch(
        &fixture.provider,
        id_value_batch(schema(), &[1, 2], &[10, 20]),
    )
    .await;
    let direct = file_keys(&fixture.provider).await;
    assert_eq!(
        direct.len(),
        2,
        "premise: the writer's append wrote one file per key: {direct:?}"
    );
    assert!(
        direct.iter().all(Option::is_some),
        "premise: the writer's own files record their key: {direct:?}"
    );

    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let staged = stage_on(&replica, &[3, 4]).await;
    commit_encoded(&fixture.provider, &staged.encode())
        .await
        .expect("the writer commits the staged batch");

    let mut expected: Vec<Option<Vec<String>>> =
        direct.iter().chain(direct.iter()).cloned().collect();
    expected.sort();
    assert_eq!(
        file_keys(&fixture.provider).await,
        expected,
        "each staged file records its key, as the writer's own files do"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([1, 2, 3, 4]),
    );
}

/// 8 record batches of 1,000 rows, ids `0..8_000`, each batch holding both
/// parities.
fn interleaved_parity_stream() -> SendableRecordBatchStream {
    let batches: Vec<_> = (0..8_i64)
        .map(|chunk| {
            let ids: Vec<i64> = (chunk * 1_000..(chunk + 1) * 1_000).collect();
            let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
            Ok(id_value_batch(schema(), &ids, &values))
        })
        .collect();
    Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(batches),
    ))
}

/// The ids a scan of `table` filtered on its key `id % 2 = parity` returns,
/// sorted: the scan reads only the files whose recorded key matches.
async fn ids_of_parity(ctx: &SessionContext, table: &str, parity: i64) -> Vec<i64> {
    ctx.sql(&format!(
        "SELECT id FROM {table} WHERE id % 2 = {parity} ORDER BY id"
    ))
    .await
    .expect("plan the filtered scan")
    .collect()
    .await
    .expect("run the filtered scan")
    .iter()
    .flat_map(|batch| {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("id is Int64")
            .values()
            .to_vec()
    })
    .collect()
}

/// A staged batch for a partitioned table, its keys interleaved across many
/// record batches, is one file per key: its one encode stream holds each key's
/// rows until the batch ends rather than closing a file at each change of key.
/// Each file holds exactly its recorded key's rows, which a scan filtered on
/// the key shows: it reads only the files recorded under that key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_of_interleaved_keys_is_one_file_per_key() {
    let ctx = SessionContext::new();
    let fixture = Fixture::partitioned("staged_interleaved_keys", &ctx, by_parity()).await;
    let staged = fixture
        .provider
        .stage_append_files(
            interleaved_parity_stream(),
            StagedBatchId {
                slice: "interleaved".to_string(),
                number: 1,
            },
        )
        .await
        .expect("stage the batch");
    assert_eq!(
        names(&staged).len(),
        2,
        "one file per key: {:?}",
        names(&staged)
    );
    assert!(
        staged
            .files
            .iter()
            .all(|file| file.partition_values.is_some()),
        "each file records its key"
    );
    fixture.commit(staged).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of(0..8_000),
    );
    for parity in [0, 1] {
        assert_eq!(
            ids_of_parity(&ctx, fixture.name, parity).await,
            (0..8_000)
                .filter(|id| id % 2 == parity)
                .collect::<Vec<i64>>(),
            "the file recorded under key {parity} holds that key's rows"
        );
    }

    // Premise: the filtered scan does read by the recorded key, so a file
    // holding the other key's rows would show. The same batch declared with
    // its two files' keys swapped, and sent encoded as another stager sends
    // it (a batch committed where it was staged keeps the keys its write
    // recorded), returns none of either key's rows.
    let swapped_ctx = SessionContext::new();
    let swapped_fixture =
        Fixture::partitioned("staged_interleaved_swapped", &swapped_ctx, by_parity()).await;
    let mut swapped = swapped_fixture
        .provider
        .stage_append_files(
            interleaved_parity_stream(),
            StagedBatchId {
                slice: "interleaved".to_string(),
                number: 1,
            },
        )
        .await
        .expect("stage the batch");
    assert_eq!(swapped.files.len(), 2, "premise: one file per key");
    let first_key = swapped.files[0].partition_values.take();
    swapped.files[0].partition_values = swapped.files[1].partition_values.take();
    swapped.files[1].partition_values = first_key;
    let swapped_keys = {
        let mut keys: Vec<_> = swapped
            .files
            .iter()
            .map(|file| file.partition_values.clone())
            .collect();
        keys.sort();
        keys
    };
    assert_eq!(
        commit_encoded(&swapped_fixture.provider, &swapped.encode())
            .await
            .expect("commit the batch with its keys swapped"),
        StagedCommit::Committed { rows: 8_000 }
    );
    assert_eq!(
        file_keys(&swapped_fixture.provider).await,
        swapped_keys,
        "premise: the files are recorded under the swapped keys"
    );
    assert_eq!(
        collect_id_value_pairs(
            &swapped_ctx,
            &swapped_fixture.provider,
            swapped_fixture.name
        )
        .await,
        rows_of(0..8_000),
        "premise: an unfiltered scan reads every file whatever its key"
    );
    for parity in [0, 1] {
        assert_eq!(
            ids_of_parity(&swapped_ctx, swapped_fixture.name, parity).await,
            Vec::<i64>::new(),
            "premise: a scan filtered on key {parity} reads only the files recorded under it"
        );
    }
}

/// A staged batch's tags commit only under the dataset's own partition key: a
/// batch tagged under another key conflicts, and tags without a key or of
/// another shape are refused, each with nothing committed and its files kept,
/// so the batch as staged then commits with every file keyed. A batch of a
/// build that records no tags commits its files untagged, which every scan
/// reads, so none of its rows are skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_commits_its_tags_only_under_the_datasets_partition_key() {
    let ctx = SessionContext::new();
    let fixture = Fixture::partitioned("staged_tags_checked", &ctx, by_parity()).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    let staged = stage_on(&replica, &[3, 4]).await.encode();
    let as_staged = StagedBatch::decode(&staged).expect("decode the batch");
    assert_eq!(as_staged.files.len(), 2, "premise: one file per key");
    assert!(
        as_staged
            .files
            .iter()
            .all(|file| file.partition_values.is_some()),
        "premise: the replica's files are tagged"
    );
    assert_eq!(
        as_staged.partition_spec.len(),
        1,
        "premise: the batch names the key"
    );

    let mut other_key = StagedBatch::decode(&staged).expect("decode the batch");
    other_key.partition_spec[0].expression = "id % 3".to_string();
    let error = fixture
        .provider
        .commit_staged_files(other_key)
        .await
        .expect_err("a batch tagged under another key does not commit");
    assert!(
        matches!(&error, Error::StagedBatchConflict { rows: 2, reason, .. } if reason.contains("partition key other than the dataset's")),
        "got: {error}"
    );

    let mut no_key = StagedBatch::decode(&staged).expect("decode the batch");
    no_key.partition_spec.clear();
    let error = fixture
        .provider
        .commit_staged_files(no_key)
        .await
        .expect_err("tags without a key do not commit");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("the batch names none")),
        "got: {error}"
    );

    let mut misshapen = StagedBatch::decode(&staged).expect("decode the batch");
    misshapen.files[0]
        .partition_values
        .as_mut()
        .expect("a tagged file")
        .push("v1.i64.v30".to_string());
    let error = fixture
        .provider
        .commit_staged_files(misshapen)
        .await
        .expect_err("a tag of another shape does not commit");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. } if reason.contains("with 2 partition value(s), not one per key field (1)")),
        "got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        Vec::<(i64, i64)>::new(),
        "no refused attempt committed a row"
    );

    commit_encoded(&fixture.provider, &staged)
        .await
        .expect("the batch as staged commits");
    let keyed = file_keys(&fixture.provider).await;
    assert_eq!(keyed.len(), 2, "{keyed:?}");
    assert!(keyed.iter().all(Option::is_some), "{keyed:?}");

    // As a build that records no tags sends it: no key, no file tagged.
    let mut untagged =
        StagedBatch::decode(&stage_on(&replica, &[5, 6]).await.encode()).expect("decode the batch");
    untagged.partition_spec.clear();
    for file in &mut untagged.files {
        file.partition_values = None;
    }
    fixture
        .provider
        .commit_staged_files(untagged)
        .await
        .expect("an untagged batch commits");
    let keys = file_keys(&fixture.provider).await;
    assert_eq!(
        keys.iter().filter(|key| key.is_none()).count(),
        2,
        "its files commit untagged: {keys:?}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        rows_of([3, 4, 5, 6]),
    );
    let filtered = ctx
        .sql("SELECT id FROM staged_tags_checked WHERE id % 2 = 1 ORDER BY id")
        .await
        .expect("plan the filtered scan")
        .collect()
        .await
        .expect("run the filtered scan");
    let ids: Vec<i64> = filtered
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("id is Int64")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![3, 5], "a filter on the key skips no untagged row");
}

/// A store whose data files' times are a clock the test sets: a file reads as
/// written when its put or upload began.
#[derive(Debug)]
struct ClockedStore {
    inner: Arc<dyn ObjectStore>,
    now_ms: std::sync::atomic::AtomicI64,
    written: parking_lot::Mutex<std::collections::HashMap<String, i64>>,
    /// While set, a read of a data file's metadata waits for a permit of it
    /// ([`Self::stall_data_file_heads`]).
    head_gate: parking_lot::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Notified when a read of a data file's metadata starts waiting.
    head_stalled: tokio::sync::Notify,
}

impl ClockedStore {
    fn new(inner: Arc<dyn ObjectStore>, now_ms: i64) -> Self {
        Self {
            inner,
            now_ms: std::sync::atomic::AtomicI64::new(now_ms),
            written: parking_lot::Mutex::default(),
            head_gate: parking_lot::Mutex::default(),
            head_stalled: tokio::sync::Notify::new(),
        }
    }

    /// Holds every read of a data file's metadata until the returned gate is
    /// given permits.
    fn stall_data_file_heads(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.head_gate.lock() = Some(Arc::clone(&gate));
        gate
    }

    fn set(&self, now_ms: i64) {
        self.now_ms
            .store(now_ms, std::sync::atomic::Ordering::Relaxed);
    }

    fn note(&self, location: &ObjectStorePath) {
        let now = self.now_ms.load(std::sync::atomic::Ordering::Relaxed);
        self.written.lock().insert(location.to_string(), now);
    }
}

impl std::fmt::Display for ClockedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClockedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ClockedStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.note(location);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.note(location);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let gate = self.head_gate.lock().clone();
        if let Some(gate) = gate
            && options.head
            && location.extension() == Some("vortex")
        {
            self.head_stalled.notify_one();
            drop(gate.acquire().await.expect("the gate stays open"));
        }
        let mut result = self.inner.get_opts(location, options).await?;
        if let Some(written) = self.written.lock().get(location.as_ref()).copied() {
            result.meta.last_modified =
                chrono::DateTime::from_timestamp_millis(written).expect("a valid store time");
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
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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

/// The counters the dataset's log keeps under `<prefix>/<dataset>`, sorted.
async fn dataset_counters(provider: &CayenneTableProvider, prefix: &str) -> Vec<(String, i64)> {
    let catalog = provider
        .catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog");
    let mut counters = catalog
        .sidecar_counters(&format!("{prefix}/{}", provider.table_name()))
        .await
        .expect("read the dataset's counters");
    counters.sort();
    counters
}

/// Once the commit round that answered the last batch is done: a round
/// retires idle slices after it answers, still holding the write lock.
async fn after_the_round(provider: &CayenneTableProvider) {
    drop(provider.write_lock_arc().lock_owned().await);
}

/// The writer retires the slices it has not committed for the retirement
/// delay, by its own clock, empty batches included: their positions and file
/// times go, and the dataset's mark rises past the newest file among them, in
/// one record. A slice that committed within the delay is kept, though its
/// first batch is older. A late copy of a retired slice's batch is refused,
/// so it does not commit again, and the files it names, committed, stay. A
/// slice whose file time is ahead of the store's time on the writer's
/// latest commit is kept, so fresh batches are not refused. The mark survives a restart, and a writer
/// that takes over retires nothing until the delay has passed on its clock.
/// Its batches are unstamped, so their file times are the store's times on
/// their files, which the test sets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_slice_is_retired_and_its_late_batches_refused() {
    const MINUTE: i64 = 60_000;
    // An instant of store time: 2001-09-09.
    const T0: i64 = 1_000_000_000_000;
    let minutes = |n: u64| std::time::Duration::from_secs(60 * n);
    let ctx = SessionContext::new();
    let store = Arc::new(ClockedStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        T0,
    ));
    let fixture = Fixture::in_bucket(
        "staged_retirement",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let writer = &provider.staged_commits;
    writer.set_slice_retirement_delay(minutes(60));
    let file_times = || dataset_counters(provider, "spice_sys_staged_slice_activity");
    let mark = |provider| dataset_counters(provider, "spice_sys_staged_slices_retired");
    let refused_by_mark = |error: &Error| {
        matches!(error, Error::StagedBatchRefused { reason, .. }
            if reason.contains("older than the newest file of a staged slice the dataset retired"))
    };

    let a1 = unstamped(stage_as(provider, &[10], "a", 1).await).encode();
    let b1 = unstamped(stage_as(provider, &[20], "b", 1).await).encode();
    for batch in [&a1, &b1] {
        commit_encoded(provider, batch).await.expect("commit at T0");
    }
    writer.advance_slice_retirement_clock(minutes(40));
    store.set(T0 + 40 * MINUTE);
    let a2 = unstamped(stage_as(provider, &[11], "a", 2).await).encode();
    commit_encoded(provider, &a2).await.expect("commit a2");
    after_the_round(provider).await;
    assert_eq!(
        file_times().await,
        vec![("a".to_string(), T0 + 40 * MINUTE), ("b".to_string(), T0)],
        "each slice's file time is its last batch's"
    );

    // 70 minutes in, by the writer's clock: slice b has not committed for
    // 70, slice a, though its first batch is older, for 30.
    writer.advance_slice_retirement_clock(minutes(30));
    store.set(T0 + 70 * MINUTE);
    let c1 = unstamped(stage_as(provider, &[30], "c", 1).await).encode();
    commit_encoded(provider, &c1).await.expect("commit c1");
    after_the_round(provider).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2), slice_position("c", 1)],
        "slice b's position is dropped; slices a and c keep theirs"
    );
    assert_eq!(
        file_times().await,
        vec![
            ("a".to_string(), T0 + 40 * MINUTE),
            ("c".to_string(), T0 + 70 * MINUTE)
        ],
        "slice b's file time is dropped with its position"
    );
    assert_eq!(
        mark(provider).await,
        vec![("before".to_string(), T0 + 1)],
        "the mark is just past slice b's newest file"
    );
    let b1_sizes = fixture
        .stored_sizes(&StagedBatch::decode(&b1).expect("decode b1"))
        .await;
    let error = commit_encoded(provider, &b1)
        .await
        .expect_err("a late copy of a retired slice's batch is refused");
    assert!(
        refused_by_mark(&error),
        "refused for the mark, got: {error}"
    );
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("resend a1"),
        StagedCommit::AlreadyCommitted { position: 2 },
        "a kept slice's resent batch is answered from its position"
    );
    assert_eq!(
        fixture
            .stored_sizes(&StagedBatch::decode(&b1).expect("decode b1"))
            .await,
        b1_sizes,
        "the refused copy deletes none of the committed files it names"
    );

    // Slice f's file is stamped 2 hours ahead of the store's other times, as
    // a host's clock running ahead stamps a local file; slice e commits a
    // batch with files, then only empty ones, every 40 minutes.
    store.set(T0 + 190 * MINUTE);
    let f1 = unstamped(stage_as(provider, &[50], "f", 1).await).encode();
    commit_encoded(provider, &f1).await.expect("commit f1");
    store.set(T0 + 71 * MINUTE);
    let e1 = unstamped(stage_as(provider, &[60], "e", 1).await).encode();
    commit_encoded(provider, &e1).await.expect("commit e1");
    for number in [2, 3] {
        writer.advance_slice_retirement_clock(minutes(40));
        let mut empty =
            StagedBatch::decode(&unstamped(stage_as(provider, &[], "e", number).await).encode())
                .expect("decode an empty batch");
        empty.files.clear();
        assert_eq!(
            provider
                .commit_staged_files(empty)
                .await
                .expect("commit an empty batch"),
            StagedCommit::Committed { rows: 0 }
        );
        after_the_round(provider).await;
    }
    // 150 minutes in: slices a and c have not committed for 110 and 80,
    // slice f for 80, slice e for 0.
    store.set(T0 + 150 * MINUTE);
    let g1 = unstamped(stage_as(provider, &[70], "g", 1).await).encode();
    commit_encoded(provider, &g1).await.expect("commit g1");
    after_the_round(provider).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![
            slice_position("e", 3),
            slice_position("f", 1),
            slice_position("g", 1)
        ],
        "slices a and c are retired; slice e is kept by its empty batches, and \
         slice f by its file time ahead of the store's"
    );
    assert_eq!(
        mark(provider).await,
        vec![("before".to_string(), T0 + 70 * MINUTE + 1)],
        "the mark passes slice c's newest file, not slice f's"
    );
    let e4 = unstamped(stage_as(provider, &[61], "e", 4).await).encode();
    assert_eq!(
        commit_encoded(provider, &e4).await.expect("commit e4"),
        StagedCommit::Committed { rows: 1 },
        "the slice kept by its empty batches takes its next batch"
    );
    let fresh = unstamped(stage_as(provider, &[80], "h", 1).await).encode();
    assert_eq!(
        commit_encoded(provider, &fresh)
            .await
            .expect("commit a fresh slice"),
        StagedCommit::Committed { rows: 1 },
        "a fresh batch is not refused for slice f's time ahead"
    );
    let committed = rows_of([10, 11, 20, 30, 50, 60, 61, 70, 80]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        committed,
        "every batch committed once; the refused copy added nothing"
    );

    // A restart keeps the mark, and its writer counts idleness afresh.
    let positions = slice_positions(provider).await;
    let reopened = fixture.reopen(&ctx).await;
    reopened
        .staged_commits
        .set_slice_retirement_delay(minutes(60));
    let i1 = unstamped(stage_as(&reopened, &[90], "i", 1).await).encode();
    commit_encoded(&reopened, &i1).await.expect("commit i1");
    after_the_round(&reopened).await;
    let error = commit_encoded(&reopened, &b1)
        .await
        .expect_err("the mark holds after a restart");
    assert!(
        refused_by_mark(&error),
        "refused for the mark, got: {error}"
    );
    let mut expected = positions.clone();
    expected.push(slice_position("i", 1));
    expected.sort();
    assert_eq!(
        slice_positions(&reopened).await,
        expected,
        "a new writer retires nothing before the delay has passed on its clock"
    );
    // Once the delay has passed on its clock, it retires what it has not
    // committed: all but slice i, committed again, and slice f, whose file
    // time is still ahead of the store's.
    reopened
        .staged_commits
        .advance_slice_retirement_clock(minutes(60));
    store.set(T0 + 160 * MINUTE);
    let i2 = unstamped(stage_as(&reopened, &[91], "i", 2).await).encode();
    commit_encoded(&reopened, &i2).await.expect("commit i2");
    after_the_round(&reopened).await;
    assert_eq!(
        slice_positions(&reopened).await,
        vec![slice_position("f", 1), slice_position("i", 2)],
        "the new writer retires the slices idle for the delay on its clock"
    );
    assert_eq!(
        mark(&reopened).await,
        vec![("before".to_string(), T0 + 150 * MINUTE + 1)],
        "the mark passes the newest file of the slices it retired"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        rows_of([10, 11, 20, 30, 50, 60, 61, 70, 80, 90, 91])
    );
}

/// A stamped batch refused where it was staged leaves its files: a copy of
/// its declaration sent later is trusted without its files being read, so
/// the files must still be there when it commits. The copy commits and every
/// row it acknowledges reads back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_a_stamped_batch_refused_where_it_was_staged_commits_its_rows() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_refused_local_copy", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let mut local = stage_as(provider, &[10, 11], "a", 1).await;
    assert!(
        local.written_not_before_ms.is_some(),
        "precondition: the batch is stamped"
    );
    let copy = declaration_of(provider, &local).await.encode();
    let sizes = fixture.stored_sizes(&local).await;
    local.files[0].size += 1;
    let error = provider
        .commit_staged_files(local)
        .await
        .expect_err("a declaration that differs from the files written is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { reason, .. }
            if reason == "its declared files differ from the files written for it"),
        "refused for its declaration, got: {error}"
    );
    assert_eq!(
        fixture
            .stored_sizes(&StagedBatch::decode(&copy).expect("decode"))
            .await,
        sizes,
        "the refused stamped batch's files are kept"
    );
    assert_eq!(
        commit_encoded(provider, &copy)
            .await
            .expect("the copy commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11])
    );
}

/// A slice's file time is the latest of its batches', not its last batch's:
/// a batch may be stamped earlier than its predecessor (an unstamped batch is
/// dated by its file, the next by a stamp taken before that file was
/// written). Retiring the
/// slice raises the mark past the latest, so a late copy of the earlier batch
/// is refused rather than committed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_copy_of_a_batch_stamped_after_its_successor_is_refused() {
    let minutes = |n: u64| std::time::Duration::from_secs(60 * n);
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_stamps_out_of_order", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let writer = &provider.staged_commits;
    writer.set_slice_retirement_delay(minutes(60));
    let head = provider
        .swept_store_time()
        .await
        .expect("the log head's time");

    let mut first = stage_as(provider, &[10], "a", 1).await;
    first.written_not_before_ms = Some(head);
    let first = first.encode();
    let mut second = stage_as(provider, &[11], "a", 2).await;
    second.written_not_before_ms = Some(head - 1_000);
    for batch in [first.clone(), second.encode()] {
        assert_eq!(
            commit_encoded(provider, &batch).await.expect("commit"),
            StagedCommit::Committed { rows: 1 }
        );
    }
    after_the_round(provider).await;
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slice_activity").await,
        vec![("a".to_string(), head)],
        "the slice's file time is its latest batch's"
    );

    writer.advance_slice_retirement_clock(minutes(70));
    let other = stage_as(provider, &[20], "b", 1).await.encode();
    commit_encoded(provider, &other).await.expect("commit b1");
    after_the_round(provider).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("b", 1)],
        "precondition: slice a is retired"
    );
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slices_retired").await,
        vec![("before".to_string(), head + 1)],
        "the mark is past the slice's latest file time"
    );
    let error = commit_encoded(provider, &first)
        .await
        .expect_err("a late copy of the earlier batch is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { reason, .. }
            if reason.contains("older than the newest file of a staged slice the dataset retired")),
        "refused for the mark, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 20]),
        "every batch committed once"
    );
}

/// A batch staged on a dataset idle for hours carries a stamp close to when
/// its files were written, not the time of the dataset's last commit: a
/// commit and an orphan sweep landing while it is on its way do not refuse it
/// as staged long before the sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fresh_batch_on_an_idle_dataset_commits_after_a_sweep() {
    const MINUTE: i64 = 60_000;
    // An instant of store time: 2001-09-09.
    const T0: i64 = 1_000_000_000_000;
    let ctx = SessionContext::new();
    let store = Arc::new(ClockedStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        T0,
    ));
    let fixture = Fixture::in_bucket(
        "staged_idle_then_fresh",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;

    // Two hours later by the store's clock, the dataset idle since, a replica
    // stages a batch; then another write commits and a sweep runs.
    store.set(T0 + 120 * MINUTE);
    let fresh = stage_as(&replica, &[20, 21], "a", 1).await.encode();
    let stamp = StagedBatch::decode(&fresh)
        .expect("decode")
        .written_not_before_ms
        .expect("stamped");
    assert!(
        stamp >= T0 + 120 * MINUTE,
        "the stamp {stamp} is the time its files were written, not the idle log head's"
    );
    store.set(T0 + 121 * MINUTE);
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    provider.wait_for_orphan_sweep().await;
    let sweep = provider
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");

    assert_eq!(
        commit_encoded(provider, &fresh)
            .await
            .expect("the fresh batch commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 20, 21])
    );
}

/// A file time cached for stamping is dated from when its batch began
/// writing, not from when its time was read: a batch whose read of its file
/// times stalls past `STAMP_REFRESH` leaves a time the next batch does not
/// take as fresh, so that batch, stamped from its own files, commits after a
/// sweep that a stamp from the stalled batch's time would be too old for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_after_a_stalled_file_time_read_is_stamped_from_its_own_files() {
    const MINUTE: i64 = 60_000;
    // An instant of store time: 2001-09-09.
    const T0: i64 = 1_000_000_000_000;
    let ctx = SessionContext::new();
    let store = Arc::new(ClockedStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        T0,
    ));
    let fixture = Fixture::in_bucket(
        "staged_stalled_file_time",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = Arc::new(fixture.open_replica_beside_the_writer(&replica_ctx).await);

    // The first batch's read of its file times stalls for longer than a
    // cached time is fresh, while the store's clock moves on two hours.
    let gate = store.stall_data_file_heads();
    let stalled = store.head_stalled.notified();
    let first = tokio::spawn({
        let replica = Arc::clone(&replica);
        async move { stage_as(&replica, &[20], "a", 1).await.encode() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(60), stalled)
        .await
        .expect("the first batch reads its file times");
    // Longer than a cached file time stays fresh (15 s), by the stamp cache's clock.
    replica
        .staged_commits
        .advance_stamp_clock(std::time::Duration::from_secs(16));
    store.set(T0 + 120 * MINUTE);
    *store.head_gate.lock() = None;
    gate.add_permits(usize::MAX >> 4);
    let first = first.await.expect("the first batch stages");
    assert_eq!(
        StagedBatch::decode(&first)
            .expect("decode")
            .written_not_before_ms,
        Some(T0),
        "precondition: the first batch is stamped with its files' time"
    );

    let second = stage_as(&replica, &[30, 31], "b", 1).await.encode();
    let stamp = StagedBatch::decode(&second)
        .expect("decode")
        .written_not_before_ms
        .expect("stamped");
    assert!(
        stamp >= T0 + 120 * MINUTE,
        "the stamp {stamp} is its own files' time, not the stalled batch's {T0}"
    );
    store.set(T0 + 121 * MINUTE);
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    provider.wait_for_orphan_sweep().await;
    let sweep = provider
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    assert_eq!(
        commit_encoded(provider, &second)
            .await
            .expect("the second batch commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 2, 30, 31])
    );
}

/// A slice whose files carry times ahead of the store's, as a host's clock
/// running ahead stamps a local file, is not retired while the store's time
/// on the writer's latest commit is behind them, even when no batch with
/// files from another host shows the store's time: retiring it would raise
/// the mark past the present and refuse every fresh batch. Its batches are
/// unstamped: a stamped batch's file time is a store time, never ahead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slice_with_files_ahead_of_the_store_is_kept_and_fresh_batches_commit() {
    const MINUTE: i64 = 60_000;
    // An instant of store time: 2001-09-09.
    const T0: i64 = 1_000_000_000_000;
    let minutes = |n: u64| std::time::Duration::from_secs(60 * n);
    let ctx = SessionContext::new();
    let store = Arc::new(ClockedStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        T0,
    ));
    let fixture = Fixture::in_bucket(
        "staged_retirement_ahead",
        &ctx,
        VortexConfig::default(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let writer = &provider.staged_commits;
    writer.set_slice_retirement_delay(minutes(60));

    // Slice x's files are stamped 3 hours ahead; its commit is at T0.
    store.set(T0 + 180 * MINUTE);
    let x1 = unstamped(stage_as(provider, &[10], "x", 1).await).encode();
    store.set(T0);
    commit_encoded(provider, &x1).await.expect("commit x1");
    after_the_round(provider).await;

    // 70 minutes in, by the writer's clock and the store's, slice y commits
    // only an empty batch: slice x has been idle for 70 minutes.
    writer.advance_slice_retirement_clock(minutes(70));
    store.set(T0 + 70 * MINUTE);
    let mut empty = StagedBatch::decode(&unstamped(stage_as(provider, &[], "y", 1).await).encode())
        .expect("decode an empty batch");
    empty.files.clear();
    assert_eq!(
        provider
            .commit_staged_files(empty)
            .await
            .expect("commit an empty batch"),
        StagedCommit::Committed { rows: 0 }
    );
    after_the_round(provider).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("x", 1), slice_position("y", 1)],
        "slice x is kept while its file time is ahead of the store's"
    );
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slices_retired").await,
        Vec::<(String, i64)>::new(),
        "no mark is set"
    );

    store.set(T0 + 71 * MINUTE);
    let z1 = unstamped(stage_as(provider, &[20], "z", 1).await).encode();
    assert_eq!(
        commit_encoded(provider, &z1)
            .await
            .expect("commit a fresh slice"),
        StagedCommit::Committed { rows: 1 },
        "a fresh batch is not refused for slice x's time ahead"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([10, 20])
    );
}

/// A stage cancelled while it writes its files (its caller's deadline
/// passed) leaves no write begun behind: the write ends with the stage, and
/// a batch staged and committed after it commits as usual. A failed stage and
/// an empty batch end theirs too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_stage_leaves_no_write_behind() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_cancelled", &ctx).await;
    let provider = &fixture.provider;
    let open = || provider.uncommitted_files().final_key_writes_open();

    // A stream that yields one batch, then never ends.
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::StreamExt::chain(
            futures::stream::iter(vec![Ok(id_value_batch(schema(), &[1], &[10]))]),
            futures::stream::pending(),
        ),
    ));
    let stage = provider.stage_append_files(
        stream,
        StagedBatchId {
            slice: "s".to_string(),
            number: 1,
        },
    );
    let ended = tokio::time::timeout(std::time::Duration::from_millis(200), stage).await;
    assert!(
        ended.is_err(),
        "the stage waits on its stream until cancelled"
    );
    assert_eq!(open(), 0, "the cancelled stage's write ended with it");

    // A stream that fails mid-write.
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![
            Ok(id_value_batch(schema(), &[2], &[20])),
            Err(datafusion::error::DataFusionError::Execution(
                "the source failed".to_string(),
            )),
        ]),
    ));
    provider
        .stage_append_files(
            stream,
            StagedBatchId {
                slice: "s".to_string(),
                number: 1,
            },
        )
        .await
        .expect_err("a failed stream fails its stage");
    assert_eq!(open(), 0, "the failed stage's write ended");

    let empty = stage_as(provider, &[], "s", 1).await;
    assert_eq!(empty.rows, 0);
    assert_eq!(open(), 0, "the empty batch's write ended");

    let staged = stage_as(provider, &[3], "s", 1).await;
    assert_eq!(open(), 1, "a staged batch holds its write until it commits");
    fixture.commit(staged).await;
    assert_eq!(open(), 0, "the commit ended the staged batch's write");
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([3])
    );
}

/// An inline entry of the fixture's table under `id`, holding rows
/// `(id, id * 10)` for `ids` as the inline tier stores them.
fn inline_entry_of(
    provider: &CayenneTableProvider,
    id: &str,
    ids: &[i64],
) -> crate::metadata::InlinedData {
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let stream =
        crate::provider::table::serialize_batches_to_ipc(&[id_value_batch(schema(), ids, &values)])
            .expect("encode the rows");
    crate::metadata::InlinedData {
        inlined_id: id.to_string(),
        table_id: provider.table_id().to_string(),
        partition_key: None,
        data_ipc: stream,
        encoding: crate::inline_payload::Encoding::ArrowIpc,
        record_count: i64::try_from(ids.len()).expect("a row count"),
        sequence_number: 0,
        created_at: String::new(),
    }
}

/// Inline rows commit with counters only under keys that name their own
/// dataset, so both are in its log: a key of another dataset, or no rows at
/// all, is refused and nothing commits. Under the dataset's own keys the
/// entry lands at the sequence given with both counters, and an entry the
/// table already holds is answered with its id and commits no counter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_rows_commit_with_counters_only_under_their_datasets_keys() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_rows_keys", &ctx).await;
    let provider = &fixture.provider;
    let catalog = provider
        .catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog");
    let positions = format!("spice_sys_staged_batches/{}", provider.table_name());
    let activity = format!("spice_sys_staged_slice_activity/{}", provider.table_name());
    let entry = inline_entry_of(provider, "entry-1", &[10, 11]);
    let position = [("a".to_string(), 1_i64)];
    let stamp = [("a".to_string(), 1_000_i64)];
    let stored = || async {
        let mut entries: Vec<(String, i64, i64)> = provider
            .catalog()
            .get_inlined_data(provider.table_id())
            .await
            .expect("read the inline entries")
            .into_iter()
            .map(|entry| (entry.inlined_id, entry.record_count, entry.sequence_number))
            .collect();
        entries.sort();
        entries
    };

    let error = catalog
        .add_inlined_data_and_advance_counters_under(
            vec![entry.clone()],
            7,
            &[
                (positions.as_str(), position.as_slice()),
                ("spice_sys_staged_slice_activity/another", stamp.as_slice()),
            ],
            None,
        )
        .await
        .expect_err("a key of another dataset is refused");
    assert!(
        error
            .to_string()
            .contains("are not kept in the log of table"),
        "refused for the other dataset's key, got: {error}"
    );
    let error = catalog
        .add_inlined_data_and_advance_counters_under(
            Vec::new(),
            7,
            &[(positions.as_str(), position.as_slice())],
            None,
        )
        .await
        .expect_err("counters without rows are refused");
    assert!(
        error.to_string().contains("none were given"),
        "refused for the missing rows, got: {error}"
    );
    assert_eq!(stored().await, Vec::new(), "a refusal commits no rows");
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "a refusal commits no counter"
    );

    let groups = [
        (positions.as_str(), position.as_slice()),
        (activity.as_str(), stamp.as_slice()),
    ];
    assert_eq!(
        catalog
            .add_inlined_data_and_advance_counters_under(vec![entry.clone()], 7, &groups, None)
            .await
            .expect("commit under the dataset's own keys"),
        None
    );
    assert_eq!(stored().await, vec![("entry-1".to_string(), 2, 7)]);
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slice_activity").await,
        vec![("a".to_string(), 1_000)]
    );

    let next = [("a".to_string(), 2_i64)];
    assert_eq!(
        catalog
            .add_inlined_data_and_advance_counters_under(
                vec![entry.clone()],
                8,
                &[(positions.as_str(), next.as_slice())],
                None,
            )
            .await
            .expect("an entry the table holds is answered"),
        Some("entry-1".to_string())
    );
    assert_eq!(
        stored().await,
        vec![("entry-1".to_string(), 2, 7)],
        "the entry is held once, at its first sequence"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)],
        "an entry the table holds advances no counter"
    );
}

/// A store time for the stamps of the batches a test builds: 2001-09-09.
const STAGED_AT: i64 = 1_000_000_000_000;

/// Rows `(id, id * 10)` for `ids` as batch `number` of `slice`, carried in
/// the batch in place of files, as a stager makes a small batch: the Arrow
/// IPC stream one inline entry stores, under an entry id of its own, with
/// `stamp` as the store time it was staged at.
async fn rows_batch(
    provider: &CayenneTableProvider,
    ids: &[i64],
    slice: &str,
    number: u64,
    stamp: Option<i64>,
) -> StagedBatch {
    // A batch of no rows declares no file and holds none.
    let mut batch = stage_as(provider, &[], slice, number).await;
    assert!(
        batch.files.is_empty() && batch.rows == 0 && batch.inline.is_none(),
        "precondition: an empty batch declares nothing"
    );
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let stream =
        crate::provider::table::serialize_batches_to_ipc(&[id_value_batch(schema(), ids, &values)])
            .expect("encode the rows");
    batch.rows = ids.len() as u64;
    batch.written_not_before_ms = stamp;
    batch.inline = Some(StagedRows {
        entry_id: uuid::Uuid::now_v7().to_string(),
        ipc_len: stream.len() as u64,
        payload: stream,
        encoding: crate::inline_payload::Encoding::ArrowIpc,
        schema: crate::stats::schema_identity(&schema()).expect("the schema's identity"),
    });
    batch
}

/// The id of the inline entry `batch`'s rows commit as.
fn entry_id(batch: &StagedBatch) -> String {
    batch
        .inline
        .as_ref()
        .expect("the batch carries its rows")
        .entry_id
        .clone()
}

/// The `(rows, sequence)` of each inline entry the table's catalog holds, by
/// entry id.
async fn inline_entries(
    provider: &CayenneTableProvider,
) -> std::collections::BTreeMap<String, (i64, i64)> {
    provider
        .catalog()
        .get_inlined_data(provider.table_id())
        .await
        .expect("read the inline entries")
        .into_iter()
        .map(|entry| {
            (
                entry.inlined_id,
                (entry.record_count, entry.sequence_number),
            )
        })
        .collect()
}

/// A batch that carries its rows commits them once, as one inline entry at a
/// sequence the commit drew, with its slice's position and its stamp as the
/// slice's file time, and adds no object to the table's directory. The rows
/// are invisible before the commit and read back exactly afterwards; a resent
/// batch is already committed and adds nothing; a batch past a gap waits for
/// its predecessor. A replica and a restarted writer read the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_commits_once_and_is_read_back() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_once",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;

    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    let a1_entry = entry_id(&a1);
    let a1 = a1.encode();
    let objects = table_objects(&fixture).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1]),
        "a staged batch's rows are not visible before it commits"
    );

    let before = provider.sequence_high_water().await;
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let after = provider.sequence_high_water().await;
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11]),
        "the committed batch's rows join the table's"
    );
    assert_eq!(
        provider.inline_appended.0.load(Ordering::Relaxed),
        3,
        "the writer sizes its inline tier by the rows it commits, wherever they were encoded"
    );
    let (rows, sequence) = inline_entries(provider).await[&a1_entry];
    assert_eq!(rows, 2, "the batch's rows are one inline entry");
    assert!(
        before < sequence && sequence <= after,
        "the entry's sequence {sequence} was drawn by the commit (high water {before} -> {after})"
    );
    assert_eq!(
        table_objects(&fixture).await,
        objects,
        "a batch that carries its rows adds no object to the table's directory"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)]
    );
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slice_activity").await,
        vec![("a".to_string(), STAGED_AT)],
        "the batch's stamp is its slice's file time"
    );

    assert_eq!(
        commit_encoded(provider, &a1).await.expect("resend a1"),
        StagedCommit::AlreadyCommitted { position: 1 },
        "a resent batch is already committed"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11]),
        "a resent batch adds no rows"
    );
    assert_eq!(
        inline_entries(provider).await.get(&a1_entry),
        Some(&(2, sequence)),
        "a resent batch leaves its entry as it committed"
    );

    let a2 = rows_batch(provider, &[12], "a", 2, Some(STAGED_AT + 1))
        .await
        .encode();
    let a3 = rows_batch(provider, &[13], "a", 3, Some(STAGED_AT))
        .await
        .encode();
    let error = commit_encoded(provider, &a3)
        .await
        .expect_err("a batch past a gap is refused");
    assert!(
        matches!(&error, Error::StagedBatchOutOfOrder { slice, number: 3, position: 1, .. } if slice == "a"),
        "refused as out of order, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11]),
        "an out-of-order batch adds no rows"
    );
    for (batch, rows) in [(&a2, 1), (&a3, 1)] {
        assert_eq!(
            commit_encoded(provider, batch).await.expect("commit"),
            StagedCommit::Committed { rows }
        );
    }
    let expected = rows_of([1, 10, 11, 12, 13]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 3)]
    );
    assert_eq!(
        dataset_counters(provider, "spice_sys_staged_slice_activity").await,
        vec![("a".to_string(), STAGED_AT + 1)],
        "the slice's file time is the newest stamp of its batches"
    );

    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        expected,
        "a replica reads the rows the writer committed"
    );

    let restart_ctx = SessionContext::new();
    let reopened = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected,
        "a restart reads the same rows"
    );
    for resent in [&a1, &a2, &a3] {
        assert_eq!(
            commit_encoded(&reopened, resent).await.expect("resend"),
            StagedCommit::AlreadyCommitted { position: 3 },
            "a batch committed before the restart is already committed"
        );
    }
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected
    );

    // The table reopened took the dataset over: the one it took over from
    // commits no batch, and the batch then commits on the new writer.
    let a4 = rows_batch(&reopened, &[14], "a", 4, Some(STAGED_AT + 2))
        .await
        .encode();
    commit_encoded(provider, &a4)
        .await
        .expect_err("the writer taken over from commits nothing");
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected,
        "a batch the former writer could not commit adds no rows"
    );
    assert_eq!(
        commit_encoded(&reopened, &a4).await.expect("commit a4"),
        StagedCommit::Committed { rows: 1 },
        "the batch the former writer could not commit commits on the new one"
    );
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        rows_of([1, 10, 11, 12, 13, 14])
    );
    assert_eq!(
        slice_positions(&reopened).await,
        vec![slice_position("a", 4)]
    );
}

/// Batches of one slice that carry rows and batches of it that declare files,
/// sent together in any order with another slice's, commit in one round, in
/// the slice's number order: each at a sequence above its predecessor's,
/// whatever its form, in one record of the dataset's log for each run of one
/// form. Each row reads back once, and a restart reads the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_and_files_batches_of_a_slice_commit_in_number_order_a_record_for_each_run() {
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_mixed",
        &ctx,
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;

    let a1 = stage_as(provider, &[10, 11], "a", 1).await;
    let a1_files = names(&a1);
    let a2 = rows_batch(provider, &[12], "a", 2, Some(STAGED_AT)).await;
    let a2_entry = entry_id(&a2);
    let a3 = stage_as(provider, &[13, 14], "a", 3).await;
    let a3_files = names(&a3);
    let a4 = rows_batch(provider, &[15], "a", 4, Some(STAGED_AT)).await;
    let a4_entry = entry_id(&a4);
    let b1 = rows_batch(provider, &[20, 21], "b", 1, Some(STAGED_AT)).await;
    let [a1, a2, a3, a4, b1] = [a1, a2, a3, a4, b1].map(StagedBatch::encode);
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    store.arm(None);
    let answers = commit_together(provider, &[a4, b1, a2, a3, a1]).await;
    let answers: Vec<StagedCommit> = answers
        .into_iter()
        .map(|answer| answer.expect("each batch commits"))
        .collect();
    assert_eq!(
        answers,
        [1, 2, 1, 2, 2].map(|rows| StagedCommit::Committed { rows })
    );
    // Slice a's files, then its rows with slice b's, then its files, then
    // its rows.
    let records = head_writes(&store);
    assert_eq!(
        records.len(),
        4,
        "the five batches commit in a record for each run of one form: {records:#?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 4), slice_position("b", 1)]
    );
    let expected = rows_of([1, 10, 11, 12, 13, 14, 15, 20, 21]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        expected
    );

    let entries = inline_entries(provider).await;
    let mut sequences = Vec::new();
    for files in [&a1_files, &a3_files] {
        let rows = fixture.manifest_rows(files).await;
        assert_eq!(
            rows.len(),
            files.len(),
            "the manifest names the batch's files"
        );
        sequences.push(rows[0].1);
    }
    let sequences = [
        sequences[0],
        entries[&a2_entry].1,
        sequences[1],
        entries[&a4_entry].1,
    ];
    assert!(
        sequences.is_sorted_by(|earlier, later| earlier < later),
        "slice a's batches commit in number order, each above its predecessor: {sequences:?}"
    );

    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        expected,
        "a restart reads the batches the round committed"
    );
}

/// A batch's rows and its slice's position commit in one record: when the
/// store refuses that record, the commit reads back that neither landed, and
/// the batch commits on its resend; when the store applies it but the answer
/// is lost, the commit reads back that both landed, and the resend adds
/// nothing. A restart reads the same rows and position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_and_its_position_commit_together() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_atomic",
        &ctx,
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
    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    let a1_entry = entry_id(&a1);
    let a1 = a1.encode();
    let a2 = rows_batch(provider, &[12], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let is_head = |path: &ObjectStorePath| path.as_ref().ends_with("/head");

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
        inline_entries(provider).await.get(&a1_entry),
        None,
        "a refused record adds no inline entry"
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
        faults.log()[seen..]
            .iter()
            .filter(|applied| applied.op == Op::Cas && is_head(&applied.path))
            .map(|applied| applied.result.is_ok())
            .next(),
        Some(true),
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

/// A batch that carries its rows is dated by its stamp alone, as it names no
/// file: without one it is refused; with one, the stamp is its slice's file
/// time, so a retirement of the slice raises the dataset's mark past it, and
/// a late copy of the batch, whose slice's position is gone, is refused
/// instead of adding its rows again. A batch of any slice stamped before the
/// mark is refused; one stamped at the mark commits. The mark holds after a
/// restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_without_a_stamp_or_stamped_before_the_retirement_mark_is_refused() {
    const MINUTE: i64 = 60_000;
    // An instant of store time: 2001-09-09.
    const T0: i64 = 1_000_000_000_000;
    let minutes = |n: u64| std::time::Duration::from_secs(60 * n);
    let ctx = SessionContext::new();
    let store = Arc::new(ClockedStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        T0,
    ));
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_retirement",
        &ctx,
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let writer = &provider.staged_commits;
    writer.set_slice_retirement_delay(minutes(60));
    let file_times = || dataset_counters(provider, "spice_sys_staged_slice_activity");
    let mark = |provider| dataset_counters(provider, "spice_sys_staged_slices_retired");
    let refused_by_mark = |error: &Error| {
        matches!(error, Error::StagedBatchRefused { reason, .. }
            if reason.contains("its rows are older than the newest file of a staged slice the dataset retired"))
    };

    let undated = rows_batch(provider, &[5], "n", 1, None).await;
    let error = provider
        .commit_staged_files(undated)
        .await
        .expect_err("rows without a stamp are refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 1, reason, .. }
            if reason.contains("without the store time they were staged at")),
        "refused for its missing stamp, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        Vec::new(),
        "a batch refused for its missing stamp adds no rows"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "a batch refused for its missing stamp advances no position"
    );

    let a1 = rows_batch(provider, &[10], "a", 1, Some(T0)).await.encode();
    let b1 = rows_batch(provider, &[20], "b", 1, Some(T0)).await.encode();
    for batch in [&a1, &b1] {
        commit_encoded(provider, batch).await.expect("commit at T0");
    }
    writer.advance_slice_retirement_clock(minutes(40));
    store.set(T0 + 40 * MINUTE);
    let a2 = rows_batch(provider, &[11], "a", 2, Some(T0 + 40 * MINUTE))
        .await
        .encode();
    commit_encoded(provider, &a2).await.expect("commit a2");
    after_the_round(provider).await;
    assert_eq!(
        file_times().await,
        vec![("a".to_string(), T0 + 40 * MINUTE), ("b".to_string(), T0)],
        "each slice's file time is its last batch's stamp"
    );

    // 70 minutes in, by the writer's clock: slice b has not committed for
    // 70, slice a for 30.
    writer.advance_slice_retirement_clock(minutes(30));
    store.set(T0 + 70 * MINUTE);
    let c1 = rows_batch(provider, &[30], "c", 1, Some(T0 + 70 * MINUTE))
        .await
        .encode();
    commit_encoded(provider, &c1).await.expect("commit c1");
    after_the_round(provider).await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2), slice_position("c", 1)],
        "slice b's position is dropped; slices a and c keep theirs"
    );
    assert_eq!(
        mark(provider).await,
        vec![("before".to_string(), T0 + 1)],
        "the mark is just past slice b's stamp"
    );
    let committed = rows_of([10, 11, 20, 30]);
    // The inline tier is written to a data file, so the table holds no entry
    // under the late copy's id any more: only the mark tells it committed.
    provider
        .checkpoint_inlined_data()
        .await
        .expect("flush the inline tier");
    assert_eq!(
        inline_entries(provider).await,
        std::collections::BTreeMap::new(),
        "precondition: the committed batches' rows left the inline tier"
    );
    let error = commit_encoded(provider, &b1)
        .await
        .expect_err("a late copy of a retired slice's batch is refused");
    assert!(
        refused_by_mark(&error),
        "refused for the mark, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        committed,
        "the late copy adds its rows no second time"
    );
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("resend a1"),
        StagedCommit::AlreadyCommitted { position: 2 },
        "a kept slice's resent batch is answered from its position"
    );

    // Whatever its slice: a batch stamped before the mark may be a copy of
    // one a retired slice committed.
    let stale = rows_batch(provider, &[40], "d", 1, Some(T0)).await.encode();
    let error = commit_encoded(provider, &stale)
        .await
        .expect_err("a batch stamped before the mark is refused");
    assert!(
        refused_by_mark(&error),
        "refused for the mark, got: {error}"
    );
    let fresh = rows_batch(provider, &[41], "e", 1, Some(T0 + 1))
        .await
        .encode();
    assert_eq!(
        commit_encoded(provider, &fresh)
            .await
            .expect("commit a batch stamped at the mark"),
        StagedCommit::Committed { rows: 1 }
    );
    let committed = rows_of([10, 11, 20, 30, 41]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        committed
    );

    let reopened = fixture.reopen(&ctx).await;
    let error = commit_encoded(&reopened, &b1)
        .await
        .expect_err("the mark holds after a restart");
    assert!(
        refused_by_mark(&error),
        "refused for the mark, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        committed,
        "every batch committed once; the refused copies added nothing"
    );
}

/// What a build from before batches carried rows reads of an encoded batch:
/// the fields it knows.
#[derive(Clone, PartialEq, prost::Message)]
struct RecordBeforeRows {
    #[prost(uint32, tag = "1")]
    format: u32,
    #[prost(bytes = "vec", repeated, tag = "4")]
    files: Vec<Vec<u8>>,
    #[prost(uint64, tag = "5")]
    rows: u64,
    #[prost(string, tag = "7")]
    slice: String,
    #[prost(uint64, tag = "8")]
    number: u64,
    #[prost(int64, optional, tag = "10")]
    written_not_before_ms: Option<i64>,
}

/// A batch that carries its rows crosses the wire whole. A build that does
/// not know the field skips it and reads a batch of the same format that
/// declares the rows and no file, which a commit refuses, adding nothing and
/// leaving the slice's position where it was; the batch then commits where
/// its rows are read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_crosses_the_wire_and_a_build_without_rows_refuses_it() {
    use prost::Message as _;

    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_wire",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let staged = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    let rows = staged.inline.clone().expect("the batch carries its rows");
    let bytes = staged.encode();

    let decoded = StagedBatch::decode(&bytes).expect("decode the batch");
    assert_eq!(
        (
            decoded.id.slice.as_str(),
            decoded.id.number,
            decoded.rows,
            decoded.files.len(),
            decoded.written_not_before_ms,
            decoded.inline.as_ref(),
        ),
        ("a", 1, 2, 0, Some(STAGED_AT), Some(&rows)),
        "the decoded batch is the staged one"
    );

    let earlier =
        RecordBeforeRows::decode(bytes.as_slice()).expect("a build without rows decodes it");
    assert_eq!(
        (
            earlier.format,
            earlier.slice.as_str(),
            earlier.number,
            earlier.rows,
            earlier.files.len(),
            earlier.written_not_before_ms,
        ),
        (1, "a", 1, 2, 0, Some(STAGED_AT)),
        "a build without rows reads a batch of 2 rows that declares no file"
    );
    let mut as_earlier = decoded;
    as_earlier.inline = None;
    let error = provider
        .commit_staged_files(as_earlier)
        .await
        .expect_err("rows declared without files or a payload are refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason.contains("it declares 0 file(s) for 2 row(s)")),
        "refused as incomplete, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        Vec::new(),
        "the refused batch adds no rows"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "the refused batch advances no position"
    );

    assert_eq!(
        commit_encoded(provider, &bytes).await.expect("commit"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([10, 11])
    );
}

/// A batch whose rows are not what it declares, or that the dataset does not
/// take as rows, commits nothing: files declared beside the rows, another
/// row count, a payload that does not decode or is not of the length or the
/// schema declared, and no entry id are refused; rows encoded under another
/// schema than the dataset's, or sent to a dataset that keeps no rows
/// inline, conflict, so their stager stages them again. A resent batch that
/// committed is answered as committed before any of this is judged, and rows
/// the dataset holds under their entry id are not added under another slice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_that_is_not_what_it_declares_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_checked",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let base = || rows_batch(provider, &[10, 11], "v", 1, Some(STAGED_AT));
    let rows_of_batch = |batch: &mut StagedBatch, change: &dyn Fn(&mut StagedRows)| {
        change(batch.inline.as_mut().expect("the batch carries its rows"));
    };

    let mut with_files = base().await;
    with_files.files = stage_as(provider, &[30], "f", 1).await.files;
    let mut miscounted = base().await;
    miscounted.rows = 3;
    let mut truncated = base().await;
    rows_of_batch(&mut truncated, &|rows| {
        rows.payload.truncate(16);
        rows.ipc_len = rows.payload.len() as u64;
    });
    let mut longer = base().await;
    rows_of_batch(&mut longer, &|rows| rows.ipc_len += 1);
    let mut unnamed = base().await;
    rows_of_batch(&mut unnamed, &|rows| rows.entry_id.clear());
    let mut undeclared_schema = base().await;
    rows_of_batch(&mut undeclared_schema, &|rows| {
        let other = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("other", DataType::Int64, false),
        ]));
        rows.payload = crate::provider::table::serialize_batches_to_ipc(&[id_value_batch(
            other,
            &[10, 11],
            &[100, 110],
        )])
        .expect("encode rows of another schema");
        rows.ipc_len = rows.payload.len() as u64;
    });
    for (batch, reason) in [
        (with_files, "it carries its rows and declares 1 file(s) too"),
        (miscounted, "it carries 2 row(s), not the 3 it declares"),
        (truncated, "its rows cannot be read"),
        (longer, "its rows are a stream of"),
        (
            unnamed,
            "it carries rows without an id to commit them under",
        ),
        (
            undeclared_schema,
            "its rows are not of the schema it declares",
        ),
    ] {
        let error = provider
            .commit_staged_files(batch)
            .await
            .expect_err("a batch that is not what it declares is refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { reason: why, .. } if why.contains(reason)),
            "refused for '{reason}', got: {error}"
        );
    }

    let mut other_schema = base().await;
    rows_of_batch(&mut other_schema, &|rows| rows.schema ^= 1);
    let error = provider
        .commit_staged_files(other_schema)
        .await
        .expect_err("rows encoded under another schema conflict");
    assert!(
        matches!(&error, Error::StagedBatchConflict { rows: 2, reason, .. }
            if reason.contains("its rows are not for the dataset's current schema")),
        "a conflict, got: {error}"
    );
    let files_only = Fixture::new("staged_rows_no_inline", &ctx).await;
    let error = files_only
        .provider
        .commit_staged_files(
            rows_batch(&files_only.provider, &[10, 11], "v", 1, Some(STAGED_AT)).await,
        )
        .await
        .expect_err("a dataset that keeps no rows inline takes none");
    assert!(
        matches!(&error, Error::StagedBatchConflict { rows: 2, reason, .. }
            if reason.contains("staged without data files under the dataset's write-buffer limits")),
        "a conflict, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &files_only.provider, files_only.name).await,
        Vec::new()
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        Vec::new(),
        "no refused batch adds a row"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "no refused batch advances a position"
    );
    assert_eq!(
        inline_entries(provider).await,
        std::collections::BTreeMap::new(),
        "no refused batch adds an inline entry"
    );

    let committed = base().await.encode();
    let copy = || StagedBatch::decode(&committed).expect("decode the batch");
    assert_eq!(
        provider
            .commit_staged_files(copy())
            .await
            .expect("commit the batch"),
        StagedCommit::Committed { rows: 2 }
    );
    let mut resent_truncated = copy();
    rows_of_batch(&mut resent_truncated, &|rows| {
        rows.payload.truncate(rows.payload.len() / 2);
    });
    assert_eq!(
        provider
            .commit_staged_files(resent_truncated)
            .await
            .expect("a copy of a committed batch is answered from its slice's position"),
        StagedCommit::AlreadyCommitted { position: 1 },
        "a committed batch is answered as committed whatever its copy carries"
    );
    let mut under_another_slice = copy();
    under_another_slice.id = StagedBatchId {
        slice: "w".to_string(),
        number: 1,
    };
    let error = provider
        .commit_staged_files(under_another_slice)
        .await
        .expect_err("rows the dataset holds are not added under another slice");
    assert!(
        matches!(&error, Error::StagedBatchRefused { rows: 2, reason, .. }
            if reason.contains("its rows are already part of the dataset")),
        "refused as held, got: {error}"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([10, 11]),
        "the rows are held once"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("v", 1)]
    );
}

/// A round that commits a batch carrying its rows publishes an inline entry,
/// so it waits its turn among the table's inline writes: while an inline
/// append that drew a lower sequence has committed and not yet published,
/// the batch is neither committed nor visible, and the round holds neither
/// the visibility lock nor the listing fence, which that append's publish
/// takes. Once the append publishes, the batch commits, and every row reads
/// back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_publishes_after_the_inline_writes_before_it() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_turn",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT))
        .await
        .encode();

    // Park an inline append between its commit and its publish.
    let parked = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    let (parked_in_hook, resume_in_hook) = (Arc::clone(&parked), Arc::clone(&resume));
    *provider.test_pre_inline_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            parked_in_hook.notify_one();
            resume_in_hook.notified().await;
        })
    }));
    let append = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            insert_batch(&provider, id_value_batch(schema(), &[1], &[10])).await;
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), parked.notified())
        .await
        .expect("precondition: the append committed and reached its publish");

    let mut commit = {
        let table = provider.clone_for_write();
        let bytes = a1.clone();
        tokio::spawn(async move { commit_encoded(&table, &bytes).await })
    };
    // The round takes the write lock, then waits for the append's publish.
    let write_lock = provider.write_lock_arc();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while write_lock.try_lock().is_ok() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the batch's round takes the write lock");
    // Time for a round that did not wait to commit and answer: a round's
    // commit to this in-memory store takes a few milliseconds.
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut commit).await;
    assert!(
        early.is_err(),
        "the batch is not committed ahead of the inline append before it, got: {early:?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "the round records nothing before its turn"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        Vec::new(),
        "neither the append nor the batch is visible before the append publishes"
    );

    resume.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(30), append)
        .await
        .expect("the append publishes while the round waits for it")
        .expect("the append's task");
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(30), commit)
            .await
            .expect("the batch commits once the append has published")
            .expect("the commit's task")
            .expect("commit a1"),
        StagedCommit::Committed { rows: 1 }
    );
    let expected = rows_of([1, 10]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// A round with a batch that carries its rows does not hold the write lock
/// while it waits for an inline write before it whose scope writes the table
/// again: the scope's first write is committed with its record, so it stays
/// unpublished until the scope's owner commits, and its second write takes
/// the write lock meanwhile. The batch commits once the scope's writes are
/// published, above both, and every row reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_gives_the_write_lock_up_for_an_earlier_write_that_needs_it() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_yield",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT)).await;
    let a1_entry = entry_id(&a1);
    let a1 = a1.encode();

    // The first write of a scope whose owner commits its writes in one
    // record: buffered, and unpublished until then. The scope has not
    // sealed: it writes the table again below.
    let ((), after_commit) = crate::catalog::with_same_record_commits(insert_batch(
        provider,
        id_value_batch(schema(), &[1], &[10]),
    ))
    .await;
    assert!(
        provider.has_held_publishes(),
        "precondition: the scope's first write waits for its record to be published"
    );

    let mut commit = {
        let table = provider.clone_for_write();
        let bytes = a1.clone();
        tokio::spawn(async move { commit_encoded(&table, &bytes).await })
    };
    // Time for a round that did not wait to commit and answer.
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut commit).await;
    assert!(
        early.is_err(),
        "the batch is not committed ahead of the scope's unpublished write, got: {early:?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "the round records nothing while it waits"
    );

    let ((), second) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        after_commit.continue_scope(insert_batch(
            provider,
            id_value_batch(schema(), &[2], &[20]),
        )),
    )
    .await
    .expect(
        "the scope's second write takes the write lock while the batch's round waits for the scope",
    );
    after_commit.extend(second);
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut commit).await;
    assert!(
        early.is_err(),
        "the batch still waits for the scope's record, got: {early:?}"
    );

    after_commit
        .commit_pending_for(provider.catalog().as_ref(), provider.table_id())
        .await
        .expect("commit the scope's record");
    after_commit.run().await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(30), commit)
            .await
            .expect("the batch commits once the scope's writes are published")
            .expect("the commit's task")
            .expect("commit a1"),
        StagedCommit::Committed { rows: 1 }
    );
    let expected = rows_of([1, 2, 10]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    let entries = inline_entries(provider).await;
    let batch_sequence = entries[&a1_entry].1;
    let earlier: Vec<i64> = entries
        .iter()
        .filter(|(id, _)| **id != a1_entry)
        .map(|(_, (_, sequence))| *sequence)
        .collect();
    assert!(
        earlier.len() == 2 && earlier.iter().all(|sequence| *sequence < batch_sequence),
        "the batch's entry is above both of the scope's: {earlier:?} < {batch_sequence}"
    );
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// A round that queued for the write lock longer than it may give the lock up
/// for still gives it up for an inline write before it whose scope has not
/// published: the wait for the lock does not count against that bound, so the
/// batch commits once the scope's write is published instead of being refused
/// as soon as the round has the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_that_queued_long_for_the_write_lock_still_gives_it_up() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_long_queue",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let bound = std::time::Duration::from_secs(3);
    provider.staged_commits.set_earlier_writes_wait(bound);
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT))
        .await
        .encode();
    let ((), after_commit) = crate::catalog::with_same_record_commits(insert_batch(
        provider,
        id_value_batch(schema(), &[1], &[10]),
    ))
    .await;
    assert!(
        provider.has_held_publishes(),
        "precondition: the scope's write waits for its record to be published"
    );

    let held = provider.write_lock_arc().lock_owned().await;
    let mut commit = {
        let table = provider.clone_for_write();
        tokio::spawn(async move { commit_encoded(&table, &a1).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !provider.staged_commits.holds_rows() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the batch queues for the write lock");
    // The time the round queues is what is under test: longer than it may
    // give the lock up for.
    tokio::time::sleep(bound + std::time::Duration::from_millis(250)).await;
    drop(held);
    // Time for a round that does not wait to answer.
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut commit).await;
    assert!(
        early.is_err(),
        "the round gives the lock up for the scope's unpublished write, got: {early:?}"
    );

    after_commit
        .commit_pending_for(provider.catalog().as_ref(), provider.table_id())
        .await
        .expect("commit the scope's record");
    after_commit.run().await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(30), commit)
            .await
            .expect("the batch commits once the scope's write is published")
            .expect("the commit's task")
            .expect("commit a1"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10])
    );
}

/// A caller that holds the table's write lock with an inline write of its
/// own not yet published, and commits a batch that carries its rows under
/// that hold, is answered: the batch is not committed, as its rows would be
/// published ahead of that write's, and nothing of it is recorded. Sent
/// again once the caller's write is published, it commits, and every row
/// reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_under_its_callers_write_lock_does_not_wait_for_the_callers_own_write() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_held",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT))
        .await
        .encode();

    let held = Arc::new(provider.write_lock_arc().lock_owned().await);
    let (answer, after_commit) = crate::provider::write_lock_held::scope(
        Arc::clone(&held),
        crate::catalog::with_same_record_commits(async {
            insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
            assert!(
                provider.has_held_publishes(),
                "precondition: the caller's write waits for its record to be published"
            );
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                commit_encoded(provider, &a1),
            )
            .await
        }),
    )
    .await;
    let error = answer
        .expect("the batch is answered while its caller holds the write lock with a write of its own unpublished")
        .expect_err("the batch is not committed ahead of the caller's write");
    assert!(
        matches!(&error, Error::Catalog { .. })
            && error
                .to_string()
                .contains("a write to the dataset made before it has not been published yet"),
        "not committed, to be sent again, got: {error}"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "nothing of the batch is recorded"
    );
    drop(held);

    after_commit
        .commit_pending_for(provider.catalog().as_ref(), provider.table_id())
        .await
        .expect("commit the caller's record");
    after_commit.run().await;
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("send a1 again"),
        StagedCommit::Committed { rows: 1 }
    );
    let expected = rows_of([1, 10]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// Committing a batch that carries its rows checks the inline tier's flush
/// limits as an inline append does: once the rows committed pass a limit,
/// the tier is written to a data file, the entries are gone, and every row
/// still reads back exactly once, also after a restart; a resent batch is
/// still already committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_batches_past_the_inline_flush_limit_are_written_to_a_data_file() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_flush",
        &ctx,
        VortexConfig {
            inline_flush_max_rows: 4,
            ..VortexConfig::default()
        },
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let files_before = current_ranges(provider).await.len();

    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT))
        .await
        .encode();
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        inline_entries(provider).await.len(),
        1,
        "precondition: under the limit, the rows stay inline"
    );
    let a2 = rows_batch(provider, &[12, 13, 14], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );
    let expected = rows_of([10, 11, 12, 13, 14]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);

    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !inline_entries(provider).await.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the commit past the flush limit schedules the inline tier's flush");
    assert!(
        current_ranges(provider).await.len() > files_before,
        "the flushed rows are in a data file"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "each row reads back once after the flush"
    );
    assert_eq!(
        commit_encoded(provider, &a1).await.expect("resend a1"),
        StagedCommit::AlreadyCommitted { position: 2 },
        "a batch whose rows were flushed is still already committed"
    );
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// A stream of rows `(id, id * 10)`, one record batch per list of `batches`.
fn rows_stream(batches: &[&[i64]]) -> SendableRecordBatchStream {
    let batches: Vec<datafusion::error::Result<RecordBatch>> = batches
        .iter()
        .map(|ids| {
            let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
            Ok(id_value_batch(schema(), ids, &values))
        })
        .collect();
    Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(batches),
    ))
}

/// Stage `batches` on `provider` as batch `number` of `slice`, in the form
/// `stage_as` names, with no limit on what a message carries.
async fn stage_in_form(
    provider: &CayenneTableProvider,
    batches: &[&[i64]],
    slice: &str,
    number: u64,
    stage_as: StageAs,
) -> Result<StagedBatch> {
    provider
        .stage_append(
            rows_stream(batches),
            StagedBatchId {
                slice: slice.to_string(),
                number,
            },
            stage_as,
            usize::MAX,
        )
        .await
}

/// Why `staged`, asked for as rows, was not staged.
fn not_staged_as_rows(staged: Result<StagedBatch>) -> &'static str {
    match staged {
        Err(Error::StagedRowsUnsupported { reason, .. }) => reason,
        other => panic!("expected a batch refused as rows, got: {other:?}"),
    }
}

/// The stored payload of inline entry `id` of the table, as its catalog
/// holds it, decoded to `(id, value)` rows.
async fn inline_entry_rows(provider: &CayenneTableProvider, id: &str) -> Vec<(i64, i64)> {
    let entry = provider
        .catalog()
        .get_inlined_data(provider.table_id())
        .await
        .expect("read the inline entries")
        .into_iter()
        .find(|entry| entry.inlined_id == id)
        .expect("the catalog holds the entry");
    let mut rows = Vec::new();
    for batch in
        crate::provider::table::deserialize_inlined_entry(&entry).expect("decode the entry")
    {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("ids");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("values");
        rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
    }
    rows.sort_unstable();
    rows
}

/// A table that writes its dataset keeps the rows of a batch it stages, and
/// the batch's commit on that table takes them: nothing is decoded, and the
/// entry the catalog holds is the payload the stager encoded, even when the
/// copy the batch carries holds other rows of the same length. Taking them
/// removes them, so a second copy of the batch is decoded, and is already
/// committed. A copy that does not declare what was kept is decoded and
/// judged by what it carries, and the batch itself still commits afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_its_writer_staged_commits_from_the_rows_the_stager_kept() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_own",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let queue = &provider.staged_commits;
    // A batch of files first, whose times date the batches of rows.
    let a1 = stage_in_form(provider, &[&[1]], "a", 1, StageAs::Files)
        .await
        .expect("stage a1");
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!((queue.rows_decoded(), queue.own_rows_kept()), (0, 0));

    // Two record batches of one stream: one entry, kept as it decodes.
    let a2 = stage_in_form(provider, &[&[10], &[11, 12]], "a", 2, StageAs::Rows)
        .await
        .expect("stage a2");
    let a2_entry = entry_id(&a2);
    assert_eq!(queue.own_rows_kept(), 1, "the table keeps what it staged");
    let a2 = a2.encode();
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );
    assert_eq!(
        (queue.rows_decoded(), queue.own_rows_kept()),
        (0, 0),
        "the commit took the kept rows and decoded nothing"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11, 12])
    );
    assert_eq!(
        inline_entry_rows(provider, &a2_entry).await,
        rows_of([10, 11, 12])
    );
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("send a2 again"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    assert_eq!(
        queue.rows_decoded(),
        1,
        "a second copy finds nothing kept, so its rows are decoded"
    );

    // A copy whose bytes carry other rows of the same length: the commit
    // records what the stager encoded, which is what the kept rows are.
    let a3 = stage_in_form(provider, &[&[20, 21]], "a", 3, StageAs::Rows)
        .await
        .expect("stage a3");
    let a3_entry = entry_id(&a3);
    let mut other_rows = a3;
    {
        let rows = other_rows.inline.as_mut().expect("a3 carries its rows");
        let other = crate::provider::table::serialize_batches_to_ipc(&[id_value_batch(
            schema(),
            &[90, 91],
            &[900, 910],
        )])
        .expect("encode other rows");
        assert_eq!(
            (other.len(), rows.encoding),
            (
                rows.payload.len(),
                crate::inline_payload::Encoding::ArrowIpc
            ),
            "precondition: the other rows encode to the same length"
        );
        rows.payload = other;
    }
    assert_eq!(
        provider
            .commit_staged_files(other_rows)
            .await
            .expect("commit a3"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(queue.rows_decoded(), 1, "a3 was taken as kept");
    assert_eq!(
        inline_entry_rows(provider, &a3_entry).await,
        rows_of([20, 21]),
        "the catalog holds the rows the stager encoded"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11, 12, 20, 21]),
        "and a scan reads the same rows"
    );

    // A copy that declares another row count than was kept is decoded, and
    // refused for what it carries; the batch as staged commits after it.
    let a4 = stage_in_form(provider, &[&[30, 31]], "a", 4, StageAs::Rows)
        .await
        .expect("stage a4");
    let a4 = a4.encode();
    let mut miscounted = StagedBatch::decode(&a4).expect("decode a4");
    miscounted.rows = 3;
    let error = provider
        .commit_staged_files(miscounted)
        .await
        .expect_err("a copy that declares another row count is refused");
    assert!(
        matches!(&error, Error::StagedBatchRefused { reason, .. }
            if reason.contains("it carries 2 row(s), not the 3 it declares")),
        "refused for the rows it carries, got: {error}"
    );
    assert_eq!(
        (queue.rows_decoded(), queue.own_rows_kept()),
        (2, 0),
        "what was kept under the id is dropped with the copy that did not match it"
    );
    assert_eq!(
        commit_encoded(provider, &a4).await.expect("commit a4"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(queue.rows_decoded(), 3);
    let expected = rows_of([1, 10, 11, 12, 20, 21, 30, 31]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected,
        "a restarted writer reads the same rows"
    );
}

/// An inline entry as the inline cache holds it: its id, its sequence, and its
/// rows as id and value pairs.
type CachedEntry = (String, i64, Vec<(i64, i64)>);

/// The entries the table's inline cache holds now, without reading anything
/// in: each entry's id, its sequence and its `(id, value)` rows, in order.
fn cached_inline_entries(provider: &CayenneTableProvider) -> Vec<CachedEntry> {
    provider
        .inlined_cache
        .load()
        .view
        .iter()
        .map(|entry| {
            let mut rows = Vec::new();
            for batch in &entry.batches {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("ids");
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("values");
                rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
            }
            (
                entry.envelope.inlined_id.clone(),
                entry.envelope.sequence_number,
                rows,
            )
        })
        .collect()
}

/// The commit of a batch that carries its rows adds the batch's entry to the
/// readers' inline cache, as an inline append's publish adds its own: once a
/// scan has filled the cache, each commit leaves it holding exactly the
/// entries before plus the batch's, at the sequence the catalog holds it at,
/// current for the table's generation. A batch decoded on arrival, one taken
/// from what its stager kept, and two committed in one record all do. The
/// scan that follows reads every row once, and neither it nor the commits
/// read the cache back in from the catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_commit_adds_its_entry_to_the_inline_cache() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_cache",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    // What the cache must hold: each committed entry at the sequence the
    // catalog holds it at, in that order.
    let mut expected: Vec<CachedEntry> = Vec::new();
    let committed = |expected: &mut Vec<CachedEntry>,
                     entries: &std::collections::BTreeMap<String, (i64, i64)>,
                     id: &str,
                     ids: &[i64]| {
        expected.push((id.to_string(), entries[id].1, rows_of(ids.iter().copied())));
        expected.sort_by_key(|(_, sequence, _)| *sequence);
    };

    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    let a1_entry = entry_id(&a1);
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([10, 11])
    );
    committed(
        &mut expected,
        &inline_entries(provider).await,
        &a1_entry,
        &[10, 11],
    );
    assert_eq!(
        cached_inline_entries(provider),
        expected,
        "precondition: the scan filled the cache"
    );
    let filled = provider.inline_cache_refills();

    // A batch another process staged: decoded when it arrives.
    let a2 = rows_batch(provider, &[12], "a", 2, Some(STAGED_AT)).await;
    let a2_entry = entry_id(&a2);
    assert_eq!(
        commit_encoded(provider, &a2.encode())
            .await
            .expect("commit a2"),
        StagedCommit::Committed { rows: 1 }
    );
    committed(
        &mut expected,
        &inline_entries(provider).await,
        &a2_entry,
        &[12],
    );
    assert_eq!(
        cached_inline_entries(provider),
        expected,
        "the commit added the batch's entry to the cache"
    );
    assert_eq!(
        (
            provider.inlined_cache.load().generation,
            provider.cached_inlined_materialized_through_sequence()
        ),
        (provider.inlined_generation(), expected[1].1),
        "the cache is current through the entry, so the next read takes it as it is"
    );

    // A batch this table staged, of two record batches: taken as kept. A
    // batch of files staged first, and never committed, reads the store's
    // time that dates it.
    stage_in_form(provider, &[&[1]], "unsent", 1, StageAs::Files)
        .await
        .expect("stage a batch of files");
    let a3 = stage_in_form(provider, &[&[13], &[14]], "a", 3, StageAs::Rows)
        .await
        .expect("stage a3");
    let a3_entry = entry_id(&a3);
    let decoded = provider.staged_commits.rows_decoded();
    assert_eq!(
        commit_encoded(provider, &a3.encode())
            .await
            .expect("commit a3"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        provider.staged_commits.rows_decoded(),
        decoded,
        "precondition: a3 was taken from what its stager kept"
    );
    committed(
        &mut expected,
        &inline_entries(provider).await,
        &a3_entry,
        &[13, 14],
    );
    assert_eq!(cached_inline_entries(provider), expected);

    // Two batches of two slices in one record: both entries, in the order
    // of their sequences.
    let a4 = rows_batch(provider, &[15], "a", 4, Some(STAGED_AT)).await;
    let b1 = rows_batch(provider, &[20, 21], "b", 1, Some(STAGED_AT)).await;
    let (a4_entry, b1_entry) = (entry_id(&a4), entry_id(&b1));
    let answers = commit_together(provider, &[b1.encode(), a4.encode()]).await;
    assert_eq!(
        answers
            .into_iter()
            .map(|answer| answer.expect("each batch commits"))
            .collect::<Vec<_>>(),
        [2, 1].map(|rows| StagedCommit::Committed { rows })
    );
    let entries = inline_entries(provider).await;
    committed(&mut expected, &entries, &a4_entry, &[15]);
    committed(&mut expected, &entries, &b1_entry, &[20, 21]);
    assert_eq!(cached_inline_entries(provider), expected);
    assert_eq!(
        provider.inlined_cache.load().generation,
        provider.inlined_generation()
    );

    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([10, 11, 12, 13, 14, 15, 20, 21]),
        "a scan right after the commits reads every row once"
    );
    assert_eq!(
        provider.inline_cache_refills(),
        filled,
        "neither the commits nor the scan read the cache back in from the catalog"
    );
}

/// The rows of a committed batch that carries them are fed to the table's
/// maintained aggregates, as an inline append's are: the aggregates serve
/// them without a rebuild, batch after batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_commit_feeds_the_maintained_aggregates() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_maintaining(
        "staged_rows_aggregates",
        &ctx,
        vec![id_count_sum_spec()],
    )
    .await;
    let provider = &fixture.provider;
    let aggregate = build_id_count_sum_aggregate_exec();
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("the aggregates start from the empty table");

    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        collect_id_count_sum(&poll_maintained_serve(provider, &aggregate).await),
        vec![(10, 1, 100), (11, 1, 110)],
        "the aggregates serve the batch's rows"
    );

    let a2 = rows_batch(provider, &[10, 12], "a", 2, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a2).await.expect("commit a2"),
        StagedCommit::Committed { rows: 2 }
    );
    let served = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let served = collect_id_count_sum(&poll_maintained_serve(provider, &aggregate).await);
            if served.len() == 3 {
                break served;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the aggregates take in the second batch");
    assert_eq!(
        served,
        vec![(10, 2, 200), (11, 1, 110), (12, 1, 120)],
        "each batch's rows are counted once"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        vec![(10, 100), (10, 100), (11, 110), (12, 120)]
    );
}

/// A small batch is staged carrying its rows, writing nothing to the store,
/// once this process holds a time of the store to stamp it with: the first
/// batch, and one staged after that time went stale, are written as data
/// files, whose times the store tells, and stamp the batches after them. A
/// batch staged as rows holds its stream's rows in one entry under the
/// dataset's schema, stamped with the time read; committed, its rows read
/// back with the file batches', each once, also after a restart. Asked for
/// as rows, a batch that cannot be dated or has no rows is refused; a batch
/// of no rows is otherwise staged as it always was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_batch_is_staged_as_rows_once_a_store_time_is_known() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_stage",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;

    assert!(
        not_staged_as_rows(stage_in_form(provider, &[&[1]], "a", 1, StageAs::Rows).await)
            .contains("read no time of the dataset's store in the last 15 seconds"),
        "no time of the store is known yet, so nothing dates a batch of rows"
    );
    let a1 = stage_in_form(provider, &[&[10, 11]], "a", 1, StageAs::RowsWhenSmall)
        .await
        .expect("stage a1");
    assert!(
        a1.inline.is_none() && !a1.files.is_empty() && a1.rows == 2,
        "with no store time known, a small batch is written as data files: {a1:?}"
    );
    let read = a1.written_not_before_ms;
    assert!(read.is_some(), "the file batch reads the store's time");
    let objects = table_objects(&fixture).await;

    // Two record batches of one stream are one batch's rows.
    let a2 = stage_in_form(
        provider,
        &[&[12], &[13, 14]],
        "a",
        2,
        StageAs::RowsWhenSmall,
    )
    .await
    .expect("stage a2");
    let rows = a2.inline.clone().expect("a small batch carries its rows");
    assert!(
        a2.files.is_empty() && a2.rows == 3,
        "a batch that carries its rows declares no file: {a2:?}"
    );
    assert_eq!(
        a2.written_not_before_ms, read,
        "the batch is stamped with the store time the file batch read"
    );
    assert_eq!(
        Some(rows.schema),
        crate::stats::schema_identity(&schema()),
        "the rows are declared under the dataset's schema"
    );
    assert_eq!(
        crate::inline_payload::ipc_stream_len(rows.encoding, &rows.payload),
        Some(usize::try_from(rows.ipc_len).expect("a stream length")),
        "the payload holds a stream of the length declared"
    );
    assert_eq!(
        table_objects(&fixture).await,
        objects,
        "staging rows writes nothing to the store"
    );
    let a3 = stage_in_form(provider, &[&[15]], "a", 3, StageAs::Rows)
        .await
        .expect("stage a3 as rows");
    assert!(a3.inline.is_some() && a3.files.is_empty());
    assert_eq!(
        not_staged_as_rows(stage_in_form(provider, &[&[]], "a", 9, StageAs::Rows).await),
        "the batch has no rows"
    );
    let empty = stage_in_form(provider, &[&[]], "a", 4, StageAs::RowsWhenSmall)
        .await
        .expect("stage an empty batch");
    assert!(
        empty.inline.is_none() && empty.files.is_empty() && empty.rows == 0,
        "a batch of no rows declares nothing: {empty:?}"
    );

    // The time read goes stale: the next batch is written as data files, and
    // reads the store's time for the batches after it.
    provider
        .staged_commits
        .advance_stamp_clock(std::time::Duration::from_secs(15));
    assert!(
        not_staged_as_rows(stage_in_form(provider, &[&[1]], "a", 9, StageAs::Rows).await)
            .contains("read no time of the dataset's store in the last 15 seconds"),
        "a store time read 15 seconds ago dates no batch"
    );
    let a5 = stage_in_form(provider, &[&[16]], "a", 5, StageAs::RowsWhenSmall)
        .await
        .expect("stage a5");
    assert!(
        a5.inline.is_none() && !a5.files.is_empty(),
        "once the time read is stale, a small batch is written as data files: {a5:?}"
    );
    let a6 = stage_in_form(provider, &[&[17]], "a", 6, StageAs::RowsWhenSmall)
        .await
        .expect("stage a6");
    assert!(
        a6.inline.is_some(),
        "the file batch read the store's time again: {a6:?}"
    );

    for (batch, rows) in [(a1, 2), (a2, 3), (a3, 1), (empty, 0), (a5, 1), (a6, 1)] {
        assert_eq!(
            commit_encoded(provider, &batch.encode())
                .await
                .expect("commit"),
            StagedCommit::Committed { rows }
        );
    }
    let expected = rows_of(10..=17);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 6)]
    );
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// The store's time on the head of the table's log, in milliseconds.
async fn head_store_time(provider: &CayenneTableProvider) -> i64 {
    provider
        .catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog")
        .head_store_time(provider.table_id())
        .await
        .expect("read the log's head")
        .timestamp_millis()
}

/// A table that writes its dataset dates the rows it stages by the store's
/// time on its log's head once it has committed a round: with no file staged
/// here, nothing dates a batch of rows before the table's first commit, and
/// after it a small batch carries its rows, stamped with a time the head
/// carried between that commit and now, writing nothing to the store. The
/// time goes stale as a file's does, and the next commit reads it again. A
/// replica, which commits nothing, learns no time from the writer's commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_dates_the_rows_it_stages_by_the_store_time_of_its_own_commit() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_head_time",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    let no_time = "read no time of the dataset's store in the last 15 seconds";
    assert!(
        not_staged_as_rows(stage_in_form(provider, &[&[1]], "x", 1, StageAs::Rows).await)
            .contains(no_time),
        "precondition: before any commit or file, nothing dates a batch of rows"
    );

    // A batch another instance staged commits here: the table has written
    // its log's head, and reads the store's time on it.
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT)).await;
    let before_commit = head_store_time(provider).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 1 }
    );
    after_the_round(provider).await;
    let objects = table_objects(&fixture).await;
    let b1 = stage_in_form(provider, &[&[20, 21]], "b", 1, StageAs::RowsWhenSmall)
        .await
        .expect("stage b1");
    assert!(
        b1.inline.is_some() && b1.files.is_empty(),
        "after its own commit the table stages a small batch as rows: {b1:?}"
    );
    let stamp = b1
        .written_not_before_ms
        .expect("a batch of rows is stamped");
    let head = head_store_time(provider).await;
    assert!(
        before_commit <= stamp && stamp <= head,
        "stamped with a time the log's head carried since the commit began: {before_commit} <= {stamp} <= {head}"
    );
    assert_eq!(
        table_objects(&fixture).await,
        objects,
        "no data file was written to read a time"
    );
    assert_eq!(
        provider.commit_staged_files(b1).await.expect("commit b1"),
        StagedCommit::Committed { rows: 2 }
    );

    // The time kept goes stale; the next commit reads the head again.
    provider
        .staged_commits
        .advance_stamp_clock(std::time::Duration::from_secs(15));
    assert!(
        not_staged_as_rows(stage_in_form(provider, &[&[1]], "x", 1, StageAs::Rows).await)
            .contains(no_time),
        "a head time kept for 15 seconds dates no batch"
    );
    let a2 = rows_batch(provider, &[11], "a", 2, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a2).await.expect("commit a2"),
        StagedCommit::Committed { rows: 1 }
    );
    after_the_round(provider).await;
    let b2 = stage_in_form(provider, &[&[22]], "b", 2, StageAs::Rows)
        .await
        .expect("stage b2 as rows");
    let later = b2
        .written_not_before_ms
        .expect("a batch of rows is stamped");
    assert!(
        stamp <= later && later <= head_store_time(provider).await,
        "stamped with a time the head carried at the later commit or since: {stamp} <= {later}"
    );
    assert_eq!(
        provider.commit_staged_files(b2).await.expect("commit b2"),
        StagedCommit::Committed { rows: 1 }
    );

    // A replica commits nothing, so the writer's commits teach it no time.
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;
    assert!(
        not_staged_as_rows(stage_in_form(&replica, &[&[1]], "r", 1, StageAs::Rows).await)
            .contains(no_time),
        "a replica dates its rows only by a file it staged"
    );

    let expected = rows_of([10, 11, 20, 21, 22]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, name).await, expected);
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, name).await,
        expected
    );
}

/// A batch is staged as rows only within the limits the dataset's inline
/// tier puts on an append, and within what one message carries: at the row
/// limit it carries its rows; one row past it, or with rows larger than a
/// message carries, it is written as data files, or refused when asked for
/// as rows. A dataset that keeps no rows inline stages none as rows. Either
/// way every row commits and reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_past_the_inline_limits_is_staged_as_files() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_limits",
        &ctx,
        VortexConfig {
            inline_max_rows: 4,
            ..VortexConfig::default()
        },
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    // A file batch reads the store's time, which dates the batches after it.
    let a1 = stage_in_form(provider, &[&[1]], "a", 1, StageAs::Files)
        .await
        .expect("stage a1");
    assert!(a1.inline.is_none() && !a1.files.is_empty());

    let at_the_limit = stage_in_form(provider, &[&[10, 11], &[12, 13]], "a", 2, StageAs::Rows)
        .await
        .expect("a batch at the row limit carries its rows");
    assert_eq!(at_the_limit.rows, 4);
    let over: &[&[i64]] = &[&[20, 21], &[22, 23, 24]];
    assert_eq!(
        not_staged_as_rows(stage_in_form(provider, over, "a", 9, StageAs::Rows).await),
        "the batch is larger than the dataset keeps as rows"
    );
    let past_the_limit = stage_in_form(provider, over, "a", 3, StageAs::RowsWhenSmall)
        .await
        .expect("stage a batch one row past the limit");
    assert!(
        past_the_limit.inline.is_none()
            && !past_the_limit.files.is_empty()
            && past_the_limit.rows == 5,
        "one row past the limit, the batch is written as data files, whole: {past_the_limit:?}"
    );

    let id = |number| StagedBatchId {
        slice: "a".to_string(),
        number,
    };
    let carried = at_the_limit
        .inline
        .as_ref()
        .expect("the batch carries its rows")
        .payload
        .len();
    assert_eq!(
        not_staged_as_rows(
            provider
                .stage_append(rows_stream(&[&[30]]), id(9), StageAs::Rows, 8)
                .await
        ),
        "the rows are more than one message to the dataset's writer carries"
    );
    let too_large_to_send = provider
        .stage_append(
            rows_stream(&[&[30, 31, 32, 33]]),
            id(4),
            StageAs::RowsWhenSmall,
            carried - 1,
        )
        .await
        .expect("stage rows larger than a message carries");
    assert!(
        too_large_to_send.inline.is_none() && !too_large_to_send.files.is_empty(),
        "rows larger than a message carries are written as data files: {too_large_to_send:?}"
    );
    let fits_a_message = provider
        .stage_append(
            rows_stream(&[&[40, 41, 42, 43]]),
            id(5),
            StageAs::RowsWhenSmall,
            carried,
        )
        .await
        .expect("stage rows a message carries");
    assert!(fits_a_message.inline.is_some(), "{fits_a_message:?}");

    for (batch, rows) in [
        (a1, 1),
        (at_the_limit, 4),
        (past_the_limit, 5),
        (too_large_to_send, 4),
        (fits_a_message, 4),
    ] {
        assert_eq!(
            commit_encoded(provider, &batch.encode())
                .await
                .expect("commit"),
            StagedCommit::Committed { rows }
        );
    }
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(
            [1].into_iter()
                .chain(10..=13)
                .chain(20..=24)
                .chain(30..=33)
                .chain(40..=43)
        )
    );

    // A dataset that keeps no rows inline.
    let files_only = Fixture::new("staged_rows_limits_files_only", &ctx).await;
    let first = stage_in_form(&files_only.provider, &[&[1]], "f", 1, StageAs::Files)
        .await
        .expect("stage a file batch");
    assert_eq!(
        not_staged_as_rows(
            stage_in_form(&files_only.provider, &[&[2]], "f", 9, StageAs::Rows).await
        ),
        "the batch is larger than the dataset keeps as rows"
    );
    let second = stage_in_form(
        &files_only.provider,
        &[&[2]],
        "f",
        2,
        StageAs::RowsWhenSmall,
    )
    .await
    .expect("stage a small batch");
    assert!(
        second.inline.is_none() && !second.files.is_empty(),
        "a dataset that keeps no rows inline stages every batch as data files: {second:?}"
    );
    for batch in [first, second] {
        commit_encoded(&files_only.provider, &batch.encode())
            .await
            .expect("commit");
    }
    assert_eq!(
        collect_id_value_pairs(&ctx, &files_only.provider, files_only.name).await,
        rows_of([1, 2])
    );
}

/// A replica stages a small batch carrying its rows, writing nothing to the
/// store, once a batch it wrote as data files read the store's time; it
/// commits no batch itself. The writer commits both batches, and both
/// instances then read their rows, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_stages_rows_and_the_writer_commits_them() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_on_replica",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let name = fixture.name;
    insert_batch(&fixture.provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica(&replica_ctx).await;

    let b1 = stage_in_form(&replica, &[&[100, 101]], "r", 1, StageAs::RowsWhenSmall)
        .await
        .expect("stage b1 on the replica");
    assert!(
        b1.inline.is_none() && !b1.files.is_empty(),
        "the replica's first batch is written as data files: {b1:?}"
    );
    let objects = table_objects(&fixture).await;
    let b2 = stage_in_form(&replica, &[&[102]], "r", 2, StageAs::RowsWhenSmall)
        .await
        .expect("stage b2 on the replica");
    assert!(
        b2.inline.is_some() && b2.files.is_empty(),
        "the replica's next small batch carries its rows: {b2:?}"
    );
    assert_eq!(
        table_objects(&fixture).await,
        objects,
        "the replica writes nothing to the store for a batch of rows"
    );
    let (b1, b2) = (b1.encode(), b2.encode());

    let error = commit_encoded(&replica, &b2)
        .await
        .expect_err("a replica commits no batch");
    assert!(
        matches!(error, Error::StagedBatchNotPublisher { .. }),
        "answered as not the publisher, got: {error}"
    );
    for (batch, rows) in [(&b1, 2), (&b2, 1)] {
        assert_eq!(
            commit_encoded(&fixture.provider, batch)
                .await
                .expect("commit on the writer"),
            StagedCommit::Committed { rows }
        );
    }
    let expected = rows_of([1, 100, 101, 102]);
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected,
        "the writer reads the batches the replica staged"
    );
    assert_eq!(
        collect_id_value_pairs(&replica_ctx, &replica, name).await,
        expected,
        "the replica reads its batches once the writer commits them"
    );
}

/// Which request of a round's commit a test holds at the store: the upload of
/// the record's own object, or the write of the log's head that names it.
#[derive(Clone, Copy, Debug)]
enum HeldAt {
    RecordUpload,
    HeadWrite,
}

/// A table that keeps small appends inline, whose log puts every record of
/// more than 256 bytes in an object of its own, as a record that carries a
/// batch's rows is, in a store whose requests a test holds and fails.
struct StalledStore {
    faults: Arc<object_store_sim::fault::FaultStore>,
    fixture: Fixture,
    ctx: SessionContext,
}

impl StalledStore {
    async fn new(name: &'static str, config: VortexConfig) -> Self {
        let ctx = SessionContext::new();
        let faults = Arc::new(object_store_sim::fault::FaultStore::new(
            Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        ));
        let fixture = Fixture::keeping_rows_inline_with(
            name,
            &ctx,
            config,
            Arc::clone(&faults) as Arc<dyn ObjectStore>,
            NativeCatalogConfig {
                log: object_store_occ::headlog::HeadLogConfig {
                    spill_above_bytes: 256,
                    // The object is written before the head that names it,
                    // so a test that holds the upload holds the commit.
                    newest_payload_max_bytes: 0,
                    ..object_store_occ::headlog::HeadLogConfig::default()
                },
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..NativeCatalogConfig::default()
            },
        )
        .await;
        Self {
            faults,
            fixture,
            ctx,
        }
    }

    fn provider(&self) -> &CayenneTableProvider {
        &self.fixture.provider
    }

    /// The operation `at` is, and whether a path is the one it writes.
    fn request(at: HeldAt) -> (object_store_sim::Op, fn(&ObjectStorePath) -> bool) {
        match at {
            HeldAt::RecordUpload => (object_store_sim::Op::Create, |path| {
                path.as_ref().contains("/records/")
            }),
            HeldAt::HeadWrite => (object_store_sim::Op::Cas, |path| {
                path.as_ref().contains("/datasets/") && path.as_ref().ends_with("/head")
            }),
        }
    }

    /// Hold the next request `at`, and with it every copy of it: the log sends
    /// a head write again that the store has not answered within two seconds,
    /// and a copy that reached the store would commit the round. The table's
    /// statistics update writes the head too, a second after a commit, so what
    /// earlier commits scheduled runs first.
    async fn hold_next(&self, at: HeldAt) {
        self.provider()
            .flush_pending_maintenance()
            .await
            .expect("drain the earlier commits' maintenance");
        let (op, is_it) = Self::request(at);
        self.faults
            .arm(op, is_it, object_store_sim::fault::Fault::Stall);
    }

    /// Refuse the `requests` requests `at` that follow those already armed,
    /// copies of a held one included.
    fn refuse_next(&self, at: HeldAt, requests: usize) {
        let (op, is_it) = Self::request(at);
        for _ in 0..requests {
            self.faults
                .arm(op, is_it, object_store_sim::fault::Fault::Fail);
        }
    }

    /// Commit the batch encoded in `sent` from a task of its own, and return
    /// once the store holds its commit at `at`.
    async fn commit_held_at(&self, at: HeldAt, sent: &[u8]) -> HeldCommit {
        self.hold_next(at).await;
        self.commit_until_held(sent).await
    }

    /// Commit the batch encoded in `sent` from a task of its own, and return
    /// once the store holds a request of it.
    async fn commit_until_held(&self, sent: &[u8]) -> HeldCommit {
        let last = self.faults.held_ids().into_iter().max();
        let answer = tokio::spawn({
            let provider = self.provider().clone_for_write();
            let sent = sent.to_vec();
            async move { commit_encoded(&provider, &sent).await }
        });
        let request = soon("the store holds the commit", self.faults.wait_held(last)).await;
        HeldCommit { request, answer }
    }

    /// Commit the batches encoded in `sent` in one round, from a task of its
    /// own, and return once the store holds a request of the round.
    async fn commit_together_until_held(&self, sent: &[Vec<u8>]) -> HeldRound {
        let last = self.faults.held_ids().into_iter().max();
        let answers = send_together(self.provider(), sent, async {}).await;
        let request = soon(
            "the store holds a request of the round",
            self.faults.wait_held(last),
        )
        .await;
        HeldRound { request, answers }
    }

    /// Let `held` go on, and return its answer.
    async fn release(&self, held: HeldCommit) -> Result<StagedCommit> {
        self.faults
            .deliver(held.request)
            .await
            .expect("the held request lands");
        self.faults
            .respond(held.request)
            .expect("answer the held request");
        soon("the released commit answers", held.answer)
            .await
            .expect("the commit's task")
    }

    /// The table's rows and its `count(*)`, as queries read them, each
    /// without waiting for a held commit: from what the table keeps in
    /// memory, then again with that read back in from its catalog.
    async fn expect_rows(&self, ids: &[i64], when: &str) {
        let expected = rows_of(ids.iter().copied());
        for rebuilt in [false, true] {
            if rebuilt {
                self.provider().rebuild_scan_inputs_on_next_read();
            }
            let read = soon(
                &format!("a query {when} answers (rebuilt: {rebuilt})"),
                collect_id_value_pairs(&self.ctx, self.provider(), self.fixture.name),
            )
            .await;
            assert_eq!(read, expected, "the rows {when} (rebuilt: {rebuilt})");
            let count = soon(
                &format!("a count {when} answers (rebuilt: {rebuilt})"),
                self.count_star(),
            )
            .await;
            assert_eq!(
                count,
                i64::try_from(expected.len()).expect("row count"),
                "count(*) {when} (rebuilt: {rebuilt})"
            );
        }
    }

    /// `count(*)` as a query plans it: from the table's statistics while they
    /// are exact.
    async fn count_star(&self) -> i64 {
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(self.provider().clone_for_write()))
            .expect("register");
        let counted = ctx
            .sql("SELECT count(*) FROM t")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("count");
        counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("an Int64 column")
            .value(0)
    }

    /// The rows a restarted process reads.
    async fn expect_rows_after_restart(&self, ids: &[i64]) {
        let ctx = SessionContext::new();
        let restarted = self.fixture.reopen(&ctx).await;
        assert_eq!(
            collect_id_value_pairs(&ctx, &restarted, self.fixture.name).await,
            rows_of(ids.iter().copied()),
            "a restart reads the same rows"
        );
    }
}

/// A commit the store holds, and the task that waits for its answer.
struct HeldCommit {
    request: u64,
    answer: tokio::task::JoinHandle<Result<StagedCommit>>,
}

/// A round of several batches the store holds a request of, and the tasks
/// that wait for the batches' answers, in the order the batches were sent.
struct HeldRound {
    request: u64,
    answers: Vec<tokio::task::JoinHandle<Result<StagedCommit>>>,
}

impl HeldRound {
    /// Every batch's answer, once the round has answered them all.
    async fn answers(self) -> Vec<Result<StagedCommit>> {
        let mut answers = Vec::with_capacity(self.answers.len());
        for answer in self.answers {
            answers.push(answer.await.expect("the commit's task"));
        }
        answers
    }
}

/// `work`, which is expected not to wait for a held request.
async fn soon<T>(what: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(20), work)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for this: {what}"))
}

#[tokio::test]
async fn a_write_lock_waiter_precedes_batches_queued_during_a_staged_round() {
    soon("the waiter and both rounds finish", async {
        let store = StalledStore::new("staged_lock_queue", VortexConfig::default()).await;
        let provider = store.provider();
        let first = [
            rows_batch(provider, &[1], "a", 1, Some(STAGED_AT)).await,
            rows_batch(provider, &[2], "b", 1, Some(STAGED_AT)).await,
            rows_batch(provider, &[3], "c", 1, Some(STAGED_AT)).await,
        ]
        .map(StagedBatch::encode);
        let later = rows_batch(provider, &[4], "a", 2, Some(STAGED_AT)).await;

        store.hold_next(HeldAt::HeadWrite).await;
        let held = store.commit_together_until_held(&first).await;
        // Poll once to put the waiter in the lock's FIFO before the next batch.
        let mut waiter = std::pin::pin!(provider.write_lock_arc().lock_owned());
        assert!(futures::poll!(&mut waiter).is_pending());
        let table = provider.clone_for_write();
        let next = tokio::spawn(async move { table.commit_staged_files(later).await });
        while provider.staged_commits.queued() == 0 {
            tokio::task::yield_now().await;
        }
        store
            .faults
            .deliver(held.request)
            .await
            .expect("write the first head");
        store
            .faults
            .respond(held.request)
            .expect("answer the first round");

        let guard = waiter.await;
        assert_eq!(
            provider.staged_commits.queued(),
            1,
            "a task from the first round must not take the later batch ahead of the waiter"
        );
        drop(guard);
        for answer in held.answers().await {
            assert_eq!(
                answer.expect("first round"),
                StagedCommit::Committed { rows: 1 }
            );
        }
        assert_eq!(
            next.await.expect("later task").expect("later commit"),
            StagedCommit::Committed { rows: 1 }
        );
        store.expect_rows(&[1, 2, 3, 4], "after both rounds").await;
    })
    .await;
}

/// Queries that start while a round of batches carrying their rows commits
/// answer from the rows committed before it, wherever the store holds the
/// commit, and the round's rows appear once it commits, each once.
async fn queries_answer_while_a_rows_commit_is_held(name: &'static str, at: HeldAt) {
    let store = StalledStore::new(name, VortexConfig::default()).await;
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    store.expect_rows(&[1, 2], "before the held commit").await;
    let a2 = rows_batch(provider, &[10, 11, 12], "a", 2, Some(STAGED_AT))
        .await
        .encode();

    let held = store.commit_held_at(at, &a2).await;
    store.expect_rows(&[1, 2], "while the commit is held").await;
    assert!(
        !held.answer.is_finished(),
        "precondition: the commit is still held"
    );
    assert_eq!(
        store.release(held).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );

    let expected = [1, 2, 10, 11, 12];
    store.expect_rows(&expected, "after the commit").await;
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("resend a2"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    store.expect_rows(&expected, "after the resend").await;
    store.expect_rows_after_restart(&expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_answer_while_the_head_write_of_a_rows_commit_is_held() {
    queries_answer_while_a_rows_commit_is_held("staged_rows_held_head", HeldAt::HeadWrite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_answer_while_the_record_of_a_rows_commit_uploads() {
    queries_answer_while_a_rows_commit_is_held("staged_rows_held_record", HeldAt::RecordUpload)
        .await;
}

/// A round whose commit fails for good, after the store held it: queries
/// answer from the rows committed before it all along, its rows never
/// appear, and the batch sent again commits once.
async fn a_held_rows_commit_that_fails_adds_no_rows(name: &'static str, at: HeldAt) {
    let store = StalledStore::new(name, VortexConfig::default()).await;
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let a2 = rows_batch(provider, &[10, 11, 12], "a", 2, Some(STAGED_AT))
        .await
        .encode();

    // The held request and every retry of it fail: the commit and its two
    // retries upload the record once each, and send its head three times.
    let retries = match at {
        HeldAt::RecordUpload => 2,
        HeldAt::HeadWrite => 8,
    };
    let refused_before = store.faults.blocked().len();
    store.hold_next(at).await;
    store.refuse_next(at, retries);
    let held = store.commit_until_held(&a2).await;
    store.expect_rows(&[1, 2], "while the commit is held").await;
    store
        .faults
        .drop_response(held.request)
        .expect("fail the held request");
    let error = soon("the failed commit answers", held.answer)
        .await
        .expect("the commit's task")
        .expect_err("the store refused every attempt at the commit");
    assert_eq!(
        store.faults.blocked().len() - refused_before,
        retries,
        "precondition: every retry was refused, got: {error}"
    );
    store
        .expect_rows(&[1, 2], &format!("after the commit failed ({error})"))
        .await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)],
        "the failed batch's position did not move"
    );

    assert_eq!(
        commit_encoded(provider, &a2).await.expect("resend a2"),
        StagedCommit::Committed { rows: 3 }
    );
    let expected = [1, 2, 10, 11, 12];
    store.expect_rows(&expected, "after the resend").await;
    store.expect_rows_after_restart(&expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_commit_whose_head_write_fails_adds_no_rows() {
    a_held_rows_commit_that_fails_adds_no_rows("staged_rows_failed_head", HeldAt::HeadWrite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_commit_whose_record_upload_fails_adds_no_rows() {
    a_held_rows_commit_that_fails_adds_no_rows("staged_rows_failed_record", HeldAt::RecordUpload)
        .await;
}

/// Queries that start while a round of files and rows commits answer wherever
/// the store holds one of the round's head writes, from the log's state
/// before that write: without the round while its record of files is held,
/// and with the files but without the rows while its record of rows is held,
/// so no query reads rows before their record commits. Each batch is answered
/// once its own record is published: the batch of files while the store
/// still holds the record of rows, the batch of rows only after that record
/// lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_answer_through_every_head_write_of_a_round_of_files_and_rows() {
    let store = StalledStore::new("staged_mixed_held", VortexConfig::default()).await;
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let files = stage_as(provider, &[10, 11], "a", 2).await;
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the batch declares files"
    );
    let rows = rows_batch(provider, &[20], "b", 1, Some(STAGED_AT)).await;
    let sent = [files, rows].map(StagedBatch::encode);
    let read = || collect_id_value_pairs(&store.ctx, provider, store.fixture.name);

    store.hold_next(HeldAt::HeadWrite).await;
    // The statistics update of the published files writes the head too: it
    // waits until the round is over.
    let (round_over, wait_for_it) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_maintenance_statistics_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = wait_for_it.await;
        })
    }));
    let held = store.commit_together_until_held(&sent).await;
    let files_record = held.request;
    let [mut files_commit, mut rows_commit]: [_; 2] = held
        .answers
        .try_into()
        .expect("a task for each batch of the round");

    // The store holds the head write of the round's first record, the files.
    assert_eq!(
        soon(
            "a query answers while the store holds the record of files",
            read()
        )
        .await,
        rows_of([1, 2]),
        "a query reads the table without the round while its first record is held"
    );
    assert_eq!(
        (files_commit.is_finished(), rows_commit.is_finished()),
        (false, false),
        "no batch is answered before its record commits"
    );
    // The round's next head write is held too, before this one goes on. The
    // store may hold copies of this one by then, which have its bytes.
    let files_head = store
        .faults
        .held_bytes(files_record)
        .expect("a held head write");
    let (op, is_it) = StalledStore::request(HeldAt::HeadWrite);
    store.faults.arm_put(
        op,
        {
            let files_head = files_head.clone();
            move |path, head| is_it(path) && bytes::Bytes::from(head.clone()) != files_head
        },
        object_store_sim::fault::Fault::Stall,
    );
    store
        .faults
        .deliver(files_record)
        .await
        .expect("the record of files lands");
    store
        .faults
        .respond(files_record)
        .expect("answer the record of files");
    let rows_record = soon("the round writes the head for its record of rows", async {
        let mut held = files_record;
        while store.faults.held_bytes(held).as_ref() == Some(&files_head) {
            held = store.faults.wait_held(Some(held)).await;
        }
        held
    })
    .await;

    // The store holds the head write of the round's second record, the rows.
    assert_eq!(
        soon(
            "the batch of files is answered while the store holds the record of rows",
            &mut files_commit
        )
        .await
        .expect("the commit's task")
        .expect("the batch of files commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        soon(
            "a query answers while the store holds the record of rows",
            read()
        )
        .await,
        rows_of([1, 2, 10, 11]),
        "a query reads the published files, and not the rows whose record the store holds"
    );
    assert!(
        !rows_commit.is_finished(),
        "the batch of rows is not answered before its record commits"
    );
    store
        .faults
        .deliver(rows_record)
        .await
        .expect("the record of rows lands");
    store
        .faults
        .respond(rows_record)
        .expect("answer the record of rows");
    assert_eq!(
        soon(
            "the batch of rows is answered once its record lands",
            &mut rows_commit
        )
        .await
        .expect("the commit's task")
        .expect("the batch of rows commits"),
        StagedCommit::Committed { rows: 1 }
    );
    drop(round_over);

    let expected = [1, 2, 10, 11, 20];
    store.expect_rows(&expected, "after the round").await;
    store.expect_rows_after_restart(&expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_records_nothing_after_a_failed_record_of_another_slice() {
    a_round_records_nothing_after_a_failed_record("staged_mixed_failed", ("b", 1)).await;
}

/// The later batch is the next of the failed record's own slice: committed, it
/// would move the slice's position past a batch that never committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_records_nothing_after_a_failed_record_of_the_same_slice() {
    a_round_records_nothing_after_a_failed_record("staged_mixed_failed_slice", ("a", 3)).await;
}

/// When a record of a round of files and rows does not commit, the round
/// records nothing after it: the batch of its later record, batch `later` (its
/// slice and number), is answered with that record's error, none of the
/// round's rows appear, no slice's position moves, and each batch commits once
/// when it is sent again.
async fn a_round_records_nothing_after_a_failed_record(name: &'static str, later: (&str, u64)) {
    let store = StalledStore::new(name, VortexConfig::default()).await;
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let files = stage_as(provider, &[10, 11], "a", 2).await;
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the batch declares files"
    );
    let rows = rows_batch(provider, &[20], later.0, later.1, Some(STAGED_AT)).await;
    let sent = [files, rows].map(StagedBatch::encode);

    // The head write of the round's first record, slice a's files, and every
    // retry of it fail; a head write after those would land.
    let retries = 8;
    let refused_before = store.faults.blocked().len();
    store.hold_next(HeldAt::HeadWrite).await;
    store.refuse_next(HeldAt::HeadWrite, retries);
    let held = store.commit_together_until_held(&sent).await;
    store
        .faults
        .drop_response(held.request)
        .expect("fail the held request");
    let errors: Vec<String> = soon("the failed round answers", held.answers())
        .await
        .into_iter()
        .map(|answer| match answer {
            Ok(committed) => format!("committed: {committed:?}"),
            Err(error) => error.to_string(),
        })
        .collect();
    assert_eq!(
        store.faults.blocked().len() - refused_before,
        retries,
        "precondition: every retry of the first record was refused, and the store refused \
         nothing else: {errors:?}"
    );
    assert_eq!(
        errors[1], errors[0],
        "the batch of the later record is answered with the first record's error"
    );
    assert!(
        !errors[0].starts_with("committed"),
        "the first record's batch did not commit: {errors:?}"
    );
    store
        .expect_rows(&[1, 2], "after the round's first record failed")
        .await;
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)],
        "no slice's position moved"
    );

    let answers: Vec<StagedCommit> = commit_together(provider, &sent)
        .await
        .into_iter()
        .map(|answer| answer.expect("each batch commits when it is sent again"))
        .collect();
    assert_eq!(answers, [2, 1].map(|rows| StagedCommit::Committed { rows }));
    let mut positions = std::collections::BTreeMap::from([("a", 2)]);
    positions.insert(later.0, i64::try_from(later.1).expect("the batch's number"));
    assert_eq!(
        slice_positions(provider).await,
        positions
            .into_iter()
            .map(|(slice, number)| slice_position(slice, number))
            .collect::<Vec<_>>(),
        "each slice's position is its last batch"
    );
    let expected = [1, 2, 10, 11, 20];
    store.expect_rows(&expected, "after the resend").await;
    store.expect_rows_after_restart(&expected).await;
}

/// When the store applies a round's first record and its answer is lost, the
/// round reads back that the record landed and answers its batch as
/// committed, and still records nothing after it: the batch of its later
/// record, the next of the same slice, is answered with an error, its rows do
/// not appear, the slice's position is the first record's batch, and the
/// later batch commits once when it is sent again. A restart reads the same
/// rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_records_nothing_after_a_record_whose_answer_is_lost() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline(
        "staged_mixed_lost_answer",
        &ctx,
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
    let files = stage_as(provider, &[10, 11], "a", 1).await;
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the batch declares files"
    );
    let rows = rows_batch(provider, &[20], "a", 2, Some(STAGED_AT)).await;
    let sent = [files, rows].map(StagedBatch::encode);
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let is_head = |path: &ObjectStorePath| path.as_ref().ends_with("/head");

    let seen = faults.log().len();
    // The first record lands and its answer is lost, and the log writer's own
    // read of the head fails too, so the commit reports a failure and the
    // table reads its outcome back from the recovered log.
    faults.arm(Op::Cas, is_head, Fault::DropResponse);
    faults.arm(Op::Get, is_head, Fault::Fail);
    let [files_answer, rows_answer]: [_; 2] = commit_together(provider, &sent)
        .await
        .try_into()
        .expect("an answer for each batch");
    assert_eq!(
        faults.log()[seen..]
            .iter()
            .filter(|applied| applied.op == Op::Cas && is_head(&applied.path))
            .map(|applied| applied.result.is_ok())
            .collect::<Vec<_>>(),
        [true],
        "precondition: the round wrote the log's head once, for its first record, and the \
         store applied it"
    );
    assert_eq!(
        files_answer.expect("a record that landed commits"),
        StagedCommit::Committed { rows: 2 },
        "the round reads back that its first record landed"
    );
    let error = rows_answer
        .expect_err("the batch of the later record is not committed")
        .to_string();
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11]),
        "the first record's rows, and none of the later record's: {error}"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)],
        "the slice's position is the first record's batch"
    );

    assert_eq!(
        commit_encoded(provider, &sent[1])
            .await
            .expect("resend the later batch"),
        StagedCommit::Committed { rows: 1 },
        "the later batch commits when it is sent again"
    );
    assert_eq!(
        commit_encoded(provider, &sent[0])
            .await
            .expect("resend the first batch"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    let expected = rows_of([1, 10, 11, 20]);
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
}

/// When the sequences for a round's first record cannot be reserved, the
/// round records nothing: the batch of its later record, the next of the same
/// slice, is answered with the same error instead of committing ahead of the
/// batch before it, no row of the round appears, the slice's position does
/// not move, and each batch commits once when it is sent again. A restart
/// reads the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_records_nothing_after_its_sequences_cannot_be_reserved() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline(
        "staged_mixed_unreserved",
        &ctx,
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        // No retry: the reservation's first answer is its outcome.
        NativeCatalogConfig {
            publish_attempts: 0,
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let files = stage_as(provider, &[10, 11], "a", 1).await;
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the batch declares files"
    );
    let rows = rows_batch(provider, &[20], "a", 2, Some(STAGED_AT)).await;
    let sent = [files, rows].map(StagedBatch::encode);
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    // Draw every sequence the table holds, so the round's first record has to
    // reserve more from the store.
    let left = {
        let allocator = provider.seq_allocator.lock().await;
        allocator.persisted_hi - allocator.next + 1
    };
    if left > 0 {
        provider
            .reserve_sequences_local(u32::try_from(left).expect("what is left of a block"))
            .await
            .expect("draw the sequences the table holds");
    }
    let is_head = |path: &ObjectStorePath| path.as_ref().ends_with("/head");
    let refused_heads = || {
        faults
            .blocked()
            .iter()
            .filter(|(path, _, _)| is_head(path))
            .count()
    };

    // The log's writer sends a head three times before it gives up: refuse
    // all three, and nothing after them.
    let refused_before = refused_heads();
    for _ in 0..3 {
        faults.arm(Op::Cas, is_head, Fault::Fail);
    }
    let errors: Vec<String> = commit_together(provider, &sent)
        .await
        .into_iter()
        .map(|answer| match answer {
            Ok(committed) => format!("committed: {committed:?}"),
            Err(error) => error.to_string(),
        })
        .collect();
    assert_eq!(
        refused_heads() - refused_before,
        3,
        "precondition: the store refused the reservation's head writes, and no other: {errors:?}"
    );
    assert!(
        !errors[0].starts_with("committed"),
        "the first record's batch did not commit: {errors:?}"
    );
    assert_eq!(
        errors[1], errors[0],
        "the batch of the later record is answered with the reservation's error"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1]),
        "no row of the round appears"
    );
    assert_eq!(
        slice_positions(provider).await,
        Vec::<(String, i64)>::new(),
        "the slice's position did not move"
    );

    let answers: Vec<StagedCommit> = commit_together(provider, &sent)
        .await
        .into_iter()
        .map(|answer| answer.expect("each batch commits when it is sent again"))
        .collect();
    assert_eq!(answers, [2, 1].map(|rows| StagedCommit::Committed { rows }));
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2)]
    );
    let expected = rows_of([1, 10, 11, 20]);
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
}

/// Between the commit of a round and the step that publishes its rows, the
/// catalog holds entries no query may see yet: the rows of a round's batches
/// appear together, in one step, with the table's count and its maintained
/// aggregates.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_round_appear_together_once_it_publishes() {
    let store = StalledStore::new("staged_rows_unpublished", VortexConfig::default()).await;
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    assert_eq!(
        provider.commit_staged_files(a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let sent = [
        rows_batch(provider, &[10, 11], "b", 1, Some(STAGED_AT))
            .await
            .encode(),
        rows_batch(provider, &[20], "c", 1, Some(STAGED_AT))
            .await
            .encode(),
    ];

    let publications = provider.hold_publications().await;
    let commits = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { commit_together(&provider, &sent).await }
    });
    soon("the round commits while its publish is held", async {
        while inline_entries(provider).await.len() < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    store
        .expect_rows(&[1, 2], "between the commit and its publish")
        .await;
    assert!(
        !commits.is_finished(),
        "no batch is answered as committed before its rows are visible"
    );
    drop(publications);
    let answers = soon("the round publishes", commits)
        .await
        .expect("the commits' task");
    assert_eq!(
        answers
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("both batches commit"),
        vec![
            StagedCommit::Committed { rows: 2 },
            StagedCommit::Committed { rows: 1 }
        ]
    );
    let expected = [1, 2, 10, 11, 20];
    store.expect_rows(&expected, "after the publish").await;
    store.expect_rows_after_restart(&expected).await;
}

/// The maintained aggregates serve the committed rows while a round's commit
/// is held, and its rows once it commits, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_maintained_aggregates_serve_committed_rows_while_a_rows_commit_is_held() {
    let ctx = SessionContext::new();
    let faults = Arc::new(object_store_sim::fault::FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
    ));
    let fixture = Fixture::build(
        "staged_rows_held_aggregates",
        &ctx,
        VortexConfig {
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
        Vec::new(),
        vec![id_count_sum_spec()],
    )
    .await;
    let store = StalledStore {
        faults,
        fixture,
        ctx,
    };
    let provider = store.provider();
    let aggregate = build_id_count_sum_aggregate_exec();
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("the aggregates start from the empty table");
    let a1 = rows_batch(provider, &[10, 11], "a", 1, Some(STAGED_AT)).await;
    provider.commit_staged_files(a1).await.expect("commit a1");
    let before = vec![(10, 1, 100), (11, 1, 110)];
    assert_eq!(
        collect_id_count_sum(&poll_maintained_serve(provider, &aggregate).await),
        before
    );

    let a2 = rows_batch(provider, &[10, 12], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    let held = store.commit_held_at(HeldAt::HeadWrite, &a2).await;
    assert_eq!(
        collect_id_count_sum(&poll_maintained_serve(provider, &aggregate).await),
        before,
        "the aggregates serve no row of the held commit"
    );
    store
        .expect_rows(&[10, 11], "while the commit is held")
        .await;
    store.release(held).await.expect("commit a2");
    let after = vec![(10, 2, 200), (11, 1, 110), (12, 1, 120)];
    soon("the aggregates take in the second batch", async {
        while collect_id_count_sum(&poll_maintained_serve(provider, &aggregate).await) != after {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// How a compaction meets a round whose commit the store holds.
#[derive(Clone, Copy, Debug)]
enum Racing {
    /// A full compaction that starts while the commit is held.
    FullCompaction,
    /// A small-file pass that has read and encoded its files when the commit
    /// begins, and commits after it. The table has no primary key and is in
    /// the object-native location, so the pass commits in place: the snapshot
    /// keeps its id.
    SmallFilePass,
}

/// A compaction that meets a held commit waits for it without keeping any
/// query waiting, then commits: a full compaction replaces the table's
/// snapshot, and a small-file pass replaces its picked files in place. Every
/// row is read once before, during and after, also after a restart.
async fn a_compaction_races_a_held_rows_commit(name: &'static str, racing: Racing, at: HeldAt) {
    let store = StalledStore::new(
        name,
        VortexConfig {
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = store.provider();
    // The writes' own maintenance leaves the four files to the pass under test.
    let no_pass = provider.hold_compaction().await;
    let mut ids: Vec<i64> = Vec::new();
    for first in [100_i64, 200, 300, 400] {
        let batch = store.fixture.stage(&[first, first + 1]).await;
        assert!(
            !batch.files.is_empty(),
            "precondition: the batch is staged as files"
        );
        store.fixture.commit(batch).await;
        ids.extend([first, first + 1]);
    }
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    provider.commit_staged_files(a1).await.expect("commit a1");
    ids.extend([1, 2]);
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    // The pass they scheduled declines while the hold lasts.
    soon("the writes' own pass declines", async {
        while provider.detached_maintenance_scheduled() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await;
    drop(no_pass);
    let a2 = rows_batch(provider, &[10, 11, 12], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    let source = provider.get_current_snapshot_id();

    let store = Arc::new(store);
    let (held, compacted) = match racing {
        Racing::FullCompaction => {
            let held = store.commit_held_at(at, &a2).await;
            let compaction = tokio::spawn({
                let provider = store.provider().clone_for_write();
                async move { provider.force_full_compaction().await }
            });
            (held, compaction)
        }
        Racing::SmallFilePass => {
            let (send, begun) = tokio::sync::oneshot::channel();
            let racer = Arc::clone(&store);
            let rows = a2.clone();
            *store.provider().test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    let _ = send.send(racer.commit_held_at(at, &rows).await);
                })
            }));
            let compaction = tokio::spawn({
                let provider = store.provider().clone_for_write();
                async move { provider.compact_current_snapshot_small_files().await }
            });
            let held = soon("the pass reaches its commit", begun)
                .await
                .expect("the hook sends the held commit");
            (held, compaction)
        }
    };
    // The compaction runs up to where it waits for the held commit.
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store
            .expect_rows(&ids, "while a compaction waits for the held commit")
            .await;
    }
    assert!(
        !compacted.is_finished() && !held.answer.is_finished(),
        "precondition: both the commit and the compaction are under way"
    );
    assert_eq!(
        store.release(held).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );
    ids.extend([10, 11, 12]);
    let committed = soon("the compaction finishes", compacted)
        .await
        .expect("the compaction's task")
        .expect("the compaction runs");
    let provider = store.provider();
    let replaces_the_snapshot = matches!(racing, Racing::FullCompaction);
    assert_eq!(
        (committed, provider.get_current_snapshot_id() != source),
        (true, replaces_the_snapshot),
        "{racing:?}: (the compaction committed after the commit, it replaced the snapshot)"
    );
    store.expect_rows(&ids, "after the compaction").await;
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("resend a2"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    store.expect_rows_after_restart(&ids).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_compaction_races_a_rows_commit_whose_head_write_is_held() {
    a_compaction_races_a_held_rows_commit(
        "staged_rows_full_compaction",
        Racing::FullCompaction,
        HeldAt::HeadWrite,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_pass_races_a_rows_commit_whose_record_is_held() {
    a_compaction_races_a_held_rows_commit(
        "staged_rows_small_file_pass",
        Racing::SmallFilePass,
        HeldAt::RecordUpload,
    )
    .await;
}

/// A delete that starts while a rows commit is outstanding waits for it,
/// keeping no query waiting, then runs against what it committed: it deletes
/// the matching rows of the commit as well as those committed before it, here
/// every row of a data file among them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_starts_during_a_held_rows_commit_runs_after_it() {
    let store = StalledStore::new("staged_rows_delete_race", VortexConfig::default()).await;
    let provider = store.provider();
    let file = store.fixture.stage(&[100, 101]).await;
    assert!(
        !file.files.is_empty(),
        "precondition: the batch is staged as files"
    );
    store.fixture.commit(file).await;
    let a1 = rows_batch(provider, &[1, 102], "a", 1, Some(STAGED_AT)).await;
    provider.commit_staged_files(a1).await.expect("commit a1");
    let a2 = rows_batch(provider, &[2, 103], "a", 2, Some(STAGED_AT))
        .await
        .encode();

    let held = store.commit_held_at(HeldAt::HeadWrite, &a2).await;
    let delete = tokio::spawn({
        let provider = provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = provider
                .delete_from(&ctx.state(), vec![col("id").gt_eq(lit_i64(100))])
                .await
                .expect("plan the delete");
            let deleted = collect(plan, ctx.task_ctx())
                .await
                .expect("execute the delete");
            deleted[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a count of deleted rows")
                .value(0)
        }
    });
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store
            .expect_rows(&[1, 100, 101, 102], "while a delete waits for the commit")
            .await;
    }
    assert!(
        !delete.is_finished() && !held.answer.is_finished(),
        "precondition: both the commit and the delete are under way"
    );
    assert_eq!(
        store.release(held).await.expect("commit a2"),
        StagedCommit::Committed { rows: 2 }
    );
    let deleted = soon("the delete finishes", delete)
        .await
        .expect("the delete's task");
    assert_eq!(
        deleted, 4,
        "the delete removed the file's two rows and one inline row of each batch"
    );
    store.expect_rows(&[1, 2], "after the delete").await;
    assert_eq!(
        commit_encoded(provider, &a2).await.expect("resend a2"),
        StagedCommit::AlreadyCommitted { position: 2 }
    );
    store.expect_rows_after_restart(&[1, 2]).await;
}

/// An inline flush that has encoded its file when a round's commit begins
/// waits for the held commit without keeping any query waiting, then moves
/// the entries it read to the file. The round's entry, committed meanwhile,
/// stays inline, and every row is read once throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_races_a_held_rows_commit() {
    let store = Arc::new(
        StalledStore::new(
            "staged_rows_flush_race",
            VortexConfig {
                inline_flush_max_rows: 1_000,
                ..VortexConfig::default()
            },
        )
        .await,
    );
    let provider = store.provider();
    let a1 = rows_batch(provider, &[1, 2], "a", 1, Some(STAGED_AT)).await;
    let a1_entry = entry_id(&a1);
    provider.commit_staged_files(a1).await.expect("commit a1");
    let a2 = rows_batch(provider, &[10, 11, 12], "a", 2, Some(STAGED_AT)).await;
    let a2_entry = entry_id(&a2);
    let a2 = a2.encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    let mut encoding = provider.hold_inline_flush_encode().await;
    let flush = tokio::spawn({
        let provider = provider.clone_for_write();
        async move {
            let guard = provider.write_lock_arc().lock_owned().await;
            let permit = provider.admit_write().expect("admit the flush");
            permit
                .within(provider.flush_inline_corpus(InlineFlushLocking::Owned(guard)))
                .await
        }
    });
    soon(
        "the flush captures the inline entries",
        encoding.wait_until_encoding(),
    )
    .await
    .expect("the table is open");
    let held = store.commit_held_at(HeldAt::HeadWrite, &a2).await;
    drop(encoding);
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store
            .expect_rows(&[1, 2], "while a flush waits for the held commit")
            .await;
    }
    assert!(
        !flush.is_finished() && !held.answer.is_finished(),
        "precondition: both the commit and the flush are under way"
    );
    assert_eq!(
        store.release(held).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );
    let flushed = soon("the flush finishes", flush)
        .await
        .expect("the flush's task")
        .expect("the flush runs");
    assert_eq!(flushed.rows, 2, "the flush wrote the rows it captured");
    let inline: Vec<String> = inline_entries(provider).await.into_keys().collect();
    assert_eq!(
        inline,
        vec![a2_entry],
        "the flush removed the entry it wrote ({a1_entry}) and no other"
    );
    let expected = [1, 2, 10, 11, 12];
    store.expect_rows(&expected, "after the flush").await;
    store.expect_rows_after_restart(&expected).await;
}

/// The builder of the table that replaces `fixture`'s, as the runtime opens
/// one while the replaced table stays registered: over the replaced table's
/// pins and the catalog the two share.
fn replacement_of(fixture: &Fixture, ctx: &SessionContext) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(Arc::clone(fixture.provider.catalog()), ctx.runtime_env())
        .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
        .with_partition_key(fixture.key.clone())
        .with_snapshot_dir_pins(fixture.provider.snapshot_dir_pins())
}

/// Whether `answer` refuses a batch as sent to a table that was replaced.
fn refused_as_replaced(answer: &Result<StagedCommit>, table: &str) -> bool {
    matches!(answer, Err(crate::provider::Error::WriteConflict { table: named }) if named == table)
}

/// A batch sent to a table after another table replaced it is refused as a
/// write conflict before it changes anything, whether it carries its rows or
/// names data files, so its sender sends it to the replacement, where it
/// commits once. Committed through the replaced table instead, its rows would
/// be in the catalog and not in what the replacement reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_sent_to_a_replaced_table_is_refused_and_commits_through_its_replacement() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_replaced",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let replaced = &fixture.provider;
    let name = fixture.name;
    let a1 = rows_batch(replaced, &[10, 11], "a", 1, Some(STAGED_AT))
        .await
        .encode();
    assert_eq!(
        commit_encoded(replaced, &a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    // Staged through the table before it is replaced, and sent after.
    let rows = rows_batch(replaced, &[20, 21], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    let files = stage_as(replaced, &[30, 31, 32], "b", 1).await.encode();

    let replacement = replacement_of(&fixture, &ctx)
        .open(name)
        .await
        .expect("open the replacement over the replaced table's pins");
    assert!(
        replaced.is_handed_over(),
        "precondition: the replacement took the table over"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &replacement, name).await,
        rows_of([10, 11]),
        "precondition: the replacement reads what committed before it opened"
    );

    for (form, batch) in [("its rows", &rows), ("data files", &files)] {
        let answer = commit_encoded(replaced, batch).await;
        assert!(
            refused_as_replaced(&answer, name),
            "a batch carrying {form} sent to the replaced table is refused as a write conflict, got: {answer:?}"
        );
    }
    assert_eq!(
        slice_positions(&replacement).await,
        vec![slice_position("a", 1)],
        "the refused batches advanced no slice"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &replacement, name).await,
        rows_of([10, 11]),
        "the refused batches added no row"
    );

    assert_eq!(
        commit_encoded(&replacement, &rows)
            .await
            .expect("commit the rows through the replacement"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        commit_encoded(&replacement, &files)
            .await
            .expect("commit the files through the replacement"),
        StagedCommit::Committed { rows: 3 }
    );
    let all = rows_of([10, 11, 20, 21, 30, 31, 32]);
    assert_eq!(
        collect_id_value_pairs(&ctx, &replacement, name).await,
        all,
        "the replacement reads each batch once"
    );
    replacement.quiesce().await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.reopen(&ctx).await, name).await,
        all,
        "each batch reads back once after a restart"
    );
}

/// A batch whose commit is still running through a table when its replacement
/// opens is in what the replacement reads: the open waits for the commit, and
/// a batch sent to the replaced table meanwhile is refused. Opened without
/// waiting, the replacement would read the table as it was before the batch,
/// whose rows it would not serve until the table was next opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacement_opens_once_a_batch_still_committing_has_committed() {
    let store = StalledStore::new("staged_replaced_committing", VortexConfig::default()).await;
    let replaced = store.provider();
    let name = store.fixture.name;
    let a1 = rows_batch(replaced, &[1, 2], "a", 1, Some(STAGED_AT))
        .await
        .encode();
    assert_eq!(
        commit_encoded(replaced, &a1).await.expect("commit a1"),
        StagedCommit::Committed { rows: 2 }
    );
    let a2 = rows_batch(replaced, &[10, 11, 12], "a", 2, Some(STAGED_AT))
        .await
        .encode();
    let a3 = rows_batch(replaced, &[20], "a", 3, Some(STAGED_AT))
        .await
        .encode();

    let held = store.commit_held_at(HeldAt::HeadWrite, &a2).await;
    let waits_for_writes = replaced.snapshot_dir_pins().hand_over.on_wait_for_writes();
    let mut opening = tokio::spawn({
        let builder = replacement_of(&store.fixture, &store.ctx);
        async move { builder.open(name).await }
    });
    let open_waits = soon("the open waits for the commit, or ends", async {
        tokio::select! {
            reported = waits_for_writes => reported.is_ok(),
            _ = &mut opening => false,
        }
    })
    .await;
    assert!(
        open_waits,
        "the replacement's open waits for the batch still committing through the table it replaces"
    );
    let late = commit_encoded(replaced, &a3).await;
    assert!(
        refused_as_replaced(&late, name),
        "a batch sent to the replaced table while its replacement opens is refused as a write conflict, got: {late:?}"
    );
    assert!(
        !opening.is_finished(),
        "the open still waits while the store holds the commit"
    );

    assert_eq!(
        store.release(held).await.expect("commit a2"),
        StagedCommit::Committed { rows: 3 }
    );
    let replacement = soon("the open ends once the batch has committed", opening)
        .await
        .expect("the open's task")
        .expect("open the replacement over the replaced table's pins");
    assert_eq!(
        collect_id_value_pairs(&store.ctx, &replacement, name).await,
        rows_of([1, 2, 10, 11, 12]),
        "the replacement reads the batch that committed while it opened"
    );
    assert_eq!(
        commit_encoded(&replacement, &a3)
            .await
            .expect("commit a3 through the replacement"),
        StagedCommit::Committed { rows: 1 }
    );
    let all = rows_of([1, 2, 10, 11, 12, 20]);
    assert_eq!(
        collect_id_value_pairs(&store.ctx, &replacement, name).await,
        all,
        "the replacement reads each batch once"
    );
    replacement.quiesce().await;
    assert_eq!(
        collect_id_value_pairs(&store.ctx, &store.fixture.reopen(&store.ctx).await, name).await,
        all,
        "each batch reads back once after a restart"
    );
}

/// A batch the writer checked and reserved a sequence for, then recorded after
/// another instance took the dataset over, swept its files away, and this
/// process took the dataset back, is not acknowledged with files the store no
/// longer holds: its table's write gate, checked again under the log when the
/// files are recorded, refuses the write, as it does at the reservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_checked_before_a_takeover_and_a_take_back_commits_only_held_files() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_checked_across_takeovers", &ctx).await;
    let provider = &fixture.provider;
    // Every instance sweeps with one floor; a zero floor lets the test's
    // sweep retire the batch's files at once.
    provider.set_orphan_age_floor(std::time::Duration::ZERO);
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let batch = stage_as(&replica, &[20, 21], "a", 1).await;
    assert!(
        batch.written_not_before_ms.is_some(),
        "precondition: the replica stamps its batch"
    );
    let files = batch.files.clone();
    let bytes = batch.encode();

    let (checked, checked_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume, resume_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_staged_round_checked_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = checked.send(());
            let _ = resume_rx.await;
        })
    }));
    let committing = {
        let table = provider.clone_for_write();
        tokio::spawn(async move {
            table
                .commit_staged_files(StagedBatch::decode(&bytes).expect("decode the batch"))
                .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), checked_rx)
        .await
        .expect("the round checks the batch")
        .expect("the hook ran");

    // Another instance takes the dataset over and sweeps the files no commit
    // names: the batch's, which only the first process holds.
    let next_ctx = SessionContext::new();
    let next = CayenneTableProviderBuilder::new(
        Arc::new(open_catalog(&fixture.bucket).await),
        next_ctx.runtime_env(),
    )
    .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
    .with_partition_key(fixture.key.clone())
    .open(fixture.name)
    .await
    .expect("another instance takes the dataset over");
    next.set_orphan_age_floor(std::time::Duration::ZERO);
    let sweep = next
        .sweep_orphan_files_now()
        .await
        .expect("the other instance's orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    for file in &files {
        assert!(
            sweep.retired.iter().any(|key| key.ends_with(&file.name)),
            "precondition: the sweep retired '{}': {:?}",
            file.name,
            sweep.retired
        );
    }
    next.reclaim_retired_snapshots_now().await;
    assert!(
        fixture
            .stored_file_sizes(&files)
            .await
            .iter()
            .all(|(_, size)| size.is_none()),
        "precondition: the retirement sweep deleted the batch's files"
    );
    next.quiesce().await;

    // The first process takes the dataset back in place, as its lease loop
    // does, while its round still holds the checked batch.
    let native = provider
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog");
    native
        .take_over_again_for_test(provider.table_id())
        .await
        .expect("the first process takes the dataset back");
    resume.send(()).expect("the round waits in its hook");
    let answer = tokio::time::timeout(std::time::Duration::from_secs(60), committing)
        .await
        .expect("the round ends")
        .expect("the commit task ran");

    let stored = fixture.stored_file_sizes(&files).await;
    let acknowledged = matches!(answer, Ok(StagedCommit::Committed { .. }));
    assert!(
        !acknowledged || stored.iter().all(|(_, size)| size.is_some()),
        "the batch was acknowledged as committed with files the store no longer holds: {answer:?}, stored: {stored:?}"
    );
    let expected =
        runtime_status::write_stopped_unconfirmed_writer_message("staged_checked_across_takeovers");
    assert!(
        matches!(
            &answer,
            Err(Error::Catalog {
                source: crate::catalog::CatalogError::InvalidOperationNoSource { message },
            }) if *message == expected
        ),
        "the batch is refused by its table's write gate: {answer:?}"
    );
}

/// A batch that carries its rows, which the writer checked and reserved a
/// sequence for and then recorded after another instance took the dataset
/// over, committed the same batch, moved its rows to a data file, and this
/// process took the dataset back, is not committed a second time. The table
/// then holds no inline entry under the batch's id, and its slice's position
/// only ever moves up, so nothing in the record would refuse it: its table's
/// write gate, checked again under the log when the rows are recorded,
/// refuses the write, as it does for a batch of files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rows_batch_checked_before_a_takeover_and_a_take_back_commits_its_rows_once() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_rows_checked_across_takeovers",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let batch = rows_batch(provider, &[20, 21], "a", 1, Some(STAGED_AT)).await;
    let entry = entry_id(&batch);
    let bytes = batch.encode();

    let (checked, checked_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume, resume_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_staged_round_checked_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = checked.send(());
            let _ = resume_rx.await;
        })
    }));
    let committing = {
        let table = provider.clone_for_write();
        let bytes = bytes.clone();
        tokio::spawn(async move {
            table
                .commit_staged_files(StagedBatch::decode(&bytes).expect("decode the batch"))
                .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), checked_rx)
        .await
        .expect("the round checks the batch")
        .expect("the hook ran");

    // Another instance takes the dataset over, commits the batch its stager
    // sent again, and writes its inline tier to a data file.
    let next_ctx = SessionContext::new();
    let next = CayenneTableProviderBuilder::new(
        Arc::new(open_catalog(&fixture.bucket).await),
        next_ctx.runtime_env(),
    )
    .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
    .with_partition_key(fixture.key.clone())
    .open(fixture.name)
    .await
    .expect("another instance takes the dataset over");
    assert_eq!(
        commit_encoded(&next, &bytes)
            .await
            .expect("the other instance commits the batch"),
        StagedCommit::Committed { rows: 2 }
    );
    next.checkpoint_inlined_data()
        .await
        .expect("the other instance flushes its inline tier");
    assert_eq!(
        inline_entries(&next).await.get(&entry),
        None,
        "precondition: the table holds no inline entry under the batch's id"
    );
    assert_eq!(
        collect_id_value_pairs(&next_ctx, &next, fixture.name).await,
        rows_of([1, 20, 21]),
        "precondition: the other instance holds the batch's rows once"
    );
    next.quiesce().await;

    // The first process takes the dataset back in place, as its lease loop
    // does, while its round still holds the checked batch.
    let native = provider
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog");
    native
        .take_over_again_for_test(provider.table_id())
        .await
        .expect("the first process takes the dataset back");
    resume.send(()).expect("the round waits in its hook");
    let answer = tokio::time::timeout(std::time::Duration::from_secs(60), committing)
        .await
        .expect("the round ends")
        .expect("the commit task ran");

    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 20, 21]),
        "the table that took the dataset back reads each of the batch's rows once (the round \
         answered {answer:?})"
    );
    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, fixture.name).await,
        rows_of([1, 20, 21]),
        "each of the batch's rows is stored once (the round answered {answer:?})"
    );
    assert_eq!(
        inline_entries(&restarted).await.get(&entry),
        None,
        "the refused round added no inline entry"
    );
    let expected = runtime_status::write_stopped_unconfirmed_writer_message(
        "staged_rows_checked_across_takeovers",
    );
    assert!(
        matches!(
            &answer,
            Err(Error::Catalog {
                source: crate::catalog::CatalogError::InvalidOperationNoSource { message },
            }) if *message == expected
        ),
        "the batch is refused by its table's write gate: {answer:?}"
    );
}

/// What a staged round's hooks read of the table's locks each time they fire:
/// `(the visibility lock, the listing fence)`, `true` for one a scan or
/// another write could take.
type LocksFree = Arc<std::sync::Mutex<Vec<(bool, bool)>>>;

/// Arms the hook a staged round runs between a record's reservation and the
/// first change it buffers, every time it fires, to read which of the table's
/// locks are free there.
fn locks_free_while_a_round_records(provider: &CayenneTableProvider) -> LocksFree {
    let seen = LocksFree::default();
    arm_locks_free_while_a_round_records(provider, Arc::clone(&seen));
    seen
}

fn arm_locks_free_while_a_round_records(provider: &CayenneTableProvider, seen: LocksFree) {
    let probe = provider.clone_for_write();
    *provider.test_staged_round_checked_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let visibility = probe.visibility_lock_arc().try_lock().is_ok();
            let fence = probe.listing_fence.try_read().is_ok();
            seen.lock()
                .expect("the probe's results")
                .push((visibility, fence));
            arm_locks_free_while_a_round_records(&probe, seen);
        })
    }));
}

/// What an ordered scan on a cold listing read, and which of the table's
/// locks were free, each time a staged round reached the point between a
/// record's commit and its publish: `(ids, the visibility lock, the listing
/// fence)`.
type ScansBeforePublish = Arc<std::sync::Mutex<Vec<(Vec<i64>, bool, bool)>>>;

/// Arms the hook a staged round runs after a record's commit returned and
/// before it publishes that record's rows, every time it fires.
fn scans_between_commit_and_publish(
    provider: &CayenneTableProvider,
    name: &'static str,
) -> ScansBeforePublish {
    let seen = ScansBeforePublish::default();
    arm_scan_between_commit_and_publish(provider, name, Arc::clone(&seen));
    seen
}

fn arm_scan_between_commit_and_publish(
    provider: &CayenneTableProvider,
    name: &'static str,
    seen: ScansBeforePublish,
) {
    let scanner = provider.clone_for_write();
    *provider.test_staged_round_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let visibility = scanner.visibility_lock_arc().try_lock().is_ok();
            let fence = scanner.listing_fence.try_read().is_ok();
            let ids = ordered_ids_on_a_cold_listing(&scanner, name).await;
            seen.lock()
                .expect("the scans' results")
                .push((ids, visibility, fence));
            arm_scan_between_commit_and_publish(&scanner, name, seen);
        })
    }));
}

/// No staged round holds the listing fence while it records, so scans do not
/// wait for its commit. A round of files holds the visibility lock. A round
/// of rows holds neither. A round of files and rows records one after the
/// other, each as a round of its own kind does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_leaves_the_listing_fence_free_while_it_records() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_round_locks",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let seen = |probe: LocksFree| std::mem::take(&mut *probe.lock().expect("the probe's results"));

    let files = stage_as(provider, &[10, 11], "a", 1).await;
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the batch declares files"
    );
    let probe = locks_free_while_a_round_records(provider);
    assert_eq!(
        commit_encoded(provider, &files.encode())
            .await
            .expect("commit the files"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        seen(probe),
        vec![(false, true)],
        "a round of files holds the visibility lock and leaves the fence free"
    );

    let rows = rows_batch(provider, &[12], "a", 2, Some(STAGED_AT)).await;
    let probe = locks_free_while_a_round_records(provider);
    assert_eq!(
        commit_encoded(provider, &rows.encode())
            .await
            .expect("commit the rows"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        seen(probe),
        vec![(true, true)],
        "a round of rows holds neither lock while it records"
    );

    let files = stage_as(provider, &[13, 14], "a", 3).await.encode();
    let rows = rows_batch(provider, &[15], "a", 4, Some(STAGED_AT))
        .await
        .encode();
    let probe = locks_free_while_a_round_records(provider);
    let answers: Vec<StagedCommit> = commit_together(provider, &[files, rows])
        .await
        .into_iter()
        .map(|answer| answer.expect("each batch commits"))
        .collect();
    assert_eq!(
        answers,
        [2, 1].map(|rows| StagedCommit::Committed { rows }),
        "the files and the rows commit in one round"
    );
    assert_eq!(
        seen(probe),
        vec![(false, true), (true, true)],
        "the round records its files, then its rows, each as a round of that kind does"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1, 10, 11, 12, 13, 14, 15])
    );
}

/// A round that holds batches of files and batches that carry their rows
/// commits a record for each run of one kind and publishes it before it
/// records the next. A scan between a record's commit and its publish reads
/// the log's state after one of the round's records: never a record's files
/// without the rows the slice committed ahead of them. No record's commit is
/// under the listing fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_of_files_and_rows_commits_a_record_for_each_kind() {
    const NAME: &str = "staged_round_kinds";
    let ctx = SessionContext::new();
    let store = Arc::new(PanicStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline(
        NAME,
        &ctx,
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;

    // Slice a sends rows, then files; slice b sends files. The round's first
    // record holds a's rows, its second the files of both.
    let a1 = rows_batch(provider, &[10], "a", 1, Some(STAGED_AT)).await;
    let a2 = stage_as(provider, &[11, 12], "a", 2).await;
    let b1 = stage_as(provider, &[20], "b", 1).await;
    assert!(
        [&a2, &b1]
            .iter()
            .all(|batch| batch.inline.is_none() && !batch.files.is_empty()),
        "precondition: the batches numbered a2 and b1 declare files"
    );
    let [a1, a2, b1] = [a1, a2, b1].map(StagedBatch::encode);
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");

    let scans = scans_between_commit_and_publish(provider, NAME);
    store.arm(None);
    // Each scan takes the listing fence, so a round holding it at a record's
    // commit never ends.
    let answers: Vec<StagedCommit> = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        commit_together(provider, &[b1, a2, a1]),
    )
    .await
    .expect("the round ends: it does not hold the listing fence when a record's commit returns")
    .into_iter()
    .map(|answer| answer.expect("each batch commits"))
    .collect();
    assert_eq!(
        answers,
        [1, 2, 1].map(|rows| StagedCommit::Committed { rows })
    );
    assert_eq!(
        std::mem::take(&mut *scans.lock().expect("the scans' results")),
        vec![
            (vec![1], true, true),
            (vec![1, 10, 11, 12, 20], false, true)
        ],
        "(what a scan read, the visibility lock free, the fence free) after each record's \
         commit and before its publish: the rows are not read before their publish, and the \
         files are read with the rows committed ahead of them"
    );
    let records = head_writes(&store);
    assert_eq!(
        records.len(),
        2,
        "the round commits a record of rows and a record of files: {records:#?}"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 2), slice_position("b", 1)]
    );
    let expected = rows_of([1, 10, 11, 12, 20]);
    assert_eq!(collect_id_value_pairs(&ctx, provider, NAME).await, expected);
    let reopened = fixture.reopen(&ctx).await;
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, NAME).await,
        expected,
        "a restart reads the batches the round committed"
    );
}

/// Staging takes no table lock: a batch stages while another task holds the
/// listing fence for writing, as a staged commit round holds it across its
/// log-head write, and commits once the fence is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_stages_while_the_listing_fence_is_held() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_under_fence", &ctx).await;
    let fence = fixture.provider.lock_listing_fence_write_owned().await;
    let staged = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        fixture.stage(&[1, 2, 3]),
    )
    .await;
    drop(fence);
    let batch = staged.expect("the batch stages while the listing fence is held for writing");
    fixture.commit(batch).await;
    let expected = rows_of([1, 2, 3]);
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, fixture.name).await,
        expected,
        "the batch's rows, once committed"
    );
    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, fixture.name).await,
        expected,
        "a restart reads the same rows"
    );
}

/// What replaces the current snapshot while a batch begins staging.
#[derive(Debug, Clone, Copy)]
enum ReplacedWhileStaging {
    FullCompaction,
    Overwrite,
}

/// A full compaction, which keeps the table's rows, lands between a stager's
/// read of the current snapshot and the start of its write: it commits
/// without waiting for the stager, and the batch, which held its files from
/// before its first byte, commits into the compaction's snapshot with every
/// row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_compaction_between_a_stagers_read_and_its_write_commits_and_keeps_the_batch() {
    replaced_while_staging(
        "staged_compaction_in_window",
        ReplacedWhileStaging::FullCompaction,
    )
    .await;
}

/// An overwrite lands in the same place: the batch commits after it, so it
/// appends to the overwrite's rows, as a batch staged before an overwrite
/// always did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overwrite_between_a_stagers_read_and_its_write_keeps_the_batch() {
    replaced_while_staging(
        "staged_overwrite_in_window",
        ReplacedWhileStaging::Overwrite,
    )
    .await;
}

async fn replaced_while_staging(name: &'static str, replacement: ReplacedWhileStaging) {
    let ctx = SessionContext::new();
    let fixture = Fixture::new(name, &ctx).await;
    let provider = &fixture.provider;
    for id in [1, 2] {
        insert_batch(provider, id_value_batch(schema(), &[id], &[id * 10])).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let staged_in = provider.get_current_snapshot_id();

    // Runs the replacement once the stager has read the current snapshot and
    // before its write begins. A replacement the stager holds off is still
    // waiting when the window ends.
    let table = provider.clone_for_write();
    let overwrite_ctx = SessionContext::new();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    *provider.test_append_target_chosen_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let mut replacing = tokio::spawn(async move {
                match replacement {
                    ReplacedWhileStaging::FullCompaction => table
                        .force_full_compaction()
                        .await
                        .expect("run the full compaction"),
                    ReplacedWhileStaging::Overwrite => {
                        let source = MemorySourceConfig::try_new_exec(
                            &[vec![id_value_batch(schema(), &[7], &[70])]],
                            schema(),
                            None,
                        )
                        .expect("overwrite source");
                        let plan = table
                            .insert_into(&overwrite_ctx.state(), source, InsertOp::Overwrite)
                            .await
                            .expect("overwrite plan");
                        collect(plan, overwrite_ctx.task_ctx())
                            .await
                            .expect("overwrite");
                        true
                    }
                }
            });
            let finished_inside =
                tokio::time::timeout(std::time::Duration::from_secs(10), &mut replacing)
                    .await
                    .ok();
            let _ = done_tx.send((finished_inside, replacing));
        })
    }));
    let batch = fixture.stage(&[100, 101]).await;
    let (finished_inside, task) = tokio::time::timeout(std::time::Duration::from_secs(60), done_rx)
        .await
        .expect("the stager reached its snapshot choice within a minute")
        .expect("the stager read its snapshot and the hook ran the replacement");
    let finished_before_the_write_began = finished_inside.is_some();
    let committed = match finished_inside {
        Some(result) => result,
        None => tokio::time::timeout(std::time::Duration::from_secs(60), task)
            .await
            .expect("the replacement ends within a minute once the stager's write began"),
    }
    .expect("the replacement task ran");
    let held = provider.uncommitted_files().held_keys();
    let batch_names = names(&batch);
    let held_before_commit = batch_names.iter().all(|name| held.contains(name));
    let replaced_snapshot = provider.get_current_snapshot_id() != staged_in;
    assert_eq!(
        (
            finished_before_the_write_began,
            committed,
            replaced_snapshot,
            held_before_commit
        ),
        (true, true, true, true),
        "({replacement:?} finished without waiting for the stager, committed, replaced the \
         snapshot the stager read, and the batch's files are held until it commits)"
    );

    fixture.commit(batch).await;
    let expected = match replacement {
        ReplacedWhileStaging::FullCompaction => rows_of([1, 2, 100, 101]),
        ReplacedWhileStaging::Overwrite => rows_of([7, 100, 101]),
    };
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "after {replacement:?}, the batch's rows join the table's once"
    );
    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, name).await,
        expected,
        "a restart reads the same rows"
    );
}

/// The ids `SELECT id ... ORDER BY id` returns from `provider`, in the order
/// returned, on a cold listing, with files grouped by their statistics, so a
/// claim that the snapshot is one sorted run lets the plan drop its sort.
async fn ordered_ids_on_a_cold_listing(provider: &CayenneTableProvider, name: &str) -> Vec<i64> {
    use arrow::array::Int64Array;
    let mut config = datafusion::prelude::SessionConfig::new();
    config
        .options_mut()
        .execution
        .split_file_groups_by_statistics = true;
    let ctx = SessionContext::new_with_config(config);
    // Cold as after the last publish invalidated them with no scan since: the
    // scan builds its view again, listing the snapshot from the catalog's
    // manifest.
    provider.notify_scan_input_change();
    provider.clear_scan_file_statistics_cache();
    CayenneTableProvider::invalidate_list_files_cache(
        provider.context.runtime_env(),
        &CayenneTableProvider::snapshot_dir_url(
            provider.data_root(),
            provider.table_id(),
            &provider.get_current_snapshot_id(),
        ),
    );
    ctx.register_table(name, Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let batches = ctx
        .sql(&format!("SELECT id FROM {name} ORDER BY id"))
        .await
        .expect("plan the ordered read")
        .collect()
        .await
        .expect("run the ordered read");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is Int64")
                .values()
                .to_vec()
        })
        .collect()
}

/// A round's commit is accepted before it takes the listing fence to make its
/// rows visible, so a scan that lists the snapshot from the catalog's
/// manifest in between reads the round's files. The table's files were one
/// sorted run, and the batch's ids fall between theirs, unsorted: the claim
/// that the snapshot is one sorted run is gone before the commit, so that
/// scan sorts and returns its ids in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_between_a_rounds_commit_and_its_publish_keeps_order_by_correct() {
    const NAME: &str = "staged_sorted_window";
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        NAME,
        &ctx,
        VortexConfig {
            sort_columns: vec!["id".to_string()],
            sort_columns_origin: crate::metadata::SortColumnsOrigin::Inferred,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    for ids in [[40, 10], [30, 20]] {
        let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
        insert_batch(provider, id_value_batch(schema(), &ids, &values)).await;
    }
    assert!(
        provider
            .force_full_compaction()
            .await
            .expect("compact the table"),
        "precondition: the full compaction committed"
    );
    let sorted_snapshot = provider.get_current_snapshot_id();
    assert_eq!(
        provider.current_sorted_snapshot.load_full().as_deref(),
        Some(sorted_snapshot.as_str()),
        "precondition: the sorted rewrite claims its snapshot is one sorted run"
    );
    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        vec![10, 20, 30, 40],
        "precondition: the sorted table reads in order"
    );

    let batch = fixture.stage(&[35, 15, 25]).await;
    let batch_names = names(&batch);
    let scanner = provider.clone_for_write();
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    *provider.test_staged_round_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let manifest: Vec<String> = scanner
                .catalog()
                .get_snapshot_files(scanner.table_id(), &scanner.get_current_snapshot_id())
                .await
                .expect("read the manifest")
                .into_iter()
                .map(|file| file.file_path)
                .collect();
            let listed = batch_names
                .iter()
                .all(|name| manifest.iter().any(|path| path.ends_with(name.as_str())));
            let ids = ordered_ids_on_a_cold_listing(&scanner, NAME).await;
            let _ = seen_tx.send((listed, ids));
        })
    }));
    // The scan in the hook takes the listing fence, so a round holding it
    // across its commit never ends.
    tokio::time::timeout(std::time::Duration::from_secs(60), fixture.commit(batch))
        .await
        .expect("the round commits within a minute while a scan reads in its window");
    let (listed, ids) = tokio::time::timeout(std::time::Duration::from_secs(60), seen_rx)
        .await
        .expect("the round reached its publish within a minute")
        .expect("the hook scanned between the commit and the publish");
    assert_eq!(
        (listed, ids),
        (true, vec![10, 15, 20, 25, 30, 35, 40]),
        "(the manifest held the batch's files before its publish, and the scan there \
         returned every committed id in order)"
    );
    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        vec![10, 15, 20, 25, 30, 35, 40],
        "the ordered read after the publish"
    );
}

/// A rebuild of the maintained count that takes the write lock ahead of a
/// retention pass, and scans before the pass deletes, counts the rows it
/// deletes. The pass marks the count stale once it holds the lock, so that
/// rebuild installs nothing, and the next one counts the rows left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_rebuild_ahead_of_a_retention_pass_installs_no_count_of_the_rows_it_deletes() {
    use crate::maintained_aggregate::{MaintainedAggregateExpr, MaintainedAggregateFunction};
    const NAME: &str = "retention_aggregate_rebuild";
    let ctx = SessionContext::new();
    let spec = MaintainedAggregateSpec {
        group_by: Vec::new(),
        aggregates: vec![MaintainedAggregateExpr {
            function: MaintainedAggregateFunction::Count,
            column: None,
        }],
        filter: None,
    };
    let fixture = Fixture::with_aggregates(
        NAME,
        &ctx,
        VortexConfig {
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
        vec![spec.clone()],
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(
        provider,
        id_value_batch(schema(), &[10, 20, 30], &[1, 2, 3]),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the write's maintenance");
    let maintained_count = || {
        let output = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let epoch = provider.maintained_aggregate_epoch.load(Ordering::Acquire);
        provider
            .maintained_aggregates
            .batch_for_spec(&spec, epoch, output)
            .expect("read the maintained count")
            .map(|served| {
                served
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("an Int64 count")
                    .value(0)
            })
    };

    // The rebuild holds what it scanned until the pass has deleted.
    let (deleted, has_deleted) = tokio::sync::oneshot::channel::<()>();
    *provider.test_post_maintained_aggregate_scan_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            has_deleted.await.expect("the retention pass ran");
        })
    }));
    let mut retained = provider.clone_for_write();
    retained.retention_filters = vec![datafusion_expr::col("id").eq(datafusion_expr::lit(10_i64))];
    let mut rebuild = std::pin::pin!(provider.rebuild_maintained_aggregates_from_visible_state());
    let mut retention = std::pin::pin!(async {
        let pass = retained.apply_retention_filters().await;
        deleted.send(()).expect("the rebuild waits for the pass");
        pass
    });
    // The write lock is granted in the order it was asked for: the rebuild, then
    // the pass.
    let held = provider.write_lock_arc().lock_owned().await;
    assert!(futures::poll!(rebuild.as_mut()).is_pending());
    assert!(futures::poll!(retention.as_mut()).is_pending());
    drop(held);
    let (outcome, pass) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        tokio::join!(rebuild, retention)
    })
    .await
    .expect("the rebuild and the pass end within a minute");
    let _ = outcome.expect("the rebuild runs");
    pass.expect("the retention pass runs");

    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        vec![20, 30],
        "premise: the pass deleted a row"
    );
    assert_eq!(maintained_count(), None, "no count of the deleted row");
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("rebuild again");
    assert_eq!(maintained_count(), Some(2));
}

/// A compaction committed in place writes the rows its inputs showed, without
/// those a position delete hid, so the
/// table's maintained count still describes it, and queries keep being answered
/// from it. Only a rebuild, a scan of the whole table, brings back a count
/// marked stale.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_in_place_keeps_the_maintained_aggregates_current() {
    use crate::maintained_aggregate::{MaintainedAggregateExpr, MaintainedAggregateFunction};
    const NAME: &str = "in_place_aggregates";
    let ctx = SessionContext::new();
    let spec = MaintainedAggregateSpec {
        group_by: Vec::new(),
        aggregates: vec![MaintainedAggregateExpr {
            function: MaintainedAggregateFunction::Count,
            column: None,
        }],
        filter: None,
    };
    let fixture = Fixture::with_aggregates(
        NAME,
        &ctx,
        VortexConfig {
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
        vec![spec.clone()],
    )
    .await;
    let provider = &fixture.provider;
    for ids in [[10, 20], [30, 40], [50, 60]] {
        insert_batch(provider, id_value_batch(schema(), &ids, &ids)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    // Hides a row of the first file, which the pass merges: the aggregate leaves
    // it out before the pass, and the pass drops it.
    let plan = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").eq(datafusion_expr::lit(10_i64))],
        )
        .await
        .expect("plan the DELETE");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("DELETE");
    assert!(
        !provider
            .pk_deletion_strategy
            .position_cache()
            .load()
            .is_empty(),
        "premise: a position delete"
    );
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("rebuild the maintained aggregates");
    let maintained_count = || {
        let output = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let epoch = provider.maintained_aggregate_epoch.load(Ordering::Acquire);
        provider
            .maintained_aggregates
            .batch_for_spec(&spec, epoch, output)
            .expect("read the maintained count")
            .map(|served| {
                served
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("an Int64 count")
                    .value(0)
            })
    };
    assert_eq!(maintained_count(), Some(5), "premise: current before");

    let snapshot = provider.get_current_snapshot_id();
    // Named by UUIDv7, so in the order they were written.
    let mut files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the snapshot's files");
    files.sort();
    assert_eq!(files.len(), 3, "precondition: one file per write");
    let candidate = crate::provider::compaction::CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: vec![files[0].0.as_str(), files[1].0.as_str()],
        total_bytes: files[0].1 + files[1].1,
    };
    let committed = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &files,
            &snapshot,
            provider.current_dir_generation.load(Ordering::Acquire),
            provider
                .new_files_since_last_compaction
                .load(Ordering::Acquire),
        )
        .await
        .expect("the pass runs");
    assert!(committed, "premise: the pass committed");
    assert_eq!(provider.get_current_snapshot_id(), snapshot, "in place");
    assert!(
        provider
            .pk_deletion_strategy
            .position_cache()
            .load()
            .is_empty(),
        "premise: the pass applied the position delete"
    );
    assert_eq!(maintained_count(), Some(5));
    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        vec![20, 30, 40, 50, 60]
    );
}

/// A compaction committed in place is accepted before its publish, and a scan
/// that lists the snapshot from the catalog's manifest in between reads the file
/// it wrote in place of the two it merged. The table's files were one sorted
/// run, and the pass merged the first and third, so its file overlaps the second:
/// the claim that the snapshot is one sorted run is gone before the commit, so
/// that scan sorts and returns its ids in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_between_a_compaction_in_place_and_its_publish_keeps_order_by_correct() {
    const NAME: &str = "in_place_sorted_window";
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        NAME,
        &ctx,
        VortexConfig {
            sort_columns: vec!["id".to_string()],
            sort_columns_origin: crate::metadata::SortColumnsOrigin::Inferred,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    for ids in [[10, 20], [30, 40], [50, 60], [70, 80]] {
        let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
        insert_batch(provider, id_value_batch(schema(), &ids, &values)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let snapshot = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    // Named by UUIDv7, so in the order they were written.
    let mut files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the snapshot's files");
    files.sort();
    assert_eq!(files.len(), 4, "precondition: one file per write");
    // The files are disjoint ascending runs, which is what a sorted rewrite
    // claims of its snapshot.
    provider
        .current_sorted_snapshot
        .store(Arc::new(Some(snapshot.clone())));
    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        vec![10, 20, 30, 40, 50, 60, 70, 80],
        "precondition: the sorted table reads in order"
    );
    let candidate = crate::provider::compaction::CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: vec![files[0].0.as_str(), files[2].0.as_str()],
        total_bytes: files[0].1 + files[2].1,
    };

    let scanner = provider.clone_for_write();
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    *provider.test_in_place_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = seen_tx.send(ordered_ids_on_a_cold_listing(&scanner, NAME).await);
        })
    }));
    let committed = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate, &files, &snapshot, generation, credits,
        ),
    )
    .await
    .expect("the pass commits within a minute while a scan reads in its window")
    .expect("the pass runs");
    let ids = tokio::time::timeout(std::time::Duration::from_secs(60), seen_rx)
        .await
        .expect("the pass reached its publish within a minute")
        .expect("the hook scanned between the commit and the publish");
    let expected = vec![10, 20, 30, 40, 50, 60, 70, 80];
    assert_eq!(
        (
            committed,
            provider.get_current_snapshot_id() == snapshot,
            ids,
            ordered_ids_on_a_cold_listing(provider, NAME).await,
        ),
        (true, true, expected.clone(), expected),
        "(committed in place, the scan in the window, the ordered read after the publish)"
    );
}

/// A scan plans from the sorted-run claim its view captured with its files. The
/// table's four files are disjoint ascending runs, which is what a sorted rewrite
/// claims of its snapshot. A view captured then holds the claim; a compaction
/// committed in place then merges the first and third files under the same
/// snapshot id, withdrawing the live claim. A plan from the held view still
/// reads the four captured files, which are one sorted run, so it advertises
/// the order, and each of its partitions returns its ids in that order. A scan
/// that captures after the compaction has no claim and sorts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_view_plans_from_the_sorted_run_claim_it_captured() {
    use arrow::array::Int64Array;
    use futures::TryStreamExt as _;
    const NAME: &str = "captured_sorted_claim";
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        NAME,
        &ctx,
        VortexConfig {
            sort_columns: vec!["id".to_string()],
            sort_columns_origin: crate::metadata::SortColumnsOrigin::Inferred,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    for ids in [[10, 20], [30, 40], [50, 60], [70, 80]] {
        let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
        insert_batch(provider, id_value_batch(schema(), &ids, &values)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let snapshot = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    // Named by UUIDv7, so in the order they were written.
    let mut files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the snapshot's files");
    files.sort();
    assert_eq!(files.len(), 4, "precondition: one file per write");
    provider
        .current_sorted_snapshot
        .store(Arc::new(Some(snapshot.clone())));

    let mut config = datafusion::prelude::SessionConfig::new().with_target_partitions(4);
    config
        .options_mut()
        .execution
        .split_file_groups_by_statistics = true;
    let session = SessionContext::new_with_config(config);
    let state = session.state();
    let (reuse, confirm_head) = provider
        .prepare_scan(&state, &[])
        .await
        .expect("prepare the scan");
    let view = provider
        .scan_view_for_query(&state, reuse, confirm_head)
        .await
        .expect("capture the scan view");

    let candidate = crate::provider::compaction::CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: vec![files[0].0.as_str(), files[2].0.as_str()],
        total_bytes: files[0].1 + files[2].1,
    };
    let committed = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate, &files, &snapshot, generation, credits,
        ),
    )
    .await
    .expect("the pass commits within a minute")
    .expect("the pass runs");
    assert_eq!(
        (
            committed,
            provider.get_current_snapshot_id() == snapshot,
            provider
                .current_sorted_snapshot
                .load_full()
                .as_deref()
                .is_some(),
        ),
        (true, true, false),
        "precondition: (committed in place, same snapshot id, live claim withdrawn)"
    );

    let plan = provider
        .plan_scan_from_view(
            &state,
            None,
            &[],
            None,
            Arc::clone(&view),
            ViewScanFor::Query {
                read_deadline: None,
                held: Vec::new(),
            },
            &[],
        )
        .await
        .expect("plan from the held view");
    let ordered = plan.properties().output_ordering().is_some();
    let mut partitions = Vec::new();
    for partition in 0..plan.properties().partitioning.partition_count() {
        let batches: Vec<RecordBatch> = plan
            .execute(partition, session.task_ctx())
            .expect("execute a partition")
            .try_collect()
            .await
            .expect("read a partition");
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .expect("id column")
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect();
        partitions.push(ids);
    }
    let every_partition_ascending = partitions
        .iter()
        .all(|ids| ids.windows(2).all(|pair| pair[0] <= pair[1]));
    let mut all: Vec<i64> = partitions.into_iter().flatten().collect();
    all.sort_unstable();
    let expected = vec![10, 20, 30, 40, 50, 60, 70, 80];
    assert_eq!(
        (ordered, every_partition_ascending, all),
        (true, true, expected.clone()),
        "(the held view's plan advertises the captured claim's order, every partition \
         returns its ids in that order, and it reads every captured row)"
    );
    assert_eq!(
        ordered_ids_on_a_cold_listing(provider, NAME).await,
        expected,
        "a scan that captures after the compaction returns its ids in order"
    );
}

/// A round's commit is accepted before its publish, and a scan that lists the
/// snapshot then reads the round's rows. The table maintains `COUNT(*)`, which
/// a query is answered from only while the registry is current at the scan's
/// epoch: the round marks it stale before it records anything, so no scan in
/// that window is answered from a count that lacks the round's rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintained_aggregates_are_stale_between_a_rounds_commit_and_its_publish() {
    use crate::maintained_aggregate::{
        MaintainedAggregateExpr, MaintainedAggregateFunction, MaintainedAggregateSpec,
    };
    const NAME: &str = "staged_aggregate_window";
    let ctx = SessionContext::new();
    let fixture = Fixture::with_aggregates(
        NAME,
        &ctx,
        VortexConfig {
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
        vec![MaintainedAggregateSpec {
            group_by: Vec::new(),
            aggregates: vec![MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Count,
                column: None,
            }],
            filter: None,
        }],
    )
    .await;
    let provider = &fixture.provider;
    insert_batch(
        provider,
        id_value_batch(schema(), &[1, 2, 3, 4], &[10, 20, 30, 40]),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the write's maintenance");
    provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("rebuild the maintained aggregates");
    assert!(
        !provider.maintained_aggregates.is_stale(),
        "precondition: the maintained count is current before the round"
    );

    let batch = fixture.stage(&[5, 6, 7]).await;
    let batch_names = names(&batch);
    let scanner = provider.clone_for_write();
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    *provider.test_staged_round_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let manifest: Vec<String> = scanner
                .catalog()
                .get_snapshot_files(scanner.table_id(), &scanner.get_current_snapshot_id())
                .await
                .expect("read the manifest")
                .into_iter()
                .map(|file| file.file_path)
                .collect();
            let listed = batch_names
                .iter()
                .all(|name| manifest.iter().any(|path| path.ends_with(name.as_str())));
            let _ = seen_tx.send((listed, scanner.maintained_aggregates.is_stale()));
        })
    }));
    tokio::time::timeout(std::time::Duration::from_secs(60), fixture.commit(batch))
        .await
        .expect("the round commits within a minute");
    let seen = tokio::time::timeout(std::time::Duration::from_secs(60), seen_rx)
        .await
        .expect("the round reached its publish within a minute")
        .expect("the hook ran between the commit and the publish");
    assert_eq!(
        seen,
        (true, true),
        "(the manifest held the batch's files before its publish, and the maintained \
         count was stale there)"
    );
}

/// A writer that stops after rows committed and before a statistics record
/// counted them leaves a short row count, or none. No later open serves that
/// count as exact, not even after a flush took the rows out of the log, and
/// queries answer from the rows.
#[rstest::rstest]
#[case::files("short_count_files", Some(StageAs::Files))]
#[case::rows("short_count_rows", Some(StageAs::Rows))]
#[case::insert_before_any_record("short_count_insert", None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_a_crash_left_short_is_not_served_as_exact(
    #[case] name: &'static str,
    #[case] staged: Option<StageAs>,
) {
    let ctx = SessionContext::new();
    let memory = Arc::new(InMemory::new());
    let bucket = Arc::clone(&memory) as Arc<dyn ObjectStore>;
    let fixture =
        Fixture::keeping_rows_inline(name, &ctx, bucket, NativeCatalogConfig::default()).await;
    let provider = &fixture.provider;
    if staged.is_some() {
        commit_counted_row(provider).await;
    }
    let _hold = provider
        .hold_post_write_maintenance()
        .expect("hold maintenance");
    if let Some(form) = staged {
        let batch = stage_in_form(provider, &[&[10, 11, 12, 13]], "a", 1, form)
            .await
            .expect("stage the batch")
            .encode();
        assert_eq!(
            commit_encoded(provider, &batch).await.expect("commit"),
            StagedCommit::Committed { rows: 4 }
        );
    } else {
        insert_batch(
            provider,
            id_value_batch(schema(), &[1, 10, 11, 12], &[10, 100, 110, 120]),
        )
        .await;
    }

    // The store as the crash leaves it.
    let left = Arc::new(memory.fork()) as Arc<dyn ObjectStore>;
    let restarted = open_left(&left, &fixture, name).await;
    if staged.is_none() {
        // The first record after the restart counts only this row.
        insert_batch(&restarted, id_value_batch(schema(), &[13], &[130])).await;
        restarted
            .flush_pending_maintenance()
            .await
            .expect("record the row's statistics");
    }
    assert_answers_from_five_rows(&restarted, "after the crash").await;
    restarted
        .checkpoint_inlined_data()
        .await
        .expect("flush the rows the log carries to a file");
    assert_answers_from_five_rows(&restarted, "after a flush").await;
    restarted.quiesce().await;
    let again = open_left(&left, &fixture, name).await;
    assert_answers_from_five_rows(&again, "after a second restart").await;
}

/// The count of a table whose log carries rows stays exact across a restart
/// when a statistics record counted them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counted_table_with_rows_in_the_log_stays_exact_across_a_restart() {
    let ctx = SessionContext::new();
    let bucket = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let name = "counted_rows";
    let fixture =
        Fixture::keeping_rows_inline(name, &ctx, bucket, NativeCatalogConfig::default()).await;
    let provider = &fixture.provider;
    commit_counted_row(provider).await;
    let batch = stage_in_form(provider, &[&[10, 11, 12, 13]], "a", 1, StageAs::Rows)
        .await
        .expect("stage the batch")
        .encode();
    commit_encoded(provider, &batch).await.expect("commit");
    provider.quiesce().await;

    let restarted = open_left(&fixture.bucket, &fixture, name).await;
    restarted
        .checkpoint_inlined_data()
        .await
        .expect("flush the rows the log carries to a file");
    assert_eq!(
        served_rows(&restarted),
        Some(datafusion_common::stats::Precision::Exact(5))
    );
}

/// Commits a row that a statistics record counts.
async fn commit_counted_row(provider: &CayenneTableProvider) {
    let first = stage_in_form(provider, &[&[1]], "first", 1, StageAs::Files)
        .await
        .expect("stage the first row")
        .encode();
    commit_encoded(provider, &first)
        .await
        .expect("commit the first row");
    let (rows, exact, _, _) = table_statistics(provider).await;
    assert_eq!((rows, exact), (1, true));
}

async fn open_left(
    store: &Arc<dyn ObjectStore>,
    fixture: &Fixture,
    name: &str,
) -> CayenneTableProvider {
    let ctx = SessionContext::new();
    CayenneTableProviderBuilder::new(Arc::new(open_catalog(store).await), ctx.runtime_env())
        .with_object_store(Fixture::store_config(store, &fixture.data_url))
        .open(name)
        .await
        .expect("open the table")
}

fn served_rows(
    provider: &CayenneTableProvider,
) -> Option<datafusion_common::stats::Precision<usize>> {
    TableProvider::statistics(provider).map(|statistics| statistics.num_rows)
}

async fn assert_answers_from_five_rows(provider: &CayenneTableProvider, when: &str) {
    use datafusion_common::stats::Precision;

    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register");
    let answers = ctx
        .sql(
            "SELECT (SELECT count(*) FROM t) AS n, (SELECT min(id) FROM t) AS lo, \
             (SELECT max(id) FROM t) AS hi, (SELECT count(*) FROM t a JOIN t b ON a.id = b.id) AS joined",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("query");
    let answers: Vec<i64> = answers[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("an Int64 column")
                .value(0)
        })
        .collect();
    assert_eq!(answers, [5, 1, 13, 5], "count, min, max and join, {when}");
    let served = served_rows(provider);
    assert!(
        !matches!(served, Some(Precision::Exact(rows)) if rows != 5),
        "a table of 5 rows is served as {served:?} {when}"
    );
}

/// A table whose write buffer is behind its flushes takes no more batches
/// that carry their rows. One flush runs at a time and encodes rows whose
/// exports were answered already, so batches that carry their rows can
/// outrun it without bound; written as data files, a batch is encoded before
/// its exports are answered.
///
/// With a flush due at 4 rows and every flush held at its encode step: under
/// 8 waiting rows a small batch carries its rows; from 8 the table reports no
/// bound for carried rows and stages a small batch as data files; as its
/// dataset's writer it still commits a batch that carries its rows until 16
/// rows wait, then answers with a conflict, which adds no rows; and once the
/// flushes have moved the rows into data files a small batch carries its
/// rows again. Every row reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_behind_its_flushes_stages_batches_as_data_files() {
    const BEHIND: &str =
        "the dataset's write buffer holds more rows than its flushes have moved into data files";
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_behind",
        &ctx,
        VortexConfig {
            inline_flush_max_rows: 4,
            ..VortexConfig::default()
        },
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    // A file batch reads the store's time, which dates the batches after it.
    let a1 = stage_in_form(provider, &[&[1]], "a", 1, StageAs::Files)
        .await
        .expect("stage a1");
    fixture.commit(a1).await;
    let mut expected = vec![1_i64];

    let mut hold = provider.hold_inline_flush_encode().await;
    let mut number = 1_u64;
    let small: [&[i64]; 4] = [&[100, 101, 102], &[110, 111, 112], &[120], &[130]];
    for (staged, ids) in small.into_iter().enumerate() {
        assert!(
            provider.staged_rows_bound().is_some(),
            "under 8 waiting rows the table stages rows, with {} waiting",
            provider.cached_inlined_row_count()
        );
        number += 1;
        let batch = stage_in_form(provider, &[ids], "a", number, StageAs::RowsWhenSmall)
            .await
            .expect("stage a small batch");
        assert!(
            batch.inline.is_some() && batch.files.is_empty(),
            "under 8 waiting rows a small batch carries its rows: {batch:?}"
        );
        assert_eq!(
            provider
                .commit_staged_files(batch)
                .await
                .expect("commit the batch"),
            StagedCommit::Committed {
                rows: ids.len() as u64
            }
        );
        expected.extend(ids);
        if staged == 1 {
            hold.wait_until_encoding()
                .await
                .expect("a flush reaches its encode step and is held there");
            assert_eq!(
                provider.cached_inlined_row_count(),
                6,
                "precondition: the held flush has moved no row"
            );
        }
    }
    assert_eq!(provider.cached_inlined_row_count(), 8);

    assert!(
        provider.staged_rows_bound().is_none(),
        "with 8 rows waiting the table reports no bound for carried rows"
    );
    assert_eq!(
        not_staged_as_rows(stage_in_form(provider, &[&[900]], "a", 99, StageAs::Rows).await),
        BEHIND
    );
    number += 1;
    let as_files = stage_in_form(
        provider,
        &[&[160, 161]],
        "a",
        number,
        StageAs::RowsWhenSmall,
    )
    .await
    .expect("stage a small batch while the buffer is behind");
    assert!(
        as_files.inline.is_none() && !as_files.files.is_empty() && as_files.rows == 2,
        "behind its flushes, the table writes a small batch as data files: {as_files:?}"
    );
    fixture.commit(as_files).await;
    expected.extend([160, 161]);

    // The writer takes carried rows from a stager that cannot see its buffer
    // until twice as many wait: 8 + 3 * 3 = 17 rows after three batches.
    for (number, first) in (1_u64..).zip([200_i64, 210, 220]) {
        let ids = [first, first + 1, first + 2];
        let batch = rows_batch(provider, &ids, "b", number, Some(STAGED_AT))
            .await
            .encode();
        assert_eq!(
            commit_encoded(provider, &batch)
                .await
                .expect("the writer commits carried rows under 16 waiting rows"),
            StagedCommit::Committed { rows: 3 }
        );
        expected.extend(ids);
    }
    assert_eq!(provider.cached_inlined_row_count(), 17);
    let refused = rows_batch(provider, &[260, 261, 262], "b", 4, Some(STAGED_AT))
        .await
        .encode();
    let error = commit_encoded(provider, &refused)
        .await
        .expect_err("the writer refuses carried rows with 16 or more waiting");
    assert!(
        matches!(&error, Error::StagedBatchConflict { rows: 3, reason, .. } if reason == BEHIND),
        "a conflict naming the write buffer, got: {error}"
    );
    expected.sort_unstable();
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(expected.iter().copied()),
        "a refused batch adds no rows, and every committed row reads back once"
    );

    drop(hold);
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while provider.staged_rows_bound().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("released, the flushes move the waiting rows into data files");
    // A file batch reads the store's time again, for the rows batch after it.
    number += 1;
    let dated = stage_in_form(provider, &[&[300]], "a", number, StageAs::Files)
        .await
        .expect("stage a file batch");
    fixture.commit(dated).await;
    number += 1;
    let carried = stage_in_form(
        provider,
        &[&[310, 311]],
        "a",
        number,
        StageAs::RowsWhenSmall,
    )
    .await
    .expect("stage a small batch after the flushes caught up");
    assert!(
        carried.inline.is_some() && carried.files.is_empty(),
        "caught up, the table stages a small batch carrying its rows again: {carried:?}"
    );
    assert_eq!(
        provider
            .commit_staged_files(carried)
            .await
            .expect("commit the batch"),
        StagedCommit::Committed { rows: 2 }
    );
    expected.extend([300, 310, 311]);
    expected.sort_unstable();
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of(expected.iter().copied()),
        "every row reads back once after the flushes"
    );
}

/// A table that stages no rows because its write buffer is behind retries a
/// flush that failed from its rounds of file batches: while it is behind no
/// batch carries rows to it, so no inline append would raise the signal a
/// failed flush waits for, and the buffer would stay behind until a restart.
///
/// With a flush due at 4 rows and a store that refuses every data file, three
/// batches leave 8 rows waiting and each flush fails. Once the store takes
/// data files again nothing has asked for another flush; committing a batch
/// of data files does, the rows move into a data file, and the table stages
/// rows again. Every row reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_behind_its_flushes_retries_a_failed_flush_from_file_batches() {
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    fn is_data_file(path: &ObjectStorePath) -> bool {
        path.as_ref().ends_with(".vortex")
    }

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_behind_retry",
        &ctx,
        VortexConfig {
            inline_flush_max_rows: 4,
            ..VortexConfig::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    // Staged while the store takes data files, committed after the flushes
    // failed.
    let later = stage_in_form(provider, &[&[400, 401]], "f", 1, StageAs::Files)
        .await
        .expect("stage a batch of data files");
    assert!(
        later.inline.is_none() && !later.files.is_empty(),
        "precondition: the batch declares files"
    );
    let files_before = current_ranges(provider).await.len();

    // Built while the store takes data files: a batch's declaration is
    // staged as one of no rows first.
    let carried: [&[i64]; 3] = [&[10, 11, 12], &[20, 21, 22], &[30, 31]];
    let mut batches = Vec::new();
    for (number, ids) in (1_u64..).zip(carried) {
        let batch = rows_batch(provider, ids, "b", number, Some(STAGED_AT)).await;
        batches.push((batch.encode(), ids.len() as u64));
    }

    faults.fail_while(Op::Put, is_data_file);
    faults.fail_while(Op::Create, is_data_file);
    for (batch, rows) in &batches {
        assert_eq!(
            commit_encoded(provider, batch)
                .await
                .expect("commit a batch that carries its rows"),
            StagedCommit::Committed { rows: *rows }
        );
    }
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("the flushes that failed have ended");
    assert_eq!(
        provider.cached_inlined_row_count(),
        8,
        "precondition: no flush moved a row while the store refused its data file"
    );
    assert_eq!(
        current_ranges(provider).await.len(),
        files_before,
        "precondition: no flush wrote a data file"
    );
    assert!(
        provider.staged_rows_bound().is_none(),
        "precondition: with 8 rows waiting the table stages no rows"
    );
    faults.clear_rules();

    assert_eq!(
        provider
            .commit_staged_files(later)
            .await
            .expect("commit the batch of data files"),
        StagedCommit::Committed { rows: 2 }
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while provider.staged_rows_bound().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a round of file batches retries the flush that failed");
    assert_eq!(
        provider.cached_inlined_row_count(),
        0,
        "the retried flush moved the waiting rows into a data file"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([10, 11, 12, 20, 21, 22, 30, 31, 400, 401]),
        "every row reads back once"
    );
}

/// The table's catalog statistics for its write buffer, after checking that
/// the table counts the same entries and stored bytes without reading them.
async fn stored_count_is_the_catalogs(
    provider: &CayenneTableProvider,
    when: &str,
) -> crate::metadata::InlinedDataStats {
    let stats = provider
        .catalog()
        .get_inlined_data_stats(provider.table_id())
        .await
        .expect("read the catalog's statistics for the write buffer");
    assert_eq!(
        provider.counted_inline_entries_and_stored_bytes(),
        (stats.entry_count, stats.ipc_bytes),
        "the table counts the entries and stored bytes its catalog holds, {when}"
    );
    stats
}

/// A write buffer is behind its flushes in entries or in stored bytes as it
/// is in rows: a stream of very small batches reaches the entry count that
/// makes a flush due, and one of wide rows the byte count, long before
/// either holds the row count.
///
/// For a flush due past 2 entries, and for one due at 2,048 stored bytes,
/// with every flush held at its encode step, single-row batches that carry
/// their rows are committed as the dataset's writer takes them from a stager
/// that cannot see its buffer. Before each, the catalog's statistics say what
/// the table must answer: no bound for carried rows from twice what makes a
/// flush due, and a conflict from four times. The table counts the same
/// entries and bytes as the catalog at every step, stages a small batch as
/// data files once it reports no bound, and refuses with under 100 rows
/// waiting against a row cap of 10,000. Released, the flushes move the rows
/// into data files, the counts fall with them, and every row reads back once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_behind_its_flushes_counts_entries_and_stored_bytes() {
    const BEHIND: &str =
        "the dataset's write buffer holds more rows than its flushes have moved into data files";
    let defaults = VortexConfig::default();
    for (what, name, config) in [
        (
            "entries",
            "staged_rows_behind_entries",
            VortexConfig {
                inline_flush_max_segments: 2,
                ..VortexConfig::default()
            },
        ),
        (
            "stored bytes",
            "staged_rows_behind_bytes",
            VortexConfig {
                inline_flush_max_bytes: 2_048,
                ..VortexConfig::default()
            },
        ),
    ] {
        let (max_rows, max_segments, max_bytes) = (
            config.inline_flush_max_rows,
            config.inline_flush_max_segments,
            config.inline_flush_max_bytes,
        );
        assert_eq!(
            max_rows, defaults.inline_flush_max_rows,
            "precondition: the row cap is the default's 10,000"
        );
        let over = |stats: &crate::metadata::InlinedDataStats, caps: i64| {
            stats.record_count >= max_rows * caps
                || stats.entry_count > max_segments * caps
                || stats.ipc_bytes >= max_bytes * caps
        };
        let ctx = SessionContext::new();
        let fixture = Fixture::keeping_rows_inline_with(
            name,
            &ctx,
            config,
            Arc::new(InMemory::new()),
            NativeCatalogConfig::default(),
        )
        .await;
        let provider = &fixture.provider;
        // A file batch reads the store's time, which dates the batches after it.
        let first = stage_in_form(provider, &[&[1]], "a", 1, StageAs::Files)
            .await
            .expect("stage a file batch");
        fixture.commit(first).await;
        let mut expected = vec![1_i64];

        let mut hold = provider.hold_inline_flush_encode().await;
        let mut flush_stopped = false;
        let mut staged_as_files = false;
        let mut refused_at = None;
        for number in 1_u64..=96 {
            let when = format!("by {what}, before carried batch {number}");
            let stats = stored_count_is_the_catalogs(provider, &when).await;
            let stops = over(&stats, 2);
            assert_eq!(
                provider.staged_rows_bound().is_none(),
                stops,
                "the table reports no bound for carried rows from twice what makes a flush due, {when}: {stats:?}"
            );
            if stops && !staged_as_files {
                let as_files =
                    stage_in_form(provider, &[&[5_000, 5_001]], "a", 2, StageAs::RowsWhenSmall)
                        .await
                        .expect("stage a small batch while the buffer is behind");
                assert!(
                    as_files.inline.is_none() && !as_files.files.is_empty() && as_files.rows == 2,
                    "behind by {what}, the table writes a small batch as data files: {as_files:?}"
                );
                fixture.commit(as_files).await;
                expected.extend([5_000, 5_001]);
                staged_as_files = true;
            }
            let id = 100 + i64::try_from(number).expect("a small number");
            let batch = rows_batch(provider, &[id], "b", number, Some(STAGED_AT))
                .await
                .encode();
            let committed = commit_encoded(provider, &batch).await;
            if over(&stats, 4) {
                let error = committed.expect_err("the writer refuses carried rows from four times");
                assert!(
                    matches!(&error, Error::StagedBatchConflict { rows: 1, reason, .. } if reason == BEHIND),
                    "a conflict naming the write buffer, {when}, got: {error}"
                );
                refused_at = Some(stats);
                break;
            }
            assert_eq!(
                committed.expect("the writer commits carried rows under four times"),
                StagedCommit::Committed { rows: 1 },
                "{when}: {stats:?}"
            );
            expected.push(id);
            let after = stored_count_is_the_catalogs(provider, &when).await;
            if !flush_stopped && over(&after, 1) {
                hold.wait_until_encoding()
                    .await
                    .expect("a flush reaches its encode step and is held there");
                flush_stopped = true;
            }
        }
        let refused_at = refused_at.expect("the writer refuses a batch within 96 batches");
        assert!(flush_stopped, "a flush came due and was held, by {what}");
        assert!(
            staged_as_files,
            "the table reported no bound before its writer refused, by {what}"
        );
        assert!(
            refused_at.record_count < 100,
            "the writer refuses by {what} with far fewer rows than the row cap: {refused_at:?}"
        );
        match what {
            "entries" => assert_eq!(
                refused_at.entry_count, 9,
                "refused with more than four times 2 entries: {refused_at:?}"
            ),
            _ => assert!(
                refused_at.ipc_bytes >= 8_192 && refused_at.entry_count <= max_segments,
                "refused by its stored bytes, under the entry cap: {refused_at:?}"
            ),
        }

        drop(hold);
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while provider.staged_rows_bound().is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("released, the flushes move the waiting rows into data files");
        provider
            .drain_in_flight_maintenance()
            .await
            .expect("the flushes have ended");
        let after = stored_count_is_the_catalogs(provider, "after the flushes").await;
        assert!(
            !over(&after, 2),
            "the flushes moved the entries out, by {what}: {after:?}"
        );
        expected.sort_unstable();
        assert_eq!(
            collect_id_value_pairs(&ctx, provider, fixture.name).await,
            rows_of(expected.iter().copied()),
            "every committed row reads back once, by {what}"
        );
    }
}

/// A count of entries or stored bytes that reads high cannot keep a table
/// writing data files: the count stands in for a catalog read between
/// flushes, and a flush pass sets it to what the catalog holds.
///
/// With a flush due past 2 entries and 2 entries waiting, the table's count
/// is set to 1,000 entries, so it reports no bound for carried rows. A round
/// that commits a batch of data files asks for a flush, which reads the
/// catalog: the count is 2 entries again, no flush is due, the rows stay in
/// the buffer, and the table stages rows. Reopened, the table counts what its
/// catalog holds from the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_of_the_write_buffer_that_reads_high_is_set_from_the_catalog() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_count_reads_high",
        &ctx,
        VortexConfig {
            inline_flush_max_segments: 2,
            ..VortexConfig::default()
        },
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let later = stage_in_form(provider, &[&[400, 401]], "f", 1, StageAs::Files)
        .await
        .expect("stage a batch of data files");
    for (number, ids) in (1_u64..).zip([[10_i64, 11], [20, 21]]) {
        let batch = rows_batch(provider, &ids, "b", number, Some(STAGED_AT))
            .await
            .encode();
        assert_eq!(
            commit_encoded(provider, &batch)
                .await
                .expect("commit a batch that carries its rows"),
            StagedCommit::Committed { rows: 2 }
        );
    }
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("no flush is running");
    let held = stored_count_is_the_catalogs(provider, "with two batches waiting").await;
    assert_eq!(
        (held.entry_count, held.record_count),
        (2, 4),
        "precondition: two entries of two rows wait, which makes no flush due"
    );
    assert!(
        provider.staged_rows_bound().is_some(),
        "precondition: the table stages rows"
    );

    provider
        .durable_inlined_stored
        .set(&crate::metadata::InlinedDataStats {
            entry_count: 1_000,
            ..held
        });
    assert!(
        provider.staged_rows_bound().is_none(),
        "precondition: counting 1,000 entries, the table reports no bound for carried rows"
    );
    assert_eq!(
        provider
            .commit_staged_files(later)
            .await
            .expect("commit the batch of data files"),
        StagedCommit::Committed { rows: 2 }
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while provider.staged_rows_bound().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a round of file batches sets the count to what the catalog holds");
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("the pass has ended");
    let after = stored_count_is_the_catalogs(provider, "after the pass").await;
    assert_eq!(
        (after.entry_count, after.ipc_bytes, after.record_count),
        (held.entry_count, held.ipc_bytes, held.record_count),
        "the pass flushed nothing: no flush was due"
    );
    assert_eq!(provider.cached_inlined_row_count(), 4);

    let reopened = fixture.reopen(&ctx).await;
    let seeded = stored_count_is_the_catalogs(&reopened, "as the table reopens").await;
    assert_eq!(
        (seeded.entry_count, seeded.ipc_bytes),
        (held.entry_count, held.ipc_bytes),
        "a reopened table counts the entries its catalog holds"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, fixture.name).await,
        rows_of([10, 11, 20, 21, 400, 401]),
        "every row reads back once"
    );
}

/// A table that does not write its dataset reports a bound for carried rows
/// whatever its own count of the write buffer says: that count is as old as
/// its last read of the catalog, so it would keep the table writing data
/// files long after the writer's flushes caught up. Its stager goes by what
/// the writer answers each batch with, and the writer refuses a batch that
/// its buffer cannot take.
///
/// With a flush due at 4 rows and held at its encode step, the writer holds 8
/// waiting rows and reports no bound. A replica opened then counts the same
/// 8 rows, which would stop a writer, and still reports a bound and, once a
/// batch it wrote as data files has read the store's time, stages a small
/// batch carrying its rows; the writer commits it, as it does until 16 rows
/// wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_stages_rows_whatever_its_own_count_of_the_write_buffer() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline_with(
        "staged_rows_behind_replica",
        &ctx,
        VortexConfig {
            inline_flush_max_rows: 4,
            ..VortexConfig::default()
        },
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let mut hold = provider.hold_inline_flush_encode().await;
    let carried: [&[i64]; 3] = [&[10, 11, 12], &[20, 21, 22], &[30, 31]];
    for (number, ids) in (1_u64..).zip(carried) {
        let batch = rows_batch(provider, ids, "b", number, Some(STAGED_AT))
            .await
            .encode();
        assert_eq!(
            commit_encoded(provider, &batch)
                .await
                .expect("commit a batch that carries its rows"),
            StagedCommit::Committed {
                rows: ids.len() as u64
            }
        );
        if number == 2 {
            hold.wait_until_encoding()
                .await
                .expect("a flush reaches its encode step and is held there");
        }
    }
    assert_eq!(provider.cached_inlined_row_count(), 8);
    assert!(
        provider.staged_rows_bound().is_none(),
        "precondition: with 8 rows waiting the writer reports no bound for carried rows"
    );

    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    assert!(
        replica.inline_backlog_stops_staged_rows(),
        "precondition: the replica counts {} waiting rows, which would stop a writer",
        replica.cached_inlined_row_count()
    );
    assert!(
        replica.staged_rows_bound().is_some(),
        "a table that does not write the dataset reports a bound for carried rows"
    );
    // A replica's first batch is written as data files and reads the store's
    // time, which dates the batches after it.
    let first = stage_in_form(&replica, &[&[40]], "r", 1, StageAs::RowsWhenSmall)
        .await
        .expect("stage the replica's first batch");
    assert!(
        first.inline.is_none() && !first.files.is_empty(),
        "precondition: the replica's first batch is written as data files: {first:?}"
    );
    assert_eq!(
        commit_encoded(provider, &first.encode())
            .await
            .expect("the writer commits a batch of data files"),
        StagedCommit::Committed { rows: 1 }
    );
    let batch = stage_in_form(&replica, &[&[41, 42]], "r", 2, StageAs::RowsWhenSmall)
        .await
        .expect("stage a small batch on the replica");
    assert!(
        batch.inline.is_some() && batch.files.is_empty(),
        "the replica stages a small batch carrying its rows: {batch:?}"
    );
    assert_eq!(
        commit_encoded(provider, &batch.encode())
            .await
            .expect("the writer commits carried rows under 16 waiting rows"),
        StagedCommit::Committed { rows: 2 }
    );

    drop(hold);
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while provider.staged_rows_bound().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("released, the flushes move the waiting rows into data files");
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([10, 11, 12, 20, 21, 22, 30, 31, 40, 41, 42]),
        "every row reads back once"
    );
}

/// The position the dataset has committed for each checkpoint name, sorted by
/// name.
async fn checkpoints(provider: &CayenneTableProvider) -> Vec<(String, u64)> {
    let mut checkpoints = provider
        .staged_checkpoints()
        .await
        .expect("read the dataset's checkpoints");
    checkpoints.sort();
    checkpoints
}

/// `batch`, holding the rows of the source `name` past `after` through
/// `position`.
fn holding(mut batch: StagedBatch, name: &str, after: u64, position: u64) -> StagedBatch {
    batch.checkpoint = Some(StagedCheckpoint {
        name: name.to_string(),
        after,
        position,
    });
    batch
}

/// Why `answer` refused its batch.
fn refusal(answer: Result<StagedCommit>) -> String {
    match answer {
        Err(Error::StagedBatchRefused { reason, .. }) => reason,
        other => panic!("expected a refused batch, got: {other:?}"),
    }
}

/// A batch that holds a part of a source commits only while the dataset is at
/// the position the part follows, and moves the dataset to the part's end in
/// the same commit. The same part staged again as another batch, and a part
/// past a gap, are refused and change nothing; the part that follows commits.
/// Each source has a position of its own, and a restart reads them back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_commits_only_where_its_checkpoint_follows_the_datasets() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_checkpoint", &ctx).await;
    let provider = &fixture.provider;
    let name = fixture.name;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    assert_eq!(
        checkpoints(provider).await,
        vec![],
        "no batch has committed a checkpoint"
    );

    let plain = stage_as(provider, &[2], "plain", 1).await.encode();
    assert_eq!(&plain[..2], &[0x08, 1], "a batch without a checkpoint");
    let first = holding(stage_as(provider, &[10, 11], "a", 1).await, "log", 0, 7).encode();
    assert_eq!(
        &first[..2],
        &[0x08, 3],
        "a batch with a checkpoint is written in the format that carries one"
    );
    assert_eq!(
        commit_encoded(provider, &first).await.expect("commit"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 7)]);
    assert_eq!(
        commit_encoded(provider, &first).await.expect("send again"),
        StagedCommit::AlreadyCommitted { position: 1 },
        "the batch sent again is held by its slice"
    );

    let again = holding(stage_as(provider, &[10, 11], "b", 1).await, "log", 0, 7).encode();
    assert_eq!(
        refusal(commit_encoded(provider, &again).await),
        "its checkpoint follows position 0 of 'log', and the dataset has committed that source through 7",
        "the same part of the source, staged again as another slice's batch"
    );
    let gap = holding(stage_as(provider, &[14], "b", 1).await, "log", 9, 12).encode();
    assert_eq!(
        refusal(commit_encoded(provider, &gap).await),
        "its checkpoint follows position 9 of 'log', and the dataset has committed that source through 7",
        "a part past one the dataset has not committed"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11]),
        "a refused batch adds no row"
    );
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 7)]);
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("a", 1)],
        "a refused batch leaves its slice where it was"
    );

    let next = holding(stage_as(provider, &[12, 13], "b", 1).await, "log", 7, 9).encode();
    assert_eq!(
        commit_encoded(provider, &next)
            .await
            .expect("the part that follows"),
        StagedCommit::Committed { rows: 2 }
    );
    let other = holding(stage_as(provider, &[20], "c", 1).await, "traces", 0, 3).encode();
    assert_eq!(
        commit_encoded(provider, &other)
            .await
            .expect("another source"),
        StagedCommit::Committed { rows: 1 }
    );
    let committed = vec![("log".to_string(), 9), ("traces".to_string(), 3)];
    assert_eq!(checkpoints(provider).await, committed);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11, 12, 13, 20])
    );

    let reopened = fixture.reopen(&ctx).await;
    let restart_ctx = SessionContext::new();
    assert_eq!(
        checkpoints(&reopened).await,
        committed,
        "a restart reads the checkpoints back"
    );
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        rows_of([1, 10, 11, 12, 13, 20])
    );
}

/// Batches of one round that hold parts of one source commit in the order the
/// round takes them, each checked against the position the batches ahead of
/// it in the round leave: consecutive parts commit in one record, and a part
/// the round reaches before the one it follows is refused and commits when
/// sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_of_a_round_move_one_checkpoint_in_turn() {
    let ctx = SessionContext::new();
    let fixture = Fixture::keeping_rows_inline(
        "staged_checkpoint_round",
        &ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let provider = &fixture.provider;
    let name = fixture.name;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let rows = |ids: &'static [i64], slice: &'static str, after: u64, position: u64| async move {
        holding(
            rows_batch(provider, ids, slice, 1, Some(STAGED_AT)).await,
            "log",
            after,
            position,
        )
        .encode()
    };

    // A round takes its batches by slice name: a, b, then c.
    let first = rows(&[10, 11], "a", 0, 5).await;
    let second = rows(&[12], "b", 5, 8).await;
    let past_gap = rows(&[13], "c", 9, 11).await;
    let mut answers = commit_together(provider, &[past_gap, second, first])
        .await
        .into_iter();
    assert_eq!(
        refusal(answers.next().expect("the answer past the gap")),
        "its checkpoint follows position 9 of 'log', and the dataset has committed that source through 8",
        "a part past a gap is checked against what the round's earlier batches leave"
    );
    for rows in [1, 2] {
        assert_eq!(
            answers
                .next()
                .expect("an answer")
                .expect("the consecutive parts commit"),
            StagedCommit::Committed { rows }
        );
    }
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 8)]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11, 12])
    );

    // Slice d holds the part after slice e's, and the round reaches it first.
    let later = rows(&[16], "d", 10, 12).await;
    let earlier = rows(&[14, 15], "e", 8, 10).await;
    let mut answers = commit_together(provider, &[later.clone(), earlier])
        .await
        .into_iter();
    assert_eq!(
        refusal(answers.next().expect("the later part's answer")),
        "its checkpoint follows position 10 of 'log', and the dataset has committed that source through 8"
    );
    assert_eq!(
        answers
            .next()
            .expect("the earlier part's answer")
            .expect("the earlier part commits"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 10)]);
    assert_eq!(
        commit_encoded(provider, &later)
            .await
            .expect("the later part, sent again"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 12)]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1, 10, 11, 12, 14, 15, 16]),
        "each committed part's rows read back once"
    );
}

/// A batch's rows and its checkpoint are in one record of the dataset's log.
/// A record the store refuses adds no rows and leaves the checkpoint where it
/// was, so the batch sent again still follows it and commits. A record that
/// lands with its answer lost moves the checkpoint with the rows, so the same
/// part staged again is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_and_its_checkpoint_commit_together() {
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let fixture = Fixture::in_bucket(
        "staged_checkpoint_atomic",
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
    let name = fixture.name;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let first = holding(stage_as(provider, &[10, 11], "a", 1).await, "log", 0, 5).encode();
    let second = holding(stage_as(provider, &[12], "a", 2).await, "log", 5, 6).encode();
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let is_head = |path: &ObjectStorePath| path.as_ref().ends_with("/head");
    let refused_heads = || {
        faults
            .blocked()
            .iter()
            .filter(|(path, _, _)| is_head(path))
            .count()
    };

    // The log's writer sends a record's head three times before it gives
    // up: refuse all three.
    let refused_before = refused_heads();
    for _ in 0..3 {
        faults.arm(Op::Cas, is_head, Fault::Fail);
    }
    let error = commit_encoded(provider, &first)
        .await
        .expect_err("a commit the store refused fails");
    assert_eq!(
        refused_heads() - refused_before,
        3,
        "precondition: the batch's record was refused, got: {error}"
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![],
        "a refused record moves no checkpoint"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        rows_of([1]),
        "a refused record adds no rows"
    );
    assert_eq!(
        commit_encoded(provider, &first).await.expect("send again"),
        StagedCommit::Committed { rows: 2 },
        "the batch sent again still follows the dataset's position"
    );
    assert_eq!(checkpoints(provider).await, vec![("log".to_string(), 5)]);

    // The record lands and its answer is lost, and the log writer's own read
    // of the head fails too, so the commit reads its outcome back.
    let seen = faults.log().len();
    faults.arm(Op::Cas, is_head, Fault::DropResponse);
    faults.arm(Op::Get, is_head, Fault::Fail);
    assert_eq!(
        commit_encoded(provider, &second)
            .await
            .expect("a record that landed commits"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        faults.log()[seen..]
            .iter()
            .find(|applied| applied.op == Op::Cas && is_head(&applied.path))
            .map(|applied| applied.result.is_ok()),
        Some(true),
        "precondition: the batch's record was applied and its answer lost"
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![("log".to_string(), 6)],
        "the checkpoint landed with the rows"
    );
    let again = holding(stage_as(provider, &[12], "b", 1).await, "log", 5, 6).encode();
    assert_eq!(
        refusal(commit_encoded(provider, &again).await),
        "its checkpoint follows position 5 of 'log', and the dataset has committed that source through 6",
        "the same part, staged again after its answer was lost"
    );
    let expected = rows_of([1, 10, 11, 12]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, name).await,
        expected,
        "each part's rows once"
    );

    let restart_ctx = SessionContext::new();
    let restarted = fixture.reopen(&restart_ctx).await;
    assert_eq!(checkpoints(&restarted).await, vec![("log".to_string(), 6)]);
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &restarted, name).await,
        expected
    );
}

/// A checkpoint the dataset cannot record is refused before anything of its
/// batch is checked, and nothing changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_the_dataset_cannot_record_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("staged_checkpoint_refused", &ctx).await;
    let provider = &fixture.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;

    let empty = holding(stage_as(provider, &[], "e", 1).await, "log", 0, 1);
    assert_eq!(
        refusal(provider.commit_staged_files(empty).await),
        "it carries a checkpoint and no rows for the checkpoint to commit with"
    );
    let unnamed = holding(stage_as(provider, &[5], "u", 1).await, "", 0, 1);
    assert_eq!(
        refusal(provider.commit_staged_files(unnamed).await),
        "its checkpoint names no source"
    );
    let still = holding(stage_as(provider, &[6], "s", 1).await, "log", 4, 4);
    assert_eq!(
        refusal(provider.commit_staged_files(still).await),
        "its checkpoint reaches position 4, which is not past 4, the position it follows"
    );
    let over = holding(stage_as(provider, &[7], "o", 1).await, "log", 0, u64::MAX);
    assert_eq!(
        refusal(provider.commit_staged_files(over).await),
        format!(
            "its checkpoint, from position 0 to {}, is over {}",
            u64::MAX,
            i64::MAX
        )
    );
    assert_eq!(checkpoints(provider).await, vec![]);
    assert_eq!(slice_positions(provider).await, vec![]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows_of([1])
    );
}

/// A table in an object-native location that is a local directory, where a
/// dataset keeps its ingest log beside its data path. Its catalog is in
/// memory.
struct OnDisk {
    _root: tempfile::TempDir,
    data: std::path::PathBuf,
    prefix: String,
    catalog: Arc<dyn ObjectStore>,
    name: &'static str,
    provider: CayenneTableProvider,
}

impl OnDisk {
    /// A table with exactly `config` and no background compaction.
    async fn with_config(name: &'static str, ctx: &SessionContext, config: VortexConfig) -> Self {
        let root = tempfile::tempdir_in(std::env::current_dir().expect("the working directory"))
            .expect("a directory");
        let location = root.path().join("state").join("cayenne").join("v1");
        let data = location
            .join("datasets")
            .join(new_dataset_folder(name))
            .join("data");
        let prefix = format!("{}/catalog", location.to_string_lossy().trim_matches('/'));
        let catalog: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let opened = ObjectNativeCatalog::create_with_config(
            Arc::clone(&catalog),
            ObjectStorePath::from(prefix.as_str()),
            NativeCatalogConfig::default(),
        )
        .await
        .expect("create the catalog");
        let provider = Self::builder(&data, opened, ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: url::Url::from_file_path(&data)
                    .expect("the data path as a URL")
                    .to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..config
                },
            })
            .await
            .expect("create the table");
        // The catalog picks the folder a new dataset is created in.
        let data = url::Url::parse(provider.table_path_str())
            .expect("the table's path as a URL")
            .to_file_path()
            .expect("the table's directory");
        Self {
            _root: root,
            data,
            prefix,
            catalog,
            name,
            provider,
        }
    }

    fn builder(
        data: &std::path::Path,
        catalog: ObjectNativeCatalog,
        ctx: &SessionContext,
    ) -> CayenneTableProviderBuilder {
        CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env()).with_object_store(
            ObjectStoreConfig {
                url: url::Url::from_directory_path(data).expect("the data directory as a URL"),
                store: crate::dataset_storage::local_directory_store(),
            },
        )
    }

    /// The table as the process opens it again: a new catalog read from the
    /// store, and a new provider.
    async fn reopen(&self, ctx: &SessionContext) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog = ObjectNativeCatalog::open_with_config(
            Arc::clone(&self.catalog),
            ObjectStorePath::from(self.prefix.as_str()),
            NativeCatalogConfig::default(),
        )
        .await
        .expect("open the catalog");
        Self::builder(&self.data, catalog, ctx)
            .open(self.name)
            .await
            .expect("reopen the table")
    }
}

/// The rows of ids `ids`, as a stager holds an acknowledged write's.
fn held_write(ids: &[i64]) -> Vec<RecordBatch> {
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    vec![id_value_batch(schema(), ids, &values)]
}

/// The ids an ordered scan on a cold listing read each time a staged round
/// was between a record's commit and its publish.
fn ids_read(scans: &ScansBeforePublish) -> Vec<Vec<i64>> {
    std::mem::take(&mut *scans.lock().expect("the scans' results"))
        .into_iter()
        .map(|(ids, _, _)| ids)
        .collect()
}

/// A late lease renewal prevents new admission. It cannot withdraw rows
/// that the receiver has already synced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_rows_remain_readable_while_the_writer_gate_is_suspended() {
    const NAME: &str = "held_while_suspended";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let (_, held) = provider.ingest_log().expect("local log");
    let held = held.rows();
    held.hold(1, held_write(&[2, 3]));
    let gate = provider.write_gate();
    assert!(gate.suspend());
    assert!(provider.ensure_writes_allowed().is_err());
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2, 3])
    );
    gate.set(true);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2, 3])
    );
}

/// Rows a stager acknowledged and holds for the dataset are read beside the
/// table's rows, each row once: before their batch commits, between its
/// commit and its publish whether the batch holds data files or carries its
/// rows, and after it, when the table reads them from its own state. A table
/// opened afterwards reads the writes its dataset has not committed from the
/// same held rows, and only those.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acknowledged_rows_are_read_once_before_and_after_their_batch_commits() {
    const NAME: &str = "held_rows_read";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let (dir, held) = provider
        .ingest_log()
        .expect("a table that writes a dataset in a local directory keeps an ingest log");
    let held = held.rows();
    assert_eq!(
        dir,
        disk.data
            .parent()
            .expect("the dataset's folder")
            .join("ingest-wal")
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![],
        "precondition: the dataset has committed none of its log"
    );

    held.hold(1, held_write(&[10, 11]));
    held.hold(2, held_write(&[12]));
    held.hold(3, held_write(&[13]));
    let all = rows_of([1, 10, 11, 12, 13]);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        all,
        "acknowledged rows are read before their batch commits"
    );
    assert_eq!(held.rows(), 4);

    let files = holding(
        stage_as(provider, &[10, 11], "a", 1).await,
        INGEST_LOG_CHECKPOINT,
        0,
        1,
    );
    assert!(
        files.inline.is_none() && !files.files.is_empty(),
        "precondition: the first batch declares data files"
    );
    let rows = holding(
        rows_batch(provider, &[12], "a", 2, Some(STAGED_AT)).await,
        INGEST_LOG_CHECKPOINT,
        1,
        2,
    );
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let scans = scans_between_commit_and_publish(provider, NAME);

    assert_eq!(
        commit_encoded(provider, &files.encode())
            .await
            .expect("commit the batch of files"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        ids_read(&scans),
        vec![vec![1, 10, 11, 12, 13]],
        "between the commit of a batch of files and its publish, a scan that lists the files \
         reads the batch's rows from them and not from the held rows as well"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        all,
        "after the publish"
    );
    assert_eq!(
        held.rows(),
        2,
        "the publish released the write the batch holds"
    );

    assert_eq!(
        commit_encoded(provider, &rows.encode())
            .await
            .expect("commit the batch that carries its rows"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        ids_read(&scans),
        vec![vec![1, 10, 11, 12, 13]],
        "between the commit of a batch that carries its rows and its publish, a scan reads \
         the rows from the held rows: the table does not read them before the publish"
    );
    *provider.test_staged_round_committed_hook.lock() = None;
    assert_eq!(collect_id_value_pairs(&ctx, provider, NAME).await, all);
    assert_eq!(held.rows(), 1);
    assert_eq!(
        checkpoints(provider).await,
        vec![(INGEST_LOG_CHECKPOINT.to_string(), 2)]
    );

    // A stager that replays its log holds again what it had acknowledged: the
    // writes the dataset committed are not held twice.
    held.hold(1, held_write(&[10, 11]));
    held.hold(2, held_write(&[12]));
    assert_eq!(held.rows(), 1);
    let reopened = disk.reopen(&ctx).await;
    let (_, shared) = reopened
        .ingest_log()
        .expect("the reopened table keeps the log");
    assert!(
        Arc::ptr_eq(held, shared.rows()),
        "the tables of a dataset read the same held rows"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, NAME).await,
        all,
        "a table opened later reads the committed writes from its own rows and the rest from \
         the held rows"
    );
}

/// While a dataset's stager holds acknowledged rows, the table's statistics
/// are not exact: a count is read from the rows, and counts the held ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_reads_the_acknowledged_rows_the_statistics_do_not_hold() {
    use datafusion_common::stats::Precision;
    const NAME: &str = "held_rows_count";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(
        NAME,
        &ctx,
        Fixture::staging_every_append(VortexConfig::default()),
    )
    .await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1, 2], &[10, 20])).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the write's maintenance");
    let count = || async {
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider.clone_for_write()))
            .expect("register the table");
        let counted = ctx
            .sql("SELECT count(*) FROM t")
            .await
            .expect("plan the count")
            .collect()
            .await
            .expect("run the count");
        counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("an Int64 column")
            .value(0)
    };
    let row_count = || {
        TableProvider::statistics(provider)
            .expect("the table has statistics")
            .num_rows
    };
    assert_eq!(
        row_count(),
        Precision::Exact(2),
        "precondition: the table's row count is exact with no row held"
    );
    assert_eq!(count().await, 2);

    let (_, held) = provider
        .ingest_log()
        .expect("the table keeps an ingest log");
    let held = held.rows();
    held.hold(1, held_write(&[10, 11, 12]));
    assert!(
        !matches!(row_count(), Precision::Exact(_)),
        "the row count is not exact while rows are held: {:?}",
        row_count()
    );
    assert_eq!(count().await, 5);

    // Once the batch that holds them commits, the table's statistics count them.
    let batch = holding(
        stage_as(provider, &[10, 11, 12], "a", 1).await,
        INGEST_LOG_CHECKPOINT,
        0,
        1,
    );
    assert_eq!(
        commit_encoded(provider, &batch.encode())
            .await
            .expect("commit the batch"),
        StagedCommit::Committed { rows: 3 }
    );
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the commit's maintenance");
    assert_eq!(held.rows(), 0);
    assert_eq!(row_count(), Precision::Exact(5));
    assert_eq!(count().await, 5);
}

/// A delete that starts while its dataset's stager holds acknowledged rows
/// waits until the table has committed them, then runs against them too: it
/// deletes the matching rows among them. Rows acknowledged after it started
/// are not waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_waits_for_the_rows_acknowledged_before_it() {
    const NAME: &str = "held_rows_delete";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1, 100], &[10, 1000])).await;
    let (_, held) = provider
        .ingest_log()
        .expect("the table keeps an ingest log");
    let held = held.rows();
    held.hold(1, held_write(&[101, 2]));
    let batch = holding(
        stage_as(provider, &[101, 2], "a", 1).await,
        INGEST_LOG_CHECKPOINT,
        0,
        1,
    )
    .encode();

    let delete = tokio::spawn({
        let provider = provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = provider
                .delete_from(&ctx.state(), vec![col("id").gt_eq(lit_i64(100))])
                .await
                .expect("plan the delete");
            let deleted = collect(plan, ctx.task_ctx())
                .await
                .expect("execute the delete");
            deleted[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a count of deleted rows")
                .value(0)
        }
    });
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(
            collect_id_value_pairs(&ctx, provider, NAME).await,
            rows_of([1, 2, 100, 101]),
            "while the delete waits for the acknowledged rows to commit"
        );
    }
    assert!(
        !delete.is_finished(),
        "precondition: the delete waits for the acknowledged rows"
    );
    held.hold(2, held_write(&[102]));
    assert_eq!(
        commit_encoded(provider, &batch)
            .await
            .expect("commit the acknowledged rows"),
        StagedCommit::Committed { rows: 2 }
    );
    let deleted = soon("the delete finishes", delete)
        .await
        .expect("the delete task");
    assert_eq!(
        deleted, 2,
        "the delete removes the matching row among those acknowledged before it"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2, 102]),
        "a row acknowledged after the delete started is kept"
    );
}

/// A retention pass applies to the rows acknowledged before it: it is put off,
/// and deletes nothing, until they are committed, and then deletes the ones
/// its filter matches among them. Rows acknowledged while it is put off are
/// not waited for; the pass after their commit deletes those.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_runs_once_the_rows_acknowledged_before_it_are_committed() {
    const NAME: &str = "held_rows_retention";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    // Only this table deletes, and only when the test tells it to.
    let mut retaining = provider.clone_for_write();
    retaining.retention_filters = vec![col("id").gt_eq(lit_i64(100))];
    insert_batch(provider, id_value_batch(schema(), &[1, 100], &[10, 1000])).await;
    let (_, held) = provider
        .ingest_log()
        .expect("the table keeps an ingest log");
    let held = held.rows();
    held.hold(1, held_write(&[101, 2]));
    let first = holding(
        stage_as(provider, &[101, 2], "a", 1).await,
        INGEST_LOG_CHECKPOINT,
        0,
        1,
    )
    .encode();

    assert_eq!(
        retaining
            .apply_retention_filters()
            .await
            .expect("a retention pass"),
        RetentionPass::DeferredUntilCommitted,
        "the pass waits for the rows acknowledged before it"
    );
    held.hold(2, held_write(&[102]));
    assert_eq!(
        retaining
            .apply_retention_filters()
            .await
            .expect("a retention pass"),
        RetentionPass::DeferredUntilCommitted,
        "the pass still waits for the rows acknowledged before it was put off"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2, 100, 101, 102]),
        "a pass that is put off deletes nothing"
    );

    assert_eq!(
        commit_encoded(provider, &first)
            .await
            .expect("commit the acknowledged rows"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        retaining
            .apply_retention_filters()
            .await
            .expect("a retention pass"),
        RetentionPass::Deleted(2),
        "the pass deletes the matching row among those acknowledged before it"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2, 102]),
        "a row acknowledged while the pass was put off is kept"
    );

    let second = holding(
        stage_as(provider, &[102], "a", 2).await,
        INGEST_LOG_CHECKPOINT,
        1,
        2,
    )
    .encode();
    assert_eq!(
        commit_encoded(provider, &second)
            .await
            .expect("commit the row acknowledged later"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        retaining
            .apply_retention_filters()
            .await
            .expect("a retention pass"),
        RetentionPass::Deleted(1),
        "the next pass deletes the row acknowledged later"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 2]),
    );
}

/// A table's scan reads the writes its dataset's held rows gave up from the
/// table. When another table of the dataset released writes this table has
/// not published, its scans are refused until it is reloaded, and never
/// answer without those rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_is_refused_when_held_rows_were_released_past_what_the_table_published() {
    const NAME: &str = "held_rows_released_elsewhere";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    let (_, held) = provider
        .ingest_log()
        .expect("the table keeps an ingest log");
    let held = held.rows();
    held.hold(1, held_write(&[10]));
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([1, 10])
    );

    held.release_through(1);
    let registered = SessionContext::new();
    registered
        .register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let error = registered
        .sql("SELECT id FROM t")
        .await
        .expect("plan the read")
        .collect()
        .await
        .expect_err("the scan is refused");
    assert!(
        error.to_string().contains(
            "an earlier write could not confirm whether it committed, so writes and queries \
             are refused until the dataset reloads"
        ),
        "{error}"
    );
}

/// The features that the heads of the catalog's logs list, read from the objects the store
/// holds: what any build reads before it opens a dataset.
async fn listed_head_features(disk: &OnDisk) -> Vec<String> {
    use futures::TryStreamExt;
    let objects: Vec<_> = disk
        .catalog
        .list(None)
        .try_collect()
        .await
        .expect("list the catalog's objects");
    let mut features = Vec::new();
    for object in objects {
        if object.location.filename() != Some("head") {
            continue;
        }
        let bytes = disk
            .catalog
            .get(&object.location)
            .await
            .expect("read a head")
            .bytes()
            .await
            .expect("a head's bytes");
        let head = <object_store_occ::headlog::Head as prost::Message>::decode(bytes)
            .expect("decode a head");
        features.extend(head.features);
    }
    features.sort();
    features
}

/// A damaged ingest log admits only batches staged by its current log owner
/// within the verified range. A skipped record inside that range has no held
/// rows, and a retry may use a new staged slice from the same owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_ingest_log_fences_other_stagers_and_bounds_replay() {
    const NAME: &str = "damaged_ingest_log_staging";
    const SPLIT: &str = "damaged_ingest_log_split_replay";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    let checkpoint = INGEST_LOG_CHECKPOINT;
    let former = holding(
        stage_as(provider, &[10], "former-1", 1).await,
        checkpoint,
        0,
        1,
    );
    let other_source = holding(
        stage_as(provider, &[20], "current-1", 1).await,
        "other",
        0,
        1,
    );
    let beyond = holding(
        stage_as(provider, &[30], "current-2", 1).await,
        checkpoint,
        0,
        4,
    );
    let verified = holding(
        stage_as(provider, &[40, 50], "current-3", 1).await,
        checkpoint,
        0,
        3,
    );
    let held = provider
        .held_rows()
        .expect("local table tracks its ingest log");
    held.rows().hold(1, held_write(&[40]));
    held.rows().hold(3, held_write(&[50]));
    assert_eq!(
        held.rows().captured_through(0),
        1,
        "record 2 has no held rows after it was skipped"
    );
    held.finish_replay(Some("record 4 is damaged".into()), 3, Some("current-"));

    for (batch, label) in [
        (former, "former writer"),
        (other_source, "unrelated checkpoint"),
        (beyond, "past verified range"),
    ] {
        assert_eq!(
            refusal(provider.commit_staged_files(batch).await),
            "record 4 is damaged",
            "{label} cannot commit"
        );
    }
    assert_eq!(
        checkpoints(provider).await,
        vec![],
        "refusals commit no source position"
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![],
        "refusals commit no slice"
    );

    assert_eq!(
        provider
            .commit_staged_files(verified)
            .await
            .expect("commit verified prefix"),
        StagedCommit::Committed { rows: 2 }
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![(checkpoint.to_string(), 3)]
    );
    assert_eq!(
        slice_positions(provider).await,
        vec![slice_position("current-3", 1)]
    );
    held.finish_replay(None, 0, None);
    held.rows().release_through(3);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, NAME).await,
        rows_of([40, 50]),
        "both readable records survive the skipped position and the release"
    );

    let split = OnDisk::with_config(SPLIT, &ctx, VortexConfig::default()).await;
    let provider = &split.provider;
    let first = holding(
        stage_as(provider, &[40], "current-4", 1).await,
        checkpoint,
        0,
        1,
    );
    let last = holding(
        stage_as(provider, &[50], "current-5", 1).await,
        checkpoint,
        1,
        3,
    );
    let former_after = holding(
        stage_as(provider, &[60], "former-2", 1).await,
        checkpoint,
        1,
        3,
    );
    let beyond_after = holding(
        stage_as(provider, &[70], "current-6", 1).await,
        checkpoint,
        1,
        4,
    );
    let held = provider
        .held_rows()
        .expect("second local table tracks its ingest log");
    held.rows().hold(1, held_write(&[40]));
    held.rows().hold(3, held_write(&[50]));
    held.finish_replay(Some("record 4 is damaged".into()), 3, Some("current-"));
    assert_eq!(
        provider
            .commit_staged_files(first)
            .await
            .expect("commit first record"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![(checkpoint.to_string(), 1)]
    );
    held.rows().release_through(1);
    for (batch, label) in [
        (former_after, "former writer after checkpoint 1"),
        (beyond_after, "past verified range after checkpoint 1"),
    ] {
        assert_eq!(
            refusal(provider.commit_staged_files(batch).await),
            "record 4 is damaged",
            "{label} cannot commit"
        );
        assert_eq!(
            checkpoints(provider).await,
            vec![(checkpoint.to_string(), 1)],
            "{label} cannot advance the checkpoint"
        );
    }
    assert_eq!(
        provider
            .commit_staged_files(last)
            .await
            .expect("commit after skipped record"),
        StagedCommit::Committed { rows: 1 }
    );
    assert_eq!(
        checkpoints(provider).await,
        vec![(checkpoint.to_string(), 3)]
    );
    held.finish_replay(None, 0, None);
    held.rows().release_through(3);
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, SPLIT).await,
        rows_of([40, 50]),
        "both batches commit their exact readable rows"
    );
}

/// From when a stager records that the dataset's ingest log may hold writes until it records
/// that the log holds none, the head of the dataset's log lists the feature `ingest-log`,
/// which a build without the log refuses: across the dataset's commits and a table opened
/// again. The dataset's rows are read the same throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dataset_head_lists_the_ingest_log_while_it_may_hold_writes() {
    const NAME: &str = "ingest_log_open";
    let ctx = SessionContext::new();
    let disk = OnDisk::with_config(NAME, &ctx, VortexConfig::default()).await;
    let provider = &disk.provider;
    insert_batch(provider, id_value_batch(schema(), &[1], &[10])).await;
    assert_eq!(
        listed_head_features(&disk).await,
        Vec::<String>::new(),
        "precondition: a dataset whose log was never opened lists no feature"
    );
    assert!(
        !provider.ingest_log_open().await.expect("read the head"),
        "precondition: the dataset records no open log"
    );

    provider
        .set_ingest_log_open(true)
        .await
        .expect("record the open log");
    assert_eq!(listed_head_features(&disk).await, vec!["ingest-log"]);
    assert!(provider.ingest_log_open().await.expect("read the head"));

    // Asked again, and across a commit of the dataset's own, the head lists it once.
    provider
        .set_ingest_log_open(true)
        .await
        .expect("record the open log again");
    insert_batch(provider, id_value_batch(schema(), &[2], &[20])).await;
    assert_eq!(listed_head_features(&disk).await, vec!["ingest-log"]);

    let dir = provider.ingest_log_place().expect("ingest log directory");
    drop(
        ingest_wal::Log::open(&dir, ingest_wal::Options::default(), 1, &mut |_, _| {})
            .expect("create the empty ingest log before reopening"),
    );

    let reopened = disk.reopen(&ctx).await;
    assert_eq!(
        listed_head_features(&disk).await,
        vec!["ingest-log"],
        "a table opened again keeps what the dataset recorded"
    );
    let held = reopened.held_rows().expect("reopened table tracks the log");
    let refusal = held.read_error().expect("recovery gates reads");
    assert!(refusal.contains("has not been recovered"), "{refusal}");
    let third = id_value_batch(schema(), &[3], &[30]);
    let plan = MemorySourceConfig::try_new_exec(&[vec![third.clone()]], third.schema(), None)
        .expect("plan the third batch");
    let error = reopened
        .insert_into(&ctx.state(), plan, InsertOp::Append)
        .await
        .expect_err("an unrecovered log refuses a new insert");
    let expected_refusal = runtime_datafusion::error::unrecovered_ingest_log_message(NAME);
    assert_eq!(
        runtime_datafusion::error::get_spice_df_error(&error).and_then(|error| match error {
            runtime_datafusion::error::SpiceExternalError::IngestLogUnreadable { message } => {
                Some(message.as_str())
            }
            _ => None,
        }),
        Some(expected_refusal.as_str())
    );
    assert!(
        ingest_wal::Log::snapshot_required(&dir, ingest_wal::Options::default(), 1)
            .expect("inspect the recorded log")
            .is_empty(),
        "the recorded log holds no acknowledged exports"
    );
    held.finish_replay(None, 0, None);
    insert_batch(&reopened, third).await;
    assert_eq!(listed_head_features(&disk).await, vec!["ingest-log"]);
    assert!(reopened.ingest_log_open().await.expect("read the head"));

    reopened
        .set_ingest_log_open(false)
        .await
        .expect("record that the log holds none");
    assert_eq!(listed_head_features(&disk).await, Vec::<String>::new());
    assert!(!reopened.ingest_log_open().await.expect("read the head"));
    insert_batch(&reopened, id_value_batch(schema(), &[4], &[40])).await;
    assert_eq!(listed_head_features(&disk).await, Vec::<String>::new());
    assert_eq!(
        collect_id_value_pairs(&ctx, &reopened, NAME).await,
        rows_of([1, 2, 3, 4])
    );
}

/// Staged batches of a table that indexes a column for full-text search: the
/// stager builds the runs over its batch's files, the declaration carries
/// them, and the publisher commits them in the record that names the files.
mod text_runs {
    use super::*;
    use crate::full_text_index::FullTextWrite;

    fn text_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ]))
    }

    /// A keyless table that indexes `body`, in the object-native location of
    /// an in-memory store, and a replica of it that stages batches.
    struct Indexed {
        writer: Arc<CayenneTableProvider>,
        replica: CayenneTableProvider,
    }

    impl Indexed {
        async fn new(name: &'static str, ctx: &SessionContext) -> Self {
            Self::with_schema(name, ctx, text_schema()).await
        }

        async fn with_schema(name: &'static str, ctx: &SessionContext, schema: SchemaRef) -> Self {
            let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let catalog = open_catalog(&bucket).await;
            let data_url = format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                new_dataset_folder(name)
            );
            let writer = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
                .with_object_store(Fixture::store_config(&bucket, &data_url))
                .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema,
                    primary_key: Vec::new(),
                    on_conflict: None,
                    base_path: data_url.clone(),
                    partition_column: None,
                    vortex_config: Fixture::staging_every_append(VortexConfig::default()),
                })
                .await
                .expect("create the indexed table");
            let data_url = writer.table_path_str().to_string();
            let replica_catalog = ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&bucket),
                ObjectStorePath::from(CATALOG_PREFIX),
                LOCATION,
                NativeCatalogConfig {
                    access: Access::Replica,
                    ..NativeCatalogConfig::default()
                },
            )
            .await
            .expect("open the replica's catalog");
            replica_catalog
                .init()
                .await
                .expect("init the replica's catalog");
            // A runtime of its own, as another instance has: the replica's
            // uploads then go through its own store, which a non-writer gates.
            let replica_ctx = SessionContext::new();
            let replica = CayenneTableProviderBuilder::new(
                Arc::new(replica_catalog),
                replica_ctx.runtime_env(),
            )
            .with_object_store(Fixture::store_config(&bucket, &data_url))
            .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
            .open(name)
            .await
            .expect("open the replica's table");
            assert!(
                replica.serves_from_writer(),
                "precondition: the replica does not write the table"
            );
            Self {
                writer: Arc::new(writer),
                replica,
            }
        }

        /// Stage `rows` on the replica as batch `number` of `slice`, and the
        /// declaration it sends.
        async fn stage(&self, rows: &[(i64, &str)], slice: &str, number: u64) -> Vec<u8> {
            let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
            let bodies: Vec<&str> = rows.iter().map(|(_, body)| *body).collect();
            let batch = RecordBatch::try_new(
                text_schema(),
                vec![
                    Arc::new(arrow::array::Int64Array::from(ids)) as arrow::array::ArrayRef,
                    Arc::new(arrow::array::StringArray::from(bodies)),
                ],
            )
            .expect("a batch of documents");
            let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                text_schema(),
                futures::stream::iter(vec![Ok(batch)]),
            ));
            self.replica
                .stage_append_files(
                    stream,
                    StagedBatchId {
                        slice: slice.to_string(),
                        number,
                    },
                )
                .await
                .expect("stage the batch")
                .encode()
        }

        async fn commit(&self, bytes: &[u8]) -> crate::provider::Result<StagedCommit> {
            self.writer
                .commit_staged_files(StagedBatch::decode(bytes).expect("decode the batch"))
                .await
        }

        /// The names of the full-text runs the writer's catalog holds, sorted.
        async fn committed_runs(&self) -> Vec<String> {
            let mut runs: Vec<String> = self
                .writer
                .catalog()
                .list_index_runs(self.writer.table_id())
                .await
                .expect("list the index runs")
                .into_iter()
                .filter(|run| crate::full_text_index::owns_index_key(&run.index_key))
                .map(|run| run.run_name)
                .collect();
            runs.sort();
            runs
        }

        /// The ids of the rows whose `body` matches `query`, sorted.
        async fn matching(&self, ctx: &SessionContext, query: &str) -> Vec<i64> {
            let matches = self
                .writer
                .local_text_match(query)
                .expect("plan a native text match");
            let mut ids: Vec<i64> = ctx
                .read_table(matches)
                .expect("read the matches")
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await
                .expect("run the match")
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .expect("id is Int64")
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        }
    }

    fn declared_runs(bytes: &[u8]) -> Vec<String> {
        let mut names: Vec<String> = StagedBatch::decode(bytes)
            .expect("decode")
            .text_runs
            .into_iter()
            .map(|run| run.run_name)
            .collect();
        names.sort();
        names
    }

    /// A batch staged as data files on another instance declares the runs
    /// its stager built over them; the publisher commits them with the files,
    /// and a native text search finds the batch's rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_of_files_commits_with_the_runs_its_stager_built() {
        let ctx = SessionContext::new();
        let table = Indexed::new("staged_text_runs", &ctx).await;
        let bytes = table
            .stage(&[(1, "red apple"), (2, "blue sky"), (3, "red car")], "s", 1)
            .await;
        let declared = declared_runs(&bytes);
        assert!(!declared.is_empty(), "the stager built runs");
        assert_eq!(
            table.commit(&bytes).await.expect("commit"),
            StagedCommit::Committed { rows: 3 }
        );
        assert_eq!(table.committed_runs().await, declared);
        assert_eq!(table.matching(&ctx, "red").await, vec![1, 3]);
        assert_eq!(table.matching(&ctx, "sky").await, vec![2]);
    }

    /// A second provider of this dataset has released rows missing from
    /// this writer's cached file set. Search alone must trigger recovery.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_text_match_requests_reload_when_another_table_released_rows() {
        use crate::provider::held_rows::{HeldRows, TableHeldRows};

        let ctx = SessionContext::new();
        let table = Indexed::new("indexed_released_elsewhere", &ctx).await;
        let dir = tempfile::tempdir().expect("a unique log directory");
        let rows = HeldRows::of(dir.path(), || table.writer.inline_cache_memory.new_empty());
        table
            .writer
            .held_rows
            .set(Some(Arc::new(TableHeldRows::new(
                Arc::clone(&rows),
                0,
                None,
            ))))
            .expect("attach the log to the indexed fixture");
        let staged = table.stage(&[(1, "red apple")], "s", 1).await;
        table.commit(&staged).await.expect("commit");
        assert_eq!(table.matching(&ctx, "red").await, vec![1]);

        let _other = TableHeldRows::new(rows, 1, None);
        let matches = table
            .writer
            .local_text_match("red")
            .expect("plan the match");
        let error = ctx
            .read_table(matches)
            .expect("read the matches")
            .collect()
            .await
            .expect_err("refuse a view behind the released prefix");
        assert!(error.to_string().contains(
            "an earlier write could not confirm whether it committed, so writes and queries are refused until the dataset reloads"
        ), "{error}");
        assert!(table.writer.ensure_publication_outcome_known().is_err());
    }

    /// A filter picks the rows a search ranks, in data files and in writes that
    /// are acknowledged but not committed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_text_search_filters_acknowledged_rows_before_its_limit() {
        use crate::provider::held_rows::{HeldRows, TableHeldRows};

        let ctx = SessionContext::new();
        let table = Indexed::new("indexed_held_filter", &ctx).await;
        let staged = table
            .stage(&[(1, "red red red"), (2, "red apple pie")], "s", 1)
            .await;
        table.commit(&staged).await.expect("commit");
        let dir = tempfile::tempdir().expect("a unique log directory");
        let rows = HeldRows::of(dir.path(), || table.writer.inline_cache_memory.new_empty());
        table
            .writer
            .held_rows
            .set(Some(Arc::new(TableHeldRows::new(
                Arc::clone(&rows),
                0,
                None,
            ))))
            .expect("attach the log to the indexed fixture");
        rows.hold(
            1,
            vec![
                RecordBatch::try_new(
                    text_schema(),
                    vec![
                        Arc::new(arrow::array::Int64Array::from(vec![3, 4])),
                        Arc::new(arrow::array::StringArray::from(vec![
                            "red red rose",
                            "red sky at night",
                        ])),
                    ],
                )
                .expect("a batch of documents"),
            ],
        );
        for id in 1..=4_i64 {
            let found = ctx
                .read_table(
                    table
                        .writer
                        .local_text_search("red", Some(1), false)
                        .expect("plan a native text search"),
                )
                .expect("read the hits")
                .filter(datafusion::prelude::col("id").eq(datafusion::prelude::lit(id)))
                .expect("filter on id")
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await
                .expect("run the search");
            let ids: Vec<i64> = found
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .expect("id is Int64")
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, vec![id]);
        }
    }

    /// Acknowledged rows are read at the type a query was planned with, when
    /// the column was widened since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_text_query_planned_before_a_widening_reads_acknowledged_rows() {
        use crate::provider::held_rows::{HeldRows, TableHeldRows};
        use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
        use datafusion::prelude::{col, lit};

        let schema = |id| {
            Arc::new(Schema::new(vec![
                Field::new("id", id, false),
                Field::new("body", DataType::Utf8, true),
            ]))
        };
        let (before, after) = (schema(DataType::Int32), schema(DataType::Int64));
        let ctx = SessionContext::new();
        let table = Indexed::with_schema("indexed_held_widened", &ctx, Arc::clone(&before)).await;
        let search = table
            .writer
            .local_text_search("red", None, false)
            .expect("plan a native text search");
        let matches = table
            .writer
            .local_text_match("red")
            .expect("plan a native text match");
        let context = EvolutionContext {
            constraint_columns: &[],
        };
        let SchemaEvolution::Widening(plan) = classify(&before, &after, &context) else {
            panic!("Int32 widens to Int64");
        };
        table
            .writer
            .evolve_schema_live(&plan)
            .await
            .expect("widen id");
        let dir = tempfile::tempdir().expect("a unique log directory");
        let rows = HeldRows::of(dir.path(), || table.writer.inline_cache_memory.new_empty());
        table
            .writer
            .held_rows
            .set(Some(Arc::new(TableHeldRows::new(
                Arc::clone(&rows),
                0,
                None,
            ))))
            .expect("attach the log to the indexed fixture");
        let batch = RecordBatch::try_new(
            after,
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![3, 4])),
                Arc::new(arrow::array::StringArray::from(vec!["red rose", "red sky"])),
            ],
        )
        .expect("a batch of documents");
        rows.hold(1, vec![batch]);
        for query in [search, matches] {
            let found = ctx
                .read_table(query)
                .expect("read the hits")
                .filter(col("id").gt(lit(3_i32)))
                .expect("filter on id")
                .collect()
                .await
                .expect("run the query");
            datafusion::assert_batches_eq!(
                [
                    "+----+---------+",
                    "| id | body    |",
                    "+----+---------+",
                    "| 4  | red sky |",
                    "+----+---------+"
                ],
                &found
            );
        }
    }

    /// A replica's declaration carries the text runs and source position
    /// together. A retry or a gap must never publish another run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn indexed_files_and_checkpoint_commit_together() {
        let ctx = SessionContext::new();
        let table = Indexed::new("indexed_checkpoint", &ctx).await;
        let staged = table
            .stage(&[(1, "red apple"), (2, "blue sky")], "s", 1)
            .await;
        let declared = declared_runs(&staged);
        assert!(!declared.is_empty(), "the replica built runs");
        let source = crate::provider::INGEST_LOG_CHECKPOINT;
        let first = holding(
            StagedBatch::decode(&staged).expect("first batch"),
            source,
            0,
            7,
        )
        .encode();
        assert_eq!(&first[..2], &[0x08, 3]);
        assert_eq!(
            table.commit(&first).await.expect("commit"),
            StagedCommit::Committed { rows: 2 }
        );
        assert_eq!(
            checkpoints(&table.writer).await,
            vec![(source.to_owned(), 7)]
        );
        assert_eq!(table.committed_runs().await, declared);
        assert_eq!(table.matching(&ctx, "red").await, vec![1]);
        assert_eq!(
            table.commit(&first).await.expect("retry"),
            StagedCommit::AlreadyCommitted { position: 1 }
        );
        let next = table.stage(&[(3, "red rose")], "s", 2).await;
        let second = |after| {
            holding(
                StagedBatch::decode(&next).expect("second batch"),
                source,
                after,
                9,
            )
            .encode()
        };
        assert_eq!(
            refusal(table.commit(&second(8)).await),
            "its checkpoint follows position 8 of 'ingest-wal', and the dataset has committed that source through 7"
        );
        assert_eq!(
            checkpoints(&table.writer).await,
            vec![(source.to_owned(), 7)]
        );
        assert_eq!(table.committed_runs().await, declared);
        assert_eq!(table.matching(&ctx, "red").await, vec![1]);
        assert_eq!(
            table
                .commit(&second(7))
                .await
                .expect("contiguous checkpoint"),
            StagedCommit::Committed { rows: 1 }
        );
        assert_eq!(
            checkpoints(&table.writer).await,
            vec![(source.to_owned(), 9)]
        );
        let mut expected = declared;
        expected.extend(declared_runs(&next));
        expected.sort();
        assert_eq!(table.committed_runs().await, expected);
        assert_eq!(table.matching(&ctx, "red").await, vec![1, 3]);
        assert_eq!(table.matching(&ctx, "sky").await, vec![2]);
    }

    /// A batch sent again after it committed is answered as committed, and
    /// its runs are registered once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_resent_batch_registers_its_runs_once() {
        let ctx = SessionContext::new();
        let table = Indexed::new("staged_text_runs_resent", &ctx).await;
        let bytes = table
            .stage(&[(1, "red apple"), (2, "blue sky")], "s", 1)
            .await;
        assert_eq!(
            table.commit(&bytes).await.expect("commit"),
            StagedCommit::Committed { rows: 2 }
        );
        let runs = table.committed_runs().await;
        assert_eq!(
            table.commit(&bytes).await.expect("commit again"),
            StagedCommit::AlreadyCommitted { position: 1 }
        );
        assert_eq!(table.committed_runs().await, runs);
        assert_eq!(table.matching(&ctx, "red").await, vec![1]);
    }

    /// Runs that do not cover exactly a batch's files are refused with
    /// nothing committed: here, another batch's runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runs_over_other_files_are_refused() {
        let ctx = SessionContext::new();
        let table = Indexed::new("staged_text_runs_other", &ctx).await;
        let first = table.stage(&[(1, "red apple")], "s", 1).await;
        let other = table.stage(&[(2, "blue sky")], "t", 1).await;
        let mut swapped = StagedBatch::decode(&first).expect("decode");
        swapped.text_runs = StagedBatch::decode(&other).expect("decode").text_runs;
        let error = table
            .commit(&swapped.encode())
            .await
            .expect_err("runs over another batch's files are refused");
        assert!(
            matches!(&error, Error::StagedBatchRefused { reason, .. }
                if reason.contains("which is not one of its files")),
            "{error}"
        );
        assert_eq!(table.committed_runs().await, Vec::<String>::new());
        assert_eq!(
            table
                .commit(&first)
                .await
                .expect("commit with its own runs"),
            StagedCommit::Committed { rows: 1 }
        );
    }

    /// The writer checks the coverage a batch declares, reading nothing:
    /// runs that leave a file uncovered, cover a file twice, disagree with a
    /// file's rows or with their own row count, or are of another index are
    /// refused with nothing committed; the batch as staged then commits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn declared_coverage_that_does_not_match_the_files_is_refused() {
        let ctx = SessionContext::new();
        let table = Indexed::new("staged_text_runs_coverage", &ctx).await;
        let bytes = table
            .stage(&[(1, "red apple"), (2, "blue sky")], "s", 1)
            .await;
        let staged = || StagedBatch::decode(&bytes).expect("decode");
        let refuse = |batch: StagedBatch, expected: &'static str| {
            let table = &table;
            async move {
                let error = table
                    .commit(&batch.encode())
                    .await
                    .expect_err("the batch is refused");
                assert!(
                    matches!(&error, Error::StagedBatchRefused { reason, .. } | Error::StagedBatchConflict { reason, .. }
                        if reason.contains(expected)),
                    "{expected}: {error}"
                );
            }
        };

        let mut none = staged();
        none.text_runs.clear();
        refuse(none, "is covered by none of its full-text runs").await;

        let mut twice = staged();
        let copy = twice.text_runs[0].clone();
        twice.text_runs.push(copy);
        refuse(twice, "or is covered by another of its runs").await;

        let mut rows = staged();
        rows.text_runs[0].files[0].rows += 1;
        refuse(rows, "which its statistics do not hold").await;

        let mut total = staged();
        total.text_runs[0].row_count += 1;
        refuse(total, "declares 3 row(s) and covers 2").await;

        let mut other_index = staged();
        other_index.text_runs[0].index_key = "fts-v1-other".to_string();
        refuse(other_index, "for another analysis of column 'body'").await;

        assert_eq!(table.committed_runs().await, Vec::<String>::new());
        assert_eq!(
            table.commit(&bytes).await.expect("commit as staged"),
            StagedCommit::Committed { rows: 2 }
        );
        assert_eq!(table.matching(&ctx, "sky").await, vec![2]);
    }
}
