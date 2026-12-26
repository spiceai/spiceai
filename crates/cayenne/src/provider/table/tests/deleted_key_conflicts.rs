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

//! A transaction conflicts when a row it read was deleted since it began,
//! wherever the row was kept and whatever deleted it.

use super::*;
use crate::metadata::{CdcDurability, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::transaction::CayenneTransaction;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

const TABLE: &str = "accounts";
const KEYS: i64 = 20;
/// The key the transaction reads and that is then deleted.
const READ: i64 = 4;
/// A key no row ever had.
const NEVER: i64 = 50_000;
/// The key the transaction writes.
const WRITTEN: i64 = 90_004;
/// Retention deletes rows with this value.
const EXPIRED: i64 = -1;

/// Where the rows are when the transaction begins.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rows {
    Inline,
    Files,
    /// `mode: memory`.
    Memory,
    /// Changes of a source that are not in files yet.
    CdcMemory,
    Datalake,
    ObjectNativeInline,
    ObjectNativeFiles,
}

const ROWS: [Rows; 7] = [
    Rows::Inline,
    Rows::Files,
    Rows::Memory,
    Rows::CdcMemory,
    Rows::Datalake,
    Rows::ObjectNativeInline,
    Rows::ObjectNativeFiles,
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Deleter {
    /// A `DELETE` of this key.
    Client(i64),
    ClientAll,
    Retention,
    /// A change of the source.
    Source,
    /// A full refresh whose rows no longer include the key.
    Overwrite,
    /// The retention check's delete by age, which drops whole files.
    Age,
    /// A `DELETE` statement with the filter of [`Self::Age`], which removes rows.
    StatementByAge,
    /// A delete through another handle on the table, then a reload of this one.
    OtherHandle,
    /// The same, but this handle takes the delete over by recovery.
    Recovery,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Read {
    Key(i64),
    /// A read that names no key, such as a sum.
    All,
}

/// What else happens before the commit.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    Nothing,
    InsertsOther,
    InsertsAgain,
    UpdatesOther,
    DeletesNothing,
    RetentionFindsNothing,
    AgeFindsNothing,
    StatementByAgeFindsNothing,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn delete_through(provider: &CayenneTableProvider, filter: Expr) {
    delete_in(&SessionContext::new(), provider, filter).await;
}

async fn delete_in(ctx: &SessionContext, provider: &CayenneTableProvider, filter: Expr) {
    let plan = provider.delete_from(&ctx.state(), vec![filter]).await;
    Box::pin(collect(plan.expect("plan the delete"), ctx.task_ctx()))
        .await
        .expect("delete");
}

struct Table {
    /// Keeps a retention pass from running before the transaction has read.
    _hold: Box<dyn Send + Sync>,
    rows: Rows,
    provider: CayenneTableProvider,
    catalog: Arc<dyn MetadataCatalog>,
    _dir: TempDir,
}

impl Table {
    async fn create(rows: Rows, upsert: bool, deleter: Option<Deleter>) -> Self {
        Self::create_with(rows, vec!["id".to_string()], upsert, deleter).await
    }

    async fn create_without_key(rows: Rows) -> Self {
        Self::create_with(rows, vec![], false, None).await
    }

    async fn create_with(
        rows: Rows,
        primary_key: Vec<String>,
        upsert: bool,
        deleter: Option<Deleter>,
    ) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().to_str().expect("UTF-8 path").to_string();
        std::fs::create_dir(dir.path().join("datalake")).expect("datalake directory");
        let ctx = SessionContext::new();
        let config = VortexConfig {
            memory_mode: rows == Rows::Memory,
            cdc_durability: if rows == Rows::CdcMemory {
                CdcDurability::Memory
            } else {
                CdcDurability::File
            },
            inline_max_rows: if matches!(rows, Rows::Inline | Rows::ObjectNativeInline) {
                1024
            } else {
                0
            },
            compaction_background_interval_ms: 0,
            cold_tier_location: (rows == Rows::Datalake).then(|| format!("file://{root}/datalake")),
            cold_tier_warm_max_files: 1,
            cold_tier_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        };
        let (catalog, base_path, store): (Arc<dyn MetadataCatalog>, _, _) =
            if matches!(rows, Rows::ObjectNativeInline | Rows::ObjectNativeFiles) {
                let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let catalog = ObjectNativeCatalog::open_or_create_at(
                    Arc::clone(&bucket),
                    ObjectStorePath::from("state/cayenne/v1/catalog"),
                    "s3://bucket/state/cayenne/v1",
                )
                .await
                .expect("open the object-native catalog");
                let folder = new_dataset_folder(TABLE);
                let url = format!("s3://bucket/{}/{folder}/data", catalog.datasets_prefix());
                let store = ObjectStoreConfig {
                    url: url::Url::parse(&url).expect("data url"),
                    store: bucket,
                };
                (Arc::new(catalog), url, Some(store))
            } else {
                let catalog = CayenneCatalog::new(format!("sqlite://{root}/cayenne.db"));
                (
                    Arc::new(catalog.expect("catalog")),
                    format!("{root}/data"),
                    None,
                )
            };
        catalog.init().await.expect("init the catalog");
        let mut builder = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(CayenneContext::new(&config, ctx.runtime_env(), TABLE));
        let by_age = matches!(deleter, Some(Deleter::Age | Deleter::StatementByAge));
        if by_age {
            // A period of a century: only the test's own delete runs.
            let age = crate::TimeRetentionFilterBuilder::try_new_with_unix_scale(
                "value",
                3_153_600_000,
                &schema(),
                Some(1_000_000_000),
            );
            builder = builder.with_time_retention_filter_builder(age.expect("age filter"));
        }
        if deleter == Some(Deleter::Retention) {
            // Such a table keeps no rows inline.
            builder = builder.with_retention_filters(vec![col("value").eq(lit_i64(EXPIRED))]);
        }
        if let Some(store) = store {
            builder = builder.with_object_store(store);
        }
        let key = ColumnReference::new(primary_key.clone());
        let provider = builder
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key,
                on_conflict: upsert.then_some(OnConflict::Upsert(key)),
                base_path,
                partition_column: None,
                vortex_config: config,
            })
            .await
            .expect("create the table");
        provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
        let hold = provider.hold_post_write_maintenance();
        let table = Self {
            _hold: Box::new(hold),
            rows,
            provider,
            catalog,
            _dir: dir,
        };
        // The retention check's delete by age drops whole files, so the row of a
        // delete by age gets a file of its own.
        let (alone, together): (Vec<_>, Vec<_>) = (0..KEYS)
            .map(|id| match deleter {
                Some(Deleter::Retention | Deleter::Age | Deleter::StatementByAge) if id == READ => {
                    (id, EXPIRED)
                }
                _ => (id, 9),
            })
            .partition(|(id, _)| by_age && *id == READ);
        table.write(&together).await;
        if !alone.is_empty() {
            table.write(&alone).await;
        }
        if rows == Rows::Datalake {
            table
                .provider
                .promote_warm_to_cold()
                .await
                .expect("move to the datalake");
        }
        table
    }

    async fn write(&self, rows: &[(i64, i64)]) {
        let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
        let batch = id_value_batch(schema(), &ids, &values);
        if self.rows == Rows::CdcMemory {
            let ctx = SessionContext::new();
            Box::pin(
                self.provider
                    .write_cdc_append_stream(single_batch_stream(batch), &ctx.task_ctx()),
            )
            .await
            .expect("apply the change")
            .finish()
            .await
            .expect("finish the change");
        } else {
            Box::pin(insert_batch(&self.provider, batch)).await;
        }
    }

    async fn overwrite_without(&self, left_out: i64) {
        let ids: Vec<i64> = (0..KEYS).filter(|id| *id != left_out).collect();
        let ctx = SessionContext::new();
        let batch = id_value_batch(schema(), &ids, &vec![9; ids.len()]);
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None);
        let plan = self
            .provider
            .insert_into(&ctx.state(), input.expect("rows"), InsertOp::Overwrite)
            .await
            .expect("plan the overwrite");
        Box::pin(collect(plan, ctx.task_ctx()))
            .await
            .expect("overwrite");
    }

    async fn update(&self, id: i64) {
        let ctx = SessionContext::new();
        let plan = self
            .provider
            .update(
                &ctx.state(),
                vec![("value".to_string(), lit_i64(77))],
                vec![col("id").eq(lit_i64(id))],
            )
            .await
            .expect("plan the update");
        Box::pin(collect(plan, ctx.task_ctx()))
            .await
            .expect("update");
    }

    /// Whether the delete could be done this way.
    async fn delete(&self, deleter: Deleter) -> bool {
        match deleter {
            Deleter::Client(_) | Deleter::ClientAll => {
                let filter = match deleter {
                    Deleter::Client(id) => col("id").eq(lit_i64(id)),
                    _ => datafusion_expr::lit(true),
                };
                delete_through(&self.provider, filter).await;
            }
            Deleter::Retention => {
                self.provider
                    .apply_retention_filters()
                    .await
                    .expect("retention");
            }
            Deleter::Age | Deleter::StatementByAge => {
                if self.rows != Rows::Files {
                    return false;
                }
                let filter = col("value").lt(lit_i64(0));
                let by_age = std::slice::from_ref(&filter);
                // Only the retention check's delete drops whole files. A statement
                // with the same filter removes rows.
                assert!(
                    self.provider
                        .file_based_deletes_preferred(DeletionRequestSource::TimeRetention, by_age)
                );
                assert!(
                    !self
                        .provider
                        .file_based_deletes_preferred(DeletionRequestSource::User, by_age)
                );
                if deleter == Deleter::Age {
                    let retention_check = SessionContext::new_with_config(
                        util::session_state::with_time_retention_delete(
                            datafusion::prelude::SessionConfig::new(),
                        ),
                    );
                    delete_in(&retention_check, &self.provider, filter).await;
                } else {
                    delete_through(&self.provider, filter).await;
                }
            }
            Deleter::OtherHandle | Deleter::Recovery => {
                if !matches!(self.rows, Rows::Files | Rows::Datalake) {
                    return false;
                }
                let ctx = SessionContext::new();
                let other =
                    CayenneTableProviderBuilder::new(Arc::clone(&self.catalog), ctx.runtime_env())
                        .open(TABLE)
                        .await
                        .expect("open the table again");
                delete_through(&other, col("id").eq(lit_i64(READ))).await;
                if deleter == Deleter::OtherHandle {
                    self.provider.refresh(&other).await.expect("reload");
                } else {
                    let _writer = self.provider.write_lock().lock().await;
                    let recovered = self.provider.publish_recovered_protected_snapshots();
                    recovered.await.expect("recover");
                }
            }
            Deleter::Overwrite => {
                self.overwrite_without(READ).await;
            }
            Deleter::Source => {
                if self.rows == Rows::CdcMemory {
                    let applied = self
                        .provider
                        .write_cdc_delete_keys_in_memory(&int64_id_batch(&[READ]))
                        .await;
                    return applied.expect("apply the change").is_some();
                }
                // The filters a change batch deletes by.
                let key = self.provider.primary_key_indices().expect("primary key");
                let filter = if key.is_some_and(|key| key.len() > 1) {
                    col("id").eq(lit_i64(READ)).and(col("value").eq(lit_i64(9)))
                } else {
                    col("id").in_list(vec![lit_i64(READ)], false)
                };
                let applied = self.provider.delete_from_cdc_fast(&[filter]).await;
                return applied.expect("apply the change").is_some();
            }
        }
        true
    }

    /// A transaction that has read `read`, on a table whose keys are indexed.
    async fn begin(&self, read: Read) -> CayenneTransaction {
        self.provider.warm_pk_index().await.expect("index the keys");
        let table_id = self.provider.table_id().to_string();
        let txn = CayenneTransaction::new();
        txn.register(
            table_id.clone(),
            self.provider.transaction_write_token().await,
            self.provider.clone_for_write_operations(),
        );
        if let Read::Key(id) = read {
            let key = self.provider.primary_key_indices().expect("primary key");
            let key = key.expect("a primary key");
            let columns: Vec<ArrayRef> = [id, 9][..key.len()]
                .iter()
                .map(|value| Arc::new(Int64Array::from(vec![*value])) as _)
                .collect();
            let converter = self.provider.build_pk_converter(&key);
            let rows = converter.expect("key converter").convert_columns(&columns);
            let digest = pk_digest_bytes(rows.expect("the key").row(0).as_ref());
            txn.record_read_keys(&table_id, [digest]);
        } else {
            txn.mark_footprint_incomplete(&table_id);
        }
        txn
    }

    async fn row(&self, id: i64) -> Vec<(i64, i64)> {
        let mut rows = scan_id_values(&self.provider).await;
        rows.retain(|(row, _)| *row == id);
        rows
    }

    async fn has(&self, id: i64) -> bool {
        !self.row(id).await.is_empty()
    }

    async fn then(&self, then: Then) {
        match then {
            Then::Nothing => {}
            Then::InsertsOther => self.write(&[(KEYS + 7, 1)]).await,
            Then::InsertsAgain => self.write(&[(READ, 9)]).await,
            Then::UpdatesOther => self.update(READ + 1).await,
            Then::DeletesNothing => {
                assert!(self.delete(Deleter::Client(NEVER)).await);
            }
            Then::RetentionFindsNothing => {
                assert!(self.delete(Deleter::Retention).await);
            }
            Then::AgeFindsNothing => {
                assert!(self.delete(Deleter::Age).await);
            }
            Then::StatementByAgeFindsNothing => {
                assert!(self.delete(Deleter::StatementByAge).await);
            }
        }
    }

    /// Whether `txn`, which also writes a row, commits.
    async fn commits(&self, txn: CayenneTransaction) -> bool {
        let table_id = self.provider.table_id();
        let token = txn.take_token(table_id).expect("a registered table");
        let batch = id_value_batch(schema(), &[WRITTEN], &[1]);
        let staged = self
            .provider
            .begin_staged_upsert_occ(token, single_batch_stream(batch), 1)
            .await
            .expect("stage the upsert");
        txn.set_staged(table_id, staged);
        match txn.commit().await {
            Ok(_) => true,
            Err(Error::WriteConflict { .. }) => false,
            Err(error) => panic!("{:?}: unexpected error: {error}", self.rows),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_read_a_deleted_row_conflicts() {
    let mut committed = Vec::new();
    let mut cases = 0;
    for rows in ROWS {
        for upsert in [false, true] {
            for deleter in [
                Deleter::Client(READ),
                Deleter::ClientAll,
                Deleter::Retention,
                Deleter::Source,
                Deleter::Overwrite,
                Deleter::Age,
                Deleter::StatementByAge,
                Deleter::OtherHandle,
                Deleter::Recovery,
            ] {
                for (read, indexed_again, then) in [
                    (Read::Key(READ), false, Then::Nothing),
                    (Read::Key(READ), false, Then::InsertsOther),
                    (Read::Key(READ), true, Then::InsertsOther),
                    (Read::Key(READ), false, Then::InsertsAgain),
                    (Read::All, false, Then::Nothing),
                ] {
                    let table = Box::pin(Table::create(rows, upsert, Some(deleter))).await;
                    let txn = table.begin(read).await;
                    if !Box::pin(table.delete(deleter)).await {
                        continue;
                    }
                    let case = format!(
                        "{rows:?} upsert={upsert} {deleter:?} {read:?} indexed_again={indexed_again} {then:?}"
                    );
                    assert!(!table.has(READ).await, "{case}: the row is still there");
                    if indexed_again {
                        table
                            .provider
                            .checkpoint_mem_tier()
                            .await
                            .expect("checkpoint");
                        table.provider.clear_cached_pk_keyset();
                        table.provider.warm_pk_index().await.expect("index");
                    }
                    Box::pin(table.then(then)).await;
                    cases += 1;
                    if Box::pin(table.commits(txn)).await {
                        committed.push(case);
                    }
                }
            }
        }
    }
    assert!(
        committed.is_empty(),
        "{} of {cases} committed without a conflict:\n{}",
        committed.len(),
        committed.join("\n")
    );
}

/// A key that is not in the table costs a conflict only when keys left it since
/// the transaction began.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_read_an_absent_key_commits() {
    let mut conflicted = Vec::new();
    let mut cases = 0;
    for rows in ROWS {
        for upsert in [false, true] {
            for (deleted_before, read) in [(false, NEVER), (true, READ)] {
                for then in [
                    Then::Nothing,
                    Then::InsertsOther,
                    Then::UpdatesOther,
                    Then::DeletesNothing,
                    Then::RetentionFindsNothing,
                    Then::AgeFindsNothing,
                    Then::StatementByAgeFindsNothing,
                ] {
                    // Without an upsert it rewrites the inline rows, and does not
                    // name their keys.
                    let inline = matches!(rows, Rows::Inline | Rows::ObjectNativeInline);
                    if then == Then::UpdatesOther && inline && !upsert {
                        continue;
                    }
                    let deleter = match then {
                        Then::RetentionFindsNothing => Some(Deleter::Retention),
                        Then::AgeFindsNothing if rows == Rows::Files => Some(Deleter::Age),
                        Then::StatementByAgeFindsNothing if rows == Rows::Files => {
                            Some(Deleter::StatementByAge)
                        }
                        Then::AgeFindsNothing | Then::StatementByAgeFindsNothing => continue,
                        _ => None,
                    };
                    let table = Box::pin(Table::create(rows, upsert, deleter)).await;
                    if deleted_before {
                        assert!(table.delete(Deleter::Client(READ)).await);
                    }
                    if let Some(deleter) = deleter {
                        assert!(table.delete(deleter).await);
                    }
                    table.write(&[(KEYS + 1, 1)]).await;
                    let txn = table.begin(Read::Key(read)).await;
                    Box::pin(table.then(then)).await;
                    cases += 1;
                    if !Box::pin(table.commits(txn)).await {
                        conflicted.push(format!(
                            "{rows:?} upsert={upsert} deleted_before={deleted_before} {then:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(
        conflicted.is_empty(),
        "{} of {cases} conflicted:\n{}",
        conflicted.len(),
        conflicted.join("\n")
    );
}

/// A change of the source that waits for its record's commit.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Waiting {
    Delete,
    Replace,
    /// A new row, written to a data file.
    Append,
}

const WAITING: [(Rows, bool, Waiting); 6] = [
    (Rows::ObjectNativeInline, false, Waiting::Delete),
    (Rows::ObjectNativeInline, true, Waiting::Delete),
    (Rows::ObjectNativeInline, true, Waiting::Replace),
    (Rows::ObjectNativeFiles, false, Waiting::Delete),
    (Rows::ObjectNativeFiles, true, Waiting::Delete),
    (Rows::ObjectNativeFiles, true, Waiting::Append),
];

impl Waiting {
    /// The key it changes, and the row of that key before it.
    fn key(self) -> (i64, Vec<(i64, i64)>) {
        match self {
            Self::Delete | Self::Replace => (READ, vec![(READ, 9)]),
            Self::Append => (NEVER, vec![]),
        }
    }

    /// Apply the change, which is not visible until [`Self::publish`].
    async fn apply(self, table: &Table) -> crate::catalog::AfterCommit {
        let (key, before) = self.key();
        let change = Box::pin(async {
            match self {
                Self::Delete => assert!(table.delete(Deleter::Source).await),
                Self::Replace => table.write(&[(key, 1)]).await,
                Self::Append => {
                    let row = single_batch_stream(id_value_batch(schema(), &[key], &[1]));
                    let ctx = SessionContext::new().task_ctx();
                    let write = table.provider.write_cdc_append_stream(row, &ctx).await;
                    write
                        .expect("stage the append")
                        .finish()
                        .await
                        .expect("append");
                }
            }
        });
        let ((), after) = crate::catalog::with_same_record_commits(change).await;
        assert_eq!(table.row(key).await, before, "the change is visible");
        after
    }

    async fn publish(self, table: &Table, after: crate::catalog::AfterCommit) {
        let (key, before) = self.key();
        let record = table.catalog.commit_pending_for(table.provider.table_id());
        record.await.expect("commit the record");
        Box::pin(after.run()).await;
        assert_ne!(table.row(key).await, before, "the change is not visible");
    }
}

/// An index built while the change waits holds the row as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_read_a_row_a_waiting_change_replaces_conflicts() {
    let mut committed = Vec::new();
    let mut cases = 0;
    for (rows, upsert, change) in WAITING {
        for commits_first in [false, true] {
            for indexed_again in [false, true] {
                let table = Box::pin(Table::create(rows, upsert, None)).await;
                let txn = table.begin(Read::Key(change.key().0)).await;
                let after = Box::pin(change.apply(&table)).await;
                if indexed_again {
                    table.provider.clear_cached_pk_keyset();
                    table.provider.warm_pk_index().await.expect("index");
                }
                if !commits_first {
                    Box::pin(change.publish(&table, after)).await;
                }
                cases += 1;
                if Box::pin(table.commits(txn)).await {
                    committed.push(format!(
                        "{rows:?} upsert={upsert} {change:?} commits_first={commits_first} \
                         indexed_again={indexed_again}"
                    ));
                }
            }
        }
    }
    assert!(
        committed.is_empty(),
        "{} of {cases} committed without a conflict:\n{}",
        committed.len(),
        committed.join("\n")
    );
}

/// It reads the change, so the change is no conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_begins_once_a_waiting_change_is_visible() {
    for (rows, upsert, change) in WAITING {
        if change == Waiting::Append {
            // In flight until its commit: a transaction that begins meanwhile
            // conflicts.
            continue;
        }
        let case = format!("{rows:?} upsert={upsert} {change:?}");
        let table = Box::pin(Table::create(rows, upsert, None)).await;
        table.provider.warm_pk_index().await.expect("index");
        let after = Box::pin(change.apply(&table)).await;
        let mut begins = Box::pin(table.begin(Read::Key(change.key().0)));
        let early = tokio::time::timeout(Duration::from_millis(50), &mut begins).await;
        assert!(
            early.is_err(),
            "{case}: it began before the change was visible"
        );
        let (txn, ()) = tokio::join!(begins, Box::pin(change.publish(&table, after)));
        assert!(Box::pin(table.commits(txn)).await, "{case}: conflict");
    }

    // Without a primary key, the append is in flight only until its record is
    // buffered.
    let table = Box::pin(Table::create_without_key(Rows::ObjectNativeFiles)).await;
    let after = Box::pin(Waiting::Append.apply(&table)).await;
    let mut begins = Box::pin(table.provider.transaction_write_token());
    let early = tokio::time::timeout(Duration::from_millis(50), &mut begins).await;
    assert!(early.is_err(), "it began before the append was visible");
    let publish = Box::pin(Waiting::Append.publish(&table, after));
    let (token, ()) = tokio::join!(begins, publish);
    assert!(token.staging_clean(), "conflict");
}

/// A source's delete is compared by its keys, and one from before the
/// transaction does not matter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_commits_beside_a_delete_of_another_key() {
    let mut conflicted = Vec::new();
    let mut cases = 0;
    for rows in ROWS {
        for read in [READ + 1, NEVER] {
            for deleted_before in [false, true] {
                let table = Box::pin(Table::create(rows, true, None)).await;
                table.provider.warm_pk_index().await.expect("index");
                if deleted_before && !Box::pin(table.delete(Deleter::Source)).await {
                    continue;
                }
                let txn = table.begin(Read::Key(read)).await;
                if deleted_before {
                    Box::pin(table.then(Then::InsertsOther)).await;
                } else if !Box::pin(table.delete(Deleter::Source)).await {
                    continue;
                }
                cases += 1;
                if !Box::pin(table.commits(txn)).await {
                    conflicted.push(format!("{rows:?} {read} deleted_before={deleted_before}"));
                }
            }
        }
    }
    assert!(
        conflicted.is_empty(),
        "{} of {cases} conflicted:\n{}",
        conflicted.len(),
        conflicted.join("\n")
    );
}

/// Its commit can have landed although it reported an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_conflicts_with_an_overwrite_that_did_not_finish() {
    for rows in [
        Rows::Files,
        Rows::ObjectNativeInline,
        Rows::ObjectNativeFiles,
    ] {
        let table = Box::pin(Table::create(rows, true, None)).await;
        let txn = table.begin(Read::Key(READ)).await;
        let input = single_batch_stream(id_value_batch(schema(), &[NEVER], &[9]));
        let overwrite = Box::pin(table.provider.begin_overwrite(input, 1)).await;
        let overwrite = overwrite.expect("prepare the overwrite");
        overwrite.apply_owned_txn().await.expect("commit it");
        drop(overwrite);
        assert!(!Box::pin(table.commits(txn)).await, "{rows:?}");
    }
}

/// The key was absent when the transaction read it, and is again at the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_conflicts_when_a_key_came_and_left_since_it_read() {
    let mut missed = Vec::new();
    for rows in ROWS {
        let table = Box::pin(Table::create(rows, true, None)).await;
        assert!(table.delete(Deleter::Client(READ)).await);
        assert!(!table.has(READ).await, "{rows:?}: still there");
        let txn = table.begin(Read::Key(READ)).await;
        Box::pin(table.then(Then::InsertsAgain)).await;
        assert!(Box::pin(table.delete(Deleter::Source)).await, "{rows:?}");
        assert!(!table.has(READ).await, "{rows:?}: back again");
        if Box::pin(table.commits(txn)).await {
            missed.push(rows);
        }
    }
    assert!(missed.is_empty(), "committed: {missed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_by_a_key_of_two_columns_conflicts_only_with_its_reader() {
    for rows in [
        Rows::Files,
        Rows::ObjectNativeInline,
        Rows::ObjectNativeFiles,
    ] {
        for (read, commits) in [(READ, false), (READ + 1, true)] {
            let key = vec!["id".to_string(), "value".to_string()];
            let table = Box::pin(Table::create_with(rows, key, true, None)).await;
            let txn = table.begin(Read::Key(read)).await;
            assert!(Box::pin(table.delete(Deleter::Source)).await);
            assert!(!table.has(READ).await, "{rows:?}: still there");
            assert_eq!(
                Box::pin(table.commits(txn)).await,
                commits,
                "{rows:?} {read}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_read_an_updated_row_conflicts() {
    let mut missed = Vec::new();
    for rows in ROWS {
        for upsert in [false, true] {
            let table = Box::pin(Table::create(rows, upsert, None)).await;
            let txn = table.begin(Read::Key(READ)).await;
            Box::pin(table.update(READ)).await;
            if Box::pin(table.commits(txn)).await {
                missed.push(format!("{rows:?} upsert={upsert}"));
            }
        }
    }
    assert!(missed.is_empty(), "{}", missed.join("\n"));
}

/// Until then, queries read the table from before the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_begins_once_a_batch_is_wholly_visible() {
    for rows in [Rows::Inline, Rows::Files, Rows::CdcMemory] {
        let table = Box::pin(Table::create(rows, true, None)).await;
        let batch = table.provider.show_batch_whole(None).await;
        assert!(Box::pin(batch.within(table.delete(Deleter::Source))).await);
        let mut begins = Box::pin(table.provider.transaction_write_token());
        let early = tokio::time::timeout(Duration::from_millis(50), &mut begins).await;
        assert!(
            early.is_err(),
            "{rows:?}: it began before the batch was visible"
        );
        drop(batch);
        assert!(begins.await.staging_clean(), "{rows:?}: conflict");
    }
}

/// A table without a primary key has no index: only its sequence and its count
/// tell a transaction of a delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_that_read_a_table_without_a_key_conflicts() {
    let mut wrong = Vec::new();
    for (rows, merge, id) in [
        (Rows::Inline, false, READ),
        (Rows::Inline, true, READ),
        (Rows::Files, false, READ),
        (Rows::Files, true, READ),
        (Rows::Files, true, NEVER),
        (Rows::Memory, false, READ),
    ] {
        let read = Box::pin(Table::create_without_key(rows)).await;
        let written = Box::pin(Table::create(Rows::Files, true, None)).await;
        let provider = &read.provider;
        let txn = written.begin(Read::Key(NEVER)).await;
        txn.register(
            provider.table_id().to_string(),
            provider.transaction_write_token().await,
            provider.clone_for_write_operations(),
        );
        txn.mark_footprint_incomplete(provider.table_id());
        if merge {
            let keys = HashSet::from([vec![ScalarValue::Int64(Some(id))]]);
            let columns = ["id".to_string()];
            let deleted = provider.delete_matched_rows_by_key_probe(keys, &columns);
            assert_eq!(deleted.await.expect("delete"), u64::from(id == READ));
        } else {
            assert!(read.delete(Deleter::Client(id)).await);
        }
        assert_eq!(read.has(READ).await, id != READ, "{rows:?} merge={merge}");
        if Box::pin(written.commits(txn)).await != (id != READ) {
            wrong.push(format!("{rows:?} merge={merge} id={id}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// The keys are indexed again between a delete's start and its turn at the write
/// lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_waited_for_the_write_lock_conflicts() {
    for deleter in [Deleter::Age, Deleter::StatementByAge] {
        for upsert in [false, true] {
            let table = Box::pin(Table::create(Rows::Files, upsert, Some(deleter))).await;
            let txn = table.begin(Read::Key(READ)).await;
            let degraded = Arc::clone(&table.provider.pk_keyset_occ_degraded);
            let lock = table.provider.write_lock_arc();
            let writer = Arc::clone(&lock).lock_owned().await;
            let handles = Arc::strong_count(&lock);
            let finished = std::sync::atomic::AtomicBool::new(false);
            let delete = async {
                let deleted = table.delete(deleter).await;
                finished.store(true, Ordering::Release);
                deleted
            };
            let indexed_again = async {
                // The retention check's delete marks the keys before its turn at the
                // write lock. A statement's row delete gives no signal before its
                // turn: it has begun once it holds a handle on the lock.
                while !(if deleter == Deleter::Age {
                    degraded.load(Ordering::Acquire)
                } else {
                    Arc::strong_count(&lock) > handles
                }) {
                    tokio::task::yield_now().await;
                }
                // The writer keeps the lock for half a second more, in which a
                // delete that did not wait for it would finish.
                tokio::time::sleep(Duration::from_millis(500)).await;
                let waits = !finished.load(Ordering::Acquire) && table.has(READ).await;
                degraded.store(false, Ordering::Release);
                drop(writer);
                waits
            };
            let (deleted, waits) = tokio::time::timeout(Duration::from_secs(60), async {
                tokio::join!(delete, indexed_again)
            })
            .await
            .unwrap_or_else(|_| panic!("{deleter:?} upsert={upsert}: the delete did not finish"));
            assert!(
                waits,
                "{deleter:?} upsert={upsert}: the delete removed its row while a writer held the write lock"
            );
            assert!(
                deleted && !table.has(READ).await,
                "{deleter:?} upsert={upsert}"
            );
            assert!(
                !Box::pin(table.commits(txn)).await,
                "{deleter:?} upsert={upsert}"
            );
        }
    }
}
