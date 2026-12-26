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

//! A writer that keeps recent changes in memory seals them: it commits a copy
//! of the rows for recovery, and keeps serving them from memory. When it stops
//! writing the dataset, its queries reload the committed state, which holds
//! that copy. Every row must still be served once.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const TABLE: &str = "orders";

#[derive(Clone, Copy, PartialEq)]
enum Durable {
    /// Only in memory: never acknowledged to the source.
    Unsealed,
    Sealed,
    /// Control: the rows move to a file and leave memory.
    Checkpointed,
    /// Written by an SQL statement, whose success acknowledges them.
    Inserted,
}

#[derive(Clone, Copy, PartialEq)]
enum Role {
    /// Control: the instance still writes the dataset.
    Writes,
    LateRenewal,
    /// The renewal is late, and a refresh loads files another table of the
    /// instance committed.
    LateRenewalRefreshed,
    Ended,
    /// The instance stopped writing and writes again, so its dataset has a new
    /// table, and its renewal is late: this table's own writes still ended.
    EndedThenLateRenewal,
    /// The dataset's next table read the same changes from the source again and
    /// committed them.
    Replayed,
}

async fn ids(ctx: &SessionContext) -> Vec<i64> {
    let query = async {
        ctx.sql(&format!("SELECT id FROM {TABLE} ORDER BY id"))
            .await
            .expect("plan the query")
            .collect()
            .await
            .expect("query")
    };
    tokio::time::timeout(Duration::from_secs(30), query)
        .await
        .expect("the query ends in time")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 ids")
                .values()
                .to_vec()
        })
        .collect()
}

async fn rows_after(durable: Durable, role: Role) {
    rows_after_with_lag(durable, role, Duration::ZERO).await;
}

/// With a `lag`, the table answers a query before `role`, whose view is young
/// enough to serve the query after it.
async fn rows_after_with_lag(durable: Durable, role: Role, lag: Duration) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
        NativeCatalogConfig::default(),
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let catalog = Arc::new(catalog);
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let session = SessionContext::new();
    let builder = || {
        CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            session.runtime_env(),
        )
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
    };
    let table = builder()
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(
                datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                    "id".to_string(),
                ]),
            )),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: crate::metadata::CdcDurability::Memory,
                deletion_mode: crate::metadata::DeletionMode::Key,
                cdc_mem_tier_min_flush_bytes: 0,
                cdc_mem_tier_seal_age_ms: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    assert!(table.is_cdc_memory_mode(), "changes are kept in memory");
    table.install_slot_advancer(Arc::new(EpochRecorder(Arc::new(AtomicU64::new(0)))));
    table.set_replica_view_lag(lag);
    let table = Arc::new(table);
    session
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the table");

    let batch = int64_id_batch(&[1, 2, 3, 4, 5]);
    let bytes = batch.get_array_memory_size() as u64;
    if durable == Durable::Inserted {
        session
            .sql(&format!(
                "INSERT INTO {TABLE} VALUES (1), (2), (3), (4), (5)"
            ))
            .await
            .expect("plan the insert")
            .collect()
            .await
            .expect("insert");
    } else {
        table
            .append_to_mem_tier(vec![batch], &OnConflictDeletions::default(), bytes, 0)
            .await
            .expect("append");
    }
    let moved = match durable {
        Durable::Unsealed | Durable::Inserted => 0,
        Durable::Sealed => table.seal_mem_tier_durable().await.expect("seal"),
        Durable::Checkpointed => table.checkpoint_mem_tier().await.expect("checkpoint"),
    };
    let durable_rows = if durable == Durable::Unsealed { 0 } else { 5 };
    if durable != Durable::Inserted {
        assert_eq!(moved, durable_rows);
        assert_eq!(
            table.mem_tier.tier().load().is_empty(),
            durable == Durable::Checkpointed,
            "a seal keeps the rows in memory, a checkpoint does not"
        );
    }
    if !lag.is_zero() {
        assert_eq!(ids(&session).await, [1, 2, 3, 4, 5], "the writer's view");
        assert!(
            table.scan_view_cache.latest_complete.load().is_some(),
            "the writer's view is cached"
        );
    }
    match role {
        Role::Writes => {}
        Role::LateRenewal => assert!(table.table_writes.suspend(), "the gate was open"),
        Role::LateRenewalRefreshed => {
            let other = builder().open(TABLE).await.expect("open another table");
            let writes = SessionContext::new();
            let other = Arc::new(other);
            writes
                .register_table(TABLE, Arc::clone(&other) as Arc<dyn TableProvider>)
                .expect("register the other table");
            writes
                .sql(&format!("INSERT INTO {TABLE} VALUES (6), (7)"))
                .await
                .expect("plan the insert")
                .collect()
                .await
                .expect("insert");
            assert_eq!(other.checkpoint_inlined_data().await.expect("flush"), 2);
            assert!(table.table_writes.suspend(), "the gate was open");
            table.refresh(&other).await.expect("refresh");
        }
        Role::Ended => table.table_writes.set(false),
        Role::EndedThenLateRenewal => {
            table.table_writes.set(false);
            table.table_writes.set(true);
            assert!(table.table_writes.suspend(), "the gate was open again");
        }
        Role::Replayed => {
            table.table_writes.set(false);
            table.table_writes.set(true);
            let next = builder().open(TABLE).await.expect("open the next table");
            next.install_slot_advancer(Arc::new(EpochRecorder(Arc::new(AtomicU64::new(0)))));
            let batch = int64_id_batch(&[1, 2, 3, 4, 5]);
            let bytes = batch.get_array_memory_size() as u64;
            next.append_to_mem_tier(vec![batch], &OnConflictDeletions::default(), bytes, 0)
                .await
                .expect("append the changes again");
            assert_eq!(next.checkpoint_mem_tier().await.expect("checkpoint"), 5);
        }
    }
    // The rows appended, each once. A former writer drops the ones it never
    // acknowledged; the new writer reads them from the source again.
    let expected = match role {
        Role::Ended | Role::EndedThenLateRenewal => durable_rows,
        Role::Writes | Role::LateRenewal | Role::Replayed => 5,
        Role::LateRenewalRefreshed => 7,
    };
    let served = ids(&session).await;
    let count = i64::try_from(expected).expect("a small count");
    assert_eq!(served, Vec::from_iter(1..=count));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_serves_its_sealed_rows_once() {
    rows_after(Durable::Sealed, Role::Ended).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_with_a_late_renewal_serves_its_sealed_rows_once() {
    rows_after(Durable::Sealed, Role::LateRenewal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_serves_its_sealed_rows_once() {
    rows_after(Durable::Sealed, Role::Writes).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_serves_its_checkpointed_rows_once() {
    rows_after(Durable::Checkpointed, Role::Ended).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_drops_its_unsealed_rows() {
    rows_after(Durable::Unsealed, Role::Ended).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_with_a_late_renewal_keeps_its_unsealed_rows() {
    rows_after(Durable::Unsealed, Role::LateRenewal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_from_an_earlier_term_drops_its_unsealed_rows() {
    rows_after(Durable::Unsealed, Role::EndedThenLateRenewal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_from_an_earlier_term_serves_its_sealed_rows_once() {
    rows_after(Durable::Sealed, Role::EndedThenLateRenewal).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_serves_the_rows_of_an_insert_it_acknowledged() {
    rows_after(Durable::Inserted, Role::Ended).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_serves_once_the_unsealed_rows_the_next_writer_commits() {
    rows_after(Durable::Unsealed, Role::Replayed).await;
}

/// The view was captured while the table wrote, so it holds the rows the table
/// only buffered.
#[tokio::test(flavor = "multi_thread")]
async fn a_former_writer_never_reuses_the_view_of_its_unsealed_rows() {
    rows_after_with_lag(Durable::Unsealed, Role::Ended, Duration::from_hours(1)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_with_a_late_renewal_refreshes_beside_its_unsealed_rows() {
    rows_after(Durable::Unsealed, Role::LateRenewalRefreshed).await;
}
