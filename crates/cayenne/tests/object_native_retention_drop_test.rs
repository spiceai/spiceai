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

//! Time retention on a table with no primary key in the object-native location
//! takes a data file out of the snapshot without reading it when the statistics
//! recorded with the file prove that every row has expired. Any other file is
//! read and loses exactly its expired rows.
//!
//! The expected rows come from a plain list of `(id, time)` pairs filtered in
//! Rust, which shares no code with the table. Each scenario runs on an in-memory
//! store and on a `file://` location.

#![expect(clippy::expect_used, reason = "test helpers fail the test")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::provider::partition_key::PartitionKeyField;
use cayenne::provider::{StagedBatchId, StagedCommit};
use cayenne::{CayenneTableProvider, MetadataCatalog, TimeRetentionFilterBuilder};
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::Operator;
use datafusion::prelude::{SessionContext, col, lit};
use object_store::ObjectStore;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;
use util::timestamp_filter::{TimestampFilterConvert, data_type_to_timestamp_format};

use crate::common::{self, BackendType, TestFixture};

const TABLE: &str = "otel_logs";
/// 2026-11-01T00:00:00Z.
const START_SECS: i64 = 1_793_491_200;
const HOUR: i64 = 3_600;

/// An `(id, seconds after START_SECS)` row; `None` is a NULL time.
type Row = (i64, Option<i64>);

#[derive(Clone, Copy, Debug)]
enum Location {
    Memory,
    LocalDisk,
}

struct Harness {
    fixture: TestFixture,
    requests: Arc<FaultStore>,
    ctx: SessionContext,
    table: Arc<CayenneTableProvider>,
    schema: SchemaRef,
    hourly: bool,
}

fn schema_with(time: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("timestamp", time, true),
    ]))
}

fn hourly_key() -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "hour".to_string(),
        expression: "date_trunc('hour', timestamp)".to_string(),
        expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("timestamp")),
    }]
}

fn utc_micros() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

impl Harness {
    async fn new(location: Location, time: DataType, hourly: bool) -> Self {
        let slot: Arc<parking_lot::Mutex<Option<Arc<FaultStore>>>> = Arc::default();
        let wrap = {
            let slot = Arc::clone(&slot);
            move |store: Arc<dyn ObjectStore>| {
                let requests = Arc::new(FaultStore::new(store));
                *slot.lock() = Some(Arc::clone(&requests));
                requests as Arc<dyn ObjectStore>
            }
        };
        let fixture = match location {
            Location::Memory => {
                TestFixture::with_data_store(
                    BackendType::ObjectNative,
                    Some(wrap(Arc::new(object_store::memory::InMemory::new()))),
                )
                .await
            }
            Location::LocalDisk => TestFixture::object_native_on_local_disk_through(wrap).await,
        }
        .expect("fixture");
        let requests = slot.lock().take().expect("the store is wrapped");
        let schema = schema_with(time);
        let ctx = SessionContext::new();
        // A period no row reaches: only the explicit retention deletes expire
        // rows, and no scan hides one.
        let retention = TimeRetentionFilterBuilder::try_new("timestamp", u64::MAX, &schema)
            .expect("retention builder");
        let table = fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: TABLE.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: Vec::new(),
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(TABLE),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        // Each insert keeps its own files.
                        compaction_trigger_files: 1_000,
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                },
                |builder| {
                    let builder = builder.with_time_retention_filter_builder(retention);
                    if hourly {
                        builder.with_partition_key(hourly_key())
                    } else {
                        builder
                    }
                },
            )
            .await
            .expect("create");
        let table = Arc::new(table);
        ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        Self {
            fixture,
            requests,
            ctx,
            table,
            schema,
            hourly,
        }
    }

    fn batch(&self, rows: &[Row]) -> RecordBatch {
        batch_of(&self.schema, rows)
    }

    /// Insert `rows` as one write, returning the files it added.
    async fn insert(&self, rows: &[Row]) -> BTreeSet<String> {
        let before = files(&self.table).await;
        common::insert_batch(&self.table, self.batch(rows))
            .await
            .expect("insert");
        files(&self.table)
            .await
            .difference(&before)
            .cloned()
            .collect()
    }

    /// [`retain`] at `START_SECS + cutoff` exactly.
    async fn retain(&self, cutoff: i64) -> u64 {
        retain(&self.table, &self.schema, cutoff, 0).await
    }

    /// The reads of each of `files` since request `from` of the log.
    fn reads_of(&self, files: &BTreeSet<String>, from: usize) -> usize {
        self.requests
            .log()
            .iter()
            .skip(from)
            .filter(|request| {
                matches!(request.op, Op::Get | Op::GetConditional | Op::Head)
                    && request
                        .path
                        .filename()
                        .is_some_and(|name| files.contains(name))
            })
            .count()
    }

    /// The table opened from `catalog`, in a session of its own.
    async fn open(&self, catalog: Arc<dyn MetadataCatalog>) -> SessionContext {
        let ctx = SessionContext::new();
        let table = self
            .fixture
            .data_store
            .open_with(catalog, ctx.runtime_env(), TABLE, |builder| {
                if self.hourly {
                    builder.with_partition_key(hourly_key())
                } else {
                    builder
                }
            })
            .await
            .expect("open");
        ctx.register_table(TABLE, Arc::new(table))
            .expect("register");
        ctx
    }

    /// The table opened again from its catalog alone.
    async fn reopened_rows(&self) -> Vec<i64> {
        ids(&self
            .open(Arc::clone(&self.fixture.catalog) as Arc<dyn MetadataCatalog>)
            .await)
        .await
    }
}

/// `rows` with their times in the table's time type.
fn batch_of(schema: &SchemaRef, rows: &[Row]) -> RecordBatch {
    let micros: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from(
            rows.iter()
                .map(|(_, at)| at.map(|at| (START_SECS + at) * 1_000_000))
                .collect::<Vec<_>>(),
        )
        .with_timezone("UTC"),
    );
    let time = match schema.field(1).data_type() {
        DataType::Utf8 => Arc::new(arrow::array::StringArray::from(
            rows.iter()
                .map(|(_, at)| {
                    at.map(|at| {
                        chrono::DateTime::from_timestamp(START_SECS + at, 0)
                            .expect("in range")
                            .to_rfc3339()
                    })
                })
                .collect::<Vec<_>>(),
        )) as ArrayRef,
        // The wall clock of the UTC instant.
        DataType::Timestamp(unit, None) => {
            let zoned =
                arrow::compute::cast(&micros, &DataType::Timestamp(TimeUnit::Microsecond, None))
                    .expect("drop the zone");
            arrow::compute::cast(&zoned, &DataType::Timestamp(*unit, None)).expect("unit")
        }
        other => arrow::compute::cast(&micros, other).expect("time type"),
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            time,
        ],
    )
    .expect("batch")
}

/// One retention check with cutoff `START_SECS + cutoff` and `nanos` nanoseconds,
/// with the filter the runtime's check builds and simplifies. Returns the
/// reported count.
///
/// A runtime check's cutoff is the clock, so it is off the unit of a coarser
/// column, and simplifying floors it to that unit: a row in the unit the cutoff
/// falls in waits for a later check. Tests with `nanos` keep every row outside
/// that unit, so the rows that expire are the same at either precision.
async fn retain(table: &CayenneTableProvider, schema: &SchemaRef, cutoff: i64, nanos: i64) -> u64 {
    let format = data_type_to_timestamp_format(schema.field(1).data_type(), None).expect("format");
    let nanos = u128::try_from((START_SECS + cutoff) * 1_000_000_000 + nanos).expect("after 1970");
    let filter = util::expr::simplify_expr(
        TimestampFilterConvert::new("timestamp".to_string(), format, None, None)
            .convert(nanos, Operator::Lt),
        schema,
    )
    .expect("simplify");
    let ctx = SessionContext::new();
    let plan = table
        .delete_from(&ctx.state(), vec![filter])
        .await
        .expect("retention plan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("retention")
        .iter()
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("count")
                .value(0)
        })
        .sum()
}

async fn files(table: &CayenneTableProvider) -> BTreeSet<String> {
    table
        .catalog()
        .get_snapshot_files(&table.metadata().table_id, &table.current_snapshot_id())
        .await
        .expect("manifest")
        .into_iter()
        .map(|file| file_name(&file.file_path))
        .collect()
}

fn file_name(path: &str) -> String {
    path.rsplit('/').next().unwrap_or_default().to_string()
}

/// How many positions the table's deletion vectors delete, by data file.
async fn vectors(table: &CayenneTableProvider) -> BTreeMap<String, i64> {
    let mut deleted = BTreeMap::new();
    for file in table
        .catalog()
        .get_table_delete_files(&table.metadata().table_id)
        .await
        .expect("delete files")
    {
        let source = file.source_data_file_path.expect("a position vector");
        *deleted.entry(file_name(&source)).or_default() += file.delete_count;
    }
    deleted
}

fn ids_in(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The table's ids, checked against its `count(*)`.
async fn ids(ctx: &SessionContext) -> Vec<i64> {
    let run = async |sql: String| {
        ctx.sql(&sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query")
    };
    let ids = ids_in(&run(format!("SELECT id FROM {TABLE}")).await);
    let counted = ids_in(&run(format!("SELECT count(*) FROM {TABLE}")).await);
    assert_eq!(
        counted,
        vec![i64::try_from(ids.len()).expect("fits")],
        "count(*)"
    );
    ids
}

/// The ids of `rows` SQL's `timestamp < cutoff` does not delete: a NULL time is
/// not before any cutoff.
fn survivors(rows: &[Row], cutoff: i64) -> Vec<i64> {
    let mut ids: Vec<i64> = rows
        .iter()
        .filter(|(_, at)| at.is_none_or(|at| at >= cutoff))
        .map(|(id, _)| *id)
        .collect();
    ids.sort_unstable();
    ids
}

/// 100 rows, 36 seconds apart, over hour `hour`, with ids from `hour * 1_000 + first`.
fn hour_rows(hour: i64, first: i64) -> Vec<Row> {
    (0..100)
        .map(|n| (hour * 1_000 + first + n, Some(hour * HOUR + n * 36)))
        .collect()
}

/// `$body(location)` as one test per store.
macro_rules! on_each_store {
    ($($name:ident => $body:path;)*) => {
        $(mod $name {
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn in_memory() {
                Box::pin($body(super::Location::Memory)).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn on_local_disk() {
                Box::pin($body(super::Location::LocalDisk)).await;
            }
        })*
    };
}

on_each_store! {
    retention_drops_expired_files_unread => super::drops_expired_files_unread;
    retention_keeps_null_times => super::keeps_null_times;
    retention_cutoff_is_exclusive => super::cutoff_is_exclusive;
    retention_deletes_exactly_the_expired_rows_of_each_time_type => super::each_time_type;
    retention_keeps_a_staged_append => super::keeps_a_staged_append;
    retention_races_appends => super::races_appends;
    retention_leaves_an_earlier_scan_and_a_replica_exact => super::earlier_scan_and_replica;
}

/// Hourly files: two expired hours, one of which already lost rows to an earlier
/// delete, the hour the cutoff falls in, and a live hour. The expired files
/// leave with no vector and no read; the boundary files lose exactly their
/// expired rows; the count is the live rows removed.
async fn drops_expired_files_unread(location: Location) {
    let h = Harness::new(location, utc_micros(), true).await;
    let mut rows = Vec::new();
    let mut expired = BTreeSet::new();
    let mut boundary = BTreeSet::new();
    let mut live = BTreeSet::new();
    for first in [0, 500] {
        for hour in 0..4 {
            let written = hour_rows(hour, first);
            let added = h.insert(&written).await;
            assert_eq!(added.len(), 1, "one file per hour and write");
            rows.extend(written);
            match hour {
                0 | 1 => expired.extend(added),
                2 => boundary.extend(added),
                _ => live.extend(added),
            }
        }
    }
    // Ten rows of the first expired file are already deleted.
    h.ctx
        .sql(&format!("DELETE FROM {TABLE} WHERE id < 10"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("delete");
    rows.retain(|(id, _)| *id >= 10);
    assert_eq!(
        vectors(&h.table).await.values().sum::<i64>(),
        10,
        "precondition: an expired file has a vector"
    );

    let cutoff = 2 * HOUR + 1_800;
    let expected = survivors(&rows, cutoff);
    let from = h.requests.log().len();
    let deleted = h.retain(cutoff).await;
    let expired_reads = h.reads_of(&expired, from);
    assert_ne!(
        h.reads_of(&boundary, from),
        0,
        "the log sees the delete's reads of the files it does read"
    );
    assert_eq!(expired_reads, 0, "reads of the expired files");
    assert_eq!(h.reads_of(&live, from), 0, "reads of the live files");
    assert_eq!(
        usize::try_from(deleted).expect("fits"),
        rows.len() - expected.len(),
        "the live rows removed, not the ten deleted before"
    );
    assert_eq!(
        files(&h.table).await,
        boundary.union(&live).cloned().collect(),
        "the expired files left the snapshot"
    );
    assert_eq!(
        vectors(&h.table).await,
        boundary.iter().map(|file| (file.clone(), 50)).collect(),
        "only the boundary files have vectors"
    );
    assert_eq!(ids(&h.ctx).await, expected);
    assert_eq!(h.retain(cutoff).await, 0, "nothing is left to expire");
    assert_eq!(h.reopened_rows().await, expected, "after a reopen");

    // The dropped files leave the store through the retired-file sweep only.
    common::reclaim_delayed_deletes(&h.fixture, &h.table).await;
    assert_eq!(ids(&h.ctx).await, expected, "after the sweep");
    let stored = h.requests.log();
    for file in &expired {
        assert_eq!(
            stored
                .iter()
                .filter(|r| r.op == Op::Delete && r.path.filename() == Some(file))
                .count(),
            1,
            "the sweep deleted {file}"
        );
    }
}

/// A file whose every non-NULL time has expired and that holds NULL times is
/// read, and keeps exactly the NULL rows.
async fn keeps_null_times(location: Location) {
    let h = Harness::new(location, utc_micros(), false).await;
    let mut mixed = hour_rows(0, 0);
    mixed[7].1 = None;
    mixed[99].1 = None;
    let all_null: Vec<Row> = (5_000..5_010).map(|id| (id, None)).collect();
    let expired = hour_rows(1, 0);
    let mixed_files = h.insert(&mixed).await;
    let null_files = h.insert(&all_null).await;
    let expired_files = h.insert(&expired).await;

    let from = h.requests.log().len();
    assert_eq!(h.retain(10 * HOUR).await, 198, "98 beside NULLs, and 100");
    assert_eq!(h.reads_of(&expired_files, from), 0, "the file with no NULL");
    assert_ne!(h.reads_of(&mixed_files, from), 0, "the file with NULLs");
    assert_eq!(
        files(&h.table).await,
        mixed_files.union(&null_files).cloned().collect(),
        "files that hold a NULL time stay"
    );
    let rows: Vec<Row> = [mixed, all_null, expired].concat();
    let expected = survivors(&rows, 10 * HOUR);
    assert_eq!(expected.len(), 12, "the oracle keeps the NULL rows");
    assert_eq!(ids(&h.ctx).await, expected);
    assert_eq!(h.reopened_rows().await, expected, "after a reopen");
}

/// A file whose latest row is exactly at the cutoff keeps that row; one whose
/// latest row is a second before it is dropped unread.
async fn cutoff_is_exclusive(location: Location) {
    let h = Harness::new(location, utc_micros(), false).await;
    let at: Vec<Row> = (0..=100).map(|n| (n, Some(n))).collect();
    let before: Vec<Row> = (0..100).map(|n| (1_000 + n, Some(n))).collect();
    let at_files = h.insert(&at).await;
    let before_files = h.insert(&before).await;
    let from = h.requests.log().len();
    assert_eq!(h.retain(100).await, 200);
    assert_eq!(h.reads_of(&before_files, from), 0);
    assert_eq!(files(&h.table).await, at_files);
    assert_eq!(ids(&h.ctx).await, vec![100]);

    // Between two rows, and off the column's microseconds.
    let expired_files = h.insert(&before).await;
    let from = h.requests.log().len();
    assert_eq!(
        retain(&h.table, &h.schema, 99, 500_000_123).await,
        100,
        "a cutoff off the column's unit"
    );
    assert_eq!(h.reads_of(&expired_files, from), 0);
    assert_eq!(ids(&h.ctx).await, vec![100]);
}

/// Every supported time type deletes exactly the rows the oracle selects, with
/// an expired file, a boundary file and a live file. Where the check compares
/// the column itself with a value of its type, the expired file is not read;
/// where it compares a cast of the column, the file is read and still dropped.
async fn each_time_type(location: Location) {
    let zoned = |unit, zone: &str| DataType::Timestamp(unit, Some(zone.into()));
    let mut read = BTreeSet::new();
    for time in [
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Millisecond, None),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        zoned(TimeUnit::Second, "UTC"),
        zoned(TimeUnit::Microsecond, "+00:00"),
        zoned(TimeUnit::Nanosecond, "UTC"),
        zoned(TimeUnit::Millisecond, "+09:00"),
        zoned(TimeUnit::Microsecond, "America/New_York"),
        DataType::Date32,
        DataType::Utf8,
    ] {
        let name = time.to_string();
        // A date holds whole days, so its rows are days apart.
        let step = if time == DataType::Date32 {
            24 * HOUR
        } else {
            60
        };
        let rows =
            |first: i64| -> Vec<Row> { (first..first + 10).map(|n| (n, Some(n * step))).collect() };
        // At a row's own time, which that row outlives, and half a second and
        // some nanoseconds before it.
        for (cutoff, nanos) in [(15 * step, 0), (15 * step - 1, 500_000_123)] {
            let h = Harness::new(location, time.clone(), false).await;
            let expired_files = h.insert(&rows(0)).await;
            let boundary_files = h.insert(&rows(10)).await;
            let live_files = h.insert(&rows(20)).await;
            let from = h.requests.log().len();
            let deleted = retain(&h.table, &h.schema, cutoff, nanos).await;
            assert_eq!(deleted, 15, "{name}: count");
            if h.reads_of(&expired_files, from) != 0 {
                read.insert((name.clone(), nanos));
            }
            assert_eq!(
                files(&h.table).await,
                boundary_files.union(&live_files).cloned().collect(),
                "{name}: files"
            );
            let expected: Vec<i64> = (15..30).collect();
            assert_eq!(ids(&h.ctx).await, expected, "{name}: rows");
        }
    }
    assert_eq!(
        read,
        ["Date32", "Utf8"]
            .into_iter()
            .flat_map(|name| [(name.to_string(), 0), (name.to_string(), 500_000_123)])
            .collect(),
        "types whose expired files are read"
    );
}

/// An append whose files are uploaded before a retention check, and committed
/// after it, lands whole beside what the check kept: the check neither drops nor
/// counts rows that no commit has added yet, expired ones included. The next
/// check drops those.
async fn keeps_a_staged_append(location: Location) {
    let h = Harness::new(location, utc_micros(), true).await;
    let cutoff = 2 * HOUR + 1_800;
    let stored = [hour_rows(0, 0), hour_rows(2, 0)].concat();
    h.insert(&stored).await;

    let staged = [hour_rows(1, 0), hour_rows(3, 0)].concat();
    let batch = h.batch(&staged);
    let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
        batch.schema(),
        futures::stream::iter([Ok(batch)]),
    );
    let id = StagedBatchId {
        slice: "logs".to_string(),
        number: 1,
    };
    let append = h
        .table
        .stage_append_files(Box::pin(stream), id)
        .await
        .expect("stage");

    assert_eq!(h.retain(cutoff).await, 150);
    let kept = survivors(&stored, cutoff);
    assert_eq!(ids(&h.ctx).await, kept, "the staged rows are not visible");
    assert_eq!(
        h.table.commit_staged_files(append).await.expect("commit"),
        StagedCommit::Committed { rows: 200 }
    );
    let mut landed: Vec<i64> = staged.iter().map(|(id, _)| *id).chain(kept).collect();
    landed.sort_unstable();
    assert_eq!(ids(&h.ctx).await, landed, "every staged row landed");

    assert_eq!(h.retain(cutoff).await, 100, "the staged hour that expired");
    let expected = survivors(&[stored, staged].concat(), cutoff);
    assert_eq!(ids(&h.ctx).await, expected);
    assert_eq!(h.reopened_rows().await, expected, "after a reopen");
}

/// Appends of live rows, and of already expired ones, run while retention checks
/// repeat. No live row is lost, and a last check leaves no expired one.
async fn races_appends(location: Location) {
    let h = Harness::new(location, utc_micros(), true).await;
    let cutoff = 2 * HOUR;
    let writes: Vec<Vec<Row>> = (0..24)
        .map(|n| hour_rows(n % 4, 10_000 * (n + 1)))
        .collect();
    let appends = writes.chunks(8).map(|chunk| {
        let table = Arc::clone(&h.table);
        let batches: Vec<_> = chunk.iter().map(|rows| h.batch(rows)).collect();
        tokio::spawn(async move {
            for batch in batches {
                common::insert_batch(&table, batch).await.expect("append");
            }
        })
    });
    let tasks: Vec<_> = appends.collect();
    let appended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let checks = {
        let (table, schema) = (Arc::clone(&h.table), Arc::clone(&h.schema));
        let appended = Arc::clone(&appended);
        tokio::spawn(async move {
            let mut deleted = 0;
            while !appended.load(std::sync::atomic::Ordering::Acquire) {
                deleted += retain(&table, &schema, cutoff, 0).await;
            }
            deleted
        })
    };
    for task in tasks {
        task.await.expect("join");
    }
    appended.store(true, std::sync::atomic::Ordering::Release);
    let mut deleted = checks.await.expect("join");
    assert_ne!(deleted, 0, "checks expired rows while appends ran");
    deleted += h.retain(cutoff).await;
    let rows = writes.concat();
    let expected = survivors(&rows, cutoff);
    assert_eq!(
        usize::try_from(deleted).expect("fits"),
        rows.len() - expected.len(),
        "each expired row is counted once"
    );
    assert_eq!(ids(&h.ctx).await, expected);
    assert_eq!(h.reopened_rows().await, expected, "after a reopen");
}

/// A scan planned before a check, on the writer and on a second instance that
/// follows it, reads every row it was planned over; a query either starts
/// afterwards reads exactly the survivors.
async fn earlier_scan_and_replica(location: Location) {
    let h = Harness::new(location, utc_micros(), true).await;
    let rows: Vec<Row> = (0..4).flat_map(|hour| hour_rows(hour, 0)).collect();
    h.insert(&rows).await;
    let every_id = survivors(&rows, i64::MIN);

    let replica_catalog = h.fixture.object_native_replica().await.expect("replica");
    let replica_ctx = h.open(replica_catalog as Arc<dyn MetadataCatalog>).await;
    assert_eq!(ids(&replica_ctx).await, every_id, "the replica before");

    let mut planned = Vec::new();
    for ctx in [&h.ctx, &replica_ctx] {
        planned.push(
            ctx.sql(&format!("SELECT id FROM {TABLE}"))
                .await
                .expect("plan")
                .create_physical_plan()
                .await
                .expect("physical plan"),
        );
    }
    let cutoff = 2 * HOUR + 1_800;
    assert_eq!(h.retain(cutoff).await, 250);
    let expected = survivors(&rows, cutoff);
    for (plan, ctx) in planned.into_iter().zip([&h.ctx, &replica_ctx]) {
        assert_eq!(
            ids_in(
                &datafusion::physical_plan::collect(plan, ctx.task_ctx())
                    .await
                    .expect("the earlier scan")
            ),
            every_id,
            "a scan planned before the check"
        );
    }
    assert_eq!(ids(&h.ctx).await, expected, "the writer after");
    assert_eq!(ids(&replica_ctx).await, expected, "the replica after");
}
