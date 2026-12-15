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

//! The predicate cache answers a repeated expensive filter conjunct from the
//! row positions it remembered per data file, and must return exactly what
//! evaluating the filter returns.
//!
//! Every query here runs three times against Cayenne (the first use, the use
//! that admits and fills, the use that hits) and each answer is compared, rows
//! and order, with the same SQL over a plain `DataFusion` `MemTable` holding the
//! same rows: an oracle that shares neither the Vortex scan nor the cache. The
//! table's cache counters prove the cache was actually used, so a test cannot
//! pass by falling back to an ordinary scan.

use crate::common;

use std::fmt::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::pretty::pretty_format_batches;
use cayenne::predicate_cache::PredicateCacheCounters;
use cayenne::{
    CayenneCatalog, CayenneTableProvider, MetadataCatalog, metadata::CreateTableOptions,
};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{Expr, SessionConfig, SessionContext, col, lit};
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tempfile::TempDir;
use tokio::sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("sev", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("attrs", DataType::Utf8, true),
    ]))
}

/// The body of row `id`: NULL, a timeout in either case, or an ordinary line.
fn body(id: i64) -> Option<String> {
    if id % 7 == 0 {
        None
    } else if id % 5 == 0 {
        Some(format!("request timeout after {id}ms"))
    } else if id % 11 == 0 {
        Some(format!("TimeOut on retry {id}"))
    } else if id % 13 == 0 {
        Some(format!("time-out {id}"))
    } else {
        Some(format!("ok {id} done"))
    }
}

/// Rows `ids`, deterministic in the id.
fn rows(ids: std::ops::Range<i64>) -> TestResult<RecordBatch> {
    let ids: Vec<i64> = ids.collect();
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter().map(|id| body(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| ["INFO", "WARN", "ERROR"][usize::try_from(id % 3).unwrap_or(0)])
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| (id % 4 != 0).then(|| format!(r#"{{"k":"v{}"}}"#, id % 3)))
                    .collect::<Vec<_>>(),
            )),
        ],
    )?)
}

fn session() -> TestResult<SessionContext> {
    let mut state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features()
        .build();
    datafusion_functions_json::register_all(&mut state)?;
    Ok(SessionContext::new_with_state(state))
}

/// A Cayenne table whose every insert lands in a Vortex file of its own, next
/// to an oracle holding the same rows.
struct Fixture {
    _data: TempDir,
    _metadata: TempDir,
    data_path: std::path::PathBuf,
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
    oracle_rows: Vec<RecordBatch>,
}

impl Fixture {
    async fn new(name: &str) -> TestResult<Self> {
        Self::with_store(name, None).await
    }

    /// A fixture whose local files are read and written through `store`.
    async fn with_store(name: &str, store: Option<Arc<dyn ObjectStore>>) -> TestResult<Self> {
        let data = TempDir::new()?;
        let metadata = TempDir::new()?;
        let catalog = Arc::new(CayenneCatalog::new(format!(
            "sqlite://{}/test.db",
            metadata.path().display()
        ))?);
        catalog.init().await?;
        let ctx = session()?;
        if let Some(store) = store {
            ctx.runtime_env()
                .register_object_store(&url::Url::parse("file:///")?, store);
        }
        let table = Arc::new(
            CayenneTableProvider::create_table(
                catalog,
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: data.path().to_string_lossy().to_string(),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig {
                        // Every insert writes a Vortex file: the cache serves files.
                        inline_max_rows: 0,
                        compaction_background_interval_ms: 0,
                        ..cayenne::metadata::VortexConfig::default()
                    },
                },
                ctx.runtime_env(),
            )
            .await?,
        );
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
        Ok(Self {
            data_path: data.path().to_path_buf(),
            _data: data,
            _metadata: metadata,
            table,
            ctx,
            oracle_rows: Vec::new(),
        })
    }

    async fn insert(&mut self, batch: RecordBatch) -> TestResult {
        common::insert_batch(self.table.as_ref(), batch.clone()).await?;
        self.oracle_rows.push(batch);
        Ok(())
    }

    /// Deletes the rows `predicate` is TRUE for, from the table and the oracle;
    /// `sql` is the same predicate in SQL.
    async fn delete(&mut self, predicate: Expr, sql: &str) -> TestResult {
        let plan = self
            .table
            .delete_from(&self.ctx.state(), vec![predicate])
            .await?;
        datafusion::physical_plan::collect(plan, self.ctx.task_ctx()).await?;
        let predicate = sql;
        let oracle = self.oracle()?;
        self.oracle_rows = oracle
            .sql(&format!("SELECT * FROM t WHERE ({predicate}) IS NOT TRUE"))
            .await?
            .collect()
            .await?;
        Ok(())
    }

    fn oracle(&self) -> TestResult<SessionContext> {
        let ctx = session()?;
        let table = MemTable::try_new(schema(), vec![self.oracle_rows.clone()])?;
        ctx.register_table("t", Arc::new(table))?;
        Ok(ctx)
    }

    async fn cayenne(&self, sql: &str) -> TestResult<String> {
        let batches = self.ctx.sql(sql).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    async fn expected(&self, sql: &str) -> TestResult<String> {
        let batches = self.oracle()?.sql(sql).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    /// Runs `sql` against Cayenne and requires the oracle's exact answer, which
    /// must not be empty: two empty answers compare nothing.
    async fn check(&self, sql: &str) -> TestResult<String> {
        let expected = self.expected(sql).await?;
        assert!(
            expected.lines().count() > 4,
            "the oracle's answer to {sql} must not be empty"
        );
        let actual = self.cayenne(sql).await?;
        assert_eq!(actual, expected, "{sql}");
        Ok(actual)
    }

    fn counters(&self) -> PredicateCacheCounters {
        self.table.predicate_cache_counters()
    }

    async fn vortex_files(&self) -> TestResult<usize> {
        Ok(vortex_file_names(&self.data_path).await?.len())
    }
}

/// The names of the Vortex files under `dir`.
async fn vortex_file_names(dir: &Path) -> TestResult<std::collections::BTreeSet<String>> {
    let mut names = std::collections::BTreeSet::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex") {
                names.insert(entry.file_name().to_string_lossy().into_owned());
            }
        }
    }
    Ok(names)
}

/// The local file system, except that the first read of an armed file name
/// waits, after announcing it, until released.
#[derive(Debug)]
struct PausedReadStore {
    inner: object_store::local::LocalFileSystem,
    armed: Mutex<Option<String>>,
    paused: Notify,
    release: Notify,
}

impl PausedReadStore {
    fn new() -> Self {
        Self {
            inner: object_store::local::LocalFileSystem::new(),
            armed: Mutex::new(None),
            paused: Notify::new(),
            release: Notify::new(),
        }
    }

    fn arm(&self, name: &str) {
        *self.armed.lock().expect("armed lock") = Some(name.to_string());
    }
}

impl std::fmt::Display for PausedReadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PausedReadStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PausedReadStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let pause = {
            let mut armed = self.armed.lock().expect("armed lock");
            let hit = armed
                .as_deref()
                .is_some_and(|name| location.filename() == Some(name));
            if hit {
                *armed = None;
            }
            hit
        };
        if pause {
            self.paused.notify_one();
            self.release.notified().await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Waits up to five seconds for the table to hold no unfinished fill, and
/// returns how many it holds.
async fn settled_pending_fills(table: &CayenneTableProvider) -> usize {
    for _ in 0..50 {
        if table.predicate_cache_pending_fills() == 0 {
            return 0;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    table.predicate_cache_pending_fills()
}

/// Sweeps the table's retired files until the file `name` is deleted, for up
/// to thirty seconds, and returns whether it was: a retired directory is
/// deleted only once its grace has passed.
async fn swept(fixture: &Fixture, name: &str) -> TestResult<bool> {
    for _ in 0..150 {
        fixture.table.sweep_retired_files_now().await;
        if !vortex_file_names(&fixture.data_path).await?.contains(name) {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Ok(false)
}

const LIKE: &str = "SELECT id, body FROM t WHERE body LIKE '%timeout%' ORDER BY id";
const NOT_LIKE: &str = "SELECT id, body FROM t WHERE body NOT LIKE '%timeout%' ORDER BY id";

/// A cacheable conjunct is evaluated on its first use, admitted and filled on
/// its second, and answered from the cache from then on; every answer is the
/// oracle's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_like_is_filled_once_then_answered_from_the_cache() -> TestResult {
    let mut fixture = Fixture::new("pc_like").await?;
    for part in 0..3 {
        fixture
            .insert(rows(part * 2_000..(part + 1) * 2_000)?)
            .await?;
    }
    let files = fixture.vortex_files().await?;
    assert_eq!(files, 3, "precondition: one data file per insert");

    let before = fixture.counters();
    fixture.check(LIKE).await?;
    let first = fixture.counters();
    assert_eq!(first.scans_observed, before.scans_observed + 1);
    assert_eq!(
        (first.conjuncts_admitted, first.fills, first.files_decided),
        (
            before.conjuncts_admitted,
            before.fills,
            before.files_decided
        ),
        "a first use admits nothing and evaluates nothing extra"
    );

    fixture.check(LIKE).await?;
    let second = fixture.counters();
    assert_eq!(second.conjuncts_admitted, first.conjuncts_admitted + 1);
    assert_eq!(second.fills, first.fills + 3, "each file is evaluated once");
    assert_eq!(second.inserts, first.inserts + 3);
    assert_eq!(second.files_decided, first.files_decided + 3);
    assert_eq!(second.hits, first.hits);

    fixture.check(LIKE).await?;
    let third = fixture.counters();
    assert_eq!(third.fills, second.fills, "nothing is evaluated again");
    assert_eq!(
        third.hits,
        second.hits + 3,
        "every file is answered from the cache"
    );
    assert_eq!(third.files_decided, second.files_decided + 3);
    assert_eq!(third.resident_entries, 3);
    Ok(())
}

/// Each shape the cache admits, combined with other conjuncts, and the shapes
/// it must leave alone, all return the oracle's rows on every run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cached_and_uncached_predicates_return_the_oracle_rows() -> TestResult {
    let mut fixture = Fixture::new("pc_shapes").await?;
    for part in 0..3 {
        fixture
            .insert(rows(part * 1_500..(part + 1) * 1_500)?)
            .await?;
    }
    // Cached: a conjunct of the scan's predicate with a leading or inner wildcard.
    let cached = [
        "SELECT id FROM t WHERE body ILIKE '%TIMEOUT%' AND ts > 1000 ORDER BY id",
        // NULL bodies are neither LIKE nor NOT LIKE anything.
        "SELECT id, body FROM t WHERE body NOT LIKE '%timeout%' ORDER BY id",
        "SELECT id FROM t WHERE body LIKE '%time_out%' AND sev = 'WARN' ORDER BY id",
        "SELECT count(*) AS n FROM t WHERE body LIKE '%timeout%' AND ts > 10",
        "SELECT sev, count(*) AS n FROM t WHERE body LIKE '%timeout%' GROUP BY sev ORDER BY sev",
        "SELECT id FROM t WHERE body LIKE '%timeout%' AND body LIKE '%after 1%' ORDER BY id",
    ];
    for sql in cached {
        let before = fixture.counters();
        for _ in 0..3 {
            fixture.check(sql).await?;
        }
        let after = fixture.counters();
        assert!(
            after.files_decided >= before.files_decided + 3 && after.hits > before.hits,
            "{sql} must be answered from the cache: {before:?} -> {after:?}"
        );
    }

    // Not cached: a LIKE inside an OR is not a conjunct of the scan's
    // predicate, a prefix LIKE is cheap, and a regular expression or a
    // `json_get_str` comparison is evaluated above the scan.
    let uncached = [
        "SELECT id FROM t WHERE (body LIKE '%timeout%' OR sev = 'ERROR') AND ts < 4000 ORDER BY id",
        "SELECT id FROM t WHERE body LIKE 'request%' ORDER BY id",
        "SELECT id FROM t WHERE body ~ 'time.?out' ORDER BY id",
        "SELECT id FROM t WHERE json_get_str(attrs, 'k') = 'v1' AND body LIKE 'ok%' ORDER BY id",
    ];
    for sql in uncached {
        let before = fixture.counters();
        for _ in 0..3 {
            fixture.check(sql).await?;
        }
        let after = fixture.counters();
        assert_eq!(
            (after.files_decided, after.fills),
            (before.files_decided, before.fills),
            "{sql} must not be answered from the cache"
        );
    }

    // A LIMIT over a cached conjunct returns that many rows the oracle has.
    let limited = "SELECT id FROM t WHERE body LIKE '%timeout%' LIMIT 7";
    let all = fixture.expected(LIKE).await?;
    for _ in 0..3 {
        let batches = fixture.ctx.sql(limited).await?.collect().await?;
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|ids| ids.values().to_vec())
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(ids.len(), 7, "{limited}: {ids:?}");
        for id in ids {
            assert!(
                all.contains(&format!("| {id} ")),
                "{limited} returned {id}, which does not match"
            );
        }
    }
    Ok(())
}

/// A file open takes the conjuncts the cache already answers first, whatever
/// their order in the query, and fills no other conjunct of a file they leave
/// no row of: that file is not read at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conjunct_is_not_filled_where_the_cached_ones_leave_no_row() -> TestResult {
    let mut fixture = Fixture::new("pc_empty").await?;
    for part in 0..3 {
        fixture
            .insert(rows(part * 10_000..(part + 1) * 10_000)?)
            .await?;
    }
    assert_eq!(
        fixture.vortex_files().await?,
        3,
        "precondition: one data file per insert"
    );
    // Five-digit ids from 20000 are all in the third file.
    let third = "SELECT id FROM t WHERE body LIKE '%on retry 2____' ORDER BY id";
    for _ in 0..2 {
        fixture.check(third).await?;
    }
    let cached = fixture.counters();
    assert_eq!(
        cached.resident_entries, 3,
        "precondition: the conjunct is cached for every file"
    );

    // The conjunct that is not cached comes first.
    let both =
        "SELECT id FROM t WHERE body LIKE '%TimeOut%' AND body LIKE '%on retry 2____' ORDER BY id";
    for _ in 0..3 {
        fixture.check(both).await?;
    }
    let after = fixture.counters();
    assert_eq!(
        (after.fills, after.fills_skipped_empty),
        (cached.fills + 1, cached.fills_skipped_empty + 4),
        "once admitted, the conjunct is filled for the third file only, on both runs"
    );
    assert_eq!(
        after.files_decided,
        cached.files_decided + 9,
        "every run answers the cached conjunct of every file"
    );
    Ok(())
}

/// A row deleted after its file's positions were cached is still excluded:
/// the deletion vector is intersected with the cached selection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_deleted_after_the_positions_were_cached_stay_excluded() -> TestResult {
    let mut fixture = Fixture::new("pc_delete").await?;
    fixture.insert(rows(0..3_000)?).await?;
    fixture.insert(rows(3_000..6_000)?).await?;
    for _ in 0..3 {
        fixture.check(LIKE).await?;
    }
    let cached = fixture.counters();
    assert_eq!(
        cached.resident_entries, 2,
        "precondition: both files cached"
    );

    // Removes every tenth timeout row, among others.
    fixture
        .delete((col("id") % lit(10_i64)).eq(lit(0_i64)), "id % 10 = 0")
        .await?;
    let answer = fixture.check(LIKE).await?;
    assert!(
        !answer.contains("| 10 "),
        "a deleted row came back: {answer}"
    );
    let after = fixture.counters();
    assert_eq!(
        after.hits,
        cached.hits + 2,
        "the files the delete left in place are still answered from the cache"
    );
    Ok(())
}

/// Files written after a conjunct was admitted, by an insert or by compaction,
/// are evaluated as they are written, so their first scan already finds them
/// answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_and_compacted_files_are_filled_as_written() -> TestResult {
    let mut fixture = Fixture::new("pc_lifecycle").await?;
    fixture.insert(rows(0..2_000)?).await?;
    fixture.insert(rows(2_000..4_000)?).await?;
    // `NOT LIKE` over the NULL bodies is NULL, so those rows must stay out of
    // the positions a write records, as out of those a scan records.
    for _ in 0..2 {
        fixture.check(LIKE).await?;
        fixture.check(NOT_LIKE).await?;
    }
    let admitted = fixture.counters();
    assert_eq!(
        admitted.fills, 4,
        "precondition: the admitting scans filled both files"
    );

    fixture.insert(rows(4_000..6_000)?).await?;
    let written = fixture.counters();
    assert_eq!(
        written.write_fills,
        admitted.write_fills + 2,
        "the insert evaluates both admitted conjuncts on the rows it writes"
    );
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let grown = fixture.counters();
    assert_eq!(
        grown.fills, admitted.fills,
        "no file is evaluated by the scan"
    );
    assert_eq!(
        grown.hits,
        admitted.hits + 6,
        "all three files are answered, twice"
    );

    assert!(
        fixture.table.force_full_compaction().await?,
        "precondition: compaction rewrites the files"
    );
    let compacted_writes = fixture.counters().write_fills - grown.write_fills;
    assert!(
        compacted_writes > 0 && compacted_writes % 2 == 0,
        "compaction evaluates both conjuncts on every file it writes: {compacted_writes}"
    );
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let compacted = fixture.counters();
    assert_eq!(
        compacted.fills, grown.fills,
        "no file is evaluated by the scan"
    );
    assert_eq!(compacted.hits, grown.hits + compacted_writes);

    fixture.check(LIKE).await?;
    Ok(())
}

/// A differential check of the two ways an entry is filled: the positions a
/// write records for its files must be exactly those a scan computes over the
/// same files, for a `LIKE` and for a `NOT LIKE` over NULL bodies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_filled_positions_equal_scan_filled_positions() -> TestResult {
    let mut fixture = Fixture::new("pc_write_vs_scan").await?;
    fixture.insert(rows(0..2_000)?).await?;
    for _ in 0..2 {
        fixture.check(LIKE).await?;
        fixture.check(NOT_LIKE).await?;
    }
    let admitted = fixture.counters();
    fixture.insert(rows(2_000..5_000)?).await?;
    fixture.insert(rows(5_000..9_000)?).await?;
    let written = fixture.counters();
    assert_eq!(
        written.write_fills,
        admitted.write_fills + 4,
        "precondition: two writes, two admitted conjuncts each"
    );
    let by_write = fixture.table.predicate_cache_entries();
    assert_eq!(
        by_write.len(),
        6,
        "precondition: three files, two conjuncts each"
    );

    fixture.table.drop_predicate_cache_entries();
    fixture.check(LIKE).await?;
    fixture.check(NOT_LIKE).await?;
    let rescanned = fixture.counters();
    assert_eq!(
        rescanned.fills,
        written.fills + 6,
        "every entry is filled again by a scan"
    );
    let by_scan = fixture.table.predicate_cache_entries();
    assert_eq!(
        by_write, by_scan,
        "write-filled and scan-filled positions differ"
    );
    assert!(
        by_scan
            .iter()
            .all(|(_, _, _, positions)| !positions.is_empty()),
        "every file holds rows of both answers"
    );
    Ok(())
}

/// A file large enough to be read as several byte-range splits: each split
/// selects its own rows from the one whole-file evaluation, whose positions
/// count from the file's first row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_split_of_a_file_reads_its_own_cached_rows() -> TestResult {
    let mut fixture = Fixture::new("pc_splits").await?;
    // High-entropy bodies, so the one file is well over the size below which a
    // scan keeps a file in one piece.
    let ids: Vec<i64> = (0..400_000).collect();
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let bodies: Vec<Option<String>> = ids
        .iter()
        .map(|id| {
            let mut text = String::with_capacity(80);
            for _ in 0..4 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                write!(text, "{state:016x}").expect("writing to a String cannot fail");
            }
            match id % 9 {
                0 => None,
                4 => Some(format!("{text} timeout")),
                _ => Some(text),
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(vec!["INFO"; ids.len()])),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(vec![None::<&str>; ids.len()])),
        ],
    )?;
    fixture.insert(batch).await?;
    let files = u64::try_from(fixture.vortex_files().await?)?;

    let sql = "SELECT id FROM t WHERE body LIKE '%timeout%' AND id % 2 = 0 ORDER BY id";
    let plan = fixture.ctx.sql(sql).await?.create_physical_plan().await?;
    let rendered = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        rendered.contains(".vortex:"),
        "precondition: the file is read as byte-range splits:\n{rendered}"
    );

    let before = fixture.counters();
    for _ in 0..3 {
        fixture.check(sql).await?;
    }
    let after = fixture.counters();
    assert_eq!(
        after.fills,
        before.fills + files,
        "one evaluation per file, shared by its splits"
    );
    assert!(
        after.hits > files && after.files_decided > 2 * files,
        "the splits are answered from the cache: {before:?} -> {after:?}"
    );
    Ok(())
}

/// A fill every query left is kept for the next query of its file, and
/// dropped once the file is retired: no query can resume it then, and the
/// table keeps no evaluation that nobody will finish or use.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_fill_is_dropped_when_its_file_is_retired() -> TestResult {
    let store = Arc::new(PausedReadStore::new());
    let mut fixture = Fixture::with_store(
        "pc_abandoned",
        Some(Arc::clone(&store) as Arc<dyn ObjectStore>),
    )
    .await?;
    fixture.insert(rows(0..2_000)?).await?;
    fixture.check(LIKE).await?;
    let old = vortex_file_names(&fixture.data_path).await?;
    fixture.insert(rows(2_000..4_000)?).await?;
    let new: Vec<String> = vortex_file_names(&fixture.data_path)
        .await?
        .difference(&old)
        .cloned()
        .collect();
    assert_eq!(new.len(), 1, "precondition: the insert wrote one file");
    // Plans over the new file without reading its `body`.
    fixture
        .check("SELECT count(*) FROM t WHERE id >= 0")
        .await?;

    // The second use admits the conjunct and fills each file; the new file's
    // fill stops at its first read.
    store.arm(&new[0]);
    let ctx = fixture.ctx.clone();
    let query = tokio::spawn(async move { ctx.sql(LIKE).await?.collect().await });
    tokio::time::timeout(Duration::from_secs(30), store.paused.notified()).await?;
    assert!(
        fixture.table.predicate_cache_pending_fills() >= 1,
        "precondition: the new file's fill is reading it"
    );
    query.abort();
    assert!(query.await.is_err_and(|error| error.is_cancelled()));
    store.release.notify_one();
    assert!(
        fixture.table.predicate_cache_pending_fills() >= 1,
        "the abandoned fill waits for the next query of its file"
    );

    assert!(
        fixture.table.force_full_compaction().await?,
        "precondition: compaction rewrites the files"
    );
    assert!(
        swept(&fixture, &new[0]).await?,
        "precondition: a sweep deletes, and so retires, the new file"
    );
    assert_eq!(
        settled_pending_fills(&fixture.table).await,
        0,
        "no fill outlives its last reader"
    );
    fixture.check(LIKE).await?;
    Ok(())
}

/// A query dropped while it waits for a file's fill leaves the fill to the
/// next query of the file, which resumes it rather than evaluating the file
/// again: a `LIMIT` that stops before a file's fill finishes loses no work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_fill_is_resumed_by_the_next_query() -> TestResult {
    let store = Arc::new(PausedReadStore::new());
    let mut fixture = Fixture::with_store(
        "pc_resumed",
        Some(Arc::clone(&store) as Arc<dyn ObjectStore>),
    )
    .await?;
    fixture.insert(rows(0..2_000)?).await?;
    fixture.check(LIKE).await?;
    let old = vortex_file_names(&fixture.data_path).await?;
    fixture.insert(rows(2_000..4_000)?).await?;
    let new: Vec<String> = vortex_file_names(&fixture.data_path)
        .await?
        .difference(&old)
        .cloned()
        .collect();
    assert_eq!(new.len(), 1, "precondition: the insert wrote one file");
    // Plans over the new file without reading its `body`.
    fixture
        .check("SELECT count(*) FROM t WHERE id >= 0")
        .await?;

    // The second use admits the conjunct and fills each file; the new file's
    // fill stops at its first read, and its only query leaves.
    let before = fixture.counters();
    store.arm(&new[0]);
    let ctx = fixture.ctx.clone();
    let query = tokio::spawn(async move { ctx.sql(LIKE).await?.collect().await });
    tokio::time::timeout(Duration::from_secs(30), store.paused.notified()).await?;
    query.abort();
    assert!(query.await.is_err_and(|error| error.is_cancelled()));
    store.release.notify_one();

    fixture.check(LIKE).await?;
    let after = fixture.counters();
    assert_eq!(
        (after.fills - before.fills, after.resident_entries),
        (2, 2),
        "each file is evaluated once over both queries"
    );
    assert_eq!(settled_pending_fills(&fixture.table).await, 0);
    Ok(())
}

/// A query that leaves a fill another query still awaits does not cancel it:
/// the other query gets its rows, and the positions are kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_survives_while_another_reader_waits() -> TestResult {
    let store = Arc::new(PausedReadStore::new());
    let mut fixture = Fixture::with_store(
        "pc_shared",
        Some(Arc::clone(&store) as Arc<dyn ObjectStore>),
    )
    .await?;
    fixture.insert(rows(0..2_000)?).await?;
    fixture.check(LIKE).await?;
    let old = vortex_file_names(&fixture.data_path).await?;
    fixture.insert(rows(2_000..4_000)?).await?;
    let new: Vec<String> = vortex_file_names(&fixture.data_path)
        .await?
        .difference(&old)
        .cloned()
        .collect();
    assert_eq!(new.len(), 1, "precondition: the insert wrote one file");
    // Plans over the new file without reading its `body`.
    fixture
        .check("SELECT count(*) FROM t WHERE id >= 0")
        .await?;

    store.arm(&new[0]);
    let spawn_like =
        |ctx: SessionContext| tokio::spawn(async move { ctx.sql(LIKE).await?.collect().await });
    let leaving = spawn_like(fixture.ctx.clone());
    tokio::time::timeout(Duration::from_secs(30), store.paused.notified()).await?;
    let leaving_waits = fixture.table.predicate_cache_fill_waiters(&new[0]);
    assert!(
        leaving_waits >= 1,
        "precondition: the new file's fill is reading it"
    );
    let staying = spawn_like(fixture.ctx.clone());
    tokio::time::timeout(Duration::from_secs(30), async {
        while fixture.table.predicate_cache_fill_waiters(&new[0]) <= leaving_waits {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    leaving.abort();
    assert!(leaving.await.is_err_and(|error| error.is_cancelled()));
    store.release.notify_one();

    let batches = tokio::time::timeout(Duration::from_secs(30), staying).await???;
    assert_eq!(
        pretty_format_batches(&batches)?.to_string(),
        fixture.expected(LIKE).await?
    );
    let settled = fixture.counters();
    fixture.check(LIKE).await?;
    assert_eq!(
        fixture.counters().fills,
        settled.fills,
        "every file's positions were kept"
    );
    Ok(())
}
