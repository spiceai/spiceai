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

//! The JSON key-column rewrite changes no answer.
//!
//! Every query runs three ways: over the Cayenne table in a session with
//! `CayenneJsonKeyRewrite`, over the same table in a session without it, and over
//! an in-memory copy of the rows the table should hold (a `MemTable`, which shares
//! no code with Cayenne's scan). The rows must agree as multisets.
//!
//! The table takes the shapes its rows can be in: Vortex files and the inline
//! corpus; files and the in-memory CDC tier, with upserts hiding older file rows;
//! and a table that gained a JSON column after files were written without it.
//! The documents include escaped, duplicate and non-ASCII keys, non-object
//! documents, malformed and truncated values, empty strings and NULLs.
//!
//! The rewrite must also fire: the status-by-path query's scan must read the two
//! key columns and not the JSON column, so a run where the rule never applied
//! cannot pass.
//!
//! Where the documents are mostly objects, the files Cayenne writes store the
//! values of their frequent keys, and a served scan reads them. Every write path
//! is covered (an overwrite, an append above the inline limit, an inline flush, a
//! compaction, a memory-tier checkpoint), files store different key sets, and a
//! table widens after its files stored keys. Each stored column is checked row by
//! row against `top_level_value` of the file's own documents, and the served scan
//! must have read stored values, so a run where no file stored any cannot pass.
//!
//! A rewrite carries the stored values of the files it reads instead of
//! computing them again: every rewrite (the small-file subset and full
//! rewrites, protected-snapshot merges, the seq-prefix bake, the fold of a
//! load's superseded copies, the moves to the cold tier and the cold merge) must
//! carry values, a rewrite of files that all store their keys must compute none,
//! and its outputs pass the same row-by-row check, over inputs that store
//! different keys, none, or keys named for other extraction rules with values no
//! document has, after upserts, deletes and a widening.

use crate::common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use cayenne::LastSmallFileCompactPath;
use cayenne::json_shred::{
    CayenneJsonKeyRewrite, JsonKeyColumn, JsonKeyColumnScan, JsonKeyScanTable, hidden_column_name,
    top_level_value,
};
use cayenne::metadata::{CdcDurability, CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog, SlotAdvancer};
use common::TestFixture;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{DefaultTableSource, MemTable, TableProvider};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_table_providers::util::column_reference::ColumnReference;
use datafusion_table_providers::util::on_conflict::OnConflict;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

test_with_backends!(json_keys_over_files_and_inline_rows);
test_with_backends!(json_keys_over_files_and_memory_tier);
test_with_backends!(json_keys_over_a_table_widened_after_its_files);
test_with_backends!(json_keys_stored_by_every_write_path);
test_with_backends!(json_key_compaction_carries_stored_values);
test_with_backends!(json_key_full_rewrite_of_mixed_files_stores_exact_values);
test_with_backends!(json_key_rewrites_of_a_keyed_table_store_exact_values);
test_with_backends!(json_key_fold_of_a_load_carries_stored_values);

/// Queries over table `{t}`, each compared across the three ways it is run.
const QUERIES: &[&str] = &[
    // The status-by-path shape: two keys of one column in one query.
    "SELECT json_get_str(attributes, 'url.path') AS p, \
            json_get_int(attributes, 'http.response.status_code') AS s, count(*) AS c \
     FROM {t} GROUP BY 1, 2",
    // Every rewritten function over one key.
    "SELECT id, json_get_str(attributes, 'url.path'), json_as_text(attributes, 'url.path'), \
            json_get_json(attributes, 'url.path'), json_get(attributes, 'url.path'), \
            json_length(attributes, 'url.path') FROM {t}",
    "SELECT id, json_get_int(attributes, 'http.response.status_code'), \
            json_get_float(attributes, 'duration'), json_get_bool(attributes, 'flag'), \
            json_get_array(attributes, 'arr'), json_length(attributes, 'arr') FROM {t}",
    // A remaining path after the key.
    "SELECT id, json_get_int(attributes, 'nested', 'a'), json_get_str(attributes, 'nested', 'b'), \
            json_get_str(attributes, 'arr', 0), json_get_json(attributes, 'nested', 'a'), \
            json_get_float(attributes, 'nested', 'a') FROM {t}",
    // Duplicate, escaped and non-ASCII keys.
    "SELECT id, json_get_str(attributes, 'dup'), json_get_json(attributes, 'dup'), \
            json_get_str(attributes, 'ké'), json_get_str(attributes, 'esc.aped') FROM {t}",
    // Integer-like keys index arrays, so they are never rewritten.
    "SELECT id, json_get_str(attributes, '0'), json_get_json(attributes, '1') FROM {t}",
    // The JSON column read beside a key.
    "SELECT id, attributes, json_get_str(attributes, 'url.path') FROM {t}",
    // Filters on another column, and on a key.
    "SELECT id, json_get_str(attributes, 'url.path') FROM {t} WHERE id % 3 = 0",
    "SELECT id, ts FROM {t} WHERE json_get_str(attributes, 'url.path') = '/api/v1/items'",
    "SELECT json_get_int(attributes, 'http.response.status_code') AS s, count(*) FROM {t} \
     WHERE json_get_str(attributes, 'url.path') LIKE '/api%' GROUP BY 1",
    // Order and limit.
    "SELECT id, json_get_str(attributes, 'url.path') FROM {t} ORDER BY id LIMIT 7",
    // A call over a key's value.
    "SELECT id, json_get_str(json_get_json(attributes, 'nested'), 'b') FROM {t}",
    // Aggregates over keys.
    "SELECT max(json_get_float(attributes, 'duration')), \
            sum(json_get_int(attributes, 'http.response.status_code')), \
            count(json_get_str(attributes, 'url.path')) FROM {t}",
    // A key some files store and others do not.
    "SELECT json_get_str(attributes, 'k8s.pod.name') AS pod, \
            json_get_float(attributes, 'duration') AS d, count(*) FROM {t} GROUP BY 1, 2",
];

/// Queries over the JSON column a widened table gained.
const WIDENED_QUERIES: &[&str] = &[
    "SELECT json_get_str(extra, 'url.path') AS p, count(*) FROM {t} GROUP BY 1",
    "SELECT id, json_get_str(extra, 'url.path'), json_get_int(attributes, 'http.response.status_code') \
     FROM {t}",
    // The files written before the table widened have no `extra`, and may store
    // key columns where a positional reading of them would put it: their
    // statistics must not describe `extra`.
    "SELECT count(*) FROM {t} WHERE extra IS NULL",
    "SELECT id FROM {t} WHERE extra IS NULL",
    "SELECT count(*) FROM {t} WHERE extra IS NOT NULL",
    "SELECT id, extra FROM {t} WHERE extra >= '{' AND extra < '{\"url.path\": \"/b'",
];

const STATUS_BY_PATH: &str = "SELECT json_get_str(attributes, 'url.path') AS p, \
     json_get_int(attributes, 'http.response.status_code') AS s, count(*) AS c \
     FROM {t} GROUP BY 1, 2";

/// A small seeded generator, so a failure names the seed that reproduces it.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n).expect("n fits")).expect("fits")
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

const PATHS: [&str; 5] = [
    "\"/a\"",
    "\"/api/v1/items\"",
    "\"/api/v1/items/with/a/value/longer/than/a/view\"",
    "\"/esc\\\"aped\\\\path\"",
    "null",
];
const STATUSES: [&str; 5] = ["200", "404", "500", "-1", "9223372036854775807"];

/// One document: usually an OTLP-like attributes object, sometimes one of the
/// shapes the functions read differently.
fn document(rng: &mut Rng) -> Option<String> {
    let ws = *rng.pick(&["", " ", "\n\t "]);
    let doc = match rng.below(24) {
        0 => return None,
        1 => String::new(),
        2 => "not json".to_string(),
        3 => "[1, {\"url.path\": \"/in-array\"}]".to_string(),
        4 => "\"a string\"".to_string(),
        5 => "42".to_string(),
        // A malformed value: the functions read a prefix of it in place.
        6 => r#"{"url.path": [1, oops], "http.response.status_code": 200}"#.to_string(),
        7 => r#"{"http.response.status_code": 404, "url.path": "/trunc"#.to_string(),
        // Escaped keys decode to the keys the queries ask for.
        8 => format!(
            r#"{{"url.path":{ws}"/escaped/key","esc.aped": "e","http.response.status_code": 201}}"#
        ),
        // A duplicate key: the first one answers.
        9 => r#"{"dup": "first", "url.path": "/dup", "dup": "second", "http.response.status_code": 200}"#
            .to_string(),
        10 => r#"{"ké": "accent", "url.path": "/k", "0": "zero"}"#.to_string(),
        _ => {
            let mut members = vec![
                format!("\"url.path\":{ws}{}", rng.pick(&PATHS)),
                format!(
                    "\"http.response.status_code\":{ws}{}",
                    rng.pick(&STATUSES)
                ),
                format!("\"duration\":{ws}{}", rng.pick(&["1.5", "-0.0", "1e5", "3"])),
                format!("\"flag\":{ws}{}", rng.pick(&["true", "false", "null"])),
                format!(
                    "\"nested\":{ws}{{\"a\":{ws}{},\"b\":{ws}\"bee\"}}",
                    rng.below(5)
                ),
                format!("\"arr\":{ws}[{}, \"x\"]", rng.below(3)),
            ];
            // Shuffle so keys appear in every order, and drop some.
            for i in (1..members.len()).rev() {
                let j = rng.below(i + 1);
                members.swap(i, j);
            }
            members.truncate(2 + rng.below(members.len() - 1));
            format!("{{{ws}{}{ws}}}", members.join(&format!(",{ws}")))
        }
    };
    Some(doc)
}

fn documents(seed: u64, rows: usize) -> Vec<Option<String>> {
    let mut rng = Rng(seed);
    (0..rows).map(|_| document(&mut rng)).collect()
}

/// The keys a logs-like document holds.
#[derive(Clone, Copy, Debug)]
enum Profile {
    /// HTTP request attributes: each of `url.path`, `http.response.status_code`,
    /// `duration`, `flag`, `nested` and `arr` in about two rows of three.
    Http,
    /// Kubernetes attributes: `url.path`, `k8s.pod.name` and
    /// `http.response.status_code` in every object.
    K8s,
    /// `url.path` first in every row, and nothing else odd: no NULL, no
    /// non-object, so its stored column has no NULL.
    Clean,
}

/// A logs-like document of `profile`; outside [`Profile::Clean`], about one in
/// seven comes from [`document`] instead, so the shapes the functions read
/// differently are there, but few enough of them (about 5% not objects) that
/// the writer treats the column as JSON and stores its frequent keys.
fn logs_document(rng: &mut Rng, profile: Profile) -> Option<String> {
    let ws = *rng.pick(&["", " ", "\n\t "]);
    let mut members = match profile {
        Profile::Clean => {
            return Some(format!(
                "{{\"url.path\":{ws}{},{ws}\"http.response.status_code\":{ws}{}}}",
                rng.pick(&PATHS[..4]),
                rng.pick(&STATUSES)
            ));
        }
        _ if rng.below(7) == 0 => return document(rng),
        Profile::Http => [
            format!("\"url.path\":{ws}{}", rng.pick(&PATHS)),
            format!("\"http.response.status_code\":{ws}{}", rng.pick(&STATUSES)),
            format!(
                "\"duration\":{ws}{}",
                rng.pick(&["1.5", "-0.0", "1e5", "3"])
            ),
            format!("\"flag\":{ws}{}", rng.pick(&["true", "false", "null"])),
            format!(
                "\"nested\":{ws}{{\"a\":{ws}{},\"b\":{ws}\"bee\"}}",
                rng.below(5)
            ),
            format!("\"arr\":{ws}[{}, \"x\"]", rng.below(3)),
        ]
        .into_iter()
        .filter(|_| rng.below(4) != 0)
        .collect::<Vec<_>>(),
        Profile::K8s => vec![
            format!("\"url.path\":{ws}{}", rng.pick(&PATHS)),
            format!("\"k8s.pod.name\":{ws}\"pod-{}\"", rng.below(4)),
            format!("\"http.response.status_code\":{ws}{}", rng.pick(&STATUSES)),
        ],
    };
    for i in (1..members.len()).rev() {
        let j = rng.below(i + 1);
        members.swap(i, j);
    }
    // A repeated key, which the writer stores like the functions read it: the
    // first occurrence is the value, wherever the repeat falls.
    match rng.below(9) {
        0 => members.push(format!("\"url.path\":{ws}\"/dup-second\"")),
        1 => members.insert(0, format!("\"url.path\":{ws}\"/dup-first\"")),
        _ => {}
    }
    Some(format!("{{{ws}{}{ws}}}", members.join(&format!(",{ws}"))))
}

fn logs_documents(seed: u64, rows: usize, profile: Profile) -> Vec<Option<String>> {
    let mut rng = Rng(seed);
    (0..rows)
        .map(|_| logs_document(&mut rng, profile))
        .collect()
}

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8, true),
    ]))
}

fn widened_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("extra", DataType::Utf8, true),
    ]))
}

/// Rows `ids` with `docs` as their attributes (and, for a widened table, `extra`).
fn rows(
    schema: &SchemaRef,
    ids: std::ops::Range<i64>,
    docs: &[Option<String>],
    extra: Option<&[Option<String>]>,
) -> TestResult<RecordBatch> {
    let ids: Vec<i64> = ids.collect();
    assert_eq!(ids.len(), docs.len(), "one document per row");
    let mut columns: Vec<Arc<dyn arrow::array::Array>> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(Int64Array::from(
            ids.iter().map(|id| id * 1000).collect::<Vec<_>>(),
        )),
        Arc::new(docs.iter().map(Option::as_deref).collect::<StringArray>()),
    ];
    if let Some(extra) = extra {
        columns.push(Arc::new(
            extra.iter().map(Option::as_deref).collect::<StringArray>(),
        ));
    }
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Which rewrite a session runs.
#[derive(Clone, Copy, Debug)]
enum Rewrite {
    /// None: the plan as `DataFusion` optimizes it.
    Off,
    /// The rule, with the Cayenne scan serving the key columns.
    Served,
    /// The rule, with a table that says it serves key columns and then declines
    /// to, so the rewritten scan computes them above a plain scan: what a scan of
    /// an acceleration that is not ready does.
    Computed,
}

/// A table that claims key columns and never plans them.
struct DeclinesKeys;

#[async_trait::async_trait]
impl JsonKeyColumnScan for DeclinesKeys {
    fn serves_json_keys(&self) -> bool {
        true
    }

    async fn scan_with_json_keys(
        &self,
        _state: &dyn Session,
        _projection: &[usize],
        _keys: &[JsonKeyColumn],
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }
}

static DECLINES_KEYS: DeclinesKeys = DeclinesKeys;

/// A session with `DataFusion`'s rules and the JSON functions, plus the rewrite
/// (after the default rules, where the runtime runs it).
fn session(rewrite: Rewrite) -> TestResult<SessionContext> {
    let mut builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_default_features();
    match rewrite {
        Rewrite::Off => {}
        Rewrite::Served => {
            builder = builder.with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()));
        }
        Rewrite::Computed => {
            builder =
                builder.with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new_with_resolver(
                    Arc::new(|provider: &dyn TableProvider| {
                        provider
                            .is::<CayenneTableProvider>()
                            .then_some(&DECLINES_KEYS as &dyn JsonKeyColumnScan)
                    }),
                )));
        }
    }
    let mut state = builder.build();
    datafusion_functions_json::register_all(&mut state)?;
    Ok(SessionContext::new_with_state(state))
}

/// Every row rendered as `a|b|…`, sorted, so the comparison ignores row order.
async fn sorted_rows(ctx: &SessionContext, sql: &str) -> TestResult<Vec<String>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut rendered = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                rendered.push(if column.is_null(row) {
                    "NULL".to_string()
                } else {
                    array_value_to_string(column, row)?
                });
            }
            rows.push(rendered.join("|"));
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

/// The columns each rewritten scan in `sql`'s optimized plan reads.
async fn rewritten_scans(ctx: &SessionContext, sql: &str) -> TestResult<Vec<Vec<String>>> {
    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let mut scans = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && scan
                .source
                .downcast_ref::<DefaultTableSource>()
                .is_some_and(|source| source.table_provider.is::<JsonKeyScanTable>())
        {
            scans.push(
                scan.projected_schema
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(scans)
}

/// Runs every query over `table` three ways and requires one answer, then requires
/// that the rewrite fired where it should and only there.
async fn assert_rewrite_changes_no_answer(
    table: Arc<CayenneTableProvider>,
    oracle: MemTable,
    queries: &[&str],
) -> TestResult {
    let reference = session(Rewrite::Off)?;
    reference.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    reference.register_table("oracle", Arc::new(oracle))?;
    let mut rewritten = Vec::new();
    for rewrite in [Rewrite::Served, Rewrite::Computed] {
        let ctx = session(rewrite)?;
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
        rewritten.push((rewrite, ctx));
    }

    let mut wrong = Vec::new();
    for query in queries {
        let sql = query.replace("{t}", "t");
        let expected = sorted_rows(&reference, &query.replace("{t}", "oracle")).await?;
        assert!(!expected.is_empty(), "{sql}: the oracle returned no rows");
        let differing = |rows: &[String]| {
            rows.iter()
                .filter(|row| !expected.contains(row))
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
        };
        let unrewritten = sorted_rows(&reference, &sql).await?;
        if unrewritten != expected {
            wrong.push(format!(
                "{sql}\n  without rewrite: {} rows, e.g. {:?}; oracle: {} rows",
                unrewritten.len(),
                differing(&unrewritten),
                expected.len()
            ));
        }
        for (rewrite, ctx) in &rewritten {
            let got = sorted_rows(ctx, &sql).await?;
            if got != expected {
                wrong.push(format!(
                    "{sql}\n  {rewrite:?}: {} rows, e.g. {:?}; oracle: {} rows",
                    got.len(),
                    differing(&got),
                    expected.len()
                ));
            }
        }
        assert!(
            rewritten_scans(&reference, &sql).await?.is_empty(),
            "{sql}: the session without the rule rewrote a scan"
        );
    }
    assert!(wrong.is_empty(), "answers differ:\n{}", wrong.join("\n"));
    Ok(())
}

/// The status-by-path scan reads its two key columns and not the JSON column,
/// whether the table serves them or they are computed above it; the plan derives
/// them; and the answer has several non-NULL paths, so the comparison was not
/// vacuous.
async fn assert_status_by_path_reads_keys(table: Arc<CayenneTableProvider>) -> TestResult {
    let sql = STATUS_BY_PATH.replace("{t}", "t");
    let status_key = hidden_column_name("attributes", "http.response.status_code");
    let path_key = hidden_column_name("attributes", "url.path");
    for rewrite in [Rewrite::Served, Rewrite::Computed] {
        let ctx = session(rewrite)?;
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
        let mut scans = rewritten_scans(&ctx, &sql).await?;
        for scan in &mut scans {
            scan.sort_unstable();
        }
        assert_eq!(
            scans,
            vec![vec![status_key.clone(), path_key.clone()]],
            "{rewrite:?}: the scan must read the two key columns and nothing else"
        );
        let physical = ctx.sql(&sql).await?.create_physical_plan().await?;
        let rendered = displayable(physical.as_ref()).indent(true).to_string();
        assert!(
            rendered.contains("__cayenne_json_top_level_value"),
            "{rewrite:?}: the plan must derive the key columns:\n{rendered}"
        );
        assert!(
            !rendered.contains("json_get_str(attributes"),
            "{rewrite:?}: no function may read the documents:\n{rendered}"
        );
        let rows = sorted_rows(&ctx, &sql).await?;
        let answered = rows.iter().filter(|row| !row.starts_with("NULL|")).count();
        assert!(
            answered >= 8,
            "{rewrite:?}: only {answered} groups with a path, the documents exercise too little ({rows:?})"
        );
    }

    // Reading the JSON column beside a key keeps it in the scan; an integer key
    // is not rewritten.
    let rewrite = session(Rewrite::Served)?;
    rewrite.register_table("t", table as Arc<dyn TableProvider>)?;
    let with_json = rewritten_scans(
        &rewrite,
        "SELECT attributes, json_get_str(attributes, 'url.path') FROM t",
    )
    .await?;
    assert!(
        with_json.len() == 1 && with_json[0].contains(&"attributes".to_string()),
        "the JSON column must stay in the scan when it is read: {with_json:?}"
    );
    assert!(
        rewritten_scans(&rewrite, "SELECT json_get_str(attributes, '0') FROM t")
            .await?
            .is_empty(),
        "an integer-like key must not be rewritten"
    );
    Ok(())
}

struct NoopSlotAdvancer;

#[async_trait::async_trait]
impl SlotAdvancer for NoopSlotAdvancer {
    async fn on_checkpoint_durable(&self, _durable_epoch: u64) {}
}

fn oracle(schema: &SchemaRef, batches: Vec<RecordBatch>) -> TestResult<MemTable> {
    Ok(MemTable::try_new(Arc::clone(schema), vec![batches])?)
}

/// Rows in a Vortex file (a write above the inline limit) and in the inline corpus.
async fn json_keys_over_files_and_inline_rows(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "json_keys_inline".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            ctx.runtime_env(),
        )
        .await?,
    );
    let file_docs = documents(1, 1500);
    let inline_docs = documents(0x5eed, 60);
    let file_rows = rows(&schema, 0..1500, &file_docs, None)?;
    let inline_rows = rows(&schema, 1500..1560, &inline_docs, None)?;
    common::insert_batch(&table, file_rows.clone()).await?;
    common::insert_batch(&table, inline_rows.clone()).await?;
    let table_id = fixture
        .catalog
        .get_table("json_keys_inline")
        .await?
        .table_id;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        60,
        "precondition: the second write must be inline"
    );

    assert_status_by_path_reads_keys(Arc::clone(&table)).await?;
    assert_rewrite_changes_no_answer(
        table,
        oracle(&schema, vec![file_rows, inline_rows])?,
        QUERIES,
    )
    .await
}

/// Rows in files and in the in-memory CDC tier, where upserts in memory hide the
/// file rows they replace.
async fn json_keys_over_files_and_memory_tier(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: "json_keys_memory".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture
                .data_path
                .join("json_keys_memory")
                .to_string_lossy()
                .to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::Memory,
                cdc_mem_tier_checkpoint_interval_ms: 0,
                cdc_mem_tier_max_age_ms: 0,
                cdc_mem_tier_seal_age_ms: 0,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await?,
    );
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));

    // The checkpoint writes logs-like rows, whose frequent keys its file stores.
    let first_docs = logs_documents(7, 1200, Profile::Http);
    let later_docs = documents(20_261_127, 600);
    let first = rows(&schema, 0..1200, &first_docs, None)?;
    let later = rows(&schema, 900..1500, &later_docs, None)?;
    cdc_apply(&table, first.clone()).await?;
    assert!(
        table.checkpoint_mem_tier().await? > 0,
        "precondition: the first rows must move into a file"
    );
    cdc_apply(&table, later.clone()).await?;

    // Ids 900..1200 were upserted: the oracle keeps the later copy.
    let kept_first = first.slice(0, 900);
    assert_status_by_path_reads_keys(Arc::clone(&table)).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![kept_first, later])?,
        QUERIES,
    )
    .await?;
    let stored = assert_stored_columns_exact(&fixture.data_path.join("json_keys_memory")).await?;
    assert!(
        !stored.storing.is_empty(),
        "the checkpoint's file must store key columns: {stored:?}"
    );
    assert_served_scan_reads_stored_values(&table, &stored).await
}

async fn cdc_apply(table: &Arc<CayenneTableProvider>, batch: RecordBatch) -> TestResult {
    let ctx = SessionContext::new();
    let write = table
        .write_cdc_append_stream(common::single_batch_stream(batch), &ctx.task_ctx())
        .await?;
    if write.has_pending_finalize() {
        write.finish().await?;
    }
    Ok(())
}

/// Files written before the table gained a JSON column, which they lack, and rows
/// written after, in a file and inline.
async fn json_keys_over_a_table_widened_after_its_files(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let widened = widened_schema();
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "json_keys_widened".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            ctx.runtime_env(),
        )
        .await?,
    );
    let old_docs = documents(3, 1500);
    common::insert_batch(&table, rows(&schema, 0..1500, &old_docs, None)?).await?;

    let evolution = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) =
        arrow_tools::schema_evolution::classify(&schema, &widened, &evolution)
    else {
        return Err("adding a nullable column must classify as a widening".into());
    };
    table.evolve_schema_live(&plan).await?;

    let new_docs = documents(4, 1500);
    let new_extra = documents(5, 1500);
    let inline_docs = documents(6, 40);
    let inline_extra = documents(8, 40);
    let new_rows = rows(&widened, 1500..3000, &new_docs, Some(&new_extra))?;
    let inline_rows = rows(&widened, 3000..3040, &inline_docs, Some(&inline_extra))?;
    common::insert_batch(&table, new_rows.clone()).await?;
    common::insert_batch(&table, inline_rows.clone()).await?;

    let no_extra = vec![None; 1500];
    let old_rows = rows(&widened, 0..1500, &old_docs, Some(&no_extra))?;
    let queries: Vec<&str> = QUERIES.iter().chain(WIDENED_QUERIES).copied().collect();
    assert_rewrite_changes_no_answer(
        table,
        oracle(&widened, vec![old_rows, new_rows, inline_rows])?,
        &queries,
    )
    .await
}

/// The stored key columns of a table's Vortex files, each checked against the
/// file's own documents.
#[derive(Debug, Default)]
struct StoredColumns {
    /// Vortex files read.
    files: usize,
    /// Per file that stores key columns: its `(JSON column, key)` pairs.
    storing: BTreeMap<String, BTreeSet<(String, String)>>,
    /// Non-NULL stored values compared.
    values: usize,
    /// Files holding key columns named for other extraction rules, whose values
    /// are not compared.
    other_rules: BTreeSet<String>,
}

impl StoredColumns {
    /// The distinct key sets the files store.
    fn key_sets(&self) -> BTreeSet<&BTreeSet<(String, String)>> {
        self.storing.values().collect()
    }
}

/// Every `.vortex` file under `dir`.
async fn vortex_files(dir: &Path) -> TestResult<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "vortex")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    Ok(files)
}

/// Every row of the Vortex file at `path`, with every column the file holds;
/// `None` when the file is gone (a retired file may be deleted meanwhile).
async fn read_vortex_file(path: &Path) -> TestResult<Option<RecordBatch>> {
    use futures::StreamExt;
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::arrow::ArrowSessionExt;
    use vortex::file::OpenOptionsSessionExt;

    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let session = vortex_session::VortexSession::default();
    let file = session
        .open_options()
        .open_buffer(vortex::buffer::ByteBuffer::from(bytes))?;
    let stream = file.scan()?.into_array_stream()?;
    futures::pin_mut!(stream);
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut ctx = session.create_execution_ctx();
        let arrow = session.arrow().execute_arrow(chunk?, None, &mut ctx)?;
        batches.push(RecordBatch::from(arrow.as_struct().clone()));
    }
    let Some(first) = batches.first() else {
        return Ok(None);
    };
    Ok(Some(arrow::compute::concat_batches(
        &first.schema(),
        &batches,
    )?))
}

/// The JSON column and key a stored key column's name holds, read with the
/// grammar `__cayenne_json_key:v<version>:<column length>:<column>:<key>`.
fn stored_column_parts(name: &str) -> Option<(String, String)> {
    let rest = name.strip_prefix("__cayenne_json_key:v")?;
    let (_version, rest) = rest.split_once(':')?;
    let (length, rest) = rest.split_once(':')?;
    let length: usize = length.parse().ok()?;
    let column = rest.get(..length)?;
    let key = rest.get(length..)?.strip_prefix(':')?;
    Some((column.to_string(), key.to_string()))
}

/// Opens every Vortex file under `dir` and requires each stored key column to
/// hold, row by row, `top_level_value` of the file's own document under its key
/// (NULL where it finds none), to be named for the current extraction rules, and
/// to follow every column the file holds for the table.
async fn assert_stored_columns_exact(dir: &Path) -> TestResult<StoredColumns> {
    let stored = stored_columns_checked(dir).await?;
    assert!(
        stored.other_rules.is_empty(),
        "stored key columns named for other extraction rules: {stored:?}"
    );
    Ok(stored)
}

/// [`assert_stored_columns_exact`], recording rather than refusing a file whose
/// key columns are named for other extraction rules, as a test may plant one.
async fn stored_columns_checked(dir: &Path) -> TestResult<StoredColumns> {
    let mut stored = StoredColumns::default();
    for path in vortex_files(dir).await? {
        let Some(batch) = read_vortex_file(&path).await? else {
            continue;
        };
        stored.files += 1;
        let file = path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_default();
        let schema = batch.schema();
        let mut keys = BTreeSet::new();
        let mut first_stored = None;
        for (index, field) in schema.fields().iter().enumerate() {
            if !field.name().starts_with("__cayenne_json_key:") {
                assert!(
                    first_stored.is_none(),
                    "{file}: column '{}' follows a stored key column",
                    field.name()
                );
                continue;
            }
            first_stored.get_or_insert(index);
            let Some((column, key)) = stored_column_parts(field.name()) else {
                panic!("{file}: '{}' is not a stored key column name", field.name());
            };
            if field.name() != &hidden_column_name(&column, &key) {
                stored.other_rules.insert(file.clone());
                continue;
            }
            let documents = arrow::compute::cast(
                batch
                    .column_by_name(&column)
                    .unwrap_or_else(|| panic!("{file}: no JSON column '{column}'")),
                &DataType::Utf8,
            )?;
            let documents = documents.as_string::<i32>();
            let values = arrow::compute::cast(batch.column(index), &DataType::Utf8)?;
            let values = values.as_string::<i32>();
            for row in 0..batch.num_rows() {
                let expected = (!documents.is_null(row))
                    .then(|| top_level_value(documents.value(row), &key))
                    .flatten();
                let got = (!values.is_null(row)).then(|| values.value(row));
                assert_eq!(
                    got,
                    expected,
                    "{file}: row {row}, key '{key}' of '{column}', document {:?}",
                    (!documents.is_null(row)).then(|| documents.value(row))
                );
                stored.values += usize::from(got.is_some());
            }
            keys.insert((column, key));
        }
        if !keys.is_empty() {
            stored.storing.insert(file, keys);
        }
    }
    Ok(stored)
}

/// The status-by-path query read stored values only when served: both keys'
/// from at least one file, and from every file of the table's current snapshot
/// that stores them.
async fn assert_served_scan_reads_stored_values(
    table: &Arc<CayenneTableProvider>,
    stored: &StoredColumns,
) -> TestResult {
    let sql = STATUS_BY_PATH.replace("{t}", "t");
    let both = BTreeSet::from([
        (
            "attributes".to_string(),
            "http.response.status_code".to_string(),
        ),
        ("attributes".to_string(), "url.path".to_string()),
    ]);
    let current = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?;
    let storing_both = current
        .iter()
        .filter(|(name, _)| {
            let name = Path::new(name)
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            stored
                .storing
                .get(&name)
                .is_some_and(|keys| keys.is_superset(&both))
        })
        .count();
    for rewrite in [Rewrite::Off, Rewrite::Computed, Rewrite::Served] {
        let ctx = session(rewrite)?;
        ctx.register_table("t", Arc::clone(table) as Arc<dyn TableProvider>)?;
        let before = table.json_key_stored_reads();
        sorted_rows(&ctx, &sql).await?;
        let read = table.json_key_stored_reads() - before;
        match rewrite {
            Rewrite::Served => assert!(
                read >= 2 * u64::try_from(storing_both.max(1))?,
                "the served scan read {read} stored key columns, where {storing_both} files of the current snapshot store both keys: {current:?}, {stored:?}"
            ),
            Rewrite::Off | Rewrite::Computed => assert_eq!(
                read, 0,
                "{rewrite:?}: a scan that is not served must not read stored values"
            ),
        }
    }
    Ok(())
}

/// Rows written by every path that writes a Vortex file: an overwrite (the
/// table's first load), an append above the inline limit, an inline flush, a
/// compaction, and appends after the table widened. The files store different
/// key sets, and their stored columns are checked against their documents; the
/// rewrite answers as the oracle does before and after the compaction and the
/// widening, reading the stored values.
async fn json_keys_stored_by_every_write_path(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let widened = widened_schema();
    let base_path = fixture.data_path.join("json_keys_writes");
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "json_keys_writes".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    // Two small files are a compaction's pick, whatever their bytes.
                    compaction_trigger_files: 2,
                    compaction_max_files_per_pick: 2,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            ctx.runtime_env(),
        )
        .await?,
    );
    let table_id = fixture
        .catalog
        .get_table("json_keys_writes")
        .await?
        .table_id;

    // An overwrite of the empty table, an append of documents with other keys,
    // and appends small enough to stay inline until the flush writes them.
    let overwrite = rows(
        &schema,
        0..1500,
        &logs_documents(11, 1500, Profile::Http),
        None,
    )?;
    common::write_batches(&table, vec![overwrite.clone()], InsertOp::Overwrite).await?;
    let append = rows(
        &schema,
        1500..3000,
        &logs_documents(12, 1500, Profile::K8s),
        None,
    )?;
    common::insert_batch(&table, append.clone()).await?;
    let inline_http = rows(
        &schema,
        3000..3060,
        &logs_documents(13, 60, Profile::Http),
        None,
    )?;
    let inline_k8s = rows(
        &schema,
        3060..3120,
        &logs_documents(14, 60, Profile::K8s),
        None,
    )?;
    common::insert_batch(&table, inline_http.clone()).await?;
    common::insert_batch(&table, inline_k8s.clone()).await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        120,
        "precondition: the small appends must be inline"
    );
    table.checkpoint_inlined_data().await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        0,
        "the inline flush must write every inline row to a file"
    );
    // A compaction the writes scheduled finishes before the files are read.
    table.drain_in_flight_maintenance().await?;
    let mut all_rows = vec![overwrite, append, inline_http, inline_k8s];

    assert_status_by_path_reads_keys(Arc::clone(&table)).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, all_rows.clone())?,
        QUERIES,
    )
    .await?;
    let written = assert_stored_columns_exact(&base_path).await?;
    assert!(
        written.storing.len() >= 3 && written.key_sets().len() >= 2,
        "the overwrite, the append and the flush must each store keys, not all the same: {written:?}"
    );
    assert!(
        written.values >= 5000,
        "too few stored values compared: {written:?}"
    );
    assert_served_scan_reads_stored_values(&table, &written).await?;

    // A compaction rewrites the files, storing the keys its own rows choose: this
    // one, or one a write already scheduled, whose end is awaited.
    let mut compacted = false;
    for _ in 0..100 {
        if table.compact_current_snapshot_small_files().await?
            || table.last_small_file_compact_path() != LastSmallFileCompactPath::None
        {
            compacted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(compacted, "the files were never compacted");
    table.drain_in_flight_maintenance().await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, all_rows.clone())?,
        QUERIES,
    )
    .await?;
    let after_compaction = assert_stored_columns_exact(&base_path).await?;
    // The compaction's outputs are among the current files, and every current
    // file stores key columns.
    let current: Vec<String> = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert!(
        current
            .iter()
            .all(|name| after_compaction.storing.contains_key(name)),
        "every current file, the compaction's among them, must store key columns: {current:?}, {after_compaction:?}"
    );
    assert_served_scan_reads_stored_values(&table, &after_compaction).await?;

    // A file whose first stored column has no NULL, then the table widens: a
    // positional reading of that file's statistics would describe `extra` as
    // never NULL.
    let clean = rows(
        &schema,
        3120..4620,
        &logs_documents(15, 1500, Profile::Clean),
        None,
    )?;
    common::insert_batch(&table, clean.clone()).await?;
    all_rows.push(clean);
    let evolution = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) =
        arrow_tools::schema_evolution::classify(&schema, &widened, &evolution)
    else {
        return Err("adding a nullable column must classify as a widening".into());
    };
    table.evolve_schema_live(&plan).await?;
    let new_rows = rows(
        &widened,
        4620..6120,
        &logs_documents(16, 1500, Profile::Http),
        Some(&logs_documents(17, 1500, Profile::K8s)),
    )?;
    common::insert_batch(&table, new_rows.clone()).await?;

    let mut widened_rows = Vec::new();
    for batch in all_rows {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("ids")?;
        let first = ids.value(0);
        let count = i64::try_from(batch.num_rows())?;
        let docs: Vec<Option<String>> = batch
            .column(2)
            .as_string::<i32>()
            .iter()
            .map(|doc| doc.map(ToString::to_string))
            .collect();
        let no_extra = vec![None; batch.num_rows()];
        widened_rows.push(rows(
            &widened,
            first..first + count,
            &docs,
            Some(&no_extra),
        )?);
    }
    widened_rows.push(new_rows);
    let queries: Vec<&str> = QUERIES.iter().chain(WIDENED_QUERIES).copied().collect();
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&widened, widened_rows)?,
        &queries,
    )
    .await?;
    let after_widening = assert_stored_columns_exact(&base_path).await?;
    assert!(
        after_widening
            .storing
            .values()
            .any(|keys| keys.iter().any(|(column, _)| column == "extra")),
        "the file written after the widening must store keys of the new column: {after_widening:?}"
    );
    assert_served_scan_reads_stored_values(&table, &after_widening).await
}

/// The key values a table's writes computed and carried, and the key columns
/// its file scans read from a file's stored values, since `before`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KeyValues {
    computed: u64,
    carried: u64,
    stored_reads: u64,
}

impl KeyValues {
    fn of(table: &CayenneTableProvider) -> Self {
        Self {
            computed: table.json_key_values_computed(),
            carried: table.json_key_values_carried(),
            stored_reads: table.json_key_stored_reads(),
        }
    }

    fn since(self, before: Self) -> Self {
        Self {
            computed: self.computed - before.computed,
            carried: self.carried - before.carried,
            stored_reads: self.stored_reads - before.stored_reads,
        }
    }
}

/// The rows of the current snapshot's files, and the key columns each stores:
/// `(rows, keys)` per file.
async fn current_files_storing(
    table: &CayenneTableProvider,
    base_path: &Path,
) -> TestResult<Vec<(usize, BTreeSet<(String, String)>)>> {
    let current: BTreeSet<String> = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    let mut files = Vec::new();
    for path in vortex_files(base_path).await? {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_default();
        if !current.contains(&name) {
            continue;
        }
        let Some(batch) = read_vortex_file(&path).await? else {
            continue;
        };
        let keys = batch
            .schema()
            .fields()
            .iter()
            .filter_map(|field| stored_column_parts(field.name()))
            .collect();
        files.push((batch.num_rows(), keys));
    }
    Ok(files)
}

/// A compaction of files that store their keys carries the stored values into
/// its output rather than computing them again from the documents: a subset
/// rewrite of two of four such files, then a full rewrite of the whole table,
/// each computes no key value and carries one per row it writes and key it
/// stores; and every output stores, row by row, `top_level_value` of its own
/// documents, which the queries then read.
async fn json_key_compaction_carries_stored_values(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let base_path = fixture.data_path.join("json_keys_carry");
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "json_keys_carry".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: base_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    // Two small files are a compaction's pick, whatever their bytes,
                    // so a pick of two of four files is a subset rewrite.
                    compaction_trigger_files: 2,
                    compaction_max_files_per_pick: 2,
                    compaction_max_levels: 1,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            ctx.runtime_env(),
        )
        .await?,
    );

    let mut all_rows = Vec::new();
    let written;
    let mut before = KeyValues::of(&table);
    {
        // No compaction runs until the four files are written and the values
        // their writes computed are counted.
        let _held = table.hold_compaction().await;
        for file in 0..4_i64 {
            let batch = rows(
                &schema,
                file * 1500..(file + 1) * 1500,
                &logs_documents(40 + u64::try_from(file)?, 1500, Profile::Http),
                None,
            )?;
            common::insert_batch(&table, batch.clone()).await?;
            all_rows.push(batch);
        }
        written = current_files_storing(&table, &base_path).await?;
        assert!(
            written.len() == 4 && written.iter().all(|(_, keys)| keys.len() >= 4),
            "precondition: four files, each storing its frequent keys: {written:?}"
        );
        let wrote = KeyValues::of(&table).since(before);
        assert!(
            wrote.computed > 0 && wrote.carried == 0,
            "precondition: the writes compute their key values: {wrote:?}"
        );
        before = KeyValues::of(&table);
    }

    for pass in ["subset", "full"] {
        let inputs = current_files_storing(&table, &base_path).await?;
        if pass == "subset" {
            // This pass, or the one a write scheduled while compaction was held,
            // which runs once it is released.
            let ran = table.maybe_compact_small_files().await?;
            table.drain_in_flight_maintenance().await?;
            assert!(
                ran || table.last_small_file_compact_path() != LastSmallFileCompactPath::None,
                "the files were never compacted"
            );
        } else {
            before = KeyValues::of(&table);
            assert!(
                table.force_full_compaction().await?,
                "the full rewrite must commit"
            );
        }
        let expected_path = if pass == "subset" {
            LastSmallFileCompactPath::Subset
        } else {
            LastSmallFileCompactPath::Full
        };
        assert_eq!(table.last_small_file_compact_path(), expected_path);
        let values = KeyValues::of(&table).since(before);

        let after = current_files_storing(&table, &base_path).await?;
        let new_files: Vec<_> = after
            .iter()
            .filter(|file| !written.contains(file))
            .collect();
        let output_values: u64 = new_files
            .iter()
            .map(|(rows, keys)| u64::try_from(rows * keys.len()).unwrap_or(u64::MAX))
            .sum();
        eprintln!(
            "{pass} rewrite: {values:?}, output files {:?}",
            new_files
                .iter()
                .map(|(rows, keys)| (rows, keys.len()))
                .collect::<Vec<_>>()
        );
        assert!(
            output_values > 0,
            "the {pass} rewrite's output must store key columns: {after:?}"
        );
        assert_eq!(
            (values.computed, values.carried),
            (0, output_values),
            "the {pass} rewrite must carry every key value its inputs store, and compute none"
        );
        // Read from the inputs' stored columns, not computed by its scan: every
        // stored key column of every input file at least once.
        let input_columns: usize = inputs.iter().map(|(_, keys)| keys.len()).sum();
        assert!(
            values.stored_reads >= u64::try_from(input_columns)?,
            "the {pass} rewrite must read its inputs' {input_columns} stored key columns: {values:?}"
        );
        let stored = assert_stored_columns_exact(&base_path).await?;
        assert_served_scan_reads_stored_values(&table, &stored).await?;
        assert_rewrite_changes_no_answer(
            Arc::clone(&table),
            oracle(&schema, all_rows.clone())?,
            QUERIES,
        )
        .await?;
    }
    Ok(())
}

/// Rewrites `path`, a Vortex file Cayenne wrote, with its stored key columns
/// renamed as another semantics version names them and holding values no
/// document has: what a file written under other extraction rules looks like
/// to a reader of this version, which must neither read nor carry them.
async fn restore_under_another_version(path: &Path) -> TestResult<usize> {
    use vortex::VortexSessionDefault;
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::WriteOptionsSessionExt;

    let batch = read_vortex_file(path)
        .await?
        .ok_or("the file to restore is gone")?;
    let mut renamed = 0;
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if let Some(rest) = field.name().strip_prefix("__cayenne_json_key:v1:") {
            renamed += 1;
            fields.push(Field::new(
                format!("__cayenne_json_key:v0:{rest}"),
                DataType::Utf8,
                true,
            ));
            columns.push(Arc::new(StringArray::from(vec![
                Some("\"written under other rules\"");
                batch.num_rows()
            ])) as Arc<dyn Array>);
        } else {
            fields.push(field.as_ref().clone());
            columns.push(Arc::clone(column));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let session = vortex_session::VortexSession::default();
    let arrow = session.arrow();
    let dtype = arrow.from_arrow_schema(&schema)?;
    let chunk = arrow.from_arrow_record_batch(batch, &schema);
    drop(arrow);
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk]));
    let mut file = ByteBufferMut::empty();
    session.write_options().write(&mut file, stream).await?;
    let file = file.freeze();
    let bytes: &[u8] = file.as_ref();
    tokio::fs::write(path, bytes).await?;
    Ok(renamed)
}

/// The first id of the rows of the Vortex file at `path`.
async fn first_id(path: &Path) -> TestResult<Option<i64>> {
    let Some(batch) = read_vortex_file(path).await? else {
        return Ok(None);
    };
    let ids = batch
        .column_by_name("id")
        .ok_or("no id column")?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("ids")?;
    Ok((!ids.is_empty()).then(|| ids.value(0)))
}

/// A full rewrite of files that store different keys, a file that stores none
/// (its documents are not nearly all objects), a file whose key columns are
/// named for another semantics version and hold values no document has, inline
/// rows, and files written before and after the table widened: its output
/// stores, row by row, `top_level_value` of its own documents, carried from the
/// files that store them; and the queries answer as the oracle does.
async fn json_key_full_rewrite_of_mixed_files_stores_exact_values(
    fixture: TestFixture,
) -> TestResult {
    let schema = base_schema();
    let widened = widened_schema();
    let name = "json_keys_mixed";
    let base_path = fixture.data_path.join(name);
    let ctx = SessionContext::new();
    let table = CayenneTableProvider::create_table(
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
        CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: base_path.to_string_lossy().to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                // Only the explicit rewrite below compacts.
                compaction_trigger_files: usize::MAX,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        },
        ctx.runtime_env(),
    )
    .await?;

    let http = rows(
        &schema,
        0..1500,
        &logs_documents(61, 1500, Profile::Http),
        None,
    )?;
    let k8s = rows(
        &schema,
        1500..3000,
        &logs_documents(62, 1500, Profile::K8s),
        None,
    )?;
    let not_json = rows(&schema, 3000..4500, &documents(63, 1500), None)?;
    let other_rules = rows(
        &schema,
        4500..6000,
        &logs_documents(64, 1500, Profile::Http),
        None,
    )?;
    for batch in [&http, &k8s, &not_json, &other_rules] {
        common::insert_batch(&table, batch.clone()).await?;
    }
    let evolution = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) =
        arrow_tools::schema_evolution::classify(&schema, &widened, &evolution)
    else {
        return Err("adding a nullable column must classify as a widening".into());
    };
    table.evolve_schema_live(&plan).await?;
    let after_widening = rows(
        &widened,
        6000..7500,
        &logs_documents(65, 1500, Profile::Http),
        Some(&logs_documents(66, 1500, Profile::K8s)),
    )?;
    let inline = rows(
        &widened,
        7500..7560,
        &logs_documents(67, 60, Profile::Http),
        Some(&logs_documents(68, 60, Profile::K8s)),
    )?;
    common::insert_batch(&table, after_widening.clone()).await?;
    common::insert_batch(&table, inline.clone()).await?;
    let table_id = fixture.catalog.get_table(name).await?.table_id;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        60,
        "precondition: the last write must be inline"
    );
    let written = assert_stored_columns_exact(&base_path).await?;
    assert!(
        written.storing.len() == 4,
        "precondition: every file but the one of non-objects stores keys: {written:?}"
    );
    drop(table);

    // The file of ids 4500.. is rewritten as if under other rules, then the
    // table is opened again, with nothing cached of the file as it was.
    let mut restored = 0;
    for path in vortex_files(&base_path).await? {
        if first_id(&path).await? == Some(4500) {
            restored += restore_under_another_version(&path).await?;
        }
    }
    assert!(
        restored >= 2,
        "precondition: the file stored key columns to rename"
    );
    let reopened_ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            reopened_ctx.runtime_env(),
        )
        .open(name)
        .await?,
    );

    let mut widened_rows = Vec::new();
    for batch in [&http, &k8s, &not_json, &other_rules] {
        widened_rows.push(widen(&widened, batch)?);
    }
    widened_rows.push(after_widening);
    widened_rows.push(inline);
    let queries: Vec<&str> = QUERIES.iter().chain(WIDENED_QUERIES).copied().collect();

    let before = KeyValues::of(&table);
    assert!(
        table.force_full_compaction().await?,
        "the full rewrite must commit"
    );
    let values = KeyValues::of(&table).since(before);
    let rewritten = current_files_storing(&table, &base_path).await?;
    eprintln!("full rewrite of mixed files: {values:?}, output files {rewritten:?}");
    assert!(
        values.carried > 0,
        "the rewrite must carry the keys most of its rows store: {values:?}"
    );
    assert!(
        !rewritten.is_empty() && rewritten.iter().all(|(_, keys)| !keys.is_empty()),
        "every output file must store key columns: {rewritten:?}"
    );
    // The file stored under other rules is retired, never rewritten as it was.
    let stored = stored_columns_checked(&base_path).await?;
    let current: BTreeSet<String> = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert!(
        stored.other_rules.len() <= 1 && stored.other_rules.is_disjoint(&current),
        "only the planted file may hold columns of other rules, and it is no current file: {stored:?}, {current:?}"
    );
    assert_served_scan_reads_stored_values(&table, &stored).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&widened, widened_rows)?,
        &queries,
    )
    .await
}

/// `batch` of the base schema as rows of `widened`, `extra` NULL.
fn widen(widened: &SchemaRef, batch: &RecordBatch) -> TestResult<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![
        None::<&str>;
        batch.num_rows()
    ])));
    Ok(RecordBatch::try_new(Arc::clone(widened), columns)?)
}

/// The live rows of a keyed table as one batch of `schema`, by id.
fn live_rows(schema: &SchemaRef, live: &BTreeMap<i64, Option<String>>) -> TestResult<RecordBatch> {
    let ids: Vec<i64> = live.keys().copied().collect();
    let docs: Vec<Option<String>> = live.values().cloned().collect();
    let mut columns: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(Int64Array::from(
            ids.iter().map(|id| id * 1000).collect::<Vec<_>>(),
        )),
        Arc::new(docs.iter().map(Option::as_deref).collect::<StringArray>()),
    ];
    columns.truncate(schema.fields().len());
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// Upserts rows `ids` with `docs` into `table`, and into `live`.
async fn upsert_docs(
    table: &CayenneTableProvider,
    live: &mut BTreeMap<i64, Option<String>>,
    ids: std::ops::Range<i64>,
    docs: &[Option<String>],
) -> TestResult {
    let schema = base_schema();
    common::insert_batch(table, rows(&schema, ids.clone(), docs, None)?).await?;
    for (id, doc) in ids.zip(docs) {
        live.insert(id, doc.clone());
    }
    Ok(())
}

/// Every stored key column of every file under `dirs` matches its documents,
/// and the queries answer as `live` says.
async fn assert_keyed_table_exact(
    table: &Arc<CayenneTableProvider>,
    live: &BTreeMap<i64, Option<String>>,
    dirs: &[&Path],
    step: &str,
) -> TestResult<StoredColumns> {
    let mut stored = StoredColumns::default();
    for dir in dirs {
        let found = assert_stored_columns_exact(dir).await?;
        stored.files += found.files;
        stored.values += found.values;
        stored.storing.extend(found.storing);
    }
    eprintln!(
        "{step}: {} files, {} storing keys, {} values compared",
        stored.files,
        stored.storing.len(),
        stored.values
    );
    let schema = base_schema();
    assert_rewrite_changes_no_answer(
        Arc::clone(table),
        oracle(&schema, vec![live_rows(&schema, live)?])?,
        QUERIES,
    )
    .await?;
    Ok(stored)
}

/// A keyed table in key-deletion mode whose rows move to a local cold tier, and
/// whose protected snapshots merge only at `protected_trigger` of them.
fn keyed_config(cold_dir: &Path, protected_trigger: usize) -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        deletion_mode: DeletionMode::Key,
        compaction_trigger_files: usize::MAX,
        compaction_trigger_protected_snapshots: protected_trigger,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        cold_tier_location: Some(format!("file://{}", cold_dir.to_string_lossy())),
        cold_tier_warm_max_files: 1,
        cold_tier_background_interval_ms: 0,
        cold_tier_gc_interval_ms: 300_000,
        ..VortexConfig::default()
    }
}

/// Upserts of `rounds`, each replacing 200 rows already written with documents
/// of another profile, some of them too seldom objects for their file to store
/// keys. Each lands its own protected snapshot.
async fn upsert_rounds(
    table: &CayenneTableProvider,
    live: &mut BTreeMap<i64, Option<String>>,
    rounds: std::ops::Range<i64>,
) -> TestResult {
    for round in rounds {
        let start = (round % 7) * 400 + (round / 7) * 50;
        let seed = 200 + u64::try_from(round)?;
        let docs = match round % 4 {
            0 => logs_documents(seed, 200, Profile::Clean),
            1 => logs_documents(seed, 200, Profile::K8s),
            2 => documents(seed, 200),
            _ => logs_documents(seed, 200, Profile::Http),
        };
        upsert_docs(table, live, start..start + 200, &docs).await?;
    }
    table.flush_pending_maintenance().await?;
    table.drain_in_flight_maintenance().await?;
    Ok(())
}

/// Every rewrite of a keyed table: the seq-prefix bake, the merge of protected
/// snapshots, the full rewrite, the moves to the cold tier, and the merge of
/// cold generations, over files that store different keys, files that store
/// none, rows upserts replaced and rows deletes removed. Each carries key
/// values, each output file stores, row by row, `top_level_value` of its own
/// documents, and the queries answer as the oracle does after each.
async fn json_key_rewrites_of_a_keyed_table_store_exact_values(fixture: TestFixture) -> TestResult {
    use datafusion::prelude::{col, lit};

    let schema = base_schema();
    let name = "json_keys_keyed";
    let base_path = fixture.data_path.join(name);
    let cold_dir = fixture.data_path.join("json_keys_keyed_cold");
    std::fs::create_dir_all(&cold_dir)?;
    let ctx = SessionContext::new();
    let mut table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: base_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: keyed_config(&cold_dir, usize::MAX),
            },
            ctx.runtime_env(),
        )
        .await?,
    );
    let dirs = [base_path.as_path(), cold_dir.as_path()];
    let mut live: BTreeMap<i64, Option<String>> = BTreeMap::new();

    upsert_docs(
        &table,
        &mut live,
        0..1500,
        &logs_documents(71, 1500, Profile::Http),
    )
    .await?;
    upsert_docs(
        &table,
        &mut live,
        1500..3000,
        &logs_documents(72, 1500, Profile::K8s),
    )
    .await?;
    upsert_rounds(&table, &mut live, 0..8).await?;
    let deleted = delete_where(&table, (col("id") % lit(7_i64)).eq(lit(0_i64))).await?;
    let before_delete = live.len();
    live.retain(|id, _| id % 7 != 0);
    assert_eq!(usize::try_from(deleted)?, before_delete - live.len());
    assert_keyed_table_exact(&table, &live, &dirs, "after the writes").await?;

    let mut passes: Vec<(&str, KeyValues)> = Vec::new();
    let before = KeyValues::of(&table);
    let baked = table.bake_seq_prefix_protected_snapshots().await?;
    eprintln!("bake: committed {baked}");
    if baked {
        passes.push(("bake", KeyValues::of(&table).since(before)));
    }
    assert_keyed_table_exact(&table, &live, &dirs, "bake").await?;

    // More upserts, then the table opened again with its protected snapshots'
    // merge armed.
    upsert_rounds(&table, &mut live, 8..20).await?;
    drop(table);
    let reopened_ctx = SessionContext::new();
    table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            reopened_ctx.runtime_env(),
        )
        .with_context(cayenne::CayenneContext::new(
            &keyed_config(
                &cold_dir,
                VortexConfig::default().compaction_trigger_protected_snapshots,
            ),
            reopened_ctx.runtime_env(),
            name,
        ))
        .open(name)
        .await?,
    );
    table.drain_in_flight_maintenance().await?;
    for pass in ["protected merge", "full rewrite"] {
        let before = KeyValues::of(&table);
        let committed = match pass {
            "protected merge" => table.compact_protected_snapshots_subset(usize::MAX).await?,
            _ => table.force_full_compaction().await?,
        };
        eprintln!("{pass}: committed {committed}");
        assert!(committed, "the {pass} must commit");
        passes.push((pass, KeyValues::of(&table).since(before)));
        assert_keyed_table_exact(&table, &live, &dirs, pass).await?;
    }

    // Four moves to the cold tier, each after more upserts and deletes, then a
    // merge of the four generations.
    for round in 0..4_i64 {
        let start = 3200 + round * 400;
        upsert_docs(
            &table,
            &mut live,
            start..start + 300,
            &logs_documents(80 + u64::try_from(round)?, 300, Profile::K8s),
        )
        .await?;
        upsert_docs(
            &table,
            &mut live,
            round * 100..round * 100 + 50,
            &logs_documents(90 + u64::try_from(round)?, 50, Profile::Http),
        )
        .await?;
        let id = 1001 + round * 3;
        if live.remove(&id).is_some() {
            assert_eq!(delete_where(&table, col("id").eq(lit(id))).await?, 1);
        }
        let _ = table.checkpoint_inlined_data().await;
        let _ = table.checkpoint_mem_tier().await;
        let before = KeyValues::of(&table);
        assert!(
            table.promote_warm_to_cold().await?,
            "move {round} to the cold tier must run"
        );
        passes.push(("move to cold", KeyValues::of(&table).since(before)));
        assert_keyed_table_exact(&table, &live, &dirs, "move to cold").await?;
    }
    let before = KeyValues::of(&table);
    assert!(
        table.compact_cold_tier().await?,
        "four cold generations must merge"
    );
    passes.push(("cold merge", KeyValues::of(&table).since(before)));
    let stored = assert_keyed_table_exact(&table, &live, &dirs, "cold merge").await?;
    assert!(
        stored.storing.len() >= 2 && stored.values > 1000,
        "the rewrites' outputs must store key columns: {stored:?}"
    );

    eprintln!("rewrites: {passes:?}");
    for required in [
        "bake",
        "protected merge",
        "full rewrite",
        "move to cold",
        "cold merge",
    ] {
        assert!(
            passes.iter().any(|(pass, _)| *pass == required),
            "the {required} must run: {passes:?}"
        );
    }
    for (pass, values) in &passes {
        assert!(
            values.carried > 0,
            "the {pass} must carry the key values its inputs store: {values:?}"
        );
    }
    Ok(())
}

/// Run a `DELETE ... WHERE <predicate>` and return the rows it deleted.
async fn delete_where(table: &CayenneTableProvider, predicate: Expr) -> TestResult<u64> {
    let ctx = SessionContext::new();
    let plan = table.delete_from(&ctx.state(), vec![predicate]).await?;
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    batches
        .first()
        .and_then(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
        })
        .and_then(|counts| counts.values().first())
        .copied()
        .ok_or_else(|| "DELETE returned no row count".into())
}

/// A load whose later rows repeat earlier keys folds the files holding the
/// superseded copies: the fold carries their stored key values rather than
/// computing them again, and every file stores, row by row, `top_level_value`
/// of its own documents.
async fn json_key_fold_of_a_load_carries_stored_values(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let name = "json_keys_fold";
    let base_path = fixture.data_path.join(name);
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: base_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    deletion_mode: DeletionMode::Key,
                    inline_max_rows: 0,
                    inline_max_buffer_bytes: 0,
                    compaction_trigger_files: usize::MAX,
                    compaction_background_interval_ms: 0,
                    ..VortexConfig::default()
                },
            },
            ctx.runtime_env(),
        )
        .await?,
    );
    // Ids 1000..1500 arrive twice: the second copy wins.
    let first = rows(
        &schema,
        0..1500,
        &logs_documents(101, 1500, Profile::Http),
        None,
    )?;
    let second = rows(
        &schema,
        1000..2500,
        &logs_documents(102, 1500, Profile::Http),
        None,
    )?;
    let before = KeyValues::of(&table);
    common::write_batches(
        &table,
        vec![first.clone(), second.clone()],
        InsertOp::Overwrite,
    )
    .await?;
    let values = KeyValues::of(&table).since(before);
    eprintln!("load with repeated keys: {values:?}");
    assert!(
        values.carried > 0,
        "the fold must carry the key values of the files it rewrites: {values:?}"
    );
    let stored = assert_stored_columns_exact(&base_path).await?;
    assert!(!stored.storing.is_empty(), "{stored:?}");
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.slice(0, 1000), second])?,
        QUERIES,
    )
    .await
}
