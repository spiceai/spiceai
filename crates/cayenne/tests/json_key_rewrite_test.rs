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
//! A `json_get_str` answer every file stores as a dictionary is returned by the
//! scan as one, and a `GROUP BY` of it groups on the dictionary: the aggregate
//! must see the dictionary type, and every query's result must keep the names
//! and types it has without the rule. A session that returns every string
//! answer as a dictionary, whatever the files store, reaches every path a
//! dictionary takes: a file's dictionary read as one, a file's other encodings,
//! texts and documents cast to one, and the inline and in-memory rows.
//!
//! A `GROUP BY` of a string column of the table that every file stores as a
//! dictionary of at most 2,048 values groups on the dictionary the scan returns
//! for it, in a plan whose output keeps its names and types; a file storing the
//! column otherwise, or a dictionary of more values, turns that off. Every way
//! of running the queries over such columns, including returning every grouped
//! string column as a dictionary whatever the files store, answers as the oracle
//! does, over files with different dictionaries, the inline rows, NULLs, empty
//! strings and a table with no rows.
//!
//! Keys whose values are nearly all of one JSON type also store the answer of the
//! function reading it (`json_get_str`, `json_get_int`, `json_get_float`,
//! `json_get_bool`). Each stored answer is checked row by row against the
//! `datafusion-functions-json` function itself over the file's own documents; a
//! scan of files storing a key's answer, files storing only its text, and rows
//! storing neither must answer as the oracle does, also with the rewrite reading
//! text columns only, and through the cold tier; and the served scan must have
//! read stored answers.

use crate::common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use arrow::array::{Array, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use cayenne::LastSmallFileCompactPath;
use cayenne::json_shred::{
    CayenneJsonKeyRewrite, JsonAnswer, JsonKeyColumn, JsonKeyColumnScan, JsonKeyScanTable,
    hidden_answer_column_name, hidden_column_name, stored_dictionary_type, top_level_value,
};
use cayenne::metadata::{CdcDurability, CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog, SlotAdvancer};
use common::TestFixture;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{DefaultTableSource, MemTable, TableProvider};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::aggregates::group_values::packs_group_keys;
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use datafusion_table_providers::util::column_reference::ColumnReference;
use datafusion_table_providers::util::on_conflict::OnConflict;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Registers `test_fn` on the object-native metastore, the only one whose tables
/// store JSON key columns and write repeating strings as dictionaries, with its
/// location on local disk so the checks below can open a table's data files
/// ([`TestFixture::local_data_dir`]). The generated test is named
/// `<test_fn>_object_native`.
macro_rules! test_on_object_native {
    ($test_fn:ident) => {
        paste::paste! {
            #[test]
            fn [<$test_fn _object_native>]() -> Result<(), String> {
                common::run_object_native_on_local_disk_blocking($test_fn)
            }
        }
    };
}

test_on_object_native!(json_keys_over_files_and_inline_rows);
test_on_object_native!(json_keys_over_inline_rows_that_change);
test_on_object_native!(json_keys_over_inline_rows_that_are_replaced);
test_on_object_native!(json_keys_over_inline_rows_hidden_by_the_memory_tier);
test_on_object_native!(json_keys_over_files_and_memory_tier);
test_on_object_native!(json_keys_over_a_table_widened_after_its_files);
test_on_object_native!(a_column_named_like_a_stored_key_column_is_refused);
test_on_object_native!(json_keys_stored_by_every_write_path);
test_with_backends!(cold_tier_files_of_a_sqlite_table_store_no_json_keys);
test_on_object_native!(json_key_answers_stored_in_some_files_and_not_others);
test_on_object_native!(json_key_group_by_reads_stored_dictionaries);
test_on_object_native!(json_key_group_by_reads_dictionaries_of_values_in_runs);
test_on_object_native!(plain_group_by_reads_stored_dictionaries);
test_on_object_native!(plain_group_by_reads_stored_dictionaries_without_cached_footers);
test_on_object_native!(plain_group_by_keeps_its_column_statistics);
test_on_object_native!(plain_group_by_keeps_a_maintained_aggregate);

/// `CayenneTableProviderBuilder::new` for a table in `fixture`'s data store.
fn builder_on(
    fixture: &TestFixture,
    catalog: Arc<dyn MetadataCatalog>,
    runtime_env: Arc<RuntimeEnv>,
) -> CayenneTableProviderBuilder {
    match &fixture.data_store.config {
        Some(config) => common::table_builder_on_store(catalog, runtime_env, config.clone()),
        None => CayenneTableProviderBuilder::new(catalog, runtime_env),
    }
}

/// `CayenneTableProvider::create_table` over `fixture`'s catalog, for a table in
/// its data store.
async fn create_table(
    fixture: &TestFixture,
    options: CreateTableOptions,
    runtime_env: Arc<RuntimeEnv>,
) -> TestResult<CayenneTableProvider> {
    Ok(builder_on(
        fixture,
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
        runtime_env,
    )
    .create(options)
    .await?)
}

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
    // Each key under the functions whose answers files store, whichever its
    // values' type: an answer stored for one function serves no other.
    "SELECT id, json_get_int(attributes, 'url.path'), json_get_float(attributes, 'url.path'), \
            json_get_bool(attributes, 'url.path'), json_get_str(attributes, 'http.response.status_code'), \
            json_get_float(attributes, 'http.response.status_code'), \
            json_get_bool(attributes, 'http.response.status_code') FROM {t}",
    "SELECT id, json_get_int(attributes, 'duration'), json_get_str(attributes, 'duration'), \
            json_get_str(attributes, 'flag'), json_get_int(attributes, 'flag'), \
            json_get_str(attributes, 'k8s.pod.name'), json_get_int(attributes, 'nested'), \
            json_get_str(attributes, 'arr') FROM {t}",
    // An answer and the key's text in one query.
    "SELECT json_get_int(attributes, 'http.response.status_code') AS s, \
            json_get_json(attributes, 'http.response.status_code') AS j, \
            json_as_text(attributes, 'http.response.status_code') AS t, count(*) FROM {t} \
     GROUP BY 1, 2, 3",
    // Filters on answers.
    "SELECT id, json_get_str(attributes, 'url.path') FROM {t} \
     WHERE json_get_int(attributes, 'http.response.status_code') = 404",
    "SELECT count(*) FROM {t} WHERE json_get_bool(attributes, 'flag') \
     AND json_get_float(attributes, 'duration') > 1.0",
    "SELECT json_get_str(attributes, 'url.path') AS p, \
            min(json_get_int(attributes, 'http.response.status_code')), \
            max(json_get_float(attributes, 'duration')), count(*) FROM {t} \
     WHERE json_get_str(attributes, 'url.path') IS NOT NULL GROUP BY 1",
    // Grouping on a string answer alone, beside a column the files do not store,
    // and beside an expression of a table column; NULL paths form a group.
    "SELECT json_get_str(attributes, 'url.path') AS p, count(*) FROM {t} GROUP BY 1",
    "SELECT json_get_str(attributes, 'url.path') AS p, id % 3 AS m, count(*), sum(ts) FROM {t} \
     GROUP BY 1, 2",
    "SELECT json_get_str(attributes, 'url.path'), count(*) FROM {t} \
     GROUP BY json_get_str(attributes, 'url.path')",
    // Aggregates other than count over the groups, and the grouped answer read by
    // an aggregate as well as grouped on.
    // (Groups of a few rows each, which `approx_percentile_cont` answers exactly
    // whatever order its partial states merge in.)
    "SELECT json_get_str(attributes, 'url.path') AS p, id % 64 AS m, min(id), max(ts), \
            approx_distinct(id), approx_percentile_cont(0.5) WITHIN GROUP (ORDER BY ts) \
     FROM {t} GROUP BY 1, 2",
    "SELECT json_get_str(attributes, 'url.path') AS p, max(json_get_str(attributes, 'url.path')), \
            count(DISTINCT json_get_str(attributes, 'url.path')) FROM {t} GROUP BY 1",
    "SELECT json_get_int(attributes, 'http.response.status_code') AS s, \
            min(json_get_str(attributes, 'url.path')), max(json_get_str(attributes, 'url.path')), \
            count(DISTINCT json_get_str(attributes, 'url.path')) FROM {t} GROUP BY 1",
    // The grouped answer in an expression, in HAVING, in ORDER BY with a limit,
    // and under DISTINCT.
    "SELECT upper(json_get_str(attributes, 'url.path')) AS u, count(*) FROM {t} GROUP BY 1",
    "SELECT json_get_str(attributes, 'url.path') AS p, count(*) AS c FROM {t} GROUP BY 1 \
     HAVING json_get_str(attributes, 'url.path') >= '/api' OR count(*) > 3",
    "SELECT json_get_str(attributes, 'url.path') AS p, count(*) AS c FROM {t} GROUP BY 1 \
     ORDER BY p NULLS FIRST LIMIT 3",
    "SELECT DISTINCT json_get_str(attributes, 'url.path') FROM {t}",
    "SELECT DISTINCT json_get_str(attributes, 'url.path'), \
            json_get_int(attributes, 'http.response.status_code') FROM {t}",
    // Comparisons with a literal, equality and range, and an IN list.
    "SELECT id FROM {t} WHERE json_get_str(attributes, 'url.path') = '/api/v1/items'",
    "SELECT count(*) FROM {t} WHERE json_get_str(attributes, 'url.path') <> '/api/v1/items'",
    "SELECT id FROM {t} WHERE json_get_str(attributes, 'url.path') IN ('/k', '/dup', '/a')",
    "SELECT json_get_str(attributes, 'url.path') AS p, count(*) FROM {t} \
     WHERE json_get_str(attributes, 'url.path') > '/b' GROUP BY 1",
    // A grouping set keeps grouping on the expanded strings.
    "SELECT json_get_str(attributes, 'url.path') AS p, \
            json_get_int(attributes, 'http.response.status_code') AS s, count(*) FROM {t} \
     GROUP BY GROUPING SETS ((json_get_str(attributes, 'url.path')), \
         (json_get_str(attributes, 'url.path'), json_get_int(attributes, 'http.response.status_code')), ())",
];

/// Queries over the table `{t}` of [`plain_schema`] grouping on its string
/// columns `service` (nullable, with empty strings) and `level` (NOT NULL), each
/// compared across the ways it is run.
const PLAIN_QUERIES: &[&str] = &[
    // One string column alone; NULLs and empty strings are distinct groups.
    "SELECT service, count(*) AS c FROM {t} GROUP BY 1",
    "SELECT service, count(*), min(id), max(id), sum(id) FROM {t} GROUP BY service",
    // A NOT NULL column.
    "SELECT level, count(*) FROM {t} GROUP BY level",
    // Two string columns; a string column beside an expression of another column.
    "SELECT service, level, count(*) FROM {t} GROUP BY 1, 2",
    "SELECT service, id % 3 AS m, count(*) FROM {t} GROUP BY 1, 2",
    "SELECT id % 3 AS m, level, count(*), min(service) FROM {t} GROUP BY 1, 2",
    // Beside a json_get_str answer, and over a json_get_int answer per group.
    "SELECT service, json_get_str(attributes, 'url.path') AS p, count(*) FROM {t} GROUP BY 1, 2",
    "SELECT service, count(d), sum(d), min(d), max(d) FROM \
     (SELECT service, json_get_int(attributes, 'http.response.status_code') AS d FROM {t}) \
     GROUP BY 1",
    // Filters on another column, and on the grouped column.
    "SELECT service, count(*) FROM {t} WHERE id % 2 = 0 GROUP BY 1",
    "SELECT service FROM {t} WHERE level = 'ERROR' GROUP BY service",
    "SELECT service, count(*) FROM {t} WHERE service <> 'auth' GROUP BY 1",
    "SELECT service, count(*) FROM {t} WHERE service IS NULL OR level = 'WARN' GROUP BY 1",
    // An aggregate reading the grouped column, or the other string column.
    "SELECT service, max(service), min(level) FROM {t} GROUP BY 1",
    "SELECT service, count(DISTINCT level) FROM {t} GROUP BY 1",
    // The grouped column in an expression, in HAVING, in ORDER BY with a limit,
    // under DISTINCT, in a subquery, and through a table alias.
    "SELECT upper(service) AS u, count(*) FROM {t} GROUP BY 1",
    "SELECT service, count(*) AS c FROM {t} GROUP BY 1 HAVING service >= 'c' OR count(*) > 400",
    "SELECT service, count(*) AS c FROM {t} GROUP BY 1 ORDER BY service NULLS FIRST LIMIT 4",
    "SELECT DISTINCT service FROM {t}",
    "SELECT DISTINCT service, level FROM {t}",
    "SELECT count(*), sum(c) FROM (SELECT service, count(*) AS c FROM {t} GROUP BY service) s",
    "SELECT x.service, count(*) FROM {t} x GROUP BY x.service",
    // A grouping set keeps grouping on the strings.
    "SELECT service, level, count(*) FROM {t} \
     GROUP BY GROUPING SETS ((service), (service, level), ())",
];

/// The services of the first file's rows.
const SERVICES_FIRST: [&str; 8] = [
    "checkout", "cart", "payments", "catalog", "search", "auth", "shipping", "",
];
/// The services of the second file's rows: some of the first's, in another
/// order, and others.
const SERVICES_SECOND: [&str; 6] = ["auth", "ünïcode", "cart", "email", "", "frontend"];
/// The services of the inline rows: one no file holds.
const SERVICES_INLINE: [&str; 3] = ["inline-only", "cart", "email"];

fn plain_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("service", DataType::Utf8, true),
        Field::new("level", DataType::Utf8, false),
        Field::new("attributes", DataType::Utf8, true),
    ]))
}

/// Rows `ids` of [`plain_schema`]: services picked from `services`, NULL in about
/// one row in sixteen; one of four levels; HTTP logs attributes.
fn plain_rows(
    ids: std::ops::Range<i64>,
    seed: u64,
    services: &[String],
) -> TestResult<RecordBatch> {
    let mut rng = Rng(seed);
    let rows = usize::try_from(ids.end - ids.start)?;
    let service: StringArray = (0..rows)
        .map(|_| (rng.below(16) != 0).then(|| rng.pick(services).clone()))
        .collect();
    let level: StringArray = (0..rows)
        .map(|_| Some(*rng.pick(&["INFO", "WARN", "ERROR", "DEBUG"])))
        .collect();
    let docs = logs_documents(seed, rows, Profile::Http);
    Ok(RecordBatch::try_new(
        plain_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(service),
            Arc::new(level),
            Arc::new(docs.iter().map(Option::as_deref).collect::<StringArray>()),
        ],
    )?)
}

/// A `GROUP BY` of a string column every file stores as a dictionary of at most
/// 2,048 values groups on the dictionary the scan returns for it, and answers as
/// the oracle does in the names and types it has without the rule: over two
/// appended files with different dictionaries (an append at the default
/// encoding level stores a string column of few values as one) and the inline
/// rows. The first plan, made before any scan cached the files' footers, groups
/// on the strings. A file storing the column without a dictionary beside them,
/// or a table one of whose files stores it as a dictionary of more values,
/// groups on the strings again. An empty table answers alike either way.
async fn plain_group_by_reads_stored_dictionaries(fixture: TestFixture) -> TestResult {
    let schema = plain_schema();
    let create = |name: &str| {
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
    };
    // The encoding of each chunk of `column` in the files under the table
    // directory `name` that are not in `before`.
    let encodings_of = |name: &str, column: &str, before: &BTreeSet<PathBuf>| {
        let name = name.to_string();
        let column = column.to_string();
        let before = before.clone();
        let fixture = &fixture;
        async move {
            let dir = fixture.local_data_dir(&name).await?;
            let mut encodings = BTreeSet::new();
            for path in vortex_files(&dir).await? {
                if before.contains(&path) {
                    continue;
                }
                for chunk in column_chunks(&path)
                    .await?
                    .get(&column)
                    .into_iter()
                    .flatten()
                {
                    encodings.insert(chunk.encoding_id().to_string());
                }
            }
            TestResult::Ok(encodings)
        }
    };
    let owned = |services: &[&str]| services.iter().map(ToString::to_string).collect::<Vec<_>>();
    let table = Arc::new(create("plain_dictionaries").await?);
    let table_id = fixture
        .catalog
        .get_table("plain_dictionaries")
        .await?
        .table_id;
    let first = plain_rows(0..3000, 51, &owned(&SERVICES_FIRST))?;
    let second = plain_rows(3000..6000, 52, &owned(&SERVICES_SECOND))?;
    let inline = plain_rows(6000..6060, 53, &owned(&SERVICES_INLINE))?;
    common::insert_batch(&table, first.clone()).await?;
    common::insert_batch(&table, second.clone()).await?;
    common::insert_batch(&table, inline.clone()).await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        60,
        "precondition: the third write must be inline"
    );
    // The JSON documents, whose values seldom repeat, keep the level's Zstd.
    let documents = encodings_of("plain_dictionaries", "attributes", &BTreeSet::new()).await?;
    assert!(
        !documents.is_empty() && !documents.contains("vortex.dict"),
        "appends at the default level must not store the attributes column as dictionaries: {documents:?}"
    );
    for column in ["service", "level"] {
        let encodings = encodings_of("plain_dictionaries", column, &BTreeSet::new()).await?;
        assert!(
            encodings.iter().all(|encoding| encoding == "vortex.dict") && !encodings.is_empty(),
            "appends at the default level must store the {column} column as dictionaries: {encodings:?}"
        );
    }

    let served = session(Rewrite::Served)?;
    served.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let per_service = "SELECT service, count(*) AS c FROM t GROUP BY 1";
    let per_level = "SELECT level, count(*) AS c FROM t GROUP BY 1";
    let both = "SELECT service, level, count(*) AS c FROM t GROUP BY 1, 2";
    assert!(
        !groups_on_a_dictionary(&served, per_service).await?,
        "before any scan cached the files' footers, the plan groups on the strings"
    );
    // The first query captures the scan view, and caches the footers, that the
    // next one plans from.
    served.sql(per_service).await?.collect().await?;
    // A dictionary of the type the table reads the columns in.
    let string_type = table
        .schema()
        .field_with_name("service")?
        .data_type()
        .clone();
    let dictionary = stored_dictionary_type(string_type.clone());
    for sql in [per_service, per_level, both] {
        let plan = served.sql(sql).await?.create_physical_plan().await?;
        let groups = aggregate_group_types(&plan)?;
        assert!(
            !groups.is_empty()
                && groups
                    .iter()
                    .all(|types| types.iter().all(|data_type| *data_type == dictionary)),
            "{sql}: every aggregate must group on the columns' dictionaries, not on expanded strings: {groups:?}\n{}",
            displayable(plan.as_ref()).indent(true)
        );
    }
    // Two dictionaries, and a dictionary beside an integer, in either order:
    // keys the aggregate packs into one integer.
    assert_packs_group_keys(&served, both, &[dictionary.clone(), dictionary.clone()]).await?;
    let by_bucket = "SELECT service, id % 3 AS m, count(*) AS c FROM t GROUP BY 1, 2";
    assert_packs_group_keys(&served, by_bucket, &[dictionary.clone(), DataType::Int64]).await?;
    let bucket_first = "SELECT id % 3 AS m, level, count(*) AS c FROM t GROUP BY 1, 2";
    assert_packs_group_keys(
        &served,
        bucket_first,
        &[DataType::Int64, dictionary.clone()],
    )
    .await?;
    let fields = output_fields(&served, both).await?;
    assert_eq!(
        fields,
        vec![
            ("service".to_string(), string_type.clone(), true),
            ("level".to_string(), string_type, false),
            ("c".to_string(), DataType::Int64, false),
        ],
        "the result keeps the columns' types and nullability"
    );
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.clone(), second.clone(), inline.clone()])?,
        PLAIN_QUERIES,
    )
    .await?;

    // A file whose services never repeat stores them without a dictionary, beside
    // the files that store them as dictionaries.
    let unique: Vec<String> = (0..3000).map(|i| format!("unique-{i:05}")).collect();
    let distinct = {
        let base = plain_rows(6060..9060, 56, &owned(&SERVICES_FIRST))?;
        let mut columns = base.columns().to_vec();
        columns[1] = Arc::new(
            unique
                .iter()
                .map(|s| Some(s.as_str()))
                .collect::<StringArray>(),
        );
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };
    let before: BTreeSet<PathBuf> =
        vortex_files(&fixture.local_data_dir("plain_dictionaries").await?)
            .await?
            .into_iter()
            .collect();
    common::insert_batch(&table, distinct.clone()).await?;
    let encodings = encodings_of("plain_dictionaries", "service", &before).await?;
    assert!(
        !encodings.is_empty() && !encodings.contains("vortex.dict"),
        "precondition: the new file stores the services without a dictionary: {encodings:?}"
    );
    served.sql(per_service).await?.collect().await?;
    assert!(
        !groups_on_a_dictionary(&served, per_service).await?,
        "a file storing the services without a dictionary must turn the dictionary off"
    );
    assert!(
        groups_on_a_dictionary(&served, per_level).await?,
        "the levels every file still stores as dictionaries keep it"
    );
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.clone(), second, inline, distinct])?,
        PLAIN_QUERIES,
    )
    .await?;

    // A file storing the services as a dictionary of more than 2,048 values: its
    // first block's few services make the writer choose a dictionary for the
    // column, and the 2,500 services after it, four rows each, all go into it.
    let large_table = Arc::new(create("plain_dictionaries_large").await?);
    common::insert_batch(&large_table, first.clone()).await?;
    let many: Vec<String> = (0..2500).map(|i| format!("service-{i:04}")).collect();
    let mut rng = Rng(54);
    let mut large: Vec<String> = many
        .iter()
        .flat_map(|service| std::iter::repeat_n(service.clone(), 4))
        .collect();
    for i in (1..large.len()).rev() {
        let j = rng.below(i + 1);
        large.swap(i, j);
    }
    let large_rows = {
        let head = 8192;
        let base = plain_rows(
            3000..3000 + i64::try_from(head + large.len())?,
            55,
            &owned(&SERVICES_FIRST),
        )?;
        let services: StringArray = base
            .column(1)
            .as_string::<i32>()
            .iter()
            .take(head)
            .map(|service| service.map(str::to_string))
            .chain(large.iter().map(|service| Some(service.clone())))
            .collect();
        let mut columns = base.columns().to_vec();
        columns[1] = Arc::new(services);
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };
    let before: BTreeSet<PathBuf> =
        vortex_files(&fixture.local_data_dir("plain_dictionaries_large").await?)
            .await?
            .into_iter()
            .collect();
    common::insert_batch(&large_table, large_rows.clone()).await?;
    let encodings = encodings_of("plain_dictionaries_large", "service", &before).await?;
    assert!(
        encodings.iter().all(|encoding| encoding == "vortex.dict") && !encodings.is_empty(),
        "precondition: the new file stores the services as a dictionary: {encodings:?}"
    );
    let served_large = session(Rewrite::Served)?;
    served_large.register_table("t", Arc::clone(&large_table) as Arc<dyn TableProvider>)?;
    served_large.sql(per_service).await?.collect().await?;
    assert!(
        !groups_on_a_dictionary(&served_large, per_service).await?,
        "a file storing the services as a dictionary of more than 2,048 values must turn the dictionary off"
    );
    assert!(
        groups_on_a_dictionary(&served_large, per_level).await?,
        "the levels both files store as small dictionaries keep it"
    );
    assert_rewrite_changes_no_answer(
        large_table,
        oracle(&schema, vec![first, large_rows])?,
        PLAIN_QUERIES,
    )
    .await?;

    // An empty table: no rows, in the types the query has without the rule.
    let empty = Arc::new(create("plain_dictionaries_empty").await?);
    let reference = session(Rewrite::Off)?;
    reference.register_table("t", Arc::clone(&empty) as Arc<dyn TableProvider>)?;
    for query in PLAIN_QUERIES {
        let sql = query.replace("{t}", "t");
        let expected = sorted_rows(&reference, &sql).await?;
        let fields = output_fields(&reference, &sql).await?;
        for rewrite in REWRITES {
            let ctx = session(rewrite)?;
            ctx.register_table("t", Arc::clone(&empty) as Arc<dyn TableProvider>)?;
            assert_eq!(
                sorted_rows(&ctx, &sql).await?,
                expected,
                "{rewrite:?}: {sql}"
            );
            assert_eq!(
                output_fields(&ctx, &sql).await?,
                fields,
                "{rewrite:?}: {sql}"
            );
        }
    }
    Ok(())
}

/// A process that opens a table takes its files' statistics, and the columns
/// each stores as dictionaries, from the records their writer committed with
/// them, without reading any footer, and the runtime need not hold a footer a
/// scan read: a scan keeps none for a small file or one whose last bytes hold
/// row data, reads none for a file it prunes, and the cache may evict one. A
/// `GROUP BY` of a string column every file stores as a dictionary still groups
/// on the dictionaries there, and answers as the oracle does.
async fn plain_group_by_reads_stored_dictionaries_without_cached_footers(
    fixture: TestFixture,
) -> TestResult {
    let name = "dictionaries_without_footers";
    let schema = plain_schema();
    let writer_env = Arc::new(RuntimeEnv::default());
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            Arc::clone(&writer_env),
        )
        .await?,
    );
    let owned = |services: &[&str]| services.iter().map(ToString::to_string).collect::<Vec<_>>();
    let first = plain_rows(0..3000, 61, &owned(&SERVICES_FIRST))?;
    let second = plain_rows(3000..6000, 62, &owned(&SERVICES_SECOND))?;
    common::insert_batch(&table, first.clone()).await?;
    common::insert_batch(&table, second.clone()).await?;
    let files = vortex_files(&fixture.local_data_dir(name).await?).await?;
    assert_eq!(
        files.len(),
        2,
        "precondition: each append writes one file: {files:?}"
    );
    for file in &files {
        for column in ["service", "level"] {
            let encodings: BTreeSet<String> = column_chunks(file)
                .await?
                .get(column)
                .into_iter()
                .flatten()
                .map(|chunk| chunk.encoding_id().to_string())
                .collect();
            assert!(
                !encodings.is_empty() && encodings.iter().all(|encoding| encoding == "vortex.dict"),
                "precondition: {} stores the {column} column as dictionaries: {encodings:?}",
                file.display()
            );
        }
    }

    let per_service = "SELECT service, count(*) AS c FROM t GROUP BY 1";
    let per_level = "SELECT level, count(*) AS c FROM t GROUP BY 1";
    let both = "SELECT service, level, count(*) AS c FROM t GROUP BY 1, 2";
    let expected = SessionContext::new();
    expected.register_table("t", Arc::new(oracle(&schema, vec![first, second])?))?;

    // The writer recorded both files' statistics with them, so its scan reads
    // no footer either.
    let writer = served_session_on(Arc::clone(&writer_env))?;
    writer.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    writer.sql(per_service).await?.collect().await?;
    assert_eq!(
        table.scan_file_statistics_counters().footer_reads,
        0,
        "precondition: the writer's scan reads no footer"
    );

    // Another process: a catalog connection and a runtime of its own.
    let catalog = common::fixture_catalog(fixture.connection_string()).await?;
    catalog.init().await?;
    let reader_env = Arc::new(RuntimeEnv::default());
    let reopened = Arc::new(
        builder_on(
            &fixture,
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            Arc::clone(&reader_env),
        )
        .open(name)
        .await?,
    );
    let reader = served_session_on(Arc::clone(&reader_env))?;
    reader.register_table("t", Arc::clone(&reopened) as Arc<dyn TableProvider>)?;
    assert_eq!(
        sorted_rows(&reader, per_service).await?,
        sorted_rows(&expected, per_service).await?,
        "{per_service}"
    );
    let counters = reopened.scan_file_statistics_counters();
    assert_eq!(
        (counters.persisted_hits, counters.footer_reads),
        (2, 0),
        "the reader's first scan must take both files' statistics from their records: {counters:?}"
    );
    // Whatever footers that scan kept, the runtime holds none now.
    let footers = reader_env.cache_manager.get_file_metadata_cache();
    footers.clear();
    assert_eq!(footers.len(), 0, "precondition: no footer is cached");

    let dictionary = stored_dictionary_type(
        reopened
            .schema()
            .field_with_name("service")?
            .data_type()
            .clone(),
    );
    for sql in [per_service, per_level, both] {
        let plan = reader.sql(sql).await?.create_physical_plan().await?;
        let groups = aggregate_group_types(&plan)?;
        assert!(
            !groups.is_empty()
                && groups
                    .iter()
                    .all(|types| types.iter().all(|data_type| *data_type == dictionary)),
            "{sql}: with no footer cached, every aggregate must still group on the columns' dictionaries: {groups:?}\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        assert_eq!(
            sorted_rows(&reader, sql).await?,
            sorted_rows(&expected, sql).await?,
            "{sql}"
        );
    }
    Ok(())
}

/// A `GROUP BY` of a string column the scan returns as the files' dictionary
/// plans as it does without the rule. The dictionary column has the column's
/// statistics, table-wide and in every partition: its NULL and distinct counts,
/// and its bounds as dictionary values. So the aggregate above it estimates its
/// few groups rather than its input's rows, as it does without the rule; the
/// cast back to the column's type keeps the statistics a join above it reads;
/// and a join of the groups with a table of a thousand rows collects the groups
/// into one hash table, as it does without the rule, rather than partitioning
/// both sides and building from the other table. Both a column with NULLs, which
/// form a group of their own, and one without are grouped on, by a scan that
/// returns the files' dictionaries and by one that computes the dictionary above
/// a plain scan. The answers are the oracle's.
async fn plain_group_by_keeps_its_column_statistics(fixture: TestFixture) -> TestResult {
    use datafusion::common::ColumnStatistics;
    use datafusion::common::stats::Precision;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};

    let schema = plain_schema();
    let create = |name: &str| {
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
    };
    let owned = |services: &[&str]| services.iter().map(ToString::to_string).collect::<Vec<_>>();
    let grouped = Arc::new(create("grouped_statistics").await?);
    let first = plain_rows(0..3000, 61, &owned(&SERVICES_FIRST))?;
    let second = plain_rows(3000..6000, 62, &owned(&SERVICES_SECOND))?;
    common::insert_batch(&grouped, first.clone()).await?;
    common::insert_batch(&grouped, second.clone()).await?;
    let joined = Arc::new(create("joined_statistics").await?);
    let other = plain_rows(0..1000, 63, &owned(&SERVICES_SECOND))?;
    common::insert_batch(&joined, other.clone()).await?;
    // A write's statistics are maintained after it: let them settle, so that
    // every plan below reads the same ones.
    grouped.drain_in_flight_maintenance().await?;
    joined.drain_in_flight_maintenance().await?;
    for column in ["service", "level"] {
        let mut encodings = BTreeSet::new();
        for path in vortex_files(&fixture.local_data_dir("grouped_statistics").await?).await? {
            for chunk in column_chunks(&path)
                .await?
                .get(column)
                .into_iter()
                .flatten()
            {
                encodings.insert(chunk.encoding_id().to_string());
            }
        }
        assert!(
            !encodings.is_empty() && encodings.iter().all(|encoding| encoding == "vortex.dict"),
            "precondition: the files store the {column} column as dictionaries: {encodings:?}"
        );
    }

    // Joins collect a side into one hash table only below 100 rows (or 1 KiB):
    // a few groups, but not the thousand rows of the other table.
    let config = || {
        SessionConfig::new()
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                1024,
            )
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                100,
            )
    };
    let reference = session_with_config(Rewrite::Off, config())?;
    let mut rewritten = Vec::new();
    for rewrite in [Rewrite::Served, Rewrite::ComputedDictionary] {
        rewritten.push((rewrite, session_with_config(rewrite, config())?));
    }
    for ctx in std::iter::once(&reference).chain(rewritten.iter().map(|(_, ctx)| ctx)) {
        ctx.register_table("t", Arc::clone(&grouped) as Arc<dyn TableProvider>)?;
        ctx.register_table("o", Arc::clone(&joined) as Arc<dyn TableProvider>)?;
    }
    let oracle_ctx = session(Rewrite::Off)?;
    oracle_ctx.register_table(
        "t",
        Arc::new(oracle(&schema, vec![first.clone(), second.clone()])?),
    )?;
    oracle_ctx.register_table("o", Arc::new(oracle(&schema, vec![other])?))?;
    // The first query caches the footers the served rule plans from.
    for (_, ctx) in &rewritten {
        ctx.sql("SELECT service, level, count(*) FROM t GROUP BY 1, 2")
            .await?
            .collect()
            .await?;
    }

    // Each node of `plan`, outermost first.
    let nodes = |plan: &Arc<dyn ExecutionPlan>| {
        let mut found = Vec::new();
        let mut pending = vec![Arc::clone(plan)];
        while let Some(node) = pending.pop() {
            pending.extend(node.children().into_iter().rev().cloned());
            found.push(node);
        }
        found
    };
    // The statistics of `plan`'s output, in all its partitions or one.
    let statistics = |plan: &Arc<dyn ExecutionPlan>, partition: Option<usize>| {
        StatisticsContext::new().compute(
            plan.as_ref(),
            &StatisticsArgs::new().with_partition(partition),
        )
    };
    // The input of `plan`'s first aggregate step, and the column of it the step
    // groups on.
    let grouped_input = |plan: &Arc<dyn ExecutionPlan>| -> TestResult<_> {
        let partial = nodes(plan)
            .into_iter()
            .rev()
            .find(|node| node.downcast_ref::<AggregateExec>().is_some())
            .ok_or("the plan aggregates")?;
        let aggregate = partial
            .downcast_ref::<AggregateExec>()
            .ok_or("an aggregate")?;
        let [(group, _)] = aggregate.group_expr().expr() else {
            return Err("the aggregate groups on one column".into());
        };
        let group = group
            .downcast_ref::<datafusion::physical_expr::expressions::Column>()
            .ok_or("the aggregate groups on a column of its input")?;
        TestResult::Ok((Arc::clone(aggregate.input()), group.index()))
    };
    // `plan` with each node's statistics.
    let render = |plan: &Arc<dyn ExecutionPlan>| {
        displayable(plan.as_ref())
            .set_show_statistics(true)
            .indent(true)
            .to_string()
    };
    // The statistics of a string column's values as a dictionary of `dictionary`:
    // the same NULL and distinct counts, the bounds as dictionary values, the
    // size in bytes as an estimate, and no sum.
    let packed = |stats: &ColumnStatistics, dictionary: &DataType| ColumnStatistics {
        null_count: stats.null_count,
        distinct_count: stats.distinct_count,
        min_value: stats
            .min_value
            .cast_to(dictionary)
            .unwrap_or(Precision::Absent),
        max_value: stats
            .max_value
            .cast_to(dictionary)
            .unwrap_or(Precision::Absent),
        sum_value: Precision::Absent,
        byte_size: stats.byte_size.to_inexact(),
    };

    for column in ["service", "level"] {
        let hidden = cayenne::json_shred::hidden_dictionary_column_name(column);
        // The groups: each value, and NULL when there is one.
        let mut values = BTreeSet::new();
        let mut nulls = false;
        for batch in [&first, &second] {
            let array = batch.column(schema.index_of(column)?).as_string::<i32>();
            for value in array {
                match value {
                    Some(value) => {
                        values.insert(value.to_string());
                    }
                    None => nulls = true,
                }
            }
        }
        let groups = values.len() + usize::from(nulls);
        assert_eq!(
            nulls,
            column == "service",
            "precondition: only the services hold NULLs"
        );

        let grouping = format!("SELECT {column}, count(*) AS c FROM t GROUP BY {column}");
        let reference_plan = reference
            .sql(&grouping)
            .await?
            .create_physical_plan()
            .await?;
        let reference_nodes = nodes(&reference_plan);
        let (reference_scan, reference_column) = grouped_input(&reference_plan)?;
        let reference_scan = &reference_scan;
        assert_eq!(
            reference_scan.name(),
            "CayenneAccelerationExec",
            "{column}: without the rule, the aggregate reads the scan:\n{}",
            render(&reference_plan)
        );
        let reference_stats = statistics(reference_scan, None)?;
        let source = &reference_stats.column_statistics[reference_column];
        // The plan without the rule has the statistics the aggregate's estimate
        // takes; without them the comparisons below would compare nothing.
        assert_eq!(
            source.distinct_count,
            Precision::Inexact(values.len()),
            "{column}: the scan without the rule knows the column's distinct values"
        );
        assert!(
            source.null_count.get_value().is_some()
                && source.min_value.get_value().is_some()
                && source.max_value.get_value().is_some(),
            "{column}: the scan without the rule knows the column's NULLs and bounds: {source:?}"
        );
        let reference_aggregate = reference_nodes
            .iter()
            .find(|node| node.downcast_ref::<AggregateExec>().is_some())
            .ok_or("the plan without the rule aggregates")?;
        let reference_aggregate = statistics(reference_aggregate, None)?;
        // (Its final step, whose input no longer counts NULLs, leaves the NULL
        // group out.)
        assert!(
            matches!(
                reference_aggregate.num_rows,
                Precision::Inexact(rows) if (values.len()..=groups).contains(&rows)
            ),
            "{column}: without the rule, the aggregate estimates its {groups} groups, not its input's rows: {:?}\n{}",
            reference_aggregate.num_rows,
            render(&reference_plan)
        );

        for (rewrite, ctx) in &rewritten {
            let plan = ctx.sql(&grouping).await?.create_physical_plan().await?;
            let rendered = render(&plan);
            let plan_nodes = nodes(&plan);
            // The rule fired: the plan reads the column's dictionary and groups on it.
            let (scan, index) = grouped_input(&plan)?;
            let reads_dictionary =
                |scans: Vec<Vec<String>>| scans.iter().any(|columns| columns.contains(&hidden));
            assert!(
                reads_dictionary(rewritten_scans(ctx, &grouping).await?)
                    && matches!(
                        scan.schema().field(index).data_type(),
                        DataType::Dictionary(..)
                    ),
                "{rewrite:?} {column}: the aggregate reads the column's dictionary:\n{rendered}"
            );
            assert!(
                aggregate_group_types(&plan)?
                    .iter()
                    .flatten()
                    .any(|data_type| matches!(data_type, DataType::Dictionary(..))),
                "{rewrite:?} {column}: the aggregate groups on the dictionary:\n{rendered}"
            );
            let dictionary = scan.schema().field(index).data_type().clone();

            // Table-wide and in each partition, the dictionary has the column's
            // statistics. (These files' partitions carry no column statistics of
            // their own, so each partition's are unknown with the rule and without
            // it; the table-wide ones are known, as checked above.)
            let partitions = scan.properties().output_partitioning().partition_count();
            assert_eq!(
                partitions,
                reference_scan
                    .properties()
                    .output_partitioning()
                    .partition_count(),
                "{rewrite:?} {column}: both scans read the same partitions"
            );
            for partition in std::iter::once(None).chain((0..partitions).map(Some)) {
                let expected = packed(
                    &statistics(reference_scan, partition)?.column_statistics[reference_column],
                    &dictionary,
                );
                let got = statistics(&scan, partition)?.column_statistics[index].clone();
                assert_eq!(
                    got, expected,
                    "{rewrite:?} {column}: the dictionary's statistics in partition {partition:?} must be the column's\n{rendered}"
                );
            }

            // The rewritten scan's table reports the same, as the table's own
            // statistics of the column.
            let optimized = ctx.sql(&grouping).await?.into_optimized_plan()?;
            let mut providers = Vec::new();
            optimized.apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node
                    && let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
                    && source.table_provider.is::<JsonKeyScanTable>()
                {
                    providers.push(Arc::clone(&source.table_provider));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            let [provider] = providers.as_slice() else {
                return Err(format!("{rewrite:?} {column}: one rewritten scan").into());
            };
            let table_stats = grouped.statistics().ok_or("the table reports statistics")?;
            let provider_stats = provider
                .statistics()
                .ok_or("the rewritten scan's table reports statistics")?;
            assert_eq!(
                provider_stats.column_statistics[provider.schema().index_of(&hidden)?],
                packed(
                    &table_stats.column_statistics[grouped.schema().index_of(column)?],
                    &dictionary
                ),
                "{rewrite:?} {column}: the rewritten scan's table reports the column's statistics for its dictionary"
            );
            assert!(
                table_stats.column_statistics[grouped.schema().index_of(column)?]
                    .null_count
                    .get_value()
                    .is_some(),
                "{rewrite:?} {column}: the table knows the column's NULLs"
            );

            // So the aggregate estimates its groups.
            let aggregate = plan_nodes
                .iter()
                .find(|node| node.downcast_ref::<AggregateExec>().is_some())
                .ok_or("the plan aggregates")?;
            let aggregate = statistics(aggregate, None)?;
            assert_eq!(
                aggregate.num_rows, reference_aggregate.num_rows,
                "{rewrite:?} {column}: the aggregate over the dictionary estimates its groups as it does without the rule\n{rendered}"
            );
        }

        // A join of the groups with the other table.
        let probe = format!(
            "SELECT s.{column}, s.c, count(*) AS n \
             FROM (SELECT {column}, count(*) AS c FROM t GROUP BY {column}) s \
             JOIN o ON o.{column} = s.{column} GROUP BY s.{column}, s.c"
        );
        let expected = sorted_rows(&oracle_ctx, &probe).await?;
        assert!(!expected.is_empty(), "{probe}: the oracle returned no rows");
        // The hash join: its mode, whether it builds from the groups, and its
        // statistics.
        let join_of = |plan: &Arc<dyn ExecutionPlan>| -> TestResult<_> {
            let rendered = render(plan);
            let join = nodes(plan)
                .into_iter()
                .find(|node| node.downcast_ref::<HashJoinExec>().is_some())
                .ok_or_else(|| format!("{probe}: no hash join:\n{rendered}"))?;
            let hash_join = join.downcast_ref::<HashJoinExec>().ok_or("a hash join")?;
            let builds_from_groups = nodes(hash_join.left())
                .iter()
                .any(|node| node.downcast_ref::<AggregateExec>().is_some());
            let stats = statistics(&join, None)?;
            Ok((
                *hash_join.partition_mode(),
                builds_from_groups,
                stats.num_rows,
                stats.column_statistics.clone(),
                rendered,
            ))
        };
        let reference_plan = reference.sql(&probe).await?.create_physical_plan().await?;
        let (mode, builds_from_groups, rows, columns, rendered) = join_of(&reference_plan)?;
        assert!(
            mode == PartitionMode::CollectLeft && builds_from_groups,
            "{column}: without the rule, the join collects the groups:\n{rendered}"
        );
        assert_eq!(
            sorted_rows(&reference, &probe).await?,
            expected,
            "{probe}: without the rule"
        );
        for (rewrite, ctx) in &rewritten {
            let plan = ctx.sql(&probe).await?.create_physical_plan().await?;
            let (got_mode, got_builds_from_groups, got_rows, got_columns, got_rendered) =
                join_of(&plan)?;
            assert!(
                rewritten_scans(ctx, &probe)
                    .await?
                    .iter()
                    .any(|columns| columns.contains(&hidden)),
                "{rewrite:?} {column}: the join's groups read the dictionary:\n{got_rendered}"
            );
            assert!(
                got_mode == PartitionMode::CollectLeft && got_builds_from_groups,
                "{rewrite:?} {column}: the join collects the groups, as it does without the rule (mode {got_mode:?}):\n{got_rendered}\nwithout the rule:\n{rendered}"
            );
            assert_eq!(
                (got_rows, &got_columns),
                (rows, &columns),
                "{rewrite:?} {column}: the join's estimate and its columns' statistics are those without the rule:\n{got_rendered}\nwithout the rule:\n{rendered}"
            );
            assert_eq!(
                sorted_rows(ctx, &probe).await?,
                expected,
                "{rewrite:?}: {probe}"
            );
        }
    }

    Ok(())
}

/// A table that maintains an aggregate grouping on one of its string columns
/// answers that aggregate from its maintained state whether or not its files
/// store the column as a dictionary: the rule does not read the column as a
/// dictionary, which would hide the aggregate's scan from the maintained
/// aggregate rewrite. Its answers are the oracle's.
async fn plain_group_by_keeps_a_maintained_aggregate(fixture: TestFixture) -> TestResult {
    use cayenne::maintained_aggregate::{
        MaintainedAggregateExpr, MaintainedAggregateFunction, MaintainedAggregateSpec,
    };
    use cayenne::optimizer_rules::CayenneMaintainedAggregateRewriter;

    let schema = plain_schema();
    let table = Arc::new(
        builder_on(
            &fixture,
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            shared_runtime_env(),
        )
        .with_maintained_aggregates(vec![MaintainedAggregateSpec {
            group_by: vec!["service".to_string()],
            aggregates: vec![MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Sum,
                column: Some("id".to_string()),
            }],
            filter: None,
        }])
        .create(CreateTableOptions {
            table_name: "plain_maintained".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture.data_store.base_path("plain_maintained"),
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
    let services: Vec<String> = SERVICES_FIRST.iter().map(ToString::to_string).collect();
    let first = plain_rows(0..3000, 61, &services)?;
    let second = plain_rows(3000..6000, 62, &services)?;
    cdc_apply(&table, first.clone()).await?;
    cdc_apply(&table, second.clone()).await?;
    assert!(
        table.checkpoint_mem_tier().await? > 0,
        "precondition: the rows must move into files"
    );
    let mut encodings = BTreeSet::new();
    for path in vortex_files(&fixture.local_data_dir("plain_maintained").await?).await? {
        for chunk in column_chunks(&path)
            .await?
            .get("service")
            .into_iter()
            .flatten()
        {
            encodings.insert(chunk.encoding_id().to_string());
        }
    }
    assert!(
        encodings.contains("vortex.dict"),
        "precondition: the files store the services as dictionaries: {encodings:?}"
    );

    let mut state = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_runtime_env(shared_runtime_env())
        .with_default_features()
        .with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()))
        .with_physical_optimizer_rule(Arc::new(CayenneMaintainedAggregateRewriter::new()))
        .build();
    datafusion_functions_json::register_all(&mut state)?;
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let sql = "SELECT service, sum(id) AS s FROM t GROUP BY service";
    // Cache the footers the rule decides from.
    ctx.sql(sql).await?.collect().await?;
    ctx.sql("SELECT level, count(*) FROM t GROUP BY 1")
        .await?
        .collect()
        .await?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        rendered.contains("MaintainedAggregateExec"),
        "the maintained aggregate must answer the query:\n{rendered}"
    );
    let reference = session(Rewrite::Off)?;
    reference.register_table("oracle", Arc::new(oracle(&schema, vec![first, second])?))?;
    assert_eq!(
        sorted_rows(&ctx, sql).await?,
        sorted_rows(&reference, &sql.replace(" t ", " oracle ")).await?
    );
    Ok(())
}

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

/// `url.path` values: plain, escaped (decoded by the value functions), and a JSON
/// `null`, last, which [`Profile::Clean`] leaves out.
const PATHS: [&str; 8] = [
    "\"/a\"",
    "\"/api/v1/items\"",
    "\"/api/v1/items/with/a/value/longer/than/a/view\"",
    "\"/esc\\\"aped\\\\path\"",
    "\"\\/api\\/v1\\/slashes\"",
    "\"\\u00e9t\\u00e9 \\ud83d\\ude00\"",
    // A string `json_get_int` and `json_get_float` parse.
    "\"12\"",
    "null",
];
/// Status codes, with the spellings `json_get_int` reads and the ones it does not:
/// integers at and beyond the `i64` bounds and the value functions' digit limit,
/// `-0`, integral and fractional floats, an exponent, a numeric string.
const STATUSES: [&str; 13] = [
    "200",
    "404",
    "500",
    "-1",
    "9223372036854775807",
    "-9223372036854775808",
    "9223372036854775808",
    "999999999999999999",
    "-0",
    "1.0",
    "2.5",
    "1e2",
    "\"404\"",
];
/// Durations: integers, decimals inside and beyond the value functions' digit
/// limit, negative zero, an exponent.
const DURATIONS: [&str; 9] = [
    "1.5",
    "-0.0",
    "1e5",
    "3",
    "0.25",
    "-3.75",
    "123456789012.345",
    "12345678901234567.5",
    "2.0",
];
/// Flags: booleans, `null`, and strings `json_get_bool` parses or does not.
const FLAGS: [&str; 5] = ["true", "false", "null", "\"true\"", "\"no\""];

/// Values of other JSON types a string-valued key holds now and then: numbers,
/// booleans, an object, an array, a numeric string. `json_get_str` answers them
/// NULL, `json_as_text` with their text, and the typed functions each their own
/// way, so a stored answer of the wrong function differs from the right one.
const ODD_VALUES: [&str; 8] = [
    "404",
    "-7",
    "1.5",
    "true",
    "false",
    "{\"p\": \"/x\"}",
    "[\"/x\", 1]",
    "\"12\"",
];

/// A path as most logs spell it: one of [`PATHS`], and about one in twenty times
/// one of [`ODD_VALUES`], so a file's head is still nearly all strings.
fn http_path(rng: &mut Rng) -> &'static str {
    if rng.below(20) == 0 {
        rng.pick(&ODD_VALUES)
    } else {
        rng.pick(&PATHS)
    }
}

/// An HTTP status code as most logs spell it: a plain integer, and about one in
/// twelve times any of [`STATUSES`], so a file's head is nearly all integers and
/// still holds every spelling `json_get_int` reads differently.
fn http_status(rng: &mut Rng) -> &'static str {
    if rng.below(12) == 0 {
        rng.pick(&STATUSES)
    } else {
        rng.pick(&["200", "201", "404", "500", "503"])
    }
}

/// A flag as most logs spell it: a boolean, and about one in twelve times any of
/// [`FLAGS`].
fn http_flag(rng: &mut Rng) -> &'static str {
    if rng.below(12) == 0 {
        rng.pick(&FLAGS)
    } else {
        rng.pick(&["true", "false"])
    }
}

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
            r#"{{"url\u002epath":{ws}"/escaped/key","esc\u002eaped": "e","http.response.status\u005fcode": 201}}"#
        ),
        // A duplicate key: the first one answers.
        9 => r#"{"dup": "first", "url.path": "/dup", "dup": "second", "http.response.status_code": 200}"#
            .to_string(),
        10 => r#"{"ké": "accent", "url.path": "/k", "0": "zero"}"#.to_string(),
        // A lone surrogate jiter rejects: the key column holds the rest of the
        // document.
        11 => r#"{"url.path": "bad\ud800", "http.response.status_code": 200}"#.to_string(),
        _ => {
            let mut members = vec![
                format!("\"url.path\":{ws}{}", rng.pick(&PATHS)),
                format!(
                    "\"http.response.status_code\":{ws}{}",
                    rng.pick(&STATUSES)
                ),
                format!("\"duration\":{ws}{}", rng.pick(&DURATIONS)),
                format!("\"flag\":{ws}{}", rng.pick(&FLAGS)),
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
    /// `duration`, `flag`, `nested` and `arr` in about two rows of three, the
    /// status codes nearly all integers and the flags nearly all booleans, so the
    /// files store `json_get_str`, `json_get_int`, `json_get_float` and
    /// `json_get_bool` answers.
    Http,
    /// Kubernetes attributes: `url.path`, `k8s.pod.name` and
    /// `http.response.status_code` in every object, the status codes spelled
    /// every way in [`STATUSES`], too few of them integers for a file to store
    /// their `json_get_int` answers.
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
                rng.pick(&PATHS[..PATHS.len() - 1]),
                rng.pick(&STATUSES)
            ));
        }
        _ if rng.below(7) == 0 => return document(rng),
        Profile::Http => [
            format!("\"url.path\":{ws}{}", http_path(rng)),
            format!("\"http.response.status_code\":{ws}{}", http_status(rng)),
            format!("\"duration\":{ws}{}", rng.pick(&DURATIONS)),
            format!("\"flag\":{ws}{}", http_flag(rng)),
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
            format!("\"url.path\":{ws}{}", http_path(rng)),
            format!(
                "\"k8s.pod.name\":{ws}{}",
                if rng.below(20) == 0 {
                    (*rng.pick(&ODD_VALUES)).to_string()
                } else {
                    format!("\"pod-{}\"", rng.below(4))
                }
            ),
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
    /// The rule, with the Cayenne scan serving the key and answer columns.
    Served,
    /// The rule without answer columns, with the Cayenne scan serving the key
    /// columns: each call with no path left is its value function over the key's
    /// text column.
    ServedText,
    /// The rule, with a table that says it serves key columns and then declines
    /// to, so the rewritten scan computes them above a plain scan: what a scan of
    /// an acceleration that is not ready does.
    Computed,
    /// [`Self::Served`] with every `json_get_str` answer column returned as a
    /// dictionary, whatever the files store.
    ServedDictionary,
    /// [`Self::Computed`] with every `json_get_str` answer column returned as a
    /// dictionary.
    ComputedDictionary,
}

/// Every rewrite a query is compared across.
const REWRITES: [Rewrite; 5] = [
    Rewrite::Served,
    Rewrite::ServedText,
    Rewrite::Computed,
    Rewrite::ServedDictionary,
    Rewrite::ComputedDictionary,
];

/// A table that claims key columns and never plans them.
struct DeclinesKeys;

#[async_trait::async_trait]
impl JsonKeyColumnScan for DeclinesKeys {
    fn serves_json_keys(&self) -> bool {
        true
    }

    fn stores_dictionary(&self, _key: &JsonKeyColumn) -> bool {
        false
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

/// [`DeclinesKeys`] for every Cayenne table.
fn declines_keys_scan(provider: &dyn TableProvider) -> Option<Box<dyn JsonKeyColumnScan + '_>> {
    provider
        .is::<CayenneTableProvider>()
        .then(|| Box::new(&DECLINES_KEYS) as Box<dyn JsonKeyColumnScan + '_>)
}

/// The runtime every table here is created with and every session queries it
/// with, as `spiced` shares one between Cayenne and its queries: the Vortex
/// footers a scan caches are the ones the rule reads to decide whether a stored
/// answer comes back as a dictionary.
fn shared_runtime_env() -> Arc<RuntimeEnv> {
    static RUNTIME_ENV: LazyLock<Arc<RuntimeEnv>> =
        LazyLock::new(|| Arc::new(RuntimeEnv::default()));
    Arc::clone(&RUNTIME_ENV)
}

/// A session with `DataFusion`'s rules and the JSON functions, plus the rewrite
/// (after the default rules, where the runtime runs it).
fn session(rewrite: Rewrite) -> TestResult<SessionContext> {
    session_with_config(rewrite, SessionConfig::new())
}

/// [`session`] with `config`.
fn session_with_config(rewrite: Rewrite, config: SessionConfig) -> TestResult<SessionContext> {
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(shared_runtime_env())
        .with_default_features();
    match rewrite {
        Rewrite::Off => {}
        Rewrite::Served => {
            builder = builder.with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()));
        }
        Rewrite::ServedText => {
            builder = builder.with_optimizer_rule(Arc::new(
                CayenneJsonKeyRewrite::new().without_answer_columns(),
            ));
        }
        Rewrite::Computed | Rewrite::ComputedDictionary => {
            let rule = CayenneJsonKeyRewrite::new_with_resolver(Arc::new(declines_keys_scan));
            builder = builder.with_optimizer_rule(Arc::new(match rewrite {
                Rewrite::ComputedDictionary => rule.always_dictionary_answers(),
                _ => rule,
            }));
        }
        Rewrite::ServedDictionary => {
            builder = builder.with_optimizer_rule(Arc::new(
                CayenneJsonKeyRewrite::new().always_dictionary_answers(),
            ));
        }
    }
    let mut state = builder.build();
    datafusion_functions_json::register_all(&mut state)?;
    Ok(SessionContext::new_with_state(state))
}

/// A [`Rewrite::Served`] session over `runtime_env` rather than the runtime the
/// other tests here share: the runtime of another process, whose footer cache
/// holds only what its own scans put there.
fn served_session_on(runtime_env: Arc<RuntimeEnv>) -> TestResult<SessionContext> {
    let mut state = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()))
        .build();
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

/// Each output column's name, type and nullability, as `sql` returns them.
async fn output_fields(
    ctx: &SessionContext,
    sql: &str,
) -> TestResult<Vec<(String, DataType, bool)>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let schema = plan.schema();
    for batch in &batches {
        for (column, field) in batch.columns().iter().zip(schema.fields()) {
            assert_eq!(
                column.data_type(),
                field.data_type(),
                "{sql}: a batch's column {} is not of its plan's type",
                field.name()
            );
        }
    }
    Ok(schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
            )
        })
        .collect())
}

/// The types each `AggregateExec` of `plan` groups on, outermost first.
fn aggregate_group_types(plan: &Arc<dyn ExecutionPlan>) -> TestResult<Vec<Vec<DataType>>> {
    let mut found = Vec::new();
    let mut pending = vec![Arc::clone(plan)];
    while let Some(node) = pending.pop() {
        if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            let input = aggregate.input_schema();
            found.push(
                aggregate
                    .group_expr()
                    .expr()
                    .iter()
                    .map(|(expr, _)| expr.data_type(&input))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        pending.extend(node.children().into_iter().cloned());
    }
    Ok(found)
}

/// For each `AggregateExec` of `plan`, outermost first, the types of the group
/// keys its rows carry, and whether `DataFusion` gives its group by the group
/// values that pack each row's key into one integer. Both come from the group
/// schema the aggregate's stream builds its group values for: its group
/// expressions over its input's schema (a final aggregate's `input_schema()` is
/// the partial aggregate's input, whose columns are in another order).
fn aggregate_group_keys(plan: &Arc<dyn ExecutionPlan>) -> TestResult<Vec<(Vec<DataType>, bool)>> {
    let mut found = Vec::new();
    let mut pending = vec![Arc::clone(plan)];
    while let Some(node) = pending.pop() {
        if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            let schema = aggregate
                .group_expr()
                .group_schema(aggregate.input().schema().as_ref())?;
            let ordering = GroupOrdering::try_new(aggregate.input_order_mode())?;
            found.push((
                schema
                    .fields()
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect(),
                packs_group_keys(&schema, &ordering),
            ));
        }
        pending.extend(node.children().into_iter().cloned());
    }
    Ok(found)
}

/// Requires every aggregate of `sql`'s physical plan to group on `types` and
/// to pack each row's group key into one integer.
async fn assert_packs_group_keys(
    ctx: &SessionContext,
    sql: &str,
    types: &[DataType],
) -> TestResult {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let groups = aggregate_group_keys(&plan)?;
    assert!(
        !groups.is_empty()
            && groups
                .iter()
                .all(|(group, packs)| group.as_slice() == types && *packs),
        "{sql}: every aggregate must group on {types:?} and pack its group keys into one integer: {groups:?}\n{}",
        displayable(plan.as_ref()).indent(true)
    );
    Ok(())
}

/// Whether any aggregate of `sql`'s physical plan groups on a dictionary.
async fn groups_on_a_dictionary(ctx: &SessionContext, sql: &str) -> TestResult<bool> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(aggregate_group_types(&plan)?
        .iter()
        .flatten()
        .any(|data_type| matches!(data_type, DataType::Dictionary(..))))
}

/// Runs every query over `table` every way and requires one answer, in the
/// names and types the query has without the rule, then requires that the
/// rewrite fired where it should and only there.
async fn assert_rewrite_changes_no_answer(
    table: Arc<CayenneTableProvider>,
    oracle: MemTable,
    queries: &[&str],
) -> TestResult {
    let reference = session(Rewrite::Off)?;
    reference.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    reference.register_table("oracle", Arc::new(oracle))?;
    let mut rewritten = Vec::new();
    for rewrite in REWRITES {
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
        let fields = output_fields(&reference, &sql).await?;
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
            let got_fields = output_fields(ctx, &sql).await?;
            if got_fields != fields {
                wrong.push(format!(
                    "{sql}\n  {rewrite:?}: output {got_fields:?}; without the rule {fields:?}"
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

/// The status-by-path scan reads its two answer columns (or, without answer
/// columns, its two key columns) and not the JSON column, whether the table serves
/// them or they are computed above it; the plan derives them; and the answer has
/// several non-NULL paths, so the comparison was not vacuous.
async fn assert_status_by_path_reads_keys(table: Arc<CayenneTableProvider>) -> TestResult {
    let sql = STATUS_BY_PATH.replace("{t}", "t");
    let status_answer =
        hidden_answer_column_name("attributes", "http.response.status_code", JsonAnswer::Int);
    let path_answer = hidden_answer_column_name("attributes", "url.path", JsonAnswer::Str);
    let status_key = hidden_column_name("attributes", "http.response.status_code");
    let path_key = hidden_column_name("attributes", "url.path");
    for rewrite in [Rewrite::Served, Rewrite::ServedText, Rewrite::Computed] {
        let ctx = session(rewrite)?;
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
        let mut scans = rewritten_scans(&ctx, &sql).await?;
        for scan in &mut scans {
            scan.sort_unstable();
        }
        let expected = match rewrite {
            Rewrite::ServedText => vec![status_key.clone(), path_key.clone()],
            _ => vec![status_answer.clone(), path_answer.clone()],
        };
        assert_eq!(
            scans,
            vec![expected],
            "{rewrite:?}: the scan must read the two answer (or key) columns and nothing else"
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
        // With no path left, the key columns are read by the value functions, not
        // by the JSON functions parsing each value. (A scan that takes the
        // projection spells a key or answer column as the expression that derives
        // it; one a file stores replaces it per file.)
        for function in ["json_get_str", "json_get_int"] {
            assert!(
                rendered.contains(&format!("__cayenne_{function}(__cayenne_json_")),
                "{rewrite:?}: the plan must apply {function}'s value function to its key column:\n{rendered}"
            );
            assert_eq!(
                general_calls(&rendered, function),
                0,
                "{rewrite:?}: {function} itself must not read a key column:\n{rendered}"
            );
        }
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

/// Calls of `function` itself in a rendered plan, not counting its value function
/// (`__cayenne_<function>`).
fn general_calls(rendered: &str, function: &str) -> usize {
    let call = format!("{function}(");
    rendered
        .match_indices(&call)
        .filter(|(at, _)| !rendered[..*at].ends_with("__cayenne_"))
        .count()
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
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: "json_keys_inline".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("json_keys_inline"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            shared_runtime_env(),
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

/// The rows of `batches` whose id `keep` selects.
fn rows_with_ids(batches: &[RecordBatch], keep: impl Fn(i64) -> bool) -> TestResult<RecordBatch> {
    let schema = batches.first().ok_or("no rows")?.schema();
    let all = arrow::compute::concat_batches(&schema, batches)?;
    let mask: BooleanArray = all
        .column_by_name("id")
        .ok_or("no id column")?
        .as_primitive::<Int64Type>()
        .iter()
        .map(|id| id.map(&keep))
        .collect();
    Ok(arrow::compute::filter_record_batch(&all, &mask)?)
}

/// How many rows `table_name` holds inline.
async fn inline_rows(fixture: &TestFixture, table_name: &str) -> TestResult<i64> {
    let table_id = fixture.catalog.get_table(table_name).await?.table_id;
    Ok(fixture.catalog.get_inlined_data_count(&table_id).await?)
}

/// Rows are appended to the inline rows and deleted from them between queries.
/// Whatever columns earlier queries left with the rows, each query answers as
/// the documents do.
async fn json_keys_over_inline_rows_that_change(fixture: TestFixture) -> TestResult {
    const NAME: &str = "json_keys_inline_changes";
    // The first rows' documents, and what `json_get_str` finds under `k`: the
    // first of two such keys, and a value before text that does not parse.
    const EDGES: [(Option<&str>, Option<&str>); 8] = [
        (Some(r#"{"k":"a","k":"b"}"#), Some("a")),
        (Some(r#"{"k":"a", "x": oops}"#), Some("a")),
        (Some(r#"{"k":"a", "#), Some("a")),
        (Some(r#"{"x": oops, "k":"a"}"#), None),
        (Some(r#"["k","a"]"#), None),
        (Some(r#"{"k":null,"k":"b"}"#), None),
        (Some(""), None),
        (None, None),
    ];
    let schema = base_schema();
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: NAME.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(NAME),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let mut first_documents = documents(0x1111, 300);
    for (document, (edge, _)) in first_documents.iter_mut().zip(EDGES) {
        *document = edge.map(str::to_string);
    }
    let first = rows(&schema, 0..300, &first_documents, None)?;
    let second = rows(&schema, 300..500, &documents(0x2222, 200), None)?;
    common::insert_batch(&table, first.clone()).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.clone()])?,
        QUERIES,
    )
    .await?;

    common::insert_batch(&table, second.clone()).await?;
    assert_eq!(
        inline_rows(&fixture, NAME).await?,
        500,
        "precondition: both writes must be inline"
    );
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.clone(), second.clone()])?,
        QUERIES,
    )
    .await?;

    let served = session(Rewrite::Served)?;
    served.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let edges = format!(
        "SELECT id, json_get_str(attributes, 'k') AS v FROM t WHERE id < {}",
        EDGES.len()
    );
    let expected: Vec<String> = EDGES
        .iter()
        .enumerate()
        .map(|(id, (_, value))| format!("{id}|{}", value.unwrap_or("NULL")))
        .collect();
    for _ in 0..2 {
        assert_eq!(sorted_rows(&served, &edges).await?, expected);
    }
    assert!(
        !rewritten_scans(&served, &edges).await?.is_empty(),
        "precondition: the key is read as a column"
    );

    let ctx = SessionContext::new();
    let delete = table
        .delete_from(
            &ctx.state(),
            vec![
                col("id")
                    .gt_eq(lit(250_i64))
                    .and(col("id").lt(lit(320_i64))),
            ],
        )
        .await?;
    collect(delete, ctx.task_ctx()).await?;
    let left = rows_with_ids(&[first, second], |id| !(250..320).contains(&id))?;
    assert_eq!(left.num_rows(), 430, "precondition: 70 rows are deleted");
    assert_rewrite_changes_no_answer(table, oracle(&schema, vec![left])?, QUERIES).await
}

/// Inline rows of a table with a primary key are replaced between queries, some
/// by inline rows and some by rows written to a file. Whatever columns earlier
/// queries left with the rows, each query answers as the documents do.
async fn json_keys_over_inline_rows_that_are_replaced(fixture: TestFixture) -> TestResult {
    const NAME: &str = "json_keys_inline_replaced";
    let schema = base_schema();
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: NAME.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: fixture.data_store.base_path(NAME),
                partition_column: None,
                vortex_config: VortexConfig {
                    deletion_mode: DeletionMode::Key,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let first = rows(&schema, 2000..2300, &documents(0x3333, 300), None)?;
    common::insert_batch(&table, first.clone()).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![first.clone()])?,
        QUERIES,
    )
    .await?;

    // Replaces rows in the middle of the first write's.
    let inline = rows(&schema, 2200..2260, &documents(0x4444, 60), None)?;
    common::insert_batch(&table, inline.clone()).await?;
    let after_inline = rows_with_ids(std::slice::from_ref(&first), |id| {
        !(2200..2260).contains(&id)
    })?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![after_inline.clone(), inline.clone()])?,
        QUERIES,
    )
    .await?;

    // Replaces the first rows each inline write still holds, and leaves its last.
    let file = rows(&schema, 700..2230, &documents(0x5555, 1530), None)?;
    common::insert_batch(&table, file.clone()).await?;
    let kept_first = rows_with_ids(&[after_inline], |id| id >= 2230)?;
    let kept_inline = rows_with_ids(&[inline], |id| id >= 2230)?;
    assert_eq!(
        (kept_first.num_rows(), kept_inline.num_rows()),
        (40, 30),
        "precondition: rows of both inline writes are replaced and some are left"
    );
    assert!(
        inline_rows(&fixture, NAME).await? > 0,
        "precondition: the rows left are still inline"
    );
    assert_rewrite_changes_no_answer(
        table,
        oracle(&schema, vec![kept_first, kept_inline, file])?,
        QUERIES,
    )
    .await
}

/// Inline rows of which a write to the in-memory CDC tier replaces the first:
/// every scan hides them from the inline rows, whose kept columns hold a value
/// for each, and answers as the documents do.
async fn json_keys_over_inline_rows_hidden_by_the_memory_tier(fixture: TestFixture) -> TestResult {
    const NAME: &str = "json_keys_inline_hidden";
    let schema = base_schema();
    let table = Arc::new(
        builder_on(
            &fixture,
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            shared_runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture.data_store.base_path(NAME),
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

    let inline = rows(&schema, 2000..2300, &documents(0x6666, 300), None)?;
    common::insert_batch(&table, inline.clone()).await?;
    assert_eq!(
        inline_rows(&fixture, NAME).await?,
        300,
        "precondition: the first write must be inline"
    );
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![inline.clone()])?,
        QUERIES,
    )
    .await?;

    let in_memory = rows(&schema, 1900..2100, &documents(0x7777, 200), None)?;
    cdc_apply(&table, in_memory.clone()).await?;
    assert_eq!(
        inline_rows(&fixture, NAME).await?,
        300,
        "precondition: the replaced rows are still among the inline rows"
    );
    let left = rows_with_ids(&[inline], |id| id >= 2100)?;
    assert_eq!(left.num_rows(), 200, "precondition: 100 rows are replaced");
    assert_rewrite_changes_no_answer(table, oracle(&schema, vec![left, in_memory])?, QUERIES).await
}

/// Rows in files and in the in-memory CDC tier, where upserts in memory hide the
/// file rows they replace.
async fn json_keys_over_files_and_memory_tier(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let table = Arc::new(
        builder_on(
            &fixture,
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            shared_runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: "json_keys_memory".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture.data_store.base_path("json_keys_memory"),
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
    let stored =
        assert_stored_columns_exact(&fixture.local_data_dir("json_keys_memory").await?).await?;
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
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: "json_keys_widened".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("json_keys_widened"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            shared_runtime_env(),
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

/// A table whose files store key columns refuses to gain a column under the
/// name of a key column or an answer column: the files written before it would
/// read the stored values for it instead of NULL. The refusal changes nothing:
/// the table keeps its schema and its answers.
async fn a_column_named_like_a_stored_key_column_is_refused(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: "json_keys_name_reused".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("json_keys_name_reused"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let first = rows(
        &schema,
        0..1500,
        &logs_documents(11, 1500, Profile::Http),
        None,
    )?;
    common::insert_batch(&table, first.clone()).await?;
    let stored =
        assert_stored_columns_exact(&fixture.local_data_dir("json_keys_name_reused").await?)
            .await?;
    let key_column = stored
        .storing
        .values()
        .flatten()
        .next()
        .map(|(json_column, key)| hidden_column_name(json_column, key))
        .ok_or_else(|| {
            format!("precondition: the first rows' file stores key columns: {stored:?}")
        })?;
    let answer_column = stored
        .answering
        .values()
        .flatten()
        .next()
        .map(|(json_column, key, answer)| hidden_answer_column_name(json_column, key, *answer))
        .ok_or_else(|| {
            format!("precondition: the first rows' file stores answer columns: {stored:?}")
        })?;

    for reused in [key_column, answer_column] {
        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new(&reused, DataType::Utf8, true)));
        let widened = Schema::new(fields);
        let evolution = arrow_tools::schema_evolution::EvolutionContext {
            constraint_columns: &[],
        };
        let arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) =
            arrow_tools::schema_evolution::classify(&schema, &widened, &evolution)
        else {
            return Err(format!(
                "adding the nullable column '{reused}' must classify as a widening"
            )
            .into());
        };
        let Err(error) = table.evolve_schema_live(&plan).await else {
            return Err(format!("adding the column '{reused}' must be refused").into());
        };
        assert_eq!(
            error.to_string(),
            format!(
                "Data validation failed for table 'json_keys_name_reused': Cannot evolve schema in \
                 place: column '{reused}' starts with `__cayenne_json_key:`, a prefix Cayenne \
                 reserves for the columns it stores for JSON keys. Rename the column in the \
                 source. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            ),
        );
        assert_eq!(
            table.table_schema(),
            schema,
            "a refused schema change leaves the table's schema as it was"
        );
    }

    assert_rewrite_changes_no_answer(table, oracle(&schema, vec![first])?, QUERIES).await
}

/// The stored key and answer columns of a table's Vortex files, each checked
/// against the file's own documents.
#[derive(Debug, Default)]
struct StoredColumns {
    /// Vortex files read.
    files: usize,
    /// Per file that stores key columns: its `(JSON column, key)` pairs.
    storing: BTreeMap<String, BTreeSet<(String, String)>>,
    /// Per file that stores answer columns: its `(JSON column, key, function)`.
    answering: BTreeMap<String, BTreeSet<(String, String, JsonAnswer)>>,
    /// Non-NULL stored values compared.
    values: usize,
    /// Non-NULL stored answers compared, per function.
    answers: BTreeMap<JsonAnswer, usize>,
    /// Few-valued stored string columns of large enough files found to be
    /// dictionaries ([`assert_stored_column_encodings`]).
    dictionaries: usize,
    /// Integer and float answer columns of large enough files found packed.
    packed_answers: usize,
}

impl StoredColumns {
    /// The distinct key sets the files store.
    fn key_sets(&self) -> BTreeSet<&BTreeSet<(String, String)>> {
        self.storing.values().collect()
    }

    /// Whether `file` stores `function`'s answers for `key` of `column`.
    fn answers(&self, file: &str, column: &str, key: &str, function: JsonAnswer) -> bool {
        self.answering.get(file).is_some_and(|answers| {
            answers.contains(&(column.to_string(), key.to_string(), function))
        })
    }

    /// Whether `file` stores the text of `key` of `column`.
    fn stores(&self, file: &str, column: &str, key: &str) -> bool {
        self.storing
            .get(file)
            .is_some_and(|keys| keys.contains(&(column.to_string(), key.to_string())))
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
    let session = cayenne_bloom_filter::with_filters(vortex_session::VortexSession::default());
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

/// Per column of the Vortex file at `path`, the arrays a scan reads, in their
/// encodings as stored: one per chunk. Empty when the file is gone.
async fn column_chunks(path: &Path) -> TestResult<BTreeMap<String, Vec<vortex::array::ArrayRef>>> {
    use futures::StreamExt;
    use vortex::VortexSessionDefault;
    use vortex::file::OpenOptionsSessionExt;

    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    };
    let session = cayenne_bloom_filter::with_filters(vortex_session::VortexSession::default());
    let file = session
        .open_options()
        .open_buffer(vortex::buffer::ByteBuffer::from(bytes))?;
    let names: Vec<String> = file
        .dtype()
        .as_struct_fields_opt()
        .ok_or("a Cayenne file holds a struct")?
        .names()
        .iter()
        .map(ToString::to_string)
        .collect();
    let stream = file.scan()?.into_array_stream()?;
    futures::pin_mut!(stream);
    let mut columns: BTreeMap<String, Vec<vortex::array::ArrayRef>> = BTreeMap::new();
    while let Some(chunk) = stream.next().await {
        for (name, array) in chunk?.named_children() {
            if names.contains(&name) {
                columns.entry(name).or_default().push(array);
            }
        }
    }
    Ok(columns)
}

/// Every encoding in `array`'s tree: its own and its descendants'.
fn encodings_in(array: &vortex::array::ArrayRef, encodings: &mut BTreeSet<String>) {
    encodings.insert(array.encoding_id().to_string());
    for child in array.children() {
        encodings_in(&child, encodings);
    }
}

/// The encodings a stored key or answer column's tree may hold, whatever the
/// write: its strings dictionary- or Zstd-encoded, its integers (answers, and a
/// dictionary's codes) dictionary-encoded, run-end encoded or frame-of-reference
/// and bit-packed, its floats ALP-encoded, and canonical or constant arrays where
/// those do not shrink it. The full cascade's other encodings (FSST, `OnPair`,
/// sparse, delta, ...) never appear.
const STORED_COLUMN_ENCODINGS: &[&str] = &[
    // A dictionary, whose values a file's chunks share, for strings and integers.
    "vortex.dict",
    "vortex.shared",
    // Strings.
    "vortex.zstd",
    // Integers and floats.
    "vortex.runend",
    // Frame of reference and bit-packing, each in its original format and in
    // the format newer files are written in.
    "fastlanes.for",
    "fastlanes.for.v2",
    "fastlanes.bitpacked",
    "fastlanes.bitpacked.v2",
    "vortex.alp",
    // Canonical and constant.
    "vortex.varbinview",
    "vortex.primitive",
    "vortex.bool",
    "vortex.constant",
];

/// Rows from which a file's stored columns must be encoded as their scheme set
/// would on any real write: below a bit-packed block (1,024 values) packing and
/// a dictionary's codes can cost more than they save.
const ENCODED_MIN_ROWS: usize = 1024;

/// Distinct values at or under which a stored string column of at least
/// [`ENCODED_MIN_ROWS`] rows must be a dictionary.
const DICTIONARY_MAX_VALUES: usize = 32;

/// Requires each stored column of the file `file` (its chunks in `chunks`, its
/// rows in `batch`) to hold only [`STORED_COLUMN_ENCODINGS`], and, in a file of
/// at least [`ENCODED_MIN_ROWS`] rows, a stored string column of at most
/// [`DICTIONARY_MAX_VALUES`] distinct values to be a dictionary and a stored
/// integer or float answer to be packed rather than canonical. Prints each
/// column's distinct encoding trees; counts the dictionaries and packed answers
/// in `stored`.
fn assert_stored_column_encodings(
    file: &str,
    chunks: &BTreeMap<String, Vec<vortex::array::ArrayRef>>,
    batch: &RecordBatch,
    stored: &mut StoredColumns,
) -> TestResult {
    let (mut stored_columns, mut checked) = (0, 0);
    for (column, arrays) in chunks {
        let is_stored = column.starts_with("__cayenne_json_key:");
        let mut trees = BTreeSet::new();
        let mut encodings = BTreeSet::new();
        let mut roots = BTreeSet::new();
        for array in arrays {
            trees.insert(array.display_tree_encodings_only().to_string());
            encodings_in(array, &mut encodings);
            roots.insert(array.encoding_id().to_string());
        }
        eprintln!(
            "{file}: {} column {column}: {} rows, {} chunks, encodings {encodings:?}",
            if is_stored { "stored" } else { "table" },
            batch.num_rows(),
            arrays.len()
        );
        for tree in &trees {
            eprintln!("    {}", tree.trim_end().replace('\n', "\n    "));
        }
        if !is_stored {
            continue;
        }
        stored_columns += 1;
        let other: Vec<&String> = encodings
            .iter()
            .filter(|encoding| !STORED_COLUMN_ENCODINGS.contains(&encoding.as_str()))
            .collect();
        assert!(
            other.is_empty(),
            "{file}: stored column {column} holds encodings outside its scheme set: {other:?}, trees {trees:?}"
        );
        if batch.num_rows() < ENCODED_MIN_ROWS || roots.contains("vortex.constant") {
            continue;
        }
        let values = batch
            .column_by_name(column)
            .ok_or_else(|| format!("{file}: no column {column}"))?;
        match values.data_type() {
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                let values = arrow::compute::cast(values, &DataType::Utf8)?;
                let values = values.as_string::<i32>();
                let distinct: BTreeSet<&str> = values.iter().flatten().collect();
                if distinct.len() <= DICTIONARY_MAX_VALUES {
                    assert!(
                        roots.iter().all(|root| root == "vortex.dict"),
                        "{file}: stored column {column} of {} rows holds {} distinct values but is not a dictionary: {trees:?}",
                        batch.num_rows(),
                        distinct.len()
                    );
                    stored.dictionaries += 1;
                    checked += 1;
                }
            }
            DataType::Int64 | DataType::UInt64 | DataType::Float64 => {
                assert!(
                    !roots.contains("vortex.primitive"),
                    "{file}: stored answer column {column} of {} rows is canonical, not packed: {trees:?}",
                    batch.num_rows()
                );
                stored.packed_answers += 1;
                checked += 1;
            }
            _ => {}
        }
    }
    // Every file large enough to be held to its encodings stores a few-valued
    // string or a numeric answer here, so none passes unchecked.
    assert!(
        batch.num_rows() < ENCODED_MIN_ROWS || stored_columns == 0 || checked > 0,
        "{file}: {} rows store {stored_columns} columns, none of them checked for its encoding",
        batch.num_rows()
    );
    Ok(())
}

/// The JSON column, key and (for an answer column) function a stored column's
/// name holds, read with the grammars
/// `__cayenne_json_key:v<version>:<column length>:<column>:<key>` and
/// `__cayenne_json_key:v<version>:<function>.v<version>:<column length>:<column>:<key>`.
fn stored_column_parts(name: &str) -> Option<(String, String, Option<JsonAnswer>)> {
    let rest = name.strip_prefix("__cayenne_json_key:v")?;
    let (_version, rest) = rest.split_once(':')?;
    let (segment, rest) = rest.split_once(':')?;
    let (answer, length, rest) = if segment.bytes().all(|byte| byte.is_ascii_digit()) {
        (None, segment, rest)
    } else {
        let (function, _version) = segment.split_once(".v")?;
        let answer = JsonAnswer::ALL
            .into_iter()
            .find(|answer| answer.function_name() == function)?;
        let (length, rest) = rest.split_once(':')?;
        (Some(answer), length, rest)
    };
    let length: usize = length.parse().ok()?;
    let column = rest.get(..length)?;
    let key = rest.get(length..)?.strip_prefix(':')?;
    Some((column.to_string(), key.to_string(), answer))
}

/// `function(documents, key)`, the `datafusion-functions-json` function itself.
fn original_answers(
    function: JsonAnswer,
    documents: &arrow::array::ArrayRef,
    key: &str,
) -> TestResult<arrow::array::ArrayRef> {
    use datafusion::common::ScalarValue;
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs};
    use datafusion_functions_json::udfs::{
        json_get_bool_udf, json_get_float_udf, json_get_int_udf, json_get_str_udf,
    };

    let udf = match function {
        JsonAnswer::Str => json_get_str_udf(),
        JsonAnswer::Int => json_get_int_udf(),
        JsonAnswer::Float => json_get_float_udf(),
        JsonAnswer::Bool => json_get_bool_udf(),
    };
    let key = ScalarValue::Utf8(Some(key.to_string()));
    let arg_fields: Vec<arrow::datatypes::FieldRef> = vec![
        Arc::new(Field::new("doc", documents.data_type().clone(), true)),
        Arc::new(Field::new("key", DataType::Utf8, false)),
    ];
    let return_field = udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &[None, Some(&key)],
    })?;
    Ok(udf
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::clone(documents)),
                ColumnarValue::Scalar(key),
            ],
            arg_fields,
            number_rows: documents.len(),
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?
        .into_array(documents.len())?)
}

/// Opens every Vortex file under `dir` and requires each stored key column to
/// hold, row by row, `top_level_value` of the file's own document under its key
/// (NULL where it finds none), and each stored answer column to hold, row by row,
/// its function's answer over the file's own document (the
/// `datafusion-functions-json` function itself), in the function's result type;
/// each named for the current rules, after every column the file holds for the
/// table.
async fn assert_stored_columns_exact(dir: &Path) -> TestResult<StoredColumns> {
    let mut stored = StoredColumns::default();
    for path in vortex_files(dir).await? {
        let Some(batch) = read_vortex_file(&path).await? else {
            continue;
        };
        stored.files += 1;
        let file = path
            .file_name()
            .map_or_default(|name| name.to_string_lossy().to_string());
        assert_stored_column_encodings(&file, &column_chunks(&path).await?, &batch, &mut stored)?;
        let schema = batch.schema();
        let mut keys = BTreeSet::new();
        let mut answers = BTreeSet::new();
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
            let Some((column, key, answer)) = stored_column_parts(field.name()) else {
                panic!("{file}: '{}' is not a stored column name", field.name());
            };
            let documents = arrow::compute::cast(
                batch
                    .column_by_name(&column)
                    .unwrap_or_else(|| panic!("{file}: no JSON column '{column}'")),
                &DataType::Utf8,
            )?;
            if let Some(answer) = answer {
                assert_eq!(
                    field.name(),
                    &hidden_answer_column_name(&column, &key, answer),
                    "{file}: a stored answer column is named for other rules"
                );
                let expected = original_answers(answer, &documents, &key)?;
                // A file reads strings back in a string type of its choosing.
                let got = if expected.data_type() == &DataType::Utf8 {
                    arrow::compute::cast(batch.column(index), &DataType::Utf8)?
                } else {
                    Arc::clone(batch.column(index))
                };
                assert_eq!(
                    got.data_type(),
                    expected.data_type(),
                    "{file}: {} answers of key '{key}' of '{column}' are stored in another type",
                    answer.function_name()
                );
                if got.as_ref() != expected.as_ref() {
                    let documents = documents.as_string::<i32>();
                    let row = (0..got.len())
                        .find(|&row| got.slice(row, 1).as_ref() != expected.slice(row, 1).as_ref())
                        .unwrap_or_default();
                    panic!(
                        "{file}: row {row}, {} answer of key '{key}' of '{column}' is {:?}, the function answers {:?}, document {:?}",
                        answer.function_name(),
                        (!got.is_null(row)).then(|| array_value_to_string(&got, row)),
                        (!expected.is_null(row)).then(|| array_value_to_string(&expected, row)),
                        (!documents.is_null(row)).then(|| documents.value(row))
                    );
                }
                *stored.answers.entry(answer).or_default() +=
                    expected.len() - expected.null_count();
                answers.insert((column, key, answer));
                continue;
            }
            assert_eq!(
                field.name(),
                &hidden_column_name(&column, &key),
                "{file}: a stored key column is named for other extraction rules"
            );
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
        for (column, key, answer) in &answers {
            assert!(
                keys.contains(&(column.clone(), key.clone())),
                "{file}: stores {} answers of key '{key}' of '{column}' without its text",
                answer.function_name()
            );
        }
        if !keys.is_empty() {
            stored.storing.insert(file.clone(), keys);
        }
        if !answers.is_empty() {
            stored.answering.insert(file, answers);
        }
    }
    Ok(stored)
}

/// The status-by-path query read stored columns only when served: from every
/// file of the table's current snapshot, the answers of `json_get_str` for
/// `url.path` and of `json_get_int` for `http.response.status_code` where the
/// file stores them, and the key's text where it stores that and not the answer;
/// without answer columns, each key's text or (where the plan pushes the value
/// function into the scan) its answer. Some answer must have been read, so a run
/// where no file stored one cannot pass.
async fn assert_served_scan_reads_stored_values(
    table: &Arc<CayenneTableProvider>,
    stored: &StoredColumns,
) -> TestResult {
    let sql = STATUS_BY_PATH.replace("{t}", "t");
    let queried = [
        ("url.path", JsonAnswer::Str),
        ("http.response.status_code", JsonAnswer::Int),
    ];
    let current = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?;
    let (mut answers, mut texts, mut texts_only) = (0_u64, 0_u64, 0_u64);
    for (name, _) in &current {
        let name = Path::new(name)
            .file_name()
            .map_or_default(|name| name.to_string_lossy().to_string());
        for (key, function) in queried {
            let text = stored.stores(&name, "attributes", key);
            texts += u64::from(text);
            if stored.answers(&name, "attributes", key, function) {
                answers += 1;
            } else {
                texts_only += u64::from(text);
            }
        }
    }
    // A memory-tier checkpoint's file is in a snapshot other than the current
    // one, so it is not listed: then the files on disk must store an answer the
    // query reads, and the scan must read one.
    if current.is_empty() {
        let on_disk = stored.answering.keys().any(|file| {
            queried
                .iter()
                .any(|(key, function)| stored.answers(file, "attributes", key, *function))
        });
        answers = u64::from(on_disk);
        texts = u64::from(!stored.storing.is_empty());
    }
    assert!(
        answers > 0,
        "no file stores the answers the query reads: {current:?}, {stored:?}"
    );
    for rewrite in [
        Rewrite::Off,
        Rewrite::Computed,
        Rewrite::ServedText,
        Rewrite::Served,
        Rewrite::ServedDictionary,
        Rewrite::ComputedDictionary,
    ] {
        let ctx = session(rewrite)?;
        ctx.register_table("t", Arc::clone(table) as Arc<dyn TableProvider>)?;
        let (values_before, answers_before) = (
            table.json_key_stored_reads(),
            table.json_key_stored_answer_reads(),
        );
        sorted_rows(&ctx, &sql).await?;
        let read = (
            table.json_key_stored_reads() - values_before,
            table.json_key_stored_answer_reads() - answers_before,
        );
        match rewrite {
            Rewrite::Served | Rewrite::ServedDictionary => assert!(
                read.1 >= answers && read.0 >= texts_only,
                "the served scan read (texts, answers) {read:?} where the current snapshot's files store {answers} answers it reads and {texts_only} texts without them: {current:?}, {stored:?}"
            ),
            // The value function over a key column, pushed into the scan, is
            // the answer column's expression: a file storing the answer serves it.
            Rewrite::ServedText => assert!(
                read.0 + read.1 >= texts,
                "the served scan without answer columns read (texts, answers) {read:?} where the current snapshot's files store {texts} texts: {current:?}, {stored:?}"
            ),
            Rewrite::Off | Rewrite::Computed | Rewrite::ComputedDictionary => assert_eq!(
                read,
                (0, 0),
                "{rewrite:?}: a scan that is not served must not read stored columns"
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
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: "json_keys_writes".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("json_keys_writes"),
                partition_column: None,
                vortex_config: VortexConfig {
                    // Two small files are a compaction's pick, whatever their bytes.
                    compaction_trigger_files: 2,
                    compaction_max_files_per_pick: 2,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let base_path = fixture.local_data_dir("json_keys_writes").await?;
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

    // The files are read before the queries run, which give maintenance time to
    // collect the replaced snapshots' files.
    let written = assert_stored_columns_exact(&base_path).await?;
    assert!(
        written.storing.len() >= 3 && written.key_sets().len() >= 2,
        "the overwrite, the append and the flush must each store keys, not all the same: {written:?}"
    );
    assert!(
        written.dictionaries > 0 && written.packed_answers > 0,
        "no stored column was held to its encoding: {written:?}"
    );
    assert!(
        written.values >= 5000,
        "too few stored values compared: {written:?}"
    );
    // Every function's answers are stored and compared.
    for answer in JsonAnswer::ALL {
        let compared = written.answers.get(&answer).copied().unwrap_or_default();
        assert!(
            compared >= 300,
            "only {compared} stored {} answers compared: {written:?}",
            answer.function_name()
        );
    }
    assert_served_scan_reads_stored_values(&table, &written).await?;
    assert_status_by_path_reads_keys(Arc::clone(&table)).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, all_rows.clone())?,
        QUERIES,
    )
    .await?;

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
    // Read before the queries run, which give a compaction time to merge the new
    // file with the others.
    let after_widening = assert_stored_columns_exact(&base_path).await?;
    assert!(
        after_widening
            .storing
            .values()
            .any(|keys| keys.iter().any(|(column, _)| column == "extra")),
        "the file written after the widening must store keys of the new column: {after_widening:?}"
    );
    assert_served_scan_reads_stored_values(&table, &after_widening).await?;
    let queries: Vec<&str> = QUERIES.iter().chain(WIDENED_QUERIES).copied().collect();
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&widened, widened_rows)?,
        &queries,
    )
    .await
}

/// Rows the warm tier of a table on the SQLite metastore promotes to cold-tier
/// files, which store no key or answer columns, as the files of the builds
/// before them: the rewrite answers as the oracle does over them, and the
/// served scan reads no stored answer.
async fn cold_tier_files_of_a_sqlite_table_store_no_json_keys(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let cold_dir = fixture.temp_dir.path().join("json_keys_cold_tier");
    tokio::fs::create_dir_all(&cold_dir).await?;
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "json_keys_cold".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: fixture
                    .data_path
                    .join("json_keys_cold")
                    .to_string_lossy()
                    .to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    // A local cold tier, promoted to on demand.
                    cold_tier_location: Some(format!("file://{}", cold_dir.to_string_lossy())),
                    cluster_by: vec!["id".to_string()],
                    cold_tier_warm_max_files: 1,
                    cold_target_file_size_mb: 16,
                    deletion_mode: DeletionMode::Key,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let http = rows(
        &schema,
        0..1500,
        &logs_documents(21, 1500, Profile::Http),
        None,
    )?;
    let k8s = rows(
        &schema,
        1500..3000,
        &logs_documents(22, 1500, Profile::K8s),
        None,
    )?;
    common::insert_batch(&table, http.clone()).await?;
    common::insert_batch(&table, k8s.clone()).await?;
    table.checkpoint_inlined_data().await?;
    assert!(
        table.promote_warm_to_cold().await?,
        "precondition: the warm files must move to the cold tier"
    );
    let cold = fixture
        .catalog
        .list_cold_tier_files(table.table_id())
        .await?;
    assert_eq!(
        cold.iter().map(|file| file.row_count).sum::<i64>(),
        3000,
        "precondition: every row is in a cold file"
    );

    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![http, k8s])?,
        QUERIES,
    )
    .await?;
    let stored = assert_stored_columns_exact(&cold_dir).await?;
    assert!(
        stored.files >= 1 && stored.storing.is_empty() && stored.answering.is_empty(),
        "the cold files of a table on the SQLite metastore must store no JSON key column: {stored:?}"
    );
    // The served status query reads stored answers, and only the cold files hold
    // rows.
    let served = session(Rewrite::Served)?;
    served.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let before = table.json_key_stored_answer_reads();
    sorted_rows(&served, &STATUS_BY_PATH.replace("{t}", "t")).await?;
    let read = table.json_key_stored_answer_reads() - before;
    assert_eq!(
        read, 0,
        "the served scan read stored answers from cold files that store none: {stored:?}"
    );
    Ok(())
}

/// A file storing the status codes' `json_get_int` answers, a file storing only
/// their text (its status codes are spelled every way, too few of them integers),
/// and inline rows storing neither, in one scan: the rewrite answers as the
/// oracle does, each stored column is exact, and the served scan reads the first
/// file's answers and the second's text.
async fn json_key_answers_stored_in_some_files_and_not_others(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: "json_key_answers_mixed".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("json_key_answers_mixed"),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let base_path = fixture.local_data_dir("json_key_answers_mixed").await?;
    let table_id = fixture
        .catalog
        .get_table("json_key_answers_mixed")
        .await?
        .table_id;
    let http = rows(
        &schema,
        0..1500,
        &logs_documents(31, 1500, Profile::Http),
        None,
    )?;
    let k8s = rows(
        &schema,
        1500..3000,
        &logs_documents(32, 1500, Profile::K8s),
        None,
    )?;
    let inline = rows(
        &schema,
        3000..3060,
        &logs_documents(33, 60, Profile::Http),
        None,
    )?;
    common::insert_batch(&table, http.clone()).await?;
    common::insert_batch(&table, k8s.clone()).await?;
    common::insert_batch(&table, inline.clone()).await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        60,
        "precondition: the third write must be inline"
    );

    assert_status_by_path_reads_keys(Arc::clone(&table)).await?;
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![http, k8s, inline])?,
        QUERIES,
    )
    .await?;
    let stored = assert_stored_columns_exact(&base_path).await?;
    let current: Vec<String> = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    let status = "http.response.status_code";
    let with_int = current
        .iter()
        .filter(|file| stored.answers(file, "attributes", status, JsonAnswer::Int))
        .count();
    let text_only = current
        .iter()
        .filter(|file| {
            stored.stores(file, "attributes", status)
                && !stored.answers(file, "attributes", status, JsonAnswer::Int)
        })
        .count();
    assert!(
        current.len() == 2 && with_int == 1 && text_only == 1,
        "one file must store the status codes' answers and the other only their text: {current:?}, {stored:?}"
    );
    assert_served_scan_reads_stored_values(&table, &stored).await
}

/// The resource attributes of a logs export: `rows` records of one pod, whose
/// attributes repeat on every record, as an OpenTelemetry Collector groups
/// records by resource. Six services of four replicas each, named the way
/// Kubernetes names a deployment's pods.
fn resource_documents(first_export: usize, exports: usize, rows: usize) -> Vec<Option<String>> {
    const SERVICES: [&str; 6] = ["checkout", "cart", "payment", "shipping", "frontend", "ads"];
    (first_export..first_export + exports)
        .flat_map(|export| {
            let pod = export % 24;
            let service = SERVICES[pod / 4];
            let document = format!(
                r#"{{"service.name": "{service}", "k8s.pod.name": "{service}-{:08x}-{}", "k8s.node.name": "node-{}", "cloud.region": "us-west-2"}}"#,
                0x9e37_79b9_u32.wrapping_mul(u32::try_from(pod / 4 + 1).unwrap_or(1)),
                pod % 4,
                pod % 5
            );
            std::iter::repeat_n(Some(document), rows)
        })
        .collect()
}

/// Values that come in long runs, as a logs table's resource attributes do (one
/// pod per export), are stored as dictionaries of run-end codes, not as Zstd
/// frames: a `GROUP BY` of their `json_get_str` answer groups on the dictionary
/// the scan returns, every stored column of the pod's and the service's keys is
/// a dictionary in every file, and the answers are the oracle's. Zstd frames of
/// such a column are smaller than a dictionary whose codes are only bit-packed,
/// but a scan decompresses every frame it reads, row by row.
async fn json_key_group_by_reads_dictionaries_of_values_in_runs(
    fixture: TestFixture,
) -> TestResult {
    let schema = base_schema();
    let name = "json_key_runs";
    let table = Arc::new(
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
        .await?,
    );
    let base_path = fixture.local_data_dir(name).await?;
    // Two appends of six exports of 5,000 records each: every 8,192-row block
    // holds two or three runs of a few pods.
    let first = rows(&schema, 0..30_000, &resource_documents(0, 6, 5_000), None)?;
    let second = rows(
        &schema,
        30_000..60_000,
        &resource_documents(6, 6, 5_000),
        None,
    )?;
    common::insert_batch(&table, first.clone()).await?;
    common::insert_batch(&table, second.clone()).await?;
    table.drain_in_flight_maintenance().await?;

    let stored = assert_stored_columns_exact(&base_path).await?;
    assert!(
        stored.files >= 2 && stored.dictionaries >= 4 * stored.files,
        "every file must store the pod's and the service's text and answers as dictionaries: {stored:?}"
    );

    let served = session(Rewrite::Served)?;
    served.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let per_pod =
        "SELECT json_get_str(attributes, 'k8s.pod.name') AS pod, count(*) AS c FROM t GROUP BY 1";
    // The first query captures the scan view, and caches the footers, that the
    // next one plans from.
    served.sql(per_pod).await?.collect().await?;
    let plan = served.sql(per_pod).await?.create_physical_plan().await?;
    let groups = aggregate_group_types(&plan)?;
    assert!(
        !groups.is_empty()
            && groups
                .iter()
                .all(|types| types.first() == Some(&stored_dictionary_type(DataType::Utf8))),
        "every aggregate must group on the pods' dictionary, not on expanded strings: {groups:?}\n{}",
        displayable(plan.as_ref()).indent(true)
    );
    assert_rewrite_changes_no_answer(
        table,
        oracle(&schema, vec![first, second])?,
        &[
            "SELECT json_get_str(attributes, 'k8s.pod.name') AS pod, count(*) AS c FROM {t} GROUP BY 1",
            "SELECT json_get_str(attributes, 'service.name') AS s, \
                    json_get_str(attributes, 'k8s.node.name') AS n, count(*) AS c \
             FROM {t} GROUP BY 1, 2",
            "SELECT count(*) AS c FROM {t} \
             WHERE json_get_str(attributes, 'k8s.pod.name') = 'cart-3c6ef372-1'",
            "SELECT id, json_get_str(attributes, 'k8s.pod.name') FROM {t} WHERE id % 997 = 0",
        ],
    )
    .await
}

/// A `GROUP BY` of a `json_get_str` answer that every file stores as a dictionary
/// groups on the dictionary the scan returns, reading the files' stored answers,
/// and answers as the oracle does in the names and types it has without the
/// rule. Once one file stores the column without a dictionary, the scan returns
/// the function's own type again. An empty table answers alike either way.
async fn json_key_group_by_reads_stored_dictionaries(fixture: TestFixture) -> TestResult {
    let schema = base_schema();
    let create = |name: &str| {
        create_table(
            &fixture,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            shared_runtime_env(),
        )
    };
    let table = Arc::new(create("json_key_dictionaries").await?);
    let table_id = fixture
        .catalog
        .get_table("json_key_dictionaries")
        .await?
        .table_id;
    let http = rows(
        &schema,
        0..1500,
        &logs_documents(41, 1500, Profile::Http),
        None,
    )?;
    let k8s = rows(
        &schema,
        1500..3000,
        &logs_documents(42, 1500, Profile::K8s),
        None,
    )?;
    let inline = rows(
        &schema,
        3000..3060,
        &logs_documents(43, 60, Profile::Http),
        None,
    )?;
    common::insert_batch(&table, http.clone()).await?;
    common::insert_batch(&table, k8s.clone()).await?;
    common::insert_batch(&table, inline.clone()).await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        60,
        "precondition: the third write must be inline"
    );

    let served = session(Rewrite::Served)?;
    served.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let status_by_path = STATUS_BY_PATH.replace("{t}", "t");
    let per_path =
        "SELECT json_get_str(attributes, 'url.path') AS p, count(*) AS c FROM t GROUP BY 1";
    // The first query captures the scan view, and caches the footers, that the
    // next one plans from.
    served.sql(&status_by_path).await?.collect().await?;
    let dictionary = stored_dictionary_type(DataType::Utf8);
    for sql in [status_by_path.as_str(), per_path] {
        let plan = served.sql(sql).await?.create_physical_plan().await?;
        let groups = aggregate_group_types(&plan)?;
        assert!(
            !groups.is_empty()
                && groups
                    .iter()
                    .all(|types| types.first() == Some(&dictionary)),
            "{sql}: every aggregate must group on the paths' dictionary, not on expanded strings: {groups:?}\n{}",
            displayable(plan.as_ref()).indent(true)
        );
    }
    // The status-by-path shape groups on the paths' dictionary and the status
    // codes, a key the aggregate packs into one integer.
    assert_packs_group_keys(
        &served,
        &status_by_path,
        &[dictionary.clone(), DataType::Int64],
    )
    .await?;
    // A comparison with a literal compares the dictionary with a dictionary
    // literal, which evaluates on the dictionary's values, not on a cast of
    // every row.
    let filtered =
        "SELECT count(*) FROM t WHERE json_get_str(attributes, 'url.path') = '/api/v1/items'";
    let logical = served.sql(filtered).await?.into_optimized_plan()?;
    let physical = served.sql(filtered).await?.create_physical_plan().await?;
    let rendered = logical.display_indent().to_string();
    eprintln!(
        "{filtered}\n{rendered}\n{}",
        displayable(physical.as_ref()).indent(true)
    );
    assert!(
        rendered.contains("= Dictionary(UInt32, Utf8(\"/api/v1/items\"))")
            && !rendered.contains("CAST("),
        "the comparison must be on the dictionary:\n{rendered}"
    );
    for sql in [status_by_path.as_str(), per_path] {
        let logical = served.sql(sql).await?.into_optimized_plan()?;
        let physical = served.sql(sql).await?.create_physical_plan().await?;
        eprintln!(
            "{sql}\n{}\n{}",
            logical.display_indent(),
            displayable(physical.as_ref()).indent(true)
        );
    }

    let answers_before = table.json_key_stored_answer_reads();
    let fields = output_fields(&served, &status_by_path).await?;
    assert!(
        table.json_key_stored_answer_reads() > answers_before,
        "the grouped scan must read the files' stored answers"
    );
    assert_eq!(
        fields
            .iter()
            .map(|(name, data_type, _)| (name.as_str(), data_type.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("p", DataType::Utf8),
            ("s", DataType::Int64),
            ("c", DataType::Int64)
        ],
        "the result keeps json_get_str's type"
    );
    assert_rewrite_changes_no_answer(
        Arc::clone(&table),
        oracle(&schema, vec![http.clone(), k8s.clone(), inline.clone()])?,
        QUERIES,
    )
    .await?;

    // A write whose paths never repeat stores them without a dictionary.
    let unique: Vec<Option<String>> = (3060..4560)
        .map(|id| {
            Some(format!(
                r#"{{"url.path": "/unique/{id}", "http.response.status_code": 200}}"#
            ))
        })
        .collect();
    let distinct = rows(&schema, 3060..4560, &unique, None)?;
    common::insert_batch(&table, distinct.clone()).await?;
    served.sql(&status_by_path).await?.collect().await?;
    assert!(
        !groups_on_a_dictionary(&served, &status_by_path).await?,
        "a file storing the paths without a dictionary must turn the dictionary off"
    );
    assert_rewrite_changes_no_answer(
        table,
        oracle(&schema, vec![http, k8s, inline, distinct])?,
        QUERIES,
    )
    .await?;

    // An empty table: no rows, in the types the query has without the rule.
    let empty = Arc::new(create("json_key_dictionaries_empty").await?);
    let reference = session(Rewrite::Off)?;
    reference.register_table("t", Arc::clone(&empty) as Arc<dyn TableProvider>)?;
    for query in QUERIES {
        let sql = query.replace("{t}", "t");
        let expected = sorted_rows(&reference, &sql).await?;
        let fields = output_fields(&reference, &sql).await?;
        for rewrite in REWRITES {
            let ctx = session(rewrite)?;
            ctx.register_table("t", Arc::clone(&empty) as Arc<dyn TableProvider>)?;
            assert_eq!(
                sorted_rows(&ctx, &sql).await?,
                expected,
                "{rewrite:?}: {sql}"
            );
            assert_eq!(
                output_fields(&ctx, &sql).await?,
                fields,
                "{rewrite:?}: {sql}"
            );
        }
    }
    Ok(())
}
