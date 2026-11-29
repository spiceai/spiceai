/*
Copyright 2026 The Spice.ai OSS Authors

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

//! What the JSON key-column rewrite's value functions save over applying the JSON
//! functions themselves to a key column.
//!
//! 1. Projection: per 8,192-row batch of a logs table's key columns, as a scan
//!    returns them (`Utf8View`, about 3% NULL), the original function and its
//!    value function on the same batch, the two arms interleaved batch by batch
//!    with their order alternating. Reports P99 and P99.9 per batch, wall and
//!    thread-CPU nanoseconds per row, and the sample count; the two arms' arrays
//!    are compared on every batch of the first pass.
//! 2. End to end: the status-by-path query over a Cayenne table of logs-like
//!    attribute documents (`JSON_KEY_E2E_ROWS`, default 4,194,304), whose files
//!    store the two keys, in a session with the rewrite. The "before" arm adds a
//!    rule after the rewrite that puts the original function back over each key
//!    column, the plan the rewrite built before value functions; both arms run
//!    alternately (`JSON_KEY_E2E_SAMPLES` each, default 1,000) and must return the
//!    same rows. Reports P99 and P99.9 and the sample count per arm.
//!
//! With `JSON_KEY_AA=1`, both arms of each measurement run the original
//! functions, to show the noise between two identical arms.
//!
//! Run with `cargo bench -p cayenne --bench json_key_value_functions`.

#![allow(
    clippy::expect_used,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, RecordBatch, StringArray, StringViewArray};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use cayenne::json_shred::CayenneJsonKeyRewrite;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProvider, MetadataCatalog};
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_functions_json::udfs::{
    json_as_text_udf, json_get_array_udf, json_get_bool_udf, json_get_float_udf, json_get_int_udf,
    json_get_json_udf, json_get_str_udf, json_get_udf, json_length_udf,
};

const BATCH_ROWS: usize = 8192;
const BATCHES: usize = 128;
const PASSES: usize = 80;

/// A small seeded generator, so every run measures the same values.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const STATUSES: [u64; 6] = [200, 201, 204, 404, 500, 503];
const AGENTS: [&str; 3] = [
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "curl/8.5.0",
    "okhttp/4.12.0",
];

fn url_path(rng: &mut Rng) -> String {
    format!(
        "/api/v1/{}/{}",
        ["items", "orders", "users", "carts"][rng.below(4) as usize],
        rng.below(200)
    )
}

/// One key column's batches: `value` spells each row's value text, about 3% of
/// rows are NULL (documents without the key).
fn key_column(seed: u64, value: impl Fn(&mut Rng) -> String) -> Vec<ArrayRef> {
    let mut rng = Rng(seed);
    (0..BATCHES)
        .map(|_| {
            let texts: Vec<Option<String>> = (0..BATCH_ROWS)
                .map(|_| (rng.below(100) >= 3).then(|| value(&mut rng)))
                .collect();
            Arc::new(StringViewArray::from(
                texts.iter().map(Option::as_deref).collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect()
}

/// The value function the rewrite applies in place of `original` over a key column,
/// among `value_functions`.
fn value_function(value_functions: &[Arc<ScalarUDF>], original: &ScalarUDF) -> Arc<ScalarUDF> {
    let name = format!("__cayenne_{}", original.name());
    value_functions
        .iter()
        .find(|udf| udf.name() == name)
        .map(Arc::clone)
        .unwrap_or_else(|| panic!("no value function {name}"))
}

/// The value functions, taken from a plan the rewrite builds.
fn cayenne_value_functions() -> Vec<Arc<ScalarUDF>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("temp dir");
        let table = create_table(&dir, "value_functions").await;
        append(
            &table,
            attributes_batch(&mut Rng(1), 0, 64, &table.schema()),
        )
        .await;
        let ctx = session(false);
        ctx.register_table("t", table as Arc<dyn TableProvider>)
            .expect("register");
        let calls: Vec<String> = [
            "json_get",
            "json_get_str",
            "json_get_int",
            "json_get_float",
            "json_get_bool",
            "json_get_json",
            "json_get_array",
            "json_as_text",
            "json_length",
        ]
        .iter()
        .map(|f| format!("{f}(attributes, 'url.path')"))
        .collect();
        let plan = ctx
            .sql(&format!("SELECT {} FROM t", calls.join(", ")))
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimize");
        let mut found = Vec::new();
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|expr| {
                    if let Expr::ScalarFunction(call) = expr
                        && call.func.name().starts_with("__cayenne_json_")
                    {
                        found.push(Arc::clone(&call.func));
                    }
                    Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
                })?;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .expect("walk");
        found
    })
}

fn call(
    udf: &ScalarUDF,
    values: &ArrayRef,
    return_field: &FieldRef,
    arg_fields: &[FieldRef],
) -> ArrayRef {
    udf.invoke_with_args(ScalarFunctionArgs {
        args: vec![ColumnarValue::Array(Arc::clone(values))],
        arg_fields: arg_fields.to_vec(),
        number_rows: values.len(),
        return_field: Arc::clone(return_field),
        config_options: Arc::new(ConfigOptions::default()),
    })
    .expect("invoke")
    .into_array(values.len())
    .expect("array")
}

fn percentile(sorted: &[Duration], percent: f64) -> Duration {
    let rank = ((sorted.len() as f64) * percent / 100.0).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// The calling thread's CPU time.
fn thread_cpu() -> Duration {
    let mut spec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `spec` is a valid timespec for the call to fill.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut spec) };
    assert_eq!(rc, 0, "clock_gettime");
    Duration::new(spec.tv_sec as u64, spec.tv_nsec as u32)
}

#[derive(Default)]
struct Arm {
    wall: Vec<Duration>,
    cpu: Duration,
}

impl Arm {
    fn time(&mut self, run: impl FnOnce() -> ArrayRef) -> ArrayRef {
        let cpu = thread_cpu();
        let started = Instant::now();
        let out = run();
        self.wall.push(started.elapsed());
        self.cpu += thread_cpu() - cpu;
        out
    }

    fn report(&mut self, label: &str, rows: usize) {
        let total: Duration = self.wall.iter().sum();
        self.wall.sort_unstable();
        println!(
            "  {label:<9} per {BATCH_ROWS}-row batch P99 {:>9.1?} P99.9 {:>9.1?} max {:>9.1?} ({} samples); {:.2} ns/row wall, {:.2} ns/row thread CPU",
            percentile(&self.wall, 99.0),
            percentile(&self.wall, 99.9),
            self.wall[self.wall.len() - 1],
            self.wall.len(),
            total.as_nanos() as f64 / rows as f64,
            self.cpu.as_nanos() as f64 / rows as f64,
        );
    }
}

fn projection(
    name: &str,
    original: &Arc<ScalarUDF>,
    value_functions: &[Arc<ScalarUDF>],
    batches: &[ArrayRef],
) {
    let value = if same_arms() {
        Arc::clone(original)
    } else {
        value_function(value_functions, original)
    };
    let arg_fields: Vec<FieldRef> = vec![Arc::new(Field::new("v", DataType::Utf8View, true))];
    let args = ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &[None],
    };
    let return_field = original.return_field_from_args(args).expect("return field");
    assert_eq!(
        value
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None],
            })
            .expect("return field"),
        return_field,
        "{name}: the value function returns another field"
    );
    let (mut before, mut after) = (Arm::default(), Arm::default());
    for pass in 0..PASSES {
        for (index, batch) in batches.iter().enumerate() {
            let mut run_before =
                || before.time(|| black_box(call(original, batch, &return_field, &arg_fields)));
            let (a, b) = if (pass + index) % 2 == 0 {
                let a = run_before();
                let b = after.time(|| black_box(call(&value, batch, &return_field, &arg_fields)));
                (a, b)
            } else {
                let b = after.time(|| black_box(call(&value, batch, &return_field, &arg_fields)));
                let a = run_before();
                (a, b)
            };
            if pass == 0 {
                assert_eq!(a.as_ref(), b.as_ref(), "{name}: batch {index} differs");
            }
        }
    }
    let rows = BATCHES * BATCH_ROWS * PASSES;
    println!("{name} ({} rows x {PASSES} passes):", BATCHES * BATCH_ROWS);
    before.report("original", rows);
    after.report(if same_arms() { "original'" } else { "value fn" }, rows);
}

/// Whether both arms of each measurement run the same functions (`JSON_KEY_AA=1`).
fn same_arms() -> bool {
    std::env::var("JSON_KEY_AA").is_ok_and(|v| v == "1")
}

/// One attributes document of an HTTP service's request log; about 3% lack
/// `url.path`.
fn attributes(rng: &mut Rng) -> String {
    let path = if rng.below(100) < 3 {
        String::new()
    } else {
        format!(r#""url.path":"{}","#, url_path(rng))
    };
    let mut doc = format!(
        r#"{{"http.request.method":"{}",{path}"http.response.status_code":{},"duration_ms":{},"client.address":"10.0.{}.{}","server.address":"api.example.com","user_agent.original":"{}","trace.sampled":{}"#,
        METHODS[rng.below(4) as usize],
        STATUSES[rng.below(6) as usize],
        rng.below(5000),
        rng.below(256),
        rng.below(256),
        AGENTS[rng.below(3) as usize],
        rng.below(2) == 0,
    );
    if rng.below(10) < 3 {
        doc.push_str(r#","error.type":"timeout""#);
    }
    doc.push('}');
    doc
}

fn table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8, true),
    ]))
}

fn attributes_batch(rng: &mut Rng, start: i64, rows: usize, schema: &SchemaRef) -> RecordBatch {
    let docs: Vec<String> = (0..rows).map(|_| attributes(rng)).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(arrow::array::Int64Array::from_iter_values(
                start..start + rows as i64,
            )),
            Arc::new(StringArray::from(docs)),
        ],
    )
    .expect("batch")
}

async fn create_table(dir: &tempfile::TempDir, name: &str) -> Arc<CayenneTableProvider> {
    let data_path = dir.path().join("data");
    tokio::fs::create_dir_all(&data_path)
        .await
        .expect("data dir");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.path().join("catalog.db").to_string_lossy()
        ))
        .expect("catalog"),
    );
    catalog.init().await.expect("catalog init");
    let ctx = SessionContext::new();
    Arc::new(
        CayenneTableProvider::create_table(
            catalog as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: table_schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: data_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    inline_max_buffer_bytes: 0,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
            ctx.runtime_env(),
        )
        .await
        .expect("create table"),
    )
}

async fn append(table: &Arc<CayenneTableProvider>, batch: RecordBatch) {
    let ctx = SessionContext::new();
    let schema = Arc::clone(batch.schema_ref());
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("exec");
    let insert = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("insert plan");
    datafusion::physical_plan::collect(insert, ctx.task_ctx())
        .await
        .expect("insert");
}

/// Puts the original function back over each key column the rewrite gave a value
/// function: the plan the rewrite built before value functions.
#[derive(Debug)]
struct OriginalFunctionsOverKeyColumns;

fn original_function(name: &str) -> Option<Arc<ScalarUDF>> {
    Some(match name.strip_prefix("__cayenne_")? {
        "json_get" => json_get_udf(),
        "json_get_str" => json_get_str_udf(),
        "json_get_int" => json_get_int_udf(),
        "json_get_float" => json_get_float_udf(),
        "json_get_bool" => json_get_bool_udf(),
        "json_get_json" => json_get_json_udf(),
        "json_get_array" => json_get_array_udf(),
        "json_as_text" => json_as_text_udf(),
        "json_length" => json_length_udf(),
        _ => return None,
    })
}

impl OptimizerRule for OriginalFunctionsOverKeyColumns {
    fn name(&self) -> &'static str {
        "original_functions_over_key_columns"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| match expr {
                Expr::ScalarFunction(call) => match original_function(call.func.name()) {
                    Some(original) => Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(original, call.args),
                    ))),
                    None => Ok(Transformed::no(Expr::ScalarFunction(call))),
                },
                other => Ok(Transformed::no(other)),
            })
        })
    }
}

/// A session with `DataFusion`'s rules, the JSON functions and the rewrite; with
/// `original_functions`, the rule that undoes the value functions after it.
fn session(original_functions: bool) -> SessionContext {
    let mut builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_default_features()
        .with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()));
    if original_functions {
        builder = builder.with_optimizer_rule(Arc::new(OriginalFunctionsOverKeyColumns));
    }
    let mut state = builder.build();
    datafusion_functions_json::register_all(&mut state).expect("json functions");
    SessionContext::new_with_state(state)
}

const STATUS_BY_PATH: &str = "SELECT json_get_str(attributes, 'url.path') AS path, \
     json_get_int(attributes, 'http.response.status_code') AS status, count(*) AS c \
     FROM t GROUP BY 1, 2";

async fn sorted_rows(ctx: &SessionContext) -> Vec<String> {
    let batches = ctx
        .sql(STATUS_BY_PATH)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("run");
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).expect("render"))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows.sort_unstable();
    rows
}

fn end_to_end() {
    let rows: usize = std::env::var("JSON_KEY_E2E_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4 << 20);
    let samples: usize = std::env::var("JSON_KEY_E2E_SAMPLES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("temp dir");
        let table = create_table(&dir, "logs").await;
        let schema = table.schema();
        let mut rng = Rng(20_261_128);
        let started = Instant::now();
        let mut written = 0;
        while written < rows {
            let chunk = (rows - written).min(1 << 18);
            append(
                &table,
                attributes_batch(&mut rng, written as i64, chunk, &schema),
            )
            .await;
            written += chunk;
        }
        println!("end to end: wrote {rows} rows in {:?}", started.elapsed());

        let mut arms = Vec::new();
        // The original functions, then the value functions (or the original
        // functions again, for an A/A run).
        for original_functions in [true, same_arms()] {
            let ctx = session(original_functions);
            ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
                .expect("register");
            let physical = ctx
                .sql(STATUS_BY_PATH)
                .await
                .expect("plan")
                .create_physical_plan()
                .await
                .expect("physical plan");
            let rendered = displayable(physical.as_ref()).indent(true).to_string();
            // The projection over the key columns; a scan that takes it spells a key
            // column as the expression deriving it.
            let projection = rendered
                .lines()
                .find(|line| line.contains("json_get_str("))
                .unwrap_or("")
                .trim()
                .to_string();
            let label = match (original_functions, arms.len()) {
                (true, 0) => "original",
                (true, _) => "original'",
                (false, _) => "value fn",
            };
            let value_function = projection.contains("__cayenne_json_get_str(__cayenne_json_");
            let original = projection
                .replace("__cayenne_json_get_str(", "")
                .contains("json_get_str(__cayenne_json_");
            assert!(
                if original_functions {
                    original && !value_function
                } else {
                    value_function && !original
                },
                "{label}: unexpected projection {projection}\n{rendered}"
            );
            let shown = projection
                .find("projection=[")
                .and_then(|start| {
                    projection[start..]
                        .find("], ")
                        .map(|end| &projection[start..=start + end])
                })
                .unwrap_or(&projection);
            println!("  {label}: {shown}");
            arms.push((label, ctx, Vec::with_capacity(samples)));
        }
        let reference = sorted_rows(&arms[0].1).await;
        assert!(reference.len() > 100, "too few groups: {}", reference.len());
        assert_eq!(
            sorted_rows(&arms[1].1).await,
            reference,
            "the arms return different rows"
        );
        for sample in 0..samples {
            for turn in 0..2 {
                let arm = (sample + turn) % 2;
                let (_, ctx, times) = &mut arms[arm];
                let started = Instant::now();
                let batches = ctx
                    .sql(STATUS_BY_PATH)
                    .await
                    .expect("plan")
                    .collect()
                    .await
                    .expect("run");
                times.push(started.elapsed());
                black_box(batches);
            }
        }
        for (label, _, times) in &mut arms {
            times.sort_unstable();
            println!(
                "  {label:<9} query P99 {:>9.1?} P99.9 {:>9.1?} max {:>9.1?} min {:>9.1?} ({} samples)",
                percentile(times, 99.0),
                percentile(times, 99.9),
                times[times.len() - 1],
                times[0],
                times.len()
            );
        }
    });
}

fn main() {
    let paths = key_column(1, |rng| format!("\"{}\"", url_path(rng)));
    let statuses = key_column(2, |rng| STATUSES[rng.below(6) as usize].to_string());
    let durations = key_column(3, |rng| rng.below(5000).to_string());
    let decimal_durations = key_column(4, |rng| {
        format!("{}.{:03}", rng.below(5000), rng.below(1000))
    });
    // The value functions are built into plans only; take them from one.
    let value_functions = cayenne_value_functions();
    assert_eq!(value_functions.len(), 9, "{value_functions:?}");
    projection(
        "json_get_str(url.path)",
        &json_get_str_udf(),
        &value_functions,
        &paths,
    );
    projection(
        "json_get_int(http.response.status_code)",
        &json_get_int_udf(),
        &value_functions,
        &statuses,
    );
    projection(
        "json_get_int(duration_ms)",
        &json_get_int_udf(),
        &value_functions,
        &durations,
    );
    projection(
        "json_get_float(duration, decimal)",
        &json_get_float_udf(),
        &value_functions,
        &decimal_durations,
    );
    if std::env::var("JSON_KEY_E2E").map_or(true, |v| v != "0") {
        end_to_end();
    }
}
