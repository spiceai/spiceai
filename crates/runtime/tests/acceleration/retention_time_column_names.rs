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

//! Cayenne `retention_period` / `refresh_data_window` on `time_column`s whose
//! names are reserved words or mixed case (`DATE`, `TIME`, `CreatedAt`), and on
//! ISO 8601 string columns written in the basic (compact) format `YYYYMMDD`.

use std::sync::Arc;

use app::AppBuilder;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use runtime::Runtime;
use spicepod::acceleration::{Acceleration, Mode, RefreshMode};
use spicepod::component::dataset::{Dataset, TimeFormat};
use spicepod::param::Params;

use crate::acceleration::count as sql_count;
use crate::utils::{runtime_ready_check, test_request_context, wait_until_true};

/// Days before today for the fresh rows, and for the stale rows.
const FRESH_DAYS: [i64; 3] = [1, 10, 100];
const STALE_DAYS: [i64; 3] = [400, 500, 600];

fn day(days_ago: i64) -> chrono::NaiveDate {
    chrono::Utc::now().date_naive() - chrono::Duration::days(days_ago)
}

/// Parquet of the stale rows (ids `0..3`) then the fresh rows (ids `3..6`),
/// each date written by `fmt` as Utf8 so compact `YYYYMMDD` is not inferred as
/// `Int64`.
fn write_source(path: &std::path::Path, column: &str, fmt: &str) -> Result<(), anyhow::Error> {
    let n = STALE_DAYS.len() + FRESH_DAYS.len();
    let ids = Int64Array::from_iter_values(0..i64::try_from(n)?);
    let dates = StringArray::from(
        STALE_DAYS
            .iter()
            .chain(FRESH_DAYS.iter())
            .map(|days_ago| {
                day(*days_ago)
                    .and_hms_opt(0, 0, 0)
                    .expect("midnight")
                    .format(fmt)
                    .to_string()
            })
            .collect::<Vec<_>>(),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(column, DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(dates)])?;
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

/// Dataset `name` is lowercase so unquoted SQL resolves it; `column` keeps the
/// reserved or mixed-case spelling under test.
fn dataset(
    source: &std::path::Path,
    name: &str,
    column: &str,
    retention: bool,
    cayenne_path: &std::path::Path,
) -> Dataset {
    let mut dataset = Dataset::new(format!("file://{}", source.display()), name);
    dataset.time_column = Some(column.to_string());
    dataset.time_format = Some(TimeFormat::ISO8601);
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        refresh_mode: Some(RefreshMode::Full),
        // Wide enough that the stale rows load, so retention is what hides them.
        refresh_data_window: Some("3650d".to_string()),
        retention_period: retention.then(|| "365d".to_string()),
        retention_check_enabled: retention,
        retention_check_interval: retention.then(|| "5s".to_string()),
        params: Some(Params::from_string_map(
            [(
                "cayenne_file_path".to_string(),
                cayenne_path.to_string_lossy().into_owned(),
            )]
            .into_iter()
            .collect(),
        )),
        ..Acceleration::default()
    });
    dataset
}

async fn start(app: app::App) -> Result<Arc<Runtime>, anyhow::Error> {
    let rt = Arc::new(Runtime::builder().with_app(app).build().await);
    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(2)) => {
            return Err(anyhow::Error::msg("Timeout waiting for components to load"));
        }
        () = Arc::clone(&rt).load_components() => {}
    }
    runtime_ready_check(&rt).await;
    Ok(rt)
}

async fn count(rt: &Arc<Runtime>, table: &str) -> Result<i64, anyhow::Error> {
    // Quote so a table whose name embeds a reserved word still resolves.
    sql_count(rt, &format!("SELECT COUNT(*) AS cnt FROM \"{table}\"")).await
}

fn slug(column: &str) -> String {
    column.to_ascii_lowercase()
}

/// Reserved-word and mixed-case `time_column` names stay queryable under
/// `retention_period`, and retention keeps exactly the fresh rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cayenne_retention_on_reserved_and_mixed_case_time_columns() -> Result<(), anyhow::Error> {
    let _tracing = crate::init_tracing(Some("integration=debug,info"));
    test_request_context()
        .scope(async {
            crate::configure_test_datafusion();
            let temp_dir = tempfile::tempdir()?;
            let cayenne_path = temp_dir.path().join("cayenne");
            let columns = ["DATE", "TIME", "CreatedAt"];
            let mut builder = AppBuilder::new("test_retention_time_column_names");
            for column in columns {
                let source = temp_dir.path().join(format!("{}.parquet", slug(column)));
                write_source(&source, column, "%Y-%m-%d")?;
                let slug = slug(column);
                builder = builder
                    .with_dataset(dataset(
                        &source,
                        &format!("ret_{slug}"),
                        column,
                        true,
                        &cayenne_path,
                    ))
                    .with_dataset(dataset(
                        &source,
                        &format!("noret_{slug}"),
                        column,
                        false,
                        &cayenne_path,
                    ));
            }
            let rt = start(builder.build()).await?;

            let all = i64::try_from(STALE_DAYS.len() + FRESH_DAYS.len())?;
            let fresh = i64::try_from(FRESH_DAYS.len())?;
            for column in columns {
                let slug = slug(column);
                let noret = format!("noret_{slug}");
                let ret = format!("ret_{slug}");
                let loaded = wait_until_true(std::time::Duration::from_mins(1), || {
                    let rt = Arc::clone(&rt);
                    let table = noret.clone();
                    async move { count(&rt, &table).await.is_ok_and(|n| n == all) }
                })
                .await;
                assert!(
                    loaded,
                    "{noret} should load all {all} rows, holds {:?}",
                    count(&rt, &noret).await
                );

                let retained = wait_until_true(std::time::Duration::from_mins(1), || {
                    let rt = Arc::clone(&rt);
                    let table = ret.clone();
                    async move { count(&rt, &table).await.is_ok_and(|n| n == fresh) }
                })
                .await;
                assert!(
                    retained,
                    "{ret}: retention_period 365d should keep the {fresh} fresh rows, holds {:?}",
                    count(&rt, &ret).await
                );
            }
            Ok(())
        })
        .await
}

/// ISO 8601 basic-format `YYYYMMDD` (and compact date-times) load through the
/// `refresh_data_window` and keep the same rows under `retention_period` as the
/// dashed `YYYY-MM-DD` control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cayenne_retention_on_compact_iso8601_dates() -> Result<(), anyhow::Error> {
    let _tracing = crate::init_tracing(Some("integration=debug,info"));
    test_request_context()
        .scope(async {
            crate::configure_test_datafusion();
            let temp_dir = tempfile::tempdir()?;
            let cayenne_path = temp_dir.path().join("cayenne");
            let spellings = [
                ("dashed", "%Y-%m-%d"),
                ("compact", "%Y%m%d"),
                ("compact_datetime", "%Y%m%dT%H%M%S"),
            ];
            let mut builder = AppBuilder::new("test_retention_compact_iso8601");
            for (name, fmt) in spellings {
                let source = temp_dir.path().join(format!("{name}.parquet"));
                write_source(&source, "obs_date", fmt)?;
                builder = builder
                    .with_dataset(dataset(
                        &source,
                        &format!("ret_{name}"),
                        "obs_date",
                        true,
                        &cayenne_path,
                    ))
                    .with_dataset(dataset(
                        &source,
                        &format!("noret_{name}"),
                        "obs_date",
                        false,
                        &cayenne_path,
                    ));
            }
            let rt = start(builder.build()).await?;

            let all = i64::try_from(STALE_DAYS.len() + FRESH_DAYS.len())?;
            let fresh = i64::try_from(FRESH_DAYS.len())?;
            for (name, _) in spellings {
                let noret = format!("noret_{name}");
                let ret = format!("ret_{name}");
                let loaded = wait_until_true(std::time::Duration::from_mins(1), || {
                    let rt = Arc::clone(&rt);
                    let table = noret.clone();
                    async move { count(&rt, &table).await.is_ok_and(|n| n == all) }
                })
                .await;
                assert!(
                    loaded,
                    "{noret} should load all {all} rows inside refresh_data_window, holds {:?}",
                    count(&rt, &noret).await
                );
                let retained = wait_until_true(std::time::Duration::from_mins(1), || {
                    let rt = Arc::clone(&rt);
                    let table = ret.clone();
                    async move { count(&rt, &table).await.is_ok_and(|n| n == fresh) }
                })
                .await;
                assert!(
                    retained,
                    "{ret}: retention_period 365d should keep the {fresh} fresh rows, holds {:?}",
                    count(&rt, &ret).await
                );
            }
            Ok(())
        })
        .await
}
