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

//! The `text_match(column, query)` predicate on an accelerated dataset with a full-text index:
//! it returns the rows `text_search` returns for the same query, keeps the other `WHERE`
//! predicates, accepts regexes, and gives the same answer on a column with no full-text index.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use app::AppBuilder;
use arrow::array::{Array, Int64Array, RecordBatch};
use runtime::Runtime;
use spicepod::acceleration::{Acceleration, Mode, RefreshMode};
use spicepod::component::dataset::Dataset;
use spicepod::param::Params;
use spicepod::semantic::{Column, FullTextSearchConfig};

use crate::utils::{register_test_connectors, run_query, runtime_ready_check};
use crate::{configure_test_datafusion, init_tracing};

const LOAD_TIMEOUT: Duration = Duration::from_mins(2);

fn logs_dataset(source: &str) -> Dataset {
    let mut dataset = Dataset::new(source, "logs");
    dataset.params = Some(Params::from_string_map(
        [("file_format".to_string(), "csv".to_string())]
            .into_iter()
            .collect(),
    ));
    dataset.columns = vec![
        Column::new("body")
            .with_full_text_search(FullTextSearchConfig::enabled().with_row_id("id")),
    ];
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::Memory),
        refresh_mode: Some(RefreshMode::Full),
        ..Acceleration::default()
    });
    dataset
}

fn write_fixture(dir: &tempfile::TempDir) -> anyhow::Result<String> {
    let csv = dir.path().join("logs.csv");
    std::fs::write(
        &csv,
        "id,service,body\n\
1,checkout,failed to place order\n\
2,checkout,order placed\n\
3,cart,failed to load cart\n\
4,cart,cart loaded\n\
5,checkout,connection refused\n\
6,payment,failed to charge card\n",
    )?;
    Ok(format!("file://{}", csv.display()))
}

async fn start_with(dataset: Dataset) -> anyhow::Result<Arc<Runtime>> {
    let app = AppBuilder::new("text_match").with_dataset(dataset).build();
    let rt = Arc::new(Runtime::builder().with_app(app).build().await);
    let load_rt = Arc::clone(&rt);
    tokio::select! {
        () = tokio::time::sleep(LOAD_TIMEOUT) => anyhow::bail!("timed out loading components"),
        () = load_rt.load_components() => {}
    }
    runtime_ready_check(&rt).await;
    Ok(rt)
}

/// The values of the first column of `batches`, cast to BIGINT.
fn first_column_i64(batches: &[RecordBatch]) -> anyhow::Result<Vec<i64>> {
    let mut values = Vec::new();
    for batch in batches {
        let column = arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Int64)?;
        let column = column
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("first column did not cast to BIGINT")?;
        values.extend((0..column.len()).map(|row| column.value(row)));
    }
    Ok(values)
}

async fn query_i64(rt: &Arc<Runtime>, sql: &str) -> anyhow::Result<Vec<i64>> {
    first_column_i64(&run_query(rt, sql).await?)
}

#[tokio::test]
async fn text_match_filters_rows_like_text_search() -> anyhow::Result<()> {
    let _tracing = init_tracing(None);
    configure_test_datafusion();
    register_test_connectors().await;

    let dir = tempfile::tempdir()?;
    let rt = start_with(logs_dataset(&write_fixture(&dir)?)).await?;

    for query in [
        "failed",
        "+failed +order",
        "failed -cart",
        "\"failed to place order\"",
    ] {
        let matched = query_i64(
            &rt,
            &format!("SELECT id FROM logs WHERE text_match(body, '{query}') ORDER BY id"),
        )
        .await?;
        let searched = query_i64(
            &rt,
            &format!("SELECT id FROM text_search(logs, '{query}', body, 1000) ORDER BY id"),
        )
        .await?;
        assert_eq!(matched, searched, "query {query}");
    }

    // `text_search` does not accept regexes, so this one has no `text_search` counterpart.
    assert_eq!(
        query_i64(
            &rt,
            "SELECT id FROM logs WHERE text_match(body, 'body:/conn.*/') ORDER BY id"
        )
        .await?,
        vec![5]
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT count(*) FROM logs WHERE text_match(body, 'failed')"
        )
        .await?,
        vec![3]
    );
    assert_eq!(
        query_i64(
            &rt,
            "SELECT id FROM logs WHERE service = 'checkout' AND text_match(body, 'failed OR order') ORDER BY id"
        )
        .await?,
        vec![1, 2]
    );

    // `service` has no full-text index, so this runs row by row and gives the same answer.
    assert_eq!(
        query_i64(
            &rt,
            "SELECT id FROM logs WHERE text_match(service, 'checkout') ORDER BY id"
        )
        .await?,
        vec![1, 2, 5]
    );
    // Inside OR the index rewrite does not apply; the result must not change.
    assert_eq!(
        query_i64(
            &rt,
            "SELECT id FROM logs WHERE text_match(body, 'failed') OR service = 'cart' ORDER BY id"
        )
        .await?,
        vec![1, 3, 4, 6]
    );

    rt.shutdown().await;
    Ok(())
}
