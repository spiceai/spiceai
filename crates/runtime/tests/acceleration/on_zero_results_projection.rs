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

#![expect(clippy::expect_used, reason = "test schema and runtime invariants")]

//! A `refresh_sql` that selects a subset of the source's columns, with
//! `on_zero_results: use_source`: the fallback must read the source columns the
//! query names, not the source columns at the accelerated schema's indices.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use app::AppBuilder;
use arrow::{array::RecordBatch, util::display::array_value_to_string};
use runtime::{Runtime, accelerated::AcceleratedTable};
use spicepod::{
    acceleration::{Acceleration, Mode, ZeroResultsAction},
    component::dataset::Dataset,
    param::Params,
};

use crate::{
    acceleration::load_runtime_datasets,
    configure_test_datafusion,
    utils::{register_test_connectors, run_query, test_request_context},
};

/// A query paired with the rows it must return, each row's values in output
/// column order. Ids 3 and 4 are outside the refresh, so they fall back.
const CASES: &[(&str, &[&[&str]])] = &[
    (
        "SELECT id, status FROM people WHERE id = 4",
        &[&["4", "banned"]],
    ),
    ("SELECT status FROM people WHERE id = 3", &[&["active"]]),
    (
        "SELECT status, id FROM people WHERE id = 4",
        &[&["banned", "4"]],
    ),
    (
        "SELECT count(*) FROM people WHERE status = 'banned'",
        &[&["1"]],
    ),
    ("SELECT id FROM people WHERE status = 'banned'", &[&["4"]]),
    // Accelerated hits, unchanged.
    (
        "SELECT id, status FROM people WHERE id = 1",
        &[&["1", "active"]],
    ),
    ("SELECT status FROM people WHERE id = 2", &[&["inactive"]]),
];

fn rows(batches: &[RecordBatch]) -> anyhow::Result<Vec<Vec<String>>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            Ok("NULL".to_string())
                        } else {
                            array_value_to_string(column, row)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
    }
    rows.sort();
    Ok(rows)
}

fn dataset(dir: &Path, mode: &Mode, refresh_sql: &str) -> Dataset {
    let mut dataset = Dataset::new(
        format!("file://{}", dir.join("people.csv").display()),
        "people",
    );
    dataset.params = Some(Params::from_string_map(
        [("file_format".to_string(), "csv".to_string())].into(),
    ));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(mode.clone()),
        on_zero_results: ZeroResultsAction::UseSource,
        refresh_sql: Some(refresh_sql.to_string()),
        params: Some(Params::from_string_map(
            [(
                "cayenne_file_path".to_string(),
                dir.join("people-cayenne").display().to_string(),
            )]
            .into(),
        )),
        ..Acceleration::default()
    });
    dataset
}

async fn check(mode: &Mode, refresh_sql: &str) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::write(
        dir.path().join("people.csv"),
        "id,city,status\n1,Seattle,active\n2,Seattle,inactive\n3,Portland,active\n4,Portland,banned\n",
    )?;
    let app = AppBuilder::new("on_zero_results_projection")
        .with_dataset(dataset(dir.path(), mode, refresh_sql))
        .build();
    configure_test_datafusion();
    let rt = Arc::new(Runtime::builder().with_app(app).build().await);
    let result: anyhow::Result<()> = async {
        load_runtime_datasets(&rt, Duration::from_mins(1)).await?;

        // The accelerator holds only the refresh's two columns and Seattle rows,
        // so ids 3 and 4 exercise the fallback against the wider source schema.
        let provider = rt
            .datafusion()
            .get_accelerated_table_provider("people")
            .await?;
        let accelerated = spice_table::find_layer::<AcceleratedTable>(
            provider.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .expect("the runtime registered an accelerated table");
        let accelerator = accelerated.get_accelerator();
        let columns: Vec<_> = accelerator
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        anyhow::ensure!(
            columns.len() == 2 && !columns.iter().any(|name| name == "city"),
            "the accelerator should hold only the refresh's columns, has {columns:?}"
        );
        let stored = rt
            .datafusion()
            .ctx
            .read_table(accelerator)?
            .collect()
            .await?;
        anyhow::ensure!(
            stored.iter().map(RecordBatch::num_rows).sum::<usize>() == 2,
            "the accelerator should hold the two Seattle rows"
        );

        let mut failures = Vec::new();
        for &(query, expected) in CASES {
            let expected: Vec<Vec<String>> = expected
                .iter()
                .map(|row| row.iter().map(ToString::to_string).collect())
                .collect();
            match run_query(&rt, query).await {
                Ok(batches) => {
                    let actual = rows(&batches)?;
                    if actual != expected {
                        failures.push(format!("{query}: expected {expected:?}, got {actual:?}"));
                    }
                }
                Err(error) => failures.push(format!("{query}: {error}")),
            }
        }
        anyhow::ensure!(
            failures.is_empty(),
            "{mode:?}, refresh_sql `{refresh_sql}`:\n{}",
            failures.join("\n")
        );
        Ok(())
    }
    .await;
    rt.shutdown().await;
    result.context("a projected refresh_sql must fall back to the source columns it names")
}

#[tokio::test]
async fn cayenne_on_zero_results_projected_refresh_sql() -> anyhow::Result<()> {
    register_test_connectors().await;
    test_request_context()
        .scope(async {
            let mut failures = Vec::new();
            for mode in [Mode::Memory, Mode::File] {
                for refresh_sql in [
                    // A non-prefix subset: `status` is column 1 here and 2 in the source.
                    "SELECT id, status FROM people WHERE city = 'Seattle'",
                    // The same subset, reordered relative to the source.
                    "SELECT status, id FROM people WHERE city = 'Seattle'",
                ] {
                    if let Err(error) = check(&mode, refresh_sql).await {
                        failures.push(format!("{error:#}"));
                    }
                }
            }
            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
        .await
}
