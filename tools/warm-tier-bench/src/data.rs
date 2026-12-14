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

//! Test data: TPC-H `lineitem` from `DuckDB`'s `dbgen`, written as Vortex files
//! the way Cayenne writes them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use datafusion::common::GetExt;
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use serde_json::json;
use vortex_datafusion::{VortexFormatFactory, VortexTableOptions};

/// Writes a Parquet file as Vortex files under `<data_dir>/<table>/`, with an
/// optional padding column of `pad` hex characters per row.
pub async fn load(
    parquet: &Path,
    data_dir: &Path,
    table: &str,
    target_file_mb: usize,
    pad: usize,
) -> Result<()> {
    let opts = VortexTableOptions {
        target_file_size_mb: target_file_mb,
        ..Default::default()
    };
    let factory = Arc::new(VortexFormatFactory::new().with_options(opts));
    // One partition keeps the source's sort order across the written files.
    let mut config = SessionConfig::new().with_target_partitions(1);
    // Names keep their spelling, as in Spice SQL.
    config.options_mut().sql_parser.enable_ident_normalization = false;
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(formats) = builder.file_formats() {
        formats.push(factory as _);
    }
    let ctx = SessionContext::new_with_state(builder.build());
    ctx.register_parquet(
        "src",
        parquet.to_string_lossy().as_ref(),
        ParquetReadOptions::default(),
    )
    .await?;
    let dest = data_dir.join(table);
    std::fs::create_dir_all(&dest)?;
    let started = Instant::now();
    let select = if pad == 0 {
        "SELECT * FROM src".to_string()
    } else {
        let parts: Vec<String> = (0..pad.div_ceil(32))
            .map(|i| format!("md5(concat(CAST(l_orderkey AS VARCHAR), '-', CAST(l_linenumber AS VARCHAR), '-{i}'))"))
            .collect();
        format!(
            "SELECT *, left(concat({}), {pad}) AS l_pad FROM src",
            parts.join(", ")
        )
    };
    ctx.sql(&format!(
        "COPY ({select}) TO '{}/' STORED AS VORTEX",
        dest.display()
    ))
    .await?
    .collect()
    .await?;
    let mut files = 0;
    let mut bytes = 0;
    for e in std::fs::read_dir(&dest)? {
        let m = e?.metadata()?;
        files += 1;
        bytes += m.len();
    }
    println!(
        "{}",
        json!({"loaded": dest, "files": files, "bytes": bytes, "secs": started.elapsed().as_secs_f64()})
    );
    Ok(())
}

/// Generates TPC-H `lineitem` at scale factor `sf` with the `DuckDB` CLI, sorted
/// by `l_orderkey`, and loads it as `<data_dir>/<table>/`.
pub async fn generate(
    duckdb: &str,
    sf: u32,
    data_dir: &Path,
    table: &str,
    target_file_mb: usize,
) -> Result<()> {
    std::fs::create_dir_all(data_dir)?;
    let parquet: PathBuf = data_dir.join(format!("lineitem_sf{sf}.parquet"));
    if parquet.exists() {
        println!("{}", json!({"reusing": parquet}));
    } else {
        let sql = format!(
            "INSTALL tpch; LOAD tpch; CALL dbgen(sf={sf}); \
             COPY (SELECT * FROM lineitem ORDER BY l_orderkey, l_linenumber) TO '{}' \
             (FORMAT parquet, ROW_GROUP_SIZE 1000000);",
            parquet.display()
        );
        let status = tokio::process::Command::new(duckdb)
            .arg("-c")
            .arg(&sql)
            .status()
            .await
            .with_context(|| {
                format!("running `{duckdb}`; install the DuckDB CLI or pass --duckdb <path>")
            })?;
        ensure!(status.success(), "`{duckdb} -c {sql:?}` failed: {status}");
    }
    let dest = data_dir.join(table);
    ensure!(
        !dest.exists() || std::fs::read_dir(&dest)?.next().is_none(),
        "{} already holds files; remove it to regenerate",
        dest.display()
    );
    load(&parquet, data_dir, table, target_file_mb, 0).await
}
