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

//! SQLite files written and queried through the independent `sqlite3` CLI.
//! Each instance owns one file; `.adbc_params` selects the installed SQLite
//! ADBC driver. Set `SPICESCRIPT_SQLITE_DRIVER` to its shared library path.

use std::{path::PathBuf, process::Stdio};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use indexmap::IndexMap;
use serde_json::json;
use tokio::io::AsyncWriteExt;

use super::{Namespace, Source, TextResult};
use crate::{docker::Container, generate::Dialect};

#[derive(serde::Deserialize)]
struct Column {
    name: String,
}

pub struct Sqlite {
    dir: PathBuf,
    driver: PathBuf,
}

impl Sqlite {
    pub async fn start(dir: PathBuf) -> Result<Self> {
        tokio::fs::create_dir_all(&dir).await?;
        let driver = std::env::var("SPICESCRIPT_SQLITE_DRIVER")
            .context("set SPICESCRIPT_SQLITE_DRIVER to the SQLite ADBC shared library (install adbc-driver-sqlite)")?;
        Ok(Self {
            dir: tokio::fs::canonicalize(dir).await?,
            driver: tokio::fs::canonicalize(driver).await.context(
                "SPICESCRIPT_SQLITE_DRIVER must name an existing SQLite ADBC shared library",
            )?,
        })
    }

    fn path(&self, namespace: &str) -> PathBuf {
        self.dir.join(format!("{namespace}.sqlite"))
    }

    async fn run(&self, namespace: &str, sql: &str, read_only: bool) -> Result<String> {
        let mut command = tokio::process::Command::new("sqlite3");
        command.args(["-batch", "-bail", "-json"]);
        if read_only {
            command.arg("-readonly");
        }
        let mut child = command
            .arg(self.path(namespace))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("start sqlite3 (install the SQLite CLI)")?;
        let mut stdin = child.stdin.take().context("sqlite3 stdin")?;
        stdin.write_all(sql.as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        drop(stdin);
        let output = child.wait_with_output().await?;
        ensure!(
            output.status.success(),
            "sqlite3 failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).context("sqlite3 returned non-UTF-8 encoded output")
    }
}

#[async_trait]
impl Source for Sqlite {
    fn container(&self) -> Option<&Container> {
        None
    }

    async fn create_namespace(&self, namespace: &str) -> Result<Namespace> {
        self.run(namespace, "PRAGMA user_version = 0;", false)
            .await?;
        let path = self.path(namespace);
        let params = json!({
            "adbc_driver": "sqlite",
            "adbc_uri": path,
            "adbc_driver_path": self.driver,
        });
        let mut result = Namespace::params(params.clone());
        result.extra.insert("path".into(), json!(path));
        result.extra.insert("adbc_params".into(), params);
        Ok(result)
    }

    async fn exec(&self, namespace: &str, sql: &str) -> Result<()> {
        self.run(namespace, sql, false).await.map(|_| ())
    }

    async fn query(&self, namespace: &str, sql: &str) -> Result<TextResult> {
        // SQLite's JSON renderer truncates text at a NUL and emits duplicate
        // object keys for duplicate aliases. Discover positional columns through
        // a temporary view, then hex-encode every value before JSON renders it.
        // TEMP objects do not modify the read-only source database.
        let sql = sql.trim().trim_end_matches(';');
        let view = format!("CREATE TEMP VIEW spicescript_oracle AS {sql};");
        let metadata = self
            .run(
                namespace,
                &format!("{view} PRAGMA temp.table_info(spicescript_oracle);"),
                true,
            )
            .await?;
        let columns: Vec<String> = serde_json::from_str::<Vec<Column>>(&metadata)?
            .into_iter()
            .map(|c| c.name)
            .collect();
        ensure!(!columns.is_empty(), "SQLite oracle query has no columns");
        let encoded = columns.iter().enumerate().map(|(i, name)| {
            let name = name.replace('"', "\"\"");
            // One output column per input avoids SQLite's function-argument
            // limit, which is smaller than its supported table width.
            format!("json_array(typeof(\"{name}\"), CASE typeof(\"{name}\") WHEN 'real' THEN hex(printf('%!.17g', \"{name}\")) ELSE hex(\"{name}\") END) AS c{i}")
        }).collect::<Vec<_>>().join(", ");
        // Materialization evaluates volatile expressions once, so typeof()
        // and hex() describe the same value. Requires SQLite 3.35 or newer.
        let text = self.run(namespace, &format!("{view} WITH encoded_input AS MATERIALIZED (SELECT * FROM spicescript_oracle) SELECT {encoded} FROM encoded_input;"), true).await?;
        let records: Vec<IndexMap<String, String>> = if text.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&text)?
        };
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            ensure!(
                record.len() == columns.len(),
                "SQLite oracle row width differs from its schema"
            );
            let cells = (0..columns.len())
                .map(|i| {
                    let value = record
                        .get(&format!("c{i}"))
                        .context("SQLite oracle omitted an encoded column")?;
                    serde_json::from_str::<(String, String)>(value)
                        .context("invalid SQLite encoded cell")
                })
                .collect::<Result<Vec<_>>>()?;
            let row = cells
                .into_iter()
                .map(|(kind, value)| {
                    if kind == "null" {
                        return Ok(None);
                    }
                    let bytes = hex::decode(&value).context("invalid SQLite hex value")?;
                    if kind == "blob" {
                        return Ok(Some(format!("\\x{value}")));
                    }
                    Ok(Some(
                        String::from_utf8(bytes).context("SQLite text is not UTF-8")?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            rows.push(row);
        }
        Ok(TextResult { columns, rows })
    }

    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    async fn load(
        &self,
        _namespace: &str,
        _table: &str,
        _columns: &[String],
        _rows: &mut (dyn Iterator<Item = Vec<Option<String>>> + Send),
    ) -> Result<u64> {
        bail!("a SQLite table is written with source-exec")
    }
}
