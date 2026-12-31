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

//! A directory of data files. Each instance has its own directory, exposed
//! as `${sources.<name>.path}`; a generated table is the directory
//! `<path>/<table>/` of part files. It cannot answer queries itself: a script
//! mirrors the generated rows into a database for that. `source-exec` writes
//! literal fixtures from a mapping of relative paths to text contents.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde_json::json;

use super::{Source, TextResult};
use crate::{
    docker::Container,
    generate::{Dialect, FileFormat, TableSpec, WriteMode},
};

/// Rows per written batch.
const BATCH_ROWS: usize = 65_536;

/// Numbers each fixture staged before it is renamed into place.
static STAGED: AtomicU64 = AtomicU64::new(0);

pub struct Files {
    root: PathBuf,
}

impl Files {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn dir(&self, namespace: &str) -> PathBuf {
        self.root.join(namespace)
    }
}

#[async_trait]
impl Source for Files {
    fn container(&self) -> Option<&Container> {
        None
    }

    async fn create_namespace(&self, namespace: &str) -> Result<super::Namespace> {
        let dir = self.dir(namespace);
        std::fs::create_dir_all(&dir)?;
        let mut extra = serde_json::Map::new();
        extra.insert("path".into(), json!(dir.display().to_string()));
        Ok(super::Namespace {
            params: json!({}),
            extra,
        })
    }

    async fn exec(&self, namespace: &str, text: &str) -> Result<()> {
        // A mapping writes literal fixtures such as JSON objects and SODA
        // documents which a generated rectangular table cannot represent.
        let files: std::collections::BTreeMap<String, String> = yaml::from_str(text).context(
            "files source-exec expects a YAML mapping of relative paths to text contents",
        )?;
        for (name, contents) in files {
            let path = Path::new(&name);
            anyhow::ensure!(
                !name.is_empty()
                    && path
                        .components()
                        .all(|c| matches!(c, std::path::Component::Normal(_))),
                "files source-exec path '{name}' must be relative and contain no parent components"
            );
            let path = self.dir(namespace).join(path);
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            // A reader such as a refresh sees the old contents or the new, never
            // a partly written file: write beside the namespaces, outside any
            // directory a dataset lists, then rename into place.
            let n = STAGED.fetch_add(1, Ordering::Relaxed);
            let staged = self.root.join(format!(".staged-{n}.writing"));
            tokio::fs::write(&staged, contents).await?;
            tokio::fs::rename(&staged, &path).await?;
        }
        Ok(())
    }

    async fn query(&self, _namespace: &str, sql: &str) -> Result<TextResult> {
        bail!("a files source answers no queries (`{sql}`); mirror its rows into a database")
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
        bail!("a files source is written with `generate`")
    }

    async fn list(&self, namespace: &str, prefix: &str) -> Result<Vec<String>> {
        let root = self.dir(namespace).join(prefix);
        let mut found = Vec::new();
        let mut pending = vec![root];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries {
                let path = entry?.path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    found.push(path.display().to_string());
                }
            }
        }
        Ok(found)
    }

    async fn sizes(&self, namespace: &str, prefix: &str) -> Result<Vec<(String, u64)>> {
        let mut sized = Vec::new();
        for path in self.list(namespace, prefix).await? {
            // A file deleted since the listing is no longer there to measure;
            // any other failure is reported rather than counted as zero bytes.
            let len = match std::fs::metadata(&path) {
                Ok(meta) => meta.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to read the size of '{path}'"));
                }
            };
            sized.push((path, len));
        }
        Ok(sized)
    }

    /// Writes the rows as `files` part files, numbered after any already
    /// there when appending.
    async fn generate(&self, namespace: &str, spec: &TableSpec) -> Result<u64> {
        let dir = self.dir(namespace).join(&spec.table);
        if spec.mode == WriteMode::Replace && dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        let first = std::fs::read_dir(&dir)?.count();
        let spec = spec.clone();
        // Encoding is CPU-bound; keep it off the async workers.
        tokio::task::spawn_blocking(move || write_parts(&dir, first, &spec))
            .await
            .context("file writer panicked")?
    }
}

pub(crate) fn write_parts(dir: &Path, first: usize, spec: &TableSpec) -> Result<u64> {
    // `files: 0` writes no part files. After `mode: replace` this leaves an
    // empty table directory, which is how a script removes the source files.
    if spec.files == 0 {
        return Ok(0);
    }
    let files = u64::from(spec.files);
    let per_file = spec.rows.div_ceil(files);
    let mut rows = crate::generate::rows(spec)?;
    let mut written = 0;
    for part in 0..files {
        let extension = match spec.format {
            FileFormat::Parquet => "parquet",
            FileFormat::Csv => "csv",
        };
        #[expect(clippy::cast_possible_truncation, reason = "part counts are small")]
        let path = dir.join(format!("part-{:05}.{extension}", first + part as usize));
        let file = std::fs::File::create(&path)
            .with_context(|| format!("Failed to create {}", path.display()))?;
        let mut writer = Writer::new(spec.format, file, spec)?;
        let mut left = per_file.min(spec.rows - written);
        // A part with no rows still needs a schema-bearing file (CSV header or
        // empty parquet). Otherwise `listed_object_is_data_file` rejects a
        // zero-byte part as if the source were missing.
        if left == 0 {
            writer.write(&crate::generate::to_batch(&spec.columns, &[])?)?;
        }
        while left > 0 {
            #[expect(clippy::cast_possible_truncation, reason = "bounded by BATCH_ROWS")]
            let take = left.min(BATCH_ROWS as u64) as usize;
            let chunk: Vec<_> = rows.by_ref().take(take).collect();
            writer.write(&crate::generate::to_batch(&spec.columns, &chunk)?)?;
            left -= take as u64;
            written += take as u64;
        }
        writer.close()?;
    }
    Ok(written)
}

enum Writer {
    Parquet(parquet::arrow::ArrowWriter<std::fs::File>),
    Csv(arrow::csv::Writer<std::fs::File>),
}

impl Writer {
    fn new(format: FileFormat, file: std::fs::File, spec: &TableSpec) -> Result<Self> {
        Ok(match format {
            FileFormat::Parquet => {
                let schema = crate::generate::to_batch(&spec.columns, &[])?.schema();
                Self::Parquet(parquet::arrow::ArrowWriter::try_new(file, schema, None)?)
            }
            FileFormat::Csv => Self::Csv(
                arrow::csv::WriterBuilder::new()
                    .with_header(true)
                    .build(file),
            ),
        })
    }

    fn write(&mut self, batch: &arrow::array::RecordBatch) -> Result<()> {
        match self {
            Self::Parquet(w) => w.write(batch)?,
            Self::Csv(w) => w.write(batch)?,
        }
        Ok(())
    }

    fn close(self) -> Result<()> {
        match self {
            Self::Parquet(w) => {
                w.close()?;
            }
            Self::Csv(_) => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(yaml: &str) -> TableSpec {
        yaml::from_str(yaml).expect("spec parses")
    }

    fn scratch(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "spicescript-write-parts-{}-{}",
            std::process::id(),
            label
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create scratch dir");
        dir
    }

    #[test]
    fn write_parts_zero_rows_writes_schema_bearing_files() {
        let dir = scratch("csv");
        let csv = spec(
            "table: facts\nrows: 0\nfiles: 1\nformat: csv\ncolumns: [{ name: id, sequence: 1 }]",
        );
        assert_eq!(write_parts(&dir, 0, &csv).expect("csv write"), 0);
        let csv_path = dir.join("part-00000.csv");
        let csv_bytes = std::fs::read(&csv_path).expect("read csv");
        assert!(!csv_bytes.is_empty(), "zero-row CSV must not be empty");
        assert!(
            std::str::from_utf8(&csv_bytes)
                .expect("csv utf8")
                .starts_with("id"),
            "zero-row CSV must include a header, got {csv_bytes:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);

        let parquet_dir = scratch("parquet");
        let parquet = spec(
            "table: facts\nrows: 0\nfiles: 1\nformat: parquet\ncolumns: [{ name: id, sequence: 1 }]",
        );
        assert_eq!(
            write_parts(&parquet_dir, 0, &parquet).expect("parquet write"),
            0
        );
        let parquet_path = parquet_dir.join("part-00000.parquet");
        let parquet_len = std::fs::metadata(&parquet_path)
            .expect("stat parquet")
            .len();
        assert!(parquet_len > 0, "zero-row parquet must not be empty");
        let _ = std::fs::remove_dir_all(&parquet_dir);

        let empty_dir = scratch("none");
        let none = spec(
            "table: facts\nrows: 0\nfiles: 0\nformat: csv\ncolumns: [{ name: id, sequence: 1 }]",
        );
        assert_eq!(write_parts(&empty_dir, 0, &none).expect("no files"), 0);
        assert!(
            std::fs::read_dir(&empty_dir)
                .expect("read empty dir")
                .next()
                .is_none()
        );
        let _ = std::fs::remove_dir_all(&empty_dir);
    }
}
