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

//! Iceberg tables and datasets shared by the metadata-file tests and the
//! distributed Iceberg tests in `runtime-http`, which include this file by path.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use iceberg::io::{LocalFsStorageFactory, StorageFactory};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{NestedField, PrimitiveType, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use iceberg_datafusion::IcebergTableProvider;
use spicepod::{component::dataset::Dataset, param::Params as DatasetParams};

use crate::utils::aws_session_token_param;

pub(crate) const NAMESPACE: &str = "db";
pub(crate) const TABLE: &str = "events";

/// Writes `db.events` (one `id BIGINT` column) under `warehouse`, one commit per
/// entry of `appends`, and returns the table root. Table creation is commit 0, so
/// after `n` appends the metadata files are versions `0..=n`, named the way a
/// catalog-managed table names them (`<N>-<uuid>.metadata.json`), with no
/// `version-hint.text`.
pub(crate) async fn write_table(warehouse: &Path, appends: &[&[i64]]) -> anyhow::Result<PathBuf> {
    write_table_at(
        &format!("file://{}", warehouse.display()),
        Arc::new(LocalFsStorageFactory),
        HashMap::new(),
        appends,
    )
    .await?;
    Ok(warehouse.join(NAMESPACE).join(TABLE))
}

/// [`write_table`] against any warehouse URL the `factory` can write, with
/// `props` (endpoint, credentials) passed to its file IO. The returned writer
/// appends further commits.
pub(crate) async fn write_table_at(
    warehouse_url: &str,
    factory: Arc<dyn StorageFactory>,
    mut props: HashMap<String, String>,
    appends: &[&[i64]],
) -> anyhow::Result<TableWriter> {
    props.insert(
        MEMORY_CATALOG_WAREHOUSE.to_string(),
        warehouse_url.to_string(),
    );
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(factory)
        .load("memory", props)
        .await?;
    let namespace = NamespaceIdent::new(NAMESPACE.to_string());
    catalog.create_namespace(&namespace, HashMap::new()).await?;
    let schema = iceberg::spec::Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()?;
    catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name(TABLE.to_string())
                .schema(schema)
                .build(),
        )
        .await?;

    let writer = TableWriter {
        catalog: Arc::new(catalog),
        namespace,
    };
    for rows in appends {
        writer.append(rows).await?;
    }
    Ok(writer)
}

/// Commits appends to the table [`write_table_at`] created.
pub(crate) struct TableWriter {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
}

impl TableWriter {
    /// Appends `rows` as one commit.
    pub(crate) async fn append(&self, rows: &[i64]) -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        let provider =
            IcebergTableProvider::try_new(Arc::clone(&self.catalog), self.namespace.clone(), TABLE)
                .await?;
        ctx.register_table("t", Arc::new(provider))?;
        let values = rows
            .iter()
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(", ");
        ctx.sql(&format!("INSERT INTO t VALUES {values}"))
            .await?
            .collect()
            .await?;
        Ok(())
    }
}

/// The metadata file name for each version of the table at `table_root`, indexed
/// by version.
pub(crate) fn metadata_file_names(table_root: &Path) -> anyhow::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(table_root.join("metadata"))? {
        names.push(entry?.file_name().to_string_lossy().to_string());
    }
    ordered_metadata_names(names)
}

/// The `<N>-<uuid>.metadata.json` names among `names`, indexed by version `N`,
/// which must run contiguously from 0.
pub(crate) fn ordered_metadata_names(
    names: impl IntoIterator<Item = String>,
) -> anyhow::Result<Vec<String>> {
    let mut files: Vec<(u64, String)> = names
        .into_iter()
        .filter_map(|name| {
            let version = name
                .strip_suffix(".metadata.json")?
                .split('-')
                .next()?
                .parse()
                .ok()?;
            Some((version, name))
        })
        .collect();
    files.sort();
    anyhow::ensure!(
        files.iter().enumerate().all(|(i, (v, _))| *v == i as u64),
        "expected contiguous metadata versions from 0, found {files:?}"
    );
    Ok(files.into_iter().map(|(_, name)| name).collect())
}

/// A dataset reading the table at `from` with `params`.
pub(crate) fn dataset_with_params(
    from: String,
    name: &str,
    params: HashMap<String, String>,
) -> Dataset {
    let mut dataset = Dataset::new(from, name);
    dataset.params = Some(DatasetParams::from_string_map(params));
    dataset
}

pub(crate) fn pinned_dataset(table_root: &Path, name: &str, param: &str, value: &str) -> Dataset {
    dataset_with_params(
        format!("iceberg:file://{}", table_root.display()),
        name,
        HashMap::from([(param.to_string(), value.to_string())]),
    )
}

/// The current metadata file Glue records for `namespace.table` in the shared
/// Iceberg test fixture, read with the same `AWS_ICEBERG_*` credentials the Glue
/// REST tests use. Looked up rather than written down, so a rewritten fixture moves
/// the pin with it and both reads always see the same snapshot.
pub(crate) async fn glue_metadata_location(namespace: &str, table: &str) -> anyhow::Result<String> {
    use anyhow::Context as _;
    let env = |name: &str| std::env::var(name).with_context(|| format!("{name} is not set"));
    let config = aws_sdk_glue::Config::builder()
        .credentials_provider(aws_sdk_glue::config::Credentials::new(
            env("AWS_ICEBERG_ACCESS_KEY_ID")?,
            env("AWS_ICEBERG_SECRET_ACCESS_KEY")?,
            crate::utils::nonempty_env("AWS_ICEBERG_SESSION_TOKEN"),
            None,
            "iceberg-test",
        ))
        .region(aws_sdk_glue::config::Region::new(env(
            "AWS_ICEBERG_REGION",
        )?))
        .behavior_version_latest()
        .build();
    let response = aws_sdk_glue::Client::from_conf(config)
        .get_table()
        .catalog_id(env("AWS_ICEBERG_ACCOUNT_ID")?)
        .database_name(namespace)
        .name(table)
        .send()
        .await?;
    response
        .table()
        .and_then(|table| table.parameters())
        .and_then(|parameters| parameters.get("metadata_location"))
        .cloned()
        .with_context(|| format!("Glue records no metadata_location for {namespace}.{table}"))
}

/// A dataset pinned to the Glue-recorded `metadata_location`, written the
/// documented way: `from` is the table root and `iceberg_metadata_path` the file
/// relative to it.
pub(crate) fn pinned_glue_dataset(metadata_location: &str, name: &str) -> anyhow::Result<Dataset> {
    let (root, file) = split_metadata_location(metadata_location)?;
    let mut params = glue_s3_params();
    params.insert(
        "iceberg_metadata_path".to_string(),
        format!("/metadata/{file}"),
    );
    Ok(dataset_with_params(format!("iceberg:{root}"), name, params))
}

/// Splits a metadata file URL into the table root and the file name.
pub(crate) fn split_metadata_location(metadata_location: &str) -> anyhow::Result<(&str, &str)> {
    metadata_location
        .rsplit_once("/metadata/")
        .ok_or_else(|| anyhow::anyhow!("'{metadata_location}' is not under a metadata/ directory"))
}

/// The S3 parameters that read the shared Glue fixture's data, from the
/// `AWS_ICEBERG_*` environment.
pub(crate) fn glue_s3_params() -> HashMap<String, String> {
    let mut params = HashMap::from([
        (
            "iceberg_s3_region".to_string(),
            "${ env:AWS_ICEBERG_REGION }".to_string(),
        ),
        (
            "iceberg_s3_access_key_id".to_string(),
            "${ env:AWS_ICEBERG_ACCESS_KEY_ID }".to_string(),
        ),
        (
            "iceberg_s3_secret_access_key".to_string(),
            "${ env:AWS_ICEBERG_SECRET_ACCESS_KEY }".to_string(),
        ),
    ]);
    params.extend(aws_session_token_param(
        "iceberg_s3_session_token",
        "AWS_ICEBERG_SESSION_TOKEN",
    ));
    params
}
