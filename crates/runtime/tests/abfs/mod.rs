/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

//! Azure Blob File System (ABFS) connector tests.
//!
//! These tests verify the Azure Blob Storage integration, including patches from
//! the `spiceai/arrow-rs` fork that optimize Parquet reading on Azure.

use crate::{
    RecordBatch, init_tracing,
    utils::{register_test_connectors, test_request_context},
};

use anyhow::anyhow;
use app::AppBuilder;
use bollard::secret::HealthConfig;
use bytes::Bytes;
use datafusion::assert_batches_eq;
use futures::TryStreamExt;
use object_store::{
    ObjectStoreExt, PutPayload,
    azure::{AzureAccessKey, AzureAuthorizer, AzureCredential, MicrosoftAzureBuilder},
    client::{ClientOptions, HttpConnector, HttpRequestBody, ReqwestConnector},
    path::Path,
};
use runtime::Runtime;
use spicepod::{component::dataset::Dataset, param::Params as DatasetParams};
use std::{sync::Arc, time::Duration};
use tracing::instrument;

use crate::{
    configure_test_datafusion,
    docker::{ContainerRunnerBuilder, RunningContainer, wait_for_tcp_port},
};

const AZURITE_CONTAINER_START_TIMEOUT: Duration = Duration::from_mins(3);
const AZURITE_HOST_PORT_READY_TIMEOUT: Duration = Duration::from_mins(1);
const AZURITE_ACCOUNT: &str = "devstoreaccount1";
const AZURITE_ACCOUNT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const AZURITE_CONTAINER: &str = "testcontainer";

#[instrument]
pub async fn start_azurite_docker_container() -> Result<RunningContainer, anyhow::Error> {
    let running_container = ContainerRunnerBuilder::new("spice_test_azurite")
        .image("mcr.microsoft.com/azure-storage/azurite:latest".to_string())
        .publish_port(10001)
        .publish_port(10000)
        .healthcheck(HealthConfig {
            test: Some(vec![
                "CMD-SHELL".to_string(),
                "netstat -tulpn | grep 10000".to_string(),
            ]),
            interval: Some(1_000_000_000), // 1s
            timeout: Some(5_000_000_000),  // 5s
            retries: Some(60),
            start_period: Some(10_000_000_000), // 10s
            start_interval: None,
        })
        .build()?
        .run(Some(AZURITE_CONTAINER_START_TIMEOUT))
        .await?;

    wait_for_tcp_port(
        "127.0.0.1",
        running_container.host_port(10000)?,
        AZURITE_HOST_PORT_READY_TIMEOUT,
    )
    .await?;
    Ok(running_container)
}

pub async fn upload_sample_file(port: u16) -> Result<(), anyhow::Error> {
    create_azurite_container(port).await?;
    tracing::trace!("Storage container created");
    tracing::trace!("Uploading sample file");
    let sample_file = include_str!("../test_data/taxi_sample.csv");
    put_azurite_blob(
        port,
        "taxi_sample.csv",
        Bytes::copy_from_slice(sample_file.as_bytes()),
    )
    .await?;
    tracing::trace!("Sample file uploaded");
    Ok(())
}

async fn create_azurite_container(port: u16) -> Result<(), anyhow::Error> {
    let credential = AzureCredential::AccessKey(AzureAccessKey::try_new(AZURITE_ACCOUNT_KEY)?);
    let mut request = http::Request::put(format!(
        "http://127.0.0.1:{port}/{AZURITE_ACCOUNT}/{AZURITE_CONTAINER}?restype=container"
    ))
    .body(HttpRequestBody::empty())?;
    AzureAuthorizer::new(&credential, AZURITE_ACCOUNT).try_authorize(&mut request)?;

    let client =
        ReqwestConnector::default().connect(&ClientOptions::default().with_allow_http(true))?;
    let response = client.execute(request).await?;
    if !response.status().is_success() {
        return Err(anyhow!(
            "Azurite container creation failed with status {}",
            response.status()
        ));
    }
    Ok(())
}

async fn put_azurite_blob(port: u16, path: &str, contents: Bytes) -> Result<(), anyhow::Error> {
    let store = MicrosoftAzureBuilder::new()
        .with_container_name(AZURITE_CONTAINER)
        .with_account(AZURITE_ACCOUNT)
        .with_access_key(AZURITE_ACCOUNT_KEY)
        .with_endpoint(format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}"))
        .with_allow_http(true)
        .build()?;
    store
        .put(&Path::from(path), PutPayload::from(contents))
        .await?;
    Ok(())
}

pub async fn prepare_container() -> Result<RunningContainer, anyhow::Error> {
    let azurite_container = start_azurite_docker_container().await?;
    tracing::info!("Azurite container started");
    tracing::info!("Uploading sample file to Azure Blob Storage");
    match upload_sample_file(azurite_container.host_port(10000)?).await {
        Ok(()) => Ok(azurite_container),
        Err(e) => {
            azurite_container.stop().await?;
            azurite_container.remove().await?;
            Err(e)
        }
    }
}

#[tokio::test]
async fn test_spice_with_abfs() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);
    tracing::info!("Starting AzureBlobFS connector test");
    let azurite_container = prepare_container().await?;

    let res = test_request_context()
        .scope(run_queries(azurite_container.host_port(10000)?))
        .await;
    tracing::info!("Test completed");
    azurite_container.stop().await?;
    azurite_container.remove().await?;
    res.map_err(|e| anyhow::anyhow!(e))
}

fn make_test_query(table_name: &str) -> String {
    format!("SELECT DISTINCT(\"VendorID\") FROM {table_name} ORDER BY \"VendorID\" DESC")
}

fn azurite_params(port: u16) -> std::collections::HashMap<String, String> {
    std::collections::HashMap::from([
        ("abfs_account".into(), AZURITE_ACCOUNT.into()),
        ("abfs_access_key".into(), AZURITE_ACCOUNT_KEY.into()),
        (
            "abfs_endpoint".into(),
            format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}"),
        ),
        ("allow_http".into(), "true".into()),
    ])
}

async fn run_queries(port: u16) -> Result<(), anyhow::Error> {
    let mut emulator_dataset = Dataset::new("abfs://testcontainer/taxi_sample.csv", "emulator");
    let emulator_params = DatasetParams::from_string_map(azurite_params(port));
    emulator_dataset.params = Some(emulator_params);

    let mut abfs_dataset = Dataset::new(
        "abfs://data/taxi_small_samples/taxi_sample.csv",
        "abfs_prefix",
    );
    let abfs_params = DatasetParams::from_string_map(
        vec![
            (
                "abfs_account".to_string(),
                "spiceaidemodatasets".to_string(),
            ),
            // `skip_signature` is required for Anonymous blob access
            ("abfs_skip_signature".to_string(), "true".to_string()),
        ]
        .into_iter()
        .collect(),
    );
    abfs_dataset.params = Some(abfs_params);

    let app = AppBuilder::new("azure_connector_test")
        .with_dataset(emulator_dataset)
        .with_dataset(abfs_dataset)
        .build();

    configure_test_datafusion();
    register_test_connectors().await;
    let rt = Runtime::builder().with_app(app).build().await;

    let cloned_rt = Arc::new(rt.clone());

    // Set a timeout for the test
    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
            return Err(anyhow!("Timed out waiting for datasets to load".to_string()));
        }
        () = cloned_rt.load_components() => {}
    }

    let queries = vec![
        ("abfs_prefix", make_test_query("abfs_prefix")),
        ("emulator", make_test_query("emulator")),
    ];

    let expected_results = [
        "+----------+",
        "| VendorID |",
        "+----------+",
        "| 2        |",
        "| 1        |",
        "+----------+",
    ];

    for (dataset_name, query) in queries {
        tracing::info!("Running query: {}", dataset_name);

        let query_result = rt
            .datafusion()
            .query_builder(&query)
            .build()
            .run()
            .await
            .map_err(|e| anyhow!(format!("query `{query}` to plan: {e}")))?;

        let data = query_result
            .data
            .try_collect::<Vec<RecordBatch>>()
            .await
            .map_err(|e| anyhow!(format!("query `{query}` to collect: {e}")))?;

        assert_batches_eq!(&expected_results, &data);
    }

    Ok(())
}

/// Test that verifies Parquet reading from Azure Blob Storage works correctly.
///
/// **Critical for**: `arrow-rs` fork (`spiceai/arrow-rs`, spiceai-57.2)
///
/// This test exercises the `ParquetObjectReader::new_with_meta` optimization added
/// in the arrow-rs fork. This optimization passes `ObjectMeta` directly to avoid
/// suffix range requests, which are not supported by Azure Blob Storage.
///
/// **What happens without the patch**: Reading Parquet files from Azure would fail
/// or be inefficient because Azure doesn't support suffix range requests (reading
/// from the end of a file). The patch uses `new_with_meta` which passes the file
/// size directly, avoiding the need for suffix requests.
///
/// **Patches tested**:
/// - `ParquetObjectReader::new_with_meta` constructor
/// - Azure-specific handling in data connectors
#[tokio::test]
async fn test_azure_parquet_reading_with_object_meta() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    tracing::info!("Starting Azure Parquet optimization test (new_with_meta)");
    let azurite_container = prepare_container().await?;

    let res = test_request_context()
        .scope(run_parquet_query_with_meta(
            azurite_container.host_port(10000)?,
        ))
        .await;
    tracing::info!("Test completed");
    azurite_container.stop().await?;
    azurite_container.remove().await?;
    res.map_err(|e| anyhow::anyhow!(e))
}

async fn upload_parquet_file(port: u16) -> Result<(), anyhow::Error> {
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::ArrowWriter;

    // Create a simple parquet file in memory
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let array = Int32Array::from(vec![1, 2, 3, 4, 5]);
    let batch =
        arrow::record_batch::RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)])?;

    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }

    put_azurite_blob(port, "test_data.parquet", Bytes::from(buffer)).await?;

    tracing::trace!("Parquet file uploaded to Azure");
    Ok(())
}

async fn run_parquet_query_with_meta(port: u16) -> Result<(), anyhow::Error> {
    // First upload a parquet file
    upload_parquet_file(port).await?;

    let mut emulator_dataset =
        Dataset::new("abfs://testcontainer/test_data.parquet", "azure_parquet");
    let mut params = azurite_params(port);
    params.insert("file_format".into(), "parquet".into());
    let emulator_params = DatasetParams::from_string_map(params);
    emulator_dataset.params = Some(emulator_params);

    let app = AppBuilder::new("azure_parquet_test")
        .with_dataset(emulator_dataset)
        .build();

    configure_test_datafusion();
    register_test_connectors().await;
    let rt = Runtime::builder().with_app(app).build().await;
    let cloned_rt = Arc::new(rt.clone());

    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
            return Err(anyhow!("Timed out waiting for datasets to load"));
        }
        () = cloned_rt.load_components() => {}
    }

    // Query the parquet file - this exercises the new_with_meta optimization
    // because Azure doesn't support suffix range requests
    let query = "SELECT * FROM azure_parquet ORDER BY id";
    let query_result = rt
        .datafusion()
        .query_builder(query)
        .build()
        .run()
        .await
        .map_err(|e| anyhow!(format!("query to plan: {e}")))?;

    let data = query_result
        .data
        .try_collect::<Vec<RecordBatch>>()
        .await
        .map_err(|e| anyhow!(format!("query to collect: {e}")))?;

    let expected = [
        "+----+", "| id |", "+----+", "| 1  |", "| 2  |", "| 3  |", "| 4  |", "| 5  |", "+----+",
    ];
    assert_batches_eq!(&expected, &data);

    tracing::info!(
        "Azure Parquet reading test passed - new_with_meta optimization working correctly"
    );

    Ok(())
}
