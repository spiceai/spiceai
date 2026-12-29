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

//! Unity Catalog credential vending.
//!
//! Unity Catalog can vend short-lived, downscoped storage credentials for a
//! table via `POST /api/2.1/unity-catalog/temporary-table-credentials`, so
//! users don't need to provide their own S3/Azure/GCS credentials.
//!
//! [`VendedTableCredentials`] caches one table's vended credentials and
//! re-vends them before they expire. The per-cloud
//! [`object_store::CredentialProvider`] implementations wrap that cache, and
//! because `object_store` consults its credential provider on every request,
//! refreshed credentials transparently apply mid-query and for the entire
//! lifetime of a table provider.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use object_store::aws::{AmazonS3Builder, AwsCredential, resolve_bucket_region};
use object_store::azure::{AzureCredential, MicrosoftAzureBuilder};
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::{ClientOptions, CredentialProvider, ObjectStore};
use snafu::prelude::*;
use tokio::sync::RwLock;
use url::Url;

use super::{TableOperation, TemporaryTableCredentials, UnityCatalog};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to vend credentials from Unity Catalog: {source}"))]
    VendCredentials { source: super::Error },

    #[snafu(display(
        "Unity Catalog returned no table ID for table '{table}', so its credentials cannot be vended."
    ))]
    MissingTableId { table: String },

    #[snafu(display("The storage location '{url}' is not a valid URL: {source}"))]
    InvalidStorageUrl {
        url: String,
        source: url::ParseError,
    },

    #[snafu(display(
        "The storage location '{url}' uses scheme '{scheme}', which is not supported for Unity Catalog credential vending. Supported schemes: s3, s3a, abfss, abfs, az, azure, wasbs, wasb, gs. Provide static storage credentials for this table instead."
    ))]
    UnsupportedScheme { url: String, scheme: String },

    #[snafu(display("The storage location '{url}' is missing a bucket or container name."))]
    MissingBucket { url: String },

    #[snafu(display(
        "Failed to determine the AWS region for bucket '{bucket}'. Set the connector's 'aws_region' parameter (or the AWS_REGION environment variable), and try again. Error: {source}"
    ))]
    ResolveBucketRegion {
        bucket: String,
        source: object_store::Error,
    },

    #[snafu(display("Failed to build the object store for '{url}': {source}"))]
    BuildObjectStore {
        url: String,
        source: object_store::Error,
    },

    #[snafu(display(
        "Unity Catalog vended no {expected} credentials for the storage location '{url}'. Verify the table's storage location matches the credentials returned by the catalog."
    ))]
    MissingVendedCredential {
        expected: &'static str,
        url: String,
        /// Whether the answer held a credential of another kind, which Spice cannot read
        /// this storage with.
        vended_another_kind: bool,
    },

    #[snafu(display("Failed to create the Delta table at '{url}': {source}"))]
    CreateDeltaTable {
        url: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The table did not open because Unity Catalog, which vended credentials when the
    /// open began, gave none when the storage was read: it refused a later vend, or its
    /// answer held no credential for the table's storage.
    #[snafu(display("Failed to create the Delta table at '{url}': {source}"))]
    CredentialsNotVended {
        url: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether a table that failed to open with vended credentials may still
    /// be opened with the configured static storage credentials.
    ///
    /// Unity Catalog decides per principal whether a table's storage may be
    /// read by an external engine. When the vending request itself fails, that
    /// decision is a refusal or unknown, so reading the storage with the static
    /// credentials would bypass it: the table must fail to open instead. The same
    /// holds when a vend succeeds without a credential of any kind, and when the
    /// vend that fails is a later one, made while the table opens: Unity Catalog
    /// gave this principal nothing that reads the storage. An answer that holds
    /// a credential of a kind Spice cannot read the storage with is Unity
    /// Catalog letting the principal read it. The other errors are raised before
    /// Unity Catalog is asked or for storage it vended credentials for, and
    /// reflect a table or storage location credential vending cannot serve.
    #[must_use]
    pub fn allows_static_credentials_fallback(&self) -> bool {
        match self {
            Self::VendCredentials { .. } | Self::CredentialsNotVended { .. } => false,
            Self::MissingVendedCredential {
                vended_another_kind,
                ..
            } => *vended_another_kind,
            Self::MissingTableId { .. }
            | Self::InvalidStorageUrl { .. }
            | Self::UnsupportedScheme { .. }
            | Self::MissingBucket { .. }
            | Self::ResolveBucketRegion { .. }
            | Self::BuildObjectStore { .. }
            | Self::CreateDeltaTable { .. } => true,
        }
    }
}

/// Refresh credentials this long before they expire.
const REFRESH_MARGIN_MS: i64 = 5 * 60 * 1000;

/// Synthetic lifetime used when the vending response carries no expiration.
const DEFAULT_TTL_MS: i64 = 15 * 60 * 1000;

#[derive(Debug, Clone)]
struct CachedCredentials {
    creds: TemporaryTableCredentials,
    fetched_at_ms: i64,
}

impl CachedCredentials {
    /// The expiration to enforce, falling back to a synthetic TTL when the
    /// vending response carried none.
    fn effective_expiration_ms(&self) -> i64 {
        if self.creds.expiration_time > 0 {
            self.creds.expiration_time
        } else {
            self.fetched_at_ms + DEFAULT_TTL_MS
        }
    }

    /// Whether the cached credentials should be re-vended at `now_ms`.
    ///
    /// Credentials are refreshed [`REFRESH_MARGIN_MS`] before expiry. If the
    /// credentials were *vended* already inside that margin (a very short
    /// TTL), they are used until they actually expire instead of re-vending
    /// on every request.
    fn should_refresh(&self, now_ms: i64) -> bool {
        let expiration_ms = self.effective_expiration_ms();
        if now_ms >= expiration_ms {
            return true;
        }
        let in_margin = now_ms >= expiration_ms - REFRESH_MARGIN_MS;
        let vended_inside_margin = self.fetched_at_ms >= expiration_ms - REFRESH_MARGIN_MS;
        in_margin && !vended_inside_margin
    }
}

/// A refresh-aware cache of one table's vended credentials.
#[derive(Debug)]
pub struct VendedTableCredentials {
    client: Arc<UnityCatalog>,
    table_id: String,
    operation: TableOperation,
    cached: RwLock<Option<CachedCredentials>>,
    /// Whether Unity Catalog has ever given no usable credential when one was needed: a
    /// vend failed, or its answer held none for the table's storage. A later vend that
    /// succeeds does not clear it, so the reads that failed on the refusal are not taken
    /// for storage failures because another read was served since.
    not_vended: AtomicBool,
}

impl VendedTableCredentials {
    #[must_use]
    pub fn new(client: Arc<UnityCatalog>, table_id: String, operation: TableOperation) -> Self {
        Self {
            client,
            table_id,
            operation,
            cached: RwLock::new(None),
            not_vended: AtomicBool::new(false),
        }
    }

    /// Whether Unity Catalog has ever given no usable credential when one was needed.
    #[cfg(any(test, feature = "delta_lake"))]
    fn not_vended(&self) -> bool {
        self.not_vended.load(Ordering::Relaxed)
    }

    /// The error for a vend whose answer, `vended`, holds no `expected` credential for
    /// `url`. An answer that holds no credential of any kind is remembered as Unity
    /// Catalog giving none.
    fn missing(
        &self,
        expected: &'static str,
        url: &str,
        vended: &TemporaryTableCredentials,
    ) -> Error {
        let vended_another_kind = vended.holds_a_credential();
        if !vended_another_kind {
            self.not_vended.store(true, Ordering::Relaxed);
        }
        Error::MissingVendedCredential {
            expected,
            url: url.to_string(),
            vended_another_kind,
        }
    }

    /// Returns valid vended credentials, re-vending from Unity Catalog if the
    /// cached ones are missing or close to expiry.
    pub async fn get(&self) -> Result<TemporaryTableCredentials> {
        let now_ms = now_millis();
        {
            let cached = self.cached.read().await;
            if let Some(cached) = cached.as_ref()
                && !cached.should_refresh(now_ms)
            {
                return Ok(cached.creds.clone());
            }
        }

        // The write lock single-flights concurrent refreshes: the first caller
        // re-vends while the rest block here, then hit the re-check below.
        let mut guard = self.cached.write().await;
        let now_ms = now_millis();
        if let Some(cached) = guard.as_ref()
            && !cached.should_refresh(now_ms)
        {
            return Ok(cached.creds.clone());
        }

        tracing::debug!(table_id = %self.table_id, "Vending temporary table credentials from Unity Catalog");
        let vended = self
            .client
            .temporary_table_credentials(&self.table_id, self.operation)
            .await;
        if vended.is_err() {
            self.not_vended.store(true, Ordering::Relaxed);
        }
        let creds = vended.context(VendCredentialsSnafu)?;

        let cached = CachedCredentials {
            creds: creds.clone(),
            fetched_at_ms: now_ms,
        };
        if cached.effective_expiration_ms() - now_ms < REFRESH_MARGIN_MS {
            tracing::warn!(
                table_id = %self.table_id,
                expiration_time = creds.expiration_time,
                "Unity Catalog vended credentials with a very short lifetime; they will be re-vended once they expire"
            );
        }
        *guard = Some(cached);
        Ok(creds)
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn to_object_store_error(store: &'static str, error: Error) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: Box::new(error),
    }
}

/// Vends AWS credentials for an S3 object store.
#[derive(Debug)]
pub struct VendedAwsCredentialProvider {
    credentials: Arc<VendedTableCredentials>,
    url: String,
}

#[async_trait::async_trait]
impl CredentialProvider for VendedAwsCredentialProvider {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let creds = self
            .credentials
            .get()
            .await
            .map_err(|e| to_object_store_error("S3", e))?;
        let Some(aws) = creds.aws_temp_credentials.clone() else {
            return Err(to_object_store_error(
                "S3",
                self.credentials.missing("AWS", &self.url, &creds),
            ));
        };
        Ok(Arc::new(AwsCredential {
            key_id: aws.access_key_id,
            secret_key: aws.secret_access_key,
            token: aws.session_token,
        }))
    }
}

/// Vends an Azure user-delegation SAS token for an Azure object store.
#[derive(Debug)]
pub struct VendedAzureCredentialProvider {
    credentials: Arc<VendedTableCredentials>,
    url: String,
}

#[async_trait::async_trait]
impl CredentialProvider for VendedAzureCredentialProvider {
    type Credential = AzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AzureCredential>> {
        let creds = self
            .credentials
            .get()
            .await
            .map_err(|e| to_object_store_error("MicrosoftAzure", e))?;
        let Some(sas) = creds.azure_user_delegation_sas.clone() else {
            return Err(to_object_store_error(
                "MicrosoftAzure",
                self.credentials.missing("Azure SAS", &self.url, &creds),
            ));
        };
        Ok(Arc::new(AzureCredential::SASToken(parse_sas_token(
            &sas.sas_token,
        ))))
    }
}

/// Vends a GCP OAuth token for a GCS object store.
#[derive(Debug)]
pub struct VendedGcpCredentialProvider {
    credentials: Arc<VendedTableCredentials>,
    url: String,
}

#[async_trait::async_trait]
impl CredentialProvider for VendedGcpCredentialProvider {
    type Credential = GcpCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<GcpCredential>> {
        let creds = self
            .credentials
            .get()
            .await
            .map_err(|e| to_object_store_error("GCS", e))?;
        let Some(token) = creds.gcp_oauth_token.clone() else {
            return Err(to_object_store_error(
                "GCS",
                self.credentials.missing("GCP", &self.url, &creds),
            ));
        };
        Ok(Arc::new(GcpCredential {
            bearer: token.oauth_token,
        }))
    }
}

/// The AWS region to use for vended S3 access: the explicit `aws_region`
/// parameter wins, then the `AWS_REGION`/`AWS_DEFAULT_REGION` environment
/// variables. `None` means the region must be resolved from the bucket.
fn configured_aws_region(aws_region: Option<String>) -> Option<String> {
    aws_region
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
}

/// Parses an Azure SAS token (with or without a leading `?`) into the
/// key/value pairs expected by [`AzureCredential::SASToken`].
fn parse_sas_token(sas: &str) -> Vec<(String, String)> {
    url::form_urlencoded::parse(sas.trim_start_matches('?').as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

/// Builds an [`ObjectStore`] for `table_url` that authenticates with vended
/// Unity Catalog credentials, refreshing them before they expire.
///
/// The vending response carries no AWS region, so for S3 the region is taken
/// from `aws_region`, then the `AWS_REGION`/`AWS_DEFAULT_REGION` environment
/// variables, then resolved from the bucket itself.
pub async fn vended_object_store(
    table_url: &Url,
    credentials: Arc<VendedTableCredentials>,
    aws_region: Option<String>,
) -> Result<Arc<dyn ObjectStore>> {
    let url = table_url.to_string();
    match table_url.scheme() {
        "s3" | "s3a" => {
            let bucket = table_url
                .host_str()
                .context(MissingBucketSnafu { url: url.clone() })?
                .to_string();
            let region = match configured_aws_region(aws_region) {
                Some(region) => region,
                None => resolve_bucket_region(&bucket, &ClientOptions::new())
                    .await
                    .context(ResolveBucketRegionSnafu {
                        bucket: bucket.clone(),
                    })?,
            };
            let store = AmazonS3Builder::new()
                .with_bucket_name(bucket)
                .with_region(region)
                .with_credentials(Arc::new(VendedAwsCredentialProvider {
                    credentials,
                    url: url.clone(),
                }))
                .build()
                .context(BuildObjectStoreSnafu { url })?;
            Ok(Arc::new(store))
        }
        "abfss" | "abfs" | "az" | "azure" | "wasbs" | "wasb" => {
            let store = MicrosoftAzureBuilder::new()
                .with_url(url.clone())
                .with_credentials(Arc::new(VendedAzureCredentialProvider {
                    credentials,
                    url: url.clone(),
                }))
                .build()
                .context(BuildObjectStoreSnafu { url })?;
            Ok(Arc::new(store))
        }
        "gs" => {
            let store = GoogleCloudStorageBuilder::new()
                .with_url(url.clone())
                .with_credentials(Arc::new(VendedGcpCredentialProvider {
                    credentials,
                    url: url.clone(),
                }))
                .build()
                .context(BuildObjectStoreSnafu { url })?;
            Ok(Arc::new(store))
        }
        scheme => {
            let scheme = scheme.to_string();
            UnsupportedSchemeSnafu { url, scheme }.fail()
        }
    }
}

#[cfg(feature = "delta_lake")]
mod delta {
    use std::collections::HashMap;

    use datafusion::common::TableReference;
    use datafusion::config::TableParquetOptions;
    use datafusion::datasource::TableProvider;
    use secrecy::{ExposeSecret, SecretString};
    use tokio::runtime::Handle;

    use super::*;
    use crate::delta_lake::DeltaTable;
    use crate::unity_catalog::UCTable;
    use crate::unity_catalog::provider::UCTableProviderFactory;

    /// Creates Delta Lake table providers whose object stores authenticate
    /// with vended Unity Catalog credentials.
    ///
    /// Tables that cannot be vended (no table ID, an unsupported storage scheme,
    /// or a vended credential of a kind Spice cannot read the storage with) fall
    /// back to the static storage credentials in `params`, with a warning. So
    /// does a table whose storage fails after Unity Catalog vended credentials
    /// for it. A table Unity Catalog refuses to vend for, or vends nothing for,
    /// does not open.
    pub struct VendedDeltaTableFactory {
        client: Arc<UnityCatalog>,
        params: HashMap<String, SecretString>,
        io_runtime: Handle,
        table_parquet_options: TableParquetOptions,
    }

    impl VendedDeltaTableFactory {
        #[must_use]
        pub fn new(
            client: Arc<UnityCatalog>,
            params: HashMap<String, SecretString>,
            io_runtime: Handle,
        ) -> Self {
            Self {
                client,
                params,
                io_runtime,
                table_parquet_options: TableParquetOptions::default(),
            }
        }

        #[must_use]
        pub fn with_table_parquet_options(mut self, opts: TableParquetOptions) -> Self {
            self.table_parquet_options = opts;
            self
        }

        async fn vended_table_provider(
            &self,
            table: &UCTable,
            delta_path: &str,
        ) -> Result<Arc<dyn TableProvider>> {
            let aws_region = self
                .params
                .get("aws_region")
                .map(|s| s.expose_secret().to_string());

            let delta = vended_delta_table(Arc::clone(&self.client), table, delta_path, aws_region)
                .await?
                .with_table_parquet_options(self.table_parquet_options.clone());

            Ok(Arc::new(delta))
        }
    }

    /// The credential `vended` lacks for a storage location of `scheme`, by the name
    /// [`Error::MissingVendedCredential`] gives it. `None` when it holds the credential,
    /// and for a scheme credential vending does not serve, which
    /// [`vended_object_store`] refuses.
    fn missing_credential(
        scheme: &str,
        vended: &TemporaryTableCredentials,
    ) -> Option<&'static str> {
        match scheme {
            "s3" | "s3a" => vended.aws_temp_credentials.is_none().then_some("AWS"),
            "abfss" | "abfs" | "az" | "azure" | "wasbs" | "wasb" => vended
                .azure_user_delegation_sas
                .is_none()
                .then_some("Azure SAS"),
            "gs" => vended.gcp_oauth_token.is_none().then_some("GCP"),
            _ => None,
        }
    }

    /// Builds a [`DeltaTable`] for a Unity Catalog table whose object store
    /// authenticates with vended, refresh-aware credentials.
    pub async fn vended_delta_table(
        client: Arc<UnityCatalog>,
        table: &UCTable,
        delta_path: &str,
        aws_region: Option<String>,
    ) -> Result<DeltaTable> {
        let table_id = table.table_id.as_deref().context(MissingTableIdSnafu {
            table: table.full_name(),
        })?;

        let table_url = Url::parse(delta_path).context(InvalidStorageUrlSnafu {
            url: delta_path.to_string(),
        })?;

        let credentials = Arc::new(VendedTableCredentials::new(
            client,
            table_id.to_string(),
            TableOperation::Read,
        ));

        // Vend eagerly so a denial surfaces as a clear, direct error (and
        // primes the cache) before any Delta log I/O is attempted. So does an
        // answer without a credential for the table's storage: checked here,
        // nothing that building the object store can fail on, such as resolving
        // the bucket's region, is taken for a storage the static credentials may
        // read in its place.
        let vended = credentials.get().await?;
        if let Some(expected) = missing_credential(table_url.scheme(), &vended) {
            return Err(credentials.missing(expected, delta_path, &vended));
        }

        let store = vended_object_store(&table_url, Arc::clone(&credentials), aws_region).await?;

        DeltaTable::open_with_object_store(delta_path.to_string(), store)
            .await
            .map_err(|e| {
                let url = delta_path.to_string();
                let source: Box<dyn std::error::Error + Send + Sync> = Box::new(e);
                // The open reads the storage with credentials it asks for as it goes, so
                // it also fails when Unity Catalog stops giving them. That is the
                // catalog's answer for this table, not a storage the static credentials
                // may read in its place.
                if credentials.not_vended() {
                    Error::CredentialsNotVended { url, source }
                } else {
                    Error::CreateDeltaTable { url, source }
                }
            })
    }

    #[async_trait::async_trait]
    impl UCTableProviderFactory for VendedDeltaTableFactory {
        fn table_reference(&self, table: &UCTable) -> Option<TableReference> {
            if table.is_catalog_managed() {
                tracing::warn!("{}", table.catalog_managed_skip_warning());
                return None;
            }
            // Refused here, before vending, because a table that cannot be vended
            // falls back to `DeltaTable::open`, which would open any location.
            let storage_location = table.object_storage_location()?;
            // Don't append a trailing slash here — `DeltaTable::open` calls
            // `ensure_folder_location` which already adds one when needed.
            Some(TableReference::bare(storage_location.to_string()))
        }

        async fn table_provider(
            &self,
            table: &UCTable,
            table_reference: TableReference,
        ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
            let delta_path = table_reference.table().to_string();
            match self.vended_table_provider(table, &delta_path).await {
                Ok(provider) => Ok(provider),
                Err(err) if !err.allows_static_credentials_fallback() => Err(err.into()),
                Err(err) => {
                    tracing::warn!(
                        table = %table.full_name(),
                        "Unable to use Unity Catalog credential vending for table; falling back to configured storage credentials: {err}"
                    );
                    let delta = DeltaTable::open(delta_path, self.params.clone(), &self.io_runtime)
                        .await
                        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                        .with_table_parquet_options(self.table_parquet_options.clone());
                    Ok(Arc::new(delta))
                }
            }
        }
    }
}

#[cfg(feature = "delta_lake")]
pub use delta::{VendedDeltaTableFactory, vended_delta_table};

#[cfg(test)]
mod tests {
    use super::*;

    fn make_cached(expiration_time: i64, fetched_at_ms: i64) -> CachedCredentials {
        CachedCredentials {
            creds: TemporaryTableCredentials {
                aws_temp_credentials: None,
                azure_user_delegation_sas: None,
                gcp_oauth_token: None,
                r2_temp_credentials: None,
                azure_aad: None,
                expiration_time,
                url: None,
            },
            fetched_at_ms,
        }
    }

    const MINUTE_MS: i64 = 60 * 1000;

    #[test]
    fn test_should_refresh_fresh_credentials() {
        // Vended now, expires in 60 minutes: no refresh.
        let cached = make_cached(60 * MINUTE_MS, 0);
        assert!(!cached.should_refresh(MINUTE_MS));
    }

    #[test]
    fn test_should_refresh_inside_margin() {
        // Vended now, expires in 60 minutes: refresh once within 5 minutes of expiry.
        let cached = make_cached(60 * MINUTE_MS, 0);
        assert!(cached.should_refresh(56 * MINUTE_MS));
    }

    #[test]
    fn test_should_refresh_expired() {
        let cached = make_cached(60 * MINUTE_MS, 0);
        assert!(cached.should_refresh(61 * MINUTE_MS));
    }

    #[test]
    fn test_short_ttl_credentials_used_until_expiry() {
        // Vended already inside the refresh margin (2-minute TTL): keep using
        // them until they actually expire, instead of re-vending per request.
        let cached = make_cached(2 * MINUTE_MS, 0);
        assert!(!cached.should_refresh(MINUTE_MS));
        assert!(cached.should_refresh(2 * MINUTE_MS));
    }

    #[test]
    fn test_missing_expiration_uses_synthetic_ttl() {
        let cached = make_cached(0, 10 * MINUTE_MS);
        // Synthetic TTL is 15 minutes from fetch.
        assert!(!cached.should_refresh(15 * MINUTE_MS));
        assert!(cached.should_refresh(25 * MINUTE_MS));
    }

    mod object_store_dispatch {
        use super::*;
        use crate::unity_catalog::Endpoint;

        fn dummy_credentials() -> Arc<VendedTableCredentials> {
            let client = UnityCatalog::new(Endpoint("http://127.0.0.1:9".to_string()), None, None)
                .expect("client should build");
            Arc::new(VendedTableCredentials::new(
                Arc::new(client),
                "table-uuid".to_string(),
                TableOperation::Read,
            ))
        }

        #[tokio::test]
        async fn test_s3_scheme_builds_with_explicit_region() {
            for scheme in ["s3", "s3a"] {
                let url =
                    Url::parse(&format!("{scheme}://my-bucket/path/to/table")).expect("valid url");
                let store =
                    vended_object_store(&url, dummy_credentials(), Some("us-west-2".to_string()))
                        .await
                        .unwrap_or_else(|err| panic!("expected an S3 store for {url}, got: {err}"));
                // The bucket comes from the URL host, not the path.
                assert_eq!(
                    store.to_string(),
                    "AmazonS3(my-bucket)",
                    "wrong store for {url}"
                );
            }
        }

        #[tokio::test]
        async fn test_s3_scheme_missing_bucket() {
            let url = Url::parse("s3:///no-bucket").expect("valid url");
            let err = vended_object_store(&url, dummy_credentials(), Some("us-west-2".to_string()))
                .await
                .expect_err("expected missing bucket error");
            assert!(matches!(err, Error::MissingBucket { .. }), "got: {err}");
        }

        /// Builds the store for `url` and asserts it is the Azure store for
        /// account `account`, container `container`.
        async fn assert_vends_azure_store(url: &str) {
            let url = Url::parse(url).expect("valid url");
            let store = vended_object_store(&url, dummy_credentials(), None)
                .await
                .unwrap_or_else(|err| panic!("expected an Azure store for {url}, got: {err}"));
            assert_eq!(
                store.to_string(),
                "MicrosoftAzure { account: account, container: container }",
                "wrong store for {url}"
            );
        }

        #[tokio::test]
        async fn test_azure_scheme_builds() {
            for url in [
                "abfss://container@account.dfs.core.windows.net/path",
                "abfs://container@account.dfs.core.windows.net/path",
                "az://container@account.dfs.core.windows.net/path",
                "abfss://container@account.blob.core.windows.net/path",
            ] {
                assert_vends_azure_store(url).await;
            }
        }

        #[tokio::test]
        async fn test_gcs_scheme_builds() {
            let url = Url::parse("gs://bucket/path").expect("valid url");
            let store = vended_object_store(&url, dummy_credentials(), None)
                .await
                .unwrap_or_else(|err| panic!("expected a GCS store for {url}, got: {err}"));
            assert_eq!(store.to_string(), "GoogleCloudStorage(bucket)");
        }

        #[tokio::test]
        async fn test_unsupported_scheme() {
            let url = Url::parse("file:///tmp/table").expect("valid url");
            let err = vended_object_store(&url, dummy_credentials(), None)
                .await
                .expect_err("expected unsupported scheme error");
            assert!(
                matches!(&err, Error::UnsupportedScheme { scheme, .. } if scheme == "file"),
                "got: {err}"
            );
            // The error must list the schemes that are actually supported.
            for scheme in [
                "s3", "s3a", "abfss", "abfs", "az", "azure", "wasbs", "wasb", "gs",
            ] {
                assert!(
                    err.to_string().contains(scheme),
                    "error message missing scheme '{scheme}': {err}"
                );
            }
        }

        /// Every scheme a catalog table may be read from must be one vending can
        /// build a store for, so vending never refuses a location that
        /// `UCTable::object_storage_location` accepted.
        #[tokio::test]
        async fn test_supported_storage_schemes_are_vendable() {
            for scheme in crate::unity_catalog::SUPPORTED_STORAGE_SCHEMES {
                let url = Url::parse(&format!(
                    "{scheme}://container@account.dfs.core.windows.net/path"
                ))
                .expect("valid url");
                let result =
                    vended_object_store(&url, dummy_credentials(), Some("us-west-2".to_string()))
                        .await;
                assert!(
                    !matches!(result, Err(Error::UnsupportedScheme { .. })),
                    "vending refuses supported scheme '{scheme}'"
                );
            }
        }

        #[test]
        fn test_configured_aws_region_prefers_parameter() {
            // The explicit parameter takes precedence over any environment
            // configuration.
            assert_eq!(
                configured_aws_region(Some("eu-central-1".to_string())).as_deref(),
                Some("eu-central-1")
            );
        }
    }

    mod vending {
        use wiremock::matchers::{body_partial_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use super::*;
        use crate::unity_catalog::Endpoint;

        fn vending_response(expiration_time: i64) -> serde_json::Value {
            aws_vending_response("AKIA123", expiration_time)
        }

        fn aws_vending_response(access_key_id: &str, expiration_time: i64) -> serde_json::Value {
            serde_json::json!({
                "aws_temp_credentials": {
                    "access_key_id": access_key_id,
                    "secret_access_key": "SECRET",
                    "session_token": "TOKEN"
                },
                "expiration_time": expiration_time,
                "url": "s3://bucket/path"
            })
        }

        /// The AWS key id and expiration a vend returned: the two values that
        /// tell one vending response from another.
        fn vended_key_and_expiry(creds: &TemporaryTableCredentials) -> (&str, i64) {
            let aws = creds
                .aws_temp_credentials
                .as_ref()
                .expect("vended credentials should carry AWS credentials");
            (aws.access_key_id.as_str(), creds.expiration_time)
        }

        fn make_credentials(server: &MockServer) -> VendedTableCredentials {
            let client =
                UnityCatalog::new(Endpoint(server.uri()), None, None).expect("client should build");
            VendedTableCredentials::new(
                Arc::new(client),
                "table-uuid-1".to_string(),
                TableOperation::Read,
            )
        }

        #[tokio::test]
        async fn test_concurrent_gets_vend_once() {
            let server = MockServer::start().await;
            let expiration = now_millis() + 60 * MINUTE_MS;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .and(body_partial_json(serde_json::json!({
                    "table_id": "table-uuid-1",
                    "operation": "READ"
                })))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(vending_response(expiration)),
                )
                .expect(1)
                .mount(&server)
                .await;

            let credentials = Arc::new(make_credentials(&server));

            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let credentials = Arc::clone(&credentials);
                    tokio::spawn(async move { credentials.get().await })
                })
                .collect();
            for handle in handles {
                let creds = handle
                    .await
                    .expect("task should not panic")
                    .expect("vending should succeed");
                assert_eq!(creds.expiration_time, expiration);
            }
        }

        #[tokio::test]
        async fn test_expired_credentials_revend() {
            let server = MockServer::start().await;
            let expired_at = now_millis() - MINUTE_MS;
            let fresh_until = now_millis() + 60 * MINUTE_MS;
            // The first vend answers with credentials that have already expired,
            // forcing the second get() to re-vend; only that re-vend can reach the
            // fresh response mounted after it.
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(aws_vending_response("AKIA-EXPIRED", expired_at)),
                )
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(aws_vending_response("AKIA-FRESH", fresh_until)),
                )
                .expect(1)
                .mount(&server)
                .await;

            let credentials = make_credentials(&server);
            let first = credentials.get().await.expect("first vend should succeed");
            assert_eq!(vended_key_and_expiry(&first), ("AKIA-EXPIRED", expired_at));

            let second = credentials.get().await.expect("second vend should succeed");
            assert_eq!(
                vended_key_and_expiry(&second),
                ("AKIA-FRESH", fresh_until),
                "expired credentials must be replaced by the re-vended ones"
            );

            // The fresh credentials are now cached, so a third get() is served
            // without vending again (the fresh mock's `expect(1)` is verified when
            // the server drops).
            let third = credentials
                .get()
                .await
                .expect("cached credentials should be served");
            assert_eq!(vended_key_and_expiry(&third), ("AKIA-FRESH", fresh_until));
        }

        #[tokio::test]
        async fn test_denied_vend_surfaces_remediation_error() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(
                    ResponseTemplate::new(403)
                        .set_body_string("PERMISSION_DENIED: missing EXTERNAL USE SCHEMA"),
                )
                .mount(&server)
                .await;

            let credentials = make_credentials(&server);
            let err = credentials
                .get()
                .await
                .expect_err("403 should surface an error");
            let message = err.to_string();
            assert!(
                message.contains("EXTERNAL USE SCHEMA"),
                "error should carry remediation guidance, got: {message}"
            );
        }

        /// The error from opening `s3://bucket/path` with credentials vended by `server`.
        /// The table's storage is never reached: each case fails where the object store
        /// asks for the credential to sign its first request with.
        #[cfg(feature = "delta_lake")]
        async fn open_error(server: &MockServer) -> Error {
            let table: crate::unity_catalog::UCTable = serde_json::from_value(serde_json::json!({
                "name": "t",
                "catalog_name": "c",
                "schema_name": "s",
                "storage_location": "s3://bucket/path",
                "table_id": "table-uuid-1"
            }))
            .expect("a table");
            let client =
                UnityCatalog::new(Endpoint(server.uri()), None, None).expect("client should build");
            vended_delta_table(
                Arc::new(client),
                &table,
                "s3://bucket/path",
                Some("us-east-1".to_string()),
            )
            .await
            .expect_err("the table does not open")
        }

        /// Unity Catalog vends once, with credentials that have already expired, and
        /// refuses every later vend, as it does when a grant is revoked. The open vends
        /// again for its first read of the storage and fails on that refusal, which the
        /// static credentials must not replace.
        #[cfg(feature = "delta_lake")]
        #[tokio::test]
        async fn a_vend_refused_while_the_table_opens_does_not_fall_back() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(aws_vending_response(
                        "AKIA-EXPIRED",
                        now_millis() - MINUTE_MS,
                    )),
                )
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(
                    ResponseTemplate::new(403)
                        .set_body_string("PERMISSION_DENIED: missing EXTERNAL USE SCHEMA"),
                )
                .expect(1..)
                .mount(&server)
                .await;

            let err = open_error(&server).await;
            assert!(
                err.to_string().contains("EXTERNAL USE SCHEMA"),
                "the open fails on the refused vend, got: {err}"
            );
            assert!(!err.allows_static_credentials_fallback(), "{err}");
        }

        /// The error of an open whose only vend Unity Catalog answers with `answer`.
        #[cfg(feature = "delta_lake")]
        async fn open_error_for_answer(answer: serde_json::Value) -> Error {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
                .respond_with(ResponseTemplate::new(200).set_body_json(answer))
                .expect(1)
                .mount(&server)
                .await;
            open_error(&server).await
        }

        /// Unity Catalog answers the vend with no credential of any kind, so it granted
        /// nothing that reads the table.
        ///
        /// The answer is checked before the object store is built, so nothing that
        /// building it can fail on (resolving the bucket's region, for one) is taken
        /// for a storage the static credentials may read.
        #[cfg(feature = "delta_lake")]
        #[tokio::test]
        async fn a_vend_without_a_credential_does_not_fall_back() {
            let err = open_error_for_answer(serde_json::json!({
                "expiration_time": now_millis() + 60 * MINUTE_MS,
                "url": "s3://bucket/path"
            }))
            .await;
            assert!(
                matches!(
                    err,
                    Error::MissingVendedCredential {
                        expected: "AWS",
                        vended_another_kind: false,
                        ..
                    }
                ),
                "the open fails on the missing credential, got: {err:?}"
            );
            assert!(!err.allows_static_credentials_fallback(), "{err}");
        }

        /// Unity Catalog answers the vend with a credential Spice cannot read the table's
        /// storage with: one for another cloud, or a Microsoft Entra ID token. It let the
        /// principal read the table, so the static credentials may.
        #[cfg(feature = "delta_lake")]
        #[tokio::test]
        async fn a_vend_with_a_credential_of_another_kind_may_fall_back() {
            for credential in [
                serde_json::json!({ "azure_user_delegation_sas": { "sas_token": "sv=1&sig=abc" } }),
                serde_json::json!({ "azure_aad": { "aad_token": "CANARY-TOKEN" } }),
                serde_json::json!({ "gcp_oauth_token": { "oauth_token": "ya29.token" } }),
            ] {
                let mut answer = credential.clone();
                answer["expiration_time"] = serde_json::json!(now_millis() + 60 * MINUTE_MS);
                answer["url"] = serde_json::json!("s3://bucket/path");

                let err = open_error_for_answer(answer).await;
                assert!(
                    matches!(
                        err,
                        Error::MissingVendedCredential {
                            expected: "AWS",
                            vended_another_kind: true,
                            ..
                        }
                    ),
                    "the open fails on the missing credential for {credential}, got: {err:?}"
                );
                assert!(
                    err.allows_static_credentials_fallback(),
                    "{credential}: {err}"
                );
            }
        }

        /// A vend that Unity Catalog refuses is remembered when a later vend succeeds, so
        /// an open that failed on the refusal is not taken for a storage failure.
        #[tokio::test]
        async fn a_refused_vend_is_remembered_after_a_later_vend_succeeds() {
            let server = MockServer::start().await;
            let vend = || {
                Mock::given(method("POST"))
                    .and(path("/api/2.1/unity-catalog/temporary-table-credentials"))
            };
            vend()
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(aws_vending_response(
                        "AKIA-EXPIRED",
                        now_millis() - MINUTE_MS,
                    )),
                )
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            vend()
                .respond_with(ResponseTemplate::new(403).set_body_string("PERMISSION_DENIED"))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            vend()
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(aws_vending_response(
                        "AKIA-FRESH",
                        now_millis() + 60 * MINUTE_MS,
                    )),
                )
                .expect(1)
                .mount(&server)
                .await;

            let credentials = make_credentials(&server);
            credentials.get().await.expect("the first vend succeeds");
            assert!(!credentials.not_vended());
            credentials
                .get()
                .await
                .expect_err("the second vend is refused");
            assert!(credentials.not_vended());
            let third = credentials.get().await.expect("the third vend succeeds");
            assert_eq!(vended_key_and_expiry(&third).0, "AKIA-FRESH");
            assert!(credentials.not_vended(), "the refusal is remembered");
        }

        /// The errors raised before Unity Catalog is asked, or for storage it vended
        /// credentials for, leave the configured static credentials to open the table.
        #[test]
        fn only_errors_that_are_not_a_refusal_fall_back() {
            let url = || "s3://bucket/path".to_string();
            assert!(
                Error::MissingTableId {
                    table: "c.s.t".to_string()
                }
                .allows_static_credentials_fallback()
            );
            assert!(
                Error::UnsupportedScheme {
                    url: "r2://bucket/path".to_string(),
                    scheme: "r2".to_string()
                }
                .allows_static_credentials_fallback()
            );
            assert!(Error::MissingBucket { url: url() }.allows_static_credentials_fallback());
            assert!(
                Error::CreateDeltaTable {
                    url: url(),
                    source: "no `_delta_log` found".into()
                }
                .allows_static_credentials_fallback()
            );
            // Unity Catalog let the principal read the table when it answered with a
            // credential, of whatever kind, and gave it nothing when it answered with none.
            assert!(
                Error::MissingVendedCredential {
                    expected: "AWS",
                    url: url(),
                    vended_another_kind: true,
                }
                .allows_static_credentials_fallback()
            );
            assert!(
                !Error::MissingVendedCredential {
                    expected: "AWS",
                    url: url(),
                    vended_another_kind: false,
                }
                .allows_static_credentials_fallback()
            );
        }
    }

    #[test]
    fn test_parse_sas_token() {
        let pairs = parse_sas_token("?sv=2024-01-01&sr=c&sig=abc%2Fdef%3D");
        assert_eq!(
            pairs,
            vec![
                ("sv".to_string(), "2024-01-01".to_string()),
                ("sr".to_string(), "c".to_string()),
                ("sig".to_string(), "abc/def=".to_string()),
            ]
        );

        // Without leading '?'
        let pairs = parse_sas_token("sv=2024&sig=xyz");
        assert_eq!(
            pairs,
            vec![
                ("sv".to_string(), "2024".to_string()),
                ("sig".to_string(), "xyz".to_string()),
            ]
        );
    }
}
