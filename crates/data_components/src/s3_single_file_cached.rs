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

//! A wrapper around `ListingTable` for single S3 files that caches `ETag` and Version ID
//! to avoid unnecessary re-scans when the file hasn't changed.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTable;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use object_store::path::Path as ObjectStorePath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::sync::RwLock;

use crate::refresh_skip::RefreshSkipTableProvider;

/// Normalize an optional string by trimming whitespace and treating empty strings as None
fn normalize_optional_string(s: Option<&String>) -> Option<String> {
    s.and_then(|v| {
        let trimmed = v.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

/// Check if two `ObjectMeta` represent the same file version based on version ID and `ETag`
fn is_same_file_version(
    cached: &object_store::ObjectMeta,
    current: &object_store::ObjectMeta,
) -> bool {
    let cached_version = normalize_optional_string(cached.version.as_ref());
    let current_version = normalize_optional_string(current.version.as_ref());
    let cached_etag = normalize_optional_string(cached.e_tag.as_ref());
    let current_etag = normalize_optional_string(current.e_tag.as_ref());

    // If version is present in BOTH, it's the authoritative check (regardless of etag)
    if let (Some(cv), Some(curv)) = (&cached_version, &current_version) {
        return cv == curv;
    }

    // If version presence differs (one has it, other doesn't), files are different
    if cached_version.is_some() != current_version.is_some() {
        return false;
    }

    // Version is absent in both, fall back to etag comparison
    if let (Some(ce), Some(cure)) = (&cached_etag, &current_etag) {
        return ce == cure;
    }

    // If etag presence differs (one has it, other doesn't), files are different
    if cached_etag.is_some() != current_etag.is_some() {
        return false;
    }

    // Both version and etag are absent - no versioning info available, assume different to be safe
    false
}

/// A wrapper around `ListingTable` that caches file metadata (`ETag`, Version ID) for single S3 files.
/// The wrapper enables skipping refresh operations when the file's metadata hasn't changed,
/// thereby avoiding unnecessary S3 data fetching during full refreshes. The scan operation itself
/// always delegates to the inner `ListingTable` and does not perform metadata checks.
#[derive(Debug)]
pub struct S3SingleFileCached {
    inner: Arc<ListingTable>,
    object_store: Arc<dyn ObjectStore>,
    file_path: ObjectStorePath,
    /// The file version the acceleration was last loaded from.
    cached_metadata: RwLock<Option<object_store::ObjectMeta>>,
    /// A changed version the last check saw, recorded as loaded once its refresh succeeds.
    pending_metadata: RwLock<Option<object_store::ObjectMeta>>,
    dataset_name: String,
    /// Checks scans for registered columns the file no longer carries.
    schema_drift_guard: Option<crate::file_schema_drift::FileSchemaDriftGuard>,
}

impl S3SingleFileCached {
    /// Creates a new cached wrapper around a `ListingTable` for a single file.
    ///
    /// # Arguments
    /// * `listing_table` - The underlying `ListingTable` (must point to a single file, not a collection)
    /// * `object_store` - The object store to use for fetching file metadata
    /// * `dataset_name` - The name of the dataset (for logging purposes)
    ///
    /// # Returns
    /// * `Some(S3SingleFileCached)` if the listing table points to a single file
    /// * `None` if the table points to multiple files or a collection (folder)
    pub fn try_new(
        listing_table: Arc<ListingTable>,
        object_store: Arc<dyn ObjectStore>,
        dataset_name: String,
    ) -> Option<Self> {
        let table_paths = listing_table.table_paths();

        // Only wrap single-file tables
        if table_paths.len() != 1 || table_paths[0].is_collection() {
            return None;
        }

        let file_path = ObjectStorePath::from(table_paths[0].prefix().as_ref());

        Some(Self {
            inner: listing_table,
            object_store,
            file_path,
            cached_metadata: RwLock::new(None),
            pending_metadata: RwLock::new(None),
            dataset_name,
            schema_drift_guard: None,
        })
    }

    /// Checks every scan with `guard`, so a registered column the file no longer carries
    /// fails a refresh scan and warns on any other scan. See
    /// [`crate::file_schema_drift`].
    #[must_use]
    pub fn with_schema_drift_guard(
        mut self,
        guard: crate::file_schema_drift::FileSchemaDriftGuard,
    ) -> Self {
        self.schema_drift_guard = Some(guard);
        self
    }

    /// Checks a scan with the schema-drift guard, if any. A rejected scan forgets the cached
    /// file metadata: the refresh-skip check already recorded this version of the file, and
    /// the next refresh must check it again rather than skip it and report the dataset
    /// up to date.
    async fn check_schema_drift(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<()> {
        let Some(guard) = &self.schema_drift_guard else {
            return Ok(());
        };
        let checked = guard
            // A single file: no predicate or limit can leave a file out of the scan.
            .check_scan(state, &self.inner.schema(), projection, true, plan)
            .await;
        if checked.is_err() {
            self.reset_skip_state().await;
        }
        checked
    }

    /// Fetches the current metadata (`ETag`, Version ID, size, `last_modified`) for the file from S3.
    async fn fetch_current_metadata(&self) -> DataFusionResult<Option<object_store::ObjectMeta>> {
        match self.object_store.head(&self.file_path).await {
            Ok(meta) => Ok(Some(meta)),
            Err(e) => {
                tracing::debug!(
                    "Failed to fetch S3 file metadata for {}: {}",
                    self.dataset_name,
                    e
                );
                Ok(None)
            }
        }
    }

    /// Checks if the file's metadata has changed since the last scan.
    /// Returns `true` if the file is unchanged and can be skipped.
    async fn is_file_unchanged(&self) -> DataFusionResult<bool> {
        let Some(current_metadata) = self.fetch_current_metadata().await? else {
            // Can't determine, assume changed. The refresh that follows can replace the
            // accelerated rows and still fail, so no version counts as loaded.
            self.reset_skip_state().await;
            return Ok(false);
        };

        let cached_metadata = {
            let cached = self.cached_metadata.read().await;
            cached.clone()
        };

        if cached_metadata
            .as_ref()
            .is_some_and(|cached| Self::should_skip_with_metadata(cached, &current_metadata))
        {
            let etag = normalize_optional_string(current_metadata.e_tag.as_ref())
                .unwrap_or_else(|| "unknown".to_string());
            let version = normalize_optional_string(current_metadata.version.as_ref())
                .unwrap_or_else(|| "unknown".to_string());
            tracing::debug!(
                "Skipping refresh for {} (location: {}, size_bytes: {}, last_modified: {}, etag: {}, version: {})",
                self.dataset_name,
                current_metadata.location,
                current_metadata.size,
                current_metadata.last_modified,
                etag,
                version
            );
            return Ok(true);
        }

        // The refresh that reads the changed file can replace the accelerated rows and still
        // fail, so no version counts as loaded until it succeeds.
        *self.cached_metadata.write().await = None;
        *self.pending_metadata.write().await = Some(current_metadata);

        Ok(false)
    }

    fn should_skip_with_metadata(
        cached_metadata: &object_store::ObjectMeta,
        current_metadata: &object_store::ObjectMeta,
    ) -> bool {
        cached_metadata.size == current_metadata.size
            && cached_metadata.last_modified == current_metadata.last_modified
            && is_same_file_version(cached_metadata, current_metadata)
    }
}

#[async_trait]
impl RefreshSkipTableProvider for S3SingleFileCached {
    async fn should_skip_refresh(&self) -> DataFusionResult<bool> {
        self.is_file_unchanged().await
    }

    async fn reset_skip_state(&self) {
        // Drop the cached file metadata so the next `should_skip_refresh` treats the file as
        // changed and re-materializes the full source (see `reset_skip_state` on the trait).
        *self.cached_metadata.write().await = None;
        *self.pending_metadata.write().await = None;
    }

    async fn commit_skip_state(&self) {
        if let Some(loaded) = self.pending_metadata.write().await.take() {
            *self.cached_metadata.write().await = Some(loaded);
        }
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl TableProvider for S3SingleFileCached {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn statistics(&self) -> Option<datafusion::physical_plan::Statistics> {
        self.inner.statistics()
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.inner.insert_into(state, input, overwrite).await
    }

    fn constraints(&self) -> Option<&datafusion::common::Constraints> {
        self.inner.constraints()
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.inner.get_table_definition()
    }

    fn get_logical_plan(&self) -> Option<Cow<'_, datafusion::logical_expr::LogicalPlan>> {
        self.inner.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.inner.get_column_default(column)
    }
    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    /// The scan takes no offset, so an `OFFSET` stays above it.
    fn supports_skip_pushdown(&self) -> bool {
        false
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        // Always delegate to inner ListingTable
        // The metadata check happens during refresh, not during scan
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        self.check_schema_drift(state, projection, &plan).await?;
        Ok(plan)
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: datafusion::catalog::ScanArgs<'a>,
    ) -> DataFusionResult<datafusion::catalog::ScanResult> {
        let projection = args.projection();
        let result = self.inner.scan_with_args(state, args).await?;
        self.check_schema_drift(state, projection, result.plan())
            .await?;
        Ok(result)
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.inner.delete_from(state, filters).await
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.inner.update(state, assignments, filters).await
    }

    async fn truncate(&self, state: &dyn Session) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.inner.truncate(state).await
    }

    async fn merge_into(
        &self,
        state: &dyn Session,
        source: Arc<dyn ExecutionPlan>,
        merge_schema: datafusion::common::DFSchemaRef,
        on: datafusion::prelude::Expr,
        clauses: Vec<datafusion::logical_expr::dml::MergeIntoClause>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.inner
            .merge_into(state, source, merge_schema, on, clauses)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use chrono::{TimeZone, Utc};
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{ListingOptions, ListingTableConfig, ListingTableUrl};
    use futures::StreamExt;
    use futures::stream::{self, BoxStream};
    use object_store::{ObjectStore, path::Path};
    use std::collections::VecDeque;
    use tokio::sync::Mutex;

    fn make_meta(
        location: &str,
        size: u64,
        last_modified_secs: i64,
        etag: Option<&str>,
        version: Option<&str>,
    ) -> object_store::ObjectMeta {
        object_store::ObjectMeta {
            location: ObjectStorePath::from(location),
            last_modified: Utc
                .timestamp_opt(last_modified_secs, 0)
                .single()
                .expect("valid timestamp"),
            size,
            e_tag: etag.map(std::string::ToString::to_string),
            version: version.map(std::string::ToString::to_string),
        }
    }

    fn build_cached_table(
        store: Arc<dyn ObjectStore>,
        cached_meta: Option<object_store::ObjectMeta>,
    ) -> S3SingleFileCached {
        let file_path = ObjectStorePath::from("dummy-file.parquet");
        let schema = Arc::new(Schema::empty());
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()));
        let table_url = ListingTableUrl::parse("s3://dummy-bucket/dummy-file.parquet")
            .expect("listing table url");
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(options)
            .with_schema(Arc::clone(&schema));
        let listing_table = ListingTable::try_new(config).expect("listing table");

        S3SingleFileCached {
            inner: Arc::new(listing_table),
            object_store: store,
            file_path,
            cached_metadata: RwLock::new(cached_meta),
            pending_metadata: RwLock::new(None),
            dataset_name: "test_dataset".to_string(),
            schema_drift_guard: None,
        }
    }

    async fn assert_rejected_drift_forgets_cached_version(
        table: S3SingleFileCached,
        cached_location: &str,
    ) {
        use crate::file_schema_drift::mark_acceleration_refresh;
        use datafusion::prelude::{SessionConfig, SessionContext};

        *table.cached_metadata.write().await =
            Some(make_meta(cached_location, 1, 1, Some("e"), None));

        let mut session = SessionConfig::new();
        mark_acceleration_refresh(&mut session);
        let ctx = SessionContext::new_with_config(session);
        ctx.register_table("base", Arc::new(table) as Arc<dyn TableProvider>)
            .expect("register");
        let scanned = ctx
            .sql("SELECT sum(amount_cents) FROM base")
            .await
            .expect("plan")
            .collect()
            .await;
        assert!(
            matches!(scanned, Err(ref e) if e.to_string().contains("'amount_cents'")),
            "the refresh scan must be rejected: {scanned:?}"
        );

        let provider = ctx.table_provider("base").await.expect("provider");
        let table = provider
            .downcast_ref::<S3SingleFileCached>()
            .expect("the registered table");
        assert!(
            table.cached_metadata.read().await.is_none(),
            "the next refresh must check the file again instead of skipping it"
        );
    }

    #[tokio::test]
    async fn rejected_drift_scan_forgets_the_cached_file_version() {
        use crate::file_schema_drift::FileSchemaDriftGuard;
        use arrow::array::{Int64Array, RecordBatch};
        use arrow::datatypes::{DataType, Field};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("base.parquet");
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amt", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .expect("batch");
        let file = std::fs::File::create(&path).expect("create");
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, file_schema, None).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");

        let registered = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount_cents", DataType::Int64, true),
        ]));
        let format = Arc::new(ParquetFormat::default());
        let url = ListingTableUrl::parse(format!("file://{}", path.display())).expect("url");
        let config = ListingTableConfig::new(url)
            .with_listing_options(ListingOptions::new(Arc::clone(&format) as _))
            .with_schema(Arc::clone(&registered));
        let listing = Arc::new(ListingTable::try_new(config).expect("listing table"));
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let table = S3SingleFileCached::try_new(listing, store, "base".to_string())
            .expect("single file")
            .with_schema_drift_guard(FileSchemaDriftGuard::new("base", registered, format));
        assert_rejected_drift_forgets_cached_version(table, "base.parquet").await;
    }

    #[tokio::test]
    async fn rejected_csv_drift_scan_forgets_the_cached_file_version() {
        use crate::csv_header_projection::HeaderProjectedCsvFormat;
        use crate::file_schema_drift::FileSchemaDriftGuard;
        use arrow::datatypes::{DataType, Field};
        use datafusion::datasource::file_format::csv::CsvFormat;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("base.csv");
        std::fs::write(&path, "id,amt\n1,2\n").expect("write csv");

        let registered = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount_cents", DataType::Int64, true),
        ]));
        let format =
            HeaderProjectedCsvFormat::wrap(Arc::new(CsvFormat::default().with_has_header(true)));
        let url = ListingTableUrl::parse(format!("file://{}", path.display())).expect("url");
        let config = ListingTableConfig::new(url)
            .with_listing_options(ListingOptions::new(Arc::clone(&format)))
            .with_schema(Arc::clone(&registered));
        let listing = Arc::new(ListingTable::try_new(config).expect("listing table"));
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let table = S3SingleFileCached::try_new(listing, store, "base".to_string())
            .expect("single file")
            .with_schema_drift_guard(FileSchemaDriftGuard::new("base", registered, format));
        assert_rejected_drift_forgets_cached_version(table, "base.csv").await;
    }

    #[derive(Debug)]
    /// Answers each HEAD with the next response; `None` fails that HEAD.
    struct HeadOnlyObjectStore {
        responses: Mutex<VecDeque<Option<object_store::ObjectMeta>>>,
    }

    impl HeadOnlyObjectStore {
        fn new(responses: Vec<object_store::ObjectMeta>) -> Self {
            Self::with_failures(responses.into_iter().map(Some).collect())
        }

        fn with_failures(responses: Vec<Option<object_store::ObjectMeta>>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
            }
        }
    }

    fn not_implemented(operation: &str) -> object_store::Error {
        object_store::Error::NotImplemented {
            operation: operation.to_string(),
            implementer: "HeadOnlyObjectStore".to_string(),
        }
    }

    impl std::fmt::Display for HeadOnlyObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HeadOnlyObjectStore")
        }
    }

    #[async_trait]
    impl ObjectStore for HeadOnlyObjectStore {
        fn list(
            &self,
            _prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            stream::empty().boxed()
        }

        async fn put_opts(
            &self,
            _location: &Path,
            _payload: object_store::PutPayload,
            _opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            unimplemented!()
        }

        async fn put_multipart_opts(
            &self,
            _location: &Path,
            _opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            unimplemented!()
        }

        async fn get_opts(
            &self,
            _location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if !options.head {
                return Err(not_implemented("get_opts without head option"));
            }
            let mut guard = self.responses.lock().await;
            let meta = guard
                .pop_front()
                .flatten()
                .ok_or_else(|| not_implemented("get_opts"))?;
            Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(Box::pin(futures::stream::empty())),
                attributes: object_store::Attributes::default(),
                range: 0..0,
                meta,
                extensions: object_store::Extensions::default(),
            })
        }

        fn delete_stream(
            &self,
            _locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            unimplemented!()
        }

        async fn list_with_delimiter(
            &self,
            _prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            unimplemented!()
        }

        async fn copy_opts(
            &self,
            _from: &Path,
            _to: &Path,
            _options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            unimplemented!()
        }
    }

    #[test]
    fn test_is_same_file_version_prefers_version_id() {
        let cached = make_meta("file", 100, 1, Some("etag-a"), Some("v1"));
        let matching_version = make_meta("file", 100, 1, Some("etag-b"), Some("v1"));
        let mismatched_version = make_meta("file", 100, 1, Some("etag-a"), Some("v2"));

        assert!(is_same_file_version(&cached, &matching_version));
        assert!(!is_same_file_version(&cached, &mismatched_version));
    }

    #[test]
    fn test_is_same_file_version_falls_back_to_etag() {
        let cached = make_meta("file", 100, 1, Some("etag-a"), None);
        let matching_etag = make_meta("file", 100, 1, Some("etag-a"), None);
        let mismatched_etag = make_meta("file", 100, 1, Some("etag-b"), None);

        assert!(is_same_file_version(&cached, &matching_etag));
        assert!(!is_same_file_version(&cached, &mismatched_etag));
    }

    #[tokio::test]
    async fn test_should_skip_refresh_when_metadata_matches() {
        let meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![meta.clone()])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(meta));

        assert!(
            cached_table
                .should_skip_refresh()
                .await
                .expect("skip result")
        );
    }

    /// A refresh that reads a changed file can fail after the check, so the next
    /// refresh must read the file again until one that read it succeeds.
    #[tokio::test]
    async fn a_changed_file_is_skipped_only_after_a_refresh_that_read_it_succeeds() {
        let old_meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let new_meta = make_meta("file", 256, 20, Some("etag2"), Some("v2"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![
            new_meta.clone(),
            new_meta.clone(),
            new_meta.clone(),
        ])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(old_meta));

        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("first attempt"),
            "a changed file is read"
        );
        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("retry after a failed refresh"),
            "a changed file whose refresh did not succeed is read again"
        );
        cached_table.commit_skip_state().await;
        assert!(
            cached_table
                .should_skip_refresh()
                .await
                .expect("after a successful refresh"),
            "a file loaded by a successful refresh is skipped"
        );
    }

    /// When the file's version cannot be read, the refresh that follows can replace the
    /// accelerated rows and then fail, so the version loaded before no longer counts as loaded.
    #[tokio::test]
    async fn a_failed_version_check_forgets_the_version_loaded_before() {
        let meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let store = Arc::new(HeadOnlyObjectStore::with_failures(vec![
            None,
            Some(meta.clone()),
        ])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(meta));

        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("failed version check")
        );
        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("unchanged file after a failed version check"),
            "the version loaded before a refresh that could not check the file is read again"
        );
    }

    /// A refresh of a changed file can replace the accelerated rows and then fail, so
    /// the version loaded before it no longer counts as loaded if the file returns to it.
    #[tokio::test]
    async fn a_failed_refresh_of_a_changed_file_forgets_the_version_loaded_before() {
        let old_meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let new_meta = make_meta("file", 256, 20, Some("etag2"), Some("v2"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![new_meta, old_meta.clone()]))
            as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(old_meta));

        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("changed file")
        );
        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("file restored to the version loaded before"),
            "a version loaded before a failed refresh of a changed file is read again"
        );
    }

    /// Regression test for the lost S3 `ETag`/Version refresh-skip check.
    ///
    /// `FederatedTable::new` wraps the connector's provider in a
    /// [`crate::MetadataEnrichedTableProvider`] whenever the dataset declares table- or
    /// column-level metadata. That wrapper returns itself from `as_any`, so the previous
    /// single-level downcast in `should_skip_refresh_for_table_provider` missed the inner
    /// `S3SingleFileCached`, returned `Ok(None)`, and forced a full S3 fetch on every refresh.
    /// The skip check must now see through the wrapper.
    #[tokio::test]
    async fn test_should_skip_refresh_through_metadata_enriched_wrapper() {
        let meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![meta.clone()])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(meta));

        let mut extra_metadata = std::collections::HashMap::new();
        extra_metadata.insert("schema.key".to_string(), "value".to_string());
        let inner = Arc::new(cached_table) as Arc<dyn TableProvider>;
        let wrapped: Arc<dyn TableProvider> = spice_table::SpiceTable::over(
            Arc::new(crate::MetadataEnrichedTableProvider::new(
                &inner,
                extra_metadata,
            )),
            inner,
        );

        let result = crate::refresh_skip::should_skip_refresh_for_table_provider(wrapped.as_ref())
            .await
            .expect("skip check should not error");

        assert_eq!(
            result,
            Some(true),
            "refresh-skip must be reached through the metadata-enriched wrapper"
        );
    }

    /// Regression test for issue #11353: a refresh carrying an override `refresh_sql`
    /// materializes a subset of the source, so the skip cache must be invalidated afterwards.
    /// Otherwise the next plain refresh compares the unchanged source against the cached
    /// version, skips, and leaves the narrowed data in place.
    ///
    /// Verifies that after `reset_skip_state`, a metadata that would otherwise be skipped is
    /// treated as changed (re-materialized) exactly once, then skippable again.
    #[tokio::test]
    async fn test_reset_skip_state_forces_next_refresh() {
        let meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![
            meta.clone(),
            meta.clone(),
            meta.clone(),
        ])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(meta));

        // Baseline: unchanged file would be skipped.
        assert!(
            cached_table
                .should_skip_refresh()
                .await
                .expect("baseline skip result"),
            "unchanged file should be skippable before reset"
        );

        // An override refresh resets the skip state.
        cached_table.reset_skip_state().await;

        // The next refresh must NOT skip even though the source file is unchanged.
        assert!(
            !cached_table
                .should_skip_refresh()
                .await
                .expect("post-reset skip result"),
            "refresh must re-materialize after reset even when the source is unchanged"
        );

        // And it becomes skippable again once the refresh that read it succeeds.
        cached_table.commit_skip_state().await;
        assert!(
            cached_table
                .should_skip_refresh()
                .await
                .expect("re-cached skip result"),
            "unchanged file should be skippable again after the cache repopulates"
        );
    }

    /// The reset helper must peel the same wrappers as the skip check so the inner
    /// `S3SingleFileCached` is reached (issue #11353 + the wrapper-peeling fix in #11339).
    #[tokio::test]
    async fn test_reset_skip_state_through_metadata_enriched_wrapper() {
        let meta = make_meta("file", 128, 10, Some("etag"), Some("v1"));
        let store = Arc::new(HeadOnlyObjectStore::new(vec![meta.clone()])) as Arc<dyn ObjectStore>;
        let cached_table = build_cached_table(store, Some(meta));

        let mut extra_metadata = std::collections::HashMap::new();
        extra_metadata.insert("schema.key".to_string(), "value".to_string());
        let inner = Arc::new(cached_table) as Arc<dyn TableProvider>;
        let wrapped: Arc<dyn TableProvider> = spice_table::SpiceTable::over(
            Arc::new(crate::MetadataEnrichedTableProvider::new(
                &inner,
                extra_metadata,
            )),
            inner,
        );

        crate::refresh_skip::reset_refresh_skip_state_for_table_provider(wrapped.as_ref()).await;

        let result = crate::refresh_skip::should_skip_refresh_for_table_provider(wrapped.as_ref())
            .await
            .expect("skip check should not error");

        assert_eq!(
            result,
            Some(false),
            "reset must be reached through the metadata-enriched wrapper, forcing a re-materialize"
        );
    }
}
