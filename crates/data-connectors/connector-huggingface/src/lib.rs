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

//! The Hugging Face data connector: `from: hf://datasets/<owner>/<dataset>[@<revision>]/<path>`
//! reads the Parquet, CSV, TSV, JSON and ORC files of a dataset on the Hugging Face Hub.
//!
//! Each scan reads one commit of the dataset (see [`table`]), and the files are read through
//! the Hub's own API, so private and gated datasets work with a token: `hf_token`, `HF_TOKEN`,
//! or the one `hf auth login` saves (see [`huggingface_hub::settings`]).

use std::any::Any;
use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Weak};

use async_trait::async_trait;
use data_connector_api::listing::{
    LISTING_TABLE_PARAMETERS, ListingTableConnector, detect_file_extension_from_path,
    detect_file_extension_from_url_or_path, file_matches_extension,
};
use data_connector_api::{
    ConnectorComponent, ConnectorContext, ConnectorParams, DataConnector, DataConnectorError,
    DataConnectorFactory, DataConnectorResult, NewDataConnectorResult,
};
use datafusion::config::CsvOptions;
use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::{
    csv::CsvFormat, file_compression_type::FileCompressionType,
};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use parking_lot::Mutex;
use runtime_component::dataset::DatasetSpec;
use runtime_parameters::{ExposedParamLookup, ParameterSpec, Parameters};
use secrecy::SecretString;
use snafu::prelude::*;
use tokio::runtime::Handle;
use url::Url;

pub mod store;
pub mod table;
#[cfg(test)]
mod tests;

// The Hub client and `hf://` locations live in `huggingface-hub`, the one client every
// component reads the Hub through; they keep their names here.
use huggingface_hub::settings::{self, Access, Environment, ParamToken, ProcessEnvironment};
use huggingface_hub::{client as hub, location};

use hub::{Commit, EntryKind, Hub, HubConfig};
use location::DatasetLocation;
use store::HuggingFaceStore;
use table::{CommitCheck, Glob, HuggingFaceTable};

// `register_data_connector!` names `linkme` unqualified.
use data_connector_api::linkme;

/// The name used to identify this connector in configuration: `from: hf://...`.
pub const CONNECTOR_NAME: &str = "hf";
const DOCS_URL: &str =
    "https://github.com/spiceai/spiceai/blob/trunk/docs/features/huggingface-connector.md";

/// File formats a dataset's format is inferred from, when neither the location nor
/// `file_format` names one.
const INFERABLE_FORMATS: &[&str] = &[
    "parquet", "csv", "tsv", "json", "jsonl", "ndjson", "ldjson", "orc",
];

#[derive(Debug, Snafu)]
enum Error {
    // The cause names the setting at fault and how to fix it.
    #[snafu(display("{source}. See: {DOCS_URL}"))]
    Settings { source: settings::Error },

    #[snafu(display("{source}"))]
    Hub { source: hub::Error },
}

/// A CSV or TSV file that cannot be read with the dataset's columns.
#[derive(Debug, Snafu)]
enum ColumnsError {
    #[snafu(display(
        "File '{file}' of Hugging Face dataset '{repo}' at commit {commit} has columns ({found}), but the dataset's columns are ({columns}). CSV and TSV files are read by column position, so the file cannot be read with the dataset's columns. Narrow `from` to files with the dataset's columns, or restart Spice to register the columns of a dataset that changed. See: {DOCS_URL}"
    ))]
    Differ {
        repo: location::RepoId,
        commit: String,
        file: String,
        found: String,
        columns: String,
    },

    #[snafu(display(
        "Failed to read the header of '{file}' of Hugging Face dataset '{repo}' at commit {commit}, so its columns cannot be checked against the dataset's: {reason}"
    ))]
    Unreadable {
        repo: location::RepoId,
        commit: String,
        file: String,
        reason: String,
    },

    /// The Hub did not give the header, so nothing is known about the file's columns.
    #[snafu(display(
        "Failed to read the header of '{file}' of Hugging Face dataset '{repo}' at commit {commit}, so its columns cannot be checked against the dataset's: {source}"
    ))]
    Unavailable {
        repo: location::RepoId,
        commit: String,
        file: String,
        source: object_store::Error,
    },
}

/// Why the header of a CSV or TSV file is not known.
enum HeaderError {
    /// The file could not be read.
    Read(object_store::Error),
    /// The file was read, and holds no header the CSV reader accepts.
    Malformed(String),
}

static PARAMETERS: LazyLock<Vec<ParameterSpec>> = LazyLock::new(|| {
    let mut all_parameters = vec![
        ParameterSpec::component("token")
            .description("A Hugging Face User Access Token, to read private and gated datasets. Defaults to `HF_TOKEN`, then `HUGGING_FACE_HUB_TOKEN`, then the token `hf auth login` saves.")
            .secret(),
        ParameterSpec::component("endpoint").description(
            "The Hugging Face Hub endpoint, to read through a mirror or proxy of the Hub. Defaults to `HF_ENDPOINT`, then `https://huggingface.co`.",
        ),
    ];
    all_parameters.extend_from_slice(LISTING_TABLE_PARAMETERS);
    all_parameters
});

/// The store reading the public Hub without a token, shared by every dataset that does.
static PUBLIC_STORE: LazyLock<Mutex<Weak<HuggingFaceStore>>> =
    LazyLock::new(|| Mutex::new(Weak::new()));

/// The store `component` reads with `config`: the shared public store, or one of its own (see
/// [`store::store_url`]), so datasets read with different tokens or endpoints never share a
/// client.
fn store_for(
    config: HubConfig,
    component: &str,
    io_runtime: Handle,
) -> Result<Arc<HuggingFaceStore>, hub::Error> {
    if !store::is_public(&config) {
        let hub = Arc::new(Hub::new(config, io_runtime)?);
        return Ok(Arc::new(HuggingFaceStore::new(hub, component)));
    }
    let mut public = PUBLIC_STORE.lock();
    if let Some(store) = public.upgrade() {
        return Ok(store);
    }
    let hub = Arc::new(Hub::new(config, io_runtime)?);
    let store = Arc::new(HuggingFaceStore::new(hub, component));
    *public = Arc::downgrade(&store);
    Ok(store)
}

/// The endpoint and the token a dataset with `params` reads the Hub with, resolved in `env` as
/// every Hugging Face component resolves them. An `hf_token` a secret store loaded because the
/// Spicepod does not set it is scoped like `HF_TOKEN`, which the environment secret store
/// reads for it: it never goes to an `hf_endpoint` the Spicepod sets.
async fn access(params: &Parameters, env: &impl Environment) -> Result<Access, Error> {
    let endpoint = match params.get("endpoint").expose() {
        ExposedParamLookup::Present(endpoint) => Some(endpoint),
        ExposedParamLookup::Absent(_) => None,
    };
    let token = params.get("token").ok().map(|token| {
        if params.is_autoloaded("token") {
            ParamToken::SecretStore(token.clone())
        } else {
            ParamToken::Spicepod(token.clone())
        }
    });
    Access::resolve_in(env, token, endpoint)
        .await
        .context(SettingsSnafu)
}

#[derive(Default, Debug, Copy, Clone)]
pub struct HuggingFaceFactory {}

impl HuggingFaceFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

impl DataConnectorFactory for HuggingFaceFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            let Access {
                endpoint,
                token,
                token_scope,
                ..
            } = access(&params.parameters, &ProcessEnvironment).await?;
            let component = match &params.component {
                ConnectorComponent::Dataset(dataset) => dataset.name.to_string(),
                ConnectorComponent::Catalog(catalog) => catalog.name.clone(),
            };
            let store = store_for(
                HubConfig {
                    endpoint,
                    token,
                    token_scope,
                },
                &component,
                params.io_runtime.clone(),
            )
            .context(HubSnafu)?;
            Ok(Arc::new(HuggingFace {
                params: params.parameters,
                store,
                io_runtime: params.io_runtime,
            }) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        "hf"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        &PARAMETERS
    }
}

/// Reads the datasets of one Hub endpoint with one token.
pub struct HuggingFace {
    params: Parameters,
    store: Arc<HuggingFaceStore>,
    io_runtime: Handle,
}

impl fmt::Debug for HuggingFace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HuggingFace")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for HuggingFace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{CONNECTOR_NAME}")
    }
}

impl HuggingFace {
    fn hub(&self) -> &Arc<Hub> {
        self.store.hub()
    }

    /// The dataset's table: the files `from` selects, read at the commit each scan resolves.
    /// The table for `dataset`; its schema is inferred under `memory_pool`, the runtime's
    /// query memory pool.
    async fn table(
        &self,
        dataset: &DatasetSpec,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let location = Self::location(dataset)?;
        let glob = Glob::of(&location).map_err(|error| {
            DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: format!("Invalid glob '{}' in `from`: {error}", location.path()),
            }
        })?;
        // Resolving the revision first checks that the dataset exists and can be read, and
        // pins the schema to one commit.
        let commit = self
            .hub()
            .commit(location.repo(), location.revision())
            .await
            .map_err(|source| hub_error(dataset, source))?;

        let mut params = self.params.clone();
        if let Some(extension) = self
            .inferred_file_extension(dataset, &location, glob.as_ref(), &commit)
            .await?
        {
            tracing::debug!(
                "Dataset {} reads the '.{extension}' files of Hugging Face dataset '{}'",
                dataset.name,
                location.repo()
            );
            params.insert("file_extension".to_string(), SecretString::from(extension));
        }

        let listing_url =
            table::listing_url(self.store.url(), &location, &commit.sha).map_err(|source| {
                DataConnectorError::InvalidConfigurationSourceOnly {
                    dataconnector: CONNECTOR_NAME.to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    source: Box::new(source),
                }
            })?;
        let listing = HuggingFaceListing {
            params,
            io_runtime: self.io_runtime.clone(),
            store: Arc::clone(&self.store),
            location: location.clone(),
            commit: commit.sha.clone(),
        };

        // The format comes from the path inside the repository, never from the revision or
        // the dataset's name.
        let mut format_view = dataset.clone();
        format_view.from = location.path_url();
        let (file_format, extension) = listing.get_file_format_and_extension(&format_view).await?;
        let Some(file_format) = file_format else {
            return Err(DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: unsupported_file_format_message(&self.params),
            });
        };
        let files = selected_files(
            self.hub(),
            dataset,
            &location,
            glob.as_ref(),
            &commit.sha,
            &extension,
        )
        .await?;
        if files.is_empty()
            && let Some((_, pattern)) = location.glob()
        {
            return Err(DataConnectorError::ObjectStoreNoFilesAvailable {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: no_glob_match_message(&location, pattern, &commit.sha),
            });
        }
        // The repository API answers for a gated dataset without access; only its files refuse.
        // Reading a byte of one selected file now fails registration with the Hub's reason,
        // rather than a schema-inference failure that would be retried.
        if let Some(path) = files.last() {
            self.hub()
                .read(
                    location.repo(),
                    &commit.sha,
                    path,
                    Some(object_store::GetRange::Bounded(0..1)),
                )
                .await
                .map_err(|source| hub_error(dataset, source))?;
        }
        let schema_dataset = schema_dataset(dataset, &location, &commit.sha, &files);
        let template = listing
            .listing_table_template(
                &schema_dataset,
                listing_url.as_ref(),
                &extension,
                Arc::clone(&file_format),
                memory_pool,
            )
            .await?;

        // CSV and TSV are read by column position: every file must have the dataset's columns,
        // in order, at registration and at every commit a moving revision reaches.
        let commit_check = match (file_format.as_ref() as &dyn Any).downcast_ref::<CsvFormat>() {
            Some(csv) => {
                let check = PositionalCheck {
                    store: Arc::clone(&self.store),
                    dataset: dataset.clone(),
                    location: location.clone(),
                    glob: glob.clone(),
                    extension: extension.to_string(),
                    options: csv.options().clone(),
                    columns: column_names(template.file_schema()),
                };
                check
                    .verify(&commit.sha, &files)
                    .await
                    .map_err(|error| match *error {
                        // As when any other read of the files fails, so an outage is retried.
                        ColumnsError::Unavailable { source, .. } => {
                            listing.handle_object_store_error(dataset, source)
                        }
                        error => DataConnectorError::InvalidConfigurationNoSource {
                            dataconnector: CONNECTOR_NAME.to_string(),
                            connector_component: ConnectorComponent::from(dataset),
                            message: error.to_string(),
                        },
                    })?;
                Some(check.into_commit_check())
            }
            None => None,
        };
        let table = HuggingFaceTable::try_new(
            location,
            Arc::clone(&self.store),
            template,
            glob,
            commit.sha,
            commit_check,
        )
        .map_err(|source| DataConnectorError::UnableToGetReadProvider {
            dataconnector: CONNECTOR_NAME.to_string(),
            connector_component: ConnectorComponent::from(dataset),
            source: Box::new(source),
        })?;
        Ok(Arc::new(table))
    }

    fn location(dataset: &DatasetSpec) -> DataConnectorResult<DatasetLocation> {
        DatasetLocation::parse(&dataset.from).map_err(|source| {
            DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: source.to_string(),
            }
        })
    }

    /// Infers the file extension to list when neither the location nor `file_format` or
    /// `file_extension` names one: the one data format among the files the location selects.
    async fn inferred_file_extension(
        &self,
        dataset: &DatasetSpec,
        location: &DatasetLocation,
        glob: Option<&Glob>,
        commit: &Commit,
    ) -> DataConnectorResult<Option<String>> {
        let named = |key: &str| {
            matches!(
                self.params.get(key).expose(),
                ExposedParamLookup::Present(_)
            )
        };
        let from_names_format = detect_file_extension_from_url_or_path(&location.path_url())
            .is_some_and(|extension| extension.format_extension.is_some());
        if named("file_format") || named("file_extension") || from_names_format {
            return Ok(None);
        }

        let folder = location
            .glob()
            .map_or(location.path(), |(folder, _)| folder);
        let entries = self
            .hub()
            .list(location.repo(), &commit.sha, folder, true)
            .await
            .map_err(|source| hub_error(dataset, source))?;

        // Extensions of the selected files, by whether they are a data format.
        let mut data_extensions = BTreeSet::new();
        let mut other_extensions = BTreeSet::new();
        for entry in entries.iter().filter(|entry| entry.kind == EntryKind::File) {
            if glob.is_some_and(|glob| !glob.matches(&entry.path)) {
                continue;
            }
            let extension = detect_file_extension_from_path(&entry.path);
            match extension
                .as_ref()
                .and_then(|e| e.format_extension.as_deref())
            {
                Some(format) if INFERABLE_FORMATS.contains(&format) => {
                    let extension = extension.as_ref().map_or("", |e| e.file_extension.as_str());
                    data_extensions.insert(extension.trim_start_matches('.').to_string());
                }
                _ => {
                    other_extensions.insert(extension.map_or_else(
                        || "files without an extension".to_string(),
                        |e| e.file_extension,
                    ));
                }
            }
        }

        let selected = if location.path().is_empty() {
            format!("dataset '{}'", location.repo())
        } else {
            format!("'{}' in dataset '{}'", location.path(), location.repo())
        };
        // A single file without an extension lists nothing: its format must be named.
        if entries.is_empty() && !location.is_folder() && glob.is_none() {
            let entry = self
                .hub()
                .entry(location.repo(), &commit.sha, location.path())
                .await
                .map_err(|source| hub_error(dataset, source))?;
            if entry.is_some_and(|entry| entry.kind == EntryKind::File) {
                return Err(DataConnectorError::InvalidConfigurationNoSource {
                    dataconnector: CONNECTOR_NAME.to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    message: format!(
                        "{selected} has no file extension to infer its format from. Set `file_format` to parquet, csv, tsv, json, jsonl or orc. See: {DOCS_URL}"
                    ),
                });
            }
        }
        match data_extensions.len() {
            1 => Ok(data_extensions.pop_first()),
            0 if other_extensions.is_empty() => {
                Err(DataConnectorError::ObjectStoreNoFilesAvailable {
                    dataconnector: CONNECTOR_NAME.to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    message: format!(
                        "No files were found under {selected} at commit {}. Check the path in `from`.",
                        commit.sha
                    ),
                })
            }
            0 => Err(DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: format!(
                    "No Parquet, CSV, TSV, JSON or ORC files were found under {selected} (found {}). Point `from` at the dataset's data files, or read the Hub's Parquet conversion of it with '@~parquet'. See: {DOCS_URL}",
                    other_extensions.into_iter().collect::<Vec<_>>().join(", ")
                ),
            }),
            _ => Err(DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: format!(
                    "{selected} holds files of more than one format ({}). Narrow `from` to one format's files, for example with a glob such as '*.parquet', or set `file_format`. See: {DOCS_URL}",
                    data_extensions
                        .iter()
                        .map(|extension| format!(".{extension}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            }),
        }
    }
}

/// The dataset as schema inference sees it. A location with a glob infers its schema from a
/// file the glob selects — the listing alone would infer it from any file in the folder —
/// unless the dataset names its own `schema_source_path`.
fn schema_dataset(
    dataset: &DatasetSpec,
    location: &DatasetLocation,
    commit: &str,
    files: &[String],
) -> DatasetSpec {
    let mut dataset = dataset.clone();
    if location.glob().is_some()
        && !dataset.params.contains_key("schema_source_path")
        // The last selected file, as the listing infers from the newest one and every file of
        // a commit has the commit's date.
        && let Some(source) = files.last()
    {
        let repo = location.repo();
        dataset.params.insert(
            "schema_source_path".to_string(),
            format!(
                "{}://datasets/{}/{}@{commit}/{source}",
                location::SCHEME,
                repo.owner(),
                repo.name()
            ),
        );
    }
    dataset
}

/// The error for a glob that selects no data file. A glob without `**` stays within the folders
/// it names, so the message says how to reach the ones below.
fn no_glob_match_message(location: &DatasetLocation, pattern: &str, commit: &str) -> String {
    let hint = if location.is_folder() || pattern.contains("**") {
        String::new()
    } else {
        let subfolders = match location.path().rsplit_once('/') {
            Some((folder, file)) => format!("{folder}/**/{file}"),
            None => format!("**/{}", location.path()),
        };
        format!(" '*' matches within one folder; to read subfolders too, use '{subfolders}'.")
    };
    format!(
        "No data files match '{}' in dataset '{}' at commit {commit}. Check the path in `from`.{hint} See: {DOCS_URL}",
        location.path(),
        location.repo()
    )
}

/// The error for a `file_format` with no table reader here, such as a document format. It
/// names `file_format` itself, never the listing suffix, which may come from `file_extension`:
/// a secret-derived value appears only as its `${ store:key }` reference, and a value of
/// unknown provenance not at all.
fn unsupported_file_format_message(params: &Parameters) -> String {
    let format_clause = match params.secret_source("file_format") {
        Some(source) => format!(" from {source}"),
        None if params.origins_tracked() => params
            .get("file_format")
            .expose()
            .ok()
            .map_or_default(|format| format!(" '{}'", format.to_ascii_lowercase())),
        None => String::new(),
    };
    format!(
        "`file_format`{format_clause} is not supported for Hugging Face datasets: use parquet, csv, tsv, json, jsonl or orc. See: {DOCS_URL}"
    )
}

/// The data files the location selects at `commit`, sorted: the file itself, or the files of
/// the folder or glob with the listing extension. Empty when it selects none, which schema
/// inference then reports.
async fn selected_files(
    hub: &Hub,
    dataset: &DatasetSpec,
    location: &DatasetLocation,
    glob: Option<&Glob>,
    commit: &str,
    extension: &str,
) -> DataConnectorResult<Vec<String>> {
    if !location.is_folder() && glob.is_none() {
        let entry = hub
            .entry(location.repo(), commit, location.path())
            .await
            .map_err(|source| hub_error(dataset, source))?;
        match entry {
            Some(entry) if entry.kind == EntryKind::File => return Ok(vec![entry.path]),
            // A folder named without a trailing `/` is listed like one.
            Some(_) => {}
            None => return Ok(Vec::new()),
        }
    }
    let folder = location
        .glob()
        .map_or(location.path(), |(folder, _)| folder);
    let entries = hub
        .list(location.repo(), commit, folder, true)
        .await
        .map_err(|source| hub_error(dataset, source))?;
    let mut files: Vec<String> = entries
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .filter(|entry| glob.is_none_or(|glob| glob.matches(&entry.path)))
        .filter(|entry| {
            object_store::path::Path::parse(&entry.path)
                .is_ok_and(|path| file_matches_extension(&path, extension))
        })
        .map(|entry| entry.path.clone())
        .collect();
    files.sort();
    Ok(files)
}

/// The bytes read from the start of a CSV or TSV file to find its header.
const MAX_HEADER_BYTES: u64 = 1024 * 1024;
/// Headers read at once when checking a dataset's files.
const HEADER_READ_CONCURRENCY: usize = 16;

/// Finds where the first record of a CSV or TSV file ends, across the chunks of a download: at
/// a record terminator outside quotes, as the CSV reader splits records, so a quoted column
/// name may span lines.
struct RecordScanner {
    quote: u8,
    escape: Option<u8>,
    terminator: Option<u8>,
    in_quotes: bool,
    escaped: bool,
    scanned: usize,
}

impl RecordScanner {
    fn new(quote: u8, escape: Option<u8>, terminator: Option<u8>) -> Self {
        Self {
            quote,
            escape,
            terminator,
            in_quotes: false,
            escaped: false,
            scanned: 0,
        }
    }

    /// The end (exclusive) of the first record within `bytes`, which grows between calls, or
    /// `None` while the record continues past them. Without a configured terminator a record
    /// ends at `\n` or `\r`, as the CSV reader accepts either.
    fn record_end(&mut self, bytes: &[u8]) -> Option<usize> {
        for (index, &byte) in bytes.iter().enumerate().skip(self.scanned) {
            if self.escaped {
                self.escaped = false;
                continue;
            }
            if self.in_quotes && Some(byte) == self.escape && self.escape != Some(self.quote) {
                self.escaped = true;
                continue;
            }
            if byte == self.quote {
                // A doubled quote inside a quoted field toggles twice: still quoted.
                self.in_quotes = !self.in_quotes;
                continue;
            }
            let ends = match self.terminator {
                Some(terminator) => byte == terminator,
                None => byte == b'\n' || byte == b'\r',
            };
            if ends && !self.in_quotes {
                self.scanned = index + 1;
                return Some(index + 1);
            }
        }
        self.scanned = bytes.len();
        None
    }
}

/// The first record of a decoded CSV or TSV file. Decoding stops at the record's end or at
/// [`MAX_HEADER_BYTES`] decoded bytes, whichever comes first.
async fn first_record(
    mut decoded: impl futures::Stream<Item = datafusion::error::Result<bytes::Bytes>> + Unpin,
    mut scanner: RecordScanner,
) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut complete = false;
    while let Some(chunk) = decoded.next().await {
        let chunk = chunk.map_err(|e| e.to_string())?;
        bytes.extend_from_slice(&chunk);
        if let Some(end) = scanner.record_end(&bytes) {
            bytes.truncate(end);
            complete = true;
            break;
        }
        if bytes.len() as u64 >= MAX_HEADER_BYTES {
            break;
        }
    }
    if bytes.len() as u64 > MAX_HEADER_BYTES
        || (!complete && bytes.len() as u64 >= MAX_HEADER_BYTES)
    {
        return Err(format!(
            "its first record is longer than {MAX_HEADER_BYTES} bytes"
        ));
    }
    Ok(bytes)
}

/// Checks that CSV or TSV files have a dataset's columns, in order. Those formats are read by
/// column position, so a file whose columns are reordered or renamed would otherwise put its
/// values under the wrong names.
#[derive(Clone)]
struct PositionalCheck {
    store: Arc<HuggingFaceStore>,
    dataset: DatasetSpec,
    location: DatasetLocation,
    glob: Option<Glob>,
    extension: String,
    options: CsvOptions,
    columns: Vec<String>,
}

impl PositionalCheck {
    /// Reads the header of each file and compares it with the dataset's columns, reporting the
    /// first file, in order, that cannot be read with them.
    ///
    /// Each header is compared as soon as it is read and dropped before the outcome is kept,
    /// and the check stops at the first file that fails. Only the reads in flight retain header
    /// data: up to [`HEADER_READ_CONCURRENCY`] headers of [`MAX_HEADER_BYTES`] each.
    async fn verify(&self, commit: &str, files: &[String]) -> Result<(), Box<ColumnsError>> {
        if self.options.has_header == Some(false) {
            // Without a header every file is positional by definition: nothing to compare.
            return Ok(());
        }
        // Each future owns its file name, so the stream does not borrow `files` with a
        // lifetime the boxed `Send` commit check cannot name.
        let mut outcomes = futures::stream::iter(files.to_vec())
            .map(|file| async move { self.verify_file(commit, &file).await })
            .buffered(HEADER_READ_CONCURRENCY);
        while let Some(outcome) = outcomes.next().await {
            outcome?;
        }
        Ok(())
    }

    /// Reads the header of `file` at `commit` and compares it with the dataset's columns.
    async fn verify_file(&self, commit: &str, file: &str) -> Result<(), Box<ColumnsError>> {
        let found = self.header(commit, file).await.map_err(|error| {
            let repo = self.location.repo().clone();
            let commit = commit.to_string();
            let file = file.to_string();
            Box::new(match error {
                HeaderError::Read(source) => ColumnsError::Unavailable {
                    repo,
                    commit,
                    file,
                    source,
                },
                HeaderError::Malformed(reason) => ColumnsError::Unreadable {
                    repo,
                    commit,
                    file,
                    reason,
                },
            })
        })?;
        ensure!(
            found == self.columns,
            DifferSnafu {
                repo: self.location.repo().clone(),
                commit,
                file,
                found: found.join(", "),
                columns: self.columns.join(", "),
            }
        );
        Ok(())
    }

    /// The column names in the header of `file` at `commit`.
    async fn header(&self, commit: &str, file: &str) -> Result<Vec<String>, HeaderError> {
        let repo = self.location.repo();
        let path = object_store::path::Path::parse(format!(
            "{}/{}@{commit}/{file}",
            repo.owner(),
            repo.name()
        ))
        .map_err(|e| HeaderError::Malformed(e.to_string()))?;
        let read = self
            .store
            .get_opts(
                &path,
                object_store::GetOptions {
                    range: Some(object_store::GetRange::Bounded(0..MAX_HEADER_BYTES)),
                    ..Default::default()
                },
            )
            .await
            .map_err(HeaderError::Read)?;
        // A download that breaks off reaches `first_record` as a decoding error, so the
        // download's own error is kept here.
        let broken_off = Arc::new(Mutex::new(None));
        let stream = read
            .into_stream()
            .map_err({
                let broken_off = Arc::clone(&broken_off);
                move |error| {
                    let reported = DataFusionError::External(error.to_string().into());
                    *broken_off.lock() = Some(error);
                    reported
                }
            })
            .boxed();
        let decoded = FileCompressionType::from(self.options.compression)
            .convert_stream(stream)
            .map_err(|e| HeaderError::Malformed(e.to_string()))?;
        let scanner = RecordScanner::new(
            self.options.quote,
            self.options.escape,
            self.options.terminator,
        );
        let bytes = first_record(decoded, scanner).await.map_err(|reason| {
            match broken_off.lock().take() {
                Some(error) => HeaderError::Read(error),
                None => HeaderError::Malformed(reason),
            }
        })?;
        let mut format = datafusion::arrow::csv::reader::Format::default()
            .with_header(true)
            .with_delimiter(self.options.delimiter)
            .with_quote(self.options.quote);
        if let Some(escape) = self.options.escape {
            format = format.with_escape(escape);
        }
        if let Some(terminator) = self.options.terminator {
            format = format.with_terminator(terminator);
        }
        let (schema, _) = format
            .infer_schema(std::io::Cursor::new(bytes), Some(0))
            .map_err(|e| HeaderError::Malformed(e.to_string()))?;
        Ok(column_names(&Arc::new(schema)))
    }

    fn into_commit_check(self) -> CommitCheck {
        Arc::new(move |commit: String| {
            let check = self.clone();
            async move {
                let files = selected_files(
                    check.store.hub(),
                    &check.dataset,
                    &check.location,
                    check.glob.as_ref(),
                    &commit,
                    &check.extension,
                )
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                check
                    .verify(&commit, &files)
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            }
            .boxed()
        })
    }
}

fn column_names(schema: &datafusion::arrow::datatypes::SchemaRef) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

/// Maps a Hub error during dataset registration to the connector error a user acts on.
fn hub_error(dataset: &DatasetSpec, source: hub::Error) -> DataConnectorError {
    let dataconnector = CONNECTOR_NAME.to_string();
    let connector_component = ConnectorComponent::from(dataset);
    match source {
        hub::Error::RepoNotFound { .. }
        | hub::Error::RevisionNotFound { .. }
        | hub::Error::InvalidToken { .. }
        | hub::Error::InvalidEndpoint { .. } => DataConnectorError::InvalidConfigurationNoSource {
            dataconnector,
            connector_component,
            message: source.to_string(),
        },
        hub::Error::Gated { .. } | hub::Error::TokenRejected { .. } => {
            DataConnectorError::InsufficientPermissions {
                dataconnector,
                connector_component,
                source: Box::new(source),
            }
        }
        hub::Error::RateLimited { .. } => DataConnectorError::RateLimited {
            dataconnector,
            connector_component,
            source: Box::new(source),
        },
        source => DataConnectorError::UnableToConnectInternal {
            dataconnector,
            connector_component,
            source: Box::new(source),
        },
    }
}

#[async_trait]
impl DataConnector for HuggingFace {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let memory_pool = Arc::clone(
            &context
                .datafusion_session_context()
                .runtime_env()
                .memory_pool,
        );
        self.table(dataset, &memory_pool).await
    }

    async fn metadata_provider(
        &self,
        dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        dataset.has_metadata_table.then(|| {
            Err(DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: CONNECTOR_NAME.to_string(),
                connector_component: ConnectorComponent::from(dataset),
                message: format!(
                    "`has_metadata_table` is not supported for Hugging Face datasets; remove it from the dataset. See: {DOCS_URL}"
                ),
            })
        })
    }

    async fn register_object_stores(
        &self,
        dataset: &DatasetSpec,
        runtime_env: &Arc<RuntimeEnv>,
    ) -> DataConnectorResult<()> {
        // The physical plans an executor runs name objects under the store's URL.
        Self::location(dataset)?;
        runtime_env.register_object_store(
            self.store.url(),
            Arc::clone(&self.store) as Arc<dyn ObjectStore>,
        );
        Ok(())
    }
}

/// The listing-table machinery for one dataset at one commit: file format and options, schema
/// inference and partition discovery.
#[derive(Debug, Clone)]
struct HuggingFaceListing {
    params: Parameters,
    io_runtime: Handle,
    store: Arc<HuggingFaceStore>,
    location: DatasetLocation,
    commit: String,
}

impl fmt::Display for HuggingFaceListing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{CONNECTOR_NAME}")
    }
}

impl ListingTableConnector for HuggingFaceListing {
    fn as_any(&self) -> &dyn Any {
        self
    }

    /// The dataset's location at the commit, or `schema_source_path`'s at the same commit.
    fn get_object_store_url(
        &self,
        dataset: &DatasetSpec,
        url: Option<&str>,
    ) -> DataConnectorResult<Url> {
        let location = match url {
            None => self.location.clone(),
            Some(url) => DatasetLocation::parse(url)
                .map_err(|source| DataConnectorError::InvalidConfigurationNoSource {
                    dataconnector: CONNECTOR_NAME.to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    message: source.to_string(),
                })
                .and_then(|location| {
                    if location.repo() == self.location.repo() {
                        Ok(location)
                    } else {
                        Err(DataConnectorError::InvalidConfigurationNoSource {
                            dataconnector: CONNECTOR_NAME.to_string(),
                            connector_component: ConnectorComponent::from(dataset),
                            message: format!(
                                "`schema_source_path` must name a path in dataset '{}', the dataset `from` reads",
                                self.location.repo()
                            ),
                        })
                    }
                })?,
        };
        table::listing_url(self.store.url(), &location, &self.commit)
            .map(|url| {
                <datafusion::datasource::listing::ListingTableUrl as AsRef<Url>>::as_ref(&url)
                    .clone()
            })
            .map_err(
                |source| DataConnectorError::InvalidConfigurationSourceOnly {
                    dataconnector: CONNECTOR_NAME.to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    source: Box::new(source),
                },
            )
    }

    fn get_params(&self) -> &Parameters {
        &self.params
    }

    fn get_tokio_io_runtime(&self) -> Handle {
        self.io_runtime.clone()
    }

    fn get_session_context(&self) -> SessionContext {
        let ctx = SessionContext::new_with_config_rt(
            runtime_datafusion::session_config::get_df_default_config().set_bool(
                "datafusion.execution.listing_table_ignore_subdirectory",
                false,
            ),
            runtime_object_store::registry::default_runtime_env(self.io_runtime.clone()),
        );
        ctx.runtime_env().register_object_store(
            self.store.url(),
            Arc::clone(&self.store) as Arc<dyn ObjectStore>,
        );
        ctx
    }

    fn get_object_store(
        &self,
        _dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn ObjectStore>> {
        Ok(Arc::clone(&self.store) as Arc<dyn ObjectStore>)
    }

    fn handle_object_store_error(
        &self,
        dataset: &DatasetSpec,
        error: object_store::Error,
    ) -> DataConnectorError {
        let dataconnector = CONNECTOR_NAME.to_string();
        let connector_component = ConnectorComponent::from(dataset);
        match error {
            object_store::Error::Unauthenticated { source, .. }
            | object_store::Error::PermissionDenied { source, .. } => {
                DataConnectorError::InsufficientPermissions {
                    dataconnector,
                    connector_component,
                    source: self.params.redact_error_source(source),
                }
            }
            object_store::Error::NotFound { source, .. } => {
                DataConnectorError::UnableToGetReadProvider {
                    dataconnector,
                    connector_component,
                    source: self.params.redact_error_source(source),
                }
            }
            error => DataConnectorError::UnableToConnectInternal {
                dataconnector,
                connector_component,
                source: self.params.redact_error_source(error.into()),
            },
        }
    }
}

/// Returns a new instance of the Hugging Face connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    HuggingFaceFactory::new_arc()
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any
// binary/tool that should see this connector must force-link the crate
// (`use connector_huggingface as _;`) -- a plain Cargo dependency won't link the slice static.
// See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_huggingface_connector,
    HUGGINGFACE_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    HuggingFaceFactory
);

#[cfg(test)]
mod record_scanner_tests {
    use super::{MAX_HEADER_BYTES, RecordScanner, first_record};
    use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
    use futures::StreamExt;

    /// A CSV whose first record is `len` bytes before its `\n`.
    fn csv_with_first_record(len: usize) -> Vec<u8> {
        let names = ",id,name";
        let mut text = "n".repeat(len - names.len());
        text.push_str(names);
        text.push_str("\nx,1,a\nx,2,b\n");
        text.into_bytes()
    }

    /// Gzips `plain`, then reads its first record with `first_record`. Returns the result and
    /// how many decoded bytes `first_record` pulled.
    async fn first_record_of_gzip(plain: &[u8]) -> (Result<Vec<u8>, String>, usize) {
        let owned = bytes::Bytes::copy_from_slice(plain);
        let mut encoded = FileCompressionType::GZIP
            .convert_to_compress_stream(futures::stream::once(async move { Ok(owned) }).boxed())
            .expect("gzip encoder");
        let mut compressed = Vec::new();
        while let Some(chunk) = encoded.next().await {
            compressed.extend_from_slice(&chunk.expect("compress"));
        }
        let compressed = bytes::Bytes::from(compressed);
        let mut pulled = 0;
        let decoded = FileCompressionType::GZIP
            .convert_stream(futures::stream::once(async move { Ok(compressed) }).boxed())
            .expect("gzip decoder")
            .inspect(|chunk| {
                if let Ok(chunk) = chunk {
                    pulled += chunk.len();
                }
            });
        let record = first_record(decoded, RecordScanner::new(b'"', None, None)).await;
        (record, pulled)
    }

    /// Reads the first record of `plain` served in `chunk`-byte pieces, as an uncompressed
    /// body arrives.
    async fn first_record_of_chunks(plain: &[u8], chunk: usize) -> Result<Vec<u8>, String> {
        let chunks: Vec<datafusion::error::Result<bytes::Bytes>> = plain
            .chunks(chunk)
            .map(|piece| Ok(bytes::Bytes::copy_from_slice(piece)))
            .collect();
        first_record(
            futures::stream::iter(chunks),
            RecordScanner::new(b'"', None, None),
        )
        .await
    }

    #[tokio::test]
    async fn the_first_record_must_end_within_the_header_limit() {
        // `FileCompressionType::convert_stream` yields decoded chunks of at most 4 KiB.
        const DECODER_CHUNK: usize = 4096;
        const STRADDLING_CHUNK: usize = 3000;
        let limit = usize::try_from(MAX_HEADER_BYTES).expect("limit fits usize");
        let refused = format!("its first record is longer than {limit} bytes");

        let (under, _) = first_record_of_gzip(&csv_with_first_record(limit - 1)).await;
        assert_eq!(
            under.expect("a record that ends within the limit").len(),
            limit
        );

        let (over, _) = first_record_of_gzip(&csv_with_first_record(limit)).await;
        assert_eq!(over.expect_err("a record one byte past the limit"), refused);

        let (long, pulled) =
            first_record_of_gzip(&csv_with_first_record(limit + 4 * DECODER_CHUNK)).await;
        assert_eq!(long.expect_err("a record past the limit"), refused);
        assert!(
            pulled < limit + DECODER_CHUNK,
            "decoding stops within one chunk past the limit, not at the record's end: {pulled}"
        );

        // A chunk that straddles the limit holds the record's end on either side of it.
        assert_ne!(limit % STRADDLING_CHUNK, 0);
        let within = first_record_of_chunks(&csv_with_first_record(limit - 1), STRADDLING_CHUNK)
            .await
            .expect("a record that ends within the limit");
        assert_eq!(within.len(), limit);
        let past = first_record_of_chunks(&csv_with_first_record(limit), STRADDLING_CHUNK).await;
        assert_eq!(
            past.expect_err("a record that ends one byte past the limit"),
            refused
        );
    }

    fn end(bytes: &[u8], escape: Option<u8>, terminator: Option<u8>) -> Option<usize> {
        RecordScanner::new(b'"', escape, terminator).record_end(bytes)
    }

    #[test]
    fn the_first_record_ends_at_a_terminator_outside_quotes() {
        assert_eq!(end(b"id,name\n1,a\n", None, None), Some(8));
        assert_eq!(end(b"id,name\r\n1,a\r\n", None, None), Some(8));
        // A quoted column name spanning lines, and a doubled quote inside one.
        assert_eq!(end(b"id,\"first\nname\"\n1,a\n", None, None), Some(16));
        assert_eq!(
            end(b"id,\"say \"\"hi\"\"\nthere\"\n1\n", None, None),
            Some(22)
        );
        // An escaped quote does not close the field.
        assert_eq!(end(b"id,\"a\\\"\nb\"\n1\n", Some(b'\\'), None), Some(11));
        // A configured terminator.
        assert_eq!(end(b"id,name|1,a|", None, Some(b'|')), Some(8));
        assert_eq!(end(b"id,name\nmore", None, Some(b'|')), None);
        assert_eq!(end(b"id,\"open", None, None), None);
    }

    #[test]
    fn the_scan_continues_across_chunks() {
        let mut scanner = RecordScanner::new(b'"', None, None);
        let mut bytes = b"id,\"first".to_vec();
        assert_eq!(scanner.record_end(&bytes), None);
        bytes.extend_from_slice(b"\nname\",x");
        assert_eq!(scanner.record_end(&bytes), None);
        bytes.extend_from_slice(b"\n1,2,3\n");
        assert_eq!(scanner.record_end(&bytes), Some(18));
    }
}
