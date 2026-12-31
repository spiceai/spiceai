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

//! `DuckLake` catalog provider implementation.
//!
//! `DuckLake` is an open Lakehouse format that stores metadata in SQL tables and data in Parquet files.
//! This module provides a catalog provider that connects to a `DuckLake` catalog using `DuckDB`
//! with the `ducklake` extension.

use crate::adbc_database::AdbcDatabase;
use crate::adbc_helpers::{
    AdbcInitError, DUCKDB_DRIVER, ManagedDuckDbError, check_duckdb_version, driver_entrypoint,
    load_adbc_database, managed_duckdb_options,
};
use adbc_core::{Connection as _, Database as _, Statement as _};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase};
use connection::{MetadataConnection, MetadataDatabase, Unreadable};
use datafusion_table_providers::sql::db_connection_pool::JoinPushDown;
use datafusion_table_providers::sql::db_connection_pool::adbcpool::{
    ADBCPool, AdbcConnectionPoolBuilder,
};
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// A connector's connections to the installed `DuckDB` database that has its
/// lake attached.
pub struct DuckLakePool {
    resources: Option<(Arc<ADBCPool<AdbcDatabase>>, ManagedDatabase)>,
    catalog_name: String,
    write_lock: Arc<tokio::sync::Mutex<()>>,
}

/// A `DuckDB` database with a lake attached.
#[derive(Clone)]
struct AttachedLake {
    database: ManagedDatabase,
    /// The name the lake is attached as.
    catalog_name: String,
    join_context: String,
    /// Whether the database was opened read-only, so nothing can write through
    /// it.
    read_only: bool,
    s3_server: S3Server,
    /// Held while a write to the lake runs.
    write_lock: Arc<tokio::sync::Mutex<()>>,
}

/// The server a lake's S3 data files are read from, and whether without TLS.
#[derive(Debug, Clone, PartialEq, Eq)]
struct S3Server {
    /// `None` for AWS.
    endpoint: Option<String>,
    allow_http: bool,
}

/// The lakes this process has attached whose metadata is a local `DuckDB` file.
///
/// Two `DuckDB` databases that open one file corrupt it: each caches the file
/// and commits over the other. `DuckDB` guards against that with a file lock,
/// but the lock belongs to the process, so it does not keep out a second
/// database in the same one. Every dataset and catalog on such a lake therefore
/// uses the one database held here.
///
/// An entry lasts as long as the process. Table providers and running queries
/// keep a database open after its connector is gone, so there is no point at
/// which it is known to be closed and the file safe to open again.
static LOCAL_LAKES: LazyLock<parking_lot::Mutex<HashMap<FileId, AttachedLake>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// Identifies a file however its path is written, through links too.
#[cfg(unix)]
type FileId = (u64, u64);
#[cfg(not(unix))]
type FileId = PathBuf;

/// The identity of the file at `path`, or `None` when there is none. Reads the
/// file's metadata without opening it: closing any handle to a file releases
/// the locks `DuckDB` holds on it.
fn file_id(path: &Path) -> Option<FileId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        std::fs::canonicalize(path).ok()
    }
}

/// `path` written so that `DuckDB` and the system find the same file at it:
/// absolute, and without `..`, `.`, or, outside Windows, `\`. It is what `DuckDB` is given,
/// so the file it opens is the one [`file_id`] identifies. An absolute path also
/// cannot be read as naming another database, as `sqlite:lake` can.
///
/// `DuckDB` resolves `..` in the text of the path and reads `\` as a separator,
/// and so does this. The system instead follows a link before a `..` after it,
/// needs each directory to exist, and allows `\` in a name.
///
/// # Errors
///
/// When the system finds another file at `path` as it was written, so that the
/// file meant is not certain.
fn resolve_lake_path(path: &Path) -> Result<PathBuf, Error> {
    let text = path.to_string_lossy().replace('\\', "/");
    let mut resolved = if Path::new(&text).is_absolute() {
        PathBuf::new()
    } else {
        std::env::current_dir().map_err(|source| Error::CurrentDirectory { source })?
    };
    for component in Path::new(&text).components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(
                    resolved.components().next_back(),
                    Some(Component::Normal(_))
                ) =>
            {
                resolved.pop();
            }
            Component::ParentDir
                if matches!(resolved.components().next_back(), Some(Component::RootDir)) => {}
            component => resolved.push(component),
        }
    }
    match file_id(path) {
        Some(written) if file_id(&resolved) != Some(written) => Err(Error::AmbiguousPath {
            path: path.to_path_buf(),
        }),
        _ => Ok(resolved),
    }
}

/// The local `DuckDB` file that `metadata_path`, a metadata connection string,
/// names, read as `DuckDB` reads it. `None` for another database, such as
/// `postgres:` or `sqlite:`, and for a remote file, which `DuckDB` only reads.
fn local_metadata_file(metadata_path: &str) -> Option<PathBuf> {
    let after = |path: &str, prefix: &str| {
        path.split_once(':')
            .filter(|(p, _)| p.eq_ignore_ascii_case(prefix))
            .map(|(p, _)| p.len() + 1)
    };
    // What follows `duckdb:` is a path or a URL, never another database.
    let (path, names_a_file) = match after(metadata_path, "duckdb") {
        Some(at) => (
            &metadata_path[at..],
            !metadata_path[at..].starts_with(':') && !metadata_path[at..].contains("://"),
        ),
        None => (metadata_path, false),
    };
    let path = if let Some(at) = after(path, "file").filter(|&at| path[at..].starts_with('/')) {
        let rest = &path[at..];
        match rest.strip_prefix("//") {
            // `DuckDB` refuses a URL that names another host.
            Some(url) => {
                let path = url.strip_prefix("localhost").unwrap_or(url);
                if !path.starts_with('/') {
                    return None;
                }
                path
            }
            None => rest,
        }
    } else {
        let names_another_database = path.split_once(':').is_some_and(|(prefix, _)| {
            // One letter is a Windows drive.
            prefix.len() != 1
                && prefix
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
        });
        if names_another_database && !names_a_file {
            return None;
        }
        path
    };
    match path
        .strip_prefix(['~'])
        .filter(|rest| rest.starts_with(['/', '\\']))
    {
        // Joining a path that starts with a separator would drop the home directory.
        Some(rest) => {
            util::home_dir::home_dir().map(|home| home.join(rest.trim_start_matches(['/', '\\'])))
        }
        None => Some(PathBuf::from(path)),
    }
}

/// Errors accessing a `DuckLake` database or its query results.
#[derive(Debug, snafu::Snafu)]
pub enum Error {
    #[snafu(display("The DuckLake connector has already been closed"))]
    Closed,
    #[snafu(display("Failed to use the DuckLake connection: {message}"))]
    Connection { message: String },
    #[snafu(display("Failed to read DuckLake metadata: {message}"))]
    Metadata { message: &'static str },
    #[snafu(display("Stream terminated before all data was sent to {table}; rolling back"))]
    StreamTerminated { table: String },
    #[snafu(display(
        "Failed to write to {table}: another client changed its columns after Spice read them. Nothing was written. Retry once Spice has read the table again: a catalog does at its next refresh, a dataset when Spice restarts"
    ))]
    ColumnsChanged { table: String },
    #[snafu(display(
        "Failed to write to {table}: another client dropped or renamed it after Spice listed it. Nothing was written. The catalog lists the current tables at its next refresh"
    ))]
    NoLongerListed { table: String },
    #[snafu(display(
        "Failed to read the DuckLake metadata connection string: as a {} connection string, it has {reason}. Correct `ducklake_connection_string`. For details, visit: https://spiceai.org/docs/components/data-connectors/ducklake#connection-string-formats",
        match database {
            MetadataDatabase::Postgres => "PostgreSQL",
            MetadataDatabase::Mysql => "MySQL",
        }
    ))]
    UnreadableConnectionString {
        database: MetadataDatabase,
        reason: &'static str,
    },
    #[snafu(display("The DuckLake metadata file '{}' was not found after it was attached", path.display()))]
    MissingMetadataFile { path: PathBuf },
    #[snafu(display(
        "The DuckLake metadata path '{}' can name two files, because it has a `\\` or a `..` after a link. Write the path without them. For details, visit: https://spiceai.org/docs/components/data-connectors/ducklake#connection-string-formats",
        path.display()
    ))]
    AmbiguousPath { path: PathBuf },
    #[snafu(display(
        "Failed to find the directory Spice runs in, which a relative DuckLake metadata path starts from: {source}"
    ))]
    CurrentDirectory { source: std::io::Error },
    #[snafu(display(
        "The DuckLake metadata file '{}' is already open read-only, through a catalog that sets `ducklake_open` and `access: read`. Remove `ducklake_open` from that catalog, or give it write access, and restart Spice. For details, visit: https://spiceai.org/docs/components/catalogs/ducklake",
        path.display()
    ))]
    OpenedReadOnly { path: PathBuf },
    #[snafu(display(
        "The DuckLake metadata file '{}' is already open with a different `ducklake_aws_endpoint` or `ducklake_aws_allow_http`. Set both the same on every dataset and catalog that uses this lake. For details, visit: https://spiceai.org/docs/components/data-connectors/ducklake",
        path.display()
    ))]
    OpenedWithAnotherServer { path: PathBuf },
}

impl DuckLakePool {
    /// Creates a pool of connections to `lake`'s database. Call on a blocking
    /// thread.
    fn new(lake: AttachedLake) -> Result<Arc<Self>, Box<dyn std::error::Error + Send + Sync>> {
        let pool = Arc::new(
            AdbcConnectionPoolBuilder::new(AdbcDatabase::new(lake.database.clone(), DUCKDB_DRIVER))
                .with_join_push_down(JoinPushDown::AllowedFor(lake.join_context))
                .build()?,
        );
        Ok(Arc::new(Self {
            resources: Some((pool, lake.database)),
            catalog_name: lake.catalog_name,
            write_lock: lake.write_lock,
        }))
    }

    /// The name the lake is attached as. It is the name the first connector to
    /// attach the lake asked for, when several share its database.
    #[must_use]
    pub fn catalog_name(&self) -> &str {
        &self.catalog_name
    }

    /// The lock that a write to the lake holds, shared by every connector that
    /// uses the lake's database.
    #[must_use]
    pub fn write_lock(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.write_lock)
    }

    /// Returns the shared pool for read providers.
    ///
    /// # Errors
    /// Returns an error if the connector is closed.
    pub fn adbc_pool(&self) -> Result<Arc<ADBCPool<AdbcDatabase>>, Error> {
        self.resources
            .as_ref()
            .map(|(pool, _)| Arc::clone(pool))
            .ok_or(Error::Closed)
    }

    /// Opens a dedicated connection for a write transaction. Call on a blocking thread.
    /// A failed rollback cannot return this connection to the reader pool.
    ///
    /// # Errors
    /// Returns a connection initialization error.
    pub fn connect(&self) -> Result<ManagedConnection, Box<dyn std::error::Error + Send + Sync>> {
        let (_, database) = self.resources.as_ref().ok_or(Error::Closed)?;
        Ok(database.new_connection()?)
    }
}

impl Drop for DuckLakePool {
    fn drop(&mut self) {
        if let Some(resources) = self.resources.take() {
            crate::adbc_helpers::offload_adbc_drop(resources);
        }
    }
}

/// Opens a pool of connections to a lake. Connectors on one lake whose metadata
/// is a local `DuckDB` file share the database that has it attached; any other
/// lake gets a database of its own. Call on a blocking thread.
///
/// # Errors
/// Returns connection string, driver, version, extension, credential, or
/// attachment errors.
pub fn create_ducklake_pool(
    path: Option<&str>,
    read_only: bool,
    connection_string: &str,
    catalog_name: &str,
    automatic_migration: bool,
    s3: &DuckLakeS3Params,
) -> Result<Arc<DuckLakePool>, Box<dyn std::error::Error + Send + Sync>> {
    let metadata = MetadataConnection::parse(connection_string).map_err(
        |Unreadable { database, reason }| Error::UnreadableConnectionString { database, reason },
    )?;
    let path = path.unwrap_or(":memory:");
    // An in-memory database cannot be opened read-only.
    let read_only = read_only && path != ":memory:";
    let attach = |metadata: &MetadataConnection| {
        attach_lake(
            path,
            read_only,
            connection_string,
            metadata,
            catalog_name,
            automatic_migration,
            s3,
        )
    };
    let Some(file) = local_metadata_file(&metadata.path) else {
        return DuckLakePool::new(attach(&metadata)?);
    };
    let file = resolve_lake_path(&file)?;
    // Held until the lake is attached and recorded, so that connectors loading
    // at the same time cannot each open the file.
    let mut lakes = LOCAL_LAKES.lock();
    let attached = file_id(&file).and_then(|id| lakes.get(&id).cloned());
    let lake = if let Some(lake) = attached {
        if lake.read_only && !read_only {
            return Err(Error::OpenedReadOnly { path: file }.into());
        }
        // Another server can hold other data under the same key, and a
        // connector that requires TLS must not lose it to one that does not.
        if lake.s3_server != s3.server() {
            return Err(Error::OpenedWithAnotherServer { path: file }.into());
        }
        // Credentials may differ, as they do once they are rotated: the ones
        // loaded last apply to every connector on the lake.
        if let Some(sql) = build_ducklake_s3_secret_sql(s3) {
            execute_sql(&mut lake.database.new_connection()?, &sql)?;
        }
        lake
    } else {
        let lake = attach(&MetadataConnection {
            path: file.to_string_lossy().into_owned(),
            ..metadata
        })?;
        let Some(id) = file_id(&file) else {
            return Err(Error::MissingMetadataFile { path: file }.into());
        };
        lakes.insert(id, lake.clone());
        lake
    };
    drop(lakes);
    DuckLakePool::new(lake)
}

/// Opens an installed `DuckDB` database at `path` and attaches the lake.
fn attach_lake(
    path: &str,
    read_only: bool,
    connection_string: &str,
    metadata: &MetadataConnection,
    catalog_name: &str,
    automatic_migration: bool,
    s3: &DuckLakeS3Params,
) -> Result<AttachedLake, Box<dyn std::error::Error + Send + Sync>> {
    let database = load_adbc_database(
        DUCKDB_DRIVER,
        driver_entrypoint(DUCKDB_DRIVER),
        managed_duckdb_options(path, read_only),
    )
    .map_err(|source| match source {
        source @ AdbcInitError::LoadDriver { .. } => Box::new(ManagedDuckDbError::MissingLibrary {
            connector: "ducklake",
            source,
        })
            as Box<dyn std::error::Error + Send + Sync>,
        source => Box::new(source),
    })?;
    check_duckdb_version(&database, "ducklake")?;
    let mut connection = database.new_connection()?;
    install_ducklake_extensions(&mut connection)?;
    if let Some(sql) = build_ducklake_s3_secret_sql(s3) {
        execute_sql(&mut connection, &sql)?;
    }
    if let Some((metadata_database, password)) = &metadata.password {
        install_extensions(&mut connection, &[metadata_database.extension()])?;
        execute_sql(
            &mut connection,
            &build_metadata_secret_sql(*metadata_database, password),
        )?;
    }
    execute_sql(
        &mut connection,
        &build_ducklake_attach_sql(
            &metadata.path,
            catalog_name,
            automatic_migration,
            metadata.password.is_some(),
        ),
    )?;
    Ok(AttachedLake {
        database,
        catalog_name: catalog_name.to_string(),
        // All connections share attachments and secrets in this database. Pools
        // that open the same file and attach the same lake under the same name
        // resolve the same tables, so a join between them runs in either one. The
        // context appears in query plans, so it is a hash, of a connection string
        // without its password.
        join_context: join_context(path, connection_string, catalog_name),
        read_only,
        s3_server: s3.server(),
        write_lock: Arc::new(tokio::sync::Mutex::new(())),
    })
}

/// The join context of a pool over `path` with the lake at
/// `connection_string` attached as `catalog_name`: `ducklake:` and a hash of
/// its [`join_identity`].
fn join_context(path: &str, connection_string: &str, catalog_name: &str) -> String {
    let identity = join_identity(path, connection_string, catalog_name);
    format!(
        "ducklake:{:016x}",
        twox_hash::XxHash64::oneshot(0, &identity)
    )
}

/// What identifies a pool's lake: the file the pool opens, the metadata
/// connection string without its password, and the name the lake is attached
/// as. A password chooses no lake, and the context appears in query plans, so
/// the password is left out. A `PostgreSQL` or `MySQL` string whose password
/// cannot be held apart is replaced by a number no other pool gets, so that
/// pool pushes joins down only between its own tables.
fn join_identity(path: &str, connection_string: &str, catalog_name: &str) -> Vec<u8> {
    static UNREADABLE_POOLS: AtomicU64 = AtomicU64::new(0);
    let mut identity = Vec::new();
    identity.extend_from_slice(path.as_bytes());
    // Separates the parts, so ("ab", "c") and ("a", "bc") differ.
    identity.push(0);
    if let Ok(metadata) = MetadataConnection::parse(connection_string) {
        identity.extend_from_slice(metadata.path.as_bytes());
    } else {
        // No UTF-8 string holds the byte 0xff, so this is no connection
        // string's identity.
        identity.push(0xff);
        let pool = UNREADABLE_POOLS.fetch_add(1, Ordering::Relaxed);
        identity.extend_from_slice(&pool.to_le_bytes());
    }
    identity.push(0);
    identity.extend_from_slice(catalog_name.as_bytes());
    identity.push(0);
    identity
}

/// Executes a statement through an ADBC connection on a blocking thread.
///
/// # Errors
/// Returns the statement or execution error.
pub fn execute_sql(
    connection: &mut ManagedConnection,
    sql: &str,
) -> adbc_core::error::Result<Option<i64>> {
    let mut statement = connection.new_statement()?;
    statement.set_sql_query(sql)?;
    statement.execute_update()
}

pub mod connection;
pub mod provider;
pub mod writer;

/// Reads a single string column through ADBC. Call on a blocking thread.
///
/// # Errors
/// Returns connection, query, or Arrow conversion errors.
pub fn query_strings(
    pool: &Arc<DuckLakePool>,
    sql: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    query_connection_strings(&mut pool.connect()?, sql)
}

fn query_connection_strings(
    connection: &mut ManagedConnection,
    sql: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    use arrow::array::{Array as _, LargeStringArray, StringArray};
    let mut statement = connection.new_statement()?;
    statement.set_sql_query(sql)?;
    let mut names = Vec::new();
    for batch in statement.execute()? {
        let batch = batch?;
        if batch.num_columns() != 1 {
            return Err(Error::Metadata {
                message: "DuckDB returned an invalid metadata result",
            }
            .into());
        }
        let column = batch.column(0);
        for row in 0..batch.num_rows() {
            if column.is_null(row) {
                return Err(Error::Metadata {
                    message: "DuckDB returned a NULL metadata name",
                }
                .into());
            }
            let name = if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
                values.value(row)
            } else if let Some(values) = column.as_any().downcast_ref::<LargeStringArray>() {
                values.value(row)
            } else {
                return Err(Error::Metadata {
                    message: "DuckDB returned a non-string metadata name",
                }
                .into());
            };
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

/// Installs and loads the extensions used by `DuckLake`. Call on a blocking thread.
/// Shares the on-disk install lock with bundled `DuckDB` installations.
///
/// # Errors
/// Returns extension installation or loading errors.
pub fn install_ducklake_extensions(
    connection: &mut ManagedConnection,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    install_extensions(connection, &["ducklake", "httpfs"])
}

fn install_extensions(
    connection: &mut ManagedConnection,
    extensions: &[&str],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    static INSTALL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = INSTALL_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let setting = |connection: &mut ManagedConnection, name: &str| {
        query_connection_strings(connection, &format!("SELECT current_setting('{name}')"))
            .ok()
            .and_then(|values| values.into_iter().next())
            .filter(|value| !value.is_empty())
    };
    let home = setting(connection, "home_directory")
        .map(std::path::PathBuf::from)
        .or_else(util::home_dir::home_dir);
    let directory = match setting(connection, "extension_directory") {
        Some(directory) => match directory.strip_prefix('~') {
            Some(rest) => home.map(|home| {
                let mut expanded = home.into_os_string();
                expanded.push(rest);
                std::path::PathBuf::from(expanded)
            }),
            None => Some(std::path::PathBuf::from(directory)),
        },
        None => home.map(|home| home.join(".duckdb").join("extensions")),
    };
    let _directory_lock = directory.and_then(|directory| {
        let path = directory.join("spice-install.lock");
        std::fs::create_dir_all(&directory)
            .and_then(|()| {
                std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .open(&path)
            })
            .or_else(|_| std::fs::File::open(&path))
            .and_then(|file| file.lock().map(|()| file))
            .ok()
    });
    for extension in extensions {
        execute_sql(connection, &format!("INSTALL {extension}"))?;
        execute_sql(connection, &format!("LOAD {extension}"))?;
    }
    Ok(())
}

/// S3 credential parameters for `DuckLake` connectors.
///
/// When provided, these are used to configure `DuckDB`'s `httpfs` extension for
/// accessing Parquet data files stored on S3-compatible storage. If omitted, `DuckDB`
/// falls back to its built-in `credential_chain` provider (env vars, IAM roles, etc.).
#[derive(Default)]
pub struct DuckLakeS3Params {
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    /// Session token accompanying temporary (STS) credentials. `DuckDB` rejects
    /// temporary `ASIA…` keys without it, because `SigV4` only validates when the
    /// token is sent alongside the key and secret.
    pub session_token: Option<String>,
    pub endpoint: Option<String>,
    pub allow_http: bool,
}

impl DuckLakeS3Params {
    fn server(&self) -> S3Server {
        S3Server {
            endpoint: self.endpoint_host(),
            allow_http: self.allow_http,
        }
    }

    /// The endpoint without its scheme, as `DuckDB` takes it.
    fn endpoint_host(&self) -> Option<String> {
        self.endpoint.as_deref().map(|endpoint| {
            endpoint
                .trim_start_matches("http://")
                .trim_start_matches("https://")
                .to_string()
        })
    }
}

/// Whether a configured session token will be dropped rather than sent to `DuckDB`.
///
/// `SESSION_TOKEN` is only meaningful next to an explicit `KEY_ID`, so a token supplied
/// without `aws_access_key_id` is ignored however the rest of the parameters are set —
/// including the token-only case, which resolves no secret at all.
fn session_token_is_ignored(s3: &DuckLakeS3Params) -> bool {
    s3.session_token.is_some() && s3.access_key_id.is_none()
}

/// Builds the `CREATE SECRET` statement configuring `DuckDB`'s `httpfs` extension for
/// S3 access, or `None` when no explicit S3 parameters are set (`DuckDB` then resolves
/// credentials through its own `credential_chain` provider).
///
/// Values are escaped for single-quoted literals. `SESSION_TOKEN` is emitted whenever a
/// session token is configured, which is what makes temporary (STS) `ASIA…` credentials
/// usable; long-lived `AKIA…` credentials carry no token and are unaffected.
#[must_use]
pub fn build_ducklake_s3_secret_sql(s3: &DuckLakeS3Params) -> Option<String> {
    // Warn before the early return below: a session token on its own is not an explicit
    // credential, so a token-only configuration returns early and would never reach a
    // check placed further down — the very case where the token is most silently dropped.
    if session_token_is_ignored(s3) {
        tracing::warn!(
            "DuckLake: 'aws_session_token' provided without 'aws_access_key_id'. Set all three of 'aws_access_key_id', 'aws_secret_access_key', and 'aws_session_token' to use temporary credentials."
        );
    }

    let has_explicit_creds =
        s3.access_key_id.is_some() || s3.endpoint.is_some() || s3.region.is_some();
    if !has_explicit_creds {
        return None;
    }

    let region = s3.region.as_deref().unwrap_or("us-east-1");
    let use_ssl = !s3.allow_http;

    let mut secret_parts = vec![
        "TYPE s3".to_string(),
        format!("REGION '{}'", region.replace('\'', "''")),
        format!("USE_SSL {use_ssl}"),
    ];

    if let Some(key_id) = &s3.access_key_id {
        secret_parts.push("PROVIDER config".to_string());
        secret_parts.push(format!("KEY_ID '{}'", key_id.replace('\'', "''")));
        if let Some(secret) = &s3.secret_access_key {
            secret_parts.push(format!("SECRET '{}'", secret.replace('\'', "''")));
        } else {
            tracing::warn!(
                "DuckLake: 'aws_access_key_id' provided without 'aws_secret_access_key'. Both must be set for S3 authentication."
            );
        }
        if let Some(session_token) = &s3.session_token {
            secret_parts.push(format!(
                "SESSION_TOKEN '{}'",
                session_token.replace('\'', "''")
            ));
        }
    } else {
        secret_parts.push("PROVIDER credential_chain".to_string());
    }

    if let Some(endpoint) = s3.endpoint_host() {
        secret_parts.push(format!("ENDPOINT '{}'", endpoint.replace('\'', "''")));
        secret_parts.push("URL_STYLE 'path'".to_string());
    }

    Some(format!(
        "CREATE OR REPLACE SECRET __ducklake_s3 ({})",
        secret_parts.join(", ")
    ))
}

/// The `DuckDB` secret that holds the metadata database's password.
const METADATA_SECRET: &str = "__ducklake_metadata";

/// Builds the `CREATE SECRET` statement that gives `DuckDB` the metadata
/// database's password. `DuckDB`'s errors quote the connection string it
/// attaches, so the password cannot be part of it.
fn build_metadata_secret_sql(database: MetadataDatabase, password: &str) -> String {
    format!(
        "CREATE OR REPLACE SECRET {METADATA_SECRET} (TYPE {}, PASSWORD '{}')",
        database.extension(),
        password.replace('\'', "''")
    )
}

/// Builds the `ATTACH` statement used to attach a `DuckLake` catalog in `DuckDB`.
///
/// `metadata_path` is the metadata connection string without its password; when
/// it had one, `has_metadata_secret` has `DuckDB` read it from
/// [`METADATA_SECRET`]. The connection string is escaped for a single-quoted
/// literal and the catalog name for a double-quoted identifier. When
/// `automatic_migration` is `true`, the
/// `AUTOMATIC_MIGRATION` attach option is appended so that `DuckDB` migrates an
/// older `DuckLake` catalog schema in place instead of failing with a
/// `catalog version mismatch ... the extension requires version` error. Migration
/// is disabled by default because it rewrites the catalog's metadata and cannot be
/// undone, so it is gated behind an explicit opt-in.
#[must_use]
pub fn build_ducklake_attach_sql(
    metadata_path: &str,
    catalog_name: &str,
    automatic_migration: bool,
    has_metadata_secret: bool,
) -> String {
    let escaped_metadata_path = metadata_path.replace('\'', "''");
    let escaped_catalog_name = catalog_name.replace('"', "\"\"");
    let mut options = Vec::new();
    if automatic_migration {
        options.push("AUTOMATIC_MIGRATION TRUE".to_string());
    }
    if has_metadata_secret {
        options.push(format!("META_SECRET '{METADATA_SECRET}'"));
    }
    let attach_sql =
        format!("ATTACH 'ducklake:{escaped_metadata_path}' AS \"{escaped_catalog_name}\"");
    if options.is_empty() {
        return attach_sql;
    }
    format!("{attach_sql} ({})", options.join(", "))
}

#[cfg(test)]
mod tests {
    use super::{
        DuckLakeS3Params, Error, MetadataDatabase, build_ducklake_attach_sql,
        build_ducklake_s3_secret_sql, build_metadata_secret_sql, file_id, local_metadata_file,
        resolve_lake_path, session_token_is_ignored,
    };
    use std::path::{Path, PathBuf};

    /// Only a local `DuckDB` file is shared, so another database or a remote
    /// file must not be taken for one, nor a local file for another database.
    #[test]
    fn only_a_local_duckdb_file_is_a_local_metadata_file() {
        for (metadata, file) in [
            ("/lake/m.ducklake", "/lake/m.ducklake"),
            ("m.ducklake", "m.ducklake"),
            ("duckdb:/lake/m.ducklake", "/lake/m.ducklake"),
            ("file:/lake/m.ducklake", "/lake/m.ducklake"),
            ("file:///lake/m.ducklake", "/lake/m.ducklake"),
            ("file://localhost/lake/m.ducklake", "/lake/m.ducklake"),
            ("duckdb:file:///lake/m.ducklake", "/lake/m.ducklake"),
            ("duckdb:sqlite:m", "sqlite:m"),
            ("./sqlite:m", "./sqlite:m"),
            ("/lake/a:b.ducklake", "/lake/a:b.ducklake"),
            ("C:/lake/m.ducklake", "C:/lake/m.ducklake"),
        ] {
            assert_eq!(
                local_metadata_file(metadata),
                Some(PathBuf::from(file)),
                "{metadata}"
            );
        }
        let in_home = util::home_dir::home_dir().map(|home| home.join("lake/m.ducklake"));
        assert!(in_home.is_some());
        for metadata in [
            "~/lake/m.ducklake",
            "~//lake/m.ducklake",
            "~\\lake/m.ducklake",
        ] {
            assert_eq!(local_metadata_file(metadata), in_home, "{metadata}");
        }
        for metadata in [
            "s3://bucket/m.ducklake",
            "https://host/m.ducklake",
            "postgres:dbname=x host=h",
            "mysql:database=x",
            "sqlite:/lake/m.sqlite",
            ":memory:",
            "duckdb::memory:",
            "file:m.ducklake",
            "sqlite:m",
            "duckdb:s3://bucket/m.ducklake",
            "file://server/m.ducklake",
            "file://localhost.example/m.ducklake",
            "file://m.ducklake",
            "duckdb:file://server/m.ducklake",
        ] {
            assert_eq!(local_metadata_file(metadata), None, "{metadata}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_file_has_one_identity_through_every_path_to_it() {
        let dir = tempfile::tempdir().expect("create a temporary directory");
        let file = dir.path().join("m.ducklake");
        std::fs::write(&file, "").expect("write the file");
        let symlink = dir.path().join("symlink");
        std::os::unix::fs::symlink(&file, &symlink).expect("link to the file");
        let hard_link = dir.path().join("hard_link");
        std::fs::hard_link(&file, &hard_link).expect("link to the file");
        let other = dir.path().join("other");
        std::fs::write(&other, "").expect("write the other file");

        let id = |path: &Path| file_id(&resolve_lake_path(path).expect("one file"));
        let lake = id(&file);
        assert!(lake.is_some());
        assert_eq!(id(&symlink), lake);
        assert_eq!(id(&hard_link), lake);
        // `DuckDB` opens the last two, which the system does not find.
        for spelling in [
            "./m.ducklake",
            ".//m.ducklake",
            "missing/../m.ducklake",
            "missing\\..\\m.ducklake",
        ] {
            let path = dir.path().join(spelling);
            assert_eq!(
                resolve_lake_path(&path).expect("one file"),
                file,
                "{spelling}"
            );
            assert_eq!(id(&path), lake, "{spelling}");
        }
        assert_ne!(id(&other), lake);
        assert_eq!(id(Path::new("/nonexistent/m.ducklake")), None);
        assert_eq!(
            resolve_lake_path(Path::new("/../m")).expect("one file"),
            Path::new("/m")
        );
        // A relative path stays a path, whatever its name looks like.
        let current = std::env::current_dir().expect("a current directory");
        for written in ["sqlite:m", "./sqlite:m", "a/../sqlite:m"] {
            assert_eq!(
                resolve_lake_path(Path::new(written)).expect("one file"),
                current.join("sqlite:m")
            );
        }

        // Through a linked directory, `..` names one file to the system and
        // another, or none, in the text. So does a `\` in a file's name.
        let elsewhere = tempfile::tempdir().expect("create a temporary directory");
        let below = elsewhere.path().join("below");
        std::fs::create_dir(&below).expect("create the directory");
        std::fs::write(elsewhere.path().join("m.ducklake"), "").expect("write the file");
        std::fs::write(elsewhere.path().join("n.ducklake"), "").expect("write the file");
        std::os::unix::fs::symlink(&below, dir.path().join("linked")).expect("link to it");
        std::fs::write(dir.path().join("a\\m.ducklake"), "").expect("write the file");
        for ambiguous in [
            "linked/../m.ducklake",
            "linked/../n.ducklake",
            "a\\m.ducklake",
        ] {
            assert!(
                matches!(
                    resolve_lake_path(&dir.path().join(ambiguous)),
                    Err(Error::AmbiguousPath { .. })
                ),
                "{ambiguous}"
            );
        }
    }

    #[test]
    fn the_metadata_password_is_read_from_a_secret() {
        assert_eq!(
            build_metadata_secret_sql(MetadataDatabase::Postgres, r"p'w\d"),
            r"CREATE OR REPLACE SECRET __ducklake_metadata (TYPE postgres, PASSWORD 'p''w\d')"
        );
        assert_eq!(
            build_metadata_secret_sql(MetadataDatabase::Mysql, "pw"),
            "CREATE OR REPLACE SECRET __ducklake_metadata (TYPE mysql, PASSWORD 'pw')"
        );
        assert_eq!(
            build_ducklake_attach_sql("postgres:dbname=x", "ducklake", true, true),
            "ATTACH 'ducklake:postgres:dbname=x' AS \"ducklake\" (AUTOMATIC_MIGRATION TRUE, META_SECRET '__ducklake_metadata')"
        );
    }

    /// Connectors that share a lake share its S3 settings, so any difference
    /// that changes which data is read, or whether it is encrypted, must show.
    #[test]
    fn an_s3_server_is_its_endpoint_and_its_use_of_tls() {
        let server = |endpoint: Option<&str>, allow_http, key: &str| {
            DuckLakeS3Params {
                endpoint: endpoint.map(ToString::to_string),
                allow_http,
                access_key_id: Some(key.to_string()),
                ..DuckLakeS3Params::default()
            }
            .server()
        };
        let first = server(Some("http://minio:9000"), true, "one");
        assert_eq!(server(Some("minio:9000"), true, "rotated"), first);
        assert_ne!(server(Some("http://minio:9000"), false, "one"), first);
        assert_ne!(server(Some("http://other:9000"), true, "one"), first);
        assert_ne!(server(None, true, "one"), first);
    }

    #[test]
    fn s3_secret_sql_is_none_without_explicit_parameters() {
        assert_eq!(
            build_ducklake_s3_secret_sql(&DuckLakeS3Params::default()),
            None
        );
    }

    #[test]
    fn a_session_token_without_a_key_id_is_reported_ignored() {
        // A token on its own resolves no secret at all, so this is the configuration
        // whose token is dropped most quietly — it must still be flagged.
        assert!(session_token_is_ignored(&DuckLakeS3Params {
            session_token: Some("FwoSessionToken".to_string()),
            ..DuckLakeS3Params::default()
        }));

        // …as must a token alongside other explicit parameters but still no key id.
        assert!(session_token_is_ignored(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            session_token: Some("FwoSessionToken".to_string()),
            ..DuckLakeS3Params::default()
        }));
    }

    #[test]
    fn a_usable_or_absent_session_token_is_not_reported_ignored() {
        // Sent as SESSION_TOKEN next to the key id.
        assert!(!session_token_is_ignored(&DuckLakeS3Params {
            access_key_id: Some("ASIAEXAMPLE".to_string()),
            secret_access_key: Some("secret".to_string()),
            session_token: Some("FwoSessionToken".to_string()),
            ..DuckLakeS3Params::default()
        }));

        // Nothing to ignore when no token was configured.
        assert!(!session_token_is_ignored(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            ..DuckLakeS3Params::default()
        }));
    }

    #[test]
    fn a_session_token_alone_still_resolves_no_secret() {
        // Warning aside, a token is not an explicit credential: DuckDB keeps using its
        // own credential_chain rather than gaining a half-populated secret.
        assert_eq!(
            build_ducklake_s3_secret_sql(&DuckLakeS3Params {
                session_token: Some("FwoSessionToken".to_string()),
                ..DuckLakeS3Params::default()
            }),
            None
        );
    }

    #[test]
    fn s3_secret_sql_includes_session_token_for_temporary_credentials() {
        let sql = build_ducklake_s3_secret_sql(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            access_key_id: Some("ASIAEXAMPLE".to_string()),
            secret_access_key: Some("secret".to_string()),
            session_token: Some("FwoSessionToken".to_string()),
            endpoint: None,
            allow_http: false,
        })
        .expect("explicit credentials should produce a secret");

        assert_eq!(
            sql,
            "CREATE OR REPLACE SECRET __ducklake_s3 (TYPE s3, REGION 'us-east-1', USE_SSL true, PROVIDER config, KEY_ID 'ASIAEXAMPLE', SECRET 'secret', SESSION_TOKEN 'FwoSessionToken')"
        );
    }

    #[test]
    fn s3_secret_sql_omits_session_token_when_unset() {
        let sql = build_ducklake_s3_secret_sql(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            access_key_id: Some("AKIAEXAMPLE".to_string()),
            secret_access_key: Some("secret".to_string()),
            session_token: None,
            endpoint: None,
            allow_http: false,
        })
        .expect("explicit credentials should produce a secret");

        assert!(
            !sql.contains("SESSION_TOKEN"),
            "long-lived credentials must not carry a session token: {sql}"
        );
    }

    #[test]
    fn s3_secret_sql_escapes_session_token() {
        let sql = build_ducklake_s3_secret_sql(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            access_key_id: Some("ASIAEXAMPLE".to_string()),
            secret_access_key: Some("secret".to_string()),
            session_token: Some("tok'en".to_string()),
            endpoint: None,
            allow_http: false,
        })
        .expect("explicit credentials should produce a secret");

        assert!(
            sql.contains("SESSION_TOKEN 'tok''en'"),
            "session token must be escaped for a single-quoted literal: {sql}"
        );
    }

    #[test]
    fn s3_secret_sql_falls_back_to_credential_chain_without_a_key() {
        let sql = build_ducklake_s3_secret_sql(&DuckLakeS3Params {
            region: Some("us-east-1".to_string()),
            session_token: Some("FwoSessionToken".to_string()),
            ..DuckLakeS3Params::default()
        })
        .expect("an explicit region should produce a secret");

        assert!(
            sql.contains("PROVIDER credential_chain") && !sql.contains("SESSION_TOKEN"),
            "a session token without a key id must not be sent: {sql}"
        );
    }

    #[test]
    fn attach_sql_without_migration_is_unchanged() {
        assert_eq!(
            build_ducklake_attach_sql("metadata.ducklake", "ducklake", false, false),
            "ATTACH 'ducklake:metadata.ducklake' AS \"ducklake\""
        );
    }

    #[test]
    fn attach_sql_with_migration_appends_option() {
        assert_eq!(
            build_ducklake_attach_sql("metadata.ducklake", "ducklake", true, false),
            "ATTACH 'ducklake:metadata.ducklake' AS \"ducklake\" (AUTOMATIC_MIGRATION TRUE)"
        );
    }

    #[test]
    fn attach_sql_escapes_connection_string_and_catalog_name() {
        assert_eq!(
            build_ducklake_attach_sql("s3://b/o'brien.ducklake", "my\"lake", true, false),
            "ATTACH 'ducklake:s3://b/o''brien.ducklake' AS \"my\"\"lake\" (AUTOMATIC_MIGRATION TRUE)"
        );
    }

    fn hashed(path: &str, connection_string: &str, catalog_name: &str) -> Vec<u8> {
        super::join_identity(path, connection_string, catalog_name)
    }

    fn holds(bytes: &[u8], text: &str) -> bool {
        bytes
            .windows(text.len())
            .any(|window| window == text.as_bytes())
    }

    /// Pools whose metadata connection strings differ only in the password
    /// attach the same lake, so they share a join context, and the password
    /// never reaches the hasher: not as written, and not decoded.
    #[test]
    fn the_join_context_leaves_the_password_out() {
        for (a, b, secrets) in [
            (
                "postgres:dbname=lake host=127.0.0.1 port=5432 user=spice password=correct-horse-1",
                "postgres:dbname=lake host=127.0.0.1 port=5432 user=spice password=battery-staple-2",
                &["correct-horse-1", "battery-staple-2"][..],
            ),
            (
                r"postgres:password = 'it\'s-secret one' dbname=lake user=spice",
                r"postgres:password = 'it\'s-secret two' dbname=lake user=spice",
                &[r"it\'s-secret", "it's-secret"][..],
            ),
            (
                "postgres:postgresql://spice:p%40ss-one@127.0.0.1:5432/lake",
                "postgres:postgresql://spice:p%40ss-two@127.0.0.1:5432/lake",
                &["p%40ss-", "p@ss-"][..],
            ),
            (
                "postgresql://spice@127.0.0.1:5432/lake?password=query-one&sslmode=disable",
                "postgresql://spice@127.0.0.1:5432/lake?password=query-two&sslmode=disable",
                &["query-one", "query-two"][..],
            ),
            (
                r#"mysql:host=127.0.0.1 user=spice passwd="my secret one" database=lake"#,
                r#"mysql:host=127.0.0.1 user=spice passwd="my secret two" database=lake"#,
                &["my secret"][..],
            ),
            (
                "mysql:password=mysql-one host=127.0.0.1 database=lake",
                "mysql:password=mysql-two host=127.0.0.1 database=lake",
                &["mysql-one", "mysql-two"][..],
            ),
            (
                r#"mysql:"password"=quoted-one host=127.0.0.1 database=lake"#,
                r#"mysql:"PASSWD"=quoted-two host=127.0.0.1 database=lake"#,
                &["quoted-one", "quoted-two"][..],
            ),
            (
                "postgres:postgresql://spice:a?password=uri-one@127.0.0.1:5432/lake",
                "postgres:postgresql://spice:b?password=uri-two@127.0.0.1:5432/lake",
                &["uri-one", "uri-two", "a?password", "b?password"][..],
            ),
            // A password emptied by a later pair is still a secret.
            (
                "postgres:dbname=lake user=spice password=overridden-one password=",
                "postgres:dbname=lake user=spice",
                &["overridden-one"][..],
            ),
        ] {
            assert_eq!(
                super::join_context(":memory:", a, "lake"),
                super::join_context(":memory:", b, "lake"),
                "{a}"
            );
            for s in [a, b] {
                let bytes = hashed(":memory:", s, "lake");
                for secret in secrets {
                    assert!(!holds(&bytes, secret), "{secret} reached the hasher: {s}");
                }
            }
        }
    }

    /// A connection string without a password reaches the hasher as written,
    /// so its join context is the one it always had.
    #[test]
    fn a_connection_string_without_a_password_keeps_its_join_context() {
        for s in [
            "metadata.ducklake",
            "s3://bucket/lake/metadata.ducklake",
            "sqlite:metadata.sqlite",
            "postgres:dbname=lake host=127.0.0.1 port=5432 user=spice",
            "postgres:postgresql://spice@127.0.0.1:5432/lake",
            "mysql:host=127.0.0.1 database=lake",
        ] {
            assert_eq!(
                hashed("lake.db", s, "lake"),
                format!("lake.db\0{s}\0lake\0").into_bytes(),
                "{s}"
            );
        }
        // Computed from the same bytes by an XxHash64 written apart from this
        // crate, which also reproduces the contexts a trunk build printed.
        assert_eq!(
            super::join_context(":memory:", "metadata.ducklake", "ducklake"),
            "ducklake:35e31303b41f39cb"
        );
        assert_eq!(
            super::join_context(
                "lake.db",
                "postgres:dbname=lake host=127.0.0.1 port=5432 user=spice",
                "lake"
            ),
            "ducklake:faf513d2ca296302"
        );
    }

    /// Everything but the password still tells lakes apart: a join between
    /// pools over different lakes, or attached under different names, is
    /// never pushed down to one of them.
    #[test]
    fn pools_over_different_lakes_keep_different_join_contexts() {
        let base = "postgres:dbname=lake host=h1 port=5432 user=spice password=p";
        let context = super::join_context(":memory:", base, "lake");
        for (path, connection_string, catalog_name) in [
            ("lake.db", base, "lake"),
            (":memory:", base, "other"),
            (
                ":memory:",
                "postgres:dbname=other host=h1 port=5432 user=spice password=p",
                "lake",
            ),
            (
                ":memory:",
                "postgres:dbname=lake host=h2 port=5432 user=spice password=p",
                "lake",
            ),
            (
                ":memory:",
                "postgres:dbname=lake host=h1 port=5433 user=spice password=p",
                "lake",
            ),
            (
                ":memory:",
                "postgres:dbname=lake host=h1 port=5432 user=other password=p",
                "lake",
            ),
            (
                ":memory:",
                "mysql:dbname=lake host=h1 port=5432 user=spice password=p",
                "lake",
            ),
        ] {
            assert_ne!(
                super::join_context(path, connection_string, catalog_name),
                context,
                "{path} {connection_string} {catalog_name}"
            );
        }
        // libpq reads both passwords as `a?password=X` and reaches database
        // `db1` on one host and `db2` on another.
        assert_ne!(
            super::join_context(
                ":memory:",
                "postgres:postgresql://u:a?password=X@127.0.0.1:5432/db1",
                "lake"
            ),
            super::join_context(
                ":memory:",
                "postgres:postgresql://u:a?password=X@localhost:5432/db2",
                "lake"
            ),
        );
    }

    /// A string whose password cannot be held apart never reaches the hasher;
    /// a number of the pool's own does, so each such pool has its own join
    /// context and pushes joins down only between its own tables.
    #[test]
    fn an_unreadable_connection_string_gets_a_join_context_of_its_own() {
        let s = "postgres:dbname=lake user=spice password='unterminated-secret";
        let bytes = hashed(":memory:", s, "lake");
        // The path, the marker, 8 bytes of the pool's number, and the name.
        assert_eq!(bytes.len(), 24);
        assert_eq!(
            [&bytes[..10], &bytes[18..]].concat(),
            b":memory:\0\xff\0lake\0"
        );
        assert_ne!(
            super::join_context(":memory:", s, "lake"),
            super::join_context(":memory:", s, "lake")
        );
    }
}
