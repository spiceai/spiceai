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

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bb8::{Pool, PooledConnection};
use bytes::Bytes;
use futures::FutureExt;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::{
    Attributes, CopyOptions, ListResult, MultipartUpload, PutMultipartOptions, PutPayload,
};
use object_store::{
    GetOptions, GetResult, GetResultPayload, ObjectMeta, ObjectStore, PutOptions, PutResult,
    path::Path,
};
use suppaftp::tokio::AsyncFtpStream;
use suppaftp::types::FileType;
use suppaftp::{FtpError, Status};
use tokio::io::AsyncReadExt;
use tokio::sync::OnceCell;

use super::common::{
    ChunkSender, DirEntry, STREAM_CHUNK_BYTES, build_byte_range, build_full_path,
    build_object_meta, chunk_channel, chunk_stream, generic_error, list_recursive,
    process_directory_entries_shallow, resolve_range, should_skip_entry,
};

const STORE_NAME: &str = "FTP";
/// Default connection pool size.
const DEFAULT_POOL_SIZE: u32 = 4;
/// Wall-clock bound for one connection attempt — name resolution, TCP connect, greeting
/// and login together — when `client_timeout` is not configured.
///
/// `bb8` consults its own `connection_timeout` (30s by default) only *after*
/// `ManageConnection::connect` returns, so an attempt that never returns is never
/// abandoned: its pending pool slot stays taken, which suppresses later `Pool::get`
/// calls even once the server recovers. 20s leaves the attempt failing inside the
/// window the pool is already willing to wait.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Apply a connection deadline to `attempt`, reporting expiry against `addr`.
async fn with_connect_deadline<T>(
    addr: &str,
    bound: Duration,
    attempt: impl Future<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    match tokio::time::timeout(bound, attempt).await {
        Ok(result) => result,
        Err(_) => Err(generic_error(
            STORE_NAME,
            format!("connecting to {addr} timed out after {bound:?}"),
        )),
    }
}

/// Open a session to `host:port`, log in and select binary transfers, under a single deadline.
///
/// A session starts in ASCII (RFC 959), where servers such as `ProFTPD` and `pyftpdlib` refuse
/// `SIZE`: the size of a file depends on the transfer type (RFC 3659, section 4).
///
/// The deadline covers the whole sequence rather than each stage, so a peer that
/// accepts TCP and then stalls cannot spend the budget once on the greeting and again
/// on the login.
///
/// The address is passed to `AsyncFtpStream::connect` as text so that it resolves the
/// name itself. Handing a pre-parsed `SocketAddr` to `connect_timeout` instead cannot
/// work for a named host: `"host:port".parse::<SocketAddr>()` accepts only a literal
/// IP, so configuring `client_timeout` failed the connection rather than bounding it.
///
/// Resolving inside `attempt` is also what puts the lookup under the deadline, which the
/// SFTP store has to arrange for itself because its resolver is the blocking one.
async fn connect_and_login(
    host: &str,
    port: &str,
    user: &str,
    password: &str,
    timeout: Option<Duration>,
) -> object_store::Result<AsyncFtpStream> {
    let addr = format!("{host}:{port}");
    let bound = timeout.unwrap_or(DEFAULT_CONNECT_TIMEOUT);
    let connect_addr = addr.clone();

    let attempt = async move {
        let mut client = AsyncFtpStream::connect(connect_addr)
            .await
            .map_err(|e| generic_error(STORE_NAME, e))?;

        client
            .login(user, password)
            .await
            .map_err(|e| generic_error(STORE_NAME, e))?;

        // A server reports a file's `SIZE` for the transfer type in effect, and may refuse
        // it outside binary type. The size is read on pooled connections that never
        // download, so every connection is binary from here on: the size is then the
        // number of bytes a download delivers.
        client
            .transfer_type(FileType::Binary)
            .await
            .map_err(|e| generic_error(STORE_NAME, e))?;

        Ok::<_, object_store::Error>(client)
    };

    with_connect_deadline(&addr, bound, attempt).await
}

/// Connection manager for bb8 connection pool.
#[derive(Clone)]
struct FTPConnectionManager {
    user: String,
    password: String,
    host: String,
    port: String,
    timeout: Option<Duration>,
}

impl std::fmt::Debug for FTPConnectionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FTPConnectionManager")
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl bb8::ManageConnection for FTPConnectionManager {
    type Connection = AsyncFtpStream;
    type Error = object_store::Error;

    fn connect(&self) -> impl Future<Output = Result<Self::Connection, Self::Error>> + Send {
        let user = self.user.clone();
        let password = self.password.clone();
        let host = self.host.clone();
        let port = self.port.clone();
        let timeout = self.timeout;

        Box::pin(async move { connect_and_login(&host, &port, &user, &password, timeout).await })
    }

    fn is_valid(
        &self,
        conn: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let noop_future = conn.noop();
        Box::pin(async move { noop_future.await.map_err(|e| generic_error(STORE_NAME, e)) })
    }

    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        // Use the underlying TCP stream as a simple, non-blocking health heuristic.
        // If we cannot obtain the peer address, treat the connection as broken so
        // that the pool can proactively discard it. The control socket sits behind
        // an async lock that is uncontended here (the pool holds the only
        // reference); if it cannot be taken without waiting, discard the
        // connection rather than block.
        conn.get_ref()
            .now_or_never()
            .is_none_or(|socket| socket.peer_addr().is_err())
    }
}

#[derive(Clone)]
struct FTPClientConfig {
    user: String,
    password: String,
    host: String,
    port: String,
    timeout: Option<Duration>,
}

impl std::fmt::Debug for FTPClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FTPClientConfig")
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl FTPClientConfig {
    fn new(
        user: String,
        password: String,
        host: String,
        port: String,
        timeout: Option<Duration>,
    ) -> Self {
        Self {
            user,
            password,
            host,
            port,
            timeout,
        }
    }

    fn create_pool_manager(&self) -> FTPConnectionManager {
        FTPConnectionManager {
            user: self.user.clone(),
            password: self.password.clone(),
            host: self.host.clone(),
            port: self.port.clone(),
            timeout: self.timeout,
        }
    }

    /// Create a fresh non-pooled connection for operations that modify connection state.
    async fn get_fresh_client(&self) -> object_store::Result<AsyncFtpStream> {
        connect_and_login(
            &self.host,
            &self.port,
            &self.user,
            &self.password,
            self.timeout,
        )
        .await
    }
}

/// Inner state holding the lazily-initialized connection pool.
struct FTPInner {
    config: Arc<FTPClientConfig>,
    pool: OnceCell<Pool<FTPConnectionManager>>,
}

impl FTPInner {
    fn new(config: Arc<FTPClientConfig>) -> Self {
        Self {
            config,
            pool: OnceCell::new(),
        }
    }

    async fn get_pool(&self) -> object_store::Result<&Pool<FTPConnectionManager>> {
        self.pool
            .get_or_try_init(|| async {
                let manager = self.config.create_pool_manager();
                Pool::builder()
                    .max_size(DEFAULT_POOL_SIZE)
                    .build(manager)
                    .await
                    .map_err(|e| generic_error(STORE_NAME, e))
            })
            .await
    }

    async fn get_connection(
        &self,
    ) -> object_store::Result<PooledConnection<'_, FTPConnectionManager>> {
        let pool = self.get_pool().await?;
        pool.get().await.map_err(|e| generic_error(STORE_NAME, e))
    }
}

impl std::fmt::Debug for FTPInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FTPInner")
            .field("config", &self.config)
            .field("pool_initialized", &self.pool.initialized())
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct FTPObjectStore {
    inner: Arc<FTPInner>,
}

impl std::fmt::Display for FTPObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FTP")
    }
}

impl FTPObjectStore {
    /// Create a new FTP object store with lazy connection pooling.
    /// The connection pool is initialized on first use.
    #[must_use]
    pub fn new(
        user: String,
        password: String,
        host: String,
        port: String,
        timeout: Option<Duration>,
    ) -> Self {
        let config = Arc::new(FTPClientConfig::new(user, password, host, port, timeout));
        Self {
            inner: Arc::new(FTPInner::new(config)),
        }
    }

    /// The names `NLST` gives for a directory. Fails for a file.
    async fn directory_names(
        conn: &mut AsyncFtpStream,
        dir_path: &str,
    ) -> object_store::Result<Vec<String>> {
        let path = (!dir_path.is_empty()).then_some(dir_path);
        let list = conn.nlst(path).await.map_err(|error| match &error {
            FtpError::UnexpectedResponse(response)
                if response.status == Status::FileUnavailable =>
            {
                object_store::Error::NotFound {
                    path: dir_path.to_string(),
                    source: error.into(),
                }
            }
            _ => listing_error(dir_path, &error),
        })?;

        // Asked for a file, `NLST` answers with that file's path or name. A directory whose only
        // entry has its name can give the same answer, but that entry can be listed in turn.
        let name = dir_path.rsplit('/').next().unwrap_or(dir_path);
        let child = build_full_path(dir_path, name);
        if let [only] = list.as_slice()
            && !dir_path.is_empty()
            && (only == dir_path || only == name)
            && !matches!(conn.nlst(Some(&child)).await, Ok(entry) if !entry.is_empty())
        {
            return Err(generic_error(
                STORE_NAME,
                format!("the server did not give the size of '/{dir_path}'"),
            ));
        }

        Ok(list)
    }

    /// List a single directory and return its entries.
    ///
    /// `NLST` answers with names only, with or without the directory in front of each. `SIZE`
    /// tells files from the rest: a server refuses it with 550 for anything that is not a
    /// regular file. Such an entry is returned as a directory, and listing it in turn fails
    /// when it is not one.
    async fn list_directory(
        conn: &mut AsyncFtpStream,
        dir_path: &str,
    ) -> object_store::Result<Vec<DirEntry>> {
        let list = Self::directory_names(conn, dir_path).await?;
        let mut entries = Vec::with_capacity(list.len());

        for item in list {
            let name = item.rsplit('/').next().unwrap_or(&item);
            if name.is_empty() || should_skip_entry(name) {
                continue;
            }
            let full_path = build_full_path(dir_path, name);

            let size = match conn.size(&full_path).await {
                Ok(size) => size,
                Err(FtpError::UnexpectedResponse(response))
                    if response.status == Status::FileUnavailable =>
                {
                    entries.push(DirEntry::directory(name.to_string()));
                    continue;
                }
                Err(e) => return Err(listing_error(&full_path, &e)),
            };
            let last_modified = conn
                .mdtm(&full_path)
                .await
                .map_err(|e| listing_error(&full_path, &e))?;

            entries.push(DirEntry::file(
                name.to_string(),
                u64::try_from(size).unwrap_or(0),
                last_modified.and_utc(),
            ));
        }

        Ok(entries)
    }

    /// List a single directory level (for `list_with_delimiter`).
    async fn list_directory_shallow(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        let mut conn = self.inner.get_connection().await?;
        let prefix_str = prefix.map_or(String::new(), Path::to_string);

        let entries = Self::list_directory(&mut conn, &prefix_str).await?;
        for entry in entries.iter().filter(|entry| entry.is_dir) {
            Self::directory_names(&mut conn, &build_full_path(&prefix_str, &entry.name)).await?;
        }
        Ok(process_directory_entries_shallow(&prefix_str, entries))
    }
}

fn listing_error(path: &str, error: &FtpError) -> object_store::Error {
    generic_error(STORE_NAME, format!("listing '/{path}' failed: {error}"))
}

/// How a download that [`copy_download`] copied to its consumer ended.
enum Download {
    /// The server closed the data connection: the file was read to its end.
    Ended,
    /// The download should be aborted: the range is complete, the file turned out longer
    /// than the size it reported, or the consumer dropped the stream.
    Stopped,
    /// Reading the data connection failed.
    Failed(object_store::Error),
}

/// Copy up to `read_size` bytes of `download` to `sender`, a read at a time.
///
/// Each read is sent before the next is made, so the copy waits while the consumer is behind
/// and holds one read buffer, however large the file. With `read_to_eof`, the download is read
/// on to its end once `read_size` bytes have arrived, so that the server's completion reply can
/// be read; bytes past `read_size` (the file grew after its size was read) are not sent, and
/// stop the copy.
async fn copy_download<R>(
    download: &mut R,
    read_size: u64,
    read_to_eof: bool,
    sender: &ChunkSender,
) -> Download
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buffer = vec![0_u8; STREAM_CHUNK_BYTES];
    let mut remaining = read_size;
    loop {
        if remaining == 0 && !read_to_eof {
            return Download::Stopped;
        }

        let read = tokio::select! {
            biased;
            () = sender.closed() => return Download::Stopped,
            read = download.read(&mut buffer) => read,
        };
        let n = match read {
            Ok(0) => return Download::Ended,
            Ok(n) => n,
            Err(error) => return Download::Failed(generic_error(STORE_NAME, error)),
        };

        let take = usize::try_from(remaining).map_or(n, |remaining| remaining.min(n));
        if take > 0 {
            if sender
                .send(Ok(Bytes::copy_from_slice(&buffer[..take])))
                .await
                .is_err()
            {
                return Download::Stopped;
            }
            remaining = remaining.saturating_sub(u64::try_from(take).unwrap_or(u64::MAX));
        }
        if take < n {
            return Download::Stopped;
        }
    }
}

/// Stream `read_size` bytes starting at `start` from `location` on a single-use connection.
///
/// The download is copied to the returned stream as it arrives, through a channel that holds
/// a few chunks, so it never holds the file in memory and stops when the consumer drops the
/// stream. A `RETR` the server refuses fails this call.
///
/// `read_to_eof` is set when the range ends at the file size. Such a download is read
/// to end of file and finished: the server's completion reply is read, and a reply
/// other than success fails the stream, because the bytes received may be truncated.
/// A range that ends before the file does is aborted with `ABOR` once `read_size` bytes
/// have arrived; those bytes already hold the whole range, so a failed abort is only
/// logged. So is a download that turns out longer than `read_size` (the file grew after
/// its size was read): it is cut at `read_size`, the size the object reports, and one the
/// consumer drops. A download that ends short of `read_size` fails the stream.
/// Both replies are awaited for at most `reply_timeout`, so an unresponsive server
/// cannot hold the read.
async fn stream_ftp_data(
    mut client: AsyncFtpStream,
    location: &Path,
    start: u64,
    read_size: u64,
    read_to_eof: bool,
    reply_timeout: Duration,
) -> object_store::Result<BoxStream<'static, object_store::Result<Bytes>>> {
    let remote = location.to_string();
    let offset = usize::try_from(start).map_err(|e| generic_error(STORE_NAME, e))?;

    client
        .resume_transfer(offset)
        .await
        .map_err(|e| generic_error(STORE_NAME, e))?;

    let mut download = client
        .retr_as_stream(&remote)
        .await
        .map_err(|e| generic_error(STORE_NAME, e))?;

    let (sender, receiver) = chunk_channel();
    tokio::spawn(async move {
        match copy_download(&mut download, read_size, read_to_eof, &sender).await {
            Download::Ended => {
                let error = match tokio::time::timeout(reply_timeout, download.finish()).await {
                    Ok(Ok(())) => return,
                    Ok(Err(e)) => generic_error(STORE_NAME, e),
                    Err(_) => generic_error(
                        STORE_NAME,
                        format!(
                            "reading '{remote}': the server did not confirm the download within {reply_timeout:?}"
                        ),
                    ),
                };
                let _ = sender.send(Err(error)).await;
            }
            Download::Failed(error) => {
                let _ = sender.send(Err(error)).await;
            }
            Download::Stopped => {
                // Keep the response open until the transfer has been released.
                match tokio::time::timeout(reply_timeout, client.abort(download)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        tracing::debug!(
                            "FTP: aborting the rest of the download of '{remote}' failed: {e}"
                        );
                    }
                    Err(_) => {
                        tracing::debug!(
                            "FTP: the server did not acknowledge aborting the download of '{remote}' within {reply_timeout:?}"
                        );
                    }
                }
            }
        }
    });

    Ok(chunk_stream(STORE_NAME, location, receiver, read_size))
}

#[async_trait]
impl ObjectStore for FTPObjectStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(object_store::Error::NotSupported {
            source: "FTP put_opts not implemented".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotSupported {
            source: "FTP put_multipart_opts not implemented".into(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // Use fresh client for data transfer (state-modifying operation)
        let client = self.inner.config.get_fresh_client().await?;

        let location_string = location.to_string();

        // Get metadata using pooled connection
        let mut meta_client = self.inner.get_connection().await?;

        let size: u64 = u64::try_from(meta_client.size(&location_string).await.map_err(|e| {
            object_store::Error::NotFound {
                path: location_string.clone(),
                source: e.into(),
            }
        })?)
        .unwrap_or(0);

        let last_modified = meta_client
            .mdtm(&location_string)
            .await
            .map_err(|e| object_store::Error::NotFound {
                path: location_string.clone(),
                source: e.into(),
            })?
            .and_utc();

        let object_meta = build_object_meta(location.clone(), size, last_modified);

        if options.head {
            let stream = futures::stream::empty();
            return Ok(GetResult {
                meta: object_meta,
                payload: GetResultPayload::Stream(Box::pin(stream)),
                range: 0..0,
                attributes: Attributes::default(),
                extensions: object_store::Extensions::default(),
            });
        }

        let (start, end, data_to_read) = resolve_range(options.range.as_ref(), size);

        let stream = stream_ftp_data(
            client,
            location,
            start,
            data_to_read,
            end == size,
            self.inner.config.timeout.unwrap_or(DEFAULT_CONNECT_TIMEOUT),
        )
        .await?;

        Ok(GetResult {
            meta: object_meta,
            payload: GetResultPayload::Stream(stream),
            range: build_byte_range(start, end),
            attributes: Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }

    fn delete_stream(
        &self,
        _locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        futures::stream::once(async {
            Err(object_store::Error::NotSupported {
                source: "FTP delete_stream not implemented".into(),
            })
        })
        .boxed()
    }

    fn list(
        &self,
        location: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let config = Arc::clone(&self.inner.config);
        let root = location.map_or_else(String::new, Path::to_string);
        let requested_root = root.clone();

        list_recursive(root, move |directory| {
            let config = Arc::clone(&config);
            let at_root = directory == requested_root;
            async move {
                // FTP is a stateful protocol where commands like NLST, SIZE, and MDTM modify
                // connection state, so each directory is listed on a fresh connection.
                let mut client = config.get_fresh_client().await?;
                match Self::list_directory(&mut client, &directory).await {
                    Err(object_store::Error::NotFound { path, .. })
                        if at_root && path == directory =>
                    {
                        Ok(Vec::new())
                    }
                    result => result,
                }
            }
        })
    }

    fn list_with_offset(
        &self,
        _prefix: Option<&Path>,
        _offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures::stream::once(async {
            Err(object_store::Error::NotSupported {
                source: "FTP list_with_offset not implemented".into(),
            })
        })
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.list_directory_shallow(prefix).await
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(object_store::Error::NotSupported {
            source: "FTP copy_opts not implemented".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use futures::TryStreamExt;

    #[test]
    fn test_ftp_object_store_display() {
        let store = FTPObjectStore::new(
            "anonymous".to_string(),
            "anonymous@example.com".to_string(),
            "ftp.example.com".to_string(),
            "21".to_string(),
            None,
        );
        assert_eq!(format!("{store}"), "FTP");
    }

    #[test]
    fn test_ftp_client_config_clone() {
        let config = FTPClientConfig {
            user: "user".to_string(),
            password: "pass".to_string(),
            host: "localhost".to_string(),
            port: "21".to_string(),
            timeout: Some(Duration::from_secs(30)),
        };
        let cloned = config;
        assert_eq!(cloned.host, "localhost");
        assert_eq!(cloned.port, "21");
    }

    #[tokio::test]
    async fn connect_deadline_expires_and_names_the_address() {
        // Stands in for a peer that accepts TCP and then never answers: the attempt
        // never resolves, so only the deadline can end it.
        let stalled = std::future::pending::<object_store::Result<()>>();

        let err = with_connect_deadline("ftp.example.com:21", Duration::from_millis(50), stalled)
            .await
            .expect_err("a connection attempt that never completes must not be waited on forever");

        let message = err.to_string();
        assert!(
            message.contains("ftp.example.com:21"),
            "the error should name the address that stalled, got: {message}"
        );
    }

    #[tokio::test]
    async fn connect_deadline_passes_a_completed_attempt_through() {
        let value = with_connect_deadline("ftp.example.com:21", Duration::from_secs(30), async {
            Ok(7u8)
        })
        .await
        .expect("an attempt that completes inside the bound should be returned as-is");

        assert_eq!(value, 7);
    }

    #[test]
    fn test_dir_entry_file_creation() {
        let ts = Utc::now();
        let entry = DirEntry::file("data.csv".to_string(), 2048, ts);
        assert!(!entry.is_dir);
        assert_eq!(entry.size, 2048);
    }

    #[test]
    fn test_dir_entry_directory_creation() {
        let entry = DirEntry::directory("subdir".to_string());
        assert!(entry.is_dir);
        assert_eq!(entry.size, 0);
    }

    /// One scripted FTP session on loopback, to drive `stream_ftp_data` over real sockets.
    ///
    /// `RETR` sends `payload` from the `REST` offset, closes the data connection, then
    /// replies `completion` on the control connection. The handle yields every command
    /// the client sent, once the client disconnects.
    async fn scripted_ftp_session(
        payload: Vec<u8>,
        completion: &'static str,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let control = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the control listener");
        let port = control
            .local_addr()
            .expect("control listener address")
            .port()
            .to_string();
        let server = tokio::spawn(async move {
            let (socket, _) = control
                .accept()
                .await
                .expect("accept the control connection");
            let (read, mut write) = socket.into_split();
            let mut lines = BufReader::new(read).lines();
            let mut commands = Vec::new();
            let mut offset = 0_usize;
            let mut binary = false;
            let mut data_listener: Option<TcpListener> = None;
            write
                .write_all(b"220 ready\r\n")
                .await
                .expect("send the greeting");
            while let Ok(Some(line)) = lines.next_line().await {
                let verb = line
                    .split(' ')
                    .next()
                    .unwrap_or_default()
                    .to_ascii_uppercase();
                commands.push(verb.clone());
                let reply = match verb.as_str() {
                    "USER" => "331 password required".to_string(),
                    "PASS" => "230 logged in".to_string(),
                    "TYPE" => {
                        binary = line[5..].trim().eq_ignore_ascii_case("I");
                        "200 type set".to_string()
                    }
                    // As servers do that count a file's bytes for the transfer type in
                    // effect: the size is given only in binary type.
                    "SIZE" if binary => format!("213 {}", payload.len()),
                    "SIZE" => "550 SIZE not allowed in ASCII mode".to_string(),
                    "REST" => {
                        offset = line[5..].trim().parse().expect("REST offset");
                        "350 restarting".to_string()
                    }
                    "PASV" => {
                        let listener = TcpListener::bind("127.0.0.1:0")
                            .await
                            .expect("bind the data listener");
                        let port = listener.local_addr().expect("data listener address").port();
                        data_listener = Some(listener);
                        format!(
                            "227 Entering Passive Mode (127,0,0,1,{},{})",
                            port >> 8,
                            port & 0xff
                        )
                    }
                    "RETR" => {
                        write.write_all(b"150 sending\r\n").await.expect("send 150");
                        let listener = data_listener.take().expect("PASV before RETR");
                        let (mut data, _) =
                            listener.accept().await.expect("accept the data connection");
                        // A client that aborts closes the data connection before all of it
                        // is sent.
                        let _ = data.write_all(&payload[offset.min(payload.len())..]).await;
                        let _ = data.shutdown().await;
                        drop(data);
                        completion.to_string()
                    }
                    "ABOR" => "226 abort done".to_string(),
                    "QUIT" => "221 bye".to_string(),
                    _ => "502 not implemented".to_string(),
                };
                write
                    .write_all(format!("{reply}\r\n").as_bytes())
                    .await
                    .expect("send the reply");
            }
            commands
        });
        (port, server)
    }

    /// Read `read_size` bytes at `start` from a scripted session serving `payload`.
    async fn read_from_scripted_server(
        payload: Vec<u8>,
        completion: &'static str,
        start: u64,
        read_size: u64,
        read_to_eof: bool,
    ) -> (object_store::Result<Vec<u8>>, Vec<String>) {
        let (port, server) = scripted_ftp_session(payload, completion).await;
        let client = connect_and_login(
            "127.0.0.1",
            &port,
            "user",
            "pass",
            Some(Duration::from_secs(5)),
        )
        .await
        .expect("log in to the scripted server");
        let result = match stream_ftp_data(
            client,
            &Path::from("file.parquet"),
            start,
            read_size,
            read_to_eof,
            Duration::from_secs(5),
        )
        .await
        {
            Ok(stream) => stream
                .try_collect::<Vec<Bytes>>()
                .await
                .map(|chunks| chunks.concat()),
            Err(error) => Err(error),
        };
        let commands = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the scripted session ends when the client disconnects")
            .expect("the scripted session does not panic");
        (result, commands)
    }

    fn file_bytes(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| u8::try_from(i % 251).expect("below 256"))
            .collect()
    }

    /// A server reports a file's `SIZE` for the transfer type in effect, and many refuse it
    /// outside binary type. Every connection is in binary type from its login, so the size
    /// read on a pooled connection is the number of bytes a download delivers.
    #[tokio::test]
    async fn a_connection_reads_the_binary_size_of_a_file() {
        let (port, server) = scripted_ftp_session(file_bytes(1_000), "226 transfer complete").await;
        let mut client = connect_and_login(
            "127.0.0.1",
            &port,
            "user",
            "pass",
            Some(Duration::from_secs(5)),
        )
        .await
        .expect("log in to the scripted server");
        let size = client.size("file.parquet").await;
        drop(client);
        let commands = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the scripted session ends when the client disconnects")
            .expect("the scripted session does not panic");
        assert_eq!(commands, ["USER", "PASS", "TYPE", "SIZE"]);
        assert_eq!(size.expect("the server reports the size"), 1_000);
    }

    #[tokio::test]
    async fn full_file_read_checks_the_completion_reply_instead_of_aborting() {
        let file = file_bytes(10_000);
        let (result, commands) =
            read_from_scripted_server(file.clone(), "226 transfer complete", 0, 10_000, true).await;
        assert_eq!(result.expect("the full read succeeds"), file);
        // No `REST` from offset 0, and no `ABOR`: the completion reply is read instead.
        assert_eq!(commands, ["USER", "PASS", "TYPE", "PASV", "RETR"]);
    }

    #[tokio::test]
    async fn full_file_read_fails_when_the_server_reports_a_failed_transfer() {
        let (result, commands) = read_from_scripted_server(
            file_bytes(10_000),
            "451 local error in processing",
            0,
            10_000,
            true,
        )
        .await;
        let error = result.expect_err("a failed transfer must not return its bytes");
        assert!(
            error.to_string().contains("451"),
            "the error names the server's reply: {error}"
        );
        // No `REST` from offset 0, and no `ABOR`: the completion reply is read instead.
        assert_eq!(commands, ["USER", "PASS", "TYPE", "PASV", "RETR"]);
    }

    #[tokio::test]
    async fn read_fails_when_the_server_sends_fewer_bytes_than_the_file_has() {
        for sent in [0, 4_000] {
            let (result, _) = read_from_scripted_server(
                file_bytes(sent),
                "226 transfer complete",
                0,
                10_000,
                true,
            )
            .await;
            let error = result.expect_err("a short download must not pass for the whole file");
            assert!(
                error
                    .to_string()
                    .contains(&format!("ended after {sent} of its 10000 bytes")),
                "the error says how much arrived: {error}"
            );
        }
    }

    #[tokio::test]
    async fn empty_file_read_reaches_eof_without_aborting() {
        let (result, commands) =
            read_from_scripted_server(Vec::new(), "226 transfer complete", 0, 0, true).await;
        assert_eq!(result.expect("the empty read succeeds"), Vec::<u8>::new());
        // No `REST` from offset 0, and no `ABOR`: the completion reply is read instead.
        assert_eq!(commands, ["USER", "PASS", "TYPE", "PASV", "RETR"]);
    }

    #[tokio::test]
    async fn range_ending_before_eof_returns_its_bytes_and_aborts() {
        let file = file_bytes(10_000);
        let (result, commands) =
            read_from_scripted_server(file.clone(), "226 transfer complete", 100, 1_000, false)
                .await;
        assert_eq!(result.expect("the ranged read succeeds"), file[100..1_100]);
        assert_eq!(
            commands,
            ["USER", "PASS", "TYPE", "PASV", "REST", "RETR", "ABOR"]
        );
    }

    #[tokio::test]
    async fn read_ending_short_of_the_reported_size_fails() {
        let (result, commands) =
            read_from_scripted_server(file_bytes(1_000), "226 transfer complete", 0, 2_000, true)
                .await;
        let error = result.expect_err("a download shorter than the file's size must fail");
        assert!(
            error
                .to_string()
                .contains("reading 'file.parquet' ended after 1000 of its 2000 bytes"),
            "the error names the file and the shortfall: {error}"
        );
        assert_eq!(commands, ["USER", "PASS", "TYPE", "PASV", "RETR"]);
    }

    #[tokio::test]
    async fn dropping_the_stream_aborts_the_download_without_reading_the_rest() {
        let file = file_bytes(8 * 1024 * 1024);
        let size = u64::try_from(file.len()).expect("the file size fits in u64");
        let (port, server) = scripted_ftp_session(file.clone(), "226 transfer complete").await;
        let client = connect_and_login(
            "127.0.0.1",
            &port,
            "user",
            "pass",
            Some(Duration::from_secs(5)),
        )
        .await
        .expect("log in to the scripted server");
        let mut stream = stream_ftp_data(
            client,
            &Path::from("file.parquet"),
            0,
            size,
            true,
            Duration::from_secs(5),
        )
        .await
        .expect("the download starts");

        let first = stream
            .next()
            .await
            .expect("the stream yields a first chunk")
            .expect("the first chunk is read");
        assert!(!first.is_empty() && first.len() <= STREAM_CHUNK_BYTES);
        assert_eq!(first[..], file[..first.len()]);
        drop(stream);

        // The client aborts the download instead of reading the file to its end.
        let commands = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the scripted session ends when the client disconnects")
            .expect("the scripted session does not panic");
        assert_eq!(commands, ["USER", "PASS", "TYPE", "PASV", "RETR", "ABOR"]);
    }

    /// A server that answers `NLST` from `names`, and refuses `SIZE` and any other path.
    async fn list_one_level(
        names: &'static [(&'static str, &'static str)],
        prefix: Option<&str>,
    ) -> object_store::Result<ListResult> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let control = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the control listener");
        let port = control
            .local_addr()
            .expect("control listener address")
            .port();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = control.accept().await {
                tokio::spawn(async move {
                    let (read, mut write) = socket.into_split();
                    let mut lines = BufReader::new(read).lines();
                    let mut data: Option<TcpListener> = None;
                    let mut reply = "220 ready".to_string();
                    loop {
                        if write
                            .write_all(format!("{reply}\r\n").as_bytes())
                            .await
                            .is_err()
                        {
                            return;
                        }
                        let Ok(Some(line)) = lines.next_line().await else {
                            return;
                        };
                        let (verb, path) = line.split_once(' ').unwrap_or((&line, ""));
                        reply = match verb {
                            "USER" => "331 password required".to_string(),
                            "PASS" => "230 logged in".to_string(),
                            "TYPE" | "NOOP" => "200 ok".to_string(),
                            "PASV" => {
                                let listener = TcpListener::bind("127.0.0.1:0")
                                    .await
                                    .expect("bind the data listener");
                                let port =
                                    listener.local_addr().expect("data listener address").port();
                                data = Some(listener);
                                format!(
                                    "227 Entering Passive Mode (127,0,0,1,{},{})",
                                    port >> 8,
                                    port & 0xff
                                )
                            }
                            "NLST" => match names.iter().find(|(asked, _)| *asked == path) {
                                Some((_, listing)) => {
                                    write.write_all(b"150 sending\r\n").await.expect("send 150");
                                    let (mut stream, _) = data
                                        .take()
                                        .expect("PASV before NLST")
                                        .accept()
                                        .await
                                        .expect("accept the data connection");
                                    stream
                                        .write_all(format!("{listing}\r\n").as_bytes())
                                        .await
                                        .expect("send the names");
                                    "226 done".to_string()
                                }
                                None => "550 no such file".to_string(),
                            },
                            _ => "550 unavailable".to_string(),
                        };
                    }
                });
            }
        });
        let store = FTPObjectStore::new(
            "user".to_string(),
            "pass".to_string(),
            "127.0.0.1".to_string(),
            port.to_string(),
            Some(Duration::from_secs(5)),
        );
        let result = store
            .list_with_delimiter(prefix.map(Path::from).as_ref())
            .await;
        server.abort();
        result
    }

    #[tokio::test]
    async fn one_level_listing_fails_for_a_file_without_a_size() {
        // At the top level, and nested with full and with bare names.
        for (names, prefix) in [
            (&[("", "a.csv"), ("a.csv", "a.csv")][..], None),
            (&[("d", "d/a.csv"), ("d/a.csv", "d/a.csv")][..], Some("d")),
            (&[("d", "a.csv"), ("d/a.csv", "a.csv")][..], Some("d")),
        ] {
            let error = list_one_level(names, prefix)
                .await
                .expect_err("a file must not pass for a directory");
            assert!(
                error.to_string().contains("did not give the size of"),
                "{names:?}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn one_level_listing_keeps_a_directory_whose_only_entry_has_its_name() {
        // `same/same/same/x`, where the last `same` is a directory.
        for (names, prefix, expected) in [
            (
                &[("", "same"), ("same", "same"), ("same/same", "x")][..],
                None,
                "same",
            ),
            (
                &[
                    ("same", "same"),
                    ("same/same", "same"),
                    ("same/same/same", "x"),
                ][..],
                Some("same"),
                "same/same",
            ),
        ] {
            let listing = list_one_level(names, prefix)
                .await
                .expect("a directory is listed");
            assert_eq!(listing.common_prefixes, [Path::from(expected)]);
            assert_eq!(listing.objects, []);
        }
    }
}
