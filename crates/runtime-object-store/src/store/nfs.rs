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

use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path as StdPath;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use futures::StreamExt;
use futures::stream::BoxStream;
use libnfs::{EntryType, Nfs};
use nix::fcntl::OFlag;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};

use super::common::{
    DirEntry, build_byte_range, build_object_meta, directory_and_ancestors, ensure_distinct,
    generic_error, mount_order, path_below, process_directory_entries,
    process_directory_entries_shallow, read_full, resolve_range,
};

const STORE_NAME: &str = "NFS";

fn handle_error<T: Into<Box<dyn std::error::Error + Sync + Send>>>(
    error: T,
) -> object_store::Error {
    generic_error(STORE_NAME, error)
}

const NFS_PORT: u16 = 2049;
/// The portmapper, which an NFS version 3 mount asks first. libnfs then tries version 4, which
/// does not need it.
const PORTMAPPER_PORT: u16 = 111;
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct NFSClientConfig {
    server: String,
    // Note: The libnfs Rust bindings (v0.1.1) do not expose timeout configuration.
    // The underlying C library (libnfs) supports nfs_set_timeout(), but this is not
    // wrapped in the Rust bindings. This field is kept for API consistency and future use.
    timeout: Option<Duration>,
    /// The export that serves each directory a request named, by absolute path.
    exports: DashMap<String, String>,
}

/// A mounted export. Requests to it name paths below the export.
struct Mount {
    nfs: Nfs,
    export: String,
}

impl Mount {
    fn path(&self, absolute: &str) -> object_store::Result<String> {
        path_below(&self.export, absolute).ok_or_else(|| {
            handle_error(format!(
                "'{absolute}' is not in the export '{}'",
                self.export
            ))
        })
    }
}

impl NFSClientConfig {
    fn new(server: String, timeout: Option<Duration>) -> Self {
        Self {
            server,
            timeout,
            exports: DashMap::new(),
        }
    }

    fn mount(&self, export: &str) -> object_store::Result<Mount> {
        let nfs = Nfs::new().map_err(handle_error)?;
        nfs.mount(&self.server, export).map_err(handle_error)?;
        Ok(Mount {
            nfs,
            export: export.to_string(),
        })
    }

    /// Mount the export that holds `directory`, an absolute path on the server.
    ///
    /// The path does not say where the export ends. A directory inside an export can often be
    /// mounted too, but libnfs follows a symbolic link only within the mount, so the export
    /// itself is preferred.
    fn connect(&self, directory: &str) -> object_store::Result<Mount> {
        if let Some(timeout) = self.timeout {
            tracing::debug!(
                "NFS timeout configured as {:?}, but libnfs Rust bindings do not expose timeout configuration yet",
                timeout
            );
        }

        let known = self.exports.get(directory).map(|e| e.value().clone());
        if let Some(export) = known {
            if let Ok(mount) = self.mount(&export) {
                return Ok(mount);
            }
            self.exports.remove(directory);
        }

        self.ensure_reachable()?;
        // Not every server lists its exports, so the list only decides what is tried first.
        let listed: Vec<_> = libnfs::exports(&self.server, ANSWER_TIMEOUT)
            .unwrap_or_default()
            .iter()
            .map(|export| export.to_string_lossy().into_owned())
            .collect();
        for export in mount_order(directory, &listed) {
            if let Ok(mount) = self.mount(&export) {
                self.exports.insert(directory.to_string(), export);
                return Ok(mount);
            }
        }
        Err(handle_error(format!(
            "the server '{}' did not allow Spice to mount '{directory}' or any directory above it. Check that the server exports the path to this host",
            self.server
        )))
    }

    /// libnfs reports a refused mount and an unreachable server alike, and waits long for the
    /// second, so check first that the server accepts a connection.
    fn ensure_reachable(&self) -> object_store::Result<()> {
        let unreachable = |error: std::io::Error| {
            handle_error(format!(
                "cannot connect to the server '{}' on port {NFS_PORT} or {PORTMAPPER_PORT}: {error}",
                self.server
            ))
        };
        let host = self.server.trim_start_matches('[').trim_end_matches(']');
        let mut last = std::io::Error::other("the name has no address");
        for port in [NFS_PORT, PORTMAPPER_PORT] {
            for address in (host, port).to_socket_addrs().map_err(unreachable)? {
                match TcpStream::connect_timeout(&address, ANSWER_TIMEOUT) {
                    Ok(_) => return Ok(()),
                    Err(error) => last = error,
                }
            }
        }
        Err(unreachable(last))
    }

    /// Mount the export that a listing of `file`'s directory, or of one above it, used.
    fn connect_for_file(&self, file: &str) -> object_store::Result<Mount> {
        let parent = file.rsplit_once('/').map_or("", |(parent, _)| parent);
        let listed = directory_and_ancestors(parent)
            .into_iter()
            .find(|directory| self.exports.contains_key(directory));
        self.connect(listed.as_deref().unwrap_or(parent))
    }
}

/// The files of one NFS server. The registry keeps one store per host, so the store finds the
/// export of each path it is handed.
#[derive(Debug, Clone)]
pub struct NFSObjectStore {
    config: Arc<NFSClientConfig>,
}

impl std::fmt::Display for NFSObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NFS")
    }
}

impl NFSObjectStore {
    #[must_use]
    pub fn new(server: String, timeout: Option<Duration>) -> Self {
        Self {
            config: Arc::new(NFSClientConfig::new(server, timeout)),
        }
    }

    /// List a single directory and return its entries (blocking).
    fn list_directory_blocking(
        mount: &Mount,
        dir_path: &str,
    ) -> object_store::Result<Vec<DirEntry>> {
        let path = mount.path(&format!("/{dir_path}"))?;
        let dir = mount
            .nfs
            .opendir(StdPath::new(&path))
            .map_err(handle_error)?;

        let mut entries = Vec::new();
        for entry_res in dir {
            let entry = entry_res.map_err(handle_error)?;
            let name = entry.path.to_string_lossy().to_string();
            match entry.d_type {
                EntryType::Directory => entries.push(DirEntry::directory(name)),
                EntryType::File => {
                    let usec = u32::try_from(entry.mtime.tv_usec)
                        .map_err(|_| handle_error("NFS mtime microseconds overflow"))?
                        * 1000;
                    let last_modified =
                        DateTime::<Utc>::from_timestamp(entry.mtime.tv_sec, usec)
                            .ok_or_else(|| handle_error("Invalid NFS mtime returned"))?;
                    entries.push(DirEntry::file(name, entry.size, last_modified));
                }
                _ => {}
            }
        }

        Ok(entries)
    }

    /// List all files recursively, offloading blocking NFS traversal to a dedicated thread.
    async fn list_all_files(
        &self,
        prefix: Option<String>,
    ) -> object_store::Result<Vec<ObjectMeta>> {
        let config = Arc::clone(&self.config);
        let prefix = prefix.unwrap_or_default();

        tokio::task::spawn_blocking(move || {
            let mount = config.connect(&format!("/{prefix}"))?;
            let mut results = Vec::new();
            let mut queue = vec![prefix];

            // Process directories sequentially within this blocking task
            while let Some(current_path) = queue.pop() {
                let entries = Self::list_directory_blocking(&mount, &current_path)?;
                let (files, dirs) = process_directory_entries(&current_path, entries);
                results.extend(files);
                queue.extend(dirs);
            }

            ensure_distinct(STORE_NAME, results)
        })
        .await
        .map_err(|e| generic_error(STORE_NAME, e))?
    }

    /// List a single directory level (for `list_with_delimiter`).
    async fn list_directory_shallow(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        let config = Arc::clone(&self.config);
        let prefix_str = prefix.map_or(String::new(), Path::to_string);

        tokio::task::spawn_blocking(move || {
            let mount = config.connect(&format!("/{prefix_str}"))?;
            let entries = Self::list_directory_blocking(&mount, &prefix_str)?;
            process_directory_entries_shallow(STORE_NAME, &prefix_str, entries)
        })
        .await
        .map_err(|e| generic_error(STORE_NAME, e))?
    }
}

#[async_trait]
impl ObjectStore for NFSObjectStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(object_store::Error::NotSupported {
            source: "NFS put_opts not implemented".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotSupported {
            source: "NFS put_multipart_opts not implemented".into(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let config = Arc::clone(&self.config);
        let location = location.clone();

        let (object_meta, start, end, data) = tokio::task::spawn_blocking({
            let location = location.clone();
            let config = Arc::clone(&config);
            move || -> object_store::Result<(ObjectMeta, u64, u64, Vec<u8>)> {
                let location_string = format!("/{location}");
                let mount = config.connect_for_file(&location_string)?;
                let nfs = &mount.nfs;
                let path = mount.path(&location_string)?;

                let file_stat =
                    nfs.stat64(StdPath::new(&path))
                        .map_err(|e| object_store::Error::NotFound {
                            path: location_string.clone(),
                            source: e.into(),
                        })?;

                let size = file_stat.nfs_size;
                let last_modified = {
                    #[expect(clippy::cast_possible_wrap)]
                    let mtime = file_stat.nfs_mtime as i64;
                    #[expect(clippy::cast_possible_truncation)]
                    let mtime_nsec = file_stat.nfs_mtime_nsec as u32;
                    DateTime::<Utc>::from_timestamp(mtime, mtime_nsec)
                        .ok_or_else(|| handle_error("Invalid NFS mtime returned"))?
                };
                let object_meta = build_object_meta(location.clone(), size, last_modified);

                if options.head {
                    return Ok((object_meta, 0, 0, Vec::new()));
                }

                let (start, end, data_to_read) = resolve_range(options.range.as_ref(), size);

                let file = nfs
                    .open(StdPath::new(&path), OFlag::O_RDONLY)
                    .map_err(handle_error)?;
                let data = read_full(STORE_NAME, start, data_to_read, |offset, count| {
                    file.pread(count, offset).map_err(handle_error)
                })?;

                Ok((object_meta, start, end, data))
            }
        })
        .await
        .map_err(|e| generic_error(STORE_NAME, e))??;

        let stream = futures::stream::once(async move { Ok(Bytes::from(data)) });

        Ok(GetResult {
            meta: object_meta,
            payload: GetResultPayload::Stream(Box::pin(stream)),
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
                source: "NFS delete_stream not implemented".into(),
            })
        })
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let store = self.clone();
        let prefix_str = prefix.map(ToString::to_string);

        let fut = async move {
            match store.list_all_files(prefix_str).await {
                Ok(files) => futures::stream::iter(files.into_iter().map(Ok)).boxed(),
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
            }
        };

        futures::stream::once(fut).flatten().boxed()
    }

    fn list_with_offset(
        &self,
        _prefix: Option<&Path>,
        _offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures::stream::once(async {
            Err(object_store::Error::NotSupported {
                source: "NFS list_with_offset not implemented".into(),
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
            source: "NFS copy_opts not implemented".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn test_nfs_object_store_display() {
        let store = NFSObjectStore::new("nfs.example.com".to_string(), None);
        assert_eq!(format!("{store}"), "NFS");
    }

    #[test]
    fn test_nfs_client_config_creation() {
        let config = NFSClientConfig::new("server".to_string(), Some(Duration::from_secs(30)));
        assert_eq!(config.server, "server");
    }

    #[test]
    fn test_dir_entry_file_creation() {
        let ts = Utc::now();
        let entry = DirEntry::file("data.parquet".to_string(), 10240, ts);
        assert!(!entry.is_dir);
        assert_eq!(entry.size, 10240);
        assert_eq!(entry.name, "data.parquet");
    }

    #[test]
    fn test_generic_error_creation() {
        let err = generic_error(STORE_NAME, "connection failed");
        let err_str = format!("{err}");
        assert!(err_str.contains("NFS"));
    }
}
