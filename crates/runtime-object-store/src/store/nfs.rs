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

use std::path::Path as StdPath;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use libnfs::{EntryType, Nfs};
use nix::fcntl::OFlag;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};

use super::common::{
    DirEntry, Opened, STREAM_CHUNK_BYTES, build_byte_range, build_object_meta, generic_error,
    get_blocking, list_recursive_blocking, process_directory_entries_shallow, resolve_range,
};

const STORE_NAME: &str = "NFS";

fn handle_error<T: Into<Box<dyn std::error::Error + Sync + Send>>>(
    error: T,
) -> object_store::Error {
    generic_error(STORE_NAME, error)
}

#[derive(Debug, Clone)]
struct NFSClientConfig {
    server: String,
    export_path: String,
    // Note: The libnfs Rust bindings (v0.1.1) do not expose timeout configuration.
    // The underlying C library (libnfs) supports nfs_set_timeout(), but this is not
    // wrapped in the Rust bindings. This field is kept for API consistency and future use.
    timeout: Option<Duration>,
}

impl NFSClientConfig {
    fn new(server: String, export_path: String, timeout: Option<Duration>) -> Self {
        Self {
            server,
            export_path,
            timeout,
        }
    }

    fn connect(&self) -> object_store::Result<Nfs> {
        if let Some(timeout) = self.timeout {
            tracing::debug!(
                "NFS timeout configured as {:?}, but libnfs Rust bindings do not expose timeout configuration yet",
                timeout
            );
        }
        let nfs = Nfs::new().map_err(handle_error)?;
        nfs.mount(&self.server, &self.export_path)
            .map_err(handle_error)?;
        Ok(nfs)
    }
}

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
    pub fn new(server: String, export_path: String, timeout: Option<Duration>) -> Self {
        Self {
            config: Arc::new(NFSClientConfig::new(server, export_path, timeout)),
        }
    }

    /// List a single directory and return its entries (blocking).
    fn list_directory_blocking(nfs: &Nfs, dir_path: &str) -> object_store::Result<Vec<DirEntry>> {
        let path = if dir_path.is_empty() {
            "/".to_string()
        } else if dir_path.starts_with('/') {
            dir_path.to_string()
        } else {
            format!("/{dir_path}")
        };

        let dir = nfs.opendir(StdPath::new(&path)).map_err(handle_error)?;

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

    /// List a single directory level (for `list_with_delimiter`).
    async fn list_directory_shallow(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        let config = Arc::clone(&self.config);
        let prefix_str = prefix.map_or(String::new(), Path::to_string);

        tokio::task::spawn_blocking(move || {
            let nfs = config.connect()?;
            let entries = Self::list_directory_blocking(&nfs, &prefix_str)?;
            Ok(process_directory_entries_shallow(&prefix_str, entries))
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
        let head = options.head;

        // The file is read on the blocking pool a chunk at a time and streamed, so a read holds
        // a few chunks however large the file is, and stops when its consumer does.
        get_blocking(STORE_NAME, head, move |get| {
            let nfs = config.connect()?;
            let location_string = format!("/{location}");

            let file_stat = nfs.stat64(StdPath::new(&location_string)).map_err(|e| {
                object_store::Error::NotFound {
                    path: location_string.clone(),
                    source: e.into(),
                }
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
            let meta = build_object_meta(location, size, last_modified);
            if head {
                get.opened(Opened { meta, range: 0..0 });
                return Ok(());
            }

            let (start, end, data_to_read) = resolve_range(options.range.as_ref(), size);
            let file = nfs
                .open(StdPath::new(&location_string), OFlag::O_RDONLY)
                .map_err(handle_error)?;
            get.opened(Opened {
                meta,
                range: build_byte_range(start, end),
            });

            let chunk_bytes = u64::try_from(STREAM_CHUNK_BYTES).unwrap_or(u64::MAX);
            let mut offset = start;
            let mut remaining = data_to_read;
            while remaining > 0 && !get.is_closed() {
                let chunk = file
                    .pread(remaining.min(chunk_bytes), offset)
                    .map_err(handle_error)?;
                if chunk.is_empty() {
                    // The file ended early; the stream reports the shortfall.
                    break;
                }
                let read = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                offset = offset.saturating_add(read);
                remaining = remaining.saturating_sub(read);
                if !get.send(Bytes::from(chunk)) {
                    break;
                }
            }

            Ok(())
        })
        .await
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
        let config = Arc::clone(&self.config);
        let root = prefix.map_or_else(String::new, Path::to_string);

        list_recursive_blocking(
            STORE_NAME,
            root,
            move || config.connect(),
            Self::list_directory_blocking,
        )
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
        let store = NFSObjectStore::new(
            "nfs.example.com".to_string(),
            "/export/data".to_string(),
            None,
        );
        assert_eq!(format!("{store}"), "NFS");
    }

    #[test]
    fn test_nfs_client_config_creation() {
        let config = NFSClientConfig::new(
            "server".to_string(),
            "/export".to_string(),
            Some(Duration::from_secs(30)),
        );
        assert_eq!(config.server, "server");
        assert_eq!(config.export_path, "/export");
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
