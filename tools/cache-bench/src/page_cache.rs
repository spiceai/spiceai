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

//! Reads that bypass the OS page cache, for a disk cache larger than RAM
//! (arm parameter `page_cache=off`). macOS only.
//!
//! `F_NOCACHE` on a file descriptor stops reads and writes through it from
//! adding pages to the unified buffer cache, but a read of a page that is
//! already resident is still served from memory. So the bypass has two parts:
//! every read and write goes through an `F_NOCACHE` descriptor, and files that
//! may already be resident (the data directory, entries left by an earlier
//! process) are evicted first with `msync(MS_INVALIDATE)` on a mapping of the
//! file. Both were checked with `mincore` before this was written.
//!
//! A single read through an `F_NOCACHE` descriptor that spans more than 1 MiB
//! of pages is still cached (measured with `mincore`: an unaligned read of
//! 1,048,575 bytes left pages resident, one of 1,032,192 bytes or an aligned
//! 1 MiB read did not). So bypassed reads are split at 1 MiB-aligned file
//! offsets ([`read_exact_at`]). Spotlight reads new files on an indexed
//! volume, so a bypassed disk cache must live under a `.noindex` directory
//! ([`ensure_not_indexed`]).

use std::fmt;
use std::io;
use std::ops::Range;
use std::os::fd::{AsRawFd, RawFd};
use std::path::Path as FsPath;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// Whether a cache's entries go through the OS page cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageCache {
    Use,
    /// `F_NOCACHE` descriptors, resident entries evicted at open.
    Bypass,
}

/// Fails on a platform where the bypass is not implemented.
pub fn ensure_supported() -> io::Result<()> {
    if cfg!(target_os = "macos") {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "page_cache=off is implemented for macOS only",
        ))
    }
}

/// Turns off page caching for reads and writes through `fd`.
#[cfg(target_os = "macos")]
pub fn bypass_fd(fd: RawFd) -> io::Result<()> {
    // SAFETY: fcntl on a descriptor the caller holds open; F_NOCACHE takes an int.
    let rc = unsafe { libc::fcntl(fd, libc::F_NOCACHE, 1) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(target_os = "macos"))]
pub fn bypass_fd(_fd: RawFd) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "page_cache=off is implemented for macOS only",
    ))
}

/// Bypassed reads never cross a multiple of this file offset.
const WINDOW: u64 = 1 << 20;

/// `read_exact_at`, split at [`WINDOW`]-aligned offsets so that no single read
/// through an `F_NOCACHE` descriptor is large enough to be cached.
pub fn read_exact_at(f: &std::fs::File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let at = offset + done as u64;
        let room = usize::try_from(WINDOW - at % WINDOW).unwrap_or(usize::MAX);
        let n = room.min(buf.len() - done);
        f.read_exact_at(&mut buf[done..done + n], at)?;
        done += n;
    }
    Ok(())
}

/// Opens `path` with page caching off and reads `range` with [`read_exact_at`].
pub fn read_range(path: &FsPath, range: Range<u64>) -> io::Result<Bytes> {
    let f = std::fs::File::open(path)?;
    bypass_fd(f.as_raw_fd())?;
    read_range_from(&f, range)
}

/// Fails unless some component of `dir` ends in `.noindex`. Spotlight reads
/// new files on an indexed volume, which puts a fresh cache entry's pages in
/// the page cache whatever the cache does (measured: 0.5–1.5 % of entry bytes
/// resident after a run in an indexed directory, none in a `.noindex` one).
pub fn ensure_not_indexed(dir: &FsPath) -> io::Result<()> {
    let ok = dir
        .components()
        .any(|c| c.as_os_str().to_string_lossy().ends_with(".noindex"));
    if ok {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "page_cache=off needs a cache directory Spotlight does not index (a path component ending in \
                 .noindex); {} is not",
                dir.display()
            ),
        ))
    }
}

fn read_range_from(f: &std::fs::File, range: Range<u64>) -> io::Result<Bytes> {
    let mut buf = vec![0u8; usize::try_from(range.end - range.start).map_err(io::Error::other)?];
    read_exact_at(f, &mut buf, range.start)?;
    Ok(Bytes::from(buf))
}

/// Drops the resident pages of one file from the page cache.
pub fn evict(path: &FsPath) -> io::Result<()> {
    let f = std::fs::File::open(path)?;
    let len = usize::try_from(f.metadata()?.len()).map_err(io::Error::other)?;
    if len == 0 {
        return Ok(());
    }
    // SAFETY: a read-only shared mapping of a file we hold open, unmapped
    // before returning; MS_INVALIDATE only drops clean cached pages.
    unsafe {
        let m = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        if m == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let rc = libc::msync(m, len, libc::MS_INVALIDATE);
        let err = io::Error::last_os_error();
        libc::munmap(m, len);
        if rc != 0 {
            return Err(err);
        }
    }
    Ok(())
}

/// Evicts every regular file under `dir`; returns the number of files.
pub fn evict_tree(dir: &FsPath) -> io::Result<u64> {
    let mut n = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d)? {
            let entry = entry?;
            let ty = entry.file_type()?;
            if ty.is_dir() {
                stack.push(entry.path());
            } else if ty.is_file() {
                evict(&entry.path())?;
                n += 1;
            }
        }
    }
    Ok(n)
}

fn generic(e: io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "NoPageCacheLocal",
        source: Box::new(e),
    }
}

/// A local directory read through `F_NOCACHE` descriptors. Reads as
/// [`LocalFileSystem`] does (one open per request, positional reads on a
/// blocking thread), plus the `fcntl` and reads split at 1 MiB-aligned offsets.
pub struct NoPageCacheLocal(pub LocalFileSystem);

impl fmt::Display for NoPageCacheLocal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NoPageCacheLocal({})", self.0)
    }
}

impl fmt::Debug for NoPageCacheLocal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[async_trait]
impl ObjectStore for NoPageCacheLocal {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let r = self.0.get_opts(location, options).await?;
        let GetResultPayload::File(f, _) = r.payload else {
            return Ok(r);
        };
        // The range is read here, in windowed reads, rather than handed to the
        // caller as a file it would read in one large read.
        let range = if head { 0..0 } else { r.range.clone() };
        let data = tokio::task::spawn_blocking(move || -> io::Result<Bytes> {
            bypass_fd(f.as_raw_fd())?;
            read_range_from(&f, range)
        })
        .await
        .map_err(|e| generic(io::Error::other(e)))?
        .map_err(generic)?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures::stream::once(async move { Ok(data) }).boxed(),
            ),
            meta: r.meta,
            range: r.range,
            attributes: r.attributes,
        })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let path = self.0.path_to_filesystem(location)?;
        let ranges = ranges.to_vec();
        tokio::task::spawn_blocking(move || -> io::Result<Vec<Bytes>> {
            let f = std::fs::File::open(&path)?;
            bypass_fd(f.as_raw_fd())?;
            ranges.into_iter().map(|r| read_range_from(&f, r)).collect()
        })
        .await
        .map_err(|e| generic(io::Error::other(e)))?
        .map_err(generic)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}
