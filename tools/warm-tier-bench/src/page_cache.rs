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

//! Drops a directory's files from the OS page cache, so the next read of each
//! comes from the device (the `a14 disk-nopc` arm, and the workloads'
//! `--page-cache evict` at a restart). macOS only.
//!
//! `msync(MS_INVALIDATE)` on a mapping of a file drops its clean cached pages
//! (checked with `mincore` when this was written).

use std::io;
use std::os::fd::AsRawFd;
use std::path::Path as FsPath;

/// Fails on a platform where the bypass is not implemented.
pub fn ensure_supported() -> io::Result<()> {
    if cfg!(target_os = "macos") {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "dropping files from the page cache is implemented for macOS only",
        ))
    }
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
