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

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::format::wide;

pub(crate) trait Storage: Send + 'static {
    const READ_ONLY: bool;
    type File: SegmentFile;

    fn root(&self) -> PathBuf;
    fn path(&self, slot: u32) -> PathBuf;
    fn slots(&self) -> io::Result<Vec<u32>>;
    fn open(&self, slot: u32) -> io::Result<(Self::File, u64)>;
    /// Creates a file of `len` zero bytes whose blocks are written, so that a later write changes
    /// no file metadata, and makes the file and its directory entry durable.
    fn create(&self, slot: u32, len: usize) -> io::Result<Self::File>;
    /// Creates a file that holds `bytes`: the whole file is durable, or the file is absent.
    fn create_with(&self, slot: u32, bytes: &[u8]) -> io::Result<()>;
}

pub(crate) trait SegmentFile: Send + 'static {
    fn read_at(&mut self, offset: usize, buf: &mut [u8]) -> io::Result<()>;
    fn write_at(&mut self, offset: usize, buf: &[u8]) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
}

pub(crate) struct Directory<const READ_ONLY: bool>(pub PathBuf);

const EXTENSION: &str = "seg";
const IN_PROGRESS: &str = "tmp";

impl<const READ_ONLY: bool> Directory<READ_ONLY> {
    /// Where a segment file is written until it is complete.
    pub(crate) fn in_progress(&self, slot: u32) -> PathBuf {
        self.0.join(format!("{slot:06}.{EXTENSION}.{IN_PROGRESS}"))
    }
}

impl<const READ_ONLY: bool> Storage for Directory<READ_ONLY> {
    const READ_ONLY: bool = READ_ONLY;
    type File = File;

    fn root(&self) -> PathBuf {
        self.0.clone()
    }

    fn path(&self, slot: u32) -> PathBuf {
        self.0.join(format!("{slot:06}.{EXTENSION}"))
    }

    fn slots(&self) -> io::Result<Vec<u32>> {
        let mut slots = Vec::new();
        for entry in std::fs::read_dir(&self.0)? {
            let path = entry?.path();
            if !READ_ONLY
                && path
                    .extension()
                    .is_some_and(|extension| extension == IN_PROGRESS)
                && let Some(slot) = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix(".seg.tmp"))
                    .and_then(|stem| stem.parse().ok())
                && path == self.in_progress(slot)
            {
                std::fs::remove_file(&path)?;
            } else if path
                .extension()
                .is_some_and(|extension| extension == EXTENSION)
                && let Some(slot) = path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.parse().ok())
            {
                slots.push(slot);
            }
        }
        slots.sort_unstable();
        Ok(slots)
    }

    fn open(&self, slot: u32) -> io::Result<(File, u64)> {
        let file = OpenOptions::new()
            .read(true)
            .write(!READ_ONLY)
            .open(self.path(slot))?;
        let len = file.metadata()?.len();
        Ok((file, len))
    }

    fn create(&self, slot: u32, len: usize) -> io::Result<File> {
        let zeros = vec![0u8; len.min(1 << 20)];
        self.create_from(
            slot,
            (0..len)
                .step_by(zeros.len().max(1))
                .map(|at| &zeros[..zeros.len().min(len - at)]),
        )
    }

    fn create_with(&self, slot: u32, bytes: &[u8]) -> io::Result<()> {
        self.create_from(slot, std::iter::once(bytes)).map(|_| ())
    }
}

impl<const READ_ONLY: bool> Directory<READ_ONLY> {
    fn create_from<'a>(
        &self,
        slot: u32,
        chunks: impl Iterator<Item = &'a [u8]>,
    ) -> io::Result<File> {
        let (path, in_progress) = (self.path(slot), self.in_progress(slot));
        if path.try_exists()? {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&in_progress)?;
        for chunk in chunks {
            file.write_all(chunk)?;
        }
        file.sync_all()?;
        std::fs::rename(&in_progress, &path)?;
        #[cfg(unix)]
        File::open(&self.0)?.sync_all()?;
        Ok(file)
    }
}

impl SegmentFile for File {
    fn read_at(&mut self, offset: usize, buf: &mut [u8]) -> io::Result<()> {
        self.seek(SeekFrom::Start(wide(offset)))?;
        self.read_exact(buf)
    }

    fn write_at(&mut self, offset: usize, buf: &[u8]) -> io::Result<()> {
        self.seek(SeekFrom::Start(wide(offset)))?;
        self.write_all(buf)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.sync_data()
    }
}
