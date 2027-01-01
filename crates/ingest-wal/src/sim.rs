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

//! A disk that loses power: a write stays pending until its file is synced, and a power loss keeps
//! an arbitrary subset of the pending writes, one 512-byte sector at a time.

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::storage::{SegmentFile, Storage};

const SECTOR: usize = 512;

pub(crate) struct Rng(pub u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    pub(crate) fn pick(&mut self, bound: usize) -> usize {
        usize::try_from(self.below(bound as u64)).expect("a number below a usize")
    }
}

#[derive(Default)]
struct FileState {
    durable: Vec<u8>,
    pending: Vec<(usize, Vec<u8>)>,
}

#[derive(Default)]
struct State {
    files: BTreeMap<u32, FileState>,
    read_fault: Option<(u32, usize, usize)>,
    fuse: Option<u64>,
    down: bool,
    skip_sync: bool,
}

impl State {
    fn step(&mut self) -> io::Result<()> {
        if self.fuse == Some(0) {
            self.down = true;
        }
        if self.down {
            return Err(io::Error::other("power is off"));
        }
        if let Some(fuse) = self.fuse.as_mut() {
            *fuse -= 1;
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(crate) struct SimDisk(Arc<Mutex<State>>);

pub(crate) struct SimFile(SimDisk, u32);

impl SimDisk {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("the simulated disk's lock")
    }

    pub(crate) fn fail_reads_overlapping(&self, slot: u32, start: usize, end: usize) {
        self.state().read_fault = Some((slot, start, end));
    }

    /// The write, sync or create after `operations` more of them fails, and so does each one
    /// after it, until [`SimDisk::power_loss`].
    pub(crate) fn fail_after(&self, operations: u64) {
        self.state().fuse = Some(operations);
    }

    pub(crate) fn power_loss(&self, rng: &mut Rng) {
        let mut state = self.state();
        for file in state.files.values_mut() {
            for (offset, data) in std::mem::take(&mut file.pending) {
                let mut written = 0;
                while written < data.len() {
                    let at = offset + written;
                    let chunk_len = (SECTOR - at % SECTOR).min(data.len() - written);
                    if rng.below(2) == 0 {
                        file.durable[at..at + chunk_len]
                            .copy_from_slice(&data[written..written + chunk_len]);
                    }
                    written += chunk_len;
                }
            }
        }
        state.fuse = None;
        state.down = false;
    }

    /// A device that reports a sync done without doing it.
    pub(crate) fn skip_syncs(&self) {
        self.state().skip_sync = true;
    }

    pub(crate) fn flip(&self, slot: u32, at: usize) {
        if let Some(file) = self.state().files.get_mut(&slot) {
            file.durable[at] ^= 0x40;
        }
    }

    /// The file is taken out of the directory.
    pub(crate) fn remove(&self, slot: u32) -> Option<Vec<u8>> {
        self.state().files.remove(&slot).map(|file| file.durable)
    }

    /// A file with `bytes` is put into the directory.
    pub(crate) fn put(&self, slot: u32, bytes: Vec<u8>) {
        self.state().files.insert(
            slot,
            FileState {
                durable: bytes,
                pending: Vec::new(),
            },
        );
    }

    pub(crate) fn durable(&self, slot: u32) -> Vec<u8> {
        let state = self.state();
        state
            .files
            .get(&slot)
            .map_or_else(Vec::new, |file| file.durable.clone())
    }
}

impl Storage for SimDisk {
    const READ_ONLY: bool = false;
    type File = SimFile;

    fn root(&self) -> PathBuf {
        PathBuf::from("sim")
    }

    fn path(&self, slot: u32) -> PathBuf {
        PathBuf::from(format!("sim/{slot:06}.seg"))
    }

    fn slots(&self) -> io::Result<Vec<u32>> {
        Ok(self.state().files.keys().copied().collect())
    }

    fn open(&self, slot: u32) -> io::Result<(SimFile, u64)> {
        let len = self.state().files.get(&slot).map(|file| file.durable.len());
        let len = len.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        Ok((SimFile(self.clone(), slot), len as u64))
    }

    fn create(&self, slot: u32, len: usize) -> io::Result<SimFile> {
        let mut state = self.state();
        state.step()?;
        state.files.insert(
            slot,
            FileState {
                durable: vec![0; len],
                pending: Vec::new(),
            },
        );
        Ok(SimFile(self.clone(), slot))
    }

    fn create_with(&self, slot: u32, bytes: &[u8]) -> io::Result<()> {
        let mut state = self.state();
        state.step()?;
        state.files.insert(
            slot,
            FileState {
                durable: bytes.to_vec(),
                pending: Vec::new(),
            },
        );
        Ok(())
    }
}

impl SegmentFile for SimFile {
    fn read_at(&mut self, offset: usize, buf: &mut [u8]) -> io::Result<()> {
        let state = self.0.state();
        if state.read_fault.is_some_and(|(slot, start, end)| {
            slot == self.1 && offset < end && offset + buf.len() > start
        }) {
            return Err(io::Error::other("injected unreadable range"));
        }
        let file = state.files.get(&self.1).ok_or(io::ErrorKind::NotFound)?;
        let mut image = file.durable.clone();
        for (at, data) in &file.pending {
            image[*at..*at + data.len()].copy_from_slice(data);
        }
        buf.copy_from_slice(&image[offset..offset + buf.len()]);
        Ok(())
    }

    fn write_at(&mut self, offset: usize, buf: &[u8]) -> io::Result<()> {
        let mut state = self.0.state();
        state.step()?;
        let file = state
            .files
            .get_mut(&self.1)
            .ok_or(io::ErrorKind::NotFound)?;
        assert!(
            offset + buf.len() <= file.durable.len(),
            "a write past the end of a segment"
        );
        file.pending.push((offset, buf.to_vec()));
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut state = self.0.state();
        state.step()?;
        if state.skip_sync {
            return Ok(());
        }
        let file = state
            .files
            .get_mut(&self.1)
            .ok_or(io::ErrorKind::NotFound)?;
        for (at, data) in std::mem::take(&mut file.pending) {
            file.durable[at..at + data.len()].copy_from_slice(&data);
        }
        Ok(())
    }
}
