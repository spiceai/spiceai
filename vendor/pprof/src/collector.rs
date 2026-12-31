// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified for fixed-size, pointer-free samples in the Spice test image.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io::{self, Read, Write};

use bytemuck::{Pod, Zeroable};
use tempfile::NamedTempFile;

use crate::frames::UnresolvedFrames;

const BUCKETS: usize = 1 << 12;
const BUCKETS_ASSOCIATIVITY: usize = 4;
const BUFFER_LENGTH: usize = (1 << 18) / std::mem::size_of::<Entry>();

#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct Entry {
    pub item: UnresolvedFrames,
    pub count: isize,
}

// Keep pprof's four-way hash counter and spill the least frequent entry
// on collision. The signal handler must never grow a collection.
pub struct Collector {
    buckets: Vec<[Entry; BUCKETS_ASSOCIATIVITY]>,
    buffer: Vec<Entry>,
    file: NamedTempFile,
    spilled: usize,
}

impl Collector {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            buckets: vec![[Entry::zeroed(); BUCKETS_ASSOCIATIVITY]; BUCKETS],
            buffer: Vec::with_capacity(BUFFER_LENGTH),
            file: NamedTempFile::new()?,
            spilled: 0,
        })
    }

    pub fn add(&mut self, item: UnresolvedFrames, count: isize) -> io::Result<()> {
        let mut hash = DefaultHasher::new();
        item.hash(&mut hash);
        let bucket = &mut self.buckets[hash.finish() as usize % BUCKETS];
        if let Some(entry) = bucket.iter_mut().find(|e| e.count > 0 && e.item == item) {
            entry.count += count;
        } else if let Some(slot) = bucket.iter_mut().min_by_key(|e| e.count) {
            let old = std::mem::replace(slot, Entry { item, count });
            if old.count > 0 {
                if self.buffer.len() == BUFFER_LENGTH {
                    self.file.write_all(bytemuck::cast_slice(&self.buffer))?;
                    self.spilled += self.buffer.len();
                    self.buffer.clear();
                }
                self.buffer.push(old);
            }
        }
        Ok(())
    }

    pub fn try_iter(&self) -> io::Result<impl Iterator<Item = Entry> + '_> {
        let mut spilled = vec![Entry::zeroed(); self.spilled];
        if !spilled.is_empty() {
            self.file
                .reopen()?
                .read_exact(bytemuck::cast_slice_mut(&mut spilled))?;
        }
        Ok(self
            .buckets
            .iter()
            .flatten()
            .filter(|e| e.count > 0)
            .chain(&self.buffer)
            .copied()
            .chain(spilled))
    }
}
