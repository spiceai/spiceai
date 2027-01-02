// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A table's data files by `(snapshot, path)`, with how many files of each
//! snapshot fall in each size range.
//!
//! The counts are derived: every change to the files updates them, so they
//! always describe the files the state holds, whichever record changed them —
//! this instance's commit, another instance's commit read from the log, or the
//! replay of a checkpoint on open. A compaction trigger reads them to tell
//! whether a snapshot holds enough small files to merge without listing it.
//! Nothing here is stored: a state read back from storage derives them again.

use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::proto::FileEntry;
use crate::state::{FileKey, SharedMap};

/// Size ranges per doubling of size: a count of the files below a size is exact
/// to within the files of the one range that size falls in.
const RANGES_PER_DOUBLING: u32 = 8;
const MANTISSA_BITS: u32 = RANGES_PER_DOUBLING.trailing_zeros();

/// Stamps for snapshots' file sets, unique within the process, so two states
/// whose stamps for a snapshot match hold the same files for it.
static NEXT_STAMP: AtomicU64 = AtomicU64::new(1);

fn next_stamp() -> u64 {
    NEXT_STAMP.fetch_add(1, Ordering::Relaxed)
}

/// The size range of a file of `size` bytes: one range per byte below
/// [`RANGES_PER_DOUBLING`] bytes, then [`RANGES_PER_DOUBLING`] ranges per doubling.
/// A negative size (none is written) counts as empty.
fn range_of(size: i64) -> u16 {
    let size = u64::try_from(size).unwrap_or(0);
    let range = if size < u64::from(RANGES_PER_DOUBLING) {
        size
    } else {
        let doubling = u64::from(size.ilog2());
        let mantissa =
            (size >> (doubling - u64::from(MANTISSA_BITS))) & u64::from(RANGES_PER_DOUBLING - 1);
        (doubling - u64::from(MANTISSA_BITS) + 1) * u64::from(RANGES_PER_DOUBLING) + mantissa
    };
    // At most 63 doublings of 8 ranges: far below `u16::MAX`.
    u16::try_from(range).unwrap_or(u16::MAX)
}

/// The smallest size in `range`.
fn range_start(range: u16) -> u64 {
    let range = u64::from(range);
    let per = u64::from(RANGES_PER_DOUBLING);
    if range < per {
        return range;
    }
    let doubling = range / per - 1 + u64::from(MANTISSA_BITS);
    let mantissa = range % per;
    (per + mantissa) << (doubling - u64::from(MANTISSA_BITS))
}

/// How many files of one snapshot are below a size, as
/// [`DataFiles::files_below`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesBelow {
    /// Files certainly below the size.
    pub at_least: usize,
    /// Files that may be below it: `at_least` and the files of the range the
    /// size falls in.
    pub at_most: usize,
    /// The snapshot's file set: equal stamps mean the same files, within one
    /// process. A different stamp may hold the same files. 0 for a snapshot
    /// that holds no file.
    pub stamp: u64,
}

/// Size ranges a file can fall in: [`range_of`] of the largest size.
const RANGES: usize = 488;

/// One snapshot's files by size range, and its stamp.
#[derive(Clone, Debug)]
struct SnapshotSizes {
    files: usize,
    by_range: [u32; RANGES],
    stamp: u64,
}

/// A table's data files by `(snapshot, path)`. It reads as the map; it changes
/// only through [`Self::insert`], [`Self::remove`] and [`Self::retain`], which
/// keep the counts by size.
#[derive(Clone, Debug, Default)]
pub struct DataFiles {
    files: SharedMap<FileKey, Arc<FileEntry>>,
    /// How many files of each snapshot fall in each size range ([`range_of`]),
    /// and its stamp, replaced by every change to its files. A snapshot with no
    /// file is absent. A copy of the map shares each snapshot's counts until one
    /// of the two changes them.
    sizes: SharedMap<Arc<str>, Arc<SnapshotSizes>>,
}

impl PartialEq for DataFiles {
    fn eq(&self, other: &Self) -> bool {
        // The counts and stamps follow from the files.
        self.files == other.files
    }
}

impl Eq for DataFiles {}

impl Deref for DataFiles {
    type Target = SharedMap<FileKey, Arc<FileEntry>>;

    fn deref(&self) -> &Self::Target {
        &self.files
    }
}

impl<'a> IntoIterator for &'a DataFiles {
    type Item = (&'a FileKey, &'a Arc<FileEntry>);
    type IntoIter = <&'a SharedMap<FileKey, Arc<FileEntry>> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.files.iter()
    }
}

impl FromIterator<(FileKey, Arc<FileEntry>)> for DataFiles {
    fn from_iter<I: IntoIterator<Item = (FileKey, Arc<FileEntry>)>>(entries: I) -> Self {
        let mut files = Self::default();
        for (key, entry) in entries {
            files.insert(key, entry);
        }
        files
    }
}

impl DataFiles {
    /// The files, as the map they are kept in.
    #[must_use]
    pub fn as_map(&self) -> &SharedMap<FileKey, Arc<FileEntry>> {
        &self.files
    }

    /// Add or replace the file at `key`, returning the entry it replaced.
    pub fn insert(&mut self, key: FileKey, entry: Arc<FileEntry>) -> Option<Arc<FileEntry>> {
        let added = usize::from(range_of(entry.size));
        let snapshot = Arc::clone(&key.0);
        let replaced = self.files.insert(key, entry);
        let sizes = Arc::make_mut(self.sizes.entry(snapshot).or_insert_with(|| {
            Arc::new(SnapshotSizes {
                files: 0,
                by_range: [0; RANGES],
                stamp: 0,
            })
        }));
        if let Some(replaced) = &replaced {
            let range = usize::from(range_of(replaced.size));
            sizes.by_range[range] = sizes.by_range[range].saturating_sub(1);
            sizes.files = sizes.files.saturating_sub(1);
        }
        sizes.by_range[added] = sizes.by_range[added].saturating_add(1);
        sizes.files += 1;
        sizes.stamp = next_stamp();
        replaced
    }

    /// Remove the file at `key`, returning its entry.
    pub fn remove(&mut self, key: &FileKey) -> Option<Arc<FileEntry>> {
        let removed = self.files.remove(key)?;
        let range = usize::from(range_of(removed.size));
        let emptied = if let Some(sizes) = self.sizes.get_mut(&key.0) {
            let sizes = Arc::make_mut(sizes);
            sizes.by_range[range] = sizes.by_range[range].saturating_sub(1);
            sizes.files = sizes.files.saturating_sub(1);
            sizes.stamp = next_stamp();
            sizes.files == 0
        } else {
            // Every file was counted when it was added.
            debug_assert!(false, "a file of snapshot {} was never counted", key.0);
            false
        };
        if emptied {
            self.sizes.remove(&key.0);
        }
        Some(removed)
    }

    /// Remove the files `keep` refuses. The files it keeps stay shared with
    /// copies of the map.
    pub fn retain(&mut self, mut keep: impl FnMut(&FileKey, &Arc<FileEntry>) -> bool) {
        let refused: Vec<FileKey> = self
            .files
            .iter()
            .filter(|(key, entry)| !keep(key, entry))
            .map(|(key, _)| key.clone())
            .collect();
        for key in refused {
            self.remove(&key);
        }
    }

    /// The first snapshot, in the map's order, that holds a file at `path`:
    /// one lookup per snapshot with files, however many files they hold.
    #[must_use]
    pub fn first_snapshot_with(&self, path: &str) -> Option<&Arc<str>> {
        let mut key: FileKey = (Arc::from(""), Arc::from(path));
        self.sizes.keys().find(|snapshot| {
            key.0 = Arc::clone(snapshot);
            self.files.contains_key(&key)
        })
    }

    /// How many files of `snapshot` are below `size` bytes.
    #[must_use]
    pub fn files_below(&self, snapshot: &str, size: u64) -> FilesBelow {
        let Some(sizes) = self.sizes.get(snapshot) else {
            return FilesBelow {
                at_least: 0,
                at_most: 0,
                stamp: 0,
            };
        };
        let size = i64::try_from(size).unwrap_or(i64::MAX);
        let boundary = usize::from(range_of(size));
        let boundary_exact = range_start(range_of(size)) == u64::try_from(size).unwrap_or(0);
        let below: usize = sizes.by_range[..boundary]
            .iter()
            .map(|count| usize::try_from(*count).unwrap_or(usize::MAX))
            .sum();
        let at_boundary = if boundary_exact {
            0
        } else {
            usize::try_from(sizes.by_range[boundary]).unwrap_or(usize::MAX)
        };
        FilesBelow {
            at_least: below,
            at_most: below + at_boundary,
            stamp: sizes.stamp,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(size: i64) -> Arc<FileEntry> {
        Arc::new(FileEntry {
            size,
            ..FileEntry::default()
        })
    }

    fn key(snapshot: &str, path: &str) -> FileKey {
        (Arc::from(snapshot), Arc::from(path))
    }

    /// The count, against a direct count of the files: `at_least` counts only
    /// files below the size, `at_most` every one below it, and the two differ
    /// by no more than the files of the size's own range.
    fn check(files: &DataFiles, snapshot: &str, size: u64) {
        let below = files
            .iter()
            .filter(|((of, _), entry)| {
                of.as_ref() == snapshot && u64::try_from(entry.size).unwrap_or(0) < size
            })
            .count();
        let counted = files.files_below(snapshot, size);
        assert_eq!(
            counted.stamp == 0,
            files.keys().all(|(of, _)| of.as_ref() != snapshot),
            "snapshot {snapshot}: stamp {} though it holds {below} files below {size}",
            counted.stamp
        );
        assert!(
            counted.at_least <= below && below <= counted.at_most,
            "snapshot {snapshot}, below {size}: {below} files, counted {counted:?}"
        );
        let in_range = files
            .iter()
            .filter(|((of, _), entry)| {
                of.as_ref() == snapshot
                    && range_of(entry.size) == range_of(i64::try_from(size).unwrap_or(i64::MAX))
            })
            .count();
        assert!(counted.at_most - counted.at_least <= in_range);
    }

    #[test]
    fn ranges_cover_sizes_in_order_and_start_where_they_say() {
        let mut previous = 0;
        for size in (0..4096).chain([1 << 20, (1 << 20) + 1, 3 << 30, i64::MAX]) {
            let range = range_of(size);
            assert!(range >= previous, "range of {size} went down");
            previous = range;
            let start = range_start(range);
            assert!(
                start <= u64::try_from(size).expect("non-negative"),
                "range {range} starts at {start}, after {size}"
            );
            assert_eq!(
                range_of(i64::try_from(start).expect("fits")),
                range,
                "range {range} starts at {start}"
            );
        }
        assert_eq!(range_of(-1), 0);
        assert_eq!(
            usize::from(range_of(i64::MAX)),
            RANGES - 1,
            "the largest size has the last range"
        );
    }

    #[test]
    fn the_size_that_starts_a_range_counts_exactly() {
        let mut files = DataFiles::default();
        files.insert(key("s", "a"), entry(1 << 20));
        files.insert(key("s", "b"), entry((1 << 20) - 1));
        let below = files.files_below("s", 1 << 20);
        assert_eq!((below.at_least, below.at_most), (1, 1));
    }

    /// A seeded run of inserts, replacements, removes and retains over a few
    /// snapshots: after every step, each snapshot's count agrees with a direct
    /// count, and a change to a snapshot's files changes its stamp only.
    #[test]
    fn counts_follow_every_change() {
        let seed: u64 = std::env::var("DATA_FILES_SEED")
            .ok()
            .and_then(|seed| seed.parse().ok())
            .unwrap_or(0x5eed_f11e);
        eprintln!("seed {seed}");
        let mut state = seed;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let snapshots = ["s0", "s1", "s2"];
        let mut files = DataFiles::default();
        for step in 0..5_000 {
            let snapshot = snapshots[usize::try_from(next(3)).expect("small")];
            let path = format!("f{}", next(40));
            let before: Vec<u64> = snapshots
                .iter()
                .map(|s| files.files_below(s, 1).stamp)
                .collect();
            match next(10) {
                0..=5 => {
                    let size = i64::try_from(next(1 << 26)).expect("fits");
                    files.insert(key(snapshot, &path), entry(size));
                }
                6..=8 => {
                    files.remove(&key(snapshot, &path));
                }
                _ => {
                    let cut = format!("f{}", next(40));
                    files.retain(|(of, path), _| {
                        of.as_ref() != snapshot || path.as_ref() < cut.as_str()
                    });
                }
            }
            for (other, stamp) in snapshots.iter().zip(before) {
                if *other != snapshot {
                    assert_eq!(
                        files.files_below(other, 1).stamp,
                        stamp,
                        "step {step}: a change to {snapshot} changed {other}'s stamp"
                    );
                }
                for size in [0, 1, 1000, 1 << 20, 3 << 20, 1 << 25, u64::MAX] {
                    check(&files, other, size);
                }
            }
            for path in (0..40).map(|n| format!("f{n}")) {
                assert_eq!(
                    files.first_snapshot_with(&path),
                    files
                        .keys()
                        .find(|(_, held)| held.as_ref() == path)
                        .map(|(of, _)| of),
                    "step {step}: the first snapshot with {path}"
                );
            }
            let copy = files.clone();
            assert_eq!(copy, files);
        }
    }

    #[test]
    fn a_change_replaces_the_stamp_and_a_copy_keeps_the_old_one() {
        let mut files = DataFiles::default();
        files.insert(key("s", "a"), entry(10));
        let before = files.clone();
        files.insert(key("s", "b"), entry(10));
        let old = before.files_below("s", 100);
        let new = files.files_below("s", 100);
        assert_ne!(old.stamp, new.stamp);
        assert_eq!((old.at_most, new.at_most), (1, 2));
        files.remove(&key("s", "a"));
        files.remove(&key("s", "b"));
        assert_eq!(
            files.files_below("s", 100),
            FilesBelow {
                at_least: 0,
                at_most: 0,
                stamp: 0
            },
            "an emptied snapshot counts nothing"
        );
    }
}
