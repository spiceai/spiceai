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

//! Acceleration layout configuration for different accelerator types.
//!
//! This module defines how different accelerators store their data on disk.
//! File-based accelerators (`DuckDB`, `SQLite`) use a single database file,
//! while directory-based accelerators (Cayenne) use multiple directories.
//!
//! This layout information is used for:
//! - Snapshots: knowing what files/directories to copy and archive
//! - Metrics: calculating the total size of the acceleration storage

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

/// Describes the storage layout of an accelerator's data on disk.
///
/// Different accelerators store their data in different ways:
/// - File-based (`DuckDB`, `SQLite`): Single database file
/// - Directory-based (Cayenne): Multiple directories (metadata + data)
///
/// This enum is used for both snapshot operations and size metrics.
#[derive(Debug, Clone, Default)]
pub enum AccelerationLayout {
    /// No persistent storage for this accelerator (e.g., in-memory Arrow).
    #[default]
    None,

    /// Single file-based storage (e.g., `DuckDB`, `SQLite`).
    File {
        /// Path to the database file.
        path: PathBuf,
    },

    /// Directory-based storage (e.g., Cayenne).
    ///
    /// Multiple directories may be used (e.g., metadata + data directories).
    /// Each directory is stored with a prefix for archive operations.
    Directories {
        /// List of (`directory_path`, `archive_prefix`) tuples.
        /// - `directory_path`: The filesystem path
        /// - `archive_prefix`: The prefix in tar archives (e.g., "metadata/", "data/")
        dirs: Vec<(PathBuf, String)>,
    },
}

impl AccelerationLayout {
    /// Creates a file-based layout.
    #[must_use]
    pub fn file(path: PathBuf) -> Self {
        Self::File { path }
    }

    /// Creates a directory-based layout for Cayenne.
    ///
    /// # Arguments
    ///
    /// * `metadata_dir` - Path to the metadata directory
    /// * `data_dir` - Path to the data directory
    #[must_use]
    pub fn cayenne(metadata_dir: PathBuf, data_dir: PathBuf) -> Self {
        Self::Directories {
            dirs: vec![
                (metadata_dir, "metadata/".to_string()),
                (data_dir, "data/".to_string()),
            ],
        }
    }

    /// Creates a directory-based layout with custom directories.
    #[must_use]
    pub fn directories(dirs: Vec<(PathBuf, String)>) -> Self {
        Self::Directories { dirs }
    }

    /// Returns true if this layout has storage paths (i.e., not `None`).
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !matches!(self, Self::None)
    }

    /// Returns the primary path for this layout.
    ///
    /// For file-based layouts, returns the file path.
    /// For directory-based layouts, returns the first directory path.
    /// For None, returns None.
    #[must_use]
    pub fn primary_path(&self) -> Option<&PathBuf> {
        match self {
            Self::None => None,
            Self::File { path } => Some(path),
            Self::Directories { dirs } => dirs.first().map(|(p, _)| p),
        }
    }

    /// Returns the total size in bytes of all files in this layout.
    ///
    /// For file-based layouts, returns the file size.
    /// For directory-based layouts, iteratively calculates the total size of all files.
    /// For None, returns 0.
    #[must_use]
    pub fn total_size(&self) -> u64 {
        let never_cancelled = AtomicBool::new(false);
        self.total_size_with_cancel(&never_cancelled).unwrap_or(0)
    }

    /// Returns the total size in bytes of all files in this layout, returning `None` if
    /// `cancelled` becomes `true` before the walk finishes.
    #[must_use]
    pub fn total_size_with_cancel(&self, cancelled: &AtomicBool) -> Option<u64> {
        if cancelled.load(Ordering::Relaxed) {
            return None;
        }
        match self {
            Self::None => Some(0),
            Self::File { path } => Some(std::fs::metadata(path).map_or(0, |m| m.len())),
            Self::Directories { dirs } => {
                let mut total = 0u64;
                for (dir, _) in dirs {
                    total = total.saturating_add(Self::calculate_directory_size(dir, cancelled)?);
                }
                Some(total)
            }
        }
    }

    /// Iteratively calculates the total size of all files under `root`, aborting early and
    /// returning `None` if `cancelled` is set.
    ///
    /// Uses `DirEntry::file_type()` to avoid extra `stat` syscalls for subdirectories on
    /// filesystems that populate `d_type`, and performs a single metadata lookup per regular
    /// file. Non-cyclic symlinked directories are followed while checking active directory
    /// ancestors lazily so symlink cycles cannot loop indefinitely without skipping valid
    /// directory aliases.
    fn calculate_directory_size(root: &std::path::Path, cancelled: &AtomicBool) -> Option<u64> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;

        #[cfg(unix)]
        type DirId = (u64, u64);
        #[cfg(not(unix))]
        type DirId = PathBuf;

        #[cfg(unix)]
        #[expect(
            clippy::unnecessary_wraps,
            reason = "matches fallible non-Unix canonicalize signature"
        )]
        fn dir_id(meta: &std::fs::Metadata, _path: &std::path::Path) -> Option<DirId> {
            Some((meta.dev(), meta.ino()))
        }
        #[cfg(not(unix))]
        fn dir_id(_meta: &std::fs::Metadata, path: &std::path::Path) -> Option<DirId> {
            std::fs::canonicalize(path).ok()
        }

        fn is_ancestor_cycle(
            root: &std::path::Path,
            entry_path: &std::path::Path,
            target_id: &DirId,
        ) -> bool {
            for ancestor in entry_path.ancestors().skip(1) {
                if let Ok(meta) = std::fs::metadata(ancestor)
                    && let Some(ancestor_id) = dir_id(&meta, ancestor)
                    && ancestor_id == *target_id
                {
                    return true;
                }
                if ancestor == root {
                    break;
                }
            }
            false
        }

        let mut total = 0u64;
        let mut stack = vec![root.to_path_buf()];

        while let Some(path) = stack.pop() {
            if cancelled.load(Ordering::Relaxed) {
                return None;
            }
            let Ok(entries) = std::fs::read_dir(&path) else {
                continue;
            };
            for entry in entries.flatten() {
                if cancelled.load(Ordering::Relaxed) {
                    return None;
                }
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_dir() {
                    stack.push(entry.path());
                } else if file_type.is_file() {
                    total = total.saturating_add(entry.metadata().map_or(0, |m| m.len()));
                } else if file_type.is_symlink() {
                    let entry_path = entry.path();
                    let Ok(meta) = std::fs::metadata(&entry_path) else {
                        continue;
                    };
                    if meta.is_file() {
                        total = total.saturating_add(meta.len());
                    } else if meta.is_dir()
                        && let Some(target_id) = dir_id(&meta, &entry_path)
                        && !is_ancestor_cycle(root, &entry_path, &target_id)
                    {
                        stack.push(entry_path);
                    }
                }
            }
        }
        Some(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_acceleration_layout_none() {
        let layout = AccelerationLayout::None;
        assert!(!layout.is_enabled());
        assert!(layout.primary_path().is_none());
        assert_eq!(layout.total_size(), 0);
    }

    #[test]
    fn test_acceleration_layout_file() {
        let path = PathBuf::from("/data/test.db");
        let layout = AccelerationLayout::file(path.clone());
        assert!(layout.is_enabled());
        assert_eq!(layout.primary_path(), Some(&path));
    }

    #[test]
    fn test_acceleration_layout_cayenne() {
        let metadata_dir = PathBuf::from("/data/metadata");
        let data_dir = PathBuf::from("/data/data");
        let layout = AccelerationLayout::cayenne(metadata_dir.clone(), data_dir.clone());

        assert!(layout.is_enabled());
        assert_eq!(layout.primary_path(), Some(&metadata_dir));

        if let AccelerationLayout::Directories { dirs } = layout {
            assert_eq!(dirs.len(), 2);
            assert_eq!(dirs[0], (metadata_dir, "metadata/".to_string()));
            assert_eq!(dirs[1], (data_dir, "data/".to_string()));
        } else {
            panic!("Expected Directories variant");
        }
    }

    #[test]
    fn test_acceleration_layout_directories() {
        let dirs = vec![
            (PathBuf::from("/data/dir1"), "prefix1/".to_string()),
            (PathBuf::from("/data/dir2"), "prefix2/".to_string()),
        ];
        let layout = AccelerationLayout::directories(dirs.clone());

        assert!(layout.is_enabled());
        assert_eq!(layout.primary_path(), Some(&PathBuf::from("/data/dir1")));

        if let AccelerationLayout::Directories { dirs: stored_dirs } = layout {
            assert_eq!(stored_dirs, dirs);
        } else {
            panic!("Expected Directories variant");
        }
    }

    #[test]
    fn test_default_is_none() {
        let layout = AccelerationLayout::default();
        assert!(!layout.is_enabled());
    }

    #[test]
    fn test_directory_size_nested() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let meta = dir.path().join("metadata");
        let data = dir.path().join("data");
        let nested = data.join("sub1").join("sub2");
        std::fs::create_dir_all(&meta).expect("create metadata dir");
        std::fs::create_dir_all(&nested).expect("create nested data dir");

        std::fs::write(meta.join("catalog.db"), vec![1u8; 100]).expect("write catalog");
        std::fs::write(data.join("a.vortex"), vec![2u8; 250]).expect("write a.vortex");
        std::fs::write(nested.join("b.vortex"), vec![3u8; 400]).expect("write b.vortex");

        let never = AtomicBool::new(false);
        assert_eq!(
            AccelerationLayout::calculate_directory_size(&meta, &never),
            Some(100)
        );
        assert_eq!(
            AccelerationLayout::calculate_directory_size(&data, &never),
            Some(650)
        );
        assert_eq!(
            AccelerationLayout::calculate_directory_size(
                &dir.path().join("does-not-exist"),
                &never
            ),
            Some(0)
        );

        let layout = AccelerationLayout::cayenne(meta, data);
        assert_eq!(layout.total_size(), 750);
    }

    #[test]
    fn test_total_size_with_cancel_stops_early() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).expect("create data dir");
        std::fs::write(data.join("a.vortex"), vec![2u8; 250]).expect("write a.vortex");

        let layout = AccelerationLayout::directories(vec![(data, "data/".to_string())]);
        let cancelled = AtomicBool::new(true);
        assert_eq!(layout.total_size_with_cancel(&cancelled), None);
    }

    #[cfg(unix)]
    #[test]
    fn test_directory_size_follows_non_cyclic_symlink_dirs_and_breaks_cycles() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().expect("create temp dir");
        let root = dir.path().join("root");
        let external_file = dir.path().join("external.bin");
        let external_dir = dir.path().join("external_dir");
        std::fs::create_dir_all(&root).expect("create root");
        std::fs::create_dir_all(&external_dir).expect("create external dir");
        std::fs::write(root.join("real.bin"), vec![0u8; 128]).expect("write real");
        std::fs::write(&external_file, vec![0u8; 64]).expect("write external file");
        std::fs::write(external_dir.join("linked.bin"), vec![0u8; 32])
            .expect("write external dir file");
        symlink(&external_file, root.join("link.bin")).expect("symlink file");
        symlink(&external_dir, root.join("linked_dir")).expect("symlink non-cyclic dir");
        symlink(&root, root.join("loop_dir")).expect("symlink self cycle");
        symlink(&root, external_dir.join("back_loop")).expect("symlink indirect cycle");

        let never = AtomicBool::new(false);
        assert_eq!(
            AccelerationLayout::calculate_directory_size(&root, &never),
            Some(224)
        );

        // Two independent aliases to the same non-ancestor directory must both be
        // counted regardless of traversal order, while a cycle back to an ordinary
        // subdirectory must still be broken.
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).expect("create sub");
        symlink(&sub, sub.join("self_loop")).expect("symlink subdir self cycle");
        symlink(&external_dir, root.join("linked_dir_2")).expect("second alias");
        assert_eq!(
            AccelerationLayout::calculate_directory_size(&root, &never),
            Some(256)
        );
    }
}
