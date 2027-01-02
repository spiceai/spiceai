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

//! Common utilities for file-based object stores (FTP, SFTP, SMB, NFS).
//!
//! This module provides shared functionality to reduce code duplication across
//! network filesystem connectors.

use std::collections::HashSet;
use std::ops::Range;

use chrono::{DateTime, Utc};
use object_store::{GetRange, ListResult, ObjectMeta, path::Path};

/// Create a generic object store error for a given store type.
#[inline]
pub fn generic_error<T: Into<Box<dyn std::error::Error + Sync + Send>>>(
    store: &'static str,
    error: T,
) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: error.into(),
    }
}

/// Represents a directory entry returned from a filesystem walk.
#[derive(Debug, Clone)]
pub struct DirEntry {
    /// The name of the file or directory (not the full path).
    pub name: String,
    /// Whether this entry is a directory.
    pub is_dir: bool,
    /// File size in bytes (0 for directories).
    pub size: u64,
    /// Last modification time.
    pub last_modified: DateTime<Utc>,
}

impl DirEntry {
    /// Create a new file entry.
    #[must_use]
    pub fn file(name: String, size: u64, last_modified: DateTime<Utc>) -> Self {
        Self {
            name,
            is_dir: false,
            size,
            last_modified,
        }
    }

    /// Create a new directory entry.
    #[must_use]
    pub fn directory(name: String) -> Self {
        Self {
            name,
            is_dir: true,
            size: 0,
            last_modified: Utc::now(),
        }
    }
}

/// Build the full path for a directory entry given its parent path.
#[inline]
#[must_use]
pub fn build_full_path(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

/// The location of a listed file or directory, spelled as the server names it.
///
/// `Path::from` percent-encodes characters such as `#`, `%`, `[`, `~` and all
/// non-ASCII ones, and the server has no file by the encoded name. A name `Path`
/// cannot hold as it is (one with a control character) stays encoded, so opening it
/// fails instead of leaving the file out; [`ensure_distinct`] refuses a listing where
/// another file has that encoded name.
#[must_use]
pub fn listed_location(full_path: &str) -> Path {
    let trimmed = full_path.trim_start_matches('/');
    Path::parse(trimmed).unwrap_or_else(|_| Path::from(trimmed))
}

/// Refuse a listing in which two files share a location: both would be read as one.
///
/// # Errors
///
/// Returns an error naming the shared location.
pub fn ensure_distinct(
    store: &'static str,
    files: Vec<ObjectMeta>,
) -> object_store::Result<Vec<ObjectMeta>> {
    ensure_distinct_locations(store, files.iter().map(|file| &file.location))?;
    Ok(files)
}

fn ensure_distinct_locations<'a>(
    store: &'static str,
    locations: impl Iterator<Item = &'a Path>,
) -> object_store::Result<()> {
    let mut seen = HashSet::new();
    for location in locations {
        if !seen.insert(location) {
            return Err(generic_error(
                store,
                format!(
                    "two files or folders are listed as '{location}', because a name holds a control character or is not valid Unicode. Rename that one"
                ),
            ));
        }
    }
    Ok(())
}

/// Convert a `DirEntry` to an `ObjectMeta` for files.
#[inline]
#[must_use]
pub fn entry_to_object_meta(full_path: &str, entry: &DirEntry) -> ObjectMeta {
    ObjectMeta {
        location: listed_location(full_path),
        size: entry.size,
        last_modified: entry.last_modified,
        e_tag: None,
        version: None,
    }
}

/// Check if a directory entry name should be skipped (. or ..).
#[inline]
#[must_use]
pub fn should_skip_entry(name: &str) -> bool {
    name == "." || name == ".."
}

/// Process directory entries from a listing, returning files as `ObjectMeta`
/// and directories to add to the traversal queue.
///
/// Returns a tuple of (files, directories).
pub fn process_directory_entries(
    parent_path: &str,
    entries: impl IntoIterator<Item = DirEntry>,
) -> (Vec<ObjectMeta>, Vec<String>) {
    let mut files = Vec::new();
    let mut dirs = Vec::new();

    for entry in entries {
        if should_skip_entry(&entry.name) {
            continue;
        }

        let full_path = build_full_path(parent_path, &entry.name);

        if entry.is_dir {
            dirs.push(full_path);
        } else {
            files.push(entry_to_object_meta(&full_path, &entry));
        }
    }

    (files, dirs)
}

/// Process directory entries for a shallow listing (`list_with_delimiter`).
/// Returns a `ListResult` with objects (files) and `common_prefixes` (directories).
///
/// # Errors
///
/// Returns an error when two files, or two directories, share a location.
pub fn process_directory_entries_shallow(
    store: &'static str,
    prefix: &str,
    entries: impl IntoIterator<Item = DirEntry>,
) -> object_store::Result<ListResult> {
    let mut objects = Vec::new();
    let mut common_prefixes = Vec::new();

    for entry in entries {
        if should_skip_entry(&entry.name) {
            continue;
        }

        let full_path = build_full_path(prefix, &entry.name);

        if entry.is_dir {
            // Directory paths are stored without trailing slashes (Path normalizes them)
            common_prefixes.push(listed_location(&full_path));
        } else {
            objects.push(entry_to_object_meta(&full_path, &entry));
        }
    }

    ensure_distinct_locations(store, objects.iter().map(|object| &object.location))?;
    ensure_distinct_locations(store, common_prefixes.iter())?;
    Ok(ListResult {
        common_prefixes,
        objects,
        extensions: object_store::Extensions::default(),
    })
}

/// Resolve a `GetRange` option to a concrete byte range given the total file size.
///
/// Returns `(start, end, bytes_to_read)` where:
/// - `start` is the starting byte offset (0-indexed)
/// - `end` is the ending byte offset (exclusive)
/// - `bytes_to_read` is `end - start`
///
/// Handles all `GetRange` variants:
/// - `Bounded(range)`: Use the specified range directly
/// - `Offset(n)`: Read from byte `n` to end of file
/// - `Suffix(n)`: Read the last `n` bytes of the file
#[must_use]
pub fn resolve_range(range: Option<&GetRange>, file_size: u64) -> (u64, u64, u64) {
    match range {
        Some(GetRange::Bounded(r)) => {
            let end = r.end.min(file_size);
            let start = r.start.min(end);
            (start, end, end.saturating_sub(start))
        }
        Some(GetRange::Offset(offset)) => {
            let start = (*offset).min(file_size);
            (start, file_size, file_size.saturating_sub(start))
        }
        Some(GetRange::Suffix(n)) => {
            let start = file_size.saturating_sub(*n);
            (start, file_size, file_size.saturating_sub(start))
        }
        None => (0, file_size, file_size),
    }
}

/// Build a byte `Range` from resolved start and end offsets.
#[inline]
#[must_use]
pub fn build_byte_range(start: u64, end: u64) -> Range<u64> {
    Range { start, end }
}

/// `directory`, then each directory above it, down to `/`. All are absolute paths.
#[must_use]
pub fn directory_and_ancestors(directory: &str) -> Vec<String> {
    let mut path = directory.trim_matches('/');
    let mut directories = Vec::new();
    while !path.is_empty() {
        directories.push(format!("/{path}"));
        path = path.rsplit_once('/').map_or("", |(parent, _)| parent);
    }
    directories.push("/".to_string());
    directories
}

/// The directories to try to mount to reach `directory`: the exports in `listed` that hold it,
/// then every other directory above it, each group from the deepest up.
#[must_use]
pub fn mount_order(directory: &str, listed: &[String]) -> Vec<String> {
    let is_listed = |candidate: &String| {
        listed
            .iter()
            .any(|export| export.trim_end_matches('/') == candidate.trim_end_matches('/'))
    };
    let (mut order, others): (Vec<_>, Vec<_>) = directory_and_ancestors(directory)
        .into_iter()
        .partition(is_listed);
    order.extend(others);
    order
}

/// The path of `absolute` below `root`, starting with `/`, or `None` when it is elsewhere.
#[must_use]
pub fn path_below(root: &str, absolute: &str) -> Option<String> {
    let rest = absolute.strip_prefix(root.trim_end_matches('/'))?;
    match rest.trim_end_matches('/') {
        "" => Some("/".to_string()),
        below if below.starts_with('/') => Some(below.to_string()),
        _ => None,
    }
}

/// Read `count` bytes from `start`. A server may answer a read with fewer bytes than asked,
/// so `read_at(offset, count)` is called until all of them have arrived.
///
/// # Errors
///
/// Returns the error of `read_at`, or one saying the file ended early.
pub fn read_full(
    store: &'static str,
    start: u64,
    count: u64,
    mut read_at: impl FnMut(u64, u64) -> object_store::Result<Vec<u8>>,
) -> object_store::Result<Vec<u8>> {
    let mut data = Vec::new();
    loop {
        let received = data.len() as u64;
        if received >= count {
            return Ok(data);
        }
        let chunk = read_at(start + received, count - received)?;
        if chunk.is_empty() {
            return Err(generic_error(
                store,
                format!(
                    "the file ended after {received} of {count} bytes from offset {start}. It may have changed while it was read"
                ),
            ));
        }
        if data.is_empty() {
            data = chunk;
        } else {
            data.extend_from_slice(&chunk);
        }
    }
}

/// Create an `ObjectMeta` from basic file information.
#[must_use]
pub fn build_object_meta(location: Path, size: u64, last_modified: DateTime<Utc>) -> ObjectMeta {
    ObjectMeta {
        location,
        size,
        last_modified,
        e_tag: None,
        version: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_debug_snapshot;

    #[test]
    fn test_build_full_path() {
        assert_eq!(build_full_path("", "file.txt"), "file.txt");
        assert_eq!(build_full_path("dir", "file.txt"), "dir/file.txt");
        assert_eq!(build_full_path("a/b/c", "file.txt"), "a/b/c/file.txt");
    }

    #[test]
    fn a_listed_location_is_the_name_the_server_uses() {
        for name in [
            "100% [final]/report #2.csv",
            "budget~1 {draft}.csv",
            "a\u{f1}o 2026/donn\u{e9}es.csv",
            "already%20encoded.csv",
        ] {
            assert_eq!(listed_location(name).as_ref(), name);
            assert_eq!(listed_location(&format!("//{name}")).as_ref(), name);
        }
        assert_eq!(listed_location("bell\u{7}.csv").as_ref(), "bell%07.csv");
    }

    #[test]
    fn two_files_with_one_location_are_refused() {
        let list = |names: &[&str]| {
            let entries = names
                .iter()
                .map(|name| DirEntry::file((*name).to_string(), 1, Utc::now()));
            ensure_distinct("SMB", process_directory_entries("d", entries).0)
        };
        assert_eq!(
            list(&["Icon\r", "bell%07.csv", "a.csv"])
                .expect("three locations")
                .len(),
            3
        );
        let names = ["bell\u{7}", "bell%07"].map(ToString::to_string);
        let files = names
            .clone()
            .map(|name| DirEntry::file(name, 1, Utc::now()));
        let folders = names.map(DirEntry::directory);
        for shallow in [files, folders] {
            let err = process_directory_entries_shallow("SMB", "d", shallow)
                .expect_err("one location for two entries");
            assert!(
                err.to_string()
                    .contains("two files or folders are listed as 'd/bell%07'"),
                "{err}"
            );
        }

        // A store decodes a name that is not valid Unicode to U+FFFD.
        for (names, shared) in [
            (["bell\u{7}.csv", "bell%07.csv"], "bell%07.csv"),
            (["row\u{fffd}.csv", "row\u{fffd}.csv"], "row\u{fffd}.csv"),
        ] {
            let err = list(&names).expect_err("one location for two files");
            assert!(
                err.to_string()
                    .contains(&format!("two files or folders are listed as 'd/{shared}'")),
                "{err}"
            );
        }
    }

    #[test]
    fn test_should_skip_entry() {
        assert!(should_skip_entry("."));
        assert!(should_skip_entry(".."));
        assert!(!should_skip_entry("file.txt"));
        assert!(!should_skip_entry(".hidden"));
    }

    #[test]
    fn test_resolve_range_none() {
        let (start, end, to_read) = resolve_range(None, 1000);
        assert_eq!((start, end, to_read), (0, 1000, 1000));
    }

    #[test]
    fn test_resolve_range_bounded() {
        let range = GetRange::Bounded(100..500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (100, 500, 400));
    }

    #[test]
    fn test_resolve_range_bounded_past_end() {
        let range = GetRange::Bounded(800..1500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (800, 1000, 200));
    }

    #[test]
    fn test_resolve_range_offset() {
        let range = GetRange::Offset(500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (500, 1000, 500));
    }

    #[test]
    fn test_resolve_range_offset_past_end() {
        let range = GetRange::Offset(1500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (1000, 1000, 0));
    }

    #[test]
    fn test_resolve_range_suffix() {
        let range = GetRange::Suffix(100);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (900, 1000, 100));
    }

    #[test]
    fn test_resolve_range_suffix_larger_than_file() {
        let range = GetRange::Suffix(2000);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (0, 1000, 1000));
    }

    #[test]
    fn directories_are_tried_from_the_deepest_up() {
        assert_eq!(
            directory_and_ancestors("/exports/data/sales/"),
            ["/exports/data/sales", "/exports/data", "/exports", "/"]
        );
        assert_eq!(directory_and_ancestors("/"), ["/"]);
        assert_eq!(directory_and_ancestors(""), ["/"]);
    }

    #[test]
    fn a_listed_export_is_mounted_before_a_directory_inside_it() {
        let order = |listed: &[&str]| {
            let listed: Vec<_> = listed.iter().map(ToString::to_string).collect();
            mount_order("/exports/data/sales", &listed)
        };
        assert_eq!(
            order(&["/exports/data/", "/exports/dat", "/exports/data/sales/2024"]),
            ["/exports/data", "/exports/data/sales", "/exports", "/"]
        );
        assert_eq!(
            order(&["/", "/exports/data"]),
            ["/exports/data", "/", "/exports/data/sales", "/exports"]
        );
        assert_eq!(
            order(&[]),
            ["/exports/data/sales", "/exports/data", "/exports", "/"]
        );
    }

    #[test]
    fn a_path_is_named_from_the_root_that_holds_it() {
        for (root, absolute, below) in [
            (
                "/exports/data",
                "/exports/data/sub/a.csv",
                Some("/sub/a.csv"),
            ),
            ("/exports/data", "/exports/data/", Some("/")),
            ("/exports/data", "/exports/data", Some("/")),
            ("/", "/exports/data/a.csv", Some("/exports/data/a.csv")),
            ("/", "/", Some("/")),
            ("/exports/data", "/exports/data2/a.csv", None),
            ("/exports/data", "/exports/a.csv", None),
        ] {
            assert_eq!(
                path_below(root, absolute).as_deref(),
                below,
                "{absolute} below {root}"
            );
        }
    }

    #[test]
    fn a_short_answer_is_read_to_the_end() {
        let file: Vec<u8> = (0..=255).collect();
        let answer = |most: u64| {
            let file = &file;
            move |offset: u64, count: u64| {
                let start = usize::try_from(offset).expect("offset").min(file.len());
                let end = usize::try_from(offset + count.min(most))
                    .expect("end")
                    .min(file.len());
                Ok(file[start..end].to_vec())
            }
        };
        for most in [1, 7, 100, 256] {
            let read = |start, count| read_full("NFS", start, count, answer(most));
            assert_eq!(read(0, 256).expect("whole file"), file);
            assert_eq!(read(10, 101).expect("a range"), file[10..111]);
            assert_eq!(read(256, 0).expect("nothing"), Vec::<u8>::new());
            assert!(
                read(200, 100)
                    .expect_err("56 bytes are left")
                    .to_string()
                    .contains("the file ended after 56 of 100 bytes from offset 200"),
            );
        }
    }

    #[test]
    fn test_process_directory_entries() {
        let entries = vec![
            DirEntry::file("file1.txt".to_string(), 100, Utc::now()),
            DirEntry::directory("subdir".to_string()),
            DirEntry::file("file2.txt".to_string(), 200, Utc::now()),
            DirEntry::directory(".".to_string()),
            DirEntry::directory("..".to_string()),
        ];

        let (files, dirs) = process_directory_entries("parent", entries);

        assert_eq!(files.len(), 2);
        assert_eq!(files[0].location.to_string(), "parent/file1.txt");
        assert_eq!(files[1].location.to_string(), "parent/file2.txt");

        assert_eq!(dirs.len(), 1);
        assert_eq!(dirs[0], "parent/subdir");
    }

    #[test]
    fn test_process_directory_entries_shallow() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let entries = vec![
            DirEntry::file("file1.txt".to_string(), 100, timestamp),
            DirEntry::directory("subdir".to_string()),
            DirEntry::file("file2.csv".to_string(), 2048, timestamp),
            DirEntry::directory(".".to_string()),
            DirEntry::directory("..".to_string()),
        ];

        let result = process_directory_entries_shallow("SMB", "data", entries)
            .expect("the files have distinct locations");

        assert_debug_snapshot!(result);
    }

    #[test]
    fn test_build_object_meta() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let meta = build_object_meta(Path::from("test/file.parquet"), 4096, timestamp);

        assert_debug_snapshot!(meta);
    }

    #[test]
    fn test_dir_entry_constructors() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let file = DirEntry::file("data.csv".to_string(), 1024, timestamp);
        let dir = DirEntry::directory("subdir".to_string());

        assert_eq!(file.name, "data.csv");
        assert!(!file.is_dir);
        assert_eq!(file.size, 1024);

        assert_eq!(dir.name, "subdir");
        assert!(dir.is_dir);
        assert_eq!(dir.size, 0);
    }
}
