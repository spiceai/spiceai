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

//! Small helpers the cache's modules share: file system calls and integer
//! conversions.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::io;
use std::ops::Bound;
use std::path::Path;

/// `n` as a `usize`, saturating where `usize` is narrower.
pub(crate) fn to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// Calls `visit` with each entry of `map` keyed by a path at `prefix` or under
/// it on a segment boundary (every entry for an empty prefix), in path order.
/// A trailing `/` of `prefix` is ignored.
pub(crate) fn visit_under<K: Borrow<str> + Ord, V>(
    map: &BTreeMap<K, V>,
    prefix: &str,
    mut visit: impl FnMut(&K, &V),
) {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        for (k, v) in map {
            visit(k, v);
        }
        return;
    }
    // Paths under `prefix` sort as `prefix` itself, then `prefix/...`, which
    // ends before `prefix0` ('0' follows '/').
    let (lower, upper) = (format!("{prefix}/"), format!("{prefix}0"));
    map.get_key_value(prefix)
        .into_iter()
        .chain(map.range::<str, _>((
            Bound::Included(lower.as_str()),
            Bound::Excluded(upper.as_str()),
        )))
        .for_each(|(k, v)| visit(k, v));
}

/// `result`, with a `NotFound` error counted as success: for removals of
/// what may already be gone.
pub(crate) fn not_found_ok(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Removes the file at `path`; a file already gone is not an error.
pub(crate) fn remove_if_exists(path: &Path) -> io::Result<()> {
    not_found_ok(std::fs::remove_file(path))
}

/// Syncs directory `dir`, so the entries created or removed in it are durable.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Opens `path` as mode `0600`. The mode given at creation is narrowed by the
/// umask, so it is set again on the open file.
#[cfg(unix)]
pub(crate) fn owner_open(
    options: &mut std::fs::OpenOptions,
    path: &Path,
) -> io::Result<std::fs::File> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
    let file = options.mode(0o600).open(path)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

/// Creates `path` (and missing parents) as mode `0700`, and sets that mode on
/// a directory that already existed.
#[cfg(unix)]
pub(crate) fn owner_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}
