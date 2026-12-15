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

//! The sources this binary was built from (embedded by `build.rs`), written
//! next to every result as `src-<hash>/`, and the hash check `report` runs on
//! such a directory.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

mod embedded {
    include!(concat!(env!("OUT_DIR"), "/sources.rs"));
}

pub use embedded::{GIT_HEAD, SRC_HASH};

/// SHA-256 of the running binary, so builds of the same sources with
/// different settings never share an identity; "unknown" if unreadable.
pub fn binary_sha256() -> &'static str {
    static SHA: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        std::env::current_exe().and_then(std::fs::read).map_or_else(
            |_| "unknown".to_string(),
            |b| {
                Sha256::digest(b).iter().fold(String::new(), |mut s, x| {
                    let _ = write!(s, "{x:02x}");
                    s
                })
            },
        )
    });
    &SHA
}

/// Starts hashing the binary while the run sets up, so its first result
/// line does not wait the whole hash.
pub fn hash_binary_in_background() {
    std::thread::spawn(|| {
        let _ = binary_sha256();
    });
}

/// This process's run id (start time and process id), written on every result
/// line so the report can tell two runs apart that share an arm and label.
pub fn run_id() -> &'static str {
    static ID: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "{}-{}",
            chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ"),
            std::process::id()
        )
    });
    &ID
}

/// Hash of a set of `(relative path, contents)` files, as `build.rs` computes it.
pub fn hash_files(files: &mut [(String, Vec<u8>)]) -> String {
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha256::new();
    for (rel, contents) in files.iter() {
        hasher.update(rel.as_bytes());
        hasher.update([0u8]);
        hasher.update(contents);
        hasher.update([0u8]);
    }
    hasher
        .finalize()
        .iter()
        .take(4)
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Writes the embedded sources to `<dir>/src-<hash>/` unless that directory
/// already holds them. Returns the snapshot directory.
pub fn write_snapshot(dir: &Path) -> Result<PathBuf> {
    let target = dir.join(format!("src-{SRC_HASH}"));
    if target.exists() {
        let found = hash_dir(&target)?;
        ensure!(
            found == SRC_HASH,
            "{} exists but its files hash to {found}, not {SRC_HASH}; move it aside",
            target.display()
        );
        return Ok(target);
    }
    let tmp = dir.join(format!(".src-{SRC_HASH}.tmp-{}", std::process::id()));
    if tmp.exists() {
        std::fs::remove_dir_all(&tmp)?;
    }
    for (rel, contents) in embedded::FILES {
        let path = tmp.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, contents).with_context(|| format!("writing {}", path.display()))?;
    }
    match std::fs::rename(&tmp, &target) {
        Ok(()) => {}
        // Another process wrote the same snapshot first.
        Err(_) if target.exists() => std::fs::remove_dir_all(&tmp)?,
        Err(e) => return Err(e.into()),
    }
    Ok(target)
}

/// Recomputes the hash of a snapshot directory from its files.
pub fn hash_dir(dir: &Path) -> Result<String> {
    let mut files = Vec::new();
    collect(dir, dir, &mut files)?;
    Ok(hash_files(&mut files))
}

fn collect(root: &Path, dir: &Path, files: &mut Vec<(String, Vec<u8>)>) -> Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect(root, &path, files)?;
        } else {
            let rel = path
                .strip_prefix(root)?
                .to_string_lossy()
                .replace('\\', "/");
            files.push((rel, std::fs::read(&path)?));
        }
    }
    Ok(())
}
