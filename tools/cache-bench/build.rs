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

//! Embeds the harness's own sources in the binary, so every run can write the
//! exact sources it was built from next to its results.
//!
//! The snapshot is every file of this crate (except build output and dot
//! files), plus `BUILD` (the workspace commit and `dirty=yes|no|unknown`),
//! `uncommitted.diff` (`git diff HEAD` over the whole workspace) and
//! `untracked.txt` (SHA-256, size and path of every untracked, not ignored
//! file outside `target` and data directories; files over 64 MiB by size
//! only). `dirty=unknown` means git could not answer, and `cache-bench report`
//! refuses such results. The hash is the first 8 hex digits of SHA-256 over
//! each file in path order as `path NUL contents NUL`; `cache-bench report`
//! recomputes it from a snapshot directory the same way.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

use sha2::{Digest, Sha256};

type BuildResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Untracked files larger than this are recorded by size, not content.
const HASH_LIMIT: u64 = 64 << 20;

fn main() -> BuildResult<()> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let out = PathBuf::from(env::var("OUT_DIR")?);
    let workspace = root.join("../..");

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    walk(&root, &root, &mut files)?;
    println!("cargo:rerun-if-changed={}", root.display());

    let head = git(&workspace, &["rev-parse", "HEAD"]);
    let diff = git(&workspace, &["diff", "HEAD"]);
    let untracked = git(
        &workspace,
        &["ls-files", "--others", "--exclude-standard", "-z"],
    )
    .map(|list| untracked_lines(&workspace, &list))
    .transpose()?;
    let dirty = match (&head, &diff, &untracked) {
        (Some(_), Some(d), Some(u)) if d.is_empty() && u.is_empty() => "no",
        (Some(_), Some(_), Some(_)) => "yes",
        _ => "unknown",
    };
    let head = head.unwrap_or_else(|| "unknown".to_string());
    let build = out.join("BUILD");
    fs::write(&build, format!("git_head={}\ndirty={dirty}\n", head.trim()))?;
    let uncommitted = out.join("uncommitted.diff");
    fs::write(&uncommitted, diff.unwrap_or_default())?;
    let untracked_list = out.join("untracked.txt");
    fs::write(&untracked_list, untracked.unwrap_or_default())?;
    files.push(("BUILD".to_string(), build));
    files.push(("uncommitted.diff".to_string(), uncommitted));
    files.push(("untracked.txt".to_string(), untracked_list));
    files.sort();

    // Any change in the workspace can change the diff: watch every top-level
    // entry but build output and dot directories, and git's index.
    for entry in fs::read_dir(&workspace)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with('.') && name != "target" {
            println!("cargo:rerun-if-changed={}", entry.path().display());
        }
    }
    if let Some(index_path) = git(&workspace, &["rev-parse", "--git-path", "index"]) {
        println!(
            "cargo:rerun-if-changed={}",
            workspace.join(index_path.trim()).display()
        );
    }
    if let Some(head_path) = git(&workspace, &["rev-parse", "--git-path", "HEAD"]) {
        println!(
            "cargo:rerun-if-changed={}",
            workspace.join(head_path.trim()).display()
        );
    }
    if let Some(reference) = git(&workspace, &["symbolic-ref", "-q", "HEAD"])
        && let Some(ref_path) = git(&workspace, &["rev-parse", "--git-path", reference.trim()])
    {
        println!(
            "cargo:rerun-if-changed={}",
            workspace.join(ref_path.trim()).display()
        );
    }

    let mut hasher = Sha256::new();
    for (rel, abs) in &files {
        hasher.update(rel.as_bytes());
        hasher.update([0u8]);
        hasher.update(fs::read(abs)?);
        hasher.update([0u8]);
    }
    let hash: String = hasher
        .finalize()
        .iter()
        .take(4)
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        });

    let mut code = String::new();
    writeln!(code, "pub const SRC_HASH: &str = {hash:?};")?;
    writeln!(code, "pub const GIT_HEAD: &str = {:?};", head.trim())?;
    writeln!(code, "pub static FILES: &[(&str, &[u8])] = &[")?;
    for (rel, abs) in &files {
        writeln!(
            code,
            "    ({rel:?}, include_bytes!({:?})),",
            abs.display().to_string()
        )?;
    }
    writeln!(code, "];")?;
    fs::write(out.join("sources.rs"), code)?;
    Ok(())
}

/// One line per untracked file in the NUL-separated `list`: SHA-256 (or
/// `size-only` over `HASH_LIMIT`), size and path. Build output and data
/// directories (`target`, `*data`) are left out.
fn untracked_lines(workspace: &Path, list: &str) -> BuildResult<String> {
    let mut lines = String::new();
    for rel in list.split('\0').filter(|r| !r.is_empty()) {
        if rel
            .split('/')
            .any(|c| c == "target" || c.to_ascii_lowercase().ends_with("data"))
        {
            continue;
        }
        let path = workspace.join(rel);
        let size = fs::symlink_metadata(&path)?.len();
        let digest = if size > HASH_LIMIT {
            "size-only".to_string()
        } else {
            // A dangling symlink cannot be read: its target names it instead.
            let bytes = fs::read(&path).or_else(|_| {
                fs::read_link(&path).map(|t| t.to_string_lossy().into_owned().into_bytes())
            })?;
            Sha256::digest(bytes)
                .iter()
                .fold(String::new(), |mut s, b| {
                    let _ = write!(s, "{b:02x}");
                    s
                })
        };
        writeln!(lines, "{digest} {size} {rel}")?;
    }
    Ok(lines)
}

fn walk(root: &Path, dir: &Path, files: &mut Vec<(String, PathBuf)>) -> BuildResult<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        let path = entry.path();
        if name.starts_with('.')
            || name == "target"
            || name == "__pycache__"
            || path
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("pyc"))
        {
            continue;
        }
        if entry.file_type()?.is_dir() {
            walk(root, &path, files)?;
        } else {
            let rel = path
                .strip_prefix(root)?
                .to_string_lossy()
                .replace('\\', "/");
            files.push((rel, path));
        }
    }
    Ok(())
}

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}
