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
//! files), plus `BUILD` (the workspace commit) and `engine.diff` (uncommitted
//! changes to the engine crate and the lockfile, empty on a clean tree). Its
//! hash is the first 8 hex digits of SHA-256 over each file in path order as
//! `path NUL contents NUL`; `cache-bench report` recomputes it from a snapshot
//! directory the same way.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

use sha2::{Digest, Sha256};

type BuildResult<T> = Result<T, Box<dyn std::error::Error>>;

fn main() -> BuildResult<()> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let out = PathBuf::from(env::var("OUT_DIR")?);
    let workspace = root.join("../..");

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    walk(&root, &root, &mut files)?;
    println!("cargo:rerun-if-changed={}", root.display());

    let head = git(&workspace, &["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_string());
    let diff = git(
        &workspace,
        &[
            "diff",
            "HEAD",
            "--",
            "crates/vortex",
            "Cargo.toml",
            "Cargo.lock",
        ],
    )
    .unwrap_or_default();
    let build = out.join("BUILD");
    fs::write(&build, format!("git_head={}\n", head.trim()))?;
    let engine = out.join("engine.diff");
    fs::write(&engine, &diff)?;
    files.push(("BUILD".to_string(), build));
    files.push(("engine.diff".to_string(), engine));
    files.sort();

    for dep in ["crates/vortex", "Cargo.toml", "Cargo.lock"] {
        println!("cargo:rerun-if-changed={}", workspace.join(dep).display());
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
