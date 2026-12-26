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

//! `pause-spiced` at a chosen moment: while `spiced` holds a lock file, or
//! while it holds none.
//!
//! A lock such as a local state location's publication lock is held for a few
//! system calls, so a pause at a random time rarely lands there. This freezes
//! the process, asks from outside whether the file is locked, and lets it run
//! again when the answer is not the one wanted. Nothing in `spiced` takes
//! part, so the state reached is one any pause of the process can reach.

use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};

use crate::spiced::Spiced;

/// How long after the freeze the lock is asked for: the signal reaches every
/// thread within it.
const SETTLE: Duration = Duration::from_millis(3);
/// The answer has to stay the same this many times, this far apart. The probe
/// cannot tell who holds a lock: a paused process holds it for good, while one
/// that runs lets it go once it has published, well within this.
const CONFIRMATIONS: usize = 10;
const CONFIRM_EVERY: Duration = Duration::from_millis(50);

/// Pauses `spiced` while a file matching `pattern` is locked, or with
/// `locked: false` while none is, and says what it found.
pub(super) async fn pause_at_lock(
    spiced: &mut Spiced,
    pattern: &Path,
    locked: bool,
    timeout: Duration,
) -> Result<String> {
    let files = matching_files(pattern)?;
    ensure!(
        !files.is_empty(),
        "no lock file matches '{}'",
        pattern.display()
    );
    let deadline = Instant::now() + timeout;
    let mut attempts = 0_u64;
    while Instant::now() < deadline {
        attempts += 1;
        spiced.pause().await?;
        match wanted_moment(&files, locked).await {
            Ok(Some(held)) => {
                return Ok(format!(
                    "paused at attempt {attempts}, {}",
                    if held.is_empty() {
                        format!("none of {} lock files locked", files.len())
                    } else {
                        format!("with {} locked throughout", names(&held))
                    }
                ));
            }
            Ok(None) => spiced.resume().await?,
            Err(error) => {
                spiced.resume().await?;
                return Err(error);
            }
        }
        // Varies, so the attempts do not keep step with a periodic writer.
        tokio::time::sleep(Duration::from_millis(2 + attempts * 7 % 19)).await;
    }
    bail!(
        "no pause in {attempts} attempts over {timeout:?} found '{}' {}",
        pattern.display(),
        if locked { "locked" } else { "unlocked" }
    )
}

/// The locked files among `files`, when that is what was asked for and stays
/// so; `None` when it is not.
async fn wanted_moment(files: &[PathBuf], locked: bool) -> Result<Option<Vec<PathBuf>>> {
    tokio::time::sleep(SETTLE).await;
    let held = locked_files(files)?;
    if held.is_empty() == locked {
        return Ok(None);
    }
    for _ in 0..CONFIRMATIONS {
        tokio::time::sleep(CONFIRM_EVERY).await;
        if locked_files(files)? != held {
            return Ok(None);
        }
    }
    Ok(Some(held))
}

fn names(files: &[PathBuf]) -> String {
    files
        .iter()
        .map(|file| file.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The files another open handle holds a lock on, exclusive or shared.
fn locked_files(files: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut held = Vec::new();
    for path in files {
        if is_locked(path)? {
            held.push(path.clone());
        }
    }
    Ok(held)
}

fn is_locked(path: &Path) -> Result<bool> {
    let file: File = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .with_context(|| format!("Failed to open lock file {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {
            file.unlock()?;
            Ok(false)
        }
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("Failed to lock {}", path.display()))
        }
    }
}

/// The files `pattern` names, sorted: an absolute path in which `*` matches
/// any run of characters within one component.
fn matching_files(pattern: &Path) -> Result<Vec<PathBuf>> {
    ensure!(
        pattern.is_absolute(),
        "a lock file's path must be absolute, not '{}'",
        pattern.display()
    );
    let mut found = vec![PathBuf::new()];
    for component in pattern.components() {
        let name = component.as_os_str().to_string_lossy();
        if !name.contains('*') {
            for path in &mut found {
                path.push(component);
            }
            continue;
        }
        let expression =
            regex::Regex::new(&format!("^{}$", regex::escape(&name).replace(r"\*", ".*")))?;
        let mut next = Vec::new();
        for directory in found.iter().filter(|path| path.is_dir()) {
            for entry in std::fs::read_dir(directory)
                .with_context(|| format!("Failed to list {}", directory.display()))?
            {
                let entry = entry?;
                if expression.is_match(&entry.file_name().to_string_lossy()) {
                    next.push(entry.path());
                }
            }
        }
        found = next;
    }
    found.retain(|path| path.is_file());
    found.sort();
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_names_files_one_component_at_a_time() {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path();
        for file in [
            "t-1/head#0",
            "t-1/head",
            "t-2/head#0",
            "t-2/leases/writer#0",
        ] {
            let path = root.join(file);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("directory");
            std::fs::write(path, "").expect("file");
        }
        let found = |pattern: &str| matching_files(&root.join(pattern)).expect("match");
        assert_eq!(
            found("t-*/head#0"),
            [root.join("t-1/head#0"), root.join("t-2/head#0")]
        );
        assert_eq!(found("t-2/*#0"), [root.join("t-2/head#0")]);
        assert_eq!(found("t-1/head"), [root.join("t-1/head")]);
        assert_eq!(found("t-3/head#0"), Vec::<PathBuf>::new());
        assert_eq!(
            matching_files(Path::new("t-1/head"))
                .expect_err("a relative path")
                .to_string(),
            "a lock file's path must be absolute, not 't-1/head'"
        );
    }

    #[tokio::test]
    async fn a_moment_is_wanted_only_while_the_lock_is_as_asked() {
        let dir = tempfile::tempdir().expect("temp dir");
        let files = ["a", "b"].map(|name| dir.path().join(name)).to_vec();
        for file in &files {
            std::fs::write(file, "").expect("file");
        }
        assert_eq!(wanted_moment(&files, true).await.expect("probe"), None);
        assert_eq!(
            wanted_moment(&files, false).await.expect("probe"),
            Some(Vec::new())
        );
        let holder = File::open(&files[1]).expect("open");
        holder.lock().expect("lock");
        assert_eq!(
            wanted_moment(&files, true).await.expect("probe"),
            Some(vec![files[1].clone()])
        );
        assert_eq!(wanted_moment(&files, false).await.expect("probe"), None);
        // A shared holder counts: it stops an exclusive one too.
        holder.unlock().expect("unlock");
        holder.lock_shared().expect("lock shared");
        assert_eq!(
            wanted_moment(&files, true).await.expect("probe"),
            Some(vec![files[1].clone()])
        );
    }
}
