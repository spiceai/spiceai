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
    let deadline = Instant::now() + timeout;
    let mut attempts = 0_u64;
    while Instant::now() < deadline {
        attempts += 1;
        spiced.pause().await?;
        match wanted_moment(pattern, locked).await {
            Ok(Some(Probe { files, held })) => {
                return Ok(format!(
                    "paused at attempt {attempts}, {}",
                    if held.is_empty() {
                        format!("none of {files} lock files locked")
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

/// The files a pattern matched at one moment, and which of them were locked.
#[derive(Debug, PartialEq, Eq)]
struct Probe {
    files: usize,
    held: Vec<PathBuf>,
}

/// What a probe found, when that is what was asked for and stays so; `None`
/// when it is not.
async fn wanted_moment(pattern: &Path, locked: bool) -> Result<Option<Probe>> {
    tokio::time::sleep(SETTLE).await;
    let first = probe(pattern).await?;
    if first.held.is_empty() == locked {
        return Ok(None);
    }
    for _ in 0..CONFIRMATIONS {
        tokio::time::sleep(CONFIRM_EVERY).await;
        if probe(pattern).await?.held != first.held {
            return Ok(None);
        }
    }
    Ok(Some(first))
}

/// Lists the files each time: `spiced` creates a lock file with the first
/// object it guards, which may be after the search for a moment began.
async fn probe(pattern: &Path) -> Result<Probe> {
    let pattern = pattern.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let files = matching_files(&pattern)?;
        ensure!(
            !files.is_empty(),
            "no lock file matches '{}'",
            pattern.display()
        );
        Ok(Probe {
            held: locked_files(&files)?,
            files: files.len(),
        })
    })
    .await?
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
        let pattern = dir.path().join("*#0");
        let [a, b] = ["a#0", "b#0"].map(|name| dir.path().join(name));
        let found = |files: usize, held: &[&PathBuf]| {
            Some(Probe {
                files,
                held: held.iter().map(|&file| file.clone()).collect(),
            })
        };
        assert_eq!(
            wanted_moment(&pattern, false)
                .await
                .expect_err("nothing to probe")
                .to_string(),
            format!("no lock file matches '{}'", pattern.display())
        );
        for file in [&a, &b] {
            std::fs::write(file, "").expect("file");
        }
        assert_eq!(wanted_moment(&pattern, true).await.expect("probe"), None);
        assert_eq!(
            wanted_moment(&pattern, false).await.expect("probe"),
            found(2, &[])
        );
        let holder = File::open(&b).expect("open");
        holder.lock().expect("lock");
        assert_eq!(
            wanted_moment(&pattern, true).await.expect("probe"),
            found(2, &[&b])
        );
        assert_eq!(wanted_moment(&pattern, false).await.expect("probe"), None);
        // A shared holder counts: it stops an exclusive one too.
        holder.unlock().expect("unlock");
        holder.lock_shared().expect("lock shared");
        assert_eq!(
            wanted_moment(&pattern, true).await.expect("probe"),
            found(2, &[&b])
        );
    }

    /// The lock appears only once the search has begun, on a file that did not
    /// exist when it did.
    #[tokio::test]
    async fn a_lock_file_created_during_the_search_is_found() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("temp dir");
        let binary = dir.path().join("sleeping-spiced");
        std::fs::write(&binary, "#!/bin/sh\nexec sleep 60\n").expect("write the stand-in");
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))
            .expect("make the stand-in executable");
        let instance = dir.path().join("instance");
        std::fs::create_dir(&instance).expect("instance directory");
        let mut spiced = Spiced::new(binary, instance, std::collections::BTreeMap::new())
            .expect("create the instance");
        spiced.start("version: v1\n").expect("start the stand-in");

        let pattern = dir.path().join("*#0");
        std::fs::write(dir.path().join("a#0"), "").expect("file");
        let created = dir.path().join("b#0");
        // `join!` polls the search first, so it begins before the file exists.
        let (found, _holder) = tokio::join!(
            pause_at_lock(&mut spiced, &pattern, true, Duration::from_secs(10)),
            async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let holder = File::create(&created).expect("create");
                holder.lock().expect("lock");
                holder
            }
        );
        spiced.kill(false).await.expect("kill the stand-in");
        let found = found.expect("a pause while the new file is locked");
        assert!(
            found.ends_with(&format!("with {} locked throughout", created.display())),
            "{found}"
        );
    }
}
