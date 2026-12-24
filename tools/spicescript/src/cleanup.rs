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

//! What this runner started and has not yet torn down: source containers,
//! `spiced` processes, and the directories base releases are unpacked into. A
//! script removes them as it ends; this is for the ways a run can end early. A
//! container dropped while still running (a failed start, a panic, a cancelled
//! future) is removed in its `Drop`, and SIGINT or SIGTERM removes everything
//! still here before the runner exits. Only SIGKILL escapes both; the next
//! runner's reaper (`reap.rs`) covers its processes and containers, and a base
//! release's directory stays in `RUNNER_TEMP`, which the runner empties after
//! each job, or in the system temporary directory.
//!
//! The removals here use the `docker` CLI synchronously, since they run in
//! `Drop` and after a signal, where no async runtime can be relied on.

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        LazyLock,
        atomic::{AtomicBool, Ordering},
    },
};

use nix::{sys::signal::Signal, unistd::Pid};
use parking_lot::Mutex;

/// A live container's name and the network it joined.
type ContainerInfo = (String, Option<String>);

/// Live containers by id.
static CONTAINERS: LazyLock<Mutex<HashMap<String, ContainerInfo>>> = LazyLock::new(Mutex::default);
/// Live `spiced` processes: pid to the HTTP port that identifies them.
static PROCESSES: LazyLock<Mutex<HashMap<u32, u16>>> = LazyLock::new(Mutex::default);
/// Directories base releases were unpacked into.
static DIRS: LazyLock<Dirs> = LazyLock::new(Dirs::default);
/// `--keep`: leave source containers running, whatever ends the run.
static KEEP_CONTAINERS: AtomicBool = AtomicBool::new(false);
/// Set once a signal has started the teardown: scripts still running may go
/// on starting containers and processes until the runner exits, and those are
/// removed as they start rather than missed.
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

/// Whether a signal has started the teardown: nothing new should start.
pub fn shutting_down() -> bool {
    SHUTTING_DOWN.load(Ordering::SeqCst)
}

/// Returns at once unless a signal has started the teardown; then never, since
/// that teardown ends in the runner's exit (130 or 143). A run awaits this
/// before it returns, so that exit is not overtaken by the run's own.
pub async fn exit_with_teardown() {
    if shutting_down() {
        std::future::pending::<()>().await;
    }
}

pub fn keep_containers() {
    KEEP_CONTAINERS.store(true, Ordering::Relaxed);
}

/// Whether `--keep` asked for containers to be left running.
pub fn keeping_containers() -> bool {
    KEEP_CONTAINERS.load(Ordering::Relaxed)
}

pub fn track_container(id: &str, name: &str, network: Option<&str>) {
    CONTAINERS.lock().insert(
        id.to_string(),
        (name.to_string(), network.map(str::to_string)),
    );
    if SHUTTING_DOWN.load(Ordering::SeqCst) {
        remove_if_tracked(id);
    }
}

/// Forgets a container the runner removed itself.
pub fn untrack_container(id: &str) {
    CONTAINERS.lock().remove(id);
}

/// Removes a container that is still tracked (and its network, once empty),
/// unless containers are kept. For `Drop`.
pub fn remove_if_tracked(id: &str) {
    if KEEP_CONTAINERS.load(Ordering::Relaxed) {
        return;
    }
    let Some((name, network)) = CONTAINERS.lock().remove(id) else {
        return;
    };
    remove_container(&name, network.as_deref());
}

pub fn track_process(pid: u32, http_port: u16) {
    // Registered before the check, as containers are: a teardown that set the
    // flag either drains this entry or is seen here, never neither.
    PROCESSES.lock().insert(pid, http_port);
    if SHUTTING_DOWN.load(Ordering::SeqCst)
        && PROCESSES.lock().remove(&pid).is_some()
        && let Ok(raw) = i32::try_from(pid)
    {
        let _ = nix::sys::signal::kill(Pid::from_raw(raw), Signal::SIGKILL);
    }
}

pub fn untrack_process(pid: u32) {
    PROCESSES.lock().remove(&pid);
}

/// Directories of this run's own, each removed once: by its owner through
/// [`Dirs::remove`], or by a signal's teardown through [`Dirs::remove_all`],
/// whichever comes first. The lock is held while removing, so the two never
/// walk one directory together, and a teardown waits for a removal in progress
/// rather than exiting halfway through it.
#[derive(Default)]
struct Dirs(Mutex<HashSet<PathBuf>>);

impl Dirs {
    fn track(&self, path: &Path) {
        self.0.lock().insert(path.to_path_buf());
    }

    /// Removes `path` unless the teardown already did. A directory that could
    /// not be removed stays tracked, so a teardown tries again.
    fn remove(&self, path: &Path) -> std::io::Result<()> {
        let mut dirs = self.0.lock();
        if dirs.contains(path) {
            remove_dir(path)?;
            dirs.remove(path);
        }
        Ok(())
    }

    /// Removes every tracked directory, and returns those that could not be.
    fn remove_all(&self) -> Vec<(PathBuf, std::io::Error)> {
        remove_each(&mut self.0.lock())
    }

    /// [`Dirs::remove_all`], or `None` without waiting while a removal is in
    /// progress.
    fn try_remove_all(&self) -> Option<Vec<(PathBuf, std::io::Error)>> {
        self.0.try_lock().map(|mut dirs| remove_each(&mut dirs))
    }
}

/// Removes each directory in `dirs`, keeping those that could not be removed,
/// and returns them with why.
fn remove_each(dirs: &mut HashSet<PathBuf>) -> Vec<(PathBuf, std::io::Error)> {
    let mut failed = Vec::new();
    dirs.retain(|path| match remove_dir(path) {
        Ok(()) => false,
        Err(e) => {
            failed.push((path.clone(), e));
            true
        }
    });
    failed
}

/// `remove_dir_all`, where a directory already gone counts as removed. It
/// follows no symbolic link, so it removes nothing outside `path`.
fn remove_dir(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Registers a directory of this run's own: [`remove_dir_now`] removes it, or
/// a signal's teardown does, just before the runner exits.
pub fn track_dir(path: &Path) {
    DIRS.track(path);
}

/// Removes a directory [`track_dir`] registered, unless a signal's teardown
/// already removed it.
pub fn remove_dir_now(path: &Path) -> std::io::Result<()> {
    DIRS.remove(path)
}

/// Says which tracked directories could not be removed.
fn report_dirs_left(failed: Vec<(PathBuf, std::io::Error)>) {
    for (path, e) in failed {
        eprintln!("warning: could not remove {}: {e}", path.display());
    }
}

fn remove_container(name: &str, network: Option<&str>) {
    let _ = Command::new("docker")
        .args(["rm", "-f", "-v", name])
        .output();
    // Fails while another container is still on it; the last one removes it.
    if let Some(network) = network {
        let _ = Command::new("docker")
            .args(["network", "rm", network])
            .output();
    }
}

/// Kills every tracked `spiced`, then removes every tracked container and
/// directory: what a signal leaves to do.
fn remove_all() {
    // Registered before draining, so nothing registered later is missed.
    SHUTTING_DOWN.store(true, Ordering::SeqCst);
    let processes: Vec<(u32, u16)> = PROCESSES.lock().drain().collect();
    for (pid, port) in processes {
        let Ok(raw) = i32::try_from(pid) else {
            continue;
        };
        // Only the process this runner started, not one that reused its pid.
        if crate::reap::command_line(raw).is_some_and(|c| crate::spiced::serves_http_on(&c, port)) {
            let _ = nix::sys::signal::kill(Pid::from_raw(raw), Signal::SIGKILL);
        }
    }
    if !KEEP_CONTAINERS.load(Ordering::Relaxed) {
        let containers: Vec<ContainerInfo> = CONTAINERS.lock().drain().map(|(_, v)| v).collect();
        for (name, network) in &containers {
            remove_container(name, network.as_deref());
        }
        // A container whose create request was in flight when the drain ran is
        // tracked by nobody; give such requests a moment, then sweep by name.
        std::thread::sleep(std::time::Duration::from_millis(500));
        if let Ok(me) = i32::try_from(std::process::id()) {
            crate::reap::remove_own_docker(me);
        }
    }
    // Last, whatever `--keep` says, just before the runner exits: until then a
    // script still running may start the binary in one, and a removed
    // directory's name is free for another user of a shared temporary
    // directory to take.
    report_dirs_left(DIRS.remove_all());
}

/// On SIGINT or SIGTERM, tears down what is left and exits (130 or 143); a
/// second signal exits at once.
pub fn install_signal_handler() {
    tokio::spawn(async {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) else {
            eprintln!(
                "warning: could not install signal handlers; an interrupted run leaves its containers to the next run's reaper, and its base releases in the temporary directory"
            );
            return;
        };
        let code = tokio::select! {
            _ = interrupt.recv() => 130,
            _ = terminate.recv() => 143,
        };
        eprintln!(
            "interrupted: stopping this run's spiced processes and removing its containers (signal again to exit at once)"
        );
        // Before a second signal can remove anything: from here on nothing new
        // starts, and a base release fetch stops.
        SHUTTING_DOWN.store(true, Ordering::SeqCst);
        tokio::spawn(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            // Unlike containers, these take milliseconds; but a removal already
            // in progress is not waited for.
            if let Some(failed) = DIRS.try_remove_all() {
                report_dirs_left(failed);
            }
            std::process::exit(code);
        });
        let _ = tokio::task::spawn_blocking(remove_all).await;
        std::process::exit(code);
    });
}

#[cfg(test)]
mod tests {
    use super::Dirs;

    fn release_dir(path: &std::path::Path) {
        std::fs::create_dir_all(path.join("spiced-1.2.3")).expect("dir");
        std::fs::write(path.join("spiced-1.2.3/spiced"), b"binary").expect("binary");
    }

    // A base release's directory is removed exactly once, by its owner or by a
    // signal's teardown, and nothing else is.
    #[test]
    fn a_tracked_directory_is_removed_once_by_whichever_comes_first() {
        let base = tempfile::tempdir().expect("base dir");
        let [first, second, owned, other] =
            ["first", "second", "owned", "other"].map(|name| base.path().join(name));
        for dir in [&first, &second, &owned, &other] {
            release_dir(dir);
        }
        let dirs = Dirs::default();
        dirs.track(&first);
        dirs.track(&second);
        dirs.track(&owned);

        dirs.remove(&owned).expect("owner removes it");
        assert!(!owned.exists(), "{} is removed", owned.display());
        // Its name, taken again after the owner removed it, is not the
        // teardown's to remove.
        release_dir(&owned);

        assert!(
            dirs.remove_all().is_empty(),
            "every tracked directory removed"
        );
        assert!(!first.exists(), "{} is removed", first.display());
        assert!(!second.exists(), "{} is removed", second.display());
        assert!(owned.exists(), "{} is left alone", owned.display());
        assert!(other.exists(), "{} is left alone", other.display());

        // The owner, after the teardown removed it, removes nothing.
        release_dir(&first);
        dirs.remove(&first).expect("nothing to remove");
        assert!(first.exists(), "{} is left alone", first.display());
    }

    // A directory that cannot be removed is reported and kept for the next
    // try, never dropped as if it were gone; and the second signal's removal
    // does not wait for one in progress.
    #[test]
    fn a_directory_that_cannot_be_removed_stays_tracked_and_is_reported() {
        let base = tempfile::tempdir().expect("base dir");
        // `remove_dir_all` refuses a regular file, whoever runs the test.
        let stuck = base.path().join("not-a-directory");
        std::fs::write(&stuck, b"file").expect("file");
        let dirs = Dirs::default();
        dirs.track(&stuck);

        let err = dirs.remove(&stuck).expect_err("a file is not removed");
        assert_ne!(err.kind(), std::io::ErrorKind::NotFound, "{err}");
        for _ in 0..2 {
            let failed: Vec<_> = dirs
                .remove_all()
                .into_iter()
                .map(|(path, _)| path)
                .collect();
            assert_eq!(
                failed,
                std::slice::from_ref(&stuck),
                "reported, and still tracked"
            );
        }
        assert!(stuck.exists());

        let removing = dirs.0.lock();
        assert!(
            dirs.try_remove_all().is_none(),
            "does not wait for the lock"
        );
        drop(removing);
        assert_eq!(dirs.try_remove_all().map(|failed| failed.len()), Some(1));
    }
}
