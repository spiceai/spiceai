// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Which cluster executor a step acts on: by position, by name, or by its
//! role for a dataset in the object-native metastore, read from the
//! dataset's writer lease in the state location.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::Value;

use super::Instance;
use crate::script::ExecutorRef;

/// The executor `r` names now.
pub(super) fn resolve(instance: &Instance, r: &ExecutorRef) -> Result<usize> {
    let count = instance.executors.len();
    match r {
        ExecutorRef::Index(n) => {
            ensure!(*n < count, "no executor {n}; this instance has {count}");
            Ok(*n)
        }
        ExecutorRef::Named(name) => instance
            .named_executors
            .get(name)
            .copied()
            .with_context(|| format!("no executor is named '{name}'; name one with `as: {name}`")),
        ExecutorRef::Writer(dataset) => writer(instance, dataset)?
            .with_context(|| format!("no executor holds the writer lease of dataset '{dataset}'")),
        ExecutorRef::Replica(dataset) => {
            let writer = writer(instance, dataset)?;
            (0..instance.active_executors)
                .find(|&n| Some(n) != writer && serves(instance, n))
                .with_context(|| {
                    format!("no running executor serves dataset '{dataset}' as a replica")
                })
        }
    }
}

/// Waits until the writer lease of `dataset` is held by a running executor
/// that is not paused and is not `not`, and returns it.
pub(super) async fn wait_writer(
    instance: &Instance,
    dataset: &str,
    not: Option<&ExecutorRef>,
    timeout: Duration,
) -> Result<usize> {
    let avoid = not.map(|r| resolve(instance, r)).transpose()?;
    let started = Instant::now();
    loop {
        let holder = writer(instance, dataset)?;
        if let Some(n) = holder
            && Some(n) != avoid
            && serves(instance, n)
        {
            return Ok(n);
        }
        if started.elapsed() >= timeout {
            bail!(
                "after {timeout:?} the writer lease of dataset '{dataset}' is held by {}{}",
                holder.map_or("no executor".to_string(), |n| format!("executor {n}")),
                avoid.map_or(String::new(), |n| format!(
                    ", and must move off executor {n}"
                ))
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Whether executor `n` was started, not killed or stopped since, and is not
/// paused.
fn serves(instance: &Instance, n: usize) -> bool {
    let executor = &instance.executors[n];
    executor.has_process() && !executor.is_paused()
}

/// The executor that holds the writer lease of `dataset`, or `None` when no
/// lease names one of this instance's executors.
fn writer(instance: &Instance, dataset: &str) -> Result<Option<usize>> {
    let root = state_root(&instance.spicepod)?;
    let Some(lease) = dataset_lease(&root, dataset)? else {
        return Ok(None);
    };
    let text = std::fs::read_to_string(&lease)
        .with_context(|| format!("Failed to read {}", lease.display()))?;
    let holder =
        lease_holder(&text).with_context(|| format!("{} names no holder", lease.display()))?;
    Ok(executor_of_identity(&holder, instance.executors.len()))
}

/// The local directory of `runtime.state.location`.
fn state_root(spicepod: &Value) -> Result<PathBuf> {
    let location = spicepod
        .pointer("/runtime/state/location")
        .and_then(Value::as_str)
        .context(
            "an executor role needs `runtime.state.location`: run the script's object-native variant",
        )?;
    let path = location.strip_prefix("file://").ok_or_else(|| {
        anyhow!(
            "an executor role reads the lease from a `file://` state location, not '{location}'"
        )
    })?;
    Ok(PathBuf::from(path))
}

/// The writer lease file of the newest folder of `dataset`. A dataset's
/// folder is `<name>-<UUIDv7>`, so the newest sorts last.
fn dataset_lease(root: &Path, dataset: &str) -> Result<Option<PathBuf>> {
    let datasets = root.join("cayenne/v1/datasets");
    let entries = match std::fs::read_dir(&datasets) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("Failed to list {}", datasets.display())),
    };
    let prefix = format!("{dataset}-");
    let mut folders: Vec<String> = entries
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| is_folder_of(name, &prefix))
        .collect();
    folders.sort();
    Ok(folders
        .pop()
        .map(|folder| datasets.join(folder).join("leases/writer.json"))
        .filter(|lease| lease.exists()))
}

/// Whether `folder` is `<prefix><UUID>`: the suffix is a UUID, so a dataset
/// named `a` is not matched by the folder of a dataset named `a-b`.
fn is_folder_of(folder: &str, prefix: &str) -> bool {
    folder.strip_prefix(prefix).is_some_and(|rest| {
        rest.len() == 36 && rest.chars().all(|c| c == '-' || c.is_ascii_hexdigit())
    })
}

fn lease_holder(text: &str) -> Option<String> {
    let lease: Value = serde_json::from_str(text).ok()?;
    lease
        .get("holder-identity")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// The executor a `SPICE_INSTANCE_ID` belongs to: the runner names an
/// executor's identity `<instance>-executor-<n>`, or `<instance>-executor`
/// when there is only one.
fn executor_of_identity(identity: &str, executors: usize) -> Option<usize> {
    if executors == 1 && identity.ends_with("-executor") {
        return Some(0);
    }
    let (_, n) = identity.rsplit_once("-executor-")?;
    n.parse().ok().filter(|&n| n < executors)
}

#[cfg(test)]
mod tests {
    use super::{executor_of_identity, is_folder_of, lease_holder};

    #[test]
    fn an_identity_names_its_executor() {
        assert_eq!(executor_of_identity("run-0-executor-1", 2), Some(1));
        assert_eq!(executor_of_identity("run-0-executor-12", 13), Some(12));
        assert_eq!(executor_of_identity("run-0-executor", 1), Some(0));
        assert_eq!(executor_of_identity("run-0-executor-2", 2), None);
        assert_eq!(executor_of_identity("run-0", 2), None);
        assert_eq!(executor_of_identity("run-0-sidecar", 2), None);
    }

    #[test]
    fn a_folder_belongs_to_its_dataset_only() {
        let uuid = "01a2a4e6-7654-7db3-a100-a5b8e55b2b30";
        assert!(is_folder_of(&format!("acct-{uuid}"), "acct-"));
        assert!(!is_folder_of(&format!("acct-b-{uuid}"), "acct-"));
        assert!(!is_folder_of("acct-notauuid", "acct-"));
    }

    #[test]
    fn a_lease_names_its_holder() {
        let text =
            r#"{ "format-version": 1, "holder-identity": "r-0-executor-0", "generation": 3 }"#;
        assert_eq!(lease_holder(text).as_deref(), Some("r-0-executor-0"));
        assert_eq!(lease_holder(r#"{ "generation": 3 }"#), None);
    }
}
