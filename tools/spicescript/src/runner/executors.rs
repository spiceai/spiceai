// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Which cluster executor a step acts on: by position, by name, or by its
//! role for a dataset in the object-native metastore, read from the
//! dataset's writer lease in the state location: a local directory, or an S3
//! bucket read with the `aws` CLI and the location's own credentials.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::Value;

use super::Instance;
use crate::script::ExecutorRef;

/// The executor `r` names now.
pub(super) async fn resolve(instance: &Instance, r: &ExecutorRef) -> Result<usize> {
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
        ExecutorRef::Writer(dataset) => writer(instance, dataset)
            .await?
            .with_context(|| format!("no executor holds the writer lease of dataset '{dataset}'")),
        ExecutorRef::Replica(dataset) => {
            let writer = writer(instance, dataset).await?;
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
    let avoid = match not {
        Some(r) => Some(resolve(instance, r).await?),
        None => None,
    };
    let started = Instant::now();
    loop {
        let holder = writer(instance, dataset).await?;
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
async fn writer(instance: &Instance, dataset: &str) -> Result<Option<usize>> {
    let state = StateRoot::of(&instance.spicepod)?;
    let Some(text) = state.dataset_lease(dataset).await? else {
        return Ok(None);
    };
    let holder = lease_holder(&text)
        .with_context(|| format!("the writer lease of dataset '{dataset}' names no holder"))?;
    let identities: Vec<Option<&str>> = instance
        .executors
        .iter()
        .map(|executor| executor.instance_id())
        .collect();
    Ok(executor_of_identity(&holder, &identities))
}

/// Where `runtime.state.location` keeps the state: a local directory, or a
/// prefix of an S3 bucket with the endpoint and key its `params` name.
enum StateRoot {
    Local(PathBuf),
    S3 {
        bucket: String,
        prefix: String,
        endpoint: Option<String>,
        key: Option<String>,
        secret: Option<String>,
        region: String,
    },
}

impl StateRoot {
    fn of(spicepod: &Value) -> Result<Self> {
        let state = spicepod.pointer("/runtime/state");
        let location = state
            .and_then(|state| state.get("location"))
            .and_then(Value::as_str)
            .context(
                "an executor role needs `runtime.state.location`: run the script's object-native variant",
            )?;
        if let Some(path) = location.strip_prefix("file://") {
            return Ok(Self::Local(PathBuf::from(path)));
        }
        let rest = location.strip_prefix("s3://").ok_or_else(|| {
            anyhow!(
                "an executor role reads the lease from a `file://` or `s3://` state location, not '{location}'"
            )
        })?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let param = |name: &str| {
            state
                .and_then(|state| state.pointer(&format!("/params/{name}")))
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        Ok(Self::S3 {
            bucket: bucket.to_string(),
            prefix: prefix.trim_end_matches('/').to_string(),
            endpoint: param("s3_endpoint"),
            key: param("s3_key"),
            secret: param("s3_secret"),
            region: param("s3_region").unwrap_or_else(|| "us-east-1".to_string()),
        })
    }

    /// The writer lease of the newest folder of `dataset`, as text. A
    /// dataset's folder is `<name>-<UUIDv7>`, so the newest sorts last.
    async fn dataset_lease(&self, dataset: &str) -> Result<Option<String>> {
        let prefix = format!("{}-", folder_slug(dataset));
        let mut folders: Vec<String> = self
            .dataset_folders()
            .await?
            .into_iter()
            .filter(|name| is_folder_of(name, &prefix))
            .collect();
        folders.sort();
        let Some(folder) = folders.pop() else {
            return Ok(None);
        };
        self.read(&format!("cayenne/v1/datasets/{folder}/leases/writer.json"))
            .await
    }

    /// The names of the folders under `cayenne/v1/datasets/`.
    async fn dataset_folders(&self) -> Result<Vec<String>> {
        match self {
            Self::Local(root) => {
                let datasets = root.join("cayenne/v1/datasets");
                let entries = match std::fs::read_dir(&datasets) {
                    Ok(entries) => entries,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => {
                        return Err(e)
                            .with_context(|| format!("Failed to list {}", datasets.display()));
                    }
                };
                Ok(entries
                    .filter_map(|e| e.ok()?.file_name().into_string().ok())
                    .collect())
            }
            Self::S3 { .. } => {
                let listing = self
                    .aws(&["s3", "ls", &format!("{}/", self.url("cayenne/v1/datasets"))])
                    .await?;
                Ok(s3_ls_folders(listing.as_deref().unwrap_or_default()))
            }
        }
    }

    /// The text of the object or file at `path` under the root, or `None`
    /// when there is none.
    async fn read(&self, path: &str) -> Result<Option<String>> {
        match self {
            Self::Local(root) => {
                let file = root.join(path);
                match std::fs::read_to_string(&file) {
                    Ok(text) => Ok(Some(text)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(e).with_context(|| format!("Failed to read {}", file.display())),
                }
            }
            Self::S3 { .. } => {
                self.aws(&["s3", "cp", "--quiet", &self.url(path), "-"])
                    .await
            }
        }
    }

    fn url(&self, path: &str) -> String {
        match self {
            Self::Local(root) => root.join(path).display().to_string(),
            Self::S3 { bucket, prefix, .. } if prefix.is_empty() => format!("s3://{bucket}/{path}"),
            Self::S3 { bucket, prefix, .. } => format!("s3://{bucket}/{prefix}/{path}"),
        }
    }

    /// Runs the `aws` CLI against the bucket: its output, or `None` when the
    /// key or prefix does not exist.
    async fn aws(&self, args: &[&str]) -> Result<Option<String>> {
        let Self::S3 {
            endpoint,
            key,
            secret,
            region,
            ..
        } = self
        else {
            bail!("the `aws` CLI reads only an `s3://` state location");
        };
        let mut command = tokio::process::Command::new("aws");
        command
            .args(args)
            .env("AWS_DEFAULT_REGION", region)
            .env("AWS_EC2_METADATA_DISABLED", "true");
        if let Some(endpoint) = endpoint {
            command.args(["--endpoint-url", endpoint]);
        }
        if let Some(key) = key {
            command.env("AWS_ACCESS_KEY_ID", key);
        }
        if let Some(secret) = secret {
            command.env("AWS_SECRET_ACCESS_KEY", secret);
        }
        let out = command
            .output()
            .await
            .context("Failed to run the `aws` CLI, which reads an `s3://` state location")?;
        if out.status.success() {
            return Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned()));
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        // `aws s3 ls` of an empty prefix exits 1 with no output; `cp` of a
        // missing key reports a 404.
        if (out.status.code() == Some(1) && stderr.trim().is_empty())
            || stderr.contains("404")
            || stderr.contains("Not Found")
        {
            return Ok(None);
        }
        bail!("aws {} failed: {}", args.join(" "), stderr.trim())
    }
}

/// The folder names in an `aws s3 ls <prefix>/` listing, whose folders are
/// lines `PRE <name>/`.
fn s3_ls_folders(listing: &str) -> Vec<String> {
    listing
        .lines()
        .filter_map(|line| line.trim().strip_prefix("PRE "))
        .map(|name| name.trim_end_matches('/').to_string())
        .collect()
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

/// The executor whose `SPICE_INSTANCE_ID` is `identity`, compared whole, so an
/// executor of another instance sharing the location matches none.
fn executor_of_identity(identity: &str, identities: &[Option<&str>]) -> Option<usize> {
    identities.iter().position(|id| *id == Some(identity))
}

/// The folder name Cayenne gives a dataset before its `-<UUIDv7>` suffix: the
/// name lowercased, every character but an ASCII letter, digit or `_` replaced
/// by `-`, cut to 40 characters (`registry.rs` `slug`). Two names can share one
/// (`sales.orders`, `sales-orders`); a script names datasets that do not.
fn folder_slug(name: &str) -> String {
    let slug: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(40)
        .collect();
    if slug.is_empty() {
        "dataset".to_string()
    } else {
        slug
    }
}

#[cfg(test)]
mod tests {
    use super::{executor_of_identity, folder_slug, is_folder_of, lease_holder, s3_ls_folders};

    #[test]
    fn an_s3_listing_names_its_folders() {
        let listing = "                           PRE orders-0193e1c2-7a4b-7c3d-8e9f-0a1b2c3d4e5f/\n                           PRE t-0193e1c2-7a4b-7c3d-8e9f-0a1b2c3d4e60/\n2026-12-26 22:00:00        123 marker.json\n";
        assert_eq!(
            s3_ls_folders(listing),
            [
                "orders-0193e1c2-7a4b-7c3d-8e9f-0a1b2c3d4e5f",
                "t-0193e1c2-7a4b-7c3d-8e9f-0a1b2c3d4e60"
            ]
        );
        assert_eq!(s3_ls_folders(""), Vec::<String>::new());
    }

    #[test]
    fn an_identity_names_its_executor_only_when_whole() {
        let ids = [Some("run-0-executor-0"), Some("run-0-executor-1")];
        assert_eq!(executor_of_identity("run-0-executor-1", &ids), Some(1));
        assert_eq!(executor_of_identity("run-0-executor-0", &ids), Some(0));
        // Another instance's executor on the same location.
        assert_eq!(executor_of_identity("other-0-executor-1", &ids), None);
        assert_eq!(executor_of_identity("run-0-executor-2", &ids), None);
        assert_eq!(executor_of_identity("run-0", &ids), None);
        assert_eq!(
            executor_of_identity("run-0-executor-1", &[None, None]),
            None
        );
    }

    #[test]
    fn a_dataset_folder_is_named_as_cayenne_names_it() {
        assert_eq!(folder_slug("acct"), "acct");
        assert_eq!(folder_slug("Sales.Orders"), "sales-orders");
        assert_eq!(folder_slug("a_b"), "a_b");
        assert_eq!(folder_slug(""), "dataset");
        assert_eq!(folder_slug(&"x".repeat(50)).len(), 40);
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
