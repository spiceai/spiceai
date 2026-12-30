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

//! An S3-compatible object store with conditional writes, served by rustfs
//! (`kind: rustfs`). Each instance has its own bucket; a generated table is the
//! prefix `<table>/` of part files. Like a files source it answers no queries,
//! so a script mirrors its rows into a database. Buckets and objects are
//! managed with the `aws` CLI on the host, so the image needs no client.
//!
//! `${sources.<name>.params}` holds the `s3_*` parameters an `s3://` dataset
//! needs; `${sources.<name>.bucket}`, `.endpoint`, `.key` and `.secret` serve
//! other uses, such as a Cayenne datalake tier or a state location.
//! `${sources.<name>.shared_bucket}` is one bucket every instance of the run
//! sees, for state that instances share, such as one `runtime.state.location`
//! for two replicas.
//!
//! With `latency:`, a proxy sharing the store's network namespace delays the
//! store's responses, and `.endpoint` and `.params` reach the store through
//! it, so `spiced` sees a remote store's round trip, while `.direct_endpoint`
//! reaches the store itself. A duration puts a toxiproxy there that delays
//! every response by that long; `s3-standard` an Envoy that delays each
//! request by S3 Standard's per-method profile (see [`envoy_config`]). With a
//! toxiproxy, `proxy-disable` and `proxy-enable` (in `source-exec`) cut every
//! connection through the proxy and refuse new ones, then allow them again: an
//! instance given `.endpoint` loses the store while one given
//! `.direct_endpoint` keeps it. Sharing the namespace takes no network from
//! Docker's address pools, which concurrent runs exhaust. The toxiproxy image
//! has no shell, so it is configured through its HTTP API, not `source-exec`;
//! Envoy takes its config on the command line. The harness's own requests go
//! to the store directly. `stop-source` stops the proxy with the store, and
//! `start-source` starts it again in the store's new namespace and configures
//! it afresh; `pause-source` freezes the store alone, leaving the proxy
//! accepting connections that get no answer.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures::{StreamExt, stream};
use serde_json::json;

use super::{Source, TextResult};
use crate::{
    docker::{Container, ContainerSpec, healthcheck},
    generate::{Dialect, TableSpec, WriteMode},
    script::Latency,
};

const USER: &str = "spicescript";

/// A secret of the store's own: 128 bits from two `SipHash` instances that the
/// standard library keys from the operating system's randomness, so nothing
/// outside this process can predict it. A fixed one would let anyone who
/// reaches the store's port, published on every interface for bridged cluster
/// executors (see `crate::runner::cluster`), read and rewrite its objects.
fn store_secret() -> String {
    use std::hash::BuildHasher;
    let half = || std::collections::hash_map::RandomState::new().hash_one(USER);
    format!("{:016x}{:016x}", half(), half())
}

fn spec(name: String, secret: &str) -> ContainerSpec {
    ContainerSpec {
        name,
        image: "rustfs/rustfs:1.0.1".into(),
        env: vec![
            ("RUSTFS_ACCESS_KEY".into(), USER.into()),
            ("RUSTFS_SECRET_KEY".into(), secret.into()),
        ],
        command: Some(vec!["/data".into()]),
        ports: vec![9000],
        healthcheck: Some(healthcheck("curl -fs http://127.0.0.1:9000/health")),
        network: None,
        alias: None,
    }
}

/// The proxy that delays the store's responses, for `latency:`.
const TOXIPROXY_IMAGE: &str = "ghcr.io/shopify/toxiproxy:2.12.0";
/// The proxy's API port.
const TOXIPROXY_API: u16 = 8474;
/// The port a proxy listens on for the store, beside the store's own 9000.
const PROXY_LISTEN: u16 = 9100;
/// The proxy that delays requests by method, for `latency: s3-standard`.
const ENVOY_IMAGE: &str = "envoyproxy/envoy:v1.31.5";

/// The proxy `spiced` reaches the store through, with `latency:`.
struct Proxy {
    container: Container,
    latency: Latency,
    /// The source's name, for errors.
    source: String,
}

pub struct ObjectStore {
    container: Container,
    proxy: Option<Proxy>,
    /// Where part files are written before they are uploaded.
    staging: PathBuf,
    /// The secret key of [`USER`], this store's own (see [`store_secret`]).
    secret: String,
}

impl ObjectStore {
    pub async fn start(
        name: &str,
        run_id: &str,
        staging: PathBuf,
        latency: Option<Latency>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&staging)?;
        let secret = store_secret();
        let Some(latency) = latency else {
            let container =
                Container::start(spec(format!("spicescript-{run_id}-{name}"), &secret)).await?;
            return Ok(Self {
                container,
                proxy: None,
                staging,
                secret,
            });
        };
        // The store publishes the proxy's ports too: the proxy runs in its
        // network namespace and reaches it on the loopback.
        let mut store = spec(format!("spicescript-{run_id}-{name}"), &secret);
        store.ports.push(PROXY_LISTEN);
        if matches!(latency, Latency::Fixed(_)) {
            store.ports.push(TOXIPROXY_API);
        }
        let container = Container::start(store).await?;
        let (image, command) = match latency {
            Latency::Fixed(_) => (TOXIPROXY_IMAGE, None),
            Latency::S3Standard => (
                ENVOY_IMAGE,
                Some(vec![
                    "--config-yaml".to_string(),
                    envoy_config().to_string(),
                    "--log-level".into(),
                    "warn".into(),
                    // The access log is flushed every 10 s by default, and
                    // what is unflushed when the proxy stops is lost.
                    "--file-flush-interval-msec".into(),
                    "1000".into(),
                ]),
            ),
        };
        let proxy = Container::start(ContainerSpec {
            name: format!("spicescript-{run_id}-{name}-proxy"),
            image: image.into(),
            env: Vec::new(),
            command,
            ports: Vec::new(),
            healthcheck: None,
            network: Some(format!("container:{}", container.name)),
            alias: None,
        })
        .await?;
        let store = Self {
            container,
            proxy: Some(Proxy {
                container: proxy,
                latency,
                source: name.to_string(),
            }),
            staging,
            secret,
        };
        store.configure_proxy().await?;
        Ok(store)
    }

    /// Puts the proxy's latency in front of the store, when it has one, and
    /// waits until requests reach the store through it.
    async fn configure_proxy(&self) -> Result<()> {
        let Some(proxy) = &self.proxy else {
            return Ok(());
        };
        match proxy.latency {
            Latency::Fixed(latency) => {
                configure_proxy(self.container.host_port(TOXIPROXY_API)?, latency)
                    .await
                    .with_context(|| {
                        format!(
                            "Failed to put {latency:?} of latency in front of '{}'",
                            proxy.source
                        )
                    })
            }
            Latency::S3Standard => {
                wait_for_envoy(self.container.host_port(PROXY_LISTEN)?, &proxy.container)
                    .await
                    .with_context(|| {
                        format!(
                            "Failed to put S3 Standard latency in front of '{}'",
                            proxy.source
                        )
                    })
            }
        }
    }

    /// The store itself, for the harness's own requests.
    fn endpoint(&self) -> Result<String> {
        Ok(format!(
            "http://127.0.0.1:{}",
            self.container.host_port(9000)?
        ))
    }

    /// Where `spiced` reaches the store: through the proxy, when there is one.
    fn spiced_endpoint(&self) -> Result<String> {
        match &self.proxy {
            Some(_) => Ok(format!(
                "http://127.0.0.1:{}",
                self.container.host_port(PROXY_LISTEN)?
            )),
            None => self.endpoint(),
        }
    }

    /// Runs the `aws` CLI against the store; returns what it printed.
    async fn aws(&self, args: &[&str]) -> Result<String> {
        let out = tokio::process::Command::new("aws")
            .args(args)
            .args(["--endpoint-url", &self.endpoint()?])
            .env("AWS_ACCESS_KEY_ID", USER)
            .env("AWS_SECRET_ACCESS_KEY", &self.secret)
            .env("AWS_DEFAULT_REGION", "us-east-1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .output()
            .await
            .context("Failed to run the `aws` CLI, which object store sources need")?;
        if !out.status.success() {
            bail!(
                "aws {} failed: {}",
                args.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// The objects under `prefix` in `bucket`, by key; none when there are none.
    async fn keys(&self, bucket: &str, prefix: &str) -> Result<Vec<String>> {
        let out = self
            .aws(&[
                "s3api",
                "list-objects-v2",
                "--bucket",
                bucket,
                "--prefix",
                prefix,
                "--query",
                "Contents[].Key",
                "--output",
                "json",
            ])
            .await?;
        Ok(serde_json::from_str::<Option<Vec<String>>>(&out)?.unwrap_or_default())
    }

    /// Relative keys and their `ETag`s. JSON preserves whitespace in keys, and
    /// the AWS CLI combines all pages of the listing.
    async fn objects(&self, bucket: &str, prefix: &str) -> Result<BTreeMap<String, String>> {
        #[derive(serde::Deserialize)]
        struct Object {
            #[serde(rename = "Key")]
            key: String,
            #[serde(rename = "ETag")]
            etag: String,
        }

        let out = self
            .aws(&[
                "s3api",
                "list-objects-v2",
                "--bucket",
                bucket,
                "--prefix",
                prefix,
                "--query",
                "Contents",
                "--output",
                "json",
            ])
            .await?;
        let objects: Option<Vec<Object>> = serde_json::from_str(&out)?;
        objects
            .unwrap_or_default()
            .into_iter()
            .map(|obj| {
                let key = obj.key.strip_prefix(prefix).with_context(|| {
                    format!("Object '{}' is outside prefix '{prefix}'", obj.key)
                })?;
                Ok((key.to_string(), obj.etag))
            })
            .collect()
    }

    async fn replicate(&self, from: &str, to: &str, exclusions: &[String]) -> Result<()> {
        let (source, destination) = tokio::try_join!(
            self.objects(SHARED_BUCKET, from),
            self.objects(SHARED_BUCKET, to)
        )?;
        let (copies, deletes) = replication_plan(&source, &destination, exclusions);

        // Drain every in-flight copy before returning an error or pruning keys.
        stream::iter(copies)
            .map(|key: String| async move {
                let source = format!("{from}{key}");
                let destination = format!("{to}{key}");
                self.copy_key(&source, &destination).await
            })
            .buffer_unordered(8)
            .fold(Ok(()), |outcome, result| async { outcome.and(result) })
            .await?;
        for key in deletes {
            self.delete_key(SHARED_BUCKET, &format!("{to}{key}"))
                .await?;
        }
        Ok(())
    }

    async fn copy_key(&self, source: &str, destination: &str) -> Result<()> {
        let copied = if destination.ends_with('/') {
            // High-level `cp` treats a trailing slash as a destination folder.
            self.aws(&[
                "s3api",
                "copy-object",
                "--bucket",
                SHARED_BUCKET,
                "--copy-source",
                &format!("{SHARED_BUCKET}/{source}"),
                "--key",
                destination,
            ])
            .await
        } else {
            self.aws(&[
                "s3",
                "cp",
                "--quiet",
                &format!("s3://{SHARED_BUCKET}/{source}"),
                &format!("s3://{SHARED_BUCKET}/{destination}"),
            ])
            .await
        };
        copied.with_context(|| format!("Failed to replicate '{source}' to '{destination}'"))?;
        Ok(())
    }

    async fn delete_key(&self, bucket: &str, key: &str) -> Result<()> {
        self.aws(&["s3api", "delete-object", "--bucket", bucket, "--key", key])
            .await
            .with_context(|| format!("Failed to delete '{key}'"))?;
        Ok(())
    }
}

fn replication_plan(
    source: &BTreeMap<String, String>,
    destination: &BTreeMap<String, String>,
    exclusions: &[String],
) -> (Vec<String>, Vec<String>) {
    let included = |key: &str| !exclusions.iter().any(|text| key.contains(text));
    let copies = source
        .iter()
        .filter(|(key, etag)| included(key) && destination.get(*key) != Some(*etag))
        .map(|(key, _)| key.clone())
        .collect();
    let deletes = destination
        .keys()
        .filter(|key| included(key) && !source.contains_key(*key))
        .cloned()
        .collect();
    (copies, deletes)
}

fn directory_prefix(prefix: &str) -> Result<String> {
    let prefix = prefix.trim_end_matches('/');
    anyhow::ensure!(
        !prefix.is_empty(),
        "A shared-bucket prefix must name a directory"
    );
    Ok(format!("{prefix}/"))
}

impl ObjectStore {
    /// How many write units each instance holds in the Cayenne state
    /// location at `prefix` of `bucket` (a script passes
    /// `${sources.<name>.shared_bucket}`), from every lease object (a JSON
    /// file in a `leases/` folder, not a handoff request) except the name
    /// registry's (under `catalog/`), as [`count_lease_holders`] counts them.
    /// Each of `groups` (`<consumer>=<dataset>,<dataset>...`) names a change
    /// source's consumer and the datasets that share it: see
    /// [`SharedConsumer`].
    /// One row per holder, the largest count first, as `writes`. Read straight
    /// from the bucket, so it shares no code with Spice.
    async fn lease_holders(
        &self,
        bucket: &str,
        prefix: &str,
        groups: &[&str],
    ) -> Result<TextResult> {
        let prefix = prefix.trim_end_matches('/');
        let registry = format!("{prefix}/catalog/");
        let mut records = Vec::new();
        for key in self.keys(bucket, prefix).await? {
            let in_leases = key.split('/').rev().nth(1) == Some("leases");
            if !in_leases
                || !std::path::Path::new(&key)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
                || key.ends_with("-request.json")
                || key.starts_with(&registry)
            {
                continue;
            }
            let local = self.staging.join("lease.json");
            let local_text = local.display().to_string();
            self.aws(&[
                "s3",
                "cp",
                "--quiet",
                &format!("s3://{bucket}/{key}"),
                &local_text,
            ])
            .await
            .with_context(|| format!("Failed to download lease '{key}'"))?;
            let record: serde_json::Value = serde_json::from_slice(&std::fs::read(&local)?)
                .with_context(|| format!("Lease '{key}' is not JSON"))?;
            records.push((key, record));
        }
        let groups = SharedConsumer::parse_all(groups)?;
        let counts = count_lease_holders(&records, &groups)?;
        Ok(TextResult {
            columns: vec!["writes".into()],
            rows: counts
                .into_iter()
                .map(|count| vec![Some(count.to_string())])
                .collect(),
        })
    }

    /// The first key, in key order, under `prefix` that contains `contains`.
    async fn first_key(&self, bucket: &str, prefix: &str, contains: &str) -> Result<String> {
        let mut keys = self.keys(bucket, prefix).await?;
        keys.sort();
        keys.into_iter()
            .find(|key| key.contains(contains))
            .with_context(|| format!("No object under '{prefix}' contains '{contains}'"))
    }
}

/// What `source-exec` does to an object store, one command per line, in the
/// instance's bucket unless specified:
///
/// - `delete-first <prefix> <contains>` deletes the first key, in key order,
///   under `<prefix>` that contains `<contains>`;
/// - `truncate-first <prefix> <contains>` rewrites that object with its first
///   half;
/// - `copy <from-prefix> <to-prefix>` copies every object under one prefix to
///   the same relative key under the other;
/// - `replicate <from-prefix> <to-prefix> [exclude=<substring>]…` mirrors
///   keys and `ETag`s between two prefixes in the shared bucket;
/// - `delete-prefix <prefix>` deletes every object under a prefix.
#[derive(Debug, PartialEq, Eq)]
enum ObjectCommand {
    DeleteFirst {
        prefix: String,
        contains: String,
        shared: bool,
    },
    TruncateFirst {
        prefix: String,
        contains: String,
    },
    Copy {
        from: String,
        to: String,
    },
    Replicate {
        from: String,
        to: String,
        exclusions: Vec<String>,
    },
    DeletePrefix {
        prefix: String,
    },
    /// Enable or disable the `latency:` proxy in front of the store.
    Proxy {
        enabled: bool,
    },
}

impl ObjectCommand {
    fn parse(line: &str) -> Result<Self> {
        let words: Vec<&str> = line.split_whitespace().collect();
        Ok(match words.as_slice() {
            ["delete-first", prefix, contains] | ["delete-first", prefix, contains, "shared"] => {
                Self::DeleteFirst {
                    prefix: (*prefix).to_string(),
                    contains: (*contains).to_string(),
                    shared: words.len() == 4,
                }
            }
            ["truncate-first", prefix, contains] => Self::TruncateFirst {
                prefix: (*prefix).to_string(),
                contains: (*contains).to_string(),
            },
            ["copy", from, to] => Self::Copy {
                from: (*from).to_string(),
                to: (*to).to_string(),
            },
            ["replicate", from, to, options @ ..] => {
                let from = directory_prefix(from)?;
                let to = directory_prefix(to)?;
                anyhow::ensure!(
                    !from.starts_with(&to) && !to.starts_with(&from),
                    "Replication needs disjoint prefixes, got '{from}' and '{to}'"
                );
                let exclusions = options
                    .iter()
                    .map(|option| {
                        option
                            .strip_prefix("exclude=")
                            .filter(|text| !text.is_empty())
                            .map(str::to_string)
                            .with_context(|| {
                                format!("Expected exclude=<substring>, got '{option}'")
                            })
                    })
                    .collect::<Result<_>>()?;
                Self::Replicate {
                    from,
                    to,
                    exclusions,
                }
            }
            ["delete-prefix", prefix] => Self::DeletePrefix {
                prefix: (*prefix).to_string(),
            },
            ["proxy-disable"] => Self::Proxy { enabled: false },
            ["proxy-enable"] => Self::Proxy { enabled: true },
            _ => bail!(
                "an object store runs `delete-first <prefix> <contains> [shared]`, `truncate-first <prefix> <contains>`, `copy <from-prefix> <to-prefix>`, `replicate <from-prefix> <to-prefix> [exclude=<substring>]…`, `delete-prefix <prefix>`, `proxy-disable` or `proxy-enable`, not `{line}`"
            ),
        })
    }
}

/// Datasets that share one change source's consumer, as a script names
/// them: `<consumer>=<dataset>,<dataset>...`, where `<consumer>` is the slug
/// in the consumer's lease file name, `leases/consumer-<consumer>-<digest>.
/// json` (`postgres-slot-<slot>` for a PostgreSQL slot, with `_` as `-`).
#[derive(Debug)]
struct SharedConsumer<'a> {
    consumer: &'a str,
    members: Vec<&'a str>,
}

impl<'a> SharedConsumer<'a> {
    fn parse(group: &'a str) -> Result<Self> {
        let (consumer, members) = group.split_once('=').with_context(|| {
            format!("`{group}` names no consumer: write `<consumer>=<dataset>,<dataset>...`")
        })?;
        let members: Vec<&str> = members.split(',').filter(|name| !name.is_empty()).collect();
        anyhow::ensure!(
            !consumer.is_empty() && !members.is_empty(),
            "`{group}` must name a consumer and its datasets: `<consumer>=<dataset>,<dataset>...`"
        );
        // Cayenne cuts a consumer's slug at 40 characters and tells consumers
        // apart by the digest after it, so a slug that long may name several.
        anyhow::ensure!(
            consumer.len() < 40,
            "`{consumer}` may name several consumers: Cayenne cuts a consumer's slug at 40 characters"
        );
        Ok(Self { consumer, members })
    }

    /// Every group of a `lease-holders` query. No two members, in one group
    /// or two, may share a folder slug: one dataset's lease could then stand
    /// for both.
    fn parse_all(groups: &[&'a str]) -> Result<Vec<Self>> {
        let groups = groups
            .iter()
            .map(|group| Self::parse(group))
            .collect::<Result<Vec<_>>>()?;
        let mut slugs = std::collections::BTreeMap::<String, &str>::new();
        for member in groups.iter().flat_map(|group| &group.members) {
            if let Some(other) = slugs.insert(folder_slug(member), member) {
                bail!(
                    "datasets '{other}' and '{member}' share a folder name in the state location, so their leases cannot be told apart; name only one"
                );
            }
        }
        Ok(groups)
    }
}

/// How many write units each instance holds among the lease objects
/// `records` (each one's key and contents), the largest count first.
///
/// Every lease is a unit, except the own leases (`<datasets>/<folder>/leases/
/// writer.json`) of the members of each of `groups`, which fold into their
/// consumer's lease, the group's unit, only while the group is held whole as
/// Cayenne requires before it writes: one held consumer lease, and one held
/// own lease per member, each counting for the instance the consumer's
/// does. Otherwise every one of those leases counts as a unit of its own, so
/// a consumer split between instances, handed to different instances, or
/// missing a member never counts as balanced.
///
/// A lease counts for its `handoff-to` while a handoff is under way, or else
/// its `holder-identity`. A released lease (a zero `lease-duration-ms` handed
/// to nobody) counts for no one. `holder-process` does not tell units apart:
/// every lease one process holds names the same process.
fn count_lease_holders(
    records: &[(String, serde_json::Value)],
    groups: &[SharedConsumer<'_>],
) -> Result<Vec<usize>> {
    let mut leases = Vec::with_capacity(records.len());
    for (key, record) in records {
        if let Some(lease) = HeldLease::parse(key, record)? {
            leases.push(lease);
        }
    }
    let mut folded = std::collections::BTreeSet::<&str>::new();
    for group in groups {
        let consumers: Vec<&HeldLease> = leases
            .iter()
            .filter(|lease| is_consumer_lease(&lease.key, group.consumer))
            .collect();
        let [consumer] = consumers.as_slice() else {
            continue;
        };
        let mut members = Vec::with_capacity(group.members.len());
        let whole = group.members.iter().all(|dataset| {
            let own: Vec<&HeldLease> = leases
                .iter()
                .filter(|lease| is_own_lease_of(&lease.key, dataset))
                .collect();
            match own.as_slice() {
                [lease] if lease.counts_for == consumer.counts_for => {
                    members.push(lease.key.as_str());
                    true
                }
                _ => false,
            }
        });
        if whole {
            folded.extend(members);
        }
    }
    let mut counts = std::collections::BTreeMap::<&str, usize>::new();
    for lease in &leases {
        if !folded.contains(lease.key.as_str()) {
            *counts.entry(lease.counts_for.as_str()).or_default() += 1;
        }
    }
    let mut counts: Vec<usize> = counts.into_values().collect();
    counts.sort_unstable_by(|a, b| b.cmp(a));
    Ok(counts)
}

/// A lease someone holds or is being handed.
struct HeldLease {
    key: String,
    /// `handoff-to` while a handoff is under way, or else `holder-identity`.
    counts_for: String,
}

impl HeldLease {
    /// `None` for a released lease: a zero `lease-duration-ms` handed to
    /// nobody.
    fn parse(key: &str, record: &serde_json::Value) -> Result<Option<Self>> {
        let handoff_to = record.get("handoff-to").and_then(serde_json::Value::as_str);
        let duration_ms = record
            .get("lease-duration-ms")
            .and_then(serde_json::Value::as_u64)
            .with_context(|| format!("Lease '{key}' has no `lease-duration-ms`"))?;
        if duration_ms == 0 && handoff_to.is_none() {
            return Ok(None);
        }
        let identity = record
            .get("holder-identity")
            .and_then(serde_json::Value::as_str)
            .with_context(|| format!("Lease '{key}' names no holder"))?;
        Ok(Some(Self {
            key: key.to_string(),
            counts_for: handoff_to.unwrap_or(identity).to_string(),
        }))
    }
}

/// Whether `key` is the lease of consumer `consumer`:
/// `leases/consumer-<consumer>-<16 hex digits>.json`.
fn is_consumer_lease(key: &str, consumer: &str) -> bool {
    let mut parts = key.rsplit('/');
    let (Some(file), Some("leases")) = (parts.next(), parts.next()) else {
        return false;
    };
    file.strip_prefix("consumer-")
        .and_then(|rest| rest.strip_prefix(consumer))
        .and_then(|rest| rest.strip_prefix('-'))
        .and_then(|rest| rest.strip_suffix(".json"))
        .is_some_and(|digest| digest.len() == 16 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Whether `key` is the own lease of dataset `dataset`: a `writer.json` in
/// the `leases/` folder of the dataset's folder, which Cayenne names
/// `<slug>-<UUID>` (see [`folder_slug`]).
fn is_own_lease_of(key: &str, dataset: &str) -> bool {
    let mut parts = key.rsplit('/');
    let (Some("writer.json"), Some("leases"), Some(folder)) =
        (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    folder
        .strip_prefix(&folder_slug(dataset))
        .and_then(|rest| rest.strip_prefix('-'))
        .is_some_and(|uuid| {
            uuid.len() == 36
                && uuid
                    .bytes()
                    .all(|byte| byte == b'-' || byte.is_ascii_hexdigit())
        })
}

/// The start of the folder name Cayenne gives dataset `name` in a state
/// location: each ASCII letter lowercased, digits and `_` kept, every other
/// character `-`, at most 40 characters, and `dataset` for an empty name.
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

/// `list-objects-v2 --query "Contents[].[Key,Size]" --output text`: one
/// `key<TAB>size` line per object, or `None` when there are none.
fn parse_key_sizes(out: &str) -> Result<Vec<(String, u64)>> {
    out.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && *line != "None")
        .map(|line| {
            let (key, size) = line
                .rsplit_once('\t')
                .with_context(|| format!("unexpected listing line '{line}'"))?;
            Ok((
                key.to_string(),
                size.trim()
                    .parse()
                    .with_context(|| format!("unexpected size in '{line}'"))?,
            ))
        })
        .collect()
}

/// Creates the proxy to the store on its loopback and delays every response
/// it relays by `latency`, through the toxiproxy API on `api_port`.
async fn configure_proxy(api_port: u16, latency: Duration) -> Result<()> {
    let api = format!("http://127.0.0.1:{api_port}");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    // The API answers a moment after the container starts.
    let mut last = None;
    for _ in 0..80 {
        match client.get(format!("{api}/version")).send().await {
            Ok(response) if response.status().is_success() => {
                last = None;
                break;
            }
            Ok(response) => last = Some(anyhow::anyhow!("status {}", response.status())),
            Err(e) => last = Some(e.into()),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    if let Some(e) = last {
        return Err(e).context("the toxiproxy API did not answer");
    }
    let post = |path: String, body: serde_json::Value| {
        let client = client.clone();
        async move {
            let response = client.post(&path).json(&body).send().await?;
            let status = response.status();
            if !status.is_success() {
                bail!("POST {path}: {status}: {}", response.text().await?);
            }
            Ok(())
        }
    };
    post(
        format!("{api}/proxies"),
        json!({
            "name": "store",
            "listen": format!("0.0.0.0:{PROXY_LISTEN}"),
            "upstream": "127.0.0.1:9000",
            "enabled": true,
        }),
    )
    .await?;
    post(
        format!("{api}/proxies/store/toxics"),
        json!({
            "name": "latency",
            "type": "latency",
            "stream": "downstream",
            "toxicity": 1.0,
            "attributes": { "latency": u64::try_from(latency.as_millis())?, "jitter": 0 },
        }),
    )
    .await
}

/// Enables or disables the proxy `configure_proxy` created. Disabled, it
/// closes every connection it relays and refuses new ones.
async fn set_proxy_enabled(api_port: u16, enabled: bool) -> Result<()> {
    set_proxy_enabled_with_limits(
        api_port,
        enabled,
        Duration::from_secs(10),
        Duration::from_secs(60),
    )
    .await
}

async fn set_proxy_enabled_with_limits(
    api_port: u16,
    enabled: bool,
    per_try: Duration,
    total: Duration,
) -> Result<()> {
    use tokio::time::{Instant, sleep_until};

    let path = format!("http://127.0.0.1:{api_port}/proxies/store");
    let client = reqwest::Client::builder().build()?;
    let deadline = Instant::now() + total;
    // The proxy may have applied the state and lost the reply; setting it again changes nothing
    // unless another instance switched the same proxy in between.
    let response = loop {
        let result = client
            .post(&path)
            .json(&json!({ "enabled": enabled }))
            .timeout(per_try.min(deadline.saturating_duration_since(Instant::now())))
            .send()
            .await;
        match result {
            Ok(response) => break response,
            Err(error) => {
                sleep_until(deadline.min(Instant::now() + Duration::from_millis(250))).await;
                if Instant::now() >= deadline {
                    return Err(error)
                        .with_context(|| format!("POST {path} failed after {total:?}"));
                }
            }
        }
    };
    let status = response.status();
    if !status.is_success() {
        bail!("POST {path}: {status}: {}", response.text().await?);
    }
    Ok(())
}

/// Waits until Envoy relays a request to the store; any answer will do.
async fn wait_for_envoy(port: u16, proxy: &Container) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let mut last = None;
    for _ in 0..80 {
        match client.get(format!("http://127.0.0.1:{port}/")).send().await {
            Ok(response) => {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                // Envoy answers by itself while the store is unreachable;
                // only the store's own answer means the path is up.
                if !is_envoy_local_reply(status, &body) {
                    return Ok(());
                }
                last = Some(anyhow::anyhow!(
                    "Envoy answered by itself: {status}: {body}"
                ));
            }
            Err(e) => last = Some(anyhow::Error::from(e)),
        }
        if !proxy.is_running().await? {
            let logs = proxy.last_logs(20).await.unwrap_or_default();
            bail!("Envoy exited; it rejected its config or failed to start:\n{logs}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(last.map_or_else(
        || anyhow::anyhow!("Envoy did not answer"),
        |e| e.context("Envoy did not answer with the store's own response"),
    ))
}

/// Whether a response is one Envoy made itself because it could not reach the
/// store, rather than the store's.
fn is_envoy_local_reply(status: reqwest::StatusCode, body: &str) -> bool {
    status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        && (body.starts_with("upstream connect error") || body.starts_with("no healthy upstream"))
}

/// Envoy's config for `latency: s3-standard`: S3 Standard's latency by method,
/// as an object-native store sees it, with the store on the loopback.
/// `envoy.filters.http.fault` delays each request before it is forwarded: GET
/// and HEAD by 10-30 ms, every other method (PUT, conditional PUT, multipart
/// POST, DELETE) by 40-80 ms, each uniform over five steps. Envoy draws one
/// random value per request for every route it considers, so each step's
/// `runtime_fraction` is cumulative (20, 40, 60, 80, then the rest): change
/// the steps together. Route timeouts are off so a large transfer is never cut
/// at Envoy's 15 s default. The proxy changes only timing: it adds no
/// `x-envoy-*` headers, request id or `x-forwarded-proto`, and the upstream
/// connection is idle for at most 4 s, well before a store would close it.
fn envoy_config() -> serde_json::Value {
    const FAULT: &str = "envoy.filters.http.fault";
    const FAULT_TYPE: &str = "type.googleapis.com/envoy.extensions.filters.http.fault.v3.HTTPFault";
    let route = |name: String, reads: bool, delay_ms: u64, cumulative: Option<u64>| {
        let mut matcher = json!({ "prefix": "/" });
        if reads {
            matcher["headers"] = json!([{
                "name": ":method",
                "string_match": { "safe_regex": { "regex": "^(GET|HEAD)$" } },
            }]);
        }
        if let Some(percent) = cumulative {
            matcher["runtime_fraction"] = json!({
                "default_value": { "numerator": percent, "denominator": "HUNDRED" },
                "runtime_key": name.replace('-', "_"),
            });
        }
        json!({
            "name": name,
            "match": matcher,
            // Only a reset before the request was sent is retried: a request
            // that may have reached the store, a conditional PUT above all,
            // is never sent twice.
            "route": {
                "cluster": "store",
                "timeout": "0s",
                "retry_policy": { "retry_on": "reset-before-request", "num_retries": 2 },
            },
            "typed_per_filter_config": { FAULT: {
                "@type": FAULT_TYPE,
                "delay": {
                    "fixed_delay": format!("{}.{:03}s", delay_ms / 1000, delay_ms % 1000),
                    "percentage": { "numerator": 100, "denominator": "HUNDRED" },
                },
            } },
        })
    };
    let mut routes = Vec::new();
    for (reads, prefix, first) in [(true, "read", 10_u64), (false, "write", 40)] {
        for step in 0..5_u64 {
            let delay = first + step * if reads { 5 } else { 10 };
            let cumulative = (step < 4).then_some((step + 1) * 20);
            routes.push(route(
                format!("{prefix}-{delay}ms"),
                reads,
                delay,
                cumulative,
            ));
        }
    }
    json!({
        "admin": { "address": { "socket_address": { "address": "127.0.0.1", "port_value": 9901 } } },
        "static_resources": {
            "listeners": [{
                "name": "s3",
                "address": { "socket_address": { "address": "0.0.0.0", "port_value": PROXY_LISTEN } },
                "filter_chains": [{ "filters": [{
                    "name": "envoy.filters.network.http_connection_manager",
                    "typed_config": {
                        "@type": "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
                        "stat_prefix": "s3",
                        "codec_type": "AUTO",
                        "access_log": [{
                            "name": "envoy.access_loggers.stdout",
                            "typed_config": {
                                "@type": "type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StdoutAccessLog",
                                "log_format": { "json_format": {
                                    "t": "%START_TIME(%s.%3f)%",
                                    "m": "%REQ(:METHOD)%",
                                    "p": "%REQ(:PATH)%",
                                    "r": "%REQ(RANGE)%",
                                    "c": "%RESPONSE_CODE%",
                                    "in": "%BYTES_RECEIVED%",
                                    "out": "%BYTES_SENT%",
                                    "d": "%DURATION%",
                                } },
                            },
                        }],
                        "generate_request_id": false,
                        "stream_idle_timeout": "600s",
                        "common_http_protocol_options": { "idle_timeout": "3600s" },
                        "route_config": {
                            "name": "s3",
                            "virtual_hosts": [{ "name": "s3", "domains": ["*"], "routes": routes }],
                            "request_headers_to_remove": ["x-forwarded-proto"],
                        },
                        "http_filters": [
                            { "name": FAULT, "typed_config": { "@type": FAULT_TYPE } },
                            { "name": "envoy.filters.http.router", "typed_config": {
                                "@type": "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router",
                                "suppress_envoy_headers": true,
                            } },
                        ],
                    },
                }] }],
            }],
            "clusters": [{
                "name": "store",
                "type": "STATIC",
                "connect_timeout": "5s",
                "circuit_breakers": { "thresholds": [{
                    "max_connections": 100_000,
                    "max_pending_requests": 100_000,
                    "max_requests": 100_000,
                    "max_retries": 3,
                }] },
                "typed_extension_protocol_options": {
                    "envoy.extensions.upstreams.http.v3.HttpProtocolOptions": {
                        "@type": "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions",
                        "common_http_protocol_options": { "idle_timeout": "4s" },
                        "explicit_http_config": { "http_protocol_options": {} },
                    },
                },
                "load_assignment": {
                    "cluster_name": "store",
                    "endpoints": [{ "lb_endpoints": [{ "endpoint": { "address": {
                        "socket_address": { "address": "127.0.0.1", "port_value": 9000 },
                    } } }] }],
                },
            }],
        },
    })
}

/// The bucket shared by every instance; no namespace bucket has this name,
/// since those begin with the instance's index.
const SHARED_BUCKET: &str = "shared";

/// Bucket names allow lowercase letters, digits, dots and hyphens.
fn bucket(namespace: &str) -> String {
    namespace.replace('_', "-").to_lowercase()
}

#[async_trait]
impl Source for ObjectStore {
    fn container(&self) -> Option<&Container> {
        Some(&self.container)
    }

    fn containers(&self) -> Vec<&Container> {
        std::iter::once(&self.container)
            .chain(self.proxy.as_ref().map(|p| &p.container))
            .collect()
    }

    async fn remove(&self) -> Result<()> {
        let Some(proxy) = &self.proxy else {
            return self.container.remove().await;
        };
        // The proxy first: it lives in the store's network namespace.
        let proxy_removed = proxy.container.remove().await;
        let store_removed = self.container.remove().await;
        proxy_removed?;
        store_removed
    }

    /// The proxy stops first: it lives in the store's network namespace,
    /// which goes away with the store.
    async fn stop_server(&self) -> Result<()> {
        if let Some(proxy) = &self.proxy {
            proxy.container.stop().await?;
        }
        self.container.stop().await
    }

    /// The store starts with a new network namespace, so the proxy starts
    /// after it, joining that one. A toxiproxy is configured again, since it
    /// holds its configuration in memory only; Envoy is waited for.
    async fn start_server(&self) -> Result<()> {
        self.container.start_stopped().await?;
        if let Some(proxy) = &self.proxy {
            proxy.container.start_stopped().await?;
        }
        self.configure_proxy().await
    }

    async fn create_namespace(&self, namespace: &str) -> Result<super::Namespace> {
        let bucket = bucket(namespace);
        // The server can answer its health check a moment before it takes
        // requests; retry the first one briefly.
        let mut last = None;
        for _ in 0..20 {
            match self
                .aws(&["s3api", "create-bucket", "--bucket", &bucket])
                .await
            {
                Ok(_) => {
                    last = None;
                    break;
                }
                Err(e) => last = Some(e),
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        if let Some(e) = last {
            return Err(e).with_context(|| format!("Failed to create bucket '{bucket}'"));
        }
        // Every instance creates the shared bucket; the first one wins.
        if self
            .aws(&["s3api", "create-bucket", "--bucket", SHARED_BUCKET])
            .await
            .is_err()
        {
            self.aws(&["s3api", "head-bucket", "--bucket", SHARED_BUCKET])
                .await
                .with_context(|| format!("Failed to create bucket '{SHARED_BUCKET}'"))?;
        }
        let endpoint = self.spiced_endpoint()?;
        let mut extra = serde_json::Map::new();
        extra.insert("bucket".into(), json!(bucket));
        extra.insert("shared_bucket".into(), json!(SHARED_BUCKET));
        extra.insert("endpoint".into(), json!(endpoint));
        extra.insert("direct_endpoint".into(), json!(self.endpoint()?));
        extra.insert("key".into(), json!(USER));
        extra.insert("secret".into(), json!(self.secret));
        Ok(super::Namespace {
            params: json!({
                "s3_endpoint": endpoint,
                "s3_region": "us-east-1",
                "s3_url_style": "path",
                "s3_auth": "key",
                "s3_key": USER,
                "s3_secret": self.secret,
                "allow_http": "true",
            }),
            extra,
        })
    }

    /// Runs object commands, one per line, in this instance's bucket (see
    /// [`ObjectCommand`]); an object store runs no SQL.
    async fn exec(&self, namespace: &str, commands: &str) -> Result<()> {
        let bucket = bucket(namespace);
        for line in commands
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
        {
            match ObjectCommand::parse(line)? {
                ObjectCommand::DeleteFirst {
                    prefix,
                    contains,
                    shared,
                } => {
                    let bucket = if shared { SHARED_BUCKET } else { &bucket };
                    let key = self.first_key(bucket, &prefix, &contains).await?;
                    self.delete_key(bucket, &key).await?;
                }
                ObjectCommand::TruncateFirst { prefix, contains } => {
                    let key = self.first_key(&bucket, &prefix, &contains).await?;
                    let local = self.staging.join(namespace).join("truncated.object");
                    if let Some(parent) = local.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let local_text = local.display().to_string();
                    let remote = format!("s3://{bucket}/{key}");
                    self.aws(&["s3", "cp", "--quiet", &remote, &local_text])
                        .await
                        .with_context(|| format!("Failed to download '{key}'"))?;
                    let len = std::fs::metadata(&local)?.len();
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&local)?
                        .set_len(len / 2)?;
                    self.aws(&["s3", "cp", "--quiet", &local_text, &remote])
                        .await
                        .with_context(|| format!("Failed to upload the truncated '{key}'"))?;
                }
                ObjectCommand::DeletePrefix { prefix } => {
                    self.aws(&[
                        "s3",
                        "rm",
                        "--recursive",
                        "--quiet",
                        &format!("s3://{bucket}/{prefix}"),
                    ])
                    .await
                    .with_context(|| format!("Failed to delete '{prefix}'"))?;
                }
                ObjectCommand::Proxy { enabled } => {
                    if self.proxy.is_none() {
                        bail!(
                            "`proxy-disable` and `proxy-enable` need a store with `latency:`, which puts a proxy in front of it"
                        );
                    }
                    let api = self.container.host_port(TOXIPROXY_API).context(
                        "`proxy-disable` and `proxy-enable` need a duration `latency:` (a toxiproxy); `latency: s3-standard` puts an Envoy in front of the store, which cannot cut connections"
                    )?;
                    set_proxy_enabled(api, enabled).await.with_context(|| {
                        format!(
                            "Failed to {} the proxy in front of the store",
                            if enabled { "enable" } else { "disable" }
                        )
                    })?;
                }
                ObjectCommand::Copy { from, to } => {
                    self.aws(&[
                        "s3",
                        "cp",
                        "--recursive",
                        "--quiet",
                        &format!("s3://{bucket}/{from}"),
                        &format!("s3://{bucket}/{to}"),
                    ])
                    .await
                    .with_context(|| format!("Failed to copy '{from}' to '{to}'"))?;
                }
                ObjectCommand::Replicate {
                    from,
                    to,
                    exclusions,
                } => {
                    self.replicate(&from, &to, &exclusions).await?;
                }
            }
        }
        Ok(())
    }

    async fn query(&self, namespace: &str, sql: &str) -> Result<TextResult> {
        match sql.split_whitespace().collect::<Vec<_>>().as_slice() {
            ["lease-holders", bucket, prefix, groups @ ..] => {
                self.lease_holders(bucket, prefix, groups).await
            }
            ["keys-only-in", prefix, other, filter @ ..] => {
                let (bucket, filter) = match filter.strip_suffix(&["instance"]) {
                    Some(filter) => (Cow::Owned(bucket(namespace)), filter),
                    None => (Cow::Borrowed(SHARED_BUCKET), filter),
                };
                let contains = match filter {
                    [] => "",
                    [option] => option.strip_prefix("contains=").with_context(|| {
                        format!("Expected contains=<substring>, got '{option}'")
                    })?,
                    _ => bail!("Too many arguments to `keys-only-in`"),
                };
                let prefix = directory_prefix(prefix)?;
                let other = directory_prefix(other)?;
                let (objects, others) = tokio::try_join!(
                    self.objects(&bucket, &prefix),
                    self.objects(&bucket, &other)
                )?;
                Ok(TextResult {
                    columns: vec!["key".into()],
                    rows: objects
                        .into_keys()
                        .filter(|key| key.contains(contains) && !others.contains_key(key))
                        .map(|key| vec![Some(key)])
                        .collect(),
                })
            }
            _ => bail!(
                "an object store answers `keys-only-in <prefix> <other-prefix> [contains=<substring>] [instance]` or `lease-holders <bucket> <prefix> [<consumer>=<dataset>,<dataset>...]...`, not `{sql}`"
            ),
        }
    }

    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    async fn load(
        &self,
        _namespace: &str,
        _table: &str,
        _columns: &[String],
        _rows: &mut (dyn Iterator<Item = Vec<Option<String>>> + Send),
    ) -> Result<u64> {
        bail!("an object store is written with `generate`")
    }

    async fn list(&self, namespace: &str, prefix: &str) -> Result<Vec<String>> {
        self.keys(&bucket(namespace), prefix).await
    }

    async fn sizes(&self, namespace: &str, prefix: &str) -> Result<Vec<(String, u64)>> {
        let out = self
            .aws(&[
                "s3api",
                "list-objects-v2",
                "--bucket",
                &bucket(namespace),
                "--prefix",
                prefix,
                "--query",
                "Contents[].[Key,Size]",
                "--output",
                "text",
            ])
            .await?;
        parse_key_sizes(&out)
    }

    /// Writes the part files locally, then uploads them under `<table>/`,
    /// after removing what is there unless appending.
    async fn generate(&self, namespace: &str, spec: &TableSpec) -> Result<u64> {
        let bucket = bucket(namespace);
        let prefix = format!("{}/", spec.table);
        let existing = self.keys(&bucket, &prefix).await?;
        if spec.mode == WriteMode::Replace && !existing.is_empty() {
            self.aws(&[
                "s3",
                "rm",
                "--recursive",
                &format!("s3://{bucket}/{prefix}"),
            ])
            .await
            .with_context(|| format!("Failed to remove {prefix}"))?;
        }
        let first = if spec.mode == WriteMode::Append {
            existing.len()
        } else {
            0
        };
        let dir = self.staging.join(namespace).join(&spec.table);
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        let (written, dir) = {
            let spec = spec.clone();
            tokio::task::spawn_blocking(move || {
                super::files::write_parts(&dir, first, &spec).map(|n| (n, dir))
            })
            .await
            .context("file writer panicked")??
        };
        let dir_text = dir.display().to_string();
        self.aws(&[
            "s3",
            "cp",
            "--recursive",
            "--quiet",
            &dir_text,
            &format!("s3://{bucket}/{prefix}"),
        ])
        .await
        .with_context(|| format!("Failed to upload the parts of {}", spec.table))?;
        Ok(written)
    }
}

#[cfg(test)]
mod object_command_tests {
    use super::{ObjectCommand, replication_plan};
    use std::collections::BTreeMap;

    #[test]
    fn parses_each_command_and_refuses_anything_else() {
        assert_eq!(
            ObjectCommand::parse("delete-first state/cayenne/v1/datasets/ .vortex").expect("parse"),
            ObjectCommand::DeleteFirst {
                prefix: "state/cayenne/v1/datasets/".into(),
                contains: ".vortex".into(),
                shared: false,
            }
        );
        assert_eq!(
            ObjectCommand::parse("truncate-first state/ _p000").expect("parse"),
            ObjectCommand::TruncateFirst {
                prefix: "state/".into(),
                contains: "_p000".into()
            }
        );
        assert_eq!(
            ObjectCommand::parse("copy state/ moved/").expect("parse"),
            ObjectCommand::Copy {
                from: "state/".into(),
                to: "moved/".into()
            }
        );
        assert_eq!(
            ObjectCommand::parse("delete-prefix state/").expect("parse"),
            ObjectCommand::DeletePrefix {
                prefix: "state/".into()
            }
        );
        assert_eq!(
            ObjectCommand::parse("replicate writer/ copy exclude=/data/ exclude=/log/")
                .expect("parse"),
            ObjectCommand::Replicate {
                from: "writer/".into(),
                to: "copy/".into(),
                exclusions: vec!["/data/".into(), "/log/".into()],
            }
        );
        ObjectCommand::parse("replicate writer writer/nested")
            .expect_err("a destination inside the source is refused");
        ObjectCommand::parse("replicate writer copy exclude=")
            .expect_err("an empty exclusion is refused");
        let error = ObjectCommand::parse("SELECT 1").expect_err("not a command");
        assert!(error.to_string().contains("not `SELECT 1`"), "{error}");
    }

    #[test]
    fn mirrors_changed_and_missing_keys_and_preserves_exclusions() {
        fn listing(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
            entries
                .iter()
                .map(|(key, tag)| ((*key).into(), (*tag).into()))
                .collect()
        }
        // The head's two versions have the same size and different bytes.
        let source = listing(&[
            ("meta/head", "2"),
            ("meta/unchanged", "3"),
            ("meta/new", "4"),
            ("table/data/changed", "5"),
            ("table/data/new", "6"),
        ]);
        let destination = listing(&[
            ("meta/head", "1"),
            ("meta/unchanged", "3"),
            ("meta/deleted", "7"),
            ("table/data/changed", "8"),
            ("table/data/deleted", "9"),
        ]);
        let (copies, deletes) = replication_plan(&source, &destination, &["/data/".into()]);
        assert_eq!(copies, ["meta/head", "meta/new"]);
        assert_eq!(deletes, ["meta/deleted"]);
        let (copies, deletes) = replication_plan(&source, &destination, &[]);
        assert_eq!(
            copies,
            [
                "meta/head",
                "meta/new",
                "table/data/changed",
                "table/data/new"
            ]
        );
        assert_eq!(deletes, ["meta/deleted", "table/data/deleted"]);
    }
}

#[cfg(test)]
mod proxy_tests {
    use super::{Duration, set_proxy_enabled_with_limits};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    async fn proxy_exchange(enabled: bool, replies: &[&str]) -> (u16, anyhow::Result<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().expect("proxy address").port();
        let mut requests = Vec::new();
        let serve = async {
            for reply in replies {
                let (stream, _) = listener.accept().await.expect("accept proxy request");
                let mut stream = BufReader::new(stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    let n = stream.read_line(&mut headers).await.expect("read headers");
                    assert_ne!(n, 0, "incomplete headers");
                }
                assert!(headers.starts_with("POST /proxies/store HTTP/1.1\r\n"));
                let length = headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .expect("content length")
                    .1
                    .trim()
                    .parse::<usize>()
                    .expect("numeric content length");
                let mut body = vec![0; length];
                stream.read_exact(&mut body).await.expect("read body");
                requests.push(serde_json::from_slice::<Value>(&body).expect("JSON body"));
                stream
                    .write_all(reply.as_bytes())
                    .await
                    .expect("send reply");
            }
            listener.accept().await.expect("accept another request");
        };
        let result = tokio::select! {
            result = set_proxy_enabled_with_limits(
                port, enabled, Duration::from_secs(1), Duration::from_secs(3),
            ) => result,
            () = serve => panic!("unexpected extra proxy request"),
        };
        assert_eq!(requests, vec![json!({ "enabled": enabled }); replies.len()]);
        (port, result)
    }

    #[tokio::test]
    async fn retries_proxy_update_after_a_lost_reply() {
        let (_, result) =
            proxy_exchange(false, &["", "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"]).await;
        result.expect("second request disables the proxy");
    }

    #[tokio::test]
    async fn does_not_retry_proxy_http_errors() {
        let (port, result) = proxy_exchange(
            true,
            &["HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\n\r\nboom"],
        )
        .await;
        let error = result.expect_err("the proxy rejected the update");
        assert_eq!(
            error.to_string(),
            format!("POST http://127.0.0.1:{port}/proxies/store: 500 Internal Server Error: boom")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{SharedConsumer, count_lease_holders, parse_key_sizes};
    use serde_json::json;

    fn lease(holder: &str, process: &str) -> serde_json::Value {
        json!({
            "format-version": 1,
            "holder-identity": holder,
            "holder-process": process,
            "generation": 3,
            "lease-duration-ms": 30_000,
            "acquire-time-ms": 1,
            "renew-time-ms": 2,
        })
    }

    /// A dataset's own lease, in its folder `<slug>-<UUID>`.
    fn own(slug: &str, n: u32) -> String {
        format!("v1/datasets/{slug}-0193a1b2-c3d4-7e5f-8a9b-{n:012x}/leases/writer.json")
    }

    /// Consumer `slug`'s lease.
    fn consumer(slug: &str) -> String {
        format!("v1/leases/consumer-{slug}-0123456789abcdef.json")
    }

    fn handed(from: &str, to: &str) -> serde_json::Value {
        let mut record = lease(from, &format!("{from}-process"));
        record["handoff-to"] = json!(to);
        record
    }

    fn released(holder: &str) -> serde_json::Value {
        let mut record = lease(holder, &format!("{holder}-process"));
        record["lease-duration-ms"] = json!(0);
        record
    }

    fn held(holder: &str) -> serde_json::Value {
        lease(holder, &format!("{holder}-process"))
    }

    fn groups(groups: &[&'static str]) -> Vec<SharedConsumer<'static>> {
        SharedConsumer::parse_all(groups).expect("groups")
    }

    /// Standalone units: `a` for A, then `b` for B.
    fn standalone(a: u32, b: u32) -> Vec<(String, serde_json::Value)> {
        (0..a)
            .map(|i| (own(&format!("d{i}"), i), held("a")))
            .chain((a..a + b).map(|i| (own(&format!("d{i}"), i), held("b"))))
            .collect()
    }

    /// Nine held write units split five and four, every lease of an instance
    /// naming its one process: a shared-slot unit counts once although its
    /// holder also holds each member's own `writer.json`, a unit being handed
    /// over counts for the instance it goes to, and a released lease counts
    /// for nobody.
    #[test]
    fn each_unit_counts_once_for_its_holder_and_a_released_lease_for_none() {
        let mut records = standalone(4, 3);
        // A: one shared-slot unit with two members.
        records.push((consumer("postgres-slot-x"), held("a")));
        records.push((own("s1", 10), held("a")));
        records.push((own("s2", 11), held("a")));
        // A shared-slot unit A is handing over to B, members and all.
        records.push((consumer("postgres-slot-y"), handed("a", "b")));
        records.push((own("s3", 12), handed("a", "b")));
        records.push((own("s4", 13), handed("a", "b")));
        // A lease its holder released on shutdown, still naming it.
        records.push((own("d8", 8), released("c")));

        assert_eq!(
            count_lease_holders(
                &records,
                &groups(&["postgres-slot-x=s1,s2", "postgres-slot-y=s3,s4"])
            )
            .expect("count"),
            vec![5, 4]
        );
    }

    /// A consumer whose members' own leases two instances hold is not one
    /// unit: each of its leases counts for its own holder, so the split
    /// never matches a balanced count.
    #[test]
    fn a_consumer_split_between_instances_counts_each_lease() {
        let shared = groups(&["postgres-slot-x=s1,s2"]);
        let mut records = standalone(4, 4);
        records.push((consumer("postgres-slot-x"), held("a")));
        records.push((own("s1", 10), held("a")));
        records.push((own("s2", 11), held("b")));
        assert_eq!(
            count_lease_holders(&records, &shared).expect("count"),
            vec![6, 5]
        );
        // Held together, the same nine units split five and four.
        records.last_mut().expect("s2").1 = held("a");
        assert_eq!(
            count_lease_holders(&records, &shared).expect("count"),
            vec![5, 4]
        );
    }

    /// A group folds only into its own consumer's lease, never into another
    /// consumer's that its members' holder happens to hold.
    #[test]
    fn a_group_folds_only_into_its_own_consumer() {
        let mut records = standalone(3, 4);
        // Consumer x on A, but both its members on B.
        records.push((consumer("postgres-slot-x"), held("a")));
        records.push((own("s1", 10), held("b")));
        records.push((own("s2", 11), held("b")));
        // Consumer y and its members on B.
        records.push((consumer("postgres-slot-y"), held("b")));
        records.push((own("s3", 12), held("b")));
        records.push((own("s4", 13), held("b")));
        assert_eq!(
            count_lease_holders(
                &records,
                &groups(&["postgres-slot-x=s1,s2", "postgres-slot-y=s3,s4"])
            )
            .expect("count"),
            vec![7, 4]
        );
    }

    /// Members handed to an instance other than the consumer's do not fold.
    #[test]
    fn members_handed_elsewhere_than_the_consumer_do_not_fold() {
        let mut records = standalone(4, 4);
        records.push((consumer("postgres-slot-x"), handed("a", "b")));
        records.push((own("s1", 10), handed("a", "c")));
        records.push((own("s2", 11), held("b")));
        assert_eq!(
            count_lease_holders(&records, &groups(&["postgres-slot-x=s1,s2"])).expect("count"),
            vec![6, 4, 1]
        );
    }

    /// A consumer missing a member's own lease, released or never written, is
    /// not a whole unit: its consumer and remaining member each count.
    #[test]
    fn a_consumer_missing_a_member_does_not_fold() {
        let shared = groups(&["postgres-slot-x=s1,s2"]);
        let mut records = standalone(4, 4);
        records.push((consumer("postgres-slot-x"), held("a")));
        records.push((own("s1", 10), held("a")));
        assert_eq!(
            count_lease_holders(&records, &shared).expect("count"),
            vec![6, 4]
        );
        records.push((own("s2", 11), released("a")));
        assert_eq!(
            count_lease_holders(&records, &shared).expect("count"),
            vec![6, 4]
        );
    }

    /// A member's folder is found by Cayenne's slug of its name (lowercased,
    /// punctuation as `-`, at most 40 characters); a dataset whose name a
    /// member's begins with, or a folder with no UUID, is not a member.
    #[test]
    fn only_a_named_members_own_lease_is_folded() {
        let group: &'static str = Box::leak(
            format!("postgres-slot-x=s1,Sales.Orders,{}", "a".repeat(45)).into_boxed_str(),
        );
        let records = vec![
            (consumer("postgres-slot-x"), held("a")),
            (own("s1", 1), held("a")),
            (own("sales-orders", 2), held("a")),
            (own(&"a".repeat(40), 3), held("a")),
            (own("s10", 4), held("a")),
            (own("s1_x", 5), held("a")),
            (
                "v1/datasets/s1-not-a-uuid/leases/writer.json".to_string(),
                held("a"),
            ),
        ];
        assert_eq!(
            count_lease_holders(&records, &groups(&[group])).expect("count"),
            vec![4]
        );
        assert_eq!(count_lease_holders(&records, &[]).expect("count"), vec![7]);
    }

    /// Names one lease could stand for are refused: two members with one
    /// folder slug, or a consumer slug Cayenne may have cut short.
    #[test]
    fn ambiguous_names_are_refused() {
        let error = SharedConsumer::parse_all(&["postgres-slot-x=sales.orders,sales-orders"])
            .expect_err("one slug");
        assert!(error.to_string().contains("share a folder name"), "{error}");
        let error = SharedConsumer::parse_all(&["postgres-slot-x=s1", "postgres-slot-y=S1"])
            .expect_err("one slug across groups");
        assert!(error.to_string().contains("share a folder name"), "{error}");
        let long = format!("{}=s1", "x".repeat(40));
        let error = SharedConsumer::parse_all(&[long.as_str()]).expect_err("cut slug");
        assert!(error.to_string().contains("40 characters"), "{error}");
        SharedConsumer::parse_all(&[&format!("{}=s1", "x".repeat(39))])
            .expect("a 39-character consumer slug is unambiguous");
    }

    #[test]
    fn a_group_must_name_its_consumer_and_datasets() {
        for group in ["s1,s2", "=s1,s2", "postgres-slot-x=", "postgres-slot-x=,"] {
            assert!(
                SharedConsumer::parse(group)
                    .expect_err(group)
                    .to_string()
                    .contains("<consumer>=<dataset>,<dataset>..."),
                "{group}"
            );
        }
    }

    #[test]
    fn a_listing_with_sizes_parses_and_an_empty_one_is_empty() {
        assert_eq!(
            parse_key_sizes("state/a.vortex\t120\nstate/b/head\t7\n").expect("parse"),
            vec![
                ("state/a.vortex".to_string(), 120),
                ("state/b/head".to_string(), 7)
            ]
        );
        assert_eq!(parse_key_sizes("None\n").expect("parse"), Vec::new());
    }
}
