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

//! Arms: one arrangement of caches under the scan path each. An arm is named
//! on the command line as `name[:key=value,...]`, for example
//! `hybrid:block_kb=1024,completion=on,prefetch=open`. See the README's
//! "Adding an arm".

mod hybrid;
mod local;
mod mem;
mod seg;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use object_store::ObjectStore;
use object_store::path::Path;

use crate::modeled::ModeledStore;

/// What an arm is built from.
pub struct ArmContext {
    /// The remote as queries see it: counted, and with modeled latency unless
    /// the profile is `none`.
    pub remote: Arc<ModeledStore>,
    /// The same objects without latency or counting, for work off the clock.
    pub raw_remote: Arc<dyn ObjectStore>,
    /// Local directory holding `<table>/*.vortex` (the `local` arm reads it).
    pub data_dir: PathBuf,
    /// Directory an arm may keep a disk cache in.
    pub cache_dir: PathBuf,
    /// Disk budget in bytes (`u64::MAX / 2` when unbounded).
    pub disk_budget_bytes: u64,
    /// Keep the cache a previous process left behind (restart phases).
    pub reuse_cache: bool,
    /// The URL the store is registered under; part of every cache key.
    pub store_url: String,
}

/// An arm ready to serve queries.
pub struct BuiltArm {
    /// The store the measured session reads through.
    pub store: Arc<dyn ObjectStore>,
    /// The same objects, read off the clock to infer the schema and the
    /// per-file statistics the measured table is given.
    pub setup_store: Arc<dyn ObjectStore>,
    pub stats: Arc<dyn ArmStats>,
    pub background: Option<Arc<dyn Background>>,
    /// Told when each query starts (an arm whose cache classifies reads by
    /// query); `None` for arms that do not need it.
    pub query_hook: Option<Arc<dyn QueryHook>>,
    /// Vortex scan concurrency for the measured table (splits in flight per
    /// opened file: `ScanConcurrency::Explicit`); `None`: the default (`Auto`).
    pub reader_depth: Option<usize>,
}

/// Called by the runner before every query, warm-up included. Queries of one
/// client run one at a time.
pub trait QueryHook: Send + Sync {
    fn begin_query(&self);
}

/// Cache counters, cumulative since the arm was built.
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheCounters {
    pub hit_bytes: u64,
    pub fill_served_bytes: u64,
    pub fetched_bytes: u64,
    pub fallback_reads: u64,
    pub bypass_reads: u64,
}

/// What an arm reports beyond the remote request counters, which the runner
/// takes from [`ArmContext::remote`].
#[async_trait]
pub trait ArmStats: Send + Sync {
    /// Cache counters; zero for an arm with no cache of its own.
    fn counters(&self) -> CacheCounters;
    /// Resident bytes and entries of the arm's cache; `None` without one.
    async fn residency(&self) -> Option<(u64, u64)>;
    /// Seconds spent opening the cache (index rebuild on restart).
    fn open_secs(&self) -> Option<f64>;
    /// Arm-specific cumulative counters and state for the result line
    /// (`arm_info`); `null` by default.
    async fn info(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

/// Work an arm does once the table is registered, before the first query.
#[async_trait]
pub trait Background: Send + Sync {
    /// Called with every file of the table. Returns the seconds spent when the
    /// arm waits for its work (prewarm), `None` when it runs in the background.
    async fn on_open(&self, files: &[Path]) -> Result<Option<f64>>;
}

#[async_trait]
pub trait Arm: Send + Sync {
    /// The arm as written on the command line, with parameters that differ
    /// from their defaults: `hybrid`, `hybrid:completion=off`.
    fn name(&self) -> String;
    /// Every parameter with its value, for the result line.
    fn params(&self) -> BTreeMap<String, String>;
    async fn build(&self, ctx: &ArmContext) -> Result<BuiltArm>;
}

/// An arm with no cache of its own.
pub struct NoCache;

#[async_trait]
impl ArmStats for NoCache {
    fn counters(&self) -> CacheCounters {
        CacheCounters::default()
    }

    async fn residency(&self) -> Option<(u64, u64)> {
        None
    }

    fn open_secs(&self) -> Option<f64> {
        None
    }
}

type Constructor = fn(&mut Params) -> Result<Box<dyn Arm>>;

/// The registry: name, one-line description, constructor.
const ARMS: &[(&str, &str, Constructor)] = &[
    ("mem", "memory caches only (segment cache, footer cache): Cayenne today", mem::Mem::from_params),
    ("hybrid", "mem plus a disk cache of blocks with background completion (the proposal)", hybrid::Hybrid::from_params),
    ("local", "data on local disk, memory caches only: the reference", local::Local::from_params),
    ("seg", "mem plus a disk tier of Vortex segments with footer tails, a wider merge window and merged-read neighbours (ideas V1+V2+V3)", seg::SegArm::from_params),
];

pub fn describe() -> String {
    ARMS.iter().map(|(n, d, _)| format!("{n}: {d}")).collect::<Vec<_>>().join("; ")
}

/// Parses `name[:key=value,...]` into an arm.
pub fn parse(spec: &str) -> Result<Box<dyn Arm>> {
    let (name, rest) = spec.split_once(':').unwrap_or((spec, ""));
    let mut params = Params::parse(name, rest)?;
    let Some((_, _, ctor)) = ARMS.iter().find(|(n, _, _)| *n == name) else {
        bail!(
            "unknown arm '{name}'; expected one of {}",
            ARMS.iter().map(|(n, _, _)| *n).collect::<Vec<_>>().join(", ")
        );
    };
    let arm = ctor(&mut params)?;
    params.finish()?;
    Ok(arm)
}

/// `key=value` parameters of one arm; every key must be consumed.
pub struct Params {
    arm: String,
    values: BTreeMap<String, String>,
}

impl Params {
    fn parse(arm: &str, s: &str) -> Result<Self> {
        let mut values = BTreeMap::new();
        for kv in s.split(',').filter(|kv| !kv.is_empty()) {
            let Some((k, v)) = kv.split_once('=') else {
                bail!("arm '{arm}': parameter '{kv}' is not key=value");
            };
            if values.insert(k.trim().to_string(), v.trim().to_string()).is_some() {
                bail!("arm '{arm}': parameter '{k}' given twice");
            }
        }
        Ok(Self {
            arm: arm.to_string(),
            values,
        })
    }

    pub fn u64(&mut self, key: &str, default: u64) -> Result<u64> {
        match self.values.remove(key) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| anyhow::anyhow!("arm '{}': {key}={v} is not a non-negative integer", self.arm)),
        }
    }

    /// One of `choices`, the first being the default.
    pub fn choice(&mut self, key: &str, choices: &[&str]) -> Result<String> {
        match self.values.remove(key) {
            None => Ok(choices[0].to_string()),
            Some(v) if choices.contains(&v.as_str()) => Ok(v),
            Some(v) => bail!("arm '{}': {key}={v}; expected one of {}", self.arm, choices.join(", ")),
        }
    }

    fn finish(self) -> Result<()> {
        if let Some(k) = self.values.keys().next() {
            bail!("arm '{}' has no parameter '{k}'", self.arm);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_carry_only_non_default_parameters() {
        assert_eq!(parse("hybrid").expect("arm").name(), "hybrid");
        assert_eq!(parse("hybrid:block_kb=1024,completion=on").expect("arm").name(), "hybrid");
        assert_eq!(
            parse("hybrid:completion=off,block_kb=256").expect("arm").name(),
            "hybrid:block_kb=256,completion=off"
        );
        assert_eq!(parse("mem").expect("arm").name(), "mem");
    }

    #[test]
    fn rejects_unknown_arms_and_parameters() {
        assert_eq!(
            parse("file").err().map(|e| e.to_string()),
            Some("unknown arm 'file'; expected one of mem, hybrid, local, seg".to_string())
        );
        assert_eq!(
            parse("mem:block_kb=1").err().map(|e| e.to_string()),
            Some("arm 'mem' has no parameter 'block_kb'".to_string())
        );
        assert_eq!(
            parse("hybrid:prefetch=all").err().map(|e| e.to_string()),
            Some("arm 'hybrid': prefetch=all; expected one of off, open, prewarm, meta".to_string())
        );
    }
}
