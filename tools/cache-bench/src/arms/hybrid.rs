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

//! `hybrid`: `mem` plus a disk cache of fixed-size blocks, filled on demand,
//! with the rest of every touched file fetched in the background at lower
//! priority than queries (the proposal).
//!
//! Parameters (default first):
//! - `block_kb=1024`: block size.
//! - `completion=on|off|budget_aware`: background completion of touched files;
//!   `on` skips files over a quarter of the budget (the proposal, v3); `off` is
//!   a plain on-demand block cache; `budget_aware` completes while resident
//!   bytes stay under 90 % of the budget, newest file first, nearest blocks
//!   first (ideas I7 + I3a).
//! - `admission=all|probation|bypass`: `probation` admits query reads larger
//!   than budget/8 (or past budget/8 within one query: scans, maintenance
//!   reads) and background fills into an LRU probation segment of budget/8;
//!   `bypass` serves those large reads without admitting them (fills still go
//!   to probation). A query hit promotes a probation block.
//! - `columns=all|used`: `used` completes only the byte ranges of columns
//!   queries read, from the file's footer (plan A2, V4b).
//! - `prefetch=off|open|prewarm|meta`: at open, fetch every file in the
//!   background (`open`) or before the first query (`prewarm`); `meta` fetches
//!   only the blocks holding each file's footer and zone maps into the main
//!   index, before the first query (A11e).
//! - `inflight=8`: background chunks (4 blocks each) in flight per file.
//! - `pause=on|off`: start no background chunk while a query waits on a read.
//!   `inflight=2,pause=off` is the earlier "polite" completion.
//! - `page_cache=on|off`: `off` writes and reads entries through `F_NOCACHE`
//!   descriptors and evicts entries left by an earlier process at open, so
//!   hits come from the device, as in a cache larger than RAM. macOS only.
//! - `readahead=off|column|sequential`, `ra_window=16`, `ra_inflight=24`:
//!   readahead at query priority (ideas I2): `column` fetches the next
//!   `ra_window` ranges of a column a query is scanning (from the footer),
//!   `sequential` the next blocks after a forward adjacent read (window
//!   doubling from 4 to `ra_window` blocks); `ra_inflight` runs in flight.
//! - `pin=off|tails`: footer and zone-map blocks in a protected class of 2 %
//!   of the budget, fetched for every file at open before the first query
//!   (ideas I6).
//! - `tail=none|retry|hedge`: the client's slow-first-byte policy on the
//!   modeled store (A11c): `retry` = 200 ms first-attempt first-byte timeout,
//!   then a fresh attempt; `hedge` = a second attempt after the observed P95
//!   first byte, at most 10 % of requests.
//! - `reader_depth=0`: Vortex splits in flight per opened file (0: default).
//! - `eviction=tinylfu|lru`: the main index's policy; `lru` admits every
//!   entry (the `TinyLFU` policy of moka rejects a new entry no more popular than the
//!   victim).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, ensure};
use async_trait::async_trait;
use object_store::ObjectStore;
use object_store::path::Path;

use super::{Arm, ArmContext, ArmStats, Background, BuiltArm, CacheCounters, Params, QueryHook};
use crate::disk_cache::{Admission, CachedStore, Completion, DiskCache, DiskCacheOptions, Eviction, Readahead};
use crate::modeled::TailPolicy;
use crate::page_cache::PageCache;

const BLOCK_KB: u64 = 1024;
const INFLIGHT: u64 = 8;
const RA_WINDOW: u64 = 16;
const RA_INFLIGHT: u64 = 24;

pub struct Hybrid {
    block_kb: u64,
    completion: String,
    prefetch: String,
    inflight: u64,
    pause: String,
    page_cache: String,
    admission: String,
    columns: String,
    readahead: String,
    ra_window: u64,
    ra_inflight: u64,
    pin: String,
    tail: String,
    reader_depth: u64,
    eviction: String,
}

impl Hybrid {
    pub fn from_params(p: &mut Params) -> Result<Box<dyn Arm>> {
        let arm = Self {
            block_kb: p.u64("block_kb", BLOCK_KB)?,
            completion: p.choice("completion", &["on", "off", "budget_aware"])?,
            prefetch: p.choice("prefetch", &["off", "open", "prewarm", "meta"])?,
            inflight: p.u64("inflight", INFLIGHT)?,
            pause: p.choice("pause", &["on", "off"])?,
            page_cache: p.choice("page_cache", &["on", "off"])?,
            admission: p.choice("admission", &["all", "probation", "bypass"])?,
            columns: p.choice("columns", &["all", "used"])?,
            readahead: p.choice("readahead", &["off", "column", "sequential"])?,
            ra_window: p.u64("ra_window", RA_WINDOW)?,
            ra_inflight: p.u64("ra_inflight", RA_INFLIGHT)?,
            pin: p.choice("pin", &["off", "tails"])?,
            tail: p.choice("tail", &["none", "retry", "hedge"])?,
            reader_depth: p.u64("reader_depth", 0)?,
            eviction: p.choice("eviction", &["tinylfu", "lru"])?,
        };
        ensure!(arm.ra_window > 0 && arm.ra_inflight > 0, "arm 'hybrid': ra_window and ra_inflight must be positive");
        if arm.page_cache == "off" {
            crate::page_cache::ensure_supported()?;
        }
        ensure!(arm.block_kb > 0, "arm 'hybrid': block_kb must be positive");
        ensure!(arm.inflight > 0, "arm 'hybrid': inflight must be positive");
        Ok(Box::new(arm))
    }
}

#[async_trait]
impl Arm for Hybrid {
    fn name(&self) -> String {
        let mut non_default = Vec::new();
        if self.block_kb != BLOCK_KB {
            non_default.push(format!("block_kb={}", self.block_kb));
        }
        if self.completion != "on" {
            non_default.push(format!("completion={}", self.completion));
        }
        if self.inflight != INFLIGHT {
            non_default.push(format!("inflight={}", self.inflight));
        }
        if self.pause != "on" {
            non_default.push(format!("pause={}", self.pause));
        }
        if self.prefetch != "off" {
            non_default.push(format!("prefetch={}", self.prefetch));
        }
        if self.page_cache != "on" {
            non_default.push(format!("page_cache={}", self.page_cache));
        }
        if self.admission != "all" {
            non_default.push(format!("admission={}", self.admission));
        }
        if self.columns != "all" {
            non_default.push(format!("columns={}", self.columns));
        }
        if self.readahead != "off" {
            non_default.push(format!("readahead={}", self.readahead));
        }
        if self.ra_window != RA_WINDOW {
            non_default.push(format!("ra_window={}", self.ra_window));
        }
        if self.ra_inflight != RA_INFLIGHT {
            non_default.push(format!("ra_inflight={}", self.ra_inflight));
        }
        if self.pin != "off" {
            non_default.push(format!("pin={}", self.pin));
        }
        if self.tail != "none" {
            non_default.push(format!("tail={}", self.tail));
        }
        if self.reader_depth != 0 {
            non_default.push(format!("reader_depth={}", self.reader_depth));
        }
        if self.eviction != "tinylfu" {
            non_default.push(format!("eviction={}", self.eviction));
        }
        if non_default.is_empty() {
            "hybrid".to_string()
        } else {
            format!("hybrid:{}", non_default.join(","))
        }
    }

    fn params(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("block_kb".to_string(), self.block_kb.to_string()),
            ("completion".to_string(), self.completion.clone()),
            ("inflight".to_string(), self.inflight.to_string()),
            ("pause".to_string(), self.pause.clone()),
            ("prefetch".to_string(), self.prefetch.clone()),
            ("page_cache".to_string(), self.page_cache.clone()),
            ("admission".to_string(), self.admission.clone()),
            ("columns".to_string(), self.columns.clone()),
            ("readahead".to_string(), self.readahead.clone()),
            ("ra_window".to_string(), self.ra_window.to_string()),
            ("ra_inflight".to_string(), self.ra_inflight.to_string()),
            ("pin".to_string(), self.pin.clone()),
            ("tail".to_string(), self.tail.clone()),
            ("reader_depth".to_string(), self.reader_depth.to_string()),
            ("eviction".to_string(), self.eviction.clone()),
        ])
    }

    async fn build(&self, ctx: &ArmContext) -> Result<BuiltArm> {
        let opts = DiskCacheOptions {
            block: self.block_kb * 1024,
            budget_bytes: ctx.disk_budget_bytes,
            reuse: ctx.reuse_cache,
            completion: match self.completion.as_str() {
                "off" => Completion::Off,
                "budget_aware" => Completion::BudgetAware,
                _ => Completion::Quarter,
            },
            admission: match self.admission.as_str() {
                "probation" => Admission::Probation,
                "bypass" => Admission::Bypass,
                _ => Admission::All,
            },
            column_aware: self.columns == "used",
            bg_inflight: usize::try_from(self.inflight)?,
            bg_pause: self.pause == "on",
            page_cache: if self.page_cache == "off" {
                PageCache::Bypass
            } else {
                PageCache::Use
            },
            readahead: match self.readahead.as_str() {
                "column" => Readahead::Column,
                "sequential" => Readahead::Sequential,
                _ => Readahead::Off,
            },
            ra_window: usize::try_from(self.ra_window)?,
            ra_inflight: usize::try_from(self.ra_inflight)?,
            protected_pct: if self.pin == "tails" { 2 } else { 0 },
            eviction: if self.eviction == "lru" { Eviction::Lru } else { Eviction::TinyLfu },
        };
        ctx.remote.set_policy(match self.tail.as_str() {
            "retry" => TailPolicy::Retry {
                first_attempt: std::time::Duration::from_millis(200),
            },
            "hedge" => TailPolicy::Hedge { quantile: 0.95 },
            _ => TailPolicy::None,
        });
        let opened = Instant::now();
        let disk = DiskCache::open(
            Arc::clone(&ctx.remote) as Arc<dyn ObjectStore>,
            &ctx.store_url,
            ctx.cache_dir.clone(),
            &opts,
        )
        .await?;
        let open_secs = opened.elapsed().as_secs_f64();
        let background: Option<Arc<dyn Background>> = (self.prefetch != "off" || self.pin != "off").then(|| {
            Arc::new(Prefetch {
                disk: Arc::clone(&disk),
                mode: self.prefetch.clone(),
            }) as Arc<dyn Background>
        });
        Ok(BuiltArm {
            store: Arc::new(CachedStore(Arc::clone(&disk))),
            setup_store: Arc::clone(&ctx.raw_remote),
            stats: Arc::new(Stats {
                disk: Arc::clone(&disk),
                open_secs,
            }),
            background,
            query_hook: Some(Arc::new(Hook(disk))),
            reader_depth: (self.reader_depth > 0).then(|| usize::try_from(self.reader_depth)).transpose()?,
        })
    }
}

struct Stats {
    disk: Arc<DiskCache>,
    open_secs: f64,
}

#[async_trait]
impl ArmStats for Stats {
    fn counters(&self) -> CacheCounters {
        use std::sync::atomic::Ordering::Relaxed;
        let s = &self.disk.stats;
        CacheCounters {
            hit_bytes: s.hit_bytes.load(Relaxed),
            fill_served_bytes: s.fill_served_bytes.load(Relaxed),
            fetched_bytes: s.fetched_bytes.load(Relaxed),
            fallback_reads: s.fallback_reads.load(Relaxed),
            bypass_reads: s.bypass_reads.load(Relaxed),
        }
    }

    async fn residency(&self) -> Option<(u64, u64)> {
        Some((self.disk.resident_bytes().await, self.disk.entries().await))
    }

    fn open_secs(&self) -> Option<f64> {
        Some(self.open_secs)
    }

    async fn info(&self) -> serde_json::Value {
        use std::sync::atomic::Ordering::Relaxed;
        let s = &self.disk.stats;
        serde_json::json!({
            "large_reads": s.large_reads.load(Relaxed),
            "probation_fill_bytes": s.probation_fill_bytes.load(Relaxed),
            "probation_resident_bytes": self.disk.probation_bytes().await,
            "transient_bytes": s.transient_bytes.load(Relaxed),
            "promotions": s.promotions.load(Relaxed),
            "unprojected_blocks": s.unprojected_blocks.load(Relaxed),
            "completion_skipped_bytes": s.completion_skipped_bytes.load(Relaxed),
            "readahead_bytes": s.readahead_bytes.load(Relaxed),
            "meta_fill_bytes": s.meta_fill_bytes.load(Relaxed),
            "fill_writes": s.fill_writes.load(Relaxed),
            "fill_write_us": s.fill_write_us.load(Relaxed),
            "fill_write_max_us": s.fill_write_max_us.load(Relaxed),
            "readahead_runs": s.readahead_runs.load(Relaxed),
            "pinned_fill_bytes": s.pinned_fill_bytes.load(Relaxed),
            "pinned_resident_bytes": self.disk.pinned_bytes().await,
            "used_columns": self.disk.used_columns(),
        })
    }
}

struct Hook(Arc<DiskCache>);

impl QueryHook for Hook {
    fn begin_query(&self) {
        self.0.begin_query();
    }
}

/// Work at open: the protected blocks of every file (with `pin=tails`, waited
/// for), then every file in the background (`open`) or before the first query
/// (`prewarm`), or the footer and zone-map blocks of every file before the
/// first query (`meta`).
struct Prefetch {
    disk: Arc<DiskCache>,
    mode: String,
}

#[async_trait]
impl Background for Prefetch {
    async fn on_open(&self, files: &[Path]) -> Result<Option<f64>> {
        let started = Instant::now();
        self.disk.prefetch_tails(files).await?;
        match self.mode.as_str() {
            "open" => {
                for f in files {
                    self.disk.prefetch_at_open(f);
                }
            }
            "prewarm" => {
                futures::future::try_join_all(files.iter().map(|f| self.disk.prewarm(f))).await?;
            }
            "meta" => self.disk.prefetch_meta(files).await?,
            _ => {}
        }
        let waited = matches!(self.mode.as_str(), "prewarm" | "meta") || self.disk.pins();
        Ok(waited.then(|| started.elapsed().as_secs_f64()))
    }
}
