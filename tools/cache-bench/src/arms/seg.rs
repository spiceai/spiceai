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

//! `seg`: `mem` plus a disk tier of Vortex segments under the process segment
//! cache, the segment-keyed alternative to `hybrid` in its strongest form
//! (`ideas.md` part 1: segments, footer tails V1, a wider read-merge window
//! V2, the neighbours of every merged read V3), with the block design's fill
//! policy (prefetch at open, admission `bypass`, reader depth 16). See
//! `seg_disk.rs`.
//!
//! Parameters (default first):
//! - `prefetch=open|off`: every file's segments in the background at open
//!   (a file over a quarter of the budget skipped).
//! - `columns=all|used`: `used` prefetches only the segments of columns
//!   queries read (and file-level metadata); a column read later is
//!   prefetched for every opened file.
//! - `admission=bypass|all`: `bypass` writes nothing a query reads once it has
//!   requested more than budget/8 bytes.
//! - `neighbours=on|off`: write every whole segment of a merged read (V3).
//! - `tails=on|off`: keep each object's tail (footer) as a byte entry (V1).
//! - `coalesce_kb=4096`, `coalesce_max_kb=32768`: the reader's merge window
//!   (V2; Vortex's object-store default is 1024 / 16384); `coalesce_kb=0`
//!   keeps the default.
//! - `reader_depth=16`: Vortex splits in flight per opened file (0: `Auto`).
//! - `inflight=8`: prefetch reads in flight.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, ensure};
use async_trait::async_trait;
use object_store::ObjectStore;
use object_store::path::Path;
use vortex::io::CoalesceConfig;
use vortex_datafusion::{install_object_store_coalesce_config, install_segment_disk_tier};

use super::{Arm, ArmContext, ArmStats, Background, BuiltArm, CacheCounters, Params, QueryHook};
use crate::seg_disk::{SegDisk, SegDiskTier, SegOptions, SegStore};

const COALESCE_KB: u64 = 4096;
const COALESCE_MAX_KB: u64 = 32768;
const READER_DEPTH: u64 = 16;
const INFLIGHT: u64 = 8;

pub struct SegArm {
    prefetch: String,
    columns: String,
    admission: String,
    neighbours: String,
    tails: String,
    coalesce_kb: u64,
    coalesce_max_kb: u64,
    reader_depth: u64,
    inflight: u64,
}

impl SegArm {
    pub fn from_params(p: &mut Params) -> Result<Box<dyn Arm>> {
        let arm = Self {
            prefetch: p.choice("prefetch", &["open", "off"])?,
            columns: p.choice("columns", &["all", "used"])?,
            admission: p.choice("admission", &["bypass", "all"])?,
            neighbours: p.choice("neighbours", &["on", "off"])?,
            tails: p.choice("tails", &["on", "off"])?,
            coalesce_kb: p.u64("coalesce_kb", COALESCE_KB)?,
            coalesce_max_kb: p.u64("coalesce_max_kb", COALESCE_MAX_KB)?,
            reader_depth: p.u64("reader_depth", READER_DEPTH)?,
            inflight: p.u64("inflight", INFLIGHT)?,
        };
        ensure!(arm.inflight > 0, "arm 'seg': inflight must be positive");
        ensure!(
            arm.coalesce_kb == 0 || arm.coalesce_max_kb >= arm.coalesce_kb,
            "arm 'seg': coalesce_max_kb must be at least coalesce_kb"
        );
        Ok(Box::new(arm))
    }
}

#[async_trait]
impl Arm for SegArm {
    fn name(&self) -> String {
        let mut non_default = Vec::new();
        for (k, v, d) in [
            ("prefetch", &self.prefetch, "open"),
            ("columns", &self.columns, "all"),
            ("admission", &self.admission, "bypass"),
            ("neighbours", &self.neighbours, "on"),
            ("tails", &self.tails, "on"),
        ] {
            if v != d {
                non_default.push(format!("{k}={v}"));
            }
        }
        for (k, v, d) in [
            ("coalesce_kb", self.coalesce_kb, COALESCE_KB),
            ("coalesce_max_kb", self.coalesce_max_kb, COALESCE_MAX_KB),
            ("reader_depth", self.reader_depth, READER_DEPTH),
            ("inflight", self.inflight, INFLIGHT),
        ] {
            if v != d {
                non_default.push(format!("{k}={v}"));
            }
        }
        if non_default.is_empty() {
            "seg".to_string()
        } else {
            format!("seg:{}", non_default.join(","))
        }
    }

    fn params(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("prefetch".to_string(), self.prefetch.clone()),
            ("columns".to_string(), self.columns.clone()),
            ("admission".to_string(), self.admission.clone()),
            ("neighbours".to_string(), self.neighbours.clone()),
            ("tails".to_string(), self.tails.clone()),
            ("coalesce_kb".to_string(), self.coalesce_kb.to_string()),
            ("coalesce_max_kb".to_string(), self.coalesce_max_kb.to_string()),
            ("reader_depth".to_string(), self.reader_depth.to_string()),
            ("inflight".to_string(), self.inflight.to_string()),
        ])
    }

    async fn build(&self, ctx: &ArmContext) -> Result<BuiltArm> {
        if self.coalesce_kb > 0 {
            ensure!(
                install_object_store_coalesce_config(CoalesceConfig::new(
                    self.coalesce_kb * 1024,
                    self.coalesce_max_kb * 1024
                )),
                "arm 'seg': a read-merge window is already installed in this process"
            );
        }
        let opts = SegOptions {
            budget_bytes: ctx.disk_budget_bytes,
            reuse: ctx.reuse_cache,
            prefetch_open: self.prefetch == "open",
            column_aware: self.columns == "used",
            bypass: self.admission == "bypass",
            neighbours: self.neighbours == "on",
            tails: self.tails == "on",
            bg_inflight: usize::try_from(self.inflight)?,
        };
        // A fresh run starts from an empty cache directory, as `hybrid` does.
        if !ctx.reuse_cache && ctx.cache_dir.exists() {
            std::fs::remove_dir_all(&ctx.cache_dir)?;
        }
        let opened = Instant::now();
        let disk = SegDisk::open(
            Arc::clone(&ctx.remote) as Arc<dyn ObjectStore>,
            ctx.cache_dir.join("segments"),
            &opts,
        )
        .await?;
        let open_secs = opened.elapsed().as_secs_f64();
        ensure!(
            install_segment_disk_tier(Arc::new(SegDiskTier(Arc::clone(&disk)))),
            "arm 'seg': a segment disk tier is already installed in this process"
        );
        Ok(BuiltArm {
            store: Arc::new(SegStore(Arc::clone(&disk))),
            setup_store: Arc::clone(&ctx.raw_remote),
            stats: Arc::new(Stats {
                disk: Arc::clone(&disk),
                open_secs,
                coalesce: (self.coalesce_kb, self.coalesce_max_kb),
            }),
            background: Some(Arc::new(Open(Arc::clone(&disk)))),
            query_hook: Some(Arc::new(Hook(disk))),
            reader_depth: (self.reader_depth > 0).then(|| usize::try_from(self.reader_depth)).transpose()?,
        })
    }
}

struct Stats {
    disk: Arc<SegDisk>,
    open_secs: f64,
    coalesce: (u64, u64),
}

#[async_trait]
impl ArmStats for Stats {
    fn counters(&self) -> CacheCounters {
        use std::sync::atomic::Ordering::Relaxed;
        let s = &self.disk.stats;
        CacheCounters {
            hit_bytes: s.hit_bytes.load(Relaxed),
            fill_served_bytes: 0,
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
            "seg_hits": s.seg_hits.load(Relaxed),
            "seg_puts": s.seg_puts.load(Relaxed),
            "seg_put_bytes": s.seg_put_bytes.load(Relaxed),
            "admission_skipped": s.admission_skipped.load(Relaxed),
            "neighbour_segments": s.neighbour_segments.load(Relaxed),
            "neighbour_bytes": s.neighbour_bytes.load(Relaxed),
            "tail_hits": s.tail_hits.load(Relaxed),
            "tail_fetches": s.tail_fetches.load(Relaxed),
            "tail_fetch_bytes": s.tail_fetch_bytes.load(Relaxed),
            "tail_entries": self.disk.tail_count(),
            "tail_resident_bytes": self.disk.tail_bytes(),
            "segment_entries": self.disk.segment_entries().await,
            "prefetch_bytes": s.prefetch_bytes.load(Relaxed),
            "damaged": s.damaged.load(Relaxed),
            "promotions": s.promotions.load(Relaxed),
            "probation_resident_bytes": self.disk.probation_bytes().await,
            "fill_writes": s.fill_writes.load(Relaxed),
            "fill_write_us": s.fill_write_us.load(Relaxed),
            "fill_write_max_us": s.fill_write_max_us.load(Relaxed),
            "used_columns": self.disk.used_columns(),
            "coalesce_kb": self.coalesce.0,
            "coalesce_max_kb": self.coalesce.1,
        })
    }
}

struct Hook(Arc<SegDisk>);

impl QueryHook for Hook {
    fn begin_query(&self) {
        self.0.begin_query();
    }
}

/// Work at open, all in the background: tails of every file, then (with
/// prefetch) every file's planned segments.
struct Open(Arc<SegDisk>);

#[async_trait]
impl Background for Open {
    async fn on_open(&self, files: &[Path]) -> Result<Option<f64>> {
        self.0.on_open(files);
        Ok(None)
    }
}
