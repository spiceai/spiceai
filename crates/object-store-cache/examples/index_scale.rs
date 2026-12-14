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

//! Open time, memory and entry count of the node cache index at scale.
//!
//! Fills slabs with `--entries` tiny blocks (keys shaped like real ones:
//! many objects of 1,000 blocks each), closes cleanly, then reopens through
//! `NodeCache` and reports time, RSS and the entry count. With
//! `--drop-index` it also deletes every slab `.idx` and times the full-scan
//! reopen.
//!
//! An entry takes a 4 KiB header page plus its data padded to 4 KiB, so even
//! 64 bytes of data cost 8 KiB on disk: 10.5 M entries are about 80 GiB.
//!
//! ```text
//! cargo build --release -p object-store-cache --example index_scale
//! target/release/examples/index_scale <dir> [--entries N] [--drop-index]
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::DateTime;
use futures::StreamExt;
use object_store_cache::testing::{
    BLOCKS_DIR, BlockKey, BlockStore, ObjectKey, Reserve, SLAB_DIR, SlabStore, StoredMeta, Stream,
    Tuning, entry_len, open_with,
};
use object_store_cache::{Error as CacheError, NodeCache, NodeCacheConfig};

type Error = Box<dyn std::error::Error + Send + Sync>;

const BLOCKS_PER_OBJECT: u64 = 1_000;
const DATA_BYTES: u64 = 64;
const SLAB_BYTES: u64 = 256 << 20;
const PUTS_IN_FLIGHT: usize = 128;
const NAMESPACE: &str = "s3://scale-bucket/warehouse/";

fn rss_mib() -> Result<f64, Error> {
    let bytes = runtime_resources::process_resident_memory_bytes()
        .ok_or("the process's resident memory is unavailable")?;
    #[expect(clippy::cast_precision_loss, reason = "display")]
    Ok(bytes as f64 / (1024.0 * 1024.0))
}

#[expect(clippy::cast_precision_loss, reason = "display")]
fn gib(bytes: u64) -> f64 {
    bytes as f64 / f64::from(1u32 << 30)
}

/// Peak RSS of the process so far (bytes on macOS, KiB on Linux).
fn peak_rss_mib() -> f64 {
    // SAFETY: `getrusage` writes into the zeroed struct we own.
    let max = unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &raw mut ru);
        ru.ru_maxrss
    };
    #[expect(clippy::cast_precision_loss, reason = "display")]
    let max = max as f64;
    if cfg!(target_os = "macos") {
        max / (1024.0 * 1024.0)
    } else {
        max / 1024.0
    }
}

fn report_rss(label: &str) -> Result<(), Error> {
    println!(
        "rss {label}: current={:.0} MiB peak_so_far={:.0} MiB",
        rss_mib()?,
        peak_rss_mib()
    );
    Ok(())
}

/// Apparent bytes of the `.dat` and `.idx` files under `<dir>/blocks/slabs`.
fn disk_bytes(dir: &Path) -> Result<(u64, u64), Error> {
    let (mut dat, mut idx) = (0, 0);
    for e in std::fs::read_dir(dir.join(BLOCKS_DIR).join(SLAB_DIR))? {
        let e = e?;
        let len = e.metadata()?.len();
        match e.path().extension().and_then(|x| x.to_str()) {
            Some("dat") => dat += len,
            Some("idx") => idx += len,
            _ => {}
        }
    }
    Ok((dat, idx))
}

fn block_key(n: u64) -> (BlockKey, StoredMeta) {
    let object = n / BLOCKS_PER_OBJECT;
    let key = BlockKey::new(
        ObjectKey {
            store: NAMESPACE.into(),
            path: format!(
                "tables/t{:03}/data/part-{object:08}-0f3c9a52-7b1e-4d6a-9c80-5e2a1b7d4f66.vortex",
                object % 500
            )
            .into(),
            block_size: DATA_BYTES,
        },
        n % BLOCKS_PER_OBJECT,
    );
    let meta = StoredMeta {
        e_tag: Some(format!("\"{object:016x}\"")),
        last_modified: DateTime::from_timestamp(
            1_700_000_000 + i64::try_from(object).unwrap_or(0),
            0,
        ),
        version: None,
        size: Some(BLOCKS_PER_OBJECT * DATA_BYTES),
    };
    (key, meta)
}

async fn fill(dir: &Path, entries: u64) -> Result<(), Error> {
    let store = SlabStore::open(dir, SLAB_BYTES).await?;
    let store_ref = &*store;
    let data = Bytes::from(vec![7u8; usize::try_from(DATA_BYTES)?]);
    let started = Instant::now();
    let mut puts = futures::stream::iter(0..entries)
        .map(move |n| {
            let data = data.clone();
            async move {
                let (key, meta) = block_key(n);
                store_ref.put(&key, data, &meta, Stream::Fill).await
            }
        })
        .buffer_unordered(PUTS_IN_FLIGHT);
    let mut done = 0u64;
    while let Some(r) = puts.next().await {
        r?;
        done += 1;
        if done.is_multiple_of(1_000_000) {
            println!(
                "fill: {done} entries, {:.1}s",
                started.elapsed().as_secs_f64()
            );
        }
    }
    drop(puts);
    if store_ref.len() != entries {
        return Err(format!("fill: store holds {} of {entries} entries", store_ref.len()).into());
    }
    store_ref.close().await?;
    println!(
        "fill+close: {entries} entries, {:.1}s",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

/// A dropped cache can still hold the directory lock briefly.
async fn open_cache(dir: &Path, entries: u64) -> Result<(Arc<NodeCache>, Duration), Error> {
    // Budget well above what was written, and no free-space reserve, so the
    // open reclaims nothing.
    let budget = entries
        .saturating_mul(entry_len(DATA_BYTES))
        .saturating_mul(4);
    let tuning = Tuning {
        volume_reserve: Some(Reserve {
            permille: 0,
            min_bytes: 0,
            max_bytes: u64::MAX,
            refill_permille: 50,
        }),
        ..Tuning::default()
    };
    for _ in 0..100 {
        let started = Instant::now();
        match open_with(NodeCacheConfig::new(dir, budget), tuning.clone()).await {
            Ok(cache) => return Ok((cache, started.elapsed())),
            Err(CacheError::Locked { .. }) => tokio::time::sleep(Duration::from_millis(100)).await,
            Err(e) => return Err(e.into()),
        }
    }
    Err("directory stayed locked".into())
}

async fn reopen(dir: &Path, entries: u64, label: &str) -> Result<Arc<NodeCache>, Error> {
    let (cache, took) = open_cache(dir, entries).await?;
    let stats = cache.stats();
    println!(
        "{label}: open={:.3}s entries={} quarantined_slabs={}",
        took.as_secs_f64(),
        stats.entries,
        stats.quarantined_slabs
    );
    report_rss(&format!("after {label}"))?;
    if stats.entries != entries {
        return Err(format!(
            "{label}: reopened {} entries, wrote {entries}",
            stats.entries
        )
        .into());
    }
    Ok(cache)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let mut dir: Option<PathBuf> = None;
    let mut entries = 10_500_000u64;
    let mut drop_index = false;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--entries" => entries = args.next().ok_or("--entries needs a value")?.parse()?,
            "--drop-index" => drop_index = true,
            other if !other.starts_with("--") && dir.is_none() => dir = Some(other.into()),
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    let dir = dir.ok_or("usage: index_scale <dir> [--entries N] [--drop-index]")?;
    let expected = entries * entry_len(DATA_BYTES);
    println!(
        "entries={entries} objects={} expected_disk={:.1} GiB dir={}",
        entries.div_ceil(BLOCKS_PER_OBJECT),
        gib(expected),
        dir.display()
    );

    report_rss("before fill")?;
    // Where the cache keeps its blocks, so the reopen finds them.
    fill(&dir.join(BLOCKS_DIR), entries).await?;
    report_rss("after fill")?;
    let (dat, idx) = disk_bytes(&dir)?;
    println!(
        "disk: dat={dat} B idx={idx} B total={:.2} GiB",
        gib(dat + idx)
    );

    let cache = reopen(&dir, entries, "reopen with index").await?;
    if drop_index {
        cache.close().await?;
        drop(cache);
        let mut dropped = 0;
        for e in std::fs::read_dir(dir.join(BLOCKS_DIR).join(SLAB_DIR))? {
            let p = e?.path();
            if p.extension().is_some_and(|x| x == "idx") {
                std::fs::remove_file(p)?;
                dropped += 1;
            }
        }
        println!("removed {dropped} index files");
        let cache = reopen(&dir, entries, "reopen full scan").await?;
        cache.close().await?;
    }
    Ok(())
}
