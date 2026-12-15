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

//! `warm-tier-bench a14`: plan Task A14 Step 2. Synthetic metastore objects (and
//! Vortex footer regions) of the counts and sizes `a14-non-vortex-reads.md`
//! derives, read with the design's cold-open request pattern (head; then the
//! checkpoint root and the tail batches in parallel; then pages; then deletion
//! vectors), 16 requests in flight, from the modeled store or from a filled
//! `object_store_cache::NodeCache` (the shipped warm tier, default
//! tuning: 1 MiB blocks, caching what `spiced` caches: data files and
//! deletion vectors, not metastore objects).
//!
//! - `gen --dir D`: writes every cell's objects under `D/bucket/<cell>/` as
//!   sparse files (a 4 KiB header naming the object, the rest a hole), so a
//!   read costs the model's time, not the device's.
//! - `fill --dir D --cell C --cache-dir X`: reads every object of the cell
//!   through a node cache in `X` until a pass fetches nothing (off the clock;
//!   for `pk-paged`, one warm-up of Zipf lookups under the cell's budget).
//! - `run --dir D --cell C --arm A --opens N --seed S --out F`: N opens, one
//!   JSON line each. Arms: `modeled` (no cache), `disk` (the filled cache,
//!   reopened per open; page cache on), `disk-nopc` (the cache's files evicted
//!   from the page cache before each open, so each open's first read of an
//!   entry comes from the device).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Args, Subcommand};
use futures::{StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use object_store_cache::{Cacheable, NodeCache, NodeCacheConfig};
use serde_json::json;

use crate::modeled::{ModeledStore, Profile};
use crate::rng::Rng;
use crate::stats::{pct, read_digest};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;
/// Requests in flight (the design says "bounded concurrency"; A14 Step 1 assumes 16).
const IN_FLIGHT: usize = 16;
/// The namespace the node cache keys the bucket's blocks under.
const STORE_ID: &str = "s3://a14";
const HEADER: u64 = 4096;
/// Fill passes at most; a pass refetches the blocks whose writes were dropped.
const FILL_PASSES: u32 = 4;

#[derive(Args, Debug)]
pub struct A14Args {
    #[command(subcommand)]
    cmd: A14Cmd,
}

#[derive(Subcommand, Debug)]
enum A14Cmd {
    /// Write the synthetic objects of every cell (or of `--cell`).
    Gen {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        cell: Option<String>,
    },
    /// Fill a node cache with one cell's objects (off the clock).
    Fill {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        cell: String,
        #[arg(long)]
        cache_dir: PathBuf,
        #[arg(long, default_value_t = 7)]
        seed: u64,
    },
    /// Measure opens of one cell through one arm.
    Run {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        cell: String,
        /// modeled | disk | disk-nopc
        #[arg(long)]
        arm: String,
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 10)]
        opens: u64,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value = "")]
        label: String,
        #[arg(long, default_value = "")]
        tag: String,
    },
    /// List the cells.
    Cells,
}

/// A group of same-size objects.
#[derive(Clone, Debug)]
struct Group {
    prefix: &'static str,
    count: u64,
    size: u64,
}

/// Footer-region files: `count` objects of `size` bytes whose last
/// `footer + zones` bytes are read (footer at the end, zone maps before it).
#[derive(Clone, Debug)]
struct Footers {
    count: u64,
    size: u64,
    footer: u64,
    zones: u64,
}

#[derive(Clone, Debug)]
enum Pattern {
    /// head; root ∥ batches; pages; deletion vectors (each phase 16 in flight).
    Open {
        phases: Vec<Vec<Group>>,
        dvs: Option<Group>,
    },
    /// Zipf (s = 1) page lookups, `lookups` per open, 16 in flight, under a
    /// disk budget of `budget` bytes.
    Paged {
        pages: Group,
        lookups: u64,
        warmup: u64,
        budget: u64,
    },
    /// Per file: 2 dependent footer reads (a third for every third file),
    /// then 3 zone-map reads in parallel (a fourth for every third file):
    /// 2.33 + 3.33 GETs per file, as measured on the engine layout [F-A20].
    Footers(Footers),
}

#[derive(Clone, Debug)]
struct Cell {
    name: &'static str,
    note: &'static str,
    pattern: Pattern,
}

/// Root, batches and pages of a cold open at a dataset size with `files`
/// live files (2 KiB per live-file entry, 2 MiB pages).
fn open_phases(files: u64) -> Vec<Vec<Group>> {
    let pages = (files * 2 * KIB).div_ceil(2 * MIB).max(1);
    vec![
        vec![
            Group {
                prefix: "root",
                count: 1,
                size: 1_153_434,
            },
            Group {
                prefix: "batch",
                count: 100,
                size: 64 * KIB,
            },
        ],
        vec![
            Group {
                prefix: "page",
                count: pages,
                size: 2 * MIB,
            },
            Group {
                prefix: "dvpage",
                count: 1,
                size: 150 * KIB,
            },
            Group {
                prefix: "stats",
                count: 1,
                size: 64 * KIB,
            },
            Group {
                prefix: "manifest",
                count: 1,
                size: MIB,
            },
        ],
    ]
}

/// Live files per dataset at the measured engine file size (~170 MB).
const FILES_10GB: u64 = 59;
const FILES_1TB: u64 = 5_883;
const FILES_10TB: u64 = 58_824;

fn cells() -> Vec<Cell> {
    vec![
        Cell {
            name: "control-10tb",
            note: "append-only cold open, 10 TB at 170 MB files (58,824 live files, 58 pages); the control",
            pattern: Pattern::Open {
                phases: open_phases(FILES_10TB),
                dvs: None,
            },
        },
        Cell {
            name: "dv-1tb-1pct",
            note: "cold open at 1 TB plus 1,000 deletion vectors of 1.2 MiB (1 % deleted, 4 B per row: assumed workload)",
            pattern: Pattern::Open {
                phases: open_phases(FILES_1TB),
                dvs: Some(Group {
                    prefix: "dv",
                    count: 1000,
                    size: 1_258_291,
                }),
            },
        },
        Cell {
            name: "dv-1tb-0.1pct",
            note: "cold open at 1 TB plus 1,000 deletion vectors of 120 KiB (0.1 %: assumed workload)",
            pattern: Pattern::Open {
                phases: open_phases(FILES_1TB),
                dvs: Some(Group {
                    prefix: "dv",
                    count: 1000,
                    size: 120 * KIB,
                }),
            },
        },
        Cell {
            name: "dv-10tb-1pct",
            note: "cold open at 10 TB plus 1,000 deletion vectors of 12 MiB (1 %: assumed workload)",
            pattern: Pattern::Open {
                phases: open_phases(FILES_10TB),
                dvs: Some(Group {
                    prefix: "dv",
                    count: 1000,
                    size: 12 * MIB,
                }),
            },
        },
        Cell {
            name: "pk-10gb",
            note: "writer open at 10 GB: cold open, then 1,280 PK-index pages of 4 MiB (16 B per key: assumed)",
            pattern: Pattern::Open {
                phases: {
                    let mut p = open_phases(FILES_10GB);
                    p.push(vec![Group {
                        prefix: "pk",
                        count: 1280,
                        size: 4 * MIB,
                    }]);
                    p
                },
                dvs: None,
            },
        },
        Cell {
            name: "pk-paged-1tb",
            note: "PK pages by key range on a 1 TB writer, scaled to a tenth: 12,800 pages of 4 MiB (50 GiB) under a 16 GiB disk budget, 2,000 Zipf (s = 1) lookups per open after 20,000 to warm",
            pattern: Pattern::Paged {
                pages: Group {
                    prefix: "pkp",
                    count: 12_800,
                    size: 4 * MIB,
                },
                lookups: 2000,
                warmup: 20_000,
                budget: 16 * 1024 * MIB,
            },
        },
        Cell {
            name: "footers-1tb-170",
            note: "first queries after a restart opening every file of 1 TB at 170 MB files: 5,883 files, footer 36 KiB, zone maps 45 KiB",
            pattern: Pattern::Footers(Footers {
                count: FILES_1TB,
                size: 170_000_000,
                footer: 36 * KIB,
                zones: 45 * KIB,
            }),
        },
        Cell {
            name: "footers-1tb-512",
            note: "the same at the 512 MB datalake default: 1,954 files, footer 108 KiB, zone maps 135 KiB",
            pattern: Pattern::Footers(Footers {
                count: 1954,
                size: 512_000_000,
                footer: 108 * KIB,
                zones: 135 * KIB,
            }),
        },
    ]
}

fn cell(name: &str) -> Result<Cell> {
    cells()
        .into_iter()
        .find(|c| c.name == name)
        .with_context(|| format!("unknown cell '{name}'; see `warm-tier-bench a14 cells`"))
}

/// Object `i` of a group, named where Cayenne keeps it: footer-region files
/// as data files and deletion vectors under a dataset's data path, every
/// metastore object under the catalog. The shipped cache admits only the
/// first two, so the disk arms cache what `spiced` caches.
fn obj(cell: &str, prefix: &str, i: u64) -> Path {
    let datasets = datasets(cell);
    match prefix {
        "file" => Path::from(format!("{datasets}/t/data/0/{i:06}.vortex")),
        "dv" => Path::from(format!("{datasets}/t/data/s1/deletions/{i:06}.arrow")),
        _ => Path::from(format!("{cell}/cayenne/v1/catalog/{prefix}/{i:06}")),
    }
}

/// Where a cell's datasets are, as `runtime.state.location` keeps them.
fn datasets(cell: &str) -> String {
    format!("{cell}/cayenne/v1/datasets")
}

fn head(cell: &str) -> Path {
    Path::from(format!("{cell}/head"))
}

/// Every object of a cell with its size (the head excluded).
fn objects(c: &Cell) -> Vec<(Path, u64)> {
    let mut out = Vec::new();
    let mut add = |g: &Group| {
        for i in 0..g.count {
            out.push((obj(c.name, g.prefix, i), g.size));
        }
    };
    match &c.pattern {
        Pattern::Open { phases, dvs } => {
            phases.iter().flatten().for_each(&mut add);
            dvs.iter().for_each(&mut add);
        }
        Pattern::Paged { pages, .. } => add(pages),
        Pattern::Footers(f) => {
            for i in 0..f.count {
                out.push((obj(c.name, "file", i), f.size));
            }
        }
    }
    out
}

/// Writes a sparse file of `size` bytes: a header naming it, and for footer
/// files the last `tail` bytes filled with a pattern.
fn write_sparse(path: &std::path::Path, name: &str, size: u64, tail: u64) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut f = std::fs::File::create(path)?;
    f.set_len(size)?;
    let mut header = name.as_bytes().to_vec();
    header.resize(usize::try_from(HEADER.min(size))?, 0xA5);
    f.write_all(&header)?;
    if tail > 0 {
        f.seek(SeekFrom::Start(size - tail))?;
        let pattern: Vec<u8> = (0..tail)
            .map(|i| u8::try_from(i % 251).unwrap_or(0))
            .collect();
        f.write_all(&pattern)?;
    }
    Ok(())
}

fn generate(dir: &std::path::Path, only: Option<&str>) -> Result<()> {
    for c in cells() {
        if only.is_some_and(|o| o != c.name) {
            continue;
        }
        let bucket = dir.join("bucket");
        let tail = match &c.pattern {
            Pattern::Footers(f) => f.footer + f.zones,
            _ => 0,
        };
        let mut n = 0u64;
        for (p, size) in objects(&c) {
            write_sparse(&bucket.join(p.as_ref()), p.as_ref(), size, tail)?;
            n += 1;
        }
        if matches!(c.pattern, Pattern::Open { .. }) {
            let h = head(c.name);
            write_sparse(&bucket.join(h.as_ref()), h.as_ref(), 128 * KIB, 0)?;
        }
        println!("{}: {n} objects", c.name);
    }
    Ok(())
}

fn budget_of(c: &Cell) -> u64 {
    match &c.pattern {
        Pattern::Paged { budget, .. } => *budget,
        _ => u64::MAX / 2,
    }
}

/// Zipf (s = 1) over `n` items by inverse CDF.
struct Zipf(Vec<f64>);

impl Zipf {
    #[expect(clippy::cast_precision_loss, reason = "harmonic weights")]
    fn new(n: u64) -> Self {
        let mut cdf = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
        let mut s = 0.0;
        for k in 1..=n {
            s += 1.0 / k as f64;
            cdf.push(s);
        }
        for v in &mut cdf {
            *v /= s;
        }
        Self(cdf)
    }

    fn draw(&self, d: &mut Rng) -> u64 {
        let u = d.unit();
        self.0.partition_point(|c| *c < u) as u64
    }
}

/// What one open read: GETs, bytes, digest; times in ms.
#[derive(Default)]
struct Outcome {
    ready_ms: f64,
    total_ms: f64,
    lat_ms: Vec<f64>,
    digest: u64,
    bytes: u64,
}

async fn read_all(
    store: &Arc<dyn ObjectStore>,
    objs: Vec<(Path, u64)>,
    out: &mut Outcome,
) -> Result<()> {
    let results: Vec<(Path, Bytes, f64)> = futures::stream::iter(objs.into_iter().map(|(p, _)| {
        let store = Arc::clone(store);
        async move {
            let t = Instant::now();
            let b = store.get(&p).await?.bytes().await?;
            Ok::<_, object_store::Error>((p, b, t.elapsed().as_secs_f64() * 1000.0))
        }
    }))
    .buffer_unordered(IN_FLIGHT)
    .try_collect()
    .await?;
    for (p, b, ms) in results {
        out.digest = out.digest.wrapping_add(read_digest(p.as_ref(), 0, &b));
        out.bytes += b.len() as u64;
        out.lat_ms.push(ms);
    }
    Ok(())
}

fn group_objects(cell: &str, groups: &[Group]) -> Vec<(Path, u64)> {
    groups
        .iter()
        .flat_map(|g| (0..g.count).map(move |i| (obj(cell, g.prefix, i), g.size)))
        .collect()
}

/// One cold open: head, then each phase; deletion vectors last.
async fn open_once(
    c: &Cell,
    store: &Arc<dyn ObjectStore>,
    phases: &[Vec<Group>],
    dvs: Option<&Group>,
) -> Result<Outcome> {
    let mut out = Outcome::default();
    let t = Instant::now();
    let head_path = head(c.name);
    let h = store.get(&head_path).await?.bytes().await?;
    out.digest = read_digest(head_path.as_ref(), 0, &h);
    out.bytes += h.len() as u64;
    for p in phases {
        read_all(store, group_objects(c.name, p), &mut out).await?;
    }
    out.ready_ms = t.elapsed().as_secs_f64() * 1000.0;
    if let Some(g) = dvs {
        read_all(
            store,
            group_objects(c.name, std::slice::from_ref(g)),
            &mut out,
        )
        .await?;
    }
    out.total_ms = t.elapsed().as_secs_f64() * 1000.0;
    Ok(out)
}

/// Zipf page lookups, 16 in flight.
async fn paged_once(
    c: &Cell,
    store: &Arc<dyn ObjectStore>,
    pages: &Group,
    lookups: u64,
    seed: u64,
) -> Result<Outcome> {
    let zipf = Zipf::new(pages.count);
    let mut d = Rng::for_client(seed, 0);
    let objs: Vec<(Path, u64)> = (0..lookups)
        .map(|_| (obj(c.name, pages.prefix, zipf.draw(&mut d)), pages.size))
        .collect();
    let mut out = Outcome::default();
    let t = Instant::now();
    read_all(store, objs, &mut out).await?;
    out.total_ms = t.elapsed().as_secs_f64() * 1000.0;
    out.ready_ms = out.total_ms;
    Ok(out)
}

/// Footer and zone-map reads of every file.
async fn footers_once(cell: &Cell, fo: &Footers, store: &Arc<dyn ObjectStore>) -> Result<Outcome> {
    let started = Instant::now();
    let per_file: Vec<(u64, u64, Vec<f64>)> = futures::stream::iter((0..fo.count).map(|i| {
        let (fs, zs) = (Arc::clone(store), Arc::clone(store));
        let path = obj(cell.name, "file", i);
        let f = fo.clone();
        async move {
            let mut digest = 0u64;
            let mut bytes = 0u64;
            let mut lat = Vec::new();
            let footer = f.size - f.footer..f.size;
            let first = f.size - (64 * KIB).min(f.footer + f.zones)..f.size;
            let mut chain = vec![first, footer.clone()];
            if i % 3 == 0 {
                chain.push(footer.start..footer.start + f.footer / 2);
            }
            for r in chain {
                let sent = Instant::now();
                let start = r.start;
                let b = fs.get_range(&path, r).await?;
                lat.push(sent.elapsed().as_secs_f64() * 1000.0);
                digest = digest.wrapping_add(read_digest(path.as_ref(), start, &b));
                bytes += b.len() as u64;
            }
            let z0 = f.size - f.footer - f.zones;
            let third = f.zones / 3;
            let mut zr = vec![
                z0..z0 + third,
                z0 + third..z0 + 2 * third,
                z0 + 2 * third..f.size - f.footer,
            ];
            if i % 3 == 0 {
                zr.push(z0..z0 + third);
            }
            let got = futures::future::try_join_all(zr.into_iter().map(|r| {
                let zs = Arc::clone(&zs);
                let path = path.clone();
                async move {
                    let sent = Instant::now();
                    let start = r.start;
                    let b = zs.get_range(&path, r).await?;
                    Ok::<_, object_store::Error>((start, b, sent.elapsed().as_secs_f64() * 1000.0))
                }
            }))
            .await?;
            for (start, b, ms) in got {
                lat.push(ms);
                digest = digest.wrapping_add(read_digest(path.as_ref(), start, &b));
                bytes += b.len() as u64;
            }
            Ok::<_, object_store::Error>((digest, bytes, lat))
        }
    }))
    .buffer_unordered(IN_FLIGHT)
    .try_collect()
    .await?;
    let mut out = Outcome::default();
    for (d, b, l) in per_file {
        out.digest = out.digest.wrapping_add(d);
        out.bytes += b;
        out.lat_ms.extend(l);
    }
    out.total_ms = started.elapsed().as_secs_f64() * 1000.0;
    out.ready_ms = out.total_ms;
    Ok(out)
}

fn bucket_store(dir: &std::path::Path) -> Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(LocalFileSystem::new_with_prefix(
        dir.join("bucket"),
    )?))
}

/// The paths `spiced` caches for a location holding `cell`'s datasets: the
/// shipped rule, data files and deletion vectors only.
fn cacheable(cache: &Arc<NodeCache>, cell: &str) -> Cacheable {
    cayenne::disk_cache::DiskCacheBinding::new(
        Arc::clone(cache),
        STORE_ID,
        Path::from(datasets(cell)),
    )
    .cacheable()
}

/// Opens the node cache in `dir` with its default tuning, retrying while the
/// previous open's cache is still releasing the directory lock.
async fn open_cache(dir: &std::path::Path, budget: u64) -> Result<Arc<NodeCache>> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match NodeCache::open(NodeCacheConfig::new(dir, budget)).await {
            Err(object_store_cache::Error::Locked { .. }) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            r => {
                return r.with_context(|| format!("opening the node cache in {}", dir.display()));
            }
        }
    }
}

/// One fill pass over every object of a non-paged cell.
async fn fill_pass(
    c: &Cell,
    store: &Arc<dyn ObjectStore>,
    objs: &[(Path, u64)],
) -> Result<Outcome> {
    let mut out = Outcome::default();
    match &c.pattern {
        Pattern::Footers(f) => {
            // The blocks a block cache holds for the footer and zone maps.
            let z = f.footer + f.zones;
            futures::stream::iter(objs.iter().cloned().map(|(p, size)| {
                let store = Arc::clone(store);
                async move { store.get_range(&p, size - z..size).await }
            }))
            .buffer_unordered(IN_FLIGHT)
            .try_collect::<Vec<_>>()
            .await?;
        }
        Pattern::Open { .. } | Pattern::Paged { .. } => {
            read_all(store, objs.to_vec(), &mut out).await?;
        }
    }
    Ok(out)
}

async fn fill(dir: &std::path::Path, c: &Cell, cache_dir: PathBuf, seed: u64) -> Result<()> {
    let raw = bucket_store(dir)?;
    let cache = open_cache(&cache_dir, budget_of(c)).await?;
    let objs = objects(c);
    let store = cache.wrap(STORE_ID, raw, cacheable(&cache, c.name));
    let t = Instant::now();
    let mut out = Outcome::default();
    let mut passes = 0;
    if let Pattern::Paged { pages, warmup, .. } = &c.pattern {
        paged_once(c, &store, pages, *warmup, seed).await?;
        cache.wait_idle().await;
        passes = 1;
    } else {
        // Writes the cache's queue drops are refetched by the next pass.
        while passes < FILL_PASSES {
            let before = cache.stats().fetched_bytes_query;
            out = fill_pass(c, &store, &objs).await?;
            cache.wait_idle().await;
            passes += 1;
            if cache.stats().fetched_bytes_query == before {
                break;
            }
        }
    }
    let stats = cache.stats();
    println!(
        "filled {}: {:.1} s in {passes} passes, resident {} B in {} entries, fetched {} B, dropped {} B",
        c.name,
        t.elapsed().as_secs_f64(),
        stats.resident_bytes,
        stats.entries,
        stats.fetched_bytes_query,
        stats.dropped_bytes_total()
    );
    cache
        .close()
        .await
        .context("closing the node cache after the fill")?;
    println!(
        "filled {}: {} B read, digest {:016x}",
        c.name, out.bytes, out.digest
    );
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "the command's arguments")]
async fn run(
    dir: &std::path::Path,
    c: &Cell,
    arm: &str,
    cache_dir: Option<PathBuf>,
    opens: u64,
    seed: u64,
    out_path: &std::path::Path,
    label: &str,
    tag: &str,
) -> Result<()> {
    let raw = bucket_store(dir)?;
    let profile = Profile::by_name("s3").context("profile s3")?;
    let mut out_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out_path)?;
    for i in 0..opens {
        let open_seed = seed * 1000 + i;
        let remote = Arc::new(ModeledStore::new(
            Arc::clone(&raw),
            profile.clone(),
            open_seed,
        ));
        let modeled: Arc<dyn ObjectStore> = Arc::clone(&remote) as Arc<dyn ObjectStore>;
        let (store, open_secs, cache): (Arc<dyn ObjectStore>, Option<f64>, Option<Arc<NodeCache>>) =
            match arm {
                "modeled" => (Arc::clone(&modeled), None, None),
                "disk" | "disk-nopc" => {
                    let dirc = cache_dir
                        .clone()
                        .context("--cache-dir is needed for a cache arm")?;
                    if arm == "disk-nopc" {
                        crate::page_cache::ensure_supported()?;
                        let d = dirc.clone();
                        tokio::task::spawn_blocking(move || crate::page_cache::evict_tree(&d))
                            .await?
                            .with_context(|| {
                                format!("evicting {} from the page cache", dirc.display())
                            })?;
                    }
                    let t = Instant::now();
                    let cache = open_cache(&dirc, budget_of(c)).await?;
                    let secs = t.elapsed().as_secs_f64();
                    (
                        cache.wrap(STORE_ID, Arc::clone(&modeled), cacheable(&cache, c.name)),
                        Some(secs),
                        Some(cache),
                    )
                }
                other => bail!("unknown arm '{other}'; expected modeled, disk, disk-nopc"),
            };
        let before = remote.stats.snapshot();
        let o = match &c.pattern {
            Pattern::Open { phases, dvs } => open_once(c, &store, phases, dvs.as_ref()).await?,
            Pattern::Paged { pages, lookups, .. } => {
                paged_once(c, &store, pages, *lookups, open_seed).await?
            }
            Pattern::Footers(f) => footers_once(c, f, &store).await?,
        };
        let after = remote.stats.snapshot();
        // Counters since this open's cache was opened; fills settle off the clock.
        let stats = match &cache {
            Some(cache) => {
                cache.wait_idle().await;
                Some(cache.stats())
            }
            None => None,
        };
        let (resident, entries) = (stats.map(|s| s.resident_bytes), stats.map(|s| s.entries));
        let fetched = stats.map_or(0, |s| s.fetched_bytes_query);
        let mut lat = o.lat_ms.clone();
        lat.sort_by(f64::total_cmp);
        let line = json!({
            "label": label, "tag": tag, "cell": c.name, "arm": arm, "open": i, "seed": open_seed,
            "src": crate::sources::SRC_HASH, "git": crate::sources::GIT_HEAD, "run_id": crate::sources::run_id(), "bin_sha256": crate::sources::binary_sha256(),
            "ready_ms": o.ready_ms, "total_ms": o.total_ms, "cache_open_secs": open_secs,
            "gets": after.0 - before.0, "get_bytes": after.1 - before.1, "heads": after.2 - before.2,
            "bytes_read": o.bytes, "digest": format!("{:016x}", o.digest),
            "requests": lat.len(), "req_p50_ms": pct(&lat, 0.5), "req_p99_ms": pct(&lat, 0.99), "req_max_ms": lat.last(),
            "cache_fetched_bytes": fetched, "disk_resident_bytes": resident, "disk_entries": entries,
            "cache_accesses": stats.map(|s| s.accesses), "cache_hits": stats.map(|s| s.hits),
            "cache_dropped_bytes": stats.map(|s| s.dropped_bytes_total()),
        });
        println!("{line}");
        std::io::Write::write_all(&mut out_file, format!("{line}\n").as_bytes())?;
        drop(store);
        if let Some(cache) = cache {
            cache.close().await.context("closing the node cache")?;
        }
    }
    Ok(())
}

pub async fn main(args: A14Args) -> Result<()> {
    crate::sources::hash_binary_in_background();
    match args.cmd {
        A14Cmd::Gen { dir, cell } => generate(&dir, cell.as_deref()),
        A14Cmd::Fill {
            dir,
            cell: name,
            cache_dir,
            seed,
        } => fill(&dir, &cell(&name)?, cache_dir, seed).await,
        A14Cmd::Run {
            dir,
            cell: name,
            arm,
            cache_dir,
            opens,
            seed,
            out,
            label,
            tag,
        } => {
            let parent = out
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            std::fs::create_dir_all(parent)?;
            crate::sources::write_snapshot(parent)?;
            run(
                &dir,
                &cell(&name)?,
                &arm,
                cache_dir,
                opens,
                seed,
                &out,
                &label,
                &tag,
            )
            .await
        }
        A14Cmd::Cells => {
            for c in cells() {
                let objs = objects(&c);
                let bytes: u64 = objs.iter().map(|(_, s)| s).sum();
                println!(
                    "{}: {} objects, {} B logical; {}",
                    c.name,
                    objs.len(),
                    bytes,
                    c.note
                );
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The disk arms cache exactly what `spiced` caches: every cell's data
    /// files and deletion vectors, never a metastore object or the head.
    #[tokio::test]
    async fn disk_arms_cache_what_ships() {
        let dir = tempfile::tempdir().expect("tempdir");
        // A fixed volume, so the capacity does not depend on the machine.
        let cache = NodeCache::open(NodeCacheConfig {
            volume: Arc::new(object_store_cache::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..NodeCacheConfig::new(dir.path(), 64 * MIB)
        })
        .await
        .expect("open the cache");
        let (mut cached, mut passed) = (0, 0);
        for c in cells() {
            let cacheable = cacheable(&cache, c.name);
            assert!(!cacheable(&head(c.name)), "{}: the head", c.name);
            // Of the model's objects, only the footer-region files (data
            // files) and the deletion vectors are what `spiced` caches.
            let shipped = match &c.pattern {
                Pattern::Open { phases, dvs } => phases
                    .iter()
                    .flatten()
                    .chain(dvs)
                    .filter(|g| g.prefix == "dv")
                    .map(|g| g.count)
                    .sum(),
                Pattern::Paged { .. } => 0,
                Pattern::Footers(f) => f.count,
            };
            let objs = objects(&c);
            let got = objs.iter().filter(|(p, _)| cacheable(p)).count() as u64;
            assert_eq!(got, shipped, "{}: objects cached", c.name);
            cached += got;
            passed += objs.len() as u64 - got;
        }
        assert!(cached > 0 && passed > 0, "{cached} cached, {passed} passed");
    }
}
