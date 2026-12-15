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

//! `workload mix`: several tables under one cache, the layout study's mixed
//! workload (w2/w9/w10). Tables, at `--size-scale 1`:
//!
//! | table | files × size | role |
//! |---|---|---|
//! | `a` | 12 × 128 MiB | analytical reads (2 of 3 queries) |
//! | `b` | 8 × 64 MiB | lookups and analytical reads (1 of 3 queries) |
//! | `c`, `d`, `g` | 8 × 64, 16 × 16, 64 × 2 MiB | lookups |
//! | `e` | 8 × 32 MiB | lookups; replaced every `--refresh-secs` through the cache |
//! | `f` | grows | ingest: a 256 KiB data file and a 24 KiB deletion vector per tick; lookups take the newest file not read yet (class `fresh`, its age recorded), else one of the newest 16 |
//! | `h` | 8 × 128 MiB | one cold full scan at a third of the measured window |
//!
//! Lookups pick one of `b c d e f g` uniformly and a file 90 % of the time in
//! its first quarter. An analytical query reads 4 runs of 1–16 MiB per file of
//! its table, 8 in flight. Uploads (`e` and `f`) share `--write-mib-s`, half
//! each. Phases: `warm` then `measured`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Args, ValueEnum};
use futures::StreamExt;
use object_store::path::Path;
use parking_lot::Mutex;
use tokio::task::JoinSet;

use super::{C, Common, Env, KIB, MIB, full_scan, lookup_size, open_loop, reads_in_flight};
use crate::rng::Rng;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum LookupSizes {
    /// 62 % 4–64 KiB, 35 % 64 KiB–1 MiB, 3 % 1–8 MiB (recorded from `spiced`).
    Recorded,
    /// 4–64 KiB.
    Small,
}

#[derive(Args, Clone, Debug)]
pub struct MixArgs {
    #[command(flatten)]
    pub common: Common,
    /// Multiplies every file size (at least 64 KiB each).
    #[arg(long, default_value_t = 1.0)]
    pub size_scale: f64,
    #[arg(long, default_value_t = 30.0)]
    pub warm_secs: f64,
    #[arg(long, default_value_t = 60.0)]
    pub secs: f64,
    #[arg(long, default_value_t = 2000.0)]
    pub lookup_rate: f64,
    #[arg(long, value_enum, default_value = "recorded")]
    pub lookup_sizes: LookupSizes,
    /// Analytical queries per second.
    #[arg(long, default_value_t = 0.5)]
    pub query_rate: f64,
    /// Offered upload rate, MiB/s, split between ingest and the replaced table.
    #[arg(long, default_value_t = 32.0)]
    pub write_mib_s: f64,
    #[arg(long, default_value_t = 15.0)]
    pub refresh_secs: f64,
    /// First reads of table `f` take the newest file committed at least this long ago (0: the newest).
    #[arg(long, default_value_t = 0.0)]
    pub fresh_min_age_secs: f64,
}

struct Table {
    name: &'static str,
    files: u64,
    size: u64,
}

impl Table {
    fn paths(&self, env: &Env, generation: u64) -> Vec<(Path, u64)> {
        (0..self.files)
            .map(|f| (env.data_path(self.name, generation, f), self.size))
            .collect()
    }
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "file sizes scaled by a small factor"
)]
fn scaled(mib: u64, scale: f64) -> u64 {
    let b = ((mib * MIB) as f64 * scale) as u64;
    (b - b % (4 * KIB)).max(64 * KIB)
}

/// Committed files of table `f` not read yet, newest last: beyond this many
/// that are old enough for a first read (`--fresh-min-age-secs`), the oldest
/// are counted (`fresh_never_read`) and forgotten.
const UNREAD_KEPT: usize = 4096;

/// Table `f`'s committed files: the newest 16 for repeat lookups, and those
/// no lookup read yet, with their commit time, for first reads.
#[derive(Default)]
struct Ingested {
    newest: VecDeque<(Path, u64)>,
    unread: VecDeque<(Path, u64, Instant)>,
}

/// 90 % of picks in the first quarter of `n`.
fn skewed(rng: &mut Rng, n: u64) -> u64 {
    if rng.unit() < 0.9 {
        rng.below((n / 4).max(1))
    } else {
        rng.below(n.max(1))
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "byte counts as seconds of pacing"
)]
pub async fn run(a: MixArgs) -> Result<()> {
    anyhow::ensure!(a.size_scale > 0.0, "--size-scale must be above 0");
    anyhow::ensure!(a.refresh_secs > 0.0, "--refresh-secs must be above 0");
    anyhow::ensure!(
        a.fresh_min_age_secs >= 0.0 && a.fresh_min_age_secs.is_finite(),
        "--fresh-min-age-secs must be finite and at least 0"
    );
    let env = Env::open(a.common.clone(), "mix", 6144, None).await?;
    let table = |name, files, mib| Table {
        name,
        files,
        size: scaled(mib, a.size_scale),
    };
    let tables = Arc::new([
        table("a", 12, 128),
        table("b", 8, 64),
        table("c", 8, 64),
        table("d", 16, 16),
        table("e", 8, 32),
        table("g", 64, 2),
        table("h", 8, 128),
    ]);
    let setup: Vec<(Path, u64)> = tables.iter().flat_map(|tb| tb.paths(&env, 0)).collect();
    env.ensure_objects(&setup).await?;
    let env = Arc::new(env);
    let start = Instant::now();
    let m0 = start + Duration::from_secs_f64(a.warm_secs);
    let end = m0 + Duration::from_secs_f64(a.secs);
    let never = Arc::new(AtomicBool::new(false));
    let e_gen = Arc::new(AtomicU64::new(0));
    let newest_f: Arc<Mutex<Ingested>> = Arc::new(Mutex::new(Ingested::default()));
    let write_bps = a.write_mib_s * MIB as f64;
    let small = a.lookup_sizes == LookupSizes::Small;
    env.next_phase("warm");
    let mut tasks = JoinSet::new();

    // Lookups on b, c, d, e, f, g.
    {
        let (env, tables, e_gen, newest_f) = (
            Arc::clone(&env),
            Arc::clone(&tables),
            Arc::clone(&e_gen),
            Arc::clone(&newest_f),
        );
        let counter = Arc::new(AtomicU64::new(0));
        let seed = a.common.seed;
        let min_age = Duration::from_secs_f64(a.fresh_min_age_secs);
        tasks.spawn(open_loop(
            a.lookup_rate,
            start,
            end,
            Arc::clone(&never),
            move |due| {
                let (env, tables, e_gen, newest_f) = (
                    Arc::clone(&env),
                    Arc::clone(&tables),
                    Arc::clone(&e_gen),
                    Arc::clone(&newest_f),
                );
                let mut rng = Rng::for_client(seed, counter.fetch_add(1, Ordering::Relaxed));
                async move {
                    let pick = rng.below(6);
                    let mut class = C::Lookup;
                    let ph = env.phase();
                    let (path, size) = if pick == 4 {
                        #[expect(clippy::cast_possible_truncation, reason = "below 16")]
                        let nth = rng.below(16) as usize;
                        let picked = {
                            let mut f = newest_f.lock();
                            // `unread` is oldest first, so the entries old enough
                            // are a prefix and the last of them is the newest.
                            let old_enough = f.unread.partition_point(|(_, _, committed)| {
                                committed.elapsed() >= min_age
                            });
                            let first = old_enough.checked_sub(1).and_then(|i| f.unread.remove(i));
                            match first {
                                Some((p, size, committed)) => {
                                    class = C::Fresh;
                                    ph.record_fresh_age(committed.elapsed());
                                    Some((p, size))
                                }
                                None => f.newest.iter().rev().nth(nth).cloned(),
                            }
                        };
                        picked.unwrap_or_else(|| {
                            let g = &tables[5];
                            (env.data_path(g.name, 0, skewed(&mut rng, g.files)), g.size)
                        })
                    } else {
                        let tb = &tables[[1, 2, 3, 4, 0, 5][usize::try_from(pick).unwrap_or(0)]];
                        let g = if tb.name == "e" {
                            e_gen.load(Ordering::Relaxed)
                        } else {
                            0
                        };
                        (
                            env.data_path(tb.name, g, skewed(&mut rng, tb.files)),
                            tb.size,
                        )
                    };
                    let len = lookup_size(&mut rng, small).min(size);
                    let off = rng.below(size - len + 1);
                    env.read(&ph, class, &path, off..off + len, due).await;
                    // A first read is the only read of its file so far, so a
                    // GET of the file is this read's.
                    if class == C::Fresh && env.remote.fetched_any(&path) {
                        ph.note_add("fresh_store_reads", 1);
                    }
                }
            },
        ));
    }
    // Analytical queries on a (2 of 3) or b.
    {
        let (env, tables) = (Arc::clone(&env), Arc::clone(&tables));
        let counter = Arc::new(AtomicU64::new(0));
        let seed = a.common.seed ^ 0xA7;
        tasks.spawn(open_loop(
            a.query_rate,
            start,
            end,
            Arc::clone(&never),
            move |due| {
                let (env, tables) = (Arc::clone(&env), Arc::clone(&tables));
                let mut rng = Rng::for_client(seed, counter.fetch_add(1, Ordering::Relaxed));
                async move {
                    let tb = &tables[usize::from(rng.below(3) >= 2)];
                    let mut runs = Vec::new();
                    for (p, size) in tb.paths(&env, 0) {
                        for _ in 0..4 {
                            let len = (MIB + rng.below(15 * MIB + 1)).min(size);
                            let off = rng.below(size - len + 1);
                            runs.push((p.clone(), off..off + len));
                        }
                    }
                    let ph = env.phase();
                    let guard = ph.begin(C::Query, due);
                    reads_in_flight(&env, &ph, C::Analytical, runs, 8).await;
                    ph.record_done(C::Query, due);
                    drop(guard);
                }
            },
        ));
    }
    // h: one cold full scan at a third of the measured window.
    {
        let (env, tables) = (Arc::clone(&env), Arc::clone(&tables));
        let at = m0 + Duration::from_secs_f64(a.secs / 3.0);
        tasks.spawn(async move {
            tokio::time::sleep_until(at.into()).await;
            let ph = env.phase();
            full_scan(&env, &ph, &tables[6].paths(&env, 0)).await;
        });
    }
    // e: replaced every refresh through the cache, then the old files retired.
    {
        let (env, tables, e_gen) = (Arc::clone(&env), Arc::clone(&tables), Arc::clone(&e_gen));
        let refresh = Duration::from_secs_f64(a.refresh_secs);
        tasks.spawn(async move {
            let e = &tables[4];
            let rate = write_bps / 2.0;
            loop {
                let c0 = Instant::now();
                if c0 >= end || rate <= 0.0 {
                    break;
                }
                let g = e_gen.load(Ordering::Relaxed);
                let mut sent = 0u64;
                let mut uploads: JoinSet<bool> = JoinSet::new();
                for (p, size) in e.paths(&env, g + 1) {
                    let due = c0 + Duration::from_secs_f64(sent as f64 / rate);
                    if due >= end {
                        break;
                    }
                    super::wait_until(due).await;
                    let env = Arc::clone(&env);
                    uploads.spawn(async move {
                        let ph = env.phase();
                        let store = Arc::clone(&env.store);
                        env.upload_as(&ph, &store, &p, size, due).await
                    });
                    sent += size;
                }
                let mut all_written = true;
                while let Some(r) = uploads.join_next().await {
                    all_written &= r.unwrap_or(false);
                }
                if sent < e.files * e.size {
                    break;
                }
                // A generation is published only once all its files are
                // written; otherwise the next refresh writes it again.
                if !all_written {
                    env.phase().note_add("table_e_refreshes_failed", 1);
                    tokio::time::sleep_until((c0 + refresh).min(end).into()).await;
                    continue;
                }
                e_gen.store(g + 1, Ordering::Relaxed);
                if let Some(cache) = &env.cache {
                    let prefix = Path::from(format!("{}/e/data/g{g}", env.datasets));
                    cache
                        .evict_unreferenced(&env.namespace, &prefix, |_| false)
                        .await;
                }
                let deleted: Vec<_> = env
                    .store
                    .delete_stream(
                        futures::stream::iter(e.paths(&env, g).into_iter().map(|(p, _)| Ok(p)))
                            .boxed(),
                    )
                    .collect()
                    .await;
                if let Some(Err(e)) = deleted.into_iter().find(Result::is_err) {
                    eprintln!("retiring table e generation {g}: {e}");
                }
                tokio::time::sleep_until((c0 + refresh).min(end).into()).await;
            }
        });
    }
    // f: ingest, a 256 KiB data file and a 24 KiB deletion vector per tick.
    {
        let (env, newest_f) = (Arc::clone(&env), Arc::clone(&newest_f));
        let per_tick = (280 * KIB) as f64;
        let min_age = Duration::from_secs_f64(a.fresh_min_age_secs);
        let tick_rate = (write_bps / 2.0) / per_tick;
        let n = Arc::new(AtomicU64::new(0));
        tasks.spawn(open_loop(
            tick_rate,
            start,
            end,
            Arc::clone(&never),
            move |due| {
                let (env, newest_f) = (Arc::clone(&env), Arc::clone(&newest_f));
                let i = n.fetch_add(1, Ordering::Relaxed);
                async move {
                    let ph = env.phase();
                    let store = Arc::clone(&env.store);
                    // The data file is due at the tick, the deletion vector when
                    // the data file's upload ended: each upload's latency is its own.
                    let mut at = due;
                    for (p, size) in [
                        (env.data_path("f", 0, i), 256 * KIB),
                        (env.deletion_path("f", 0, i), 24 * KIB),
                    ] {
                        // Only a written file is looked up.
                        if env.upload_as(&ph, &store, &p, size, at).await {
                            let committed = Instant::now();
                            let mut f = newest_f.lock();
                            f.newest.push_back((p.clone(), size));
                            if f.newest.len() > 16 {
                                f.newest.pop_front();
                            }
                            f.unread.push_back((p, size, committed));
                            // Files still waiting out the minimum age are not counted.
                            let old_enough = f.unread.partition_point(|(_, _, committed)| {
                                committed.elapsed() >= min_age
                            });
                            if old_enough > UNREAD_KEPT {
                                f.unread.pop_front();
                                drop(f);
                                ph.note_add("fresh_never_read", 1);
                            }
                        }
                        at = Instant::now();
                    }
                }
            },
        ));
    }
    tokio::time::sleep_until(m0.into()).await;
    env.next_phase("measured");
    tokio::time::sleep_until(end.into()).await;
    env.end_phase();
    while let Some(r) = tasks.join_next().await {
        super::note_join(r);
    }
    env.finish().await
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use serde_json::Value;

    use super::*;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        a: MixArgs,
    }

    /// The first read of each file uploaded through the cache is its own
    /// class, `fresh`, with the file's age at that read, and the phase line
    /// carries the cache's write-path diagnostics. The measured phase lasts
    /// its `--secs`: nothing on the timing task waits for the binary's hash.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fresh_reads_are_first_reads_with_their_age() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("r.jsonl");
        let flags = [
            "t",
            "--store",
            "mem",
            "--profile",
            "none",
            "--size-scale",
            "0.01",
            "--warm-secs",
            "0.3",
            "--secs",
            "1",
            "--lookup-rate",
            "1200",
            "--query-rate",
            "0",
            "--write-mib-s",
            "8",
            "--disk-mb",
            "256",
        ];
        let mut argv: Vec<String> = flags.iter().map(ToString::to_string).collect();
        argv.extend(["--out".to_string(), out.display().to_string()]);
        let a = Cli::try_parse_from(argv).expect("arguments").a;
        run(a).await.expect("mix workload");
        let lines: Vec<Value> = std::fs::read_to_string(&out)
            .expect("results")
            .lines()
            .map(|l| serde_json::from_str(l).expect("a JSON line"))
            .collect();
        let measured = lines
            .iter()
            .find(|l| l["phase"] == "measured")
            .expect("a measured phase");
        let secs = measured["secs"].as_f64().expect("secs");
        assert!((0.98..1.1).contains(&secs), "measured {secs} s: {measured}");
        let fresh = measured["classes"]["fresh"]["n"].as_u64().unwrap_or(0);
        let lookup = measured["classes"]["lookup"]["n"].as_u64().unwrap_or(0);
        // About 29 files are committed per second and 200 lookups a second
        // pick table f, so every committed file gets its first read and the
        // other picks of f are repeat reads, class `lookup`.
        assert!(
            (15..=60).contains(&fresh) && lookup > 10 * fresh,
            "fresh {fresh}, lookup {lookup}: {measured}"
        );
        assert_eq!(
            measured["fresh_age"]["n"].as_u64(),
            Some(fresh),
            "{measured}"
        );
        assert!(
            measured["fresh_store_reads"].as_u64() <= Some(fresh),
            "{measured}"
        );
        assert!(measured.get("fresh_never_read").is_none(), "{measured}");
        let c2i = measured["write_path"]["commit_to_insert"]["n"]
            .as_u64()
            .unwrap_or(0);
        assert!(c2i >= 15, "commit samples {c2i}: {measured}");
        assert_eq!(
            measured["write_path"]["dropped_other_queue_full_bytes"].as_u64(),
            Some(0),
            "{measured}"
        );
        assert_eq!(measured["run_wrong_reads"], 0);
    }

    /// With `--fresh-min-age-secs 1` a first read takes a file committed at
    /// least a second ago, so every recorded age is at least a second.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn late_first_reads_take_files_of_the_minimum_age() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("r.jsonl");
        let flags = [
            "t",
            "--store",
            "mem",
            "--profile",
            "none",
            "--size-scale",
            "0.01",
            "--warm-secs",
            "0.3",
            "--secs",
            "2",
            "--lookup-rate",
            "1200",
            "--query-rate",
            "0",
            "--write-mib-s",
            "8",
            "--disk-mb",
            "256",
            "--fresh-min-age-secs",
            "1",
        ];
        let mut argv: Vec<String> = flags.iter().map(ToString::to_string).collect();
        argv.extend(["--out".to_string(), out.display().to_string()]);
        let a = Cli::try_parse_from(argv).expect("arguments").a;
        run(a).await.expect("mix workload");
        let lines: Vec<Value> = std::fs::read_to_string(&out)
            .expect("results")
            .lines()
            .map(|l| serde_json::from_str(l).expect("a JSON line"))
            .collect();
        let measured = lines
            .iter()
            .find(|l| l["phase"] == "measured")
            .expect("a measured phase");
        let fresh = measured["classes"]["fresh"]["n"].as_u64().unwrap_or(0);
        assert!(fresh > 0, "no fresh reads: {measured}");
        assert_eq!(
            measured["fresh_age"]["n"].as_u64(),
            Some(fresh),
            "{measured}"
        );
        let p50 = measured["fresh_age"]["p50_ms"].as_f64().unwrap_or(0.0);
        assert!(p50 >= 1000.0, "fresh age p50 {p50} ms: {measured}");
    }
}
