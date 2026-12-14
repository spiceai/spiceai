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

//! `workload scan-hot`: hot lookups (`--keys` fixed positions of 4–64 KiB in
//! the first `--hot-files` files) at a fixed rate, while full scans of the
//! other files run during them, with a cache smaller than the data. Phases:
//! `scan-0` (a cold scan, no lookups), `hot-warm`, `hot-steady`, then per scan
//! `scan-<i>` (the scan, lookups running), `after-<i>` and `late-<i>`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Args;
use object_store::path::Path;

use super::{C, Common, Env, KIB, MIB, full_scan, open_loop};
use crate::rng::Rng;

#[derive(Args, Clone, Debug)]
pub struct ScanHotArgs {
    #[command(flatten)]
    pub common: Common,
    #[arg(long, default_value_t = 8)]
    pub files: u64,
    #[arg(long, default_value_t = 184)]
    pub file_mib: u64,
    #[arg(long, default_value_t = 2)]
    pub hot_files: u64,
    #[arg(long, default_value_t = 16_384)]
    pub keys: u64,
    #[arg(long, default_value_t = 2000.0)]
    pub rate: f64,
    #[arg(long, default_value_t = 3)]
    pub scans: u64,
    /// Multiplies the lookup phases' lengths (30 s, 30 s; 15 s and 30 s
    /// after each scan).
    #[arg(long, default_value_t = 1.0)]
    pub phase_scale: f64,
}

pub async fn run(a: ScanHotArgs) -> Result<()> {
    anyhow::ensure!(a.file_mib >= 1, "--file-mib must be at least 1");
    anyhow::ensure!(
        a.hot_files >= 1 && a.hot_files < a.files,
        "--hot-files must be at least 1 and below --files (the other files are scanned)"
    );
    anyhow::ensure!(a.keys >= 1, "--keys must be at least 1");
    anyhow::ensure!(a.rate > 0.0, "--rate must be above 0");
    let env = Env::open(a.common.clone(), "scan-hot", 512, None).await?;
    let size = a.file_mib * MIB;
    let objs: Vec<(Path, u64)> = (0..a.files)
        .map(|i| (env.data_path("sh", 0, i), size))
        .collect();
    env.ensure_objects(&objs).await?;
    let hot = a.hot_files.clamp(1, a.files.max(1));
    let mut rng = Rng::for_client(a.common.seed ^ 0xE7, 0);
    let keys: Arc<Vec<(Path, u64, u64)>> = Arc::new(
        (0..a.keys)
            .map(|_| {
                let len = (4 * KIB + rng.below(60 * KIB + 1)).min(size);
                #[expect(clippy::cast_possible_truncation, reason = "below the file count")]
                let file = rng.below(hot) as usize;
                (objs[file].0.clone(), rng.below(size - len + 1), len)
            })
            .collect(),
    );
    #[expect(clippy::cast_possible_truncation, reason = "below the file count")]
    let cold: Vec<(Path, u64)> = objs[hot as usize..].to_vec();
    let env = Arc::new(env);

    env.next_phase("scan-0");
    full_scan(&env, &env.phase(), &cold).await;

    // Lookups run from here to the end, recording into the current phase.
    let stop = Arc::new(AtomicBool::new(false));
    let lookups = {
        let (env, keys, stop) = (Arc::clone(&env), Arc::clone(&keys), Arc::clone(&stop));
        let counter = Arc::new(AtomicU64::new(0));
        let seed = a.common.seed;
        let rate = a.rate;
        tokio::spawn(async move {
            let start = Instant::now();
            let end = start + Duration::from_hours(24);
            open_loop(rate, start, end, stop, |due| {
                let (env, keys) = (Arc::clone(&env), Arc::clone(&keys));
                let i = counter.fetch_add(1, Ordering::Relaxed);
                async move {
                    #[expect(clippy::cast_possible_truncation, reason = "below the key count")]
                    let (path, off, len) =
                        &keys[Rng::for_client(seed, i).below(keys.len() as u64) as usize];
                    let ph = env.phase();
                    env.read(&ph, C::Lookup, path, *off..off + len, due).await;
                }
            })
            .await;
        })
    };
    let wait = |s: f64| tokio::time::sleep(Duration::from_secs_f64(s * a.phase_scale));
    env.next_phase("hot-warm");
    wait(30.0).await;
    env.next_phase("hot-steady");
    wait(30.0).await;
    for i in 1..=a.scans {
        env.next_phase(&format!("scan-{i}"));
        full_scan(&env, &env.phase(), &cold).await;
        env.next_phase(&format!("after-{i}"));
        wait(15.0).await;
        env.next_phase(&format!("late-{i}"));
        wait(30.0).await;
    }
    stop.store(true, Ordering::Relaxed);
    lookups.await?;
    env.finish().await
}
