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

//! `workload lookup`: a fixed set of point lookups (4–64 KiB by default) on
//! `--files` files. Phase `cold` reads each key once in a fresh cache (every
//! lookup a first lookup), `warm` draws from the keys, `restart` does the same
//! after the cache is closed and opened again on its directory.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Args;
use object_store::path::Path;
use serde_json::json;

use super::{C, Common, Env, KIB, MIB, OnOff, PageCache, open_loop};
use crate::rng::Rng;

#[derive(Args, Clone, Debug)]
pub struct LookupArgs {
    #[command(flatten)]
    pub common: Common,
    #[arg(long, default_value_t = 16)]
    pub files: u64,
    #[arg(long, default_value_t = 64)]
    pub file_mib: u64,
    /// Distinct lookup positions.
    #[arg(long, default_value_t = 16_384)]
    pub keys: u64,
    /// Offered lookups per second.
    #[arg(long, default_value_t = 2000.0)]
    pub rate: f64,
    /// Seconds of the `warm` and `restart` phases each.
    #[arg(long, default_value_t = 30.0)]
    pub secs: f64,
    #[arg(long, default_value_t = 4)]
    pub read_kib_min: u64,
    #[arg(long, default_value_t = 64)]
    pub read_kib_max: u64,
    /// Run the `restart` phase.
    #[arg(long, value_enum, default_value = "on")]
    pub restart: OnOff,
    #[arg(long, value_enum, default_value = "keep")]
    pub page_cache: PageCache,
}

/// The lookup positions: `(file, offset, length)`, drawn from the seed.
pub fn keys(a: &LookupArgs) -> Vec<(u64, u64, u64)> {
    let size = a.file_mib * MIB;
    let (lo, hi) = (
        a.read_kib_min * KIB,
        a.read_kib_max.max(a.read_kib_min) * KIB,
    );
    let mut rng = Rng::for_client(a.common.seed, 0);
    (0..a.keys)
        .map(|_| {
            let len = (lo + rng.below(hi - lo + 1)).min(size);
            (rng.below(a.files.max(1)), rng.below(size - len + 1), len)
        })
        .collect()
}

/// Runs the workload; returns the environment (closed phases written) for
/// callers that check its counters.
pub async fn run(a: LookupArgs) -> Result<Arc<Env>> {
    anyhow::ensure!(
        a.files >= 1 && a.file_mib >= 1,
        "--files and --file-mib must be at least 1"
    );
    anyhow::ensure!(a.keys >= 1, "--keys must be at least 1");
    anyhow::ensure!(a.rate > 0.0, "--rate must be above 0");
    anyhow::ensure!(
        a.read_kib_min >= 1 && a.read_kib_min <= a.file_mib * 1024,
        "--read-kib-min must be between 1 and the file size"
    );
    let env = Env::open(a.common.clone(), "lookup", 2048, None).await?;
    let size = a.file_mib * MIB;
    let paths: Vec<Path> = (0..a.files).map(|i| env.data_path("lk", 0, i)).collect();
    let objs: Vec<(Path, u64)> = paths.iter().map(|p| (p.clone(), size)).collect();
    env.ensure_objects(&objs).await?;
    let keys = Arc::new(keys(&a));
    let paths = Arc::new(paths);

    // Each key once, in drawn order: every lookup is a first lookup.
    env.next_phase("cold");
    let cold_secs = f64::from(u32::try_from(keys.len()).unwrap_or(u32::MAX)) / a.rate;
    let mut env = Arc::new(env);
    lookups(&env, &keys, &paths, a.rate, cold_secs, Some(0)).await;
    env.settle().await;

    env.next_phase("warm");
    lookups(&env, &keys, &paths, a.rate, a.secs, None).await;
    env.settle().await;

    if a.restart == OnOff::On {
        let e = Arc::get_mut(&mut env).context("no lookup still holds the run")?;
        let open_secs = e.restart(a.page_cache).await?;
        e.next_phase("restart");
        e.phase().note("open_secs", json!(open_secs));
        lookups(&env, &keys, &paths, a.rate, a.secs, None).await;
        env.settle().await;
    }
    env.finish().await?;
    Ok(env)
}

/// Lookups at `rate` for `secs`: key `i` in order from `sequential`, else
/// random keys.
async fn lookups(
    env: &Arc<Env>,
    keys: &Arc<Vec<(u64, u64, u64)>>,
    paths: &Arc<Vec<Path>>,
    rate: f64,
    secs: f64,
    sequential: Option<u64>,
) {
    let start = Instant::now();
    let end = start + Duration::from_secs_f64(secs);
    let ph = env.phase();
    let seed = env.common.seed ^ 0x5EED;
    let n = keys.len() as u64;
    let next = Arc::new(std::sync::atomic::AtomicU64::new(sequential.unwrap_or(0)));
    open_loop(rate, start, end, Arc::new(AtomicBool::new(false)), |due| {
        let (env, keys, paths, ph) = (
            Arc::clone(env),
            Arc::clone(keys),
            Arc::clone(paths),
            Arc::clone(&ph),
        );
        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let k = if sequential.is_some() {
            i % n
        } else {
            Rng::for_client(seed, i).below(n)
        };
        async move {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "key index below the key count"
            )]
            let (file, off, len) = keys[k as usize];
            #[expect(
                clippy::cast_possible_truncation,
                reason = "file index below the file count"
            )]
            let path = &paths[file as usize];
            env.read(&ph, C::Lookup, path, off..off + len, due).await;
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use clap::Parser;
    use serde_json::Value;

    use super::*;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        a: LookupArgs,
    }

    /// The CI smoke run: the lookup workload on an in-memory store through
    /// the shipped cache. Once the cold phase has read every key, the warm
    /// phase and the phase after a reopen on the same directory send no GET;
    /// the cache holds exactly the blocks the keys touch, within its budget;
    /// and every byte returned matched the object's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn smoke() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("r.jsonl");
        let flags = [
            "t",
            "--store",
            "mem",
            "--profile",
            "none",
            "--files",
            "4",
            "--file-mib",
            "8",
            "--keys",
            "512",
            "--rate",
            "5000",
            "--secs",
            "0.2",
            "--disk-mb",
            "64",
            "--cache-dir",
        ];
        let mut argv: Vec<String> = flags.iter().map(ToString::to_string).collect();
        argv.push(dir.path().join("cache").display().to_string());
        argv.extend(["--out".to_string(), out.display().to_string()]);
        let a = Cli::try_parse_from(argv).expect("arguments").a;
        let keys = keys(&a);
        run(a).await.expect("lookup workload");

        let mut lines: Vec<Value> = std::fs::read_to_string(&out)
            .expect("results")
            .lines()
            .map(|l| serde_json::from_str(l).expect("a JSON line"))
            .collect();
        let end = lines.pop().expect("an end line");
        assert_eq!(
            end["run_end"], true,
            "the run's last line marks it complete"
        );
        let phase = |name: &str| {
            lines
                .iter()
                .find(|l| l["phase"] == name)
                .unwrap_or_else(|| panic!("phase {name} in {lines:?}"))
        };
        let (cold, warm, restart) = (phase("cold"), phase("warm"), phase("restart"));
        let blocks: BTreeSet<(u64, u64)> = keys
            .iter()
            .flat_map(|(f, off, len)| (off / MIB..=(off + len - 1) / MIB).map(move |b| (*f, b)))
            .collect();
        let key_bytes: u64 = keys.iter().map(|k| k.2).sum();
        let bytes = |l: &Value| {
            let m = l["classes"]["lookup"]["mib"].as_f64().expect("mib");
            #[expect(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "exact MiB fractions"
            )]
            let b = (m * 1_048_576.0) as u64;
            b
        };

        assert_eq!(cold["classes"]["lookup"]["n"], 512);
        assert_eq!(bytes(cold), key_bytes, "the cold phase read each key once");
        assert_eq!(
            cold["cache"]["inserted_read_bytes"].as_u64(),
            Some(blocks.len() as u64 * MIB),
            "every touched block filled once"
        );
        for l in [warm, restart] {
            assert_eq!(l["store_gets"], 0, "{}: no GET once warm", l["phase"]);
            assert!(
                l["classes"]["lookup"]["n"].as_u64() > Some(100),
                "{}: lookups ran",
                l["phase"]
            );
            assert_eq!(l["classes"]["lookup"]["errors"], 0);
            assert_eq!(l["classes"]["lookup"]["timeouts"], 0);
        }
        assert!(
            restart["open_secs"].as_f64().is_some(),
            "the cache was reopened"
        );
        assert_eq!(
            restart["cache"]["resident_bytes"].as_u64(),
            Some(blocks.len() as u64 * MIB),
            "the reopened cache holds exactly the touched blocks"
        );
        let used = restart["cache"]["used_bytes"].as_u64().expect("used");
        assert!(used <= 64 * MIB, "used {used} B within the 64 MiB budget");
        let last = &lines[lines.len() - 1];
        let all: u64 = lines.iter().map(bytes).sum();
        assert_eq!(last["run_wrong_reads"], 0);
        assert_eq!(
            last["run_verified_bytes"].as_u64(),
            Some(all),
            "every byte read was checked"
        );
        for l in &lines {
            let c = &l["classes"]["lookup"];
            assert_eq!(l["drained"], true, "{}", l["phase"]);
            assert_eq!(
                c["offered"], c["completed"],
                "{}: every lookup completed",
                l["phase"]
            );
            for k in ["errors", "timeouts", "panicked", "unfinished"] {
                assert_eq!(c[k], 0, "{}: {k}", l["phase"]);
            }
        }
    }

    /// The runs a suite plans, run as `suite` runs them (`--name`, `--tag`,
    /// `--label`, `--step`), are exactly what the report expects: nothing
    /// missing with all of them, one missing without the last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn suite_plan_matches_real_lines() {
        let dir = tempfile::tempdir().expect("tempdir");
        let suite_toml = "name = \"t\"\nrepetitions = 1\naa = \"base\"\n\
            [[arm]]\nname = \"base\"\n[[arm]]\nname = \"canary\"\n[[step]]\nkind = \"lookup\"\n";
        std::fs::write(dir.path().join("suite.toml"), suite_toml).expect("suite.toml");
        let suite = crate::suite::Suite::load(&dir.path().join("suite.toml")).expect("suite");
        let out = dir.path().join("results.jsonl");
        let runs = [("base", ""), ("base", "aa"), ("canary", "")];
        for (i, (name, tag)) in runs.iter().enumerate() {
            let mut argv: Vec<String> = [
                "t",
                "--store",
                "mem",
                "--profile",
                "none",
                "--files",
                "2",
                "--file-mib",
                "4",
                "--keys",
                "64",
                "--rate",
                "2000",
                "--secs",
                "0.05",
                "--disk-mb",
                "32",
                "--restart",
                "off",
                "--name",
                name,
                "--label",
                "rep1",
                "--step",
                "0",
            ]
            .iter()
            .map(ToString::to_string)
            .collect();
            if !tag.is_empty() {
                argv.extend(["--tag".to_string(), (*tag).to_string()]);
            }
            argv.extend([
                "--cache-dir".to_string(),
                dir.path().join(format!("cache{i}")).display().to_string(),
                "--out".to_string(),
                out.display().to_string(),
            ]);
            let a = Cli::try_parse_from(argv).expect("arguments").a;
            run(a).await.expect("lookup workload");
        }
        let r = crate::report::render(
            std::slice::from_ref(&dir.path().to_path_buf()),
            "base",
            Some(&suite),
        )
        .expect("render");
        assert_eq!(r.problems, Vec::<String>::new(), "{}", r.text);

        // Without the canary's lines the report finds its run missing.
        let text = std::fs::read_to_string(&out).expect("results");
        let kept: Vec<&str> = text
            .lines()
            .filter(|l| !l.contains("\"name\":\"canary\""))
            .collect();
        std::fs::write(&out, kept.join("\n")).expect("rewrite");
        let r = crate::report::render(
            std::slice::from_ref(&dir.path().to_path_buf()),
            "base",
            Some(&suite),
        )
        .expect("render");
        assert_eq!(
            r.problems,
            ["1 of 3 planned runs have no complete result (first: arm 'canary', step 0, rep1)"]
        );
    }
}
