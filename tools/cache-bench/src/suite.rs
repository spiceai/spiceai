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

//! `cache-bench suite <file>`: runs a TOML suite, one fresh process per run,
//! into one results directory: `results.jsonl`, the suite file, the command
//! of every run, the sources (`src-<hash>/`) and `report.md`.
//!
//! Per repetition, every step runs on every arm, the arm order rotated by the
//! repetition number; the `aa` arm runs a second time (tagged `aa`) so the
//! report can measure the noise floor between two runs of the same arm.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde::Deserialize;

use crate::store::{StoreArgs, StoreKind};
use crate::{arms, report, sources, workload};

#[derive(Args, Clone, Debug)]
pub struct SuiteArgs {
    /// Suite file (TOML).
    pub file: PathBuf,
    #[command(flatten)]
    pub store: StoreArgs,
    /// Parent of the results directory; overrides the suite's `output`.
    #[arg(long, env = "CACHE_BENCH_RESULTS_DIR")]
    pub out_dir: Option<PathBuf>,
    /// Latency profile for every run; overrides the suite's `profile`.
    #[arg(long)]
    pub profile: Option<String>,
    /// Print the runs without executing them.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Suite {
    pub name: String,
    /// Parent directory of the results directory.
    #[serde(default = "default_output")]
    pub output: PathBuf,
    #[serde(default = "one")]
    pub repetitions: u64,
    /// Number of the first repetition (labels `rep<N>` and seeds).
    #[serde(default = "one")]
    pub first_rep: u64,
    pub arms: Vec<String>,
    /// Arm run a second time per repetition, for the noise floor.
    pub aa: Option<String>,
    /// Arm the report compares the others with; default: the first arm.
    pub reference: Option<String>,
    /// Latency profile for `--store dir`; `--store s3` uses `none` unless
    /// `--profile` is given.
    pub profile: Option<String>,
    #[serde(default = "default_table")]
    pub table: String,
    #[serde(default = "default_mem_mb")]
    pub mem_mb: u64,
    #[serde(default)]
    pub disk_mb: u64,
    #[serde(default = "one_usize")]
    pub concurrency: usize,
    #[serde(rename = "step")]
    pub steps: Vec<Step>,
}

/// One run per arm (or `processes` runs), followed by its `then` runs on the
/// same arm.
#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub workload: String,
    pub phases: String,
    pub samples: usize,
    #[serde(default)]
    pub warmup: usize,
    /// Seed base: the run's seed is `seed + rep`, or with `processes > 1`,
    /// `seed + processes * rep + i`.
    #[serde(default)]
    pub seed: u64,
    /// Fresh processes per arm (for `first`, one query from empty caches each).
    #[serde(default = "one")]
    pub processes: u64,
    pub disk_mb: Option<u64>,
    pub concurrency: Option<usize>,
    /// Table for this step and its `then` runs; default: the suite's.
    pub table: Option<String>,
    /// Latency profile for this step with `--store dir`; default: the suite's.
    /// `--profile` on the command line overrides it.
    pub profile: Option<String>,
    #[serde(default)]
    pub then: Vec<Then>,
}

/// A run right after its step on the same arm, in a new process.
#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Then {
    pub phases: String,
    pub samples: Option<usize>,
    pub warmup: Option<usize>,
    /// Seed base; default: the step's.
    pub seed: Option<u64>,
}

fn default_output() -> PathBuf {
    PathBuf::from("cache-bench-results")
}
fn default_table() -> String {
    "lineitem".to_string()
}
fn default_mem_mb() -> u64 {
    512
}
fn one() -> u64 {
    1
}
fn one_usize() -> usize {
    1
}

impl Suite {
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let suite: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        ensure!(!suite.arms.is_empty(), "suite '{}' has no arms", suite.name);
        ensure!(
            !suite.steps.is_empty(),
            "suite '{}' has no [[step]]",
            suite.name
        );
        ensure!(
            suite.repetitions > 0,
            "suite '{}': repetitions must be at least 1",
            suite.name
        );
        for a in suite.arms.iter().chain(suite.aa.iter()) {
            arms::parse(a)?;
        }
        if let Some(aa) = &suite.aa {
            ensure!(
                suite.arms.contains(aa),
                "suite '{}': aa arm '{aa}' is not in arms",
                suite.name
            );
        }
        if let Some(r) = &suite.reference {
            ensure!(
                suite.arms.contains(r),
                "suite '{}': reference arm '{r}' is not in arms",
                suite.name
            );
        }
        for s in &suite.steps {
            workload::validate(&s.workload)?;
            let phases = s
                .then
                .iter()
                .map(|t| t.phases.as_str())
                .chain(std::iter::once(s.phases.as_str()));
            for wl in phases
                .flat_map(|p| p.split(','))
                .filter_map(|p| p.split_once('=').map(|(_, w)| w))
            {
                workload::validate(wl.split_once(':').map_or(wl, |(w, _)| w))?;
            }
            for p in s.profile.iter().chain(suite.profile.iter()) {
                ensure!(
                    crate::modeled::Profile::by_name(p).is_some(),
                    "suite '{}': unknown profile '{p}'; expected {}",
                    suite.name,
                    crate::modeled::PROFILES
                );
            }
        }
        Ok(suite)
    }

    /// The canonical name of the arm the report compares with.
    pub fn reference_arm(&self) -> Result<String> {
        let r = self.reference.as_ref().unwrap_or(&self.arms[0]);
        Ok(arms::parse(r)?.name())
    }
}

/// One child process.
struct Planned {
    args: Vec<String>,
}

fn plan(suite: &Suite, args: &SuiteArgs, results: &Path) -> Vec<Planned> {
    // `--profile` overrides; `--store s3` defaults to `none`; with `--store
    // dir`, the step's profile, else the suite's, else `s3`.
    let step_profile = |step: &Step| -> String {
        args.profile
            .clone()
            .unwrap_or_else(|| match args.store.store {
                StoreKind::S3 => "none".to_string(),
                StoreKind::Dir => step
                    .profile
                    .clone()
                    .or_else(|| suite.profile.clone())
                    .unwrap_or_else(|| "s3".to_string()),
            })
    };
    let mut slots: Vec<(String, &str)> = suite.arms.iter().map(|a| (a.clone(), "")).collect();
    if let Some(aa) = &suite.aa {
        slots.push((aa.clone(), "aa"));
    }
    let n = slots.len();
    let mut out = Vec::new();
    for rep in suite.first_rep..suite.first_rep + suite.repetitions {
        let rot = usize::try_from(rep).unwrap_or(0) % n;
        let order: Vec<&(String, &str)> = (0..n).map(|i| &slots[(i + rot) % n]).collect();
        for step in &suite.steps {
            for (arm, tag) in &order {
                for i in 0..step.processes {
                    let seed = if step.processes > 1 {
                        step.seed + step.processes * rep + i
                    } else {
                        step.seed + rep
                    };
                    let base = |phases: &str, samples: usize, warmup: usize, seed: u64| {
                        let mut a = vec!["run".to_string()];
                        a.extend(args.store.to_args());
                        a.extend(
                            [
                                (
                                    "--table",
                                    step.table.clone().unwrap_or_else(|| suite.table.clone()),
                                ),
                                ("--arm", arm.clone()),
                                ("--profile", step_profile(step)),
                                ("--mem-mb", suite.mem_mb.to_string()),
                                (
                                    "--disk-mb",
                                    step.disk_mb.unwrap_or(suite.disk_mb).to_string(),
                                ),
                                ("--workload", step.workload.clone()),
                                ("--phases", phases.to_string()),
                                ("--samples", samples.to_string()),
                                ("--warmup", warmup.to_string()),
                                ("--seed", seed.to_string()),
                                (
                                    "--concurrency",
                                    step.concurrency.unwrap_or(suite.concurrency).to_string(),
                                ),
                                ("--out", results.join("results.jsonl").display().to_string()),
                                ("--label", format!("rep{rep}")),
                            ]
                            .into_iter()
                            .flat_map(|(k, v)| [k.to_string(), v]),
                        );
                        if !tag.is_empty() {
                            a.extend(["--tag".to_string(), (*tag).to_string()]);
                        }
                        Planned { args: a }
                    };
                    out.push(base(&step.phases, step.samples, step.warmup, seed));
                    for t in &step.then {
                        let tseed = t.seed.unwrap_or(step.seed) + rep;
                        out.push(base(
                            &t.phases,
                            t.samples.unwrap_or(step.samples),
                            t.warmup.unwrap_or(step.warmup),
                            tseed,
                        ));
                    }
                }
            }
        }
    }
    out
}

fn quote(a: &str) -> String {
    if a.chars()
        .all(|c| c.is_ascii_alphanumeric() || "-_./:=,+@".contains(c))
    {
        a.to_string()
    } else {
        format!("'{}'", a.replace('\'', "'\\''"))
    }
}

pub async fn suite(args: SuiteArgs) -> Result<()> {
    let suite = Suite::load(&args.file)?;
    let parent = args.out_dir.clone().unwrap_or_else(|| suite.output.clone());
    let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
    let results = parent.join(format!("{}-{stamp}", suite.name));
    let runs = plan(&suite, &args, &results);
    let exe = std::env::current_exe()?;
    if args.dry_run {
        for r in &runs {
            println!(
                "{} {}",
                exe.display(),
                r.args
                    .iter()
                    .map(|a| quote(a))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
        }
        println!("# {} runs into {}", runs.len(), results.display());
        return Ok(());
    }
    if results.exists() {
        bail!("{} exists", results.display());
    }
    std::fs::create_dir_all(&results)?;
    std::fs::copy(&args.file, results.join("suite.toml"))?;
    let snapshot = sources::write_snapshot(&results)?;
    eprintln!(
        "suite '{}': {} runs into {} (sources {})",
        suite.name,
        runs.len(),
        results.display(),
        snapshot.display()
    );
    let mut commands = String::new();
    let log_path = results.join("runs.log");
    for (i, r) in runs.iter().enumerate() {
        let line = format!(
            "{} {}\n",
            exe.display(),
            r.args
                .iter()
                .map(|a| quote(a))
                .collect::<Vec<_>>()
                .join(" ")
        );
        commands.push_str(&line);
        std::fs::write(results.join("commands.txt"), &commands)?;
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        let status = tokio::process::Command::new(&exe)
            .args(&r.args)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .status()
            .await?;
        if !status.success() {
            bail!(
                "run {} of {} failed ({status}); see {}: {line}",
                i + 1,
                runs.len(),
                log_path.display()
            );
        }
        if (i + 1) % 10 == 0 || i + 1 == runs.len() {
            eprintln!("  {}/{} runs done", i + 1, runs.len());
        }
    }
    let md = report::render(
        std::slice::from_ref(&results),
        Some(&suite.reference_arm()?),
    )?;
    std::fs::write(results.join("report.md"), &md)?;
    println!("{}", results.display());
    Ok(())
}
