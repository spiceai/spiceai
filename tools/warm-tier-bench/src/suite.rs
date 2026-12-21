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

//! `warm-tier-bench suite <file>`: runs a TOML suite, one fresh process per run,
//! into one results directory: `results.jsonl`, the suite file, the command
//! of every run, the sources (`src-<hash>/`) and `report.md`.
//!
//! A suite names arms (each a set of `workload` arguments, and optionally
//! another build of this binary, for an A/B of a code change) and steps (a
//! workload and its arguments). Per repetition, every step runs on every arm,
//! the arm order rotated by the repetition number; the `aa` arm runs a second
//! time (tagged `aa`) so the report can measure the noise floor between two
//! runs of the same arm.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde::Deserialize;

use crate::store::StoreArgs;
use crate::{report, sources};

#[derive(Args, Clone, Debug)]
pub struct SuiteArgs {
    /// Suite file (TOML).
    pub file: PathBuf,
    #[command(flatten)]
    pub store: StoreArgs,
    /// Parent of the results directory; overrides the suite's `output`.
    #[arg(long, env = "WARM_TIER_BENCH_RESULTS_DIR")]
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
    #[serde(rename = "arm")]
    pub arms: Vec<Arm>,
    /// Arm run a second time per repetition, for the noise floor.
    pub aa: Option<String>,
    /// Arm the report compares the others with; default: the first arm.
    pub reference: Option<String>,
    /// Latency profile; `--profile` overrides it.
    pub profile: Option<String>,
    #[serde(rename = "step")]
    pub steps: Vec<Step>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Arm {
    pub name: String,
    /// `workload` arguments of this arm (`--slab-mib 64`, `--canary slow-read`).
    #[serde(default)]
    pub args: Vec<String>,
    /// Another build of `warm-tier-bench` to run this arm with; default: this one.
    pub bin: Option<PathBuf>,
}

#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Step {
    /// `lookup`, `scan-hot`, `mix` or `replay`.
    pub kind: String,
    #[serde(default)]
    pub args: Vec<String>,
    /// Seed base: the run's seed is `seed + rep`.
    #[serde(default)]
    pub seed: u64,
}

fn default_output() -> PathBuf {
    PathBuf::from("warm-tier-bench-results")
}
fn one() -> u64 {
    1
}

const KINDS: &[&str] = &["lookup", "scan-hot", "mix", "replay"];

impl Suite {
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let suite: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let name = &suite.name;
        ensure!(!suite.arms.is_empty(), "suite '{name}' has no [[arm]]");
        ensure!(!suite.steps.is_empty(), "suite '{name}' has no [[step]]");
        ensure!(
            suite.repetitions > 0,
            "suite '{name}': repetitions must be at least 1"
        );
        let has = |a: &str| suite.arms.iter().any(|x| x.name == a);
        for (what, a) in [("aa", &suite.aa), ("reference", &suite.reference)] {
            if let Some(a) = a {
                ensure!(has(a), "suite '{name}': {what} arm '{a}' is not an [[arm]]");
            }
        }
        for s in &suite.steps {
            ensure!(
                KINDS.contains(&s.kind.as_str()),
                "suite '{name}': unknown kind '{}'; expected one of {KINDS:?}",
                s.kind
            );
        }
        if let Some(p) = &suite.profile {
            ensure!(
                crate::modeled::Profile::by_name(p).is_some(),
                "suite '{name}': unknown profile '{p}'; expected {}",
                crate::modeled::PROFILES
            );
        }
        Ok(suite)
    }

    /// Every run `suite` plans, as the report names it: (arm, step index,
    /// label), the A/A copy as `<arm> (A/A)`.
    pub fn planned_runs(&self) -> Vec<(String, u64, String)> {
        let mut runs = Vec::new();
        for rep in self.first_rep..self.first_rep + self.repetitions {
            for step in 0..self.steps.len() as u64 {
                for (arm, tag) in self.slots() {
                    let name = if tag == "aa" {
                        format!("{} (A/A)", arm.name)
                    } else {
                        arm.name.clone()
                    };
                    runs.push((name, step, format!("rep{rep}")));
                }
            }
        }
        runs
    }

    /// The arms of one repetition, the A/A copy tagged `aa`.
    fn slots(&self) -> Vec<(&Arm, &'static str)> {
        let mut slots: Vec<(&Arm, &'static str)> = self.arms.iter().map(|a| (a, "")).collect();
        if let Some(aa) = &self.aa
            && let Some(a) = self.arms.iter().find(|a| &a.name == aa)
        {
            slots.push((a, "aa"));
        }
        slots
    }

    /// The arm the report compares with.
    pub fn reference_arm(&self) -> String {
        self.reference
            .clone()
            .unwrap_or_else(|| self.arms[0].name.clone())
    }
}

/// One child process.
struct Planned {
    bin: Option<PathBuf>,
    args: Vec<String>,
}

fn plan(suite: &Suite, args: &SuiteArgs, results: &Path) -> Vec<Planned> {
    let profile = args.profile.clone().or_else(|| suite.profile.clone());
    let slots = suite.slots();
    let n = slots.len();
    let mut out = Vec::new();
    for rep in suite.first_rep..suite.first_rep + suite.repetitions {
        let rot = usize::try_from(rep).unwrap_or(0) % n;
        for (step_index, step) in suite.steps.iter().enumerate() {
            for i in 0..n {
                let (arm, tag) = slots[(i + rot) % n];
                let mut a = vec!["workload".to_string(), step.kind.clone()];
                a.extend(args.store.to_args());
                if let Some(p) = &profile {
                    a.extend(["--profile".to_string(), p.clone()]);
                }
                a.extend(step.args.iter().cloned());
                a.extend(arm.args.iter().cloned());
                a.extend(
                    [
                        ("--name", arm.name.clone()),
                        ("--seed", (step.seed + rep).to_string()),
                        ("--out", results.join("results.jsonl").display().to_string()),
                        ("--label", format!("rep{rep}")),
                        ("--step", step_index.to_string()),
                    ]
                    .into_iter()
                    .flat_map(|(k, v)| [k.to_string(), v]),
                );
                if !tag.is_empty() {
                    a.extend(["--tag".to_string(), tag.to_string()]);
                }
                out.push(Planned {
                    bin: arm.bin.clone(),
                    args: a,
                });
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

fn command_line(bin: &Path, args: &[String]) -> String {
    format!(
        "{} {}",
        bin.display(),
        args.iter().map(|a| quote(a)).collect::<Vec<_>>().join(" ")
    )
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
                "{}",
                command_line(r.bin.as_deref().unwrap_or(&exe), &r.args)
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
        let bin = r.bin.as_deref().unwrap_or(&exe);
        let line = format!("{}\n", command_line(bin, &r.args));
        commands.push_str(&line);
        std::fs::write(results.join("commands.txt"), &commands)?;
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        let status = tokio::process::Command::new(bin)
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
        eprintln!("  {}/{} runs done", i + 1, runs.len());
    }
    let r = report::render(
        std::slice::from_ref(&results),
        &suite.reference_arm(),
        Some(&suite),
    )?;
    std::fs::write(results.join("report.md"), &r.text)?;
    print!("{}", r.text);
    println!("{}", results.display());
    anyhow::ensure!(
        r.problems.is_empty(),
        "the results are not usable: {}",
        r.problems.join("; ")
    );
    Ok(())
}
