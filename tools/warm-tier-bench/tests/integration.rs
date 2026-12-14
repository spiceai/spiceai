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

//! The `warm-tier-bench` binary's exit status on its results: `report` exits
//! non-zero on results that cannot be used.

#![expect(clippy::expect_used, reason = "test helpers")]

use std::path::Path;
use std::process::{Command, Output};

fn bench(args: &[&str], cwd: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_warm-tier-bench"))
        .args(args)
        .current_dir(cwd)
        .output()
        .expect("run warm-tier-bench")
}

/// A real lookup run reports cleanly with `--reference`; without a suite or
/// `--reference`, or with a wrong read in its lines, `report` exits 1.
#[test]
fn report_exits_non_zero_on_unusable_results() {
    let dir = tempfile::tempdir().expect("tempdir");
    let run = bench(
        &[
            "workload",
            "lookup",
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
            "base",
            "--label",
            "rep1",
            "--cache-dir",
            "cache",
            "--out",
            "results.jsonl",
        ],
        dir.path(),
    );
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );

    let ok = bench(
        &["report", "results.jsonl", "--reference", "base"],
        dir.path(),
    );
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let no_reference = bench(&["report", "results.jsonl"], dir.path());
    assert_eq!(no_reference.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&no_reference.stderr).contains("pass --reference <arm>"),
        "{}",
        String::from_utf8_lossy(&no_reference.stderr)
    );

    let results = dir.path().join("results.jsonl");
    let text = std::fs::read_to_string(&results).expect("results");
    std::fs::write(
        &results,
        text.replacen("\"run_wrong_reads\":0", "\"run_wrong_reads\":1", 1),
    )
    .expect("rewrite");
    let wrong = bench(
        &["report", "results.jsonl", "--reference", "base"],
        dir.path(),
    );
    assert_eq!(wrong.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&wrong.stdout);
    assert!(
        stdout.contains("## PROBLEMS"),
        "the report is still printed: {stdout}"
    );
}
