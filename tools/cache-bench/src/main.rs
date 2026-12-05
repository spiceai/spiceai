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

//! `cache-bench`: measures cache arrangements for Cayenne data on object
//! storage. It runs Cayenne's Vortex scan path (`vortex-datafusion` under a
//! `DataFusion` `ListingTable`, with the process segment cache and the footer
//! cache) against a remote store, one arrangement of caches (an "arm") per
//! run, and writes one JSON line per phase with tail latencies, remote
//! requests and bytes, cache residency and a digest of the rows returned.
//! See README.md.

// The result line is one `json!` literal with ~45 fields.
#![recursion_limit = "256"]

mod a14;
mod arms;
mod column_map;
mod data;
mod disk_cache;
mod modeled;
mod page_cache;
mod report;
mod run;
mod selftest;
mod sources;
mod store;
mod suite;
mod workload;

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::store::StoreArgs;

#[derive(Parser)]
#[command(
    version,
    about = "Benchmark harness for node-local caches in front of object storage"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate TPC-H `lineitem` with the `DuckDB` CLI and write it as Vortex
    /// files under `<data_dir>/<table>/`.
    Generate {
        #[arg(long, env = "CACHE_BENCH_DATA_DIR", default_value = "cache-bench-data")]
        data_dir: PathBuf,
        /// TPC-H scale factor.
        #[arg(long, default_value_t = 10)]
        sf: u32,
        #[arg(long, default_value = "lineitem")]
        table: String,
        #[arg(long, default_value_t = 256)]
        target_file_mb: usize,
        /// `DuckDB` CLI.
        #[arg(long, default_value = "duckdb")]
        duckdb: String,
    },
    /// Write a Parquet file as Vortex files under `<data_dir>/<table>/`.
    Load {
        #[arg(long)]
        parquet: PathBuf,
        #[arg(
            long,
            alias = "remote-dir",
            env = "CACHE_BENCH_DATA_DIR",
            default_value = "cache-bench-data"
        )]
        data_dir: PathBuf,
        #[arg(long, default_value = "lineitem")]
        table: String,
        #[arg(long, default_value_t = 256)]
        target_file_mb: usize,
        /// Append a column `l_pad` of this many hex characters per row, derived
        /// from the row's key (deterministic, compresses about 2:1). No query
        /// workload reads it except `SELECT *` (plan A2).
        #[arg(long, default_value_t = 0)]
        pad_column_bytes: usize,
    },
    /// Put `<data_dir>/<table>/*.vortex` into an S3-compatible bucket
    /// (`--store s3`), as `<prefix>/<table>/`.
    Upload {
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long, default_value = "lineitem")]
        table: String,
    },
    /// Check the disk cache's correctness rules against a scratch directory.
    Selftest {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Per-column bytes of a table's Vortex files (from their footers), and
    /// the bytes of `--cols` plus file metadata and footers.
    Columns {
        #[arg(long, env = "CACHE_BENCH_DATA_DIR", default_value = "cache-bench-data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "lineitem")]
        table: String,
        /// Comma-separated column names.
        #[arg(long, default_value = "")]
        cols: String,
        #[arg(long, default_value_t = 1024)]
        block_kb: u64,
    },
    /// List the arms and their parameters.
    Arms,
    /// Query through one arm and record each phase (one process, one run).
    Run(run::RunArgs),
    /// Run a suite file: every step on every arm, repeated, into one results
    /// directory with its sources and report.
    Suite(suite::SuiteArgs),
    /// Plan Task A14 Step 2: synthetic metastore objects and footer regions
    /// read with the cold-open request pattern, from the modeled store or a
    /// filled disk cache.
    A14(a14::A14Args),
    /// Print the report of a results directory (or result files) as Markdown.
    Report {
        /// Results directories or `.jsonl` files.
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        /// Arm the others are compared with; default: the suite's reference,
        /// else `mem`.
        #[arg(long)]
        reference: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Generate {
            data_dir,
            sf,
            table,
            target_file_mb,
            duckdb,
        } => data::generate(&duckdb, sf, &data_dir, &table, target_file_mb).await,
        Cmd::Load {
            parquet,
            data_dir,
            table,
            target_file_mb,
            pad_column_bytes,
        } => {
            data::load(
                &parquet,
                &data_dir,
                &table,
                target_file_mb,
                pad_column_bytes,
            )
            .await
        }
        Cmd::Upload { store, table } => store::upload(&store, &table).await,
        Cmd::Selftest { dir } => selftest::selftest(dir).await,
        Cmd::Columns {
            data_dir,
            table,
            cols,
            block_kb,
        } => {
            let cols: Vec<String> = cols
                .split(',')
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .collect();
            column_map::report(data_dir, &table, &cols, block_kb).await
        }
        Cmd::Arms => {
            for a in arms::describe().split("; ") {
                println!("{a}");
            }
            println!("workloads: {}", run::workloads_help());
            println!("profiles: {}", modeled::PROFILES);
            Ok(())
        }
        Cmd::Run(args) => run::run(args).await,
        Cmd::Suite(args) => suite::suite(args).await,
        Cmd::A14(args) => a14::main(args).await,
        Cmd::Report { paths, reference } => {
            let reference = reference.or_else(|| report::suite_reference(&paths));
            print!("{}", report::render(&paths, reference.as_deref())?);
            Ok(())
        }
    }
}
