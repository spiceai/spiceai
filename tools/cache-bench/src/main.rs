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

//! `cache-bench`: measures the shipped Cayenne node disk cache
//! (`object_store_cache::NodeCache`, bound as `cayenne::disk_cache` binds it)
//! in front of an object store: open-loop workloads through its `ObjectStore`
//! interface (`workload`), cold opens of metastore-like objects (`a14`), and
//! suites of runs with a report. One JSON line per run phase. See README.md.

mod a14;
mod data;
mod modeled;
mod page_cache;
mod report;
mod rng;
mod sources;
mod stats;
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
    about = "Benchmark harness for the node disk cache in front of object storage"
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
    #[command(alias = "load")]
    Ingest {
        #[arg(long)]
        parquet: PathBuf,
        #[arg(long, env = "CACHE_BENCH_DATA_DIR", default_value = "cache-bench-data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "lineitem")]
        table: String,
        #[arg(long, default_value_t = 256)]
        target_file_mb: usize,
        /// Append a column `l_pad` of this many hex characters per row.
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
    /// Open-loop workloads through the node disk cache.
    Workload {
        #[command(subcommand)]
        kind: Box<workload::Kind>,
    },
    /// Synthetic metastore objects and footer regions read with the cold-open
    /// request pattern, from the modeled store or a filled disk cache.
    A14(a14::A14Args),
    /// Run a suite file: every step on every arm, repeated, into one results
    /// directory with its sources and report.
    Suite(suite::SuiteArgs),
    /// Print the report of a results directory (or result files) as Markdown.
    Report {
        /// Results directories or `.jsonl` files.
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        /// Arm the others are compared with; default: the suite's reference,
        /// else the first arm by name.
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
        Cmd::Ingest {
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
        Cmd::Workload { kind } => workload::main(*kind).await,
        Cmd::A14(args) => a14::main(args).await,
        Cmd::Suite(args) => suite::suite(args).await,
        Cmd::Report { paths, reference } => {
            let suite = report::suite_of(&paths)?;
            let reference = reference.or_else(|| suite.as_ref().map(suite::Suite::reference_arm));
            let arms = suite.as_ref().map(suite::Suite::expected_arms);
            let r = report::render(&paths, reference.as_deref(), arms.as_deref())?;
            print!("{}", r.text);
            anyhow::ensure!(
                r.problems.is_empty(),
                "the results are not usable: {}",
                r.problems.join("; ")
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    /// Every subcommand's arguments are well-formed (unique names, valid
    /// defaults), which clap otherwise checks only when the command is used.
    #[test]
    fn cli_is_well_formed() {
        super::Cli::command().debug_assert();
    }
}
