/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::process::ExitCode;

use clap::Parser;
use test_framework::{anyhow, rustls};

mod args;
mod commands;
mod health;
mod metrics;
mod pg_stats;
mod probe;
mod spiced_metrics;
mod stats;
mod system_adapter;
#[cfg(test)]
mod test_support;

use args::{
    BenchArgs, ColdStartArgs, Commands, DataConsistencyArgs, DatasetTestArgs, HtapArgs,
    LoadTestArgs, SchemaTestArgs, TestCommands, TextToSqlArgs, ThroughputArgs,
};

use crate::args::SearchTestArgs;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    subcommand: Commands,
}

#[tokio::main]
async fn main() -> ExitCode {
    let _ = rustls::crypto::CryptoProvider::install_default(
        rustls::crypto::aws_lc_rs::default_provider(),
    );
    let subcommand = match Cli::parse().subcommand {
        // A script run has three outcomes (passed, a check failed, the run
        // could not finish), so it sets the exit code itself.
        #[cfg(unix)]
        Commands::Script(args) => return spicescript::exit_code(&spicescript::run(args).await),
        #[cfg(unix)]
        Commands::ObjectStore(args) => {
            return match spicescript::serve_object_store(args).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("Error: {e:?}");
                    ExitCode::FAILURE
                }
            };
        }
        subcommand => subcommand,
    };
    match run(subcommand).await {
        Ok(()) => ExitCode::SUCCESS,
        // The report `fn main() -> anyhow::Result<()>` prints.
        Err(e) => {
            eprintln!("Error: {e:?}");
            ExitCode::FAILURE
        }
    }
}

async fn run(subcommand: Commands) -> anyhow::Result<()> {
    match subcommand {
        Commands::Export(
            TestCommands::Throughput(ThroughputArgs {
                test_args: DatasetTestArgs { common, .. },
                ..
            })
            | TestCommands::Bench(BenchArgs {
                test_args: DatasetTestArgs { common, .. },
                ..
            })
            | TestCommands::Load(LoadTestArgs {
                test_args: DatasetTestArgs { common, .. },
                ..
            })
            | TestCommands::Search(SearchTestArgs { common, .. })
            | TestCommands::TextToSql(TextToSqlArgs { common, .. })
            | TestCommands::Schema(SchemaTestArgs { common, .. })
            | TestCommands::ColdStart(ColdStartArgs { common, .. })
            | TestCommands::DataConsistency(DataConsistencyArgs {
                test_args: DatasetTestArgs { common, .. },
                ..
            })
            | TestCommands::Htap(HtapArgs {
                test_args: DatasetTestArgs { common, .. },
                ..
            }),
        ) => {
            commands::env_export(&common).await?;
        }
        Commands::Run(TestCommands::Throughput(args)) => commands::throughput::run(&args).await?,
        Commands::Run(TestCommands::Load(args)) => commands::load::run(&args).await?,
        Commands::Run(TestCommands::Bench(args)) => {
            commands::bench::run(&args.test_args, args.runs.runs()).await?;
        }
        Commands::Run(TestCommands::Query(args)) => {
            commands::query::run(&args.test_args, args.runs.runs()).await?;
        }
        Commands::Run(TestCommands::DataConsistency(args)) => {
            commands::data_consistency::run(&args).await?;
        }
        Commands::Dispatch(args) => {
            commands::dispatch::dispatch(args).await?;
        }
        #[cfg(feature = "append")]
        Commands::Run(TestCommands::Append(args)) => {
            commands::append::run(&args).await?;
        }
        #[cfg(feature = "append")]
        Commands::Export(TestCommands::Append(args)) => {
            commands::env_export(&args.test_args.common).await?;
        }
        Commands::Run(TestCommands::Search(args)) => {
            commands::search::run(&args).await?;
        }
        Commands::Run(TestCommands::TextToSql(args)) => {
            commands::text_to_sql::run(&args).await?;
        }
        Commands::Run(TestCommands::StreamingDynamodb(args)) => {
            commands::streaming::run_benchmark(&args).await?;
        }
        Commands::Export(TestCommands::StreamingDynamodb(_)) => {
            return Err(anyhow::anyhow!(
                "Export is not supported for streaming-dynamodb (spicepods are transformed at runtime)"
            ));
        }
        Commands::Run(TestCommands::StreamingDynamodbCorrectness(args)) => {
            commands::streaming::run_correctness(&args).await?;
        }
        Commands::Run(TestCommands::Schema(args)) => {
            commands::schema::run(&args).await?;
        }
        Commands::Run(TestCommands::ColdStart(args)) => {
            commands::cold_start::run(&args).await?;
        }
        Commands::Run(TestCommands::Htap(args)) => {
            // The HTAP run is the long-lived one an external harness watches
            // (it seeds the source, then drives load for hours), so it is the
            // command whose phases `/v1/ready` reports. Started before the run
            // so `/health` answers from the first second, and never fatal: a
            // port clash must not cost a benchmark.
            probe::serve(&args.test_args.common.health_listen).await;
            commands::htap::run(&args).await?;
        }
        Commands::Export(TestCommands::StreamingDynamodbCorrectness(_)) => {
            return Err(anyhow::anyhow!(
                "Export is not supported for streaming-dynamodb-correctness (spicepods are transformed at runtime)"
            ));
        }
        _ => {
            return Err(anyhow::anyhow!("Unsupported command"));
        }
    }

    Ok(())
}
