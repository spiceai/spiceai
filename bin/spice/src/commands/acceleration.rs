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

//! The `spice acceleration` command. Acceleration snapshots are disabled, so each
//! subcommand fails with a message that says so.

use crate::error::{AccelerationSnapshotsDisabledSnafu, Result};
use crate::output::OutputFormat;
use clap::{Args, Subcommand};

/// Arguments for the acceleration command.
#[derive(Args, Debug)]
#[command(
    about = "Deprecated: acceleration snapshots are disabled",
    long_about = "Deprecated: acceleration snapshots are disabled, so each subcommand fails. An acceleration is kept in `runtime.state.location`."
)]
pub struct AccelerationArgs {
    #[command(subcommand)]
    pub command: AccelerationCommand,
}

#[derive(Subcommand, Debug)]
pub enum AccelerationCommand {
    /// Deprecated: fails, because acceleration snapshots are disabled
    Snapshots(SnapshotsArgs),

    /// Deprecated: fails, because acceleration snapshots are disabled
    Snapshot(SnapshotArgs),

    /// Deprecated: fails, because acceleration snapshots are disabled
    SetSnapshot(SetSnapshotArgs),
}

/// Arguments for the snapshots subcommand.
#[derive(Args, Debug)]
pub struct SnapshotsArgs {
    /// The dataset name
    pub dataset: String,

    /// Output format
    #[arg(long, short = 'o', default_value = "table")]
    pub output: OutputFormat,

    /// Maximum number of snapshots to return (most recent first)
    #[arg(long, default_value = "10")]
    pub limit: usize,
}

/// Arguments for the snapshot subcommand.
#[derive(Args, Debug)]
pub struct SnapshotArgs {
    /// The dataset name
    pub dataset: String,

    /// The snapshot ID
    pub snapshot_id: u64,

    /// Output format
    #[arg(long, short = 'o', default_value = "table")]
    pub output: OutputFormat,
}

/// Arguments for the set-snapshot subcommand.
#[derive(Args, Debug)]
pub struct SetSnapshotArgs {
    /// The dataset name
    pub dataset: String,

    /// The snapshot ID to set as current
    pub snapshot_id: u64,

    /// Output format
    #[arg(long, short = 'o', default_value = "table")]
    pub output: OutputFormat,
}

/// Execute the acceleration command: acceleration snapshots are disabled, so every
/// subcommand fails.
pub fn execute() -> Result<()> {
    AccelerationSnapshotsDisabledSnafu.fail()
}
