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

use std::path::PathBuf;

use snafu::Snafu;

/// Errors of the warm tier's blocks and their block stores. Opening the warm
/// tier can fail with any of them; on the read path every one sends the read to
/// the object store instead.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("Failed to {action} warm tier file {}: {source}", path.display()))]
    Io {
        action: &'static str,
        path: PathBuf,
        source: std::io::Error,
    },

    #[snafu(display("A blocking warm tier task failed: {source}"))]
    Join { source: tokio::task::JoinError },

    #[snafu(display("A blocking warm tier task failed: its read panicked"))]
    ReadThread,

    #[snafu(display(
        "The block key is {len} bytes, more than the {max} bytes an entry header holds"
    ))]
    KeyTooLong { len: usize, max: usize },

    #[snafu(display("The block is {len} bytes, more than the {max} bytes one entry holds"))]
    BlockTooLarge { len: usize, max: usize },

    #[snafu(display(
        "The block of '{path}' was not kept: the warm tier holds blocks of another version of the object"
    ))]
    OtherVersion { path: String },

    #[snafu(display(
        "Failed to create a slab file in warm tier directory {}: every slab number is used. Remove the directory's slab files to start the warm tier's blocks empty",
        path.display()
    ))]
    NoSlabId { path: PathBuf },

    #[snafu(display(
        "Failed to open the warm tier in {}: another warm tier, in this or another process, has it open. Give each warm tier its own directory",
        path.display()
    ))]
    Locked { path: PathBuf },

    #[snafu(display("Invalid warm tier configuration: {reason}"))]
    InvalidConfig { reason: String },

    #[snafu(display("The warm tier must be opened inside a Tokio runtime: {source}"))]
    NoRuntime {
        source: tokio::runtime::TryCurrentError,
    },

    #[snafu(display(
        "Failed to open the warm tier: it needs Unix file APIs, which this platform does not have. Run without the warm tier on this platform"
    ))]
    UnsupportedPlatform,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_errors_name_the_warm_tier() {
        assert_eq!(
            Error::Locked {
                path: PathBuf::from("/srv/warm")
            }
            .to_string(),
            "Failed to open the warm tier in /srv/warm: another warm tier, in this or another process, has it open. Give each warm tier its own directory"
        );
        assert_eq!(
            Error::InvalidConfig {
                reason: "budget is zero".to_string()
            }
            .to_string(),
            "Invalid warm tier configuration: budget is zero"
        );
        assert_eq!(
            Error::UnsupportedPlatform.to_string(),
            "Failed to open the warm tier: it needs Unix file APIs, which this platform does not have. Run without the warm tier on this platform"
        );
    }

    #[test]
    fn file_and_slab_errors_name_the_warm_tier() {
        assert_eq!(
            Error::Io {
                action: "read",
                path: PathBuf::from("/srv/warm/blocks/slabs/slab-00000000.dat"),
                source: std::io::Error::other("disk full"),
            }
            .to_string(),
            "Failed to read warm tier file /srv/warm/blocks/slabs/slab-00000000.dat: disk full"
        );
        assert_eq!(
            Error::OtherVersion {
                path: "a/b".to_string()
            }
            .to_string(),
            "The block of 'a/b' was not kept: the warm tier holds blocks of another version of the object"
        );
        assert_eq!(
            Error::NoSlabId {
                path: PathBuf::from("/srv/warm/blocks/slabs")
            }
            .to_string(),
            "Failed to create a slab file in warm tier directory /srv/warm/blocks/slabs: every slab number is used. Remove the directory's slab files to start the warm tier's blocks empty"
        );
    }
}
