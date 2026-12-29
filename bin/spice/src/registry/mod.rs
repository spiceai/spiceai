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

//! Registry implementations for fetching Spicepods from various sources.
//!
//! Supports:
//! - Local file system paths
//! - Spicerack.org (spicepod registry)

pub(crate) mod install_dir;
mod local_file;
mod spicerack;

use snafu::Snafu;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub use local_file::LocalFileRegistry;
pub use spicerack::SpicerackRegistry;

/// Result type for registry operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors that can occur during registry operations.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// Spicepod not found at the specified path
    #[snafu(display("No Spicepod found at '{path}'"))]
    NotFound { path: String },

    /// Directory does not exist
    #[snafu(display("The Spicepod directory '{path}' does not exist"))]
    DirectoryNotFound { path: String },

    /// Not a valid Spicepod directory
    #[snafu(display(
        "The directory '{path}' does not contain a Spicepod manifest. Expected one of spicepod.yaml, spicepod.yml, <directory-name>.yaml, <directory-name>.yml, or lowercase directory-name variants."
    ))]
    InvalidSpicepod { path: String },

    /// Local Spicepod install would recursively copy its destination
    #[snafu(display(
        "Failed to install local Spicepod from '{source_path}' into '{destination_path}': destination is inside the source directory"
    ))]
    NestedLocalInstall {
        source_path: String,
        destination_path: String,
    },

    /// IO error during registry operations
    #[snafu(display("Failed to {operation} '{path}': {source}"))]
    Io {
        operation: &'static str,
        path: String,
        source: std::io::Error,
    },

    /// HTTP error fetching from spicerack
    #[snafu(display("Failed to fetch Spicepod '{pod}' from spicerack.org: {message}"))]
    FetchFailed { pod: String, message: String },

    /// The registry answered with a success status but the body is not a Spicepod archive
    #[snafu(display(
        "Failed to fetch Spicepod '{pod}' from spicerack.org: the registry answered HTTP {status} with a {body_len}-byte body that is not a Spicepod archive (content-type: {content_type}). Registry message: {message}. Retry, or install from a local path with `spice add <path>`. See: https://spiceai.org/docs"
    ))]
    NotAnArchive {
        pod: String,
        status: u16,
        content_type: String,
        body_len: usize,
        message: String,
    },

    /// Zip extraction error
    #[snafu(display("Failed to extract Spicepod archive: {source}"))]
    ZipExtraction { source: zip::result::ZipError },

    /// The registry's archive is larger, or expands larger, than a Spicepod package may be
    #[snafu(display(
        "Failed to install Spicepod '{pod}' from spicerack.org: the archive {reason}, so nothing was installed. Check the Spicepod name and retry, or install from a local path with `spice add <path>`. See: https://spiceai.org/docs/cli/reference/add"
    ))]
    ArchiveLimitExceeded { pod: String, reason: String },

    /// The install directory, or a directory inside it, is a symbolic link
    #[snafu(display(
        "Failed to install Spicepod '{pod}' from {origin}: '{path}' is a symbolic link, so the package would be written outside the Spicepod directory and nothing was installed. Replace the link with a directory, or remove it, and run `spice add` again. See: https://spiceai.org/docs/cli/reference/add"
    ))]
    LinkedInstallPath {
        pod: String,
        /// `spicerack.org`, or the quoted local directory the Spicepod is copied from.
        origin: String,
        path: String,
    },

    /// A local Spicepod holds a symbolic link, or something that is neither a
    /// regular file nor a directory. Copying it would read whatever it stands
    /// for, which may be outside the Spicepod directory or never end.
    #[snafu(display(
        "Failed to install Spicepod '{pod}' from {origin}: '{path}' is {kind}, so it was not copied and nothing was installed. A local Spicepod may hold only regular files and directories; replace it with a copy of the file or directory it stands for, or remove it, and run `spice add` again. See: https://spiceai.org/docs/cli/reference/add"
    ))]
    UnsupportedLocalEntry {
        pod: String,
        /// The quoted local directory the Spicepod is copied from.
        origin: String,
        /// The entry, relative to that directory.
        path: String,
        kind: &'static str,
    },

    /// The registry's archive names a file outside the Spicepod directory. The
    /// published package itself is malformed, so retrying cannot help.
    #[snafu(display(
        "Failed to install Spicepod '{pod}' from spicerack.org: its entry '{entry}' is outside the Spicepod directory, so the package cannot be installed and nothing was installed. Report it to the Spicepod's publisher, or install from a local path with `spice add <path>`. See: https://spiceai.org/docs/cli/reference/add"
    ))]
    UnsafeArchiveEntry { pod: String, entry: String },
}

/// Fetch a Spicepod from the appropriate registry.
///
/// Automatically determines the registry based on the pod path:
/// - Local file registry for absolute paths, relative paths starting with `../`,
///   `file://` URLs, or existing local directories
/// - Spicerack registry for everything else
///
/// # Arguments
///
/// * `pod_path` - Path or identifier for the Spicepod
/// * `pods_dir` - Target directory for downloaded pods
/// * `headers` - Optional HTTP headers (for authenticated requests)
/// * `http_client` - HTTP client for making requests
///
/// # Returns
///
/// The path to the downloaded/copied Spicepod directory.
#[expect(clippy::implicit_hasher, reason = "HashMap is sufficient for this API")]
pub async fn get_pod(
    pod_path: &str,
    pods_dir: &Path,
    headers: &HashMap<String, String>,
    http_client: &reqwest::Client,
) -> Result<PathBuf> {
    if is_local_path(pod_path) {
        LocalFileRegistry
            .get_pod(pod_path, pods_dir, headers, http_client)
            .await
    } else {
        SpicerackRegistry
            .get_pod(pod_path, pods_dir, headers, http_client)
            .await
    }
}

/// Check if a pod path refers to a local file system path.
pub(crate) fn is_local_path(pod_path: &str) -> bool {
    pod_path.starts_with('/')
        || pod_path.starts_with("../")
        || pod_path.starts_with("file://")
        || std::path::Path::new(pod_path).exists()
}
