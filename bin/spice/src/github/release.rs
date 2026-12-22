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

//! GitHub release types and operations.

use super::verify::{VerifyOptions, verify_release_asset};
use super::{GitHubClient, GitHubError};
use flate2::read::GzDecoder;
use serde::Deserialize;
use std::path::Path;
use tar::Archive;

/// A GitHub release.
#[derive(Debug, Deserialize)]
pub struct RepoRelease {
    pub url: String,
    pub html_url: String,
    pub assets_url: String,
    pub tag_name: String,
    pub name: Option<String>,
    pub draft: bool,
    pub prerelease: bool,
    pub created_at: String,
    pub published_at: Option<String>,
    pub assets: Vec<ReleaseAsset>,
}

impl RepoRelease {
    /// Check if the release has a specific asset.
    #[must_use]
    pub fn has_asset(&self, name: &str) -> bool {
        self.assets.iter().any(|a| a.name == name)
    }

    /// Get a specific asset by name.
    #[must_use]
    pub fn get_asset(&self, name: &str) -> Option<&ReleaseAsset> {
        self.assets.iter().find(|a| a.name == name)
    }
}

/// A GitHub release asset.
#[derive(Debug, Deserialize)]
pub struct ReleaseAsset {
    pub url: String,
    pub id: u64,
    pub name: String,
    pub content_type: String,
    pub size: u64,
    pub download_count: u64,
    pub browser_download_url: String,
    /// `sha256:<hex>` of the asset, which GitHub records at upload. Releases published before
    /// GitHub recorded digests have none.
    #[serde(default)]
    pub digest: Option<String>,
}

/// Get the latest release from GitHub.
pub async fn get_latest_release(client: &GitHubClient) -> Result<RepoRelease, GitHubError> {
    let url = client.latest_release_url();
    client.get(&url).await
}

/// Get a specific release by version tag.
///
/// The release is fetched by its tag rather than searched for in the release list, which
/// GitHub pages 30 at a time: a search of the first page cannot find any older release.
pub async fn get_release(client: &GitHubClient, version: &str) -> Result<RepoRelease, GitHubError> {
    let url = client.release_by_tag_url(version);
    match client.get(&url).await {
        Err(GitHubError::Api { status: 404, .. }) => Err(GitHubError::ReleaseNotFound {
            version: version.to_string(),
        }),
        result => result,
    }
}

/// Download a release asset, check it against the sha256 its release records, and extract it
/// to a directory.
pub async fn download_release_asset(
    client: &GitHubClient,
    release: &RepoRelease,
    asset_name: &str,
    download_dir: &Path,
) -> Result<(), GitHubError> {
    let asset = release
        .get_asset(asset_name)
        .ok_or_else(|| GitHubError::AssetNotFound {
            name: asset_name.to_string(),
        })?;

    tracing::debug!(
        "Downloading asset: {} ({})",
        asset.name,
        format_size(asset.size)
    );

    let data = download_reporting_progress(client, asset, "Downloading").await?;
    let data =
        verify_release_asset(client, release, asset, data, &VerifyOptions::from_env()).await?;

    // Extract tar.gz
    extract_tar_gz(&data, download_dir)?;

    Ok(())
}

/// Download an asset, reporting progress on stderr under `label`.
async fn download_reporting_progress(
    client: &GitHubClient,
    asset: &ReleaseAsset,
    label: &str,
) -> Result<Vec<u8>, GitHubError> {
    let total_size = asset.size;
    let start_time = std::time::Instant::now();

    let data = client
        .download_asset(asset, |downloaded| {
            let elapsed = start_time.elapsed().as_secs_f64();
            let speed = if elapsed > 0.0 {
                downloaded as f64 / elapsed / 1024.0 / 1024.0
            } else {
                0.0
            };
            let percent = (downloaded as f64 / total_size as f64) * 100.0;

            eprint!(
                "\r{label}: {:.1}% ({}/{}) @ {:.1} MB/s",
                percent,
                format_size(downloaded),
                format_size(total_size),
                speed
            );
        })
        .await?;

    eprintln!(); // New line after progress

    Ok(data)
}

/// Download a release asset with fallback to alternative asset names.
///
/// Tries each asset name in order until one succeeds.
/// Returns the name of the asset that was successfully downloaded.
pub async fn download_release_asset_with_fallback(
    client: &GitHubClient,
    release: &RepoRelease,
    asset_names: &[String],
    download_dir: &Path,
) -> Result<String, GitHubError> {
    for (index, asset_name) in asset_names.iter().enumerate() {
        if release.has_asset(asset_name) {
            // The last name is the build without an accelerator. Taking it when an
            // accelerated build was asked for first (for example CUDA, which open
            // source releases no longer publish) must not go unnoticed.
            if index > 0
                && index == asset_names.len() - 1
                && let Some(preferred) = asset_names.first()
            {
                tracing::warn!(
                    "Release {} has no {preferred}, so {asset_name} (without GPU acceleration) is installed instead.",
                    release.tag_name
                );
            }
            download_release_asset(client, release, asset_name, download_dir).await?;
            return Ok(asset_name.clone());
        }
        tracing::debug!("Asset not found: {asset_name}, trying next...");
    }

    // None of the asset names were found
    let tried = asset_names.join(", ");
    Err(GitHubError::AssetNotFound { name: tried })
}

/// Upgrade the CLI binary in-place by downloading and replacing the current executable.
///
/// This function:
/// 1. Downloads the CLI asset from the release and checks it against the sha256 the release
///    records for it
/// 2. Extracts the binary to a temporary file
/// 3. Atomically replaces the current executable with the new one
///
/// # Errors
///
/// Returns an error if the download fails or does not verify, extraction fails, or the file
/// replacement fails.
pub async fn upgrade_cli_in_place(
    client: &GitHubClient,
    release: &RepoRelease,
    asset_name: &str,
) -> Result<(), GitHubError> {
    let asset = release
        .get_asset(asset_name)
        .ok_or_else(|| GitHubError::AssetNotFound {
            name: asset_name.to_string(),
        })?;

    tracing::debug!(
        "Downloading CLI asset: {} ({})",
        asset.name,
        format_size(asset.size)
    );

    let data = download_reporting_progress(client, asset, "Downloading CLI").await?;
    let data =
        verify_release_asset(client, release, asset, data, &VerifyOptions::from_env()).await?;

    // Get the current executable path
    let current_exe = std::env::current_exe().map_err(|e| GitHubError::Io {
        message: format!("Failed to get current executable path: {e}"),
    })?;

    // Create a temporary directory next to the executable (not in /tmp) to guarantee
    // the same filesystem, so that fs::rename works atomically without EXDEV.
    let exe_dir = current_exe.parent().ok_or_else(|| GitHubError::Io {
        message: "Failed to get executable parent directory".to_string(),
    })?;
    let temp_dir = tempfile::tempdir_in(exe_dir).map_err(|e| GitHubError::Io {
        message: format!("Failed to create temporary directory: {e}"),
    })?;

    // Extract tar.gz to temp directory
    extract_tar_gz(&data, temp_dir.path())?;

    // Find the extracted CLI binary
    let cli_binary_name = if cfg!(windows) { "spice.exe" } else { "spice" };
    let extracted_binary = temp_dir.path().join(cli_binary_name);

    if !extracted_binary.exists() {
        return Err(GitHubError::Io {
            message: format!(
                "Extracted CLI binary not found at {}",
                extracted_binary.display()
            ),
        });
    }

    swap_into_current_exe(&extracted_binary, &current_exe)
}

/// Replace the running CLI with `binary`, returning the path it now has.
///
/// # Errors
///
/// Returns an error if the executable's path cannot be read or the file cannot be written or
/// moved into place.
pub fn replace_current_exe(binary: &[u8]) -> Result<std::path::PathBuf, GitHubError> {
    let current_exe = std::env::current_exe().map_err(|e| GitHubError::Io {
        message: format!("Failed to get current executable path: {e}"),
    })?;
    let exe_dir = current_exe.parent().ok_or_else(|| GitHubError::Io {
        message: "Failed to get executable parent directory".to_string(),
    })?;
    // Next to the executable, so the rename stays on one filesystem.
    let temp_dir = tempfile::tempdir_in(exe_dir).map_err(|e| GitHubError::Io {
        message: format!("Failed to create temporary directory: {e}"),
    })?;
    let new_binary = temp_dir
        .path()
        .join(if cfg!(windows) { "spice.exe" } else { "spice" });
    std::fs::write(&new_binary, binary).map_err(|e| GitHubError::Io {
        message: format!("Failed to write {}: {e}", new_binary.display()),
    })?;
    swap_into_current_exe(&new_binary, &current_exe)?;
    Ok(current_exe)
}

/// Make `new_binary`, a file in `current_exe`'s directory, executable, then move it to
/// `current_exe`.
fn swap_into_current_exe(new_binary: &Path, current_exe: &Path) -> Result<(), GitHubError> {
    // Executable before it takes the path, so that a `spice` started right after the rename
    // can run it, and an interrupted upgrade cannot leave the CLI without its execute bit.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(new_binary, permissions).map_err(|e| GitHubError::Io {
            message: format!("Failed to set executable permissions: {e}"),
        })?;
    }

    // We cannot overwrite a running executable directly — Linux returns ETXTBSY and
    // Windows locks the file. Use rename to atomically swap the directory entry: the
    // old inode stays alive (referenced by the running process) while the new binary
    // takes the path. On Windows, rename-over-running-exe fails, so we rename the old
    // binary away first.
    #[cfg(windows)]
    {
        let backup_path = current_exe.with_extension("old.exe");
        // Try to remove old backup if it exists
        let _ = std::fs::remove_file(&backup_path);
        // Rename current executable to backup
        std::fs::rename(current_exe, &backup_path).map_err(|e| GitHubError::Io {
            message: format!("Failed to backup current executable: {e}"),
        })?;
    }

    // Atomically move the new binary into place.
    std::fs::rename(new_binary, current_exe).map_err(|e| GitHubError::Io {
        message: format!("Failed to replace CLI binary: {e}"),
    })?;

    Ok(())
}
/// Extract a tar.gz archive to a directory.
fn extract_tar_gz(data: &[u8], dest: &Path) -> Result<(), GitHubError> {
    let decoder = GzDecoder::new(data);
    let mut archive = Archive::new(decoder);

    archive.unpack(dest).map_err(|e| GitHubError::Io {
        message: format!("Failed to extract archive: {e}"),
    })?;

    Ok(())
}

/// Format a byte size as a human-readable string.
fn format_size(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{bytes} B")
    }
}

pub struct Arch(pub String);

/// The runtime asset prefix. There is no Windows runtime asset.
const RUNTIME_ASSET_PREFIX: &str = "spiced";

pub enum SystemType {
    Linux(Arch),
    Darwin(Arch),
    Windows(Arch),
    Other(Arch, String),
}

impl SystemType {
    /// Get the OS type for the current platform.
    pub fn this_pc() -> SystemType {
        let arch = Arch(get_rust_arch().to_string());
        match std::env::consts::OS {
            "linux" => SystemType::Linux(arch),
            "macos" => SystemType::Darwin(arch),
            "windows" => SystemType::Windows(arch),
            other => SystemType::Other(arch, other.to_string()),
        }
    }

    fn arch(&self) -> &str {
        match self {
            SystemType::Linux(Arch(a))
            | SystemType::Darwin(Arch(a))
            | SystemType::Windows(Arch(a))
            | SystemType::Other(Arch(a), _) => a,
        }
    }

    /// Get the OS type name for the current platform.
    fn os_type_name(&self) -> &str {
        match self {
            SystemType::Linux(_) => "linux",
            SystemType::Darwin(_) => "darwin",
            SystemType::Windows(_) => "windows",
            SystemType::Other(_, name) => name,
        }
    }

    /// Get the CLI asset prefix for the current platform.
    fn cli_asset_prefix(&self) -> &str {
        match self {
            SystemType::Windows(_) => "spice.exe",
            _ => "spice",
        }
    }

    /// Get the runtime asset names for the current platform.
    ///
    /// Returns a list of possible asset names to try, in order of preference.
    /// This handles the naming change between versions:
    /// - v2.0+: models built-in, no `models_` variant exists
    /// - v1.11+/trunk: `spiced_metal_...` (models included by default)
    /// - v1.11 and earlier: `spiced_models_metal_...` (models suffix explicit)
    ///
    /// # Arguments
    /// * `flavor` - The flavor to install: "default" (auto-detect), or "cuda" (explicit CUDA)
    /// * `target_version` - The release tag (e.g. "v2.0.0-rc.1") to determine naming strategy
    ///
    /// Empty on Windows: no release publishes a native Windows runtime, which runs
    /// under WSL or in Docker instead.
    pub fn runtime_asset_names(&self, flavor: &str, target_version: &str) -> Vec<String> {
        if matches!(self, SystemType::Windows(_)) {
            return Vec::new();
        }

        let accelerator = match flavor {
            "cuda" => {
                // Explicit CUDA request - try to detect CUDA version
                #[cfg(target_os = "linux")]
                {
                    detect_cuda_accelerator()
                }
                #[cfg(not(target_os = "linux"))]
                {
                    tracing::warn!("CUDA flavor is only supported on Linux");
                    None
                }
            }
            _ => {
                // Default: auto-detect accelerator
                detect_accelerator()
            }
        };

        self.runtime_asset_names_for_accelerator(accelerator.as_deref(), target_version)
    }

    fn runtime_asset_names_for_accelerator(
        &self,
        accelerator: Option<&str>,
        target_version: &str,
    ) -> Vec<String> {
        let mut names = Vec::new();

        if let Some(accel) = accelerator {
            // New naming (v1.11+/trunk): accelerator without "models_" prefix
            names.push(format!(
                "{prefix}_{accel}_{os}_{arch}.tar.gz",
                prefix = RUNTIME_ASSET_PREFIX,
                os = self.os_type_name(),
                arch = self.arch()
            ));

            // Old naming (v1.11 and earlier): with "models_" prefix
            // v2+ no longer publishes a models variant, so skip it
            if !is_v2_or_later(target_version) {
                names.push(format!(
                    "{prefix}_models_{accel}_{os}_{arch}.tar.gz",
                    prefix = RUNTIME_ASSET_PREFIX,
                    os = self.os_type_name(),
                    arch = self.arch()
                ));
            }
        }

        // Fallback: base runtime without accelerator
        names.push(format!(
            "{prefix}_{os}_{arch}.tar.gz",
            prefix = RUNTIME_ASSET_PREFIX,
            os = self.os_type_name(),
            arch = self.arch()
        ));

        names
    }

    /// Get the CLI asset name for the current platform.
    pub fn cli_asset_name(&self) -> String {
        format!(
            "{prefix}_{os}_{arch}.tar.gz",
            prefix = self.cli_asset_prefix(),
            os = self.os_type_name(),
            arch = self.arch()
        )
    }
}

/// Check if a version tag represents v2.0 or later.
///
/// Parses the major version from tags like "v2.0.0", "v2.0.0-rc.1", "v10.1.0".
/// Returns `false` for unparseable tags (conservative fallback keeps old behavior).
fn is_v2_or_later(tag: &str) -> bool {
    let version_str = tag.strip_prefix('v').unwrap_or(tag);
    version_str
        .split('.')
        .next()
        .and_then(|major| major.parse::<u32>().ok())
        .is_some_and(|major| major >= 2)
}

/// Architecture name shared by the Rust target and the release asset.
fn get_rust_arch() -> &'static str {
    std::env::consts::ARCH
}

/// Detect hardware accelerator (Metal on macOS, CUDA on Linux).
fn detect_accelerator() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        if has_metal_device() {
            return Some("metal".to_string());
        }
    }

    #[cfg(target_os = "linux")]
    {
        detect_cuda_accelerator()
    }

    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(target_os = "linux")]
fn detect_cuda_accelerator() -> Option<String> {
    let cuda_version = get_cuda_version()?;
    let Some(accelerator) = cuda_accelerator(&cuda_version) else {
        tracing::warn!(
            "Detected GPU with compute capability {cuda_version}, but this version is not supported for model acceleration. Falling back to CPU."
        );
        return None;
    };

    Some(accelerator)
}

#[cfg(any(target_os = "linux", test))]
fn cuda_accelerator(cuda_version: &str) -> Option<String> {
    // Supported CUDA compute capabilities
    ["80", "86", "87", "89", "90"]
        .contains(&cuda_version)
        .then(|| format!("cuda_{cuda_version}"))
}

/// Check if the system has a Metal-capable GPU (macOS only).
#[cfg(target_os = "macos")]
fn has_metal_device() -> bool {
    use std::process::Command;

    tracing::debug!("Checking for Metal support via system_profiler");

    match Command::new("system_profiler")
        .args(["SPDisplaysDataType", "-detailLevel", "mini"])
        .output()
    {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            stdout.contains("Metal Support: Metal")
        }
        Err(_) => false,
    }
}

/// Get CUDA compute capability (Linux only).
#[cfg(target_os = "linux")]
fn get_cuda_version() -> Option<String> {
    use std::process::Command;

    tracing::debug!("Checking for CUDA via nvidia-smi");

    let output = Command::new("nvidia-smi")
        .args(["--query-gpu=compute_cap", "--format=csv,noheader"])
        .output()
        .ok()?;

    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_cuda_version(&stdout)
}

/// Parse the compute capability reported by `nvidia-smi`.
///
/// `nvidia-smi` emits one compute capability per line, one line per GPU. A
/// runtime built for one capability cannot run kernels on a GPU of another, so
/// a host whose GPUs report different capabilities gets `None`.
#[cfg(any(target_os = "linux", test))]
fn parse_cuda_version(output: &str) -> Option<String> {
    let mut values = output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && *line != "compute_cap");
    let value = values.next()?;
    if values.any(|other| other != value) {
        return None;
    }
    let (major, minor) = value.split_once('.')?;

    if major.is_empty()
        || minor.is_empty()
        || !major.chars().all(|character| character.is_ascii_digit())
        || !minor.chars().all(|character| character.is_ascii_digit())
    {
        return None;
    }

    Some(format!("{major}{minor}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use wiremock::matchers::{method, path as path_matcher};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const ASSET_NAME: &str = "spiced_linux_x86_64.tar.gz";

    /// Build a gzipped tar holding a single entry, as a release asset would.
    fn tar_gz_containing(entry_name: &str, contents: &[u8]) -> Vec<u8> {
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut builder = tar::Builder::new(encoder);

        let mut header = tar::Header::new_gnu();
        header.set_size(contents.len() as u64);
        header.set_mode(0o755);
        builder
            .append_data(&mut header, entry_name, contents)
            .expect("tar entry is appended");

        builder
            .into_inner()
            .expect("tar builder is finished")
            .finish()
            .expect("gzip stream is finished")
    }

    /// A release advertising one asset of `size` bytes with GitHub digest `digest`, served by
    /// `server_uri`.
    fn release_advertising(server_uri: &str, size: u64, digest: Option<String>) -> RepoRelease {
        RepoRelease {
            url: String::new(),
            html_url: String::new(),
            assets_url: String::new(),
            tag_name: "v1.0.0".to_string(),
            name: None,
            draft: false,
            prerelease: false,
            created_at: String::new(),
            published_at: None,
            assets: vec![ReleaseAsset {
                url: String::new(),
                id: 1,
                name: ASSET_NAME.to_string(),
                content_type: "application/gzip".to_string(),
                size,
                download_count: 0,
                browser_download_url: format!("{server_uri}/{ASSET_NAME}"),
                digest,
            }],
        }
    }

    /// Serve `body` for the asset, and download it into a fresh directory. The release records
    /// the sha256 of `body`, so only the size check and the archive decide.
    async fn download_body(
        body: Vec<u8>,
        advertised_size: u64,
    ) -> (Result<(), GitHubError>, tempfile::TempDir) {
        let digest = format!("sha256:{:x}", <sha2::Sha256 as sha2::Digest>::digest(&body));
        download_body_recorded_as(body, advertised_size, Some(digest)).await
    }

    /// Serve `body` for the asset, recorded with GitHub digest `digest`, and download it into a
    /// fresh directory.
    async fn download_body_recorded_as(
        body: Vec<u8>,
        advertised_size: u64,
        digest: Option<String>,
    ) -> (Result<(), GitHubError>, tempfile::TempDir) {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_matcher(format!("/{ASSET_NAME}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
            .mount(&server)
            .await;

        let release = release_advertising(&server.uri(), advertised_size, digest);
        let dest = tempfile::tempdir().expect("temp dir is created");
        let client = GitHubClient::new("spiceai", "spiceai");

        let result = download_release_asset(&client, &release, ASSET_NAME, dest.path()).await;
        (result, dest)
    }

    /// Regression test for #12120.
    ///
    /// Unchecked, a truncated body went straight to the gzip decoder and surfaced as whatever
    /// the decoder made of the fragment that arrived (`Failed to extract archive: invalid
    /// gzip header`, `… failed to iterate over archive`) — blaming the archive for a network
    /// failure. Note that the mock serves a `Content-Length` consistent with the short body,
    /// as a truncating proxy would, so only the published asset size reveals the mismatch.
    #[tokio::test]
    async fn a_body_shorter_than_the_release_advertises_is_reported_as_a_failed_download() {
        let archive = tar_gz_containing("spiced", b"payload");
        let advertised_size = archive.len() as u64;

        // Empty, a first chunk, midway, and one byte short — the last of these is what makes
        // the check exact rather than a plausibility test.
        for received_bytes in [0, 1, archive.len() / 2, archive.len() - 1] {
            let (result, dest) =
                download_body(archive[..received_bytes].to_vec(), advertised_size).await;

            let Err(error) = result else {
                panic!("a download of {received_bytes} bytes must not be reported as a success");
            };
            assert!(
                matches!(error, GitHubError::IncompleteDownload { .. }),
                "expected an incomplete download of {received_bytes} bytes, got: {error}"
            );

            let message = error.to_string();
            assert!(message.contains(ASSET_NAME), "asset not named: {message}");
            assert!(
                message.contains(&advertised_size.to_string())
                    && message.contains(&received_bytes.to_string()),
                "both sizes must be reported: {message}"
            );
            assert!(
                !message.contains("extract") && !message.contains("archive"),
                "a failed transfer must not be blamed on the archive: {message}"
            );
            assert!(
                std::fs::read_dir(dest.path())
                    .expect("destination is readable")
                    .next()
                    .is_none(),
                "a failed download must not leave anything extracted"
            );
        }
    }

    /// A body longer than the release advertises is just as wrong as a short one — it is not
    /// the asset that was published, whatever it decodes to.
    #[tokio::test]
    async fn a_body_longer_than_the_release_advertises_is_rejected() {
        let archive = tar_gz_containing("spiced", b"payload");
        let advertised_size = archive.len() as u64;
        let mut with_trailing_bytes = archive;
        with_trailing_bytes.extend_from_slice(b"unexpected trailer");

        let (result, _dest) = download_body(with_trailing_bytes, advertised_size).await;

        assert!(
            matches!(result, Err(GitHubError::IncompleteDownload { .. })),
            "an over-long body must be rejected"
        );
    }

    /// The guard must not stand between a good download and its extraction: a body matching
    /// the advertised size installs exactly as it did before.
    #[tokio::test]
    async fn a_complete_asset_is_downloaded_and_extracted() {
        let archive = tar_gz_containing("spiced", b"runtime binary");
        let advertised_size = archive.len() as u64;

        let (result, dest) = download_body(archive, advertised_size).await;

        result.expect("a complete download extracts");
        let extracted = std::fs::read(dest.path().join("spiced")).expect("spiced is extracted");
        assert_eq!(extracted, b"runtime binary");
    }

    /// A complete archive whose sha256 is not the one its release records is refused before
    /// anything is extracted from it.
    #[tokio::test]
    async fn an_archive_not_matching_its_recorded_sha256_is_not_extracted() {
        let archive = tar_gz_containing("spiced", b"altered runtime binary");
        let advertised_size = archive.len() as u64;
        let recorded = format!("sha256:{}", "ab".repeat(32));

        let (result, dest) =
            download_body_recorded_as(archive, advertised_size, Some(recorded)).await;

        assert!(
            matches!(&result, Err(GitHubError::ChecksumMismatch { asset, .. }) if asset == ASSET_NAME),
            "expected a checksum mismatch, got: {result:?}"
        );
        assert!(
            std::fs::read_dir(dest.path())
                .expect("destination is readable")
                .next()
                .is_none(),
            "a refused download must not leave anything extracted"
        );
    }

    /// The length check is not a stand-in for decoding: a body of the right length that is
    /// still not an archive keeps reporting the extraction failure, so a genuinely corrupt
    /// asset is not relabelled as a network problem.
    #[tokio::test]
    async fn a_complete_body_that_is_not_an_archive_still_reports_extraction() {
        let not_an_archive = b"<html>this is not a tarball</html>".to_vec();
        let advertised_size = not_an_archive.len() as u64;

        let (result, _dest) = download_body(not_an_archive, advertised_size).await;

        let Err(error) = result else {
            panic!("a body that is not an archive must not be reported as a success");
        };
        assert!(
            matches!(error, GitHubError::Io { .. }),
            "expected an extraction failure, got: {error}"
        );
    }

    impl Arch {
        fn x86() -> Arch {
            Arch("x86_64".to_string())
        }

        fn arm() -> Arch {
            Arch("aarch64".to_string())
        }
    }

    impl SystemType {
        fn linux_x86() -> SystemType {
            SystemType::Linux(Arch::x86())
        }

        fn darwin_x86() -> SystemType {
            SystemType::Darwin(Arch::x86())
        }

        fn windows_x86() -> SystemType {
            SystemType::Windows(Arch::x86())
        }

        fn linux_arm() -> SystemType {
            SystemType::Linux(Arch::arm())
        }

        fn darwin_arm() -> SystemType {
            SystemType::Darwin(Arch::arm())
        }

        fn windows_arm() -> SystemType {
            SystemType::Windows(Arch::arm())
        }
    }

    #[rstest]
    #[case(SystemType::linux_x86(), "spice_linux_x86_64.tar.gz")]
    #[case(SystemType::darwin_x86(), "spice_darwin_x86_64.tar.gz")]
    #[case(SystemType::windows_x86(), "spice.exe_windows_x86_64.tar.gz")]
    #[case(SystemType::linux_arm(), "spice_linux_aarch64.tar.gz")]
    #[case(SystemType::darwin_arm(), "spice_darwin_aarch64.tar.gz")]
    #[case(SystemType::windows_arm(), "spice.exe_windows_aarch64.tar.gz")]
    fn test_cli_asset_name(#[case] os_type: SystemType, #[case] expected: &str) {
        assert_eq!(os_type.cli_asset_name(), expected);
    }

    #[rstest]
    // default flavor on x86 - auto-detects accelerator, but in tests no accelerator is present
    #[case(SystemType::linux_x86(), "default", "spiced_linux_x86_64.tar.gz")]
    #[case(SystemType::darwin_x86(), "default", "spiced_darwin_x86_64.tar.gz")]
    // default flavor on arm
    #[case(SystemType::linux_arm(), "default", "spiced_linux_aarch64.tar.gz")]
    #[case(SystemType::darwin_arm(), "default", "spiced_darwin_aarch64.tar.gz")]
    // unknown flavor falls back to default behavior
    #[case(SystemType::linux_x86(), "unknown", "spiced_linux_x86_64.tar.gz")]
    #[case(SystemType::darwin_x86(), "unknown", "spiced_darwin_x86_64.tar.gz")]
    fn test_runtime_asset_names(
        #[case] os_type: SystemType,
        #[case] flavor: &str,
        #[case] expected: &str,
    ) {
        // In test environment, no accelerator is detected, so the list contains only the base name
        let names = os_type.runtime_asset_names(flavor, "v1.0.0");
        // The last entry should always be the fallback base name
        assert!(names.last().is_some_and(|n| n == expected));
    }

    #[rstest]
    #[case("8.6\n", Some("86"))]
    #[case("8.6\n8.6\n", Some("86"))]
    #[case("8.6\r\n8.6\r\n", Some("86"))]
    #[case("compute_cap\n8.6\n8.6\n", Some("86"))]
    #[case("\n", None)]
    #[case("compute_cap\n", None)]
    #[case("8.\n", None)]
    #[case("8.6, other\n", None)]
    #[case("9.0\n8.0\n", None)]
    #[case("8.6\n8.9\n", None)]
    fn test_parse_cuda_version(#[case] output: &str, #[case] expected: Option<&str>) {
        assert_eq!(parse_cuda_version(output).as_deref(), expected);
    }

    #[test]
    fn a_dual_gpu_report_selects_the_matching_cuda_asset() {
        let capability = parse_cuda_version("8.6\n8.6\n").expect("GPU capability is present");
        let accelerator = cuda_accelerator(&capability).expect("capability 86 is supported");
        let names = SystemType::linux_x86()
            .runtime_asset_names_for_accelerator(Some(&accelerator), "v1.0.0");

        assert_eq!(
            names.first().map(String::as_str),
            Some("spiced_cuda_86_linux_x86_64.tar.gz")
        );
    }

    #[test]
    fn unsupported_cuda_capability_has_no_accelerator_asset() {
        assert_eq!(cuda_accelerator("999"), None);
    }

    #[rstest]
    #[case(SystemType::windows_x86(), "default")]
    #[case(SystemType::windows_arm(), "default")]
    #[case(SystemType::windows_x86(), "cuda")]
    fn windows_has_no_runtime_asset(#[case] os_type: SystemType, #[case] flavor: &str) {
        assert_eq!(
            os_type.runtime_asset_names(flavor, "v2.0.0"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn test_is_v2_or_later() {
        assert!(!is_v2_or_later("v1.0.0"));
        assert!(!is_v2_or_later("v1.11.0"));
        assert!(!is_v2_or_later("v1.99.9-rc.1"));
        assert!(is_v2_or_later("v2.0.0"));
        assert!(is_v2_or_later("v2.0.0-rc.1"));
        assert!(is_v2_or_later("v2.1.0"));
        assert!(is_v2_or_later("v10.0.0"));
        assert!(!is_v2_or_later("invalid"));
    }

    /// A release tagged `tag`, in the shape the releases API serves.
    fn release_json(tag: &str) -> serde_json::Value {
        serde_json::json!({
            "url": "",
            "html_url": "",
            "assets_url": "",
            "tag_name": tag,
            "name": tag,
            "draft": false,
            "prerelease": false,
            "created_at": "",
            "published_at": null,
            "assets": [],
        })
    }

    /// A mock API serving `GET /repos/spiceai/spiceai/releases` as GitHub does without
    /// `per_page`: only the 30 newest releases, none of them `v1.11.4`.
    async fn api_listing_only_the_newest_releases() -> MockServer {
        let server = MockServer::start().await;
        let newest: Vec<_> = (0..30)
            .map(|patch| release_json(&format!("v2.0.{patch}")))
            .collect();
        Mock::given(method("GET"))
            .and(path_matcher("/repos/spiceai/spiceai/releases"))
            .respond_with(ResponseTemplate::new(200).set_body_json(newest))
            .mount(&server)
            .await;
        server
    }

    /// `spice install v1.11.4` failed with `Release not found: v1.11.4` once 30 newer releases
    /// were published, because the lookup searched only the first page of the release list.
    #[tokio::test]
    async fn a_release_older_than_the_first_page_of_the_list_is_found_by_its_tag() {
        let server = api_listing_only_the_newest_releases().await;
        Mock::given(method("GET"))
            .and(path_matcher("/repos/spiceai/spiceai/releases/tags/v1.11.4"))
            .respond_with(ResponseTemplate::new(200).set_body_json(release_json("v1.11.4")))
            .mount(&server)
            .await;
        let client = GitHubClient::new("spiceai", "spiceai").with_api_base(&server.uri());

        let release = match get_release(&client, "v1.11.4").await {
            Ok(release) => release,
            Err(error) => panic!("v1.11.4 is published, so it must be found: {error}"),
        };

        assert_eq!(release.tag_name, "v1.11.4");
    }

    #[tokio::test]
    async fn a_tag_with_no_release_is_reported_as_release_not_found() {
        let server = api_listing_only_the_newest_releases().await;
        Mock::given(method("GET"))
            .and(path_matcher("/repos/spiceai/spiceai/releases/tags/v9.9.9"))
            .respond_with(ResponseTemplate::new(404).set_body_string(r#"{"message":"Not Found"}"#))
            .mount(&server)
            .await;
        let client = GitHubClient::new("spiceai", "spiceai").with_api_base(&server.uri());

        let Err(error) = get_release(&client, "v9.9.9").await else {
            panic!("an unpublished tag must not resolve to a release");
        };

        assert!(
            matches!(&error, GitHubError::ReleaseNotFound { version } if version == "v9.9.9"),
            "expected ReleaseNotFound for v9.9.9, got: {error}"
        );
    }

    /// Only a 404 means the release does not exist. A server error must still read as one,
    /// rather than telling the user that a published release is missing.
    #[tokio::test]
    async fn a_server_error_is_not_reported_as_a_missing_release() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_matcher("/repos/spiceai/spiceai/releases/tags/v1.11.4"))
            .respond_with(ResponseTemplate::new(502).set_body_string("Bad Gateway"))
            .mount(&server)
            .await;
        let client = GitHubClient::new("spiceai", "spiceai").with_api_base(&server.uri());

        let Err(error) = get_release(&client, "v1.11.4").await else {
            panic!("a 502 must not resolve to a release");
        };

        assert!(
            matches!(error, GitHubError::Api { status: 502, .. }),
            "expected the 502 to surface as an API error, got: {error}"
        );
    }
}
