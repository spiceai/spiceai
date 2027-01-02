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

//! Local file system registry for Spicepods.
//!
//! A local Spicepod is copied into `spicepods/<name>` the same way a registry
//! package is installed: into a new staging directory first, then moved into
//! place, with every directory on the way opened without following a link. A
//! link planted at `spicepods`, at `spicepods/<name>`, or inside an earlier
//! install therefore never redirects a write outside the Spicepod directory.
//!
//! The Spicepod is read the same way, without following a link: it may come
//! from someone else, and a link in it to a file outside it, or a named pipe or
//! device in it, would copy what it stands for into the project. A local
//! Spicepod may hold only regular files and directories, and anything else
//! fails the install before anything is installed.

use super::install_dir::{
    ChildDirFailure, Entry, InstallDir, OpenedFile, Staging, child_dir, linked_install_path, list,
    open_pods_dir, promote,
};
use super::{Error, IoSnafu, Result};
use snafu::ResultExt;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};

const GENERIC_MANIFEST: &str = "spicepod.yaml";

/// Registry that fetches Spicepods from the local file system.
pub struct LocalFileRegistry;

impl LocalFileRegistry {
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "Async for API consistency with SpicerackRegistry"
    )]
    pub async fn get_pod(
        &self,
        pod_path: &str,
        pods_dir: &Path,
        _headers: &HashMap<String, String>,
        _http_client: &reqwest::Client,
    ) -> Result<PathBuf> {
        // Handle file:// URLs
        let path_str = pod_path.strip_prefix("file://").unwrap_or(pod_path);
        let source_path = Path::new(path_str);

        // Check if source exists
        let metadata = std::fs::metadata(source_path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::DirectoryNotFound {
                    path: pod_path.to_string(),
                }
            } else {
                Error::Io {
                    operation: "read",
                    path: pod_path.to_string(),
                    source: e,
                }
            }
        })?;

        if !metadata.is_dir() {
            return Err(Error::InvalidSpicepod {
                path: pod_path.to_string(),
            });
        }

        // Get canonical path for safe source/destination comparisons.
        let source_path = std::fs::canonicalize(source_path).context(IoSnafu {
            operation: "canonicalize",
            path: path_str,
        })?;

        // Get pod name from directory name
        let source_pod_name = source_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown")
            .to_string();
        let pod_name = source_pod_name.to_lowercase();

        let source_manifest = find_manifest(&source_path, &source_pod_name).ok_or_else(|| {
            Error::InvalidSpicepod {
                path: source_path.display().to_string(),
            }
        })?;

        let origin = format!("'{}'", source_path.display());
        let destination_dir = pods_dir.join(&pod_name);
        let local = LocalSource {
            pod: &pod_name,
            origin: &origin,
        };
        let manifest_name = source_manifest
            .file_name()
            .ok_or_else(|| Error::InvalidSpicepod {
                path: source_path.display().to_string(),
            })?;

        // `spicepods` is reached from the project directory without following
        // a link, as for a registry package.
        let pods = open_pods_dir(pods_dir, &pod_name, &origin)?;
        let canonical_pods_dir = std::fs::canonicalize(pods_dir).context(IoSnafu {
            operation: "canonicalize",
            path: pods_dir.display().to_string(),
        })?;
        let existing = pods.entry(OsStr::new(&pod_name)).context(IoSnafu {
            operation: "inspect",
            path: destination_dir.display().to_string(),
        })?;

        // Re-adding a pod that is already where it would be installed (for
        // example `spice add ./spicepods/<pod>`, or a `spicepods/<pod>` link to
        // the source) copies nothing. A link to anywhere else is refused: it
        // would put the copy wherever it points.
        let installs_in_place = match &existing {
            Entry::Directory(_) | Entry::Link => is_same_directory(&destination_dir, &source_path),
            Entry::Missing | Entry::Other => false,
        };
        if matches!(existing, Entry::Link) && !installs_in_place {
            return Err(linked_install_path(
                &pod_name,
                &origin,
                &pods,
                &destination_dir,
            ));
        }

        let comparable_destination_dir = if installs_in_place {
            source_path.clone()
        } else {
            canonical_pods_dir.join(&pod_name)
        };
        if !local_paths_equal(&source_path, &comparable_destination_dir)
            && (local_path_starts_with(&comparable_destination_dir, &source_path)
                || local_path_starts_with(&source_path, &canonical_pods_dir))
        {
            return Err(Error::NestedLocalInstall {
                source_path: source_path.display().to_string(),
                destination_path: destination_dir.display().to_string(),
            });
        }

        // When the source is the installed dependency directory, skip the copy
        // but still ensure it has the canonical manifest name.
        if installs_in_place {
            let installed = match existing {
                Entry::Directory(installed) => installed,
                Entry::Link | Entry::Missing | Entry::Other => InstallDir::open(&source_path)
                    .context(IoSnafu {
                        operation: "open directory",
                        path: source_path.display().to_string(),
                    })?,
            };
            normalize_manifest(manifest_name, &installed, &source_pod_name, &local)?;
            return Ok(destination_dir);
        }

        // Copy the whole Spicepod into a new directory inside `spicepods`, then
        // move it into place. An earlier install is written over only after
        // the copy has finished, and never through a link inside it.
        let source_dir = InstallDir::open(&source_path).context(IoSnafu {
            operation: "open directory",
            path: source_path.display().to_string(),
        })?;
        let staged = Staging::create(&pods)?;
        copy_dir_recursive(&source_dir, &staged.dir, Path::new(""), &local)?;
        write_canonical_manifest(manifest_name, &staged.dir, &local)?;
        let installed_path = promote(staged, &pods, &pod_name, &pod_name, &origin)?;

        // An earlier install can hold a manifest under another name, which
        // would shadow the new one.
        match pods.entry(OsStr::new(&pod_name)).context(IoSnafu {
            operation: "inspect",
            path: destination_dir.display().to_string(),
        })? {
            Entry::Directory(installed) => {
                remove_non_canonical_manifests(&installed, &source_pod_name)?;
            }
            Entry::Link => {
                return Err(linked_install_path(
                    &pod_name,
                    &origin,
                    &pods,
                    &destination_dir,
                ));
            }
            Entry::Missing | Entry::Other => {
                return Err(Error::Io {
                    operation: "install",
                    path: destination_dir.display().to_string(),
                    source: std::io::Error::from(std::io::ErrorKind::NotADirectory),
                });
            }
        }

        Ok(installed_path)
    }
}

/// Whether `left` and `right` lead to the same directory, following links.
fn is_same_directory(left: &Path, right: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        match (std::fs::metadata(left), std::fs::metadata(right)) {
            (Ok(left), Ok(right)) => {
                left.is_dir() && left.dev() == right.dev() && left.ino() == right.ino()
            }
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
            (Ok(left), Ok(right)) => local_paths_equal(&left, &right),
            _ => false,
        }
    }
}

/// The local Spicepod being installed, for errors about what it holds.
struct LocalSource<'a> {
    pod: &'a str,
    /// The quoted directory it is copied from.
    origin: &'a str,
}

impl LocalSource<'_> {
    /// The error for `path`, relative to the Spicepod directory, being `kind`.
    fn unsupported(&self, path: &Path, kind: &'static str) -> Error {
        Error::UnsupportedLocalEntry {
            pod: self.pod.to_string(),
            origin: self.origin.to_string(),
            path: path.display().to_string(),
            kind,
        }
    }
}

const SYMBOLIC_LINK: &str = "a symbolic link";
const NOT_REGULAR: &str = "neither a regular file nor a directory";

/// Give the installed dependency directory `installed` the canonical manifest
/// name, and remove every other manifest name, all without following a link.
fn normalize_manifest(
    manifest_name: &OsStr,
    installed: &InstallDir,
    pod_name: &str,
    local: &LocalSource<'_>,
) -> Result<()> {
    write_canonical_manifest(manifest_name, installed, local)?;
    remove_non_canonical_manifests(installed, pod_name)
}

/// Write the manifest `manifest_name` in `dir` again as `spicepod.yaml` there,
/// unless it already has that name. The manifest is read only when it is a
/// regular file.
fn write_canonical_manifest(
    manifest_name: &OsStr,
    dir: &InstallDir,
    local: &LocalSource<'_>,
) -> Result<()> {
    if manifest_name == OsStr::new(GENERIC_MANIFEST) {
        return Ok(());
    }
    let manifest_path = dir.child_path(manifest_name);
    let read_error = || IoSnafu {
        operation: "copy file",
        path: manifest_path.display().to_string(),
    };
    let mut manifest = match dir.open_regular_file(manifest_name).context(read_error())? {
        OpenedFile::Regular(file) => file,
        OpenedFile::Link => return Err(local.unsupported(Path::new(manifest_name), SYMBOLIC_LINK)),
        OpenedFile::NotRegular => {
            return Err(local.unsupported(Path::new(manifest_name), NOT_REGULAR));
        }
    };
    let mut contents = Vec::new();
    manifest.read_to_end(&mut contents).context(read_error())?;
    let destination = dir.child_path(OsStr::new(GENERIC_MANIFEST));
    let mut file = dir
        .create_file(OsStr::new(GENERIC_MANIFEST))
        .context(IoSnafu {
            operation: "copy file",
            path: destination.display().to_string(),
        })?;
    file.write_all(&contents).context(IoSnafu {
        operation: "copy file",
        path: destination.display().to_string(),
    })
}

fn find_manifest(source_path: &Path, pod_name: &str) -> Option<PathBuf> {
    let lowercase_pod_name = pod_name.to_lowercase();
    // Preserve the previous local-pod contract: a pod-named manifest wins over a generic
    // spicepod.yaml/spicepod.yml when both are present in the source directory.
    let mut candidate_names = vec![format!("{pod_name}.yaml"), format!("{pod_name}.yml")];

    if lowercase_pod_name != pod_name {
        candidate_names.push(format!("{lowercase_pod_name}.yaml"));
        candidate_names.push(format!("{lowercase_pod_name}.yml"));
    }

    push_unique_candidate(&mut candidate_names, GENERIC_MANIFEST.to_string());
    push_unique_candidate(&mut candidate_names, "spicepod.yml".to_string());

    candidate_names
        .into_iter()
        .map(|candidate_name| source_path.join(candidate_name))
        .find(|candidate_path| candidate_path.exists())
}

fn push_unique_candidate(candidate_names: &mut Vec<String>, candidate_name: String) {
    if !candidate_names.contains(&candidate_name) {
        candidate_names.push(candidate_name);
    }
}

fn local_paths_equal(left: &Path, right: &Path) -> bool {
    left == right || (case_insensitive_local_paths() && path_components_equal(left, right))
}

fn local_path_starts_with(path: &Path, base: &Path) -> bool {
    path.starts_with(base)
        || (case_insensitive_local_paths() && path_components_start_with(path, base))
}

fn case_insensitive_local_paths() -> bool {
    cfg!(any(target_os = "macos", target_family = "windows"))
}

fn path_components_equal(left: &Path, right: &Path) -> bool {
    let mut left_components = left.components();
    let mut right_components = right.components();

    loop {
        match (left_components.next(), right_components.next()) {
            (Some(left), Some(right)) if path_component_equal(left, right) => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn path_components_start_with(path: &Path, base: &Path) -> bool {
    let mut path_components = path.components();

    for base_component in base.components() {
        let Some(path_component) = path_components.next() else {
            return false;
        };

        if !path_component_equal(path_component, base_component) {
            return false;
        }
    }

    true
}

fn path_component_equal(left: std::path::Component<'_>, right: std::path::Component<'_>) -> bool {
    left.as_os_str().to_string_lossy().to_lowercase()
        == right.as_os_str().to_string_lossy().to_lowercase()
}

fn manifest_aliases(pod_name: &str) -> Vec<String> {
    let lowercase_pod_name = pod_name.to_lowercase();
    let mut aliases = Vec::new();
    for candidate in [
        format!("{pod_name}.yaml"),
        format!("{pod_name}.yml"),
        format!("{lowercase_pod_name}.yaml"),
        format!("{lowercase_pod_name}.yml"),
        GENERIC_MANIFEST.to_string(),
        "spicepod.yml".to_string(),
    ] {
        push_unique_candidate(&mut aliases, candidate);
    }
    aliases
}

fn remove_non_canonical_manifests(installed: &InstallDir, pod_name: &str) -> Result<()> {
    let aliases: HashSet<String> = manifest_aliases(pod_name).into_iter().collect();
    for alias in aliases {
        if alias == GENERIC_MANIFEST {
            continue;
        }
        installed.remove_file(OsStr::new(&alias)).context(IoSnafu {
            operation: "remove file",
            path: installed
                .child_path(OsStr::new(&alias))
                .display()
                .to_string(),
        })?;
    }
    Ok(())
}

/// Recursively copy the directory `src` of the local Spicepod into `dst`.
/// `relative` is where `src` is in the Spicepod, for errors.
///
/// Every file and directory is opened relative to the directory above it
/// without following a link, on both sides. A link in `src`, or anything that
/// is neither a regular file nor a directory, fails the copy without being
/// read, so nothing from outside the Spicepod is copied and nothing is written
/// outside `dst`.
fn copy_dir_recursive(
    src: &InstallDir,
    dst: &InstallDir,
    relative: &Path,
    local: &LocalSource<'_>,
) -> Result<()> {
    for (name, is_dir) in list(src)? {
        let entry_relative = relative.join(&name);
        if is_dir {
            let src_dir = match src.entry(&name).context(IoSnafu {
                operation: "read directory",
                path: src.child_path(&name).display().to_string(),
            })? {
                Entry::Directory(dir) => dir,
                Entry::Link => return Err(local.unsupported(&entry_relative, SYMBOLIC_LINK)),
                Entry::Missing | Entry::Other => {
                    return Err(Error::Io {
                        operation: "read directory",
                        path: src.child_path(&name).display().to_string(),
                        source: std::io::Error::from(std::io::ErrorKind::NotADirectory),
                    });
                }
            };
            let dir = child_dir(dst, &name, false).map_err(|failure| Error::Io {
                operation: "create directory",
                path: dst.child_path(&name).display().to_string(),
                source: match failure {
                    ChildDirFailure::Link => {
                        std::io::Error::from(std::io::ErrorKind::NotADirectory)
                    }
                    ChildDirFailure::Io(source) => source,
                },
            })?;
            copy_dir_recursive(&src_dir, &dir, &entry_relative, local)?;
        } else {
            copy_file(src, dst, &name, &entry_relative, local)?;
        }
    }

    Ok(())
}

/// Copy the regular file `name` in `src`, with its permissions, to `name` in
/// `dst`. `relative` is where it is in the Spicepod, for errors.
fn copy_file(
    src: &InstallDir,
    dst: &InstallDir,
    name: &OsStr,
    relative: &Path,
    local: &LocalSource<'_>,
) -> Result<()> {
    let src_path = src.child_path(name);
    let copy_error = || IoSnafu {
        operation: "copy file",
        path: src_path.display().to_string(),
    };
    let mut file = match src.open_regular_file(name).context(copy_error())? {
        OpenedFile::Regular(file) => file,
        OpenedFile::Link => return Err(local.unsupported(relative, SYMBOLIC_LINK)),
        OpenedFile::NotRegular => return Err(local.unsupported(relative, NOT_REGULAR)),
    };
    let metadata = file.metadata().context(copy_error())?;
    let mut destination = dst.create_file(name).context(copy_error())?;
    std::io::copy(&mut file, &mut destination).context(copy_error())?;
    destination
        .set_permissions(metadata.permissions())
        .context(copy_error())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_url_strip() {
        let path = "file:///path/to/pod";
        let stripped = path.strip_prefix("file://").unwrap_or(path);
        assert_eq!(stripped, "/path/to/pod");
    }

    #[test]
    fn local_paths_compare_case_insensitively_on_macos_and_windows() {
        let source = Path::new("/tmp/LocalPod");
        let destination = Path::new("/tmp/localpod");

        assert_eq!(
            local_paths_equal(source, destination),
            cfg!(any(target_os = "macos", target_family = "windows"))
        );
    }

    #[test]
    fn local_path_prefix_compare_is_case_insensitive_on_macos_and_windows() {
        let path = Path::new("/tmp/SpicePods/LocalPod/nested");
        let base = Path::new("/tmp/spicepods/localpod");

        assert_eq!(
            local_path_starts_with(path, base),
            cfg!(any(target_os = "macos", target_family = "windows"))
        );
    }

    #[tokio::test]
    async fn copies_generic_yml_manifest_to_dependency_directory() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("localpod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("spicepod.yml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("spicepod.yml should be written");

        let installed_path = LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("local pod should be installed");

        assert_eq!(installed_path, pods_dir.join("localpod"));
        assert!(
            pods_dir.join("localpod").join("spicepod.yaml").exists(),
            "generic yaml manifest should be created for dependency loading"
        );
        assert!(
            !pods_dir.join("localpod").join("spicepod.yml").exists(),
            "original yml manifest should be normalized away"
        );
    }

    #[tokio::test]
    async fn accepts_pod_named_yml_manifest() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("namedpod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("namedpod.yml"),
            "version: v2\nkind: Spicepod\nname: namedpod\n",
        )
        .expect("namedpod.yml should be written");

        LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("local pod should be installed");

        assert!(
            pods_dir.join("namedpod").join("spicepod.yaml").exists(),
            "pod-named yml manifest should be normalized to spicepod.yaml"
        );
    }

    #[tokio::test]
    async fn pod_named_manifest_takes_precedence_over_generic_manifest() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("namedpod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: generic\n",
        )
        .expect("generic manifest should be written");
        std::fs::write(
            source_dir.join("namedpod.yaml"),
            "version: v2\nkind: Spicepod\nname: named\n",
        )
        .expect("pod-named manifest should be written");

        LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("local pod should be installed");

        let installed_manifest =
            std::fs::read_to_string(pods_dir.join("namedpod").join("spicepod.yaml"))
                .expect("installed manifest should be readable");
        assert!(
            installed_manifest.contains("name: named"),
            "pod-named manifest should be used over generic manifest"
        );
    }

    #[tokio::test]
    async fn local_pod_install_lowercases_destination_dir() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("LocalPod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("LocalPod.yaml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("pod-named manifest should be written");

        let installed_path = LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("local pod should be installed");

        assert_eq!(installed_path, pods_dir.join("localpod"));
        assert!(pods_dir.join("localpod").join("spicepod.yaml").exists());
        let installed_names = std::fs::read_dir(&pods_dir)
            .expect("pods dir should be readable")
            .map(|entry| {
                entry
                    .expect("pods dir entry should be readable")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(installed_names, vec!["localpod".to_string()]);
    }

    #[tokio::test]
    async fn readding_installed_yml_pod_normalizes_manifest() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let pods_dir = temp_dir.path().join("spicepods");
        let installed_dir = pods_dir.join("localpod");
        std::fs::create_dir_all(&installed_dir).expect("installed directory should be created");
        std::fs::write(
            installed_dir.join("spicepod.yml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("spicepod.yml should be written");

        let installed_path = LocalFileRegistry
            .get_pod(
                installed_dir
                    .to_str()
                    .expect("installed path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("installed local pod should be accepted");

        assert_eq!(installed_path, installed_dir);
        assert!(installed_dir.join("spicepod.yaml").exists());
        assert!(!installed_dir.join("spicepod.yml").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn readding_pod_with_symlinked_destination_skips_self_copy() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("localpod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::create_dir_all(&pods_dir).expect("pods directory should be created");
        std::fs::write(
            source_dir.join("spicepod.yml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("spicepod.yml should be written");
        std::os::unix::fs::symlink(&source_dir, pods_dir.join("localpod"))
            .expect("destination symlink should be created");

        let installed_path = LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("symlinked installed local pod should be accepted");

        assert_eq!(installed_path, pods_dir.join("localpod"));
        assert!(source_dir.join("spicepod.yaml").exists());
        assert!(!source_dir.join("spicepod.yml").exists());
    }

    #[tokio::test]
    async fn install_keeps_only_canonical_manifest_when_source_has_multiple_aliases() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("localpod");
        let pods_dir = temp_dir.path().join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("localpod.yaml"),
            "version: v2\nkind: Spicepod\nname: pod_named\n",
        )
        .expect("pod-named manifest should be written");
        std::fs::write(
            source_dir.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: generic_yaml\n",
        )
        .expect("generic yaml manifest should be written");
        std::fs::write(
            source_dir.join("spicepod.yml"),
            "version: v2\nkind: Spicepod\nname: generic_yml\n",
        )
        .expect("generic yml manifest should be written");

        LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect("local pod should be installed");

        let installed_dir = pods_dir.join("localpod");
        let installed_manifest = std::fs::read_to_string(installed_dir.join("spicepod.yaml"))
            .expect("installed manifest should be readable");
        assert!(installed_manifest.contains("name: pod_named"));
        assert!(!installed_dir.join("spicepod.yml").exists());
        assert!(!installed_dir.join("localpod.yaml").exists());
    }

    #[tokio::test]
    async fn rejects_copying_source_into_nested_destination() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let source_dir = temp_dir.path().join("app");
        let pods_dir = source_dir.join("spicepods");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: app\n",
        )
        .expect("spicepod.yaml should be written");

        let error = LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect_err("nested destination should be rejected");

        assert!(
            matches!(error, Error::NestedLocalInstall { .. }),
            "expected nested local install error"
        );
        assert!(
            !pods_dir.join("app").exists(),
            "destination directory should not be created"
        );
    }

    #[tokio::test]
    async fn rejects_source_nested_under_pods_dir_when_destination_differs() {
        let temp_dir = tempfile::tempdir().expect("tempdir should be created");
        let pods_dir = temp_dir.path().join("spicepods");
        let source_dir = pods_dir.join("nested").join("localpod");
        std::fs::create_dir_all(&source_dir).expect("source directory should be created");
        std::fs::write(
            source_dir.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("spicepod.yaml should be written");

        let error = LocalFileRegistry
            .get_pod(
                source_dir.to_str().expect("source path should be utf-8"),
                &pods_dir,
                &HashMap::new(),
                &reqwest::Client::new(),
            )
            .await
            .expect_err("source nested under pods dir should be rejected");

        assert!(
            matches!(error, Error::NestedLocalInstall { .. }),
            "expected nested local install error"
        );
        assert!(
            !pods_dir.join("localpod").exists(),
            "destination directory should not be created"
        );
    }
}
