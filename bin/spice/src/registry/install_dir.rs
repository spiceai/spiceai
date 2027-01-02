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

//! Directories a Spicepod package is installed into, held open while it is
//! written.
//!
//! On Unix an [`InstallDir`] is a descriptor for a directory opened without
//! following a link, and every child is created, opened and renamed relative to
//! it. A directory checked once therefore stays the directory that is written
//! to: swapping it, or any directory above it, for a symbolic link afterwards
//! cannot send a write anywhere else. Elsewhere the same operations go through
//! paths, after checking each one for a link.
//!
//! A local Spicepod is read the same way: each file and directory in it is
//! opened relative to the directory above it without following a link, so a
//! link in the Spicepod never copies something from outside it.
//!
//! Registry packages and local Spicepods are both staged and moved into
//! `spicepods` through the functions here, and `spice dataset configure`
//! writes `datasets/<name>/dataset.yaml` through [`InstallDir`] for the same
//! reason: the project may be a checkout someone else controls.

use super::{Error, Result};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

/// What is at a name inside an [`InstallDir`].
pub(crate) enum Entry {
    Missing,
    /// A symbolic link, which is never followed.
    Link,
    Directory(InstallDir),
    /// A file, or anything else that is not a directory.
    Other,
}

/// What [`InstallDir::open_regular_file`] found at a name.
pub(super) enum OpenedFile {
    Regular(std::fs::File),
    /// A symbolic link, which is never followed.
    Link,
    /// A named pipe, device, socket, or anything else that is not a regular
    /// file. It is never read.
    NotRegular,
}

/// A directory that installation writes into, or a local Spicepod that is
/// read from.
pub(crate) struct InstallDir {
    /// The path the directory was reached by, for messages only. On Unix it
    /// may no longer name this directory; the descriptor is what is used.
    path: PathBuf,
    #[cfg(unix)]
    fd: std::os::fd::OwnedFd,
}

impl InstallDir {
    /// Open the project directory, `path`. A link in `path` is followed: the
    /// project is where the user chose to run, and everything beneath it is
    /// reached from it without following links.
    pub(crate) fn open(path: &Path) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            let fd = rustix::fs::open(
                path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )?;
            Ok(Self {
                path: path.to_path_buf(),
                fd,
            })
        }
        #[cfg(not(unix))]
        {
            if !std::fs::metadata(path)?.is_dir() {
                return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory));
            }
            Ok(Self {
                path: path.to_path_buf(),
            })
        }
    }

    /// The path this directory was reached by, for messages.
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// The path of `name` inside this directory, for messages.
    pub(crate) fn child_path(&self, name: &OsStr) -> PathBuf {
        self.path.join(name)
    }

    pub(super) fn try_clone(&self) -> std::io::Result<Self> {
        Ok(Self {
            path: self.path.clone(),
            #[cfg(unix)]
            fd: self.fd.try_clone()?,
        })
    }

    /// What is at `name`, opening it when it is a directory. A link is
    /// reported, not followed.
    pub(crate) fn entry(&self, name: &OsStr) -> std::io::Result<Entry> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            use rustix::io::Errno;
            match rustix::fs::openat(
                &self.fd,
                name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => Ok(Entry::Directory(Self {
                    path: self.child_path(name),
                    fd,
                })),
                Err(Errno::NOENT) => Ok(Entry::Missing),
                // `O_NOFOLLOW` fails a link with `ELOOP`, and `O_DIRECTORY`
                // fails anything else that is not a directory with `ENOTDIR`;
                // which one a link gets differs between systems.
                Err(Errno::LOOP | Errno::NOTDIR) => {
                    match rustix::fs::statat(&self.fd, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
                    {
                        Ok(stat)
                            if rustix::fs::FileType::from_raw_mode(stat.st_mode)
                                == rustix::fs::FileType::Symlink =>
                        {
                            Ok(Entry::Link)
                        }
                        Ok(_) => Ok(Entry::Other),
                        Err(Errno::NOENT) => Ok(Entry::Missing),
                        Err(error) => Err(error.into()),
                    }
                }
                Err(error) => Err(error.into()),
            }
        }
        #[cfg(not(unix))]
        {
            let path = self.child_path(name);
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_symlink() => Ok(Entry::Link),
                Ok(metadata) if metadata.is_dir() => Ok(Entry::Directory(Self { path })),
                Ok(_) => Ok(Entry::Other),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Entry::Missing),
                Err(error) => Err(error),
            }
        }
    }

    /// Open the file `name` here for reading, only when it is a regular file.
    /// A link is reported, not followed, and a named pipe, device or socket is
    /// reported without being read: opening one can block, or read without end.
    pub(super) fn open_regular_file(&self, name: &OsStr) -> std::io::Result<OpenedFile> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, Mode, OFlags};
            use rustix::io::Errno;
            // Look before opening, so nothing but a regular file is ever opened.
            let stat = rustix::fs::statat(&self.fd, name, AtFlags::SYMLINK_NOFOLLOW)?;
            match FileType::from_raw_mode(stat.st_mode) {
                FileType::RegularFile => {}
                FileType::Symlink => return Ok(OpenedFile::Link),
                _ => return Ok(OpenedFile::NotRegular),
            }
            // The entry can be swapped between the look and the open: the open
            // still refuses a link, and does not wait on a named pipe, and the
            // opened file is checked again.
            let fd = match rustix::fs::openat(
                &self.fd,
                name,
                OFlags::RDONLY
                    | OFlags::NOFOLLOW
                    | OFlags::NONBLOCK
                    | OFlags::NOCTTY
                    | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => fd,
                Err(Errno::LOOP) => return Ok(OpenedFile::Link),
                Err(error) => return Err(error.into()),
            };
            if FileType::from_raw_mode(rustix::fs::fstat(&fd)?.st_mode) != FileType::RegularFile {
                return Ok(OpenedFile::NotRegular);
            }
            Ok(OpenedFile::Regular(std::fs::File::from(fd)))
        }
        #[cfg(not(unix))]
        {
            let path = self.child_path(name);
            let metadata = std::fs::symlink_metadata(&path)?;
            if metadata.file_type().is_symlink() {
                return Ok(OpenedFile::Link);
            }
            if !metadata.is_file() {
                return Ok(OpenedFile::NotRegular);
            }
            let mut options = std::fs::OpenOptions::new();
            options.read(true);
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt as _;
                // `FILE_FLAG_OPEN_REPARSE_POINT`: open a link swapped in since
                // the look as the link itself, so it is refused below.
                options.custom_flags(0x0020_0000);
            }
            let file = options.open(&path)?;
            let file_type = file.metadata()?.file_type();
            if file_type.is_symlink() {
                Ok(OpenedFile::Link)
            } else if file_type.is_file() {
                Ok(OpenedFile::Regular(file))
            } else {
                Ok(OpenedFile::NotRegular)
            }
        }
    }

    /// Create the directory `name`, readable only by its owner when `private`.
    /// Returns `false` when something is already at `name`.
    pub(crate) fn create_dir(&self, name: &OsStr, private: bool) -> std::io::Result<bool> {
        #[cfg(unix)]
        {
            let mode = if private {
                rustix::fs::Mode::RWXU
            } else {
                rustix::fs::Mode::RWXU | rustix::fs::Mode::RWXG | rustix::fs::Mode::RWXO
            };
            match rustix::fs::mkdirat(&self.fd, name, mode) {
                Ok(()) => Ok(true),
                Err(rustix::io::Errno::EXIST) => Ok(false),
                Err(error) => Err(error.into()),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = private;
            match std::fs::create_dir(self.child_path(name)) {
                Ok(()) => Ok(true),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                Err(error) => Err(error),
            }
        }
    }

    /// Create (or truncate) the file `name` for writing, never through a link.
    pub(super) fn create_file(&self, name: &OsStr) -> std::io::Result<std::fs::File> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            let fd = rustix::fs::openat(
                &self.fd,
                name,
                OFlags::WRONLY
                    | OFlags::CREATE
                    | OFlags::TRUNC
                    | OFlags::NOFOLLOW
                    | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR | Mode::RGRP | Mode::WGRP | Mode::ROTH | Mode::WOTH,
            )?;
            Ok(std::fs::File::from(fd))
        }
        #[cfg(not(unix))]
        {
            std::fs::File::create(self.child_path(name))
        }
    }

    /// Create the new file `name` for writing, readable and writable only by its
    /// owner. Fails when anything, a link included, is already at `name`.
    pub(crate) fn create_new_private_file(&self, name: &OsStr) -> std::io::Result<std::fs::File> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            let fd = rustix::fs::openat(
                &self.fd,
                name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?;
            Ok(std::fs::File::from(fd))
        }
        #[cfg(not(unix))]
        {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(self.child_path(name))
        }
    }

    /// Make this directory accessible only by its owner. The change is made
    /// through the descriptor, so it applies to this directory wherever its
    /// path now leads.
    #[cfg(unix)]
    pub(crate) fn set_owner_only(&self) -> std::io::Result<()> {
        rustix::fs::fchmod(&self.fd, rustix::fs::Mode::RWXU).map_err(Into::into)
    }

    /// Remove the file `name` here. A link is removed, never followed, and a
    /// missing entry is not an error.
    pub(crate) fn remove_file(&self, name: &OsStr) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            match rustix::fs::unlinkat(&self.fd, name, rustix::fs::AtFlags::empty()) {
                Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
                Err(error) => Err(error.into()),
            }
        }
        #[cfg(not(unix))]
        {
            match std::fs::remove_file(self.child_path(name)) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                other => other,
            }
        }
    }

    /// Move the entry `name` here to `to_name` in `to`. An entry already at
    /// `to_name` is replaced, and a link there is replaced, not followed.
    pub(crate) fn rename(
        &self,
        name: &OsStr,
        to: &InstallDir,
        to_name: &OsStr,
    ) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            rustix::fs::renameat(&self.fd, name, &to.fd, to_name).map_err(Into::into)
        }
        #[cfg(not(unix))]
        {
            std::fs::rename(self.child_path(name), to.child_path(to_name))
        }
    }

    /// Remove everything in this directory, through its descriptor, so the
    /// contents removed are this directory's wherever its path now leads. A
    /// link in it is removed, never followed.
    pub(super) fn clear(&self) -> std::io::Result<()> {
        for (child, _) in self.list()? {
            self.remove_tree(&child)?;
        }
        Ok(())
    }

    /// Remove the empty directory entry `name` here, but only while it is
    /// still `dir`: an entry renamed to `name` since is left alone.
    pub(super) fn remove_empty_dir_if_same(
        &self,
        name: &OsStr,
        dir: &InstallDir,
    ) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use rustix::fs::AtFlags;
            let expected = rustix::fs::fstat(&dir.fd)?;
            match rustix::fs::statat(&self.fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(found) if found.st_dev == expected.st_dev && found.st_ino == expected.st_ino => {
                    rustix::fs::unlinkat(&self.fd, name, AtFlags::REMOVEDIR).map_err(Into::into)
                }
                Ok(_) | Err(rustix::io::Errno::NOENT) => Ok(()),
                Err(error) => Err(error.into()),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = dir;
            match std::fs::remove_dir(self.child_path(name)) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                other => other,
            }
        }
    }

    /// Remove the entry `name`, and everything in it when it is a directory,
    /// relative to this directory. A link anywhere in it is removed, never
    /// followed. A missing entry is not an error.
    fn remove_tree(&self, name: &OsStr) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use rustix::fs::AtFlags;
            match self.entry(name)? {
                Entry::Missing => Ok(()),
                Entry::Directory(dir) => {
                    for (child, is_dir) in dir.list()? {
                        if is_dir {
                            dir.remove_tree(&child)?;
                        } else {
                            rustix::fs::unlinkat(&dir.fd, child.as_os_str(), AtFlags::empty())?;
                        }
                    }
                    rustix::fs::unlinkat(&self.fd, name, AtFlags::REMOVEDIR).map_err(Into::into)
                }
                Entry::Link | Entry::Other => {
                    rustix::fs::unlinkat(&self.fd, name, AtFlags::empty()).map_err(Into::into)
                }
            }
        }
        #[cfg(not(unix))]
        {
            let path = self.child_path(name);
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(&path),
                Ok(_) => std::fs::remove_file(&path),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            }
        }
    }

    /// The names in this directory, each with whether it is a directory (a
    /// link to one is not).
    pub(super) fn list(&self) -> std::io::Result<Vec<(OsString, bool)>> {
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt as _;
            let mut names = Vec::new();
            for entry in rustix::fs::Dir::read_from(&self.fd)? {
                let entry = entry?;
                let name = OsStr::from_bytes(entry.file_name().to_bytes());
                if name == "." || name == ".." {
                    continue;
                }
                let is_dir = match entry.file_type() {
                    rustix::fs::FileType::Directory => true,
                    rustix::fs::FileType::Unknown => matches!(
                        rustix::fs::statat(&self.fd, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW),
                        Ok(stat) if rustix::fs::FileType::from_raw_mode(stat.st_mode)
                            == rustix::fs::FileType::Directory
                    ),
                    _ => false,
                };
                names.push((name.to_os_string(), is_dir));
            }
            Ok(names)
        }
        #[cfg(not(unix))]
        {
            let mut names = Vec::new();
            for entry in std::fs::read_dir(&self.path)? {
                let entry = entry?;
                names.push((entry.file_name(), entry.file_type()?.is_dir()));
            }
            Ok(names)
        }
    }
}

/// The error for an install path that is a symbolic link, naming it relative
/// to the project directory.
pub(super) fn linked_install_path(
    pod: &str,
    origin: &str,
    pods: &InstallDir,
    path: &Path,
) -> Error {
    let project = pods.path().parent().unwrap_or(pods.path());
    Error::LinkedInstallPath {
        pod: pod.to_string(),
        origin: origin.to_string(),
        path: path
            .strip_prefix(project)
            .unwrap_or(path)
            .display()
            .to_string(),
    }
}

/// Open `pods_dir`, creating it when it is missing. It is reached from the
/// project directory without following a link: one at `spicepods` would put
/// every package wherever it points.
pub(super) fn open_pods_dir(pods_dir: &Path, pod: &str, origin: &str) -> Result<InstallDir> {
    let io_error = |source| Error::Io {
        operation: "create directory",
        path: pods_dir.display().to_string(),
        source,
    };
    let (Some(project), Some(name)) = (pods_dir.parent(), pods_dir.file_name()) else {
        return Err(io_error(std::io::Error::from(
            std::io::ErrorKind::InvalidInput,
        )));
    };
    std::fs::create_dir_all(project).map_err(io_error)?;
    let project = InstallDir::open(project).map_err(io_error)?;
    child_dir(&project, name, false).map_err(|failure| match failure {
        ChildDirFailure::Link => Error::LinkedInstallPath {
            pod: pod.to_string(),
            origin: origin.to_string(),
            path: Path::new(name).display().to_string(),
        },
        ChildDirFailure::Io(source) => io_error(source),
    })
}

/// Why [`child_dir`] could not open a directory.
pub(crate) enum ChildDirFailure {
    /// The name is a symbolic link.
    Link,
    Io(std::io::Error),
}

/// Open the directory `name` in `parent`, creating it when it is missing.
pub(crate) fn child_dir(
    parent: &InstallDir,
    name: &std::ffi::OsStr,
    private: bool,
) -> std::result::Result<InstallDir, ChildDirFailure> {
    // A second look covers a directory created by someone else between the
    // first look and the create.
    for _ in 0..2 {
        match parent.entry(name).map_err(ChildDirFailure::Io)? {
            Entry::Directory(dir) => return Ok(dir),
            Entry::Link => return Err(ChildDirFailure::Link),
            Entry::Other => {
                return Err(ChildDirFailure::Io(std::io::Error::from(
                    std::io::ErrorKind::NotADirectory,
                )));
            }
            Entry::Missing => {
                parent
                    .create_dir(name, private)
                    .map_err(ChildDirFailure::Io)?;
            }
        }
    }
    Err(ChildDirFailure::Io(std::io::Error::from(
        std::io::ErrorKind::NotFound,
    )))
}

/// The normal components of `path`, or `None` when it has any other kind
/// (`..`, a root, a prefix).
pub(super) fn normal_components(path: &Path) -> Option<Vec<&std::ffi::OsStr>> {
    path.components()
        .filter(|component| !matches!(component, std::path::Component::CurDir))
        .map(|component| match component {
            std::path::Component::Normal(name) => Some(name),
            _ => None,
        })
        .collect()
}

/// A directory inside `pods_dir` that a package is extracted into, removed
/// when dropped unless it was moved into place.
pub(super) struct Staging {
    /// The directory it was created in, which its entry is removed from.
    pods: InstallDir,
    pub(super) dir: InstallDir,
    pub(super) name: std::ffi::OsString,
    moved: bool,
}

impl Staging {
    /// Create a new owner-only directory in `pods`.
    pub(super) fn create(pods: &InstallDir) -> Result<Self> {
        let mut last_error = None;
        for _ in 0..8 {
            let name =
                std::ffi::OsString::from(format!(".spice-add-{}", uuid::Uuid::new_v4().simple()));
            match pods.create_dir(&name, true) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(source) => {
                    last_error = Some(source);
                    continue;
                }
            }
            let parent = pods.try_clone().map_err(|source| Error::Io {
                operation: "create directory",
                path: pods.child_path(&name).display().to_string(),
                source,
            })?;
            return match pods.entry(&name) {
                Ok(Entry::Directory(dir)) => Ok(Self {
                    pods: parent,
                    dir,
                    name,
                    moved: false,
                }),
                Ok(_) => Err(Error::Io {
                    operation: "create directory",
                    path: pods.child_path(&name).display().to_string(),
                    source: std::io::Error::from(std::io::ErrorKind::NotADirectory),
                }),
                Err(source) => Err(Error::Io {
                    operation: "create directory",
                    path: pods.child_path(&name).display().to_string(),
                    source,
                }),
            };
        }
        Err(Error::Io {
            operation: "create directory",
            path: pods.path().display().to_string(),
            source: last_error
                .unwrap_or_else(|| std::io::Error::from(std::io::ErrorKind::AlreadyExists)),
        })
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if !self.moved {
            // Its contents are removed through its own descriptor, and its
            // entry in the directory it was created in only while that entry is
            // still this directory. A `spicepods` swapped for a link, or another
            // directory renamed to the staging name, is never removed instead.
            if self.dir.clear().is_ok() {
                let _ = self.pods.remove_empty_dir_if_same(&self.name, &self.dir);
            }
        }
    }
}

/// Move a fully extracted Spicepod to `pod_path` inside `pods`, returning
/// where it was installed.
///
/// A first install renames the whole directory into place. Re-installing over
/// an existing directory keeps today's behavior of writing the package's files
/// over it, now only after the package has been extracted in full.
///
/// Nothing is written through a symbolic link. Every directory from `pods` to
/// the install, and every directory inside an existing install that the
/// package writes into, is opened without following a link, and each file is
/// moved relative to the directory it was opened as. All of them are checked
/// before anything is moved, so a link already there installs nothing; one
/// swapped in while the package is being moved fails the install at that
/// directory, and nothing is written through it.
pub(super) fn promote(
    mut staged: Staging,
    pods: &InstallDir,
    pod_path: &str,
    pod: &str,
    origin: &str,
) -> Result<PathBuf> {
    let dest_path = pods.path().join(pod_path);
    let invalid = || Error::Io {
        operation: "install",
        path: dest_path.display().to_string(),
        source: std::io::Error::from(std::io::ErrorKind::InvalidInput),
    };
    let components = normal_components(Path::new(pod_path)).ok_or_else(invalid)?;
    let (leaf, parents) = components.split_last().ok_or_else(invalid)?;

    let mut parent = pods.try_clone().map_err(|e| Error::Io {
        operation: "create directory",
        path: pods.path().display().to_string(),
        source: e,
    })?;
    for name in parents {
        parent = child_dir(&parent, name, false).map_err(|failure| match failure {
            ChildDirFailure::Link => {
                linked_install_path(pod, origin, pods, &parent.child_path(name))
            }
            ChildDirFailure::Io(source) => Error::Io {
                operation: "create directory",
                path: parent.child_path(name).display().to_string(),
                source,
            },
        })?;
    }

    let inspect_error = |source| Error::Io {
        operation: "inspect",
        path: dest_path.display().to_string(),
        source,
    };
    match parent.entry(leaf).map_err(inspect_error)? {
        Entry::Missing => {
            pods.rename(&staged.name, &parent, leaf)
                .map_err(|e| Error::Io {
                    operation: "install",
                    path: dest_path.display().to_string(),
                    source: e,
                })?;
            staged.moved = true;
        }
        Entry::Link => {
            return Err(linked_install_path(
                pod,
                origin,
                pods,
                &parent.child_path(leaf),
            ));
        }
        Entry::Other => {
            return Err(Error::Io {
                operation: "install",
                path: dest_path.display().to_string(),
                source: std::io::Error::from(std::io::ErrorKind::NotADirectory),
            });
        }
        Entry::Directory(dest) => {
            if let Some(path) = first_linked_directory(&staged.dir, &dest)? {
                return Err(linked_install_path(pod, origin, pods, &path));
            }
            move_entries(&staged.dir, &dest)?;
        }
    }
    Ok(dest_path)
}

/// The first directory under `to` that a move of `from`'s tree would write
/// into and that is a symbolic link, if any.
pub(super) fn first_linked_directory(
    from: &InstallDir,
    to: &InstallDir,
) -> Result<Option<PathBuf>> {
    for (name, is_dir) in list(from)? {
        if !is_dir {
            continue;
        }
        match to.entry(&name).map_err(|e| Error::Io {
            operation: "inspect",
            path: to.child_path(&name).display().to_string(),
            source: e,
        })? {
            Entry::Link => return Ok(Some(to.child_path(&name))),
            Entry::Directory(target) => {
                let source = staged_dir(from, &name)?;
                if let Some(linked) = first_linked_directory(&source, &target)? {
                    return Ok(Some(linked));
                }
            }
            // Nothing below a missing directory exists yet, and a file where
            // the package has a directory fails the move itself.
            Entry::Missing | Entry::Other => {}
        }
    }
    Ok(None)
}

/// Move every file under `from` to the same relative path under `to`.
pub(super) fn move_entries(from: &InstallDir, to: &InstallDir) -> Result<()> {
    for (name, is_dir) in list(from)? {
        let target_path = to.child_path(&name);
        if is_dir {
            let target = child_dir(to, &name, false).map_err(|failure| Error::Io {
                operation: "install",
                path: target_path.display().to_string(),
                source: match failure {
                    // Checked before anything was moved, so a link here was
                    // swapped in since; nothing is written through it.
                    ChildDirFailure::Link => {
                        std::io::Error::other("it became a symbolic link during the install")
                    }
                    ChildDirFailure::Io(source) => source,
                },
            })?;
            move_entries(&staged_dir(from, &name)?, &target)?;
        } else {
            from.rename(&name, to, &name).map_err(|e| Error::Io {
                operation: "install",
                path: target_path.display().to_string(),
                source: e,
            })?;
        }
    }
    Ok(())
}

/// The names in a directory of the extracted package.
pub(super) fn list(dir: &InstallDir) -> Result<Vec<(std::ffi::OsString, bool)>> {
    dir.list().map_err(|e| Error::Io {
        operation: "read directory",
        path: dir.path().display().to_string(),
        source: e,
    })
}

/// The subdirectory `name` of the extracted package.
pub(super) fn staged_dir(dir: &InstallDir, name: &std::ffi::OsStr) -> Result<InstallDir> {
    match dir.entry(name) {
        Ok(Entry::Directory(staged)) => Ok(staged),
        Ok(_) => Err(Error::Io {
            operation: "read directory",
            path: dir.child_path(name).display().to_string(),
            source: std::io::Error::from(std::io::ErrorKind::NotADirectory),
        }),
        Err(source) => Err(Error::Io {
            operation: "read directory",
            path: dir.child_path(name).display().to_string(),
            source,
        }),
    }
}
