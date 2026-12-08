/*
Copyright 2026 The Spice.ai OSS Authors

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

use std::{fmt::Display, path::Path};

use runtime_component::dataset::acceleration::StorageProfile;
use snafu::Snafu;
#[cfg(target_os = "linux")]
use snafu::{OptionExt, ResultExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedAccelerationStorage {
    LocalSsd,
    Ebs,
    Tmpfs,
    Unknown,
}

impl Display for ResolvedAccelerationStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LocalSsd => write!(f, "local_ssd"),
            Self::Ebs => write!(f, "ebs"),
            Self::Tmpfs => write!(f, "tmpfs"),
            Self::Unknown => write!(f, "unknown"),
        }
    }
}

#[must_use]
pub fn resolve_acceleration_storage(
    configured_storage: StorageProfile,
    path: &Path,
) -> ResolvedAccelerationStorage {
    match configured_storage {
        StorageProfile::Auto => detect_path_storage(path),
        StorageProfile::LocalSsd => ResolvedAccelerationStorage::LocalSsd,
        StorageProfile::Ebs => ResolvedAccelerationStorage::Ebs,
        StorageProfile::Tmpfs => ResolvedAccelerationStorage::Tmpfs,
    }
}

/// Resolve the storage profile from a path, off the async runtime when the
/// profile is `Auto` (which performs blocking `/proc` and `/sys` reads on
/// Linux). Explicit profiles short-circuit synchronously.
pub async fn resolve_acceleration_storage_async(
    configured_storage: StorageProfile,
    path: &str,
) -> ResolvedAccelerationStorage {
    if configured_storage != StorageProfile::Auto {
        return resolve_acceleration_storage(configured_storage, Path::new(path));
    }

    let path = std::path::PathBuf::from(path);
    match tokio::task::spawn_blocking(move || {
        resolve_acceleration_storage(configured_storage, &path)
    })
    .await
    {
        Ok(storage) => storage,
        Err(err) => {
            tracing::debug!("Failed to detect acceleration storage profile: {err}");
            ResolvedAccelerationStorage::Unknown
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn detect_path_storage(_path: &Path) -> ResolvedAccelerationStorage {
    ResolvedAccelerationStorage::Unknown
}

#[cfg(target_os = "linux")]
fn detect_path_storage(path: &Path) -> ResolvedAccelerationStorage {
    use std::{collections::HashSet, path::PathBuf};

    let Ok(mount) = mount_of(path) else {
        return ResolvedAccelerationStorage::Unknown;
    };

    if is_in_memory_fstype(&mount.fstype) {
        return ResolvedAccelerationStorage::Tmpfs;
    }

    // Network filesystems (NFS/SMB/CIFS) have no local block device to inspect and
    // would otherwise fall through to `Unknown`. Classify them as the
    // network-attached tier (`Ebs`): they share the higher-latency,
    // page-cache-precious profile the tuner and the compaction O_DIRECT writer key
    // off, just as a filesystem rather than a block device.
    if is_network_fstype(&mount.fstype) {
        return ResolvedAccelerationStorage::Ebs;
    }

    let dev_block_path = PathBuf::from("/sys/dev/block").join(&mount.major_minor);
    let mut visited = HashSet::new();
    let devices = collect_block_devices(&dev_block_path, &mut visited);

    classify_block_devices(&devices)
}

#[cfg(any(target_os = "linux", test))]
fn is_in_memory_fstype(fstype: &str) -> bool {
    matches!(fstype, "tmpfs" | "ramfs")
}

/// A network-attached filesystem (as reported by `/proc/self/mountinfo`): NFS
/// (`nfs`/`nfs4`) or SMB (`cifs`, or the legacy `smbfs`/`smb3`). These are the
/// networked tier — higher, variable latency — treated like `Ebs`.
#[cfg(any(target_os = "linux", test))]
fn is_network_fstype(fstype: &str) -> bool {
    matches!(fstype, "nfs" | "nfs4" | "cifs" | "smbfs" | "smb3")
}

/// A filesystem whose files live on other machines, or outside the guest
/// (as `/proc/self/mountinfo` reports it): Ceph, Lustre, 9p, virtiofs, and
/// FUSE (`fuse`, or `fuse.<subtype>` such as `fuse.s3fs`, `fuse.gcsfuse`,
/// `fuse.mountpoint-s3` and `fuse.glusterfs`). `fuseblk`, a FUSE filesystem on
/// a local block device, is not one.
#[cfg(any(target_os = "linux", test))]
fn is_remote_fstype(fstype: &str) -> bool {
    matches!(fstype, "ceph" | "lustre" | "9p" | "virtiofs" | "fuse") || fstype.starts_with("fuse.")
}

/// Why a node disk cache must not be kept on a volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskCacheVolumeRefusal {
    /// The volume is in memory (`tmpfs`, `ramfs`): a cache there takes memory
    /// the queries need.
    InMemory { fstype: String },
    /// The volume is a network or remote filesystem (NFS, SMB, Ceph, Lustre,
    /// FUSE, 9p, virtiofs): a cache there is no faster than the object store
    /// it caches.
    Remote { fstype: String },
}

/// The refusal for a volume of filesystem type `fstype`, as
/// `/proc/self/mountinfo` names it.
#[cfg(any(target_os = "linux", test))]
fn disk_cache_refusal_of_fstype(fstype: &str) -> Option<DiskCacheVolumeRefusal> {
    let fstype_owned = || fstype.to_string();
    if is_in_memory_fstype(fstype) {
        Some(DiskCacheVolumeRefusal::InMemory {
            fstype: fstype_owned(),
        })
    } else if is_network_fstype(fstype) || is_remote_fstype(fstype) {
        Some(DiskCacheVolumeRefusal::Remote {
            fstype: fstype_owned(),
        })
    } else {
        None
    }
}

/// A failure to find the filesystem type of a node disk cache's volume.
#[derive(Debug, Snafu)]
pub enum DiskCacheVolumeError {
    #[snafu(display(
        "failed to read '/proc/self/mountinfo' to find the filesystem type of '{}': {source}",
        path.display()
    ))]
    ReadMountinfo {
        path: std::path::PathBuf,
        source: std::io::Error,
    },
    #[snafu(display(
        "no mount in '/proc/self/mountinfo' contains '{}', so its filesystem type is unknown",
        path.display()
    ))]
    NoMount { path: std::path::PathBuf },
}

/// Which filesystem a node disk cache's directory is on, as it bears on the
/// default size in a container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskCacheMount {
    /// The mount at `/`: in a container, its root filesystem (usually
    /// `overlay`), whose free space is the node's disk, not the container's
    /// storage limit; on a host or VM, its root disk.
    Root { fstype: String },
    /// A Kubernetes `emptyDir` volume: a folder on the node's disk, whose
    /// free space is the node's, not the pod's ephemeral-storage limit.
    EmptyDir,
    /// A filesystem mounted at or above the directory: a persistent volume,
    /// a host path or a Docker volume.
    Mounted,
}

/// What `/proc/self/mountinfo` says about a node disk cache's volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskCacheVolume {
    /// Why the cache must not be kept there, or `None` when it may.
    pub refusal: Option<DiskCacheVolumeRefusal>,
    /// The mount the directory is on; `None` where there is no mountinfo
    /// (not Linux).
    pub mount: Option<DiskCacheMount>,
}

/// A Kubernetes `emptyDir` volume's folder on the node, as it appears in a
/// mountinfo root field.
#[cfg(any(target_os = "linux", test))]
const EMPTY_DIR_ROOT_MARKER: &str = "/volumes/kubernetes.io~empty-dir/";

#[cfg(any(target_os = "linux", test))]
fn disk_cache_volume_of_mount(mount: &MountInfo) -> DiskCacheVolume {
    let placement = if mount.mount_point == Path::new("/") {
        DiskCacheMount::Root {
            fstype: mount.fstype.clone(),
        }
    } else if mount.root.contains(EMPTY_DIR_ROOT_MARKER) {
        DiskCacheMount::EmptyDir
    } else {
        DiskCacheMount::Mounted
    };
    DiskCacheVolume {
        refusal: disk_cache_refusal_of_fstype(&mount.fstype),
        mount: Some(placement),
    }
}

/// The volume holding `path` (or its nearest existing ancestor): why a node
/// disk cache must not be kept there, and which mount it is. Blocking: it
/// reads `/proc` on Linux; on other platforms it refuses nothing and knows no
/// mount.
///
/// # Errors
///
/// On Linux, when the volume's filesystem type cannot be found; the caller
/// must then not keep a cache there.
pub fn disk_cache_volume(path: &Path) -> Result<DiskCacheVolume, DiskCacheVolumeError> {
    #[cfg(target_os = "linux")]
    {
        Ok(disk_cache_volume_of_mount(&mount_of(path)?))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        Ok(DiskCacheVolume {
            refusal: None,
            mount: None,
        })
    }
}

/// The mount holding `path` (or its nearest existing ancestor), from
/// `/proc/self/mountinfo`.
#[cfg(target_os = "linux")]
fn mount_of(path: &Path) -> Result<MountInfo, DiskCacheVolumeError> {
    let detection_path = normalize_detection_path(path);
    let mountinfo =
        std::fs::read_to_string("/proc/self/mountinfo").context(ReadMountinfoSnafu {
            path: &detection_path,
        })?;
    find_longest_matching_mount(&detection_path, &mountinfo).context(NoMountSnafu {
        path: &detection_path,
    })
}

#[cfg(target_os = "linux")]
fn normalize_detection_path(path: &Path) -> std::path::PathBuf {
    let absolute_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
    };

    let existing_path = if absolute_path.exists() {
        absolute_path.as_path()
    } else {
        absolute_path
            .ancestors()
            .find(|ancestor| ancestor.exists())
            .unwrap_or(absolute_path.as_path())
    };

    existing_path
        .canonicalize()
        .unwrap_or_else(|_| absolute_path.clone())
}

#[cfg(any(target_os = "linux", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct MountInfo {
    major_minor: String,
    /// The path within the source filesystem that is mounted (field 4).
    root: String,
    mount_point: std::path::PathBuf,
    fstype: String,
}

#[cfg(any(target_os = "linux", test))]
fn find_longest_matching_mount(path: &Path, mountinfo: &str) -> Option<MountInfo> {
    mountinfo
        .lines()
        .filter_map(parse_mountinfo_line)
        .filter(|mount| path.starts_with(&mount.mount_point))
        .max_by_key(|mount| mount.mount_point.components().count())
}

#[cfg(any(target_os = "linux", test))]
fn parse_mountinfo_line(line: &str) -> Option<MountInfo> {
    // mountinfo format:
    // mount_id parent_id major:minor root mount_point mount_options optional - fstype source super_options
    let (before_sep, after_sep) = line.split_once(" - ")?;
    let before_fields: Vec<&str> = before_sep.split(' ').collect();
    let major_minor = before_fields.get(2)?;
    let root = before_fields.get(3)?;
    let mount_point = before_fields.get(4)?;

    let after_fields: Vec<&str> = after_sep.split(' ').collect();
    let fstype = after_fields.first()?;

    Some(MountInfo {
        major_minor: (*major_minor).to_string(),
        root: String::from_utf8_lossy(&unescape_mountinfo_bytes(root)).into_owned(),
        mount_point: unescape_mountinfo_path(mount_point),
        fstype: (*fstype).to_string(),
    })
}

/// A mountinfo field as the bytes the kernel holds: it writes a space, tab,
/// newline or backslash as a three-digit octal escape (`\040`) and every
/// other byte, UTF-8 included, as it is.
#[cfg(any(target_os = "linux", test))]
fn unescape_mountinfo_bytes(field: &str) -> Vec<u8> {
    let bytes = field.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;

    while index < bytes.len() {
        let escaped = match bytes.get(index..index + 4) {
            Some(&[b'\\', a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7']) => {
                Some(((a - b'0') << 6) | ((b - b'0') << 3) | (c - b'0'))
            }
            _ => None,
        };
        if let Some(value) = escaped {
            output.push(value);
            index += 4;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }

    output
}

/// A mountinfo path field as a path, built from its bytes so a non-ASCII
/// mount point matches the path it names.
#[cfg(any(target_os = "linux", test))]
fn unescape_mountinfo_path(field: &str) -> std::path::PathBuf {
    let bytes = unescape_mountinfo_bytes(field);
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        std::path::PathBuf::from(std::ffi::OsString::from_vec(bytes))
    }
    #[cfg(not(unix))]
    {
        std::path::PathBuf::from(String::from_utf8_lossy(&bytes).into_owned())
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, PartialEq, Eq)]
struct BlockDevice {
    name: String,
    model: Option<String>,
    vendor: Option<String>,
    rotational: Option<bool>,
}

#[cfg(target_os = "linux")]
fn collect_block_devices(
    dev_block_path: &Path,
    visited: &mut std::collections::HashSet<std::path::PathBuf>,
) -> Vec<BlockDevice> {
    let canonical_path = dev_block_path
        .canonicalize()
        .unwrap_or_else(|_| dev_block_path.to_path_buf());
    if !visited.insert(canonical_path.clone()) {
        return Vec::new();
    }

    let mut devices = block_device_name_from_sys_path(&canonical_path)
        .map(|name| vec![read_block_device(&name)])
        .unwrap_or_default();

    if let Ok(entries) = std::fs::read_dir(dev_block_path.join("slaves")) {
        for entry in entries.filter_map(Result::ok) {
            devices.extend(collect_block_devices(&entry.path(), visited));
        }
    }

    devices
}

#[cfg(target_os = "linux")]
fn block_device_name_from_sys_path(path: &Path) -> Option<String> {
    let mut block_component_seen = false;
    for component in path.components() {
        let component = component.as_os_str().to_string_lossy();
        if block_component_seen {
            return Some(component.into_owned());
        }
        if component == "block" {
            block_component_seen = true;
        }
    }

    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

#[cfg(target_os = "linux")]
fn read_block_device(name: &str) -> BlockDevice {
    let sys_block_path = std::path::PathBuf::from("/sys/block").join(name);
    BlockDevice {
        name: name.to_ascii_lowercase(),
        model: read_trimmed_lowercase(&sys_block_path.join("device/model")),
        vendor: read_trimmed_lowercase(&sys_block_path.join("device/vendor")),
        rotational: read_trimmed_lowercase(&sys_block_path.join("queue/rotational")).and_then(
            |rotational| match rotational.as_str() {
                "0" => Some(false),
                "1" => Some(true),
                _ => None,
            },
        ),
    }
}

#[cfg(target_os = "linux")]
fn read_trimmed_lowercase(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|contents| contents.trim().to_ascii_lowercase())
        .filter(|contents| !contents.is_empty())
}

#[cfg(target_os = "linux")]
fn classify_block_devices(devices: &[BlockDevice]) -> ResolvedAccelerationStorage {
    let mut non_rotational_storage_found = false;

    for device in devices {
        let description = format!(
            "{} {} {}",
            device.name,
            device.model.as_deref().unwrap_or_default(),
            device.vendor.as_deref().unwrap_or_default()
        );

        if description.contains("amazon elastic block store")
            || description.contains("amazon ebs")
            || description.contains("elastic block store")
        {
            return ResolvedAccelerationStorage::Ebs;
        }

        // Azure Managed Disks (Premium SSD, Standard SSD, Standard HDD, Ultra
        // Disk) attach to Linux VMs as Hyper-V virtual SCSI disks reporting
        // vendor "Msft" and model "Virtual Disk". Treat them like EBS for
        // pool sizing because they share the same network-attached latency
        // characteristics.
        if (description.contains("msft") && description.contains("virtual disk"))
            || description.contains("microsoft virtual disk")
            || description.contains("azure managed disk")
        {
            return ResolvedAccelerationStorage::Ebs;
        }

        if description.contains("amazon ec2 nvme instance storage") {
            return ResolvedAccelerationStorage::LocalSsd;
        }

        if device.name.starts_with("nvme") || device.rotational == Some(false) {
            non_rotational_storage_found = true;
        }
    }

    if non_rotational_storage_found {
        ResolvedAccelerationStorage::LocalSsd
    } else {
        ResolvedAccelerationStorage::Unknown
    }
}

// ---------------------------------------------------------------------------
// Active calibration probe
// ---------------------------------------------------------------------------
//
// Device-identity classification ([`classify_block_devices`]) answers "is this
// EBS?" but not "how fast is this EBS?" — every EBS volume type (gp2/gp3/io2/st1)
// reports the same `Amazon Elastic Block Store` model string yet differs by ~1000×
// in random-I/O behavior. A one-shot micro-benchmark at registration measures the
// medium directly, so the tuner's slow-tier bias scales continuously with real
// throughput instead of a 4-value enum. Cloud-agnostic: it works on GCP PD, Azure
// disks, and on-prem SAN, and it is the only storage signal available to a
// `cdc_durability: memory` table that never spills (and so never produces the
// per-batch `io_latency` EWMA the closed loop otherwise keys off).

/// Measured write performance of a storage medium, from the one-shot calibration
/// probe. `write_mbps` is `None` when the probe was skipped (remote/object-store or
/// a non-existent path) or failed — the caller then falls back to class-based
/// behavior, so the probe is strictly additive and fail-open.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct StoragePerf {
    /// Sequential write throughput in MiB/s (bulk write + final fsync), or `None`.
    pub write_mbps: Option<f64>,
}

/// Bytes written by the throughput probe. Small enough to keep startup cheap (one
/// probe per distinct volume, memoized), large enough to amortize per-write syscall
/// overhead into a stable MiB/s estimate.
const PROBE_FILE_BYTES: usize = 8 * 1024 * 1024;
/// `PROBE_FILE_BYTES` expressed in MiB as an exact `f64` (avoids a lossy
/// usize→f64 cast of the byte count in the throughput division).
const PROBE_FILE_MIB: f64 = 8.0;
const PROBE_CHUNK_BYTES: usize = 256 * 1024;

/// Process-global memo so N tables sharing a volume probe it once. Keyed by the
/// canonicalized directory; a poisoned lock recovers in-place (the probe is
/// best-effort, never load-bearing).
static PROBE_CACHE: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<
            std::path::PathBuf,
            std::sync::Arc<tokio::sync::OnceCell<StoragePerf>>,
        >,
    >,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// The directory the calibration probe writes to for `path`: `path` itself when it
/// is a directory, else its parent directory; `None` when neither is a directory.
/// Shared by [`probe_storage_perf_async`] (which canonicalizes it for the
/// per-volume cache key) and [`probe_storage_perf_blocking`], so the memo key
/// matches the directory actually probed — two files on one volume dedupe to a
/// single probe.
fn probe_dir(path: &Path) -> Option<std::path::PathBuf> {
    if path.is_dir() {
        Some(path.to_path_buf())
    } else {
        path.parent().filter(|p| p.is_dir()).map(Path::to_path_buf)
    }
}

/// Blocking calibration: write `PROBE_FILE_BYTES` to a temp file under `dir`,
/// fsync, and measure sequential write throughput. Best-effort: any I/O error
/// short-circuits to `StoragePerf::default()` and the temp file is always removed.
/// Probes the parent directory when handed a file path.
fn probe_storage_perf_blocking(path: &std::path::Path) -> StoragePerf {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    // Process-unique sequence for the temp-file name (declared before statements).
    static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);

    let Some(dir) = probe_dir(path) else {
        return StoragePerf::default();
    };
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe_path = dir.join(format!(
        ".spice_storage_probe_{}_{seq}.tmp",
        std::process::id()
    ));

    let perf = (|| -> Option<StoragePerf> {
        // `create_new` (O_EXCL): never truncate/clobber a pre-existing or
        // attacker-planted file at the (pid+seq) probe path — if it somehow exists,
        // the probe just fails open.
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&probe_path)
            .ok()?;
        // A non-zero pattern so a filesystem can't satisfy the write as a sparse
        // hole (which would measure nothing).
        let chunk = vec![0xA5u8; PROBE_CHUNK_BYTES];
        let start = std::time::Instant::now();
        let mut written = 0usize;
        while written < PROBE_FILE_BYTES {
            file.write_all(&chunk).ok()?;
            written = written.saturating_add(chunk.len());
        }
        file.sync_all().ok()?;
        let elapsed = start.elapsed().as_secs_f64();
        let write_mbps = (elapsed > 0.0).then(|| PROBE_FILE_MIB / elapsed);
        Some(StoragePerf { write_mbps })
    })();

    let _ = std::fs::remove_file(&probe_path);
    perf.unwrap_or_default()
}

/// Available and total bytes on the filesystem backing `path`, or `None` when
/// empty or undetectable. Best-effort, for a low-disk startup warning: a full data
/// or spill volume turns a memory-pressure spill into a crash.
///
/// One `statvfs` of `path`, or of its nearest existing ancestor when `path` is not
/// created yet (a relative path ends at the working directory). Only a missing
/// path moves up: any other error (permissions, a stale mount) returns `None`
/// rather than the free space of a parent that may be a different filesystem.
/// Enumerating mounts instead (`sysinfo::Disks`) makes macOS initialise the main
/// `CFBundle`, which reads every entry in the executable's directory: about 20 s per
/// process for a test binary in a crowded `target/*/deps` (#17181).
#[must_use]
pub fn disk_space_bytes(path: &str) -> Option<(u64, u64)> {
    if path.is_empty() {
        return None;
    }
    for dir in Path::new(path).ancestors() {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        match fs4::statvfs(dir) {
            Ok(stats) => return Some((stats.available_space(), stats.total_space())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    None
}

/// Resolve measured storage performance for `path`, off the async runtime (the
/// probe does blocking file I/O). Memoized per volume so repeated table
/// registrations on the same mount probe once. Empty/remote paths and probe
/// failures return `StoragePerf::default()` (all `None`).
pub async fn probe_storage_perf_async(path: &str) -> StoragePerf {
    if path.is_empty() {
        return StoragePerf::default();
    }
    // Resolve + canonicalize the probed directory (the parent when handed a file
    // path) OFF the runtime — `is_dir`/`canonicalize` are blocking syscalls. The
    // result is the per-volume memo key, so different files on one volume dedupe to
    // a single probe.
    let path_owned = path.to_string();
    let Some(key) = tokio::task::spawn_blocking(move || {
        probe_dir(Path::new(&path_owned)).map(|dir| dir.canonicalize().unwrap_or(dir))
    })
    .await
    .ok()
    .flatten() else {
        return StoragePerf::default();
    };
    // Per-key shared cell: concurrent registrations on the same volume COALESCE on a
    // single probe via `get_or_init` instead of each firing an 8 MiB write + fsync.
    let cell = {
        let mut cache = PROBE_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::sync::Arc::clone(cache.entry(key.clone()).or_default())
    };
    *cell
        .get_or_init(|| {
            let probe_target = key.clone();
            async move {
                tokio::task::spawn_blocking(move || probe_storage_perf_blocking(&probe_target))
                    .await
                    .unwrap_or_default()
            }
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_cache_refuses_memory_and_remote_filesystems() {
        let refusal = |fstype: &str| disk_cache_refusal_of_fstype(fstype);
        for fstype in ["tmpfs", "ramfs"] {
            assert_eq!(
                refusal(fstype),
                Some(DiskCacheVolumeRefusal::InMemory {
                    fstype: fstype.to_string()
                }),
                "{fstype}"
            );
        }
        for fstype in [
            "nfs",
            "nfs4",
            "cifs",
            "smbfs",
            "smb3",
            "ceph",
            "lustre",
            "9p",
            "virtiofs",
            "fuse",
            "fuse.s3fs",
            "fuse.gcsfuse",
            "fuse.mountpoint-s3",
            "fuse.glusterfs",
        ] {
            assert_eq!(
                refusal(fstype),
                Some(DiskCacheVolumeRefusal::Remote {
                    fstype: fstype.to_string()
                }),
                "{fstype}"
            );
        }
        for fstype in ["ext4", "xfs", "btrfs", "zfs", "overlay", "fuseblk", "apfs"] {
            assert_eq!(refusal(fstype), None, "{fstype}");
        }
    }

    /// A probe failure names what could not be read and the path it was for.
    #[test]
    fn volume_probe_errors_name_the_file_and_the_path() {
        let path = std::path::PathBuf::from("/srv/.spice/data/cache/objects");
        assert_eq!(
            DiskCacheVolumeError::ReadMountinfo {
                path: path.clone(),
                source: std::io::Error::other("Permission denied (os error 13)"),
            }
            .to_string(),
            "failed to read '/proc/self/mountinfo' to find the filesystem type of '/srv/.spice/data/cache/objects': Permission denied (os error 13)"
        );
        assert_eq!(
            DiskCacheVolumeError::NoMount { path }.to_string(),
            "no mount in '/proc/self/mountinfo' contains '/srv/.spice/data/cache/objects', so its filesystem type is unknown"
        );
    }

    #[test]
    fn disk_space_of_a_path_not_created_yet_is_its_nearest_existing_ancestors() {
        let existing = std::env::temp_dir();
        let missing = existing.join("spice-disk-space-test-missing/a/b");
        assert!(!missing.exists(), "{} must not exist", missing.display());
        let (_, expected_total) = disk_space_bytes(existing.to_str().expect("temp dir is UTF-8"))
            .expect("temp dir has stats");
        let (available, total) = disk_space_bytes(missing.to_str().expect("UTF-8"))
            .expect("an uncreated path resolves to its existing ancestor's filesystem");
        assert_eq!(total, expected_total);
        assert!(available <= total);
    }

    #[test]
    fn disk_space_of_a_relative_path_not_created_yet_is_the_working_directorys() {
        let missing = "spice-disk-space-test-missing-relative/a";
        assert!(!Path::new(missing).exists(), "{missing} must not exist");
        let (_, expected_total) = disk_space_bytes(".").expect("working directory has stats");
        let (_, total) = disk_space_bytes(missing)
            .expect("an uncreated relative path resolves to the working directory's filesystem");
        assert_eq!(total, expected_total);
    }

    #[cfg(unix)]
    #[test]
    fn disk_space_is_none_when_the_path_cannot_be_read() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!(
            "spice-disk-space-test-locked-{}",
            std::process::id()
        ));
        let locked = root.join("locked");
        std::fs::create_dir_all(locked.join("data")).expect("create test dirs");
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000))
            .expect("lock test dir");
        let inner = locked.join("data");
        let result = disk_space_bytes(inner.to_str().expect("UTF-8"));
        let denied = std::fs::metadata(&inner).is_err();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755))
            .expect("unlock test dir");
        std::fs::remove_dir_all(&root).expect("remove test dirs");
        // Running as root bypasses the permission check, so there is nothing to test.
        if denied {
            assert_eq!(
                result, None,
                "a permission error must not fall back to a parent's filesystem"
            );
        }
    }

    #[test]
    fn unescapes_mountinfo_paths() {
        assert_eq!(
            unescape_mountinfo_path("/mnt/local\\040ssd"),
            Path::new("/mnt/local ssd")
        );
        // Not a three-digit octal escape of a byte: kept as it is.
        assert_eq!(
            unescape_mountinfo_path("/mnt/a\\999\\400\\04"),
            Path::new("/mnt/a\\999\\400\\04")
        );
    }

    /// mountinfo escapes a space as `\040` but writes other bytes as they
    /// are, so a UTF-8 mount point arrives as its raw bytes.
    #[test]
    fn finds_a_mount_point_with_utf8_characters_and_an_escaped_space() {
        let mountinfo = "1 0 8:1 / / rw - ext4 /dev/sda1 rw\n2 1 259:0 / /mnt/caf\u{e9}\\040\u{30c7}\u{30a3}\u{30b9}\u{30af} rw - ext4 /dev/nvme0n1 rw";
        let mount = find_longest_matching_mount(
            Path::new("/mnt/caf\u{e9} \u{30c7}\u{30a3}\u{30b9}\u{30af}/table.db"),
            mountinfo,
        )
        .expect("mount should resolve");
        assert_eq!(
            mount.mount_point,
            Path::new("/mnt/caf\u{e9} \u{30c7}\u{30a3}\u{30b9}\u{30af}")
        );
        assert_eq!(mount.major_minor, "259:0");
    }

    #[test]
    fn finds_longest_matching_mount() {
        let mountinfo = "1 0 8:1 / / rw - ext4 /dev/sda1 rw\n2 1 259:0 / /mnt/local\\040ssd rw - ext4 /dev/nvme0n1 rw";
        let mount = find_longest_matching_mount(Path::new("/mnt/local ssd/table.db"), mountinfo)
            .expect("mount should resolve");
        assert_eq!(mount.major_minor, "259:0");
        assert_eq!(mount.fstype, "ext4");
    }

    #[test]
    fn detects_tmpfs_fstype() {
        let mountinfo =
            "1 0 8:1 / / rw - ext4 /dev/sda1 rw\n2 1 0:42 / /mnt/ram rw - tmpfs tmpfs rw,size=8G";
        let mount = find_longest_matching_mount(Path::new("/mnt/ram/cache.db"), mountinfo)
            .expect("mount should resolve");
        assert_eq!(mount.fstype, "tmpfs");
        assert!(is_in_memory_fstype(&mount.fstype));
    }

    #[test]
    fn classifies_network_filesystems_as_network_tier() {
        // An NFS mount parses with an `nfs4` fstype (no block device), and is the
        // networked tier — not in-memory.
        let mountinfo = "1 0 8:1 / / rw - ext4 /dev/sda1 rw\n2 1 0:52 / /mnt/nas rw - nfs4 192.168.3.148:/export rw";
        let mount = find_longest_matching_mount(Path::new("/mnt/nas/table.db"), mountinfo)
            .expect("mount should resolve");
        assert_eq!(mount.fstype, "nfs4");
        assert!(is_network_fstype(&mount.fstype));
        assert!(!is_in_memory_fstype(&mount.fstype));
        // NFS and SMB variants are network; local filesystems are not.
        for fstype in ["nfs", "nfs4", "cifs", "smbfs", "smb3"] {
            assert!(is_network_fstype(fstype), "{fstype} should be network");
        }
        for fstype in ["ext4", "xfs", "btrfs", "apfs", "tmpfs"] {
            assert!(!is_network_fstype(fstype), "{fstype} should not be network");
        }
    }

    /// The volume of `path` in a captured `/proc/self/mountinfo`.
    fn volume_in(mountinfo: &str, path: &str) -> DiskCacheVolume {
        let mount = find_longest_matching_mount(Path::new(path), mountinfo)
            .unwrap_or_else(|| panic!("no mount contains {path}"));
        disk_cache_volume_of_mount(&mount)
    }

    fn mounted_at(mount: DiskCacheMount) -> DiskCacheVolume {
        DiskCacheVolume {
            refusal: None,
            mount: Some(mount),
        }
    }

    /// In a Docker container (`docker run -v <named volume>:/data alpine cat
    /// /proc/self/mountinfo`), the root is `overlay` and a named volume is a
    /// mount of its own.
    #[test]
    fn classifies_mounts_in_a_docker_container() {
        let mountinfo = include_str!("../tests/fixtures/mountinfo/docker-named-volume.txt");
        let overlay = mounted_at(DiskCacheMount::Root {
            fstype: "overlay".to_string(),
        });
        for path in ["/", "/srv/.spice/data/cache/objects", "/app"] {
            assert_eq!(volume_in(mountinfo, path), overlay, "{path}");
        }
        for path in ["/data", "/data/cache/objects"] {
            assert_eq!(
                volume_in(mountinfo, path),
                mounted_at(DiskCacheMount::Mounted),
                "{path}"
            );
        }
    }

    /// In a Kubernetes pod (kind, with an `emptyDir` at `/scratch`, a
    /// memory `emptyDir` at `/memscratch` and a persistent volume claim at
    /// `/cache`), each kind of volume is told apart.
    #[test]
    fn classifies_mounts_in_a_kubernetes_pod() {
        let mountinfo = include_str!("../tests/fixtures/mountinfo/kubernetes-pod.txt");
        assert_eq!(
            volume_in(mountinfo, "/app/.spice/data/cache/objects"),
            mounted_at(DiskCacheMount::Root {
                fstype: "overlay".to_string()
            })
        );
        assert_eq!(
            volume_in(mountinfo, "/scratch/cache"),
            mounted_at(DiskCacheMount::EmptyDir)
        );
        assert_eq!(
            volume_in(mountinfo, "/cache/objects"),
            mounted_at(DiskCacheMount::Mounted)
        );
        assert_eq!(
            volume_in(mountinfo, "/memscratch/cache"),
            DiskCacheVolume {
                refusal: Some(DiskCacheVolumeRefusal::InMemory {
                    fstype: "tmpfs".to_string()
                }),
                mount: Some(DiskCacheMount::Mounted),
            }
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn classifies_amazon_ebs_before_nvme() {
        let devices = vec![BlockDevice {
            name: "nvme1n1".to_string(),
            model: Some("amazon elastic block store".to_string()),
            vendor: Some("amazon ec2".to_string()),
            rotational: Some(false),
        }];

        assert_eq!(
            classify_block_devices(&devices),
            ResolvedAccelerationStorage::Ebs
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn classifies_instance_store_as_local_ssd() {
        let devices = vec![BlockDevice {
            name: "nvme0n1".to_string(),
            model: Some("amazon ec2 nvme instance storage".to_string()),
            vendor: Some("amazon ec2".to_string()),
            rotational: Some(false),
        }];

        assert_eq!(
            classify_block_devices(&devices),
            ResolvedAccelerationStorage::LocalSsd
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn classifies_azure_managed_disk_as_ebs() {
        let devices = vec![BlockDevice {
            name: "sda".to_string(),
            model: Some("virtual disk".to_string()),
            vendor: Some("msft".to_string()),
            rotational: Some(false),
        }];

        assert_eq!(
            classify_block_devices(&devices),
            ResolvedAccelerationStorage::Ebs
        );
    }

    #[test]
    fn honors_configured_storage_override() {
        assert_eq!(
            resolve_acceleration_storage(StorageProfile::Ebs, Path::new("/does/not/matter")),
            ResolvedAccelerationStorage::Ebs
        );
        assert_eq!(
            resolve_acceleration_storage(StorageProfile::LocalSsd, Path::new("/does/not/matter")),
            ResolvedAccelerationStorage::LocalSsd
        );
        assert_eq!(
            resolve_acceleration_storage(StorageProfile::Tmpfs, Path::new("/does/not/matter")),
            ResolvedAccelerationStorage::Tmpfs
        );
    }

    #[test]
    fn calibration_probe_measures_a_real_dir() {
        let dir = std::env::temp_dir();
        let perf = probe_storage_perf_blocking(&dir);
        // A writable temp dir yields a positive throughput; the probe never leaves
        // its temp file behind.
        assert!(
            perf.write_mbps.is_some_and(|m| m > 0.0),
            "expected a positive throughput, got {perf:?}"
        );
    }

    #[test]
    fn calibration_probe_fails_open_on_missing_path() {
        let perf = probe_storage_perf_blocking(Path::new("/nonexistent/spice/probe/dir"));
        assert_eq!(perf, StoragePerf::default());
        assert!(perf.write_mbps.is_none());
    }
}
