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

//! The process-wide node disk cache for Cayenne data in an `s3://`
//! `runtime.state.location`: deciding on it from `runtime.params` while the
//! runtime is built, and opening it when the first object-native catalog needs
//! it. Its log lines keep the `runtime::builder` target spiced enables by default.

use std::collections::HashMap;
use std::sync::Arc;

use cayenne::{CAYENNE_DOCS_URL as CAYENNE_DOCS, CAYENNE_VNEXT_PARAM};
use data_accelerator_api::storage::DiskCacheMount;
use runtime_component::ClusterRole;

/// The node disk cache's budget in MiB for Cayenne data in an `s3://`
/// `runtime.state.location`, read only when the cache is enabled; `0` turns it
/// off. Unset, it is most of the volume
/// when `cayenne_disk_cache_path` is set, otherwise half the volume, or in a
/// container an eighth of memory clamped to 2–16 GiB; in a container on the
/// node's disk, a path gets the memory share and no path leaves it off
/// ([`budget_for_mount`]).
const CAYENNE_DISK_CACHE_MB_PARAM: &str = "cayenne_disk_cache_mb";
/// The directory the node disk cache keeps its files in, read only when the
/// cache is enabled; unset, it is
/// `<data dir>/cache/objects`. A relative path is against the working directory.
const CAYENNE_DISK_CACHE_PATH_PARAM: &str = "cayenne_disk_cache_path";
/// Turns the node disk cache on: `enabled`, or `disabled` (the default). Not
/// enabled, the cache does not exist and its other settings are not read.
const CAYENNE_VNEXT_DISK_CACHE_PARAM: &str = "cayenne_vnext_disk_cache";

/// Decides on the node disk cache from the runtime's settings and this
/// process's data directory, working directory, memory and container signals,
/// and registers that decision with Cayenne.
pub(crate) fn install(
    params: &HashMap<String, String>,
    state: Option<&spicepod::component::runtime::RuntimeState>,
    cluster_role: Option<&ClusterRole>,
) {
    register_disk_cache_decision(disk_cache_decision(
        params,
        state,
        cluster_role,
        std::path::Path::new(&data_accelerator_api::spice_data_base_path()),
        &std::env::current_dir().unwrap_or_default(),
        runtime_resources::get_total_memory(),
        container_signal(),
    ));
}

/// `total_memory / fraction`, clamped to [`floor_mib`, `ceil_mib`] MiB. Derived
/// in whole MiB: `get_total_memory()` is not page-aligned on every host, so
/// dividing the byte count would give a budget whose value depends on the
/// machine.
fn memory_share_bytes(total_memory: u64, fraction: u64, floor_mib: u64, ceil_mib: u64) -> u64 {
    const MIB: u64 = 1024 * 1024;
    (total_memory / fraction / MIB)
        .clamp(floor_mib, ceil_mib)
        .saturating_mul(MIB)
}

/// The node disk cache's budget in a container when neither disk cache
/// setting is given: an eighth of `total_memory`, clamped to [2 GiB, 16 GiB].
fn disk_cache_default_budget_bytes(total_memory: u64) -> u64 {
    memory_share_bytes(total_memory, 8, 2 * 1024, 16 * 1024)
}

/// What says this process runs in a container, where the volume it sees can
/// be larger than its storage limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerSignal {
    /// Nothing: a process on a host.
    Absent,
    /// Only a cgroup memory limit, which a container runtime sets but so do
    /// systemd `MemoryMax=` and a capped slice on a host.
    MemoryLimit,
    /// A cgroup memory limit and a root filesystem a container runtime builds
    /// (an image root): a container whose runtime left no mark we know.
    MemoryLimitOnImageRoot,
    /// A container runtime's own mark: the Kubernetes service env var or a
    /// file the runtime leaves.
    Runtime,
}

impl ContainerSignal {
    /// True for any signal: sizes are then taken from memory, not the volume.
    fn in_container(self) -> bool {
        self != Self::Absent
    }

    /// True when the free-space reserve has no maximum: a container runtime's
    /// mark, or a memory limit on an image root, says the volume may be a node
    /// disk shared with other pods. A memory limit on any other root keeps the
    /// host's reserve. The budget and the cache both take their reserve from
    /// this.
    fn uncapped_reserve(self) -> bool {
        matches!(self, Self::Runtime | Self::MemoryLimitOnImageRoot)
    }
}

/// What says this process runs in a container (Kubernetes, Docker, Podman, or
/// any cgroup with a memory limit).
fn container_signal() -> ContainerSignal {
    let kubernetes_env = std::env::var_os("KUBERNETES_SERVICE_HOST").is_some();
    let cgroup_memory_limit = telemetry::hardware::cgroup_memory_limit().is_some();
    // The root's filesystem only matters under a memory limit with no mark.
    let root_fstype = if cgroup_memory_limit && !kubernetes_env {
        match data_accelerator_api::storage::disk_cache_volume(std::path::Path::new("/")) {
            Ok(volume) => match volume.mount {
                Some(DiskCacheMount::Root { fstype }) => Some(fstype),
                _ => None,
            },
            Err(_) => None,
        }
    } else {
        None
    };
    container_signal_from(
        kubernetes_env,
        std::path::Path::exists,
        cgroup_memory_limit,
        root_fstype.as_deref(),
    )
}

/// [`container_signal`] from its signals: the Kubernetes service env var, a file
/// the container runtime leaves (`exists`), or a cgroup memory limit
/// with the root filesystem's type (`root_fstype`, `None` when unread): a limit
/// on an image root is [`ContainerSignal::MemoryLimitOnImageRoot`].
fn container_signal_from(
    kubernetes_env: bool,
    exists: impl Fn(&std::path::Path) -> bool,
    cgroup_memory_limit: bool,
    root_fstype: Option<&str>,
) -> ContainerSignal {
    if kubernetes_env
        || exists(std::path::Path::new("/.dockerenv"))
        || exists(std::path::Path::new("/run/.containerenv"))
    {
        ContainerSignal::Runtime
    } else if cgroup_memory_limit && root_fstype.is_some_and(is_container_image_fstype) {
        ContainerSignal::MemoryLimitOnImageRoot
    } else if cgroup_memory_limit {
        ContainerSignal::MemoryLimit
    } else {
        ContainerSignal::Absent
    }
}

/// A filesystem a container runtime builds a container's root from (as
/// `/proc/self/mountinfo` names it): `overlay`, `aufs`, or `fuse-overlayfs`,
/// which FUSE reports as `fuse.fuse-overlayfs`.
fn is_container_image_fstype(fstype: &str) -> bool {
    matches!(fstype, "overlay" | "aufs" | "fuse.fuse-overlayfs")
}

/// How the disk cache's budget is chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCacheBudget {
    /// `runtime.params.cayenne_disk_cache_mb`, in bytes.
    Configured(u64),
    /// `runtime.params.cayenne_disk_cache_path` without a size: the whole
    /// volume less the free-space floor. In a container, only on a volume of
    /// its own ([`budget_for_mount`]).
    MostOfVolume,
    /// Neither setting, not in a container: half the volume.
    HalfOfVolume,
    /// Neither setting, in a container: an eighth of memory, in bytes. Only on
    /// a volume of its own ([`budget_for_mount`]).
    EighthOfMemory(u64),
}

/// Where the budget the cache opened with came from, for its log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCacheBasis {
    Configured,
    MostOfVolume,
    HalfOfVolume,
    /// In a container: a runtime's mark, or a memory limit on an image root.
    EighthOfMemory,
    /// Under a cgroup memory limit with no other sign of a container, which
    /// may be a host's `systemd` limit.
    EighthOfMemoryUnderMemoryLimit,
    /// The volume's size could not be read, so the memory share applies.
    EighthOfMemoryVolumeUnknown,
}

impl DiskCacheBasis {
    /// The basis as the held-below line names it in parentheses.
    fn describe(self) -> String {
        match self {
            Self::Configured => format!("set by `runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}`"),
            Self::MostOfVolume => "most of its volume".to_string(),
            Self::HalfOfVolume => "half of its volume".to_string(),
            Self::EighthOfMemory
            | Self::EighthOfMemoryUnderMemoryLimit
            | Self::EighthOfMemoryVolumeUnknown => "an eighth of memory".to_string(),
        }
    }

    /// What follows "up to <size>, " in the line for a cache that is on.
    fn on_line_tail(self) -> String {
        let mb = CAYENNE_DISK_CACHE_MB_PARAM;
        match self {
            Self::Configured => format!("set by `runtime.params.{mb}`."),
            Self::MostOfVolume => {
                format!("most of its volume. Set `runtime.params.{mb}` to limit it.")
            }
            Self::HalfOfVolume => format!(
                "half of its volume. Set `runtime.params.{mb}` to change the size, or `{CAYENNE_DISK_CACHE_PATH_PARAM}` to use another disk."
            ),
            Self::EighthOfMemory => format!(
                "an eighth of memory, because in a container the volume Spice sees can be larger than its storage limit. Set `runtime.params.{mb}` to change it."
            ),
            Self::EighthOfMemoryUnderMemoryLimit => format!(
                "an eighth of memory, because Spice runs under a memory limit, as in a container, where the volume it sees can be larger than its storage limit. Set `runtime.params.{mb}` to change it."
            ),
            Self::EighthOfMemoryVolumeUnknown => format!(
                "an eighth of memory, because the size of its volume could not be read. Set `runtime.params.{mb}` to change it."
            ),
        }
    }
}

/// The budget in bytes and its basis, for a volume of `volume_total` bytes
/// (`None` when it could not be read). At least 1 MiB, so a volume with no
/// room above its floor opens a cache that reports no room.
fn disk_cache_budget_bytes(
    budget: DiskCacheBudget,
    volume_total: Option<u64>,
    container: ContainerSignal,
    total_memory: u64,
) -> (u64, DiskCacheBasis) {
    const MIB: u64 = 1 << 20;
    let memory = || {
        (
            disk_cache_default_budget_bytes(total_memory),
            DiskCacheBasis::EighthOfMemoryVolumeUnknown,
        )
    };
    let (bytes, basis) = match (budget, volume_total) {
        (DiskCacheBudget::Configured(bytes), _) => (bytes, DiskCacheBasis::Configured),
        (DiskCacheBudget::EighthOfMemory(bytes), _)
            if container == ContainerSignal::MemoryLimit =>
        {
            (bytes, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit)
        }
        (DiskCacheBudget::EighthOfMemory(bytes), _) => (bytes, DiskCacheBasis::EighthOfMemory),
        (DiskCacheBudget::MostOfVolume, Some(total)) => (
            total.saturating_sub(object_store_cache::volume_floor_bytes(
                total,
                container.uncapped_reserve(),
            )),
            DiskCacheBasis::MostOfVolume,
        ),
        (DiskCacheBudget::HalfOfVolume, Some(total)) => (total / 2, DiskCacheBasis::HalfOfVolume),
        (DiskCacheBudget::MostOfVolume | DiskCacheBudget::HalfOfVolume, None) => memory(),
    };
    (bytes.max(MIB), basis)
}

/// The budget once the cache directory's mount is known, or, when the cache
/// stays off, the volume as its INFO line names it. In a container, the
/// container's root filesystem and a Kubernetes `emptyDir` report the node's
/// disk, not the container's storage limit, so the default stays off there
/// and a path without a size gets the memory share rather than most of the
/// node's disk. The mount at `/` is the container's root only when it is an
/// image filesystem or a container runtime left its mark: under a memory
/// limit alone it is a host's or VM's own disk. A mount that is unknown (not
/// Linux) or of its own keeps the budget.
fn budget_for_mount(
    budget: DiskCacheBudget,
    container: ContainerSignal,
    mount: Option<&DiskCacheMount>,
    total_memory: u64,
) -> Result<DiskCacheBudget, String> {
    let volume = match mount {
        _ if !container.in_container() => return Ok(budget),
        Some(DiskCacheMount::Root { fstype })
            if container == ContainerSignal::Runtime || is_container_image_fstype(fstype) =>
        {
            format!("on the container's root filesystem ({fstype})")
        }
        None | Some(DiskCacheMount::Mounted | DiskCacheMount::Root { .. }) => return Ok(budget),
        Some(DiskCacheMount::EmptyDir) => "on a Kubernetes emptyDir volume".to_string(),
    };
    match budget {
        DiskCacheBudget::Configured(_) => Ok(budget),
        DiskCacheBudget::MostOfVolume => Ok(DiskCacheBudget::EighthOfMemory(
            disk_cache_default_budget_bytes(total_memory),
        )),
        DiskCacheBudget::EighthOfMemory(_) | DiskCacheBudget::HalfOfVolume => Err(volume),
    }
}

/// What this process does about the node disk cache.
#[derive(Debug, PartialEq, Eq)]
enum DiskCacheDecision {
    /// No cache, and nothing to report: the switch not enabled, `0`, or a
    /// local location with neither size nor path set.
    Off,
    /// The switch is enabled or invalid, but the cache cannot be on: the
    /// WARN line.
    Refused(String),
    /// The cache is off, reported at INFO when the first object-native catalog
    /// is created.
    DeferredInfo(String),
    /// Open a cache sized by `budget` in `dir` for the Cayenne data in
    /// `location`; `dir` is `runtime.params.cayenne_disk_cache_path` when
    /// `dir_configured`.
    Open {
        location: String,
        dir: std::path::PathBuf,
        dir_configured: bool,
        budget: DiskCacheBudget,
        container: ContainerSignal,
        total_memory: u64,
    },
}

/// The disk cache settings the user gave, as the subject of a refusal ("... is
/// set") and as the fix that undoes them ("remove ..."). With neither size nor
/// path, the switch that turned the cache on is the setting given.
fn disk_cache_settings_given(mb: bool, path: bool) -> (String, String) {
    let (subject, remove) = match (mb, path) {
        (false, false) => (
            format!("`runtime.params.{CAYENNE_VNEXT_DISK_CACHE_PARAM}` is enabled"),
            format!("remove or disable `{CAYENNE_VNEXT_DISK_CACHE_PARAM}`"),
        ),
        (true, false) => (
            format!("`runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` is set"),
            format!("remove `{CAYENNE_DISK_CACHE_MB_PARAM}`"),
        ),
        (false, true) => (
            format!("`runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` is set"),
            format!("remove `{CAYENNE_DISK_CACHE_PATH_PARAM}`"),
        ),
        (true, true) => (
            format!(
                "`runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` and `{CAYENNE_DISK_CACHE_PATH_PARAM}` are set"
            ),
            format!("remove `{CAYENNE_DISK_CACHE_MB_PARAM}` and `{CAYENNE_DISK_CACHE_PATH_PARAM}`"),
        ),
    };
    (subject, remove)
}

/// The node disk cache holds Cayenne data files read from an `s3://`
/// `runtime.state.location`, which is where `cayenne_vnext: enabled` keeps
/// them outside a cluster. It is opened when the first object-native catalog
/// gives it something to serve, sized by [`DiskCacheBudget`] (`0` in
/// `runtime.params.cayenne_disk_cache_mb` turns it off); `dir` is
/// `runtime.params.cayenne_disk_cache_path` (relative to `working_dir`), else
/// under `data_dir`, the Spice data directory. Unless
/// `runtime.params.cayenne_vnext_disk_cache` is `enabled`, there is no cache
/// and nothing is reported.
fn disk_cache_decision(
    params: &HashMap<String, String>,
    state: Option<&spicepod::component::runtime::RuntimeState>,
    cluster_role: Option<&ClusterRole>,
    data_dir: &std::path::Path,
    working_dir: &std::path::Path,
    total_memory: u64,
    container: ContainerSignal,
) -> DiskCacheDecision {
    const MIB: u64 = 1 << 20;
    match params
        .get(CAYENNE_VNEXT_DISK_CACHE_PARAM)
        .map(String::as_str)
    {
        Some("enabled") => {}
        None | Some("disabled") => return DiskCacheDecision::Off,
        Some(other) => return DiskCacheDecision::Refused(disk_cache_invalid_switch_message(other)),
    }
    let configured_dir = match params.get(CAYENNE_DISK_CACHE_PATH_PARAM) {
        None => None,
        Some(raw) if raw.trim().is_empty() => {
            return DiskCacheDecision::Refused(disk_cache_empty_path_message());
        }
        Some(raw) => Some(working_dir.join(raw)),
    };
    let configured_mb = match params.get(CAYENNE_DISK_CACHE_MB_PARAM) {
        None => None,
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(0) if configured_dir.is_some() => {
                return DiskCacheDecision::Refused(disk_cache_path_with_zero_message());
            }
            Ok(0) => return DiskCacheDecision::Off,
            Ok(mb) => Some(mb),
            Err(_) => {
                return DiskCacheDecision::Refused(format!(
                    "The Cayenne disk cache is off: `runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` is '{raw}', not a number of MiB, so every read of Cayenne data goes to the object store. Set it to the most MiB the cache may use, or to 0 to turn the cache off. See: {CAYENNE_DOCS}"
                ));
            }
        },
    };
    // Turned on where it cannot apply, the cache reports why it is off.
    let sized = configured_mb.is_some() || configured_dir.is_some();
    let (subject, remove) =
        disk_cache_settings_given(configured_mb.is_some(), configured_dir.is_some());
    let off = |message: &dyn Fn(&str, &str) -> String| {
        DiskCacheDecision::Refused(format!(
            "The Cayenne disk cache is off: {} See: {CAYENNE_DOCS}",
            message(&subject, &remove)
        ))
    };
    // An invalid value is reported by the accelerator, which refuses it.
    if !matches!(cayenne::vnext_enabled(params), Ok(true)) {
        return off(&|subject, remove| {
            format!(
                "{subject}, but the cache serves only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.{CAYENNE_VNEXT_PARAM}: enabled`, so every read of Cayenne data goes to its local files. Enable `{CAYENNE_VNEXT_PARAM}`, or {remove}."
            )
        });
    }
    if cluster_role.is_some() {
        return off(&|subject, remove| {
            format!(
                "{subject}, but a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the cache to serve. {}.",
                capitalized(remove)
            )
        });
    }
    let Some(location) = state.map(|state| state.location.clone()) else {
        return off(&|subject, remove| {
            format!(
                "{subject}, but `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the cache to serve. Set `runtime.state.location` to an `s3://` location, or {remove}."
            )
        });
    };
    let scheme = url::Url::parse(&location)
        .map(|url| url.scheme().to_string())
        .unwrap_or_default();
    if scheme != "s3" {
        return if sized {
            off(&|subject, remove| {
                format!(
                    "{subject}, but `runtime.state.location` '{location}' is not an `s3://` location, and the cache serves only data in S3. Move `runtime.state.location` to S3, or {remove}."
                )
            })
        } else if scheme == "file" {
            // Data in a local location is read from local disk already.
            DiskCacheDecision::Off
        } else {
            DiskCacheDecision::DeferredInfo(disk_cache_non_s3_message(&location))
        };
    }
    let dir_configured = configured_dir.is_some();
    let budget = match configured_mb {
        Some(mb) => DiskCacheBudget::Configured(mb.saturating_mul(MIB)),
        None if dir_configured => DiskCacheBudget::MostOfVolume,
        None if container.in_container() => {
            DiskCacheBudget::EighthOfMemory(disk_cache_default_budget_bytes(total_memory))
        }
        None => DiskCacheBudget::HalfOfVolume,
    };
    let dir = configured_dir.unwrap_or_else(|| data_dir.join("cache").join("objects"));
    DiskCacheDecision::Open {
        location,
        dir,
        dir_configured,
        budget,
        container,
        total_memory,
    }
}

/// `text` with its first letter in upper case, to start a sentence.
fn capitalized(text: &str) -> String {
    let mut chars = text.chars();
    chars
        .next()
        .map(|first| first.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

/// The WARN for a [`CAYENNE_VNEXT_DISK_CACHE_PARAM`] value other than
/// `enabled` or `disabled`.
fn disk_cache_invalid_switch_message(value: &str) -> String {
    format!(
        "The Cayenne disk cache is off: `runtime.params.{CAYENNE_VNEXT_DISK_CACHE_PARAM}` is '{value}', so every read of Cayenne data goes to the object store. Set it to 'enabled' or 'disabled'. See: {CAYENNE_DOCS}"
    )
}

/// Creates the configured cache directory and its parents if missing.
fn create_disk_cache_dir(dir: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    if std::fs::metadata(dir)?.is_dir() {
        Ok(())
    } else {
        Err(std::io::Error::other("not a directory"))
    }
}

/// What the checks of the cache directory found before the cache opens.
enum DiskCacheVolumeProbe {
    /// The configured directory could not be created.
    Unusable(std::io::Error),
    Checked(DiskCacheVolumeChecked),
}

/// The filesystem-type check's verdict, the mount the directory is on when it
/// could be found, and the volume's total size when the check passed and the
/// size could be read.
struct DiskCacheVolumeChecked {
    refusal: Result<Option<data_accelerator_api::storage::DiskCacheVolumeRefusal>, String>,
    mount: Option<DiskCacheMount>,
    total: Option<u64>,
}

/// Creates `dir` when `create` (the configured directory, created here so a
/// failure names the setting), checks the filesystem type of its volume and,
/// when the cache may live there, reads the volume's total size from `dir`
/// or its nearest existing ancestor (the default directory may not exist
/// yet). Blocking: one call does all three.
fn probe_disk_cache_volume(
    dir: &std::path::Path,
    create: bool,
    volume: &dyn object_store_cache::VolumeSpace,
) -> DiskCacheVolumeProbe {
    if create && let Err(error) = create_disk_cache_dir(dir) {
        return DiskCacheVolumeProbe::Unusable(error);
    }
    let (refusal, mount) = match data_accelerator_api::storage::disk_cache_volume(dir) {
        Ok(volume) => (Ok(volume.refusal), volume.mount),
        Err(error) => (Err(error.to_string()), None),
    };
    let total = if matches!(refusal, Ok(None)) {
        dir.ancestors()
            .find(|p| p.exists())
            .and_then(|p| volume.space(p).ok())
            .map(|space| space.total)
    } else {
        None
    };
    DiskCacheVolumeProbe::Checked(DiskCacheVolumeChecked {
        refusal,
        mount,
        total,
    })
}

/// The WARN line for an empty `runtime.params.cayenne_disk_cache_path`.
fn disk_cache_empty_path_message() -> String {
    format!(
        "The Cayenne disk cache is off: `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` is empty, so every read of Cayenne data goes to the object store. Set it to a directory on a local disk, or remove it to use the data directory. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for `runtime.params.cayenne_disk_cache_path` set while
/// `runtime.params.cayenne_disk_cache_mb` is `0`.
fn disk_cache_path_with_zero_message() -> String {
    format!(
        "The Cayenne disk cache is off: `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` is set, but `runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` is 0, which turns the cache off, so every read of Cayenne data goes to the object store. Set `{CAYENNE_DISK_CACHE_MB_PARAM}` above 0 to use the cache, or remove `{CAYENNE_DISK_CACHE_PATH_PARAM}`. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for a `runtime.params.cayenne_disk_cache_path` that could not
/// be created or is not a directory.
fn disk_cache_unusable_path_message(
    location: &str,
    dir: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "The Cayenne disk cache is off: `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` '{}' could not be created or is not a directory, so every read of Cayenne data in '{location}' goes to the object store. Set it to a directory on a local disk Spice can write, or remove it to use the data directory. Cause: {cause}. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The WARN line for a cache directory another cache holds.
fn disk_cache_locked_message(location: &str, dir: &std::path::Path) -> String {
    format!(
        "The Cayenne disk cache is off: another cache, in this or another process, uses '{}', so every read of Cayenne data in '{location}' goes to the object store. Give each Spice process its own data directory, or set `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}`. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The WARN line for a cache that failed to open.
fn disk_cache_open_failed_message(
    location: &str,
    dir: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "The Cayenne disk cache is off: failed to open it at '{}', so every read of Cayenne data in '{location}' goes to the object store. Cause: {cause}. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The WARN line for a cache whose files could not be read or written at
/// open; they are kept, so the next start tries again.
fn disk_cache_files_failed_message(
    location: &str,
    dir: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    let dir = dir.display();
    format!(
        "The Cayenne disk cache is off for this run: failed to open its files at '{dir}', so every read of Cayenne data in '{location}' goes to the object store. Check the disk that holds '{dir}', or delete '{dir}' to start the cache empty. Cause: {cause}. See: {CAYENNE_DOCS}"
    )
}

/// The INFO line reported when the first object-native catalog uses a state
/// location the disk cache does not serve.
fn disk_cache_non_s3_message(location: &str) -> String {
    format!(
        "The Cayenne disk cache is off: it caches only `s3://` locations, so every read of Cayenne data in '{location}' goes to the object store. See: {CAYENNE_DOCS}"
    )
}

/// `bytes` for a log line: whole MiB below 1 GiB, then GiB below 1 TiB and
/// TiB above, with one decimal (truncated, so a size is never overstated).
fn format_bytes(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    const TIB: u64 = 1 << 40;
    let tenths = |unit: u64| {
        let tenths = u128::from(bytes) * 10 / u128::from(unit);
        format!("{}.{}", tenths / 10, tenths % 10)
    };
    if bytes < GIB {
        format!("{} MiB", bytes / MIB)
    } else if bytes < TIB {
        format!("{} GiB", tenths(GIB))
    } else {
        format!("{} TiB", tenths(TIB))
    }
}

/// The INFO line for a disk cache opened in `dir` with `capacity` bytes of
/// `budget_bytes`, on a volume with `space` and keeping `reserve` bytes free.
fn disk_cache_opened_message(
    location: &str,
    dir: &std::path::Path,
    budget_bytes: u64,
    budget: DiskCacheBasis,
    capacity: u64,
    space: Option<object_store_cache::Space>,
    reserve: Option<u64>,
) -> String {
    let dir = dir.display();
    let basis = budget.describe();
    match (space, reserve) {
        (Some(space), Some(reserve)) if capacity == 0 => format!(
            "The Cayenne disk cache for data in '{location}' has no room: '{dir}' has {} free, below the {} the cache leaves free on its volume, so every read of Cayenne data goes to the object store until space frees up. Free space on that volume, point `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` at a disk with room, or set `runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` to 0 to turn the cache off. See: {CAYENNE_DOCS}",
            format_bytes(space.available),
            format_bytes(reserve),
        ),
        (Some(space), Some(reserve)) if capacity < budget_bytes => format!(
            "The Cayenne disk cache for data in '{location}' is on at '{dir}': {} of its {} budget ({basis}), as the cache leaves {} free on its volume ({} free now). See: {CAYENNE_DOCS}",
            format_bytes(capacity),
            format_bytes(budget_bytes),
            format_bytes(reserve),
            format_bytes(space.available),
        ),
        _ => format!(
            "The Cayenne disk cache for data in '{location}' is on at '{dir}': up to {}, {} See: {CAYENNE_DOCS}",
            format_bytes(capacity),
            budget.on_line_tail(),
        ),
    }
}

/// The DEBUG line saying how the disk cache in `dir` rebuilt its index: from
/// the slab indexes alone, which a clean shutdown leaves, or by also scanning
/// the slabs that have none, as after a crash. A cache with nothing to read
/// back, as on its first open, opens empty.
fn disk_cache_reopen_message(
    dir: &std::path::Path,
    stats: &object_store_cache::NodeCacheStats,
) -> String {
    let dir = dir.display();
    let plural = |count: u64, one: &str, many: &str| {
        format!("{count} {}", if count == 1 { one } else { many })
    };
    let blocks = plural(stats.entries, "block", "blocks");
    match (stats.rescanned_slabs, stats.entries) {
        (0, 0) => format!("The Cayenne disk cache at '{dir}' opened empty"),
        (0, _) => format!(
            "The Cayenne disk cache at '{dir}' opened from its slab indexes alone, with {blocks}"
        ),
        (rescanned, _) => format!(
            "The Cayenne disk cache at '{dir}' rescanned {} that had no index, as after a stop that did not close it, and opened with {blocks}",
            plural(rescanned, "slab", "slabs")
        ),
    }
}

/// The line for a disk cache in `dir` that is off because of its volume.
fn disk_cache_volume_refused_message(
    location: &str,
    dir: &std::path::Path,
    refusal: &data_accelerator_api::storage::DiskCacheVolumeRefusal,
) -> String {
    use data_accelerator_api::storage::DiskCacheVolumeRefusal;
    let dir = dir.display();
    let (volume, why) = match refusal {
        DiskCacheVolumeRefusal::InMemory { fstype } => (
            format!("in memory ({fstype})"),
            "a cache there takes memory queries need",
        ),
        DiskCacheVolumeRefusal::Remote { fstype } => (
            format!("on a network or remote filesystem ({fstype})"),
            "a cache there is no faster than the object store it caches",
        ),
    };
    format!(
        "The Cayenne disk cache is off: '{dir}' is {volume}, and {why}, so every read of Cayenne data in '{location}' goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` to one. See: {CAYENNE_DOCS}"
    )
}

/// The INFO line for the default cache left off in a container because `dir`
/// is `volume`, on the node's disk: the container's root filesystem or an
/// `emptyDir`.
fn disk_cache_node_disk_message(location: &str, dir: &std::path::Path, volume: &str) -> String {
    format!(
        "The Cayenne disk cache is off: '{}' is {volume}, whose free space is the node's disk, not this container's storage limit, so every read of Cayenne data in '{location}' goes to the object store. To turn it on, mount a volume and set `runtime.params.{CAYENNE_DISK_CACHE_PATH_PARAM}` to a folder on it, or set `runtime.params.{CAYENNE_DISK_CACHE_MB_PARAM}` to the most MiB the cache may use here. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// What the volume-type probe of `dir` means for the cache: when it stays
/// off, the line to log and whether it is a warning; `None` when it may open.
/// A volume whose type is unknown may be tmpfs or remote, so it keeps the
/// cache off.
fn disk_cache_volume_verdict(
    location: &str,
    dir: &std::path::Path,
    explicit: bool,
    probe: Result<Option<data_accelerator_api::storage::DiskCacheVolumeRefusal>, String>,
) -> Option<(bool, String)> {
    match probe {
        Ok(None) => None,
        Ok(Some(refusal)) => Some((
            explicit,
            disk_cache_volume_refused_message(location, dir, &refusal),
        )),
        Err(cause) => Some((true, disk_cache_open_failed_message(location, dir, &cause))),
    }
}

/// What the checks of the cache directory in `dir` mean for the cache: the
/// budget in bytes and its basis to open it with, or the line to log when it
/// stays off and whether that line is a warning.
fn disk_cache_open_budget(
    location: &str,
    dir: &std::path::Path,
    explicit: bool,
    budget: DiskCacheBudget,
    container: ContainerSignal,
    total_memory: u64,
    checked: DiskCacheVolumeChecked,
) -> Result<(u64, DiskCacheBasis), (bool, String)> {
    if let Some(off) = disk_cache_volume_verdict(location, dir, explicit, checked.refusal) {
        return Err(off);
    }
    let budget = budget_for_mount(budget, container, checked.mount.as_ref(), total_memory)
        .map_err(|volume| (false, disk_cache_node_disk_message(location, dir, &volume)))?;
    Ok(disk_cache_budget_bytes(
        budget,
        checked.total,
        container,
        total_memory,
    ))
}

/// Register what the first object-native catalog does about the node disk
/// cache, reporting startup refusals immediately.
fn register_disk_cache_decision(decision: DiskCacheDecision) {
    match decision {
        DiskCacheDecision::Off => {}
        DiskCacheDecision::Refused(warning) => {
            tracing::warn!(target: "runtime::builder", "{warning}");
        }
        DiskCacheDecision::DeferredInfo(message) => {
            if !cayenne::disk_cache::register_deferred_info(message) {
                tracing::debug!(target: "runtime::builder",
                    "The Cayenne disk cache already has a process-wide decision; keeping it"
                );
            }
        }
        DiskCacheDecision::Open {
            location,
            dir,
            dir_configured,
            budget,
            container,
            total_memory,
        } => {
            if !cayenne::disk_cache::register_opener(move || {
                open_disk_cache(
                    location,
                    dir,
                    dir_configured,
                    budget,
                    container,
                    total_memory,
                )
            }) {
                tracing::debug!(target: "runtime::builder",
                    "The Cayenne disk cache already has a process-wide decision; keeping it"
                );
            }
        }
    }
}

/// The configuration `open_disk_cache` opens the cache with.
fn node_cache_config(
    dir: std::path::PathBuf,
    budget_bytes: u64,
    volume: Arc<dyn object_store_cache::VolumeSpace>,
    container: ContainerSignal,
) -> object_store_cache::NodeCacheConfig {
    object_store_cache::NodeCacheConfig {
        dir,
        budget_bytes,
        volume,
        in_container: container.uncapped_reserve(),
    }
}

/// Open and install the node disk cache, reporting why it cannot be opened.
/// Never fails catalog creation: without the cache, reads go to the object
/// store.
async fn open_disk_cache(
    location: String,
    dir: std::path::PathBuf,
    dir_configured: bool,
    budget: DiskCacheBudget,
    container: ContainerSignal,
    total_memory: u64,
) {
    if cayenne::disk_cache::process_disk_cache().is_some() {
        // A second runtime in one process keeps the first one's open cache.
        tracing::debug!(target: "runtime::builder", "The Cayenne disk cache is already installed; keeping it");
        return;
    }
    // A setting the user gave that leaves the cache off is a problem to fix.
    let explicit = dir_configured || matches!(budget, DiskCacheBudget::Configured(_));
    let volume: Arc<dyn object_store_cache::VolumeSpace> = Arc::new(object_store_cache::Statvfs);
    let probe_dir = dir.clone();
    let probe_volume = Arc::clone(&volume);
    let probe = tokio::task::spawn_blocking(move || {
        probe_disk_cache_volume(&probe_dir, dir_configured, probe_volume.as_ref())
    })
    .await;
    let checked = match probe {
        Ok(DiskCacheVolumeProbe::Unusable(error)) => {
            tracing::warn!(target: "runtime::builder",
                "{}",
                disk_cache_unusable_path_message(&location, &dir, &error)
            );
            return;
        }
        Ok(DiskCacheVolumeProbe::Checked(checked)) => checked,
        Err(join) => DiskCacheVolumeChecked {
            refusal: Err(format!(
                "the check of the cache volume's filesystem type did not finish: {join}"
            )),
            mount: None,
            total: None,
        },
    };
    let (budget_bytes, basis) = match disk_cache_open_budget(
        &location,
        &dir,
        explicit,
        budget,
        container,
        total_memory,
        checked,
    ) {
        Ok(opened) => opened,
        Err((warn, message)) => {
            if warn {
                tracing::warn!(target: "runtime::builder", "{message}");
            } else {
                tracing::info!(target: "runtime::builder", "{message}");
            }
            return;
        }
    };
    let config = node_cache_config(dir.clone(), budget_bytes, volume, container);
    let uncapped_reserve = config.in_container;
    let cache = match object_store_cache::NodeCache::open(config).await {
        Ok(cache) => cache,
        Err(object_store_cache::Error::Locked { .. }) => {
            tracing::warn!(target: "runtime::builder", "{}", disk_cache_locked_message(&location, &dir));
            return;
        }
        Err(object_store_cache::Error::UnsupportedPlatform) if !explicit => {
            tracing::debug!(target: "runtime::builder", "The Cayenne disk cache is not supported on this platform");
            return;
        }
        Err(error @ object_store_cache::Error::Io { .. }) => {
            tracing::warn!(target: "runtime::builder",
                "{}",
                disk_cache_files_failed_message(&location, &dir, &error)
            );
            return;
        }
        Err(error) => {
            tracing::warn!(target: "runtime::builder",
                "{}",
                disk_cache_open_failed_message(&location, &dir, &error)
            );
            return;
        }
    };
    let stats = cache.stats();
    tracing::debug!(target: "runtime::builder", "{}", disk_cache_reopen_message(&dir, &stats));
    // The space the cache measured when it set its capacity, so the line's
    // figures agree.
    let space = cache.volume_space();
    let reserve =
        space.map(|space| object_store_cache::volume_floor_bytes(space.total, uncapped_reserve));
    let capacity = stats.capacity_bytes;
    if cayenne::disk_cache::install(Arc::clone(&cache), dir.clone(), location.clone()) {
        let message = disk_cache_opened_message(
            &location,
            &dir,
            budget_bytes,
            basis,
            capacity,
            space,
            reserve,
        );
        // A setting the user gave that leaves no room is a problem to fix;
        // the default with no room is reported for information.
        if capacity == 0 && explicit {
            tracing::warn!(target: "runtime::builder", "{message}");
        } else {
            tracing::info!(target: "runtime::builder", "{message}");
        }
    }
}

#[cfg(test)]
mod test {
    use super::{
        CAYENNE_DISK_CACHE_MB_PARAM, CAYENNE_DISK_CACHE_PATH_PARAM, CAYENNE_VNEXT_DISK_CACHE_PARAM,
        CAYENNE_VNEXT_PARAM, ClusterRole, ContainerSignal, DiskCacheBasis, DiskCacheBudget,
        DiskCacheDecision, DiskCacheMount, DiskCacheVolumeChecked, budget_for_mount,
        container_signal_from, create_disk_cache_dir, disk_cache_budget_bytes, disk_cache_decision,
        disk_cache_default_budget_bytes, disk_cache_files_failed_message,
        disk_cache_locked_message, disk_cache_node_disk_message, disk_cache_non_s3_message,
        disk_cache_open_budget, disk_cache_open_failed_message, disk_cache_opened_message,
        disk_cache_reopen_message, disk_cache_unusable_path_message,
        disk_cache_volume_refused_message, disk_cache_volume_verdict, format_bytes,
        node_cache_config,
    };
    use data_accelerator_api::storage::DiskCacheVolumeRefusal;
    use spicepod::component::runtime::RuntimeState;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    /// The total memory the decisions below are made on: its default
    /// budget is 8 GiB.
    const MEMORY: u64 = 64 * GIB;
    const HOST: ContainerSignal = ContainerSignal::Absent;
    const RUNTIME: ContainerSignal = ContainerSignal::Runtime;
    const MEMORY_LIMIT: ContainerSignal = ContainerSignal::MemoryLimit;

    const IMAGE_ROOT_LIMIT: ContainerSignal = ContainerSignal::MemoryLimitOnImageRoot;

    /// The container signal for a process, rows of (kubernetes env, cgroup
    /// memory limit, root filesystem type) -> signal.
    #[test]
    fn a_memory_limit_on_an_image_root_is_its_own_signal() {
        let none = |_: &Path| false;
        for (kubernetes, limit, root, expected) in [
            (true, false, None, RUNTIME),
            (true, true, Some("overlay"), RUNTIME),
            (false, true, Some("overlay"), IMAGE_ROOT_LIMIT),
            (false, true, Some("aufs"), IMAGE_ROOT_LIMIT),
            (false, true, Some("fuse.fuse-overlayfs"), IMAGE_ROOT_LIMIT),
            (false, true, Some("ext4"), MEMORY_LIMIT),
            (false, true, None, MEMORY_LIMIT),
            (false, false, Some("overlay"), HOST),
            (false, false, None, HOST),
        ] {
            assert_eq!(
                container_signal_from(kubernetes, none, limit, root),
                expected,
                "{kubernetes} {limit} {root:?}"
            );
        }
    }

    /// The reserve the cache keeps free by signal, on a 4 TiB volume: 64 GiB
    /// (the host maximum) without a runtime mark or an image root under a
    /// memory limit; 15 % of 4 TiB = 614.4 GiB with either.
    #[test]
    fn reserve_has_no_maximum_with_a_runtime_mark_or_a_limit_on_an_image_root() {
        const TIB: u64 = 1 << 40;
        for (signal, expected) in [
            (HOST, 64 * GIB),
            (MEMORY_LIMIT, 64 * GIB),
            (IMAGE_ROOT_LIMIT, TIB * 4 * 150 / 1000),
            (RUNTIME, TIB * 4 * 150 / 1000),
        ] {
            assert_eq!(
                object_store_cache::volume_floor_bytes(4 * TIB, signal.uncapped_reserve()),
                expected,
                "{signal:?}"
            );
        }
    }

    /// With the path set and no size, the budget is the whole volume less the
    /// reserve the cache keeps (docs/cayenne/cayenne.md): on a 4 TiB volume
    /// 4096 - 64 = 4032 GiB under a host or a limit on a host root, and
    /// 4096 - 614.4 = 3481.6 GiB (4 TiB less 15 %) with a runtime mark or a
    /// limit on an image root.
    #[test]
    fn the_budget_and_the_cache_keep_the_same_reserve() {
        const TIB: u64 = 1 << 40;
        for (signal, expected) in [
            (HOST, 4032 * GIB),
            (MEMORY_LIMIT, 4032 * GIB),
            (IMAGE_ROOT_LIMIT, 4 * TIB - TIB * 4 * 150 / 1000),
            (RUNTIME, 4 * TIB - TIB * 4 * 150 / 1000),
        ] {
            let (bytes, basis) = disk_cache_budget_bytes(
                DiskCacheBudget::MostOfVolume,
                Some(4 * TIB),
                signal,
                MEMORY,
            );
            assert_eq!(bytes, expected, "{signal:?}");
            assert_eq!(basis, DiskCacheBasis::MostOfVolume);
        }
    }

    /// The configuration the open path builds carries each signal's reserve:
    /// the cache would otherwise keep a different reserve than its budget
    /// assumed.
    #[test]
    fn the_open_path_configures_the_cache_with_the_signals_reserve() {
        for (signal, expected) in [
            (HOST, false),
            (MEMORY_LIMIT, false),
            (IMAGE_ROOT_LIMIT, true),
            (RUNTIME, true),
        ] {
            let config = node_cache_config(
                PathBuf::from("/cache"),
                GIB,
                Arc::new(object_store_cache::Statvfs),
                signal,
            );
            assert_eq!(config.in_container, expected, "{signal:?}");
        }
    }

    fn params(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    fn state(location: &str) -> RuntimeState {
        RuntimeState {
            location: location.to_string(),
            params: None,
        }
    }

    /// The switch that turns the cache on, which every test of what the cache
    /// does once on sets.
    const ENABLED: (&str, &str) = (CAYENNE_VNEXT_DISK_CACHE_PARAM, "enabled");

    /// The decision with the cache turned on and `entries` set.
    fn decide(
        entries: &[(&str, &str)],
        state: Option<&RuntimeState>,
        role: Option<&ClusterRole>,
    ) -> DiskCacheDecision {
        decide_in(entries, state, role, HOST)
    }

    fn decide_in(
        entries: &[(&str, &str)],
        state: Option<&RuntimeState>,
        role: Option<&ClusterRole>,
        container: ContainerSignal,
    ) -> DiskCacheDecision {
        let mut entries = entries.to_vec();
        entries.push(ENABLED);
        disk_cache_decision(
            &params(&entries),
            state,
            role,
            Path::new("/d"),
            Path::new("/work"),
            MEMORY,
            container,
        )
    }

    fn open(dir: &str, dir_configured: bool, budget: DiskCacheBudget) -> DiskCacheDecision {
        open_in(dir, dir_configured, budget, HOST)
    }

    fn open_in(
        dir: &str,
        dir_configured: bool,
        budget: DiskCacheBudget,
        container: ContainerSignal,
    ) -> DiskCacheDecision {
        DiskCacheDecision::Open {
            location: "s3://bucket/state/".to_string(),
            dir: PathBuf::from(dir),
            dir_configured,
            budget,
            container,
            total_memory: MEMORY,
        }
    }

    /// The budget the cache opens with for these settings, or the volume
    /// its INFO line names when it stays off, with the cache directory on
    /// `mount` (`None`: no mountinfo, as on macOS).
    fn decide_on(
        entries: &[(&str, &str)],
        container: ContainerSignal,
        mount: Option<&DiskCacheMount>,
    ) -> Result<DiskCacheBudget, String> {
        match decide_in(entries, Some(&state("s3://bucket/state/")), None, container) {
            DiskCacheDecision::Open { budget, .. } => {
                budget_for_mount(budget, container, mount, MEMORY)
            }
            other => panic!("expected the cache to open, got {other:?}"),
        }
    }

    fn overlay_root() -> DiskCacheMount {
        DiskCacheMount::Root {
            fstype: "overlay".to_string(),
        }
    }

    fn refused(decision: DiskCacheDecision) -> String {
        match decision {
            DiskCacheDecision::Refused(warning) => warning,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    fn deferred_info(decision: DiskCacheDecision) -> String {
        match decision {
            DiskCacheDecision::DeferredInfo(message) => message,
            other => panic!("expected deferred info, got {other:?}"),
        }
    }

    #[test]
    fn default_budget_is_an_eighth_of_memory_within_2_and_16_gib() {
        for (memory, budget) in [
            (4 * GIB, 2 * GIB),
            (16 * GIB, 2 * GIB),
            (24 * GIB, 3 * GIB),
            (64 * GIB, 8 * GIB),
            (256 * GIB, 16 * GIB),
            (1024 * GIB, 16 * GIB),
            // Not page-aligned: whole MiB, independent of the remainder.
            (64 * GIB + 4095, 8 * GIB),
            (100 * GIB + 7 * MIB, 12 * GIB + 512 * MIB),
        ] {
            assert_eq!(disk_cache_default_budget_bytes(memory), budget, "{memory}");
        }
    }

    #[test]
    fn on_by_default_for_vnext_data_in_s3() {
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        assert_eq!(
            disk_cache_decision(
                &params(&[vnext, ENABLED]),
                Some(&s3),
                None,
                Path::new("/srv/.spice/data"),
                Path::new("/work"),
                MEMORY,
                HOST,
            ),
            open(
                "/srv/.spice/data/cache/objects",
                false,
                DiskCacheBudget::HalfOfVolume
            )
        );
        assert_eq!(
            decide(
                &[vnext, (CAYENNE_DISK_CACHE_MB_PARAM, "2048")],
                Some(&s3),
                None
            ),
            open(
                "/d/cache/objects",
                false,
                DiskCacheBudget::Configured(2 * GIB)
            )
        );
    }

    /// The budget's source: the size when set; the whole volume less the
    /// floor when only the path is set; otherwise half the volume, or in a
    /// container an eighth of memory.
    #[test]
    fn budget_source_follows_the_settings_and_the_container() {
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/mnt/nvme/spice-cache");
        let mb = (CAYENNE_DISK_CACHE_MB_PARAM, "512");
        for (entries, container, expected) in [
            (
                &[vnext][..],
                HOST,
                open("/d/cache/objects", false, DiskCacheBudget::HalfOfVolume),
            ),
            (
                &[vnext][..],
                RUNTIME,
                open_in(
                    "/d/cache/objects",
                    false,
                    DiskCacheBudget::EighthOfMemory(8 * GIB),
                    RUNTIME,
                ),
            ),
            (
                &[vnext, path][..],
                HOST,
                open("/mnt/nvme/spice-cache", true, DiskCacheBudget::MostOfVolume),
            ),
            (
                &[vnext, path][..],
                RUNTIME,
                open_in(
                    "/mnt/nvme/spice-cache",
                    true,
                    DiskCacheBudget::MostOfVolume,
                    RUNTIME,
                ),
            ),
            (
                &[vnext, mb, path][..],
                RUNTIME,
                open_in(
                    "/mnt/nvme/spice-cache",
                    true,
                    DiskCacheBudget::Configured(512 * MIB),
                    RUNTIME,
                ),
            ),
            (
                &[vnext, mb][..],
                HOST,
                open(
                    "/d/cache/objects",
                    false,
                    DiskCacheBudget::Configured(512 * MIB),
                ),
            ),
        ] {
            assert_eq!(
                decide_in(entries, Some(&s3), None, container),
                expected,
                "{entries:?} {container:?}"
            );
        }
    }

    /// The budget in bytes for a volume: half of it, or all of it less
    /// the floor (64 GiB, or 15 % in a container); a volume that cannot be
    /// read falls back to the memory share, never more.
    #[test]
    fn budget_bytes_come_from_the_volume() {
        const TIB: u64 = 1 << 40;
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::HalfOfVolume, Some(TIB), HOST, MEMORY),
            (TIB / 2, DiskCacheBasis::HalfOfVolume)
        );
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(TIB), HOST, MEMORY),
            (TIB - 64 * GIB, DiskCacheBasis::MostOfVolume)
        );
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(TIB), RUNTIME, MEMORY),
            (TIB - TIB * 150 / 1000, DiskCacheBasis::MostOfVolume)
        );
        // A volume smaller than its 4 GiB floor: the least budget, which
        // opens a cache that reports no room.
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(3 * GIB), HOST, MEMORY),
            (MIB, DiskCacheBasis::MostOfVolume)
        );
        for budget in [DiskCacheBudget::HalfOfVolume, DiskCacheBudget::MostOfVolume] {
            assert_eq!(
                disk_cache_budget_bytes(budget, None, HOST, MEMORY),
                (8 * GIB, DiskCacheBasis::EighthOfMemoryVolumeUnknown),
                "{budget:?}"
            );
        }
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::Configured(2 * GIB),
                Some(TIB),
                HOST,
                MEMORY
            ),
            (2 * GIB, DiskCacheBasis::Configured)
        );
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                None,
                RUNTIME,
                MEMORY
            ),
            (8 * GIB, DiskCacheBasis::EighthOfMemory)
        );
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                None,
                MEMORY_LIMIT,
                MEMORY
            ),
            (8 * GIB, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit)
        );
    }

    /// Outside a container the mount changes nothing: half the volume, or
    /// most of it with the path set, on any mount or with no mountinfo.
    #[test]
    fn outside_a_container_the_mount_changes_nothing() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/mnt/nvme/spice-cache");
        let root = DiskCacheMount::Root {
            fstype: "ext4".to_string(),
        };
        for mount in [None, Some(&root), Some(&DiskCacheMount::Mounted)] {
            assert_eq!(
                decide_on(&[vnext], HOST, mount),
                Ok(DiskCacheBudget::HalfOfVolume),
                "{mount:?}"
            );
            assert_eq!(
                decide_on(&[vnext, path], HOST, mount),
                Ok(DiskCacheBudget::MostOfVolume),
                "{mount:?}"
            );
        }
    }

    /// In a container, a cache directory on a volume of its own (a
    /// persistent volume, host path or Docker volume) keeps today's sizes:
    /// an eighth of memory, or most of the volume with the path set.
    #[test]
    fn in_a_container_a_volume_of_its_own_keeps_the_default() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/cache/spice");
        assert_eq!(
            decide_on(&[vnext], RUNTIME, Some(&DiskCacheMount::Mounted)),
            Ok(DiskCacheBudget::EighthOfMemory(8 * GIB))
        );
        assert_eq!(
            decide_on(&[vnext, path], RUNTIME, Some(&DiskCacheMount::Mounted)),
            Ok(DiskCacheBudget::MostOfVolume)
        );
    }

    /// In a container, the default cache on the container's root
    /// filesystem or an `emptyDir` stays off and names the volume.
    #[test]
    fn in_a_container_the_default_is_off_on_the_node_disk() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        assert_eq!(
            decide_on(&[vnext], RUNTIME, Some(&overlay_root())),
            Err("on the container's root filesystem (overlay)".to_string())
        );
        assert_eq!(
            decide_on(&[vnext], RUNTIME, Some(&DiskCacheMount::EmptyDir)),
            Err("on a Kubernetes emptyDir volume".to_string())
        );
    }

    /// The mount at `/` is the container's root only for an image
    /// filesystem or with a container runtime's mark. A host service under a
    /// cgroup memory limit alone (systemd `MemoryMax=`, a capped slice) with
    /// its data on an ext4 or xfs root keeps the default cache.
    #[test]
    fn the_root_is_the_containers_for_an_image_filesystem_or_a_runtime_mark() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/srv/spice-cache");
        let eighth = Ok(DiskCacheBudget::EighthOfMemory(8 * GIB));
        let off = |fstype: &str| Err(format!("on the container's root filesystem ({fstype})"));
        for (container, fstype, default, path_only) in [
            (
                MEMORY_LIMIT,
                "ext4",
                eighth.clone(),
                Ok(DiskCacheBudget::MostOfVolume),
            ),
            (
                MEMORY_LIMIT,
                "xfs",
                eighth.clone(),
                Ok(DiskCacheBudget::MostOfVolume),
            ),
            (MEMORY_LIMIT, "overlay", off("overlay"), eighth.clone()),
            (MEMORY_LIMIT, "aufs", off("aufs"), eighth.clone()),
            (
                MEMORY_LIMIT,
                "fuse.fuse-overlayfs",
                off("fuse.fuse-overlayfs"),
                eighth.clone(),
            ),
            // Docker on a btrfs, zfs or devicemapper storage driver.
            (RUNTIME, "ext4", off("ext4"), eighth.clone()),
            (RUNTIME, "overlay", off("overlay"), eighth),
            (
                HOST,
                "overlay",
                Ok(DiskCacheBudget::HalfOfVolume),
                Ok(DiskCacheBudget::MostOfVolume),
            ),
        ] {
            let root = DiskCacheMount::Root {
                fstype: fstype.to_string(),
            };
            assert_eq!(
                decide_on(&[vnext], container, Some(&root)),
                default,
                "{container:?} {fstype}"
            );
            assert_eq!(
                decide_on(&[vnext, path], container, Some(&root)),
                path_only,
                "{container:?} {fstype} with the path set"
            );
        }
    }

    /// In a container, a path on the container's root filesystem or an
    /// `emptyDir` without a size gets an eighth of memory, not most of a
    /// volume whose size is the node's disk.
    #[test]
    fn in_a_container_a_path_on_the_node_disk_gets_an_eighth_of_memory() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/scratch/spice-cache");
        for mount in [overlay_root(), DiskCacheMount::EmptyDir] {
            assert_eq!(
                decide_on(&[vnext, path], RUNTIME, Some(&mount)),
                Ok(DiskCacheBudget::EighthOfMemory(8 * GIB)),
                "{mount:?}"
            );
        }
    }

    /// A configured size applies on any mount, in a container or not; and
    /// with no mountinfo (not Linux) a container keeps the default.
    #[test]
    fn a_configured_size_applies_on_any_mount() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/scratch/spice-cache");
        let mb = (CAYENNE_DISK_CACHE_MB_PARAM, "512");
        let root = overlay_root();
        for mount in [
            None,
            Some(&root),
            Some(&DiskCacheMount::EmptyDir),
            Some(&DiskCacheMount::Mounted),
        ] {
            for container in [HOST, MEMORY_LIMIT, RUNTIME] {
                for entries in [&[vnext, mb][..], &[vnext, mb, path][..]] {
                    assert_eq!(
                        decide_on(entries, container, mount),
                        Ok(DiskCacheBudget::Configured(512 * MIB)),
                        "{entries:?} {mount:?} {container:?}"
                    );
                }
            }
        }
        assert_eq!(
            decide_on(&[vnext], RUNTIME, None),
            Ok(DiskCacheBudget::EighthOfMemory(8 * GIB))
        );
    }

    /// After the volume checks, `open_disk_cache` opens with the budget the
    /// mount allows: off on a container's node disk, the memory share for a
    /// path there, and the volume's share on a mount of its own.
    #[test]
    fn open_budget_follows_the_volume_checks_and_the_mount() {
        const TIB: u64 = 1 << 40;
        let dir = Path::new("/scratch/cache");
        let location = "s3://bucket/state/";
        let checked = |mount: DiskCacheMount| DiskCacheVolumeChecked {
            refusal: Ok(None),
            mount: Some(mount),
            total: Some(TIB),
        };
        let open = |budget, container, mount| {
            disk_cache_open_budget(
                location,
                dir,
                false,
                budget,
                container,
                MEMORY,
                checked(mount),
            )
        };
        assert_eq!(
            open(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                RUNTIME,
                DiskCacheMount::EmptyDir
            ),
            Err((
                false,
                disk_cache_node_disk_message(location, dir, "on a Kubernetes emptyDir volume")
            ))
        );
        assert_eq!(
            open(
                DiskCacheBudget::MostOfVolume,
                RUNTIME,
                DiskCacheMount::EmptyDir
            ),
            Ok((8 * GIB, DiskCacheBasis::EighthOfMemory))
        );
        // A memory limit alone may be a host's, so the line does not say
        // Spice is in a container.
        assert_eq!(
            open(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                MEMORY_LIMIT,
                DiskCacheMount::Mounted
            ),
            Ok((8 * GIB, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit))
        );
        assert_eq!(
            open(
                DiskCacheBudget::MostOfVolume,
                RUNTIME,
                DiskCacheMount::Mounted
            ),
            Ok((TIB - TIB * 150 / 1000, DiskCacheBasis::MostOfVolume))
        );
        assert_eq!(
            open(DiskCacheBudget::HalfOfVolume, HOST, DiskCacheMount::Mounted),
            Ok((TIB / 2, DiskCacheBasis::HalfOfVolume))
        );
        // A refused volume stays off before the mount is looked at.
        let tmpfs = DiskCacheVolumeRefusal::InMemory {
            fstype: "tmpfs".to_string(),
        };
        assert_eq!(
            disk_cache_open_budget(
                location,
                dir,
                true,
                DiskCacheBudget::Configured(GIB),
                RUNTIME,
                MEMORY,
                DiskCacheVolumeChecked {
                    refusal: Ok(Some(tmpfs.clone())),
                    mount: Some(DiskCacheMount::Mounted),
                    total: None,
                },
            ),
            Err((
                true,
                disk_cache_volume_refused_message(location, dir, &tmpfs)
            ))
        );
    }

    #[test]
    fn node_disk_line_says_why_and_how_to_turn_it_on() {
        assert_eq!(
            disk_cache_node_disk_message(
                "s3://bucket/state/",
                Path::new("/app/.spice/data/cache/objects"),
                "on the container's root filesystem (overlay)"
            ),
            "The Cayenne disk cache is off: '/app/.spice/data/cache/objects' is on the container's root filesystem (overlay), whose free space is the node's disk, not this container's storage limit, so every read of Cayenne data in 's3://bucket/state/' goes to the object store. To turn it on, mount a volume and set `runtime.params.cayenne_disk_cache_path` to a folder on it, or set `runtime.params.cayenne_disk_cache_mb` to the most MiB the cache may use here. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// A container runtime's mark wins over a memory limit, which alone is
    /// its own signal; none means the host.
    #[test]
    fn container_detection_uses_each_signal() {
        let none = |_: &Path| false;
        assert_eq!(container_signal_from(false, none, false, None), HOST);
        assert_eq!(container_signal_from(true, none, false, None), RUNTIME);
        assert_eq!(container_signal_from(true, none, true, None), RUNTIME);
        assert_eq!(container_signal_from(false, none, true, None), MEMORY_LIMIT);
        for file in ["/.dockerenv", "/run/.containerenv"] {
            assert_eq!(
                container_signal_from(false, |p: &Path| p == Path::new(file), true, None),
                RUNTIME,
                "{file}"
            );
        }
        assert_eq!(
            container_signal_from(false, |p: &Path| p == Path::new("/etc/hosts"), false, None),
            HOST
        );
    }

    /// With the cache turned on, `0` turns it off again, and data in a local
    /// location has nothing for it to serve: off without a word.
    #[test]
    fn off_without_a_word() {
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let off = [
            decide(
                &[(CAYENNE_DISK_CACHE_MB_PARAM, "0"), vnext],
                Some(&s3),
                None,
            ),
            decide(&[(CAYENNE_DISK_CACHE_MB_PARAM, "0")], Some(&s3), None),
            decide(&[vnext], Some(&state("file:///srv/state/")), None),
        ];
        for (case, decision) in off.into_iter().enumerate() {
            assert_eq!(decision, DiskCacheDecision::Off, "case {case}");
        }
    }

    /// Unless `cayenne_vnext_disk_cache` is `enabled`, there is no cache and
    /// nothing to report, whatever else is set: no size, path, or other
    /// setting of the cache is read.
    #[test]
    fn not_enabled_is_no_cache_and_no_word() {
        type Case<'a> = (
            &'a [(&'a str, &'a str)],
            Option<&'a RuntimeState>,
            Option<&'a ClusterRole>,
        );
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let mb = (CAYENNE_DISK_CACHE_MB_PARAM, "512");
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/mnt/nvme/spice-cache");
        let disabled = (CAYENNE_VNEXT_DISK_CACHE_PARAM, "disabled");
        let cases: [Case; 9] = [
            (&[vnext], Some(&s3), None),
            (&[vnext, mb, path], Some(&s3), None),
            (&[vnext, disabled], Some(&s3), None),
            (&[vnext, disabled, mb, path], Some(&s3), None),
            (&[disabled, mb, path], Some(&s3), None),
            (
                &[disabled, (CAYENNE_DISK_CACHE_MB_PARAM, "lots")],
                Some(&s3),
                None,
            ),
            (
                &[disabled, (CAYENNE_DISK_CACHE_PATH_PARAM, " ")],
                Some(&s3),
                None,
            ),
            (
                &[vnext, disabled, mb],
                Some(&s3),
                Some(&ClusterRole::Executor),
            ),
            (&[vnext, mb, path], Some(&state("gs://bucket/state/")), None),
        ];
        for (case, (entries, state, role)) in cases.into_iter().enumerate() {
            assert_eq!(
                disk_cache_decision(
                    &params(entries),
                    state,
                    role,
                    Path::new("/d"),
                    Path::new("/work"),
                    MEMORY,
                    HOST,
                ),
                DiskCacheDecision::Off,
                "case {case}"
            );
        }
    }

    /// A value of the switch other than `enabled` or `disabled` leaves the
    /// cache off and says which values it takes.
    #[test]
    fn an_unknown_switch_value_is_refused() {
        assert_eq!(
            refused(disk_cache_decision(
                &params(&[
                    (CAYENNE_VNEXT_PARAM, "enabled"),
                    (CAYENNE_VNEXT_DISK_CACHE_PARAM, "on")
                ]),
                Some(&state("s3://bucket/state/")),
                None,
                Path::new("/d"),
                Path::new("/work"),
                MEMORY,
                HOST,
            )),
            "The Cayenne disk cache is off: `runtime.params.cayenne_vnext_disk_cache` is 'on', so every read of Cayenne data goes to the object store. Set it to 'enabled' or 'disabled'. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// Turned on with no size or path where it cannot apply, the cache says
    /// why it is off, naming the switch as the setting to remove or disable.
    #[test]
    fn enabled_where_it_cannot_apply_names_the_switch() {
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        assert_eq!(
            [
                refused(decide(&[], Some(&s3), None)),
                refused(decide(&[(CAYENNE_VNEXT_PARAM, "disabled")], Some(&s3), None)),
                refused(decide(&[vnext], Some(&s3), Some(&ClusterRole::Executor))),
                refused(decide(&[vnext], None, None)),
            ]
            .join("\n"),
            [
                "The Cayenne disk cache is off: `runtime.params.cayenne_vnext_disk_cache` is enabled, but the cache serves only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.cayenne_vnext: enabled`, so every read of Cayenne data goes to its local files. Enable `cayenne_vnext`, or remove or disable `cayenne_vnext_disk_cache`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                "The Cayenne disk cache is off: `runtime.params.cayenne_vnext_disk_cache` is enabled, but the cache serves only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.cayenne_vnext: enabled`, so every read of Cayenne data goes to its local files. Enable `cayenne_vnext`, or remove or disable `cayenne_vnext_disk_cache`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                "The Cayenne disk cache is off: `runtime.params.cayenne_vnext_disk_cache` is enabled, but a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the cache to serve. Remove or disable `cayenne_vnext_disk_cache`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                "The Cayenne disk cache is off: `runtime.params.cayenne_vnext_disk_cache` is enabled, but `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the cache to serve. Set `runtime.state.location` to an `s3://` location, or remove or disable `cayenne_vnext_disk_cache`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            ]
            .join("\n")
        );
    }

    /// The decision is independent of which datasets were present when
    /// the runtime started, so a later object-native catalog can use it.
    #[test]
    fn decision_does_not_depend_on_a_cayenne_dataset_at_startup() {
        let s3 = state("s3://bucket/state/");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        for (entries, budget) in [
            (&[vnext][..], DiskCacheBudget::HalfOfVolume),
            (
                &[vnext, (CAYENNE_DISK_CACHE_MB_PARAM, "512")][..],
                DiskCacheBudget::Configured(512 * MIB),
            ),
        ] {
            assert_eq!(
                decide(entries, Some(&s3), None),
                open("/d/cache/objects", false, budget),
                "{entries:?}"
            );
        }
    }

    #[test]
    fn non_s3_location_is_reported_when_the_first_catalog_is_created() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        for location in [
            "abfs://container@account/state/",
            "abfss://container@account/state/",
            "gs://bucket/state/",
        ] {
            assert_eq!(
                deferred_info(decide(&[vnext], Some(&state(location)), None)),
                disk_cache_non_s3_message(location),
                "{location}"
            );
        }
        assert_eq!(
            disk_cache_non_s3_message("gs://bucket/state/"),
            "The Cayenne disk cache is off: it caches only `s3://` locations, so every read of Cayenne data in 'gs://bucket/state/' goes to the object store. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn refuses_a_set_budget_with_the_reason_and_the_fix() {
        let on = [
            (CAYENNE_DISK_CACHE_MB_PARAM, "512"),
            (CAYENNE_VNEXT_PARAM, "enabled"),
        ];
        let s3 = state("s3://bucket/state/");
        insta::assert_snapshot!(
            "disk_cache_refusals",
            [
                refused(decide(
                    &[
                        (CAYENNE_DISK_CACHE_MB_PARAM, "lots"),
                        (CAYENNE_VNEXT_PARAM, "enabled")
                    ],
                    Some(&s3),
                    None,
                )),
                refused(decide(
                    &[(CAYENNE_DISK_CACHE_MB_PARAM, "512")],
                    Some(&s3),
                    None
                )),
                refused(decide(&on, Some(&s3), Some(&ClusterRole::Executor))),
                refused(decide(&on, None, None)),
                refused(decide(&on, Some(&state("file:///srv/state/")), None)),
                refused(decide(&on, Some(&state("gs://bucket/state/")), None)),
            ]
            .join("\n")
        );
    }

    /// A refusal names the settings the user gave: the path alone, or both.
    #[test]
    fn refusal_names_the_path_setting_when_given() {
        let path = (CAYENNE_DISK_CACHE_PATH_PARAM, "/mnt/nvme/spice-cache");
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let s3 = state("s3://bucket/state/");
        assert_eq!(
            refused(decide(&[path], Some(&s3), None)),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` is set, but the cache serves only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.cayenne_vnext: enabled`, so every read of Cayenne data goes to its local files. Enable `cayenne_vnext`, or remove `cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            refused(decide(
                &[path, vnext],
                Some(&s3),
                Some(&ClusterRole::Executor)
            )),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` is set, but a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the cache to serve. Remove `cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            refused(decide(&[path, vnext], None, None)),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` is set, but `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the cache to serve. Set `runtime.state.location` to an `s3://` location, or remove `cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            refused(decide(
                &[path, vnext, (CAYENNE_DISK_CACHE_MB_PARAM, "512")],
                Some(&state("gs://bucket/state/")),
                None
            )),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_mb` and `cayenne_disk_cache_path` are set, but `runtime.state.location` 'gs://bucket/state/' is not an `s3://` location, and the cache serves only data in S3. Move `runtime.state.location` to S3, or remove `cayenne_disk_cache_mb` and `cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            refused(decide(
                &[path, vnext, (CAYENNE_DISK_CACHE_MB_PARAM, "0")],
                Some(&s3),
                None
            )),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` is set, but `runtime.params.cayenne_disk_cache_mb` is 0, which turns the cache off, so every read of Cayenne data goes to the object store. Set `cayenne_disk_cache_mb` above 0 to use the cache, or remove `cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        for empty in ["", "  "] {
            assert_eq!(
                refused(decide(
                    &[(CAYENNE_DISK_CACHE_PATH_PARAM, empty), vnext],
                    Some(&s3),
                    None
                )),
                "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` is empty, so every read of Cayenne data goes to the object store. Set it to a directory on a local disk, or remove it to use the data directory. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                "{empty:?}"
            );
        }
    }

    /// The path setting replaces the data directory's cache directory; a
    /// relative path is against the working directory.
    #[test]
    fn path_setting_chooses_the_directory() {
        let vnext = (CAYENNE_VNEXT_PARAM, "enabled");
        let s3 = state("s3://bucket/state/");
        for (path, dir) in [
            ("/mnt/nvme/spice-cache", "/mnt/nvme/spice-cache"),
            ("cache-here", "/work/cache-here"),
            ("../up/cache", "/work/../up/cache"),
        ] {
            assert_eq!(
                decide(
                    &[vnext, (CAYENNE_DISK_CACHE_PATH_PARAM, path)],
                    Some(&s3),
                    None
                ),
                open(dir, true, DiskCacheBudget::MostOfVolume),
                "{path}"
            );
        }
    }

    /// The configured directory is created with its parents; a file there
    /// is refused; and the cache opens in the directory created.
    #[tokio::test]
    async fn configured_directory_is_created_and_the_cache_opens_there() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("a").join("b").join("cache");
        create_disk_cache_dir(&dir).expect("create the configured directory");
        assert!(dir.is_dir());
        create_disk_cache_dir(&dir).expect("an existing directory is fine");
        let file = tmp.path().join("file");
        std::fs::write(&file, b"x").expect("write file");
        create_disk_cache_dir(&file).expect_err("a file is not a directory");

        // A fixed volume, so the capacity does not depend on the machine.
        let cache = object_store_cache::NodeCache::open(object_store_cache::NodeCacheConfig {
            volume: std::sync::Arc::new(object_store_cache::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..object_store_cache::NodeCacheConfig::new(&dir, 64 << 20)
        })
        .await
        .expect("open the cache in the configured directory");
        cache.close().await.expect("close");
        assert!(
            std::fs::read_dir(&dir).expect("list").next().is_some(),
            "the cache keeps its files in the configured directory"
        );
    }

    #[test]
    fn open_failure_lines_name_the_directory_and_the_fix() {
        let dir = Path::new("/mnt/nvme/spice-cache");
        let location = "s3://bucket/state/";
        let cause = std::io::Error::other("Permission denied (os error 13)");
        assert_eq!(
            disk_cache_unusable_path_message(location, dir, &cause),
            "The Cayenne disk cache is off: `runtime.params.cayenne_disk_cache_path` '/mnt/nvme/spice-cache' could not be created or is not a directory, so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Set it to a directory on a local disk Spice can write, or remove it to use the data directory. Cause: Permission denied (os error 13). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            disk_cache_locked_message(location, dir),
            "The Cayenne disk cache is off: another cache, in this or another process, uses '/mnt/nvme/spice-cache', so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Give each Spice process its own data directory, or set `runtime.params.cayenne_disk_cache_path`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            disk_cache_open_failed_message(location, dir, &cause),
            "The Cayenne disk cache is off: failed to open it at '/mnt/nvme/spice-cache', so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Cause: Permission denied (os error 13). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            disk_cache_files_failed_message(location, dir, &cause),
            "The Cayenne disk cache is off for this run: failed to open its files at '/mnt/nvme/spice-cache', so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Check the disk that holds '/mnt/nvme/spice-cache', or delete '/mnt/nvme/spice-cache' to start the cache empty. Cause: Permission denied (os error 13). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// A volume refusal gives the one reason that applies to the volume.
    #[test]
    fn volume_refusal_gives_the_reason_that_applies() {
        let dir = Path::new("/srv/.spice/data/cache/objects");
        let location = "s3://bucket/state/";
        assert_eq!(
            disk_cache_volume_refused_message(
                location,
                dir,
                &DiskCacheVolumeRefusal::InMemory {
                    fstype: "tmpfs".to_string()
                }
            ),
            "The Cayenne disk cache is off: '/srv/.spice/data/cache/objects' is in memory (tmpfs), and a cache there takes memory queries need, so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.cayenne_disk_cache_path` to one. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            disk_cache_volume_refused_message(
                location,
                dir,
                &DiskCacheVolumeRefusal::Remote {
                    fstype: "fuse.s3fs".to_string()
                }
            ),
            "The Cayenne disk cache is off: '/srv/.spice/data/cache/objects' is on a network or remote filesystem (fuse.s3fs), and a cache there is no faster than the object store it caches, so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.cayenne_disk_cache_path` to one. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// A volume whose filesystem type cannot be found keeps the cache
    /// off with the open-failure warning, whatever the settings; a
    /// refusal follows the settings; a local disk lets it open.
    #[test]
    fn failed_volume_probe_leaves_the_cache_off() {
        let dir = Path::new("/srv/.spice/data/cache/objects");
        let location = "s3://bucket/state/";
        let cause = "failed to read '/proc/self/mountinfo' to find the filesystem type of '/srv/.spice/data/cache/objects': Permission denied (os error 13)";
        for explicit in [false, true] {
            assert_eq!(
                disk_cache_volume_verdict(location, dir, explicit, Err(cause.to_string())),
                Some((
                    true,
                    "The Cayenne disk cache is off: failed to open it at '/srv/.spice/data/cache/objects', so every read of Cayenne data in 's3://bucket/state/' goes to the object store. Cause: failed to read '/proc/self/mountinfo' to find the filesystem type of '/srv/.spice/data/cache/objects': Permission denied (os error 13). See: https://spiceai.org/docs/components/data-accelerators/cayenne".to_string()
                )),
                "explicit: {explicit}"
            );
            let tmpfs = DiskCacheVolumeRefusal::InMemory {
                fstype: "tmpfs".to_string(),
            };
            assert_eq!(
                disk_cache_volume_verdict(location, dir, explicit, Ok(Some(tmpfs.clone()))),
                Some((
                    explicit,
                    disk_cache_volume_refused_message(location, dir, &tmpfs)
                )),
                "explicit: {explicit}"
            );
            assert_eq!(
                disk_cache_volume_verdict(location, dir, explicit, Ok(None)),
                None,
                "explicit: {explicit}"
            );
        }
    }

    /// Sizes print in whole MiB below 1 GiB, then GiB and TiB with one
    /// decimal, never rounded up.
    #[test]
    fn sizes_print_in_mib_gib_and_tib() {
        const TIB: u64 = 1 << 40;
        for (bytes, text) in [
            (0, "0 MiB"),
            (512 * MIB, "512 MiB"),
            (GIB - 1, "1023 MiB"),
            (GIB, "1.0 GiB"),
            (GIB + GIB / 2, "1.5 GiB"),
            (64 * GIB + GIB / 2, "64.5 GiB"),
            (TIB - 1, "1023.9 GiB"),
            (TIB, "1.0 TiB"),
            (TIB * 8 / 5 + 1, "1.6 TiB"),
            (u64::MAX, "16777215.9 TiB"),
        ] {
            assert_eq!(format_bytes(bytes), text, "{bytes}");
        }
    }

    /// The DEBUG line for how the cache read back its blocks: empty on a
    /// first open, from the indexes after a clean stop, with a rescan after a
    /// kill, in the singular for one slab or block.
    #[test]
    fn reopen_message_says_how_the_cache_read_back_its_blocks() {
        let dir = Path::new("/srv/.spice/data/cache/objects");
        let line = |rescanned_slabs, entries| {
            disk_cache_reopen_message(
                dir,
                &object_store_cache::NodeCacheStats {
                    rescanned_slabs,
                    entries,
                    ..Default::default()
                },
            )
        };
        assert_eq!(
            line(0, 0),
            "The Cayenne disk cache at '/srv/.spice/data/cache/objects' opened empty"
        );
        assert_eq!(
            line(0, 1),
            "The Cayenne disk cache at '/srv/.spice/data/cache/objects' opened from its slab indexes alone, with 1 block"
        );
        assert_eq!(
            line(0, 42),
            "The Cayenne disk cache at '/srv/.spice/data/cache/objects' opened from its slab indexes alone, with 42 blocks"
        );
        assert_eq!(
            line(1, 0),
            "The Cayenne disk cache at '/srv/.spice/data/cache/objects' rescanned 1 slab that had no index, as after a stop that did not close it, and opened with 0 blocks"
        );
        assert_eq!(
            line(3, 42),
            "The Cayenne disk cache at '/srv/.spice/data/cache/objects' rescanned 3 slabs that had no index, as after a stop that did not close it, and opened with 42 blocks"
        );
    }

    /// The lines for an opened cache, each checked against the spec's
    /// example text.
    #[test]
    fn opened_message_names_the_budget_basis_and_a_full_volume() {
        const TIB: u64 = 1 << 40;
        // Sizes that print as the spec's examples (sizes are truncated).
        let tib_1_6 = TIB * 8 / 5 + 1;
        let space = |total, available| Some(object_store_cache::Space { total, available });
        let dir = Path::new("/srv/.spice/data/cache/objects");
        let location = "s3://bucket/state/";
        let see = " See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        let roomy = space(4 * TIB, 3 * TIB);
        let cases = [
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    tib_1_6,
                    DiskCacheBasis::HalfOfVolume,
                    tib_1_6,
                    roomy,
                    Some(64 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': up to 1.6 TiB, half of its volume. Set `runtime.params.cayenne_disk_cache_mb` to change the size, or `cayenne_disk_cache_path` to use another disk.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    8 * GIB,
                    DiskCacheBasis::EighthOfMemory,
                    8 * GIB,
                    roomy,
                    Some(64 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': up to 8.0 GiB, an eighth of memory, because in a container the volume Spice sees can be larger than its storage limit. Set `runtime.params.cayenne_disk_cache_mb` to change it.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    8 * GIB,
                    DiskCacheBasis::EighthOfMemoryUnderMemoryLimit,
                    8 * GIB,
                    roomy,
                    Some(64 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': up to 8.0 GiB, an eighth of memory, because Spice runs under a memory limit, as in a container, where the volume it sees can be larger than its storage limit. Set `runtime.params.cayenne_disk_cache_mb` to change it.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    Path::new("/mnt/nvme/spice-cache"),
                    170 * GIB,
                    DiskCacheBasis::MostOfVolume,
                    170 * GIB,
                    space(200 * GIB, 199 * GIB),
                    Some(30 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/mnt/nvme/spice-cache': up to 170.0 GiB, most of its volume. Set `runtime.params.cayenne_disk_cache_mb` to limit it.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    2 * GIB,
                    DiskCacheBasis::Configured,
                    2 * GIB,
                    None,
                    None,
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': up to 2.0 GiB, set by `runtime.params.cayenne_disk_cache_mb`.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    tib_1_6,
                    DiskCacheBasis::HalfOfVolume,
                    512 * MIB,
                    space(4 * TIB, 64 * GIB + GIB / 2),
                    Some(64 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': 512 MiB of its 1.6 TiB budget (half of its volume), as the cache leaves 64.0 GiB free on its volume (64.5 GiB free now).",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    tib_1_6,
                    DiskCacheBasis::HalfOfVolume,
                    0,
                    space(4 * TIB, 36 * GIB),
                    Some(64 * GIB),
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' has no room: '/srv/.spice/data/cache/objects' has 36.0 GiB free, below the 64.0 GiB the cache leaves free on its volume, so every read of Cayenne data goes to the object store until space frees up. Free space on that volume, point `runtime.params.cayenne_disk_cache_path` at a disk with room, or set `runtime.params.cayenne_disk_cache_mb` to 0 to turn the cache off.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    dir,
                    8 * GIB,
                    DiskCacheBasis::EighthOfMemoryVolumeUnknown,
                    8 * GIB,
                    None,
                    None,
                ),
                "The Cayenne disk cache for data in 's3://bucket/state/' is on at '/srv/.spice/data/cache/objects': up to 8.0 GiB, an eighth of memory, because the size of its volume could not be read. Set `runtime.params.cayenne_disk_cache_mb` to change it.",
            ),
        ];
        for (got, spec) in cases {
            assert_eq!(got, format!("{spec}{see}"));
        }
    }
}
