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

//! The process-wide Cayenne warm tier, a node disk cache of the Cayenne data
//! in an `s3://` `runtime.state.location`: deciding on it from
//! `runtime.params` while the runtime is built, and opening it when the first
//! object-native catalog needs it. Its log lines keep the `runtime::builder`
//! target spiced enables by default.

use std::collections::HashMap;
use std::sync::Arc;

use cayenne::{CAYENNE_DOCS_URL as CAYENNE_DOCS, CAYENNE_VNEXT_PARAM};
use data_accelerator_api::storage::DiskCacheMount;
use runtime_component::ClusterRole;

/// The warm tier's size in MiB for Cayenne data in an `s3://`
/// `runtime.state.location`; `0` makes it hold nothing. Unset, the size comes
/// from the warm directory's volume ([`budget_for_mount`]).
const CAYENNE_WARM_TIER_MB_PARAM: &str = "cayenne_warm_tier_mb";
/// The directory the warm tier keeps its files in; unset, it is
/// `<data dir>/warm`. A relative path is against the working directory.
const CAYENNE_WARM_TIER_PATH_PARAM: &str = "cayenne_warm_tier_path";
/// Expert tuning: the size in MiB of each file under the warm tier's
/// `blocks/slabs/`, a whole number from 2 to an eighth of the warm tier's
/// size. Unset, the size is automatic.
const CAYENNE_WARM_TIER_BLOCKS_FILE_SIZE_MB_PARAM: &str = "cayenne_warm_tier_blocks_file_size_mb";
/// The pod's ephemeral-storage limit in bytes, set by the deployment. Only a
/// warm directory on a container's root filesystem or an `emptyDir` is sized
/// from it. Set it only when the pod has an ephemeral-storage limit: for a
/// container without one, the Kubernetes downward API reports the node's
/// allocatable storage. The Helm chart sets it only when the limit is set.
const EPHEMERAL_STORAGE_LIMIT_ENV: &str = "SPICE_EPHEMERAL_STORAGE_LIMIT_BYTES";

/// Decides on the warm tier from the runtime's settings and this process's
/// data directory, working directory, memory, container signals and declared
/// storage limit, and registers that decision with Cayenne.
pub(crate) fn install(
    params: &HashMap<String, String>,
    state: Option<&spicepod::component::runtime::RuntimeState>,
    cluster_role: Option<&ClusterRole>,
) {
    let raw = std::env::var_os(EPHEMERAL_STORAGE_LIMIT_ENV);
    let storage_limit =
        parse_ephemeral_storage_limit(raw.as_ref().map(|raw| raw.to_string_lossy()).as_deref());
    let decision = disk_cache_decision(
        params,
        state,
        cluster_role,
        std::path::Path::new(&data_accelerator_api::spice_data_base_path()),
        &std::env::current_dir().unwrap_or_default(),
        SizingInputs {
            total_memory: runtime_resources::get_total_memory(),
            container: container_signal(),
            storage_limit: storage_limit.clone().unwrap_or(None),
        },
    );
    register_disk_cache_decision(decision, storage_limit.err());
}

/// Whether the budget for `mount` comes from a declared storage limit, as
/// [`budget_for_mount`] decides: in a container, with no size configured, on
/// the container's root filesystem or a Kubernetes `emptyDir`.
fn storage_limit_consulted(
    budget: DiskCacheBudget,
    sizing: SizingInputs,
    mount: Option<&DiskCacheMount>,
) -> bool {
    let container = sizing.container;
    if !container.in_container() || matches!(budget, DiskCacheBudget::Configured(_)) {
        return false;
    }
    match mount {
        Some(DiskCacheMount::EmptyDir) => true,
        Some(DiskCacheMount::Root { fstype }) => {
            container == ContainerSignal::Runtime || is_container_image_fstype(fstype)
        }
        None | Some(DiskCacheMount::Mounted) => false,
    }
}

/// The WARN line for a declared storage limit, `unparsable`, that is not a
/// number of bytes, where the size rule would have used it: the warm tier is
/// sized as if none were declared.
fn storage_limit_ignored_warning(
    location: &str,
    unparsable: Option<&str>,
    budget: DiskCacheBudget,
    sizing: SizingInputs,
    mount: Option<&DiskCacheMount>,
) -> Option<String> {
    let value = unparsable?;
    storage_limit_consulted(budget, sizing, mount).then(|| {
        format!(
            "The Cayenne warm tier for '{location}' ignores `{EPHEMERAL_STORAGE_LIMIT_ENV}`: '{value}' is not a number of bytes, so the warm tier is sized as if no storage limit were declared. Set it to the pod's ephemeral-storage limit in bytes, as the Helm chart does, or unset it. See: {CAYENNE_DOCS}"
        )
    })
}

/// The storage limit `raw` declares, in bytes: `None` when it is unset, empty
/// or `0`; `Err` with the value when it is not a whole number of bytes.
fn parse_ephemeral_storage_limit(raw: Option<&str>) -> Result<Option<u64>, String> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    match raw.parse::<u64>() {
        Ok(0) => Ok(None),
        Ok(bytes) => Ok(Some(bytes)),
        Err(_) => Err(raw.to_string()),
    }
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

/// The warm tier's memory share: an eighth of `total_memory`, clamped to
/// [2 GiB, 16 GiB].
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
    /// True for any signal: the warm directory's mount then decides the size.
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

/// What the process tells about the warm tier's size beyond its settings,
/// read once at start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SizingInputs {
    total_memory: u64,
    container: ContainerSignal,
    /// The pod's declared ephemeral-storage limit in bytes
    /// ([`EPHEMERAL_STORAGE_LIMIT_ENV`]).
    storage_limit: Option<u64>,
}

/// How the warm tier's budget is chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCacheBudget {
    /// `runtime.params.cayenne_warm_tier_mb`, in bytes, on any mount.
    Configured(u64),
    /// `runtime.params.cayenne_warm_tier_path` without a size: the whole
    /// volume less the free-space reserve.
    MostOfVolume,
    /// Neither setting: half the volume.
    HalfOfVolume,
    /// In a container, on its root filesystem or an `emptyDir`: half of the
    /// pod's declared ephemeral-storage limit, whose bytes this holds.
    HalfOfStorageLimit(u64),
    /// In a container, on its root filesystem or an `emptyDir` with no
    /// storage limit declared and only the path set: an eighth of memory, in
    /// bytes.
    EighthOfMemory(u64),
}

/// Where the budget the warm tier opened with came from, for its log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCacheBasis {
    Configured,
    MostOfVolume,
    HalfOfVolume,
    /// Half of the pod's ephemeral-storage limit of this many bytes.
    HalfOfStorageLimit(u64),
    /// In a container, on the node's disk with no storage limit declared.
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
            Self::Configured => format!("set by `runtime.params.{CAYENNE_WARM_TIER_MB_PARAM}`"),
            Self::MostOfVolume => "most of its volume".to_string(),
            Self::HalfOfVolume => "half of its volume".to_string(),
            Self::HalfOfStorageLimit(limit) => format!(
                "half of this pod's {} ephemeral-storage limit",
                format_bytes(limit)
            ),
            Self::EighthOfMemory
            | Self::EighthOfMemoryUnderMemoryLimit
            | Self::EighthOfMemoryVolumeUnknown => "an eighth of memory".to_string(),
        }
    }

    /// What follows "holds up to <size> at '<dir>', " in the line for a warm
    /// tier that holds data.
    fn holds_data_tail(self) -> String {
        let mb = CAYENNE_WARM_TIER_MB_PARAM;
        match self {
            Self::Configured => format!("set by `runtime.params.{mb}`."),
            Self::MostOfVolume => {
                format!("most of its volume. Set `runtime.params.{mb}` to limit it.")
            }
            Self::HalfOfVolume => format!(
                "half of its volume. Set `runtime.params.{mb}` to change the size, or `{CAYENNE_WARM_TIER_PATH_PARAM}` to use another disk."
            ),
            Self::HalfOfStorageLimit(_) => format!(
                "{}. Set `runtime.params.{mb}` to change it.",
                self.describe()
            ),
            Self::EighthOfMemory => format!(
                "an eighth of memory, because in a container the volume Spice sees can be larger than its storage limit and no limit is declared for this pod. Set `runtime.params.{mb}` to change it."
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
/// room above its reserve opens a warm tier that reports no room.
fn disk_cache_budget_bytes(
    budget: DiskCacheBudget,
    volume_total: Option<u64>,
    sizing: SizingInputs,
) -> (u64, DiskCacheBasis) {
    const MIB: u64 = 1 << 20;
    let memory = || {
        (
            disk_cache_default_budget_bytes(sizing.total_memory),
            DiskCacheBasis::EighthOfMemoryVolumeUnknown,
        )
    };
    let under_memory_limit = sizing.container == ContainerSignal::MemoryLimit;
    let (bytes, basis) = match (budget, volume_total) {
        (DiskCacheBudget::Configured(bytes), _) => (bytes, DiskCacheBasis::Configured),
        (DiskCacheBudget::HalfOfStorageLimit(limit), _) => {
            (limit / 2, DiskCacheBasis::HalfOfStorageLimit(limit))
        }
        (DiskCacheBudget::EighthOfMemory(bytes), _) if under_memory_limit => {
            (bytes, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit)
        }
        (DiskCacheBudget::EighthOfMemory(bytes), _) => (bytes, DiskCacheBasis::EighthOfMemory),
        (DiskCacheBudget::MostOfVolume, Some(total)) => (
            total.saturating_sub(object_store_cache::volume_floor_bytes(
                total,
                sizing.container.uncapped_reserve(),
            )),
            DiskCacheBasis::MostOfVolume,
        ),
        (DiskCacheBudget::HalfOfVolume, Some(total)) => (total / 2, DiskCacheBasis::HalfOfVolume),
        (DiskCacheBudget::MostOfVolume | DiskCacheBudget::HalfOfVolume, None) => memory(),
    };
    (bytes.max(MIB), basis)
}

/// The budget once the warm directory's mount is known, or, when the warm
/// tier holds nothing, the volume as its INFO line names it. Outside a
/// container, and for a configured size, the mount changes nothing. In a
/// container, the container's root filesystem and a Kubernetes `emptyDir`
/// report the node's disk, not the pod's storage limit: there the warm tier
/// takes half of the declared limit, and with none declared holds nothing by
/// default, or takes the memory share for a path. The mount at `/` is the
/// container's root only when it is an image filesystem or a container
/// runtime left its mark: under a memory limit alone it is a host's or VM's
/// own disk. A mount of its own, or an unknown one (not Linux), keeps the
/// budget.
fn budget_for_mount(
    budget: DiskCacheBudget,
    sizing: SizingInputs,
    mount: Option<&DiskCacheMount>,
) -> Result<DiskCacheBudget, String> {
    let container = sizing.container;
    if !container.in_container() || matches!(budget, DiskCacheBudget::Configured(_)) {
        return Ok(budget);
    }
    let node_disk = match mount {
        Some(DiskCacheMount::Root { fstype })
            if container == ContainerSignal::Runtime || is_container_image_fstype(fstype) =>
        {
            format!("on the container's root filesystem ({fstype})")
        }
        None | Some(DiskCacheMount::Mounted | DiskCacheMount::Root { .. }) => return Ok(budget),
        Some(DiskCacheMount::EmptyDir) => "on a Kubernetes emptyDir volume".to_string(),
    };
    match (sizing.storage_limit, budget) {
        (Some(limit), _) => Ok(DiskCacheBudget::HalfOfStorageLimit(limit)),
        (None, DiskCacheBudget::MostOfVolume) => Ok(DiskCacheBudget::EighthOfMemory(
            disk_cache_default_budget_bytes(sizing.total_memory),
        )),
        // Neither setting: the default holds nothing.
        (None, _) => Err(node_disk),
    }
}

/// What this process does about the warm tier.
#[derive(Debug, PartialEq, Eq)]
enum DiskCacheDecision {
    /// The warm tier does not apply and no warm tier setting was given, or
    /// only a size of `0`: nothing is reported.
    NotApplicable,
    /// The warm tier does not apply, but a warm tier setting was given, which
    /// has no effect: the WARN line.
    NotApplicableWarning(String),
    /// The warm tier applies but holds nothing, for a reason its settings
    /// give: the line, and whether it is a WARN, logged now, rather than an
    /// INFO, logged when the first object-native catalog is created.
    HoldsNothing { message: String, warn: bool },
    /// Open a warm tier sized by `budget` in `dir` for the Cayenne data in
    /// `location`; `dir` is `runtime.params.cayenne_warm_tier_path` when
    /// `dir_configured`.
    Open {
        location: String,
        dir: std::path::PathBuf,
        dir_configured: bool,
        budget: DiskCacheBudget,
        sizing: SizingInputs,
        /// `runtime.params.cayenne_warm_tier_blocks_file_size_mb`, unparsed.
        file_size_mb: Option<String>,
    },
}

/// The warm tier settings the user gave, as the subject of a not-in-use line
/// ("... is set") and as the fix that undoes them ("remove ..."); `None` when
/// neither was given.
fn disk_cache_settings_given(mb: bool, path: bool) -> Option<(String, String)> {
    let mb_param = CAYENNE_WARM_TIER_MB_PARAM;
    let path_param = CAYENNE_WARM_TIER_PATH_PARAM;
    match (mb, path) {
        (false, false) => None,
        (true, false) => Some((
            format!("`runtime.params.{mb_param}` is set"),
            format!("remove `{mb_param}`"),
        )),
        (false, true) => Some((
            format!("`runtime.params.{path_param}` is set"),
            format!("remove `{path_param}`"),
        )),
        (true, true) => Some((
            format!("`runtime.params.{mb_param}` and `{path_param}` are set"),
            format!("remove `{mb_param}` and `{path_param}`"),
        )),
    }
}

/// The warm tier holds copies of the Cayenne data files in an `s3://`
/// `runtime.state.location`, which is where `cayenne_vnext: enabled` keeps
/// them outside a cluster; anywhere else it does not apply. It is opened when
/// the first object-native catalog gives it something to serve, sized by
/// [`DiskCacheBudget`] (`0` in `runtime.params.cayenne_warm_tier_mb` makes it
/// hold nothing); `dir` is `runtime.params.cayenne_warm_tier_path` (relative
/// to `working_dir`), else `warm` under `data_dir`, the Spice data directory.
fn disk_cache_decision(
    params: &HashMap<String, String>,
    state: Option<&spicepod::component::runtime::RuntimeState>,
    cluster_role: Option<&ClusterRole>,
    data_dir: &std::path::Path,
    working_dir: &std::path::Path,
    sizing: SizingInputs,
) -> DiskCacheDecision {
    const MIB: u64 = 1 << 20;
    let configured_mb = params.get(CAYENNE_WARM_TIER_MB_PARAM);
    let configured_path = params.get(CAYENNE_WARM_TIER_PATH_PARAM);
    // Where the warm tier does not apply it is silent, unless a setting of it
    // was given: that setting has no effect. A size of `0` alone asks for no
    // warm tier, which is what happens.
    let zero_size_alone = configured_path.is_none()
        && configured_mb.is_some_and(|raw| raw.trim().parse::<u64>() == Ok(0));
    let not_applicable = |message: &dyn Fn(&str, &str) -> String| match disk_cache_settings_given(
        configured_mb.is_some() && !zero_size_alone,
        configured_path.is_some(),
    ) {
        None => DiskCacheDecision::NotApplicable,
        Some((subject, remove)) => DiskCacheDecision::NotApplicableWarning(format!(
            "The Cayenne warm tier is not in use: {} See: {CAYENNE_DOCS}",
            message(&subject, &remove)
        )),
    };
    // An invalid value is reported by the accelerator, which refuses it.
    if !matches!(cayenne::vnext_enabled(params), Ok(true)) {
        return not_applicable(&|subject, remove| {
            format!(
                "{subject}, but the warm tier holds only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.{CAYENNE_VNEXT_PARAM}: enabled`, so every read of Cayenne data goes to its local files. Enable `{CAYENNE_VNEXT_PARAM}`, or {remove}."
            )
        });
    }
    if cluster_role.is_some() {
        return not_applicable(&|subject, remove| {
            format!(
                "{subject}, but a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the warm tier to hold. {}.",
                capitalized(remove)
            )
        });
    }
    let Some(location) = state.map(|state| state.location.clone()) else {
        return not_applicable(&|subject, remove| {
            format!(
                "{subject}, but `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the warm tier to hold. Set `runtime.state.location` to an `s3://` location, or {remove}."
            )
        });
    };
    let scheme = url::Url::parse(&location)
        .map(|url| url.scheme().to_string())
        .unwrap_or_default();
    if scheme != "s3" {
        return not_applicable(&|subject, remove| {
            format!(
                "{subject}, but `runtime.state.location` '{location}' is not an `s3://` location, and the warm tier holds only data in S3. Move `runtime.state.location` to S3, or {remove}."
            )
        });
    }
    let configured_dir = match configured_path {
        None => None,
        Some(raw) if raw.trim().is_empty() => {
            return DiskCacheDecision::HoldsNothing {
                message: disk_cache_empty_path_message(&location),
                warn: true,
            };
        }
        Some(raw) => Some(working_dir.join(raw)),
    };
    let dir_configured = configured_dir.is_some();
    let budget = match configured_mb {
        None if dir_configured => DiskCacheBudget::MostOfVolume,
        None => DiskCacheBudget::HalfOfVolume,
        Some(raw) => match raw.trim().parse::<u64>() {
            // The path cannot be honoured: a WARN.
            Ok(0) if dir_configured => {
                return DiskCacheDecision::HoldsNothing {
                    message: disk_cache_path_with_zero_message(&location),
                    warn: true,
                };
            }
            Ok(0) => {
                return DiskCacheDecision::HoldsNothing {
                    message: disk_cache_zero_size_message(&location),
                    warn: false,
                };
            }
            Ok(mb) => DiskCacheBudget::Configured(mb.saturating_mul(MIB)),
            Err(_) => {
                return DiskCacheDecision::HoldsNothing {
                    message: disk_cache_invalid_size_message(&location, raw),
                    warn: true,
                };
            }
        },
    };
    let dir = configured_dir.unwrap_or_else(|| data_dir.join("warm"));
    DiskCacheDecision::Open {
        location,
        dir,
        dir_configured,
        budget,
        sizing,
        file_size_mb: params
            .get(CAYENNE_WARM_TIER_BLOCKS_FILE_SIZE_MB_PARAM)
            .cloned(),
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

/// Creates the configured warm directory and its parents if missing.
fn create_disk_cache_dir(dir: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    if std::fs::metadata(dir)?.is_dir() {
        Ok(())
    } else {
        Err(std::io::Error::other("not a directory"))
    }
}

/// What the checks of the warm directory found before the warm tier opens.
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
/// when the warm tier may live there, reads the volume's total size from
/// `dir` or its nearest existing ancestor (the default directory may not
/// exist yet). Blocking: one call does all three.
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

/// The WARN line for an empty `runtime.params.cayenne_warm_tier_path`.
fn disk_cache_empty_path_message(location: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}` is empty, so every read of Cayenne data that misses memory goes to the object store. Set it to a directory on a local disk, or remove it to use the data directory. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for `runtime.params.cayenne_warm_tier_path` set while
/// `runtime.params.cayenne_warm_tier_mb` is `0`.
fn disk_cache_path_with_zero_message(location: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}` is set, but `runtime.params.{CAYENNE_WARM_TIER_MB_PARAM}` is 0, so every read of Cayenne data that misses memory goes to the object store. Set `{CAYENNE_WARM_TIER_MB_PARAM}` above 0 to use the warm tier, or remove `{CAYENNE_WARM_TIER_PATH_PARAM}`. See: {CAYENNE_DOCS}"
    )
}

/// The INFO line for `runtime.params.cayenne_warm_tier_mb` set to `0`.
fn disk_cache_zero_size_message(location: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: `runtime.params.{CAYENNE_WARM_TIER_MB_PARAM}` is 0, so every read of Cayenne data that misses memory goes to the object store. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for a `runtime.params.cayenne_warm_tier_mb` that is not a
/// number of MiB.
fn disk_cache_invalid_size_message(location: &str, value: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: `runtime.params.{CAYENNE_WARM_TIER_MB_PARAM}` is '{value}', not a number of MiB, so every read of Cayenne data that misses memory goes to the object store. Set it to the most MiB the warm tier may use, or remove it for an automatic size. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for a `runtime.params.cayenne_warm_tier_path` that could not
/// be created or is not a directory.
fn disk_cache_unusable_path_message(
    location: &str,
    dir: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}` '{}' could not be created or is not a directory, so every read of Cayenne data that misses memory goes to the object store. Set it to a directory on a local disk Spice can write, or remove it to use the data directory. Cause: {cause}. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The INFO line for a platform the warm tier does not support, with no warm
/// tier setting given.
fn disk_cache_unsupported_platform_message(location: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: it is not supported on this platform, so every read of Cayenne data that misses memory goes to the object store. See: {CAYENNE_DOCS}"
    )
}

/// The WARN line for a warm directory another warm tier holds.
fn disk_cache_locked_message(location: &str, dir: &std::path::Path) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: another warm tier, in this or another process, uses '{}', so every read of Cayenne data that misses memory goes to the object store. Give each Spice process its own data directory, or set `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}`. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The WARN line for a warm tier that failed to open.
fn disk_cache_open_failed_message(
    location: &str,
    dir: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: failed to open it at '{}', so every read of Cayenne data that misses memory goes to the object store. Cause: {cause}. See: {CAYENNE_DOCS}",
        dir.display()
    )
}

/// The folder a failed open names: the blocks folder when the error is an I/O
/// failure inside it, otherwise the tier's root (the root, its lock file).
fn disk_cache_failed_folder(
    root: &std::path::Path,
    error: &object_store_cache::Error,
) -> std::path::PathBuf {
    let blocks = root.join(object_store_cache::BLOCKS_DIR);
    match error {
        object_store_cache::Error::Io { path, .. } if path.starts_with(&blocks) => blocks,
        _ => root.to_path_buf(),
    }
}

/// The WARN line for a warm tier whose files could not be read or written at
/// open; they are kept, so the next start tries again. `dir` is the tier's
/// root and `files` the folder (see `disk_cache_failed_folder`) to delete.
fn disk_cache_files_failed_message(
    location: &str,
    dir: &std::path::Path,
    files: &std::path::Path,
    cause: &dyn std::fmt::Display,
) -> String {
    let (dir, files) = (dir.display(), files.display());
    format!(
        "The Cayenne warm tier for '{location}' holds nothing for this run: failed to open its files at '{files}', so every read of Cayenne data that misses memory goes to the object store. Check the disk that holds '{dir}', or delete '{files}' to start the warm tier empty. Cause: {cause}. See: {CAYENNE_DOCS}"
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

/// The INFO line for a warm tier opened in `dir` with `capacity` bytes of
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
            "The Cayenne warm tier for '{location}' holds nothing: '{dir}' has {} free, below the {} the warm tier leaves free on its volume, so every read of Cayenne data that misses memory goes to the object store until space frees up. Free space on that volume, or point `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}` at a disk with room. See: {CAYENNE_DOCS}",
            format_bytes(space.available),
            format_bytes(reserve),
        ),
        (Some(space), Some(reserve)) if capacity < budget_bytes => format!(
            "The Cayenne warm tier for '{location}' holds up to {} at '{dir}', below its {} size ({basis}), as it leaves {} free on its volume ({} free now). See: {CAYENNE_DOCS}",
            format_bytes(capacity),
            format_bytes(budget_bytes),
            format_bytes(reserve),
            format_bytes(space.available),
        ),
        _ => format!(
            "The Cayenne warm tier for '{location}' holds up to {} at '{dir}', {} See: {CAYENNE_DOCS}",
            format_bytes(capacity),
            budget.holds_data_tail(),
        ),
    }
}

/// The DEBUG line saying how the warm tier in `dir` rebuilt its index: from
/// the slab indexes alone, which a clean shutdown leaves, or by also scanning
/// the slabs that have none, as after a crash. A warm tier with nothing to
/// read back, as on its first open, opens empty.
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
        (0, 0) => format!("The Cayenne warm tier at '{dir}' opened empty"),
        (0, _) => format!(
            "The Cayenne warm tier at '{dir}' opened from its slab indexes alone, with {blocks}"
        ),
        (rescanned, _) => format!(
            "The Cayenne warm tier at '{dir}' rescanned {} that had no index, as after a stop that did not close it, and opened with {blocks}",
            plural(rescanned, "slab", "slabs")
        ),
    }
}

/// The line for a warm tier in `dir` that holds nothing because of its
/// volume.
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
            "a warm tier there takes memory queries need",
        ),
        DiskCacheVolumeRefusal::Remote { fstype } => (
            format!("on a network or remote filesystem ({fstype})"),
            "a warm tier there is no faster than the object store",
        ),
    };
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: '{dir}' is {volume}, and {why}, so every read of Cayenne data that misses memory goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.{CAYENNE_WARM_TIER_PATH_PARAM}` to one. See: {CAYENNE_DOCS}"
    )
}

/// The INFO line for the default warm tier, which holds nothing in a
/// container whose `dir` is `volume`, on the node's disk (the container's
/// root filesystem or an `emptyDir`), with no storage limit declared.
fn disk_cache_node_disk_message(location: &str, dir: &std::path::Path, volume: &str) -> String {
    let dir = dir.display();
    format!(
        "The Cayenne warm tier for '{location}' holds nothing: '{dir}' is {volume}, whose free space is the node's disk, and no storage limit is declared for this pod, so every read of Cayenne data that misses memory goes to the object store. Set an ephemeral-storage limit on the pod (the Helm chart passes it to Spice), mount a volume at '{dir}', or set `runtime.params.{CAYENNE_WARM_TIER_MB_PARAM}` to the most MiB the warm tier may use here. See: {CAYENNE_DOCS}"
    )
}

/// What the volume-type probe of `dir` means for the warm tier: when it holds
/// nothing, the line to log and whether it is a warning; `None` when it may
/// open. A volume whose type is unknown may be tmpfs or remote, so the warm
/// tier then holds nothing.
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

/// What the checks of the warm directory `dir` mean for the warm tier: the
/// budget in bytes and its basis to open it with, or the line to log when it
/// holds nothing and whether that line is a warning.
fn disk_cache_open_budget(
    location: &str,
    dir: &std::path::Path,
    explicit: bool,
    budget: DiskCacheBudget,
    sizing: SizingInputs,
    checked: DiskCacheVolumeChecked,
) -> Result<(u64, DiskCacheBasis), (bool, String)> {
    if let Some(nothing) = disk_cache_volume_verdict(location, dir, explicit, checked.refusal) {
        return Err(nothing);
    }
    let budget = budget_for_mount(budget, sizing, checked.mount.as_ref())
        .map_err(|volume| (false, disk_cache_node_disk_message(location, dir, &volume)))?;
    Ok(disk_cache_budget_bytes(budget, checked.total, sizing))
}

/// Register what the first object-native catalog does about the warm tier,
/// reporting the WARN lines decided at startup immediately.
/// `unparsable_storage_limit` is a declared storage limit that is not a
/// number of bytes, which the open reports where it would have been used.
fn register_disk_cache_decision(
    decision: DiskCacheDecision,
    unparsable_storage_limit: Option<String>,
) {
    let registered = match decision {
        DiskCacheDecision::NotApplicable => true,
        DiskCacheDecision::NotApplicableWarning(warning) => {
            tracing::warn!(target: "runtime::builder", "{warning}");
            true
        }
        DiskCacheDecision::HoldsNothing {
            message,
            warn: true,
        } => {
            tracing::warn!(target: "runtime::builder", "{message}");
            cayenne::disk_cache::register_holds_nothing()
        }
        DiskCacheDecision::HoldsNothing {
            message,
            warn: false,
        } => cayenne::disk_cache::register_deferred_info(message),
        DiskCacheDecision::Open {
            location,
            dir,
            dir_configured,
            budget,
            sizing,
            file_size_mb,
        } => cayenne::disk_cache::register_opener(move || {
            open_disk_cache(
                location,
                dir,
                dir_configured,
                budget,
                sizing,
                unparsable_storage_limit,
                file_size_mb,
            )
        }),
    };
    if !registered {
        tracing::debug!(target: "runtime::builder",
            "The Cayenne warm tier already has a process-wide decision; keeping it"
        );
    }
}

/// The configuration `open_disk_cache` opens the warm tier with.
fn node_cache_config(
    dir: std::path::PathBuf,
    budget_bytes: u64,
    volume: Arc<dyn object_store_cache::VolumeSpace>,
    container: ContainerSignal,
    file_bytes: Option<u64>,
) -> object_store_cache::NodeCacheConfig {
    object_store_cache::NodeCacheConfig {
        dir,
        budget_bytes,
        volume,
        in_container: container.uncapped_reserve(),
        file_bytes,
    }
}

/// The size in bytes for the warm tier's slab files that `raw`, the value of
/// `runtime.params.cayenne_warm_tier_blocks_file_size_mb`, asks for in a warm
/// tier of `budget_bytes`: `Ok(None)` when unset (the automatic size), and
/// `Err` with the WARN line when it is not a whole number of MiB from 2 to an
/// eighth of the budget.
fn blocks_file_bytes(
    location: &str,
    raw: Option<&str>,
    budget_bytes: u64,
) -> Result<Option<u64>, String> {
    const MIB: u64 = 1 << 20;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let max = budget_bytes / MIB / 8;
    match raw.trim().parse::<u64>() {
        Ok(mb) if (2..=max).contains(&mb) => Ok(Some(mb * MIB)),
        _ => Err(blocks_file_size_ignored_message(
            location,
            raw,
            max,
            object_store_cache::default_file_bytes(budget_bytes),
        )),
    }
}

/// The WARN line for a `runtime.params.cayenne_warm_tier_blocks_file_size_mb`
/// outside `2..=max` MiB or not a whole number; `auto_bytes` is the size the
/// warm tier uses instead.
fn blocks_file_size_ignored_message(
    location: &str,
    value: &str,
    max: u64,
    auto_bytes: u64,
) -> String {
    const MIB: u64 = 1 << 20;
    let tenths = auto_bytes.saturating_mul(10) / MIB;
    let auto = format!("{}.{}", tenths / 10, tenths % 10);
    let auto = auto.strip_suffix(".0").unwrap_or(&auto);
    format!(
        "The Cayenne warm tier for '{location}' ignores `runtime.params.{CAYENNE_WARM_TIER_BLOCKS_FILE_SIZE_MB_PARAM}`: '{value}' is not a whole number of MiB from 2 to {max} (an eighth of `{CAYENNE_WARM_TIER_MB_PARAM}`), so it uses {auto} MiB files. Set a value in that range, or remove it for the automatic size. See: {CAYENNE_DOCS}"
    )
}

/// Open and install the warm tier, reporting why it holds nothing when it
/// cannot be opened. Never fails catalog creation: without the warm tier,
/// reads go to the object store.
async fn open_disk_cache(
    location: String,
    dir: std::path::PathBuf,
    dir_configured: bool,
    budget: DiskCacheBudget,
    sizing: SizingInputs,
    unparsable_storage_limit: Option<String>,
    file_size_mb: Option<String>,
) {
    if cayenne::disk_cache::process_disk_cache().is_some() {
        // A second runtime in one process keeps the first one's open warm tier.
        tracing::debug!(target: "runtime::builder", "The Cayenne warm tier is already open; keeping it");
        return;
    }
    // A setting the user gave that cannot be honoured is a problem to fix.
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
                "the check of the warm tier volume's filesystem type did not finish: {join}"
            )),
            mount: None,
            total: None,
        },
    };
    if matches!(checked.refusal, Ok(None))
        && let Some(warning) = storage_limit_ignored_warning(
            &location,
            unparsable_storage_limit.as_deref(),
            budget,
            sizing,
            checked.mount.as_ref(),
        )
    {
        tracing::warn!(target: "runtime::builder", "{warning}");
    }
    let (budget_bytes, basis) =
        match disk_cache_open_budget(&location, &dir, explicit, budget, sizing, checked) {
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
    let file_bytes = blocks_file_bytes(&location, file_size_mb.as_deref(), budget_bytes)
        .unwrap_or_else(|warning| {
            tracing::warn!(target: "runtime::builder", "{warning}");
            None
        });
    let config = node_cache_config(
        dir.clone(),
        budget_bytes,
        volume,
        sizing.container,
        file_bytes,
    );
    let uncapped_reserve = config.in_container;
    let cache = match object_store_cache::NodeCache::open(config).await {
        Ok(cache) => cache,
        Err(object_store_cache::Error::Locked { .. }) => {
            tracing::warn!(target: "runtime::builder", "{}", disk_cache_locked_message(&location, &dir));
            return;
        }
        Err(object_store_cache::Error::UnsupportedPlatform) if !explicit => {
            tracing::info!(target: "runtime::builder", "{}", disk_cache_unsupported_platform_message(&location));
            return;
        }
        Err(error @ object_store_cache::Error::Io { .. }) => {
            tracing::warn!(target: "runtime::builder",
                "{}",
                disk_cache_files_failed_message(
                    &location,
                    &dir,
                    &disk_cache_failed_folder(&dir, &error),
                    &error
                )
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
    // The space the warm tier measured when it set its capacity, so the
    // line's figures agree.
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
        CAYENNE_VNEXT_PARAM, CAYENNE_WARM_TIER_MB_PARAM, CAYENNE_WARM_TIER_PATH_PARAM, ClusterRole,
        ContainerSignal, DiskCacheBasis, DiskCacheBudget, DiskCacheDecision, DiskCacheMount,
        DiskCacheVolumeChecked, SizingInputs, blocks_file_bytes, budget_for_mount,
        container_signal_from, create_disk_cache_dir, disk_cache_budget_bytes, disk_cache_decision,
        disk_cache_default_budget_bytes, disk_cache_failed_folder, disk_cache_files_failed_message,
        disk_cache_locked_message, disk_cache_node_disk_message, disk_cache_open_budget,
        disk_cache_open_failed_message, disk_cache_opened_message, disk_cache_reopen_message,
        disk_cache_unsupported_platform_message, disk_cache_unusable_path_message,
        disk_cache_volume_refused_message, disk_cache_volume_verdict, format_bytes,
        node_cache_config, parse_ephemeral_storage_limit, storage_limit_ignored_warning,
    };
    use data_accelerator_api::storage::DiskCacheVolumeRefusal;
    use spicepod::component::runtime::RuntimeState;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    const TIB: u64 = 1 << 40;
    /// The total memory the decisions below are made on: its memory share
    /// is 8 GiB.
    const MEMORY: u64 = 64 * GIB;
    /// A declared ephemeral-storage limit: half of it is 10 GiB.
    const LIMIT: u64 = 20 * GIB;
    const HOST: ContainerSignal = ContainerSignal::Absent;
    const RUNTIME: ContainerSignal = ContainerSignal::Runtime;
    const MEMORY_LIMIT: ContainerSignal = ContainerSignal::MemoryLimit;
    const IMAGE_ROOT_LIMIT: ContainerSignal = ContainerSignal::MemoryLimitOnImageRoot;
    const VNEXT: (&str, &str) = (CAYENNE_VNEXT_PARAM, "enabled");
    const SEE: &str = " See: https://spiceai.org/docs/components/data-accelerators/cayenne";

    fn sizing(container: ContainerSignal) -> SizingInputs {
        sizing_with(container, None)
    }

    fn sizing_with(container: ContainerSignal, storage_limit: Option<u64>) -> SizingInputs {
        SizingInputs {
            total_memory: MEMORY,
            container,
            storage_limit,
        }
    }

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

    /// The reserve the warm tier keeps free by signal, on a 4 TiB volume:
    /// 64 GiB (the host maximum) without a runtime mark or an image root
    /// under a memory limit; 15 % of 4 TiB = 614.4 GiB with either.
    #[test]
    fn reserve_has_no_maximum_with_a_runtime_mark_or_a_limit_on_an_image_root() {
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
    /// reserve the warm tier keeps: on a 4 TiB volume 4096 - 64 = 4032 GiB
    /// under a host or a limit on a host root, and 4096 - 614.4 = 3481.6 GiB
    /// (4 TiB less 15 %) with a runtime mark or a limit on an image root.
    #[test]
    fn the_budget_and_the_cache_keep_the_same_reserve() {
        for (signal, expected) in [
            (HOST, 4032 * GIB),
            (MEMORY_LIMIT, 4032 * GIB),
            (IMAGE_ROOT_LIMIT, 4 * TIB - TIB * 4 * 150 / 1000),
            (RUNTIME, 4 * TIB - TIB * 4 * 150 / 1000),
        ] {
            let (bytes, basis) = disk_cache_budget_bytes(
                DiskCacheBudget::MostOfVolume,
                Some(4 * TIB),
                sizing(signal),
            );
            assert_eq!(bytes, expected, "{signal:?}");
            assert_eq!(basis, DiskCacheBasis::MostOfVolume);
        }
    }

    /// The configuration the open path builds carries each signal's reserve:
    /// the warm tier would otherwise keep a different reserve than its budget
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
                PathBuf::from("/warm"),
                GIB,
                Arc::new(object_store_cache::Statvfs),
                signal,
                None,
            );
            assert_eq!(config.in_container, expected, "{signal:?}");
        }
    }

    /// The slab file size in MiB must be a whole number from 2 to an eighth of
    /// the budget; unset keeps the automatic size, and anything else is
    /// reported with the automatic size named.
    #[test]
    fn the_blocks_file_size_is_a_whole_number_of_mib_up_to_an_eighth_of_the_budget() {
        let loc = "s3://bucket/state/";
        let ok = |raw: Option<&str>, budget_mib: u64| blocks_file_bytes(loc, raw, budget_mib * MIB);
        assert_eq!(ok(None, 1024), Ok(None));
        assert_eq!(ok(Some("2"), 1024), Ok(Some(2 * MIB)));
        assert_eq!(ok(Some(" 8 "), 1024), Ok(Some(8 * MIB)));
        assert_eq!(ok(Some("128"), 1024), Ok(Some(128 * MIB)));
        assert_eq!(ok(Some("16"), 128), Ok(Some(16 * MIB)));
        assert_eq!(ok(Some("2"), 16), Ok(Some(2 * MIB)));
        for (raw, budget_mib, max, auto) in [
            ("abc", 1024, 128, "16"),
            ("0", 1024, 128, "16"),
            ("1", 1024, 128, "16"),
            ("129", 1024, 128, "16"),
            ("2.5", 1024, 128, "16"),
            ("", 1024, 128, "16"),
            ("2", 15, 1, "1.8"),
            ("2", 8, 1, "1"),
        ] {
            let message = ok(Some(raw), budget_mib).expect_err(raw);
            assert_eq!(
                message,
                format!(
                    "The Cayenne warm tier for 's3://bucket/state/' ignores `runtime.params.cayenne_warm_tier_blocks_file_size_mb`: '{raw}' is not a whole number of MiB from 2 to {max} (an eighth of `cayenne_warm_tier_mb`), so it uses {auto} MiB files. Set a value in that range, or remove it for the automatic size.{SEE}"
                ),
                "{raw} in {budget_mib} MiB"
            );
        }
    }

    /// `SPICE_EPHEMERAL_STORAGE_LIMIT_BYTES` declares a limit only as a
    /// positive whole number of bytes; unset, empty and `0` declare none, and
    /// anything else is reported as not a number.
    #[test]
    fn the_storage_limit_is_a_positive_number_of_bytes() {
        for (raw, expected) in [
            (None, Ok(None)),
            (Some(""), Ok(None)),
            (Some("  "), Ok(None)),
            (Some("0"), Ok(None)),
            (Some("21474836480"), Ok(Some(LIMIT))),
            (Some(" 21474836480\n"), Ok(Some(LIMIT))),
            (Some("1"), Ok(Some(1))),
            (Some("18446744073709551615"), Ok(Some(u64::MAX))),
            (Some("18446744073709551616"), Err("18446744073709551616")),
            (Some("20Gi"), Err("20Gi")),
            (Some("-1"), Err("-1")),
            (Some("1.5"), Err("1.5")),
            (Some("lots"), Err("lots")),
        ] {
            assert_eq!(
                parse_ephemeral_storage_limit(raw),
                expected.map_err(str::to_string),
                "{raw:?}"
            );
        }
    }

    /// A storage limit that is not a number of bytes is reported where the
    /// size would have come from it: in a container, with no size set, on its
    /// root filesystem or an `emptyDir`. A set size, a host, a volume of its
    /// own and an unknown mount do not read it.
    #[test]
    fn an_unparsable_storage_limit_warns_only_where_it_would_size_the_warm_tier() {
        let location = "s3://bucket/state/";
        let warn = |budget, container, mount: Option<&DiskCacheMount>| {
            storage_limit_ignored_warning(location, Some("20Gi"), budget, sizing(container), mount)
        };
        let expected = "The Cayenne warm tier for 's3://bucket/state/' ignores `SPICE_EPHEMERAL_STORAGE_LIMIT_BYTES`: '20Gi' is not a number of bytes, so the warm tier is sized as if no storage limit were declared. Set it to the pod's ephemeral-storage limit in bytes, as the Helm chart does, or unset it. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        let overlay = overlay_root();
        let ext4 = DiskCacheMount::Root {
            fstype: "ext4".to_string(),
        };
        for budget in [DiskCacheBudget::HalfOfVolume, DiskCacheBudget::MostOfVolume] {
            for (container, mount) in [
                (RUNTIME, Some(&overlay)),
                (RUNTIME, Some(&ext4)),
                (IMAGE_ROOT_LIMIT, Some(&overlay)),
                (MEMORY_LIMIT, Some(&overlay)),
                (RUNTIME, Some(&DiskCacheMount::EmptyDir)),
            ] {
                assert_eq!(
                    warn(budget, container, mount).as_deref(),
                    Some(expected),
                    "{budget:?}, {container:?}, {mount:?}"
                );
            }
            for (container, mount) in [
                (HOST, Some(&overlay)),
                (HOST, Some(&DiskCacheMount::EmptyDir)),
                (HOST, None),
                (RUNTIME, Some(&DiskCacheMount::Mounted)),
                (MEMORY_LIMIT, Some(&ext4)),
                (RUNTIME, None),
                (MEMORY_LIMIT, None),
            ] {
                assert_eq!(
                    warn(budget, container, mount),
                    None,
                    "{budget:?}, {container:?}, {mount:?}"
                );
            }
        }
        assert_eq!(
            warn(DiskCacheBudget::Configured(GIB), RUNTIME, Some(&overlay)),
            None,
            "a set size"
        );
        assert_eq!(
            storage_limit_ignored_warning(
                location,
                None,
                DiskCacheBudget::HalfOfVolume,
                sizing(RUNTIME),
                Some(&overlay)
            ),
            None,
            "a limit that parsed, or none"
        );
    }

    /// With no warm tier setting, a platform the warm tier does not support
    /// gets the INFO line that it holds nothing.
    #[test]
    fn unsupported_platform_line_says_the_warm_tier_holds_nothing() {
        assert_eq!(
            disk_cache_unsupported_platform_message("s3://bucket/state/"),
            "The Cayenne warm tier for 's3://bucket/state/' holds nothing: it is not supported on this platform, so every read of Cayenne data that misses memory goes to the object store. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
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

    /// The decision for `entries` on a host.
    fn decide(
        entries: &[(&str, &str)],
        state: Option<&RuntimeState>,
        role: Option<&ClusterRole>,
    ) -> DiskCacheDecision {
        decide_in(entries, state, role, sizing(HOST))
    }

    fn decide_in(
        entries: &[(&str, &str)],
        state: Option<&RuntimeState>,
        role: Option<&ClusterRole>,
        sizing: SizingInputs,
    ) -> DiskCacheDecision {
        disk_cache_decision(
            &params(entries),
            state,
            role,
            Path::new("/d"),
            Path::new("/work"),
            sizing,
        )
    }

    fn open(dir: &str, dir_configured: bool, budget: DiskCacheBudget) -> DiskCacheDecision {
        open_in(dir, dir_configured, budget, sizing(HOST))
    }

    fn open_in(
        dir: &str,
        dir_configured: bool,
        budget: DiskCacheBudget,
        sizing: SizingInputs,
    ) -> DiskCacheDecision {
        DiskCacheDecision::Open {
            location: "s3://bucket/state/".to_string(),
            dir: PathBuf::from(dir),
            dir_configured,
            budget,
            sizing,
            file_size_mb: None,
        }
    }

    /// The budget the warm tier opens with for these settings, or the volume
    /// its holds-nothing INFO line names, with the warm directory on `mount`
    /// (`None`: no mountinfo, as on macOS).
    fn decide_on(
        entries: &[(&str, &str)],
        sizing: SizingInputs,
        mount: Option<&DiskCacheMount>,
    ) -> Result<DiskCacheBudget, String> {
        let mut entries = entries.to_vec();
        entries.push(VNEXT);
        match decide_in(&entries, Some(&state("s3://bucket/state/")), None, sizing) {
            DiskCacheDecision::Open { budget, .. } => budget_for_mount(budget, sizing, mount),
            other => panic!("expected the warm tier to open, got {other:?}"),
        }
    }

    fn overlay_root() -> DiskCacheMount {
        DiskCacheMount::Root {
            fstype: "overlay".to_string(),
        }
    }

    fn not_in_use(decision: DiskCacheDecision) -> String {
        match decision {
            DiskCacheDecision::NotApplicableWarning(warning) => warning,
            other => panic!("expected a not-in-use warning, got {other:?}"),
        }
    }

    /// The line of a warm tier that holds nothing, and whether it is a WARN.
    fn holds_nothing(decision: DiskCacheDecision) -> (String, bool) {
        match decision {
            DiskCacheDecision::HoldsNothing { message, warn } => (message, warn),
            other => panic!("expected a warm tier that holds nothing, got {other:?}"),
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

    /// With data in S3 and no setting, there is a warm tier: no switch turns
    /// it on.
    #[test]
    fn on_by_default_for_vnext_data_in_s3() {
        let s3 = state("s3://bucket/state/");
        assert_eq!(
            disk_cache_decision(
                &params(&[VNEXT]),
                Some(&s3),
                None,
                Path::new("/srv/.spice/data"),
                Path::new("/work"),
                sizing(HOST),
            ),
            open(
                "/srv/.spice/data/warm",
                false,
                DiskCacheBudget::HalfOfVolume
            )
        );
        assert_eq!(
            decide(
                &[VNEXT, (CAYENNE_WARM_TIER_MB_PARAM, "2048")],
                Some(&s3),
                None
            ),
            open("/d/warm", false, DiskCacheBudget::Configured(2 * GIB))
        );
        // The removed switch is not read.
        for switch in ["enabled", "disabled", "on"] {
            assert_eq!(
                decide(
                    &[VNEXT, ("cayenne_vnext_disk_cache", switch)],
                    Some(&s3),
                    None
                ),
                open("/d/warm", false, DiskCacheBudget::HalfOfVolume),
                "{switch}"
            );
        }
    }

    /// The budget's source before the mount is known: the size when set; the
    /// whole volume less the reserve when only the path is set; otherwise
    /// half the volume, in a container or not, and whatever storage limit is
    /// declared.
    #[test]
    fn budget_source_follows_the_settings() {
        let s3 = state("s3://bucket/state/");
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/mnt/nvme/spice");
        let mb = (CAYENNE_WARM_TIER_MB_PARAM, "512");
        for inputs in [
            sizing(HOST),
            sizing(RUNTIME),
            sizing_with(RUNTIME, Some(LIMIT)),
        ] {
            for (entries, expected) in [
                (
                    &[VNEXT][..],
                    open_in("/d/warm", false, DiskCacheBudget::HalfOfVolume, inputs),
                ),
                (
                    &[VNEXT, path][..],
                    open_in(
                        "/mnt/nvme/spice",
                        true,
                        DiskCacheBudget::MostOfVolume,
                        inputs,
                    ),
                ),
                (
                    &[VNEXT, mb, path][..],
                    open_in(
                        "/mnt/nvme/spice",
                        true,
                        DiskCacheBudget::Configured(512 * MIB),
                        inputs,
                    ),
                ),
                (
                    &[VNEXT, mb][..],
                    open_in(
                        "/d/warm",
                        false,
                        DiskCacheBudget::Configured(512 * MIB),
                        inputs,
                    ),
                ),
            ] {
                assert_eq!(
                    decide_in(entries, Some(&s3), None, inputs),
                    expected,
                    "{entries:?} {inputs:?}"
                );
            }
        }
    }

    /// The budget in bytes: half the volume, or all of it less the reserve
    /// (64 GiB, or 15 % in a container); half of a declared storage limit;
    /// the memory share as it was chosen; and a volume that cannot be read
    /// falls back to the memory share, never more.
    #[test]
    fn budget_bytes_come_from_the_volume_the_limit_or_memory() {
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::HalfOfVolume, Some(TIB), sizing(HOST)),
            (TIB / 2, DiskCacheBasis::HalfOfVolume)
        );
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(TIB), sizing(HOST)),
            (TIB - 64 * GIB, DiskCacheBasis::MostOfVolume)
        );
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(TIB), sizing(RUNTIME)),
            (TIB - TIB * 150 / 1000, DiskCacheBasis::MostOfVolume)
        );
        // A volume smaller than its 4 GiB reserve: the least budget, which
        // opens a warm tier that reports no room.
        assert_eq!(
            disk_cache_budget_bytes(DiskCacheBudget::MostOfVolume, Some(3 * GIB), sizing(HOST)),
            (MIB, DiskCacheBasis::MostOfVolume)
        );
        for budget in [DiskCacheBudget::HalfOfVolume, DiskCacheBudget::MostOfVolume] {
            for signal in [HOST, RUNTIME] {
                assert_eq!(
                    disk_cache_budget_bytes(budget, None, sizing(signal)),
                    (8 * GIB, DiskCacheBasis::EighthOfMemoryVolumeUnknown),
                    "{budget:?} {signal:?}"
                );
            }
        }
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::Configured(2 * GIB),
                Some(TIB),
                sizing(HOST)
            ),
            (2 * GIB, DiskCacheBasis::Configured)
        );
        // Half of the limit, whatever the volume, read or not.
        for total in [Some(TIB), None] {
            assert_eq!(
                disk_cache_budget_bytes(
                    DiskCacheBudget::HalfOfStorageLimit(LIMIT),
                    total,
                    sizing_with(RUNTIME, Some(LIMIT))
                ),
                (10 * GIB, DiskCacheBasis::HalfOfStorageLimit(LIMIT)),
                "{total:?}"
            );
        }
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                None,
                sizing(RUNTIME)
            ),
            (8 * GIB, DiskCacheBasis::EighthOfMemory)
        );
        // A memory limit alone may be a host's, so the line does not say
        // Spice is in a container.
        assert_eq!(
            disk_cache_budget_bytes(
                DiskCacheBudget::EighthOfMemory(8 * GIB),
                None,
                sizing(MEMORY_LIMIT)
            ),
            (8 * GIB, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit)
        );
    }

    /// Every row of the sizing table: where the warm directory is, against
    /// (nothing set, only the path set), with and without a declared storage
    /// limit. `Err` is the volume the holds-nothing INFO line names.
    #[test]
    fn sizing_table() {
        type Row<'a> = (
            &'a str,
            ContainerSignal,
            Option<u64>,
            Option<&'a DiskCacheMount>,
            Result<DiskCacheBudget, String>,
            Result<DiskCacheBudget, String>,
        );
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/scratch/spice");
        let ext4_root = DiskCacheMount::Root {
            fstype: "ext4".to_string(),
        };
        let overlay = overlay_root();
        let eighth = DiskCacheBudget::EighthOfMemory(8 * GIB);
        let half_limit = DiskCacheBudget::HalfOfStorageLimit(LIMIT);
        let half = Ok(DiskCacheBudget::HalfOfVolume);
        let most = Ok(DiskCacheBudget::MostOfVolume);
        let on_root = Err("on the container's root filesystem (overlay)".to_string());
        let on_empty_dir = Err("on a Kubernetes emptyDir volume".to_string());
        let rows: [Row; 17] = [
            // Not in a container: the mount and the limit change nothing.
            (
                "host, no mountinfo",
                HOST,
                None,
                None,
                half.clone(),
                most.clone(),
            ),
            (
                "host, ext4 root",
                HOST,
                None,
                Some(&ext4_root),
                half.clone(),
                most.clone(),
            ),
            (
                "host, overlay root",
                HOST,
                None,
                Some(&overlay),
                half.clone(),
                most.clone(),
            ),
            (
                "host, mounted",
                HOST,
                None,
                Some(&DiskCacheMount::Mounted),
                half.clone(),
                most.clone(),
            ),
            (
                "host, limit",
                HOST,
                Some(LIMIT),
                Some(&overlay),
                half.clone(),
                most.clone(),
            ),
            (
                "host, limit, no mountinfo",
                HOST,
                Some(LIMIT),
                None,
                half.clone(),
                most.clone(),
            ),
            // In a container, on a volume of its own: half the volume, and
            // the limit changes nothing.
            (
                "container, mounted",
                RUNTIME,
                None,
                Some(&DiskCacheMount::Mounted),
                half.clone(),
                most.clone(),
            ),
            (
                "container, mounted, limit",
                RUNTIME,
                Some(LIMIT),
                Some(&DiskCacheMount::Mounted),
                half.clone(),
                most.clone(),
            ),
            (
                "memory limit, ext4 root",
                MEMORY_LIMIT,
                None,
                Some(&ext4_root),
                half.clone(),
                most.clone(),
            ),
            (
                "memory limit, ext4 root, limit",
                MEMORY_LIMIT,
                Some(LIMIT),
                Some(&ext4_root),
                half.clone(),
                most.clone(),
            ),
            // In a container, on the node's disk, a limit declared: half of it.
            (
                "container, root, limit",
                RUNTIME,
                Some(LIMIT),
                Some(&overlay),
                Ok(half_limit),
                Ok(half_limit),
            ),
            (
                "container, emptyDir, limit",
                RUNTIME,
                Some(LIMIT),
                Some(&DiskCacheMount::EmptyDir),
                Ok(half_limit),
                Ok(half_limit),
            ),
            (
                "image root, limit",
                IMAGE_ROOT_LIMIT,
                Some(LIMIT),
                Some(&overlay),
                Ok(half_limit),
                Ok(half_limit),
            ),
            // In a container, on the node's disk, no limit: holds nothing,
            // or the memory share for a path.
            (
                "container, root",
                RUNTIME,
                None,
                Some(&overlay),
                on_root.clone(),
                Ok(eighth),
            ),
            (
                "container, emptyDir",
                RUNTIME,
                None,
                Some(&DiskCacheMount::EmptyDir),
                on_empty_dir,
                Ok(eighth),
            ),
            (
                "image root",
                IMAGE_ROOT_LIMIT,
                None,
                Some(&overlay),
                on_root,
                Ok(eighth),
            ),
            // The mount is unknown only off Linux, where Spice does not run in a container.
            (
                "container, no mountinfo, limit",
                RUNTIME,
                Some(LIMIT),
                None,
                half,
                most,
            ),
        ];
        for (row, container, limit, mount, nothing_set, path_only) in rows {
            let inputs = sizing_with(container, limit);
            assert_eq!(decide_on(&[], inputs, mount), nothing_set, "{row}");
            assert_eq!(
                decide_on(&[path], inputs, mount),
                path_only,
                "{row}, path set"
            );
        }
    }

    /// The mount at `/` is the container's root only for an image
    /// filesystem or with a container runtime's mark. A host service under a
    /// cgroup memory limit alone (systemd `MemoryMax=`, a capped slice) with
    /// its data on an ext4 or xfs root takes half of its volume.
    #[test]
    fn the_root_is_the_containers_for_an_image_filesystem_or_a_runtime_mark() {
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/srv/spice");
        let eighth = Ok(DiskCacheBudget::EighthOfMemory(8 * GIB));
        let nothing = |fstype: &str| Err(format!("on the container's root filesystem ({fstype})"));
        let half = Ok(DiskCacheBudget::HalfOfVolume);
        let most = Ok(DiskCacheBudget::MostOfVolume);
        for (container, fstype, default, path_only) in [
            (MEMORY_LIMIT, "ext4", half.clone(), most.clone()),
            (MEMORY_LIMIT, "xfs", half.clone(), most.clone()),
            (MEMORY_LIMIT, "overlay", nothing("overlay"), eighth.clone()),
            (MEMORY_LIMIT, "aufs", nothing("aufs"), eighth.clone()),
            (
                MEMORY_LIMIT,
                "fuse.fuse-overlayfs",
                nothing("fuse.fuse-overlayfs"),
                eighth.clone(),
            ),
            // Docker on a btrfs, zfs or devicemapper storage driver.
            (RUNTIME, "ext4", nothing("ext4"), eighth.clone()),
            (RUNTIME, "overlay", nothing("overlay"), eighth),
            (HOST, "overlay", half, most),
        ] {
            let root = DiskCacheMount::Root {
                fstype: fstype.to_string(),
            };
            assert_eq!(
                decide_on(&[], sizing(container), Some(&root)),
                default,
                "{container:?} {fstype}"
            );
            assert_eq!(
                decide_on(&[path], sizing(container), Some(&root)),
                path_only,
                "{container:?} {fstype} with the path set"
            );
        }
    }

    /// A configured size applies on any mount, in a container or not, and a
    /// declared storage limit neither raises nor caps it.
    #[test]
    fn a_configured_size_applies_on_any_mount() {
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/scratch/spice");
        let mb = (CAYENNE_WARM_TIER_MB_PARAM, "512");
        let root = overlay_root();
        for mount in [
            None,
            Some(&root),
            Some(&DiskCacheMount::EmptyDir),
            Some(&DiskCacheMount::Mounted),
        ] {
            for container in [HOST, MEMORY_LIMIT, RUNTIME] {
                for limit in [None, Some(LIMIT), Some(256 * MIB)] {
                    for entries in [&[mb][..], &[mb, path][..]] {
                        assert_eq!(
                            decide_on(entries, sizing_with(container, limit), mount),
                            Ok(DiskCacheBudget::Configured(512 * MIB)),
                            "{entries:?} {mount:?} {container:?} {limit:?}"
                        );
                    }
                }
            }
        }
    }

    /// After the volume checks, `open_disk_cache` opens with the budget the
    /// mount allows: nothing on a container's node disk with no limit, the
    /// memory share for a path there, half of the limit when one is declared,
    /// and the volume's share on a mount of its own.
    #[test]
    fn open_budget_follows_the_volume_checks_and_the_mount() {
        let dir = Path::new("/scratch/warm");
        let location = "s3://bucket/state/";
        let checked = |mount: Option<DiskCacheMount>| DiskCacheVolumeChecked {
            refusal: Ok(None),
            mount,
            total: Some(TIB),
        };
        let open = |budget, sizing, mount| {
            disk_cache_open_budget(location, dir, false, budget, sizing, checked(mount))
        };
        let empty_dir = Some(DiskCacheMount::EmptyDir);
        assert_eq!(
            open(
                DiskCacheBudget::HalfOfVolume,
                sizing(RUNTIME),
                empty_dir.clone()
            ),
            Err((
                false,
                disk_cache_node_disk_message(location, dir, "on a Kubernetes emptyDir volume")
            ))
        );
        assert_eq!(
            open(
                DiskCacheBudget::MostOfVolume,
                sizing(RUNTIME),
                empty_dir.clone()
            ),
            Ok((8 * GIB, DiskCacheBasis::EighthOfMemory))
        );
        for budget in [DiskCacheBudget::HalfOfVolume, DiskCacheBudget::MostOfVolume] {
            assert_eq!(
                open(budget, sizing_with(RUNTIME, Some(LIMIT)), empty_dir.clone()),
                Ok((10 * GIB, DiskCacheBasis::HalfOfStorageLimit(LIMIT))),
                "{budget:?}"
            );
        }
        // A memory limit alone may be a host's, so the line does not say
        // Spice is in a container.
        assert_eq!(
            open(
                DiskCacheBudget::MostOfVolume,
                sizing(MEMORY_LIMIT),
                empty_dir
            ),
            Ok((8 * GIB, DiskCacheBasis::EighthOfMemoryUnderMemoryLimit))
        );
        assert_eq!(
            open(
                DiskCacheBudget::MostOfVolume,
                sizing(RUNTIME),
                Some(DiskCacheMount::Mounted)
            ),
            Ok((TIB - TIB * 150 / 1000, DiskCacheBasis::MostOfVolume))
        );
        for signal in [HOST, RUNTIME, MEMORY_LIMIT] {
            assert_eq!(
                open(
                    DiskCacheBudget::HalfOfVolume,
                    sizing_with(signal, Some(LIMIT)),
                    Some(DiskCacheMount::Mounted)
                ),
                Ok((TIB / 2, DiskCacheBasis::HalfOfVolume)),
                "{signal:?}"
            );
        }
        // A refused volume holds nothing before the mount is looked at.
        let tmpfs = DiskCacheVolumeRefusal::InMemory {
            fstype: "tmpfs".to_string(),
        };
        for (explicit, budget) in [
            (false, DiskCacheBudget::HalfOfVolume),
            (true, DiskCacheBudget::MostOfVolume),
            (true, DiskCacheBudget::Configured(GIB)),
        ] {
            assert_eq!(
                disk_cache_open_budget(
                    location,
                    dir,
                    explicit,
                    budget,
                    sizing_with(RUNTIME, Some(LIMIT)),
                    DiskCacheVolumeChecked {
                        refusal: Ok(Some(tmpfs.clone())),
                        mount: Some(DiskCacheMount::Mounted),
                        total: None,
                    },
                ),
                Err((
                    explicit,
                    disk_cache_volume_refused_message(location, dir, &tmpfs)
                )),
                "{budget:?}"
            );
        }
    }

    #[test]
    fn node_disk_line_says_why_and_how_to_fix_it() {
        assert_eq!(
            disk_cache_node_disk_message(
                "s3://bucket/state/",
                Path::new("/app/.spice/data/warm"),
                "on the container's root filesystem (overlay)"
            ),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: '/app/.spice/data/warm' is on the container's root filesystem (overlay), whose free space is the node's disk, and no storage limit is declared for this pod, so every read of Cayenne data that misses memory goes to the object store. Set an ephemeral-storage limit on the pod (the Helm chart passes it to Spice), mount a volume at '/app/.spice/data/warm', or set `runtime.params.cayenne_warm_tier_mb` to the most MiB the warm tier may use here.{SEE}"
            )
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

    /// Where the warm tier does not apply and none of its settings is given,
    /// there is nothing to report: `cayenne_vnext` not enabled, a cluster
    /// role, no location, or a location that is not `s3://`.
    #[test]
    fn not_applicable_without_a_setting_is_silent() {
        type Case<'a> = (
            &'a [(&'a str, &'a str)],
            Option<&'a RuntimeState>,
            Option<&'a ClusterRole>,
        );
        let s3 = state("s3://bucket/state/");
        let file = state("file:///srv/state/");
        let gs = state("gs://bucket/state/");
        let abfs = state("abfs://container@account/state/");
        let cases: [Case; 9] = [
            (&[], Some(&s3), None),
            (&[(CAYENNE_VNEXT_PARAM, "disabled")], Some(&s3), None),
            (&[(CAYENNE_VNEXT_PARAM, "maybe")], Some(&s3), None),
            (&[VNEXT], Some(&s3), Some(&ClusterRole::Executor)),
            (&[VNEXT], Some(&s3), Some(&ClusterRole::Scheduler)),
            (&[VNEXT], None, None),
            (&[VNEXT], Some(&file), None),
            (&[VNEXT], Some(&gs), None),
            (&[VNEXT], Some(&abfs), None),
        ];
        for (case, (entries, state, role)) in cases.into_iter().enumerate() {
            for inputs in [sizing(HOST), sizing_with(RUNTIME, Some(LIMIT))] {
                assert_eq!(
                    decide_in(entries, state, role, inputs),
                    DiskCacheDecision::NotApplicable,
                    "case {case} {inputs:?}"
                );
            }
        }
    }

    /// Where the warm tier does not apply, a size of `0` alone asks for what
    /// happens anyway and is silent; with the path also set, the path has no
    /// effect and gets the WARN.
    #[test]
    fn size_zero_alone_is_silent_where_the_warm_tier_does_not_apply() {
        type Case<'a> = (
            &'a str,
            bool,
            Option<&'a RuntimeState>,
            Option<&'a ClusterRole>,
            String,
        );
        let s3 = state("s3://bucket/state/");
        let file = state("file:///srv/state/");
        let both =
            "`runtime.params.cayenne_warm_tier_mb` and `cayenne_warm_tier_path` are set, but";
        let remove = "remove `cayenne_warm_tier_mb` and `cayenne_warm_tier_path`.";
        let cases: [Case; 4] = [
            (
                "cayenne_vnext not enabled",
                false,
                Some(&s3),
                None,
                format!(
                    "{both} the warm tier holds only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.cayenne_vnext: enabled`, so every read of Cayenne data goes to its local files. Enable `cayenne_vnext`, or {remove}"
                ),
            ),
            (
                "cluster role",
                true,
                Some(&s3),
                Some(&ClusterRole::Executor),
                format!(
                    "{both} a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the warm tier to hold. Remove `cayenne_warm_tier_mb` and `cayenne_warm_tier_path`."
                ),
            ),
            (
                "no location",
                true,
                None,
                None,
                format!(
                    "{both} `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the warm tier to hold. Set `runtime.state.location` to an `s3://` location, or {remove}"
                ),
            ),
            (
                "location not s3://",
                true,
                Some(&file),
                None,
                format!(
                    "{both} `runtime.state.location` 'file:///srv/state/' is not an `s3://` location, and the warm tier holds only data in S3. Move `runtime.state.location` to S3, or {remove}"
                ),
            ),
        ];
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/mnt/nvme/spice");
        for (reason, vnext, state, role, warning) in cases {
            for zero in ["0", " 0 "] {
                let mut entries = vec![(CAYENNE_WARM_TIER_MB_PARAM, zero)];
                if vnext {
                    entries.push(VNEXT);
                }
                assert_eq!(
                    decide(&entries, state, role),
                    DiskCacheDecision::NotApplicable,
                    "{reason}, size {zero:?} alone"
                );
                entries.push(path);
                assert_eq!(
                    not_in_use(decide(&entries, state, role)),
                    format!("The Cayenne warm tier is not in use: {warning}{SEE}"),
                    "{reason}, size {zero:?} and the path"
                );
            }
        }
    }

    /// The decision is independent of which datasets were present when
    /// the runtime started, so a later object-native catalog can use it.
    #[test]
    fn decision_does_not_depend_on_a_cayenne_dataset_at_startup() {
        let s3 = state("s3://bucket/state/");
        for (entries, budget) in [
            (&[VNEXT][..], DiskCacheBudget::HalfOfVolume),
            (
                &[VNEXT, (CAYENNE_WARM_TIER_MB_PARAM, "512")][..],
                DiskCacheBudget::Configured(512 * MIB),
            ),
        ] {
            assert_eq!(
                decide(entries, Some(&s3), None),
                open("/d/warm", false, budget),
                "{entries:?}"
            );
        }
    }

    /// A size of `0` makes a warm tier that holds nothing: an INFO line,
    /// logged when the first object-native catalog is created. With the path
    /// set as well, the path cannot be honoured: a WARN.
    #[test]
    fn size_zero_holds_nothing() {
        let s3 = state("s3://bucket/state/");
        for zero in ["0", " 0 "] {
            assert_eq!(
                holds_nothing(decide(
                    &[VNEXT, (CAYENNE_WARM_TIER_MB_PARAM, zero)],
                    Some(&s3),
                    None
                )),
                (
                    format!(
                        "The Cayenne warm tier for 's3://bucket/state/' holds nothing: `runtime.params.cayenne_warm_tier_mb` is 0, so every read of Cayenne data that misses memory goes to the object store.{SEE}"
                    ),
                    false
                ),
                "{zero:?}"
            );
        }
        assert_eq!(
            holds_nothing(decide(
                &[
                    VNEXT,
                    (CAYENNE_WARM_TIER_MB_PARAM, "0"),
                    (CAYENNE_WARM_TIER_PATH_PARAM, "/mnt/nvme/spice")
                ],
                Some(&s3),
                None
            )),
            (
                format!(
                    "The Cayenne warm tier for 's3://bucket/state/' holds nothing: `runtime.params.cayenne_warm_tier_path` is set, but `runtime.params.cayenne_warm_tier_mb` is 0, so every read of Cayenne data that misses memory goes to the object store. Set `cayenne_warm_tier_mb` above 0 to use the warm tier, or remove `cayenne_warm_tier_path`.{SEE}"
                ),
                true
            )
        );
    }

    /// A setting given where the warm tier does not apply has no effect and
    /// says so; a size that is not a number makes it hold nothing. Every
    /// line names the setting given.
    #[test]
    fn refuses_a_set_budget_with_the_reason_and_the_fix() {
        let mb = (CAYENNE_WARM_TIER_MB_PARAM, "512");
        let on = [mb, VNEXT];
        let s3 = state("s3://bucket/state/");
        let (lots, warn) = holds_nothing(decide(
            &[(CAYENNE_WARM_TIER_MB_PARAM, "lots"), VNEXT],
            Some(&s3),
            None,
        ));
        assert!(warn, "a size that is not a number is a WARN");
        insta::assert_snapshot!(
            "disk_cache_refusals",
            [
                lots,
                not_in_use(decide(&[mb], Some(&s3), None)),
                not_in_use(decide(&on, Some(&s3), Some(&ClusterRole::Executor))),
                not_in_use(decide(&on, None, None)),
                not_in_use(decide(&on, Some(&state("file:///srv/state/")), None)),
                not_in_use(decide(&on, Some(&state("gs://bucket/state/")), None)),
            ]
            .join("\n")
        );
    }

    /// A not-in-use line names the settings the user gave: the path alone,
    /// or both; and an empty path makes the warm tier hold nothing.
    #[test]
    fn refusal_names_the_path_setting_when_given() {
        let path = (CAYENNE_WARM_TIER_PATH_PARAM, "/mnt/nvme/spice");
        let s3 = state("s3://bucket/state/");
        assert_eq!(
            not_in_use(decide(&[path], Some(&s3), None)),
            format!(
                "The Cayenne warm tier is not in use: `runtime.params.cayenne_warm_tier_path` is set, but the warm tier holds only data Cayenne keeps in `runtime.state.location`, which needs `runtime.params.cayenne_vnext: enabled`, so every read of Cayenne data goes to its local files. Enable `cayenne_vnext`, or remove `cayenne_warm_tier_path`.{SEE}"
            )
        );
        assert_eq!(
            not_in_use(decide(
                &[path, VNEXT],
                Some(&s3),
                Some(&ClusterRole::Executor)
            )),
            format!(
                "The Cayenne warm tier is not in use: `runtime.params.cayenne_warm_tier_path` is set, but a cluster scheduler or executor keeps its Cayenne data on local disk, so there is nothing for the warm tier to hold. Remove `cayenne_warm_tier_path`.{SEE}"
            )
        );
        assert_eq!(
            not_in_use(decide(&[path, VNEXT], None, None)),
            format!(
                "The Cayenne warm tier is not in use: `runtime.params.cayenne_warm_tier_path` is set, but `runtime.state.location` is not, so Cayenne keeps its data on local disk and there is nothing for the warm tier to hold. Set `runtime.state.location` to an `s3://` location, or remove `cayenne_warm_tier_path`.{SEE}"
            )
        );
        assert_eq!(
            not_in_use(decide(
                &[path, VNEXT, (CAYENNE_WARM_TIER_MB_PARAM, "512")],
                Some(&state("gs://bucket/state/")),
                None
            )),
            format!(
                "The Cayenne warm tier is not in use: `runtime.params.cayenne_warm_tier_mb` and `cayenne_warm_tier_path` are set, but `runtime.state.location` 'gs://bucket/state/' is not an `s3://` location, and the warm tier holds only data in S3. Move `runtime.state.location` to S3, or remove `cayenne_warm_tier_mb` and `cayenne_warm_tier_path`.{SEE}"
            )
        );
        // A size that is not a number, where the warm tier does not apply,
        // is a setting that has no effect, not a size to correct.
        assert_eq!(
            not_in_use(decide(
                &[(CAYENNE_WARM_TIER_MB_PARAM, "lots"), VNEXT],
                Some(&state("gs://bucket/state/")),
                None
            )),
            format!(
                "The Cayenne warm tier is not in use: `runtime.params.cayenne_warm_tier_mb` is set, but `runtime.state.location` 'gs://bucket/state/' is not an `s3://` location, and the warm tier holds only data in S3. Move `runtime.state.location` to S3, or remove `cayenne_warm_tier_mb`.{SEE}"
            )
        );
        for empty in ["", "  "] {
            assert_eq!(
                holds_nothing(decide(
                    &[(CAYENNE_WARM_TIER_PATH_PARAM, empty), VNEXT],
                    Some(&s3),
                    None
                )),
                (
                    format!(
                        "The Cayenne warm tier for 's3://bucket/state/' holds nothing: `runtime.params.cayenne_warm_tier_path` is empty, so every read of Cayenne data that misses memory goes to the object store. Set it to a directory on a local disk, or remove it to use the data directory.{SEE}"
                    ),
                    true
                ),
                "{empty:?}"
            );
        }
    }

    /// The path setting replaces the data directory's warm directory; a
    /// relative path is against the working directory.
    #[test]
    fn path_setting_chooses_the_directory() {
        let s3 = state("s3://bucket/state/");
        for (path, dir) in [
            ("/mnt/nvme/spice", "/mnt/nvme/spice"),
            ("warm-here", "/work/warm-here"),
            ("../up/warm", "/work/../up/warm"),
        ] {
            assert_eq!(
                decide(
                    &[VNEXT, (CAYENNE_WARM_TIER_PATH_PARAM, path)],
                    Some(&s3),
                    None
                ),
                open(dir, true, DiskCacheBudget::MostOfVolume),
                "{path}"
            );
        }
    }

    /// The configured directory is created with its parents; a file there
    /// is refused; and the warm tier opens in the directory created.
    #[tokio::test]
    async fn configured_directory_is_created_and_the_cache_opens_there() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("a").join("b").join("warm");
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
        .expect("open the warm tier in the configured directory");
        cache.close().await.expect("close");
        assert!(
            std::fs::read_dir(&dir).expect("list").next().is_some(),
            "the warm tier keeps its files in the configured directory"
        );
    }

    #[test]
    fn open_failure_lines_name_the_directory_and_the_fix() {
        let dir = Path::new("/mnt/nvme/spice");
        let location = "s3://bucket/state/";
        let cause = std::io::Error::other("Permission denied (os error 13)");
        assert_eq!(
            disk_cache_unusable_path_message(location, dir, &cause),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: `runtime.params.cayenne_warm_tier_path` '/mnt/nvme/spice' could not be created or is not a directory, so every read of Cayenne data that misses memory goes to the object store. Set it to a directory on a local disk Spice can write, or remove it to use the data directory. Cause: Permission denied (os error 13).{SEE}"
            )
        );
        let dir = Path::new("/srv/.spice/data/warm");
        assert_eq!(
            disk_cache_locked_message(location, dir),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: another warm tier, in this or another process, uses '/srv/.spice/data/warm', so every read of Cayenne data that misses memory goes to the object store. Give each Spice process its own data directory, or set `runtime.params.cayenne_warm_tier_path`.{SEE}"
            )
        );
        assert_eq!(
            disk_cache_open_failed_message(location, dir, &cause),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: failed to open it at '/srv/.spice/data/warm', so every read of Cayenne data that misses memory goes to the object store. Cause: Permission denied (os error 13).{SEE}"
            )
        );
        let root_files = Path::new("/srv/.spice/data/warm");
        assert_eq!(
            disk_cache_files_failed_message(location, dir, root_files, &cause),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing for this run: failed to open its files at '/srv/.spice/data/warm', so every read of Cayenne data that misses memory goes to the object store. Check the disk that holds '/srv/.spice/data/warm', or delete '/srv/.spice/data/warm' to start the warm tier empty. Cause: Permission denied (os error 13).{SEE}"
            )
        );
        let blocks = Path::new("/srv/.spice/data/warm/blocks");
        assert_eq!(
            disk_cache_files_failed_message(location, dir, blocks, &cause),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing for this run: failed to open its files at '/srv/.spice/data/warm/blocks', so every read of Cayenne data that misses memory goes to the object store. Check the disk that holds '/srv/.spice/data/warm', or delete '/srv/.spice/data/warm/blocks' to start the warm tier empty. Cause: Permission denied (os error 13).{SEE}"
            )
        );
        let io = |path: &str| object_store_cache::Error::Io {
            action: "open",
            path: path.into(),
            source: std::io::Error::other("denied"),
        };
        assert_eq!(
            disk_cache_failed_folder(dir, &io("/srv/.spice/data/warm/lock")),
            root_files
        );
        assert_eq!(
            disk_cache_failed_folder(
                dir,
                &io("/srv/.spice/data/warm/blocks/slabs/slab-00000000.dat")
            ),
            blocks
        );
    }

    /// A volume refusal gives the one reason that applies to the volume.
    #[test]
    fn volume_refusal_gives_the_reason_that_applies() {
        let dir = Path::new("/srv/.spice/data/warm");
        let location = "s3://bucket/state/";
        assert_eq!(
            disk_cache_volume_refused_message(
                location,
                dir,
                &DiskCacheVolumeRefusal::InMemory {
                    fstype: "tmpfs".to_string()
                }
            ),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: '/srv/.spice/data/warm' is in memory (tmpfs), and a warm tier there takes memory queries need, so every read of Cayenne data that misses memory goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.cayenne_warm_tier_path` to one.{SEE}"
            )
        );
        assert_eq!(
            disk_cache_volume_refused_message(
                location,
                dir,
                &DiskCacheVolumeRefusal::Remote {
                    fstype: "nfs4".to_string()
                }
            ),
            format!(
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: '/srv/.spice/data/warm' is on a network or remote filesystem (nfs4), and a warm tier there is no faster than the object store, so every read of Cayenne data that misses memory goes to the object store. Run Spice with its data directory on a local disk, or set `runtime.params.cayenne_warm_tier_path` to one.{SEE}"
            )
        );
    }

    /// A volume whose filesystem type cannot be found makes the warm tier
    /// hold nothing with the open-failure warning, whatever the settings; an
    /// in-memory or network volume is an INFO by default and a WARN for a
    /// setting; a local disk lets it open.
    #[test]
    fn failed_volume_probe_leaves_the_cache_off() {
        let dir = Path::new("/srv/.spice/data/warm");
        let location = "s3://bucket/state/";
        let cause = "failed to read '/proc/self/mountinfo' to find the filesystem type of '/srv/.spice/data/warm': Permission denied (os error 13)";
        for explicit in [false, true] {
            assert_eq!(
                disk_cache_volume_verdict(location, dir, explicit, Err(cause.to_string())),
                Some((
                    true,
                    format!(
                        "The Cayenne warm tier for 's3://bucket/state/' holds nothing: failed to open it at '/srv/.spice/data/warm', so every read of Cayenne data that misses memory goes to the object store. Cause: failed to read '/proc/self/mountinfo' to find the filesystem type of '/srv/.spice/data/warm': Permission denied (os error 13).{SEE}"
                    )
                )),
                "explicit: {explicit}"
            );
            for refusal in [
                DiskCacheVolumeRefusal::InMemory {
                    fstype: "tmpfs".to_string(),
                },
                DiskCacheVolumeRefusal::Remote {
                    fstype: "nfs4".to_string(),
                },
            ] {
                assert_eq!(
                    disk_cache_volume_verdict(location, dir, explicit, Ok(Some(refusal.clone()))),
                    Some((
                        explicit,
                        disk_cache_volume_refused_message(location, dir, &refusal)
                    )),
                    "explicit: {explicit} {refusal:?}"
                );
            }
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

    /// The DEBUG line for how the warm tier read back its blocks: empty on a
    /// first open, from the indexes after a clean stop, with a rescan after a
    /// kill, in the singular for one slab or block.
    #[test]
    fn reopen_message_says_how_the_cache_read_back_its_blocks() {
        let dir = Path::new("/srv/.spice/data/warm");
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
            "The Cayenne warm tier at '/srv/.spice/data/warm' opened empty"
        );
        assert_eq!(
            line(0, 1),
            "The Cayenne warm tier at '/srv/.spice/data/warm' opened from its slab indexes alone, with 1 block"
        );
        assert_eq!(
            line(0, 42),
            "The Cayenne warm tier at '/srv/.spice/data/warm' opened from its slab indexes alone, with 42 blocks"
        );
        assert_eq!(
            line(1, 0),
            "The Cayenne warm tier at '/srv/.spice/data/warm' rescanned 1 slab that had no index, as after a stop that did not close it, and opened with 0 blocks"
        );
        assert_eq!(
            line(3, 42),
            "The Cayenne warm tier at '/srv/.spice/data/warm' rescanned 3 slabs that had no index, as after a stop that did not close it, and opened with 42 blocks"
        );
    }

    /// The lines for an opened warm tier, each checked against the spec's
    /// example text (#15971, Logs).
    #[test]
    fn opened_message_names_the_budget_basis_and_a_full_volume() {
        // Sizes that print as the spec's examples (sizes are truncated).
        let tib_1_6 = TIB * 8 / 5 + 1;
        let space = |total, available| Some(object_store_cache::Space { total, available });
        let dir = Path::new("/srv/.spice/data/warm");
        let pod_dir = Path::new("/app/.spice/data/warm");
        let location = "s3://bucket/state/";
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
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 1.6 TiB at '/srv/.spice/data/warm', half of its volume. Set `runtime.params.cayenne_warm_tier_mb` to change the size, or `cayenne_warm_tier_path` to use another disk.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    pod_dir,
                    10 * GIB,
                    DiskCacheBasis::HalfOfStorageLimit(LIMIT),
                    10 * GIB,
                    roomy,
                    Some(64 * GIB),
                ),
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 10.0 GiB at '/app/.spice/data/warm', half of this pod's 20.0 GiB ephemeral-storage limit. Set `runtime.params.cayenne_warm_tier_mb` to change it.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    Path::new("/app/warm"),
                    8 * GIB,
                    DiskCacheBasis::EighthOfMemory,
                    8 * GIB,
                    roomy,
                    Some(64 * GIB),
                ),
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 8.0 GiB at '/app/warm', an eighth of memory, because in a container the volume Spice sees can be larger than its storage limit and no limit is declared for this pod. Set `runtime.params.cayenne_warm_tier_mb` to change it.",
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
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 8.0 GiB at '/srv/.spice/data/warm', an eighth of memory, because Spice runs under a memory limit, as in a container, where the volume it sees can be larger than its storage limit. Set `runtime.params.cayenne_warm_tier_mb` to change it.",
            ),
            (
                disk_cache_opened_message(
                    location,
                    Path::new("/mnt/nvme/spice"),
                    170 * GIB,
                    DiskCacheBasis::MostOfVolume,
                    170 * GIB,
                    space(200 * GIB, 199 * GIB),
                    Some(30 * GIB),
                ),
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 170.0 GiB at '/mnt/nvme/spice', most of its volume. Set `runtime.params.cayenne_warm_tier_mb` to limit it.",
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
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 2.0 GiB at '/srv/.spice/data/warm', set by `runtime.params.cayenne_warm_tier_mb`.",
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
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 512 MiB at '/srv/.spice/data/warm', below its 1.6 TiB size (half of its volume), as it leaves 64.0 GiB free on its volume (64.5 GiB free now).",
            ),
            (
                disk_cache_opened_message(
                    location,
                    pod_dir,
                    10 * GIB,
                    DiskCacheBasis::HalfOfStorageLimit(LIMIT),
                    512 * MIB,
                    space(4 * TIB, 614 * GIB + GIB / 2),
                    Some(614 * GIB),
                ),
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 512 MiB at '/app/.spice/data/warm', below its 10.0 GiB size (half of this pod's 20.0 GiB ephemeral-storage limit), as it leaves 614.0 GiB free on its volume (614.5 GiB free now).",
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
                "The Cayenne warm tier for 's3://bucket/state/' holds nothing: '/srv/.spice/data/warm' has 36.0 GiB free, below the 64.0 GiB the warm tier leaves free on its volume, so every read of Cayenne data that misses memory goes to the object store until space frees up. Free space on that volume, or point `runtime.params.cayenne_warm_tier_path` at a disk with room.",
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
                "The Cayenne warm tier for 's3://bucket/state/' holds up to 8.0 GiB at '/srv/.spice/data/warm', an eighth of memory, because the size of its volume could not be read. Set `runtime.params.cayenne_warm_tier_mb` to change it.",
            ),
        ];
        for (got, spec) in cases {
            assert_eq!(got, format!("{spec}{SEE}"));
        }
    }
}
