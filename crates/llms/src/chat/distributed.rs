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

use std::net::{IpAddr, Ipv4Addr, SocketAddrV4, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};

use snafu::ResultExt;

use crate::chat::{Error as ChatError, FailedToLoadModelSnafu};

/// Base TCP port for the ring transport. Rank `r` binds `RING_PORT_BASE + r` to
/// accept its left neighbour; its right neighbour is rank `(r + 1) % world_size`.
const RING_PORT_BASE: u16 = 12345;
/// Port for the ring's request-replication channel (rank 0 listens; others dial).
const RING_MASTER_PORT: u16 = 12344;

/// mistral.rs `RingConfig` as serialized to the `RING_CONFIG` JSON file. The
/// field names/shape must match `mistralrs_quant::distributed::RingConfig`.
#[derive(serde::Serialize)]
struct RingConfigFile {
    #[serde(skip_serializing_if = "Option::is_none")]
    master_ip: Option<String>,
    master_port: u16,
    port: u16,
    right_port: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    right_ip: Option<String>,
    rank: usize,
    world_size: usize,
}

/// Backend used for multi-node distributed (tensor-parallel) inference of a local model.
///
/// The two backends are selected at BUILD time, not at run time: mistral.rs compiles in
/// one or the other (`llms/distributed` vs `llms/nccl`, which cannot both be enabled).
/// A binary therefore accepts exactly one of these values and rejects the other with a
/// message naming the feature it was built without.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributedBackend {
    /// mistral.rs ring all-reduce over plain TCP. No system dependency. The reduction
    /// rotates the ring once per peer, so it is correct at any world size >= 2.
    ///
    /// Every collective stages its payload device -> host -> TCP -> device, allocating a
    /// fresh tensor per hop, so decode latency is dominated by that staging rather than
    /// by the link: the wire carries a low-single-digit percentage of a token's cost.
    Ring,
    /// NCCL collectives, which stay on the GPU instead of staging through host memory.
    /// Needs the NCCL runtime on every node and a build carrying the `nccl` feature.
    Nccl,
}

impl DistributedBackend {
    /// Whether a registered engine ([`super::engine::LocalChatEngine`]) may serve a model split
    /// with this backend. llama.cpp's RPC stands in for mistral.rs's ring, but no registered
    /// engine runs NCCL, so a model split over NCCL always goes to mistral.rs.
    #[must_use]
    pub fn registered_engines_split(self) -> bool {
        match self {
            Self::Ring => true,
            Self::Nccl => false,
        }
    }
}

/// TCP port on which rank 0 hands the NCCL unique id to the other ranks. Only the head
/// binds it; every other rank dials it once, during model load.
const NCCL_HEAD_PORT: u16 = 12344;

/// Topology for running one local model across multiple nodes (tensor-parallel).
///
/// The same `nodes` list is given to every node; only `node_rank` differs.
/// Spice derives the per-node transport wiring (ports, ring neighbour, master
/// address) from this. Rank 0 is the head and serves the API; the other ranks
/// run as compute replicas.
#[derive(Debug, Clone)]
pub struct DistributedConfig {
    pub backend: DistributedBackend,
    /// This node's rank in `[0, world_size)`. Rank 0 is the head/server.
    pub node_rank: usize,
    /// Ordered node addresses (host or IP); index == rank, length == world size.
    pub nodes: Vec<String>,
    /// Whether spiced runs with `--allow-insecure-connections`. An engine that connects the
    /// nodes without authentication serves the model only when this is set.
    pub allow_insecure_connections: bool,
    /// Where clients reach the head, as the `head_url` param gives it. `nodes` holds the addresses
    /// the nodes reach each other at, which a client may not reach, so a node other than the head
    /// names this one when it refuses a request.
    pub head_url: Option<String>,
}

impl DistributedConfig {
    /// Number of nodes participating (the tensor-parallel world size).
    #[must_use]
    pub fn world_size(&self) -> usize {
        self.nodes.len()
    }

    /// Validate the topology. On failure, returns the offending param name
    /// (`"nodes"` or `"node_rank"`) alongside a human-readable message, so the
    /// caller can attribute the error to the field the user actually set wrong.
    ///
    /// Any world size of 2 or more is accepted. These two rules mirror the engine's own
    /// (`RingComm::from_device`), and must stay a *subset* of them: Spice rejecting a
    /// topology the engine would happily run is the failure mode to avoid, whereas being
    /// looser only costs a worse error message from deeper in the load. Whether a given
    /// model can be split this many ways is the engine's call: loaders differ in whether
    /// they shard heads and experts evenly, and it reports the specifics when the model
    /// loads.
    pub fn validate(&self) -> std::result::Result<(), (&'static str, String)> {
        let world_size = self.world_size();
        if world_size < 2 {
            return Err((
                "nodes",
                format!("distributed inference needs at least 2 nodes; `nodes` lists {world_size}"),
            ));
        }
        if self.node_rank >= world_size {
            return Err((
                "node_rank",
                format!(
                    "`node_rank` {} is out of range for world size {world_size} (valid: 0..{world_size})",
                    self.node_rank
                ),
            ));
        }
        Ok(())
    }
}

/// Refuses a distributed model in a build without `backend`, whichever engine would serve it.
/// mistral.rs compiles in one multi-node backend, so a build carries the ring (`distributed`)
/// or NCCL (`nccl`), never both.
pub(crate) fn ensure_distributed_build(backend: DistributedBackend) -> Result<(), ChatError> {
    let built_with = if cfg!(feature = "distributed") {
        Some(DistributedBackend::Ring)
    } else if cfg!(feature = "nccl") {
        Some(DistributedBackend::Nccl)
    } else {
        None
    };
    match missing_backend(backend, built_with) {
        Some(message) => Err(ChatError::FailedToLoadModel {
            source: message.into(),
        }),
        None => Ok(()),
    }
}

/// Why a build carrying `built_with` cannot serve `requested`; `None` when it can.
fn missing_backend(
    requested: DistributedBackend,
    built_with: Option<DistributedBackend>,
) -> Option<&'static str> {
    match (requested, built_with) {
        (DistributedBackend::Ring, Some(DistributedBackend::Ring))
        | (DistributedBackend::Nccl, Some(DistributedBackend::Nccl)) => None,
        (DistributedBackend::Ring, None) => Some(
            "`distributed_backend: ring` was requested, but this build does not include multi-node distributed inference — a Spice enterprise feature (build with the `distributed` Cargo feature to enable it).",
        ),
        (DistributedBackend::Ring, Some(DistributedBackend::Nccl)) => Some(
            "`distributed_backend: ring` was requested, but this build carries the `nccl` backend instead, and a build carries only one: set `distributed_backend: nccl`, or use a build with the `distributed` Cargo feature.",
        ),
        (DistributedBackend::Nccl, None) => Some(
            "`distributed_backend: nccl` was requested, but this build does not include NCCL distributed inference (build with the `nccl` Cargo feature, which replaces `distributed`/`ring`).",
        ),
        (DistributedBackend::Nccl, Some(DistributedBackend::Ring)) => Some(
            "`distributed_backend: nccl` was requested, but this build carries the `ring` backend instead, and a build carries only one: set `distributed_backend: ring`, or use a build with the `nccl` Cargo feature.",
        ),
    }
}

/// The `MISTRALRS_MN_*` variables mistral.rs reads to bring up a multi-node NCCL communicator.
const MN_GLOBAL_WORLD_SIZE: &str = "MISTRALRS_MN_GLOBAL_WORLD_SIZE";
const MN_LOCAL_WORLD_SIZE: &str = "MISTRALRS_MN_LOCAL_WORLD_SIZE";
const MN_HEAD_NUM_WORKERS: &str = "MISTRALRS_MN_HEAD_NUM_WORKERS";
const MN_HEAD_PORT: &str = "MISTRALRS_MN_HEAD_PORT";
const MN_WORKER_SERVER_ADDR: &str = "MISTRALRS_MN_WORKER_SERVER_ADDR";
const MN_WORKER_ID: &str = "MISTRALRS_MN_WORKER_ID";

/// Every environment variable the distributed backends set, so a single-node load can
/// clear the lot.
const DISTRIBUTED_ENV_VARS: &[&str] = &[
    "RING_CONFIG",
    MN_GLOBAL_WORLD_SIZE,
    MN_LOCAL_WORLD_SIZE,
    MN_HEAD_NUM_WORKERS,
    MN_HEAD_PORT,
    MN_WORKER_SERVER_ADDR,
    MN_WORKER_ID,
];

/// One change to the process environment that mistral.rs reads its topology from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EnvChange {
    Set { key: &'static str, value: String },
    Remove { key: &'static str },
}

/// This node's part in a multi-node NCCL communicator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NcclRole {
    /// Rank 0: hands the NCCL unique id to the other ranks and replicates each request to them.
    Head,
    /// Any other rank: dials the head at `head`. mistral.rs numbers the workers from 0, so the
    /// worker of rank `r` has id `r - 1`.
    Worker { id: usize, head: SocketAddrV4 },
}

/// The environment for a model that mistral.rs serves on one node: none of the distributed
/// topology, so it cannot inherit a rank and world size left by an earlier load and try to
/// join a communicator that is not there.
fn single_node_env_plan() -> Vec<EnvChange> {
    DISTRIBUTED_ENV_VARS
        .iter()
        .map(|&key| EnvChange::Remove { key })
        .collect()
}

/// The `MISTRALRS_MN_*` environment for `role` in an NCCL communicator of `world_size` ranks.
///
/// Spice runs exactly one rank per node, so the local world size is always 1 and the global
/// world size is the node count: mistral.rs computes a rank as `local_rank + rank_offset`,
/// where a worker's offset is `(worker_id + 1) * local_world_size`. Each role removes the other
/// role's variables, so a node that loads again in another role cannot inherit a stale one.
fn nccl_env_plan(world_size: usize, role: NcclRole) -> Vec<EnvChange> {
    let set = |key, value: String| EnvChange::Set { key, value };
    let mut plan = vec![
        set(MN_GLOBAL_WORLD_SIZE, world_size.to_string()),
        set(MN_LOCAL_WORLD_SIZE, "1".to_string()),
    ];
    match role {
        NcclRole::Head => plan.extend([
            set(
                MN_HEAD_NUM_WORKERS,
                world_size.saturating_sub(1).to_string(),
            ),
            set(MN_HEAD_PORT, NCCL_HEAD_PORT.to_string()),
            EnvChange::Remove {
                key: MN_WORKER_SERVER_ADDR,
            },
            EnvChange::Remove { key: MN_WORKER_ID },
        ]),
        NcclRole::Worker { id, head } => plan.extend([
            set(MN_WORKER_SERVER_ADDR, head.to_string()),
            set(MN_WORKER_ID, id.to_string()),
            EnvChange::Remove {
                key: MN_HEAD_NUM_WORKERS,
            },
            EnvChange::Remove { key: MN_HEAD_PORT },
        ]),
    }
    plan
}

/// Applies `plan` to the process environment.
fn apply_env_plan(plan: &[EnvChange]) {
    // SAFETY: mistral.rs reads the topology from the environment while it constructs the
    // pipeline and exposes no builder API for rank/world size, so the environment is the only
    // channel available. Every caller holds a `ServedSlot`, so no other model that mistral.rs
    // serves loads while an NCCL model is loaded, and model initialization is serialized, so
    // these writes do not race each other.
    //
    // What that does NOT establish is that no other thread in an already-running process reads
    // the environment concurrently, which is what Rust 2024 made `set_var` unsafe for. A
    // model-local lock cannot protect an external `getenv`. The exposure is bounded by doing
    // this once per load, before the engine spawns its own threads, and it goes away entirely
    // once the engine takes the topology as an argument.
    unsafe {
        for change in plan {
            match change {
                EnvChange::Set { key, value } => std::env::set_var(key, value),
                EnvChange::Remove { key } => std::env::remove_var(key),
            }
        }
    }
}

/// The host part of a `nodes` entry, which may carry a port, as the llama.cpp engine reads it.
fn node_host(node: &str) -> &str {
    let node = node.trim();
    match node.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') && port.parse::<u16>().is_ok() => host,
        _ => node,
    }
}

/// The IPv4 address of `node`, the first entry in `nodes`, that a worker dials. mistral.rs's
/// head binds `0.0.0.0` for both the NCCL id exchange and request replication, so it takes
/// IPv4 connections only, and the worker parses the address it is given as a socket address,
/// so a name has to be resolved here. Resolving a name can block on DNS.
fn head_ipv4(model: &str, node: &str) -> Result<Ipv4Addr, String> {
    let host = node_host(node);
    if let Ok(IpAddr::V4(addr)) = host.parse::<IpAddr>() {
        return Ok(addr);
    }
    (host, NCCL_HEAD_PORT)
        .to_socket_addrs()
        .ok()
        .and_then(|mut addrs| {
            addrs.find_map(|addr| match addr.ip() {
                IpAddr::V4(ip) => Some(ip),
                IpAddr::V6(_) => None,
            })
        })
        .ok_or_else(|| {
            format!(
                "Model '{model}' cannot reach the first node in `nodes`: '{host}' does not resolve to an IPv4 address on this node, and that node takes NCCL connections over IPv4 only. List each node by an IPv4 address, or by a name this node resolves to one. See: https://spiceai.org/docs/components/models"
            )
        })
}

/// Refuses a node of an NCCL model that sees more than one CUDA device. Spice runs one rank
/// per node, on device 0, but mistral.rs counts a local rank for every visible device: the
/// head replicates each request to one local worker process per device beyond the first, which
/// Spice never starts, so every request, the load's own warm-up included, would wait for it;
/// and NCCL requires a rank's global number modulo the visible device count to equal its device
/// ordinal, so a worker of an odd rank would fail to join.
fn one_cuda_device(model: &str, visible: usize) -> Result<(), String> {
    if visible > 1 {
        return Err(format!(
            "Model '{model}' cannot split across nodes from this node: {visible} CUDA devices are visible here, but `distributed_backend: nccl` runs one rank per node, on one device, and mistral.rs counts a rank for each visible device, so the nodes would disagree about their ranks. Make one device visible to spiced on every node in `nodes`, such as with `CUDA_VISIBLE_DEVICES=0`. See: https://spiceai.org/docs/components/models"
        ));
    }
    Ok(())
}

/// The number of CUDA devices this process sees, after `CUDA_VISIBLE_DEVICES`; `None` when the
/// driver cannot say, in which case the engine reports the missing device itself. It
/// initializes the driver, so it runs off the async runtime.
#[cfg(feature = "nccl")]
fn visible_cuda_devices() -> Option<usize> {
    cudarc::driver::CudaContext::device_count()
        .ok()
        .and_then(|count| usize::try_from(count).ok())
}

#[cfg(not(feature = "nccl"))]
fn visible_cuda_devices() -> Option<usize> {
    None
}

/// Translate a [`DistributedConfig`] into the `MISTRALRS_MN_*` environment mistral.rs reads to
/// bring up a multi-node NCCL communicator ([`nccl_env_plan`]). Rank 0 publishes the NCCL
/// unique id over [`NCCL_HEAD_PORT`]; the others fetch it from there.
///
/// Like the ring path this MUST run before the model loads, since there is no builder API for
/// rank/world size.
async fn configure_nccl_distributed(cfg: &DistributedConfig, model: &str) -> Result<(), ChatError> {
    ensure_distributed_build(DistributedBackend::Nccl)?;
    if let Err((param, message)) = cfg.validate() {
        return Err(ChatError::InvalidParamValueError {
            param: param.to_string(),
            message,
        });
    }

    let world_size = cfg.world_size();
    let rank = cfg.node_rank;
    let head = cfg.nodes[0].trim().to_string();
    // Counting the devices initializes the CUDA driver, which can block.
    let visible = tokio::task::spawn_blocking(visible_cuda_devices)
        .await
        .ok()
        .flatten();
    if let Some(visible) = visible {
        one_cuda_device(model, visible).map_err(|message| ChatError::InvalidParamValueError {
            param: "distributed_backend".to_string(),
            message,
        })?;
    }
    let role = if rank == 0 {
        NcclRole::Head
    } else {
        let (name, node) = (model.to_string(), head.clone());
        let ip = tokio::task::spawn_blocking(move || head_ipv4(&name, &node))
            .await
            .boxed()
            .context(FailedToLoadModelSnafu)?
            .map_err(|message| ChatError::InvalidParamValueError {
                param: "nodes".to_string(),
                message,
            })?;
        NcclRole::Worker {
            id: rank - 1,
            head: SocketAddrV4::new(ip, NCCL_HEAD_PORT),
        }
    };
    apply_env_plan(&nccl_env_plan(world_size, role));

    tracing::info!(
        rank,
        world_size,
        head = %head,
        "Configured distributed NCCL inference"
    );
    if rank != 0 {
        tracing::warn!(
            "This node is rank {rank} (not the head): it runs as a tensor-parallel compute replica, blocking inside model load instead of serving its own API. Send inference requests to rank 0 ({head})."
        );
    }

    Ok(())
}

/// Translate a [`DistributedConfig`] into a per-node mistral.rs ring topology,
/// write it to a temp `RING_CONFIG` file, and point the `RING_CONFIG` env var at
/// it. mistral.rs reads that env var while building the pipeline (there is no
/// builder API for rank/world size), so this MUST run before `load_model_from_hf`.
/// Returns the temp-file guard, which must outlive the model.
fn configure_ring_distributed(cfg: &DistributedConfig) -> Result<tempfile::TempPath, ChatError> {
    debug_assert_eq!(cfg.backend, DistributedBackend::Ring);

    ensure_distributed_build(DistributedBackend::Ring)?;

    if let Err((param, message)) = cfg.validate() {
        return Err(ChatError::InvalidParamValueError {
            param: param.to_string(),
            message,
        });
    }

    let world_size = cfg.world_size();
    let rank = cfg.node_rank;
    let right = (rank + 1) % world_size;

    let ring = RingConfigFile {
        // Rank 0 listens for the replication channel on all interfaces (the
        // mistral.rs default of 0.0.0.0); other ranks must dial the head.
        master_ip: if rank == 0 {
            None
        } else {
            Some(cfg.nodes[0].trim().to_string())
        },
        master_port: RING_MASTER_PORT,
        port: ring_port(rank)?,
        right_port: ring_port(right)?,
        right_ip: Some(cfg.nodes[right].trim().to_string()),
        rank,
        world_size,
    };

    let json = serde_json::to_string_pretty(&ring)
        .boxed()
        .context(FailedToLoadModelSnafu)?;

    let mut file = tempfile::Builder::new()
        .prefix("spice-ring-")
        .suffix(".json")
        .tempfile()
        .boxed()
        .context(FailedToLoadModelSnafu)?;
    std::io::Write::write_all(&mut file, json.as_bytes())
        .boxed()
        .context(FailedToLoadModelSnafu)?;
    let path = file.into_temp_path();

    // SAFETY: set once during model initialization, before mistral.rs reads
    // `RING_CONFIG` while constructing the pipeline. Loading is not concurrent
    // with other environment access here, so no other thread races this write.
    unsafe {
        std::env::set_var("RING_CONFIG", path.as_os_str());
    }

    tracing::info!(
        rank,
        world_size,
        right = %cfg.nodes[right],
        "Configured distributed ring inference"
    );
    if rank != 0 {
        tracing::warn!(
            "This node is rank {rank} (not the head): it runs as a tensor-parallel compute replica, blocking inside model load instead of serving its own API. Send inference requests to rank 0 ({}).",
            cfg.nodes[0]
        );
    }

    Ok(path)
}

/// Map a ring rank to its TCP port (`RING_PORT_BASE + rank`), erroring rather
/// than silently truncating if it cannot fit in a `u16`.
fn ring_port(rank: usize) -> Result<u16, ChatError> {
    u16::try_from(rank)
        .ok()
        .and_then(|r| RING_PORT_BASE.checked_add(r))
        .ok_or_else(|| ChatError::InvalidParamValueError {
            param: "node_rank".to_string(),
            message: format!(
                "rank {rank} cannot be mapped to a TCP port (base {RING_PORT_BASE} + rank overflows u16)"
            ),
        })
}

/// A model that mistral.rs serves in this process: its load, its Spicepod name, and whether it
/// runs split across nodes over NCCL.
struct ServedModel {
    load: u64,
    name: String,
    nccl: bool,
}

/// The models mistral.rs serves in this process. mistral.rs reads an NCCL model's topology from
/// the process environment for as long as the model serves, not only while it loads: the head
/// reads `MISTRALRS_MN_HEAD_NUM_WORKERS` and `MISTRALRS_MN_HEAD_PORT` on every request it
/// replicates to the other ranks, and a worker reads `MISTRALRS_MN_WORKER_SERVER_ADDR` each
/// time it waits for the next one. Any other model mistral.rs serves reads the same variables
/// when it loads and when it serves, so it would either clear them under the NCCL model or
/// join the NCCL communicator itself. An NCCL model is therefore the only model mistral.rs
/// serves in its process, in whichever order the models load.
static SERVED: parking_lot::Mutex<Vec<ServedModel>> = parking_lot::Mutex::new(Vec::new());

/// Numbers each load, so a slot removes its own entry and not another load's of the same name.
static NEXT_LOAD: AtomicU64 = AtomicU64::new(0);

/// A model's entry among the models mistral.rs serves in this process, removed when the model
/// is dropped or its load fails.
struct ServedSlot {
    load: u64,
}

impl ServedSlot {
    fn claim(model: &str, nccl: bool) -> Result<Self, ChatError> {
        let mut served = SERVED.lock();
        if let Some(message) = process_conflict(
            model,
            nccl,
            served.iter().map(|other| (other.name.as_str(), other.nccl)),
        ) {
            return Err(ChatError::ModelCannotShareProcess { message });
        }
        let load = NEXT_LOAD.fetch_add(1, Ordering::Relaxed);
        served.push(ServedModel {
            load,
            name: model.to_string(),
            nccl,
        });
        Ok(Self { load })
    }
}

impl Drop for ServedSlot {
    fn drop(&mut self) {
        SERVED.lock().retain(|model| model.load != self.load);
    }
}

/// Why `model` may not load beside `served`, the models mistral.rs already serves in this
/// process, each with whether it runs with `distributed_backend: nccl`; `None` when it may.
fn process_conflict<'a>(
    model: &str,
    nccl: bool,
    served: impl IntoIterator<Item = (&'a str, bool)>,
) -> Option<String> {
    const WHY: &str = "mistral.rs reads an NCCL model's node topology from process-wide settings for as long as the model serves, so an NCCL model must be the only model mistral.rs serves in its process.";
    const SEE: &str = "See: https://spiceai.org/docs/components/models";
    let mut served = served.into_iter();
    if nccl {
        let (other, _) = served.next()?;
        return Some(format!(
            "Model '{model}' was not loaded: it runs with `distributed_backend: nccl`, and model '{other}' already runs on mistral.rs in this spiced process. {WHY} Serve '{other}' from a separate spiced instance, or remove `distributed_backend: nccl` from '{model}'. {SEE}"
        ));
    }
    let (nccl_model, _) = served.find(|(_, nccl)| *nccl)?;
    Some(format!(
        "Model '{model}' was not loaded: model '{nccl_model}' runs with `distributed_backend: nccl` in this spiced process. {WHY} Serve '{model}' from a separate spiced instance, or remove `distributed_backend: nccl` from '{nccl_model}'. {SEE}"
    ))
}

/// What a model that mistral.rs serves holds for as long as it is loaded: its entry among the
/// models mistral.rs serves in this process, and, on the ring, the `RING_CONFIG` file, which
/// is deleted when the model is dropped.
pub struct ProcessTopology {
    _slot: ServedSlot,
    _ring_config: Option<tempfile::TempPath>,
}

/// Prepares this process for mistral.rs to load `model`, distributed as `distributed` says or
/// on one node: refuses a model that cannot share the process with the models mistral.rs
/// already serves ([`SERVED`]), then sets the topology mistral.rs reads from the environment.
/// MUST run before the model loads, and the returned guard must live as long as the model.
pub(crate) async fn prepare_mistral_load(
    model: &str,
    distributed: Option<&DistributedConfig>,
) -> Result<ProcessTopology, ChatError> {
    // A build or topology error says what is wrong with this model alone, so it comes first.
    if let Some(cfg) = distributed {
        ensure_distributed_build(cfg.backend)?;
        if let Err((param, message)) = cfg.validate() {
            return Err(ChatError::InvalidParamValueError {
                param: param.to_string(),
                message,
            });
        }
    }
    let nccl = distributed.is_some_and(|cfg| cfg.backend == DistributedBackend::Nccl);
    let slot = ServedSlot::claim(model, nccl)?;
    let ring_config = match distributed {
        None => {
            apply_env_plan(&single_node_env_plan());
            None
        }
        Some(cfg) => match cfg.backend {
            DistributedBackend::Ring => Some(configure_ring_distributed(cfg)?),
            DistributedBackend::Nccl => {
                configure_nccl_distributed(cfg, model).await?;
                None
            }
        },
    };
    Ok(ProcessTopology {
        _slot: slot,
        _ring_config: ring_config,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring_cfg(node_rank: usize, n: usize) -> DistributedConfig {
        DistributedConfig {
            backend: DistributedBackend::Ring,
            node_rank,
            nodes: (0..n).map(|i| format!("10.0.0.{i}")).collect(),
            allow_insecure_connections: false,
            head_url: None,
        }
    }

    #[test]
    fn validate_accepts_two_node_ring() {
        ring_cfg(0, 2)
            .validate()
            .expect("2-node ring rank 0 is valid");
        ring_cfg(1, 2)
            .validate()
            .expect("2-node ring rank 1 is valid");
    }

    #[test]
    fn validate_rejects_fewer_than_two_nodes() {
        assert!(ring_cfg(0, 1).validate().is_err());
    }

    #[test]
    fn validate_accepts_world_sizes_that_are_not_powers_of_two() {
        // Three nodes is the smallest world size that pools a model too large for two,
        // and the smallest that is not a power of two.
        for world_size in [3usize, 5, 6, 7] {
            for rank in 0..world_size {
                ring_cfg(rank, world_size)
                    .validate()
                    .unwrap_or_else(|e| panic!("world size {world_size} rank {rank}: {e:?}"));
            }
        }
    }

    #[test]
    fn validate_rejects_rank_out_of_range() {
        for (rank, world_size) in [(2usize, 2usize), (3, 3)] {
            let err = ring_cfg(rank, world_size)
                .validate()
                .expect_err("a rank equal to the world size is out of range");
            // The error must be attributed to `node_rank`, not `nodes`.
            assert_eq!(err.0, "node_rank", "world size {world_size}");
        }
    }

    fn set(key: &'static str, value: &str) -> EnvChange {
        EnvChange::Set {
            key,
            value: value.to_string(),
        }
    }

    fn remove(key: &'static str) -> EnvChange {
        EnvChange::Remove { key }
    }

    #[test]
    fn nccl_head_plan_at_the_world_size_boundaries() {
        // 2 is the smallest world size `validate` accepts; 64 shows the worker count follows it.
        for (world_size, workers) in [(2usize, "1"), (3, "2"), (64, "63")] {
            assert_eq!(
                nccl_env_plan(world_size, NcclRole::Head),
                vec![
                    set("MISTRALRS_MN_GLOBAL_WORLD_SIZE", &world_size.to_string()),
                    set("MISTRALRS_MN_LOCAL_WORLD_SIZE", "1"),
                    set("MISTRALRS_MN_HEAD_NUM_WORKERS", workers),
                    set("MISTRALRS_MN_HEAD_PORT", "12344"),
                    // a node that was a worker in an earlier load must not stay one
                    remove("MISTRALRS_MN_WORKER_SERVER_ADDR"),
                    remove("MISTRALRS_MN_WORKER_ID"),
                ],
                "world size {world_size}"
            );
        }
    }

    #[test]
    fn nccl_worker_plan_numbers_workers_from_zero() {
        let head = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), NCCL_HEAD_PORT);
        // ranks 1 and world_size - 1 are the first and last workers
        for (world_size, rank, id) in [(2usize, 1usize, "0"), (3, 2, "1"), (64, 63, "62")] {
            assert_eq!(
                nccl_env_plan(world_size, NcclRole::Worker { id: rank - 1, head }),
                vec![
                    set("MISTRALRS_MN_GLOBAL_WORLD_SIZE", &world_size.to_string()),
                    set("MISTRALRS_MN_LOCAL_WORLD_SIZE", "1"),
                    set("MISTRALRS_MN_WORKER_SERVER_ADDR", "10.0.0.1:12344"),
                    set("MISTRALRS_MN_WORKER_ID", id),
                    // a node that was the head in an earlier load must not stay one
                    remove("MISTRALRS_MN_HEAD_NUM_WORKERS"),
                    remove("MISTRALRS_MN_HEAD_PORT"),
                ],
                "world size {world_size}, rank {rank}"
            );
        }
    }

    /// mistral.rs parses the worker's address with `str::parse::<SocketAddr>`, which takes no
    /// host name and needs an IPv6 address in brackets, so the plan carries the head's IPv4
    /// address, resolved from whatever `nodes` names it by.
    #[test]
    fn nccl_worker_dials_the_heads_ipv4_address() {
        for (node, expected) in [
            ("10.0.0.1", Ipv4Addr::new(10, 0, 0, 1)),
            (" 10.0.0.1 ", Ipv4Addr::new(10, 0, 0, 1)),
            // a port in the entry is the node's own, not the NCCL one
            ("10.0.0.1:8090", Ipv4Addr::new(10, 0, 0, 1)),
            ("localhost", Ipv4Addr::LOCALHOST),
        ] {
            let ip = head_ipv4("big", node).unwrap_or_else(|e| panic!("{node:?}: {e}"));
            assert_eq!(ip, expected, "{node:?}");
            let plan = nccl_env_plan(
                2,
                NcclRole::Worker {
                    id: 0,
                    head: SocketAddrV4::new(ip, NCCL_HEAD_PORT),
                },
            );
            let Some(EnvChange::Set { value, .. }) = plan
                .iter()
                .find(|change| matches!(change, EnvChange::Set { key, .. } if *key == MN_WORKER_SERVER_ADDR))
            else {
                panic!("{node:?}: the worker plan sets the head's address");
            };
            assert_eq!(
                value.parse::<std::net::SocketAddr>(),
                Ok(std::net::SocketAddr::V4(SocketAddrV4::new(
                    expected,
                    NCCL_HEAD_PORT
                ))),
                "{node:?}"
            );
        }
    }

    /// The head binds `0.0.0.0`, so a worker can reach it over IPv4 only.
    #[test]
    fn an_ipv6_head_is_refused() {
        for (node, host) in [
            ("2001:db8::1", "2001:db8::1"),
            ("::1", "::1"),
            ("[2001:db8::1]:12344", "[2001:db8::1]:12344"),
        ] {
            assert_eq!(
                head_ipv4("big", node),
                Err(format!(
                    "Model 'big' cannot reach the first node in `nodes`: '{host}' does not resolve to an IPv4 address on this node, and that node takes NCCL connections over IPv4 only. List each node by an IPv4 address, or by a name this node resolves to one. See: https://spiceai.org/docs/components/models"
                )),
                "{node:?}"
            );
        }
    }

    #[test]
    fn single_node_plan_clears_every_distributed_variable() {
        assert_eq!(
            single_node_env_plan(),
            vec![
                remove("RING_CONFIG"),
                remove("MISTRALRS_MN_GLOBAL_WORLD_SIZE"),
                remove("MISTRALRS_MN_LOCAL_WORLD_SIZE"),
                remove("MISTRALRS_MN_HEAD_NUM_WORKERS"),
                remove("MISTRALRS_MN_HEAD_PORT"),
                remove("MISTRALRS_MN_WORKER_SERVER_ADDR"),
                remove("MISTRALRS_MN_WORKER_ID"),
            ]
        );
    }

    #[test]
    fn every_node_of_an_nccl_model_sees_one_cuda_device() {
        for visible in [0usize, 1] {
            assert_eq!(one_cuda_device("big", visible), Ok(()), "{visible}");
        }
        for visible in [2usize, 8] {
            assert_eq!(
                one_cuda_device("big", visible),
                Err(format!(
                    "Model 'big' cannot split across nodes from this node: {visible} CUDA devices are visible here, but `distributed_backend: nccl` runs one rank per node, on one device, and mistral.rs counts a rank for each visible device, so the nodes would disagree about their ranks. Make one device visible to spiced on every node in `nodes`, such as with `CUDA_VISIBLE_DEVICES=0`. See: https://spiceai.org/docs/components/models"
                )),
                "{visible}"
            );
        }
    }

    #[test]
    fn a_build_refuses_the_backend_it_does_not_carry() {
        use DistributedBackend::{Nccl, Ring};
        assert_eq!(missing_backend(Ring, Some(Ring)), None);
        assert_eq!(missing_backend(Nccl, Some(Nccl)), None);
        assert_eq!(
            missing_backend(Ring, None),
            Some(
                "`distributed_backend: ring` was requested, but this build does not include multi-node distributed inference — a Spice enterprise feature (build with the `distributed` Cargo feature to enable it)."
            )
        );
        assert_eq!(
            missing_backend(Nccl, None),
            Some(
                "`distributed_backend: nccl` was requested, but this build does not include NCCL distributed inference (build with the `nccl` Cargo feature, which replaces `distributed`/`ring`)."
            )
        );
        assert_eq!(
            missing_backend(Ring, Some(Nccl)),
            Some(
                "`distributed_backend: ring` was requested, but this build carries the `nccl` backend instead, and a build carries only one: set `distributed_backend: nccl`, or use a build with the `distributed` Cargo feature."
            )
        );
        assert_eq!(
            missing_backend(Nccl, Some(Ring)),
            Some(
                "`distributed_backend: nccl` was requested, but this build carries the `ring` backend instead, and a build carries only one: set `distributed_backend: ring`, or use a build with the `nccl` Cargo feature."
            )
        );
    }

    #[test]
    fn an_nccl_model_is_the_only_model_mistral_rs_serves() {
        // alone, or beside models that are not NCCL, a model loads
        assert_eq!(process_conflict("big", true, []), None);
        assert_eq!(process_conflict("small", false, []), None);
        assert_eq!(
            process_conflict("small", false, [("tiny", false), ("ring", false)]),
            None
        );
        // an NCCL model after another model mistral.rs serves
        assert_eq!(
            process_conflict("big", true, [("small", false)]).as_deref(),
            Some(
                "Model 'big' was not loaded: it runs with `distributed_backend: nccl`, and model 'small' already runs on mistral.rs in this spiced process. mistral.rs reads an NCCL model's node topology from process-wide settings for as long as the model serves, so an NCCL model must be the only model mistral.rs serves in its process. Serve 'small' from a separate spiced instance, or remove `distributed_backend: nccl` from 'big'. See: https://spiceai.org/docs/components/models"
            )
        );
        // any model after an NCCL model, which it names even when it is not the first
        assert_eq!(
            process_conflict("small", false, [("tiny", false), ("big", true)]).as_deref(),
            Some(
                "Model 'small' was not loaded: model 'big' runs with `distributed_backend: nccl` in this spiced process. mistral.rs reads an NCCL model's node topology from process-wide settings for as long as the model serves, so an NCCL model must be the only model mistral.rs serves in its process. Serve 'small' from a separate spiced instance, or remove `distributed_backend: nccl` from 'big'. See: https://spiceai.org/docs/components/models"
            )
        );
    }

    /// The only test that touches the process's `SERVED` list, so tests running beside it in
    /// one process cannot see its entries.
    #[test]
    fn a_served_slot_is_released_when_its_model_is_dropped() {
        let refused = |result: Result<ServedSlot, ChatError>| match result {
            Err(ChatError::ModelCannotShareProcess { message }) => message,
            Err(other) => panic!("refused for another reason: {other}"),
            Ok(_) => panic!("loaded beside an NCCL model"),
        };
        // NCCL first, then another model
        let big = ServedSlot::claim("slot-big", true).expect("an NCCL model loads alone");
        assert!(
            refused(ServedSlot::claim("slot-small", false)).starts_with(
                "Model 'slot-small' was not loaded: model 'slot-big' runs with `distributed_backend: nccl`"
            )
        );
        drop(big);
        // another model first, then NCCL, which a released slot no longer blocks
        let small = ServedSlot::claim("slot-small", false)
            .expect("the NCCL model's slot was released when it was dropped");
        assert!(
            refused(ServedSlot::claim("slot-big", true)).starts_with(
                "Model 'slot-big' was not loaded: it runs with `distributed_backend: nccl`, and model 'slot-small' already runs"
            )
        );
        drop(small);
        let big = ServedSlot::claim("slot-big", true).expect("every slot was released");
        drop(big);
        assert!(
            SERVED
                .lock()
                .iter()
                .all(|model| !model.name.starts_with("slot-")),
            "no slot outlives its model"
        );
    }
}
