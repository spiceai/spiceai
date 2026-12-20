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

//! A model split tensor-parallel across the nodes of a `distributed_backend` topology. Every
//! node serves its GPU through llama.cpp's RPC backend; rank 0, the head, also serves the API:
//! it reaches every node's GPU, its own included, and splits each weight across them. The
//! nodes add up their partial results over direct connections between every pair of them.

use std::io::{ErrorKind, Read};
use std::net::{IpAddr, Shutdown, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
};
use async_trait::async_trait;
use llama_cpp::Backend;
use llama_cpp::rpc::{self, Device};
use llms::chat::nsql::SqlGeneration;
use llms::chat::{
    Chat, DistributedConfig, Error as ChatError, OnLostRank, Result, ensure_insecure_allowed,
};

/// Rank `r` serves its GPU on this port plus `r`; llama.cpp's pairwise connections between the
/// ranks use the ports 1000 above.
pub(crate) const RPC_PORT_BASE: u16 = 12345;

/// How long the head waits for every other rank to serve its GPU.
const RANK_WAIT: Duration = Duration::from_secs(600);

/// How often the head says which ranks it is still waiting for.
const RANK_WAIT_NOTE: Duration = Duration::from_secs(30);

/// Threads llama.cpp's RPC server uses for work it runs on the CPU.
const RPC_THREADS: usize = 4;

/// How long one probe of a rank's port waits for the connection, and then for the server to
/// close it.
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// How long this node's GPU server has to start accepting connections.
const SERVE_START: Duration = Duration::from_secs(30);

/// Whether something accepts connections at `endpoint`.
fn listening(endpoint: &str) -> bool {
    endpoint.to_socket_addrs().is_ok_and(|mut addrs| {
        addrs.any(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok())
    })
}

/// Whether the server at `endpoint` took a connection and is done with it: the probe connects,
/// sends nothing, and waits for the server to close the connection, as llama.cpp's RPC server
/// does once it reads no request. The head connects to a rank only once this holds.
///
/// llama.cpp's RPC client aborts the process when it cannot connect. Its server takes one
/// connection at a time with a backlog of one, and on macOS a connection that arrives while
/// another waits for `accept` is reset. A probe that only connected would wait there while the
/// server is busy with another client, such as the rank's own [`listening`] check, and the
/// connection right after it would be reset. Once the server has closed this probe, nothing of
/// the head's waits in its queue.
fn took_probe(endpoint: &str) -> bool {
    endpoint.to_socket_addrs().is_ok_and(|mut addrs| {
        addrs.any(|addr| {
            let deadline = Instant::now() + PROBE_TIMEOUT;
            TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok_and(|mut probe| {
                probe.shutdown(Shutdown::Write).is_ok() && closed_by_peer(&mut probe, deadline)
            })
        })
    })
}

/// Reads `stream` until its peer closes it: true at the close, false on an error, or when the
/// peer is still sending or silent at `deadline`.
fn closed_by_peer(stream: &mut TcpStream, deadline: Instant) -> bool {
    let mut buf = [0_u8; 64];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() || stream.set_read_timeout(Some(left)).is_err() {
            return false;
        }
        match stream.read(&mut buf) {
            Ok(0) => return true,
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
}

fn port(rank: usize) -> Result<u16> {
    u16::try_from(rank)
        .ok()
        .and_then(|rank| RPC_PORT_BASE.checked_add(rank))
        .ok_or_else(|| failed(format!("node_rank {rank} is too large for a port")))
}

fn failed(message: String) -> ChatError {
    ChatError::FailedToLoadModel {
        source: message.into(),
    }
}

/// The host part of a `nodes` entry, which may carry a port.
fn host(node: &str) -> &str {
    let node = node.trim();
    match node.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') && port.parse::<u16>().is_ok() => host,
        _ => node,
    }
}

/// The IPv4 address a node listens on: llama.cpp binds its RPC server to an address, not a name.
fn ipv4(node: &str) -> Result<String> {
    let host = host(node);
    if let Ok(IpAddr::V4(addr)) = host.parse::<IpAddr>() {
        return Ok(addr.to_string());
    }
    (host, 0)
        .to_socket_addrs()
        .ok()
        .and_then(|mut addrs| addrs.find(std::net::SocketAddr::is_ipv4))
        .map(|addr| addr.ip().to_string())
        .ok_or_else(|| {
            failed(format!(
                "'{host}' in `nodes` does not resolve to an IPv4 address on this node. List each node by an IPv4 address or a name this node resolves to one."
            ))
        })
}

/// This node's GPU server: the endpoint it serves at, and whether its thread still runs.
struct Serving {
    endpoint: String,
    running: Arc<AtomicBool>,
}

/// The server of this node's GPUs, one per process: a model that loads again reuses it.
static SERVING: Mutex<Option<Serving>> = Mutex::new(None);

/// Serves this node's GPUs at `endpoint` on a thread of its own, once per process, and returns
/// whether that server still runs. The GPU counts as served only once the server accepts
/// connections; a server that could not start, or has stopped, is not reused, so a later load
/// starts it again. Blocks until the server accepts connections or fails.
fn serve_gpus(name: &str, endpoint: &str) -> Result<Arc<AtomicBool>> {
    let mut serving = SERVING.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(served) = serving.as_ref()
        && served.running.load(Ordering::Acquire)
    {
        return if served.endpoint == endpoint {
            Ok(Arc::clone(&served.running))
        } else {
            Err(failed(format!(
                "Model '{name}' would serve this node's GPU at {endpoint}, but this spiced already serves it at {} for another model. Restart spiced to change the node's address or rank.",
                served.endpoint
            )))
        };
    }
    let cannot = |reason: String| {
        failed(format!(
            "Model '{name}' could not serve this node's GPU at {endpoint}: {reason}"
        ))
    };
    let gpus = Device::local_gpus(Backend::get());
    if gpus.is_empty() {
        return Err(cannot(
            "this node has no GPU llama.cpp can use, so it cannot hold a share of a distributed model"
                .to_string(),
        ));
    }
    // llama.cpp's server fails to bind only inside its own thread; another process on the port
    // is found here, before the load reports the GPU served.
    drop(TcpListener::bind(endpoint).map_err(|e| {
        cannot(format!(
            "{e}. Stop what listens on that port, or give this node another address in `nodes`"
        ))
    })?);
    let running = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&running);
    let at = endpoint.to_string();
    thread::Builder::new()
        .name("llama-cpp-rpc".to_string())
        .spawn(move || {
            // Runs for the life of the process; it returns only when it cannot serve.
            if let Err(e) = rpc::serve(Backend::get(), &at, &gpus, None, RPC_THREADS) {
                tracing::error!("{e}");
            }
            flag.store(false, Ordering::Release);
        })
        .map_err(|e| cannot(format!("could not start the thread that serves it: {e}")))?;
    let started = Instant::now();
    loop {
        if !running.load(Ordering::Acquire) {
            return Err(cannot(
                "llama.cpp's RPC server stopped; see the lines it logged before this".to_string(),
            ));
        }
        if listening(endpoint) {
            break;
        }
        if started.elapsed() > SERVE_START {
            return Err(cannot(format!(
                "llama.cpp's RPC server did not accept connections within {}s",
                SERVE_START.as_secs()
            )));
        }
        thread::sleep(Duration::from_millis(100));
    }
    *serving = Some(Serving {
        endpoint: endpoint.to_string(),
        running: Arc::clone(&running),
    });
    Ok(running)
}

/// A rank other than 0 lends its GPU to the head and holds its share of the model there. Its
/// load completes once it serves the GPU, which it does for the life of the process, so the
/// models listed after it load too; it serves no requests itself and refuses them, naming
/// the head.
pub(crate) async fn lend_gpu(cfg: &DistributedConfig, name: &str) -> Result<Share> {
    ensure_insecure_allowed(cfg, name)?;
    let rank = cfg.node_rank;
    let (node, model) = (cfg.nodes[rank].clone(), name.to_string());
    // Resolving a node named by host name can block on DNS.
    let (endpoint, running) = tokio::task::spawn_blocking(move || {
        let endpoint = format!("{}:{}", ipv4(&node)?, port(rank)?);
        let running = serve_gpus(&model, &endpoint)?;
        Ok::<_, ChatError>((endpoint, running))
    })
    .await
    .map_err(|e| {
        failed(format!(
            "Model '{name}' could not serve this node's GPU: {e}"
        ))
    })??;
    let head = cfg
        .head_url
        .clone()
        .unwrap_or_else(|| host(&cfg.nodes[0]).to_string());
    tracing::info!(
        "Model '{name}': this node is rank {rank} of {} and holds its share of the model for the head at '{head}', which serves the model's requests; this node serves its GPU at {endpoint}.",
        cfg.world_size(),
    );
    Ok(Share {
        refusal: served_by_head(name, host(&cfg.nodes[0]), cfg.head_url.as_deref()),
        stopped: format!(
            "Model '{name}' no longer holds its share on this node: the server of this node's GPU at {endpoint} stopped. Restart spiced on this node."
        ),
        running,
    })
}

/// What a request to a rank other than 0 is answered with: the head's `head_url`, where clients
/// reach it, or else its address in `nodes`, which only the nodes may be able to reach.
fn served_by_head(name: &str, head: &str, head_url: Option<&str>) -> String {
    match head_url {
        Some(url) => format!(
            "Model '{name}' is served by the head at {url}; this machine holds part of it, so send requests there."
        ),
        None => format!(
            "Model '{name}' is served by the first machine in 'nodes' ({head}); this machine holds part of it. Set `head_url` to the address clients reach the head at to name it here."
        ),
    }
}

/// A model on a rank other than 0: this node's GPU holds a share of it for the head, which
/// serves every request.
pub(crate) struct Share {
    refusal: String,
    /// The health check's error once the GPU server has stopped.
    stopped: String,
    /// Whether this node's GPU server still runs.
    running: Arc<AtomicBool>,
}

impl Share {
    fn refuse(&self) -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: self.refusal.clone(),
            r#type: Some("invalid_request_error".to_string()),
            param: None,
            code: None,
        })
    }
}

#[async_trait]
impl Chat for Share {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    /// Healthy while this node's GPU server runs.
    async fn health(&self) -> Result<()> {
        if self.running.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(ChatError::HealthCheckError {
                source: self.stopped.clone().into(),
            })
        }
    }

    async fn chat_stream(
        &self,
        _req: CreateChatCompletionRequest,
    ) -> std::result::Result<ChatCompletionResponseStream, OpenAIError> {
        Err(self.refuse())
    }

    async fn chat_request(
        &self,
        _req: CreateChatCompletionRequest,
    ) -> std::result::Result<CreateChatCompletionResponse, OpenAIError> {
        Err(self.refuse())
    }
}

/// The address the head serves and reaches its own GPU at: its own entry in `nodes`, as every
/// rank serves at its own, so no GPU server listens on an interface `nodes` does not name.
/// Between nodes on RDMA that address belongs to the RDMA NIC, so the head's own GPU is driven
/// over the NIC's loopback like every other rank's GPU instead of over TCP on 127.0.0.1, which
/// on DGX Sparks decoded GLM-5.3 3% slower.
fn head_gpu_address(cfg: &DistributedConfig) -> Result<String> {
    ipv4(&cfg.nodes[0])
}

/// How often the head of a split checks its ranks' connections, to tell of one it lost.
const LOST_RANK_CHECK: Duration = Duration::from_secs(1);

/// The endpoints of a split's ranks, in rank order, which the head reaches their GPUs at.
#[derive(Debug)]
pub(crate) struct Ranks {
    endpoints: Vec<String>,
    /// Cleared when the model is dropped, which ends the watch of [`Ranks::new`].
    watching: Option<Arc<AtomicBool>>,
}

impl Ranks {
    /// The ranks of model `name` at `endpoints`. With `on_lost`, a thread checks their
    /// connections every [`LOST_RANK_CHECK`] while the model lives, and tells `on_lost` of the
    /// first rank lost.
    pub(crate) fn new(name: &str, endpoints: Vec<String>, on_lost: Option<OnLostRank>) -> Self {
        let watching = on_lost.map(|on_lost| {
            let watching = Arc::new(AtomicBool::new(true));
            // The watch ends on its own, once `watching` is cleared or it tells of a lost rank.
            let _watch = watch(
                name.to_string(),
                endpoints.clone(),
                Arc::clone(&watching),
                on_lost,
                rpc::connection_failed,
                LOST_RANK_CHECK,
            );
            watching
        });
        Self {
            endpoints,
            watching,
        }
    }

    /// A rank whose connection failed, and its endpoint.
    pub(crate) fn lost(&self) -> Option<(usize, &str)> {
        lost_rank(&self.endpoints, rpc::connection_failed)
            .map(|rank| (rank, self.endpoints[rank].as_str()))
    }
}

impl Drop for Ranks {
    fn drop(&mut self) {
        if let Some(watching) = &self.watching {
            watching.store(false, Ordering::Release);
        }
    }
}

/// Checks the connections to `endpoints` every `every`, on a thread of its own, while
/// `watching` is set: once one has `failed`, tells `on_lost` with the error each request of
/// model `name` gets, and stops. `None` when no thread can start.
fn watch(
    name: String,
    endpoints: Vec<String>,
    watching: Arc<AtomicBool>,
    on_lost: OnLostRank,
    failed: impl Fn(&str) -> bool + Send + 'static,
    every: Duration,
) -> Option<thread::JoinHandle<()>> {
    let model = name.clone();
    let spawned = thread::Builder::new()
        .name("llama-cpp-ranks".to_string())
        .spawn(move || {
            while watching.load(Ordering::Acquire) {
                if let Some(rank) = lost_rank(&endpoints, &failed) {
                    on_lost.notify(lost(&name, rank, &endpoints[rank]));
                    return;
                }
                thread::sleep(every);
            }
        });
    spawned
        .inspect_err(|e| {
            tracing::warn!(
                "Model '{model}' cannot watch the nodes it is split across: {e}. A lost node fails its requests, and nothing places the model again until one of those nodes restarts."
            );
        })
        .ok()
}

/// The first rank after the head's own GPU (rank 0) whose connection `failed`, else rank 0 if
/// its connection failed. A rank lost during an all-reduce also makes the head's own GPU server
/// drop the head, so rank 0's connection fails too, and the rank that stopped is the one to name.
fn lost_rank(endpoints: &[String], failed: impl Fn(&str) -> bool) -> Option<usize> {
    (1..endpoints.len())
        .chain(0..endpoints.len().min(1))
        .find(|&rank| failed(&endpoints[rank]))
}

/// The error of each request to a split that lost `rank`, and of its health check.
pub(crate) fn lost(name: &str, rank: usize, endpoint: &str) -> String {
    format!(
        "Model '{name}' lost rank {rank} at {endpoint}, a node it is split across: that node stopped, or the connection to it broke. The model fails every request until it loads again with every rank serving."
    )
}

/// The head serves its own GPU at its own `nodes` address, waits for every other rank
/// to serve theirs, and returns all of them in rank order, for the model to be split across,
/// with the ranks' endpoints.
pub(crate) async fn reach_ranks(
    cfg: &DistributedConfig,
    name: &str,
) -> Result<(Vec<Device>, Ranks)> {
    ensure_insecure_allowed(cfg, name)?;
    let world = cfg.world_size();
    let head_gpu = {
        let (cfg, model) = (cfg.clone(), name.to_string());
        // Finding the head's address and starting its GPU server both block.
        tokio::task::spawn_blocking(move || {
            let head_gpu = format!("{}:{}", head_gpu_address(&cfg)?, port(0)?);
            serve_gpus(&model, &head_gpu)?;
            Ok::<_, ChatError>(head_gpu)
        })
        .await
        .map_err(|e| {
            failed(format!(
                "Model '{name}' could not serve this node's GPU: {e}"
            ))
        })??
    };
    configure_comm(cfg);

    let mut endpoints = Vec::with_capacity(world);
    endpoints.push(head_gpu);
    for (rank, node) in cfg.nodes.iter().enumerate().skip(1) {
        endpoints.push(format!("{}:{}", host(node), port(rank)?));
    }

    let started = Instant::now();
    let mut noted = Instant::now();
    let mut devices: Vec<Option<Vec<Device>>> = vec![None; world];
    // Each rank's connection attempt runs on a blocking thread, and the loop never waits on one:
    // llama.cpp's handshake has no deadline, so a port that accepts and never answers would
    // otherwise hold the loop past `RANK_WAIT`. A rank gets a new attempt only once its last one
    // has ended.
    let mut attempts: Vec<Option<tokio::task::JoinHandle<Option<Vec<Device>>>>> =
        (0..world).map(|_| None).collect();
    loop {
        for (rank, endpoint) in endpoints.iter().enumerate() {
            if devices[rank].is_some() {
                continue;
            }
            match attempts[rank].take() {
                Some(attempt) if attempt.is_finished() => {
                    devices[rank] = attempt.await.ok().flatten();
                }
                Some(attempt) => attempts[rank] = Some(attempt),
                None => {
                    let at = endpoint.clone();
                    // llama.cpp's client aborts the process when it cannot connect, so every
                    // rank's server is probed first, the head's own included: a check of its
                    // own port can still wait in its queue.
                    attempts[rank] = Some(tokio::task::spawn_blocking(move || {
                        took_probe(&at)
                            .then(|| rpc::connect(Backend::get(), &at).ok())
                            .flatten()
                    }));
                }
            }
        }
        let missing: Vec<usize> = (0..world).filter(|&rank| devices[rank].is_none()).collect();
        if missing.is_empty() {
            break;
        }
        let waiting = missing
            .iter()
            .map(|&rank| format!("rank {rank} at {}", endpoints[rank]))
            .collect::<Vec<_>>()
            .join(", ");
        if started.elapsed() > RANK_WAIT {
            return Err(failed(format!(
                "Model '{name}' waited {}s for every node to serve its GPU, and {waiting} never did. Start spiced with the same spicepod and that node's `node_rank` on each node, and check the head reaches them on port {} and up.",
                RANK_WAIT.as_secs(),
                RPC_PORT_BASE
            )));
        }
        if noted.elapsed() > RANK_WAIT_NOTE {
            tracing::info!(
                "Model '{name}' is waiting for {waiting} to serve its GPU before it loads; start spiced with that `node_rank` there."
            );
            noted = Instant::now();
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let devices: Vec<Device> = devices.into_iter().flatten().flatten().collect();
    tracing::info!(
        "Model '{name}' is split across {} GPUs on {world} nodes: {}.",
        devices.len(),
        devices
            .iter()
            .map(Device::description)
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok((
        devices,
        Ranks::new(name, endpoints, cfg.on_lost_rank.clone()),
    ))
}

/// Where the ranks reach each other for the all-reduce: the split's device `i` first reaches device
/// `j` at the node `nodes` lists for it, and llama.cpp moves the pair to the fastest link the two
/// share. Device `d` is rank `d`. Every rank sums the partials in the same order in F32, so all
/// hold the same sum. The head also queues its reads and writes of the ranks' tensors instead of
/// waiting on each one's round trip, which llama.cpp leaves off for other RPC clients; only the
/// split reaches the ranks over RPC. A setting already in the environment wins.
fn configure_comm(cfg: &DistributedConfig) {
    let set = |key: &str, value: String| {
        if std::env::var_os(key).is_none() {
            // SAFETY: called during model init, before llama.cpp reads it, as the ring's
            // `RING_CONFIG` is set.
            unsafe { std::env::set_var(key, value) };
        }
    };
    set("GGML_RPC_COMM_MESH", "1".to_string());
    set("GGML_RPC_GET_ASYNC", "1".to_string());
    set("GGML_RPC_SET_ASYNC", "1".to_string());
    let mut hosts = Vec::new();
    for i in 1..cfg.world_size() {
        for (j, node) in cfg.nodes[..i].iter().enumerate() {
            hosts.push(format!("{i}:{j}={}", host(node)));
        }
    }
    set("GGML_RPC_COMM_HOSTS", hosts.join(","));
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::thread;
    use std::time::Duration;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::{
        PROBE_TIMEOUT, head_gpu_address, host, listening, lost, lost_rank, served_by_head,
        took_probe, watch,
    };
    use llms::chat::{DistributedBackend, DistributedConfig, OnLostRank};

    #[test]
    fn a_watch_tells_of_the_first_rank_lost_once_and_ends_with_the_model() {
        let endpoints = || vec!["10.0.0.1:50052".to_string(), "10.0.0.2:50053".to_string()];
        let every = Duration::from_millis(5);
        let (told, notices) = mpsc::channel();
        let failed = Arc::new(AtomicBool::new(false));
        let fails = Arc::clone(&failed);
        let watched = watch(
            "glm".to_string(),
            endpoints(),
            Arc::new(AtomicBool::new(true)),
            OnLostRank::new(move |message| told.send(message).expect("the test listens")),
            move |at| at == "10.0.0.2:50053" && fails.load(Ordering::Acquire),
            every,
        )
        .expect("the watch starts");
        assert!(
            notices.recv_timeout(Duration::from_millis(100)).is_err(),
            "no rank is lost yet"
        );
        failed.store(true, Ordering::Release);
        assert_eq!(
            notices
                .recv_timeout(Duration::from_secs(5))
                .expect("the lost rank is told"),
            "Model 'glm' lost rank 1 at 10.0.0.2:50053, a node it is split across: that node stopped, or the connection to it broke. The model fails every request until it loads again with every rank serving."
        );
        watched
            .join()
            .expect("the watch ends once it tells of a lost rank");
        assert!(notices.try_recv().is_err(), "a rank lost is told once");

        // A model dropped before it loses a rank tells nothing.
        let (told, notices) = mpsc::channel();
        let watching = Arc::new(AtomicBool::new(true));
        let failed = Arc::new(AtomicBool::new(false));
        let fails = Arc::clone(&failed);
        let watched = watch(
            "glm".to_string(),
            endpoints(),
            Arc::clone(&watching),
            OnLostRank::new(move |message| {
                let _ = told.send(message);
            }),
            move |_| fails.load(Ordering::Acquire),
            every,
        )
        .expect("the watch starts");
        watching.store(false, Ordering::Release);
        watched.join().expect("the watch ends with the model");
        failed.store(true, Ordering::Release);
        assert!(
            notices.try_recv().is_err(),
            "a dropped model's watch tells nothing"
        );
    }

    #[test]
    fn the_head_serves_its_gpu_only_at_its_own_nodes_address() {
        // rank 1 at a documentation address, which this node reaches through another interface
        let cfg = DistributedConfig {
            backend: DistributedBackend::Ring,
            node_rank: 0,
            nodes: vec!["127.0.0.1".to_string(), "192.0.2.1".to_string()],
            allow_insecure_connections: true,
            head_url: None,
            on_lost_rank: None,
        };
        assert_eq!(
            head_gpu_address(&cfg).expect("127.0.0.1 is an IPv4 address"),
            "127.0.0.1"
        );
    }

    #[test]
    fn a_request_to_another_rank_names_the_node_that_serves_the_model() {
        assert_eq!(
            served_by_head("deepseek-v4.1-flash", "10.42.9.100", None),
            "Model 'deepseek-v4.1-flash' is served by the first machine in 'nodes' (10.42.9.100); this machine holds part of it. Set `head_url` to the address clients reach the head at to name it here."
        );
    }

    #[test]
    fn a_request_to_another_rank_names_the_head_url_when_one_is_set() {
        assert_eq!(
            served_by_head("glm", "10.42.9.100", Some("http://192.168.1.100:8090")),
            "Model 'glm' is served by the head at http://192.168.1.100:8090; this machine holds part of it, so send requests there."
        );
    }

    #[test]
    fn a_lost_rank_is_named_before_the_heads_own_gpu() {
        let endpoints: Vec<String> = ["10.0.0.1:50052", "10.0.0.2:50053", "10.0.0.3:50054"]
            .map(String::from)
            .into();
        assert_eq!(lost_rank(&endpoints, |_| false), None);
        assert_eq!(lost_rank(&endpoints, |at| at == "10.0.0.1:50052"), Some(0));
        assert_eq!(lost_rank(&endpoints, |at| at != "10.0.0.2:50053"), Some(2));
        assert_eq!(lost_rank(&endpoints, |_| true), Some(1));
        assert_eq!(lost_rank(&[], |_| true), None);
        assert_eq!(
            lost("glm", 2, "10.0.0.3:50054"),
            "Model 'glm' lost rank 2 at 10.0.0.3:50054, a node it is split across: that node stopped, or the connection to it broke. The model fails every request until it loads again with every rank serving."
        );
    }

    #[test]
    fn a_node_entry_may_carry_a_port() {
        assert_eq!(host("10.42.9.100"), "10.42.9.100");
        assert_eq!(host(" 10.42.9.100:8090 "), "10.42.9.100");
        assert_eq!(host("spark-a"), "spark-a");
        assert_eq!(host("spark-a:8090"), "spark-a");
        // an IPv6 literal is not split at its colons
        assert_eq!(host("fe80::1"), "fe80::1");
    }

    /// A server shaped like llama.cpp's RPC server: a backlog of one, one client at a time, and
    /// a close for a client that sends no request. It stays with its first client for `busy`,
    /// answers the first client that sends a byte, and then stops.
    fn one_client_at_a_time(busy: Duration) -> (String, thread::JoinHandle<()>) {
        let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
        socket
            .bind("127.0.0.1:0".parse().expect("an address"))
            .expect("a port");
        let listener = socket
            .listen(1)
            .expect("the socket listens")
            .into_std()
            .expect("a std listener");
        listener
            .set_nonblocking(false)
            .expect("a blocking listener");
        let endpoint = listener.local_addr().expect("its address").to_string();
        let server = thread::spawn(move || {
            for (index, client) in listener.incoming().enumerate() {
                let Ok(mut client) = client else { return };
                if index == 0 {
                    thread::sleep(busy);
                    continue;
                }
                let mut byte = [0_u8; 1];
                if matches!(client.read(&mut byte), Ok(1)) {
                    client.write_all(&byte).expect("the reply");
                    return;
                }
            }
        });
        (endpoint, server)
    }

    /// The connection a head makes right after its probe reaches a rank whose server is busy
    /// with another client. On macOS, a second connection waiting for `accept` beside one
    /// already queued is reset, so a probe that only connects and closes leaves itself queued
    /// and the connection after it is reset, which llama.cpp's client aborts the process on.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_connection_after_a_probe_reaches_a_busy_server() {
        let (endpoint, server) = one_client_at_a_time(Duration::from_millis(200));
        let other = TcpStream::connect(&endpoint).expect("the server's first client");
        // the server takes it and stays with it
        thread::sleep(Duration::from_millis(20));
        assert!(
            took_probe(&endpoint),
            "the probe is served once the server is free"
        );
        let mut head =
            TcpStream::connect(&endpoint).expect("the connection after the probe is not refused");
        head.write_all(b"h")
            .expect("the connection after the probe is not reset");
        let mut reply = [0_u8; 1];
        head.read_exact(&mut reply)
            .expect("the server answers the connection after the probe");
        assert_eq!(&reply, b"h");
        drop(other);
        server.join().expect("the server ends");
    }

    /// A rank's own check of its port counts its server as listening while the server is busy
    /// with another client, such as a head that connected first, for longer than a probe waits.
    /// The head's probe, which waits for the server to finish with it, gives up at its deadline
    /// instead, so a rank that checked itself with it would report its server stopped while the
    /// server serves the head. Each check gets a server of its own: a check that only connects
    /// leaves its connection queued, and the next connection would be reset behind it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rank_serving_the_head_still_counts_its_server_listening() {
        let busy = || {
            let (endpoint, server) = one_client_at_a_time(PROBE_TIMEOUT * 3);
            let head = TcpStream::connect(&endpoint).expect("the server's first client");
            // the server takes it and stays with it
            thread::sleep(Duration::from_millis(20));
            (endpoint, server, head)
        };
        let (endpoint, _server, _head) = busy();
        assert!(
            listening(&endpoint),
            "the rank's check sees its server listening"
        );
        let (endpoint, _server, _head) = busy();
        let started = std::time::Instant::now();
        assert!(
            !took_probe(&endpoint),
            "the head's probe is not served while the server is busy"
        );
        let waited = started.elapsed();
        assert!(
            waited >= PROBE_TIMEOUT / 2 && waited < PROBE_TIMEOUT * 2,
            "the head's probe gives up at its deadline, after {waited:?}"
        );
    }

    /// A peer that keeps sending past the probe's deadline does not stretch the probe: it ends
    /// at its deadline, unanswered, even when the peer closes the connection soon after.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_probe_ends_at_its_deadline_while_the_peer_still_sends() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
        let endpoint = listener.local_addr().expect("its address").to_string();
        let peer = thread::spawn(move || {
            let (mut client, _) = listener.accept().expect("the probe");
            thread::sleep(PROBE_TIMEOUT * 7 / 10);
            client.write_all(b"x").expect("a byte before the deadline");
            thread::sleep(PROBE_TIMEOUT * 6 / 10);
        });
        let started = std::time::Instant::now();
        assert!(
            !took_probe(&endpoint),
            "a peer that closes only after the deadline has not finished with the probe"
        );
        let waited = started.elapsed();
        assert!(
            waited < PROBE_TIMEOUT * 6 / 5,
            "the probe ends at its deadline, after {waited:?}"
        );
        peer.join().expect("the peer ends");
    }
}
