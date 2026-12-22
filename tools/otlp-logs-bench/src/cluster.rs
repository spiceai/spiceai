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

use anyhow::{Context, Result, bail, ensure};
use std::ffi::OsString;
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub enum StateLocationConfig {
    LocalDir(PathBuf),
    S3 {
        endpoint: String,
        bucket: String,
        access_key: String,
        secret_key: String,
    },
}

pub struct NodeHandle {
    pub node_id: String,
    pub http_port: u16,
    pub flight_port: u16,
    /// Where to scrape the node's Prometheus `/metrics`, when it was started with one.
    pub metrics_addr: Option<SocketAddr>,
    pub log_path: PathBuf,
    child: Child,
    pub peak_rss_kib: Arc<AtomicU64>,
    pub cpu_pct_tenths_sum: Arc<AtomicU64>,
    pub cpu_samples: Arc<AtomicU64>,
    rss_task: Option<JoinHandle<()>>,
    rss_stop: Arc<AtomicBool>,
}

impl NodeHandle {
    #[must_use]
    pub fn http_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.http_port)
    }

    #[must_use]
    pub fn flight_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.flight_port)
    }

    #[must_use]
    pub fn metrics_url(&self) -> Option<String> {
        self.metrics_addr
            .map(|addr| format!("http://{addr}/metrics"))
    }

    #[must_use]
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    #[must_use]
    pub fn peak_rss_mib(&self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "RSS in KiB fits easily in f64")]
        let kib = self.peak_rss_kib.load(Ordering::Relaxed) as f64;
        kib / 1024.0
    }

    /// Average CPU cores consumed by this `spiced` process (`1.0` = one full core).
    #[must_use]
    pub fn avg_cpu_cores(&self) -> f64 {
        let samples = self.cpu_samples.load(Ordering::Relaxed);
        if samples == 0 {
            return 0.0;
        }
        #[expect(
            clippy::cast_precision_loss,
            reason = "CPU sample sums fit easily in f64"
        )]
        let avg_pct =
            (self.cpu_pct_tenths_sum.load(Ordering::Relaxed) as f64 / 10.0) / samples as f64;
        avg_pct / 100.0
    }

    pub fn reset_cpu_stats(&self) {
        self.cpu_pct_tenths_sum.store(0, Ordering::Relaxed);
        self.cpu_samples.store(0, Ordering::Relaxed);
    }

    pub fn stop_graceful(&mut self) {
        self.rss_stop.store(true, Ordering::Relaxed);
        if let Some(task) = self.rss_task.take() {
            task.abort();
        }
        if let Ok(Some(_)) = self.child.try_wait() {
            return;
        }
        let pid = self.child.id();
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .stderr(Stdio::null())
            .status();
        for _ in 0..600 {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for NodeHandle {
    fn drop(&mut self) {
        self.stop_graceful();
    }
}

pub struct LocalCluster {
    pub nodes: Vec<NodeHandle>,
    #[expect(
        dead_code,
        reason = "drop-guard keeping temporary Spicepod directories alive"
    )]
    work_root: tempfile::TempDir,
}

impl LocalCluster {
    pub async fn start(
        spiced_path: &Path,
        node_count: usize,
        state: &StateLocationConfig,
        partition_by: &[String],
        memory_limit: Option<&str>,
        cpu_per_node: Option<usize>,
        spiced_args: &[String],
    ) -> Result<Self> {
        ensure_one_metrics_address_per_node(node_count, spiced_args)?;
        let work_root = tempfile::Builder::new()
            .prefix("otlp-logs-bench-")
            .tempdir()
            .context("Failed to create temporary workspace directory")?;

        let spicepod_yaml = render_spicepod(state, partition_by, memory_limit);
        let mut nodes = Vec::with_capacity(node_count);

        for idx in 0..node_count {
            let node_id = format!("node-{}", idx + 1);
            let work_dir = work_root.path().join(&node_id);
            let handle = spawn_node(&NodeSpec {
                spiced_path,
                node_id: &node_id,
                work_dir: &work_dir,
                spicepod_yaml: &spicepod_yaml,
                cpu_cores: cpu_per_node,
                extra_args: spiced_args,
                metrics: true,
                rust_log: "warn,runtime=info",
            })
            .await?;
            nodes.push(handle);
        }

        Ok(Self { nodes, work_root })
    }

    /// Queries `/v1/datasets?status=true` on node-1 to find which `node_id` currently owns
    /// the writer lease for `otel_logs`, if reported.
    pub async fn detect_writer_node_index(&self, http: &reqwest::Client) -> usize {
        for node in &self.nodes {
            let url = format!("{}/v1/datasets?status=true", node.http_url());
            let Ok(resp) = http.get(&url).send().await else {
                continue;
            };
            let Ok(json) = resp.json::<serde_json::Value>().await else {
                continue;
            };
            if let Some(arr) = json.as_array() {
                for ds in arr {
                    let name = ds.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    if name == "otel_logs"
                        && let Some(writer) = ds.get("writer").and_then(|v| v.as_str())
                        && let Some(pos) = self.nodes.iter().position(|n| n.node_id == writer)
                    {
                        return pos;
                    }
                }
            }
        }
        0
    }
}

fn render_spicepod(
    state: &StateLocationConfig,
    partition_by: &[String],
    memory_limit: Option<&str>,
) -> String {
    let state_block = match state {
        StateLocationConfig::LocalDir(dir) => {
            format!("    location: file://{}/", dir.display())
        }
        StateLocationConfig::S3 {
            endpoint,
            bucket,
            access_key,
            secret_key,
        } => {
            format!(
                "    location: s3://{bucket}/state/\n\
                 \x20   params:\n\
                 \x20     s3_endpoint: {endpoint}\n\
                 \x20     s3_region: us-east-1\n\
                 \x20     s3_auth: key\n\
                 \x20     s3_key: {access_key}\n\
                 \x20     s3_secret: {secret_key}\n\
                 \x20     allow_http: 'true'"
            )
        }
    };

    let query_block = memory_limit.map_or_else(String::new, |limit| {
        format!("  query:\n    memory_limit: '{limit}'\n")
    });

    let partition_block = if partition_by.is_empty() {
        String::new()
    } else {
        let mut s = String::from("\n      partition_by:\n");
        for expr in partition_by {
            let _ = writeln!(s, "        - \"{expr}\"");
        }
        s
    };

    format!(
        "version: v1\n\
         kind: Spicepod\n\
         name: otlp-logs-bench\n\
         runtime:\n\
         \x20 params:\n\
         \x20   cayenne_vnext: enabled\n\
         {query_block}\
         \x20 caching:\n\
         \x20   sql_results:\n\
         \x20     enabled: false\n\
         \x20 state:\n\
         {state_block}\n\
         datasets:\n\
         \x20 - from: otlp:logs\n\
         \x20   name: otel_logs\n\
         \x20   access: read_write\n\
         \x20   time_column: timestamp\n\
         \x20   time_format: timestamptz\n\
         \x20   acceleration:\n\
         \x20     enabled: true\n\
         \x20     engine: cayenne\n\
         \x20     mode: file\n\
         \x20     refresh_mode: append{partition_block}\n"
    )
}

/// One `spiced` process to start: its Spicepod, working directory and flags.
pub struct NodeSpec<'a> {
    pub spiced_path: &'a Path,
    pub node_id: &'a str,
    /// Created if missing; holds `spicepod.yaml` and `spiced.log` (appended to across restarts).
    pub work_dir: &'a Path,
    pub spicepod_yaml: &'a str,
    pub cpu_cores: Option<usize>,
    pub extra_args: &'a [String],
    /// Bind Prometheus `/metrics` on a free loopback port.
    pub metrics: bool,
    pub rust_log: &'a str,
}

/// Starts one `spiced` and waits until `/v1/ready` answers.
pub async fn spawn_node(spec: &NodeSpec<'_>) -> Result<NodeHandle> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let node_id = spec.node_id.to_string();
    std::fs::create_dir_all(spec.work_dir)?;

    let spicepod_path = spec.work_dir.join("spicepod.yaml");
    std::fs::write(&spicepod_path, spec.spicepod_yaml)?;

    let http_port = free_port()?;
    let flight_port = free_port()?;
    let node_port = free_port()?;
    // A `--metrics` among the caller's flags is the one `spiced` gets, so that is the address
    // to scrape.
    let metrics_addr = match metrics_flag_addr(spec.extra_args) {
        Some(addr) => Some(scrape_addr(addr)?),
        None if spec.metrics => Some(SocketAddr::from((Ipv4Addr::LOCALHOST, free_port()?))),
        None => None,
    };

    let log_path = spec.work_dir.join("spiced.log");
    let stdout_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let stderr_file = stdout_file.try_clone()?;

    let mut cmd = Command::new(spec.spiced_path);
    cmd.current_dir(spec.work_dir)
        .args(node_args(
            &spicepod_path,
            http_port,
            flight_port,
            node_port,
            spec.cpu_cores,
            metrics_addr.map(|addr| addr.port()),
            spec.extra_args,
        ))
        .env("SPICE_INSTANCE_ID", &node_id)
        .env("RUST_LOG", spec.rust_log)
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));

    let child = cmd.spawn().with_context(|| {
        format!(
            "Failed to spawn spiced '{}' for {node_id}",
            spec.spiced_path.display()
        )
    })?;

    let pid = child.id();
    let peak_rss_kib = Arc::new(AtomicU64::new(0));
    let cpu_pct_tenths_sum = Arc::new(AtomicU64::new(0));
    let cpu_samples = Arc::new(AtomicU64::new(0));
    let rss_stop = Arc::new(AtomicBool::new(false));
    let rss_task = spawn_resource_monitor(
        pid,
        Arc::clone(&peak_rss_kib),
        Arc::clone(&cpu_pct_tenths_sum),
        Arc::clone(&cpu_samples),
        Arc::clone(&rss_stop),
    );

    let mut handle = NodeHandle {
        node_id: node_id.clone(),
        http_port,
        flight_port,
        metrics_addr,
        log_path,
        child,
        peak_rss_kib,
        cpu_pct_tenths_sum,
        cpu_samples,
        rss_task: Some(rss_task),
        rss_stop,
    };

    if let Err(err) = wait_until_ready(&http, &mut handle).await {
        let tail = read_log_tail(&handle.log_path, 30);
        handle.stop_graceful();
        bail!("{node_id} failed to become ready: {err}\n--- spiced.log tail ---\n{tail}");
    }
    Ok(handle)
}

async fn wait_until_ready(http: &reqwest::Client, node: &mut NodeHandle) -> Result<()> {
    let ready_url = format!("{}/v1/ready", node.http_url());
    for _ in 0..1200 {
        if let Ok(Some(exit)) = node.child.try_wait() {
            bail!("spiced exited early with status {exit}");
        }
        if let Ok(resp) = http.get(&ready_url).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    bail!("timed out after 300s waiting for {ready_url}")
}

fn spawn_resource_monitor(
    pid: u32,
    peak_kib: Arc<AtomicU64>,
    cpu_pct_tenths_sum: Arc<AtomicU64>,
    cpu_samples: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let pid_str = pid.to_string();
        while !stop.load(Ordering::Relaxed) {
            if let Ok(out) = Command::new("ps")
                .args(["-o", "rss=,%cpu=", "-p", &pid_str])
                .output()
                && out.status.success()
            {
                let text = String::from_utf8_lossy(&out.stdout);
                let mut parts = text.split_whitespace();
                if let Some(rss_str) = parts.next()
                    && let Ok(val) = rss_str.parse::<u64>()
                {
                    peak_kib.fetch_max(val, Ordering::Relaxed);
                }
                if let Some(cpu_str) = parts.next()
                    && let Ok(pct) = cpu_str.parse::<f64>()
                {
                    #[expect(
                        clippy::cast_possible_truncation,
                        clippy::cast_sign_loss,
                        reason = "non-negative percentage tenths"
                    )]
                    let tenths = (pct.max(0.0) * 10.0).round() as u64;
                    cpu_pct_tenths_sum.fetch_add(tenths, Ordering::Relaxed);
                    cpu_samples.fetch_add(1, Ordering::Relaxed);
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
}

/// The address of a `--metrics <addr>` or `--metrics=<addr>` among `args`, when the flag is there.
fn metrics_flag_addr(args: &[String]) -> Option<&str> {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--metrics" {
            return Some(args.next().map_or("", String::as_str));
        }
        if let Some(addr) = arg.strip_prefix("--metrics=") {
            return Some(addr);
        }
    }
    None
}

/// Where to scrape a node whose caller bound `/metrics` to `addr`: the same address, or the
/// loopback address of its family when it binds every interface.
fn scrape_addr(addr: &str) -> Result<SocketAddr> {
    let bind: SocketAddr = addr
        .parse()
        .with_context(|| format!("`--metrics` takes `<ip>:<port>`, not '{addr}'"))?;
    let ip = match bind.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    Ok(SocketAddr::new(ip, bind.port()))
}

/// Every node gets the caller's `spiced` flags, so a `--metrics` among them would bind several
/// nodes to one address.
fn ensure_one_metrics_address_per_node(node_count: usize, spiced_args: &[String]) -> Result<()> {
    ensure!(
        node_count <= 1 || metrics_flag_addr(spiced_args).is_none(),
        "`--metrics` among the `spiced` flags binds all {node_count} nodes to one address; omit it: each node gets its own `/metrics` port"
    );
    Ok(())
}

/// The `spiced` command line for one local node, ending with the caller's `extra_args`.
/// `metrics_port` binds Prometheus `/metrics` on loopback unless `extra_args` carries its own
/// `--metrics`, which `spiced` accepts only once.
fn node_args(
    spicepod_path: &Path,
    http_port: u16,
    flight_port: u16,
    node_port: u16,
    cpu_per_node: Option<usize>,
    metrics_port: Option<u16>,
    extra_args: &[String],
) -> Vec<OsString> {
    let mut args = vec![
        spicepod_path.as_os_str().to_owned(),
        "--http".into(),
        format!("127.0.0.1:{http_port}").into(),
        "--flight".into(),
        format!("127.0.0.1:{flight_port}").into(),
        "--node-bind-address".into(),
        format!("127.0.0.1:{node_port}").into(),
    ];
    if let Some(cpus) = cpu_per_node {
        args.push("--cpu-cores".into());
        args.push(cpus.to_string().into());
    }
    if let Some(port) = metrics_port
        && metrics_flag_addr(extra_args).is_none()
    {
        args.push("--metrics".into());
        args.push(format!("127.0.0.1:{port}").into());
    }
    args.extend(extra_args.iter().map(OsString::from));
    args
}

fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn read_log_tail(path: &Path, lines: usize) -> String {
    let Ok(content) = std::fs::read_to_string(path) else {
        return "<log unavailable>".to_string();
    };
    let all: Vec<&str> = content.lines().collect();
    let start = all.len().saturating_sub(lines);
    all[start..].join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spiced_accepts_node_args_with_cpu_budget() {
        let args = node_args(
            Path::new("spicepod.yaml"),
            8090,
            50051,
            50052,
            Some(2),
            None,
            &[],
        );
        let parsed =
            spiced_args::try_parse_from(std::iter::once(OsString::from("spiced")).chain(args))
                .unwrap_or_else(|err| panic!("spiced rejects the node command line: {err}"));
        assert_eq!(parsed.cpu_cores.as_deref(), Some("2"));
        assert_eq!(parsed.metrics, None);
    }

    #[test]
    fn spiced_gets_one_metrics_flag_and_the_callers_wins() {
        let metrics_of = |extra: &[String]| {
            let args = node_args(
                Path::new("spicepod.yaml"),
                8090,
                50051,
                50052,
                None,
                Some(9100),
                extra,
            );
            spiced_args::try_parse_from(std::iter::once(OsString::from("spiced")).chain(args))
                .unwrap_or_else(|err| panic!("spiced rejects the node command line: {err}"))
                .metrics
                .map(|addr| addr.to_string())
        };
        assert_eq!(metrics_of(&[]).as_deref(), Some("127.0.0.1:9100"));

        let separate = ["--metrics".to_string(), "127.0.0.1:9090".to_string()];
        assert_eq!(metrics_flag_addr(&separate), Some("127.0.0.1:9090"));
        assert_eq!(metrics_of(&separate).as_deref(), Some("127.0.0.1:9090"));

        let joined = ["--metrics=0.0.0.0:9091".to_string()];
        assert_eq!(metrics_flag_addr(&joined), Some("0.0.0.0:9091"));
        assert_eq!(metrics_of(&joined).as_deref(), Some("0.0.0.0:9091"));

        assert_eq!(metrics_flag_addr(&["--http".to_string()]), None);
    }

    #[test]
    fn a_callers_metrics_address_is_scraped_where_it_listens() {
        let scraped = |bind: &str| scrape_addr(bind).map(|addr| addr.to_string()).ok();
        assert_eq!(scraped("127.0.0.1:9090").as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(scraped("[::1]:9090").as_deref(), Some("[::1]:9090"));
        assert_eq!(scraped("0.0.0.0:9091").as_deref(), Some("127.0.0.1:9091"));
        assert_eq!(scraped("[::]:9091").as_deref(), Some("[::1]:9091"));
        let Err(err) = scrape_addr("not-an-address") else {
            panic!("an address that is not `<ip>:<port>` must be rejected");
        };
        assert_eq!(
            err.to_string(),
            "`--metrics` takes `<ip>:<port>`, not 'not-an-address'"
        );
    }

    #[test]
    fn a_callers_metrics_flag_is_rejected_for_several_nodes() {
        let flag = ["--metrics".to_string(), "127.0.0.1:9090".to_string()];
        let other = ["--allow-insecure-connections".to_string()];
        ensure_one_metrics_address_per_node(1, &flag).expect("one node may use the address");
        ensure_one_metrics_address_per_node(3, &other).expect("no `--metrics` to share");
        let Err(err) = ensure_one_metrics_address_per_node(2, &flag) else {
            panic!("two nodes cannot bind one address");
        };
        assert_eq!(
            err.to_string(),
            "`--metrics` among the `spiced` flags binds all 2 nodes to one address; omit it: each node gets its own `/metrics` port"
        );
    }

    #[test]
    fn render_spicepod_includes_memory_limit_only_when_set() {
        let state = StateLocationConfig::LocalDir(PathBuf::from("/tmp/state"));
        let without = render_spicepod(&state, &[], None);
        assert!(!without.contains("memory_limit"), "{without}");

        let with = render_spicepod(&state, &[], Some("4GiB"));
        assert!(
            with.contains("  query:\n    memory_limit: '4GiB'\n"),
            "{with}"
        );
    }
}
