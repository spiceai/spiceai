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

use anyhow::{Context, Result, bail};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Method, Request, Response, StatusCode};
use rand::RngExt;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const MAX_PROXY_BODY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub enum S3LatencyMode {
    None,
    S3Standard,
    FixedMs(u64),
}

impl S3LatencyMode {
    pub fn parse(s: &str) -> Result<Self> {
        let lower = s.trim().to_ascii_lowercase();
        if lower == "none" || lower == "0" || lower == "0ms" {
            return Ok(Self::None);
        }
        if lower == "s3-standard" {
            return Ok(Self::S3Standard);
        }
        if let Some(ms_str) = lower.strip_suffix("ms") {
            let ms: u64 = ms_str
                .parse()
                .with_context(|| format!("Invalid latency '{s}'"))?;
            return Ok(Self::FixedMs(ms));
        }
        bail!(
            "Unsupported --s3-latency '{s}'. Use 's3-standard', 'none', or '<N>ms' (e.g. '20ms')."
        )
    }

    #[must_use]
    pub fn display_name(&self) -> String {
        match self {
            Self::None => "s3-0ms".to_string(),
            Self::S3Standard => "s3-standard".to_string(),
            Self::FixedMs(ms) => format!("s3-{ms}ms"),
        }
    }

    fn delay_for(self, method: &Method) -> Duration {
        match self {
            Self::None => Duration::ZERO,
            Self::FixedMs(ms) => Duration::from_millis(ms),
            Self::S3Standard => {
                let mut rng = rand::rng();
                let ms = match *method {
                    Method::GET | Method::HEAD => rng.random_range(10..=30),
                    _ => rng.random_range(40..=80),
                };
                Duration::from_millis(ms)
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct S3OpCounters {
    pub put_ops: AtomicU64,
    pub get_ops: AtomicU64,
    pub head_ops: AtomicU64,
    pub delete_ops: AtomicU64,
    pub list_ops: AtomicU64,
    pub conflicts_412: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    /// Requests on Cayenne data files (keys ending in `.vortex`), and on every other key.
    pub data: ClassCounters,
    pub other: ClassCounters,
}

/// Requests on one class of keys, by kind, plus the response bytes of its GETs.
#[derive(Debug, Default)]
pub struct ClassCounters {
    pub get_ops: AtomicU64,
    pub get_bytes: AtomicU64,
    pub head_ops: AtomicU64,
    pub put_ops: AtomicU64,
    /// Objects deleted: one per `DELETE`, and one per key a `DeleteObjects` request names.
    pub delete_ops: AtomicU64,
    pub list_ops: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ClassSnapshot {
    pub get_ops: u64,
    pub get_bytes: u64,
    pub head_ops: u64,
    pub put_ops: u64,
    pub delete_ops: u64,
    pub list_ops: u64,
}

impl ClassCounters {
    fn snapshot(&self) -> ClassSnapshot {
        ClassSnapshot {
            get_ops: self.get_ops.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            head_ops: self.head_ops.load(Ordering::Relaxed),
            put_ops: self.put_ops.load(Ordering::Relaxed),
            delete_ops: self.delete_ops.load(Ordering::Relaxed),
            list_ops: self.list_ops.load(Ordering::Relaxed),
        }
    }
}

impl ClassSnapshot {
    #[must_use]
    pub fn delta_since(&self, before: &Self) -> Self {
        Self {
            get_ops: self.get_ops.saturating_sub(before.get_ops),
            get_bytes: self.get_bytes.saturating_sub(before.get_bytes),
            head_ops: self.head_ops.saturating_sub(before.head_ops),
            put_ops: self.put_ops.saturating_sub(before.put_ops),
            delete_ops: self.delete_ops.saturating_sub(before.delete_ops),
            list_ops: self.list_ops.saturating_sub(before.list_ops),
        }
    }

    #[must_use]
    pub fn writes(&self) -> u64 {
        self.put_ops + self.delete_ops
    }
}

/// Proxy request counts split into Cayenne data files and everything else.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct S3ClassSnapshot {
    pub data: ClassSnapshot,
    pub other: ClassSnapshot,
}

impl S3ClassSnapshot {
    #[must_use]
    pub fn delta_since(&self, before: &Self) -> Self {
        Self {
            data: self.data.delta_since(&before.data),
            other: self.other.delta_since(&before.other),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct S3OpSnapshot {
    pub put_ops: u64,
    pub get_ops: u64,
    pub head_ops: u64,
    pub delete_ops: u64,
    pub list_ops: u64,
    pub conflicts_412: u64,
}

impl S3OpCounters {
    #[must_use]
    pub fn snapshot(&self) -> S3OpSnapshot {
        S3OpSnapshot {
            put_ops: self.put_ops.load(Ordering::Relaxed),
            get_ops: self.get_ops.load(Ordering::Relaxed),
            head_ops: self.head_ops.load(Ordering::Relaxed),
            delete_ops: self.delete_ops.load(Ordering::Relaxed),
            list_ops: self.list_ops.load(Ordering::Relaxed),
            conflicts_412: self.conflicts_412.load(Ordering::Relaxed),
        }
    }

    #[must_use]
    pub fn class_snapshot(&self) -> S3ClassSnapshot {
        S3ClassSnapshot {
            data: self.data.snapshot(),
            other: self.other.snapshot(),
        }
    }

    pub fn reset(&self) {
        self.put_ops.store(0, Ordering::Relaxed);
        self.get_ops.store(0, Ordering::Relaxed);
        self.head_ops.store(0, Ordering::Relaxed);
        self.delete_ops.store(0, Ordering::Relaxed);
        self.list_ops.store(0, Ordering::Relaxed);
        self.conflicts_412.store(0, Ordering::Relaxed);
        self.bytes_up.store(0, Ordering::Relaxed);
        self.bytes_down.store(0, Ordering::Relaxed);
    }
}

pub struct S3Backend {
    container_name: Option<String>,
    pub direct_endpoint: String,
    pub proxy_endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub counters: Arc<S3OpCounters>,
    proxy_task: JoinHandle<()>,
}

/// A `RustFS` container to start: its name, credentials, bucket, and an optional host
/// directory bind-mounted as its `/data`, so the objects outlive the container.
pub struct RustfsOptions<'a> {
    pub container_name: String,
    pub access_key: String,
    pub secret_key: String,
    pub bucket: String,
    pub data_dir: Option<&'a Path>,
}

impl S3Backend {
    pub async fn start_rustfs(run_id: &str, latency: S3LatencyMode) -> Result<Self> {
        Self::start_rustfs_with(
            RustfsOptions {
                container_name: format!("otlp-bench-rustfs-{run_id}"),
                access_key: "benchuser".to_string(),
                secret_key: format!("benchsecret-{run_id}"),
                bucket: "logs-bench".to_string(),
                data_dir: None,
            },
            latency,
        )
        .await
    }

    pub async fn start_rustfs_with(
        opts: RustfsOptions<'_>,
        latency: S3LatencyMode,
    ) -> Result<Self> {
        let RustfsOptions {
            container_name,
            access_key,
            secret_key,
            bucket,
            data_dir,
        } = opts;
        let volume_arg = match data_dir {
            Some(dir) => {
                std::fs::create_dir_all(dir)?;
                let abs = dir
                    .canonicalize()
                    .with_context(|| format!("Failed to resolve {}", dir.display()))?;
                Some(format!("{}:/data", abs.display()))
            }
            None => None,
        };

        let tmp_listener = TcpListener::bind("127.0.0.1:0").await?;
        let host_port = tmp_listener.local_addr()?.port();
        drop(tmp_listener);

        let mut docker_args = vec![
            "run".to_string(),
            "-d".to_string(),
            "--rm".to_string(),
            "--name".to_string(),
            container_name.clone(),
            "-p".to_string(),
            format!("127.0.0.1:{host_port}:9000"),
            "-e".to_string(),
            format!("RUSTFS_ACCESS_KEY={access_key}"),
            "-e".to_string(),
            format!("RUSTFS_SECRET_KEY={secret_key}"),
        ];
        if let Some(v) = &volume_arg {
            docker_args.push("-v".to_string());
            docker_args.push(v.clone());
        }
        docker_args.push("rustfs/rustfs:1.0.1".to_string());
        docker_args.push("/data".to_string());
        let status = Command::new("docker")
            .args(&docker_args)
            .output()
            .context("Failed to start rustfs/rustfs:1.0.1 container via docker")?;

        if !status.status.success() {
            let stderr = String::from_utf8_lossy(&status.stderr);
            if stderr.contains("is already in use") {
                bail!(
                    "container '{container_name}' already exists: an earlier run left it, or another run is using the same files. Once nothing uses it, remove it with `docker rm -fv {container_name}`"
                );
            }
            bail!("docker run rustfs failed: {stderr}");
        }
        // Until the backend owns the container, a step that fails below removes it.
        let mut container = ContainerGuard(Some(container_name));

        let direct_endpoint = format!("http://127.0.0.1:{host_port}");

        let http = reqwest::Client::new();
        let mut ready = false;
        for _ in 0..80 {
            if let Ok(resp) = http.get(format!("{direct_endpoint}/health")).send().await
                && resp.status().is_success()
            {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if !ready {
            bail!("RustFS did not become healthy at {direct_endpoint}/health");
        }

        let mut created = false;
        let mut last_err = String::new();
        for _ in 0..20 {
            let out = Command::new("aws")
                .args([
                    "--endpoint-url",
                    &direct_endpoint,
                    "s3api",
                    "create-bucket",
                    "--bucket",
                    &bucket,
                ])
                .env("AWS_ACCESS_KEY_ID", &access_key)
                .env("AWS_SECRET_ACCESS_KEY", &secret_key)
                .env("AWS_DEFAULT_REGION", "us-east-1")
                .output()
                .context("Failed to execute aws CLI to create RustFS bucket")?;
            last_err = String::from_utf8_lossy(&out.stderr).to_string();
            if out.status.success() || last_err.contains("BucketAlreadyOwnedByYou") {
                created = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if !created {
            bail!("Failed to create bucket '{bucket}' on RustFS: {last_err}");
        }

        let counters = Arc::new(S3OpCounters::default());
        let (proxy_addr, proxy_task) =
            start_counting_proxy(direct_endpoint.clone(), latency, Arc::clone(&counters)).await?;

        Ok(Self {
            container_name: container.0.take(),
            direct_endpoint,
            proxy_endpoint: format!("http://{proxy_addr}"),
            bucket,
            access_key,
            secret_key,
            counters,
            proxy_task,
        })
    }

    /// List all `.vortex` object sizes directly against `RustFS` (bypassing the proxy).
    pub fn list_vortex_file_sizes(&self) -> Result<Vec<u64>> {
        Ok(self
            .list_objects()?
            .into_iter()
            .filter(|(key, _)| key.ends_with(".vortex"))
            .map(|(_, size)| size)
            .collect())
    }

    /// List every object key and size in the bucket directly against `RustFS` (bypassing the
    /// proxy).
    pub fn list_objects(&self) -> Result<Vec<(String, u64)>> {
        let mut objects = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut args = vec![
                "--endpoint-url",
                &self.direct_endpoint,
                "s3api",
                "list-objects-v2",
                "--bucket",
                &self.bucket,
                "--output",
                "json",
            ];
            let token_owned;
            if let Some(tok) = &continuation_token {
                token_owned = tok.clone();
                args.push("--continuation-token");
                args.push(&token_owned);
            }

            let out = Command::new("aws")
                .args(&args)
                .env("AWS_ACCESS_KEY_ID", &self.access_key)
                .env("AWS_SECRET_ACCESS_KEY", &self.secret_key)
                .env("AWS_DEFAULT_REGION", "us-east-1")
                .output()
                .context("Failed to list S3 objects via aws CLI")?;

            if !out.status.success() {
                bail!(
                    "aws s3api list-objects-v2 failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }

            let v: serde_json::Value = serde_json::from_slice(&out.stdout)?;
            if let Some(contents) = v.get("Contents").and_then(|c| c.as_array()) {
                for item in contents {
                    let key = item.get("Key").and_then(|k| k.as_str()).unwrap_or("");
                    if let Some(size) = item.get("Size").and_then(serde_json::Value::as_u64) {
                        objects.push((key.to_string(), size));
                    }
                }
            }

            let truncated = v
                .get("IsTruncated")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if truncated {
                continuation_token = v
                    .get("NextContinuationToken")
                    .and_then(|t| t.as_str())
                    .map(ToString::to_string);
                if continuation_token.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(objects)
    }

    pub fn cleanup(&mut self) {
        self.proxy_task.abort();
        if let Some(name) = self.container_name.take() {
            remove_container(&name);
        }
    }
}

/// Removes a started container when dropped, unless its name was taken out first.
struct ContainerGuard(Option<String>);

impl Drop for ContainerGuard {
    fn drop(&mut self) {
        if let Some(name) = self.0.take() {
            remove_container(&name);
        }
    }
}

/// Removes the container `name`, and says how to remove it when `docker` could not.
fn remove_container(name: &str) {
    if let Err(err) = remove_container_with("docker".as_ref(), name) {
        eprintln!(
            "[otlp-logs-bench] WARN container '{name}' is still there: {err:#}. Remove it with `docker rm -fv {name}`"
        );
    }
}

fn remove_container_with(docker: &std::ffi::OsStr, name: &str) -> Result<()> {
    // -v: removing the container by hand would leave its anonymous /data volume behind.
    let out = Command::new(docker)
        .args(["rm", "-fv", name])
        .output()
        .context("Failed to execute `docker rm`")?;
    if !out.status.success() {
        bail!(
            "`docker rm` failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

impl Drop for S3Backend {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Recursively collect `.vortex` file sizes in a local state directory.
pub fn collect_local_vortex_sizes(dir: &Path) -> Vec<u64> {
    let mut sizes = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex")
                && let Ok(meta) = entry.metadata()
            {
                sizes.push(meta.len());
            }
        }
    }
    sizes
}

#[derive(Clone)]
struct ProxyState {
    upstream_base: Arc<String>,
    latency: S3LatencyMode,
    counters: Arc<S3OpCounters>,
    client: reqwest::Client,
}

async fn start_counting_proxy(
    upstream_base: String,
    latency: S3LatencyMode,
    counters: Arc<S3OpCounters>,
) -> Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .build()
        .context("Failed to build S3 proxy HTTP client")?;

    let state = ProxyState {
        upstream_base: Arc::new(upstream_base),
        latency,
        counters,
        client,
    };

    let app = Router::new().fallback(proxy_handler).with_state(state);
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok((addr, handle))
}

async fn proxy_handler(State(state): State<ProxyState>, req: Request<Body>) -> Response<Body> {
    let method = req.method().clone();
    let pq = req
        .uri()
        .path_and_query()
        .map_or("/", http::uri::PathAndQuery::as_str)
        .to_string();

    let is_list = method == Method::GET
        && (pq.contains("list-type=2") || pq.contains("prefix=") || pq.contains("delimiter="));
    let is_data = pq.split('?').next().is_some_and(|p| p.ends_with(".vortex"));
    let class = if is_data {
        &state.counters.data
    } else {
        &state.counters.other
    };
    let delete_objects = method == Method::POST && is_delete_objects(&pq);
    match method {
        Method::PUT | Method::POST => {
            state.counters.put_ops.fetch_add(1, Ordering::Relaxed);
            // A `DeleteObjects` request names its keys in the body: counted by class below.
            if !delete_objects {
                class.put_ops.fetch_add(1, Ordering::Relaxed);
            }
        }
        Method::HEAD => {
            state.counters.head_ops.fetch_add(1, Ordering::Relaxed);
            class.head_ops.fetch_add(1, Ordering::Relaxed);
        }
        Method::DELETE => {
            state.counters.delete_ops.fetch_add(1, Ordering::Relaxed);
            class.delete_ops.fetch_add(1, Ordering::Relaxed);
        }
        Method::GET => {
            if is_list {
                state.counters.list_ops.fetch_add(1, Ordering::Relaxed);
                class.list_ops.fetch_add(1, Ordering::Relaxed);
            } else {
                state.counters.get_ops.fetch_add(1, Ordering::Relaxed);
                class.get_ops.fetch_add(1, Ordering::Relaxed);
            }
        }
        _ => {}
    }
    let count_get_bytes = method == Method::GET && !is_list;

    let delay = state.latency.delay_for(&method);
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }

    let (parts, body) = req.into_parts();
    let req_bytes = match to_bytes(body, MAX_PROXY_BODY_BYTES).await {
        Ok(b) => b,
        Err(err) => {
            return error_response(StatusCode::BAD_REQUEST, &format!("proxy body error: {err}"));
        }
    };
    state
        .counters
        .bytes_up
        .fetch_add(req_bytes.len() as u64, Ordering::Relaxed);
    if delete_objects {
        let (data, other) = delete_objects_key_counts(&req_bytes);
        state
            .counters
            .data
            .delete_ops
            .fetch_add(data, Ordering::Relaxed);
        state
            .counters
            .other
            .delete_ops
            .fetch_add(other, Ordering::Relaxed);
    }

    let url = format!("{}{pq}", state.upstream_base);
    let mut upstream_req = state.client.request(parts.method, &url);
    for (k, v) in &parts.headers {
        // Preserve Host and all AWS SigV4 signed headers verbatim.
        upstream_req = upstream_req.header(k, v);
    }

    let upstream_resp = match upstream_req.body(req_bytes).send().await {
        Ok(r) => r,
        Err(err) => {
            return error_response(
                StatusCode::BAD_GATEWAY,
                &format!("upstream S3 proxy error: {err}"),
            );
        }
    };

    let status = upstream_resp.status();
    if status == StatusCode::PRECONDITION_FAILED {
        state.counters.conflicts_412.fetch_add(1, Ordering::Relaxed);
    }

    let resp_headers = upstream_resp.headers().clone();
    let resp_bytes = match upstream_resp.bytes().await {
        Ok(b) => b,
        Err(err) => {
            return error_response(
                StatusCode::BAD_GATEWAY,
                &format!("upstream response read error: {err}"),
            );
        }
    };
    state
        .counters
        .bytes_down
        .fetch_add(resp_bytes.len() as u64, Ordering::Relaxed);
    if count_get_bytes {
        class
            .get_bytes
            .fetch_add(resp_bytes.len() as u64, Ordering::Relaxed);
    }

    let mut builder = Response::builder().status(status);
    for (k, v) in &resp_headers {
        if k == http::header::TRANSFER_ENCODING {
            continue;
        }
        builder = builder.header(k, v);
    }
    builder.body(Body::from(resp_bytes)).unwrap_or_else(|_| {
        error_response(StatusCode::INTERNAL_SERVER_ERROR, "response build failed")
    })
}

fn error_response(status: StatusCode, msg: &str) -> Response<Body> {
    let mut resp = Response::new(Body::from(msg.to_string()));
    *resp.status_mut() = status;
    resp
}

/// Whether `path_and_query` is an S3 `DeleteObjects` call (`POST /<bucket>?delete`).
fn is_delete_objects(path_and_query: &str) -> bool {
    path_and_query.split_once('?').is_some_and(|(_, query)| {
        query
            .split('&')
            .any(|param| param == "delete" || param.starts_with("delete="))
    })
}

/// The keys a `DeleteObjects` body names, as (data files, other objects).
fn delete_objects_key_counts(body: &[u8]) -> (u64, u64) {
    let text = String::from_utf8_lossy(body);
    let (mut data, mut other) = (0, 0);
    for part in text.split("<Key>").skip(1) {
        let key = part.split("</Key>").next().unwrap_or(part);
        if key.ends_with(".vortex") {
            data += 1;
        } else {
            other += 1;
        }
    }
    (data, other)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sends S3 requests through the counting proxy to a stub upstream and checks how each is
    /// classified.
    #[tokio::test]
    async fn proxy_counts_data_file_requests_including_bulk_deletes() {
        let upstream = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the stub upstream");
        let upstream_addr = upstream.local_addr().expect("stub upstream address");
        let stub = tokio::spawn(async move {
            let app = Router::new().fallback(|| async { "ok" });
            let _ = axum::serve(upstream, app).await;
        });
        let counters = Arc::new(S3OpCounters::default());
        let (proxy_addr, proxy) = start_counting_proxy(
            format!("http://{upstream_addr}"),
            S3LatencyMode::None,
            Arc::clone(&counters),
        )
        .await
        .expect("start the counting proxy");
        let base = format!("http://{proxy_addr}");
        let http = reqwest::Client::new();

        let bulk = "<Delete><Object><Key>state/data/a.vortex</Key></Object><Object><Key>state/data/b.vortex</Key></Object><Object><Key>state/_log/1.json</Key></Object></Delete>";
        for req in [
            http.put(format!("{base}/bucket/state/data/a.vortex"))
                .body("x"),
            http.get(format!("{base}/bucket/state/data/a.vortex")),
            http.delete(format!("{base}/bucket/state/data/c.vortex")),
            http.post(format!("{base}/bucket?delete=")).body(bulk),
            http.post(format!("{base}/bucket?delete")).body(bulk),
            http.put(format!("{base}/bucket/state/_log/2.json"))
                .body("x"),
            http.get(format!("{base}/bucket?list-type=2&prefix=state/")),
        ] {
            let status = req.send().await.expect("send through the proxy").status();
            assert_eq!(status, StatusCode::OK);
        }
        proxy.abort();
        stub.abort();

        assert_eq!(
            counters.class_snapshot(),
            S3ClassSnapshot {
                data: ClassSnapshot {
                    get_ops: 1,
                    get_bytes: 2,
                    head_ops: 0,
                    put_ops: 1,
                    delete_ops: 5,
                    list_ops: 0,
                },
                other: ClassSnapshot {
                    get_ops: 0,
                    get_bytes: 0,
                    head_ops: 0,
                    put_ops: 1,
                    delete_ops: 2,
                    list_ops: 1,
                },
            }
        );
    }

    /// A `docker` that prints `stderr` and exits with `code`.
    fn fake_docker(dir: &Path, stderr: &str, code: i32) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("docker");
        std::fs::write(
            &path,
            format!("#!/bin/sh\necho '{stderr}' >&2\nexit {code}\n"),
        )
        .expect("write the fake docker");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("make the fake docker executable");
        path
    }

    #[test]
    fn a_container_removal_that_fails_is_reported() {
        let dir = tempfile::tempdir().expect("temporary directory");
        let failing = fake_docker(dir.path(), "Error response from daemon: no", 1);
        let Err(err) = remove_container_with(failing.as_os_str(), "some-container") else {
            panic!("a `docker rm` that exits with 1 must be an error");
        };
        assert_eq!(
            err.to_string(),
            "`docker rm` failed: Error response from daemon: no"
        );

        let working = fake_docker(dir.path(), "", 0);
        remove_container_with(working.as_os_str(), "some-container")
            .expect("a `docker rm` that exits with 0 removed the container");

        let Err(err) = remove_container_with(dir.path().join("missing").as_os_str(), "c") else {
            panic!("a `docker` that cannot run must be an error");
        };
        assert_eq!(err.to_string(), "Failed to execute `docker rm`");
    }
}
