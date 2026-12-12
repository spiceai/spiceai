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

use crate::cayenne_harvest::{CayenneHarvestOptions, harvest_cayenne_vnext};
use crate::corpus::{
    ChunkWriter, DEFAULT_FRAME_BATCH_SIZE, HarvestRecord, deterministic_trace_id,
    sanitize_source_slug, update_queries_manifest,
};
use anyhow::{Context, Result};
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{BufRead, BufReader, Cursor, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

/// Shared epoch timestamp (seconds) until which all GitHub API workers pause to preserve rate-limit headroom.
static PAUSE_UNTIL_EPOCH: AtomicI64 = AtomicI64::new(0);

/// Default number of GitHub REST API calls per hour left untouched for interactive `gh` and CI tooling.
pub const DEFAULT_GITHUB_RATE_LIMIT_RESERVE: u64 = 500;

/// Public OSS repositories used when `--repos` is not explicitly specified.
pub const DEFAULT_GITHUB_REPOS: &[&str] = &[
    "spiceai/spiceai",
    "spiceai/cookbook",
    "spiceai/docs",
    "spiceai/spice.js",
    "spiceai/gospice",
    "spiceai/spice-java",
    "spiceai/spice-dotnet",
    "spiceai/datafusion",
];

#[derive(Debug, Clone)]
pub struct HarvestConfig {
    pub out_dir: PathBuf,
    pub sources: Vec<String>,
    pub repos: Vec<String>,
    pub artifacts_repo: Option<String>,
    pub max_runs_per_repo: usize,
    pub max_artifacts: usize,
    pub target_raw_mib: u64,
    pub concurrency: usize,
    pub frame_batch_size: usize,
    pub chunk_mib: u64,
    pub github_rate_limit_reserve: u64,
    pub spice_sql_url: Option<String>,
    pub spice_sql_api_key: Option<String>,
    pub local_logs_dir: Option<PathBuf>,
    pub local_source_name: String,
    pub cayenne_options: Option<CayenneHarvestOptions>,
    pub cayenne_source_name: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct GithubActionsWatermark {
    /// Per-repo set of already-harvested workflow `run_id`s.
    seen_run_ids: BTreeMap<String, BTreeSet<u64>>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct GithubArtifactsWatermark {
    seen_artifact_ids: BTreeSet<u64>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct SpiceSqlWatermark {
    /// Last exported RFC3339 timestamp per SQL endpoint URL.
    last_timestamp: BTreeMap<String, String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct LocalFilesWatermark {
    /// Last consumed byte offset per relative file path (enables resuming appended log files).
    file_offsets: BTreeMap<String, u64>,
}

#[derive(Debug, Deserialize)]
struct RunsListResponse {
    workflow_runs: Vec<WorkflowRunItem>,
}

#[derive(Debug, Clone, Deserialize)]
struct WorkflowRunItem {
    id: u64,
    name: Option<String>,
    conclusion: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ArtifactsListResponse {
    artifacts: Vec<ArtifactItem>,
}

#[derive(Debug, Clone, Deserialize)]
struct ArtifactItem {
    id: u64,
    name: String,
    size_in_bytes: u64,
    expired: bool,
    archive_download_url: String,
}

pub async fn run_harvest(cfg: &HarvestConfig) -> Result<()> {
    // Validate all requested sources and required flags before performing any network I/O.
    for source in &cfg.sources {
        match source.as_str() {
            "github-actions" => {}
            "github-artifacts" => {
                if cfg
                    .artifacts_repo
                    .as_deref()
                    .is_none_or(|r| !r.contains('/'))
                {
                    anyhow::bail!(
                        "Source 'github-artifacts' requires --artifacts-repo <owner/name>"
                    );
                }
            }
            "spice-sql" => {
                if cfg.spice_sql_url.is_none() {
                    anyhow::bail!("Source 'spice-sql' requires --spice-sql <http://host:8090>");
                }
            }
            "local-files" => {
                if cfg.local_logs_dir.is_none() {
                    anyhow::bail!("Source 'local-files' requires --local-logs <dir>");
                }
            }
            "cayenne-vnext" => {
                if cfg.cayenne_options.is_none() {
                    anyhow::bail!(
                        "Source 'cayenne-vnext' requires --cayenne-state-location <s3://bucket/prefix|file:///path|/path>"
                    );
                }
            }
            other => {
                anyhow::bail!(
                    "Unknown harvest source '{other}'. Supported: github-actions, github-artifacts, spice-sql, local-files, cayenne-vnext"
                );
            }
        }
    }

    std::fs::create_dir_all(cfg.out_dir.join("manifest").join("watermarks"))?;
    let target_raw_bytes = cfg.target_raw_mib.saturating_mul(1024 * 1024);
    let chunk_bytes = cfg.chunk_mib.saturating_mul(1024 * 1024).max(1024 * 1024);

    let needs_gh = cfg
        .sources
        .iter()
        .any(|s| matches!(s.as_str(), "github-actions" | "github-artifacts"));
    let gh_token = if needs_gh {
        Some(resolve_github_token()?)
    } else {
        None
    };

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        .user_agent("spice-otlp-logs-bench-harvester/1.0")
        .build()?;

    let mut all_services: HashMap<String, u64> = HashMap::new();
    let mut all_tokens: HashMap<String, u64> = HashMap::new();
    let mut all_traces: Vec<String> = Vec::new();
    let mut total_harvested_raw: u64 = 0;
    let mut run_error: Option<anyhow::Error> = None;

    for source in &cfg.sources {
        let remaining_budget = target_raw_bytes.saturating_sub(total_harvested_raw);
        if target_raw_bytes > 0 && remaining_budget == 0 {
            eprintln!(
                "[harvest] Reached target_raw_mib={} MiB; skipping remaining source '{source}'",
                cfg.target_raw_mib
            );
            break;
        }

        let res: Result<()> = match source.as_str() {
            "github-actions" => {
                let token = gh_token
                    .as_deref()
                    .context("GitHub token required for github-actions")?;
                let mut writer = ChunkWriter::new(
                    &cfg.out_dir,
                    "github_actions",
                    cfg.frame_batch_size.max(1),
                    chunk_bytes,
                )?;
                let out =
                    harvest_github_actions(&http, token, cfg, remaining_budget, &mut writer).await;
                let finish_res = writer.finish();
                total_harvested_raw += writer.total_raw_bytes();
                merge_stats(&writer, &mut all_services, &mut all_tokens, &mut all_traces);
                out.and(finish_res)
            }
            "github-artifacts" => {
                let token = gh_token
                    .as_deref()
                    .context("GitHub token required for github-artifacts")?;
                let repo = cfg
                    .artifacts_repo
                    .as_deref()
                    .context("Source 'github-artifacts' requires --artifacts-repo <owner/name>")?;
                let mut writer = ChunkWriter::new(
                    &cfg.out_dir,
                    "github_artifacts",
                    cfg.frame_batch_size.max(1),
                    chunk_bytes,
                )?;
                let out = harvest_github_artifacts(
                    &http,
                    token,
                    repo,
                    cfg,
                    remaining_budget,
                    &mut writer,
                )
                .await;
                let finish_res = writer.finish();
                total_harvested_raw += writer.total_raw_bytes();
                merge_stats(&writer, &mut all_services, &mut all_tokens, &mut all_traces);
                out.and(finish_res)
            }
            "spice-sql" => {
                let url = cfg
                    .spice_sql_url
                    .as_deref()
                    .context("Source 'spice-sql' requires --spice-sql <http://host:8090>")?;
                let mut writer = ChunkWriter::new(
                    &cfg.out_dir,
                    "spice_sql",
                    cfg.frame_batch_size.max(1),
                    chunk_bytes,
                )?;
                let out = harvest_spice_sql(&http, url, cfg, remaining_budget, &mut writer).await;
                let finish_res = writer.finish();
                total_harvested_raw += writer.total_raw_bytes();
                merge_stats(&writer, &mut all_services, &mut all_tokens, &mut all_traces);
                out.and(finish_res)
            }
            "local-files" => {
                let dir = cfg
                    .local_logs_dir
                    .as_deref()
                    .context("Source 'local-files' requires --local-logs <dir>")?;
                let mut writer = ChunkWriter::new(
                    &cfg.out_dir,
                    &cfg.local_source_name,
                    cfg.frame_batch_size.max(1),
                    chunk_bytes,
                )?;
                let out = harvest_local_files(dir, cfg, remaining_budget, &mut writer);
                let finish_res = writer.finish();
                total_harvested_raw += writer.total_raw_bytes();
                merge_stats(&writer, &mut all_services, &mut all_tokens, &mut all_traces);
                out.and(finish_res)
            }
            "cayenne-vnext" => {
                let opts = cfg.cayenne_options.as_ref().context(
                    "Source 'cayenne-vnext' requires --cayenne-state-location <s3://bucket/prefix|file:///path|/path>",
                )?;
                let mut writer = ChunkWriter::new(
                    &cfg.out_dir,
                    &cfg.cayenne_source_name,
                    cfg.frame_batch_size.max(1),
                    chunk_bytes,
                )?;
                let out =
                    harvest_cayenne_vnext(&cfg.out_dir, opts, remaining_budget, &mut writer).await;
                let finish_res = writer.finish();
                total_harvested_raw += writer.total_raw_bytes();
                merge_stats(&writer, &mut all_services, &mut all_tokens, &mut all_traces);
                out.and(finish_res)
            }
            _ => unreachable!("sources validated above"),
        };

        if let Err(err) = res {
            run_error = Some(err);
            break;
        }
    }

    // Always refresh corpus-queries.json so durable chunks written before an error remain indexed.
    let manifest = update_queries_manifest(&cfg.out_dir, &all_services, &all_tokens, &all_traces)?;
    if let Some(err) = run_error {
        return Err(err);
    }

    #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
    let raw_mib = manifest.total_raw_bytes as f64 / (1024.0 * 1024.0);
    #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
    let zst_mib = manifest.total_zst_bytes as f64 / (1024.0 * 1024.0);
    eprintln!(
        "[harvest] Done. Corpus totals: {} chunks, {} rows, {:.2} MiB raw -> {:.2} MiB .otlp.zst",
        manifest.total_chunks, manifest.total_rows, raw_mib, zst_mib
    );
    Ok(())
}

async fn harvest_github_actions(
    http: &reqwest::Client,
    token: &str,
    cfg: &HarvestConfig,
    budget_bytes: u64,
    writer: &mut ChunkWriter,
) -> Result<()> {
    let wm_path = cfg
        .out_dir
        .join("manifest")
        .join("watermarks")
        .join("github_actions.json");
    let mut wm: GithubActionsWatermark = load_json_or_default(&wm_path);

    let per_repo_cap = cfg.max_runs_per_repo.max(1);
    let mut line_seq = 0u64;
    let today = chrono::Utc::now().date_naive();

    for repo in &cfg.repos {
        if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
            break;
        }
        let mut to_fetch: Vec<WorkflowRunItem> = Vec::new();
        let mut queued_ids: BTreeSet<u64> = BTreeSet::new();

        // Walk backward across 90 days in 3-day `created=` windows to avoid GitHub's 1,000-run query cap.
        'windows: for win_idx in 0..30i64 {
            let end_day = today - chrono::Duration::days(win_idx * 3);
            let start_day = end_day - chrono::Duration::days(2);
            let created_range = format!("{start_day}..{end_day}");
            let mut page = 1usize;

            while to_fetch.len() < per_repo_cap && page <= 10 {
                let url = format!(
                    "https://api.github.com/repos/{repo}/actions/runs?status=completed&created={created_range}&per_page=100&page={page}"
                );
                let resp =
                    github_get_with_ratelimit(http, token, &url, cfg.github_rate_limit_reserve)
                        .await
                        .with_context(|| format!("List Actions runs for {repo}"))?;
                if matches!(
                    resp.status(),
                    reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::NOT_FOUND
                ) {
                    eprintln!(
                        "[harvest:github-actions] Cannot list {repo}: HTTP {} (skipping repo)",
                        resp.status()
                    );
                    break 'windows;
                }
                if !resp.status().is_success() {
                    eprintln!(
                        "[harvest:github-actions] Skipping {repo} window {created_range} p{page}: HTTP {}",
                        resp.status()
                    );
                    break;
                }
                let body: RunsListResponse = resp.json().await?;
                let page_count = body.workflow_runs.len();
                if page_count == 0 {
                    break;
                }
                let seen = wm.seen_run_ids.entry(repo.clone()).or_default();
                for run in body.workflow_runs {
                    if seen.contains(&run.id) || !queued_ids.insert(run.id) {
                        continue;
                    }
                    if !matches!(
                        run.conclusion.as_deref(),
                        Some("success" | "failure" | "timed_out")
                    ) {
                        continue;
                    }
                    if run.name.as_deref().is_some_and(is_low_signal_workflow) {
                        continue;
                    }
                    to_fetch.push(run);
                    if to_fetch.len() >= per_repo_cap {
                        break 'windows;
                    }
                }
                if page_count < 100 {
                    break;
                }
                page += 1;
            }
        }

        if to_fetch.is_empty() {
            eprintln!("[harvest:github-actions] {repo}: 0 new runs");
            continue;
        }
        eprintln!(
            "[harvest:github-actions] {repo}: downloading {} new runs (concurrency={})...",
            to_fetch.len(),
            cfg.concurrency
        );

        let mut repo_rows = 0u64;
        let mut repo_runs_ok = 0usize;

        for batch_runs in to_fetch.chunks(40) {
            if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
                break;
            }
            let repo_owned = repo.clone();
            let token_owned = token.to_string();
            let reserve = cfg.github_rate_limit_reserve;
            let fetches = stream::iter(batch_runs.to_vec())
                .map(|run| {
                    let http = http.clone();
                    let repo = repo_owned.clone();
                    let token = token_owned.clone();
                    async move {
                        let url = format!(
                            "https://api.github.com/repos/{repo}/actions/runs/{}/logs",
                            run.id
                        );
                        let res = github_get_with_ratelimit(&http, &token, &url, reserve).await;
                        match res {
                            Ok(r) if r.status().is_success() => match r.bytes().await {
                                Ok(b) => (run, DownloadOutcome::Bytes(b)),
                                Err(_) => (run, DownloadOutcome::TransientFailure),
                            },
                            Ok(r)
                                if matches!(
                                    r.status(),
                                    reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
                                ) =>
                            {
                                (run, DownloadOutcome::ExpiredOrEmpty)
                            }
                            _ => (run, DownloadOutcome::TransientFailure),
                        }
                    }
                })
                .buffer_unordered(cfg.concurrency.max(1));

            futures::pin_mut!(fetches);
            let mut completed_ids: Vec<u64> = Vec::new();

            while let Some((run, outcome)) = fetches.next().await {
                let zip_bytes = match outcome {
                    DownloadOutcome::Bytes(b) if !b.is_empty() => b,
                    DownloadOutcome::ExpiredOrEmpty | DownloadOutcome::Bytes(_) => {
                        completed_ids.push(run.id);
                        continue;
                    }
                    DownloadOutcome::TransientFailure => {
                        // Leave unrecorded so the next invocation retries transient network/5xx failures.
                        continue;
                    }
                };
                let wf_name = run
                    .name
                    .as_deref()
                    .unwrap_or("workflow")
                    .chars()
                    .take(48)
                    .collect::<String>();
                let svc = format!("gha/{repo}/{}", slugify(&wf_name));

                let Ok(mut archive) = zip::ZipArchive::new(Cursor::new(zip_bytes.as_ref())) else {
                    continue;
                };
                let mut extracted_any = false;
                let mut hit_budget = false;
                for i in 0..archive.len() {
                    let Ok(entry) = archive.by_index(i) else {
                        continue;
                    };
                    if entry.is_dir() {
                        continue;
                    }
                    let Ok(entry_name_cow) = entry.name() else {
                        continue;
                    };
                    let entry_name = entry_name_cow.into_owned();
                    if !has_any_ext(&entry_name, &["txt", "log"]) {
                        continue;
                    }
                    let mut in_pem = false;
                    let reader = BufReader::new(entry);
                    for line in reader.lines() {
                        let Ok(raw_line) = line else {
                            break;
                        };
                        let trimmed = raw_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        extracted_any = true;
                        line_seq += 1;
                        let scrubbed_line =
                            writer.scrubber().scrub_line_stateful(trimmed, &mut in_pem);
                        let (ts_ns, rest) = split_leading_iso_ts(&scrubbed_line);
                        let (sev_num, sev_text) = infer_severity(rest);
                        let rec = HarvestRecord {
                            service_name: svc.clone(),
                            resource_attrs: vec![
                                ("github.repo".to_string(), repo.clone()),
                                ("github.workflow".to_string(), wf_name.clone()),
                            ],
                            timestamp_ns: ts_ns,
                            severity_number: sev_num,
                            severity_text: sev_text.to_string(),
                            body: rest.to_string(),
                            attributes: vec![
                                ("github.run_id".to_string(), run.id.to_string()),
                                ("github.job_file".to_string(), entry_name.clone()),
                            ],
                            trace_id: deterministic_trace_id("gha", run.id, line_seq),
                            span_id: line_seq.to_be_bytes().to_vec(),
                            event_name: String::new(),
                        };
                        writer.push(rec)?;
                        repo_rows += 1;
                    }
                    if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
                        hit_budget = true;
                        break;
                    }
                }
                if extracted_any {
                    repo_runs_ok += 1;
                }
                if hit_budget {
                    break;
                }
                completed_ids.push(run.id);
            }

            if !completed_ids.is_empty() {
                writer.flush_durable()?;
                let seen = wm.seen_run_ids.entry(repo.clone()).or_default();
                for id in completed_ids {
                    seen.insert(id);
                }
                save_json_atomic(&wm_path, &wm)?;
            }
        }

        #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
        let mib = writer.total_raw_bytes() as f64 / (1024.0 * 1024.0);
        eprintln!(
            "[harvest:github-actions] {repo}: +{repo_rows} rows from {repo_runs_ok} runs (cumulative {mib:.1} MiB raw)"
        );
    }

    Ok(())
}

async fn harvest_github_artifacts(
    http: &reqwest::Client,
    token: &str,
    repo: &str,
    cfg: &HarvestConfig,
    budget_bytes: u64,
    writer: &mut ChunkWriter,
) -> Result<()> {
    let wm_path = cfg
        .out_dir
        .join("manifest")
        .join("watermarks")
        .join("github_artifacts.json");
    let mut wm: GithubArtifactsWatermark = load_json_or_default(&wm_path);

    let mut to_fetch: Vec<ArtifactItem> = Vec::new();
    let mut page = 1usize;

    while page <= 40 {
        let url = format!(
            "https://api.github.com/repos/{repo}/actions/artifacts?per_page=100&page={page}"
        );
        let resp = github_get_with_ratelimit(http, token, &url, cfg.github_rate_limit_reserve)
            .await
            .with_context(|| format!("List artifacts for {repo}"))?;
        if !resp.status().is_success() {
            eprintln!(
                "[harvest:github-artifacts] Skipping {repo} page {page}: HTTP {}",
                resp.status()
            );
            break;
        }
        let body: ArtifactsListResponse = resp.json().await?;
        let page_count = body.artifacts.len();
        if page_count == 0 {
            break;
        }
        for art in body.artifacts {
            if art.expired || wm.seen_artifact_ids.contains(&art.id) {
                continue;
            }
            if art.size_in_bytes < 64 * 1024 || art.size_in_bytes > 150 * 1024 * 1024 {
                continue;
            }
            if art.name.contains("spicepod") {
                continue;
            }
            to_fetch.push(art);
        }
        if page_count < 100 {
            break;
        }
        page += 1;
    }

    to_fetch.sort_by_key(|a| std::cmp::Reverse(a.size_in_bytes));
    to_fetch.truncate(cfg.max_artifacts.max(1));

    if to_fetch.is_empty() {
        eprintln!("[harvest:github-artifacts] {repo}: 0 new log artifacts");
        return Ok(());
    }
    eprintln!(
        "[harvest:github-artifacts] {repo}: downloading {} log artifacts (concurrency={})...",
        to_fetch.len(),
        cfg.concurrency
    );

    let mut seq = 0u64;
    let mut rows_added = 0u64;

    for batch_arts in to_fetch.chunks(30) {
        if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
            break;
        }
        let token_owned = token.to_string();
        let reserve = cfg.github_rate_limit_reserve;
        let fetches = stream::iter(batch_arts.to_vec())
            .map(|art| {
                let http = http.clone();
                let token = token_owned.clone();
                async move {
                    let res = github_get_with_ratelimit(
                        &http,
                        &token,
                        &art.archive_download_url,
                        reserve,
                    )
                    .await;
                    match res {
                        Ok(r) if r.status().is_success() => match r.bytes().await {
                            Ok(b) => (art, DownloadOutcome::Bytes(b)),
                            Err(_) => (art, DownloadOutcome::TransientFailure),
                        },
                        Ok(r)
                            if matches!(
                                r.status(),
                                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
                            ) =>
                        {
                            (art, DownloadOutcome::ExpiredOrEmpty)
                        }
                        _ => (art, DownloadOutcome::TransientFailure),
                    }
                }
            })
            .buffer_unordered(cfg.concurrency.max(1));

        futures::pin_mut!(fetches);
        let mut completed_ids: Vec<u64> = Vec::new();

        while let Some((art, outcome)) = fetches.next().await {
            let zip_bytes = match outcome {
                DownloadOutcome::Bytes(b) if !b.is_empty() => b,
                DownloadOutcome::ExpiredOrEmpty | DownloadOutcome::Bytes(_) => {
                    completed_ids.push(art.id);
                    continue;
                }
                DownloadOutcome::TransientFailure => continue,
            };
            let group = slugify(art.name.split('-').next().unwrap_or("artifact"));
            let svc = format!("artifact/{group}");

            let Ok(mut archive) = zip::ZipArchive::new(Cursor::new(zip_bytes.as_ref())) else {
                continue;
            };
            let mut hit_budget = false;
            for i in 0..archive.len() {
                let Ok(entry) = archive.by_index(i) else {
                    continue;
                };
                if entry.is_dir() {
                    continue;
                }
                let Ok(name_cow) = entry.name() else {
                    continue;
                };
                let name = name_cow.into_owned();
                if !has_any_ext(&name, &["log", "txt", "stderr", "stdout"]) {
                    continue;
                }
                let mut in_pem = false;
                for line in BufReader::new(entry).lines() {
                    let Ok(raw_line) = line else {
                        break;
                    };
                    let trimmed = raw_line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    seq += 1;
                    let scrubbed_line = writer.scrubber().scrub_line_stateful(trimmed, &mut in_pem);
                    let (ts_ns, sev_num, sev_text, target, body) =
                        parse_spiced_or_generic_line(&scrubbed_line);
                    let mut attrs = vec![
                        ("artifact.name".to_string(), art.name.clone()),
                        ("log.file".to_string(), name.clone()),
                    ];
                    if let Some(t) = target {
                        attrs.push(("code.namespace".to_string(), t));
                    }
                    writer.push(HarvestRecord {
                        service_name: svc.clone(),
                        resource_attrs: vec![
                            ("artifact.group".to_string(), group.clone()),
                            ("github.repo".to_string(), repo.to_string()),
                        ],
                        timestamp_ns: ts_ns,
                        severity_number: sev_num,
                        severity_text: sev_text.to_string(),
                        body,
                        attributes: attrs,
                        trace_id: deterministic_trace_id("artifact", art.id, seq),
                        span_id: seq.to_be_bytes().to_vec(),
                        event_name: String::new(),
                    })?;
                    rows_added += 1;
                }
                if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
                    hit_budget = true;
                    break;
                }
            }
            if hit_budget {
                break;
            }
            completed_ids.push(art.id);
        }

        if !completed_ids.is_empty() {
            writer.flush_durable()?;
            for id in completed_ids {
                wm.seen_artifact_ids.insert(id);
            }
            save_json_atomic(&wm_path, &wm)?;
        }
    }

    #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
    let mib = writer.total_raw_bytes() as f64 / (1024.0 * 1024.0);
    eprintln!("[harvest:github-artifacts] {repo}: +{rows_added} rows ({mib:.1} MiB raw)");
    Ok(())
}

/// Exports live logs from a Spice `/v1/sql` endpoint while excluding `cloud_replay` rows to prevent recursion.
async fn harvest_spice_sql(
    http: &reqwest::Client,
    base_url: &str,
    cfg: &HarvestConfig,
    budget_bytes: u64,
    writer: &mut ChunkWriter,
) -> Result<()> {
    let wm_path = cfg
        .out_dir
        .join("manifest")
        .join("watermarks")
        .join("spice_sql.json");
    let mut wm: SpiceSqlWatermark = load_json_or_default(&wm_path);

    let trimmed_url = base_url.trim_end_matches('/');
    let scrubbed_url = writer.scrubber().scrub(trimmed_url);
    let mut cursor_ts = wm
        .last_timestamp
        .get(&scrubbed_url)
        .and_then(|s| normalize_rfc3339(s))
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string());

    let mut total_exported = 0u64;
    let mut seq = 0u64;
    let page_limit = 5_000usize;
    let mut boundary_seen: HashSet<(u64, [u8; 32])> = HashSet::new();
    let mut boundary_ts_ns: u64 = 0;

    loop {
        if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
            break;
        }
        // `cursor_ts` is validated RFC3339 before interpolation into SQL.
        let safe_cursor = normalize_rfc3339(&cursor_ts)
            .with_context(|| format!("Invalid RFC3339 cursor timestamp: '{cursor_ts}'"))?;
        let sql = format!(
            "SELECT CAST(timestamp AS VARCHAR) AS ts, \
                    CAST(to_unixtime(timestamp) AS DOUBLE) AS ts_secs, \
                    severity_number, severity_text, body, service_name, \
                    CAST(attributes AS VARCHAR) AS attrs, \
                    CAST(resource_attributes AS VARCHAR) AS res_attrs, trace_id \
             FROM otel_logs \
             WHERE timestamp >= TIMESTAMP '{safe_cursor}' \
               AND COALESCE(json_get_str(CAST(resource_attributes AS VARCHAR), 'log.source'), '') != 'cloud_replay' \
               AND COALESCE(json_get_str(CAST(attributes AS VARCHAR), 'log.source'), '') != 'cloud_replay' \
             ORDER BY timestamp ASC \
             LIMIT {page_limit}"
        );
        let mut req = http
            .post(format!("{trimmed_url}/v1/sql"))
            .header("Accept", "application/json")
            .body(sql);
        if let Some(ref api_key) = cfg.spice_sql_api_key {
            req = req.header("X-API-Key", api_key);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("Query Spice SQL endpoint {scrubbed_url}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("Spice SQL export failed ({status}): {text}");
        }
        let rows: Vec<serde_json::Value> = resp.json().await?;
        let batch_len = rows.len();
        if batch_len == 0 {
            break;
        }

        let mut max_ts_ns_in_page: u64 = boundary_ts_ns;
        let mut added_in_page = 0u64;

        for row in rows {
            let ts_str = row
                .get("ts")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let ts_ns = parse_spice_timestamp_ns(ts_str, row.get("ts_secs"));
            let body = row
                .get("body")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_string();

            let mut bh = Sha256::new();
            bh.update(body.as_bytes());
            let body_digest: [u8; 32] = bh.finalize().into();

            if ts_ns == boundary_ts_ns && !boundary_seen.insert((ts_ns, body_digest)) {
                continue;
            }
            if ts_ns > max_ts_ns_in_page {
                max_ts_ns_in_page = ts_ns;
            }

            let sev_num = i32::try_from(
                row.get("severity_number")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(9),
            )
            .unwrap_or(9);
            let sev_text = row
                .get("severity_text")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("INFO")
                .to_string();
            let svc = row
                .get("service_name")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("spice-sql")
                .to_string();

            seq += 1;
            let trace_id = row
                .get("trace_id")
                .and_then(serde_json::Value::as_str)
                .and_then(|h| hex::decode(h).ok())
                .filter(|b| b.len() == 16)
                .unwrap_or_else(|| deterministic_trace_id("spice_sql", ts_ns, seq));

            let mut attrs = Vec::new();
            if let Some(a) = row.get("attrs").and_then(serde_json::Value::as_str)
                && !a.is_empty()
                && a != "{}"
            {
                attrs.push(("source.attributes".to_string(), a.to_string()));
            }
            let mut res_attrs = vec![("feedback.endpoint".to_string(), scrubbed_url.clone())];
            if let Some(ra) = row.get("res_attrs").and_then(serde_json::Value::as_str)
                && !ra.is_empty()
                && ra != "{}"
            {
                res_attrs.push(("source.resource_attributes".to_string(), ra.to_string()));
            }

            writer.push(HarvestRecord {
                service_name: svc,
                resource_attrs: res_attrs,
                timestamp_ns: ts_ns,
                severity_number: sev_num,
                severity_text: sev_text,
                body,
                attributes: attrs,
                trace_id,
                span_id: seq.to_be_bytes().to_vec(),
                event_name: String::new(),
            })?;
            total_exported += 1;
            added_in_page += 1;
        }

        if added_in_page == 0 {
            break;
        }
        if max_ts_ns_in_page > boundary_ts_ns {
            boundary_ts_ns = max_ts_ns_in_page;
            boundary_seen.clear();
        }
        if let Some(next_rfc) = format_unix_ns_rfc3339(max_ts_ns_in_page) {
            cursor_ts = next_rfc;
            writer.flush_durable()?;
            wm.last_timestamp
                .insert(scrubbed_url.clone(), cursor_ts.clone());
            save_json_atomic(&wm_path, &wm)?;
        }

        if batch_len < page_limit {
            break;
        }
    }

    eprintln!(
        "[harvest:spice-sql] Exported +{total_exported} rows from {scrubbed_url} (cursor={cursor_ts})"
    );
    Ok(())
}

/// Ingests local `.log`, `.jsonl`, `.ndjson`, `.txt`, or `.zst` log files incrementally by byte offset.
fn harvest_local_files(
    dir: &Path,
    cfg: &HarvestConfig,
    budget_bytes: u64,
    writer: &mut ChunkWriter,
) -> Result<()> {
    let source_slug = sanitize_source_slug(&cfg.local_source_name);
    let wm_path = cfg
        .out_dir
        .join("manifest")
        .join("watermarks")
        .join(format!("local_{source_slug}.json"));
    let mut wm: LocalFilesWatermark = load_json_or_default(&wm_path);

    let mut files = Vec::new();
    collect_files_recursive(dir, &mut files)?;
    files.sort();

    let mut seq = 0u64;
    let mut rows_added = 0u64;

    for path in files {
        if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
            break;
        }
        let rel = path
            .strip_prefix(dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .to_string();
        let meta = std::fs::symlink_metadata(&path)?;
        if !meta.is_file() {
            continue;
        }
        let file_len = meta.len();
        let prev_offset = wm.file_offsets.get(&rel).copied().unwrap_or(0);
        if prev_offset == file_len {
            continue;
        }
        // If rotated/truncated (smaller than previous offset), read from byte 0.
        let start_offset = if prev_offset > file_len {
            0
        } else {
            prev_offset
        };

        let content = read_text_lossy_from(&path, start_offset)?;
        let svc = format!(
            "{source_slug}/{}",
            path.file_stem()
                .and_then(|s| s.to_str())
                .map_or_else(|| "file".to_string(), slugify)
        );
        let mut in_pem = false;
        let mut hit_budget = false;
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            seq += 1;
            let scrubbed_line = writer.scrubber().scrub_line_stateful(trimmed, &mut in_pem);
            let (ts_ns, sev_num, sev_text, target, body) =
                parse_spiced_or_generic_line(&scrubbed_line);
            let mut attrs = vec![("log.file".to_string(), rel.clone())];
            if let Some(t) = target {
                attrs.push(("code.namespace".to_string(), t));
            }
            writer.push(HarvestRecord {
                service_name: svc.clone(),
                resource_attrs: vec![("log.ingest_mode".to_string(), "local_files".to_string())],
                timestamp_ns: ts_ns,
                severity_number: sev_num,
                severity_text: sev_text.to_string(),
                body,
                attributes: attrs,
                trace_id: deterministic_trace_id("local", file_len, seq),
                span_id: seq.to_be_bytes().to_vec(),
                event_name: String::new(),
            })?;
            rows_added += 1;
            if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
                hit_budget = true;
                break;
            }
        }
        if !hit_budget {
            writer.flush_durable()?;
            wm.file_offsets.insert(rel, file_len);
            save_json_atomic(&wm_path, &wm)?;
        }
    }

    eprintln!(
        "[harvest:local-files] +{rows_added} rows from {}",
        dir.display()
    );
    Ok(())
}

enum DownloadOutcome {
    Bytes(bytes::Bytes),
    ExpiredOrEmpty,
    TransientFailure,
}

fn collect_files_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let meta = std::fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() {
        return Ok(());
    }
    if meta.is_file() {
        out.push(dir.to_path_buf());
        return Ok(());
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        let entry_meta = std::fs::symlink_metadata(&p)?;
        if entry_meta.file_type().is_symlink() {
            continue;
        }
        if entry_meta.is_dir() {
            collect_files_recursive(&p, out)?;
        } else if entry_meta.is_file() {
            let ext = p.extension().and_then(|e| e.to_str()).unwrap_or("");
            if matches!(ext, "log" | "txt" | "jsonl" | "ndjson" | "zst") {
                out.push(p);
            }
        }
    }
    Ok(())
}

fn read_text_lossy_from(path: &Path, start_offset: u64) -> Result<String> {
    let mut f = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    if path.extension().and_then(|e| e.to_str()) == Some("zst") {
        let mut dec = zstd::stream::read::Decoder::new(f)?;
        dec.read_to_end(&mut bytes)?;
    } else {
        if start_offset > 0 {
            f.seek(SeekFrom::Start(start_offset))?;
        }
        f.read_to_end(&mut bytes)?;
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn resolve_github_token() -> Result<String> {
    if let Ok(tok) = std::env::var("GITHUB_TOKEN")
        && !tok.trim().is_empty()
    {
        return Ok(tok.trim().to_string());
    }
    if let Ok(tok) = std::env::var("GH_TOKEN")
        && !tok.trim().is_empty()
    {
        return Ok(tok.trim().to_string());
    }
    let out = Command::new("gh")
        .args(["auth", "token"])
        .output()
        .context("Failed to execute `gh auth token` (set GITHUB_TOKEN or authenticate with `gh auth login`)")?;
    if !out.status.success() {
        anyhow::bail!("`gh auth token` failed; set GITHUB_TOKEN or run `gh auth login`");
    }
    let tok = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if tok.is_empty() {
        anyhow::bail!("`gh auth token` returned an empty token");
    }
    Ok(tok)
}

fn split_leading_iso_ts(line: &str) -> (u64, &str) {
    let s = line.trim_start_matches('\u{feff}');
    if let Some((first, rest)) = s.split_once(' ')
        && first.len() >= 20
        && first.ends_with('Z')
        && first.as_bytes().get(4) == Some(&b'-')
        && let Some(ns) = parse_rfc3339_ns(first)
    {
        return (ns, rest.trim_start());
    }
    (0, s)
}

fn parse_spiced_or_generic_line(line: &str) -> (u64, i32, &'static str, Option<String>, String) {
    let (ts_ns, rest) = split_leading_iso_ts(line);
    if let Some((lvl, after)) = rest.split_once(char::is_whitespace) {
        let mapped = match lvl.trim() {
            "ERROR" => Some((17, "ERROR")),
            "WARN" => Some((13, "WARN")),
            "INFO" => Some((9, "INFO")),
            "DEBUG" => Some((5, "DEBUG")),
            "TRACE" => Some((1, "TRACE")),
            _ => None,
        };
        if let Some((sev_num, sev_text)) = mapped {
            let remainder = after.trim_start();
            if let Some((target_raw, msg)) = remainder.split_once(": ")
                && !target_raw.contains(' ')
                && target_raw.len() <= 96
            {
                return (
                    ts_ns,
                    sev_num,
                    sev_text,
                    Some(target_raw.to_string()),
                    msg.to_string(),
                );
            }
            return (ts_ns, sev_num, sev_text, None, remainder.to_string());
        }
    }
    let (sev_num, sev_text) = infer_severity(rest);
    (ts_ns, sev_num, sev_text, None, rest.to_string())
}

fn infer_severity(msg: &str) -> (i32, &'static str) {
    if msg.starts_with("##[error]")
        || msg.contains(" ERROR ")
        || msg.starts_with("error:")
        || msg.starts_with("Error:")
        || msg.contains("panicked at")
    {
        (17, "ERROR")
    } else if msg.starts_with("##[warning]")
        || msg.contains(" WARN ")
        || msg.starts_with("warning:")
        || msg.starts_with("Warning:")
    {
        (13, "WARN")
    } else if msg.starts_with("##[debug]") || msg.contains(" DEBUG ") {
        (5, "DEBUG")
    } else {
        (9, "INFO")
    }
}

fn parse_rfc3339_ns(s: &str) -> Option<u64> {
    let dt = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    u64::try_from(dt.timestamp_nanos_opt()?).ok()
}

fn normalize_rfc3339(s: &str) -> Option<String> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&chrono::Utc).to_rfc3339());
    }
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f"))
    {
        return Some(naive.and_utc().to_rfc3339());
    }
    None
}

fn parse_spice_timestamp_ns(ts_str: &str, ts_secs_val: Option<&serde_json::Value>) -> u64 {
    if let Some(norm) = normalize_rfc3339(ts_str)
        && let Some(ns) = parse_rfc3339_ns(&norm)
    {
        return ns;
    }
    if let Some(secs) = ts_secs_val.and_then(serde_json::Value::as_f64)
        && secs.is_finite()
        && secs > 0.0
    {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "positive finite epoch seconds fit in u64 nanoseconds"
        )]
        return (secs * 1_000_000_000.0) as u64;
    }
    0
}

fn format_unix_ns_rfc3339(ns: u64) -> Option<String> {
    let nanos = i64::try_from(ns).ok()?;
    Some(chrono::DateTime::from_timestamp_nanos(nanos).to_rfc3339())
}

fn slugify(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_dash = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_end_matches('-').to_string();
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed
    }
}

pub(crate) fn load_json_or_default<T: for<'de> Deserialize<'de> + Default>(path: &Path) -> T {
    std::fs::read(path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

pub(crate) fn save_json_atomic<T: Serialize>(path: &Path, val: &T) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec_pretty(val)?)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn merge_stats(
    writer: &ChunkWriter,
    services: &mut HashMap<String, u64>,
    tokens: &mut HashMap<String, u64>,
    traces: &mut Vec<String>,
) {
    for (k, v) in &writer.service_counts {
        *services.entry(k.clone()).or_insert(0) += *v;
    }
    for (k, v) in &writer.error_token_counts {
        *tokens.entry(k.clone()).or_insert(0) += *v;
    }
    for tid in &writer.sample_trace_ids {
        if traces.len() >= 128 {
            break;
        }
        if !traces.contains(tid) {
            traces.push(tid.clone());
        }
    }
}

fn is_low_signal_workflow(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.contains("enforce pull")
        || lower.contains("stale")
        || lower.contains("sarif")
        || lower.contains("forbidden license")
        || lower.contains("on-call")
        || lower.contains("sweep finished")
        || lower.contains("label")
        || lower.contains("dependabot")
}

async fn wait_for_shared_ratelimit_window() {
    loop {
        let pause_until = PAUSE_UNTIL_EPOCH.load(Ordering::Acquire);
        let now = chrono::Utc::now().timestamp();
        if pause_until <= now {
            return;
        }
        let wait_secs = (pause_until - now).clamp(1, 3_660).cast_unsigned();
        tokio::time::sleep(Duration::from_secs(wait_secs)).await;
    }
}

fn record_shared_pause(reset_epoch: i64, reason: &str) {
    let target = reset_epoch + 5;
    let prev = PAUSE_UNTIL_EPOCH.fetch_max(target, Ordering::AcqRel);
    if target > prev {
        let now = chrono::Utc::now().timestamp();
        let wait_secs = (target - now).clamp(1, 3_660);
        eprintln!("[harvest] {reason}; all workers pausing {wait_secs}s until reset...");
    }
}

async fn github_get_with_ratelimit(
    http: &reqwest::Client,
    token: &str,
    url: &str,
    reserve: u64,
) -> reqwest::Result<reqwest::Response> {
    for attempt in 0..3u8 {
        wait_for_shared_ratelimit_window().await;

        let resp = http
            .get(url)
            .bearer_auth(token)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await?;

        let remaining = resp
            .headers()
            .get("x-ratelimit-remaining")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let reset_epoch = resp
            .headers()
            .get("x-ratelimit-reset")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok());
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok());

        let is_primary_limit = (resp.status() == reqwest::StatusCode::FORBIDDEN
            || resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS)
            && remaining == Some(0);
        let is_secondary_limit = resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS
            || (resp.status() == reqwest::StatusCode::FORBIDDEN && retry_after.is_some());

        if (is_primary_limit || is_secondary_limit) && attempt < 2 {
            let now = chrono::Utc::now().timestamp();
            let reset = if let Some(ra) = retry_after {
                now + ra.clamp(5, 3_600)
            } else {
                reset_epoch.unwrap_or(now + 60)
            };
            let label = if is_secondary_limit && !is_primary_limit {
                "GitHub secondary rate limit reached"
            } else {
                "GitHub API rate limit reached"
            };
            record_shared_pause(reset, label);
            wait_for_shared_ratelimit_window().await;
            continue;
        }

        if let Some(rem) = remaining
            && rem <= reserve
            && let Some(reset) = reset_epoch
        {
            record_shared_pause(
                reset,
                &format!("GitHub API rate limit reserve reached (remaining={rem} <= {reserve})"),
            );
            wait_for_shared_ratelimit_window().await;
        }

        return Ok(resp);
    }
    wait_for_shared_ratelimit_window().await;
    http.get(url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
}

fn has_any_ext(path: &str, exts: &[&str]) -> bool {
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| exts.iter().any(|allowed| e.eq_ignore_ascii_case(allowed)))
}

/// Default batch size helper re-exported for CLI defaults.
#[must_use]
pub const fn default_frame_batch_size() -> usize {
    DEFAULT_FRAME_BATCH_SIZE
}
