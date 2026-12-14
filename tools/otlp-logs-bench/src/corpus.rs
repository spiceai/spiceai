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

use crate::generator::{PreBuiltBatchRing, PreEncodedBatch, hex_encode, now_unix_nanos};
use anyhow::{Context, Result};
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Component, Path, PathBuf};

/// Default number of log records packed into one OTLP export frame.
pub const DEFAULT_FRAME_BATCH_SIZE: usize = 2_000;
/// Cap per-frame estimated raw payload so encoded protobuf stays safely below tonic's 4 MiB default gRPC limit.
pub const MAX_FRAME_RAW_BYTES: u64 = 2 * 1024 * 1024;
const ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// Deterministic secret and credential scrubber applied before any log record is written.
pub struct SecretScrubber {
    rules: Vec<(Regex, &'static str)>,
    ansi_re: Regex,
    pem_begin_re: Regex,
    pem_end_re: Regex,
}

impl SecretScrubber {
    pub fn new() -> Result<Self> {
        let patterns: &[(&str, &str)] = &[
            // GitHub classic & fine-grained PATs, OAuth, installation tokens.
            (
                r"\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})\b",
                "[REDACTED_GH_TOKEN]",
            ),
            // AWS access key IDs.
            (
                r"\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b",
                "[REDACTED_AWS_KEY]",
            ),
            // Slack tokens.
            (
                r"\bxox[abprs]-[A-Za-z0-9-]{10,}\b",
                "[REDACTED_SLACK_TOKEN]",
            ),
            // Google API keys.
            (r"\bAIza[0-9A-Za-z_-]{35}\b", "[REDACTED_GOOGLE_KEY]"),
            // OpenAI / Anthropic style sk- keys.
            (r"\bsk-(?:ant-)?[A-Za-z0-9_-]{20,}\b", "[REDACTED_API_KEY]"),
            // JWTs (header.payload.signature).
            (
                r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
                "[REDACTED_JWT]",
            ),
            // URL userinfo credentials (`scheme://user:pass@host`).
            (
                r"(?i)((?:https?|postgres(?:ql)?|mysql|mongodb(?:\+srv)?|redis|rediss|amqps?|s3)://)[^/\s:@]+:[^/\s@]+@",
                "${1}[REDACTED_USERINFO]@",
            ),
            // Authorization: Bearer / Basic headers and X-API-Key headers.
            (
                r"(?i)((?:authorization\s*[:=]\s*(?:bearer|basic)\s+|bearer\s+|x-api-key\s*[:=]\s*))[A-Za-z0-9._~+/=-]{12,}",
                "${1}[REDACTED_AUTH]",
            ),
            // Single-line PEM private key blocks.
            (
                r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
                "[REDACTED_PRIVATE_KEY]",
            ),
            // Signed S3 / Azure SAS query parameters.
            (
                r"(?i)([?&](?:sig|signature|x-amz-signature|x-amz-security-token|x-amz-credential)=)[^&\s'\x22<>]+",
                "${1}[REDACTED_SIG]",
            ),
            // Azure connection string secrets.
            (
                r#"(?i)\b((?:AccountKey|SharedAccessSignature)\s*=\s*)[^;\s"']+"#,
                "${1}[REDACTED_AZURE_SECRET]",
            ),
            // Inline or JSON-quoted secret/password/token/key assignments.
            (
                r#"(?i)\b((?:aws_secret_access_key|secret|password|passwd|api[_-]?key|access[_-]?token|private[_-]?key|client[_-]?secret|auth[_-]?token|refresh[_-]?token|token)["']?\s*[:=]\s*["']?)[^\s"',;}{]{8,}"#,
                "${1}[REDACTED_SECRET]",
            ),
        ];
        let mut rules = Vec::with_capacity(patterns.len());
        for (pat, repl) in patterns {
            rules.push((
                Regex::new(pat).with_context(|| format!("Invalid scrub regex: {pat}"))?,
                *repl,
            ));
        }
        let ansi_re = Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]")?;
        let pem_begin_re = Regex::new(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")?;
        let pem_end_re = Regex::new(r"-----END [A-Z0-9 ]*PRIVATE KEY-----")?;
        Ok(Self {
            rules,
            ansi_re,
            pem_begin_re,
            pem_end_re,
        })
    }

    /// Scrubs a single line while tracking multi-line PEM private key state across lines in the same stream.
    #[must_use]
    pub fn scrub_line_stateful(&self, input: &str, in_pem_block: &mut bool) -> String {
        let stripped = self.ansi_re.replace_all(input, "");
        if *in_pem_block {
            if self.pem_end_re.is_match(&stripped) {
                *in_pem_block = false;
            }
            return "[REDACTED_PRIVATE_KEY_LINE]".to_string();
        }
        if self.pem_begin_re.is_match(&stripped) && !self.pem_end_re.is_match(&stripped) {
            *in_pem_block = true;
            return "[REDACTED_PRIVATE_KEY_BEGIN]".to_string();
        }
        self.scrub(&stripped)
    }

    #[must_use]
    pub fn scrub(&self, input: &str) -> String {
        let stripped = self.ansi_re.replace_all(input, "");
        let mut out = stripped.into_owned();
        for (re, repl) in &self.rules {
            if re.is_match(&out) {
                out = re.replace_all(&out, *repl).into_owned();
            }
        }
        out
    }
}

/// One entry in `manifest/chunks.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkEntry {
    /// Relative path inside the corpus root, e.g. `chunks/source=github_actions/dt=2026-12-10/part-0001-ab12cd34.otlp.zst`.
    pub path: String,
    pub source: String,
    /// UTC date (`YYYY-MM-DD`) when harvested.
    pub dt: String,
    pub sha256: String,
    pub frames: u64,
    pub rows: u64,
    pub raw_bytes: u64,
    pub zst_bytes: u64,
    pub created_at: String,
}

/// Auto-extracted query parameters for real-corpus benchmarking (saved in `manifest/corpus-queries.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CorpusQueriesManifest {
    pub updated_at: String,
    pub total_chunks: u64,
    pub total_rows: u64,
    pub total_raw_bytes: u64,
    pub total_zst_bytes: u64,
    pub top_services: Vec<ServiceCount>,
    pub candidate_error_tokens: Vec<TokenCount>,
    pub sample_trace_ids: Vec<String>,
    pub sources: BTreeMap<String, SourceStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceCount {
    pub service_name: String,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenCount {
    pub token: String,
    pub matches: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SourceStats {
    pub chunks: u64,
    pub rows: u64,
    pub raw_bytes: u64,
    pub zst_bytes: u64,
}

/// Query parameters resolved when loading a corpus for replay.
#[derive(Debug, Clone)]
pub struct CorpusQueryContext {
    pub primary_service: String,
    pub body_search_token: String,
    pub secondary_token: String,
    pub source_summary: String,
    pub chunks_loaded: usize,
}

/// Single normalized real log record ready for packing into a `.otlp.zst` frame.
#[derive(Debug, Clone)]
pub struct HarvestRecord {
    pub service_name: String,
    pub resource_attrs: Vec<(String, String)>,
    pub timestamp_ns: u64,
    pub severity_number: i32,
    pub severity_text: String,
    pub body: String,
    pub attributes: Vec<(String, String)>,
    pub trace_id: Vec<u8>,
    pub span_id: Vec<u8>,
    pub event_name: String,
}

/// Buffers `HarvestRecord`s, encodes length-prefixed OTLP protobuf frames, and writes immutable `.otlp.zst` chunks.
pub struct ChunkWriter {
    corpus_dir: PathBuf,
    source: String,
    dt: String,
    frame_batch_size: usize,
    chunk_target_raw_bytes: u64,
    scrubber: SecretScrubber,

    pending_records: Vec<HarvestRecord>,
    pending_raw_bytes: u64,
    current_frames: Vec<Vec<u8>>,
    current_rows: u64,
    current_raw_bytes: u64,
    chunk_seq: u64,

    pub written_chunks: Vec<ChunkEntry>,
    pub service_counts: HashMap<String, u64>,
    pub error_token_counts: HashMap<String, u64>,
    pub sample_trace_ids: Vec<String>,
}

impl ChunkWriter {
    pub fn new(
        corpus_dir: &Path,
        source: impl AsRef<str>,
        frame_batch_size: usize,
        chunk_target_raw_bytes: u64,
    ) -> Result<Self> {
        let source = sanitize_source_slug(source.as_ref());
        let dt = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let manifest_dir = corpus_dir.join("manifest").join("watermarks");
        std::fs::create_dir_all(&manifest_dir)?;
        let chunk_dir = corpus_dir
            .join("chunks")
            .join(format!("source={source}"))
            .join(format!("dt={dt}"));
        std::fs::create_dir_all(&chunk_dir)?;

        // Start sequence past any already-present `.otlp.zst` chunks (ignoring `.tmp` leftovers).
        let existing_parts = std::fs::read_dir(&chunk_dir).map_or(0, |rd| {
            rd.filter_map(Result::ok)
                .filter(|e| {
                    e.path()
                        .extension()
                        .and_then(|ext| ext.to_str())
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("zst"))
                })
                .count() as u64
        });

        Ok(Self {
            corpus_dir: corpus_dir.to_path_buf(),
            source,
            dt,
            frame_batch_size: frame_batch_size.max(1),
            chunk_target_raw_bytes: chunk_target_raw_bytes.max(1024 * 1024),
            scrubber: SecretScrubber::new()?,
            pending_records: Vec::with_capacity(frame_batch_size.max(1)),
            pending_raw_bytes: 0,
            current_frames: Vec::new(),
            current_rows: 0,
            current_raw_bytes: 0,
            chunk_seq: existing_parts,
            written_chunks: Vec::new(),
            service_counts: HashMap::new(),
            error_token_counts: HashMap::new(),
            sample_trace_ids: Vec::new(),
        })
    }

    /// Borrow the writer's secret scrubber for stateful per-stream multi-line PEM redaction.
    #[must_use]
    pub fn scrubber(&self) -> &SecretScrubber {
        &self.scrubber
    }

    pub fn push(&mut self, mut rec: HarvestRecord) -> Result<()> {
        rec.service_name = self.scrubber.scrub(&rec.service_name);
        rec.severity_text = self.scrubber.scrub(&rec.severity_text);
        rec.event_name = self.scrubber.scrub(&rec.event_name);
        rec.body = self.scrubber.scrub(&rec.body);
        if rec.body.len() > 32 * 1024 {
            let mut end = 32 * 1024;
            while end > 0 && !rec.body.is_char_boundary(end) {
                end -= 1;
            }
            rec.body.truncate(end);
        }
        for (k, v) in &mut rec.attributes {
            *k = self.scrubber.scrub(k);
            *v = self.scrubber.scrub(v);
        }
        for (k, v) in &mut rec.resource_attrs {
            *k = self.scrubber.scrub(k);
            *v = self.scrubber.scrub(v);
        }

        // Track stats for auto-extracted corpus query manifest.
        *self
            .service_counts
            .entry(rec.service_name.clone())
            .or_insert(0) += 1;
        if rec.severity_number >= 13 {
            extract_interesting_tokens(&rec.body, &mut self.error_token_counts);
        }
        if self.sample_trace_ids.len() < 64 && rec.trace_id.len() == 16 {
            let hex_id = hex_encode(&rec.trace_id);
            if !self.sample_trace_ids.contains(&hex_id) {
                self.sample_trace_ids.push(hex_id);
            }
        }

        let est_bytes = estimate_raw_record_bytes(&rec);
        if !self.pending_records.is_empty()
            && self.pending_raw_bytes.saturating_add(est_bytes) > MAX_FRAME_RAW_BYTES
        {
            self.seal_frame();
        }

        self.pending_raw_bytes = self.pending_raw_bytes.saturating_add(est_bytes);
        self.pending_records.push(rec);
        if self.pending_records.len() >= self.frame_batch_size
            || self.pending_raw_bytes >= MAX_FRAME_RAW_BYTES
        {
            self.seal_frame();
        }
        if self.current_raw_bytes >= self.chunk_target_raw_bytes {
            self.flush_chunk()?;
        }
        Ok(())
    }

    /// Seals any buffered records and flushes + fsyncs the active chunk so watermarks can advance durably.
    pub fn flush_durable(&mut self) -> Result<()> {
        if !self.pending_records.is_empty() {
            self.seal_frame();
        }
        if !self.current_frames.is_empty() {
            self.flush_chunk()?;
        }
        Ok(())
    }

    pub fn finish(&mut self) -> Result<()> {
        self.flush_durable()
    }

    #[must_use]
    pub fn total_raw_bytes(&self) -> u64 {
        self.written_chunks.iter().map(|c| c.raw_bytes).sum::<u64>()
            + self.current_raw_bytes
            + self.pending_raw_bytes
    }

    fn seal_frame(&mut self) {
        type ResourceGroupKey = (String, Vec<(String, String)>);
        if self.pending_records.is_empty() {
            return;
        }
        let records = std::mem::take(&mut self.pending_records);
        self.pending_raw_bytes = 0;
        let rows = records.len() as u64;
        let mut frame_raw_bytes: u64 = 0;

        // Group records by (service_name, resource_attrs) so OTLP ResourceLogs stay compact.
        let mut groups: BTreeMap<ResourceGroupKey, Vec<LogRecord>> = BTreeMap::new();
        for rec in records {
            frame_raw_bytes += estimate_raw_record_bytes(&rec);
            let mut r_attrs = rec.resource_attrs;
            r_attrs.sort();
            r_attrs.dedup();
            let key = (rec.service_name, r_attrs);

            let attrs: Vec<KeyValue> = rec
                .attributes
                .into_iter()
                .map(|(k, v)| kv(&k, &v))
                .collect();
            let lr = LogRecord {
                time_unix_nano: rec.timestamp_ns,
                observed_time_unix_nano: rec.timestamp_ns,
                severity_number: rec.severity_number,
                severity_text: rec.severity_text,
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(rec.body)),
                }),
                attributes: attrs,
                trace_id: rec.trace_id,
                span_id: rec.span_id,
                flags: 0,
                event_name: rec.event_name,
                ..LogRecord::default()
            };
            groups.entry(key).or_default().push(lr);
        }

        let mut resource_logs = Vec::with_capacity(groups.len());
        for ((svc_name, extra_attrs), log_records) in groups {
            let mut attrs = Vec::with_capacity(extra_attrs.len() + 2);
            attrs.push(kv("service.name", &svc_name));
            attrs.push(kv("log.origin_source", &self.source));
            for (k, v) in extra_attrs {
                if k != "service.name" && k != "log.origin_source" {
                    attrs.push(kv(&k, &v));
                }
            }
            resource_logs.push(ResourceLogs {
                resource: Some(Resource {
                    attributes: attrs,
                    ..Resource::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records,
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            });
        }

        let req = ExportLogsServiceRequest { resource_logs };
        let encoded = req.encode_to_vec();
        self.current_frames.push(encoded);
        self.current_rows += rows;
        self.current_raw_bytes += frame_raw_bytes;
    }

    fn flush_chunk(&mut self) -> Result<()> {
        if self.current_frames.is_empty() {
            return Ok(());
        }
        let frames = std::mem::take(&mut self.current_frames);
        let frame_count = frames.len() as u64;
        let rows = std::mem::take(&mut self.current_rows);
        let raw_bytes = std::mem::take(&mut self.current_raw_bytes);

        let mut uncompressed = Vec::new();
        for frame in frames {
            let len = u32::try_from(frame.len()).context("OTLP frame exceeds 4 GiB")?;
            uncompressed.extend_from_slice(&len.to_le_bytes());
            uncompressed.extend_from_slice(&frame);
        }

        let compressed = zstd::bulk::compress(&uncompressed, ZSTD_COMPRESSION_LEVEL)
            .context("zstd compress failed")?;
        let mut hasher = Sha256::new();
        hasher.update(&compressed);
        let sha256_hex = hex::encode(hasher.finalize());
        let sha8 = &sha256_hex[..8];

        self.chunk_seq += 1;
        let rel_path = format!(
            "chunks/source={}/dt={}/part-{:04}-{sha8}.otlp.zst",
            self.source, self.dt, self.chunk_seq
        );
        let abs_path = self.corpus_dir.join(&rel_path);
        let tmp_path = abs_path.with_extension("otlp.zst.tmp");
        {
            let mut f = File::create(&tmp_path)?;
            f.write_all(&compressed)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp_path, &abs_path)?;

        let entry = ChunkEntry {
            path: rel_path,
            source: self.source.clone(),
            dt: self.dt.clone(),
            sha256: sha256_hex,
            frames: frame_count,
            rows,
            raw_bytes,
            zst_bytes: compressed.len() as u64,
            created_at: chrono::Utc::now().to_rfc3339(),
        };

        append_chunk_manifest(&self.corpus_dir, &entry)?;
        #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
        let chunk_raw_mib = entry.raw_bytes as f64 / (1024.0 * 1024.0);
        #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
        let chunk_zst_mib = entry.zst_bytes as f64 / (1024.0 * 1024.0);
        self.written_chunks.push(entry);
        #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
        let cum_raw_gib = self.total_raw_bytes() as f64 / (1024.0 * 1024.0 * 1024.0);
        eprintln!(
            "[chunk:{}] #{} written ({chunk_raw_mib:.1} MiB raw -> {chunk_zst_mib:.1} MiB zst | source total {cum_raw_gib:.2} GiB raw)",
            self.source, self.chunk_seq
        );
        Ok(())
    }
}

fn append_chunk_manifest(corpus_dir: &Path, entry: &ChunkEntry) -> Result<()> {
    let path = corpus_dir.join("manifest").join("chunks.jsonl");
    let mut f = OpenOptions::new().create(true).append(true).open(&path)?;
    let line = serde_json::to_string(entry)?;
    writeln!(f, "{line}")?;
    f.sync_all()?;
    Ok(())
}

/// Reads all chunk entries from `manifest/chunks.jsonl`, tolerating a torn final line after an unclean exit.
pub fn read_chunk_manifest(corpus_dir: &Path) -> Result<Vec<ChunkEntry>> {
    let path = corpus_dir.join("manifest").join("chunks.jsonl");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let f = File::open(&path).with_context(|| format!("Failed to open {}", path.display()))?;
    let raw_lines: Vec<String> = BufReader::new(f)
        .lines()
        .collect::<std::io::Result<Vec<_>>>()?;
    let last_non_empty = raw_lines.iter().rposition(|l| !l.trim().is_empty());

    let mut entries = Vec::new();
    for (idx, line) in raw_lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<ChunkEntry>(trimmed) {
            Ok(entry) => entries.push(entry),
            Err(err) if Some(idx) == last_non_empty => {
                eprintln!(
                    "[corpus] Warning: skipping truncated final manifest line {} in {}: {err}",
                    idx + 1,
                    path.display()
                );
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("Malformed chunks.jsonl line {}", idx + 1));
            }
        }
    }
    Ok(entries)
}

/// Merges new harvest stats with any existing `manifest/corpus-queries.json` and recomputes totals from `chunks.jsonl`.
pub fn update_queries_manifest(
    corpus_dir: &Path,
    new_services: &HashMap<String, u64>,
    new_error_tokens: &HashMap<String, u64>,
    new_trace_ids: &[String],
) -> Result<CorpusQueriesManifest> {
    let q_path = corpus_dir.join("manifest").join("corpus-queries.json");
    let existing: CorpusQueriesManifest = if q_path.exists() {
        serde_json::from_slice(&std::fs::read(&q_path)?).unwrap_or_default()
    } else {
        CorpusQueriesManifest::default()
    };

    let mut svc_map: HashMap<String, u64> = existing
        .top_services
        .into_iter()
        .map(|s| (s.service_name, s.rows))
        .collect();
    for (k, v) in new_services {
        *svc_map.entry(k.clone()).or_insert(0) += *v;
    }
    let mut top_services: Vec<ServiceCount> = svc_map
        .into_iter()
        .map(|(service_name, rows)| ServiceCount { service_name, rows })
        .collect();
    top_services.sort_by(|a, b| {
        b.rows
            .cmp(&a.rows)
            .then_with(|| a.service_name.cmp(&b.service_name))
    });
    top_services.truncate(32);

    let mut tok_map: HashMap<String, u64> = existing
        .candidate_error_tokens
        .into_iter()
        .map(|t| (t.token, t.matches))
        .collect();
    for (k, v) in new_error_tokens {
        *tok_map.entry(k.clone()).or_insert(0) += *v;
    }
    let mut candidate_error_tokens: Vec<TokenCount> = tok_map
        .into_iter()
        .filter(|(_, count)| *count >= 2)
        .map(|(token, matches)| TokenCount { token, matches })
        .collect();
    candidate_error_tokens.sort_by(|a, b| {
        b.matches
            .cmp(&a.matches)
            .then_with(|| a.token.cmp(&b.token))
    });
    candidate_error_tokens.truncate(48);

    let mut sample_trace_ids = existing.sample_trace_ids;
    for tid in new_trace_ids {
        if sample_trace_ids.len() >= 128 {
            break;
        }
        if !sample_trace_ids.contains(tid) {
            sample_trace_ids.push(tid.clone());
        }
    }

    let chunks = read_chunk_manifest(corpus_dir)?;
    let mut sources: BTreeMap<String, SourceStats> = BTreeMap::new();
    let mut total_rows = 0u64;
    let mut total_raw_bytes = 0u64;
    let mut total_zst_bytes = 0u64;
    for c in &chunks {
        total_rows += c.rows;
        total_raw_bytes += c.raw_bytes;
        total_zst_bytes += c.zst_bytes;
        let st = sources.entry(c.source.clone()).or_default();
        st.chunks += 1;
        st.rows += c.rows;
        st.raw_bytes += c.raw_bytes;
        st.zst_bytes += c.zst_bytes;
    }

    let manifest = CorpusQueriesManifest {
        updated_at: chrono::Utc::now().to_rfc3339(),
        total_chunks: chunks.len() as u64,
        total_rows,
        total_raw_bytes,
        total_zst_bytes,
        top_services,
        candidate_error_tokens,
        sample_trace_ids,
        sources,
    };

    let tmp = q_path.with_extension("json.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&serde_json::to_vec_pretty(&manifest)?)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &q_path)?;
    Ok(manifest)
}

/// Validates that a manifest-supplied chunk path is strictly relative without `..` or root prefixes.
fn safe_corpus_chunk_path(corpus_dir: &Path, rel: &str) -> Result<PathBuf> {
    let p = Path::new(rel);
    if p.is_absolute() || p.as_os_str().is_empty() {
        anyhow::bail!("Unsafe chunk path in manifest (must be relative): '{rel}'");
    }
    for comp in p.components() {
        if !matches!(comp, Component::Normal(_)) {
            anyhow::bail!("Unsafe chunk path component in manifest: '{rel}'");
        }
    }
    Ok(corpus_dir.join(p))
}

/// Loads real `.otlp.zst` frames into a pre-encoded `PreBuiltBatchRing`, restamping timestamps to `now`.
pub fn load_corpus_ring(
    corpus_dir: &Path,
    max_date: Option<&str>,
    ring_size: usize,
    replay_source_tag: &str,
) -> Result<(PreBuiltBatchRing, CorpusQueryContext)> {
    let mut chunks = read_chunk_manifest(corpus_dir)?;
    if let Some(limit) = max_date {
        let parsed = chrono::NaiveDate::parse_from_str(limit, "%Y-%m-%d")
            .with_context(|| format!("Invalid --corpus-max-date '{limit}'; expected YYYY-MM-DD"))?;
        let normalized = parsed.format("%Y-%m-%d").to_string();
        chunks.retain(|c| c.dt <= normalized);
    }
    if chunks.is_empty() {
        anyhow::bail!(
            "No corpus chunks found in {} (max_date={max_date:?}). Run `otlp-logs-bench corpus harvest` first.",
            corpus_dir.display()
        );
    }

    // Interleave chunks round-robin by source so the ring covers every real log source evenly.
    let mut by_source: BTreeMap<String, Vec<ChunkEntry>> = BTreeMap::new();
    for c in chunks {
        by_source.entry(c.source.clone()).or_default().push(c);
    }
    let source_names: Vec<String> = by_source.keys().cloned().collect();
    let mut ordered_chunks = Vec::new();
    let mut round = 0usize;
    loop {
        let mut added = false;
        for src in &source_names {
            if let Some(list) = by_source.get(src)
                && let Some(entry) = list.get(round)
            {
                ordered_chunks.push(entry.clone());
                added = true;
            }
        }
        if !added {
            break;
        }
        round += 1;
    }

    let target_slots = ring_size.max(1);
    let mut batches: Vec<PreEncodedBatch> = Vec::with_capacity(target_slots);
    let mut service_counts: HashMap<String, u64> = HashMap::new();
    let mut error_tokens: HashMap<String, u64> = HashMap::new();
    let mut chunks_loaded = 0usize;
    let mut seen_sources: HashSet<String> = HashSet::new();
    let base_now_ns = now_unix_nanos();
    let mut slot_offset_secs: u64 = 0;

    'outer: for entry in &ordered_chunks {
        let chunk_path = safe_corpus_chunk_path(corpus_dir, &entry.path)?;
        if !chunk_path.exists() {
            eprintln!(
                "[corpus] Warning: listed chunk missing on disk, skipping: {}",
                chunk_path.display()
            );
            continue;
        }
        let frames = read_otlp_zst_frames(&chunk_path, Some(&entry.sha256))?;
        chunks_loaded += 1;
        seen_sources.insert(entry.source.clone());

        for frame_bytes in frames {
            let mut req = ExportLogsServiceRequest::decode(frame_bytes.as_slice())
                .with_context(|| format!("Decode OTLP frame in {}", chunk_path.display()))?;

            // Spread slots across the recent 5-minute window so minute histograms exercise multiple buckets.
            let slot_base_ns =
                base_now_ns.saturating_sub((slot_offset_secs % 240).saturating_mul(1_000_000_000));
            slot_offset_secs = slot_offset_secs.saturating_add(15);

            let mut rows = 0u64;
            let mut raw_bytes = 0u64;
            let mut rec_offset_ns: u64 = 0;

            for rl in &mut req.resource_logs {
                let res = rl.resource.get_or_insert_with(Resource::default);
                let mut svc_name = String::from("unknown");
                let mut has_log_source = false;
                for attr in &mut res.attributes {
                    if attr.key == "service.name"
                        && let Some(AnyValue {
                            value: Some(any_value::Value::StringValue(s)),
                        }) = &attr.value
                    {
                        svc_name.clone_from(s);
                    }
                    if attr.key == "log.source" {
                        has_log_source = true;
                        attr.value = Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                replay_source_tag.to_string(),
                            )),
                        });
                    }
                }
                if !has_log_source {
                    res.attributes.push(kv("log.source", replay_source_tag));
                }

                for sl in &mut rl.scope_logs {
                    for lr in &mut sl.log_records {
                        let ts = slot_base_ns.saturating_add(rec_offset_ns);
                        rec_offset_ns = rec_offset_ns.saturating_add(1_000);
                        lr.time_unix_nano = ts;
                        lr.observed_time_unix_nano = ts;
                        rows += 1;

                        let body_len = match &lr.body {
                            Some(AnyValue {
                                value: Some(any_value::Value::StringValue(s)),
                            }) => {
                                if lr.severity_number >= 13 {
                                    extract_interesting_tokens(s, &mut error_tokens);
                                }
                                s.len()
                            }
                            _ => 0,
                        };
                        raw_bytes += (body_len + svc_name.len() + 96) as u64;
                        *service_counts.entry(svc_name.clone()).or_insert(0) += 1;
                    }
                }
            }

            if rows == 0 {
                continue;
            }
            let encoded = req.encode_to_vec();
            batches.push(PreEncodedBatch {
                payload: Bytes::from(encoded),
                rows,
                raw_bytes,
            });
            if batches.len() >= target_slots {
                break 'outer;
            }
        }
    }

    if batches.is_empty() {
        anyhow::bail!(
            "No readable OTLP frames found in corpus {}",
            corpus_dir.display()
        );
    }

    let mut sorted_services: Vec<(String, u64)> = service_counts.into_iter().collect();
    sorted_services.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let primary_service = sorted_services
        .first()
        .map_or_else(|| "spiced".to_string(), |(s, _)| s.clone());

    let mut sorted_tokens: Vec<(String, u64)> = error_tokens.into_iter().collect();
    sorted_tokens.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let body_search_token = sorted_tokens
        .first()
        .map_or_else(|| "error".to_string(), |(tok, _)| tok.clone());
    let secondary_token = sorted_tokens
        .get(1)
        .map_or_else(|| "failed".to_string(), |(tok, _)| tok.clone());

    let mut src_list: Vec<String> = seen_sources.into_iter().collect();
    src_list.sort();

    let ctx = CorpusQueryContext {
        primary_service,
        body_search_token,
        secondary_token,
        source_summary: src_list.join("+"),
        chunks_loaded,
    };

    Ok((PreBuiltBatchRing::from_batches(batches), ctx))
}

/// Decompresses a `.otlp.zst` chunk, optionally verifies its SHA-256 digest, and unpacks all length-prefixed frames.
pub fn read_otlp_zst_frames(path: &Path, expected_sha256: Option<&str>) -> Result<Vec<Vec<u8>>> {
    let compressed = std::fs::read(path).with_context(|| format!("Read {}", path.display()))?;
    if let Some(expected) = expected_sha256 {
        let mut hasher = Sha256::new();
        hasher.update(&compressed);
        let actual = hex::encode(hasher.finalize());
        if actual != expected {
            anyhow::bail!(
                "SHA-256 mismatch for {}: expected {expected}, got {actual}",
                path.display()
            );
        }
    }

    let mut decoder = zstd::stream::read::Decoder::new(compressed.as_slice())
        .with_context(|| format!("zstd decode {}", path.display()))?;
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw)?;

    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos + 4 <= raw.len() {
        let len = u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
        pos += 4;
        if pos + len > raw.len() {
            anyhow::bail!("Truncated OTLP frame in {} at byte {pos}", path.display());
        }
        frames.push(raw[pos..pos + len].to_vec());
        pos += len;
    }
    if pos != raw.len() {
        anyhow::bail!(
            "Trailing {} corrupt byte(s) at end of {}",
            raw.len() - pos,
            path.display()
        );
    }
    Ok(frames)
}

/// Renders a concise summary of a local corpus directory.
pub fn format_corpus_inspection(corpus_dir: &Path) -> Result<String> {
    let chunks = read_chunk_manifest(corpus_dir)?;
    let q_path = corpus_dir.join("manifest").join("corpus-queries.json");
    let manifest: Option<CorpusQueriesManifest> = if q_path.exists() {
        serde_json::from_slice(&std::fs::read(&q_path)?).ok()
    } else {
        None
    };

    let mut out = String::new();
    let _ = writeln!(out, "Corpus: {}", corpus_dir.display());
    if chunks.is_empty() {
        let _ = writeln!(
            out,
            "  (empty — no chunks recorded in manifest/chunks.jsonl)"
        );
        return Ok(out);
    }

    let mut by_src: BTreeMap<String, SourceStats> = BTreeMap::new();
    let mut total_rows = 0u64;
    let mut total_raw = 0u64;
    let mut total_zst = 0u64;
    let mut min_dt = chunks[0].dt.as_str();
    let mut max_dt = chunks[0].dt.as_str();

    for c in &chunks {
        total_rows += c.rows;
        total_raw += c.raw_bytes;
        total_zst += c.zst_bytes;
        if c.dt.as_str() < min_dt {
            min_dt = c.dt.as_str();
        }
        if c.dt.as_str() > max_dt {
            max_dt = c.dt.as_str();
        }
        let s = by_src.entry(c.source.clone()).or_default();
        s.chunks += 1;
        s.rows += c.rows;
        s.raw_bytes += c.raw_bytes;
        s.zst_bytes += c.zst_bytes;
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "byte display stats fit comfortably in f64"
    )]
    let raw_mib = total_raw as f64 / (1024.0 * 1024.0);
    #[expect(
        clippy::cast_precision_loss,
        reason = "byte display stats fit comfortably in f64"
    )]
    let zst_mib = total_zst as f64 / (1024.0 * 1024.0);
    let ratio = if zst_mib > 0.0 {
        raw_mib / zst_mib
    } else {
        0.0
    };

    let _ = writeln!(
        out,
        "  Total: {} chunks | {} rows | {:.2} MiB raw -> {:.2} MiB .otlp.zst ({:.1}x) | dates {min_dt}..{max_dt}",
        chunks.len(),
        total_rows,
        raw_mib,
        zst_mib,
        ratio
    );
    let _ = writeln!(out, "\n  By source:");
    for (src, st) in &by_src {
        #[expect(
            clippy::cast_precision_loss,
            reason = "byte display stats fit comfortably in f64"
        )]
        let s_raw = st.raw_bytes as f64 / (1024.0 * 1024.0);
        #[expect(
            clippy::cast_precision_loss,
            reason = "byte display stats fit comfortably in f64"
        )]
        let s_zst = st.zst_bytes as f64 / (1024.0 * 1024.0);
        let _ = writeln!(
            out,
            "    {src:<20} {:>4} chunks | {:>10} rows | {:>8.2} MiB raw | {:>7.2} MiB zst",
            st.chunks, st.rows, s_raw, s_zst
        );
    }

    if let Some(m) = manifest {
        if !m.top_services.is_empty() {
            let _ = writeln!(out, "\n  Top services:");
            for s in m.top_services.iter().take(6) {
                let _ = writeln!(out, "    {:<44} {:>10} rows", s.service_name, s.rows);
            }
        }
        if !m.candidate_error_tokens.is_empty() {
            let toks: Vec<String> = m
                .candidate_error_tokens
                .iter()
                .take(8)
                .map(|t| format!("{}({})", t.token, t.matches))
                .collect();
            let _ = writeln!(out, "\n  Sample error tokens: {}", toks.join(", "));
        }
    }

    Ok(out)
}

/// Generates a collision-resistant deterministic 16-byte trace ID from `(tag, parent_id, seq)`.
#[must_use]
pub fn deterministic_trace_id(tag: &str, parent_id: u64, seq: u64) -> Vec<u8> {
    let mut h = Sha256::new();
    h.update(tag.as_bytes());
    h.update(b":");
    h.update(parent_id.to_be_bytes());
    h.update(seq.to_be_bytes());
    h.finalize()[..16].to_vec()
}

/// Converts any user-supplied source name into a path-safe ASCII slug (`[a-z0-9_-]+`).
#[must_use]
pub fn sanitize_source_slug(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_sep = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_sep = false;
        } else if (ch == '_' || ch == '-') && !out.is_empty() && !prev_sep {
            out.push(ch);
            prev_sep = true;
        } else if !out.is_empty() && !prev_sep {
            out.push('_');
            prev_sep = true;
        }
    }
    let trimmed = out.trim_end_matches(['_', '-']).to_string();
    if trimmed.is_empty() {
        "local".to_string()
    } else {
        trimmed
    }
}

fn estimate_raw_record_bytes(rec: &HarvestRecord) -> u64 {
    let attrs_len: usize = rec
        .attributes
        .iter()
        .map(|(k, v)| k.len() + v.len() + 4)
        .sum();
    let res_len: usize = rec
        .resource_attrs
        .iter()
        .map(|(k, v)| k.len() + v.len() + 4)
        .sum();
    (rec.body.len() + rec.service_name.len() + attrs_len + res_len + 64) as u64
}

fn extract_interesting_tokens(body: &str, counts: &mut HashMap<String, u64>) {
    for raw in body.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-') {
        if raw.len() < 6 || raw.len() > 36 {
            continue;
        }
        if raw.chars().all(|c| c.is_ascii_digit() || c == '-') {
            continue;
        }
        let lower = raw.to_ascii_lowercase();
        let is_interesting = matches!(
            lower.as_str(),
            "warning"
                | "error"
                | "failed"
                | "timeout"
                | "denied"
                | "refused"
                | "panicked"
                | "cannot"
        ) || lower.contains("err")
            || lower.contains("fail")
            || lower.contains("timeout")
            || lower.contains("panic")
            || lower.contains("denied");
        if is_interesting && (counts.len() < 512 || counts.contains_key(&lower)) {
            *counts.entry(lower).or_insert(0) += 1;
        }
    }
}

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.to_string())),
        }),
        ..KeyValue::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrubber_redacts_tokens_json_urls_and_multiline_pem() -> Result<()> {
        let s = SecretScrubber::new()?;
        let line = "\x1b[31mERROR\x1b[0m gh=ghp_1234567890abcdefghij123456 aws=AKIAIOSFODNN7EXAMPLE \
                    Authorization: Bearer supersecretbearertoken12345 \
                    url=https://user:superpass@db.example.com/x?sig=abcdef123456&foo=bar \
                    {\"password\": \"jsonsecret999\", \"token\": \"tok_secret_value_123\"} \
                    sk-ant-1234567890abcdefghij123456 AccountKey=azsecret123456==";
        let scrubbed = s.scrub(line);
        assert!(!scrubbed.contains('\x1b'));
        assert!(!scrubbed.contains("ghp_123456"));
        assert!(!scrubbed.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(!scrubbed.contains("supersecretbearertoken"));
        assert!(!scrubbed.contains("superpass"));
        assert!(!scrubbed.contains("abcdef123456"));
        assert!(!scrubbed.contains("jsonsecret999"));
        assert!(!scrubbed.contains("tok_secret_value_123"));
        assert!(!scrubbed.contains("sk-ant-123456"));
        assert!(!scrubbed.contains("azsecret123456"));

        let mut in_pem = false;
        let pem_lines = [
            "-----BEGIN RSA PRIVATE KEY-----",
            "MIIEpAIBAAKCAQEAsecretbase64bodyline",
            "-----END RSA PRIVATE KEY-----",
            "after pem normal log line",
        ];
        let out: Vec<String> = pem_lines
            .iter()
            .map(|l| s.scrub_line_stateful(l, &mut in_pem))
            .collect();
        assert!(!out[1].contains("secretbase64bodyline"));
        assert!(!in_pem);
        assert_eq!(out[3], "after pem normal log line");
        Ok(())
    }

    #[test]
    fn chunk_writer_caps_frame_size_below_grpc_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut writer = ChunkWriter::new(dir.path(), "../unsafe/source", 2_000, 64 * 1024 * 1024)?;
        let big_body = "x".repeat(30 * 1024);
        for i in 0..200u64 {
            writer.push(HarvestRecord {
                service_name: "svc".to_string(),
                resource_attrs: Vec::new(),
                timestamp_ns: 1_700_000_000_000_000_000 + i,
                severity_number: 9,
                severity_text: "INFO".to_string(),
                body: big_body.clone(),
                attributes: Vec::new(),
                trace_id: deterministic_trace_id("size", 1, i),
                span_id: i.to_be_bytes().to_vec(),
                event_name: String::new(),
            })?;
        }
        writer.finish()?;
        assert_eq!(writer.written_chunks.len(), 1);
        // Path traversal neutralized into a safe slug under chunks/.
        assert!(
            writer.written_chunks[0]
                .path
                .starts_with("chunks/source=unsafe_source/")
        );
        let frames = read_otlp_zst_frames(
            &dir.path().join(&writer.written_chunks[0].path),
            Some(&writer.written_chunks[0].sha256),
        )?;
        assert!(
            frames.len() >= 3,
            "expected multiple bounded frames, got {}",
            frames.len()
        );
        for frame in &frames {
            assert!(
                frame.len() < 3 * 1024 * 1024,
                "frame size {} exceeds 3 MiB safety bound",
                frame.len()
            );
        }
        Ok(())
    }

    #[test]
    fn roundtrip_chunk_write_and_corpus_ring_load() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut writer = ChunkWriter::new(dir.path(), "github_actions", 10, 1024 * 1024)?;
        for i in 0..25u64 {
            writer.push(HarvestRecord {
                service_name: "spiceai/spiceai/build".to_string(),
                resource_attrs: vec![("github.repo".to_string(), "spiceai/spiceai".to_string())],
                timestamp_ns: 1_700_000_000_000_000_000 + i,
                severity_number: if i % 5 == 0 { 17 } else { 9 },
                severity_text: if i % 5 == 0 { "ERROR" } else { "INFO" }.to_string(),
                body: format!("cargo test line {i} timeout_exceeded in worker"),
                attributes: vec![("github.run_id".to_string(), "12345".to_string())],
                trace_id: deterministic_trace_id("test", 12345, i),
                span_id: i.to_be_bytes().to_vec(),
                event_name: String::new(),
            })?;
        }
        writer.finish()?;
        assert_eq!(writer.written_chunks.len(), 1);
        assert_eq!(writer.written_chunks[0].rows, 25);

        let manifest = update_queries_manifest(
            dir.path(),
            &writer.service_counts,
            &writer.error_token_counts,
            &writer.sample_trace_ids,
        )?;
        assert_eq!(manifest.total_rows, 25);

        let (ring, ctx) = load_corpus_ring(dir.path(), None, 8, "cloud_replay")?;
        assert_eq!(ctx.primary_service, "spiceai/spiceai/build");
        assert_eq!(ctx.chunks_loaded, 1);
        assert!(ring.get(0).rows > 0);
        Ok(())
    }
}
