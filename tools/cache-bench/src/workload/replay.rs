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

//! `workload replay --log <access.log>`: replays the data-file requests of a
//! recorded store access log (Envoy, one JSON object per line: `t` start time
//! in seconds, `m` method, `p` `/<bucket>/<key>[?query]`, `r` Range, `in` and
//! `out` bytes, `c` status) at their recorded start times, open loop.
//!
//! Replayed: successful requests on data files and deletion vectors (the paths
//! the cache may hold): ranged and whole GETs, HEADs, PUTs, multipart uploads
//! (start, parts and completion at their own times) and DELETEs. Metastore
//! requests are left out. Objects read before the log uploads them are written
//! to the store first, sized by the furthest byte read. Role `writer` uploads
//! through the cache (write-through); role `reader` uploads to the store past
//! it and evicts deleted files as the table's reconciler does, so the cache
//! sees another node's files.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde_json::Value;
use tokio::task::JoinSet;

use super::{C, Common, Env, MIB, object_bytes, seed_of};

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Role {
    Writer,
    Reader,
}

#[derive(Args, Clone, Debug)]
pub struct ReplayArgs {
    #[command(flatten)]
    pub common: Common,
    /// The access log.
    #[arg(long)]
    pub log: PathBuf,
    /// Replay speed: 2 sends each request at half its recorded offset.
    #[arg(long, default_value_t = 1.0)]
    pub speed: f64,
    #[arg(long, value_enum, default_value = "writer")]
    pub role: Role,
    /// Replay only the first this many recorded seconds.
    #[arg(long)]
    pub limit_secs: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
enum Op {
    /// `len` `None`: to the end of the object.
    Read {
        off: u64,
        len: Option<u64>,
    },
    /// The last `len` bytes (`bytes=-len`).
    Suffix {
        len: u64,
    },
    Head,
    Put {
        size: u64,
    },
    /// A multipart upload: started at the op's time, parts `(at, size)` in
    /// part-number order, completed at `done`.
    Multipart {
        parts: Vec<(f64, u64)>,
        done: f64,
    },
    Delete,
}

/// A replayed request: recorded offset in seconds, object key, operation.
#[derive(Debug, Clone, PartialEq)]
struct Req {
    at: f64,
    key: String,
    op: Op,
}

/// The data-file requests of a log, in time order, and where the location
/// keeps its datasets.
#[derive(Debug, Default)]
struct Trace {
    reqs: Vec<Req>,
    datasets: String,
    /// Objects to write before the replay, with their sizes.
    existing: Vec<(String, u64)>,
    /// Successful bulk deletes (`POST /<bucket>?delete`): their keys are in
    /// the request body, not the log, so they are not replayed.
    bulk_deletes: u64,
}

/// A recorded `Range` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Range {
    /// `bytes=a-b`: offset and length.
    Closed(u64, u64),
    /// `bytes=a-`: from the offset to the end.
    From(u64),
    /// `bytes=-n`: the last `n` bytes.
    Suffix(u64),
}

fn range_of(r: &str) -> Option<Range> {
    let (a, b) = r.strip_prefix("bytes=")?.split_once('-')?;
    match (a.is_empty(), b.is_empty()) {
        (true, false) => Some(Range::Suffix(b.parse().ok()?)),
        (false, true) => Some(Range::From(a.parse().ok()?)),
        (false, false) => {
            let (a, b): (u64, u64) = (a.parse().ok()?, b.parse().ok()?);
            (b >= a).then_some(Range::Closed(a, b + 1 - a))
        }
        (true, true) => None,
    }
}

const DATASETS: &str = "cayenne/v1/datasets";

/// A multipart upload's parts by number: recorded offset and size.
type Parts = BTreeMap<u64, (f64, u64)>;

fn parse(text: &str, limit_secs: Option<f64>) -> Result<Trace> {
    struct Raw {
        t: f64,
        m: String,
        key: String,
        query: String,
        range: Option<Range>,
        bytes_in: u64,
        bytes_out: u64,
    }
    let mut raws = Vec::new();
    let mut datasets: Option<String> = None;
    let mut bulk_deletes = 0u64;
    for (i, line) in text.lines().enumerate().filter(|(_, l)| l.starts_with('{')) {
        let v: Value = serde_json::from_str(line).with_context(|| format!("log line {}", i + 1))?;
        let s = |k: &str| v.get(k).and_then(Value::as_str).unwrap_or("");
        let u = |k: &str| v.get(k).and_then(Value::as_u64).unwrap_or(0);
        if !(200..300).contains(&u("c")) {
            continue;
        }
        let (path, query) = s("p").split_once('?').unwrap_or((s("p"), ""));
        // `POST /<bucket>?delete`: the keys are in the body.
        if s("m") == "POST"
            && query
                .split('&')
                .any(|kv| kv == "delete" || kv.starts_with("delete="))
        {
            bulk_deletes += 1;
            continue;
        }
        // `/<bucket>/<key>`.
        let Some((_, key)) = path.trim_start_matches('/').split_once('/') else {
            continue;
        };
        let Some(at) = key.find(DATASETS) else {
            continue;
        };
        let under = &key[at + DATASETS.len()..];
        if !under.contains("/data/") || cayenne::dataset_storage::DataFileKind::of(key).is_none() {
            continue;
        }
        let ds = &key[..at + DATASETS.len()];
        match &datasets {
            None => datasets = Some(ds.to_string()),
            Some(d) if d != ds => bail!("the log has data files under two locations: {d} and {ds}"),
            Some(_) => {}
        }
        raws.push(Raw {
            t: s("t")
                .parse()
                .with_context(|| format!("log line {}: time", i + 1))?,
            m: s("m").to_string(),
            key: key.to_string(),
            query: query.to_string(),
            range: v.get("r").and_then(Value::as_str).and_then(range_of),
            bytes_in: u("in"),
            bytes_out: u("out"),
        });
    }
    raws.sort_by(|a, b| a.t.total_cmp(&b.t));
    let t0 = raws.first().map_or(0.0, |r| r.t);
    let mut trace = Trace {
        datasets: datasets.unwrap_or_default(),
        bulk_deletes,
        ..Trace::default()
    };
    // Multipart uploads under way, by key: index of the request in `reqs`,
    // parts by number.
    let mut open: HashMap<String, (usize, Parts)> = HashMap::new();
    // Per key: whether the log uploads it before reading it, and the furthest
    // byte read.
    let mut uploaded: HashMap<String, bool> = HashMap::new();
    let mut extent: HashMap<String, u64> = HashMap::new();
    for r in raws {
        let at = r.t - t0;
        if limit_secs.is_some_and(|l| at > l) {
            break;
        }
        let q = |k: &str| {
            r.query.split('&').find_map(|kv| {
                kv.split_once('=')
                    .filter(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            })
        };
        let op = match r.m.as_str() {
            "GET" => {
                // The op, and how far into the object the read shows it reaches.
                let (op, end) = match r.range {
                    Some(Range::Closed(off, n)) => (Op::Read { off, len: Some(n) }, off + n),
                    Some(Range::From(off)) => (Op::Read { off, len: None }, off + r.bytes_out),
                    Some(Range::Suffix(n)) => (Op::Suffix { len: n }, r.bytes_out),
                    None => (Op::Read { off: 0, len: None }, r.bytes_out),
                };
                let e = extent.entry(r.key.clone()).or_default();
                *e = (*e).max(end);
                uploaded.entry(r.key.clone()).or_insert(false);
                op
            }
            "HEAD" => Op::Head,
            "DELETE" => Op::Delete,
            "PUT" if r.query.is_empty() => {
                uploaded.entry(r.key.clone()).or_insert(true);
                Op::Put { size: r.bytes_in }
            }
            "PUT" => {
                let n: u64 = q("partNumber").and_then(|n| n.parse().ok()).unwrap_or(0);
                if let Some((_, parts)) = open.get_mut(&r.key) {
                    parts.insert(n, (at, r.bytes_in));
                }
                continue;
            }
            "POST" if r.query.starts_with("uploads") => {
                uploaded.entry(r.key.clone()).or_insert(true);
                open.insert(r.key.clone(), (trace.reqs.len(), BTreeMap::new()));
                Op::Multipart {
                    parts: Vec::new(),
                    done: at,
                }
            }
            "POST" => {
                if let Some((i, parts)) = open.remove(&r.key)
                    && let Op::Multipart { parts: p, done } = &mut trace.reqs[i].op
                {
                    *p = parts.into_values().collect();
                    *done = at;
                }
                continue;
            }
            _ => continue,
        };
        trace.reqs.push(Req { at, key: r.key, op });
    }
    // A multipart upload the log does not complete is dropped.
    trace.reqs.retain(|r| match &r.op {
        Op::Multipart { parts, .. } => !parts.is_empty(),
        _ => true,
    });
    let mut existing: Vec<(String, u64)> = uploaded
        .into_iter()
        .filter(|(_, up)| !up)
        .filter_map(|(k, _)| extent.get(&k).map(|e| (k, *e)))
        .filter(|(_, e)| *e > 0)
        .collect();
    existing.sort();
    trace.existing = existing;
    Ok(trace)
}

pub async fn run(a: ReplayArgs) -> Result<()> {
    anyhow::ensure!(
        a.speed.is_finite() && a.speed > 0.0,
        "--speed must be above 0"
    );
    let text = tokio::fs::read_to_string(&a.log)
        .await
        .with_context(|| format!("reading {}", a.log.display()))?;
    let trace = parse(&text, a.limit_secs)?;
    if trace.reqs.is_empty() {
        bail!("{} has no data-file requests to replay", a.log.display());
    }
    if trace.bulk_deletes > 0 {
        eprintln!(
            "{}: {} bulk deletes (POST ?delete) not replayed: their keys are not in the log{}",
            a.log.display(),
            trace.bulk_deletes,
            if a.role == Role::Reader {
                ". WARNING: as reader the replay evicts no deleted file, so the cache keeps files the \
                 recorded run retired"
            } else {
                ""
            }
        );
    }
    let prefix = a.common.root.clone();
    let key = move |k: &str| Path::from(format!("{prefix}/{k}"));
    let datasets = format!("{}/{}", a.common.root, trace.datasets);
    let env = Env::open(a.common.clone(), "replay", 2048, Some(datasets)).await?;
    // Sizes per request: a read sees the object as the latest upload before
    // it left it (or as setup wrote it), not as a later upload leaves it.
    let mut current: HashMap<String, u64> = trace.existing.iter().cloned().collect();
    let mut sizes: Vec<u64> = Vec::with_capacity(trace.reqs.len());
    for r in &trace.reqs {
        match &r.op {
            Op::Put { size } => {
                current.insert(r.key.clone(), *size);
            }
            Op::Multipart { parts, .. } => {
                current.insert(r.key.clone(), parts.iter().map(|p| p.1).sum());
            }
            _ => {}
        }
        sizes.push(current.get(&r.key).copied().unwrap_or(0));
    }
    let existing: Vec<(Path, u64)> = trace.existing.iter().map(|(k, s)| (key(k), *s)).collect();
    env.ensure_objects(&existing).await?;
    let env = Arc::new(env);
    let uploads_to: Arc<dyn ObjectStore> = match a.role {
        Role::Writer => Arc::clone(&env.store),
        Role::Reader => Arc::clone(&env.remote) as Arc<dyn ObjectStore>,
    };
    let sizes = Arc::new(sizes);
    let speed = a.speed.max(1e-6);
    env.next_phase("replay");
    env.phase()
        .note("requests", serde_json::json!(trace.reqs.len()));
    env.phase().note(
        "role",
        serde_json::json!(format!("{:?}", a.role).to_lowercase()),
    );
    env.phase().note(
        "bulk_deletes_not_replayed",
        serde_json::json!(trace.bulk_deletes),
    );
    let start = Instant::now();
    let due = move |at: f64| start + Duration::from_secs_f64(at / speed);
    let mut set = JoinSet::new();
    let timeout = Duration::from_millis(a.common.timeout_ms);
    #[expect(
        clippy::needless_collect,
        reason = "the timing thread owns the times; the loop below consumes the requests"
    )]
    let times: Vec<Instant> = trace.reqs.iter().map(|r| due(r.at)).collect();
    let mut ticks = super::ticks(
        times.into_iter(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    for (r, size) in trace.reqs.into_iter().zip(sizes.iter().copied()) {
        let Some(at) = ticks.recv().await else {
            break;
        };
        let (env, up) = (Arc::clone(&env), Arc::clone(&uploads_to));
        let path = key(&r.key);
        let role = a.role;
        let ph = env.phase();
        set.spawn(async move {
            match r.op {
                Op::Suffix { len } => {
                    let off = size.saturating_sub(len);
                    if off < size {
                        let c = if size - off <= MIB {
                            C::Lookup
                        } else {
                            C::Analytical
                        };
                        env.read(&ph, c, &path, off..size, at).await;
                    }
                }
                Op::Read { off, len } => {
                    let end = len.map_or(size, |n| off + n).min(size);
                    if off < end {
                        let c = if end - off <= MIB {
                            C::Lookup
                        } else {
                            C::Analytical
                        };
                        env.read(&ph, c, &path, off..end, at).await;
                    }
                }
                Op::Head => {
                    let _guard = ph.begin(C::Metadata, at);
                    let r = tokio::time::timeout(timeout, env.store.head(&path)).await;
                    ph.finish(C::Metadata, at, r);
                }
                Op::Put { size } => {
                    env.upload_as(&ph, &up, &path, size, at).await;
                }
                Op::Multipart { parts, done } => {
                    let upload = multipart(&ph, &up, &path, &parts, (at, due(done)), &due);
                    if tokio::time::timeout(
                        timeout.max(Duration::from_mins(1))
                            + due(done).saturating_duration_since(at),
                        upload,
                    )
                    .await
                    .is_err()
                    {
                        ph.class(C::Upload).count_timeout();
                    }
                }
                Op::Delete => {
                    let _guard = ph.begin(C::Metadata, at);
                    let r = if role == Role::Reader {
                        if let Some(cache) = &env.cache {
                            let p = path.clone();
                            cache
                                .evict_unreferenced(&env.namespace, &path, move |x| *x != p)
                                .await;
                        }
                        env.remote.delete(&path).await
                    } else {
                        env.store.delete(&path).await
                    };
                    ph.finish(C::Metadata, at, Ok(r));
                }
            }
        });
        while let Some(r) = set.try_join_next() {
            super::note_join(r);
        }
    }
    while let Some(r) = set.join_next().await {
        super::note_join(r);
    }
    env.finish().await
}

/// A multipart upload started at `start`, each part sent at its recorded
/// time; its latency counts from when the completion was due.
async fn multipart(
    ph: &Arc<super::Phase>,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    parts: &[(f64, u64)],
    (start, done): (Instant, Instant),
    due: &(dyn Fn(f64) -> Instant + Send + Sync),
) {
    let _guard = ph.begin(C::Upload, start);
    let seed = seed_of(path);
    let class = ph.class(C::Upload);
    let result = async {
        let mut up = store.put_multipart(path).await?;
        let mut off = 0;
        for (at, size) in parts {
            super::wait_until(due(*at)).await;
            up.put_part(PutPayload::from_bytes(object_bytes(seed, off..off + size)))
                .await?;
            off += size;
        }
        super::wait_until(done).await;
        up.complete().await
    }
    .await;
    match result {
        Ok(_) => {
            ph.record_done(C::Upload, done);
            class.bytes.fetch_add(
                parts.iter().map(|p| p.1).sum(),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        Err(e) => {
            class.count_error(&e);
            eprintln!("multipart upload of {path} failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines in the recorded format: a metastore request and a failed GET are
    /// left out, a multipart upload's parts and completion fold into one
    /// request, and an object read before any upload is sized by its
    /// furthest byte read.
    #[test]
    fn parses_the_recorded_format() {
        let ds = "/b/state/cayenne/v1/datasets/t-1/data/s/";
        let log = format!(
            r#"[2026-12-04 16:41:20.074][6][warning][misc] not json
{{"p":"/b/state/cayenne/v1/catalog/head","m":"HEAD","t":"10.000","d":5,"in":0,"out":0,"r":null,"c":200}}
{{"p":"{ds}old.vortex","m":"GET","t":"10.100","r":"bytes=100-199","in":0,"out":100,"c":206}}
{{"p":"{ds}old.vortex","m":"GET","t":"10.150","r":"bytes=0-9","in":0,"out":10,"c":206}}
{{"p":"{ds}gone.vortex","m":"GET","t":"10.160","r":"bytes=0-9","in":0,"out":0,"c":404}}
{{"p":"{ds}new.vortex?uploads=","m":"POST","t":"10.200","r":null,"in":0,"out":499,"c":200}}
{{"p":"{ds}new.vortex?partNumber=2&uploadId=X","m":"PUT","t":"10.400","r":null,"in":5,"out":0,"c":200}}
{{"p":"{ds}new.vortex?partNumber=1&uploadId=X","m":"PUT","t":"10.300","r":null,"in":16,"out":0,"c":200}}
{{"p":"{ds}new.vortex?uploadId=X","m":"POST","t":"10.500","r":null,"in":200,"out":600,"c":200}}
{{"p":"{ds}deletions/d.arrow","m":"PUT","t":"10.600","r":null,"in":24,"out":0,"c":200}}
"#
        );
        let t = parse(&log, None).expect("parse");
        assert_eq!(t.datasets, "state/cayenne/v1/datasets");
        let k = |n: &str| format!("state/cayenne/v1/datasets/t-1/data/s/{n}");
        let keys: Vec<&str> = t.reqs.iter().map(|r| r.key.as_str()).collect();
        assert_eq!(
            keys,
            vec![
                k("old.vortex"),
                k("old.vortex"),
                k("new.vortex"),
                k("deletions/d.arrow")
            ]
        );
        assert_eq!(
            t.reqs[0].op,
            Op::Read {
                off: 100,
                len: Some(100)
            }
        );
        assert_eq!(
            t.reqs[1].op,
            Op::Read {
                off: 0,
                len: Some(10)
            }
        );
        assert_eq!(t.reqs[3].op, Op::Put { size: 24 });
        let near = |a: f64, b: f64| (a - b).abs() < 1e-6;
        let Op::Multipart { parts, done } = &t.reqs[2].op else {
            panic!("a multipart upload, got {:?}", t.reqs[2].op);
        };
        assert!(near(t.reqs[2].at, 0.1), "started at {}", t.reqs[2].at);
        assert_eq!(parts.iter().map(|p| p.1).collect::<Vec<_>>(), vec![16, 5]);
        assert!(near(parts[0].0, 0.2) && near(parts[1].0, 0.3), "{parts:?}");
        assert!(near(*done, 0.4), "completed at {done}");
        assert_eq!(t.existing, vec![(k("old.vortex"), 200)]);
    }

    /// `bytes=N-` reads from N to the end and sizes the object by N plus the
    /// bytes returned; `bytes=-N` reads the last N bytes and sizes it at
    /// least N. A bulk delete (`POST /<bucket>?delete`, keys in the body, not
    /// the log) is counted, since it cannot be replayed.
    #[test]
    fn parses_open_ranges_and_counts_bulk_deletes() {
        let ds = "/b/state/cayenne/v1/datasets/t-1/data/s/";
        let log = format!(
            r#"{{"p":"{ds}open.vortex","m":"GET","t":"1.0","r":"bytes=100-","in":0,"out":50,"c":206}}
{{"p":"{ds}tail.vortex","m":"GET","t":"1.1","r":"bytes=-30","in":0,"out":30,"c":206}}
{{"p":"/b?delete","m":"POST","t":"1.2","r":null,"in":181,"out":233,"c":200}}
{{"p":"/b?delete","m":"POST","t":"1.3","r":null,"in":181,"out":233,"c":500}}
"#
        );
        let t = parse(&log, None).expect("parse");
        let k = |n: &str| format!("state/cayenne/v1/datasets/t-1/data/s/{n}");
        assert_eq!(
            t.reqs[0].op,
            Op::Read {
                off: 100,
                len: None
            }
        );
        assert_eq!(t.reqs[1].op, Op::Suffix { len: 30 });
        assert_eq!(
            t.existing,
            vec![(k("open.vortex"), 150), (k("tail.vortex"), 30)]
        );
        assert_eq!(t.bulk_deletes, 1, "the successful bulk delete");
    }
}
