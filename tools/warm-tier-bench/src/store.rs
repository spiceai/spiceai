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

//! Where the "remote" objects live: a local directory (default, with modeled
//! latency on top), process memory (the same latency model), or an
//! S3-compatible endpoint, and the upload that puts the data directory there.

use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::json;
use tokio::io::AsyncWriteExt;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum StoreKind {
    /// The data directory, behind the modeled latency of `--profile`.
    Dir,
    /// Process memory, behind the modeled latency of `--profile`; empty at
    /// start (the workloads write their objects first).
    Mem,
    /// An S3-compatible endpoint (credentials from `AWS_ACCESS_KEY_ID`,
    /// `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`; region defaults to us-east-1).
    S3,
}

impl StoreKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dir => "dir",
            Self::Mem => "mem",
            Self::S3 => "s3",
        }
    }
}

/// Machine-specific settings: where the data, the cache and the store are.
#[derive(Args, Clone, Debug)]
pub struct StoreArgs {
    /// Directory holding `<table>/*.vortex` (written by `load`/`generate`): the
    /// bucket for `--store dir`, and the source of `upload`.
    #[arg(
        long,
        alias = "remote-dir",
        env = "WARM_TIER_BENCH_DATA_DIR",
        default_value = "warm-tier-bench-data"
    )]
    pub data_dir: PathBuf,
    /// Backend of the remote store.
    #[arg(long, value_enum, env = "WARM_TIER_BENCH_STORE", default_value = "dir")]
    pub store: StoreKind,
    /// S3 endpoint URL, e.g. `http://127.0.0.1:9000` (omit for AWS S3).
    #[arg(long, env = "WARM_TIER_BENCH_S3_ENDPOINT")]
    pub endpoint: Option<String>,
    /// S3 bucket.
    #[arg(long, env = "WARM_TIER_BENCH_S3_BUCKET")]
    pub bucket: Option<String>,
    /// Key prefix under which `<table>/*.vortex` live in the bucket.
    #[arg(long, env = "WARM_TIER_BENCH_S3_PREFIX", default_value = "")]
    pub prefix: String,
}

impl StoreArgs {
    /// Arguments that reproduce these settings in a child process.
    pub fn to_args(&self) -> Vec<String> {
        let mut a = vec![
            "--data-dir".to_string(),
            self.data_dir.display().to_string(),
            "--store".to_string(),
            self.store.as_str().to_string(),
        ];
        if let Some(e) = &self.endpoint {
            a.extend(["--endpoint".to_string(), e.clone()]);
        }
        if let Some(b) = &self.bucket {
            a.extend(["--bucket".to_string(), b.clone()]);
        }
        if !self.prefix.is_empty() {
            a.extend(["--prefix".to_string(), self.prefix.clone()]);
        }
        a
    }

    /// The latency profile when none is given: modeled S3 on a local
    /// directory, nothing on a real endpoint.
    pub fn default_profile(&self) -> &'static str {
        match self.store {
            StoreKind::Dir | StoreKind::Mem => "s3",
            StoreKind::S3 => "none",
        }
    }

    /// The remote objects, without latency or counting.
    pub fn raw(&self) -> Result<Arc<dyn ObjectStore>> {
        match self.store {
            StoreKind::Dir => {
                std::fs::create_dir_all(&self.data_dir)
                    .with_context(|| format!("creating {}", self.data_dir.display()))?;
                Ok(Arc::new(
                    LocalFileSystem::new_with_prefix(&self.data_dir)
                        .with_context(|| format!("data directory {}", self.data_dir.display()))?,
                ))
            }
            StoreKind::Mem => Ok(Arc::new(InMemory::new())),
            StoreKind::S3 => self.s3(),
        }
    }

    fn s3(&self) -> Result<Arc<dyn ObjectStore>> {
        let Some(bucket) = &self.bucket else {
            bail!("--store s3 needs --bucket (or WARM_TIER_BENCH_S3_BUCKET)");
        };
        let mut b = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if std::env::var_os("AWS_REGION").is_none()
            && std::env::var_os("AWS_DEFAULT_REGION").is_none()
        {
            b = b.with_region("us-east-1");
        }
        if let Some(e) = &self.endpoint {
            b = b.with_endpoint(e).with_allow_http(e.starts_with("http://"));
        }
        let s3: Arc<dyn ObjectStore> = Arc::new(b.build()?);
        let prefix = self.prefix.trim_matches('/');
        Ok(if prefix.is_empty() {
            s3
        } else {
            Arc::new(PrefixStore::new(s3, prefix))
        })
    }
}

/// The table's files in the data directory, sorted.
fn local_files(data_dir: &FsPath, table: &str) -> Result<Vec<PathBuf>> {
    let dir = data_dir.join(table);
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "vortex"))
        .collect();
    files.sort();
    Ok(files)
}

/// Puts `<data_dir>/<table>/*.vortex` into the S3 store as `<prefix>/<table>/…`,
/// skipping objects already there with the same size.
pub async fn upload(args: &StoreArgs, table: &str) -> Result<()> {
    if args.store != StoreKind::S3 {
        bail!("upload needs --store s3");
    }
    let store = args.s3()?;
    let started = Instant::now();
    let (mut uploaded, mut skipped, mut bytes) = (0u64, 0u64, 0u64);
    for file in local_files(&args.data_dir, table)? {
        let Some(name) = file.file_name().map(|n| n.to_string_lossy().to_string()) else {
            continue;
        };
        let size = tokio::fs::metadata(&file).await?.len();
        let key = Path::from(format!("{table}/{name}"));
        match store.head(&key).await {
            Ok(meta) if meta.size == size => {
                skipped += 1;
                continue;
            }
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => {
                return Err(e).context(format!(
                    "checking {key} in bucket {:?}; create the bucket first, e.g. `aws --endpoint-url <endpoint> s3 mb s3://<bucket>`",
                    args.bucket
                ));
            }
        }
        let mut writer = BufWriter::new(Arc::clone(&store), key.clone());
        let mut src = tokio::fs::File::open(&file).await?;
        tokio::io::copy(&mut src, &mut writer)
            .await
            .with_context(|| format!("uploading {key}"))?;
        writer
            .shutdown()
            .await
            .with_context(|| format!("completing upload of {key}"))?;
        uploaded += 1;
        bytes += size;
    }
    println!(
        "{}",
        json!({"uploaded": uploaded, "skipped_same_size": skipped, "bytes": bytes, "table": table,
               "bucket": args.bucket, "prefix": args.prefix, "secs": started.elapsed().as_secs_f64()})
    );
    Ok(())
}
