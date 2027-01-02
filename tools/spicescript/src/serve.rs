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

//! `testoperator object-store`: a script's `rustfs` source, with its
//! `latency:` proxy, kept running for a benchmark outside a script, such as a
//! `testoperator run htap` whose spicepod keeps `runtime.state` in S3. It is
//! the same store and proxy a script starts, so both measure the same delay.

use std::{io::Write, num::NonZeroU64, os::unix::fs::OpenOptionsExt, path::PathBuf};

use anyhow::{Context, Result};
use serde_json::Value;

use crate::{
    script::Latency,
    source::{
        Source,
        object_store::{ObjectStore, Throughput},
    },
};

#[derive(clap::Args)]
pub struct ObjectStoreArgs {
    /// Delay the store's responses as a script's `latency:` does:
    /// `s3-standard` (GET and HEAD 10-30 ms, other methods 40-80 ms) or a
    /// fixed duration such as `20ms`. Unset, requests reach the store directly.
    #[arg(long, value_parser = parse_latency)]
    latency: Option<Latency>,

    /// Cap each response body at this many MiB/s, as S3 caps one connection.
    /// Needs `--latency s3-standard`.
    #[arg(long, value_name = "MIB_PER_SEC", requires = "latency")]
    request_throughput: Option<NonZeroU64>,

    /// Cap all response bodies together at this many MiB/s, as a host's
    /// network link caps them. Envoy's token bucket holds one second of the
    /// cap, so after an idle second up to one second's worth passes at once.
    /// Needs `--latency s3-standard`.
    #[arg(long, value_name = "MIB_PER_SEC", requires = "latency")]
    total_throughput: Option<NonZeroU64>,

    /// The bucket to create.
    #[arg(long, default_value = "benchmarks")]
    bucket: String,

    /// Also write the `export` lines to this file, for `source`.
    #[arg(long, value_name = "PATH")]
    env_file: Option<PathBuf>,
}

fn parse_latency(text: &str) -> Result<Latency> {
    Ok(serde_json::from_value(Value::String(text.to_string()))?)
}

fn mib_to_kib(mib: NonZeroU64) -> Result<NonZeroU64> {
    mib.checked_mul(NonZeroU64::new(1024).context("1024 is not zero")?)
        .context("the throughput cap is too large")
}

/// The `export` lines that point a spicepod's `${ secrets:S3_* }` at the store.
fn exports(endpoint: &str, key: &str, secret: &str) -> String {
    format!(
        "export S3_ENDPOINT={endpoint}\nexport S3_KEY={key}\nexport S3_SECRET={secret}\nexport S3_SESSION_TOKEN=\n"
    )
}

/// Writes `lines` to a sibling file and renames it into place, so a caller
/// polling for `path` sees either no file or the whole of it.
fn publish(path: &std::path::Path, lines: &str) -> Result<()> {
    publish_with(path, lines, |_| {})
}

fn publish_with(
    path: &std::path::Path,
    lines: &str,
    before_rename: impl FnOnce(&std::path::Path),
) -> Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".{}.tmp", std::process::id()));
    let tmp = PathBuf::from(tmp);
    // Owner-only: the file holds the store's secret. Created exclusively, so
    // the cleanup below never removes a file this process did not create.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .with_context(|| format!("Failed to publish {}", path.display()))?;
    let written = file.write_all(lines.as_bytes()).and_then(|()| {
        drop(file);
        before_rename(&tmp);
        std::fs::rename(&tmp, path)
    });
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("Failed to publish {}", path.display()));
    }
    Ok(())
}

/// Starts the store, prints how to reach it, and serves until SIGINT or
/// SIGTERM, which remove its containers.
///
/// # Errors
///
/// When Docker can't start the store or its proxy, the bucket can't be
/// created, or the env file can't be written.
pub async fn serve(args: ObjectStoreArgs) -> Result<()> {
    crate::cleanup::install_signal_handler();
    let pid = std::process::id();
    let staging = std::env::temp_dir().join(format!("testoperator-object-store-{pid}"));
    let throughput = Throughput {
        per_request_kib: args.request_throughput.map(mib_to_kib).transpose()?,
        total_kib: args.total_throughput.map(mib_to_kib).transpose()?,
    };
    let store = ObjectStore::start(
        "store",
        &format!("serve-{pid}"),
        staging,
        args.latency,
        throughput,
    )
    .await?;
    let namespace = store.create_namespace(&args.bucket).await?;
    let field = |name: &str| {
        namespace.extra[name]
            .as_str()
            .map(str::to_string)
            .with_context(|| format!("the store has no `{name}`"))
    };
    let lines = exports(&field("endpoint")?, &field("key")?, &field("secret")?);
    if let Some(path) = &args.env_file {
        publish(path, &lines)?;
    }
    print!("{lines}");
    let names: Vec<&str> = store.containers().iter().map(|c| c.name.as_str()).collect();
    eprintln!(
        "bucket '{}' is ready on {} (containers: {}); Ctrl-C removes them",
        field("bucket")?,
        args.latency.map_or_else(
            || "the store itself".to_string(),
            |l| format!("{l:?} latency, {throughput:?}")
        ),
        names.join(", ")
    );
    std::future::pending::<()>().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn parses_each_latency_and_refuses_anything_else() {
        assert_eq!(
            parse_latency("s3-standard").expect("parses"),
            Latency::S3Standard
        );
        assert_eq!(
            parse_latency("20ms").expect("parses"),
            Latency::Fixed(Duration::from_millis(20))
        );
        let err = parse_latency("s3-express").expect_err("refused");
        assert!(
            err.to_string()
                .contains("expected a duration such as `20ms` or `s3-standard`"),
            "{err}"
        );
    }

    #[test]
    fn exports_name_the_variables_ci_spicepods_read() {
        assert_eq!(
            exports("http://127.0.0.1:1", "k", "s"),
            "export S3_ENDPOINT=http://127.0.0.1:1\nexport S3_KEY=k\nexport S3_SECRET=s\nexport S3_SESSION_TOKEN=\n"
        );
    }

    #[test]
    fn the_env_file_appears_whole_and_a_failed_publish_leaves_nothing() {
        let dir = std::env::temp_dir().join(format!("serve-env-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("s3.env");
        let earlier = "export S3_ENDPOINT=http://earlier\n";
        std::fs::write(&path, earlier).expect("earlier file");
        let lines = exports("http://127.0.0.1:1", "k", "s");
        publish_with(&path, &lines, |tmp| {
            assert_eq!(
                std::fs::read_to_string(&path).expect("reads"),
                earlier,
                "the env file must not change until the new one is complete"
            );
            assert_eq!(std::fs::read_to_string(tmp).expect("reads"), lines);
        })
        .expect("publishes");
        assert_eq!(std::fs::read_to_string(&path).expect("reads"), lines);
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("stats")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode, 0o600,
                "the env file holds the store's secret: {mode:o}"
            );
        }

        let blocked = dir.join("blocked");
        std::fs::create_dir_all(blocked.join("child")).expect("a non-empty directory");
        let err = publish(&blocked, &lines).expect_err("cannot replace a non-empty directory");
        assert!(err.to_string().contains("Failed to publish"), "{err}");
        let mut left: Vec<_> = std::fs::read_dir(&dir)
            .expect("lists")
            .filter_map(|e| e.ok().map(|e| e.file_name()))
            .collect();
        left.sort();
        assert_eq!(
            left,
            vec![
                std::ffi::OsString::from("blocked"),
                std::ffi::OsString::from("s3.env")
            ]
        );
        std::fs::remove_dir_all(&dir).expect("cleans up");
    }
}
