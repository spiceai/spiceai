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

use std::path::PathBuf;

use anyhow::{Context, Result};
use serde_json::Value;

use crate::{
    script::Latency,
    source::{Source, object_store::ObjectStore},
};

#[derive(clap::Args)]
pub struct ObjectStoreArgs {
    /// Delay the store's responses as a script's `latency:` does:
    /// `s3-standard` (GET and HEAD 10-30 ms, other methods 40-80 ms) or a
    /// fixed duration such as `20ms`. Unset, requests reach the store directly.
    #[arg(long, value_parser = parse_latency)]
    latency: Option<Latency>,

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

/// The `export` lines that point a spicepod's `${ secrets:S3_* }` at the store.
fn exports(endpoint: &str, key: &str, secret: &str) -> String {
    format!(
        "export S3_ENDPOINT={endpoint}\nexport S3_KEY={key}\nexport S3_SECRET={secret}\nexport S3_SESSION_TOKEN=\n"
    )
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
    let store = ObjectStore::start("store", &format!("serve-{pid}"), staging, args.latency).await?;
    let namespace = store.create_namespace(&args.bucket).await?;
    let field = |name: &str| {
        namespace.extra[name]
            .as_str()
            .map(str::to_string)
            .with_context(|| format!("the store has no `{name}`"))
    };
    let lines = exports(&field("endpoint")?, &field("key")?, &field("secret")?);
    if let Some(path) = &args.env_file {
        std::fs::write(path, &lines)
            .with_context(|| format!("Failed to write {}", path.display()))?;
    }
    print!("{lines}");
    let names: Vec<&str> = store.containers().iter().map(|c| c.name.as_str()).collect();
    eprintln!(
        "bucket '{}' is ready on {} (containers: {}); Ctrl-C removes them",
        field("bucket")?,
        args.latency.map_or_else(
            || "the store itself".to_string(),
            |l| format!("{l:?} latency")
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
}
