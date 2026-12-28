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

//! Two NFS exports of one host, read through the store the registry builds.
//!
//! Runs only against a live NFS version 3 server, named by `SPICE_NFS_TEST_HOST`, that
//! exports `/exports/data` with `small.csv` (25 bytes) and `sub/large.csv` (over 4 MB), and
//! `/exports/other` with `o.csv` (12 bytes). Without the host it reports that it was skipped.

#![cfg(feature = "nfs")]
#![expect(clippy::expect_used, reason = "test helpers")]

use std::sync::Arc;

use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use runtime_object_store::registry::SpiceObjectStoreRegistry;
use tokio::runtime::Handle;
use url::Url;

fn store(url: &str) -> Arc<dyn ObjectStore> {
    SpiceObjectStoreRegistry::new(Handle::current())
        .build_store(&Url::parse(url).expect("a URL"))
        .expect("a store")
}

/// Each file below `directory` with the size listed for it, after reading all of it.
async fn read_all(store: &dyn ObjectStore, directory: &str) -> Vec<(String, u64)> {
    let mut files: Vec<_> = store
        .list(Some(&Path::from(directory)))
        .try_collect()
        .await
        .expect("the directory is listed");
    files.sort_by(|a, b| a.location.cmp(&b.location));
    let mut read = Vec::new();
    for file in files {
        let bytes = store
            .get(&file.location)
            .await
            .expect("the file opens")
            .bytes()
            .await
            .expect("the file is read");
        assert_eq!(bytes.len() as u64, file.size, "{}", file.location);
        read.push((file.location.to_string(), file.size));
    }
    read
}

#[tokio::test]
async fn one_store_reads_every_export_of_its_host() {
    let Ok(host) = std::env::var("SPICE_NFS_TEST_HOST") else {
        eprintln!("skipped: SPICE_NFS_TEST_HOST is not set");
        return;
    };

    let nfs = store(&format!("nfs://{host}/exports/data/"));
    let data = read_all(&nfs, "exports/data").await;
    let names: Vec<_> = data.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        ["exports/data/small.csv", "exports/data/sub/large.csv"]
    );
    assert_eq!(data[0].1, 25);
    assert!(data[1].1 > 4_000_000, "{}", data[1].1);

    assert_eq!(read_all(&nfs, "exports/data/sub").await, data[1..]);
    assert_eq!(
        read_all(&nfs, "exports/other").await,
        [("exports/other/o.csv".to_string(), 12)]
    );

    // A dataset that names one file asks for it before anything is listed.
    let nfs = store(&format!("nfs://{host}/exports/data/sub/large.csv"));
    let large = Path::from("exports/data/sub/large.csv");
    assert_eq!(nfs.head(&large).await.expect("the file").size, data[1].1);
    let tail = nfs
        .get_range(&large, data[1].1 - 7..data[1].1)
        .await
        .expect("a range");
    assert_eq!(tail.len(), 7);

    let missing = store(&format!("nfs://{host}/nowhere/"))
        .list(Some(&Path::from("nowhere")))
        .try_collect::<Vec<_>>()
        .await
        .expect_err("no such export")
        .to_string();
    assert!(
        missing.contains("did not allow Spice to mount '/nowhere' or any directory above it"),
        "{missing}"
    );
}

#[tokio::test]
async fn an_unreachable_server_is_named() {
    if std::env::var("SPICE_NFS_TEST_HOST").is_ok() {
        return;
    }
    let error = store("nfs://127.0.0.1/exports/data/")
        .list(Some(&Path::from("exports/data")))
        .try_collect::<Vec<_>>()
        .await
        .expect_err("no server")
        .to_string();
    assert!(
        error.contains("cannot connect to the server '127.0.0.1' on port 111"),
        "{error}"
    );
}
