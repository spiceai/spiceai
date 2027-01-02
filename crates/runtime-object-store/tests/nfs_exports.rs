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
//! Ignored by default: it needs a live NFS version 3 server, named by `SPICE_NFS_TEST_HOST`,
//! that exports `/exports/data` and `/exports/other` with the files of [`small`], [`large`]
//! and [`OTHER`], and `/exports/links` with `target.csv`, a copy of [`OTHER`], and
//! `sub/link.csv`, a symbolic link to `../target.csv`.

#![cfg(feature = "nfs")]
#![expect(clippy::expect_used, reason = "test helpers")]

use std::fmt::Write;
use std::sync::Arc;

use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use runtime_object_store::registry::SpiceObjectStoreRegistry;
use tokio::runtime::Handle;
use url::Url;

/// `/exports/other/o.csv`
const OTHER: &str = "id,n\n1,10\n2,\n";

fn rows(last: u32, factor: u32) -> String {
    let mut csv = String::from("id,amount\n");
    for id in 1..=last {
        writeln!(csv, "{id},{}", id * factor).expect("a string takes every row");
    }
    csv
}

/// `/exports/data/small.csv`
fn small() -> String {
    rows(3, 10)
}

/// `/exports/data/sub/large.csv`, over 4 MB, so no server sends it in one answer.
fn large() -> String {
    rows(320_000, 2)
}

fn store(url: &str) -> Arc<dyn ObjectStore> {
    SpiceObjectStoreRegistry::new(Handle::current())
        .build_store(&Url::parse(url).expect("a URL"))
        .expect("a store")
}

/// Assert that `directory` holds exactly `expected`, by path and content.
async fn assert_holds(store: &dyn ObjectStore, directory: &str, expected: &[(&str, &str)]) {
    let mut files: Vec<_> = store
        .list(Some(&Path::from(directory)))
        .try_collect()
        .await
        .expect("the directory is listed");
    files.sort_by(|a, b| a.location.cmp(&b.location));
    let names: Vec<_> = files.iter().map(|file| file.location.as_ref()).collect();
    let expected_names: Vec<_> = expected.iter().map(|(name, _)| *name).collect();
    assert_eq!(names, expected_names);
    for (file, (name, content)) in files.iter().zip(expected) {
        assert_eq!(file.size, content.len() as u64, "{name}");
        let read = store.get(&file.location).await.expect("the file opens");
        let read = read.bytes().await.expect("the file is read");
        assert_eq!(read.len(), content.len(), "{name}");
        assert!(read == content.as_bytes(), "{name} has other content");
    }
}

async fn list_error(url: &str, directory: &str) -> String {
    store(url)
        .list(Some(&Path::from(directory)))
        .try_collect::<Vec<_>>()
        .await
        .expect_err("the directory cannot be listed")
        .to_string()
}

#[tokio::test]
#[ignore = "needs a live NFS server, named by SPICE_NFS_TEST_HOST"]
async fn one_store_reads_every_export_of_its_host() {
    let host = std::env::var("SPICE_NFS_TEST_HOST").expect("SPICE_NFS_TEST_HOST names a server");
    let (small, large) = (small(), large());
    let sub = [("exports/data/sub/large.csv", large.as_str())];

    let nfs = store(&format!("nfs://{host}/exports/data/"));
    let data = [("exports/data/small.csv", small.as_str()), sub[0]];
    assert_holds(&nfs, "exports/data", &data).await;
    assert_holds(&nfs, "exports/data/sub", &sub).await;
    assert_holds(&nfs, "exports/other", &[("exports/other/o.csv", OTHER)]).await;

    // A dataset that names one file asks for it before anything is listed.
    let nfs = store(&format!("nfs://{host}/exports/data/sub/large.csv"));
    let file = Path::from("exports/data/sub/large.csv");
    let size = large.len() as u64;
    assert_eq!(nfs.head(&file).await.expect("the file").size, size);
    let range = nfs.get_range(&file, 5..size - 5).await.expect("a range");
    assert!(range == large.as_bytes()[5..large.len() - 5]);

    // The link leaves its directory but not the export.
    let nfs = store(&format!("nfs://{host}/exports/links/sub/link.csv"));
    let link = Path::from("exports/links/sub/link.csv");
    let read = nfs.get(&link).await.expect("the link is followed");
    assert_eq!(read.bytes().await.expect("its target is read"), OTHER);

    let error = list_error(&format!("nfs://{host}/nowhere/"), "nowhere").await;
    assert!(
        error.contains("did not allow Spice to mount '/nowhere' or any directory above it"),
        "{error}"
    );
}

#[tokio::test]
#[ignore = "needs no NFS server on this host"]
async fn an_unreachable_server_is_named() {
    let error = list_error("nfs://127.0.0.1/exports/data/", "exports/data").await;
    assert!(
        error.contains("cannot connect to the server '127.0.0.1' on port 2049 or 111"),
        "{error}"
    );
}
