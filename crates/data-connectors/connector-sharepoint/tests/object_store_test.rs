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

//! `sharepoint://` listings and reads, with names that hold characters a URL or an `object_store`
//! path treats specially.

use connector_sharepoint::sharepoint::object_store::{
    DriveKind, SharepointObjectStore, SharepointObjectStoreConfig,
};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use serde_json::json;

use crate::common::{FakeGraph, HANG_UP, item, run};

const NAMES: &[&str] = &[
    "R&D.csv",
    "it's.csv",
    "a#b.csv",
    "50% off.csv",
    "a%20b.csv",
    "[final].csv",
    "{x}.csv",
    "~draft.csv",
    "a+b c.csv",
    "é.csv",
];

#[test]
fn lists_and_reads_every_file_name() {
    run(async {
        for (kind, prefix) in [(None, "data"), (Some(DriveKind::Drives), "drive-1/data")] {
            let mut failed = Vec::new();
            for name in NAMES {
                let file = format!("/data/{name}");
                let nested = format!("/data/{name}.d/x.csv");
                let graph =
                    FakeGraph::with_files(&[(file.as_str(), "alpha"), (nested.as_str(), "beta")]);
                let client = graph.start().await;
                let store = SharepointObjectStore::new(
                    client,
                    kind,
                    SharepointObjectStoreConfig::default(),
                );

                let read = async {
                    let mut contents = Vec::new();
                    let listed: Vec<_> =
                        store.list(Some(&Path::from(prefix))).try_collect().await?;
                    for meta in listed {
                        contents.push(store.get(&meta.location).await?.bytes().await?);
                    }
                    contents.sort();
                    Ok::<_, object_store::Error>(contents)
                }
                .await;
                match read {
                    Ok(contents) if contents == ["alpha", "beta"] => {}
                    other => failed.push(format!("{name}: {other:?}")),
                }
            }
            assert!(failed.is_empty(), "{kind:?}:\n{}", failed.join("\n"));
        }
    });
}

#[test]
fn lists_below_a_folder_named_in_the_url() {
    run(async {
        for name in NAMES {
            let folder = name.trim_end_matches(".csv");
            let file = format!("/{folder}/x.csv");
            let sibling = format!("/{folder}-2/y.csv");
            let graph =
                FakeGraph::with_files(&[(file.as_str(), "alpha"), (sibling.as_str(), "beta")]);
            let client = graph.start().await;
            let store =
                SharepointObjectStore::new(client, None, SharepointObjectStoreConfig::default());

            // A `sharepoint://` URL is percent-decoded into its path in the same way.
            let prefix = Path::parse(folder).expect("the folder should be a valid path");
            let listed = store
                .list_with_delimiter(Some(&prefix))
                .await
                .unwrap_or_else(|e| panic!("{folder}: {e}"));
            let locations: Vec<_> = listed.objects.iter().map(|o| o.location.as_ref()).collect();
            assert_eq!(locations, [file.trim_start_matches('/')], "{folder}");
        }
    });
}

#[test]
fn lists_every_page() {
    run(async {
        let client = FakeGraph::default()
            .reply(
                "/me/drive/root:/data:/children",
                200,
                &json!({
                    "value": [item("/data/a.csv", Some("alpha"))],
                    "@odata.nextLink": "http://{host}/v1.0/me/drive/page-2",
                }),
            )
            .reply(
                "/me/drive/page-2",
                200,
                &json!({"value": [item("/data/b.csv", Some("beta"))]}),
            )
            .start()
            .await;
        let store =
            SharepointObjectStore::new(client, None, SharepointObjectStoreConfig::default());
        let listed = store
            .list_with_delimiter(Some(&Path::from("data")))
            .await
            .expect("the folder should list");
        let locations: Vec<_> = listed.objects.iter().map(|o| o.location.as_ref()).collect();
        assert_eq!(locations, ["data/a.csv", "data/b.csv"]);
    });
}

#[test]
fn a_dropped_connection_is_an_error() {
    run(async {
        let location = Path::from("a.csv");
        for target in ["/me/drive/root:/a.csv:", "/me/drive/root:/a.csv:/content"] {
            let client = FakeGraph::with_files(&[("/a.csv", "alpha")])
                .reply(target, HANG_UP, &json!(null))
                .start()
                .await;
            let store =
                SharepointObjectStore::new(client, None, SharepointObjectStoreConfig::default());
            let error = store
                .get(&location)
                .await
                .expect_err("a dropped connection should fail the read")
                .to_string();
            assert!(error.contains("the request to Microsoft Graph failed: connection closed before message completed"), "{target}: {error}");
        }
    });
}
