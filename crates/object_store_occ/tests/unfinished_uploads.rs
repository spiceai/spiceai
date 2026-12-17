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

//! The unfinished uploads of a local directory: what a writer that stopped
//! mid-upload leaves, which no listing shows, is listed and aborted, and an
//! abort never removes an object.
#![expect(
    clippy::expect_used,
    reason = "test helpers fail loudly on setup, listing, and upload errors"
)]

use std::path::Path as FsPath;

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_occ::LocalConditionalPut;
use object_store_occ::unfinished_uploads::{UnfinishedUpload, UnfinishedUploads};

fn key(directory: &FsPath, relative: &str) -> Path {
    Path::from_absolute_path(directory.join(relative)).expect("absolute key")
}

/// Starts an upload of `location`, sends one part, and leaves it as a process
/// killed mid-upload does: neither completed nor aborted, with no destructor
/// run (dropping the upload would remove its staging file).
async fn leave_unfinished(store: &LocalConditionalPut, location: &Path, part: &[u8]) {
    let mut upload = store.put_multipart(location).await.expect("begin upload");
    upload
        .put_part(PutPayload::from(part.to_vec()))
        .await
        .expect("send part");
    std::mem::forget(upload);
}

async fn listed(store: &LocalConditionalPut, prefix: &Path) -> Vec<String> {
    let mut keys: Vec<String> = store
        .list(Some(prefix))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .expect("list objects");
    keys.sort();
    keys
}

/// Every unfinished upload `uploads` lists under `prefix`, in listing order.
async fn all(
    uploads: &impl UnfinishedUploads,
    prefix: &Path,
) -> object_store::Result<Vec<UnfinishedUpload>> {
    uploads.list(prefix).try_collect().await
}

fn locations(uploads: &[UnfinishedUpload]) -> Vec<String> {
    let mut keys: Vec<String> = uploads
        .iter()
        .map(|upload| upload.location.to_string())
        .collect();
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_a_stopped_writer_left_is_listed_under_its_directory_and_its_abort_frees_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let table = key(&root, "t");

    let left = key(&root, "t/a.vortex");
    leave_unfinished(&store, &left, &[7_u8; 4096]).await;
    // Beside it: an upload that completed, an object put in one request, an
    // upload left under a sibling directory whose name extends the table's,
    // and one under another directory.
    let mut done = store
        .put_multipart(&key(&root, "t/b.vortex"))
        .await
        .expect("begin upload");
    done.put_part(PutPayload::from(vec![1_u8; 16]))
        .await
        .expect("send part");
    done.complete().await.expect("complete upload");
    store
        .put(&key(&root, "t/c.vortex"), PutPayload::from(vec![2_u8; 16]))
        .await
        .expect("put");
    leave_unfinished(&store, &key(&root, "tx/d.vortex"), &[3_u8; 16]).await;
    leave_unfinished(&store, &key(&root, "u/e.vortex"), &[4_u8; 16]).await;

    // The store's own listing does not show the unfinished upload.
    assert_eq!(
        listed(&store, &table).await,
        vec![
            key(&root, "t/b.vortex").to_string(),
            key(&root, "t/c.vortex").to_string()
        ]
    );
    let found = all(&uploads, &table)
        .await
        .expect("list unfinished uploads");
    assert_eq!(locations(&found), vec![left.to_string()]);
    assert_eq!(found[0].upload_id, "1");
    let staging = root.join("t/a.vortex#1");
    assert_eq!(
        std::fs::metadata(&staging).expect("staging file").len(),
        4096
    );
    let age = chrono::Utc::now().signed_duration_since(found[0].initiated);
    assert!(
        (0..60).contains(&age.num_seconds()),
        "initiated {} is the staging file's write time",
        found[0].initiated
    );

    uploads.abort(&found[0]).await.expect("abort");
    assert!(!staging.exists(), "the abort removes the staging file");
    assert_eq!(
        all(&uploads, &table).await.expect("list"),
        [] as [object_store_occ::UnfinishedUpload; 0]
    );
    // A second abort of the same upload has nothing left to do.
    uploads.abort(&found[0]).await.expect("abort again");
    // The other uploads and objects are untouched.
    assert_eq!(listed(&store, &table).await.len(), 2);
    assert_eq!(
        locations(&all(&uploads, &key(&root, "tx")).await.expect("list")),
        vec![key(&root, "tx/d.vortex").to_string()]
    );
    assert_eq!(
        locations(&all(&uploads, &key(&root, "u")).await.expect("list")),
        vec![key(&root, "u/e.vortex").to_string()]
    );
    // A directory that does not exist has no uploads.
    assert_eq!(
        all(&uploads, &key(&root, "missing")).await.expect("list"),
        [] as [object_store_occ::UnfinishedUpload; 0]
    );
}

/// An abort that loses the race to the upload's completion leaves the object
/// it completed in place, whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_the_upload_completed_leaves_its_object() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let location = key(&root, "t/a.vortex");

    let mut upload = store.put_multipart(&location).await.expect("begin upload");
    upload
        .put_part(PutPayload::from(vec![5_u8; 1024]))
        .await
        .expect("send part");
    let found = all(&uploads, &key(&root, "t")).await.expect("list");
    assert_eq!(locations(&found), vec![location.to_string()]);
    upload.complete().await.expect("complete upload");

    uploads.abort(&found[0]).await.expect("abort");
    let bytes = store
        .get(&location)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("read");
    assert_eq!(bytes.as_ref(), [5_u8; 1024].as_slice());
}

/// `<name>#0` is `<name>`'s conditional-write lock: it is never reported, and
/// an abort naming it is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_file_is_never_an_upload() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let location = key(&root, "t/head");
    std::fs::create_dir_all(root.join("t")).expect("mkdir");
    let lock = root.join("t/head#0");
    std::fs::write(&lock, b"").expect("lock file");

    assert_eq!(
        all(&uploads, &key(&root, "t")).await.expect("list"),
        [] as [object_store_occ::UnfinishedUpload; 0]
    );
    let refused = uploads
        .abort(&UnfinishedUpload {
            location,
            upload_id: "0".to_string(),
            initiated: chrono::Utc::now(),
        })
        .await;
    assert!(refused.is_err(), "an abort of `#0` is refused: {refused:?}");
    assert!(lock.exists(), "the lock file is kept");
}

/// A name with a percent sign, a space, or non-ASCII text is the same key in
/// the listing as the one the upload was begun at, and its abort frees exactly
/// its staging file: the lister maps names to keys as the store does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_the_store_encodes_list_and_abort_as_the_keys_they_were_written_at() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let left = key(&root, "t/d%41 é/a%20 ü.vortex");
    leave_unfinished(&store, &left, &[3_u8; 512]).await;

    let listed = all(&uploads, &key(&root, "t")).await.expect("list");
    assert_eq!(locations(&listed), vec![left.to_string()]);
    uploads.abort(&listed[0]).await.expect("abort");

    let directory = root.join("t/d%41 é");
    let mut names: Vec<String> = std::fs::read_dir(&directory)
        .expect("read directory")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    assert_eq!(names, Vec::<String>::new(), "the staging file is gone");
    assert_eq!(
        all(&uploads, &key(&root, "t")).await.expect("list"),
        [] as [UnfinishedUpload; 0]
    );
}

/// A staging number is reused once its file is gone. An abort of an upload
/// listed before that leaves the later upload's staging file alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_of_an_upload_listed_before_its_number_was_reused_spares_the_new_upload() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let location = key(&root, "t/a.vortex");
    leave_unfinished(&store, &location, &[1_u8; 256]).await;
    let stale = all(&uploads, &key(&root, "t")).await.expect("list");
    assert_eq!(locations(&stale), vec![location.to_string()]);

    // The listed upload ends, and a new upload of the key takes its number.
    let staging = root.join(format!("t/a.vortex#{}", stale[0].upload_id));
    std::fs::remove_file(&staging).expect("end the listed upload");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    leave_unfinished(&store, &location, &[2_u8; 256]).await;
    let fresh = all(&uploads, &key(&root, "t")).await.expect("list");
    assert_eq!(fresh.len(), 1);
    assert_eq!(
        fresh[0].upload_id, stale[0].upload_id,
        "the number is reused"
    );

    uploads.abort(&stale[0]).await.expect("abort");
    assert_eq!(
        std::fs::read(&staging).expect("the new upload's staging file"),
        vec![2_u8; 256]
    );
    uploads.abort(&fresh[0]).await.expect("abort");
    assert!(!staging.exists(), "the new upload, once listed, is aborted");
}

/// A store rooted at a directory lists every upload under its root (the empty
/// prefix), and under a directory whose name the store would refuse as a
/// file's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uploads_list_under_the_root_and_under_any_directory_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = LocalConditionalPut::new(dir.path()).expect("store");
    let uploads = store.unfinished_uploads();
    let top = Path::from("a.vortex");
    let nested = Path::parse("t#1/b.vortex").expect("key");
    leave_unfinished(&store, &top, &[1_u8; 64]).await;
    leave_unfinished(&store, &nested, &[2_u8; 64]).await;

    let everything = all(&uploads, &Path::default())
        .await
        .expect("list the root");
    assert_eq!(
        locations(&everything),
        vec!["a.vortex".to_string(), "t#1/b.vortex".to_string()]
    );
    let under = all(&uploads, &Path::parse("t#1").expect("prefix"))
        .await
        .expect("list t#1");
    assert_eq!(locations(&under), vec!["t#1/b.vortex".to_string()]);
}

/// A local listing reads one directory at a time, and the next only once the
/// uploads of the last are taken: an upload aborted in a directory the listing
/// has not read yet is never listed. Memory holds one directory's uploads, not
/// every upload under the prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_listing_reads_the_next_directory_only_once_the_last_ones_uploads_are_taken() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
    let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(&root).expect("store");
    let uploads = store.unfinished_uploads();
    let table = key(&root, "t");
    let planted: Vec<String> = (0..5)
        .map(|directory| key(&root, &format!("t/d{directory}/a.vortex")).to_string())
        .collect();
    for location in &planted {
        leave_unfinished(&store, &Path::from(location.as_str()), &[1_u8; 64]).await;
    }

    let mut listing = uploads.list(&table);
    let first = listing.try_next().await.expect("list").expect("an upload");
    assert!(planted.contains(&first.location.to_string()), "{first:?}");
    // Every upload is aborted, from a listing of its own, before the first
    // listing goes on.
    let everything = all(&uploads, &table).await.expect("list");
    assert_eq!(locations(&everything), planted);
    for upload in &everything {
        uploads.abort(upload).await.expect("abort");
    }
    let rest: Vec<UnfinishedUpload> = listing.try_collect().await.expect("list the rest");
    assert_eq!(
        rest,
        [] as [UnfinishedUpload; 0],
        "the directories the listing had not read yet are empty by now"
    );
}
