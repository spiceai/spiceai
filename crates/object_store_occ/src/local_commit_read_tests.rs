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

//! A real headlog must not resolve a failed local directory sync from a plain read.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug)]
struct FaultingSync {
    inner: Arc<LocalConditionalPut>,
    failing: AtomicBool,
}

impl Display for FaultingSync {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "faulting local sync")
    }
}

impl FaultingSync {
    fn hook(&self) -> Option<PublicationHook> {
        self.failing.load(Ordering::SeqCst).then(|| {
            PublicationHook(Arc::new(|phase| {
                if phase == PublicationPhase::BeforeDirectorySync {
                    Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "injected persistent directory sync failure",
                    ))
                } else {
                    Ok(())
                }
            }))
        })
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for FaultingSync {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        mut options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some(hook) = self.hook() {
            options.extensions.insert(hook);
        }
        self.inner.put_opts(path, payload, options).await
    }
    async fn get_opts(
        &self,
        path: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if let Some(hook) = self.hook() {
            options.extensions.insert(hook);
        }
        self.inner.get_opts(path, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[tokio::test]
async fn headlog_cannot_accept_a_visible_head_while_its_sync_keeps_failing() {
    use crate::headlog::{HeadLog, HeadLogConfig, Outcome, Reader, Writer};
    let directory = tempfile::tempdir().expect("directory");
    let local = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("local"));
    let faulting = Arc::new(FaultingSync {
        inner: Arc::clone(&local),
        failing: AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&faulting) as Arc<dyn ObjectStore>;
    let config = HeadLogConfig {
        head_budget_bytes: 4096,
        batch_budget_bytes: 180,
        batch_max_records: 4,
        max_record_bytes: 100,
        max_listed_batches: 256,
        spill_above_bytes: 100,
        newest_payload_max_bytes: 0,
    };
    let prefix = Path::from("log");
    HeadLog::create(Arc::clone(&store), prefix.clone(), config)
        .await
        .expect("create log");
    let mut writer = Writer::take_over(Arc::clone(&store), prefix.clone(), config, 1)
        .await
        .expect("writer");
    let attempt = writer
        .prepare(Bytes::from_static(b"row-1"))
        .await
        .expect("persistable attempt");
    faulting.failing.store(true, Ordering::SeqCst);
    let error = writer
        .commit(&attempt)
        .await
        .expect_err("visible head is not sufficient evidence of durable acceptance");
    assert!(
        error
            .to_string()
            .contains("injected persistent directory sync failure")
    );
    faulting.failing.store(false, Ordering::SeqCst);
    assert_eq!(
        writer
            .resolve(&attempt)
            .await
            .expect("repair durability and resolve"),
        Outcome::Accepted { commit: 1 }
    );
    let (_, opened) = Reader::open(store, prefix).await.expect("reader");
    assert_eq!(opened.records.len(), 1);
    assert_eq!(opened.records[0].commit, 1);
    assert_eq!(opened.records[0].record.payload.as_ref(), b"row-1");
}
