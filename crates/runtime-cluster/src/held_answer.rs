/*
Copyright 2027 The Spice.ai OSS Authors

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

//! An object store for tests that holds back the answer of one operation, so
//! operations begun after it end before it.

use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, memory::InMemory, path::Path,
};
use parking_lot::Mutex;
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    Read,
    Write,
}

#[derive(Debug, Default)]
pub(crate) struct HeldAnswer {
    inner: InMemory,
    hold: Mutex<Option<Operation>>,
    held: Notify,
    release: Notify,
}

impl HeldAnswer {
    /// Holds back the answer of the next `operation` until [`Self::release`].
    pub(crate) fn hold_next(&self, operation: Operation) {
        *self.hold.lock() = Some(operation);
    }

    /// Waits until the operation to hold back has been carried out.
    pub(crate) async fn held(&self) {
        self.held.notified().await;
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }

    async fn answer(&self, operation: Operation) {
        let hold = self.hold.lock().take_if(|hold| *hold == operation);
        if hold.is_some() {
            self.held.notify_one();
            self.release.notified().await;
        }
    }
}

impl std::fmt::Display for HeldAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HeldAnswer")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldAnswer {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await;
        self.answer(Operation::Write).await;
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let result = self.inner.get_opts(location, options).await;
        self.answer(Operation::Read).await;
        result
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
