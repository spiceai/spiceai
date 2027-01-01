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

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

/// The real file store with a count of bytes requested from row-length sections.
#[derive(Debug)]
pub(super) struct ReadStore {
    inner: LocalFileSystem,
    sections: BTreeMap<Path, (Range<u64>, AtomicU64)>,
    length_bytes: AtomicU64,
}

impl ReadStore {
    pub(super) fn new(inner: LocalFileSystem, sections: BTreeMap<Path, Range<u64>>) -> Self {
        Self {
            inner,
            sections: sections
                .into_iter()
                .map(|(path, section)| (path, (section, AtomicU64::new(0))))
                .collect(),
            length_bytes: AtomicU64::new(0),
        }
    }

    pub(super) fn take_length_bytes(&self) -> u64 {
        self.length_bytes.swap(0, Ordering::Relaxed)
    }

    /// These fixtures fit inside the default header read. Each search with
    /// a fresh cache reads every tracked section once in that prefix. Check
    /// that independently of the payload reads the query issues afterwards.
    pub(super) fn take_payload_bytes(&self) -> u64 {
        let mut prefix = 0;
        for (path, (section, bytes)) in &self.sections {
            let read = bytes.swap(0, Ordering::Relaxed);
            assert_eq!(
                read,
                section.end - section.start,
                "prefix coverage of {path}"
            );
            prefix += read;
        }
        self.take_length_bytes()
            .checked_sub(prefix)
            .expect("prefix is part of the total")
    }

    fn account(&self, path: &Path, ranges: impl IntoIterator<Item = Range<u64>>) {
        if let Some((section, prefix_bytes)) = self.sections.get(path) {
            let bytes = ranges
                .into_iter()
                .map(|range| {
                    let overlap = section
                        .end
                        .min(range.end)
                        .saturating_sub(section.start.max(range.start));
                    if range.start == 0 {
                        prefix_bytes.fetch_add(overlap, Ordering::Relaxed);
                    }
                    overlap
                })
                .sum();
            self.length_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl fmt::Display for ReadStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for ReadStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(path, options).await?;
        if !head {
            self.account(path, [result.range.clone()]);
        }
        Ok(result)
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let result = self.inner.get_ranges(path, ranges).await?;
        self.account(path, ranges.iter().cloned());
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
