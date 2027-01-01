/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Every object store shares one footer cache, keyed by the path inside a store. A query reads the
//! footers of its own store's files, however alike another store's files look.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rstest::rstest;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::session::VortexSession;
use vortex_datafusion::VortexFormat;

use super::footer_cache_reuse::write_file;

/// A store that reports one modification time for every object, and an `ETag` only when asked.
///
/// The FTP, SFTP, SMB and NFS stores report no `ETag`. [`InMemory`] counts its own writes, so two
/// stores give their first objects the same one.
#[derive(Debug)]
struct AlikeStore {
    inner: InMemory,
    keep_etags: bool,
}

fn alike(mut meta: ObjectMeta, keep_etags: bool) -> ObjectMeta {
    meta.last_modified = std::time::SystemTime::UNIX_EPOCH.into();
    meta.version = None;
    if !keep_etags {
        meta.e_tag = None;
    }
    meta
}

impl fmt::Display for AlikeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AlikeStore")
    }
}

#[async_trait]
impl ObjectStore for AlikeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut result = self.inner.get_opts(location, options).await?;
        result.meta = alike(result.meta, self.keep_etags);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let keep_etags = self.keep_etags;
        self.inner
            .list(prefix)
            .map(move |meta| meta.map(|meta| alike(meta, keep_etags)))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        result.objects = result
            .objects
            .into_iter()
            .map(|meta| alike(meta, self.keep_etags))
            .collect();
        Ok(result)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Clone, Copy, Debug)]
enum Writer {
    /// Another program, so nothing is cached until a query reads the file.
    Other,
    /// This session, which caches the footer of the file it writes.
    Insert,
}

/// Registers table `name` over a store of its own and writes 100 rows to it, in one file.
async fn create_table(
    ctx: &SessionContext,
    name: &str,
    first_id: i64,
    writer: Writer,
    keep_etags: bool,
) -> anyhow::Result<Arc<dyn ObjectStore>> {
    let store = Arc::new(AlikeStore {
        inner: InMemory::new(),
        keep_etags,
    }) as Arc<dyn ObjectStore>;
    let url = format!("mem://{name}");
    ctx.register_object_store(&Url::parse(&url)?, Arc::clone(&store));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let format = Arc::new(VortexFormat::new(VortexSession::default()));
    let config = ListingTableConfig::new(ListingTableUrl::parse(format!("{url}/data/"))?)
        .with_listing_options(ListingOptions::new(format).with_file_extension(".vortex"))
        .with_schema(schema);
    ctx.register_table(name, Arc::new(ListingTable::try_new(config)?))?;

    let ids = (first_id..first_id + 100).collect::<Vec<_>>();
    match writer {
        Writer::Other => {
            write_file(&store, "data/part.vortex", &ids, &ids).await;
        }
        Writer::Insert => {
            let last_id = first_id + 99;
            ctx.sql(&format!(
                "INSERT INTO {name} SELECT value AS id, value AS v FROM generate_series({first_id}, {last_id})"
            ))
            .await?
            .collect()
            .await?;
        }
    }
    Ok(store)
}

async fn only_file(store: &Arc<dyn ObjectStore>) -> anyhow::Result<ObjectMeta> {
    let files = store.list(None).try_collect::<Vec<_>>().await?;
    let [file] = files.as_slice() else {
        anyhow::bail!("expected one file: {files:?}");
    };
    Ok(file.clone())
}

/// The files match in path, size, modification time and `ETag`, and hold different rows.
#[rstest]
#[case::no_etags(Writer::Other, false)]
#[case::equal_etags(Writer::Other, true)]
#[case::cached_as_written(Writer::Insert, false)]
#[tokio::test]
async fn alike_files_in_two_stores_are_read_with_their_own_footers(
    #[case] writer: Writer,
    #[case] keep_etags: bool,
    #[values(["one", "two"], ["two", "one"])] order: [&str; 2],
) -> anyhow::Result<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let one = create_table(&ctx, "one", 1_000, writer, keep_etags).await?;
    let two = create_table(&ctx, "two", 5_000, writer, keep_etags).await?;
    let (file, other) = (only_file(&one).await?, only_file(&two).await?);
    if file.location != other.location {
        two.rename(&other.location, &file.location).await?;
    }
    assert_eq!(file, only_file(&two).await?, "the files must look alike");
    assert_eq!(file.e_tag.is_some(), keep_etags);

    for name in order.into_iter().chain(order) {
        let first_id = if name == "one" { 1_000 } else { 5_000 };
        let batches = ctx
            .sql(&format!(
                "SELECT count(*), min(id), max(id), sum(id) FROM {name}
                 WHERE id BETWEEN {first_id} AND {first_id} + 99"
            ))
            .await?
            .collect()
            .await?;
        let [batch] = batches.as_slice() else {
            anyhow::bail!("expected one batch: {batches:?}");
        };
        let expected = [100, first_id, first_id + 99, 100 * first_id + 4_950];
        let expected = RecordBatch::try_new(
            batch.schema(),
            expected
                .map(|value| Arc::new(Int64Array::from(vec![value])) as _)
                .to_vec(),
        )?;
        assert_eq!(batch, &expected, "table {name}");
    }
    Ok(())
}
