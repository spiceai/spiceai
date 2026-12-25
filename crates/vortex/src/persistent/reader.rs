// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::{self, Debug};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion_common::Result as DFResult;
use futures::{future::BoxFuture, stream::BoxStream};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use vortex::error::VortexResult;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::VortexReadAt;
use vortex::io::object_store::ObjectStoreReadAt;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;

/// Shared reader for a Vortex object.
pub type VortexReader = Arc<dyn VortexReadAt>;

/// Factory to create [`VortexReadAt`] instances to read the target file.
pub trait VortexReaderFactory: Debug + Send + Sync + 'static {
    /// Create a reader for a target object.
    fn create_reader(&self, object: &ObjectMeta, session: &VortexSession)
    -> DFResult<VortexReader>;
}

/// Default factory, creates [`ObjectStore`] backed readers for files,
/// works with multiple cloud providers.
#[derive(Debug)]
pub struct DefaultVortexReaderFactory {
    object_store: Arc<dyn ObjectStore>,
    expected_etags: bool,
}

impl DefaultVortexReaderFactory {
    pub fn new(object_store: Arc<dyn ObjectStore>, expected_etags: bool) -> Self {
        Self {
            object_store,
            expected_etags,
        }
    }
}

impl VortexReaderFactory for DefaultVortexReaderFactory {
    fn create_reader(
        &self,
        object: &ObjectMeta,
        session: &VortexSession,
    ) -> DFResult<VortexReader> {
        Ok(object_store_reader(
            Arc::clone(&self.object_store),
            object,
            session,
            self.expected_etags,
        ))
    }
}

/// Open a file of known size, requiring the writer's version when supplied.
/// Pass an `ETag` only when it came from the file's commit.
///
/// # Errors
///
/// Returns the read or decode error if the file cannot be opened.
pub async fn open_object_meta(
    session: &VortexSession,
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
) -> VortexResult<VortexFile> {
    let reader = object_store_reader(Arc::clone(store), object, session, true);
    session
        .open_options()
        .with_file_size(object.size)
        .open(reader)
        .await
}

pub(super) fn object_store_reader(
    mut store: Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    session: &VortexSession,
    expected_etags: bool,
) -> Arc<ObjectStoreReadAt> {
    if expected_etags && let Some(e_tag) = &object.e_tag {
        store = Arc::new(PinnedStore {
            inner: store,
            e_tag: e_tag.clone(),
        });
    }
    Arc::new(ObjectStoreReadAt::new(
        store,
        object.location.clone(),
        session.handle(),
    ))
}

// ObjectStoreReadAt builds its own GetOptions. Give each reader its own pin
// so concurrent readers can require different versions of the same file.
#[derive(Debug)]
struct PinnedStore {
    inner: Arc<dyn ObjectStore>,
    e_tag: String,
}

impl fmt::Display for PinnedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

#[async_trait]
impl ObjectStore for PinnedStore {
    // Return the store's boxed future directly to avoid another allocation per range.
    fn get_opts<'s, 'p, 'f>(
        &'s self,
        location: &'p Path,
        mut options: GetOptions,
    ) -> BoxFuture<'f, Result<GetResult>>
    where
        's: 'f,
        'p: 'f,
        Self: 'f,
    {
        options.if_match = Some(self.e_tag.clone());
        self.inner.as_ref().get_opts(location, options)
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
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

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
