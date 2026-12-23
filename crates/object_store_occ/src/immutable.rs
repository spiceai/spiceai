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

use bytes::Bytes;
use object_store::{GetOptions, GetResult, ObjectStore, PutMode, PutOptions, path::Path};

/// Wrappers must forward the extensions on both put and get options. Remote
/// backends ignore them and retain ordinary conditional creation/readback.
#[derive(Clone)]
pub(crate) struct ImmutableCreate;

/// Reads used as commit evidence must establish local durability even when a
/// forwarding wrapper failed before a put reached the local backend at all.
#[derive(Clone)]
pub(crate) struct DurableRead {
    pub(crate) options: PutOptions,
}

/// Creates an immutable object, accepting an existing object only when its
/// contents match exactly. Returns no version for subsequent mutation.
///
/// The caller must own an exclusively immutable namespace: never mix these
/// objects with conditional updates, overwrites, renames, or mutable copies.
/// Reclamation must follow the caller's reader and stale-writer fencing rules.
/// Generic `PutMode::Create`, including mutable heads and leases, is unchanged.
///
/// The local backend uses a synced staged file and an atomic no-replace link.
/// Remote stores retain ordinary conditional creation and readback resolution.
///
/// # Errors
/// Returns `AlreadyExists` for different existing bytes, or a storage error.
/// A failed local sync is never converted to success by a plain readback.
pub async fn put_immutable(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Bytes,
) -> object_store::Result<()> {
    put_immutable_opts(store, path, bytes, PutOptions::default()).await
}

pub(crate) async fn put_immutable_opts(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Bytes,
    options: PutOptions,
) -> object_store::Result<()> {
    put_immutable_versioned(store, path, bytes, options)
        .await
        .map(|_| ())
}

/// [`put_immutable_opts`], returning the version (`e_tag`) the store's create
/// reported for these bytes, or `None`: when the store reported none, as the
/// local backend does for immutable objects, or when the create failed and an
/// object with these bytes was found. A version read after the create could
/// belong to bytes that replaced these, and a local one names the file, not
/// its bytes.
pub(crate) async fn put_immutable_versioned(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Bytes,
    mut options: PutOptions,
) -> object_store::Result<Option<String>> {
    options.mode = PutMode::Create;
    options.extensions.insert(ImmutableCreate);
    let readback = DurableRead {
        options: options.clone(),
    };
    let result = store.put_opts(path, bytes.clone().into(), options).await;
    match result {
        Ok(created) => Ok(created.e_tag),
        Err(error) => {
            let mut options = GetOptions::default();
            options.extensions.insert(readback);
            match store.get_opts(path, options).await {
                Ok(existing) => {
                    if existing.bytes().await? == bytes {
                        Ok(None)
                    } else {
                        Err(object_store::Error::AlreadyExists {
                            path: path.to_string(),
                            source: "immutable object already exists with different bytes".into(),
                        })
                    }
                }
                Err(object_store::Error::NotFound { .. }) => Err(error),
                Err(error) => Err(error),
            }
        }
    }
}

/// Read metadata that will be used as durable commit evidence. Wrappers must
/// forward `GetOptions::extensions`; remote stores ignore this local marker.
pub(crate) async fn get_durable_opts(
    store: &dyn ObjectStore,
    path: &Path,
    mut options: GetOptions,
) -> object_store::Result<GetResult> {
    options.extensions.insert(DurableRead {
        options: PutOptions::default(),
    });
    store.get_opts(path, options).await
}

pub(crate) async fn get_durable(
    store: &dyn ObjectStore,
    path: &Path,
) -> object_store::Result<GetResult> {
    get_durable_opts(store, path, GetOptions::default()).await
}
