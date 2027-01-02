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

//! A catalog that authenticates with each request's user token (Databricks U2M) lists what
//! that token may see in the source: its schemas and tables differ by user. Such a catalog
//! keeps one view per user token, and a request sees only the view its own token loaded.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, Weak};
use std::time::Duration;

use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::execution::SessionState;
use runtime_request_context::RequestContext;

use crate::request::{DatabricksAuthExtension, UserTokenKey};

/// The most user views a catalog keeps. A request whose view was evicted loads it again.
const MAX_USER_VIEWS: u64 = 256;

/// How long a user view serves before a request with the same token loads it again, so
/// schemas and tables created or dropped in the source, and grants that changed, show up
/// without a restart. A Databricks user token lives about this long.
const USER_VIEW_TTL: Duration = Duration::from_hours(1);

/// A catalog whose schemas and tables are listed with each request's user token.
///
/// Each view is the catalog as one user token listed it, keyed by that token's fingerprint.
/// A request sees the view of its own token, and a request without a token for the
/// catalog's client ID, or outside any request, sees an empty catalog: one user's view is
/// never served to another.
pub struct UserScopedCatalogProvider {
    client_id: String,
    views: moka::sync::Cache<UserTokenKey, Arc<dyn CatalogProvider>>,
    /// One load per token at a time; loads for different tokens run concurrently.
    loads: parking_lot::Mutex<HashMap<UserTokenKey, Weak<tokio::sync::Mutex<()>>>>,
}

impl Debug for UserScopedCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserScopedCatalogProvider")
            .field("client_id", &self.client_id)
            .field("views", &self.views.entry_count())
            .finish_non_exhaustive()
    }
}

impl UserScopedCatalogProvider {
    #[must_use]
    pub fn new(client_id: String) -> Self {
        Self {
            client_id,
            views: moka::sync::Cache::builder()
                .max_capacity(MAX_USER_VIEWS)
                .time_to_live(USER_VIEW_TTL)
                .build(),
            loads: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// The key of the view `auth`'s user token for this catalog loads, or `None` when it
    /// carries no token for the catalog's client ID.
    #[must_use]
    pub fn user_of(&self, auth: &DatabricksAuthExtension) -> Option<UserTokenKey> {
        auth.user_token_key(&self.client_id)
    }

    #[must_use]
    pub fn has_view(&self, user: &UserTokenKey) -> bool {
        self.views.contains_key(user)
    }

    pub fn insert_view(&self, user: UserTokenKey, view: Arc<dyn CatalogProvider>) {
        self.views.insert(user, view);
    }

    /// The lock a load of `user`'s view holds, so one load per token runs at a time.
    #[must_use]
    pub fn load_lock(&self, user: &UserTokenKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut loads = self.loads.lock();
        if let Some(lock) = loads.get(user).and_then(Weak::upgrade) {
            return lock;
        }
        loads.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        loads.insert(*user, Arc::downgrade(&lock));
        lock
    }

    /// The catalog as `auth`'s user token lists it: its view, or an empty catalog when it
    /// has no view.
    #[must_use]
    pub fn view_for(&self, auth: Option<&DatabricksAuthExtension>) -> Arc<dyn CatalogProvider> {
        auth.and_then(|auth| self.user_of(auth))
            .and_then(|user| self.views.get(&user))
            .unwrap_or_else(|| Arc::new(NoUserView) as Arc<dyn CatalogProvider>)
    }

    /// The view of the request this runs in.
    fn current_view(&self) -> Arc<dyn CatalogProvider> {
        // SAFETY: `current_sync` reads the request's task-local context, and returns the
        // internal context outside a request. That context carries no user token, so this
        // then answers with an empty catalog rather than another user's view.
        let context = unsafe { RequestContext::current_sync() };
        self.view_for(context.extension::<DatabricksAuthExtension>().as_ref())
    }
}

impl CatalogProvider for UserScopedCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.current_view().schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.current_view().schema(name)
    }
}

/// The catalog a request sees when its user token loaded no view.
#[derive(Debug)]
struct NoUserView;

impl CatalogProvider for NoUserView {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn schema(&self, _name: &str) -> Option<Arc<dyn SchemaProvider>> {
        None
    }
}

/// A session's catalogs, with every [`UserScopedCatalogProvider`] resolved to the view of
/// one request's user tokens.
///
/// A plan reads catalogs after planning too: `information_schema` lists them when it runs,
/// and that can be on a task that does not carry the request's context. Resolving them
/// here, from the tokens the request was planned with, shows such a listing the same view
/// as the plan.
struct RequestCatalogList {
    inner: Arc<dyn CatalogProviderList>,
    auth: DatabricksAuthExtension,
}

impl Debug for RequestCatalogList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestCatalogList")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl CatalogProviderList for RequestCatalogList {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.inner.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.inner.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let catalog = self.inner.catalog(name)?;
        match catalog.downcast_ref::<UserScopedCatalogProvider>() {
            Some(user_scoped) => Some(user_scoped.view_for(Some(&self.auth))),
            None => Some(catalog),
        }
    }
}

/// `state`, with the catalogs that list per user token resolved to the views of
/// `request_context`'s tokens for as long as `state` plans and runs a query. A request
/// without user tokens keeps `state` as it is: such catalogs then show it an empty catalog.
#[must_use]
pub fn with_request_user_views(
    mut state: SessionState,
    request_context: &RequestContext,
) -> SessionState {
    let Some(auth) = request_context.extension::<DatabricksAuthExtension>() else {
        return state;
    };
    let inner = Arc::clone(state.catalog_list());
    state.register_catalog_list(Arc::new(RequestCatalogList { inner, auth }));
    state
}
