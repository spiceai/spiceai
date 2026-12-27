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

//! The table a Hugging Face dataset is queried through.
//!
//! A branch moves when the dataset is updated, so a scan that listed files at one commit and
//! read them at another could combine two versions of the dataset. Each scan therefore
//! resolves the revision to a commit first and reads a listing table whose location names that
//! commit: every file it lists and reads comes from one snapshot.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use data_connector_api::listing::{FileSelection, ListingTableTemplate};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use object_store::ObjectStore;
use parking_lot::RwLock;

use crate::location::DatasetLocation;
use crate::store::{HuggingFaceStore, path_in_repo};

/// The files a location's glob selects, matched as `HfFileSystem` and `DuckDB` match it: `*`,
/// `?` and `[...]` stay within one folder or file name, and `**` spans any number of folders.
/// A glob that ends in `/` names folders, and selects every file below them.
///
/// A [`ListingTableUrl`]'s own glob matches neither way: its `*` spans folders, and it leaves
/// every path segment holding a `=` out of the path it matches.
#[derive(Debug, Clone)]
pub struct Glob {
    folder: String,
    pattern: glob::Pattern,
}

impl Glob {
    const OPTIONS: glob::MatchOptions = glob::MatchOptions {
        case_sensitive: true,
        require_literal_separator: true,
        require_literal_leading_dot: false,
    };

    /// The glob of `location`, `None` when it has none.
    ///
    /// # Errors
    ///
    /// Returns an error if the glob is not a valid pattern.
    pub fn of(location: &DatasetLocation) -> Result<Option<Self>, glob::PatternError> {
        location
            .glob()
            .map(|(folder, pattern)| {
                let below = if location.is_folder() { "/**" } else { "" };
                Ok(Self {
                    folder: folder.to_string(),
                    pattern: glob::Pattern::new(&format!("{pattern}{below}"))?,
                })
            })
            .transpose()
    }

    /// Whether the glob selects the file at `path`, a path inside the repository.
    #[must_use]
    pub fn matches(&self, path: &str) -> bool {
        let relative = if self.folder.is_empty() {
            Some(path)
        } else {
            path.strip_prefix(&self.folder)
                .and_then(|relative| relative.strip_prefix('/'))
        };
        relative.is_some_and(|relative| self.pattern.matches_with(relative, Self::OPTIONS))
    }
}

/// The listing location of `location` at `commit`, under the URL of the store that reads it.
/// A location with a glob lists the folder before the glob, whose files [`Glob`] selects.
///
/// # Errors
///
/// Returns an error if the location is not a valid listing URL.
pub fn listing_url(
    store_url: &url::Url,
    location: &DatasetLocation,
    commit: &str,
) -> DFResult<ListingTableUrl> {
    let repo = location.repo();
    let mut url = store_url.clone();
    let (folder, has_glob) = match location.glob() {
        Some((folder, _)) => (folder, true),
        None => (location.path(), false),
    };
    {
        let mut segments = url
            .path_segments_mut()
            .unwrap_or_else(|()| unreachable!("an hf:// URL with a host has path segments"));
        segments
            .pop_if_empty()
            .push(repo.owner())
            .push(&format!("{}@{commit}", repo.name()));
        if !folder.is_empty() {
            segments.extend(folder.split('/'));
        }
        // A folder or a glob lists the objects under the location; a file is read directly.
        if location.is_folder() || has_glob {
            segments.push("");
        }
    }
    ListingTableUrl::try_new(url, None)
}

/// Builds the table of the files `glob` selects, or of every file at `table_path`.
fn build(
    template: &ListingTableTemplate,
    table_path: ListingTableUrl,
    glob: Option<&Glob>,
) -> DFResult<Arc<dyn TableProvider>> {
    let Some(glob) = glob.cloned() else {
        return template.build(table_path);
    };
    let selection =
        FileSelection::new(move |file| path_in_repo(file).is_some_and(|path| glob.matches(path)));
    template.build_selected(table_path, &selection)
}

/// Checks, before the first scan of a commit, that the commit's files can be read with the
/// schema the dataset registered with.
pub type CommitCheck = Arc<dyn Fn(String) -> BoxFuture<'static, DFResult<()>> + Send + Sync>;

/// A table reading a Hugging Face dataset at the commit its revision names when each scan
/// starts.
pub struct HuggingFaceTable {
    location: DatasetLocation,
    store: Arc<HuggingFaceStore>,
    template: ListingTableTemplate,
    glob: Option<Glob>,
    schema: SchemaRef,
    /// The table at the commit the latest scan read.
    pinned: RwLock<Pinned>,
    commit_check: Option<CommitCheck>,
}

struct Pinned {
    commit: String,
    table: Arc<dyn TableProvider>,
}

impl fmt::Debug for HuggingFaceTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HuggingFaceTable")
            .field("location", &self.location)
            .field("commit", &self.pinned.read().commit)
            .finish_non_exhaustive()
    }
}

impl HuggingFaceTable {
    /// Builds the table, starting at `commit`.
    ///
    /// # Errors
    ///
    /// Returns an error if the listing table cannot be built at `commit`.
    pub fn try_new(
        location: DatasetLocation,
        store: Arc<HuggingFaceStore>,
        template: ListingTableTemplate,
        glob: Option<Glob>,
        commit: String,
        commit_check: Option<CommitCheck>,
    ) -> DFResult<Self> {
        let table = build(
            &template,
            listing_url(store.url(), &location, &commit)?,
            glob.as_ref(),
        )?;
        Ok(Self {
            location,
            store,
            template,
            glob,
            schema: table.schema(),
            pinned: RwLock::new(Pinned { commit, table }),
            commit_check,
        })
    }

    /// The table at the commit the dataset's revision names now.
    async fn current(&self, state: &dyn Session) -> DFResult<Arc<dyn TableProvider>> {
        // The scanning session may have its own object store registry (a refresh builds one
        // per run), so the store is registered with it before anything is listed or read.
        state.runtime_env().register_object_store(
            self.store.url(),
            Arc::clone(&self.store) as Arc<dyn ObjectStore>,
        );

        let commit = self
            .store
            .hub()
            .commit(self.location.repo(), self.location.revision())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        {
            let pinned = self.pinned.read();
            if pinned.commit == commit.sha {
                return Ok(Arc::clone(&pinned.table));
            }
        }

        if let Some(check) = &self.commit_check {
            check(commit.sha.clone()).await?;
        }
        let table = build(
            &self.template,
            listing_url(self.store.url(), &self.location, &commit.sha)?,
            self.glob.as_ref(),
        )?;
        tracing::debug!(
            "Hugging Face dataset '{}' at revision '{}' moved to commit {}",
            self.location.repo(),
            self.location.revision(),
            commit.sha
        );
        *self.pinned.write() = Pinned {
            commit: commit.sha,
            table: Arc::clone(&table),
        };
        Ok(table)
    }
}

#[async_trait]
impl TableProvider for HuggingFaceTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // Every commit's table is built from the same template, so whichever is pinned answers
    // for the one a scan will read.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        let table = Arc::clone(&self.pinned.read().table);
        table.supports_filters_pushdown(filters)
    }

    fn statistics(&self) -> Option<Statistics> {
        let table = Arc::clone(&self.pinned.read().table);
        table.statistics()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let table = self.current(state).await?;
        table.scan(state, projection, filters, limit).await
    }
}
