// Copyright 2024-2026 The Spice.ai OSS Authors
/*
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

//! Immutable, storage-only view of object-native dataset logs.
//!
//! [`DatasetStateReader`] answers the object-native catalog's metadata reads
//! from a [`DatasetState`] replayed out of object storage, loading the
//! immutable blobs that state references (schemas, statistics, indexes, inline
//! payloads) from the store and checking each against its recorded digest. It
//! holds no database and writes nothing. The object-native catalog applies
//! committed records to its state. Data and deletion-vector files must remain
//! available at the paths the state records.

use crate::{
    catalog::{CatalogError, CatalogResult},
    metadata::{
        ColdTierFile, DeleteFile, DeletionType, DictionaryColumn, IndexRunRecord, InlinedData,
        InlinedDataStats, InlinedDelete, PartitionMetadata, PartitionSpecField,
        RecordedFileStatistics, SnapshotFile, TableMetadata, TableStatistics, TableStorageStats,
        VortexConfig,
    },
};
use cayenne_metastore_actions::{
    DatasetState, ObjRef, TableState, proto,
    state::{Inlined, SharedMap},
};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::{collections::HashMap, sync::Arc};

/// The inline entries one state holds for a table: the payload digest of each,
/// by id. An append leaves the held ones as they are; a rewrite keeps an entry's
/// id and changes its digest.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct InlineEntryDigests(HashMap<String, Vec<u8>>);

impl InlineEntryDigests {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn contains(&self, inlined_id: &str) -> bool {
        self.0.contains_key(inlined_id)
    }

    /// Whether both states hold the entry with the same payload.
    pub(crate) fn both_hold(&self, other: &Self, inlined_id: &str) -> bool {
        self.0
            .get(inlined_id)
            .is_some_and(|digest| other.0.get(inlined_id) == Some(digest))
    }
}

/// Metadata reads over one replayed [`DatasetState`].
/// Data files remain in the locations recorded by the writer.
#[derive(Clone)]
pub(crate) struct DatasetStateReader {
    pub(crate) state: DatasetState,
    empty: TableState,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) prefix: Path,
    /// The URL of the folder the catalog's `datasets/` folder is in: a data path
    /// under it is recorded relative to it, so a copied location keeps working.
    pub(crate) anchor: Option<Arc<str>>,
    /// The key of the catalog's `datasets/` folder in `store`, for a reader of a
    /// catalog's log: whether a table's data is in a dataset folder there decides
    /// where its new blobs go ([`blob_dir`]). `None` for a reader of no catalog's
    /// log, which names no new blob.
    pub(crate) datasets: Option<Path>,
    /// The number of the log commit that carried the last record this state
    /// holds. A state at a later commit of the same log holds every record one
    /// at an earlier commit holds, so a file a record retired is in no listing
    /// read from a state at that record's commit or later. A writer's state
    /// with changes not committed yet keeps the number of the state it was
    /// built on. `0` for a state built from no commit.
    pub(crate) commit: u64,
    /// For each table, the commit at which its retired set last changed
    /// ([`Self::retired_changed_at`]).
    retired_changed: SharedMap<String, u64>,
}

/// Record `commit` in `changed` for each table of `after` whose retired set is
/// not the one it had in `before`. Sets are compared by identity, which a
/// record leaves alone unless it changes the set, so an equal set rebuilt
/// counts as changed: that only records a later commit.
pub(crate) fn note_retired_changes(
    changed: &mut SharedMap<String, u64>,
    before: &DatasetState,
    after: &DatasetState,
    commit: u64,
) {
    for (table_id, table) in &after.tables {
        // Identity, not equality: O(1). `before` is a clone taken before the
        // record applied, sharing its sets with `after`, so a record that
        // changes a set copies it and the identity differs. A false negative
        // (an equal set rebuilt, reading as changed) records a later commit,
        // which only delays a release; a false positive (a changed set reading
        // as the same) would release early, and cannot happen this way.
        let same = before
            .tables
            .get(table_id)
            .is_some_and(|earlier| earlier.retired.ptr_eq(&table.retired));
        if !same {
            changed.insert(table_id.clone(), commit);
        }
    }
}

/// `path` as the state records it: relative to `anchor` when it is a dataset
/// folder's data under it (`datasets/<folder>/…`), as given otherwise.
pub(crate) fn stored_path(anchor: Option<&str>, path: &str) -> (String, bool) {
    anchor
        .and_then(|anchor| path.strip_prefix(anchor))
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|rest| rest.starts_with("datasets/"))
        .map_or_else(
            || (path.to_string(), false),
            |rest| (rest.to_string(), true),
        )
}

/// A path the state records, as its readers use it: a relative one resolved
/// against `anchor`. Without an anchor a relative path is returned as recorded.
pub(crate) fn resolved_path(anchor: Option<&str>, path: &str, relative: bool) -> (String, bool) {
    match anchor {
        Some(anchor) if relative => (format!("{anchor}/{path}"), false),
        _ => (path.to_string(), relative),
    }
}

/// The key of table `table_id`'s directory, `<data path>/<table_id>`, for a data
/// path (as the state records it, relative to `anchor` when `relative`) that is
/// a URL: the key of that URL's path, where the table's named blobs are in the
/// log's store. `None` for a plain local path. A new blob is named there only
/// when the data path is in the location ([`blob_dir`]).
pub(crate) fn table_dir(
    anchor: Option<&str>,
    path: &str,
    relative: bool,
    table_id: &str,
) -> Option<Path> {
    let (path, relative) = resolved_path(anchor, path, relative);
    if relative || !crate::is_object_store_path(&path) {
        return None;
    }
    let data = crate::dataset_storage::object_key_of_url(&url::Url::parse(&path).ok()?).ok()?;
    Some(crate::object_child(&data, table_id))
}

/// The key of the directory a new blob of table `table_id` is stored under, in
/// the log's store: [`table_dir`] when the table's data path is a dataset
/// folder's data in the location whose dataset folders are under `datasets`
/// ([`ObjectNativeCatalog::holds_data_at`](crate::metastore::object_native::ObjectNativeCatalog::holds_data_at)). The blob
/// is then one of the table's files there, which a record retires and the
/// sweeps reclaim as they do its data files, and which goes with the folder
/// when the dataset is dropped. `None` for any other data path, even a URL: its
/// key may name a path in another bucket or directory, outside every dataset
/// folder and, in a local location's store, from the filesystem root. Such a
/// table's blobs go by digest under its log's `objects/blobs/`.
pub(crate) fn blob_dir(
    anchor: Option<&str>,
    datasets: &Path,
    path: &str,
    relative: bool,
    table_id: &str,
) -> Option<Path> {
    let (path, relative) = resolved_path(anchor, path, relative);
    if relative || !crate::is_object_store_path(&path) {
        return None;
    }
    let url = url::Url::parse(&path).ok()?;
    let data = crate::metastore::object_native::dataset_data_key(anchor, datasets, &url)?;
    Some(crate::object_child(&data, table_id))
}

/// An invalid operation caused by `error`, kept as the error's source, so a store
/// that could not be reached stays distinguishable from invalid state.
fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> CatalogError {
    CatalogError::InvalidOperationCausedBy {
        source: error.into(),
    }
}

impl DatasetStateReader {
    /// A reader over `state`, whose blobs are stored under `prefix` in `store`.
    pub(crate) fn from_state(
        state: DatasetState,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> Self {
        Self {
            state,
            empty: TableState::default(),
            store,
            prefix,
            anchor: None,
            datasets: None,
            commit: 0,
            retired_changed: SharedMap::new(),
        }
    }

    /// This reader as the state the log holds at commit `commit`.
    pub(crate) fn at_commit(mut self, commit: u64) -> Self {
        self.commit = commit;
        self
    }

    /// This reader with relative data paths resolved against `anchor`.
    pub(crate) fn with_anchor(mut self, anchor: Option<Arc<str>>) -> Self {
        self.anchor = anchor;
        self
    }

    /// This reader of a log of the catalog whose dataset folders are under
    /// `datasets` in the store.
    pub(crate) fn with_datasets(mut self, datasets: Path) -> Self {
        self.datasets = Some(datasets);
        self
    }

    /// A reader over `state` of the same log as this one. It keeps this
    /// reader's [`Self::commit`] (a state that `state` holds every record of),
    /// unless the caller sets the commit `state` is at ([`Self::at_commit`]).
    pub(crate) fn with_state(&self, state: DatasetState) -> Self {
        Self {
            state,
            empty: TableState::default(),
            store: Arc::clone(&self.store),
            prefix: self.prefix.clone(),
            anchor: self.anchor.clone(),
            datasets: self.datasets.clone(),
            commit: self.commit,
            retired_changed: self.retired_changed.clone(),
        }
    }

    /// This reader with `changed` as the commit at which each table's retired
    /// set last changed ([`note_retired_changes`]).
    pub(crate) fn with_retired_changes(mut self, changed: SharedMap<String, u64>) -> Self {
        self.retired_changed = changed;
        self
    }

    /// The commit at which table `table_id`'s retired set last changed, as far
    /// as the records this state was built from show, and [`Self::commit`]
    /// where they do not. A listing of a snapshot live in a state at that
    /// commit or later names no file the set holds, however many commits of
    /// other tables, or of other changes to this one, came since.
    pub(crate) fn retired_changed_at(&self, table_id: &str) -> u64 {
        self.retired_changed
            .get(table_id)
            .copied()
            .unwrap_or(self.commit)
    }

    /// Take `other`'s record of when each table's retired set last changed,
    /// for a state that holds the same records.
    pub(crate) fn copy_retired_changes(&mut self, other: &Self) {
        self.retired_changed = other.retired_changed.clone();
    }

    /// Record `commit` as when the retired set of each table that differs
    /// between `before` and this state changed ([`note_retired_changes`]).
    pub(crate) fn note_retired_changes(&mut self, before: &DatasetState, commit: u64) {
        note_retired_changes(&mut self.retired_changed, before, &self.state, commit);
    }

    fn table(&self, id: &str) -> CatalogResult<&TableState> {
        self.state
            .tables
            .get(id)
            .ok_or_else(|| CatalogError::TableNotFound {
                table_name: id.to_string(),
            })
    }

    fn rows(&self, id: &str) -> &TableState {
        self.state.tables.get(id).unwrap_or(&self.empty)
    }

    /// Whether `snapshot_id` is one a scan of table `table_id` reads in this
    /// state, its current snapshot or a protected one
    /// ([`TableState::live_snapshots`]), rather than one a commit replaced,
    /// whose manifest is kept, retired files and all, for the scans already
    /// reading it.
    pub(crate) fn is_live_snapshot(&self, table_id: &str, snapshot_id: &str) -> bool {
        let table = self.rows(table_id);
        table.current_snapshot_id == snapshot_id || table.groups.contains_key(snapshot_id)
    }

    /// The key of the directory a new blob of table `table_id` is stored under
    /// ([`blob_dir`]).
    pub(crate) fn blob_dir(&self, table_id: &str) -> Option<Path> {
        let table = self.state.tables.get(table_id)?;
        blob_dir(
            self.anchor.as_deref(),
            self.datasets.as_ref()?,
            &table.path,
            table.path_is_relative,
            table_id,
        )
    }

    /// The object key for a blob of this table state, if it needs a store read.
    pub(crate) fn blob_path(
        &self,
        table_id: &str,
        table: &TableState,
        reference: &ObjRef,
    ) -> CatalogResult<Option<Path>> {
        // Clearing cold statistics records the digest of the empty byte string.
        if reference.inline.is_some() || (reference.key().is_none() && reference.holds(&[])) {
            return Ok(None);
        }
        if let Some(key) = reference.key() {
            let dir = table_dir(
                self.anchor.as_deref(),
                &table.path,
                table.path_is_relative,
                table_id,
            )
            .ok_or_else(|| {
                invalid(format!(
                    "metastore blob {key} of table {table_id} has no table directory in the store"
                ))
            })?;
            return Ok(Some(crate::object_child(&dir, key)));
        }
        let digest =
            blake3::Hash::from_bytes(reference.digest.as_slice().try_into().map_err(invalid)?)
                .to_hex();
        Ok(Some(
            self.prefix
                .clone()
                .join("objects")
                .join("blobs")
                .join(digest.as_str()),
        ))
    }

    /// The bytes of table `table_id`'s blob `reference`: the ones it carries,
    /// under the table's directory when the reference is named, by its digest
    /// under the log's `objects/blobs/` otherwise.
    async fn blob(&self, table_id: &str, reference: &ObjRef) -> CatalogResult<Vec<u8>> {
        let Some(path) = self.blob_path(table_id, self.rows(table_id), reference)? else {
            let bytes = reference.inline.as_deref().unwrap_or_default();
            if !reference.holds(bytes) {
                return Err(invalid(format!(
                    "metastore blob carried in the record of table {table_id} failed integrity validation"
                )));
            }
            return Ok(bytes.to_vec());
        };
        let bytes = self
            .store
            .get(&path)
            .await
            .map_err(invalid)?
            .bytes()
            .await
            .map_err(invalid)?;
        if !reference.holds(&bytes) {
            return Err(invalid(format!(
                "metastore blob {path} failed integrity validation"
            )));
        }
        Ok(bytes.to_vec())
    }
}

impl DatasetStateReader {
    pub(crate) fn list_pending_write_back(
        &self,
        table_id: &str,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> Vec<(Vec<u8>, i64)> {
        let mut rows: Vec<_> = self
            .rows(table_id)
            .pending_write_back
            .iter()
            .map(|(pk, seq)| (pk.clone(), *seq))
            .filter(|(pk, seq)| after.is_none_or(|(s, k)| (seq, pk) > (s, k)))
            .collect();
        rows.sort_by(|(a, x), (b, y)| (x, a).cmp(&(y, b)));
        rows.truncate(limit);
        rows
    }
    pub(crate) fn pending_write_back_count(&self, table_id: &str) -> CatalogResult<i64> {
        count(self.rows(table_id).pending_write_back.len())
    }
    pub(crate) fn list_table_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.state.tables.values().map(|t| t.name.clone()).collect();
        names.sort();
        names
    }
    pub(crate) async fn get_table(&self, table_name: &str) -> CatalogResult<TableMetadata> {
        let (id, t) = self
            .state
            .tables
            .iter()
            .find(|(_, t)| t.name == table_name)
            .ok_or_else(|| CatalogError::TableNotFound {
                table_name: table_name.to_string(),
            })?;
        let schema = self
            .blob(
                id,
                t.schema
                    .as_ref()
                    .ok_or_else(|| invalid("the stored table has no schema"))?,
            )
            .await?;
        let (path, path_is_relative) =
            resolved_path(self.anchor.as_deref(), &t.path, t.path_is_relative);
        Ok(TableMetadata {
            table_id: id.clone(),
            table_name: t.name.clone(),
            path,
            path_is_relative,
            schema: arrow_tools::map_entries::conforming_schema(Arc::new(
                crate::cayenne_catalog::deserialize_schema_ipc_base64(
                    std::str::from_utf8(&schema).map_err(invalid)?,
                )?,
            )),
            primary_key: t
                .primary_key_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(invalid)?
                .unwrap_or_default(),
            on_conflict: t
                .on_conflict_json
                .as_deref()
                .map(datafusion_table_providers::util::on_conflict::OnConflict::try_from)
                .transpose()
                .map_err(invalid)?,
            current_snapshot_id: t.current_snapshot_id.clone(),
            partition_column: t.partition_column.clone(),
            vortex_config: VortexConfig {
                partition_spec: t.partition_spec.as_deref().map(|fields| {
                    fields
                        .iter()
                        .map(|field| PartitionSpecField {
                            name: field.name.clone(),
                            expression: field.expression.clone(),
                            column: field.column.clone(),
                        })
                        .collect()
                }),
                ..t.vortex_config_json
                    .as_deref()
                    .map(serde_json::from_str::<VortexConfig>)
                    .transpose()
                    .map_err(invalid)?
                    .unwrap_or_default()
            },
            current_sequence_number: t.seq,
        })
    }
    pub(crate) fn get_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        Ok(self.table(table_id)?.seq)
    }
    pub(crate) fn get_table_delete_files(&self, table_id: &str) -> Vec<DeleteFile> {
        self.rows(table_id)
            .delete_files
            .values()
            .map(|d| {
                let (path, path_is_relative) =
                    resolved_path(self.anchor.as_deref(), &d.path, d.relative);
                (d, path, path_is_relative)
            })
            .map(|(d, path, path_is_relative)| DeleteFile {
                delete_file_id: d.id.clone(),
                table_id: table_id.to_string(),
                source_data_file_path: d.source.clone(),
                path,
                path_is_relative,
                format: d.format.clone(),
                delete_count: d.count,
                file_size_bytes: d.size,
                deletion_type: DeletionType::default(),
                sequence_number: d.seq,
                reinsert_sequence: d.reinsert,
                inline: d
                    .inline
                    .as_ref()
                    .and_then(super::actions::inline_deletes_from),
            })
            .collect()
    }
    pub(crate) fn get_orphan_eligible_delete_files(
        &self,
        table_id: &str,
        max_sequence: i64,
        limit: usize,
    ) -> Vec<DeleteFile> {
        self.get_table_delete_files(table_id)
            .into_iter()
            .filter(|d| d.source_data_file_path.is_none() && d.sequence_number <= max_sequence)
            .take(limit)
            .collect()
    }
    pub(crate) fn get_insert_records(&self, table_id: &str) -> HashMap<Box<[u8]>, i64> {
        self.rows(table_id)
            .insert_records
            .iter()
            .map(|(k, v)| (k.clone().into_boxed_slice(), *v))
            .collect()
    }
    pub(crate) fn get_snapshot_sequence(&self, table_id: &str, snapshot_id: &str) -> Option<i64> {
        self.rows(table_id).groups.get(snapshot_id).copied()
    }
    pub(crate) fn get_all_snapshot_sequences(&self, table_id: &str) -> HashMap<String, i64> {
        self.rows(table_id).groups.clone().into_iter().collect()
    }
    pub(crate) fn get_partitions(&self, table_id: &str) -> Vec<PartitionMetadata> {
        self.rows(table_id)
            .partitions
            .iter()
            .map(|(id, p)| PartitionMetadata {
                partition_id: id.clone(),
                table_id: table_id.to_string(),
                partition_columns: p.columns.clone(),
                partition_values: p.values.clone(),
                path: p.path.clone(),
                path_is_relative: p.path_is_relative,
                record_count: p.record_count,
                file_size_bytes: p.size,
            })
            .collect()
    }
    /// The reference to the table's stored statistics or NDV sketches that
    /// holds exactly `bytes` as an object, so a record that sets them again
    /// uploads nothing. A reference that carries its bytes is not one: reusing
    /// it would carry bytes the writer chose to store as an object.
    pub(crate) fn stored_table_stats_blob(&self, table_id: &str, bytes: &[u8]) -> Option<ObjRef> {
        let stats = self.rows(table_id).stats.as_ref()?;
        std::iter::once(&stats.blob)
            .chain(stats.ndv.as_ref())
            .filter(|stored| stored.inline.is_none())
            .find(|stored| stored.holds(bytes))
            .cloned()
    }
    pub(crate) async fn get_table_statistics(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<TableStatistics>> {
        let Some(s) = &self.rows(table_id).stats else {
            return Ok(None);
        };
        Ok(Some(TableStatistics {
            table_id: table_id.to_string(),
            statistics_blob: self.blob(table_id, &s.blob).await?,
            num_rows: s.num_rows,
            num_rows_exact: s.exact,
            ndv_sketches: match &s.ndv {
                Some(r) => Some(self.blob(table_id, r).await?),
                None => None,
            },
            sketched_files: Vec::new(),
        }))
    }

    /// The live data files whose rows are in no published NDV sketch. A file
    /// of a snapshot not yet live (a compaction's output before its commit)
    /// is left out: its rows are another live file's.
    pub(crate) fn unsketched_files(&self, table_id: &str) -> Vec<String> {
        let t = self.rows(table_id);
        if t.unsketched.is_empty() {
            return Vec::new();
        }
        let live = t.live_snapshots();
        let live_keys: std::collections::BTreeSet<String> = t
            .files
            .keys()
            .filter(|(snapshot, _)| live.contains(snapshot.as_ref()))
            .map(|(_, path)| TableState::file_key(path))
            .collect();
        t.unsketched
            .iter()
            .filter(|key| live_keys.contains(*key))
            .cloned()
            .collect()
    }
    /// See [`crate::catalog::MetadataCatalog::row_count_misses_rows`].
    pub(crate) fn row_count_misses_rows(&self, table_id: &str) -> CatalogResult<bool> {
        let t = self.rows(table_id);
        let (claimed, exact) = t
            .stats
            .as_ref()
            .map_or((0, true), |stats| (stats.num_rows, stats.exact));
        // The entries still list the rows a deletion hides, and the count
        // leaves them out.
        if !exact || !t.delete_files.is_empty() || !t.inlined_deletes.is_empty() {
            return Ok(false);
        }
        let live = t.live_snapshots();
        let files = t
            .files
            .iter()
            .filter(|((snapshot, _), _)| live.contains(snapshot.as_ref()))
            .map(|(_, file)| file.rows)
            .chain(t.cold.values().map(|file| file.rows));
        let mut unknown = false;
        // A file recorded with 0 rows is one whose count is unknown.
        let files = files.inspect(|rows| unknown |= *rows <= 0);
        let held = sum(files.chain(t.inlined_data.values().map(|entry| entry.count)))?;
        Ok(held > claimed || (held < claimed && !unknown))
    }
    /// Every snapshot's files: the rows of live and staged snapshots, and
    /// each replaced snapshot the state keeps, resolved through its delta.
    pub(crate) fn get_all_snapshot_files(&self, table_id: &str) -> Vec<SnapshotFile> {
        let t = self.rows(table_id);
        let mut out: Vec<SnapshotFile> = t
            .files
            .iter()
            .map(|((snapshot, _), f)| snapshot_file(table_id, snapshot, f))
            .collect();
        for (snapshot, manifest) in t.replaced_manifests() {
            out.extend(
                manifest
                    .values()
                    .map(|f| snapshot_file(table_id, &snapshot, f)),
            );
        }
        out
    }
    /// The files of `snapshot`, resolved through its delta when a record
    /// replaced it; empty for a snapshot the state does not keep.
    pub(crate) fn get_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> Vec<SnapshotFile> {
        self.snapshot_files_if_kept(table_id, snapshot_id)
            .unwrap_or_default()
    }
    /// [`Self::get_snapshot_files`], `None` for a snapshot the state does not
    /// keep (never written, or forgotten).
    pub(crate) fn snapshot_files_if_kept(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> Option<Vec<SnapshotFile>> {
        self.rows(table_id)
            .snapshot_manifest(snapshot_id)
            .map(|manifest| {
                manifest
                    .values()
                    .map(|f| snapshot_file(table_id, snapshot_id, f))
                    .collect()
            })
    }
    pub(crate) async fn list_cold_tier_files(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<ColdTierFile>> {
        let mut files = Vec::new();
        for f in self.rows(table_id).cold.values() {
            files.push(ColdTierFile {
                table_id: table_id.to_string(),
                file_url: f.url.clone(),
                row_count: f.rows,
                file_size_bytes: f.size,
                min_sequence: f.min_seq,
                max_sequence: f.max_seq,
                statistics_blob: self
                    .blob(
                        table_id,
                        f.stats
                            .as_ref()
                            .ok_or_else(|| invalid("cold file has no statistics reference"))?,
                    )
                    .await?,
                pk_bloom: match &f.bloom {
                    Some(r) => Some(self.blob(table_id, r).await?),
                    None => None,
                },
                key_value_list: f.key_value_list.clone(),
            });
        }
        Ok(files)
    }
    pub(crate) async fn get_pk_index(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(String, Vec<u8>)>> {
        match &self.rows(table_id).pk_index {
            Some((s, r)) => Ok(Some((s.clone(), self.blob(table_id, r).await?))),
            None => Ok(None),
        }
    }
    pub(crate) fn list_index_runs(&self, table_id: &str) -> Vec<IndexRunRecord> {
        self.rows(table_id)
            .index_runs
            .iter()
            .map(|((key, name), (rows, size))| IndexRunRecord {
                table_id: table_id.to_string(),
                index_key: key.clone(),
                run_name: name.clone(),
                row_count: *rows,
                size_bytes: *size,
            })
            .collect()
    }
    pub(crate) fn get_inlined_data(&self, table_id: &str) -> Vec<InlinedData> {
        let mut rows: Vec<_> = self
            .rows(table_id)
            .inlined_data
            .iter()
            .map(|(id, r)| inlined_entry(table_id, id, r))
            .collect();
        rows.sort_by_key(|r| r.sequence_number);
        rows
    }
    pub(crate) fn inline_entry_digests(&self, table_id: &str) -> InlineEntryDigests {
        InlineEntryDigests(
            self.rows(table_id)
                .inlined_data
                .iter()
                .map(|(id, r)| (id.clone(), r.payload.digest.clone()))
                .collect(),
        )
    }
    /// The table's inline entries that `held` does not have with the same
    /// payload, in sequence order. Copies the payloads of those only.
    pub(crate) fn inlined_data_not_in(
        &self,
        table_id: &str,
        held: &InlineEntryDigests,
    ) -> Vec<InlinedData> {
        let mut rows: Vec<_> = self
            .rows(table_id)
            .inlined_data
            .iter()
            .filter(|(id, r)| held.0.get(*id) != Some(&r.payload.digest))
            .map(|(id, r)| inlined_entry(table_id, id, r))
            .collect();
        rows.sort_by_key(|r| r.sequence_number);
        rows
    }
    /// [`crate::catalog::MetadataCatalog::get_inlined_data_range`]: copies the
    /// payloads of the page's entries only.
    pub(crate) fn get_inlined_data_range(
        &self,
        table_id: &str,
        after_sequence: i64,
        through_sequence: i64,
        max_bytes: usize,
    ) -> Vec<InlinedData> {
        let mut page: Vec<_> = self
            .rows(table_id)
            .inlined_data
            .iter()
            .filter(|(_, r)| r.seq > after_sequence && r.seq <= through_sequence)
            .collect();
        page.sort_by_key(|(_, r)| r.seq);
        let end = crate::catalog::inlined_page_end(
            page.iter().map(|(_, r)| (r.seq, r.raw_payload.len())),
            max_bytes,
        );
        page.into_iter()
            .filter(|(_, r)| end.is_some_and(|end| r.seq <= end))
            .map(|(id, r)| inlined_entry(table_id, id, r))
            .collect()
    }
    pub(crate) fn get_inlined_data_for_partition(
        &self,
        table_id: &str,
        partition_key: &str,
    ) -> Vec<InlinedData> {
        self.get_inlined_data(table_id)
            .into_iter()
            .filter(|r| r.partition_key.as_deref() == Some(partition_key))
            .collect()
    }
    pub(crate) fn get_inlined_data_count(&self, table_id: &str) -> CatalogResult<i64> {
        sum(self.rows(table_id).inlined_data.values().map(|r| r.count))
    }
    pub(crate) fn get_inlined_data_stats(&self, table_id: &str) -> CatalogResult<InlinedDataStats> {
        let t = self.rows(table_id);
        Ok(InlinedDataStats {
            record_count: self.get_inlined_data_count(table_id)?,
            entry_count: count(t.inlined_data.len())?,
            ipc_bytes: sum(t
                .inlined_data
                .values()
                .map(|r| count(r.raw_payload.len()))
                .collect::<CatalogResult<Vec<_>>>()?)?,
            tombstone_entry_count: count(t.inlined_deletes.len())?,
            tombstone_ipc_bytes: sum(t
                .inlined_deletes
                .values()
                .map(|r| count(r.raw_payload.len()))
                .collect::<CatalogResult<Vec<_>>>()?)?,
            min_sequence: t.inlined_data.values().map(|r| r.seq).min(),
        })
    }
    pub(crate) fn get_inlined_deletes(&self, table_id: &str) -> Vec<InlinedDelete> {
        let mut rows: Vec<_> = self
            .rows(table_id)
            .inlined_deletes
            .iter()
            .map(|(id, r)| InlinedDelete {
                inlined_id: id.clone(),
                table_id: table_id.to_string(),
                delete_ipc: r.raw_payload.to_vec(),
                delete_count: r.count,
                sequence_number: r.seq,
                published: r.published,
                created_at: r.created_at.clone(),
            })
            .collect();
        rows.sort_by_key(|r| r.sequence_number);
        rows
    }
    pub(crate) fn get_published_inlined_deletes(&self, table_id: &str) -> Vec<InlinedDelete> {
        self.get_inlined_deletes(table_id)
            .into_iter()
            .filter(|r| r.published)
            .collect()
    }
    pub(crate) fn get_unpublished_inlined_delete_ids(&self, table_id: &str) -> Vec<String> {
        self.rows(table_id)
            .inlined_deletes
            .iter()
            .filter(|(_, r)| !r.published)
            .map(|(id, _)| id.clone())
            .collect()
    }
    pub(crate) fn table_storage_stats(&self, table_id: &str) -> CatalogResult<TableStorageStats> {
        let t = self.rows(table_id);
        let inline = self.get_inlined_data_stats(table_id)?;
        let mut s = TableStorageStats {
            cold_files: count(t.cold.len())?,
            cold_bytes: sum(t.cold.values().map(|f| f.size))?,
            cold_rows: sum(t.cold.values().map(|f| f.rows))?,
            delete_files: count(t.delete_files.len())?,
            delete_file_bytes: sum(t.delete_files.values().map(|f| f.size))?,
            delete_file_tombstones: sum(t.delete_files.values().map(|f| f.count))?,
            snapshot_sequences: count(t.groups.len())?,
            insert_records: count(t.insert_records.len())?,
            index_run_rows: count(t.index_runs.len())?,
            inlined_entries: inline.entry_count,
            inlined_rows: inline.record_count,
            inlined_bytes: inline.ipc_bytes,
            inlined_delete_entries: inline.tombstone_entry_count,
            inlined_delete_rows: sum(t.inlined_deletes.values().map(|r| r.count))?,
            ..TableStorageStats::default()
        };
        for ((snapshot, _), f) in &t.files {
            if snapshot.as_ref() == t.current_snapshot_id {
                s.current_files = add(s.current_files, 1)?;
                s.current_bytes = add(s.current_bytes, f.size)?;
                s.current_rows = add(s.current_rows, f.rows)?;
            } else if t.groups.contains_key(snapshot.as_ref()) {
                s.protected_files = add(s.protected_files, 1)?;
                s.protected_bytes = add(s.protected_bytes, f.size)?;
                s.protected_rows = add(s.protected_rows, f.rows)?;
            } else {
                s.unreachable_manifest_rows = add(s.unreachable_manifest_rows, 1)?;
            }
        }
        // What the state stores for replaced snapshots: each delta's own
        // entries, range exceptions and added paths.
        for delta in t.replaced.values() {
            let stored = delta.own.len() + delta.exceptions.len() + delta.added.len();
            s.unreachable_manifest_rows = add(s.unreachable_manifest_rows, count(stored)?)?;
        }
        s.reachable_manifest_rows = add(s.current_files, s.protected_files)?;
        Ok(s)
    }
    /// [`crate::catalog::MetadataCatalog::get_inlined_data_above_sequence`]:
    /// copies the payloads of the entries above `after_sequence` only.
    pub(crate) fn get_inlined_data_above_sequence(
        &self,
        table_id: &str,
        after_sequence: i64,
    ) -> Vec<InlinedData> {
        let mut rows: Vec<_> = self
            .rows(table_id)
            .inlined_data
            .iter()
            .filter(|(_, r)| r.seq > after_sequence)
            .collect();
        rows.sort_by_key(|(_, r)| r.seq);
        rows.into_iter()
            .map(|(id, r)| inlined_entry(table_id, id, r))
            .collect()
    }
}

fn count(value: usize) -> CatalogResult<i64> {
    i64::try_from(value).map_err(invalid)
}
fn add(a: i64, b: i64) -> CatalogResult<i64> {
    a.checked_add(b)
        .ok_or_else(|| invalid("table storage statistics overflowed"))
}
fn sum(values: impl IntoIterator<Item = i64>) -> CatalogResult<i64> {
    values.into_iter().try_fold(0, add)
}

/// One inline entry as the catalog trait returns it, with a copy of its payload.
fn inlined_entry(table_id: &str, id: &str, r: &Inlined) -> InlinedData {
    InlinedData {
        inlined_id: id.to_string(),
        table_id: table_id.to_string(),
        partition_key: r.partition_key.clone(),
        data_ipc: r.raw_payload.to_vec(),
        encoding: crate::inline_payload::Encoding::from_recorded(r.encoding),
        record_count: r.count,
        sequence_number: r.seq,
        created_at: r.created_at.clone(),
    }
}

/// One manifest row as the catalog trait returns it.
fn snapshot_file(table_id: &str, snapshot_id: &str, f: &proto::FileEntry) -> SnapshotFile {
    SnapshotFile {
        table_id: table_id.to_string(),
        snapshot_id: snapshot_id.to_string(),
        file_path: f.path.clone(),
        row_count: f.rows,
        file_size_bytes: f.size,
        min_sequence: f.min_seq,
        max_sequence: f.max_seq,
        digest: f.digest.clone(),
        e_tag: f.e_tag.clone(),
        recorded_statistics: f.stats.as_ref().map(|recorded| RecordedFileStatistics {
            rows: f.rows,
            blob: recorded.blob.clone(),
            schema: recorded.schema,
            key_value_list: recorded.key_value_list.clone(),
            dictionary_columns: recorded.dictionary_columns.as_ref().map(|columns| {
                columns
                    .columns
                    .iter()
                    .map(|column| DictionaryColumn {
                        name: column.name.clone(),
                        max_values: column.max_values,
                    })
                    .collect()
            }),
        }),
        partition_values: f.partition.as_ref().map(|p| p.values.clone()),
        layout: f.layout.as_ref().and_then(|layout| {
            let order = match layout.order() {
                proto::FileOrder::Unspecified => return None,
                proto::FileOrder::Sort => crate::metadata::FileOrder::Sort,
                proto::FileOrder::Hilbert => crate::metadata::FileOrder::Hilbert,
            };
            Some(crate::metadata::FileLayout {
                columns: layout.columns.clone(),
                order,
            })
        }),
        sketch_pending: false,
    }
}
