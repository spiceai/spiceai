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

//! Metadata catalog operations for a domain.

use super::{
    super::actions,
    Domain,
    domain::{BlobHold, Blobs, inline_table_stats, table_stats_action},
    group_commit::Flush,
    invalid,
    publish::{rewrite_inline, snapshot_manifest_action},
    validate_uuid,
};
use crate::{
    catalog::{
        CatalogError, CatalogResult, ColdTombstoneKeep, MemTierDurableCommit, MetadataCatalog,
        SnapshotSequenceCommit,
    },
    metadata::{
        ColdTierFile, CreateTableOptions, DeleteFile, IndexRunRecord, InlinedData,
        InlinedDataStats, InlinedDelete, PartitionMetadata, SnapshotFile, SnapshotFileStatistics,
        TableMetadata, TableStatistics, TableStorageStats,
    },
};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use cayenne_metastore_actions::{Action, Kind, ObjRef, proto};
use std::collections::HashMap;
use std::sync::Arc;

#[async_trait]
impl MetadataCatalog for Domain {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn unfenced(&self) -> Option<Arc<dyn MetadataCatalog>> {
        None
    }

    async fn commit_pending(&self) -> CatalogResult<()> {
        self.group_flush(None, Flush::All).await
    }

    async fn commit_pending_for(&self, table_id: &str) -> CatalogResult<()> {
        self.group_flush(Some(table_id), Flush::Acknowledged).await
    }

    async fn commit_pending_for_joining(
        &self,
        table_id: &str,
        join_for: std::time::Duration,
    ) -> CatalogResult<()> {
        let begin_at = tokio::time::Instant::now() + join_for;
        self.group_flush(Some(table_id), Flush::Joining(begin_at))
            .await
    }

    async fn table_change_revision(&self, table_id: &str) -> Option<u64> {
        Some(self.inner.take().await.table_change_revision(table_id))
    }

    async fn commit_held(
        &self,
        table_id: &str,
        base: u64,
        actions: Vec<Action>,
    ) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        if inner.table_change_revision(table_id) != base {
            return Ok(false);
        }
        inner.commit_held(actions).await?;
        Ok(true)
    }

    async fn settle_changes(&self) -> CatalogResult<()> {
        // A change applies to the in-process state before it is written, and
        // every read returns that state, so a change whose caller went away is
        // already in what a read returns.
        Ok(())
    }

    fn commits_source_positions(&self) -> bool {
        true
    }

    async fn commit_publications(
        &self,
        publications: &[crate::catalog::CatalogPublication<'_>],
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        let batch = inner.publication_actions(publications)?;
        if batch.is_empty() {
            return Ok(());
        }
        inner.commit(batch).await
    }
    async fn list_pending_write_back(
        &self,
        table_id: &str,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> CatalogResult<Vec<(Vec<u8>, i64)>> {
        Ok(self
            .read()
            .await?
            .list_pending_write_back(table_id, limit, after))
    }
    async fn clear_pending_write_back(
        &self,
        table_id: &str,
        keys: &[(Vec<u8>, i64)],
    ) -> CatalogResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        self.inner
            .take()
            .await
            .commit(vec![Action::new(Kind::ClearDelivered(proto::AddKeys {
                table_id: table_id.to_string(),
                keys: keys
                    .iter()
                    .map(|(pk, seq)| proto::PkSeq {
                        pk: pk.clone(),
                        seq: *seq,
                    })
                    .collect(),
            }))])
            .await
    }
    async fn pending_write_back_count(&self, table_id: &str) -> CatalogResult<i64> {
        self.read().await?.pending_write_back_count(table_id)
    }
    fn data_write_gate(&self, _table_id: &str) -> crate::catalog::DataWriteGate {
        self.data_writes.clone()
    }
    async fn follow_commits(
        &self,
        _table_id: &str,
        served_revision: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        // Only a table that may not write asks: a replica's, or one opened
        // before this instance last became the writer.
        if let Some(follower) = &self.late_arrival_follower
            && self.is_registry()
        {
            return follower
                .advance(self, served_revision, super::late_arrival::clock_ms)
                .await;
        }
        self.inner.take().await.follow(served_revision).await
    }
    async fn init(&self) -> CatalogResult<()> {
        if self
            .late_arrival_follower
            .as_ref()
            .is_some_and(|follower| !follower.ready())
        {
            return Ok(());
        }
        self.read().await?;
        Ok(())
    }
    async fn shutdown(&self) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        inner.flush().await
    }
    async fn list_table_names(&self) -> CatalogResult<Vec<String>> {
        if self
            .late_arrival_follower
            .as_ref()
            .is_some_and(|follower| !follower.ready())
        {
            return Ok(Vec::new());
        }
        Ok(self.read().await?.list_table_names())
    }
    async fn get_table(&self, table_name: &str) -> CatalogResult<TableMetadata> {
        self.read().await?.get_table(table_name).await
    }
    async fn get_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        self.read().await?.get_sequence_number(table_id)
    }
    async fn get_table_delete_files(&self, table_id: &str) -> CatalogResult<Vec<DeleteFile>> {
        Ok(self.read().await?.get_table_delete_files(table_id))
    }
    async fn get_orphan_eligible_delete_files(
        &self,
        table_id: &str,
        max_sequence: i64,
        limit: usize,
    ) -> CatalogResult<Vec<DeleteFile>> {
        Ok(self
            .read()
            .await?
            .get_orphan_eligible_delete_files(table_id, max_sequence, limit))
    }
    async fn get_insert_records(&self, table_id: &str) -> CatalogResult<HashMap<Box<[u8]>, i64>> {
        Ok(self.read().await?.get_insert_records(table_id))
    }
    async fn get_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Option<i64>> {
        Ok(self
            .read()
            .await?
            .get_snapshot_sequence(table_id, snapshot_id))
    }
    async fn get_all_snapshot_sequences(
        &self,
        table_id: &str,
    ) -> CatalogResult<HashMap<String, i64>> {
        Ok(self.read().await?.get_all_snapshot_sequences(table_id))
    }
    async fn get_partitions(&self, table_id: &str) -> CatalogResult<Vec<PartitionMetadata>> {
        Ok(self.read().await?.get_partitions(table_id))
    }
    async fn get_table_statistics(&self, table_id: &str) -> CatalogResult<Option<TableStatistics>> {
        self.read().await?.get_table_statistics(table_id).await
    }
    async fn unsketched_files(&self, table_id: &str) -> CatalogResult<Vec<String>> {
        Ok(self.read().await?.unsketched_files(table_id))
    }
    async fn row_count_misses_rows(&self, table_id: &str) -> CatalogResult<bool> {
        self.read().await?.row_count_misses_rows(table_id)
    }
    async fn get_snapshot_file_statistics(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_path: &str,
    ) -> CatalogResult<Option<SnapshotFileStatistics>> {
        // A data file's statistics are recorded with its entry, and scans
        // read them there (`SnapshotFile::recorded_statistics`); none are
        // saved apart from it.
        let _ = (table_id, snapshot_id, file_path);
        Ok(None)
    }
    async fn get_all_snapshot_files(&self, table_id: &str) -> CatalogResult<Vec<SnapshotFile>> {
        Ok(self.read().await?.get_all_snapshot_files(table_id))
    }
    async fn get_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Vec<SnapshotFile>> {
        Ok(self.read().await?.get_snapshot_files(table_id, snapshot_id))
    }
    async fn list_cold_tier_files(&self, table_id: &str) -> CatalogResult<Vec<ColdTierFile>> {
        self.read().await?.list_cold_tier_files(table_id).await
    }
    async fn get_pk_index(&self, table_id: &str) -> CatalogResult<Option<(String, Vec<u8>)>> {
        self.read().await?.get_pk_index(table_id).await
    }
    async fn list_index_runs(&self, table_id: &str) -> CatalogResult<Vec<IndexRunRecord>> {
        Ok(self.read().await?.list_index_runs(table_id))
    }
    async fn get_inlined_data(&self, table_id: &str) -> CatalogResult<Vec<InlinedData>> {
        Ok(self.read().await?.get_inlined_data(table_id))
    }
    async fn get_inlined_data_for_partition(
        &self,
        table_id: &str,
        partition_key: &str,
    ) -> CatalogResult<Vec<InlinedData>> {
        Ok(self
            .read()
            .await?
            .get_inlined_data_for_partition(table_id, partition_key))
    }
    async fn get_inlined_data_count(&self, table_id: &str) -> CatalogResult<i64> {
        self.read().await?.get_inlined_data_count(table_id)
    }
    async fn get_inlined_data_stats(&self, table_id: &str) -> CatalogResult<InlinedDataStats> {
        self.read().await?.get_inlined_data_stats(table_id)
    }
    async fn get_inlined_deletes(&self, table_id: &str) -> CatalogResult<Vec<InlinedDelete>> {
        Ok(self.read().await?.get_inlined_deletes(table_id))
    }
    async fn get_published_inlined_deletes(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<InlinedDelete>> {
        Ok(self.read().await?.get_published_inlined_deletes(table_id))
    }
    async fn get_unpublished_inlined_delete_ids(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<String>> {
        Ok(self
            .read()
            .await?
            .get_unpublished_inlined_delete_ids(table_id))
    }
    async fn table_storage_stats(&self, table_id: &str) -> CatalogResult<TableStorageStats> {
        self.read().await?.table_storage_stats(table_id)
    }
    async fn create_table(&self, options: CreateTableOptions) -> CatalogResult<String> {
        self.create_identified(
            options,
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            false,
        )
        .await
    }
    async fn update_table_schema(&self, table_id: &str, schema: &SchemaRef) -> CatalogResult<()> {
        self.persist_schema(table_id, schema, false).await
    }
    async fn update_table_schema_dropping_statistics(
        &self,
        table_id: &str,
        schema: &SchemaRef,
    ) -> CatalogResult<()> {
        self.persist_schema(table_id, schema, true).await
    }
    async fn set_current_snapshot(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        inner.check_snapshot(table_id, replaced_snapshot_id).await?;
        if let Some(read) = read_files {
            inner
                .check_snapshot_files_read(table_id, replaced_snapshot_id, read)
                .await?;
        }
        let mut batch = vec![actions::set_current(
            table_id,
            new_snapshot_id,
            Some(replaced_snapshot_id),
        )];
        if let Some(manifest) = manifest {
            super::publish::add_manifest_actions(
                &mut batch,
                table_id,
                new_snapshot_id,
                manifest,
                false,
            )?;
        }
        inner.commit(batch).await
    }
    async fn increment_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        self.reserve_sequence_numbers(table_id, 1).await
    }
    async fn reserve_sequence_numbers(&self, table_id: &str, count: u32) -> CatalogResult<i64> {
        if count == 0 {
            return Err(invalid("reserve_sequence_numbers called with count=0"));
        }
        let mut inner = self.inner.take().await;
        let old = inner.reader.state.tables.get(table_id).ok_or_else(|| invalid(format!("Cannot reserve {count} sequence numbers for table_id '{table_id}': table row does not exist")))?.seq;
        let to = old
            .checked_add(i64::from(count))
            .ok_or_else(|| invalid("sequence number exhausted"))?;
        inner
            .commit(vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: table_id.to_string(),
                to,
            }))])
            .await?;
        Ok(old + 1)
    }
    async fn add_delete_file(&self, delete_file: DeleteFile) -> CatalogResult<String> {
        let mut inner = self.inner.take().await;
        let (id, batch) = inner.delete_batch(std::slice::from_ref(&delete_file))?;
        let id = id.ok_or_else(|| invalid("delete file has no identity"))?;
        inner.commit(batch).await?;
        Ok(id)
    }
    async fn add_delete_files(&self, delete_files: Vec<DeleteFile>) -> CatalogResult<()> {
        if delete_files.is_empty() {
            return Ok(());
        }
        let table_id = &delete_files[0].table_id;
        for file in &delete_files {
            if &file.table_id != table_id {
                return Err(invalid(format!(
                    "Delete-file table_id '{}' does not match atomic delete table_id '{table_id}'",
                    file.table_id
                )));
            }
        }
        let mut inner = self.inner.take().await;
        let (_, batch) = inner.delete_batch(&delete_files)?;
        inner.commit(batch).await
    }
    async fn commit_delete_files_with_inlined_rewrite(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        replaced_delete_file_ids: Vec<String>,
        removed_files: crate::catalog::RemovedDataFiles,
    ) -> CatalogResult<()> {
        if delete_files.iter().any(|f| f.table_id != table_id) {
            return Err(invalid(
                "delete file table does not match combined delete table",
            ));
        }
        let mut inner = self.inner.take().await;
        let (_, mut batch) =
            inner.delete_batch_after_removal(&delete_files, &replaced_delete_file_ids)?;
        if !removed_files.is_empty() {
            inner
                .check_snapshot(table_id, &removed_files.snapshot_id)
                .await?;
            let removal =
                remove_files_from_snapshot(inner.table(table_id)?, table_id, &removed_files)?;
            batch.splice(0..0, removal);
        }
        if !replaced_delete_file_ids.is_empty() {
            batch.insert(
                0,
                actions::remove_delete_files(
                    table_id,
                    proto::Select::Listed,
                    &replaced_delete_file_ids,
                    None,
                ),
            );
        }
        batch.extend(rewrite_inline(
            table_id,
            &updated_data,
            &deleted_inlined_ids,
            true,
        )?);
        inner.commit(batch).await
    }
    async fn remove_delete_files(
        &self,
        table_id: &str,
        delete_file_ids: &[String],
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_delete_files(
                table_id,
                proto::Select::Listed,
                delete_file_ids,
                None,
            )])
            .await
    }
    async fn replace_key_delete_files(
        &self,
        table_id: &str,
        replaced_ids: &[String],
        replacement: DeleteFile,
    ) -> CatalogResult<bool> {
        if replacement.table_id != table_id
            || replacement.source_data_file_path.is_some()
            || replacement.reinsert_sequence.is_some()
        {
            return Err(invalid(
                "a replacement deletion vector must be a pure key delete of the same table",
            ));
        }
        let mut inner = self.inner.take().await;
        // Read under the writer's lock, so no commit of this writer lands between
        // the check and this one; another writer's commit fences this one.
        let table = inner.table(table_id)?;
        let live = |id: &String| {
            table
                .delete_files
                .get(id)
                .is_some_and(|entry| entry.source.is_none() && entry.reinsert.is_none())
        };
        if replaced_ids.is_empty() || !replaced_ids.iter().all(live) {
            return Ok(false);
        }
        let (_, mut batch) =
            inner.delete_batch_after_removal(std::slice::from_ref(&replacement), replaced_ids)?;
        batch.insert(
            0,
            actions::remove_delete_files(table_id, proto::Select::Listed, replaced_ids, None),
        );
        inner.commit(batch).await?;
        Ok(true)
    }
    async fn clear_delete_files(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_delete_files(
                table_id,
                proto::Select::All,
                &[],
                None,
            )])
            .await
    }
    async fn add_insert_record(
        &self,
        table_id: &str,
        pk_bytes: Vec<u8>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        self.add_insert_records_batch(table_id, vec![pk_bytes], sequence_number)
            .await
    }
    async fn add_insert_records_batch(
        &self,
        table_id: &str,
        pk_bytes_list: Vec<Vec<u8>>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        if pk_bytes_list.is_empty() {
            return Ok(());
        }
        self.inner
            .take()
            .await
            .commit(vec![Action::new(Kind::AddInsertRecords(proto::AddKeys {
                table_id: table_id.to_string(),
                keys: pk_bytes_list
                    .into_iter()
                    .map(|pk| proto::PkSeq {
                        pk,
                        seq: sequence_number,
                    })
                    .collect(),
            }))])
            .await
    }
    async fn commit_on_conflict_deletions(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        self.commit_on_conflict_deletions_with_tombstone(
            delete_files,
            table_id,
            insert_pk_bytes_list,
            insert_sequence,
            snapshot_sequence,
            None,
            &[],
        )
        .await
        .map(|_| ())
    }
    async fn commit_on_conflict_deletions_with_tombstone(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
        inline_tombstone: Option<InlinedDelete>,
        pending_durable_flips: &[String],
    ) -> CatalogResult<Option<String>> {
        let generated_id = if inline_tombstone
            .as_ref()
            .is_some_and(|d| d.inlined_id.is_empty())
        {
            Some(uuid::Uuid::now_v7().to_string())
        } else {
            None
        };
        let mut inner = self.inner.take().await;
        let mut batch = inner.conflict_batch(
            delete_files,
            table_id,
            &insert_pk_bytes_list,
            Some(insert_sequence),
            snapshot_sequence,
        )?;
        let id = if let Some(delete) = inline_tombstone {
            if delete.table_id != table_id {
                return Err(invalid("tombstone table does not match commit table"));
            }
            let id = if delete.inlined_id.is_empty() {
                generated_id.unwrap_or_default()
            } else {
                delete.inlined_id.clone()
            };
            batch.push(actions::inlined_delete(&delete, &id, false));
            Some(id)
        } else {
            None
        };
        if !pending_durable_flips.is_empty() {
            batch.push(actions::set_published(
                table_id,
                proto::Select::Listed,
                pending_durable_flips,
                true,
            ));
        }
        if !batch.is_empty() {
            inner.commit(batch).await?;
        }
        Ok(id)
    }
    async fn clear_insert_records(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::clear_insert_records(table_id, None)])
            .await
    }
    async fn set_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
        sequence_number: i64,
        files: Option<&[SnapshotFile]>,
    ) -> CatalogResult<()> {
        let mut batch = vec![actions::set_group(table_id, snapshot_id, sequence_number)];
        if let Some(files) = files {
            batch.push(snapshot_manifest_action(
                table_id,
                snapshot_id,
                files,
                false,
            )?);
        }
        self.inner.take().await.commit(batch).await
    }
    async fn clear_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_groups(
                table_id,
                proto::Select::Listed,
                &[snapshot_id.to_string()],
                false,
            )])
            .await
    }
    async fn commit_compaction(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("new_snapshot_id", new_snapshot_id)?;
        let mut inner = self.inner.take().await;
        inner.check_snapshot(table_id, replaced_snapshot_id).await?;
        inner
            .commit(vec![
                actions::remove_delete_files(table_id, proto::Select::All, &[], None),
                actions::clear_insert_records(table_id, None),
                actions::remove_groups(table_id, proto::Select::All, &[], false),
                actions::set_current(table_id, new_snapshot_id, Some(replaced_snapshot_id)),
            ])
            .await
    }
    async fn commit_replace_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        inputs: &[String],
        applied_deletes: &[String],
        outputs: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("snapshot_id", snapshot_id)?;
        for id in applied_deletes {
            validate_uuid("delete file id", id)?;
        }
        if !outputs.full_text_runs.is_empty() && outputs.files.is_empty() {
            return Err(invalid("full-text run requires data files".to_owned()));
        }
        if let Some(file) = outputs.files.iter().find(|f| f.table_id != table_id) {
            return Err(invalid(format!(
                "output {} of a compaction of table '{table_id}' names table '{}'",
                file.file_path, file.table_id
            )));
        }
        let Some(Kind::AddFiles(added)) =
            actions::add_files(table_id, snapshot_id, outputs.files, false).kind
        else {
            return Err(invalid("an output manifest builds AddFiles".to_owned()));
        };
        let mut batch = vec![Action::new(Kind::ReplaceFiles(proto::ReplaceFiles {
            table_id: table_id.to_string(),
            snapshot_id: snapshot_id.to_string(),
            inputs: inputs.to_vec(),
            outputs: added.files,
            applied_deletes: applied_deletes.to_vec(),
        }))];
        for run in outputs.full_text_runs {
            batch.push(super::publish::full_text_run_action(table_id, run)?);
        }
        super::publish::add_lookup_run_actions(
            &mut batch,
            table_id,
            outputs.files,
            outputs.lookup_runs,
        )?;
        let mut inner = self.inner.take().await;
        inner.commit(batch).await
    }
    async fn commit_compaction_fenced(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        clear: crate::catalog::TombstoneClear<'_>,
        protected_snapshot_ids_to_clear: &[String],
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<crate::catalog::StatisticsCommit<'_>>,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("new_snapshot_id", new_snapshot_id)?;
        for id in protected_snapshot_ids_to_clear {
            validate_uuid("protected snapshot id", id)?;
        }
        if let crate::catalog::TombstoneClear::DeleteFiles { retire, relink } = clear {
            // Data files here are flat, so a rewrite keeps every file it carries at
            // its key and never relinks a delete file.
            if !relink.is_empty() {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: "the object-native catalog keeps data files flat; a compaction \
                              commit relinks no delete file"
                        .to_string(),
                });
            }
            for id in retire {
                validate_uuid("delete file id", id)?;
            }
        }
        if table_statistics.is_some_and(|commit| commit.record.table_id != table_id) {
            return Err(invalid(format!(
                "Compaction statistics must belong to table '{table_id}'"
            )));
        }
        // Stored before taking the log's state, so other commits do not wait
        // for the uploads.
        let statistics = match table_statistics {
            Some(commit) => Some(
                self.store_table_stats_blobs(commit.record, commit.staged)
                    .await?,
            ),
            None => None,
        };
        let mut inner = self.inner.take().await;
        inner.check_snapshot(table_id, replaced_snapshot_id).await?;
        if let Some(read) = read_files {
            inner
                .check_snapshot_files_read(table_id, replaced_snapshot_id, read)
                .await?;
        }
        let table = inner.table(table_id)?;
        let present = protected_snapshot_ids_to_clear
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .filter(|id| table.groups.contains_key(*id))
            .count();
        let missing = protected_snapshot_ids_to_clear.len() - present;
        if missing > 0 {
            return Err(CatalogError::ProtectedSnapshotsReplaced {
                table_id: table_id.to_string(),
                folded: protected_snapshot_ids_to_clear.len(),
                missing,
            });
        }
        let mut batch = match clear {
            crate::catalog::TombstoneClear::Through(cutoff) => vec![
                actions::remove_delete_files(table_id, proto::Select::All, &[], Some(cutoff)),
                actions::clear_insert_records(table_id, Some(cutoff)),
            ],
            crate::catalog::TombstoneClear::DeleteFiles { retire: [], .. } => Vec::new(),
            crate::catalog::TombstoneClear::DeleteFiles { retire, .. } => {
                vec![actions::remove_delete_files(
                    table_id,
                    proto::Select::Listed,
                    retire,
                    None,
                )]
            }
        };
        batch.extend([
            actions::remove_groups(
                table_id,
                proto::Select::Listed,
                protected_snapshot_ids_to_clear,
                true,
            ),
            actions::set_current(table_id, new_snapshot_id, Some(replaced_snapshot_id)),
        ]);
        if let Some(manifest) = manifest {
            super::publish::add_manifest_actions(
                &mut batch,
                table_id,
                new_snapshot_id,
                manifest,
                false,
            )?;
        }
        if let Some(staged) = &statistics {
            batch.push(staged.action(&inner).await?);
        }
        // `statistics` holds its uploads until the commit has named them.
        inner.commit(batch).await
    }
    async fn swap_protected_snapshots(
        &self,
        table_id: &str,
        old_snapshot_ids: &[String],
        new_snapshot_id: &str,
        new_sequence_number: i64,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<bool> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("new_snapshot_id", new_snapshot_id)?;
        for id in old_snapshot_ids {
            validate_uuid("old_snapshot_id", id)?;
        }
        let mut inner = self.inner.take().await;
        let table = inner.table(table_id)?;
        let unique: std::collections::BTreeSet<_> = old_snapshot_ids.iter().collect();
        if old_snapshot_ids.is_empty()
            || unique.len() != old_snapshot_ids.len()
            || old_snapshot_ids
                .iter()
                .any(|id| !table.groups.contains_key(id))
        {
            return Ok(false);
        }
        // The inputs' files leave the live set and are retired, and the inputs
        // are kept as deltas: a scan that captured them as live before the
        // in-memory swap still resolves their files. A delta's successor is
        // the current snapshot, which names few of a protected snapshot's
        // files, so each input keeps most of its entries in its delta until
        // the sweep forgets it, with the retired files' entries, once no scan
        // holds them.
        let mut batch = vec![
            actions::remove_groups(table_id, proto::Select::Listed, old_snapshot_ids, true),
            actions::set_group(table_id, new_snapshot_id, new_sequence_number),
        ];
        if let Some(manifest) = manifest {
            super::publish::add_manifest_actions(
                &mut batch,
                table_id,
                new_snapshot_id,
                manifest,
                false,
            )?;
        }
        inner.commit(batch).await?;
        Ok(true)
    }
    async fn commit_overwrite(
        &self,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<&TableStatistics>,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("new_snapshot_id", new_snapshot_id)?;
        if table_statistics.is_some_and(|stats| stats.table_id != table_id) {
            return Err(invalid(format!(
                "Overwrite statistics must belong to table '{table_id}'"
            )));
        }
        // Checked before the statistics go up, so a refused run leaves no
        // blob behind.
        let mut manifest_actions = Vec::new();
        if let Some(manifest) = manifest {
            super::publish::add_manifest_actions(
                &mut manifest_actions,
                table_id,
                new_snapshot_id,
                manifest,
                false,
            )?;
        }
        // Stored before taking the log's state, so the commit does not wait
        // for the uploads.
        let statistics = match table_statistics {
            Some(stats) => Some(self.store_table_stats_blobs(stats, None).await?),
            None => None,
        };
        let mut inner = self.inner.take().await;
        let statistics = match &statistics {
            Some(staged) => Some(staged.action(&inner).await?),
            None => None,
        };
        let mut batch = actions::overwrite_clear(table_id, new_snapshot_id);
        // After the flip, so the record checks the new snapshot's files against
        // the files it retires.
        batch.extend(manifest_actions);
        if let Some(data) = inlined {
            batch.push(actions::add_inlined(
                table_id,
                data,
                &data.inlined_id,
                data.sequence_number,
            ));
        }
        // The clear removes every vector the table has; the new ones get their ids
        // here, as the writer leaves them without one.
        let removed: Vec<String> = inner
            .table(table_id)?
            .delete_files
            .keys()
            .cloned()
            .collect();
        let (_, added) = inner.delete_batch_after_removal(delete_files, &removed)?;
        batch.extend(added);
        // After the clear, which removes the replaced rows' record.
        batch.extend(statistics);
        inner.commit(batch).await
    }
    async fn add_partition(&self, partition: PartitionMetadata) -> CatalogResult<String> {
        if partition.partition_columns.is_empty()
            || partition.partition_values.is_empty()
            || partition.partition_columns.len() != partition.partition_values.len()
        {
            return Err(CatalogError::InvalidPartitionMetadata {
                message: "partition columns and values must be nonempty and have equal lengths"
                    .to_string(),
            });
        }
        let generated_id = uuid::Uuid::now_v7().to_string();
        let mut inner = self.inner.take().await;
        if let Some((id, _)) = inner
            .table(&partition.table_id)?
            .partitions
            .iter()
            .find(|(_, p)| {
                p.columns == partition.partition_columns && p.values == partition.partition_values
            })
        {
            return Ok(id.clone());
        }
        let id = generated_id;
        inner
            .commit(vec![Action::new(Kind::AddPartition(proto::AddPartition {
                table_id: partition.table_id,
                partition_id: id.clone(),
                columns: partition.partition_columns,
                values: partition.partition_values,
                path: partition.path,
                path_is_relative: partition.path_is_relative,
                record_count: partition.record_count,
                size: partition.file_size_bytes,
            }))])
            .await?;
        Ok(id)
    }
    async fn stage_table_statistics(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<crate::catalog::StagedTableStatistics> {
        let staged = self.store_table_stats_blobs(stats, None).await?;
        let parts = StagedBlobs {
            table_id: stats.table_id.clone(),
            references: staged
                .blob
                .into_iter()
                .chain(staged.ndv)
                .filter(|blob| blob.inline.is_none())
                .collect(),
            _holds: staged.holds,
        };
        Ok(crate::catalog::StagedTableStatistics {
            parts: Some(Box::new(parts)),
        })
    }
    async fn upsert_table_statistics(&self, stats: &TableStatistics) -> CatalogResult<()> {
        let staged = self.store_table_stats_blobs(stats, None).await?;
        let mut inner = self.inner.take().await;
        let action = staged.action(&inner).await?;
        // `staged` holds its uploads until the commit has named them.
        inner.commit(vec![action]).await
    }
    async fn clear_table_statistics(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::clear_table_stats(table_id)])
            .await
    }
    async fn upsert_snapshot_file_statistics(
        &self,
        stats: &SnapshotFileStatistics,
    ) -> CatalogResult<()> {
        // Its writer records a data file's statistics in the commit that adds
        // the file, and a scan never writes them.
        Err(invalid(format!(
            "file statistics for '{}' are recorded with the file in the commit that adds it, not saved by a scan",
            stats.file_path
        )))
    }
    async fn clear_snapshot_file_statistics_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        // No statistics are saved apart from their files, so none to clear.
        let _ = (table_id, snapshot_id);
        Ok(())
    }
    async fn clear_snapshot_file_statistics(&self, table_id: &str) -> CatalogResult<()> {
        let _ = table_id;
        Ok(())
    }
    async fn upsert_snapshot_file(&self, file: &SnapshotFile) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::add_files(
                &file.table_id,
                &file.snapshot_id,
                std::slice::from_ref(file),
                true,
            )])
            .await
    }
    async fn replace_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        let manifest = snapshot_manifest_action(table_id, snapshot_id, files, false)?;
        self.inner
            .take()
            .await
            .commit(vec![
                actions::remove_files(table_id, proto::Select::Listed, &[snapshot_id.to_string()]),
                manifest,
            ])
            .await
    }
    async fn clear_snapshot_cached_metadata(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_files(
                table_id,
                proto::Select::Listed,
                &[snapshot_id.to_string()],
            )])
            .await
    }
    async fn clear_snapshot_files_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_files(
                table_id,
                proto::Select::AllExcept,
                &[snapshot_id.to_string()],
            )])
            .await
    }
    async fn remove_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_names: &[String],
    ) -> CatalogResult<()> {
        if file_names.is_empty() {
            return Ok(());
        }
        // A replaced snapshot's files come from its kept delta.
        let mut inner = self.inner.take().await;
        let kept: Vec<proto::FileEntry> = inner
            .table(table_id)?
            .snapshot_manifest(snapshot_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|(path, _)| !file_names.iter().any(|name| name.as_str() == path.as_ref()))
            .map(|(_, file)| (*file).clone())
            .collect();
        inner
            .commit(keep_only_snapshot_files(table_id, snapshot_id, kept))
            .await
    }
    async fn verify_existing_stored_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        let reader = self.read().await?;
        let table = reader.get_table(table_name).await?;
        crate::cayenne_catalog::verify_stored_data_files_in(
            &table,
            table.vortex_config.memory_mode,
            crate::metadata::SettingsChangeAction::KeepStored,
            verify_digests,
            async { Ok(reader.get_all_snapshot_sequences(&table.table_id)) },
            |snapshot_id| {
                std::future::ready(Ok(reader.get_snapshot_files(&table.table_id, &snapshot_id)))
            },
        )
        .await
    }
    async fn clear_snapshot_files(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_files(
                table_id,
                proto::Select::All,
                &[],
            )])
            .await
    }
    async fn commit_overwrite_to_cold(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        cold_files: &[ColdTierFile],
        keep: ColdTombstoneKeep<'_>,
        read: Option<crate::catalog::DatalakeMoveRead<'_>>,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        validate_uuid("new_snapshot_id", new_snapshot_id)?;
        let mut inner = self.inner.take().await;
        inner.check_snapshot(table_id, replaced_snapshot_id).await?;
        if let Some(read) = read {
            inner
                .check_snapshot_files_read(table_id, replaced_snapshot_id, read.files)
                .await?;
            inner.check_table_state_read(table_id, read).await?;
        }
        let cold_blobs = cold_blobs(&inner, table_id, cold_files).await?;
        // The vectors are listed from the state this writer holds, which the
        // commit is conditioned on, so none committed since can be missed.
        let mut batch = match keep {
            ColdTombstoneKeep::Nothing => actions::overwrite_clear(table_id, new_snapshot_id),
            // Keep the key-based deletion vectors above the cutoff, which may still
            // hide superseded rows of the carried-forward datalake files; every
            // position-based one names a warm file this clear retires.
            ColdTombstoneKeep::Above(cutoff) => {
                let removed: Vec<String> = inner
                    .table(table_id)?
                    .delete_files
                    .values()
                    .filter(|dv| dv.source.is_some() || dv.seq <= cutoff)
                    .map(|dv| dv.id.clone())
                    .collect();
                actions::overwrite_clear_retaining(table_id, new_snapshot_id, &removed, cutoff)
            }
            // The kept tombstones arrive rewritten in `delete_files`, so every
            // existing vector goes and the rewritten ones are registered after it.
            ColdTombstoneKeep::Rewritten {
                delete_files,
                insert_records_above,
            } => {
                if let Some(file) = delete_files.iter().find(|file| file.table_id != table_id) {
                    return Err(invalid(format!(
                        "Delete-file table_id '{}' does not match datalake promotion table_id '{table_id}'",
                        file.table_id
                    )));
                }
                let removed: Vec<String> = inner
                    .table(table_id)?
                    .delete_files
                    .keys()
                    .cloned()
                    .collect();
                let mut batch = actions::overwrite_clear_retaining(
                    table_id,
                    new_snapshot_id,
                    &removed,
                    insert_records_above,
                );
                let (_, added) = inner.delete_batch_after_removal(delete_files, &removed)?;
                batch.extend(added);
                batch
            }
        };
        batch.push(actions::add_cold(table_id, cold_files, cold_blobs));
        inner.commit(batch).await
    }
    async fn swap_cold_tier_files(
        &self,
        table_id: &str,
        removed_file_urls: &[String],
        added: &[ColdTierFile],
    ) -> CatalogResult<bool> {
        validate_uuid("table_id", table_id)?;
        let mut inner = self.inner.take().await;
        let table = inner.table(table_id)?;
        if removed_file_urls.is_empty()
            || removed_file_urls
                .iter()
                .any(|url| !table.cold.contains_key(url))
        {
            return Ok(false);
        }
        // The manifest is rewritten whole, from the state this writer holds,
        // which the commit is conditioned on: the files the swap keeps, then the
        // files it adds.
        let kept: Vec<proto::ColdEntry> = table
            .cold
            .values()
            .filter(|entry| !removed_file_urls.contains(&entry.url))
            .cloned()
            .collect();
        let added_blobs = cold_blobs(&inner, table_id, added).await?;
        inner
            .commit(vec![
                Action::new(Kind::ClearColdFiles(actions::table(table_id))),
                Action::new(Kind::AddColdFiles(proto::AddColdFiles {
                    table_id: table_id.to_string(),
                    files: kept,
                })),
                actions::add_cold(table_id, added, added_blobs),
            ])
            .await?;
        Ok(true)
    }
    async fn clear_key_tombstones_at_or_below(
        &self,
        table_id: &str,
        cutoff: i64,
    ) -> CatalogResult<()> {
        validate_uuid("table_id", table_id)?;
        let mut inner = self.inner.take().await;
        // Listed from the state this writer holds, which the commit is
        // conditioned on; position-based vectors are kept.
        let removed: Vec<String> = inner
            .table(table_id)?
            .delete_files
            .values()
            .filter(|dv| dv.source.is_none() && dv.seq <= cutoff)
            .map(|dv| dv.id.clone())
            .collect();
        inner
            .commit(vec![
                actions::remove_delete_files(table_id, proto::Select::Listed, &removed, None),
                actions::clear_insert_records(table_id, Some(cutoff)),
            ])
            .await
    }
    async fn upsert_pk_index(
        &self,
        table_id: &str,
        snapshot_id: &str,
        index_blob: &[u8],
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        let index = inner.blob(table_id, index_blob).await?;
        inner
            .commit(vec![Action::new(Kind::SetPkIndex(proto::SetPkIndex {
                table_id: table_id.to_string(),
                snapshot_id: snapshot_id.to_string(),
                index: Some(index),
            }))])
            .await
    }
    async fn clear_pk_index(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![Action::new(Kind::ClearPkIndex(actions::table(
                table_id,
            )))])
            .await
    }
    async fn register_index_run(&self, run: &IndexRunRecord) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![Action::new(Kind::AddIndexRun(proto::IndexRun {
                table_id: run.table_id.clone(),
                index_key: run.index_key.clone(),
                run_name: run.run_name.clone(),
                rows: run.row_count,
                size: run.size_bytes,
                covers: Vec::new(),
            }))])
            .await
    }
    async fn remove_index_run(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![Action::new(Kind::RemoveIndexRun(proto::IndexRun {
                table_id: table_id.to_string(),
                index_key: index_key.to_string(),
                run_name: run_name.to_string(),
                rows: 0,
                size: 0,
                covers: Vec::new(),
            }))])
            .await
    }
    async fn add_inlined_data(&self, data: InlinedData) -> CatalogResult<String> {
        let id = if data.inlined_id.is_empty() {
            uuid::Uuid::now_v7().to_string()
        } else {
            data.inlined_id.clone()
        };
        self.inner
            .take()
            .await
            .commit(vec![actions::add_inlined(
                &data.table_id,
                &data,
                &id,
                data.sequence_number,
            )])
            .await?;
        Ok(id)
    }
    async fn get_inlined_data_above_sequence(
        &self,
        table_id: &str,
        after_sequence: i64,
    ) -> CatalogResult<Vec<InlinedData>> {
        Ok(self
            .read()
            .await?
            .get_inlined_data_above_sequence(table_id, after_sequence))
    }
    async fn get_inlined_data_range(
        &self,
        table_id: &str,
        after_sequence: i64,
        through_sequence: i64,
        max_bytes: usize,
    ) -> CatalogResult<Vec<InlinedData>> {
        Ok(self.read().await?.get_inlined_data_range(
            table_id,
            after_sequence,
            through_sequence,
            max_bytes,
        ))
    }
    async fn clear_inlined_data(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_inlined(
                table_id,
                proto::Select::All,
                &[],
            )])
            .await
    }
    async fn clear_inlined_data_and_deletes(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![
                actions::remove_inlined(table_id, proto::Select::All, &[]),
                actions::remove_inlined_deletes(table_id, proto::Select::All, &[]),
            ])
            .await
    }
    async fn commit_on_conflict_deletions_and_clear_inlined(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        let mut batch = inner.conflict_batch(
            delete_files,
            table_id,
            &insert_pk_bytes_list,
            Some(insert_sequence),
            snapshot_sequence,
        )?;
        batch.push(actions::remove_inlined(table_id, proto::Select::All, &[]));
        batch.push(actions::remove_inlined_deletes(
            table_id,
            proto::Select::All,
            &[],
        ));
        inner.commit(batch).await
    }
    /// One record holding the seal's or checkpoint's inline rows, delete files,
    /// snapshot sequence and inline clear, in the order the SQLite metastore
    /// applies them in one transaction.
    async fn commit_mem_tier_durable(&self, commit: MemTierDurableCommit) -> CatalogResult<()> {
        commit.ensure_names_only_the_required_snapshot()?;
        let MemTierDurableCommit {
            table_id,
            mut pure_delete_files,
            mut reinsert_delete_files,
            insert_pk_bytes,
            sequence_number,
            snapshot_sequence,
            inline_data,
            clear_inlined,
            removed_inlined_ids,
            removed_inlined_delete_ids,
            insert_records,
            table_statistics,
            // File statistics are recorded with each file's entry, so none are
            // saved apart from them to keep or drop.
            keep_file_statistics_of: _,
            manifest_files,
            full_text_runs,
            lookup_runs,
            requires_current_snapshot,
        } = commit;
        if !insert_pk_bytes.is_empty()
            && !reinsert_delete_files
                .iter()
                .any(|f| f.deletion_type == crate::metadata::DeletionType::KeyBased)
        {
            return Err(invalid("reinsert keys require a key-based delete file"));
        }
        // Pure deletes stay delete-only; only the reinsert group is stamped.
        let reinsert_sequence = (!insert_pk_bytes.is_empty()).then_some(sequence_number);
        for file in &mut pure_delete_files {
            file.reinsert_sequence = None;
        }
        for file in &mut reinsert_delete_files {
            if reinsert_sequence.is_some_and(|sequence| sequence <= file.sequence_number) {
                return Err(invalid("insert sequence must exceed delete sequence"));
            }
            file.reinsert_sequence = (file.deletion_type
                == crate::metadata::DeletionType::KeyBased)
                .then_some(reinsert_sequence)
                .flatten();
        }
        pure_delete_files.append(&mut reinsert_delete_files);
        if pure_delete_files.iter().any(|f| f.table_id != table_id)
            || inline_data.iter().any(|d| d.table_id != table_id)
            || table_statistics
                .as_ref()
                .is_some_and(|stats| stats.table_id != table_id)
            || manifest_files.iter().any(|f| f.table_id != table_id)
        {
            return Err(invalid(format!(
                "Mem-tier commit rows must belong to table '{table_id}'"
            )));
        }
        if !full_text_runs.is_empty() && manifest_files.is_empty() {
            return Err(invalid("full-text run requires data files".to_owned()));
        }
        let run_actions = full_text_runs
            .iter()
            .map(|run| super::publish::full_text_run_action(&table_id, run))
            .collect::<CatalogResult<Vec<_>>>()?;
        let mut inner = self.inner.take().await;
        if let Some(snapshot_id) = &requires_current_snapshot {
            inner.check_snapshot(&table_id, snapshot_id).await?;
        }
        let mut batch: Vec<Action> = inline_data
            .iter()
            .map(|data| {
                let id = if data.inlined_id.is_empty() {
                    uuid::Uuid::now_v7().to_string()
                } else {
                    data.inlined_id.clone()
                };
                actions::add_inlined(&table_id, data, &id, sequence_number)
            })
            .collect();
        let (_, deletes) = inner.delete_batch(&pure_delete_files)?;
        batch.extend(deletes);
        batch.extend(run_actions);
        super::publish::add_lookup_run_actions(
            &mut batch,
            &table_id,
            &manifest_files,
            &lookup_runs,
        )?;
        let mut by_snapshot: Vec<(&str, Vec<SnapshotFile>)> = Vec::new();
        for file in &manifest_files {
            match by_snapshot
                .iter_mut()
                .find(|(snapshot, _)| *snapshot == file.snapshot_id)
            {
                Some((_, rows)) => rows.push(file.clone()),
                None => by_snapshot.push((&file.snapshot_id, vec![file.clone()])),
            }
        }
        for (snapshot, rows) in &by_snapshot {
            batch.push(actions::add_files(&table_id, snapshot, rows, true));
        }
        if let Some(snapshot) = snapshot_sequence {
            batch.push(actions::set_group(
                &table_id,
                &snapshot.snapshot_id,
                snapshot.sequence_number,
            ));
        }
        if clear_inlined {
            batch.push(actions::remove_inlined(&table_id, proto::Select::All, &[]));
            batch.push(actions::remove_inlined_deletes(
                &table_id,
                proto::Select::All,
                &[],
            ));
        }
        if !removed_inlined_ids.is_empty() {
            batch.push(actions::remove_inlined(
                &table_id,
                proto::Select::Listed,
                &removed_inlined_ids,
            ));
        }
        if !removed_inlined_delete_ids.is_empty() {
            batch.push(actions::remove_inlined_deletes(
                &table_id,
                proto::Select::Listed,
                &removed_inlined_delete_ids,
            ));
        }
        if !insert_records.is_empty() {
            batch.push(Action::new(Kind::AddInsertRecords(proto::AddKeys {
                table_id: table_id.clone(),
                keys: insert_records
                    .into_iter()
                    .map(|pk| proto::PkSeq {
                        pk,
                        seq: sequence_number,
                    })
                    .collect(),
            })));
        }
        if let Some(stats) = &table_statistics {
            batch.push(inner.table_stats_action(stats).await?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        inner.commit(batch).await
    }
    async fn add_inlined_delete(&self, delete: InlinedDelete) -> CatalogResult<String> {
        let id = if delete.inlined_id.is_empty() {
            uuid::Uuid::now_v7().to_string()
        } else {
            delete.inlined_id.clone()
        };
        self.inner
            .take()
            .await
            .commit(vec![actions::inlined_delete(&delete, &id, false)])
            .await?;
        Ok(id)
    }
    async fn mark_inlined_delete_published(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::set_published(
                table_id,
                proto::Select::Listed,
                &[inlined_id.to_string()],
                true,
            )])
            .await
    }
    async fn mark_inlined_delete_unpublished(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::set_published(
                table_id,
                proto::Select::Listed,
                &[inlined_id.to_string()],
                false,
            )])
            .await
    }
    async fn publish_orphan_inlined_deletes(&self, table_id: &str) -> CatalogResult<u64> {
        let mut inner = self.inner.take().await;
        let count = inner.reader.state.tables.get(table_id).map_or(0, |t| {
            t.inlined_deletes.values().filter(|d| !d.published).count()
        });
        if count > 0 {
            inner
                .commit(vec![actions::set_published(
                    table_id,
                    proto::Select::All,
                    &[],
                    true,
                )])
                .await?;
        }
        u64::try_from(count).map_err(invalid)
    }
    async fn commit_inlined_mutation(
        &self,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        data: Vec<InlinedData>,
        assigned_sequence: i64,
        delete_files: Vec<DeleteFile>,
    ) -> CatalogResult<Option<i64>> {
        if updated_data.is_empty()
            && deleted_inlined_ids.is_empty()
            && data.is_empty()
            && delete_files.is_empty()
        {
            return Ok(None);
        }
        let mut batch = rewrite_inline(table_id, &updated_data, &deleted_inlined_ids, false)?;
        for entry in &data {
            if entry.table_id != table_id {
                return Err(invalid("inline data table does not match commit table"));
            }
            let id = if entry.inlined_id.is_empty() {
                uuid::Uuid::now_v7().to_string()
            } else {
                entry.inlined_id.clone()
            };
            batch.push(actions::add_inlined(
                table_id,
                entry,
                &id,
                assigned_sequence,
            ));
        }
        let mut inner = self.inner.take().await;
        batch.extend(inner.conflict_batch(delete_files, table_id, &[], None, None)?);
        inner.commit(batch).await?;
        Ok((!data.is_empty()).then_some(assigned_sequence))
    }
    async fn clear_inlined_deletes(&self, table_id: &str) -> CatalogResult<()> {
        self.inner
            .take()
            .await
            .commit(vec![actions::remove_inlined_deletes(
                table_id,
                proto::Select::All,
                &[],
            )])
            .await
    }
    async fn checkpoint_wal(&self) -> CatalogResult<()> {
        Ok(())
    }
    async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        Ok(0)
    }
    async fn drop_table(&self, table_name: &str) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let Some((id, _)) = inner
            .reader
            .state
            .tables
            .iter()
            .find(|(_, t)| t.name == table_name)
        else {
            return Ok(false);
        };
        let id = id.clone();
        let table = inner.table(&id)?;
        let mut removed = std::collections::BTreeSet::new();
        for partition in table.partitions.values() {
            let [current, legacy] = crate::partition_naming::partition_child_candidate_names(
                table_name,
                &partition.values,
            );
            for (child_id, child) in &inner.reader.state.tables {
                if child.name == current || (child.name == legacy && child.path == partition.path) {
                    removed.insert(child_id.clone());
                }
            }
        }
        removed.insert(id);
        inner
            .commit(
                removed
                    .into_iter()
                    .map(|id| Action::new(Kind::DropTable(actions::table(&id))))
                    .collect(),
            )
            .await?;
        Ok(true)
    }
    async fn export_dataset_slice(
        &self,
        _dataset_name: &str,
        _data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<crate::metastore::snapshot::DatasetMetastoreSlice> {
        Err(CatalogError::NotImplemented {
            function: "object-native: export_dataset_slice".to_string(),
        })
    }
    async fn import_dataset_slice(
        &self,
        _slice: &crate::metastore::snapshot::DatasetMetastoreSlice,
        _data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotImplemented {
            function: "object-native: import_dataset_slice".to_string(),
        })
    }
    fn keeps_retirement_record(&self) -> bool {
        true
    }
    fn saves_scan_file_statistics(&self) -> bool {
        false
    }
    fn committed_files_below(
        &self,
        table_id: &str,
        snapshot_id: &str,
        size: u64,
    ) -> Option<cayenne_metastore_actions::FilesBelow> {
        // The state as of the last change that returned
        // ([`super::slot::StateSlot::published`]): a commit in flight is not in it.
        // Only the instance that writes the log answers: a replica commits no
        // pass, so it owes none.
        Some(
            self.inner
                .published_by_writer()?
                .state
                .tables
                .get(table_id)?
                .files
                .files_below(snapshot_id, size),
        )
    }
    async fn retired_files(&self, table_id: &str) -> CatalogResult<Option<Vec<String>>> {
        Ok(self
            .retired_files_at(table_id)
            .await?
            .map(|(keys, _commit)| keys))
    }
    async fn committed_file_keys(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<std::collections::BTreeSet<String>>> {
        let inner = self.inner.take().await;
        if inner.stop.is_some() || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        let table = inner.table(table_id)?;
        let mut keys = table.live_keys();
        keys.extend(table.retired.keys().cloned());
        // Blobs uploaded without the state, which a commit is still to name.
        keys.extend(self.inner.held_blobs.held(table_id));
        Ok(Some(keys))
    }
    async fn forget_retired_files(&self, table_id: &str, keys: &[String]) -> CatalogResult<bool> {
        if keys.is_empty() {
            return Ok(true);
        }
        let mut inner = self.inner.take().await;
        // A reserved table refuses every change until its transaction resolves,
        // and a refused record stops the whole log. A buffered change to the
        // table would join this forget in one record, which `apply` refuses
        // when the change touches a snapshot the forget drops. The next sweep
        // forgets them.
        if inner.reserved(table_id) || inner.has_uncommitted(table_id) {
            return Ok(false);
        }
        let retired = &inner.table(table_id)?.retired;
        let keys: Vec<String> = keys
            .iter()
            .filter(|key| retired.contains_key(*key))
            .cloned()
            .collect();
        if keys.is_empty() {
            return Ok(true);
        }
        // The forget drops the manifest rows and statistics of its keys too.
        inner
            .commit(vec![actions::forget_retired(table_id, &keys)])
            .await?;
        Ok(true)
    }
    async fn replaced_snapshots(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<Vec<(String, u64)>>> {
        let inner = self.inner.take().await;
        // Only committed state may license a forget, as for retired files.
        if inner.stop.is_some() || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        Ok(Some(
            inner
                .table(table_id)?
                .replaced
                .iter()
                .map(|(id, delta)| (id.to_string(), delta.generation))
                .collect(),
        ))
    }
    async fn forget_replaced_snapshots(
        &self,
        table_id: &str,
        snapshots: &[(String, u64)],
    ) -> CatalogResult<bool> {
        if snapshots.is_empty() {
            return Ok(true);
        }
        let mut inner = self.inner.take().await;
        if inner.reserved(table_id) {
            return Ok(false);
        }
        // Only a snapshot still kept under the generation the sweep timed: one
        // made live again and replaced again since is timed afresh.
        let replaced = &inner.table(table_id)?.replaced;
        let ids: Vec<String> = snapshots
            .iter()
            .filter(|(id, generation)| {
                replaced
                    .get(id.as_str())
                    .is_some_and(|delta| delta.generation == *generation)
            })
            .map(|(id, _)| id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(true);
        }
        inner
            .commit(vec![actions::forget_snapshots(table_id, &ids)])
            .await?;
        Ok(true)
    }
    async fn upsert_snapshot_files(&self, files: &[SnapshotFile]) -> CatalogResult<()> {
        if files.is_empty() {
            return Ok(());
        }
        self.inner
            .take()
            .await
            .commit(super::domain::snapshot_file_actions(files))
            .await
    }
    async fn publish_protected_with_index_runs(
        &self,
        snapshot_id: &str,
        sequence: i64,
        table_id: &str,
        manifest: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        let mut batch = vec![actions::set_group(table_id, snapshot_id, sequence)];
        super::publish::add_manifest_actions(&mut batch, table_id, snapshot_id, manifest, false)?;
        self.inner.take().await.commit(batch).await
    }

    async fn append_with_index_runs(
        &self,
        snapshot_id: &str,
        table_id: &str,
        manifest: crate::catalog::SnapshotManifest<'_>,
        requires_current: bool,
    ) -> CatalogResult<()> {
        let mut batch = Vec::new();
        super::publish::add_manifest_actions(&mut batch, table_id, snapshot_id, manifest, true)?;
        let mut inner = self.inner.take().await;
        if requires_current {
            inner.check_snapshot(table_id, snapshot_id).await?;
        }
        inner.commit(batch).await
    }

    async fn upsert_current_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        crate::catalog::ensure_manifest_rows_match(table_id, snapshot_id, files)?;
        // Checked against the state with every change this log has applied,
        // committed or buffered, while holding it as every commit to the log
        // does, so no replacement lands between the check and the record.
        let mut inner = self.inner.take().await;
        inner.check_snapshot(table_id, snapshot_id).await?;
        if files.is_empty() {
            return Ok(());
        }
        inner
            .commit(vec![actions::add_files(table_id, snapshot_id, files, true)])
            .await
    }
}

impl Domain {
    /// The names of the data files `table` names, live or retired or in any
    /// snapshot's manifest (a compaction records its new snapshot's manifest,
    /// and stops holding its files, before the snapshot goes live), and of the
    /// files this process's writes hold in flight (`in_flight`, read before
    /// the state, since a write records its files in the state before it
    /// stops holding them): the files a scan can read, or may once their
    /// snapshot goes live. A file not among them is gone (deleted, or never to be
    /// committed: another instance's writes are fenced), and no run over it
    /// is built again. Borrowed from `table` and `in_flight`, so building it
    /// allocates no name.
    fn readable_file_names<'a>(
        table: &'a cayenne_metastore_actions::TableState,
        in_flight: &'a std::collections::HashSet<String>,
    ) -> std::collections::HashSet<&'a str> {
        table.undeleted_file_names(in_flight.iter().map(String::as_str))
    }

    /// Unregister and retire, in one commit, every registered full-text run of
    /// `table_id` of which no covered data file is readable
    /// ([`cayenne_metastore_actions::TableState::readable_file_names`], with
    /// `in_flight`, the files this process's writes hold uncommitted, read
    /// before this call). A run keeps its registration while any one of its
    /// files is readable, so a replace of part of its files keeps it. Returns
    /// the retired keys, relative to the table's directory, or `None`,
    /// committing nothing, while the log is stopped, a change to the table is
    /// not committed, or a transaction reserves the table.
    pub(super) async fn retire_full_text_runs(
        &self,
        table_id: &str,
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<Option<Vec<String>>> {
        let mut inner = self.inner.take().await;
        if inner.stop.is_some() || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        let table = inner.table(table_id)?;
        let readable = table.readable_file_names(in_flight.iter().map(String::as_str));
        let gone: Vec<(String, String)> = table
            .full_text_runs_covering_none(&readable)
            .map(|(key, name)| (key.to_string(), name.to_string()))
            .collect();
        let objects: Vec<(String, u64)> = gone
            .iter()
            .map(|(key, name)| {
                let size = table
                    .index_runs
                    .get(&(key.clone(), name.clone()))
                    .map_or(0, |run| run.size);
                (crate::full_text_index::retired_key(key, name), size)
            })
            .filter(|(key, _)| !table.retired.contains_key(key))
            .collect();
        drop(readable);
        if gone.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let mut actions: Vec<Action> = gone
            .into_iter()
            .map(|(index_key, run_name)| {
                Action::new(Kind::RemoveIndexRun(proto::IndexRun {
                    table_id: table_id.to_string(),
                    index_key,
                    run_name,
                    ..proto::IndexRun::default()
                }))
            })
            .collect();
        if !objects.is_empty() {
            actions.push(actions::retire_files(table_id, &objects));
        }
        inner.commit(actions).await?;
        Ok(Some(objects.into_iter().map(|(key, _)| key).collect()))
    }

    /// The full-text runs of `table_id` registered without the data files they
    /// cover, as `(index_key, run_name, size)`: runs a log written before
    /// coverage was recorded registered.
    pub(super) async fn full_text_runs_without_coverage(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<(String, String, u64)>> {
        let inner = self.inner.take().await;
        Ok(inner
            .table(table_id)?
            .full_text_runs_without_coverage()
            .map(|(key, name, size)| (key.to_string(), name.to_string(), size))
            .collect())
    }

    /// Record, in one commit, the coverage of full-text runs registered
    /// without it, as read from each run's header: `runs` holds
    /// `(index_key, run_name, coverage)`. A run no longer registered, or whose
    /// coverage is recorded already, is left. Returns whether it committed,
    /// `false` while the log is stopped or a transaction reserves the table.
    pub(super) async fn record_full_text_coverage(
        &self,
        table_id: &str,
        runs: &[(
            String,
            String,
            cayenne_metastore_actions::state::RunCoverage,
        )],
    ) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        if inner.stop.is_some() || inner.reserved(table_id) {
            return Ok(false);
        }
        let table = inner.table(table_id)?;
        let actions: Vec<Action> = runs
            .iter()
            .filter_map(|(index_key, run_name, covers)| {
                let run = table
                    .index_runs
                    .get(&(index_key.clone(), run_name.clone()))
                    .filter(|run| run.covers.is_none())?;
                if table
                    .retired
                    .contains_key(&cayenne_metastore_actions::state::index_run_key(
                        index_key, run_name,
                    ))
                {
                    return None;
                }
                let registration = cayenne_metastore_actions::state::IndexRunEntry {
                    covers: Some(covers.clone()),
                    ..run.clone()
                }
                .to_proto(table_id, index_key, run_name);
                Some(Action::new(Kind::AddIndexRun(registration)))
            })
            .collect();
        if actions.is_empty() {
            return Ok(true);
        }
        inner.commit(actions).await?;
        Ok(true)
    }

    /// Retire, in one commit, the full-text run objects of `runs` that no run
    /// is registered for and of which no covered data file is readable
    /// (`in_flight`, the files this process's writes hold uncommitted, read
    /// before this call, are). Such a run can never be registered: a run is
    /// registered only by the commit that makes its data files live. Returns
    /// the retired keys, relative to the table's directory, or `None`,
    /// committing nothing, while the log is stopped, a change to the table is
    /// not committed, or a transaction reserves the table.
    ///
    /// The record goes through this log's fenced publication, as
    /// [`Self::retire_orphans`] does.
    pub(super) async fn retire_orphan_full_text_runs(
        &self,
        table_id: &str,
        runs: &[super::FullTextRunObject<'_>],
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<Option<Vec<String>>> {
        let mut inner = self.inner.take().await;
        if inner.stop.is_some() || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        let table = inner.table(table_id)?;
        let readable = table.readable_file_names(in_flight.iter().map(String::as_str));
        let mut objects: Vec<(String, u64)> = runs
            .iter()
            .filter(|run| {
                !table
                    .index_runs
                    .contains_key(&(run.index_key.to_string(), run.run_name.to_string()))
                    && run
                        .covers
                        .keys()
                        .iter()
                        .all(|file| !readable.contains(file.rsplit('/').next().unwrap_or(file)))
            })
            .map(|run| {
                (
                    crate::full_text_index::retired_key(run.index_key, run.run_name),
                    run.size,
                )
            })
            .filter(|(key, _)| !table.retired.contains_key(key))
            .collect();
        drop(readable);
        objects.sort();
        objects.dedup_by(|a, b| a.0 == b.0);
        if objects.is_empty() {
            return Ok(Some(Vec::new()));
        }
        inner
            .commit(vec![actions::retire_files(table_id, &objects)])
            .await?;
        Ok(Some(objects.into_iter().map(|(key, _)| key).collect()))
    }

    /// Files that committed state permits background lookup-index persistence
    /// to cover. A write still publishing has no file here, so its runs wait
    /// for a later sync while every committed file's runs are persisted; a
    /// stopped log defers them all.
    ///
    /// Read from the state readers share, not the buffered one: a buffered
    /// change can still be dropped, and a run over its files would then name
    /// files no commit holds.
    pub(super) async fn committed_lookup_files(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<std::collections::HashSet<String>>> {
        let inner = self.inner.take().await;
        if inner.stop.is_some() {
            return Ok(None);
        }
        // A table created by a change still buffered has no committed file.
        let Some(table) = inner.readers_state().state.tables.get(table_id) else {
            return Ok(Some(std::collections::HashSet::new()));
        };
        Ok(Some(
            Self::readable_file_names(table, &std::collections::HashSet::new())
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ))
    }

    /// Register lookup-index run `run`, which covers the data files `files`,
    /// unless one of them is gone or its file is retired: such a run's name is
    /// one whose file may be deleted, so registering it could name a file a
    /// delete in flight removes. Returns whether it registered the run.
    pub(super) async fn register_index_run_covering(
        &self,
        run: &crate::metadata::IndexRunRecord,
        files: &[String],
        run_key: &str,
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let table = inner.table(&run.table_id)?;
        let readable = Self::readable_file_names(table, in_flight);
        if table.retired.contains_key(run_key)
            || !files.iter().all(|file| readable.contains(file.as_str()))
        {
            return Ok(false);
        }
        if table
            .index_runs
            .get(&(run.index_key.clone(), run.run_name.clone()))
            .is_some_and(|registered| {
                (registered.rows, registered.size) == (run.row_count, run.size_bytes)
            })
        {
            return Ok(true);
        }
        drop(readable);
        inner
            .commit(vec![Action::new(Kind::AddIndexRun(proto::IndexRun {
                table_id: run.table_id.clone(),
                index_key: run.index_key.clone(),
                run_name: run.run_name.clone(),
                rows: run.row_count,
                size: run.size_bytes,
                covers: Vec::new(),
            }))])
            .await?;
        Ok(true)
    }

    /// Retire the lookup-index run files `runs` whose rule allows it, in one
    /// commit: each is retired, and its run unregistered, once one of the data
    /// files it covers is gone. No run over those files can be built again, so
    /// its name is never registered again and deleting its file cannot remove a
    /// file a later registration names. Returns, per run, whether its file is
    /// retired; all `false`, committing nothing, while the log is stopped or a
    /// transaction reserves the table. One judgment of which files are gone
    /// serves every run.
    pub(super) async fn retire_index_runs(
        &self,
        table_id: &str,
        runs: &[super::IndexRunFile<'_>],
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<Vec<bool>> {
        let mut inner = self.inner.take().await;
        if inner.stop.is_some() || inner.reserved(table_id) {
            return Ok(vec![false; runs.len()]);
        }
        let table = inner.table(table_id)?;
        let readable = Self::readable_file_names(table, in_flight);
        let mut unregistered = std::collections::BTreeSet::new();
        let mut keys = std::collections::BTreeMap::new();
        let retired: Vec<bool> = runs
            .iter()
            .map(|run| {
                if run
                    .files
                    .iter()
                    .all(|file| readable.contains(file.as_str()))
                {
                    return false;
                }
                let id = (run.index_key.to_string(), run.run_name.to_string());
                // The registered run's size, else the one the caller knows.
                let size = table
                    .index_runs
                    .get(&id)
                    .map_or(run.size, |entry| entry.size);
                if table.index_runs.contains_key(&id) {
                    unregistered.insert(id);
                }
                if !table.retired.contains_key(run.run_key) {
                    keys.insert(run.run_key.to_string(), size);
                }
                true
            })
            .collect();
        drop(readable);
        let mut actions: Vec<Action> = unregistered
            .into_iter()
            .map(|(index_key, run_name)| {
                Action::new(Kind::RemoveIndexRun(proto::IndexRun {
                    table_id: table_id.to_string(),
                    index_key,
                    run_name,
                    rows: 0,
                    size: 0,
                    covers: Vec::new(),
                }))
            })
            .collect();
        if !keys.is_empty() {
            let files: Vec<(String, u64)> = keys.into_iter().collect();
            actions.push(actions::retire_files(table_id, &files));
        }
        if !actions.is_empty() {
            inner.commit(actions).await?;
        }
        Ok(retired)
    }

    /// Retire `objects` of `table_id`, each a key with the size the store
    /// listed, in one commit: objects the orphan sweep found that no committed
    /// state names. Returns the keys it retired,
    /// leaving out any that are live or retired already, or `None`, committing
    /// nothing, while the log is stopped or a transaction reserves the table.
    ///
    /// The record goes through this log's fenced publication, so an instance
    /// another has taken writing over from is refused, retires nothing, and
    /// the retirement sweep never deletes on its behalf: an object judged
    /// unnamed from a view that predates the takeover is never deleted on
    /// that judgment alone.
    pub(super) async fn retire_orphans(
        &self,
        table_id: &str,
        objects: &[(String, u64)],
    ) -> CatalogResult<Option<Vec<String>>> {
        let mut inner = self.inner.take().await;
        if inner.stop.is_some() || inner.reserved(table_id) {
            return Ok(None);
        }
        let table = inner.table(table_id)?;
        // A key a change since the sweep's read makes live is kept: the
        // `RetireFiles` guard would refuse it, and a refused record stops the log.
        let live = table.live_keys();
        let files: std::collections::BTreeMap<String, u64> = objects
            .iter()
            .filter(|(key, _)| !live.contains(key) && !table.retired.contains_key(key))
            .cloned()
            .collect();
        if files.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let files: Vec<(String, u64)> = files.into_iter().collect();
        inner
            .commit(vec![actions::retire_files(table_id, &files)])
            .await?;
        Ok(Some(files.into_iter().map(|(key, _)| key).collect()))
    }

    /// The log's blob store and table `table_id`'s directory in it, for
    /// uploads made before taking its state so a commit on the log never waits
    /// for them. Refused while the log accepts no change, so a replica uploads
    /// nothing; the commit checks again, since the log may stop accepting
    /// changes in between.
    async fn blobs(
        &self,
        table_id: &str,
    ) -> CatalogResult<(Blobs, Option<object_store::path::Path>, usize)> {
        let inner = self.inner.take().await;
        inner.ensure_accepting()?;
        Ok((
            inner.blobs(),
            inner.reader.blob_dir(table_id),
            inner.config.log.spill_above_bytes,
        ))
    }

    /// `stats`, with the blobs the table's stored statistics do not already
    /// hold (NDV sketches a record republishes unchanged) uploaded before the
    /// log's state is taken. Column statistics small enough to carry in the
    /// record ([`inline_table_stats`]) upload nothing, and a blob `staged` holds
    /// is not uploaded again. Each upload is held from
    /// the orphan sweep until the result drops, after the commit that names
    /// it.
    async fn store_table_stats_blobs<'a>(
        &self,
        stats: &'a TableStatistics,
        staged: Option<&crate::catalog::StagedTableStatistics>,
    ) -> CatalogResult<StagedStats<'a>> {
        let staged = staged
            .and_then(|staged| staged.parts.as_ref())
            .and_then(|parts| parts.downcast_ref::<StagedBlobs>())
            .filter(|staged| staged.table_id == stats.table_id);
        let dataset = self.read().await?;
        let (blobs, dir, spill_above_bytes) = self.blobs(&stats.table_id).await?;
        let holds = &self.inner.held_blobs;
        let stage = async |bytes: &[u8]| -> CatalogResult<(Option<ObjRef>, Option<BlobHold>)> {
            if dataset
                .stored_table_stats_blob(&stats.table_id, bytes)
                .is_some()
            {
                return Ok((None, None));
            }
            if let Some(reference) = staged
                .into_iter()
                .flat_map(|staged| &staged.references)
                .find(|stored| stored.holds(bytes))
            {
                return Ok((Some(reference.clone()), None));
            }
            let (reference, hold) = blobs
                .put_held(holds, &stats.table_id, dir.as_ref(), bytes)
                .await?;
            Ok((Some(reference), hold))
        };
        let column_stats = async {
            match inline_table_stats(&stats.statistics_blob, spill_above_bytes) {
                Some(inline) => Ok((Some(inline), None)),
                None => stage(&stats.statistics_blob).await,
            }
        };
        let ((blob, blob_hold), ndv) = futures::try_join!(column_stats, async {
            match &stats.ndv_sketches {
                Some(bytes) => stage(bytes).await.map(Some),
                None => Ok(None),
            }
        })?;
        let (ndv, ndv_hold) = ndv.unzip();
        Ok(StagedStats {
            stats,
            blob,
            ndv: ndv.flatten(),
            holds: [blob_hold, ndv_hold.flatten()]
                .into_iter()
                .flatten()
                .collect(),
        })
    }
}

/// Table statistics with their blobs uploaded before the log's state was
/// taken ([`Domain::store_table_stats_blobs`]): a reference for each blob it
/// uploaded or the record carries, none for one the stored statistics held
/// then.
struct StagedStats<'a> {
    stats: &'a TableStatistics,
    blob: Option<ObjRef>,
    ndv: Option<ObjRef>,
    /// Keep the uploads from the orphan sweep until the commit names them.
    holds: Vec<BlobHold>,
}

/// The blobs [`Domain::stage_table_statistics`] uploaded, held from the orphan
/// sweep until this drops.
struct StagedBlobs {
    /// The table whose folder holds them: a reference is relative to it.
    table_id: String,
    references: Vec<ObjRef>,
    _holds: Vec<BlobHold>,
}

impl StagedStats<'_> {
    /// The action that sets the statistics, from the state `inner` holds: a
    /// blob the stored statistics held when it was staged is reused only if
    /// they still hold it, since a commit in between may have replaced and
    /// retired it, and uploaded again otherwise.
    async fn action(&self, inner: &super::Inner) -> CatalogResult<Action> {
        let table_id = &self.stats.table_id;
        let blob = match &self.blob {
            Some(uploaded) => uploaded.clone(),
            None => {
                inner
                    .stats_blob(table_id, &self.stats.statistics_blob)
                    .await?
            }
        };
        let ndv = match (&self.ndv, &self.stats.ndv_sketches) {
            (Some(uploaded), _) => Some(uploaded.clone()),
            (None, Some(bytes)) => Some(inner.stats_blob(table_id, bytes).await?),
            (None, None) => None,
        };
        Ok(table_stats_action(self.stats, blob, ndv))
    }
}

/// The blobs of each of `files` (its statistics and bloom filter), stored
/// for table `table_id` while `inner` holds the log's state.
async fn cold_blobs(
    inner: &super::Inner,
    table_id: &str,
    files: &[ColdTierFile],
) -> CatalogResult<Vec<(ObjRef, Option<ObjRef>)>> {
    let mut blobs = Vec::with_capacity(files.len());
    for file in files {
        let stats = inner.blob(table_id, &file.statistics_blob).await?;
        let bloom = match &file.pk_bloom {
            Some(bloom) => Some(inner.blob(table_id, bloom).await?),
            None => None,
        };
        blobs.push((stats, bloom));
    }
    Ok(blobs)
}

/// The actions that leave `snapshot_id` of `table_id` holding only `kept`: the
/// log removes a snapshot's files by snapshot, so they remove its manifest and
/// add back the files it still holds.
fn keep_only_snapshot_files(
    table_id: &str,
    snapshot_id: &str,
    kept: Vec<proto::FileEntry>,
) -> Vec<Action> {
    let mut batch = vec![actions::remove_files(
        table_id,
        proto::Select::Listed,
        &[snapshot_id.to_string()],
    )];
    if !kept.is_empty() {
        batch.push(Action::new(Kind::AddFiles(proto::AddFiles {
            table_id: table_id.to_string(),
            snapshot_id: snapshot_id.to_string(),
            files: kept,
            upsert: false,
        })));
    }
    batch
}

/// The actions that take `removed`'s files out of their snapshot of `table`,
/// each of which the snapshot must name. The record that applies them retires
/// exactly the removed files.
fn remove_files_from_snapshot(
    table: &cayenne_metastore_actions::TableState,
    table_id: &str,
    removed: &crate::catalog::RemovedDataFiles,
) -> CatalogResult<Vec<Action>> {
    let manifest = table
        .snapshot_manifest(&removed.snapshot_id)
        .unwrap_or_default();
    if let Some(missing) = removed
        .paths
        .iter()
        .find(|path| !manifest.contains_key(path.as_str()))
    {
        return Err(invalid(format!(
            "cannot remove data file '{missing}' of table_id '{table_id}': snapshot '{}' does not name it",
            removed.snapshot_id
        )));
    }
    let removed_paths: std::collections::HashSet<&str> =
        removed.paths.iter().map(String::as_str).collect();
    let kept: Vec<proto::FileEntry> = manifest
        .into_iter()
        .filter(|(path, _)| !removed_paths.contains(path.as_ref()))
        .map(|(_, file)| (*file).clone())
        .collect();
    Ok(keep_only_snapshot_files(
        table_id,
        &removed.snapshot_id,
        kept,
    ))
}
