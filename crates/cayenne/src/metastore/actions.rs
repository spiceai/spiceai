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

//! Builds storage-independent catalog actions from Cayenne metadata types.

use cayenne_metastore_actions::proto::{
    self, Action, ColdEntry, DvEntry, FileEntry, Select, TableRef, action::Kind,
};

use crate::metadata::{
    ColdTierFile, DeleteFile, InlineDeletes, InlineDeletesEncoding, InlinedData, SnapshotFile,
};

pub(crate) fn table(table_id: &str) -> TableRef {
    TableRef {
        table_id: table_id.to_string(),
    }
}

pub(crate) fn add_files(
    table_id: &str,
    snapshot_id: &str,
    files: &[SnapshotFile],
    upsert: bool,
) -> Action {
    Action::new(Kind::AddFiles(proto::AddFiles {
        table_id: table_id.to_string(),
        snapshot_id: snapshot_id.to_string(),
        files: files
            .iter()
            .map(|f| FileEntry {
                path: f.file_path.clone(),
                rows: f.row_count,
                size: f.file_size_bytes,
                min_seq: f.min_sequence,
                max_seq: f.max_sequence,
                digest: f.digest.clone(),
                e_tag: f.e_tag.clone(),
                stats: f
                    .recorded_statistics
                    .as_ref()
                    .map(|recorded| proto::RecordedStats {
                        blob: recorded.blob.clone(),
                        schema: recorded.schema,
                        key_value_list: recorded.key_value_list.clone(),
                        dictionary_columns: recorded.dictionary_columns.as_deref().map(|columns| {
                            proto::DictionaryColumns {
                                columns: columns
                                    .iter()
                                    .map(|column| proto::DictionaryColumn {
                                        name: column.name.clone(),
                                        max_values: column.max_values,
                                    })
                                    .collect(),
                            }
                        }),
                    }),
                partition: f
                    .partition_values
                    .as_ref()
                    .map(|values| proto::PartitionValues {
                        values: values.clone(),
                    }),
                sketch_pending: f.sketch_pending,
                layout: f.layout.as_ref().map(|layout| proto::FileLayout {
                    columns: layout.columns.clone(),
                    order: match layout.order {
                        crate::metadata::FileOrder::Sort => proto::FileOrder::Sort,
                        crate::metadata::FileOrder::Hilbert => proto::FileOrder::Hilbert,
                    } as i32,
                }),
            })
            .collect(),
        upsert,
    }))
}

pub(crate) fn remove_files(table_id: &str, select: Select, snapshot_ids: &[String]) -> Action {
    Action::new(Kind::RemoveFiles(proto::RemoveBySnapshot {
        table_id: table_id.to_string(),
        select: select as i32,
        snapshot_ids: snapshot_ids.to_vec(),
    }))
}

/// Retire `files`, each a key with its size in bytes.
pub(crate) fn retire_files(table_id: &str, files: &[(String, u64)]) -> Action {
    Action::new(Kind::RetireFiles(proto::RetiredFiles {
        table_id: table_id.to_string(),
        files: files
            .iter()
            .map(|(key, size)| proto::RetiredFile {
                key: key.clone(),
                size: *size,
            })
            .collect(),
    }))
}

pub(crate) fn forget_retired(table_id: &str, keys: &[String]) -> Action {
    Action::new(Kind::ForgetRetired(proto::FileKeys {
        table_id: table_id.to_string(),
        keys: keys.to_vec(),
    }))
}

pub(crate) fn forget_snapshots(table_id: &str, snapshot_ids: &[String]) -> Action {
    Action::new(Kind::ForgetSnapshots(proto::RemoveBySnapshot {
        table_id: table_id.to_string(),
        select: Select::Listed as i32,
        snapshot_ids: snapshot_ids.to_vec(),
    }))
}

pub(crate) fn set_group(table_id: &str, snapshot_id: &str, seq: i64) -> Action {
    Action::new(Kind::SetGroup(proto::SetGroup {
        table_id: table_id.to_string(),
        snapshot_id: snapshot_id.to_string(),
        seq,
    }))
}

pub(crate) fn remove_groups(
    table_id: &str,
    select: Select,
    ids: &[String],
    require_present: bool,
) -> Action {
    Action::new(Kind::RemoveGroups(proto::RemoveGroups {
        table_id: table_id.to_string(),
        select: select as i32,
        snapshot_ids: ids.to_vec(),
        require_present,
    }))
}

pub(crate) fn dv(file: &DeleteFile) -> DvEntry {
    DvEntry {
        id: file.delete_file_id.clone(),
        path: file.path.clone(),
        relative: file.path_is_relative,
        format: file.format.clone(),
        count: file.delete_count,
        size: file.file_size_bytes,
        source: file.source_data_file_path.clone(),
        seq: file.sequence_number,
        reinsert: file.reinsert_sequence,
        inline: file.inline.as_ref().map(inline_deletes),
    }
}

pub(crate) fn inline_deletes(deletes: &InlineDeletes) -> proto::InlineDeletes {
    proto::InlineDeletes {
        encoding: match deletes.encoding {
            InlineDeletesEncoding::SortedKeys => proto::InlineDeletesEncoding::SortedKeys,
            InlineDeletesEncoding::SortedPositions => proto::InlineDeletesEncoding::SortedPositions,
        } as i32,
        payload: deletes.payload.clone(),
    }
}

/// The deletes of a recorded inline vector, or `None` for an encoding this
/// build does not know (applying the record refuses one).
pub(crate) fn inline_deletes_from(deletes: &proto::InlineDeletes) -> Option<InlineDeletes> {
    let encoding = match proto::InlineDeletesEncoding::try_from(deletes.encoding).ok()? {
        proto::InlineDeletesEncoding::SortedKeys => InlineDeletesEncoding::SortedKeys,
        proto::InlineDeletesEncoding::SortedPositions => InlineDeletesEncoding::SortedPositions,
        proto::InlineDeletesEncoding::Unspecified => return None,
    };
    Some(InlineDeletes {
        encoding,
        payload: deletes.payload.clone(),
    })
}

/// The actions that add `files`: those in objects with `AddDeleteFiles`, and
/// those carried inline with `AddInlineDeleteFiles`, which a build that does
/// not know inline vectors refuses.
pub(crate) fn add_delete_files(table_id: &str, files: &[DeleteFile]) -> Vec<Action> {
    let (inline, in_objects): (Vec<&DeleteFile>, Vec<&DeleteFile>) =
        files.iter().partition(|file| file.is_inline());
    let mut actions = Vec::with_capacity(2);
    // An empty list yields one empty `AddDeleteFiles`, the action every
    // caller's record expects whether or not it carries a file.
    if !in_objects.is_empty() || inline.is_empty() {
        actions.push(cayenne_metastore_actions::state::add_delete_files_action(
            table_id,
            in_objects.into_iter().map(dv).collect(),
            false,
        ));
    }
    if !inline.is_empty() {
        actions.push(cayenne_metastore_actions::state::add_delete_files_action(
            table_id,
            inline.into_iter().map(dv).collect(),
            true,
        ));
    }
    actions
}

pub(crate) fn remove_delete_files(
    table_id: &str,
    select: Select,
    ids: &[String],
    seq_le: Option<i64>,
) -> Action {
    Action::new(Kind::RemoveDeleteFiles(proto::RemoveDeleteFiles {
        table_id: table_id.to_string(),
        select: select as i32,
        ids: ids.to_vec(),
        seq_le,
    }))
}

pub(crate) fn clear_insert_records(table_id: &str, seq_le: Option<i64>) -> Action {
    Action::new(Kind::ClearInsertRecords(proto::ClearInsertRecords {
        table_id: table_id.to_string(),
        seq_le,
    }))
}

pub(crate) fn set_current(
    table_id: &str,
    snapshot_id: &str,
    expected_previous: Option<&str>,
) -> Action {
    Action::new(Kind::SetCurrentSnapshot(proto::SetCurrentSnapshot {
        table_id: table_id.to_string(),
        snapshot_id: snapshot_id.to_string(),
        expected_previous: expected_previous.map(str::to_string),
    }))
}

pub(crate) fn clear_table_stats(table_id: &str) -> Action {
    Action::new(Kind::ClearTableStats(table(table_id)))
}

/// The action that adds `files`, whose statistics and bloom filters are stored
/// as `blobs`, one pair per file in order.
pub(crate) fn add_cold(
    table_id: &str,
    files: &[ColdTierFile],
    blobs: Vec<(proto::ObjRef, Option<proto::ObjRef>)>,
) -> Action {
    Action::new(Kind::AddColdFiles(proto::AddColdFiles {
        table_id: table_id.to_string(),
        files: files
            .iter()
            .zip(blobs)
            .map(|(f, (stats, bloom))| ColdEntry {
                url: f.file_url.clone(),
                rows: f.row_count,
                size: f.file_size_bytes,
                min_seq: f.min_sequence,
                max_seq: f.max_sequence,
                stats: Some(stats),
                bloom,
                key_value_list: f.key_value_list.clone(),
            })
            .collect(),
    }))
}

pub(crate) fn add_inlined(table_id: &str, data: &InlinedData, id: &str, seq: i64) -> Action {
    Action::new(Kind::AddInlinedData(proto::InlinedData {
        table_id: table_id.to_string(),
        id: id.to_string(),
        partition_key: data.partition_key.clone(),
        payload: data.data_ipc.clone(),
        encoding: data.encoding.to_recorded(),
        count: data.record_count,
        seq,
        created_at: String::new(),
    }))
}

/// [`add_inlined`] of `data` under the id it carries, taking its payload
/// rather than copying it.
pub(crate) fn add_inlined_owned(data: InlinedData, seq: i64) -> Action {
    Action::new(Kind::AddInlinedData(proto::InlinedData {
        table_id: data.table_id,
        id: data.inlined_id,
        partition_key: data.partition_key,
        payload: data.data_ipc,
        encoding: data.encoding.to_recorded(),
        count: data.record_count,
        seq,
        created_at: String::new(),
    }))
}

pub(crate) fn remove_inlined(table_id: &str, select: Select, ids: &[String]) -> Action {
    Action::new(Kind::RemoveInlinedData(proto::RemoveInlined {
        table_id: table_id.to_string(),
        select: select as i32,
        ids: ids.to_vec(),
    }))
}

pub(crate) fn remove_inlined_deletes(table_id: &str, select: Select, ids: &[String]) -> Action {
    Action::new(Kind::RemoveInlinedDeletes(proto::RemoveInlined {
        table_id: table_id.to_string(),
        select: select as i32,
        ids: ids.to_vec(),
    }))
}

pub(crate) fn set_published(
    table_id: &str,
    select: Select,
    ids: &[String],
    published: bool,
) -> Action {
    Action::new(Kind::SetInlinedDeletesPublished(
        proto::SetInlinedDeletesPublished {
            table_id: table_id.to_string(),
            select: select as i32,
            ids: ids.to_vec(),
            published,
        },
    ))
}

/// The actions of `commit_overwrite_in_txn`'s clearing batch, in its order.
pub(crate) fn overwrite_clear(table_id: &str, new_snapshot_id: &str) -> Vec<Action> {
    overwrite_clear_with(
        table_id,
        new_snapshot_id,
        remove_delete_files(table_id, Select::All, &[], None),
        clear_insert_records(table_id, None),
    )
}

/// [`overwrite_clear`] for a datalake promotion that keeps the tombstones above
/// `cutoff` (`commit_overwrite_clearing_in_txn` with a cutoff): it removes only
/// the deletion vectors `removed_delete_files` lists and the insert records at
/// or below `cutoff`.
pub(crate) fn overwrite_clear_retaining(
    table_id: &str,
    new_snapshot_id: &str,
    removed_delete_files: &[String],
    cutoff: i64,
) -> Vec<Action> {
    overwrite_clear_with(
        table_id,
        new_snapshot_id,
        remove_delete_files(table_id, Select::Listed, removed_delete_files, None),
        clear_insert_records(table_id, Some(cutoff)),
    )
}

fn overwrite_clear_with(
    table_id: &str,
    new_snapshot_id: &str,
    delete_files: Action,
    insert_records: Action,
) -> Vec<Action> {
    vec![
        delete_files,
        insert_records,
        remove_groups(table_id, Select::All, &[], false),
        remove_inlined(table_id, Select::All, &[]),
        remove_inlined_deletes(table_id, Select::All, &[]),
        clear_table_stats(table_id),
        Action::new(Kind::ClearPkIndex(table(table_id))),
        Action::new(Kind::ClearColdFiles(table(table_id))),
        set_current(table_id, new_snapshot_id, None),
    ]
}

/// The exact inline tombstone payload and id bound by the catalog method.
pub(crate) fn inlined_delete(
    delete: &crate::metadata::InlinedDelete,
    id: &str,
    idempotent: bool,
) -> Action {
    Action::new(Kind::AddInlinedDelete(proto::InlinedDelete {
        created_at: String::new(),
        table_id: delete.table_id.clone(),
        id: id.to_string(),
        payload: delete.delete_ipc.clone(),
        count: delete.delete_count,
        seq: delete.sequence_number,
        published: delete.published,
        idempotent,
    }))
}
