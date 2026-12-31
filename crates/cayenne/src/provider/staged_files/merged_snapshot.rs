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
//! What a dataset's writer sends an instance that merges files for it, and what
//! that instance sends back.

use std::collections::BTreeMap;

use prost::Message;
use snafu::ensure;

use super::{PartitionSpecFieldRecord, StagedFile, StagedFileRecord, is_data_file_name};
use crate::metadata::PartitionSpecField;
use crate::provider::table::CayenneTableProvider;
use crate::provider::uncommitted_files::{UncommittedFiles, WrittenFileRecord};
use crate::provider::{Error, HandedOutMergeSnafu, Result};

/// The format of a [`HandedOutMerge`] and a [`MergedSnapshot`] this build
/// writes and reads.
const FORMAT: u32 = 1;

/// Protected snapshots the writer hands to another instance to merge.
#[derive(Clone, PartialEq, Message)]
pub struct HandedOutMerge {
    #[prost(uint32, tag = "1")]
    format: u32,
    /// The merged snapshot's id. The writer chooses it, so that no two merges
    /// can return files under one id.
    #[prost(string, tag = "2")]
    pub(in crate::provider) id: String,
    #[prost(message, repeated, tag = "3")]
    pub(in crate::provider) inputs: Vec<MergeInput>,
    /// The merged snapshot's deletion threshold: every delete at or below it is
    /// committed when the writer sends this.
    #[prost(int64, tag = "4")]
    pub(in crate::provider) cutoff: i64,
    /// The newest delete the writer's index held, absent when it hides no row
    /// of the inputs, or is above the cutoff.
    #[prost(int64, optional, tag = "5")]
    pub(in crate::provider) newest_delete: Option<i64>,
    /// [`crate::stats::schema_identity`] of the dataset's schema.
    #[prost(uint64, optional, tag = "6")]
    pub(in crate::provider) schema: Option<u64>,
    /// Whether the merge is a seq-prefix bake, after which the writer prunes the
    /// deletes it applied.
    #[prost(bool, tag = "7")]
    pub(in crate::provider) bake: bool,
    /// Whether `inputs` holds the current snapshot alone, with the files of it to
    /// merge, which the merged files replace within it. Only an instance that says
    /// it merges such files is handed them.
    #[prost(bool, tag = "8")]
    pub(in crate::provider) current_files: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct MergeInput {
    #[prost(string, tag = "1")]
    pub(in crate::provider) snapshot_id: String,
    #[prost(int64, tag = "2")]
    pub(in crate::provider) threshold: i64,
    #[prost(message, repeated, tag = "3")]
    pub(in crate::provider) files: Vec<MergeInputFile>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Message)]
pub struct MergeInputFile {
    #[prost(string, tag = "1")]
    pub(in crate::provider) name: String,
    #[prost(uint64, tag = "2")]
    pub(in crate::provider) size: u64,
}

/// The merge of a [`HandedOutMerge`], uploaded and named by no commit.
#[derive(Debug, Clone, PartialEq)]
pub struct MergedSnapshot {
    pub(in crate::provider) id: String,
    pub(in crate::provider) input_ids: Vec<String>,
    pub(in crate::provider) cutoff: i64,
    /// The rows written, counted by the merge and not from the outputs, so that a
    /// lost output shows.
    pub(in crate::provider) rows_written: u64,
    /// The rows read from the inputs' files and left out.
    pub(in crate::provider) rows_deleted: u64,
    pub(in crate::provider) outputs: Vec<StagedFile>,
    pub(in crate::provider) partition_spec: Vec<PartitionSpecField>,
    /// Set for a merge of files of the current snapshot.
    pub(in crate::provider) current_files: Option<MergedCurrentFiles>,
}

/// The files of the current snapshot a merge read.
#[derive(Clone, PartialEq, Message)]
pub struct MergedCurrentFiles {
    #[prost(string, repeated, tag = "1")]
    pub(in crate::provider) names: Vec<String>,
    /// How many rows of each file its position deletes hid, for a file with any.
    #[prost(btree_map = "string, uint64", tag = "2")]
    pub(in crate::provider) applied_deletes: BTreeMap<String, u64>,
}

#[derive(Clone, PartialEq, Message)]
struct MergedSnapshotRecord {
    #[prost(uint32, tag = "1")]
    format: u32,
    #[prost(string, tag = "2")]
    id: String,
    #[prost(string, repeated, tag = "3")]
    input_ids: Vec<String>,
    #[prost(int64, tag = "4")]
    cutoff: i64,
    #[prost(uint64, tag = "5")]
    rows_written: u64,
    #[prost(uint64, tag = "6")]
    rows_deleted: u64,
    #[prost(message, repeated, tag = "7")]
    outputs: Vec<StagedFileRecord>,
    #[prost(message, repeated, tag = "8")]
    partition_spec: Vec<PartitionSpecFieldRecord>,
    #[prost(message, optional, tag = "9")]
    current_files: Option<MergedCurrentFiles>,
}

fn check_format(table: &str, format: u32) -> Result<()> {
    ensure!(
        format == FORMAT,
        HandedOutMergeSnafu {
            table,
            reason: format!(
                "it has format {format}, which this version of Spice cannot read; finish upgrading every instance"
            ),
        }
    );
    Ok(())
}

impl HandedOutMerge {
    /// Whether it is a seq-prefix bake.
    #[must_use]
    pub fn is_bake(&self) -> bool {
        self.bake
    }

    /// The bytes of the files it reads.
    #[must_use]
    pub fn input_bytes(&self) -> u64 {
        self.inputs
            .iter()
            .flat_map(|input| &input.files)
            .map(|file| file.size)
            .sum()
    }

    pub(in crate::provider) fn new(
        id: String,
        inputs: Vec<MergeInput>,
        cutoff: i64,
        newest_delete: Option<i64>,
        schema: Option<u64>,
        bake: bool,
    ) -> Self {
        Self {
            format: FORMAT,
            id,
            inputs,
            cutoff,
            newest_delete,
            schema,
            bake,
            current_files: false,
        }
    }

    /// A merge of `files`, which are in the current snapshot `snapshot_id`.
    pub(in crate::provider) fn of_current_files(
        id: String,
        snapshot_id: String,
        files: Vec<MergeInputFile>,
        schema: Option<u64>,
    ) -> Self {
        Self {
            format: FORMAT,
            id,
            inputs: vec![MergeInput {
                snapshot_id,
                threshold: 0,
                files,
            }],
            cutoff: 0,
            newest_delete: None,
            schema,
            bake: false,
            current_files: true,
        }
    }

    /// The bytes [`Self::from_bytes`] reads.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Reads what [`Self::to_bytes`] wrote, for dataset `table`.
    ///
    /// # Errors
    ///
    /// [`Error::HandedOutMerge`] for bytes this build cannot read.
    pub fn from_bytes(table: &str, bytes: &[u8]) -> Result<Self> {
        let merge = Self::decode(bytes).map_err(|error| undecodable(table, &error))?;
        check_format(table, merge.format)?;
        Ok(merge)
    }
}

fn undecodable(table: &str, error: &prost::DecodeError) -> Error {
    HandedOutMergeSnafu {
        table,
        reason: format!("it cannot be decoded: {error}"),
    }
    .build()
}

impl MergedSnapshot {
    /// What is returned for `merge` when the dataset no longer held its files as
    /// they were handed out. It accounts for none of their rows, so it never commits:
    /// the writer finds that a file left, or else refuses it.
    pub(in crate::provider) fn of_changed_files(merge: &HandedOutMerge) -> Self {
        Self {
            id: merge.id.clone(),
            input_ids: merge
                .inputs
                .iter()
                .map(|input| input.snapshot_id.clone())
                .collect(),
            cutoff: merge.cutoff,
            rows_written: 0,
            rows_deleted: 0,
            outputs: Vec::new(),
            partition_spec: Vec::new(),
            current_files: Some(MergedCurrentFiles {
                names: merge
                    .inputs
                    .iter()
                    .flat_map(|input| &input.files)
                    .map(|file| file.name.clone())
                    .collect(),
                applied_deletes: BTreeMap::new(),
            }),
        }
    }

    /// The bytes [`Self::from_bytes`] reads.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        MergedSnapshotRecord {
            format: FORMAT,
            id: self.id.clone(),
            input_ids: self.input_ids.clone(),
            cutoff: self.cutoff,
            rows_written: self.rows_written,
            rows_deleted: self.rows_deleted,
            outputs: self
                .outputs
                .iter()
                .cloned()
                .map(StagedFileRecord::from)
                .collect(),
            partition_spec: self
                .partition_spec
                .iter()
                .cloned()
                .map(PartitionSpecFieldRecord::from)
                .collect(),
            current_files: self.current_files.clone(),
        }
        .encode_to_vec()
    }

    /// Reads what [`Self::to_bytes`] wrote, for dataset `table`.
    ///
    /// # Errors
    ///
    /// [`Error::HandedOutMerge`] for bytes this build cannot read.
    pub fn from_bytes(table: &str, bytes: &[u8]) -> Result<Self> {
        let record =
            MergedSnapshotRecord::decode(bytes).map_err(|error| undecodable(table, &error))?;
        check_format(table, record.format)?;
        Ok(Self {
            id: record.id,
            input_ids: record.input_ids,
            cutoff: record.cutoff,
            rows_written: record.rows_written,
            rows_deleted: record.rows_deleted,
            outputs: record.outputs.into_iter().map(StagedFile::from).collect(),
            partition_spec: record
                .partition_spec
                .into_iter()
                .map(PartitionSpecField::from)
                .collect(),
            current_files: record.current_files,
        })
    }
}

/// The writer's hold on a merged snapshot's files while it commits them: its
/// orphan sweep keeps them. Dropping it deletes nothing, so the files of a
/// merge that did not commit are the orphan sweep's.
pub(in crate::provider) struct HeldMerge<'a> {
    files: &'a UncommittedFiles,
    snapshot_id: &'a str,
}

impl Drop for HeldMerge<'_> {
    fn drop(&mut self) {
        self.files.forget(self.snapshot_id);
    }
}

impl CayenneTableProvider {
    /// Holds `merged`'s files for its commit, once what it declares of them fits
    /// the dataset and the store holds them, or says why it refuses them.
    pub(in crate::provider) async fn hold_merged_snapshot<'a>(
        &'a self,
        merged: &'a MergedSnapshot,
    ) -> Result<std::result::Result<HeldMerge<'a>, String>> {
        let declared: BTreeMap<&str, u64> = merged
            .outputs
            .iter()
            .map(|file| (file.name.as_str(), file.size))
            .collect();
        if declared.len() != merged.outputs.len() {
            return Ok(Err("it declares one of its files twice".to_string()));
        }
        let schema = crate::stats::schema_identity(&self.table_schema());
        let mut rows = 0_u64;
        for file in &merged.outputs {
            if !is_data_file_name(&file.name) {
                return Ok(Err(format!(
                    "its file '{}' is not a data file of the dataset's directory",
                    file.name
                )));
            }
            let Some(statistics) = &file.statistics else {
                return Ok(Err(format!(
                    "its file '{}' carries no statistics",
                    file.name
                )));
            };
            if schema != Some(statistics.schema) {
                return Ok(Err(
                    "its files were written for another schema of the dataset".to_string(),
                ));
            }
            rows = rows.saturating_add(u64::try_from(statistics.rows).unwrap_or(u64::MAX));
        }
        if rows != merged.rows_written {
            return Ok(Err(format!(
                "its files hold {rows} rows, and it wrote {}",
                merged.rows_written
            )));
        }
        if let Err(error) = self.check_partition_tags(&merged.partition_spec, &merged.outputs, rows)
        {
            return Ok(Err(error.to_string()));
        }
        let uncommitted = self.uncommitted_files();
        // From here on this process's orphan sweep keeps the files.
        for file in &merged.outputs {
            uncommitted.note(
                &merged.id,
                &file.name,
                file.size,
                WrittenFileRecord {
                    e_tag: file.e_tag.clone(),
                    statistics: file.statistics.clone(),
                    partition_values: file.partition_values.clone(),
                    sketch_pending: false,
                    layout: None,
                },
            );
        }
        let held = HeldMerge {
            files: uncommitted,
            snapshot_id: &merged.id,
        };
        let missing = |reason: String| {
            HandedOutMergeSnafu {
                table: self.table_name(),
                reason,
            }
            .build()
        };
        let written = match self
            .check_staged_file_sizes(&declared, None, &missing)
            .await
        {
            Ok(written) => written,
            Err(Error::HandedOutMerge { reason, .. }) => return Ok(Err(reason)),
            Err(error) => return Err(error),
        };
        // A sweep that found a file unheld before this hold measured its age
        // against a time no later than this one, and takes only files past the
        // age floor, so it took none written within the limit of this time.
        let swept = self.swept_store_time().await?;
        let max_age_ms = i64::try_from(self.stamp_max_age().as_millis()).unwrap_or(i64::MAX);
        if !declared.is_empty()
            && written.is_none_or(|written| written.oldest_ms < swept.saturating_sub(max_age_ms))
        {
            return Ok(Err(
                "it took so long that a cleanup may have removed its files".to_string(),
            ));
        }
        Ok(Ok(held))
    }
}
