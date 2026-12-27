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

//! A swap of committed data files for files that hold the same rows, written
//! by an instance that does not write the dataset: what it declares, how it
//! is sent, and the writer's hold on the files it adds while the swap commits.

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message;

use super::{
    DictionaryColumnRecord, DictionaryColumnsRecord, PartitionSpecFieldRecord,
    PartitionValuesRecord, RecordedStatisticsRecord, StagedFile, StagedFileRecord,
};
use crate::metadata::{DictionaryColumn, PartitionSpecField, RecordedFileStatistics};
use crate::provider::table::CayenneTableProvider;
use crate::provider::uncommitted_files::{UncommittedFiles, WrittenFileRecord};
use crate::provider::{Error, ReplacedFilesConflictSnafu, ReplacedFilesRefusedSnafu, Result};

/// Committed data files of a keyless dataset, and the files that take their
/// place: the same rows, merged into fewer files by any instance that reads
/// the dataset. Only [`CayenneTableProvider::commit_replaced_files`], on the
/// instance that writes the dataset, makes the swap part of the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacedFiles {
    /// The key the outputs were written under. The writer holds them under it
    /// while the swap commits.
    pub write_key: String,
    /// The files the swap takes out, each as the snapshot names it, with its
    /// size in bytes.
    pub inputs: Vec<(String, u64)>,
    /// The files that take their place, declared as a staged batch's are.
    pub outputs: Vec<StagedFile>,
    /// The partition key the outputs are tagged under, empty for none.
    pub partition_spec: Vec<PartitionSpecField>,
}

/// The format of an encoded [`ReplacedFiles`] this build writes and reads.
const REPLACED_FILES_FORMAT: u32 = 1;

/// A [`ReplacedFiles`] on the wire. Numbered fields are a contract between
/// the instances that share a dataset. A replacement is declared as a staged
/// batch declares a file.
#[derive(Clone, PartialEq, Message)]
struct ReplacedFilesRecord {
    #[prost(uint32, tag = "1")]
    format: u32,
    #[prost(string, tag = "2")]
    write_key: String,
    #[prost(message, repeated, tag = "3")]
    inputs: Vec<ReplacedFileRecord>,
    #[prost(message, repeated, tag = "4")]
    outputs: Vec<StagedFileRecord>,
    #[prost(message, repeated, tag = "5")]
    partition_spec: Vec<PartitionSpecFieldRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct ReplacedFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    size: u64,
}

impl ReplacedFiles {
    /// The swap as bytes for the instance that writes the dataset, which reads
    /// it back with [`Self::decode`].
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        ReplacedFilesRecord {
            format: REPLACED_FILES_FORMAT,
            write_key: self.write_key,
            inputs: self
                .inputs
                .into_iter()
                .map(|(name, size)| ReplacedFileRecord { name, size })
                .collect(),
            outputs: self
                .outputs
                .into_iter()
                .map(|file| StagedFileRecord {
                    name: file.name,
                    size: file.size,
                    e_tag: file.e_tag,
                    statistics: file.statistics.map(|statistics| RecordedStatisticsRecord {
                        rows: statistics.rows,
                        blob: statistics.blob,
                        schema: statistics.schema,
                        dictionary_columns: statistics.dictionary_columns.map(|columns| {
                            DictionaryColumnsRecord {
                                columns: columns
                                    .into_iter()
                                    .map(|column| DictionaryColumnRecord {
                                        name: column.name,
                                        max_values: column.max_values,
                                    })
                                    .collect(),
                            }
                        }),
                    }),
                    partition_values: file
                        .partition_values
                        .map(|values| PartitionValuesRecord { values }),
                })
                .collect(),
            partition_spec: self
                .partition_spec
                .into_iter()
                .map(|field| PartitionSpecFieldRecord {
                    name: field.name,
                    expression: field.expression,
                    column: field.column,
                })
                .collect(),
        }
        .encode_to_vec()
    }

    /// Read a swap [`Self::encode`] wrote, for this instance to commit to
    /// dataset `table`.
    ///
    /// # Errors
    ///
    /// [`Error::ReplacedFilesRefused`] for bytes that are not an encoded swap,
    /// or one of a format this build cannot read.
    pub fn decode(table: &str, bytes: &[u8]) -> Result<Self> {
        let refused = |reason: String| ReplacedFilesRefusedSnafu { table, reason }.build();
        let record = ReplacedFilesRecord::decode(bytes)
            .map_err(|error| refused(format!("it is not an encoded swap of files: {error}")))?;
        if record.format != REPLACED_FILES_FORMAT {
            return Err(refused(format!(
                "it has format {}, which this version of Spice cannot read",
                record.format
            )));
        }
        Ok(Self {
            write_key: record.write_key,
            inputs: record
                .inputs
                .into_iter()
                .map(|file| (file.name, file.size))
                .collect(),
            outputs: record
                .outputs
                .into_iter()
                .map(|file| StagedFile {
                    name: file.name,
                    size: file.size,
                    e_tag: file.e_tag,
                    statistics: file.statistics.map(|statistics| RecordedFileStatistics {
                        rows: statistics.rows,
                        blob: statistics.blob,
                        schema: statistics.schema,
                        dictionary_columns: statistics.dictionary_columns.map(|record| {
                            record
                                .columns
                                .into_iter()
                                .map(|column| DictionaryColumn {
                                    name: column.name,
                                    max_values: column.max_values,
                                })
                                .collect()
                        }),
                    }),
                    partition_values: file.partition_values.map(|record| record.values),
                })
                .collect(),
            partition_spec: record
                .partition_spec
                .into_iter()
                .map(|field| PartitionSpecField {
                    name: field.name,
                    expression: field.expression,
                    column: field.column,
                })
                .collect(),
        })
    }
}

/// The writer's hold on a swap's outputs under its write key: while it lasts
/// the orphan sweep keeps them. Dropping it ends the hold and deletes nothing,
/// so a resend of the swap finds the key free and outputs no commit named are
/// left to the orphan sweep.
pub(in crate::provider) struct HeldOutputs {
    files: Arc<UncommittedFiles>,
    write_key: String,
    /// The rows the outputs hold, by the statistics they were declared with.
    pub(in crate::provider) rows: u64,
    /// Why an orphan sweep may have taken an output before the hold began,
    /// when the store wrote one too long before the latest sweep's time.
    pub(in crate::provider) swept: Option<String>,
}

impl Drop for HeldOutputs {
    fn drop(&mut self) {
        self.files.end_final_key_write(&self.write_key);
    }
}

impl CayenneTableProvider {
    /// Check what `swap` declares of its outputs against the dataset and the
    /// store, and hold them for its commit. Nothing here reads the snapshot:
    /// whether the inputs are still its files is decided under the commit's
    /// locks.
    pub(in crate::provider) async fn hold_replaced_outputs(
        &self,
        swap: &ReplacedFiles,
    ) -> Result<HeldOutputs> {
        let table = self.table_name();
        let refused = |reason: String| ReplacedFilesRefusedSnafu { table, reason }.build();
        self.ensure_stages_files().map_err(|error| match error {
            Error::StagedAppendUnsupported { reason, .. } => refused(reason.to_string()),
            other => other,
        })?;
        if let Some(file) = swap
            .outputs
            .iter()
            .find(|file| !super::is_data_file_name(&file.name))
        {
            return Err(refused(format!(
                "its file '{}' is not a data file of the dataset's directory",
                file.name
            )));
        }
        let declared: BTreeMap<&str, u64> = swap
            .outputs
            .iter()
            .map(|file| (file.name.as_str(), file.size))
            .collect();
        let mut recorded = Vec::with_capacity(swap.outputs.len());
        for file in &swap.outputs {
            let Some(statistics) = &file.statistics else {
                return Err(refused(format!(
                    "its file '{}' carries no statistics",
                    file.name
                )));
            };
            recorded.push(statistics);
        }
        let Some(rows) = recorded.iter().try_fold(0_u64, |total, statistics| {
            total.checked_add(u64::try_from(statistics.rows).ok()?)
        }) else {
            return Err(refused(
                "its files' statistics do not count their rows".to_string(),
            ));
        };
        // Statistics recorded for another schema mean the dataset's schema
        // changed after the files were merged: merged again, their rows may fit.
        if crate::stats::schema_identity(&self.table_schema())
            .is_some_and(|identity| recorded.iter().any(|file| file.schema != identity))
        {
            return Err(ReplacedFilesConflictSnafu {
                table,
                reason: "its files' statistics are not for the dataset's current schema",
            }
            .build());
        }
        self.check_partition_tags(&swap.partition_spec, &swap.outputs, rows)
            .map_err(|error| match error {
                Error::StagedBatchConflict { reason, .. } => {
                    ReplacedFilesConflictSnafu { table, reason }.build()
                }
                Error::StagedBatchRefused { reason, .. } => refused(reason),
                other => other,
            })?;

        let uncommitted = self.uncommitted_files_shared();
        if uncommitted.final_key_directory(&swap.write_key).is_some() {
            return Err(refused(
                "its write key is held by another write of this instance".to_string(),
            ));
        }
        // From now on this process holds the outputs, so its orphan sweep keeps
        // them until the swap is answered.
        uncommitted.begin_final_key_write(&swap.write_key, &self.get_current_snapshot_id(), None);
        let mut held = HeldOutputs {
            files: Arc::clone(&uncommitted),
            write_key: swap.write_key.clone(),
            rows,
            swept: None,
        };
        for file in &swap.outputs {
            uncommitted.note(
                &swap.write_key,
                &file.name,
                file.size,
                WrittenFileRecord {
                    e_tag: file.e_tag.clone(),
                    statistics: file.statistics.clone(),
                    partition_values: file.partition_values.clone(),
                    // The outputs hold rows the dataset's sketches already count.
                    sketch_pending: false,
                },
            );
        }
        // The swap takes committed rows out, so each output is read from the
        // store: a swap that named a missing file would lose the rows of its
        // inputs.
        let written = self
            .check_staged_file_sizes(&declared, None, &refused)
            .await?;
        // A sweep that found an output unnamed and unheld before the hold began
        // measured its age against a time no later than this one, and takes
        // only a file older than the sweep's age floor. An output the store
        // wrote within the limit of that time is one no such sweep took.
        let swept = self.swept_store_time().await?;
        let max_age = self.stamp_max_age();
        let max_age_ms = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
        if written.is_none_or(|written| written.oldest_ms < swept.saturating_sub(max_age_ms)) {
            held.swept = Some(format!(
                "a file of it was written more than {} minutes before the dataset's latest \
                 cleanup of files no commit names, so the cleanup may have removed it; merge the \
                 dataset's current files again",
                max_age.as_secs() / 60
            ));
        }
        Ok(held)
    }
}
