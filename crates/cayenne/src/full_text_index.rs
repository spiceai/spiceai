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

//! Metastore placement and lifecycle of Cayenne full-text index runs.
//!
//! The publication contract is to upload the run first, then add its
//! [`IndexRunRecord`] in the transaction that publishes the covered data files.
//! Readers use the data snapshot and its deletion vectors to decide which
//! postings are visible. When compaction replaces some covered files, the run
//! can still serve its other files. Reclamation waits until no retained snapshot
//! can read any covered file. Reclamation therefore uses run coverage and the
//! retained snapshots, including for objects under `_fts_index/`. Uploaded
//! objects with unresolved publication outcomes must survive orphan collection.
//! Inline and memory-tier rows get persisted runs when a checkpoint writes
//! their Vortex files.

use cayenne_text_search::{EncodedRun, FullTextColumn};
use object_store::path::Path;

use crate::metadata::IndexRunRecord;

/// Create the metastore record for an uploaded full-text run.
#[must_use]
pub fn index_run_record(
    table_id: &str,
    column: &FullTextColumn<'_>,
    run: &EncodedRun,
) -> IndexRunRecord {
    IndexRunRecord {
        table_id: table_id.to_owned(),
        index_key: column.index_key(),
        run_name: run.run_name(),
        row_count: run.row_count,
        size_bytes: run.bytes.len() as u64,
    }
}

/// Object-store path of a full-text run under a table's storage root.
#[must_use]
pub fn object_path(table_root: &Path, record: &IndexRunRecord) -> Path {
    cayenne_text_search::object_path(table_root, &record.index_key, &record.run_name)
}

#[cfg(test)]
mod tests {
    use cayenne_text_search::{IndexedFile, IndexedRow, encode_run};

    use super::*;

    #[test]
    fn metastore_record_names_the_encoded_run() {
        let column = FullTextColumn {
            name: "body",
            analyzer: "example-analyzer-v1",
        };
        let run = encode_run(&[IndexedFile {
            name: "a.vortex",
            rows: &[IndexedRow {
                byte_len: 0,
                tokens: &[],
            }],
        }])
        .expect("encode one null physical row");
        let key = column.index_key();
        let run_name = run.run_name();
        let record = index_run_record("table-id", &column, &run);
        assert_eq!(
            record,
            IndexRunRecord {
                table_id: "table-id".to_owned(),
                index_key: key.clone(),
                run_name: run_name.clone(),
                row_count: 1,
                size_bytes: 72,
            }
        );
        assert_eq!(
            object_path(&Path::from("table-id"), &record).as_ref(),
            format!("table-id/_fts_index/{key}/{run_name}"),
        );
    }
}
