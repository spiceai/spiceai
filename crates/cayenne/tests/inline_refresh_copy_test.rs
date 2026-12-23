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

//! Reading the inline entries above a sequence number allocates for those
//! entries, not for the backlog below them.

use crate::allocated_bytes;
use crate::common;
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, InlinedData, VortexConfig};
use cayenne::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use std::sync::Arc;

const PAYLOAD_BYTES: usize = 64 * 1024;
const BACKLOG: i64 = 64;

fn row(entry: &InlinedData) -> (i64, &str, &[u8]) {
    (entry.sequence_number, &entry.inlined_id, &entry.data_ipc)
}

#[tokio::test]
async fn entries_above_a_sequence_are_read_without_copying_the_backlog() {
    common::require_process_per_test(
        "this test measures the process's allocations through a counting global allocator",
    );
    // No checkpoint is due within the commits below, so none allocates during
    // the measured read.
    let config = NativeCatalogConfig {
        checkpoint_after_batches: usize::MAX,
        ..NativeCatalogConfig::default()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::create_with_config(store, Path::from("catalog"), config)
        .await
        .expect("create the catalog");
    let table_id = catalog
        .create_table(CreateTableOptions {
            table_name: "logs".to_string(),
            schema: Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
            ])),
            primary_key: vec![],
            on_conflict: None,
            base_path: "s3://bucket/v1/datasets/logs/data".to_string(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create table");
    // A write of one entry and a write of two, committed in the reverse of their
    // sequence order so the read has to sort them, then the backlog below them.
    for sequence in [BACKLOG + 2, BACKLOG + 1, BACKLOG + 1]
        .into_iter()
        .chain(1..=BACKLOG)
    {
        catalog
            .add_inlined_data(InlinedData {
                inlined_id: String::new(),
                table_id: table_id.clone(),
                partition_key: None,
                data_ipc: vec![u8::try_from(sequence).expect("small"); PAYLOAD_BYTES],
                encoding: cayenne::inline_payload::Encoding::ArrowIpc,
                record_count: 1,
                sequence_number: sequence,
                created_at: String::new(),
            })
            .await
            .expect("commit an entry");
    }
    let all = catalog.get_inlined_data(&table_id).await.expect("all");
    assert_eq!(i64::try_from(all.len()).expect("small"), BACKLOG + 3);

    let before = allocated_bytes();
    let above = catalog
        .get_inlined_data_above_sequence(&table_id, BACKLOG)
        .await
        .expect("entries above the backlog");
    let allocated = allocated_bytes() - before;

    assert_eq!(
        above.iter().map(row).collect::<Vec<_>>(),
        all.iter()
            .filter(|entry| entry.sequence_number > BACKLOG)
            .map(row)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        above
            .iter()
            .map(|entry| entry.sequence_number)
            .collect::<Vec<_>>(),
        [BACKLOG + 1, BACKLOG + 1, BACKLOG + 2]
    );
    assert!(
        allocated < 2 * above.len() * PAYLOAD_BYTES,
        "reading {} entries of {PAYLOAD_BYTES} bytes above a backlog of {BACKLOG} allocated {allocated} bytes",
        above.len()
    );
}
