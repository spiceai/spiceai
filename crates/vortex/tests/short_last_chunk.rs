/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! A batch of a scan holds the memory of its own rows, also where the last chunk of a file is
//! shorter than the others.

use std::fmt::Write;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasource::PartitionedFile;
use object_store::memory::InMemory;
use roaring::RoaringTreemap;
use rstest::rstest;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::scan::selection::Selection;
use vortex::session::VortexSession;
use vortex_datafusion::{VortexAccessPlan, VortexAccessPlanProvider, VortexFormat};

/// What one value of `payload` holds.
const PAYLOAD_BYTES: usize = 256;
/// What a row holds in Arrow: an `id`, a payload and its offset.
const ROW_BYTES: usize = 8 + PAYLOAD_BYTES + 4;

/// `rows` rows whose payloads do not compress away.
fn rows_batch(rows: i64) -> RecordBatch {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let payloads = (0..rows).map(|_| {
        let mut payload = String::with_capacity(PAYLOAD_BYTES);
        while payload.len() < PAYLOAD_BYTES {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            write!(payload, "{state:016x}").expect("writing to a string");
        }
        payload
    });
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows)),
            Arc::new(StringArray::from_iter_values(payloads)),
        ],
    )
    .expect("the columns match the schema")
}

/// Names every row of a file, as an index does for a predicate that all of them satisfy.
#[derive(Debug)]
struct EveryRow(RoaringTreemap);

impl VortexAccessPlanProvider for EveryRow {
    fn access_plan_for_file(&self, _: &PartitionedFile) -> Option<Arc<VortexAccessPlan>> {
        let rows = Selection::IncludeRoaring(self.0.clone());
        Some(Arc::new(VortexAccessPlan::default().with_selection(rows)))
    }
}

/// A table `t` over one file of `rows` rows.
async fn table(rows: i64, named: bool) -> anyhow::Result<SessionContext> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(8_192);
    let ctx = SessionContext::new_with_config(config);
    ctx.register_object_store(&Url::try_from("file://")?, Arc::new(InMemory::new()));
    let batch = rows_batch(rows);
    let mut format = VortexFormat::new(VortexSession::default());
    if named {
        let every_row = EveryRow((0..u64::try_from(rows)?).collect());
        format = format.with_access_plan_provider(Arc::new(every_row));
    }
    let listing = ListingTableConfig::new(ListingTableUrl::parse("file:///data/")?)
        .with_listing_options(ListingOptions::new(Arc::new(format)).with_file_extension(".vortex"))
        .with_schema(batch.schema());
    ctx.register_table("t", Arc::new(ListingTable::try_new(listing)?))?;
    ctx.register_batch("source", batch)?;
    ctx.sql("INSERT INTO t SELECT * FROM source")
        .await?
        .collect()
        .await?;
    Ok(ctx)
}

/// An operator that holds a batch reserves `get_array_memory_size` of it, so a batch that shares
/// its buffers with the next one is charged for both.
#[rstest]
#[tokio::test]
async fn a_batch_counts_only_its_own_rows(
    #[values(false, true)] named: bool,
) -> anyhow::Result<()> {
    // Every chunk but the last holds 8,192 rows.
    for (rows, sizes) in [
        (16_000, vec![8_192, 7_808]),
        (16_384, vec![8_192, 8_192]),
        (24_000, vec![8_192, 8_192, 7_616]),
    ] {
        let batches = table(rows, named)
            .await?
            .sql("SELECT id, payload FROM t")
            .await?
            .collect()
            .await?;

        let scanned = batches.iter().map(RecordBatch::num_rows);
        assert_eq!(scanned.collect::<Vec<_>>(), sizes, "{rows} rows");
        for batch in &batches {
            let counted = batch.get_array_memory_size();
            let own = batch.num_rows() * ROW_BYTES;
            assert!(
                counted <= own + 1_024,
                "{rows} rows: a batch of {} rows counts {counted} bytes and holds {own}",
                batch.num_rows(),
            );
        }
        let source = rows_batch(rows);
        assert_eq!(
            concat_batches(&source.schema(), &batches)?,
            source,
            "{rows} rows"
        );
    }
    Ok(())
}
