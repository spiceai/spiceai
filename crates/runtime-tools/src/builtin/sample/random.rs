/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::{
    fmt::{Display, Formatter},
    sync::Arc,
};

use super::SampleFrom;
use arrow::{
    array::{RecordBatch, UInt32Array},
    compute::{concat_batches, take_record_batch},
};
use arrow_schema::{ArrowError, SchemaRef};
use datafusion::common::TableReference;
use futures::StreamExt;
use runtime_query_engine::query_engine::{QueryEngine, QueryRequest};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tracing::Span;
use tracing_futures::Instrument;
use util::security::quote_table_reference;

#[derive(Debug, Clone, JsonSchema, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct RandomSampleParams {
    #[serde(rename = "dataset")]
    /// The SQL dataset to sample data from.
    pub tbl: String,
    /// The number of random rows to return.
    pub limit: usize,
}

impl Display for RandomSampleParams {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(s) => write!(f, "{s}"),
            Err(_) => Err(std::fmt::Error),
        }
    }
}

/// The most rows `random_sample` reads to draw its sample from. A dataset with more rows is
/// sampled from the first rows its scan returns, so a call's cost stays bounded.
pub const MAX_RANDOM_SAMPLE_SCAN_ROWS: usize = 1_000_000;

/// A uniform random sample of the rows offered to it, held as one-row batches (Algorithm R).
///
/// Each kept row is copied out of its batch, so the sample holds only its own rows, not the
/// batches they were read in.
struct Reservoir {
    capacity: usize,
    offered: usize,
    rows: Vec<RecordBatch>,
}

impl Reservoir {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            offered: 0,
            rows: Vec::with_capacity(capacity),
        }
    }

    fn offer(&mut self, batch: &RecordBatch) -> Result<(), ArrowError> {
        if self.capacity == 0 {
            return Ok(());
        }
        for row in 0..batch.num_rows() {
            // Row `offered` (0-based) is kept with probability capacity / (offered + 1).
            let slot = if self.rows.len() < self.capacity {
                None
            } else {
                let j = rand::random_range(0..=self.offered);
                if j >= self.capacity {
                    self.offered += 1;
                    continue;
                }
                Some(j)
            };
            let index = UInt32Array::from(vec![u32::try_from(row).map_err(|_| {
                ArrowError::ComputeError("batch has more than u32::MAX rows".to_string())
            })?]);
            let copied = take_record_batch(batch, &index)?;
            match slot {
                None => self.rows.push(copied),
                Some(j) => self.rows[j] = copied,
            }
            self.offered += 1;
        }
        Ok(())
    }

    /// The sample, in random order: the reservoir keeps its first rows in scan order.
    fn into_batch(mut self, schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
        for i in (1..self.rows.len()).rev() {
            let j = rand::random_range(0..=i);
            self.rows.swap(i, j);
        }
        concat_batches(schema, self.rows.iter())
    }
}

impl SampleFrom for RandomSampleParams {
    /// `limit` rows drawn uniformly at random from the dataset's first
    /// [`MAX_RANDOM_SAMPLE_SCAN_ROWS`] rows, a new draw on each call.
    ///
    /// The rows are drawn while the scan streams, rather than with `ORDER BY random()`, so the
    /// query is a plain bounded scan that every source can run, and memory holds only the sample.
    async fn sample(
        &self,
        df: Arc<dyn QueryEngine>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let current_span = Span::current();
        let tbl = TableReference::parse_str(self.tbl.as_str());
        let tbl_quoted = quote_table_reference(&tbl);

        async {
            let mut stream = df
                .execute_query(QueryRequest::new(format!(
                    "SELECT * FROM {tbl_quoted} LIMIT {MAX_RANDOM_SAMPLE_SCAN_ROWS}"
                )))
                .await?;
            let schema = stream.schema();
            let mut reservoir = Reservoir::new(self.limit);
            while let Some(batch) = stream.next().await {
                reservoir.offer(&batch?)?;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(reservoir.into_batch(&schema)?)
        }
        .instrument(current_span)
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::sample::SampleTableMethod;
    use arrow::array::{ArrayRef, Int64Array};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::{datasource::MemTable, execution::context::SessionContext};
    use runtime_query_engine::session::QuerySession;
    use std::collections::HashSet;

    /// `n` rows over two partitions, where `twice` is always `id * 2`.
    fn table(n: i64) -> Arc<dyn QueryEngine> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("twice", DataType::Int64, false),
        ]));
        let part = |ids: Vec<i64>| {
            let twice: Vec<i64> = ids.iter().map(|id| id * 2).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(Int64Array::from(twice)) as ArrayRef,
                ],
            )
            .expect("test batch should be valid")
        };
        let half = n / 2;
        let ctx = Arc::new(SessionContext::new());
        ctx.register_table(
            "t",
            Arc::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![
                        vec![part((1..=half).collect())],
                        vec![part((half + 1..=n).collect())],
                    ],
                )
                .expect("mem table should be valid"),
            ),
        )
        .expect("test table should register");
        Arc::new(QuerySession::new(ctx)) as Arc<dyn QueryEngine>
    }

    fn ids(batch: &RecordBatch) -> Vec<i64> {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let twice = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("twice is Int64");
        (0..batch.num_rows())
            .map(|i| {
                assert_eq!(twice.value(i), ids.value(i) * 2, "not a real row");
                ids.value(i)
            })
            .collect()
    }

    async fn sample(df: &Arc<dyn QueryEngine>, limit: usize) -> RecordBatch {
        RandomSampleParams {
            tbl: "t".to_string(),
            limit,
        }
        .sample(Arc::clone(df))
        .await
        .expect("sampling should succeed")
    }

    #[tokio::test]
    async fn draws_a_different_sample_of_real_rows_each_call() {
        let df = table(1000);
        let mut draws = HashSet::new();
        for _ in 0..5 {
            let got = ids(&sample(&df, 7).await);
            assert_eq!(got.len(), 7);
            assert_eq!(got.iter().collect::<HashSet<_>>().len(), 7, "{got:?}");
            draws.insert(got);
        }
        // Five draws of 7 from 1,000 rows all equal has probability far below 1e-60.
        assert!(
            draws.len() > 1,
            "every call returned the same rows: {draws:?}"
        );
    }

    #[tokio::test]
    async fn reaches_rows_past_the_first_ones() {
        let df = table(1000);
        let mut seen = HashSet::new();
        for _ in 0..20 {
            seen.extend(ids(&sample(&df, 10).await));
        }
        assert!(
            seen.iter().any(|id| *id > 500),
            "no row from the second partition in 200 draws: {seen:?}"
        );
    }

    #[tokio::test]
    async fn a_limit_past_the_table_returns_every_row_once_and_zero_returns_none() {
        let df = table(9);
        let mut got = ids(&sample(&df, 50).await);
        got.sort_unstable();
        assert_eq!(got, (1..=9).collect::<Vec<_>>());
        assert_eq!(sample(&df, 0).await.num_rows(), 0);
    }

    #[test]
    fn unknown_arguments_are_rejected() {
        let err = SampleTableMethod::RandomSample
            .parse_args(r#"{"dataset":"t","limit":2,"seed":1}"#)
            .expect_err("`seed` is not an argument");
        assert!(err.to_string().contains("unknown field `seed`"), "{err}");
    }
}
