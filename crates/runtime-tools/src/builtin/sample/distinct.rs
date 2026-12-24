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
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::concat_batches;
use arrow::row::{RowConverter, SortField};
use arrow_schema::{DataType, FieldRef, Schema};
use arrow_tools::record_batch::slice_memory_size;
use datafusion::common::TableReference;
use datafusion::common::{ParamValues, ScalarValue, metadata::ScalarAndMetadata};
use itertools::Itertools;
use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::{
    fmt::{Display, Formatter},
    sync::Arc,
};
use tracing::Span;
use tracing_futures::Instrument;
use util::security::{quote_sql_identifier, quote_table_reference};

use arrow::compute::concat;
use futures::{StreamExt, TryStreamExt};
use runtime_query_engine::query_engine::{QueryEngine, QueryRequest};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;

use super::SampleFrom;
use super::random::MAX_RANDOM_SAMPLE_SCAN_ROWS;
use crate::utils::{MAX_TOOL_RESULT_BYTES, collect_batches_bounded, copy_row, result_too_large};

// Max columns for parallel distinct sampling per tool call
const MAX_CONCURRENT_COLUMNS_SCANS: usize = 5;

#[derive(Debug, Clone, JsonSchema, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct DistinctColumnsParams {
    #[serde(rename = "dataset")]
    /// The SQL dataset to sample data from.
    pub tbl: String,
    /// The most rows to return.
    pub limit: usize,

    /// The columns whose distinct values the rows surface; each must be a column of `dataset`.
    /// Omit to surface every column whose values can be compared. Every row has all columns.
    pub cols: Option<Vec<String>>,
}

impl Display for DistinctColumnsParams {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(s) => write!(f, "{s}"),
            Err(_) => Err(std::fmt::Error),
        }
    }
}

impl DistinctColumnsParams {
    /// The columns whose distinct values the sample surfaces, in the order to take them.
    ///
    /// With `cols`, each name has to be a column of the dataset whose values can be compared, so
    /// a misspelled or unsupported name fails the call instead of being dropped without a word.
    fn distinct_fields(&self, schema: &Schema) -> Result<Vec<FieldRef>, String> {
        let Some(cols) = &self.cols else {
            return Ok(schema
                .fields()
                .iter()
                .filter(|field| column_supports_distinct_sampling(field))
                .cloned()
                .collect());
        };

        let unknown: Vec<&str> = cols
            .iter()
            .map(String::as_str)
            .filter(|col| schema.field_with_name(col).is_err())
            .unique()
            .collect();
        if !unknown.is_empty() {
            return Err(format!(
                "`cols` names {unknown}, which {verb} not a column of `{dataset}`, so no sample was taken. Its columns are {known}.",
                unknown = backquoted(unknown.iter().copied()),
                verb = if unknown.len() == 1 { "is" } else { "are" },
                dataset = self.tbl,
                known = backquoted(schema.fields().iter().map(|f| f.name().as_str())),
            ));
        }

        let mut fields = Vec::with_capacity(cols.len());
        for col in cols.iter().unique() {
            let (_, field) = schema
                .column_with_name(col)
                .ok_or_else(|| format!("Column `{col}` is not in `{}`.", self.tbl))?;
            if !column_supports_distinct_sampling(field) {
                return Err(format!(
                    "Column `{col}` of `{dataset}` has type {data_type}, whose distinct values cannot be sampled, so no sample was taken. Leave it out of `cols`; every returned row includes it anyway.",
                    dataset = self.tbl,
                    data_type = field.data_type(),
                ));
            }
            fields.push(Arc::new(field.clone()));
        }
        Ok(fields)
    }

    /// Up to `n` distinct values of `column`, smallest first.
    async fn distinct_values(
        df: Arc<dyn QueryEngine>,
        tbl_quoted: &str,
        column: &str,
        n: usize,
        max_bytes: usize,
    ) -> Result<ArrayRef, Box<dyn std::error::Error + Send + Sync>> {
        let col = quote_sql_identifier(column);
        let stream = df
            .execute_query(QueryRequest::new(format!(
                "SELECT DISTINCT {col} FROM {tbl_quoted} ORDER BY {col} LIMIT {n}"
            )))
            .await?;
        let columns = collect_batches_bounded(stream, max_bytes)
            .await?
            .iter()
            .map(|batch| Arc::clone(batch.column(0)))
            .collect_vec();
        let slices: Vec<&dyn arrow::array::Array> = columns.iter().map(AsRef::as_ref).collect();
        if slices.is_empty() {
            return Ok(arrow::array::new_empty_array(&DataType::Null));
        }
        concat(slices.as_slice()).boxed()
    }

    /// One stored row whose `column` holds `value`, if the dataset still has one.
    async fn row_with_value(
        df: Arc<dyn QueryEngine>,
        tbl_quoted: &str,
        projection: &str,
        column: &str,
        value: ScalarValue,
    ) -> Result<Option<RecordBatch>, Box<dyn std::error::Error + Send + Sync>> {
        let col = quote_sql_identifier(column);
        // The value is bound as a parameter rather than written into the SQL, so any value the
        // column holds matches without being rendered as a literal.
        let request = if value.is_null() {
            QueryRequest::new(format!(
                "SELECT {projection} FROM {tbl_quoted} WHERE {col} IS NULL LIMIT 1"
            ))
        } else {
            QueryRequest {
                parameters: Some(ParamValues::List(vec![ScalarAndMetadata::from(value)])),
                ..QueryRequest::new(format!(
                    "SELECT {projection} FROM {tbl_quoted} WHERE {col} = $1 LIMIT 1"
                ))
            }
        };
        let stream = df.execute_query(request).await?;
        let batches = collect_batches_bounded(stream, MAX_TOOL_RESULT_BYTES).await?;
        // The row is copied out, so it holds its own memory and not the buffers it was read in.
        batches
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .map(|batch| copy_row(batch, 0))
            .transpose()
            .boxed()
    }
}

/// The values to surface, as `(column, value)` pairs: each column's first value, then each
/// one's second, and so on, until there are `n`.
fn round_robin(values: &[ArrayRef], n: usize) -> Vec<(usize, usize)> {
    let mut picks = Vec::with_capacity(n.min(values.iter().map(|v| v.len()).sum()));
    let longest = values.iter().map(|v| v.len()).max().unwrap_or(0);
    for value_idx in 0..longest {
        for (column_idx, column_values) in values.iter().enumerate() {
            if picks.len() == n {
                return picks;
            }
            if value_idx < column_values.len() {
                picks.push((column_idx, value_idx));
            }
        }
    }
    picks
}

/// Collects distinct whole rows, up to a limit. Rows are compared by every column, so a row
/// that surfaces values of two columns is returned once.
///
/// Each kept row is a copy that holds only its own memory, and that memory, with the keys used
/// to tell rows apart, is counted against [`MAX_TOOL_RESULT_BYTES`] across all the rows kept,
/// as a read of the same rows into a result would be.
struct DistinctRows {
    limit: usize,
    // Set from the first batch. `None` when the schema has a type rows cannot be encoded for;
    // rows are then kept as given.
    converter: Option<RowConverter>,
    converter_ready: bool,
    // Two keyed hashes of each row's encoding, in place of the encoding, which is as large as
    // the row: a collision needs both to match, one chance in 2^128.
    hashers: (RandomState, RandomState),
    seen: HashSet<(u64, u64)>,
    rows: Vec<RecordBatch>,
    retained: usize,
}

impl DistinctRows {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            converter: None,
            converter_ready: false,
            hashers: (RandomState::new(), RandomState::new()),
            seen: HashSet::new(),
            rows: Vec::with_capacity(limit.min(1024)),
            retained: 0,
        }
    }

    fn is_full(&self) -> bool {
        self.rows.len() >= self.limit
    }

    /// Adds each row of `batch` not already collected, until the limit. Fails once the rows
    /// kept hold more than [`MAX_TOOL_RESULT_BYTES`].
    fn extend(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !self.converter_ready {
            self.converter_ready = true;
            self.converter = RowConverter::new(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| SortField::new(f.data_type().clone()))
                    .collect(),
            )
            .ok();
        }
        for row in 0..batch.num_rows() {
            if self.is_full() {
                return Ok(());
            }
            let mut key_bytes = 0;
            if let Some(converter) = &self.converter
                && let Ok(encoded) = converter.convert_columns(batch.slice(row, 1).columns())
            {
                let encoded = encoded.row(0);
                let key = (
                    self.hashers.0.hash_one(encoded.as_ref()),
                    self.hashers.1.hash_one(encoded.as_ref()),
                );
                key_bytes = size_of::<(u64, u64)>();
                if !self.seen.insert(key) {
                    continue;
                }
            }
            let copied = copy_row(batch, row)?;
            self.retained += slice_memory_size(&copied) + key_bytes;
            if self.retained > MAX_TOOL_RESULT_BYTES {
                return Err(result_too_large(
                    MAX_TOOL_RESULT_BYTES,
                    "Request fewer rows.",
                ));
            }
            self.rows.push(copied);
        }
        Ok(())
    }
}

fn backquoted<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.map(|name| format!("`{name}`")).join(", ")
}

impl SampleFrom for DistinctColumnsParams {
    /// Real rows that surface the distinct values of the sampled columns.
    ///
    /// Each column's distinct values are read on their own, then one stored row is fetched for
    /// each value, taking the columns in turn, and the rest of `limit` is filled with other
    /// rows. Every returned row is a row of the dataset, never values of different rows put
    /// side by side.
    async fn sample(
        &self,
        df: Arc<dyn QueryEngine>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let tbl = TableReference::parse_str(self.tbl.as_str());
        let Some(provider) = df.get_table(&tbl).await else {
            return Err("Table not found".into());
        };
        let schema = provider.schema();
        let distinct_fields = self.distinct_fields(&schema)?;

        let tbl_quoted = quote_table_reference(&tbl);
        let projection = schema
            .fields()
            .iter()
            .map(|f| quote_sql_identifier(f.name()))
            .join(", ");
        let n = self.limit;
        let current_span = Span::current();

        async {
            if n == 0 {
                // No rows are wanted; the query is only run for the schema of its result.
                let stream = df
                    .execute_query(QueryRequest::new(format!(
                        "SELECT {projection} FROM {tbl_quoted} LIMIT 0"
                    )))
                    .await?;
                return Ok(RecordBatch::new_empty(stream.schema()));
            }

            let column_max_bytes = MAX_TOOL_RESULT_BYTES / distinct_fields.len().max(1);
            // The futures are built before they are streamed, and own what they read, so the
            // stream's type names no closure over a borrowed field.
            let mut reads = Vec::with_capacity(distinct_fields.len());
            for field in &distinct_fields {
                let df = Arc::clone(&df);
                let column = field.name().clone();
                let tbl_quoted = tbl_quoted.clone();
                reads.push(async move {
                    Self::distinct_values(df, &tbl_quoted, &column, n, column_max_bytes).await
                });
            }
            let values: Vec<ArrayRef> = futures::stream::iter(reads)
                .buffered(MAX_CONCURRENT_COLUMNS_SCANS)
                .try_collect()
                .await?;

            // One lookup per distinct value, in the order to surface them. Several can return the
            // same row, so they are run a few at a time, and each result is taken as it arrives,
            // until `n` rows are collected or the values are all looked up, rather than stopping
            // after the first `n` lookups.
            let mut candidates = round_robin(&values, usize::MAX).into_iter();
            let mut rows = DistinctRows::new(n);
            while !rows.is_full() {
                let mut fetches = Vec::new();
                for (column_idx, value_idx) in candidates.by_ref().take(n - rows.rows.len()) {
                    let value = ScalarValue::try_from_array(&values[column_idx], value_idx)?;
                    let column = distinct_fields[column_idx].name().clone();
                    let df = Arc::clone(&df);
                    let tbl_quoted = tbl_quoted.clone();
                    let projection = projection.clone();
                    fetches.push(async move {
                        Self::row_with_value(df, &tbl_quoted, &projection, &column, value).await
                    });
                }
                if fetches.is_empty() {
                    break;
                }
                let mut found =
                    futures::stream::iter(fetches).buffered(MAX_CONCURRENT_COLUMNS_SCANS);
                while let Some(row) = found.next().await {
                    if let Some(row) = row? {
                        rows.extend(&row)?;
                    }
                    if rows.is_full() {
                        break;
                    }
                }
            }
            drop(values);

            // Rows to fill the sample with once the distinct values are surfaced. Rows a lookup
            // already returned, and repeats of one another, add nothing, so they are read until
            // the sample is full, up to the scan limit `random_sample` uses, and no further than
            // the sample needs. Every row returned has the schema of this query, as the lookups
            // select the same `projection`.
            if rows.is_full()
                && let Some(first) = rows.rows.first()
            {
                return concat_batches(&first.schema(), rows.rows.iter()).boxed();
            }
            let mut filler = df
                .execute_query(QueryRequest::new(format!(
                    "SELECT {projection} FROM {tbl_quoted} LIMIT {MAX_RANDOM_SAMPLE_SCAN_ROWS}"
                )))
                .await?;
            let output_schema = filler.schema();
            while !rows.is_full()
                && let Some(batch) = filler.next().await
            {
                rows.extend(&batch?)?;
            }
            concat_batches(&output_schema, rows.rows.iter()).boxed()
        }
        .instrument(current_span)
        .await
    }
}

fn column_supports_distinct_sampling(column: &arrow_schema::Field) -> bool {
    // We can only sample distinct values from types that implements SortField
    !matches!(
        column.data_type(),
        DataType::FixedSizeList(_, _)
            | DataType::List(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Dictionary(_, _)
            | DataType::Union(_, _)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::sample::SampleTableMethod;
    use arrow::array::{Array, Int64Array, StringArray};
    use arrow_schema::Field;
    use datafusion::{datasource::MemTable, execution::context::SessionContext};
    use runtime_query_engine::session::QuerySession;

    #[tokio::test]
    async fn samples_reserved_keyword_column_names() {
        let ctx = Arc::new(SessionContext::new());

        let schema = Arc::new(Schema::new(vec![
            Field::new("interval", DataType::Int64, false),
            Field::new("group", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 1])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a", "b", "a"])) as ArrayRef,
            ],
        )
        .expect("test batch should be valid");
        ctx.register_table(
            "audiences",
            Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                    .expect("mem table should be valid"),
            ),
        )
        .expect("test table should register");

        let df = Arc::new(QuerySession::new(Arc::clone(&ctx))) as Arc<dyn QueryEngine>;
        let sample = DistinctColumnsParams {
            tbl: "audiences".to_string(),
            limit: 3,
            cols: None,
        }
        .sample(Arc::clone(&df))
        .await
        .expect("sampling keyword columns should succeed");

        // Rows (1, a), (2, b), (1, a): the two distinct ones, each once.
        assert_eq!(sample.num_columns(), 2);
        assert_eq!(sample.num_rows(), 2);
    }

    fn session_with(table: &str, batches: Vec<Vec<RecordBatch>>) -> Arc<dyn QueryEngine> {
        let ctx = Arc::new(SessionContext::new());
        let schema = batches[0][0].schema();
        ctx.register_table(
            table,
            Arc::new(MemTable::try_new(schema, batches).expect("mem table should be valid")),
        )
        .expect("test table should register");
        Arc::new(QuerySession::new(ctx)) as Arc<dyn QueryEngine>
    }

    /// 40 orders over two partitions; order `id` has status `STATUSES[(id * 3) % 5]`, so a
    /// sample that put each column's values side by side would pair ids with wrong statuses.
    fn orders() -> Arc<dyn QueryEngine> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("status", DataType::Utf8, true),
        ]));
        let part = |ids: std::ops::RangeInclusive<i64>| {
            let ids: Vec<i64> = ids.collect();
            let statuses: Vec<Option<&str>> = ids.iter().map(|id| status_of(*id)).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(statuses)) as ArrayRef,
                ],
            )
            .expect("test batch should be valid")
        };
        session_with("orders", vec![vec![part(1..=20)], vec![part(21..=40)]])
    }

    fn status_of(id: i64) -> Option<&'static str> {
        const STATUSES: [&str; 5] = ["new", "paid", "shipped", "refunded", "cancelled"];
        if id == 40 {
            return None;
        }
        usize::try_from((id * 3) % 5).ok().map(|i| STATUSES[i])
    }

    fn pairs(batch: &RecordBatch) -> Vec<(i64, Option<String>)> {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("order_id is Int64");
        let statuses = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("status is Utf8");
        (0..batch.num_rows())
            .map(|i| {
                (
                    ids.value(i),
                    (!statuses.is_null(i)).then(|| statuses.value(i).to_string()),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn returns_real_rows_that_surface_every_distinct_value() {
        let df = orders();
        let sample = DistinctColumnsParams {
            tbl: "orders".to_string(),
            limit: 10,
            cols: Some(vec!["status".to_string()]),
        }
        .sample(df)
        .await
        .expect("sampling should succeed");

        let rows = pairs(&sample);
        assert_eq!(rows.len(), 10, "{rows:?}");
        for (id, status) in &rows {
            assert_eq!(
                status.as_deref(),
                status_of(*id),
                "order {id} is returned with a status it does not have: {rows:?}"
            );
        }
        let surfaced: HashSet<Option<&str>> = rows.iter().map(|(_, s)| s.as_deref()).collect();
        let expected: HashSet<Option<&str>> = (1..=40).map(status_of).collect();
        assert_eq!(surfaced, expected, "{rows:?}");
        let unique: HashSet<i64> = rows.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            unique.len(),
            rows.len(),
            "a row is returned twice: {rows:?}"
        );
    }

    #[tokio::test]
    async fn every_column_by_default_and_fewer_rows_than_the_limit_when_the_table_is_small() {
        let sample = DistinctColumnsParams {
            tbl: "orders".to_string(),
            limit: 100,
            cols: None,
        }
        .sample(orders())
        .await
        .expect("sampling should succeed");

        let rows = pairs(&sample);
        assert_eq!(rows.len(), 40, "every row once: {rows:?}");
        assert!(rows.iter().all(|(id, s)| s.as_deref() == status_of(*id)));
    }

    #[tokio::test]
    async fn an_unknown_column_in_cols_is_an_error() {
        let err = DistinctColumnsParams {
            tbl: "orders".to_string(),
            limit: 2,
            cols: Some(vec![
                "status".to_string(),
                "status\" FROM orders; DELETE FROM orders; --".to_string(),
            ]),
        }
        .sample(orders())
        .await
        .expect_err("an unknown column must fail the call");

        let message = err.to_string();
        assert!(message.contains("is not a column of `orders`"), "{message}");
        assert!(message.contains("`order_id`, `status`"), "{message}");
    }

    #[tokio::test]
    async fn values_whose_rows_repeat_do_not_use_up_the_limit() {
        // Twenty rows (1, 'a') first, then (2, 'b') and (3, 'c'): the first three values looked
        // up all return (1, 'a') or (2, 'b'), yet three distinct rows exist and fit the limit.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
        ]));
        let mut ids = vec![1_i64; 20];
        let mut tags = vec!["a"; 20];
        ids.extend([2, 3]);
        tags.extend(["b", "c"]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(tags)) as ArrayRef,
            ],
        )
        .expect("test batch should be valid");
        let df = session_with("dups", vec![vec![batch]]);

        let sample = DistinctColumnsParams {
            tbl: "dups".to_string(),
            limit: 3,
            cols: None,
        }
        .sample(df)
        .await
        .expect("sampling should succeed");

        let mut rows = pairs(&sample);
        rows.sort();
        assert_eq!(
            rows,
            vec![
                (1, Some("a".to_string())),
                (2, Some("b".to_string())),
                (3, Some("c".to_string())),
            ]
        );
    }

    #[tokio::test]
    async fn rows_past_the_result_budget_in_all_are_refused() {
        // Ten rows of 3 MB each, every `k` distinct: each lookup returns a row under the 16 MiB
        // budget, but the ten together hold 30 MB, so the sample is refused rather than built.
        let wide: Vec<String> = (0..10)
            .map(|i| format!("{}{i}", "z".repeat(3_000_000)))
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>())) as ArrayRef,
                Arc::new(StringArray::from(wide)) as ArrayRef,
            ],
        )
        .expect("test batch should be valid");
        let df = session_with("wide", vec![vec![batch]]);

        let params = |limit| DistinctColumnsParams {
            tbl: "wide".to_string(),
            limit,
            cols: Some(vec!["k".to_string()]),
        };
        let err = params(10)
            .sample(Arc::clone(&df))
            .await
            .expect_err("the rows together are over budget");
        assert!(err.to_string().contains("larger than 16 MiB"), "{err}");

        // Fewer rows fit.
        let sample = params(4).sample(df).await.expect("four rows fit");
        assert_eq!(sample.num_rows(), 4);
    }

    #[tokio::test]
    async fn rows_past_a_duplicate_heavy_prefix_fill_the_sample() {
        // Twenty rows (0, 0), then (1, 0), (0, 1) and (1, 1): the value lookups return three
        // distinct rows, and the fourth is only found by reading on past the repeats.
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let mut a = vec![0_i64; 20];
        let mut b = vec![0_i64; 20];
        a.extend([1, 0, 1]);
        b.extend([0, 1, 1]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(a)) as ArrayRef,
                Arc::new(Int64Array::from(b)) as ArrayRef,
            ],
        )
        .expect("test batch should be valid");
        let df = session_with("prefix", vec![vec![batch]]);

        let sample = DistinctColumnsParams {
            tbl: "prefix".to_string(),
            limit: 4,
            cols: None,
        }
        .sample(df)
        .await
        .expect("sampling should succeed");
        assert_eq!(sample.num_rows(), 4);
    }

    #[test]
    fn round_robin_takes_columns_in_turn() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let b: ArrayRef = Arc::new(Int64Array::from(vec![10]));
        assert_eq!(
            round_robin(&[a, b], 4),
            vec![(0, 0), (1, 0), (0, 1), (0, 2)]
        );
    }

    #[test]
    fn unknown_arguments_are_rejected() {
        let err = SampleTableMethod::DistinctColumns
            .parse_args(r#"{"dataset":"orders","limit":2,"columns":["status"]}"#)
            .expect_err("`columns` is not an argument");
        assert!(err.to_string().contains("unknown field `columns`"), "{err}");
    }
}
