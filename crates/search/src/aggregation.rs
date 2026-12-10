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

#![allow(clippy::missing_errors_doc)]
#![allow(clippy::missing_panics_doc)]
#![allow(clippy::doc_markdown)]

use std::sync::Arc;

use arrow::{
    array::RecordBatch,
    datatypes::{Schema, SchemaRef},
};
use async_trait::async_trait;
use datafusion::{
    common::Column,
    execution::{SendableRecordBatchStream, runtime_env::RuntimeEnv},
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use snafu::{ResultExt, Snafu};

use crate::{
    SEARCH_SCORE_COLUMN_NAME, SEARCH_VALUE_COLUMN_NAME, VectorSearchGenerationResult,
    ordered_object::OrderedJsonObject,
};

pub mod reciprocal_rank;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Generated candidate data missing required column '{col}'."))]
    CandidateMissingRequiredColumn { col: String },

    #[snafu(display("No candidates generated"))]
    NoCandidatesGenerated,

    #[snafu(display(
        "Cannot aggregate candidates from multiple sources (e.g. embedded columns of a dataset) when the dataset has no primary key."
    ))]
    NoPrimaryKey,

    #[snafu(display(
        "Generated candidates have inconsistent columns. From {:?}. And {:?}.",
        s1.fields().iter().map(|f| format!("{}: {} (nullable={})", f.name(), f.data_type(), f.is_nullable())).collect::<Vec<_>>().join(", "),
        s2.fields().iter().map(|f| format!("{}: {} (nullable={})", f.name(), f.data_type(), f.is_nullable())).collect::<Vec<_>>().join(", "),
    ))]
    InconsistentColumns { s1: SchemaRef, s2: SchemaRef },

    #[snafu(display("Failed to aggregate search results: {source}"))]
    DatafusionError {
        source: datafusion::error::DataFusionError,
    },

    #[snafu(display(
        "The resulting aggregation result is inconsistent, which is an unexpected error. {source}"
    ))]
    InconsistentAggregationResult {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl Error {
    #[must_use]
    pub fn is_user_error(&self) -> bool {
        matches!(self, Error::NoPrimaryKey)
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Standard interface for algorithms that decide how to aggregate the results from [`super::generation::CandidateGeneration::search`] into a single-ordered set.
///
/// Candidates (in `candidate_sets`) are expected to have columns as per [`super::generation::CandidateGeneration::search`] documentation. Any additional columns are expected to be common across all [`SendableRecordBatchStream`] in `candidate_sets`.
#[async_trait]
pub trait CandidateAggregation: Sync + Send {
    /// Returns the number of candidates each input should provide before aggregation.
    ///
    /// Most aggregations only need the final result limit. Algorithms that can
    /// improve recall by considering additional candidates, such as RRF, should
    /// override this while the final `limit` remains the user-visible cap.
    #[must_use]
    fn candidate_pool_size(&self, limit: usize) -> usize {
        limit
    }

    /// Consumes `generation_results` and decides how to order the underlying [`SendableRecordBatchStream`] data into a single [`SendableRecordBatchStream`].
    ///
    /// Expect `data` to be non empty, and one [`VectorSearchGenerationResult::data`] to be non-empty.
    ///
    /// `runtime` is the query engine's runtime: candidates an aggregation holds, and the plans it
    /// runs, count against its memory pool (`runtime.query.memory_limit`) as a query does.
    async fn aggregate(
        &self,
        mut data: Vec<VectorSearchGenerationResult>,
        primary_keys: Vec<Column>,
        limit: usize,
        runtime: Arc<RuntimeEnv>,
    ) -> Result<AggregationResult>;
}

/// Whether a row's JSON names a column whose value is NULL.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Nulls {
    /// The column is written as `null`.
    Written,
    /// The column is left out of the row.
    Omitted,
}

pub struct AggregationResult {
    pub data: SendableRecordBatchStream,

    /// Primary key column name(s) in `data`.
    pub primary_key: Vec<String>,

    /// Additional columns names in `data`.
    /// Note: This does not include the [`SEARCH_SCORE_COLUMN_NAME`] column.
    pub data_columns: Vec<String>,

    /// Each underlying table column searched (which may not be in `data_columns`, but the
    /// underlying table), with all the columns in `data` that derived from it, in the order a
    /// result lists them: the derived columns in the order their candidates were generated.
    ///
    /// Example
    /// ```json
    /// [
    ///   ["body", ["body_similarity", "body_fts"]]
    /// ]
    /// ```
    /// Note: `"body"` need not be in `data_columns`.
    pub matches: Vec<(String, Vec<String>)>,
}

impl std::fmt::Debug for AggregationResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregationResult")
            .field("schema", &self.data.schema())
            .field("primary_keys", &self.primary_key.as_slice())
            .field("data", &self.data_columns.as_slice())
            .field("matches", &self.matches)
            .finish_non_exhaustive()
    }
}

fn from_single_input(
    input: VectorSearchGenerationResult,
    primary_key: Vec<Column>,
) -> AggregationResult {
    let VectorSearchGenerationResult {
        data,
        derived_from: derived_column,
    } = input;

    let primary_key: Vec<_> = primary_key.into_iter().map(|c| c.flat_name()).collect();

    // Results from [`super::generation::CandidateGeneration::search`] outputs the matches as the
    // `SEARCH_VALUE_COLUMN_NAME` column, so we directly know the mapping.
    let matches = vec![(derived_column, vec![SEARCH_VALUE_COLUMN_NAME.to_string()])];

    // All remaining columns in the data are considered additional columns.
    let data_columns: Vec<_> = data
        .schema()
        .fields()
        .iter()
        .filter_map(|f| {
            if f.name() == SEARCH_SCORE_COLUMN_NAME
                || f.name() == SEARCH_VALUE_COLUMN_NAME
                || primary_key.contains(f.name())
            {
                None
            } else {
                Some(f.name().clone())
            }
        })
        .collect();

    AggregationResult {
        data,
        primary_key,
        data_columns,
        matches,
    }
}

impl AggregationResult {
    /// Orders [`Self::matches`] by the position of each searched column in `schema`, the
    /// searched table's schema, so every result lists its matches in the table's column order.
    /// A column `schema` does not name goes last, keeping the order it had.
    pub fn order_matches_by_columns_of(&mut self, schema: &Schema) {
        self.matches
            .sort_by_key(|(column, _)| schema.index_of(column).unwrap_or(usize::MAX));
    }

    /// Returns a row-based JSON representation of the primary key column(s) in a [`RecordBatch`],
    /// with each row's keys in primary-key column order. A NULL key component is written as
    /// `null`, so every row names every key column.
    pub fn primary_key_json(&self, rb: &RecordBatch) -> Result<Vec<OrderedJsonObject>> {
        Self::columns_as_rows(rb, &self.primary_key, Nulls::Written)
    }

    /// Returns a row-based JSON representation of the data columns in a [`RecordBatch`], with
    /// each row's keys in `data_columns` order.
    pub fn data_json(&self, rb: &RecordBatch) -> Result<Vec<OrderedJsonObject>> {
        self.columns_as_json(rb, &self.data_columns)
    }

    /// Returns the [`SEARCH_SCORE_COLUMN_NAME`] values from a [`RecordBatch`].
    pub fn score_values(&self, rb: &RecordBatch) -> Result<Vec<f64>> {
        let Some(scores) = rb.column_by_name(SEARCH_SCORE_COLUMN_NAME) else {
            return Err(Error::InconsistentAggregationResult {
                source: Box::from("No scores returned in search result aggregation".to_string()),
            });
        };

        if let Some(col) = scores.as_any().downcast_ref::<arrow::array::Float64Array>() {
            match col.iter().collect::<Option<Vec<f64>>>() {
                Some(v) => Ok(v),
                None => Err(Error::InconsistentAggregationResult {
                    source: Box::from(
                        "No scores returned in search result aggregation".to_string(),
                    ),
                }),
            }
        } else {
            Err(Error::InconsistentAggregationResult {
                source: Box::from("No scores returned in search result aggregation".to_string()),
            })
        }
    }

    /// Converts a subset of columns from a [`RecordBatch`] into a row-based JSON representation,
    /// with each row's keys in the order of `cols`. A NULL value is left out of its row.
    pub fn columns_as_json(
        &self,
        rb: &RecordBatch,
        cols: &[String],
    ) -> Result<Vec<OrderedJsonObject>> {
        Self::columns_as_rows(rb, cols, Nulls::Omitted)
    }

    /// Converts a subset of columns from a [`RecordBatch`] into one `M` per row. The JSON writer
    /// emits each row's keys in the order of `cols`, which an order-preserving `M` keeps.
    fn columns_as_rows<M: DeserializeOwned>(
        rb: &RecordBatch,
        cols: &[String],
        nulls: Nulls,
    ) -> Result<Vec<M>> {
        let idx = cols
            .iter()
            .filter_map(|c| {
                let (a, _) = rb.schema().column_with_name(c)?;
                Some(a)
            })
            .collect::<Vec<_>>();

        let rb = rb
            .project(idx.as_slice())
            .boxed()
            .context(InconsistentAggregationResultSnafu)?;

        let mut writer = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(nulls == Nulls::Written)
            .build::<_, arrow_json::writer::JsonArray>(Vec::new());
        writer
            .write(&rb)
            .boxed()
            .context(InconsistentAggregationResultSnafu)?;
        writer
            .finish()
            .boxed()
            .context(InconsistentAggregationResultSnafu)?;

        serde_json::from_slice(&writer.into_inner())
            .boxed()
            .context(InconsistentAggregationResultSnafu)
    }

    /// Provides a user-friendly representation of the result.
    #[must_use]
    pub fn display_json(&self) -> Value {
        json!({
            "primary_key_columns": self.primary_key,
            "additional_columns": self.data_columns,
            "queried_columns": self.matches.iter().map(|(column, _)| column).collect::<Vec<_>>()
        })
    }
}

pub fn write_to_json_string(
    data: &[RecordBatch],
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let buf = Vec::new();
    let mut writer = arrow_json::ArrayWriter::new(buf);

    writer.write_batches(data.iter().collect::<Vec<&RecordBatch>>().as_slice())?;
    writer.finish()?;

    String::from_utf8(writer.into_inner()).boxed()
}
