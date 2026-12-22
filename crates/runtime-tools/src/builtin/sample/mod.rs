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

use std::{
    fmt::{Display, Formatter},
    sync::Arc,
};

use arrow::array::RecordBatch;
use distinct::DistinctColumnsParams;
use random::RandomSampleParams;
use runtime_query_engine::query_engine::QueryEngine;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use top_samples::TopSamplesParams;

pub mod distinct;
pub mod random;
pub mod tool;
pub mod top_samples;

pub trait SampleFrom: Send + Sync {
    /// Given the parameters for sampling data, return a [`RecordBatch`] with the sampled data.
    fn sample(
        &self,
        df: Arc<dyn QueryEngine>,
    ) -> impl std::future::Future<
        Output = Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>>,
    > + Send;
}

#[derive(Debug, Clone, JsonSchema, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum SampleTableMethod {
    #[serde(rename = "distinct")]
    DistinctColumns,

    #[serde(rename = "random")]
    RandomSample,

    #[serde(rename = "top_n")]
    TopNSample,
}

impl SampleTableMethod {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            SampleTableMethod::DistinctColumns => "sample_distinct_columns",
            SampleTableMethod::RandomSample => "random_sample",
            SampleTableMethod::TopNSample => "top_n_sample",
        }
    }

    #[must_use]
    pub fn description(&self) -> &str {
        match self {
            SampleTableMethod::DistinctColumns => {
                "Return up to `limit` real rows from `dataset`, chosen so the distinct values of its columns show up: for each sampled column, one stored row per distinct value (smallest values first, taking the columns in turn), then other rows to fill `limit`. Every row is a whole record as stored, so the values in a row belong together. Use this to see the values and cardinality of columns without writing SQL. `cols` limits which columns' distinct values are surfaced (every row still has all columns); each must be a column of `dataset`, and an unknown name is an error. Returns `{\"columns\": [...], \"rows\": [[...], ...]}`, at most 100 rows."
            }
            SampleTableMethod::RandomSample => {
                "Return `limit` rows drawn uniformly at random from `dataset` (from its first 1,000,000 rows when it has more); each call draws a new sample. Use this to inspect representative example data when realistic row content is needed but no particular ordering or distinctness is required. Returns `{\"columns\": [...], \"rows\": [[...], ...]}`, at most 100 rows."
            }
            SampleTableMethod::TopNSample => {
                "Return the first `limit` rows from `dataset` after applying `order_by`. Use this to inspect the largest, smallest, newest, or oldest rows by a single column. `order_by` must be a single column reference, optionally followed by `ASC` or `DESC` (e.g. `created_at DESC`); reserved-keyword column names are accepted. Returns `{\"columns\": [...], \"rows\": [[...], ...]}`, at most 100 rows."
            }
        }
    }

    /// For the given method, attempt to parse the arguments into the appropriate [`SampleTableParams`].
    pub fn parse_args(&self, args: &str) -> Result<SampleTableParams, serde_json::Error> {
        match self {
            SampleTableMethod::DistinctColumns => Ok(SampleTableParams::DistinctColumns(
                serde_json::from_str(args)?,
            )),
            SampleTableMethod::RandomSample => {
                Ok(SampleTableParams::RandomSample(serde_json::from_str(args)?))
            }
            SampleTableMethod::TopNSample => {
                Ok(SampleTableParams::TopNSample(serde_json::from_str(args)?))
            }
        }
    }
}

/// The unique parameters for sampling data for a given [`SampleTableMethod`] tool.
#[derive(Debug, Clone, JsonSchema, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SampleTableParams {
    TopNSample(TopSamplesParams),
    DistinctColumns(DistinctColumnsParams),
    RandomSample(RandomSampleParams),
}

impl From<&SampleTableParams> for SampleTableMethod {
    fn from(params: &SampleTableParams) -> Self {
        match params {
            SampleTableParams::DistinctColumns(_) => SampleTableMethod::DistinctColumns,
            SampleTableParams::RandomSample(_) => SampleTableMethod::RandomSample,
            SampleTableParams::TopNSample(_) => SampleTableMethod::TopNSample,
        }
    }
}

impl SampleTableParams {
    /// These parameters, sampling at most `max_rows` rows.
    #[must_use]
    pub fn with_row_limit(mut self, max_rows: usize) -> Self {
        let limit = match &mut self {
            SampleTableParams::DistinctColumns(params) => &mut params.limit,
            SampleTableParams::RandomSample(params) => &mut params.limit,
            SampleTableParams::TopNSample(params) => &mut params.limit,
        };
        *limit = (*limit).min(max_rows);
        self
    }

    #[must_use]
    pub fn dataset(&self) -> &str {
        match self {
            SampleTableParams::DistinctColumns(params) => &params.tbl,
            SampleTableParams::RandomSample(params) => &params.tbl,
            SampleTableParams::TopNSample(params) => &params.tbl,
        }
    }
}

impl Display for SampleTableParams {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            SampleTableParams::DistinctColumns(params) => write!(f, "DistinctColumns({params})"),
            SampleTableParams::RandomSample(params) => write!(f, "RandomSample({params})"),
            SampleTableParams::TopNSample(params) => write!(f, "TopNSample({params})"),
        }
    }
}

impl SampleFrom for SampleTableParams {
    async fn sample(
        &self,
        df: Arc<dyn QueryEngine>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        match self {
            SampleTableParams::DistinctColumns(params) => params.sample(df).await,
            SampleTableParams::RandomSample(params) => params.sample(df).await,
            SampleTableParams::TopNSample(params) => params.sample(df).await,
        }
    }
}
