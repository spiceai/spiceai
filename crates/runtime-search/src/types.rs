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

use std::{collections::BTreeMap, collections::HashMap, fmt::Display};

use arrow::error::ArrowError;
use arrow_tools::format::to_markdown_documents;
use datafusion::common::TableReference;
use futures::StreamExt;
use itertools::Itertools;
use search::aggregation::AggregationResult;
use search::collect_batches;
use search::ordered_object::OrderedJsonObject;
use search::{SEARCH_SCORE_COLUMN_NAME, aggregation::Error as SearchError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use snafu::ResultExt;

use crate::error::{Result, SearchAggregationSnafu};

pub type ModelKey = String;
pub type VectorSearchResult = HashMap<TableReference, AggregationResult>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Match {
    /// The matches for this result
    // Written in the dataset's column order, each column's values in the order of the searches
    // that found them, the same for every row and every call.
    #[cfg_attr(feature = "openapi", schema(value_type = HashMap<String, Vec<Value>>))]
    matches: OrderedJsonObject<Vec<Value>>,

    /// Addditional data from the `dataset` requested by the user.
    // Written in the order the request lists the columns.
    #[serde(skip_serializing_if = "OrderedJsonObject::is_empty")]
    #[cfg_attr(feature = "openapi", schema(value_type = HashMap<String, Value>))]
    data: OrderedJsonObject,

    /// Primary key(s) identifying the matched item in the dataset
    // Written in primary-key column order, the same for every row and every call.
    #[serde(skip_serializing_if = "OrderedJsonObject::is_empty")]
    #[cfg_attr(feature = "openapi", schema(value_type = HashMap<String, Value>))]
    primary_key: OrderedJsonObject,

    /// The similarity of the match to the query
    #[serde(rename = "_score")]
    score: f64,

    /// The name of the dataset where the match was found
    dataset: String,

    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub metadata: HashMap<String, serde_json::Value>,
}

impl Match {
    #[must_use]
    pub fn score(&self) -> f64 {
        self.score
    }

    #[must_use]
    pub fn dataset(&self) -> &str {
        &self.dataset
    }

    #[must_use]
    pub fn primary_key(&self) -> &OrderedJsonObject {
        &self.primary_key
    }

    #[must_use]
    pub fn metadata(&self) -> &HashMap<String, serde_json::Value> {
        &self.metadata
    }
}

pub async fn to_pretty(agg: AggregationResult) -> Result<impl Display, ArrowError> {
    // Add primary keys, 'score' & additional data columns to the document header.
    let header_fields = [
        vec![SEARCH_SCORE_COLUMN_NAME.to_string()],
        agg.primary_key.clone(),
        agg.data_columns.clone(),
    ]
    .concat();
    let rb = collect_batches(agg.data).await?;

    // For each record batch, create markdown documents for each column in `agg.matches`.
    let doc_sets: Vec<String> = agg
        .matches
        .iter()
        .map(|(derived_from, highlight_columns)| {
            highlight_columns
                .iter()
                .map(|col| {
                    to_markdown_documents(
                        rb.as_slice(),
                        col,
                        Some(derived_from.as_str()),
                        header_fields.as_slice(),
                    )
                })
                .collect::<Result<Vec<String>, ArrowError>>()
        })
        .collect::<Result<Vec<Vec<String>>, ArrowError>>()?
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .collect::<Vec<String>>();

    Ok(doc_sets.join("\n"))
}

/// Merges every dataset's matches by score, keeping at most `limit` from each dataset.
pub async fn to_matches_sorted(result: VectorSearchResult, limit: usize) -> Result<Vec<Match>> {
    let mut matches: Vec<Match> = Vec::new();
    for (a, b) in result {
        let mut o = to_matches(&a, b).await.context(SearchAggregationSnafu)?;
        matches.append(&mut o);
    }
    Ok(sort_matches(matches, limit))
}

fn sort_matches(matches: Vec<Match>, limit: usize) -> Vec<Match> {
    // Sort by score descending, then by dataset + primary key ascending for deterministic ordering on ties.
    // Serialize each primary key once, with its keys sorted by name (via BTreeMap), rather
    // than re-serializing both operands on every comparison the sort makes. Sorting by name
    // keeps the tie order the same as when the primary key was a hash map.
    let mut decorated: Vec<(String, Match)> = matches
        .into_iter()
        .map(|m| {
            let pk: BTreeMap<_, _> = m.primary_key.iter().collect();
            let pk_key = serde_json::to_string(&pk).unwrap_or_default();
            (pk_key, m)
        })
        .collect();

    decorated.sort_by(|(a_pk, a), (b_pk, b)| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.dataset.cmp(&b.dataset))
            .then_with(|| a_pk.cmp(b_pk))
    });

    let mut per_dataset: HashMap<String, usize> = HashMap::new();
    decorated
        .into_iter()
        .map(|(_, m)| m)
        .filter(|m| {
            let kept = per_dataset.entry(m.dataset.clone()).or_default();
            *kept += 1;
            *kept <= limit
        })
        .collect()
}

/// Consumes [`AggregationResult`] and converts all results to [`Match`] format.
pub async fn to_matches(
    tbl: &TableReference,
    mut result: AggregationResult,
) -> std::result::Result<Vec<Match>, SearchError> {
    let mut output = vec![];
    // Propagate any stream error rather than terminating the loop on the first
    // `Err`, which would silently return a partial (wrongly-shortened) result set.
    while let Some(item) = result.data.next().await {
        let rb = item.map_err(|source| SearchError::DatafusionError { source })?;
        let data = result.data_json(&rb)?;
        let primary_key = result.primary_key_json(&rb)?;

        // Collect the highlights for each column, in the order of `result.matches`. Each column's
        // rows hold that row's highlights, in the order of the columns they derive from.
        let matches = result
            .matches
            .iter()
            .map(|(underlying, derived_cols)| {
                let z = result
                    .columns_as_json(&rb, derived_cols)?
                    .into_iter()
                    .map(|x| x.into_values().collect_vec())
                    .collect::<Vec<_>>();
                Ok((underlying.clone(), z))
            })
            .collect::<std::result::Result<Vec<(String, Vec<Vec<Value>>)>, SearchError>>()?;

        let matches = transpose_and_convert(matches);

        let scores = result.score_values(&rb)?;
        let mut matches = data
            .into_iter()
            .zip(primary_key)
            .zip(matches)
            .zip(scores)
            .map(|(((data, primary_key), matches), score)| Match {
                score,
                data,
                dataset: tbl.to_string(),
                primary_key,
                matches,
                metadata: HashMap::new(),
            })
            .collect::<Vec<_>>();
        output.append(&mut matches);
    }

    Ok(output)
}

/// Convert a list of (column name, column values) to a per-row representation, each row's
/// columns in the order of the list.
fn transpose_and_convert(
    column_format: Vec<(String, Vec<Vec<Value>>)>,
) -> Vec<OrderedJsonObject<Vec<Value>>> {
    let max_rows = column_format
        .iter()
        .map(|(_, rows)| rows.len())
        .max()
        .unwrap_or(0);

    let mut rows: Vec<OrderedJsonObject<Vec<Value>>> = (0..max_rows)
        .map(|_| OrderedJsonObject::default())
        .collect();

    for (key, vv) in column_format {
        for (i, row_values) in vv.into_iter().enumerate() {
            if !row_values.is_empty() {
                rows[i].insert(key.clone(), row_values);
            }
        }
    }

    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_json_snapshot;
    use serde_json::Value;
    use std::collections::HashMap;

    /// Each row's members, in the order the row holds them.
    fn members(v: Vec<OrderedJsonObject<Vec<Value>>>) -> Vec<Vec<(String, Vec<Value>)>> {
        v.into_iter()
            .map(|x| x.into_iter().collect::<Vec<(String, Vec<Value>)>>())
            .collect::<Vec<_>>()
    }

    #[test]
    fn test_transpose_and_convert_single_column() {
        let column_format = vec![(
            "key1".to_string(),
            vec![
                vec![Value::String("A".into())],
                vec![Value::String("B".into())],
                vec![],
            ],
        )];

        assert_json_snapshot!(members(transpose_and_convert(column_format)));
    }

    #[test]
    fn test_transpose_and_convert_multiple_columns() {
        let column_format = vec![
            (
                "key1".to_string(),
                vec![
                    vec![Value::String("A".into())],
                    vec![Value::String("B".into())],
                    vec![],
                ],
            ),
            (
                "key2".to_string(),
                vec![
                    vec![],
                    vec![Value::String("C".into())],
                    vec![Value::String("D".into())],
                ],
            ),
        ];

        assert_json_snapshot!(members(transpose_and_convert(column_format)));
    }

    #[test]
    fn test_transpose_and_convert_all_rows_empty() {
        let column_format = vec![("key1".to_string(), vec![vec![], vec![], vec![]])];

        assert_json_snapshot!(members(transpose_and_convert(column_format)));
    }

    #[test]
    fn test_transpose_and_convert_mixed_empty_and_non_empty_rows() {
        let column_format = vec![(
            "key1".to_string(),
            vec![
                vec![Value::String("A".into())],
                vec![],
                vec![Value::String("B".into())],
            ],
        )];

        assert_json_snapshot!(members(transpose_and_convert(column_format)));
    }

    #[test]
    fn the_limit_applies_to_each_dataset() {
        let make_match = |score: f64, dataset: &str| Match {
            score,
            dataset: dataset.to_string(),
            primary_key: OrderedJsonObject::default(),
            matches: OrderedJsonObject::default(),
            data: OrderedJsonObject::default(),
            metadata: HashMap::new(),
        };
        let matches = vec![
            make_match(0.9, "high"),
            make_match(0.8, "high"),
            make_match(0.7, "high"),
            make_match(0.1, "low"),
            make_match(0.05, "low"),
        ];

        let kept = sort_matches(matches, 2)
            .into_iter()
            .map(|m| (m.dataset, m.score))
            .collect::<Vec<_>>();

        assert_eq!(
            kept,
            vec![
                ("high".to_string(), 0.9),
                ("high".to_string(), 0.8),
                ("low".to_string(), 0.1),
                ("low".to_string(), 0.05),
            ]
        );
    }

    /// `/v1/search` writes each match's `primary_key` in primary-key column order: not in the
    /// result's column order, not sorted by name, and not in the order a per-row hash map happens
    /// to iterate. The key (question, id) is in neither of the first two orders, and each of the
    /// 64 rows gets its own map, so an unordered map passes by chance with odds of 2^-64.
    #[tokio::test]
    async fn primary_key_follows_primary_key_column_order() {
        use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use std::sync::Arc;

        const ROWS: u32 = 64;
        // `id` precedes `question` in the result and by name; the primary key is (question, id).
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("question", DataType::Utf8, false),
            Field::new("subject", DataType::Utf8, false),
            Field::new("answer", DataType::Utf8, false),
            Field::new(SEARCH_SCORE_COLUMN_NAME, DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values((0..ROWS).map(i64::from))),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| format!("q{i}")),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| format!("s{i}")),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| format!("a{i}")),
                )),
                Arc::new(Float64Array::from_iter_values(
                    (0..ROWS).map(|i| 1.0 / (f64::from(i) + 1.0)),
                )),
            ],
        )
        .expect("the test batch matches its schema");
        let result = AggregationResult {
            data: Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter(vec![Ok(batch)]),
            )),
            primary_key: vec!["question".to_string(), "id".to_string()],
            data_columns: vec!["subject".to_string()],
            matches: vec![("answer".to_string(), vec!["answer".to_string()])],
        };

        let matches = to_matches(&TableReference::bare("qs"), result)
            .await
            .expect("the aggregation result converts to matches");

        assert_eq!(matches.len(), 64);
        for (i, m) in matches.iter().enumerate() {
            let json = serde_json::to_string(m).expect("a match serializes");
            let expected = format!(r#""primary_key":{{"question":"q{i}","id":{i}}}"#);
            assert!(
                json.contains(&expected),
                "row {i}: expected {expected} in {json}"
            );
        }
    }

    /// Regression test: sorting matches with composite primary keys must produce
    /// deterministic ordering regardless of `HashMap` iteration order.
    #[test]
    fn test_sort_matches_deterministic_composite_pk() {
        let make_match = |score: f64, dataset: &str, pk: Vec<(&str, Value)>| Match {
            score,
            dataset: dataset.to_string(),
            primary_key: pk.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
            matches: OrderedJsonObject::default(),
            data: OrderedJsonObject::default(),
            metadata: HashMap::new(),
        };

        // Two matches with the same score/dataset but different composite primary keys.
        // The keys are "b" and "a" — HashMap might iterate them in any order,
        // but BTreeMap-based serialization will always produce {"a":...,"b":...}.
        let m1 = make_match(
            0.9,
            "ds",
            vec![
                ("b", Value::Number(2.into())),
                ("a", Value::Number(1.into())),
            ],
        );
        let m2 = make_match(
            0.9,
            "ds",
            vec![
                ("b", Value::Number(3.into())),
                ("a", Value::Number(1.into())),
            ],
        );

        let mut matches = [m2, m1];

        // Sort multiple times to verify stability across runs
        for _ in 0..10 {
            matches.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.dataset.cmp(&b.dataset))
                    .then_with(|| {
                        let a_pk: BTreeMap<_, _> = a.primary_key.iter().collect();
                        let b_pk: BTreeMap<_, _> = b.primary_key.iter().collect();
                        let a_str = serde_json::to_string(&a_pk).unwrap_or_default();
                        let b_str = serde_json::to_string(&b_pk).unwrap_or_default();
                        a_str.cmp(&b_str)
                    })
            });

            // m1 has a=1,b=2 and m2 has a=1,b=3.
            // Serialized deterministically: {"a":1,"b":2} < {"a":1,"b":3}
            // So m1 should always come first.
            assert_eq!(
                matches[0].primary_key.get("b"),
                Some(&Value::Number(2.into())),
                "First match should have b=2 (lower composite key)"
            );
            assert_eq!(
                matches[1].primary_key.get("b"),
                Some(&Value::Number(3.into())),
                "Second match should have b=3 (higher composite key)"
            );
        }
    }
}
