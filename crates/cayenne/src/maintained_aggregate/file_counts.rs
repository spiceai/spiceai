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

//! An append-only maintained COUNT(*) view scoped to an immutable file.
//! Batches are positive deltas. A file leaving a scan retracts all its groups
//! at once, without a per-row index or a table-wide freshness epoch.

use arrow::array::AsArray;
use arrow_schema::Field;

use super::{
    AggregateAccumulator, Arc, DataType, MaintainedAggregateExpr, MaintainedAggregateFunction,
    MaintainedAggregateSpec, MaintainedAggregateView, RecordBatch, ScalarValue, Schema, SchemaRef,
};

pub(crate) struct FileCounts {
    view: MaintainedAggregateView,
    output: SchemaRef,
    remaining: usize,
    budget: usize,
}

impl FileCounts {
    pub(crate) fn new(columns: &[String; 2], budget: usize) -> Option<Self> {
        let spec = MaintainedAggregateSpec {
            group_by: columns.to_vec(),
            aggregates: vec![MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Count,
                column: None,
            }],
            filter: None,
        };
        let mut fields = columns
            .each_ref()
            .map(|name| Field::new(name, DataType::Utf8, true))
            .to_vec();
        let view =
            MaintainedAggregateView::try_new(&spec, &Arc::new(Schema::new(fields.clone()))).ok()?;
        fields.push(Field::new("count", DataType::Int64, false));
        Some(Self {
            view,
            output: Arc::new(Schema::new(fields)),
            remaining: budget,
            budget,
        })
    }

    /// Borrow the strings while counting a batch. Only distinct keys need
    /// owned scalars. On any refusal the caller discards the entire view.
    pub(crate) fn append(&mut self, batch: &RecordBatch) -> Option<()> {
        let column = |index| batch.column_by_name(self.output.field(index).name());
        let (a, b) = (column(0)?, column(1)?);
        // A writer may supply either Arrow string representation, independently
        // for each column. Borrow the strings in both cases.
        match (a.data_type(), b.data_type()) {
            (DataType::Utf8, DataType::Utf8) => self.add_pairs(
                a.as_string_opt::<i32>()?
                    .iter()
                    .zip(b.as_string_opt::<i32>()?.iter()),
            ),
            (DataType::Utf8, DataType::Utf8View) => self.add_pairs(
                a.as_string_opt::<i32>()?
                    .iter()
                    .zip(b.as_string_view_opt()?.iter()),
            ),
            (DataType::Utf8View, DataType::Utf8) => self.add_pairs(
                a.as_string_view_opt()?
                    .iter()
                    .zip(b.as_string_opt::<i32>()?.iter()),
            ),
            (DataType::Utf8View, DataType::Utf8View) => self.add_pairs(
                a.as_string_view_opt()?
                    .iter()
                    .zip(b.as_string_view_opt()?.iter()),
            ),
            _ => None,
        }
    }

    fn add_pairs<'a>(
        &mut self,
        pairs: impl Iterator<Item = (Option<&'a str>, Option<&'a str>)>,
    ) -> Option<()> {
        let mut delta = datafusion_common::HashMap::<_, _>::default();
        let limit = self.remaining / Self::GROUP_BYTES + self.view.groups.ids.len();
        for pair in pairs {
            let count = delta.entry(pair).or_insert(0_i64);
            *count = count.checked_add(1)?;
            if delta.len() > limit {
                return None;
            }
        }
        for ((a, b), count) in delta {
            let bytes = a.map_or(0, str::len).checked_add(b.map_or(0, str::len))?;
            if bytes > self.budget {
                return None;
            }
            let key = vec![
                ScalarValue::Utf8(a.map(str::to_owned)),
                ScalarValue::Utf8(b.map(str::to_owned)),
            ];
            let id = if let Some(&id) = self.view.groups.ids.get(&key) {
                id
            } else {
                // The id map and the accumulator slots each own a key.
                self.remaining = self
                    .remaining
                    .checked_sub(Self::GROUP_BYTES + bytes.checked_mul(2)?)?;
                self.view.groups.id_for(key, &self.view.spec).ok()?
            };
            let group = self.view.groups.get_mut(id)?;
            let [AggregateAccumulator::CountAll { value }] = group.aggregates.as_mut_slice() else {
                return None;
            };
            *value = value.checked_add(count)?;
            group.rows = u64::try_from(*value).ok()?;
        }
        Some(())
    }

    // Two pairs of scalars, the accumulator, and hash table and vector space.
    const GROUP_BYTES: usize =
        4 * size_of::<ScalarValue>() + size_of::<AggregateAccumulator>() + 256;

    pub(crate) fn finish(self) -> Option<RecordBatch> {
        self.view.materialize(self.output).ok()?
    }
}
