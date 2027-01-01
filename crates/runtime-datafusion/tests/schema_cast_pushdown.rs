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

//! Which filters `SchemaCastScanExec` lets the optimizer move below its cast.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, Schema, SchemaRef};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{col, is_not_null};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPhase, PushedDown};
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;

fn schema(types: &[DataType]) -> SchemaRef {
    let fields = types
        .iter()
        .enumerate()
        .map(|(index, data_type)| Field::new(format!("c{index}"), data_type.clone(), true))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// A filter stays above the cast when its column compares differently below it. The other columns
/// of the same scan keep their pushdown.
#[test]
fn a_filter_stays_above_a_cast_that_changes_how_its_column_compares() {
    let text_dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let number_dictionary =
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64));
    let columns = [
        (DataType::Int64, DataType::Int64, PushedDown::Yes),
        (DataType::Utf8, DataType::Utf8View, PushedDown::Yes),
        (text_dictionary, DataType::Utf8, PushedDown::Yes),
        (DataType::Float32, DataType::Float32, PushedDown::Yes),
        (DataType::Float16, DataType::Float32, PushedDown::No),
        (
            DataType::Interval(IntervalUnit::DayTime),
            DataType::Utf8,
            PushedDown::No,
        ),
        (number_dictionary, DataType::Utf8, PushedDown::No),
        (DataType::Utf8, DataType::Int64, PushedDown::No),
    ];
    let held = schema(&columns.each_ref().map(|(from, _, _)| from.clone()));
    let read = schema(&columns.each_ref().map(|(_, to, _)| to.clone()));
    let cast = SchemaCastScanExec::new(Arc::new(EmptyExec::new(held)), Arc::clone(&read));
    let filters = read
        .fields()
        .iter()
        .map(|field| {
            is_not_null(col(field.name(), &read).expect("the column exists"))
                .expect("a valid filter")
        })
        .collect();

    let described = cast
        .gather_filters_for_pushdown(FilterPushdownPhase::Pre, filters, &ConfigOptions::new())
        .expect("the filters are described");

    let [forwarded] = &described.parent_filters()[..] else {
        panic!("the cast has one input");
    };
    assert_eq!(forwarded.len(), columns.len());
    for ((from, to, expected), forwarded) in columns.iter().zip(forwarded) {
        assert_eq!(
            matches!(forwarded.discriminant, PushedDown::Yes),
            matches!(expected, PushedDown::Yes),
            "{from} cast to {to}"
        );
    }
}
