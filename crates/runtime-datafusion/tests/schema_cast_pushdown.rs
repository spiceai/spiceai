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

//! What `SchemaCastScanExec` lets the optimizer conclude about a column it casts.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, Schema, SchemaRef};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{col, is_not_null};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::ChildrenPropertiesMode;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPhase, PushedDown};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, ReplaceChildrenOptions};
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;

fn schema(types: &[DataType]) -> SchemaRef {
    let fields = types
        .iter()
        .enumerate()
        .map(|(index, data_type)| Field::new(format!("c{index}"), data_type.clone(), true))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// With `recast_columns_stay_above`, a filter stays above the cast when its column has another type
/// below it, and the other columns of the same scan keep their pushdown. Without it, each filter
/// moves below the cast.
#[test]
fn a_filter_on_a_recast_column_stays_above_only_when_asked_to() {
    let interval = DataType::Interval(IntervalUnit::DayTime);
    let columns = [
        (DataType::Int64, DataType::Int64),
        (DataType::Utf8View, DataType::Utf8View),
        (DataType::Utf8, DataType::Utf8View),
        (DataType::Float16, DataType::Float32),
        (interval, DataType::Utf8),
    ];
    let held = schema(&columns.each_ref().map(|(from, _)| from.clone()));
    let read = schema(&columns.each_ref().map(|(_, to)| to.clone()));
    let cast = || {
        let input = Arc::new(EmptyExec::new(Arc::clone(&held)));
        SchemaCastScanExec::new(input, Arc::clone(&read))
    };
    let strict: Arc<dyn ExecutionPlan> = Arc::new(cast().recast_columns_stay_above());
    let rebuilt = Arc::clone(&strict)
        .replace_children(
            vec![Arc::new(EmptyExec::new(Arc::clone(&held)))],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .expect("the cast is rebuilt");

    let plans: [(&dyn ExecutionPlan, _); 3] = [
        (&cast(), [true; 5]),
        (strict.as_ref(), [true, true, false, false, false]),
        (rebuilt.as_ref(), [true, true, false, false, false]),
    ];
    for (plan, expected) in plans {
        let filters = read
            .fields()
            .iter()
            .map(|field| {
                is_not_null(col(field.name(), &read).expect("the column exists"))
                    .expect("a valid filter")
            })
            .collect();
        let described = plan
            .gather_filters_for_pushdown(FilterPushdownPhase::Pre, filters, &ConfigOptions::new())
            .expect("the filters are described");
        let [forwarded] = &described.parent_filters()[..] else {
            panic!("the cast has one input");
        };
        let forwarded: Vec<bool> = forwarded
            .iter()
            .map(|filter| matches!(filter.discriminant, PushedDown::Yes))
            .collect();
        assert_eq!(forwarded, expected);
    }
}

/// Equal values of two types can have different hashes, so rows that were partitioned by one type
/// are not partitioned by the other.
#[test]
fn a_recast_column_ends_the_claim_to_the_partitioning_of_the_input() {
    for (from, to, kept) in [
        (DataType::Utf8, DataType::Utf8, true),
        (DataType::Utf8, DataType::Utf8View, false),
    ] {
        let held = schema(&[from, DataType::Int64]);
        let key = col("c0", &held).expect("the column exists");
        let input = RepartitionExec::try_new(
            Arc::new(EmptyExec::new(held)),
            Partitioning::Hash(vec![key], 3),
        )
        .expect("the input is partitioned");
        let cast = SchemaCastScanExec::new(Arc::new(input), schema(&[to, DataType::Int64]))
            .recast_columns_stay_above();
        let partitioning = cast.properties().output_partitioning();
        assert_eq!(partitioning.partition_count(), 3);
        assert_eq!(matches!(partitioning, Partitioning::Hash(..)), kept);
    }
}
