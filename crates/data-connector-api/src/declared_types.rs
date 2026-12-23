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

//! Applies a dataset's declared column types to a schema inferred from a sample of its values.
//!
//! A source whose records carry no types (JSON, CSV) is typed from the first records read, so
//! a column's type is only as wide as those values: `Null` for a field that was empty in all of
//! them, `Int64` for one that held only whole numbers. The type a dataset declares in
//! `columns[].type` says what later records hold.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

/// `inferred` with each column that `declared` types more widely than the sampled values did
/// given its declared type: a column that inference saw no value of, and a column of whole
/// numbers that is declared as `Float64`. Any other column keeps its inferred type, so a
/// dataset that reads its values today reads the same types. That includes whole numbers
/// declared as a decimal, whose reader drops the digits past the declared scale.
#[must_use]
pub fn with_declared_types(inferred: SchemaRef, declared: Option<&Schema>) -> SchemaRef {
    let Some(declared) = declared else {
        return inferred;
    };
    let fields: Vec<Field> = inferred
        .fields()
        .iter()
        .map(|field| match declared.field_with_name(field.name()) {
            Ok(declared)
                if widens(field.data_type(), declared.data_type())
                    && !holds_negative_scale(declared.data_type()) =>
            {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(declared.data_type().clone())
            }
            _ => field.as_ref().clone(),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(
        fields,
        inferred.metadata().clone(),
    ))
}

/// Whether every value that inference typed `inferred` can be read as `declared`, which has the
/// same shape: a list matches a list, and a struct a struct with at least the same names.
fn widens(inferred: &DataType, declared: &DataType) -> bool {
    match (inferred, declared) {
        (DataType::Null, _) => true,
        (DataType::Int64, DataType::Float64) => true,
        (
            DataType::List(inferred)
            | DataType::LargeList(inferred)
            | DataType::FixedSizeList(inferred, _),
            DataType::List(declared)
            | DataType::LargeList(declared)
            | DataType::FixedSizeList(declared, _),
        ) => widens(inferred.data_type(), declared.data_type()),
        (DataType::Struct(inferred), DataType::Struct(declared)) => inferred.iter().all(|field| {
            declared
                .find(field.name())
                .is_some_and(|(_, declared)| widens(field.data_type(), declared.data_type()))
        }),
        (inferred, declared) => inferred == declared,
    }
}

/// Whether `data_type` is, or holds at any depth, a decimal with a negative scale. The JSON
/// reader ignores such a scale: it reads 40 into `Decimal128(10, -1)` as 400.
fn holds_negative_scale(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale)
        | DataType::Decimal256(_, scale) => *scale < 0,
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => holds_negative_scale(item.data_type()),
        DataType::RunEndEncoded(_, values) => holds_negative_scale(values.data_type()),
        DataType::Dictionary(_, values) => holds_negative_scale(values),
        DataType::Struct(fields) => fields.iter().any(|f| holds_negative_scale(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| holds_negative_scale(f.data_type())),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The type a column inferred as `inferred` is read with when it is declared as `declared`.
    fn read_as(inferred: &DataType, declared: &DataType) -> DataType {
        let schema = |data_type: &DataType| {
            Arc::new(Schema::new(vec![Field::new("c", data_type.clone(), true)]))
        };
        with_declared_types(schema(inferred), Some(&schema(declared)))
            .field(0)
            .data_type()
            .clone()
    }

    #[test]
    fn a_declared_type_replaces_only_a_narrower_inferred_one() {
        let list = |item| DataType::List(Arc::new(Field::new_list_field(item, true)));
        let object = |a, b| {
            DataType::Struct(vec![Field::new("a", a, true), Field::new("b", b, true)].into())
        };
        for (inferred, declared) in [
            (DataType::Null, DataType::Utf8),
            (DataType::Null, DataType::Decimal128(10, 2)),
            (DataType::Int64, DataType::Float64),
            (list(DataType::Int64), list(DataType::Float64)),
            (list(DataType::Null), list(DataType::Utf8)),
            (
                object(DataType::Int64, DataType::Utf8),
                object(DataType::Float64, DataType::Utf8),
            ),
        ] {
            assert_eq!(read_as(&inferred, &declared), declared, "{inferred}");
        }

        for (inferred, declared) in [
            (DataType::Int64, DataType::Utf8),
            (DataType::Null, DataType::Decimal128(10, -1)),
            (list(DataType::Null), list(DataType::Decimal128(10, -1))),
            (DataType::Null, list(DataType::Decimal128(10, -1))),
            (
                DataType::Null,
                object(DataType::Utf8, list(DataType::Decimal256(10, -1))),
            ),
            (DataType::Int64, DataType::Int32),
            (DataType::Int64, DataType::Float32),
            (DataType::Int64, DataType::Decimal128(10, 2)),
            (DataType::Int64, DataType::Decimal128(10, -1)),
            (DataType::Float64, DataType::Int64),
            (DataType::Utf8, DataType::Float64),
            (list(DataType::Int64), DataType::Float64),
            (
                object(DataType::Int64, DataType::Utf8),
                object(DataType::Float64, DataType::Int64),
            ),
        ] {
            assert_eq!(read_as(&inferred, &declared), inferred, "{declared}");
        }
    }

    #[test]
    fn a_column_that_is_not_declared_keeps_its_inferred_type() {
        let inferred = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Null, true),
        ]));
        let declared = Schema::new(vec![Field::new("A", DataType::Float64, true)]);
        assert_eq!(
            with_declared_types(Arc::clone(&inferred), Some(&declared)),
            inferred
        );
        assert_eq!(with_declared_types(Arc::clone(&inferred), None), inferred);
    }
}
