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

//! Spice's own changes to the Arrow type a connector reads a source column as.
//!
//! A connector that starts reading a source column as a different Arrow type changes the
//! schema an acceleration stored before the change was made, though the source did not
//! change. The connector names each such column ([`RetypedColumn`]), and the schema a
//! dataset checkpoint stores records the revision of the mappings it was read with
//! ([`TYPE_MAPPING_REVISION_KEY`]). Together they tell Spice's own change from a change
//! made at the source ([`own_retypings`]).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};

use crate::schema::stored_schema_difference;
use crate::schema_evolution::is_widening_cast;
use crate::type_rewrite::{TypeRewriteRules, rewrite_data_type};

/// The revision of the mappings from source types to Arrow types this build reads with.
/// A connector that changes how it reads a source type gives the columns it reads the new
/// way this revision ([`RetypedColumn::revision`]), after raising it by one.
pub const TYPE_MAPPING_REVISION: u32 = 1;

/// The schema metadata key under which a dataset checkpoint records the
/// [`TYPE_MAPPING_REVISION`] its schema was read with. A checkpoint without it was written
/// before any revision. It is the checkpoint's own: [`stamp_type_mapping_revision`] adds it
/// as the schema is stored and [`take_type_mapping_revision`] removes it as it is read, so
/// no other schema carries it.
pub const TYPE_MAPPING_REVISION_KEY: &str = "spice.type_mapping_revision";

/// A column the connector reads as a different Arrow type from the one builds before
/// `revision` read it as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetypedColumn {
    /// The column's name in the source schema.
    pub column: String,
    /// The source's name for the column's type, as a user knows it, such as
    /// `PostgreSQL timestamptz`.
    pub source_type: String,
    /// The type builds before `revision` read the column as.
    pub previous: DataType,
    /// The first [`TYPE_MAPPING_REVISION`] that reads the column as its new type.
    pub revision: u32,
}

/// `schema` with the [`TYPE_MAPPING_REVISION`] of this build recorded in its metadata.
#[must_use]
pub fn stamp_type_mapping_revision(schema: &Schema) -> Schema {
    let mut metadata = schema.metadata().clone();
    metadata.insert(
        TYPE_MAPPING_REVISION_KEY.to_string(),
        TYPE_MAPPING_REVISION.to_string(),
    );
    Schema::new_with_metadata(schema.fields().clone(), metadata)
}

/// `schema` without the revision [`stamp_type_mapping_revision`] recorded, and that
/// revision: `None` for a schema stored before any revision. A value that is not a revision
/// this build can read was written by a later build, and reads as `u32::MAX`, which is newer
/// than any revision this build knows.
#[must_use]
pub fn take_type_mapping_revision(schema: Schema) -> (Schema, Option<u32>) {
    if !schema.metadata().contains_key(TYPE_MAPPING_REVISION_KEY) {
        return (schema, None);
    }
    let mut metadata: HashMap<String, String> = schema.metadata().clone();
    let revision = metadata
        .remove(TYPE_MAPPING_REVISION_KEY)
        .map(|value| value.parse::<u32>().unwrap_or(u32::MAX));
    (
        Schema::new_with_metadata(schema.fields().clone(), metadata),
        revision,
    )
}

/// A column whose stored type differs from the source's only because this build reads the
/// source column as a different type than the build that stored it did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnRetype {
    pub column: String,
    /// The source's name for the column's type ([`RetypedColumn::source_type`]).
    pub source_type: String,
    /// The type the acceleration stores.
    pub stored: DataType,
    /// The type this build reads the source column as.
    pub source: DataType,
}

impl OwnRetype {
    /// Whether the stored values convert to the new type without loss, so the stored
    /// column can be widened in place rather than loaded again.
    #[must_use]
    pub fn widens(&self) -> bool {
        is_widening_cast(&self.stored, &self.source)
    }
}

/// The columns of `stored`, the schema a checkpoint recorded at `stored_revision`, that
/// differ from `source` only because this build reads them as a different type (`retyped`),
/// and `source` with those columns given their stored types back. `None` when there are
/// none, or when the two schemas differ in anything else as
/// [`stored_schema_difference`] compares them: then the source changed, and the change is
/// not Spice's own.
///
/// A column is Spice's own change when the connector retyped it, the checkpoint was stored
/// before the column's revision, and the stored type is the type builds before that
/// revision read it as (or `engine_rewrites`' rewrite of it). A checkpoint stored at a
/// revision this build does not know, by a later build, has no change this build can tell
/// is its own.
#[must_use]
pub fn own_retypings(
    stored: &Schema,
    source: &Schema,
    retyped: &[RetypedColumn],
    stored_revision: Option<u32>,
    engine_rewrites: TypeRewriteRules,
) -> Option<(Vec<OwnRetype>, Schema)> {
    if stored_revision.is_some_and(|revision| revision > TYPE_MAPPING_REVISION) {
        return None;
    }
    let mut own = Vec::new();
    let mut fields = source.fields().clone().to_vec();
    for column in retyped {
        if stored_revision.is_some_and(|revision| revision >= column.revision) {
            continue;
        }
        let Some((index, source_field)) = source.fields().find(&column.column) else {
            continue;
        };
        let Some((_, stored_field)) = stored.fields().find(&column.column) else {
            continue;
        };
        let stored_type = stored_field.data_type();
        let was_read_as_before = *stored_type == column.previous
            || *stored_type == rewrite_data_type(&column.previous, engine_rewrites);
        if !was_read_as_before || source_field.data_type() == stored_type {
            continue;
        }
        own.push(OwnRetype {
            column: column.column.clone(),
            source_type: column.source_type.clone(),
            stored: stored_type.clone(),
            source: source_field.data_type().clone(),
        });
        fields[index] = Arc::new(
            source_field
                .as_ref()
                .clone()
                .with_data_type(stored_type.clone()),
        );
    }
    if own.is_empty() {
        return None;
    }
    let as_before = Schema::new_with_metadata(fields, source.metadata().clone());
    if stored_schema_difference(stored, &as_before, engine_rewrites).is_some() {
        return None;
    }
    Some((own, as_before))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    use super::{
        OwnRetype, RetypedColumn, TYPE_MAPPING_REVISION, TYPE_MAPPING_REVISION_KEY, own_retypings,
        stamp_type_mapping_revision, take_type_mapping_revision,
    };

    fn naive() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, None)
    }

    fn zoned() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
    }

    fn schema(fields: &[(&str, DataType)]) -> Schema {
        Schema::new(
            fields
                .iter()
                .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
                .collect::<Vec<_>>(),
        )
    }

    fn retyped() -> Vec<RetypedColumn> {
        vec![
            RetypedColumn {
                column: "ts".to_string(),
                source_type: "PostgreSQL timestamptz".to_string(),
                previous: naive(),
                revision: 1,
            },
            RetypedColumn {
                column: "v".to_string(),
                source_type: "PostgreSQL double precision".to_string(),
                previous: DataType::Float32,
                revision: 1,
            },
        ]
    }

    /// A checkpoint stored before any revision whose columns hold the types the connector
    /// read before: both differences are Spice's own, the float one a widening.
    #[test]
    fn a_legacy_checkpoint_in_the_previous_types_is_spices_own_change() {
        let stored = schema(&[
            ("id", DataType::Int64),
            ("ts", naive()),
            ("v", DataType::Float32),
        ]);
        let source = schema(&[
            ("id", DataType::Int64),
            ("ts", zoned()),
            ("v", DataType::Float64),
        ]);
        let (own, as_before) =
            own_retypings(&stored, &source, &retyped(), None, &[]).expect("Spice's own");
        assert_eq!(
            own,
            vec![
                OwnRetype {
                    column: "ts".to_string(),
                    source_type: "PostgreSQL timestamptz".to_string(),
                    stored: naive(),
                    source: zoned(),
                },
                OwnRetype {
                    column: "v".to_string(),
                    source_type: "PostgreSQL double precision".to_string(),
                    stored: DataType::Float32,
                    source: DataType::Float64,
                },
            ]
        );
        assert_eq!(
            own.iter().map(OwnRetype::widens).collect::<Vec<_>>(),
            [false, true]
        );
        assert_eq!(as_before, stored);
    }

    /// Any other difference makes the whole change the source's: an added column, a
    /// column of another type, or a retyped column stored in a type it was never read as.
    #[test]
    fn a_change_beside_spices_own_is_the_sources() {
        let source = schema(&[("id", DataType::Int64), ("ts", zoned())]);
        for stored in [
            schema(&[("id", DataType::Int32), ("ts", naive())]),
            schema(&[("ts", naive())]),
            schema(&[
                ("id", DataType::Int64),
                ("ts", naive()),
                ("gone", DataType::Utf8),
            ]),
        ] {
            assert_eq!(
                own_retypings(&stored, &source, &retyped(), None, &[]),
                None,
                "{stored:?}"
            );
        }
        let stored = schema(&[
            ("id", DataType::Int64),
            ("ts", DataType::Timestamp(TimeUnit::Second, None)),
        ]);
        assert_eq!(own_retypings(&stored, &source, &retyped(), None, &[]), None);
    }

    /// A checkpoint stored at the column's revision or later was read with the new
    /// mapping, so its old type is a change at the source; one a later build stored is
    /// not this build's to read.
    #[test]
    fn a_checkpoint_stored_at_or_after_the_revision_has_no_change_of_spices() {
        let stored = schema(&[("id", DataType::Int64), ("ts", naive())]);
        let source = schema(&[("id", DataType::Int64), ("ts", zoned())]);
        for revision in [TYPE_MAPPING_REVISION, TYPE_MAPPING_REVISION + 1, u32::MAX] {
            assert_eq!(
                own_retypings(&stored, &source, &retyped(), Some(revision), &[]),
                None,
                "revision {revision}"
            );
        }
        assert!(own_retypings(&stored, &source, &retyped(), Some(0), &[]).is_some());
    }

    /// A column the connector did not retype is the source's change, and so is the whole
    /// schema then.
    #[test]
    fn a_column_the_connector_did_not_retype_is_the_sources_change() {
        let stored = schema(&[("ts", naive()), ("other", naive())]);
        let source = schema(&[("ts", zoned()), ("other", zoned())]);
        assert_eq!(own_retypings(&stored, &source, &retyped(), None, &[]), None);
        assert_eq!(own_retypings(&stored, &source, &[], None, &[]), None);
    }

    #[test]
    fn the_revision_is_recorded_and_taken_back_off() {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("other".to_string(), "kept".to_string());
        let plain = Schema::new_with_metadata(vec![Field::new("ts", naive(), true)], metadata);

        let stamped = stamp_type_mapping_revision(&plain);
        assert_eq!(
            stamped
                .metadata()
                .get(TYPE_MAPPING_REVISION_KEY)
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            take_type_mapping_revision(stamped),
            (plain.clone(), Some(TYPE_MAPPING_REVISION))
        );
        assert_eq!(
            take_type_mapping_revision(plain.clone()),
            (plain.clone(), None)
        );

        let mut unreadable = plain.metadata().clone();
        unreadable.insert(TYPE_MAPPING_REVISION_KEY.to_string(), "2.5".to_string());
        let unreadable = Schema::new_with_metadata(plain.fields().clone(), unreadable);
        assert_eq!(
            take_type_mapping_revision(unreadable),
            (plain, Some(u32::MAX))
        );
    }
}
