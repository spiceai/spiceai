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

//! An acceleration stored by an earlier build, whose columns this build reads from the
//! source as another Arrow type.
//!
//! The source did not change, so the dataset's `on_schema_change` policy, which decides
//! what a change at the source does, does not apply. A column whose stored values widen
//! to the new type without loss is widened in place. Any other is loaded again at its new
//! type by the next full refresh, which replaces the stored rows and schema together,
//! when a full refresh can load every row again; until it commits, queries read the
//! stored rows at their stored types. An acceleration a refresh cannot load again keeps
//! serving the rows it holds, loads no new ones, and says why once per start.

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
use arrow_tools::type_mapping::{OwnRetype, own_retypings};
use arrow_tools::type_rewrite::TypeRewriteRules;
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_component::dataset::OnSchemaChange;

use crate::refresh_source::RefreshSource;

/// What the acceleration a dataset registers against can do with a column this build
/// reads as another type than the build that stored it.
#[derive(Debug, Clone, Copy)]
pub struct StoredAcceleration {
    /// The engine's own rewrites of a source type it stores differently: a stored type
    /// that is the engine's rewrite of the source's is no change.
    pub engine_type_rewrites: TypeRewriteRules,
    /// Whether the stored table can widen a column's type in place.
    pub widens_in_place: bool,
    /// Why a full refresh cannot replace the stored rows and schema together; `None` when
    /// it can.
    pub reload_refused: Option<ReloadRefused>,
}

impl StoredAcceleration {
    /// An acceleration that does neither: every column this build reads as another type
    /// pauses its refreshes.
    #[must_use]
    pub fn unchangeable(
        engine_type_rewrites: TypeRewriteRules,
        reload_refused: ReloadRefused,
    ) -> Self {
        Self {
            engine_type_rewrites,
            widens_in_place: false,
            reload_refused: Some(reload_refused),
        }
    }
}

/// Why an acceleration cannot load a column again at the type this build reads it as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadRefused {
    /// `refresh_mode: append` keeps rows its source may no longer hold.
    Append,
    /// `refresh_mode: changes` applies the source's changes, not its rows.
    Changes,
    /// A refresh mode other than `full` does not replace every stored row.
    NotFullRefresh,
    /// Other Spice instances may serve the stored files.
    SharedCopy,
    /// The acceleration's snapshots record the type it stores.
    Snapshots,
    /// The engine, or this table of it, cannot change a stored column's type.
    Engine,
    /// The acceleration keeps an index, or a search index, over its rows.
    Index,
    /// The column is in the acceleration's primary key, an index or its `partition_by`.
    KeyColumn,
    /// `localpod:` datasets load from the acceleration's refreshes into accelerations of
    /// their own, which keep the types they store.
    Followed,
}

impl ReloadRefused {
    fn cause(self) -> &'static str {
        match self {
            Self::Append => {
                "an append acceleration holds rows its source may no longer have, so no refresh loads it again"
            }
            Self::Changes => {
                "a change-data-capture acceleration applies its source's changes and does not load it again"
            }
            Self::NotFullRefresh => "only `refresh_mode: full` loads every row again",
            Self::SharedCopy => {
                "other Spice instances serve the acceleration's files, so this one does not change the type they store"
            }
            Self::Snapshots => "the acceleration's snapshots record the type it stores",
            Self::Engine => "the acceleration cannot change the type of a column it stores",
            Self::Index => {
                "the acceleration keeps an index or a search index over its rows, which a load at the new types would leave behind"
            }
            Self::KeyColumn => {
                "a column it reads as another type is in the acceleration's primary key, an index or its `partition_by`, which keep the types the acceleration stores"
            }
            Self::Followed => {
                "`localpod` datasets load from its refreshes into accelerations that keep the types they store"
            }
        }
    }

    /// The files to delete for the next start to load the source at the new types.
    fn files(self) -> &'static str {
        match self {
            Self::Followed => {
                "the acceleration's files, and those of the `localpod` datasets that read through it,"
            }
            _ => "the acceleration's files",
        }
    }
}

/// What a dataset registering against a stored acceleration does with the columns this
/// build reads as another type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnRetyping {
    /// Every such column widens in place, or a full refresh loads the table again at
    /// the new types: register with the source's schema.
    Adopt(Vec<OwnRetype>),
    /// Serve the stored rows and pause refreshes.
    Pause {
        retypes: Vec<OwnRetype>,
        refused: ReloadRefused,
    },
}

/// Whether every difference between `stored`, the schema the checkpoint recorded, and
/// `current`, the source's, is a column this build reads as another type, and if so what
/// the dataset does with them. `None` when the schemas differ in anything else, or not at
/// all: the dataset's `on_schema_change` policy decides. `constraint_columns` are the
/// columns of the acceleration's primary key and indexes.
///
/// Asks the source which columns it retyped, so it is called only once the schemas
/// differ. A source that cannot answer has retyped none.
pub async fn recognize(
    policy: OnSchemaChange,
    source: &dyn RefreshSource,
    checkpoint: &dyn DatasetCheckpointer,
    stored: &SchemaRef,
    current: &SchemaRef,
    constraint_columns: &[String],
    acceleration: StoredAcceleration,
) -> Option<OwnRetyping> {
    let read_otherwise = match source.retyped_columns().await {
        Ok(columns) if !columns.is_empty() => columns,
        Ok(_) => return None,
        Err(e) => {
            tracing::debug!(
                "Could not ask the source which columns it reads as another type, so a schema difference is taken as a change at the source: {e}"
            );
            return None;
        }
    };
    let revision = match checkpoint.get_type_mapping_revision().await {
        Ok(revision) => revision,
        Err(e) => {
            tracing::debug!(
                "Could not read the type mapping revision of the stored schema, so a schema difference is taken as a change at the source: {e}"
            );
            return None;
        }
    };
    let (retypes, as_before) = own_retypings(
        stored,
        current,
        &read_otherwise,
        revision,
        acceleration.engine_type_rewrites,
    )?;
    // `on_schema_change: block` compares as `stored_schema_difference` does, which
    // `own_retypings` checked. Another policy also acts on what it ignores, such as a
    // column that became nullable: that is a change at the source.
    if policy != OnSchemaChange::Block
        && !matches!(
            classify(stored, &as_before, &EvolutionContext { constraint_columns }),
            SchemaEvolution::Identical
        )
    {
        return None;
    }
    Some(decide(retypes, constraint_columns, acceleration))
}

pub(crate) fn decide(
    retypes: Vec<OwnRetype>,
    constraint_columns: &[String],
    acceleration: StoredAcceleration,
) -> OwnRetyping {
    // A key, index or partition column keeps the type it stores: the engine neither
    // widens it in place (a widened key no longer equals the one the source sends for
    // the same row) nor reloads it at another type.
    let key_column = retypes
        .iter()
        .any(|retype| constraint_columns.contains(&retype.column));
    if !key_column && acceleration.widens_in_place && retypes.iter().all(OwnRetype::widens) {
        return OwnRetyping::Adopt(retypes);
    }
    let refused = acceleration
        .reload_refused
        .or_else(|| key_column.then_some(ReloadRefused::KeyColumn));
    match refused {
        None => OwnRetyping::Adopt(retypes),
        Some(refused) => OwnRetyping::Pause { retypes, refused },
    }
}

/// The warning a dataset paused by [`OwnRetyping::Pause`] logs once per start.
#[must_use]
pub fn paused_warning(dataset: &str, retypes: &[OwnRetype], refused: ReloadRefused) -> String {
    let columns = describe(retypes);
    let cause = refused.cause();
    let files = refused.files();
    format!(
        "Failed to refresh dataset '{dataset}', so it serves the rows its acceleration holds and loads no new ones. Cause: this Spice version reads {columns}, and {cause}. To keep serving the rows the acceleration holds, leave it as it is. To load the new types, delete {files} and restart: the acceleration then holds only the rows the source still has. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
    )
}

/// The columns this build reads as another type than the build that stored the
/// acceleration, when they are every difference between `stored` and `current`
/// ([`own_retypings`]). For a dataset that registered with the stored types while its
/// source was unreachable.
pub async fn retyped_since_start(
    source: &dyn RefreshSource,
    stored: &SchemaRef,
    current: &SchemaRef,
    engine_type_rewrites: TypeRewriteRules,
) -> Option<Vec<OwnRetype>> {
    let retyped = source.retyped_columns().await.ok()?;
    if retyped.is_empty() {
        return None;
    }
    let checkpoint = source.checkpointer().await?;
    let revision = checkpoint.get_type_mapping_revision().await.ok()?;
    own_retypings(stored, current, &retyped, revision, engine_type_rewrites)
        .map(|(retypes, _)| retypes)
}

/// The warning a dataset logs once when the source it could not reach at start answers
/// with columns this build reads as another type than its acceleration stores. It keeps
/// serving the stored rows rather than cast the new types to the stored ones.
#[must_use]
pub fn restart_warning(dataset: &str, retypes: &[OwnRetype]) -> String {
    let columns = describe(retypes);
    format!(
        "Failed to refresh dataset '{dataset}', so it serves the rows its acceleration holds and loads no new ones. Cause: its source was unreachable when Spice started, and this Spice version reads {columns}. Restart Spice to load the new types. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
    )
}

fn describe(retypes: &[OwnRetype]) -> String {
    retypes
        .iter()
        .map(|retype| {
            format!(
                "column '{}' ({}) as {}, not as the {} the acceleration stores",
                retype.column, retype.source_type, retype.source, retype.stored
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// `schema` with the stored types back on the columns this build retyped.
#[must_use]
pub fn as_stored(schema: &Schema, retypes: &[OwnRetype]) -> Schema {
    with_types(schema, retypes, |retype| &retype.stored)
}

/// `schema` with the types this build reads on the columns it retyped.
#[must_use]
pub fn as_read(schema: &Schema, retypes: &[OwnRetype]) -> Schema {
    with_types(schema, retypes, |retype| &retype.source)
}

fn with_types(
    schema: &Schema,
    retypes: &[OwnRetype],
    data_type: impl Fn(&OwnRetype) -> &DataType,
) -> Schema {
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(
            |field| match retypes.iter().find(|retype| retype.column == *field.name()) {
                Some(retype) => Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(data_type(retype).clone()),
                ),
                None => Arc::clone(field),
            },
        )
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, TimeUnit};
    use arrow_tools::type_mapping::OwnRetype;

    use super::{
        OwnRetyping, ReloadRefused, StoredAcceleration, decide, paused_warning, restart_warning,
    };

    fn ts() -> OwnRetype {
        OwnRetype {
            column: "ts".to_string(),
            source_type: "PostgreSQL timestamptz".to_string(),
            stored: DataType::Timestamp(TimeUnit::Microsecond, None),
            source: DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        }
    }

    fn v() -> OwnRetype {
        OwnRetype {
            column: "v".to_string(),
            source_type: "PostgreSQL double precision".to_string(),
            stored: DataType::Float32,
            source: DataType::Float64,
        }
    }

    #[test]
    fn the_paused_warning_names_the_dataset_each_column_the_cause_and_both_choices() {
        assert_eq!(
            paused_warning("odbc_seoul", &[ts(), v()], ReloadRefused::Append),
            "Failed to refresh dataset 'odbc_seoul', so it serves the rows its acceleration holds and loads no new ones. Cause: this Spice version reads column 'ts' (PostgreSQL timestamptz) as Timestamp(µs, \"UTC\"), not as the Timestamp(µs) the acceleration stores; column 'v' (PostgreSQL double precision) as Float64, not as the Float32 the acceleration stores, and an append acceleration holds rows its source may no longer have, so no refresh loads it again. To keep serving the rows the acceleration holds, leave it as it is. To load the new types, delete the acceleration's files and restart: the acceleration then holds only the rows the source still has. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
        );
    }

    /// A dataset `localpod` datasets read through names their files as well as its own.
    #[test]
    fn the_paused_warning_of_a_followed_dataset_names_its_followers_files() {
        assert_eq!(
            paused_warning("odbc_seoul", &[v()], ReloadRefused::Followed),
            "Failed to refresh dataset 'odbc_seoul', so it serves the rows its acceleration holds and loads no new ones. Cause: this Spice version reads column 'v' (PostgreSQL double precision) as Float64, not as the Float32 the acceleration stores, and `localpod` datasets load from its refreshes into accelerations that keep the types they store. To keep serving the rows the acceleration holds, leave it as it is. To load the new types, delete the acceleration's files, and those of the `localpod` datasets that read through it, and restart: the acceleration then holds only the rows the source still has. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
        );
    }

    /// A dataset whose key holds a retyped column says the key keeps the stored types.
    #[test]
    fn the_paused_warning_of_a_retyped_key_column_names_the_key() {
        assert_eq!(
            paused_warning("odbc_seoul", &[v(), ts()], ReloadRefused::KeyColumn),
            "Failed to refresh dataset 'odbc_seoul', so it serves the rows its acceleration holds and loads no new ones. Cause: this Spice version reads column 'v' (PostgreSQL double precision) as Float64, not as the Float32 the acceleration stores; column 'ts' (PostgreSQL timestamptz) as Timestamp(µs, \"UTC\"), not as the Timestamp(µs) the acceleration stores, and a column it reads as another type is in the acceleration's primary key, an index or its `partition_by`, which keep the types the acceleration stores. To keep serving the rows the acceleration holds, leave it as it is. To load the new types, delete the acceleration's files and restart: the acceleration then holds only the rows the source still has. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
        );
    }

    #[test]
    fn the_restart_warning_names_the_dataset_each_column_and_the_fix() {
        assert_eq!(
            restart_warning("odbc_seoul", &[ts()]),
            "Failed to refresh dataset 'odbc_seoul', so it serves the rows its acceleration holds and loads no new ones. Cause: its source was unreachable when Spice started, and this Spice version reads column 'ts' (PostgreSQL timestamptz) as Timestamp(µs, \"UTC\"), not as the Timestamp(µs) the acceleration stores. Restart Spice to load the new types. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change"
        );
    }

    /// Widenings alone are applied in place when the table can; anything else is loaded
    /// again unless a reload is refused. A key column refuses both.
    #[test]
    fn each_acceleration_adopts_or_pauses_as_it_can() {
        let full = StoredAcceleration {
            engine_type_rewrites: &[],
            widens_in_place: true,
            reload_refused: None,
        };
        let append = StoredAcceleration {
            reload_refused: Some(ReloadRefused::Append),
            ..full
        };
        let no_widening = StoredAcceleration {
            widens_in_place: false,
            ..append
        };
        assert_eq!(
            decide(vec![v()], &[], append),
            OwnRetyping::Adopt(vec![v()])
        );
        assert_eq!(
            decide(vec![v()], &[], no_widening),
            OwnRetyping::Pause {
                retypes: vec![v()],
                refused: ReloadRefused::Append
            }
        );
        assert_eq!(
            decide(vec![ts(), v()], &[], full),
            OwnRetyping::Adopt(vec![ts(), v()])
        );
        assert_eq!(
            decide(vec![ts(), v()], &[], append),
            OwnRetyping::Pause {
                retypes: vec![ts(), v()],
                refused: ReloadRefused::Append
            }
        );
        assert_eq!(
            decide(vec![ts()], &["ts".to_string()], full),
            OwnRetyping::Pause {
                retypes: vec![ts()],
                refused: ReloadRefused::KeyColumn
            }
        );
        // Widening a key column in place is refused (a widened key no longer equals
        // the one the source sends for the same row), and so is reloading it.
        assert_eq!(
            decide(vec![v()], &["v".to_string()], full),
            OwnRetyping::Pause {
                retypes: vec![v()],
                refused: ReloadRefused::KeyColumn
            }
        );
        assert_eq!(
            decide(vec![ts(), v()], &["v".to_string()], full),
            OwnRetyping::Pause {
                retypes: vec![ts(), v()],
                refused: ReloadRefused::KeyColumn
            }
        );
        assert_eq!(
            decide(vec![v()], &["ts".to_string()], full),
            OwnRetyping::Adopt(vec![v()])
        );
    }
}
