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

//! Whether a Vortex file stores a column as a dictionary in every chunk, read
//! from its footer's layout tree without reading any data.
//!
//! A file's writer encodes a stored JSON key or answer column as a dictionary
//! layout when the head of the column's values repeat (`DictStrategy`): one
//! dictionary layout of values and codes, or a chunked layout of several when the
//! values outgrow one dictionary, under the column's zone maps. A column whose
//! values do not repeat is written without one. A scan reads a dictionary layout
//! as dictionary arrays, which it can hand to `DataFusion` as Arrow dictionaries
//! without expanding them.
//!
//! Handing over a dictionary costs per batch what the dictionary holds: its
//! values are decoded for each batch of rows the scan reads (about one row block,
//! 8,192 rows), and an aggregate grouping on it hashes each batch's values once.
//! Grouping on the dictionary saves a few nanoseconds per row and spends more per
//! value (in-memory, 800 values per 8,192 rows cost about 15 ns a value and saved
//! about 6 ns a row), so a dictionary of more values than a quarter of a row
//! block can cost more than it saves. A layout whose dictionary holds more than
//! [`MAX_DICTIONARY_VALUES`] values is therefore not counted as one.

use cayenne_bloom_filter::LAYOUT_ID;
use vortex::file::Footer;
use vortex::layout::{LayoutChildType, LayoutRef};

use crate::metadata::DictionaryColumn;

const DICTIONARY_LAYOUT: &str = "vortex.dict";
/// The most values a dictionary layout may hold for a scan to return it as a
/// dictionary: a quarter of the 8,192-row block a scan reads at a time.
pub(crate) const MAX_DICTIONARY_VALUES: u64 = 2_048;
/// Zone maps and filters over a data child: the data is the column's.
const ZONED_LAYOUTS: [&str; 3] = ["vortex.zoned", "vortex.stats", LAYOUT_ID];
const CHUNKED_LAYOUT: &str = "vortex.chunked";

/// Whether the file whose footer is `footer` has a top-level column `column`
/// stored as dictionaries in every chunk, each of at most
/// [`MAX_DICTIONARY_VALUES`] values.
pub(crate) fn stores_dictionary(footer: &Footer, column: &str) -> bool {
    let root = footer.layout();
    (0..root.nslots()).any(|slot| {
        matches!(root.slot_type(slot), Some(LayoutChildType::Field(name)) if name.as_ref() == column)
            && matches!(
                root.slot(slot),
                Ok(Some(layout)) if dictionary_values(&layout).is_some_and(returned_as_dictionary)
            )
    })
}

/// The top-level columns of the file whose footer is `footer` that it stores as
/// dictionaries in every chunk, in the file's column order, each with the most
/// values any one of its dictionaries holds, however many that is.
pub(crate) fn dictionary_columns(footer: &Footer) -> Vec<DictionaryColumn> {
    let root = footer.layout();
    (0..root.nslots())
        .filter_map(|slot| {
            let Some(LayoutChildType::Field(name)) = root.slot_type(slot) else {
                return None;
            };
            let layout = root.slot(slot).ok().flatten()?;
            Some(DictionaryColumn {
                name: name.as_ref().to_string(),
                max_values: dictionary_values(&layout)?,
            })
        })
        .collect()
}

/// Whether a scan returns a column whose dictionaries hold at most `max_values`
/// values as a dictionary: whether they hold at most [`MAX_DICTIONARY_VALUES`].
pub(crate) fn returned_as_dictionary(max_values: u64) -> bool {
    max_values <= MAX_DICTIONARY_VALUES
}

/// The most values any one dictionary layout of `layout` holds, when every row of
/// `layout` is read from one: a dictionary layout itself, zone maps over one, or
/// chunks that each are one. `None` when some row is not, or a child cannot be
/// read.
fn dictionary_values(layout: &LayoutRef) -> Option<u64> {
    let id = layout.encoding_id();
    let id = id.as_str();
    if id == DICTIONARY_LAYOUT {
        // The values are the layout's first child.
        return match layout.slot(0) {
            Ok(Some(values)) => Some(values.row_count()),
            _ => None,
        };
    }
    let data_child = |slot: usize| match layout.slot_type(slot) {
        Some(LayoutChildType::Transparent(_)) => true,
        Some(LayoutChildType::Chunk(_)) => id == CHUNKED_LAYOUT,
        _ => false,
    };
    if !ZONED_LAYOUTS.contains(&id) && id != CHUNKED_LAYOUT {
        return None;
    }
    let mut most: Option<u64> = None;
    for slot in 0..layout.nslots() {
        if !data_child(slot) {
            continue;
        }
        let values = dictionary_values(&layout.slot(slot).ok().flatten()?)?;
        most = Some(most.map_or(values, |most| most.max(values)));
    }
    most
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use vortex::VortexSessionDefault;
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};

    use super::{dictionary_columns, returned_as_dictionary, stores_dictionary};
    use crate::metadata::DictionaryColumn;
    use vortex::layout::{LayoutChildType, LayoutStrategy};

    /// The footer of a file holding `batch`, written by the default strategy,
    /// whose dictionary layout encodes columns whose values repeat.
    async fn footer_of(batch: RecordBatch) -> vortex::file::Footer {
        let session = vortex_session::VortexSession::default();
        let strategy = WriteStrategyBuilder::from_session(&session).build();
        footer_written_by(batch, strategy).await
    }

    async fn footer_written_by(
        batch: RecordBatch,
        strategy: Arc<dyn LayoutStrategy>,
    ) -> vortex::file::Footer {
        let session = cayenne_bloom_filter::with_filters(vortex_session::VortexSession::default());
        let schema = batch.schema();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("schema converts");
        let chunk = arrow.from_arrow_record_batch(batch, &schema);
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk]));
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
            .with_strategy(strategy)
            .write(&mut file, stream)
            .await
            .expect("write the file");
        session
            .open_options()
            .open_buffer(file.freeze())
            .expect("open the file")
            .footer()
            .clone()
    }

    /// The footer of a file of three columns: one of 7 values repeated, one whose
    /// values are all distinct, and one stored as a dictionary of 4,096 values.
    async fn three_columns_footer() -> vortex::file::Footer {
        let rows: usize = 40_000;
        let many = usize::try_from(super::MAX_DICTIONARY_VALUES).expect("fits") * 2;
        let repeated: StringArray = (0..rows)
            .map(|row| Some(format!("/api/v1/items/{}", row % 7)))
            .collect();
        let distinct: StringArray = (0..rows)
            .map(|row| Some(format!("trace-{row:08}-{}", row * 7919)))
            .collect();
        // The writer picks a dictionary from the first block's few values, then
        // keeps adding the later blocks' values to it, which come to twice the
        // values a scan hands over as one.
        let large: StringArray = (0..rows)
            .map(|row| {
                let value = if row < 8192 { row % 100 } else { row % many };
                Some(format!("/api/v1/users/{value}"))
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("repeated", DataType::Utf8, true),
                Field::new("distinct", DataType::Utf8, true),
                Field::new("large", DataType::Utf8, true),
            ])),
            vec![Arc::new(repeated), Arc::new(distinct), Arc::new(large)],
        )
        .expect("batch");
        footer_of(batch).await
    }

    /// A column of few repeated values is a dictionary; one whose values are all
    /// distinct, one whose dictionary holds more values than a scan hands over as
    /// one, and a column the file does not have are not.
    #[tokio::test]
    async fn a_footer_tells_a_dictionary_column_from_others() {
        let footer = three_columns_footer().await;
        assert!(stores_dictionary(&footer, "repeated"));
        assert!(!stores_dictionary(&footer, "distinct"));
        assert!(!stores_dictionary(&footer, "large"));
        assert!(!stores_dictionary(&footer, "absent"));
        assert!(!stores_dictionary(&footer, ""));
        // The large column is a dictionary layout; only its size rules it out.
        let root = footer.layout();
        let large = (0..root.nslots())
            .find(|&slot| {
                matches!(
                    root.slot_type(slot),
                    Some(LayoutChildType::Field(name)) if name.as_ref() == "large"
                )
            })
            .and_then(|slot| root.slot(slot).ok().flatten())
            .expect("the large column");
        assert!(
            large.display_tree().to_string().contains("vortex.dict"),
            "precondition: the writer stores the large column as a dictionary layout: {}",
            large.display_tree()
        );
    }

    /// A dictionary with filters over it is a dictionary of the same values.
    #[tokio::test]
    async fn a_footer_tells_a_dictionary_column_with_filters() {
        let ids: StringArray = (0..40_000_u64)
            .map(|row| {
                let id = (row / 30 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                Some(format!("{id:032x}"))
            })
            .collect();
        let schema = Schema::new(vec![Field::new("id", DataType::Utf8, true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(ids)]).expect("batch");
        let table = WriteStrategyBuilder::from_session(&vortex_session::VortexSession::default());
        let strategy = cayenne_bloom_filter::with_zone_filters(table, []);
        let footer = footer_written_by(batch, strategy).await;
        let tree = footer.layout().display_tree().to_string();
        assert!(
            tree.contains(super::LAYOUT_ID) && tree.contains(super::DICTIONARY_LAYOUT),
            "precondition: a dictionary with filters: {tree}"
        );
        assert!(stores_dictionary(&footer, "id"));
        assert_eq!(
            dictionary_columns(&footer),
            [DictionaryColumn {
                name: "id".to_string(),
                max_values: 1_334,
            }]
        );
    }

    /// A footer lists the columns it stores as dictionaries in every chunk, in the
    /// file's order, each with the values its dictionary holds: the 7 distinct
    /// values of the repeated column, and the 4,096 of the large one, which a scan
    /// does not return as a dictionary but which are listed all the same. The
    /// listing answers as [`stores_dictionary`] does for every column.
    #[tokio::test]
    async fn a_footer_lists_its_dictionary_columns_with_their_sizes() {
        let footer = three_columns_footer().await;
        let listed = dictionary_columns(&footer);
        let many = super::MAX_DICTIONARY_VALUES * 2;
        assert_eq!(
            listed,
            vec![
                DictionaryColumn {
                    name: "repeated".to_string(),
                    max_values: 7,
                },
                DictionaryColumn {
                    name: "large".to_string(),
                    max_values: many,
                },
            ]
        );
        for column in ["repeated", "distinct", "large", "absent", ""] {
            assert_eq!(
                listed.iter().any(
                    |listed| listed.name == column && returned_as_dictionary(listed.max_values)
                ),
                stores_dictionary(&footer, column),
                "the listing and the footer disagree on column '{column}'"
            );
        }
    }
}
