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

use vortex::file::Footer;
use vortex::layout::{LayoutChildType, LayoutRef};

const DICTIONARY_LAYOUT: &str = "vortex.dict";
/// The most values a dictionary layout may hold for a scan to return it as a
/// dictionary: a quarter of the 8,192-row block a scan reads at a time.
pub(crate) const MAX_DICTIONARY_VALUES: u64 = 2_048;
/// Zone maps over a data child: the data is the column's.
const ZONED_LAYOUTS: [&str; 2] = ["vortex.zoned", "vortex.stats"];
const CHUNKED_LAYOUT: &str = "vortex.chunked";

/// Whether the file whose footer is `footer` has a top-level column `column`
/// stored as dictionaries in every chunk, each of at most
/// [`MAX_DICTIONARY_VALUES`] values.
pub(crate) fn stores_dictionary(footer: &Footer, column: &str) -> bool {
    let root = footer.layout();
    (0..root.nslots()).any(|slot| {
        matches!(root.slot_type(slot), Some(LayoutChildType::Field(name)) if name.as_ref() == column)
            && matches!(root.slot(slot), Ok(Some(layout)) if is_dictionary(&layout))
    })
}

/// Whether every row of `layout` is read from a dictionary layout of at most
/// [`MAX_DICTIONARY_VALUES`] values: a dictionary layout itself, zone maps over
/// one, or chunks that each are one.
fn is_dictionary(layout: &LayoutRef) -> bool {
    let id = layout.encoding_id();
    let id = id.as_str();
    if id == DICTIONARY_LAYOUT {
        // The values are the layout's first child.
        return matches!(
            layout.slot(0),
            Ok(Some(values)) if values.row_count() <= MAX_DICTIONARY_VALUES
        );
    }
    let data_child = |slot: usize| match layout.slot_type(slot) {
        Some(LayoutChildType::Transparent(_)) => true,
        Some(LayoutChildType::Chunk(_)) => id == CHUNKED_LAYOUT,
        _ => false,
    };
    if !ZONED_LAYOUTS.contains(&id) && id != CHUNKED_LAYOUT {
        return false;
    }
    let mut data = 0usize;
    for slot in 0..layout.nslots() {
        if !data_child(slot) {
            continue;
        }
        match layout.slot(slot) {
            Ok(Some(child)) if is_dictionary(&child) => data += 1,
            _ => return false,
        }
    }
    data > 0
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
    use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};

    use super::stores_dictionary;
    use vortex::layout::LayoutChildType;

    /// The footer of a file holding `batch`, written by the default strategy,
    /// whose dictionary layout encodes columns whose values repeat.
    async fn footer_of(batch: RecordBatch) -> vortex::file::Footer {
        let session = vortex_session::VortexSession::default();
        let schema = batch.schema();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("schema converts");
        let chunk = arrow.from_arrow_record_batch(batch, &schema);
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk]));
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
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

    /// A column of few repeated values is a dictionary; one whose values are all
    /// distinct, one whose dictionary holds more values than a scan hands over as
    /// one, and a column the file does not have are not.
    #[tokio::test]
    async fn a_footer_tells_a_dictionary_column_from_others() {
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
        let footer = footer_of(batch).await;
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
}
