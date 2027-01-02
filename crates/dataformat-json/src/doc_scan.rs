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

//! Reads parts of a JSON document by walking it with `serde` seeds, instead of parsing
//! the whole document into a [`serde_json::Value`].
//!
//! A `Value` costs tens of bytes for every byte of a dense document (each element is a
//! 32-byte or larger enum, and each object a map allocation of hundreds of bytes), so a
//! document that fits the query memory limit as text can exhaust the process once
//! parsed. The walks here hold only what they return: the source text of the parts they
//! find, borrowed from the document, and the few strings a SODA response's column list
//! names. Where a key repeats in an object, the last occurrence wins, as it does in a
//! `Value`.

use std::collections::HashSet;
use std::fmt;
use std::io;

use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;

/// Visitor methods for the scalar JSON values, each answering `$value`.
macro_rules! scalars_answer {
    ($value:expr) => {
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok($value)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok($value)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok($value)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok($value)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok($value)
        }
    };
}

/// Reads past every entry of `map` without holding any of it.
fn skip_map<'de, A: MapAccess<'de>>(mut map: A) -> Result<(), A::Error> {
    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
    Ok(())
}

/// Reads past every element of `seq` without holding any of it.
fn skip_seq<'de, A: SeqAccess<'de>>(mut seq: A) -> Result<(), A::Error> {
    while seq.next_element::<IgnoredAny>()?.is_some() {}
    Ok(())
}

/// The position of an object key in `.0`, or `None` for any other key.
struct KeyIndex<'a>(&'a [&'a str]);

impl<'de> DeserializeSeed<'de> for KeyIndex<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeyIndex<'_> {
    type Value = Option<usize>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an object key")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.iter().position(|wanted| *wanted == key))
    }
}

/// The array index an RFC 6901 reference token names, by the rule
/// [`serde_json::Value::pointer`] applies: decimal digits with no sign and no leading
/// zero.
fn array_index(token: &str) -> Option<usize> {
    if token.starts_with('+') || (token.starts_with('0') && token.len() != 1) {
        return None;
    }
    token.parse().ok()
}

/// The source text of the value that the unescaped reference tokens `tokens` point to
/// within the value this seed reads, or `None` when they point to nothing.
struct Pointer<'t> {
    tokens: &'t [String],
}

impl<'de> DeserializeSeed<'de> for Pointer<'_> {
    type Value = Option<&'de RawValue>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        match self.tokens.split_first() {
            None => <&'de RawValue as de::Deserialize<'de>>::deserialize(deserializer).map(Some),
            Some((token, rest)) => deserializer.deserialize_any(PointerStep { token, rest }),
        }
    }
}

/// One step of a [`Pointer`]: the member or element `token` names, then `rest`.
struct PointerStep<'t> {
    token: &'t str,
    rest: &'t [String],
}

impl<'de> Visitor<'de> for PointerStep<'_> {
    type Value = Option<&'de RawValue>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let wanted = [self.token];
        let mut found = None;
        while let Some(key) = map.next_key_seed(KeyIndex(&wanted))? {
            if key.is_some() {
                // A later duplicate replaces an earlier one, found or not.
                found = map.next_value_seed(Pointer { tokens: self.rest })?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(found)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let wanted = array_index(self.token);
        let mut found = None;
        let mut index = 0usize;
        loop {
            if Some(index) == wanted {
                match seq.next_element_seed(Pointer { tokens: self.rest })? {
                    Some(value) => found = value,
                    None => break,
                }
            } else if seq.next_element::<IgnoredAny>()?.is_none() {
                break;
            }
            index = index.saturating_add(1);
        }
        Ok(found)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    scalars_answer!(None);
}

/// The source text of the value at the unescaped RFC 6901 reference tokens `tokens` in
/// the JSON document `text`, or `None` when they point to nothing. The whole document is
/// checked as JSON.
///
/// # Errors
///
/// Returns the parse error when `text` is not one JSON value.
pub(crate) fn pointer<'a>(
    text: &'a str,
    tokens: &[String],
) -> Result<Option<&'a RawValue>, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let found = Pointer { tokens }.deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(found)
}

/// Whether a value is an object.
struct IsObject;

impl<'de> DeserializeSeed<'de> for IsObject {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for IsObject {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<bool, A::Error> {
        skip_map(map)?;
        Ok(true)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<bool, A::Error> {
        skip_seq(seq)?;
        Ok(false)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<bool, E> {
        Ok(false)
    }

    scalars_answer!(false);
}

/// Whether a value is an array.
struct IsArray;

impl<'de> DeserializeSeed<'de> for IsArray {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for IsArray {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<bool, A::Error> {
        skip_map(map)?;
        Ok(false)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<bool, A::Error> {
        skip_seq(seq)?;
        Ok(true)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<bool, E> {
        Ok(false)
    }

    scalars_answer!(false);
}

/// Whether a SODA response's `meta` value is an object with at least one member whose
/// value is an object.
struct MetaShape;

impl<'de> DeserializeSeed<'de> for MetaShape {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MetaShape {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        // Only the keys whose latest value is an object are held, so a repeated key
        // answers by its last value.
        let mut object_members: HashSet<String> = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if map.next_value_seed(IsObject)? {
                object_members.insert(key);
            } else {
                object_members.remove(&key);
            }
        }
        Ok(!object_members.is_empty())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<bool, A::Error> {
        skip_seq(seq)?;
        Ok(false)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<bool, E> {
        Ok(false)
    }

    scalars_answer!(false);
}

/// Whether a value is shaped as a SODA response: an object whose `meta` is an object
/// with an object member, and whose `data` is an array.
struct SodaShape;

impl<'de> DeserializeSeed<'de> for SodaShape {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SodaShape {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        let mut meta = false;
        let mut data = false;
        while let Some(key) = map.next_key_seed(KeyIndex(&["meta", "data"]))? {
            match key {
                Some(0) => meta = map.next_value_seed(MetaShape)?,
                Some(_) => data = map.next_value_seed(IsArray)?,
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(meta && data)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<bool, A::Error> {
        skip_seq(seq)?;
        Ok(false)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<bool, E> {
        Ok(false)
    }

    scalars_answer!(false);
}

/// Whether `text` is exactly one JSON value shaped as a SODA response.
pub(crate) fn is_soda_text(text: &str) -> bool {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    matches!(SodaShape.deserialize(&mut deserializer), Ok(true)) && deserializer.end().is_ok()
}

/// Whether `reader` holds exactly one JSON value shaped as a SODA response.
///
/// Reading stops as soon as the answer is known: after the first value when it is not
/// shaped as a SODA response, so newline-delimited records are read only to the end of
/// the first one. Nothing but the keys being compared, and the names of the object
/// members of `meta`, is held while reading.
///
/// # Errors
///
/// Returns the error reading `reader` failed with. Input that is not JSON is not an
/// error; it is not a SODA response.
pub(crate) fn is_soda_reader<R: io::Read>(reader: R) -> io::Result<bool> {
    let mut deserializer = serde_json::Deserializer::from_reader(reader);
    match SodaShape.deserialize(&mut deserializer) {
        Ok(true) => {}
        Err(error) if error.is_io() => return Err(error.into()),
        Ok(false) | Err(_) => return Ok(false),
    }
    match deserializer.end() {
        Ok(()) => Ok(true),
        Err(error) if error.is_io() => Err(error.into()),
        Err(_) => Ok(false),
    }
}

/// The source text of a SODA response's `meta.view.columns` and `data` values, either
/// `None` when the response has none.
pub(crate) struct SodaParts<'a> {
    pub(crate) columns: Option<&'a RawValue>,
    pub(crate) data: Option<&'a RawValue>,
}

/// Reads [`SodaParts`] from the value it is given.
struct SodaPartsSeed<'t> {
    view_columns: &'t [String],
}

impl<'de> DeserializeSeed<'de> for SodaPartsSeed<'_> {
    type Value = SodaParts<'de>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SodaPartsSeed<'_> {
    type Value = SodaParts<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut parts = SodaParts {
            columns: None,
            data: None,
        };
        while let Some(key) = map.next_key_seed(KeyIndex(&["meta", "data"]))? {
            match key {
                Some(0) => {
                    parts.columns = map.next_value_seed(Pointer {
                        tokens: self.view_columns,
                    })?;
                }
                Some(_) => parts.data = Some(map.next_value::<&'de RawValue>()?),
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(parts)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        skip_seq(seq)?;
        Ok(SodaParts {
            columns: None,
            data: None,
        })
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(SodaParts {
            columns: None,
            data: None,
        })
    }

    scalars_answer!(SodaParts {
        columns: None,
        data: None
    });
}

/// The `meta.view.columns` and `data` values of the SODA response `text`, which is
/// checked as one JSON value.
///
/// # Errors
///
/// Returns the parse error when `text` is not one JSON value.
pub(crate) fn soda_parts(text: &str) -> Result<SodaParts<'_>, serde_json::Error> {
    let view_columns = ["view".to_string(), "columns".to_string()];
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let parts = SodaPartsSeed {
        view_columns: &view_columns,
    }
    .deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(parts)
}

/// A column of a SODA response that rows keep: one with a string `fieldName` and a
/// string `dataTypeName`.
pub(crate) struct SodaColumn {
    /// The column's position in `meta.view.columns`, and so in each data row.
    pub(crate) index: usize,
    pub(crate) field_name: String,
    pub(crate) data_type_name: String,
}

/// A string value, or `None` for any other value.
struct StringOrNone;

impl<'de> DeserializeSeed<'de> for StringOrNone {
    type Value = Option<String>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for StringOrNone {
    type Value = Option<String>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(Some(value.to_string()))
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(Some(value))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        skip_map(map)?;
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        skip_seq(seq)?;
        Ok(None)
    }

    scalars_answer!(None);
}

/// One entry of `meta.view.columns`: its `fieldName` and `dataTypeName` when they are
/// strings.
struct ColumnSeed;

impl<'de> DeserializeSeed<'de> for ColumnSeed {
    type Value = (Option<String>, Option<String>);

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ColumnSeed {
    type Value = (Option<String>, Option<String>);

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut field_name = None;
        let mut data_type_name = None;
        while let Some(key) = map.next_key_seed(KeyIndex(&["fieldName", "dataTypeName"]))? {
            match key {
                Some(0) => field_name = map.next_value_seed(StringOrNone)?,
                Some(_) => data_type_name = map.next_value_seed(StringOrNone)?,
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok((field_name, data_type_name))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        skip_seq(seq)?;
        Ok((None, None))
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok((None, None))
    }

    scalars_answer!((None, None));
}

/// The columns rows keep from a `meta.view.columns` array, or `None` when it is not
/// an array.
struct Columns {
    include_metadata: bool,
}

impl<'de> DeserializeSeed<'de> for Columns {
    type Value = Option<Vec<SodaColumn>>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Columns {
    type Value = Option<Vec<SodaColumn>>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut kept = Vec::new();
        let mut index = 0usize;
        while let Some((field_name, data_type_name)) = seq.next_element_seed(ColumnSeed)? {
            if let (Some(field_name), Some(data_type_name)) = (field_name, data_type_name)
                && (self.include_metadata || data_type_name != "meta_data")
            {
                kept.push(SodaColumn {
                    index,
                    field_name,
                    data_type_name,
                });
            }
            index = index.saturating_add(1);
        }
        Ok(Some(kept))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        skip_map(map)?;
        Ok(None)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    scalars_answer!(None);
}

/// The columns rows keep from the `meta.view.columns` value `columns`, in order, or
/// `None` when it is not an array. Metadata columns are kept only when
/// `include_metadata` is set.
///
/// # Errors
///
/// Returns the parse error when `columns` is not JSON.
pub(crate) fn soda_columns(
    columns: &RawValue,
    include_metadata: bool,
) -> Result<Option<Vec<SodaColumn>>, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(columns.get());
    let kept = Columns { include_metadata }.deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(kept)
}

const ROW_NOT_AN_ARRAY: &str = "SODA 'data' row is not an array";

/// One row of a SODA response's `data`: the source text of the cells at the column
/// positions `visible` lists (ascending), written to `cells`, `None` where the row is
/// too short.
struct RowCells<'c, 'v, 'de> {
    visible: &'v [usize],
    cells: &'c mut [Option<&'de RawValue>],
}

impl<'de> DeserializeSeed<'de> for RowCells<'_, '_, 'de> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for RowCells<'_, '_, 'de> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a SODA data row (an array)")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        self.cells.fill(None);
        let mut index = 0usize;
        loop {
            match self.visible.binary_search(&index) {
                Ok(position) => match seq.next_element::<&'de RawValue>()? {
                    Some(cell) => {
                        if let Some(slot) = self.cells.get_mut(position) {
                            *slot = Some(cell);
                        }
                    }
                    None => break,
                },
                Err(_) => {
                    if seq.next_element::<IgnoredAny>()?.is_none() {
                        break;
                    }
                }
            }
            index = index.saturating_add(1);
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, _: A) -> Result<(), A::Error> {
        Err(de::Error::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Err(E::custom(ROW_NOT_AN_ARRAY))
    }
}

/// The rows of a SODA response's `data` array, each handed to `on_row` as it is read;
/// the count of rows, or `None` when `data` is not an array.
struct Rows<'v, 'f, F> {
    visible: &'v [usize],
    on_row: F,
    /// The error `on_row` failed with, which the walk can only report as text.
    failure: &'f mut Option<io::Error>,
}

impl<'de, F> DeserializeSeed<'de> for Rows<'_, '_, F>
where
    F: FnMut(&[Option<&'de RawValue>]) -> io::Result<()>,
{
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, F> Visitor<'de> for Rows<'_, '_, F>
where
    F: FnMut(&[Option<&'de RawValue>]) -> io::Result<()>,
{
    type Value = Option<usize>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut cells: Vec<Option<&'de RawValue>> = vec![None; self.visible.len()];
        let mut rows = 0usize;
        while seq
            .next_element_seed(RowCells {
                visible: self.visible,
                cells: &mut cells,
            })?
            .is_some()
        {
            if let Err(error) = (self.on_row)(&cells) {
                let message = error.to_string();
                *self.failure = Some(error);
                return Err(de::Error::custom(message));
            }
            rows = rows.saturating_add(1);
        }
        Ok(Some(rows))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        skip_map(map)?;
        Ok(None)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    scalars_answer!(None);
}

/// Hands each row of the SODA `data` value `data` to `on_row`: the source text of its
/// cells at the column positions `visible` lists (ascending), `None` where the row is
/// too short. Returns the number of rows, or `None` when `data` is not an array.
///
/// # Errors
///
/// Returns the error `on_row` failed with, or an `InvalidData` error when a row is not
/// an array or `data` is not JSON.
pub(crate) fn soda_rows<'a, F>(
    data: &'a RawValue,
    visible: &[usize],
    on_row: F,
) -> io::Result<Option<usize>>
where
    F: FnMut(&[Option<&'a RawValue>]) -> io::Result<()>,
{
    let mut failure = None;
    let mut deserializer = serde_json::Deserializer::from_str(data.get());
    let walked = Rows {
        visible,
        on_row,
        failure: &mut failure,
    }
    .deserialize(&mut deserializer)
    .and_then(|rows| deserializer.end().map(|()| rows));
    match (walked, failure) {
        (_, Some(error)) => Err(error),
        (Ok(rows), None) => Ok(rows),
        (Err(error), None) => Err(io::Error::new(io::ErrorKind::InvalidData, error)),
    }
}

/// Copies the JSON text `json` to `out` without the whitespace between its tokens.
pub(crate) fn minify_into(json: &[u8], out: &mut Vec<u8>) {
    let mut in_string = false;
    let mut escaped = false;
    for &byte in json {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            out.push(byte);
        } else if !matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
            in_string = byte == b'"';
            out.push(byte);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read};
    use std::sync::Arc;

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use serde_json::Value;

    use super::*;

    /// The reference tokens of `pointer`, unescaped as RFC 6901 says.
    fn tokens(pointer: &str) -> Vec<String> {
        pointer
            .split('/')
            .skip(1)
            .map(|token| token.replace("~1", "/").replace("~0", "~"))
            .collect()
    }

    /// `serde_json::Value::pointer` is the reference: it parses the whole document.
    #[test]
    fn pointer_finds_what_value_pointer_finds() {
        let cases = [
            (r#"{"a":1,"a":{"b":2}}"#, "/a/b"),
            (r#"{"a":{"b":2},"a":1}"#, "/a/b"),
            (r#"{"a":{"b":2},"a":{"c":3}}"#, "/a/c"),
            (r#"{"x":[10,20,30]}"#, "/x/1"),
            (r#"{"x":[10,20,30]}"#, "/x/01"),
            (r#"{"x":[10,20,30]}"#, "/x/+1"),
            (r#"{"x":[10,20,30]}"#, "/x/3"),
            (r#"{"x":[10,20,30]}"#, "/x/-1"),
            (r#"{"a/b":1,"c~d":2}"#, "/a~1b"),
            (r#"{"a/b":1,"c~d":2}"#, "/c~0d"),
            (r#"{"":{"":5}}"#, "//"),
            (r#"[1,{"k":"v"}]"#, "/1/k"),
            (r#""scalar""#, "/a"),
            (r#"{"a":null}"#, "/a"),
            (r#"{"a":null}"#, "/a/b"),
            (
                r#" { "rows" : [ {"id": 1 }, { "id" : 2 } ] , "n" : 2 } "#,
                "/rows",
            ),
            (r#"{"kA":1}"#, "/kA"),
            (r#"{"a":{"b":{"c":{"d":[1,2,{"e":"f"}]}}}}"#, "/a/b/c/d/2/e"),
        ];
        for (document, pointer_text) in cases {
            let expected = serde_json::from_str::<Value>(document)
                .expect("the fixture is JSON")
                .pointer(pointer_text)
                .cloned();
            let found = pointer(document, &tokens(pointer_text))
                .expect("the fixture is JSON")
                .map(|raw| serde_json::from_str::<Value>(raw.get()).expect("found JSON"));
            assert_eq!(found, expected, "{document} at {pointer_text}");
        }
    }

    #[test]
    fn pointer_rejects_what_is_not_one_json_value() {
        for document in [r#"{"a":1"#, r#"{"a":1} {"a":2}"#, "not json", ""] {
            assert!(
                pointer(document, &tokens("/a")).is_err(),
                "{document:?} is refused"
            );
        }
    }

    /// The check SODA detection made before, over a parsed `Value`: the reference.
    fn value_is_soda(text: &str) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return false;
        };
        let meta = value
            .get("meta")
            .and_then(Value::as_object)
            .is_some_and(|meta| meta.values().any(Value::is_object));
        let data = value.get("data").and_then(Value::as_array).is_some();
        meta && data
    }

    const SODA_CASES: [&str; 14] = [
        r#"{"meta":{"view":{"columns":[]}},"data":[]}"#,
        r#"{"data":[[1]],"meta":{"view":{}}}"#,
        r#"{"meta":{"view":{}}}"#,
        r#"{"meta":{"view":{}},"data":{}}"#,
        r#"{"meta":{"view":1},"data":[]}"#,
        r#"{"meta":[{}],"data":[]}"#,
        r#"{"meta":{"view":{}},"meta":1,"data":[]}"#,
        r#"{"meta":{"view":{},"view":1},"data":[]}"#,
        r#"{"meta":{"view":1,"view":{}},"data":[]}"#,
        r#"{"meta":{"view":{}},"data":[],"data":1}"#,
        r#"{"meta":{"view":{}},"data":[]} {"a":1}"#,
        "{\"meta\":{\"view\":{}},\"data\":[]}\n{\"meta\":{\"view\":{}},\"data\":[]}\n",
        r#"[{"meta":{"view":{}},"data":[]}]"#,
        r#"{"meta":{"view":{}},"data":[]"#,
    ];

    #[test]
    fn soda_shape_matches_the_value_check() {
        for text in SODA_CASES {
            assert_eq!(is_soda_text(text), value_is_soda(text), "{text}");
            assert_eq!(
                is_soda_reader(Cursor::new(text.as_bytes())).expect("an in-memory read"),
                value_is_soda(text),
                "{text}"
            );
        }
    }

    /// A reader that fails every read, standing in for the rest of a file.
    struct Unreadable;

    impl Read for Unreadable {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("read past the first record"))
        }
    }

    #[test]
    fn soda_reader_check_reads_only_the_first_record() {
        let first = Cursor::new(&b"{\"id\":1,\"body\":\"x\"}\n"[..]).chain(Unreadable);
        assert!(
            !is_soda_reader(first).expect("records are decided by the first one"),
            "records are not a SODA response"
        );

        // A response shaped as SODA is read to its end, and a failed read is an error.
        let soda = Cursor::new(&br#"{"meta":{"view":{}},"data":[]}"#[..]).chain(Unreadable);
        let error = is_soda_reader(soda).expect_err("the failed read is reported");
        assert_eq!(error.to_string(), "read past the first record");
    }

    #[test]
    fn minify_removes_whitespace_between_tokens_only() {
        let mut out = Vec::new();
        minify_into(
            b" { \"a b\" :\t\"x \\\" y \\\\\" ,\n\"c\" : [ 1 , 2.5e3 , null ] }\r\n",
            &mut out,
        );
        assert_eq!(
            String::from_utf8(out).expect("UTF-8"),
            r#"{"a b":"x \" y \\","c":[1,2.5e3,null]}"#
        );
    }

    /// The conversion `SodaReader` made before, over a parsed `Value`: the reference.
    fn value_soda_rows(text: &str) -> Vec<Value> {
        let value: Value = serde_json::from_str(text).expect("SODA fixture");
        let columns = value
            .pointer("/meta/view/columns")
            .and_then(Value::as_array)
            .expect("columns");
        let kept: Vec<(usize, &str, bool)> = columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| {
                let type_name = column.get("dataTypeName")?.as_str()?;
                if type_name == "meta_data" {
                    return None;
                }
                let name = column.get("fieldName")?.as_str()?;
                let utf8 = !matches!(
                    type_name,
                    "number" | "money" | "percent" | "checkbox" | "calendar_date"
                );
                Some((index, name, utf8))
            })
            .collect();
        value
            .get("data")
            .and_then(Value::as_array)
            .expect("data")
            .iter()
            .map(|row| {
                let row = row.as_array().expect("row");
                let mut object = serde_json::Map::new();
                for (index, name, utf8) in &kept {
                    let cell = row.get(*index).cloned().unwrap_or(Value::Null);
                    let cell = match cell {
                        Value::Null | Value::String(_) => cell,
                        other if *utf8 => Value::String(other.to_string()),
                        other => other,
                    };
                    object.insert((*name).to_string(), cell);
                }
                Value::Object(object)
            })
            .collect()
    }

    const SODA_RESPONSE: &str = r#"{
        "meta": {"view": {"columns": [
            {"fieldName": ":sid", "dataTypeName": "meta_data"},
            {"fieldName": "name", "dataTypeName": "text"},
            {"fieldName": "age", "dataTypeName": "number"},
            {"fieldName": "where", "dataTypeName": "location"},
            {"fieldName": "name", "dataTypeName": "number"},
            {"fieldName": 7, "dataTypeName": "text"},
            {"dataTypeName": "text"},
            {"fieldName": "note", "dataTypeName": "text"}
        ]}},
        "data": [
            ["row-1", "Alice", 30, {"lat": "1.50", "lon": 2.0}, 4, "x", "y", 12],
            ["row-2", "Bob", null, [1, 2E2, "aA"], null, "x", "y", true],
            ["row-3", "Carol"],
            []
        ]
    }"#;

    #[test]
    fn soda_rows_match_the_value_conversion() {
        let mut reader = crate::SodaReader::from_vec(SODA_RESPONSE.as_bytes(), false)
            .expect("the fixture is a SODA response");
        assert_eq!(reader.row_count(), 4);
        let mut output = String::new();
        reader.read_to_string(&mut output).expect("read the rows");
        let rows: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).expect("each row is one JSON line"))
            .collect();
        assert_eq!(rows, value_soda_rows(SODA_RESPONSE));
    }

    #[test]
    fn soda_conversion_is_held_to_the_reservation() {
        let rows: Vec<String> = (0..2000)
            .map(|i| format!(r#"["row-{i}", "name {i}", {i}]"#))
            .collect();
        let response = format!(
            r#"{{"meta":{{"view":{{"columns":[{{"fieldName":":sid","dataTypeName":"meta_data"}},{{"fieldName":"name","dataTypeName":"text"}},{{"fieldName":"n","dataTypeName":"number"}}]}}}},"data":[{}]}}"#,
            rows.join(",")
        );

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * 1024));
        let reservation = MemoryConsumer::new("SODA test").register(&pool);
        let error =
            crate::SodaReader::from_slice_reserved(response.as_bytes(), false, Some(&reservation))
                .expect_err("the converted rows do not fit 16 KiB");
        assert!(
            matches!(
                http_body_limit::refusal(&error),
                Some(http_body_limit::Error::MemoryLimit { .. })
            ),
            "{error:?}"
        );

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let reservation = MemoryConsumer::new("SODA test").register(&pool);
        let reader =
            crate::SodaReader::from_slice_reserved(response.as_bytes(), false, Some(&reservation))
                .expect("the rows fit 64 MiB");
        assert_eq!(reader.row_count(), 2000);
        assert!(
            reservation.size() >= reader.buffered_len(),
            "the {} bytes of rows are charged ({} charged)",
            reader.buffered_len(),
            reservation.size()
        );
    }

    #[test]
    fn pointer_extraction_is_held_to_the_reservation() {
        let document = format!(
            r#"{{"rows":[{}]}}"#,
            (0..1000)
                .map(|i| format!(r#"{{"id": {i}}}"#))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let reservation = MemoryConsumer::new("pointer test").register(&pool);
        let error = crate::JsonPointerReader::from_slice_reserved(
            document.as_bytes(),
            "/rows",
            Some(&reservation),
        )
        .expect_err("the extracted rows do not fit 1 KiB");
        assert!(
            matches!(
                http_body_limit::refusal(&error),
                Some(http_body_limit::Error::MemoryLimit { .. })
            ),
            "{error:?}"
        );
        assert_eq!(reservation.size(), 0, "a refused value holds nothing");

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let reservation = MemoryConsumer::new("pointer test").register(&pool);
        let mut reader = crate::JsonPointerReader::from_slice_reserved(
            document.as_bytes(),
            "/rows",
            Some(&reservation),
        )
        .expect("the rows fit 1 MiB");
        assert!(
            reservation.size() >= reader.buffered_len(),
            "the {} extracted bytes are charged ({} charged)",
            reader.buffered_len(),
            reservation.size()
        );
        let mut extracted = String::new();
        reader
            .read_to_string(&mut extracted)
            .expect("read the rows");
        let expected = serde_json::from_str::<Value>(&document).expect("JSON")["rows"].to_string();
        assert_eq!(extracted, expected);
    }
}
