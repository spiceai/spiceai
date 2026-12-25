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

//! Resolves the references of an OTLP profiles export (`ExportProfilesServiceRequest`, OTLP
//! Profiles development version 1) against the dictionary the export carries.
//!
//! A profiles export stores each string, function, location, mapping, stack, link and
//! attribute once, in the tables of its `ProfilesDictionary`, and everything else names an
//! entry by its index. Index 0 of every table means "not set", and the tables hold a zero
//! entry there. [`Dictionary`] follows those indices and checks each one: an index the
//! table does not hold is an error, never a neighbouring entry or an empty value, so a
//! caller stores a profile only when every reference in it resolved.
//!
//! A lookup copies nothing: every result borrows from the export. A caller that follows every
//! reference of a profile ([`Dictionary::value_type`] for its sample and period types,
//! [`Dictionary::frames`] and [`Dictionary::link`] for each sample,
//! [`Dictionary::attributes`] for the profile, its samples and the mappings and locations of
//! their frames, [`Dictionary::keyed_attributes`] for its resource and scope) has checked
//! every index the profile uses. Resolve each stack index once per export: samples share
//! stacks, and a stack's frames do not depend on the sample. Stacks share locations too:
//! [`Dictionary::stack`] and [`Dictionary::location_frames`] read each on its own.
//!
//! [`observations`] gives the values a `Sample` records, one per observation, for each of
//! the shapes OTLP lets a sender use.
//!
//! [`json::decode`] reads an export from OTLP/JSON, [`version::check_development_version`]
//! checks the development version an export declares before it is decoded, and
//! [`store::export_to_batches`] gives the rows an export is stored as.

pub mod json;
pub mod store;
pub mod version;

use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Link, Location, Mapping, ProfilesDictionary, Sample, Stack,
    ValueType,
};
use snafu::prelude::*;

/// A table of a `ProfilesDictionary`, named as the message names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Table {
    Attribute,
    Function,
    Link,
    Location,
    Mapping,
    Stack,
    String,
}

impl Table {
    /// The table's field name in `ProfilesDictionary`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Attribute => "attribute_table",
            Self::Function => "function_table",
            Self::Link => "link_table",
            Self::Location => "location_table",
            Self::Mapping => "mapping_table",
            Self::Stack => "stack_table",
            Self::String => "string_table",
        }
    }
}

impl std::fmt::Display for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// `value` cut to `max_chars` characters, with an ellipsis when it was longer. An error
/// repeats what a sender wrote, which can be of any size, so it repeats a bounded part.
pub(crate) fn shortened(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let mut kept: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        kept.push('…');
    }
    kept
}

/// The most characters of an attribute key an error repeats.
const MAX_REPORTED_KEY_CHARS: usize = 64;

/// Why no reference into an export's dictionary can be followed.
#[derive(Debug, Snafu, Clone, PartialEq, Eq)]
pub enum DictionaryError {
    /// The table's first entry is not the zero value OTLP requires there. Index 0 means "not
    /// set", so a sender that keeps a real entry at index 0 means something else by every
    /// index, and none of them can be read.
    #[snafu(display("`{table}` does not start with the zero entry that OTLP requires at index 0"))]
    NoZeroEntry { table: Table },
}

/// The deepest nesting of arrays and key-value lists [`Dictionary`] follows in one attribute
/// value. `prost` decodes at most 100 nested messages and `serde_json` at most 128 nested
/// values, so a decoded value is never deeper.
pub const MAX_VALUE_DEPTH: usize = 128;

/// Why the references of a profile cannot be resolved.
#[derive(Debug, Snafu, Clone, PartialEq, Eq)]
pub enum ReferenceError {
    /// The index is negative or past the table's last entry.
    #[snafu(display("`{table}` entry {index} is referenced, and the export holds {len}"))]
    Missing {
        table: Table,
        index: i32,
        len: usize,
    },
    /// An attribute names its key both inline and by string-table index, which OTLP forbids,
    /// so which one the sender meant is unknown. `key` is the inline key, cut to 64
    /// characters.
    #[snafu(display("an attribute sets both the key '{key}' and `key_strindex` {key_strindex}"))]
    AmbiguousKey { key: String, key_strindex: i32 },
    /// The stack has more frames than the caller allows. A few stack and location entries
    /// can name each other many times, so a small export can describe a very large stack.
    #[snafu(display("a stack has more than {limit} frames"))]
    TooManyFrames { limit: usize },
    /// An attribute value nests arrays and key-value lists deeper than [`MAX_VALUE_DEPTH`].
    #[snafu(display("an attribute value nests more than {MAX_VALUE_DEPTH} levels"))]
    ValueTooDeep,
}

/// Why a sample's values cannot be read as observations.
#[derive(Debug, Snafu, Clone, Copy, PartialEq, Eq)]
pub enum ShapeError {
    /// The sample has neither a value nor a timestamp; OTLP requires at least one.
    #[snafu(display("a sample has neither a value nor a timestamp"))]
    Empty,
    /// The sample has both values and timestamps, in different numbers; OTLP pairs them by
    /// position.
    #[snafu(display("a sample has {values} values and {timestamps} timestamps"))]
    Mismatched { values: usize, timestamps: usize },
}

/// One observation of a sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    /// When it was observed, exactly as the sample gives it, or `None` when the sample lists
    /// no timestamps. OTLP defines no "unknown" value for a listed timestamp, so a listed 0
    /// is the Unix epoch.
    pub timestamp_unix_nano: Option<u64>,
    /// Its value, in the profile's sample type and unit.
    pub value: i64,
}

/// The observations of `sample`, in the order it lists them.
///
/// OTLP lets a sample record a stack at several timestamps without values, where each
/// timestamp is one observation of value 1; values without timestamps, where each value is
/// an observation without a time of its own; or as many values as timestamps, paired by
/// position. In every shape the values of the observations add up to the sample's total.
///
/// # Errors
///
/// [`ShapeError`] when the sample has neither values nor timestamps, or different numbers
/// of both.
pub fn observations(
    sample: &Sample,
) -> Result<impl ExactSizeIterator<Item = Observation>, ShapeError> {
    let values = sample.values.as_slice();
    let timestamps = sample.timestamps_unix_nano.as_slice();
    ensure!(!values.is_empty() || !timestamps.is_empty(), EmptySnafu);
    ensure!(
        values.is_empty() || timestamps.is_empty() || values.len() == timestamps.len(),
        MismatchedSnafu {
            values: values.len(),
            timestamps: timestamps.len(),
        }
    );
    let count = values.len().max(timestamps.len());
    Ok((0..count).map(move |i| Observation {
        timestamp_unix_nano: timestamps.get(i).copied(),
        value: values.get(i).copied().unwrap_or(1),
    }))
}

/// An attribute with its key and unit read from the string table.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Attribute<'a> {
    /// The attribute's key.
    pub key: &'a str,
    /// Its value as sent. A string in it, at any depth, may be a string-table reference
    /// (`StringValueStrindex`, read with [`Dictionary::string`]), and a key in a key-value
    /// list may be one too (read with [`Dictionary::key`]); each has been checked.
    pub value: Option<&'a AnyValue>,
    /// The unit of the value; empty when the sender gives none, which OTLP reads as the
    /// unit the semantic conventions define for the key, or as no unit.
    pub unit: &'a str,
}

/// One frame of a stack: a source line of a location, or a location that has none.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Frame<'a> {
    /// The function's name; empty when the sender did not give one.
    pub function: &'a str,
    /// The function's name as the system knows it (a mangled name, for example); empty when
    /// not given.
    pub system_name: &'a str,
    /// The source file of the function; empty when not given.
    pub file: &'a str,
    /// The line of the function's definition; 0 when not given.
    pub start_line: i64,
    /// The source line of the frame; 0 when not given.
    pub line: i64,
    /// The source column of the frame; 0 when not given.
    pub column: i64,
    /// Whether this line was inlined into the next frame, which belongs to the same location.
    pub inlined: bool,
    /// The location the frame belongs to; `None` when the stack names location 0.
    pub location: Option<&'a Location>,
    /// The mapping the location's address is in; `None` when the location names none.
    pub mapping: Option<&'a Mapping>,
    /// The file the mapping is loaded from; empty when not given.
    pub mapping_file: &'a str,
}

/// The tables of one export's dictionary, with every lookup checked.
#[derive(Debug, Clone, Copy, Default)]
pub struct Dictionary<'a> {
    attributes: &'a [KeyValueAndUnit],
    functions: &'a [Function],
    links: &'a [Link],
    locations: &'a [Location],
    mappings: &'a [Mapping],
    stacks: &'a [Stack],
    strings: &'a [String],
}

/// An entry of a dictionary table.
trait Entry {
    /// Whether the entry is the zero value of its table: "one with all default field
    /// values". A field that holds a message with nothing set, and an id whose bytes are all
    /// zero, are default values too: the `OpenTelemetry` Collector writes the zero attribute
    /// with an empty value that is present, where the message's own default has none.
    fn is_zero(&self) -> bool;
}

impl Entry for String {
    fn is_zero(&self) -> bool {
        self.is_empty()
    }
}

impl Entry for Function {
    fn is_zero(&self) -> bool {
        *self == Self::default()
    }
}

impl Entry for Mapping {
    fn is_zero(&self) -> bool {
        *self == Self::default()
    }
}

impl Entry for Location {
    fn is_zero(&self) -> bool {
        *self == Self::default()
    }
}

impl Entry for Stack {
    fn is_zero(&self) -> bool {
        *self == Self::default()
    }
}

impl Entry for Link {
    fn is_zero(&self) -> bool {
        self.trace_id
            .iter()
            .chain(&self.span_id)
            .all(|byte| *byte == 0)
    }
}

impl Entry for KeyValueAndUnit {
    fn is_zero(&self) -> bool {
        self.key_strindex == 0 && self.unit_strindex == 0 && is_unset(self.value.as_ref())
    }
}

/// Whether an attribute's value is not set: absent, or a value with none of its fields set.
fn is_unset(value: Option<&AnyValue>) -> bool {
    value.is_none_or(|value| value.value.is_none())
}

/// Checks that `entries` is empty or starts with the zero value.
fn ensure_zero_entry<T: Entry>(table: Table, entries: &[T]) -> Result<(), DictionaryError> {
    ensure!(
        entries.first().is_none_or(Entry::is_zero),
        NoZeroEntrySnafu { table }
    );
    Ok(())
}

/// The entry `index` names: `None` for index 0, which means "not set", and for an entry
/// that repeats the zero value. OTLP gives an entry no meaning but its value, so a second
/// zero entry is the first one: a processor may remove it and point its users at index 0.
fn entry<T: Entry>(table: Table, entries: &[T], index: i32) -> Result<Option<&T>, ReferenceError> {
    if index == 0 {
        return Ok(None);
    }
    let entry = usize::try_from(index)
        .ok()
        .and_then(|position| entries.get(position))
        .context(MissingSnafu {
            table,
            index,
            len: entries.len(),
        })?;
    Ok((!entry.is_zero()).then_some(entry))
}

impl<'a> Dictionary<'a> {
    /// The dictionary of an export; an export without one holds no entries, so only index 0
    /// resolves.
    ///
    /// # Errors
    ///
    /// [`DictionaryError::NoZeroEntry`] when a table that has entries does not start with
    /// the zero value.
    pub fn new(dictionary: Option<&'a ProfilesDictionary>) -> Result<Self, DictionaryError> {
        let Some(dictionary) = dictionary else {
            return Ok(Self::default());
        };
        ensure_zero_entry(Table::Attribute, &dictionary.attribute_table)?;
        ensure_zero_entry(Table::Function, &dictionary.function_table)?;
        ensure_zero_entry(Table::Link, &dictionary.link_table)?;
        ensure_zero_entry(Table::Location, &dictionary.location_table)?;
        ensure_zero_entry(Table::Mapping, &dictionary.mapping_table)?;
        ensure_zero_entry(Table::Stack, &dictionary.stack_table)?;
        ensure_zero_entry(Table::String, &dictionary.string_table)?;
        Ok(Self {
            attributes: &dictionary.attribute_table,
            functions: &dictionary.function_table,
            links: &dictionary.link_table,
            locations: &dictionary.location_table,
            mappings: &dictionary.mapping_table,
            stacks: &dictionary.stack_table,
            strings: &dictionary.string_table,
        })
    }

    /// The string `index` names; the empty string for index 0.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the string table does not hold `index`.
    pub fn string(&self, index: i32) -> Result<&'a str, ReferenceError> {
        Ok(entry(Table::String, self.strings, index)?.map_or("", String::as_str))
    }

    /// The type and the unit a `ValueType` names, as `(type, unit)`.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the string table does not hold one of them.
    pub fn value_type(
        &self,
        value_type: Option<&ValueType>,
    ) -> Result<(&'a str, &'a str), ReferenceError> {
        match value_type {
            Some(value_type) => Ok((
                self.string(value_type.type_strindex)?,
                self.string(value_type.unit_strindex)?,
            )),
            None => Ok(("", "")),
        }
    }

    /// The span a sample links to; `None` when it links to none.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the link table does not hold `index`.
    pub fn link(&self, index: i32) -> Result<Option<&'a Link>, ReferenceError> {
        entry(Table::Link, self.links, index)
    }

    /// The locations of the stack `index` names, leaf first, as indices for
    /// [`Dictionary::location_frames`]; none for index 0.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the stack table does not hold `index`.
    pub fn stack(&self, index: i32) -> Result<&'a [i32], ReferenceError> {
        Ok(entry(Table::Stack, self.stacks, index)?
            .map_or(&[][..], |stack| stack.location_indices.as_slice()))
    }

    /// The frames of the stack `index` names, leaf first; none for index 0. Each location
    /// of the stack gives the frames [`Dictionary::location_frames`] describes.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the stack, one of its locations, or a mapping,
    /// function or string one of them names is not in its table, and
    /// [`ReferenceError::TooManyFrames`] when the stack has more than `max_frames` frames.
    pub fn frames(&self, index: i32, max_frames: usize) -> Result<Vec<Frame<'a>>, ReferenceError> {
        let locations = self.stack(index)?;
        // Every location is at least one frame; the limit also bounds what is reserved.
        let mut frames = Vec::with_capacity(locations.len().min(max_frames));
        for location_index in locations {
            self.location_frames(*location_index, max_frames, &mut frames)?;
        }
        Ok(frames)
    }

    /// Appends the frames of the location `index` names to `frames`, the innermost first.
    ///
    /// A location with several lines has inlined functions: its lines are frames in the
    /// order the location lists them, the innermost first, and every one but the last is
    /// [`Frame::inlined`]. A location with no line, and location 0, is one frame with no
    /// function, so a stack keeps its depth. The frames of a location do not depend on the
    /// stack that names it.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the location, or a mapping, function or string it
    /// names, is not in its table, and [`ReferenceError::TooManyFrames`] when `frames` would
    /// hold more than `max_frames`. `frames` may have gained some of the location's frames
    /// when an error is returned.
    pub fn location_frames(
        &self,
        index: i32,
        max_frames: usize,
        frames: &mut Vec<Frame<'a>>,
    ) -> Result<(), ReferenceError> {
        let location = entry(Table::Location, self.locations, index)?;
        let mapping = match location {
            Some(location) => entry(Table::Mapping, self.mappings, location.mapping_index)?,
            None => None,
        };
        let mapping_file = match mapping {
            Some(mapping) => self.string(mapping.filename_strindex)?,
            None => "",
        };
        let unnamed = Frame {
            function: "",
            system_name: "",
            file: "",
            start_line: 0,
            line: 0,
            column: 0,
            inlined: false,
            location,
            mapping,
            mapping_file,
        };
        let lines = location.map_or(&[][..], |location| location.lines.as_slice());
        ensure!(
            lines.len().max(1) <= max_frames.saturating_sub(frames.len()),
            TooManyFramesSnafu { limit: max_frames }
        );
        if lines.is_empty() {
            frames.push(unnamed);
            return Ok(());
        }
        for (position, line) in lines.iter().enumerate() {
            let function = entry(Table::Function, self.functions, line.function_index)?;
            let (name, system_name, file, start_line) = match function {
                Some(function) => (
                    self.string(function.name_strindex)?,
                    self.string(function.system_name_strindex)?,
                    self.string(function.filename_strindex)?,
                    function.start_line,
                ),
                None => ("", "", "", 0),
            };
            frames.push(Frame {
                function: name,
                system_name,
                file,
                start_line,
                line: line.line,
                column: line.column,
                inlined: position + 1 < lines.len(),
                ..unnamed
            });
        }
        Ok(())
    }

    /// The attributes `indices` name in the attribute table (a profile's, a sample's, a
    /// mapping's or a location's `attribute_indices`), in their order. Index 0 names no
    /// attribute and adds none, and neither does an entry that says nothing: no value, and a
    /// key and a unit that are the empty string. Two attributes with one key are both returned: OTLP forbids
    /// them, and which one to keep is the caller's rule.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the attribute table does not hold an index, or the
    /// string table a key, a unit or a string in a value, and the errors of
    /// [`Dictionary::check_value`].
    pub fn attributes(&self, indices: &[i32]) -> Result<Vec<Attribute<'a>>, ReferenceError> {
        let mut attributes = Vec::with_capacity(indices.len());
        for index in indices {
            if let Some(attribute) = self.attribute(*index)? {
                attributes.push(attribute);
            }
        }
        Ok(attributes)
    }

    /// The attribute `index` names in the attribute table; `None` for index 0, and for an
    /// entry that says nothing: no value, and a key and a unit that are the empty string.
    /// Samples share attributes, and an attribute does not depend on what names it, so a
    /// caller that reads many lists of indices reads each index once.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the attribute table does not hold `index`, or the
    /// string table its key, its unit or a string in its value, and the errors of
    /// [`Dictionary::check_value`].
    pub fn attribute(&self, index: i32) -> Result<Option<Attribute<'a>>, ReferenceError> {
        let Some(attribute) = entry(Table::Attribute, self.attributes, index)? else {
            return Ok(None);
        };
        if let Some(value) = &attribute.value {
            self.check_value(value)?;
        }
        let (key, unit) = (
            self.string(attribute.key_strindex)?,
            self.string(attribute.unit_strindex)?,
        );
        // An entry whose key and unit name the empty string, and that has no value, is the
        // zero entry under another index: it names no attribute either.
        if key.is_empty() && unit.is_empty() && is_unset(attribute.value.as_ref()) {
            return Ok(None);
        }
        Ok(Some(Attribute {
            key,
            value: attribute.value.as_ref(),
            unit,
        }))
    }

    /// The attributes of a resource or a scope, which a profiles export may write with
    /// string-table references, in their order and without a unit.
    ///
    /// # Errors
    ///
    /// The errors of [`Dictionary::key`] and [`Dictionary::check_value`].
    pub fn keyed_attributes(
        &self,
        attributes: &'a [KeyValue],
    ) -> Result<Vec<Attribute<'a>>, ReferenceError> {
        attributes
            .iter()
            .map(|attribute| {
                if let Some(value) = &attribute.value {
                    self.check_value(value)?;
                }
                Ok(Attribute {
                    key: self.key(attribute)?,
                    value: attribute.value.as_ref(),
                    unit: "",
                })
            })
            .collect()
    }

    /// The key of `attribute`, which names it inline or by string-table index.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the string table does not hold the key, and
    /// [`ReferenceError::AmbiguousKey`] when the attribute sets both forms of its key.
    pub fn key(&self, attribute: &'a KeyValue) -> Result<&'a str, ReferenceError> {
        ensure!(
            attribute.key.is_empty() || attribute.key_strindex == 0,
            AmbiguousKeySnafu {
                key: shortened(&attribute.key, MAX_REPORTED_KEY_CHARS),
                key_strindex: attribute.key_strindex,
            }
        );
        if attribute.key_strindex == 0 {
            Ok(attribute.key.as_str())
        } else {
            self.string(attribute.key_strindex)
        }
    }

    /// Checks every string-table reference in `value`, at any depth: each string written
    /// as a reference, and each key of a key-value list.
    ///
    /// # Errors
    ///
    /// [`ReferenceError::Missing`] when the string table does not hold a reference,
    /// [`ReferenceError::AmbiguousKey`] when a key-value list entry sets both forms of its
    /// key, and [`ReferenceError::ValueTooDeep`] past [`MAX_VALUE_DEPTH`] levels.
    pub fn check_value(&self, value: &'a AnyValue) -> Result<(), ReferenceError> {
        self.check_value_within(value, MAX_VALUE_DEPTH)
    }

    fn check_value_within(&self, value: &'a AnyValue, depth: usize) -> Result<(), ReferenceError> {
        match &value.value {
            Some(any_value::Value::StringValueStrindex(index)) => self.string(*index).map(drop),
            Some(any_value::Value::ArrayValue(array)) => {
                let depth = depth.checked_sub(1).context(ValueTooDeepSnafu)?;
                array
                    .values
                    .iter()
                    .try_for_each(|value| self.check_value_within(value, depth))
            }
            Some(any_value::Value::KvlistValue(list)) => {
                let depth = depth.checked_sub(1).context(ValueTooDeepSnafu)?;
                list.values.iter().try_for_each(|entry| {
                    self.key(entry)?;
                    match &entry.value {
                        Some(value) => self.check_value_within(value, depth),
                        None => Ok(()),
                    }
                })
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
