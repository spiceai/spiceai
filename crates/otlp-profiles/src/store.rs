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

//! The rows an OTLP profiles export is stored as: one per sample observation, in a narrow,
//! fixed schema ([`SCHEMA`]).
//!
//! An OTLP `Sample` records a stack once, with one total or with one value per timestamp.
//! Each value is one row, so the values of a sample's rows add up to its total whichever
//! shape the sender used. A row holds its stack as a JSON array of frames, leaf first, with
//! the leaf's function and a hash of the stack beside it, so grouping by function or by
//! stack reads no JSON.
//!
//! A profile is stored whole or not at all: when one of its references names an entry the
//! export's dictionary does not hold, a sample has no observation, or a time does not fit a
//! timestamp, the profile is rejected ([`Rejection`]) and the export's other profiles are
//! stored. Every reference is followed through [`Dictionary`], which checks it.
//!
//! An export holds each stack, location and set of attributes once, and so do its rows: each
//! is rendered once per export, however many samples name it, and every text column is an
//! Arrow string-view column whose rows share one copy of their text in each batch. An export
//! names an entry by index as often as it likes, so a few bytes can describe text of any
//! size: the text an export renders to, and the text its batches hold, are bounded while
//! they are written ([`Limits`]).

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::{self, Write as _};
use std::hash::{BuildHasher as _, Hash, Hasher};
use std::rc::Rc;
use std::sync::{Arc, LazyLock};

use arrow::array::{ArrayRef, Int64Array, StringViewArray, TimestampNanosecondArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use base64::Engine;
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::profiles::v1development::{Mapping, Profile, Sample};
use snafu::prelude::*;

use crate::{
    Attribute, Dictionary, DictionaryError, Frame, ReferenceError, ShapeError, observations,
};

/// The store's time column: when the sample was observed.
pub const TIME_COLUMN: &str = "timestamp";

/// Time zone of the store's timestamp columns.
const UTC: &str = "UTC";

fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some(UTC.into()))
}

/// The resource attribute promoted to the `service_name` column.
const SERVICE_NAME_ATTRIBUTE: &str = "service.name";

/// Most frames of one stack. Profilers cut a stack at a depth they choose, 2,048 frames at
/// the most by default, while an export can name one location many times, so a few bytes can
/// describe a stack of any depth. A profile with a deeper stack is rejected, not cut: a cut
/// stack is a different stack.
pub const MAX_STACK_FRAMES: usize = 4096;

/// The bounds of one conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Most rows of one batch.
    pub batch_rows: usize,
    /// Most sample observations of one export: the rows it would be stored as, counting
    /// those of a profile that is rejected. A row takes memory of its own, apart from its
    /// text: its numbers, and a view of 16 bytes for each of its texts, which holds a text
    /// of up to 12 bytes whole. One sample can list millions of values.
    pub export_rows: usize,
    /// Most bytes of text an export may take: what its stacks and their ids, the frames of
    /// its locations, its attributes and its ids render to, each counted once however many
    /// rows hold it, and what the buffers of its batches hold, where a batch holds each of
    /// its texts of more than 12 bytes once. This bounds the memory the conversion takes
    /// for text, since a row holds a view of its text and not a copy; the views themselves
    /// are bounded by [`Self::export_rows`]. The bound is on the bytes of the text: the
    /// buffer a text is written to grows by doubling, so it can reserve up to twice the
    /// text's length, and the numbers of one frame, at most a few hundred bytes, are
    /// written before the frame is checked.
    pub export_string_bytes: usize,
}

/// Why an export is not converted at all.
#[derive(Debug, Snafu)]
pub enum StoreError {
    /// The export's dictionary cannot be read, so no index in the export can be.
    #[snafu(display("{source}"))]
    UnreadableDictionary { source: DictionaryError },
    /// The export's text, as it is rendered and as its batches hold it, is more than an
    /// export's may be.
    #[snafu(display("the export takes more than {limit} bytes of text"))]
    ExportTooLarge { limit: usize },
    /// The export holds more sample observations than an export may.
    #[snafu(display("the export holds more than {limit} sample observations"))]
    TooManyRows { limit: usize },
    /// A batch could not be assembled.
    #[snafu(display("{source}"))]
    Batch { source: ArrowError },
}

fn non_empty(text: &str) -> Option<&str> {
    (!text.is_empty()).then_some(text)
}

/// The digits an id, and an escaped control character, are written with. A trace, span or
/// profile id is stored as lowercase hexadecimal, or as NULL when it is absent or all zero
/// (an invalid id in W3C Trace Context, which some senders write in place of none). An id
/// of an unexpected length is stored as sent.
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Appends `text` as a JSON string, escaped as `serde_json` escapes it: `"` and `\`, the
/// control characters with a short escape (`\b`, `\t`, `\n`, `\f`, `\r`) by it, every other
/// control character as `\u00XX` in lowercase hexadecimal, and everything else as is.
///
/// # Errors
///
/// [`RenderError::TooLarge`] when `out` would hold more than `limit` bytes. A text is as
/// long as its sender made it, and six times that when it is control characters, so the
/// size is checked before the text is written and again at each escape: `out` is never
/// more than one escape past the limit.
fn push_json_string(out: &mut String, text: &str, limit: usize) -> Result<(), RenderError> {
    // What is left of the text takes at least its own length, and the closing quote.
    let fits = |out: &str, left: usize| out.len().saturating_add(left).saturating_add(1) <= limit;
    out.push('"');
    if !fits(out, text.len()) {
        out.pop();
        return Err(RenderError::TooLarge);
    }
    let mut start = 0;
    for (position, byte) in text.bytes().enumerate() {
        let short = match byte {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0x08 => "\\b",
            0x0c => "\\f",
            0x00..=0x1f => "",
            _ => continue,
        };
        // Every escaped byte is ASCII, so both slices start and end on character boundaries.
        out.push_str(&text[start..position]);
        if short.is_empty() {
            out.push_str("\\u00");
            out.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
            out.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
        } else {
            out.push_str(short);
        }
        start = position + 1;
        if !fits(out, text.len() - start) {
            return Err(RenderError::TooLarge);
        }
    }
    out.push_str(&text[start..]);
    out.push('"');
    Ok(())
}

/// The fixed schema of the rows. Every text column is a string-view column: rows that hold
/// the same text, such as a stack, share one copy of it.
pub static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new(TIME_COLUMN, timestamp_type(), false),
        Field::new("value", DataType::Int64, false),
        Field::new("sample_type", DataType::Utf8View, true),
        Field::new("sample_unit", DataType::Utf8View, true),
        Field::new("function", DataType::Utf8View, true),
        Field::new("stack", DataType::Utf8View, true),
        Field::new("stack_id", DataType::Utf8View, true),
        Field::new("attributes", DataType::Utf8View, true),
        Field::new("trace_id", DataType::Utf8View, true),
        Field::new("span_id", DataType::Utf8View, true),
        Field::new("profile_id", DataType::Utf8View, true),
        Field::new("profile_timestamp", timestamp_type(), true),
        Field::new("profile_duration_ns", DataType::Int64, true),
        Field::new("period_type", DataType::Utf8View, true),
        Field::new("period_unit", DataType::Utf8View, true),
        Field::new("period", DataType::Int64, true),
        Field::new("profile_attributes", DataType::Utf8View, true),
        Field::new("dropped_attributes_count", DataType::UInt32, true),
        Field::new("original_payload_format", DataType::Utf8View, true),
        Field::new("service_name", DataType::Utf8View, true),
        Field::new("resource_attributes", DataType::Utf8View, true),
        Field::new("resource_schema_url", DataType::Utf8View, true),
        Field::new("scope_name", DataType::Utf8View, true),
        Field::new("scope_version", DataType::Utf8View, true),
        Field::new("scope_attributes", DataType::Utf8View, true),
        Field::new("scope_schema_url", DataType::Utf8View, true),
    ]))
});

/// The last instant a nanosecond timestamp holds, as the messages name it.
const LAST_TIMESTAMP: &str = "2262-04-11T23:47:16Z";

/// Why a profile is not stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// A reference of the profile, or of its resource or scope, cannot be followed.
    Reference(ReferenceError),
    /// A sample's values and timestamps are not observations.
    Shape(ShapeError),
    /// The profile's time, or the time of one of its samples, is past the last instant a
    /// nanosecond timestamp holds.
    Time,
    /// The profile's duration is more nanoseconds than a 64-bit signed integer holds.
    Duration,
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reference(error) => error.fmt(f),
            Self::Shape(error) => error.fmt(f),
            Self::Time => write!(f, "a time is after {LAST_TIMESTAMP}"),
            Self::Duration => write!(f, "its duration is more than {} nanoseconds", i64::MAX),
        }
    }
}

impl From<ReferenceError> for Rejection {
    fn from(error: ReferenceError) -> Self {
        Self::Reference(error)
    }
}

impl From<ShapeError> for Rejection {
    fn from(error: ShapeError) -> Self {
        Self::Shape(error)
    }
}

/// Writes the keys of a JSON object whose keys need no escaping, with the commas between
/// them.
struct ObjectWriter<'o> {
    out: &'o mut String,
    empty: bool,
    /// The most bytes `out` may hold: a text is refused before it is written past it.
    limit: usize,
}

impl<'o> ObjectWriter<'o> {
    fn open(out: &'o mut String, limit: usize) -> Self {
        out.push('{');
        Self {
            out,
            empty: true,
            limit,
        }
    }

    /// Writes `"name":`; the caller writes the value to [`Self::out`] next.
    fn key(&mut self, name: &str) -> &mut String {
        if !self.empty {
            self.out.push(',');
        }
        self.empty = false;
        self.out.push('"');
        self.out.push_str(name);
        self.out.push_str("\":");
        self.out
    }

    fn string(&mut self, name: &str, value: &str) -> Result<(), RenderError> {
        let limit = self.limit;
        push_json_string(self.key(name), value, limit)
    }

    /// A value that is JSON already, such as a rendered list of attributes. Many frames
    /// hold the same one, so its size is checked before it is copied.
    fn json(&mut self, name: &str, value: &str) -> Result<(), RenderError> {
        let limit = self.limit;
        let out = self.key(name);
        if out.len().saturating_add(value.len()) > limit {
            return Err(RenderError::TooLarge);
        }
        out.push_str(value);
        Ok(())
    }

    /// A 64-bit unsigned number as a hexadecimal string, as addresses are written. A JSON
    /// number would be rounded by readers that parse numbers as doubles.
    fn hex(&mut self, name: &str, value: u64) {
        // Writing to a `String` cannot fail.
        let _ = write!(self.key(name), "\"{value:#x}\"");
    }

    fn integer(&mut self, name: &str, value: i64) {
        // Writing to a `String` cannot fail.
        let _ = write!(self.key(name), "{value}");
    }

    fn close(self) {
        self.out.push('}');
    }
}

/// A key of more bytes than this is found by where it is held, and its text is hashed
/// once for each place the export holds it. A shorter key is found by its text each time
/// it is named.
const LONG_KEY_BYTES: usize = 64;

/// The long keys of an export. Many attributes can name one string of the string table as
/// their key, and a list can name one attribute as often as it likes, so a few bytes can
/// repeat a key of any length. The text of a long key is hashed once for each place the
/// export holds it, and compared once there when another place holds the same text,
/// however often the key is named and however many long keys the export has: the work of
/// telling keys apart follows the bytes of the export and the lengths of its lists, not
/// the lengths of the keys a list names.
#[derive(Default)]
struct LongKeys<'a> {
    /// The number of the text of each long key, by where the key is held and its length.
    by_address: Map<(usize, usize), usize>,
    /// The number of each text a long key holds: two keys with one text have one number.
    by_text: Map<Hashed<'a, str>, usize>,
    /// What hashes the texts of the long keys.
    hashing: Hashing,
}

/// What hashes the keys of the maps a conversion keeps. A test build counts the bytes it
/// is given ([`work`]), so a test can bound the hashing a conversion does.
#[cfg(not(test))]
type Hashing = std::hash::RandomState;
#[cfg(test)]
type Hashing = work::CountingState;

/// A map a conversion keeps.
type Map<K, V> = HashMap<K, V, Hashing>;

/// Something long to read, a text or a list, with its hash. A map keyed by it places and
/// moves its entries by the hash: what is long is read once to be found, and never again
/// as the map grows.
struct Hashed<'a, T: ?Sized> {
    hash: u64,
    value: &'a T,
}

impl<'a, T: Hash + ?Sized> Hashed<'a, T> {
    fn new(hashing: &Hashing, value: &'a T) -> Self {
        Self {
            hash: hashing.hash_one(value),
            value,
        }
    }
}

impl<T: ?Sized> Hash for Hashed<'_, T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl<T: PartialEq + ?Sized> PartialEq for Hashed<'_, T> {
    /// The contents are read only when the hashes are the same.
    fn eq(&self, other: &Self) -> bool {
        if self.hash != other.hash {
            return false;
        }
        #[cfg(test)]
        work::compared(size_of_val(self.value));
        self.value == other.value
    }
}

impl<T: Eq + ?Sized> Eq for Hashed<'_, T> {}

/// What tells one key of a list from another: two keys with the same text are one key.
#[derive(Debug, PartialEq, Eq, Hash)]
enum KeyId<'a> {
    /// A key of at most [`LONG_KEY_BYTES`], which is its own text.
    Text(&'a str),
    /// The number [`LongKeys`] gives the text of a longer key.
    Long(usize),
}

impl<'a> LongKeys<'a> {
    fn id(&mut self, key: &'a str) -> KeyId<'a> {
        if key.len() <= LONG_KEY_BYTES {
            return KeyId::Text(key);
        }
        // The export is not written to while it is converted, so two keys held at one
        // address with one length hold one text.
        let address = (key.as_ptr().addr(), key.len());
        if let Some(number) = self.by_address.get(&address) {
            return KeyId::Long(*number);
        }
        let text = Hashed::new(&self.hashing, key);
        let next = self.by_text.len();
        let number = *self.by_text.entry(text).or_insert(next);
        self.by_address.insert(address, number);
        KeyId::Long(number)
    }
}

/// The entries of one list of attributes, a repeated key keeping its last value, as the
/// attributes JSON of every OTLP store does.
struct LastValues<'a, V> {
    /// Where the entry of each key is in `entries`.
    places: Map<KeyId<'a>, usize>,
    /// One entry for each key, in the order the keys were first given.
    entries: Vec<(&'a str, V)>,
}

impl<'a, V> LastValues<'a, V> {
    fn new() -> Self {
        Self {
            places: Map::default(),
            entries: Vec::new(),
        }
    }

    /// Gives `key` the value `value`, in place of any value the key had.
    fn put(&mut self, keys: &mut LongKeys<'a>, key: &'a str, value: V) {
        match self.places.entry(keys.id(key)) {
            Entry::Occupied(place) => {
                if let Some(entry) = self.entries.get_mut(*place.get()) {
                    entry.1 = value;
                }
            }
            Entry::Vacant(place) => {
                place.insert(self.entries.len());
                self.entries.push((key, value));
            }
        }
    }

    /// The entries sorted by key. No two hold the same text, and each is written, so a
    /// comparison reads no more than the text of two keys the list writes.
    fn sorted(mut self) -> Vec<(&'a str, V)> {
        self.entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
        self.entries
    }
}

/// Why something an export names cannot be rendered.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RenderError {
    /// A reference in it cannot be followed, which rejects the profile that names it.
    Reference(ReferenceError),
    /// It takes more string bytes than the rows of an export may, so the export is refused.
    /// An export names a string, a location or a stack by index as often as it likes, so a
    /// few bytes can describe text of any size: the size is checked while the text is
    /// written, not once it is held.
    TooLarge,
}

impl From<ReferenceError> for RenderError {
    fn from(error: ReferenceError) -> Self {
        Self::Reference(error)
    }
}

/// Fails once `out` holds more than `limit` bytes.
fn within(out: &str, limit: usize) -> Result<(), RenderError> {
    if out.len() > limit {
        return Err(RenderError::TooLarge);
    }
    Ok(())
}

/// Appends an attribute value as JSON, with every string and key the value names by
/// string-table index read from `dictionary`.
///
/// Null, booleans, integers, finite doubles and strings keep their JSON type; arrays and
/// key-value lists nest. Bytes become `{"bytes": "<base64>"}` and NaN or an infinity becomes
/// `{"double": "NaN"}`, so neither reads as a string attribute that holds the same text.
///
/// # Errors
///
/// [`RenderError::TooLarge`] once `out` holds more than `limit` bytes, checked before a
/// string or bytes are written, after each entry of an array, and after each key and each
/// value of a key-value list.
fn write_value<'a>(
    out: &mut String,
    dictionary: &Dictionary<'a>,
    keys: &mut LongKeys<'a>,
    value: Option<&'a AnyValue>,
    limit: usize,
) -> Result<(), RenderError> {
    let Some(value) = value.and_then(|value| value.value.as_ref()) else {
        out.push_str("null");
        return Ok(());
    };
    match value {
        any_value::Value::StringValue(text) => push_json_string(out, text, limit)?,
        any_value::Value::StringValueStrindex(index) => {
            push_json_string(out, dictionary.string(*index)?, limit)?;
        }
        any_value::Value::BoolValue(flag) => out.push_str(if *flag { "true" } else { "false" }),
        any_value::Value::IntValue(integer) => {
            // Writing to a `String` cannot fail.
            let _ = write!(out, "{integer}");
        }
        // NaN and infinities have no JSON number form; tag them so they stay distinct from
        // strings such as "NaN". A finite double is written as serde_json writes it.
        any_value::Value::DoubleValue(double) => {
            if let Some(number) = serde_json::Number::from_f64(*double) {
                // Writing to a `String` cannot fail.
                let _ = write!(out, "{number}");
            } else {
                out.push_str("{\"double\":");
                push_json_string(out, &double.to_string(), limit)?;
                out.push('}');
            }
        }
        // Standard base64 has no character JSON escapes.
        any_value::Value::BytesValue(bytes) => {
            // Checked before the bytes are encoded: base64 is four characters for every
            // three bytes, in an object of twelve characters more.
            let encoded = bytes.len().div_ceil(3).saturating_mul(4).saturating_add(12);
            if out.len().saturating_add(encoded) > limit {
                return Err(RenderError::TooLarge);
            }
            out.push_str("{\"bytes\":\"");
            base64::engine::general_purpose::STANDARD.encode_string(bytes, out);
            out.push_str("\"}");
        }
        any_value::Value::ArrayValue(array) => {
            out.push('[');
            for (position, value) in array.values.iter().enumerate() {
                if position > 0 {
                    out.push(',');
                }
                write_value(out, dictionary, keys, Some(value), limit)?;
                within(out, limit)?;
            }
            out.push(']');
        }
        any_value::Value::KvlistValue(list) => {
            let mut entries = LastValues::new();
            for entry in &list.values {
                entries.put(keys, dictionary.key(entry)?, entry.value.as_ref());
            }
            write_object(out, dictionary, keys, entries.sorted(), limit)?;
        }
    }
    Ok(())
}

/// Appends `entries`, sorted by key with no key repeated, as a JSON object.
fn write_object<'a>(
    out: &mut String,
    dictionary: &Dictionary<'a>,
    keys: &mut LongKeys<'a>,
    entries: Vec<(&'a str, Option<&'a AnyValue>)>,
    limit: usize,
) -> Result<(), RenderError> {
    out.push('{');
    for (position, (key, value)) in entries.into_iter().enumerate() {
        if position > 0 {
            out.push(',');
        }
        push_json_string(out, key, limit)?;
        out.push(':');
        // Before the value is written: a list inside a list writes its own keys first, and
        // every one of them may name the same long string.
        within(out, limit)?;
        write_value(out, dictionary, keys, value, limit)?;
        within(out, limit)?;
    }
    out.push('}');
    Ok(())
}

/// Attributes as a JSON object with keys in sorted order, a repeated key keeping its last
/// value. Units are not stored.
fn attributes_json<'a>(
    dictionary: &Dictionary<'a>,
    keys: &mut LongKeys<'a>,
    attributes: &[Attribute<'a>],
    limit: usize,
) -> Result<String, RenderError> {
    let mut entries = LastValues::new();
    for attribute in attributes {
        entries.put(keys, attribute.key, attribute.value);
    }
    let mut json = String::new();
    write_object(&mut json, dictionary, keys, entries.sorted(), limit)?;
    Ok(json)
}

/// The JSON of no attributes.
const NO_ATTRIBUTES: &str = "{}";

/// The frames of one location of an export, as its stacks hold them.
struct LocationColumns<'a> {
    /// The location's frames as JSON objects separated by commas, the innermost first.
    json: String,
    /// How many frames those are: one per line, and one for a location with no line.
    frames: usize,
    /// The function of the innermost frame; empty when it has no name.
    leaf_function: &'a str,
}

/// The columns of one stack of an export, shared by every sample observation of it.
struct StackColumns<'a> {
    /// The stack as a JSON array of frames, leaf first.
    json: String,
    /// 32 hexadecimal digits: the [`stack_id`] of `json`.
    id: String,
    /// The function of the leaf frame; `None` when the stack has no frame or the leaf has
    /// no name.
    function: Option<&'a str>,
}

/// The length of a stack's id: the 128 bits of its hash as hexadecimal digits.
const STACK_ID_HEX_DIGITS: usize = 32;

/// The id of a stack: its JSON hashed with `XxHash3_128` (seed 0), as 32 lowercase
/// hexadecimal digits. Equal stacks have equal ids, in every export and every version, so
/// the algorithm is part of the stored data and must not change.
fn stack_id(stack_json: &str) -> String {
    format!(
        "{:032x}",
        twox_hash::XxHash3_128::oneshot(stack_json.as_bytes())
    )
}

/// The outcome of a rendering that is kept: a failed lookup is kept too, so an export that
/// names one bad entry many times follows it once.
type Kept<T> = Result<Rc<T>, ReferenceError>;

/// One entry of an export's attribute table, as the attributes that name it hold it.
struct AttributeText<'a> {
    key: &'a str,
    /// The attribute's value as JSON.
    value: String,
}

/// A list of attributes as a frame holds it: a frame names its attributes only when it
/// has some.
fn some_attributes(json: Option<&str>) -> Option<&str> {
    json.filter(|json| *json != NO_ATTRIBUTES)
}

/// The attributes a frame holds, as JSON: those of its location and of its mapping, each
/// `None` when there are none.
#[derive(Clone, Copy)]
struct FrameAttributes<'j> {
    location: Option<&'j str>,
    mapping: Option<&'j str>,
}

/// The ids of the span a sample links to, as they are stored.
#[derive(Default)]
struct LinkColumns {
    trace_id: Option<String>,
    span_id: Option<String>,
}

/// What an export's dictionary gives each stack, location, link, attribute and list of
/// attributes, rendered once however many samples name it.
struct Rendered<'a> {
    dictionary: Dictionary<'a>,
    /// Each entry of the attribute table that was named; `None` for one that names no
    /// attribute.
    attributes: Map<i32, Result<Option<Rc<AttributeText<'a>>>, ReferenceError>>,
    /// The JSON of each list of attribute indices. A list is found by its contents, which
    /// costs its length each time it is looked up, so what many others name is found by
    /// its own index first.
    attribute_sets: Map<Hashed<'a, [i32]>, Kept<str>>,
    /// What hashes the lists of attribute indices.
    hashing: Hashing,
    /// The JSON of the attributes of each mapping that was named.
    mapping_attributes: Map<i32, Kept<str>>,
    /// The long keys of the attributes rendered so far.
    keys: LongKeys<'a>,
    locations: Map<i32, Kept<LocationColumns<'a>>>,
    stacks: Map<i32, Kept<StackColumns<'a>>>,
    links: Map<i32, Kept<LinkColumns>>,
    /// Scratch for a location's frames, reused across locations.
    frames: Vec<Frame<'a>>,
    /// The bytes of text the renderings may still take: what an export may render to, less
    /// what is rendered. Every rendering is held until the export is converted.
    budget: usize,
}

/// The outcome of a rendering, to keep under its index: `Err` when the export is refused,
/// which keeps nothing.
fn kept<T>(rendered: Result<T, RenderError>) -> Result<Result<T, ReferenceError>, RenderError> {
    match rendered {
        Ok(rendered) => Ok(Ok(rendered)),
        Err(RenderError::Reference(error)) => Ok(Err(error)),
        Err(RenderError::TooLarge) => Err(RenderError::TooLarge),
    }
}

impl<'a> Rendered<'a> {
    fn new(dictionary: Dictionary<'a>, budget: usize) -> Self {
        Self {
            dictionary,
            attributes: Map::default(),
            attribute_sets: Map::default(),
            hashing: Hashing::default(),
            mapping_attributes: Map::default(),
            keys: LongKeys::default(),
            locations: Map::default(),
            stacks: Map::default(),
            links: Map::default(),
            frames: Vec::new(),
            budget,
        }
    }

    /// Takes the bytes of a rendering from the budget.
    fn spend(&mut self, bytes: usize) -> Result<(), RenderError> {
        self.budget = self
            .budget
            .checked_sub(bytes)
            .ok_or(RenderError::TooLarge)?;
        Ok(())
    }

    /// A string to write `bytes` of text into, taken from the budget before it is
    /// allocated.
    fn reserve(&mut self, bytes: usize) -> Result<String, RenderError> {
        self.spend(bytes)?;
        Ok(String::with_capacity(bytes))
    }

    /// An id as it is stored, taken from the budget before it is written: an id is as long
    /// as its sender made it.
    fn id(&mut self, id: &[u8]) -> Result<Option<String>, RenderError> {
        if id.iter().all(|byte| *byte == 0) {
            return Ok(None);
        }
        let mut hex = self.reserve(id.len().saturating_mul(2))?;
        for byte in id {
            hex.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
            hex.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
        }
        Ok(Some(hex))
    }

    /// `attributes` as JSON, within the budget.
    fn attributes_json(&mut self, attributes: &[Attribute<'a>]) -> Result<String, RenderError> {
        let json = attributes_json(&self.dictionary, &mut self.keys, attributes, self.budget)?;
        self.spend(json.len())?;
        Ok(json)
    }

    /// The entry `index` names in the attribute table; `None` when it names no attribute.
    /// An entry is checked and its value rendered once, however many lists name it.
    fn attribute(&mut self, index: i32) -> Result<Option<Rc<AttributeText<'a>>>, RenderError> {
        if let Some(known) = self.attributes.get(&index) {
            return known.clone().map_err(RenderError::Reference);
        }
        let rendered = match self.dictionary.attribute(index) {
            Ok(Some(attribute)) => {
                let mut value = String::new();
                let written = write_value(
                    &mut value,
                    &self.dictionary,
                    &mut self.keys,
                    attribute.value,
                    self.budget,
                );
                written.and_then(|()| self.spend(value.len())).map(|()| {
                    Some(Rc::new(AttributeText {
                        key: attribute.key,
                        value,
                    }))
                })
            }
            Ok(None) => Ok(None),
            Err(error) => Err(RenderError::Reference(error)),
        };
        let kept = kept(rendered)?;
        self.attributes.insert(index, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    /// The JSON of the attributes `indices` name: an object with keys in sorted order, a
    /// repeated key keeping its last value. Units are not stored.
    fn attributes(&mut self, indices: &'a [i32]) -> Result<Rc<str>, RenderError> {
        let list = Hashed::new(&self.hashing, indices);
        if let Some(known) = self.attribute_sets.get(&list) {
            return known.clone().map_err(RenderError::Reference);
        }
        let mut json = String::new();
        let written = self
            .write_attributes(indices, &mut json)
            .and_then(|()| self.spend(json.len()));
        let kept = kept(written.map(|()| Rc::from(json)))?;
        self.attribute_sets.insert(list, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    /// The JSON of the attributes of `mapping`, the mapping `index` names, found by that
    /// index however many locations are in the mapping.
    fn mapping_attributes(
        &mut self,
        index: i32,
        mapping: &'a Mapping,
    ) -> Result<Rc<str>, RenderError> {
        if let Some(known) = self.mapping_attributes.get(&index) {
            return known.clone().map_err(RenderError::Reference);
        }
        let kept = kept(self.attributes(&mapping.attribute_indices))?;
        self.mapping_attributes.insert(index, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    /// Appends the attributes `indices` name to `json`, as an object.
    ///
    /// # Errors
    ///
    /// [`RenderError::TooLarge`] before a value is copied that would take `json` past the
    /// budget: a list names an attribute of any size, as often as it likes.
    fn write_attributes(&mut self, indices: &[i32], json: &mut String) -> Result<(), RenderError> {
        let mut entries = LastValues::new();
        for index in indices {
            if let Some(attribute) = self.attribute(*index)? {
                entries.put(&mut self.keys, attribute.key, attribute);
            }
        }
        json.push('{');
        for (position, (key, attribute)) in entries.sorted().into_iter().enumerate() {
            if position > 0 {
                json.push(',');
            }
            push_json_string(json, key, self.budget)?;
            json.push(':');
            if json.len().saturating_add(attribute.value.len()) > self.budget {
                return Err(RenderError::TooLarge);
            }
            json.push_str(&attribute.value);
        }
        json.push('}');
        Ok(())
    }

    /// The ids of the span the link `index` names, rendered once however many samples name
    /// it; no ids for index 0.
    fn link(&mut self, index: i32) -> Result<Rc<LinkColumns>, RenderError> {
        if let Some(known) = self.links.get(&index) {
            return known.clone().map_err(RenderError::Reference);
        }
        let rendered = match self.dictionary.link(index) {
            Ok(Some(link)) => self.id(&link.trace_id).and_then(|trace_id| {
                Ok(LinkColumns {
                    trace_id,
                    span_id: self.id(&link.span_id)?,
                })
            }),
            Ok(None) => Ok(LinkColumns::default()),
            Err(error) => Err(RenderError::Reference(error)),
        };
        let kept = kept(rendered.map(Rc::new))?;
        self.links.insert(index, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    /// Appends one frame as a JSON object that holds only the keys the frame has a value
    /// for, in a fixed order, so equal frames are equal text. `attributes` are those of the
    /// frame's location and of its mapping, when they have some.
    ///
    /// # Errors
    ///
    /// [`RenderError::TooLarge`] before a text is written that would take `out` past
    /// `limit`: a frame names strings of any size, and its attributes are a copy of a text
    /// that every frame of the location holds.
    fn write_frame(
        out: &mut String,
        frame: &Frame<'a>,
        attributes: FrameAttributes<'_>,
        limit: usize,
    ) -> Result<(), RenderError> {
        // A frame names its mapping only when the mapping says something. OTLP gives a
        // dictionary entry no meaning but its value, so a mapping whose every field is zero
        // or names nothing is the zero mapping, whichever index it has.
        let mapping = frame.mapping.filter(|mapping| {
            !frame.mapping_file.is_empty()
                || mapping.memory_start != 0
                || mapping.memory_limit != 0
                || mapping.file_offset != 0
                || attributes.mapping.is_some()
        });
        let mut object = ObjectWriter::open(out, limit);
        if !frame.function.is_empty() {
            object.string("function", frame.function)?;
        }
        // The name the system knows a function by, when it is another name: a profiler
        // that has no other name for a function, as Go's, gives its name twice.
        if !frame.system_name.is_empty() && frame.system_name != frame.function {
            object.string("system_name", frame.system_name)?;
        }
        if !frame.file.is_empty() {
            object.string("file", frame.file)?;
        }
        if frame.line != 0 {
            object.integer("line", frame.line);
        }
        if frame.column != 0 {
            object.integer("column", frame.column);
        }
        if frame.start_line != 0 {
            object.integer("start_line", frame.start_line);
        }
        if frame.inlined {
            object.key("inlined").push_str("true");
        }
        if let Some(location) = frame.location
            && location.address != 0
        {
            object.hex("address", location.address);
        }
        if let Some(attributes) = attributes.location {
            object.json("attributes", attributes)?;
        }
        if let Some(mapping) = mapping {
            let mut of_mapping = ObjectWriter::open(object.key("mapping"), limit);
            if !frame.mapping_file.is_empty() {
                of_mapping.string("file", frame.mapping_file)?;
            }
            if mapping.memory_start != 0 {
                of_mapping.hex("memory_start", mapping.memory_start);
            }
            if mapping.memory_limit != 0 {
                of_mapping.hex("memory_limit", mapping.memory_limit);
            }
            if mapping.file_offset != 0 {
                of_mapping.hex("file_offset", mapping.file_offset);
            }
            if let Some(attributes) = attributes.mapping {
                of_mapping.json("attributes", attributes)?;
            }
            of_mapping.close();
        }
        object.close();
        Ok(())
    }

    /// The frames of the location `index` names.
    fn location(&mut self, index: i32) -> Result<Rc<LocationColumns<'a>>, RenderError> {
        if let Some(known) = self.locations.get(&index) {
            return known.clone().map_err(RenderError::Reference);
        }
        let kept = kept(self.render_location(index).map(Rc::new))?;
        self.locations.insert(index, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    fn render_location(&mut self, index: i32) -> Result<LocationColumns<'a>, RenderError> {
        let mut frames = std::mem::take(&mut self.frames);
        frames.clear();
        let mut json = String::new();
        let written = self.write_frames(index, &mut frames, &mut json);
        let location = written.map(|()| LocationColumns {
            frames: frames.len(),
            leaf_function: frames.first().map_or("", |frame| frame.function),
            json,
        });
        self.frames = frames;
        let location = location?;
        self.spend(location.json.len())?;
        Ok(location)
    }

    /// Reads the frames of the location `index` names into `frames`, and appends them to
    /// `json` as objects separated by commas.
    ///
    /// # Errors
    ///
    /// [`RenderError::TooLarge`] once `json` holds more than the budget, checked before each
    /// text of a frame is written and after each frame: a location lists as many lines as
    /// it likes.
    fn write_frames(
        &mut self,
        index: i32,
        frames: &mut Vec<Frame<'a>>,
        json: &mut String,
    ) -> Result<(), RenderError> {
        self.dictionary
            .location_frames(index, MAX_STACK_FRAMES, frames)?;
        // The frames of a location hold its attributes and its mapping's, which are read
        // once for the location, not once a frame: a location lists thousands of lines.
        let (location, mapping) = frames
            .first()
            .map_or((None, None), |frame| (frame.location, frame.mapping));
        let of_location = match location {
            Some(location) => Some(self.attributes(&location.attribute_indices)?),
            None => None,
        };
        let of_mapping = match (location, mapping) {
            (Some(location), Some(mapping)) => {
                Some(self.mapping_attributes(location.mapping_index, mapping)?)
            }
            _ => None,
        };
        let attributes = FrameAttributes {
            location: some_attributes(of_location.as_deref()),
            mapping: some_attributes(of_mapping.as_deref()),
        };
        for (position, frame) in frames.iter().enumerate() {
            if position > 0 {
                json.push(',');
            }
            Self::write_frame(json, frame, attributes, self.budget)?;
            within(json, self.budget)?;
        }
        Ok(())
    }

    /// The columns of the stack `index` names.
    fn stack(&mut self, index: i32) -> Result<Rc<StackColumns<'a>>, RenderError> {
        if let Some(known) = self.stacks.get(&index) {
            return known.clone().map_err(RenderError::Reference);
        }
        let kept = kept(self.render_stack(index).map(Rc::new))?;
        self.stacks.insert(index, kept.clone());
        kept.map_err(RenderError::Reference)
    }

    fn render_stack(&mut self, index: i32) -> Result<StackColumns<'a>, RenderError> {
        let indices = self.dictionary.stack(index)?;
        // The stack's locations and the size of the text they add up to, which is taken
        // from the budget before any of it is written: a stack names a location as often
        // as it likes. Every location is at least one frame, so the limit on frames bounds
        // the locations held too.
        let mut locations = Vec::with_capacity(indices.len().min(MAX_STACK_FRAMES));
        let mut frames = 0_usize;
        let mut bytes = "[]".len();
        for location_index in indices {
            let location = self.location(*location_index)?;
            frames = frames.saturating_add(location.frames);
            if frames > MAX_STACK_FRAMES {
                return Err(ReferenceError::TooManyFrames {
                    limit: MAX_STACK_FRAMES,
                }
                .into());
            }
            // A comma before every location but the first.
            bytes = bytes
                .saturating_add(location.json.len())
                .saturating_add(usize::from(!locations.is_empty()));
            locations.push(location);
        }
        let mut json = self.reserve(bytes)?;
        // The stack's id is text of its own.
        self.spend(STACK_ID_HEX_DIGITS)?;
        json.push('[');
        for (position, location) in locations.iter().enumerate() {
            if position > 0 {
                json.push(',');
            }
            json.push_str(&location.json);
        }
        json.push(']');
        Ok(StackColumns {
            id: stack_id(&json),
            function: locations
                .first()
                .and_then(|leaf| non_empty(leaf.leaf_function)),
            json,
        })
    }
}

/// Columns shared by every row of one resource.
struct ResourceColumns<'a> {
    attributes: String,
    service_name: Option<&'a str>,
    schema_url: Option<&'a str>,
}

/// Columns shared by every row of one instrumentation scope.
struct ScopeColumns<'a> {
    name: Option<&'a str>,
    version: Option<&'a str>,
    attributes: String,
    schema_url: Option<&'a str>,
}

impl<'a> ResourceColumns<'a> {
    /// A profiles export may write a resource attribute's key, and a string it holds, as a
    /// string-table index.
    fn new(
        rendered: &mut Rendered<'a>,
        attributes: &'a [KeyValue],
        schema_url: &'a str,
    ) -> Result<Self, RenderError> {
        let dictionary = rendered.dictionary;
        let attributes = dictionary.keyed_attributes(attributes)?;
        // A repeated key keeps its last value, as in the attributes JSON.
        let service_name = match attributes
            .iter()
            .rev()
            .find(|attribute| attribute.key == SERVICE_NAME_ATTRIBUTE)
            .and_then(|attribute| attribute.value)
            .and_then(|value| value.value.as_ref())
        {
            Some(any_value::Value::StringValue(name)) => Some(name.as_str()),
            Some(any_value::Value::StringValueStrindex(index)) => Some(dictionary.string(*index)?),
            _ => None,
        };
        Ok(Self {
            attributes: rendered.attributes_json(&attributes)?,
            service_name,
            schema_url: non_empty(schema_url),
        })
    }
}

impl<'a> ScopeColumns<'a> {
    fn new(
        rendered: &mut Rendered<'a>,
        scope: Option<&'a InstrumentationScope>,
        schema_url: &'a str,
    ) -> Result<Self, RenderError> {
        let attributes = rendered
            .dictionary
            .keyed_attributes(scope.map_or(&[][..], |scope| scope.attributes.as_slice()))?;
        Ok(Self {
            name: scope.and_then(|scope| non_empty(&scope.name)),
            version: scope.and_then(|scope| non_empty(&scope.version)),
            attributes: rendered.attributes_json(&attributes)?,
            schema_url: non_empty(schema_url),
        })
    }
}

/// One sample of a profile that is stored, with what its rows share.
struct ResolvedSample<'a> {
    sample: &'a Sample,
    stack: Rc<StackColumns<'a>>,
    /// The sample's attributes as JSON.
    attributes: Rc<str>,
    /// The ids of the span the sample links to.
    link: Rc<LinkColumns>,
}

/// A profile that is stored: every reference in it resolved, and every time fits.
struct ResolvedProfile<'a> {
    profile: &'a Profile,
    resource: Rc<ResourceColumns<'a>>,
    scope: Rc<ScopeColumns<'a>>,
    sample_type: Option<&'a str>,
    sample_unit: Option<&'a str>,
    period_type: Option<&'a str>,
    period_unit: Option<&'a str>,
    /// The profile's attributes as JSON.
    attributes: Rc<str>,
    /// The profile's id as it is stored.
    profile_id: Option<String>,
    /// When the profile started; `None` when it does not say.
    timestamp: Option<i64>,
    duration_ns: i64,
    samples: Vec<ResolvedSample<'a>>,
    /// Its rows, one per sample observation.
    rows: usize,
}

/// Why a profile gives no rows.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Unstored {
    /// The profile is rejected, and the export's other profiles are stored.
    Rejected(Rejection),
    /// What the profile names renders to more text than an export may, so the export is
    /// refused.
    TooLarge,
}

impl From<RenderError> for Unstored {
    fn from(error: RenderError) -> Self {
        match error {
            RenderError::Reference(error) => Self::Rejected(error.into()),
            RenderError::TooLarge => Self::TooLarge,
        }
    }
}

impl From<ReferenceError> for Unstored {
    fn from(error: ReferenceError) -> Self {
        Self::Rejected(error.into())
    }
}

impl From<ShapeError> for Unstored {
    fn from(error: ShapeError) -> Self {
        Self::Rejected(error.into())
    }
}

impl From<Rejection> for Unstored {
    fn from(rejection: Rejection) -> Self {
        Self::Rejected(rejection)
    }
}

/// A time as a timestamp, or the rejection for one past the last instant it holds.
fn in_timestamp_range(unix_nano: u64) -> Result<i64, Rejection> {
    i64::try_from(unix_nano).map_err(|_| Rejection::Time)
}

impl<'a> ResolvedProfile<'a> {
    fn new(
        rendered: &mut Rendered<'a>,
        profile: &'a Profile,
        resource: &Rc<ResourceColumns<'a>>,
        scope: &Rc<ScopeColumns<'a>>,
    ) -> Result<Self, Unstored> {
        let dictionary = rendered.dictionary;
        let (sample_type, sample_unit) = dictionary.value_type(profile.sample_type.as_ref())?;
        let (period_type, period_unit) = dictionary.value_type(profile.period_type.as_ref())?;
        let attributes = rendered.attributes(&profile.attribute_indices)?;
        let timestamp = match profile.time_unix_nano {
            0 => None,
            time => Some(in_timestamp_range(time)?),
        };
        // A duration of 0 is a duration: OTLP gives an instant profile, such as a heap
        // snapshot, one.
        let duration_ns = i64::try_from(profile.duration_nano).map_err(|_| Rejection::Duration)?;
        let mut samples = Vec::with_capacity(profile.samples.len());
        let mut rows = 0_usize;
        for sample in &profile.samples {
            for observation in observations(sample)? {
                if let Some(time) = observation.timestamp_unix_nano {
                    in_timestamp_range(time)?;
                }
                rows += 1;
            }
            let stack = rendered.stack(sample.stack_index)?;
            let attributes = rendered.attributes(&sample.attribute_indices)?;
            let link = rendered.link(sample.link_index)?;
            samples.push(ResolvedSample {
                sample,
                stack,
                attributes,
                link,
            });
        }
        Ok(Self {
            profile,
            resource: Rc::clone(resource),
            scope: Rc::clone(scope),
            sample_type: non_empty(sample_type),
            sample_unit: non_empty(sample_unit),
            period_type: non_empty(period_type),
            period_unit: non_empty(period_unit),
            attributes,
            profile_id: rendered.id(&profile.profile_id)?,
            timestamp,
            duration_ns,
            samples,
            rows,
        })
    }
}

/// The index of a row that has no text: a null.
const NO_TEXT: u32 = u32::MAX;

/// The longest text a string view holds in the view itself. A longer text is held in a
/// buffer of its column, once for every row of the batch that views it.
const MAX_INLINE_TEXT_BYTES: usize = 12;

/// A text column of one batch: each of its texts once, and for each row the index of its
/// text. Rows that are given the same string, by its address, share an index, so a stack
/// that a thousand rows of the batch hold is held once.
#[derive(Default)]
struct TextColumn<'t> {
    texts: Vec<&'t str>,
    /// The index of each text, by its address and length.
    index_of: Map<(usize, usize), u32>,
    /// The text of the last row, which the next row often holds too.
    last: Option<((usize, usize), u32)>,
    /// The index of each row's text, or [`NO_TEXT`].
    rows: Vec<u32>,
}

impl<'t> TextColumn<'t> {
    /// Appends a row's text, and returns the bytes the batch's buffers hold more for it: the
    /// text's length the first time the batch holds it, when it is too long for a view, and
    /// nothing otherwise.
    fn push(&mut self, text: Option<&'t str>) -> usize {
        let Some(text) = text else {
            self.rows.push(NO_TEXT);
            return 0;
        };
        let key = (text.as_ptr().addr(), text.len());
        if let Some((last, index)) = self.last
            && last == key
        {
            self.rows.push(index);
            return 0;
        }
        // A batch holds far fewer rows than an index does, so every text has one.
        let next = u32::try_from(self.texts.len()).unwrap_or(NO_TEXT);
        let index = *self.index_of.entry(key).or_insert(next);
        let mut added = 0;
        if index == next {
            self.texts.push(text);
            if text.len() > MAX_INLINE_TEXT_BYTES {
                added = text.len();
            }
        }
        self.last = Some((key, index));
        self.rows.push(index);
        added
    }

    /// The column's rows as string views of its texts, each text held once. The column is
    /// left empty.
    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        let texts = StringViewArray::from_iter_values(self.texts.drain(..));
        let rows: UInt32Array = self
            .rows
            .drain(..)
            .map(|index| (index != NO_TEXT).then_some(index))
            .collect();
        self.index_of.clear();
        self.last = None;
        arrow::compute::take(&texts, &rows, None)
    }
}

/// The text columns of [`SCHEMA`].
const TEXT_COLUMNS: usize = 20;

/// The columns of the batch that is being filled.
#[derive(Default)]
struct BatchColumns<'t> {
    timestamp: Vec<i64>,
    value: Vec<i64>,
    profile_timestamp: Vec<Option<i64>>,
    profile_duration_ns: Vec<i64>,
    period: Vec<Option<i64>>,
    dropped_attributes_count: Vec<u32>,
    /// The text columns, in the order of [`SCHEMA`].
    text: [TextColumn<'t>; TEXT_COLUMNS],
}

impl<'t> BatchColumns<'t> {
    fn rows(&self) -> usize {
        self.timestamp.len()
    }

    /// Appends one row, an observation of `sample`, a sample of `profile`, and returns the
    /// bytes of text the batch holds more for it.
    fn push(
        &mut self,
        timestamp: i64,
        value: i64,
        sample: &'t ResolvedSample<'_>,
        profile: &'t ResolvedProfile<'_>,
    ) -> usize {
        let (resource, scope) = (&profile.resource, &profile.scope);
        self.timestamp.push(timestamp);
        self.value.push(value);
        self.profile_timestamp.push(profile.timestamp);
        self.profile_duration_ns.push(profile.duration_ns);
        self.period
            .push((profile.profile.period != 0).then_some(profile.profile.period));
        self.dropped_attributes_count
            .push(profile.profile.dropped_attributes_count);
        // In the order of the text columns of `SCHEMA`.
        let texts: [Option<&'t str>; TEXT_COLUMNS] = [
            profile.sample_type,
            profile.sample_unit,
            sample.stack.function,
            Some(&sample.stack.json),
            Some(&sample.stack.id),
            Some(&sample.attributes),
            sample.link.trace_id.as_deref(),
            sample.link.span_id.as_deref(),
            profile.profile_id.as_deref(),
            profile.period_type,
            profile.period_unit,
            Some(&profile.attributes),
            non_empty(&profile.profile.original_payload_format),
            resource.service_name,
            Some(&resource.attributes),
            resource.schema_url,
            scope.name,
            scope.version,
            Some(&scope.attributes),
            scope.schema_url,
        ];
        self.text
            .iter_mut()
            .zip(texts)
            .map(|(column, text)| column.push(text))
            .sum()
    }

    /// The rows as a batch. The columns are left empty.
    fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        let timestamps = |values: Vec<Option<i64>>| {
            Arc::new(TimestampNanosecondArray::from(values).with_timezone(UTC)) as ArrayRef
        };
        let mut texts = self.text.iter_mut();
        // The text columns, in the order `push` gives them.
        let mut text = || match texts.next() {
            Some(column) => column.finish(),
            None => Err(ArrowError::ComputeError(
                "a text column of the store is missing".to_string(),
            )),
        };
        let columns: Vec<ArrayRef> = vec![
            timestamps(
                std::mem::take(&mut self.timestamp)
                    .into_iter()
                    .map(Some)
                    .collect(),
            ),
            Arc::new(Int64Array::from(std::mem::take(&mut self.value))),
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            timestamps(std::mem::take(&mut self.profile_timestamp)),
            Arc::new(Int64Array::from(std::mem::take(
                &mut self.profile_duration_ns,
            ))),
            text()?,
            text()?,
            Arc::new(Int64Array::from(std::mem::take(&mut self.period))),
            text()?,
            Arc::new(UInt32Array::from(std::mem::take(
                &mut self.dropped_attributes_count,
            ))),
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
            text()?,
        ];
        RecordBatch::try_new(Arc::clone(&SCHEMA), columns)
    }
}

/// The error for a profile that was resolved and whose rows then lack `what`.
fn unresolved(what: &str) -> StoreError {
    StoreError::Batch {
        source: ArrowError::ComputeError(format!("a resolved profile is missing {what}")),
    }
}

/// Number of sample observations in an export, each a row when its profile is stored: a
/// sample's values, or its timestamps when it lists more of those. It reads only lengths.
fn observation_count(request: &ExportProfilesServiceRequest) -> usize {
    request
        .resource_profiles
        .iter()
        .flat_map(|resource| &resource.scope_profiles)
        .flat_map(|scope| &scope.profiles)
        .flat_map(|profile| &profile.samples)
        .fold(0_usize, |count, sample| {
            count.saturating_add(sample.values.len().max(sample.timestamps_unix_nano.len()))
        })
}

/// Number of profiles in an export.
#[must_use]
pub fn profile_count(request: &ExportProfilesServiceRequest) -> usize {
    request
        .resource_profiles
        .iter()
        .flat_map(|resource| &resource.scope_profiles)
        .map(|scope| scope.profiles.len())
        .sum()
}

/// The batches of an export, and what of it was not stored.
#[derive(Debug)]
pub struct Batches {
    pub batches: Vec<RecordBatch>,
    /// The rows of `batches`: one per sample observation of the stored profiles.
    pub rows: usize,
    /// Profiles that were not stored.
    pub rejected: usize,
    /// Why the first of them was not.
    pub first_rejection: Option<Rejection>,
}

/// Every sample observation of `request`, in order, as batches of [`SCHEMA`] within
/// `limits`. `received_unix_nano` is the time of an observation whose sample lists no
/// timestamp and whose profile gives no start time.
///
/// # Errors
///
/// [`StoreError`] when the export's dictionary cannot be read, when the export renders to
/// more text or holds more rows than `limits` allow, or when a batch cannot be assembled.
/// Nothing of the export is converted then.
pub fn export_to_batches(
    request: &ExportProfilesServiceRequest,
    received_unix_nano: u64,
    limits: &Limits,
) -> Result<Batches, StoreError> {
    let max_rows = limits.batch_rows.max(1);
    let too_large = ExportTooLargeSnafu {
        limit: limits.export_string_bytes,
    };
    // Before anything is resolved or rendered, so the work an export asks for is bounded
    // by its rows: the observations of a profile that turns out to be rejected count too.
    ensure!(
        observation_count(request) <= limits.export_rows,
        TooManyRowsSnafu {
            limit: limits.export_rows,
        }
    );
    let dictionary =
        Dictionary::new(request.dictionary.as_ref()).context(UnreadableDictionarySnafu)?;
    let mut rendered = Rendered::new(dictionary, limits.export_string_bytes);
    let mut profiles = Vec::new();
    let mut rejected = 0_usize;
    let mut first_rejection: Option<Rejection> = None;
    let mut reject = |profiles: usize, rejection: Rejection| {
        if profiles > 0 {
            rejected += profiles;
            first_rejection.get_or_insert(rejection);
        }
    };

    // Resolve every profile before a row is built, so a profile is stored whole or not at
    // all.
    let mut rows = 0_usize;
    for resource_profiles in &request.resource_profiles {
        let resource = match ResourceColumns::new(
            &mut rendered,
            resource_profiles
                .resource
                .as_ref()
                .map_or(&[][..], |resource| resource.attributes.as_slice()),
            &resource_profiles.schema_url,
        ) {
            Ok(resource) => resource,
            Err(RenderError::TooLarge) => return too_large.fail(),
            // Every profile of a resource holds its attributes.
            Err(RenderError::Reference(error)) => {
                let of_resource: usize = resource_profiles
                    .scope_profiles
                    .iter()
                    .map(|scope| scope.profiles.len())
                    .sum();
                reject(of_resource, error.into());
                continue;
            }
        };
        let resource = Rc::new(resource);
        for scope_profiles in &resource_profiles.scope_profiles {
            let scope = match ScopeColumns::new(
                &mut rendered,
                scope_profiles.scope.as_ref(),
                &scope_profiles.schema_url,
            ) {
                Ok(scope) => scope,
                Err(RenderError::TooLarge) => return too_large.fail(),
                Err(RenderError::Reference(error)) => {
                    reject(scope_profiles.profiles.len(), error.into());
                    continue;
                }
            };
            let scope = Rc::new(scope);
            for profile in &scope_profiles.profiles {
                match ResolvedProfile::new(&mut rendered, profile, &resource, &scope) {
                    Ok(profile) => {
                        rows = rows.saturating_add(profile.rows);
                        profiles.push(profile);
                    }
                    Err(Unstored::TooLarge) => return too_large.fail(),
                    Err(Unstored::Rejected(rejection)) => reject(1, rejection),
                }
            }
        }
    }

    // A batch holds each of its texts once. An export of several batches holds a text once
    // in every batch that has a row of it: a batch is written on its own, so it cannot
    // share another batch's copy. Those copies come from what the renderings left of the
    // bound on the export's text.
    let mut batches = Vec::with_capacity(rows.div_ceil(max_rows));
    let mut columns = BatchColumns::default();
    let mut budget = rendered.budget;
    for profile in &profiles {
        for sample in &profile.samples {
            // Both were checked when the profile was resolved. A failure here would be a
            // defect of this function, and is an error, not a row that says something else.
            let Ok(observations) = observations(sample.sample) else {
                return Err(unresolved("observations"));
            };
            for observation in observations {
                let unix_nano = match (observation.timestamp_unix_nano, profile.timestamp) {
                    (Some(observed), _) => i64::try_from(observed).ok(),
                    (None, Some(started)) => Some(started),
                    (None, None) => i64::try_from(received_unix_nano).ok(),
                };
                let Some(timestamp) = unix_nano else {
                    return Err(unresolved("a time"));
                };
                let held = columns.push(timestamp, observation.value, sample, profile);
                budget = budget.checked_sub(held).context(too_large)?;
                if columns.rows() == max_rows {
                    batches.push(columns.finish().context(BatchSnafu)?);
                }
            }
        }
    }
    if columns.rows() > 0 {
        batches.push(columns.finish().context(BatchSnafu)?);
    }
    Ok(Batches {
        batches,
        rows,
        rejected,
        first_rejection,
    })
}

/// The hashing the conversions on this thread do, counted for the tests of what a
/// conversion costs: a cost is asserted as a count of bytes, not as a time.
#[cfg(test)]
mod work {
    use std::cell::Cell;
    use std::hash::{BuildHasher, DefaultHasher, Hasher, RandomState};

    thread_local! {
        static BYTES_HASHED: Cell<usize> = const { Cell::new(0) };
        static BYTES_COMPARED: Cell<usize> = const { Cell::new(0) };
    }

    /// Hashes as [`RandomState`] does, and counts the bytes it is given.
    #[derive(Default)]
    pub(super) struct CountingState(RandomState);

    impl BuildHasher for CountingState {
        type Hasher = Counting;

        fn build_hasher(&self) -> Counting {
            Counting(self.0.build_hasher())
        }
    }

    pub(super) struct Counting(DefaultHasher);

    impl Hasher for Counting {
        fn write(&mut self, bytes: &[u8]) {
            BYTES_HASHED.set(BYTES_HASHED.get() + bytes.len());
            self.0.write(bytes);
        }

        fn finish(&self) -> u64 {
            self.0.finish()
        }
    }

    /// The bytes the maps of the conversions on this thread were given to hash since the
    /// last call.
    pub(super) fn take_bytes_hashed() -> usize {
        BYTES_HASHED.replace(0)
    }

    /// Counts the contents of a [`super::Hashed`] that is compared with another of its
    /// hash.
    pub(super) fn compared(bytes: usize) {
        BYTES_COMPARED.set(BYTES_COMPARED.get() + bytes);
    }

    /// The bytes of the long texts and lists the conversions on this thread compared with
    /// another since the last call.
    pub(super) fn take_bytes_compared() -> usize {
        BYTES_COMPARED.replace(0)
    }
}

#[cfg(test)]
mod tests;
