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

//! Decodes an OTLP/JSON profiles export (`ExportProfilesServiceRequest`, OTLP Profiles
//! development version 1).
//!
//! OTLP/JSON is the proto3 JSON mapping with OTLP's changes (OTLP specification, *JSON
//! Protobuf Encoding*). What a sender may write, and this decoder reads:
//!
//! - A field's key is its name in lowerCamelCase (`stackIndex`). The `OpenTelemetry`
//!   Collector also reads the name as the `.proto` file spells it (`stack_index`), so this
//!   does too. A field given twice, under one spelling or both, is an error.
//! - A field left out, or `null`, has its default value: senders leave out every field that
//!   holds its default, so most entries of a dictionary are short, and its zero entry is `{}`.
//! - An unknown field is ignored, as OTLP requires.
//! - An integer of any width is a number or a decimal string. Senders write 64-bit integers
//!   as strings, since a JSON number cannot hold them all. A number is read from its digits,
//!   exactly, also when it is written with a fraction or an exponent (`2.0`, `1e3`), and one
//!   that is not whole is an error.
//! - A `traceId` or `spanId` is hexadecimal, in either case, and other bytes are base64 with
//!   either alphabet, padded or not. A `profileId` of 32 hexadecimal digits is read as
//!   hexadecimal, as the Collector writes its 16 bytes, and as base64 otherwise.
//! - An attribute value sets one of its fields. Two, such as `stringValue` and `intValue`,
//!   is an error: which one the sender meant is unknown.
//!
//! A message is read from a JSON object and nothing else, and an entry of an array is never
//! `null`.
//!
//! Each `…Fields` type below lists every field of its message, with how the field is read.
//! `serde` builds the message from that list with a struct literal, so a field added to a
//! message stops this module from compiling until the decoder reads it.

use std::fmt;
use std::marker::PhantomData;

use base64::Engine;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, EntityRef, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Line, Link, Location, Mapping, Profile, ProfilesDictionary,
    ResourceProfiles, Sample, ScopeProfiles, Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use serde::Deserialize;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, Deserializer, MapAccess, Unexpected, Visitor};

/// Decodes an OTLP/JSON profiles export.
///
/// # Errors
///
/// When `body` is not JSON, or not the JSON of an `ExportProfilesServiceRequest`: a field
/// of the wrong type, a number its field cannot hold, bytes that are not hexadecimal or
/// base64, a field given twice, or an attribute value that sets more than one of its fields.
/// The error names the line and column.
pub fn decode(body: &[u8]) -> Result<ExportProfilesServiceRequest, serde_json::Error> {
    serde_json::from_slice::<Strict<ExportProfilesServiceRequest>>(body).map(|request| request.0)
}

/// A value as it is read where `null` is not allowed: an entry of an array, and the export
/// itself.
trait Element: Sized {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error>;
}

/// An [`Element`] as a `Deserialize` type, so `serde`'s own `Option` and `Vec` can hold it.
#[repr(transparent)]
struct Strict<T>(T);

impl<'de, T: Element> Deserialize<'de> for Strict<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::element(deserializer).map(Self)
    }
}

/// A field of a scalar type: its value, or the type's default for `null`.
fn field<'de, D: Deserializer<'de>, T: Element + Default>(deserializer: D) -> Result<T, D::Error> {
    Ok(optional(deserializer)?.unwrap_or_default())
}

/// A field that a message holds as an `Option`: a message, or a member of the `oneof` of an
/// attribute value. `null` is `None`.
fn optional<'de, D: Deserializer<'de>, T: Element>(deserializer: D) -> Result<Option<T>, D::Error> {
    Ok(Option::<Strict<T>>::deserialize(deserializer)?.map(|value| value.0))
}

/// A `repeated` field: an array, or no entries for `null`.
fn list<'de, D: Deserializer<'de>, T: Element>(deserializer: D) -> Result<Vec<T>, D::Error> {
    Ok(Option::<Vec<Strict<T>>>::deserialize(deserializer)?
        .unwrap_or_default()
        .into_iter()
        .map(|entry| entry.0)
        .collect())
}

/// An integer type a field can have.
trait Integer: Copy + TryFrom<i128> + std::str::FromStr {
    /// The type's protobuf name, for errors.
    const NAME: &'static str;
}

impl Integer for i32 {
    const NAME: &'static str = "int32";
}

impl Integer for i64 {
    const NAME: &'static str = "int64";
}

impl Integer for u32 {
    const NAME: &'static str = "uint32";
}

impl Integer for u64 {
    const NAME: &'static str = "uint64";
}

/// What an integer field holds, for errors.
struct ExpectedInteger(&'static str);

impl de::Expected for ExpectedInteger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "an {} as a number or a decimal string", self.0)
    }
}

/// The digits a 128-bit integer holds: a number of more digits is no integer field's.
const MAX_DIGITS: usize = 39;

/// The whole number a JSON number token writes, or `None` when it is not whole or is past
/// what a 128-bit integer holds.
///
/// The proto3 JSON mapping lets a sender write an integer with a fraction or an exponent
/// (`2.0`, `1e3`). A JSON reader that parses such a number to a double rounds it, and
/// `9007199254740993e0` would then read as the integer one below it, so the token is read
/// digit by digit instead: its digits, with the decimal point moved by its exponent.
fn exact_integer(token: &str) -> Option<i128> {
    let (negative, unsigned) = match token.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, token),
    };
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    // Zero is zero whatever its exponent, including one no integer holds.
    if whole
        .bytes()
        .chain(fraction.bytes())
        .all(|digit| digit == b'0')
    {
        return Some(0);
    }
    let exponent = match exponent {
        Some(exponent) => exponent.parse::<i64>().ok()?,
        None => 0,
    };
    // The number is the digits of `whole` and `fraction` together, times ten to the power
    // of `shift`. Zeros at the end of the digits are part of that power, and zeros at their
    // start are nothing.
    let length = |digits: &str| i64::try_from(digits.len()).ok();
    let mut shift = exponent.checked_sub(length(fraction)?)?;
    let kept_fraction = fraction.trim_end_matches('0');
    shift = shift.checked_add(length(fraction)? - length(kept_fraction)?)?;
    let kept_whole = if kept_fraction.is_empty() {
        let kept = whole.trim_end_matches('0');
        shift = shift.checked_add(length(whole)? - length(kept)?)?;
        kept
    } else {
        whole
    }
    .trim_start_matches('0');
    // With no digit before the decimal point, the zeros that start the fraction are zeros
    // at the start of the digits.
    let kept_fraction = if kept_whole.is_empty() {
        kept_fraction.trim_start_matches('0')
    } else {
        kept_fraction
    };
    // A negative shift leaves digits after the decimal point: the number is not whole.
    let zeros = usize::try_from(shift).ok()?;
    if kept_whole.len() + kept_fraction.len() + zeros > MAX_DIGITS {
        return None;
    }
    let mut value: i128 = 0;
    for digit in kept_whole.bytes().chain(kept_fraction.bytes()) {
        value = value
            .checked_mul(10)?
            .checked_add(i128::from(digit.checked_sub(b'0')?))?;
    }
    for _ in 0..zeros {
        value = value.checked_mul(10)?;
    }
    Some(if negative { -value } else { value })
}

/// Whether `text` is a number as JSON writes one: an optional `-`, digits with no zero
/// before another digit, an optional fraction, and an optional exponent.
fn is_json_number(text: &str) -> bool {
    let digits = |text: &str| text.bytes().take_while(u8::is_ascii_digit).count();
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let whole = digits(unsigned);
    if whole == 0 || (whole > 1 && unsigned.starts_with('0')) {
        return false;
    }
    let mut rest = &unsigned[whole..];
    if let Some(fraction) = rest.strip_prefix('.') {
        let fraction_digits = digits(fraction);
        if fraction_digits == 0 {
            return false;
        }
        rest = &fraction[fraction_digits..];
    }
    match rest.strip_prefix(['e', 'E']) {
        Some(exponent) => {
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            !exponent.is_empty() && digits(exponent) == exponent.len()
        }
        None => rest.is_empty(),
    }
}

/// The most characters of a value an error repeats: a sender can write a value of any size.
const MAX_REPORTED_VALUE_CHARS: usize = 64;

/// The integer a JSON token writes: a number, or a string that holds one. A string holds
/// decimal digits, as senders write a 64-bit integer, or a number as JSON writes it.
fn integer<T: Integer, E: de::Error>(token: &str) -> Result<T, E> {
    let not_this =
        |written: &dyn fmt::Display| E::custom(format_args!("{written} is not an {}", T::NAME));
    let exact = |number: &str| exact_integer(number).and_then(|value| T::try_from(value).ok());
    match token.as_bytes().first() {
        Some(b'"') => {
            let text: String = serde_json::from_str(token).map_err(E::custom)?;
            // Rust's own parser reads digits with zeros before them, which JSON does not
            // write but a sender that pads a decimal string does. It also reads a leading
            // `+`, which no integer is written with.
            let decimal = if text.starts_with('+') {
                None
            } else {
                text.parse::<T>().ok()
            };
            decimal
                .or_else(|| is_json_number(&text).then(|| exact(&text)).flatten())
                .ok_or_else(|| {
                    not_this(&format_args!(
                        "'{}'",
                        crate::shortened(&text, MAX_REPORTED_VALUE_CHARS)
                    ))
                })
        }
        Some(b'-' | b'0'..=b'9') => {
            exact(token).ok_or_else(|| not_this(&crate::shortened(token, MAX_REPORTED_VALUE_CHARS)))
        }
        other => {
            let unexpected = match other {
                Some(b't') => Unexpected::Bool(true),
                Some(b'f') => Unexpected::Bool(false),
                Some(b'[') => Unexpected::Seq,
                Some(b'{') => Unexpected::Map,
                _ => Unexpected::Unit,
            };
            Err(E::invalid_type(unexpected, &ExpectedInteger(T::NAME)))
        }
    }
}

macro_rules! integer_elements {
    ($($integer:ty),*) => {$(
        impl Element for $integer {
            fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let token = <&serde_json::value::RawValue>::deserialize(deserializer)?;
                integer(token.get())
            }
        }
    )*};
}

integer_elements!(i32, i64, u32, u64);

/// Reads a `double` from a number, or from a string holding a number, `NaN`, `Infinity` or
/// `-Infinity`.
struct DoubleVisitor;

impl Visitor<'_> for DoubleVisitor {
    type Value = f64;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "a double as a number, or as a string holding a number, \"NaN\", \"Infinity\" or \"-Infinity\"",
        )
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<f64, E> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "a JSON reader gives a number this large the nearest double"
        )]
        Ok(value as f64)
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<f64, E> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "a JSON reader gives a number this large the nearest double"
        )]
        Ok(value as f64)
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<f64, E> {
        Ok(value)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<f64, E> {
        match value {
            "NaN" => Ok(f64::NAN),
            "Infinity" => Ok(f64::INFINITY),
            "-Infinity" => Ok(f64::NEG_INFINITY),
            // Only what JSON writes as a number: Rust's own parser also reads `inf` and `nan`.
            number => serde_json::from_str::<f64>(number).map_err(|_| {
                E::invalid_value(
                    Unexpected::Str(&crate::shortened(value, MAX_REPORTED_VALUE_CHARS)),
                    &self,
                )
            }),
        }
    }
}

impl Element for f64 {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(DoubleVisitor)
    }
}

/// Reads a `bool` from `true` or `false`.
struct BoolVisitor;

impl Visitor<'_> for BoolVisitor {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a boolean")
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<bool, E> {
        Ok(value)
    }
}

impl Element for bool {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(BoolVisitor)
    }
}

/// Reads a `string` from a string.
struct TextVisitor;

impl Visitor<'_> for TextVisitor {
    type Value = String;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a string")
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<String, E> {
        Ok(value.to_owned())
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<String, E> {
        Ok(value)
    }
}

impl Element for String {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(TextVisitor)
    }
}

/// How a `bytes` field is written.
trait BytesEncoding {
    /// What the field holds, for errors.
    const EXPECTING: &'static str;

    /// The bytes `text` encodes; `None` when it is not this encoding.
    fn decode(text: &str) -> Option<Vec<u8>>;
}

/// The value of a hexadecimal digit, in either case.
const fn hex_digit(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        b'A'..=b'F' => Some(digit - b'A' + 10),
        _ => None,
    }
}

/// `traceId` and `spanId`: hexadecimal in either case, as OTLP writes them in every signal.
struct Hex;

impl BytesEncoding for Hex {
    const EXPECTING: &'static str = "an id as a hexadecimal string";

    fn decode(text: &str) -> Option<Vec<u8>> {
        let (pairs, rest) = text.as_bytes().as_chunks::<2>();
        if !rest.is_empty() {
            return None;
        }
        pairs
            .iter()
            .map(|[high, low]| Some((hex_digit(*high)? << 4) | hex_digit(*low)?))
            .collect()
    }
}

/// Reads base64 padded or not, as the proto3 JSON mapping requires of a reader.
const INDIFFERENT_PADDING: GeneralPurposeConfig =
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent);
const STANDARD_BASE64: GeneralPurpose =
    GeneralPurpose::new(&alphabet::STANDARD, INDIFFERENT_PADDING);
const URL_SAFE_BASE64: GeneralPurpose =
    GeneralPurpose::new(&alphabet::URL_SAFE, INDIFFERENT_PADDING);

/// Every other `bytes` field: base64 in the standard or the URL-safe alphabet, padded or not.
struct Base64;

impl BytesEncoding for Base64 {
    const EXPECTING: &'static str = "bytes as a base64 string";

    fn decode(text: &str) -> Option<Vec<u8>> {
        // The alphabets differ in two characters, so text with either of them is URL-safe.
        let engine = if text.contains(['-', '_']) {
            &URL_SAFE_BASE64
        } else {
            &STANDARD_BASE64
        };
        engine.decode(text).ok()
    }
}

/// The digits of a 16-byte id in hexadecimal.
const PROFILE_ID_HEX_DIGITS: usize = 32;

/// `profileId`. OTLP names only `traceId` and `spanId` as hexadecimal, so the proto3 mapping
/// makes it base64, but the `OpenTelemetry` Collector writes its 16 bytes as 32 hexadecimal
/// digits. A 16-byte id is 22 or 24 characters of base64, so 32 hexadecimal digits are read
/// as the Collector writes them, and anything else as base64.
struct ProfileId;

impl BytesEncoding for ProfileId {
    const EXPECTING: &'static str = "a profile id as 32 hexadecimal digits or as a base64 string";

    fn decode(text: &str) -> Option<Vec<u8>> {
        if text.len() == PROFILE_ID_HEX_DIGITS
            && let Some(id) = Hex::decode(text)
        {
            return Some(id);
        }
        Base64::decode(text)
    }
}

/// Reads a `bytes` field from a string in the encoding `E`.
struct BytesVisitor<E>(PhantomData<E>);

impl<E: BytesEncoding> Visitor<'_> for BytesVisitor<E> {
    type Value = Encoded<E>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(E::EXPECTING)
    }

    fn visit_str<Er: de::Error>(self, value: &str) -> Result<Self::Value, Er> {
        E::decode(value)
            .map(|bytes| Encoded(bytes, PhantomData))
            .ok_or_else(|| {
                Er::invalid_value(
                    Unexpected::Str(&crate::shortened(value, MAX_REPORTED_VALUE_CHARS)),
                    &self,
                )
            })
    }
}

/// The bytes of a field written in the encoding `E`.
struct Encoded<E>(Vec<u8>, PhantomData<E>);

impl<E: BytesEncoding> Element for Encoded<E> {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(BytesVisitor(PhantomData))
    }
}

/// A `bytes` field in the encoding `E`: its bytes, or none for `null`.
fn bytes<'de, D: Deserializer<'de>, E: BytesEncoding>(
    deserializer: D,
) -> Result<Vec<u8>, D::Error> {
    Ok(optional::<D, Encoded<E>>(deserializer)?.map_or_else(Vec::new, |bytes| bytes.0))
}

/// A `traceId` or `spanId` field.
fn hex<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    bytes::<D, Hex>(deserializer)
}

/// A `bytes` field that is not an id.
fn base64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    bytes::<D, Base64>(deserializer)
}

/// A `profileId` field.
fn profile_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    bytes::<D, ProfileId>(deserializer)
}

/// The `bytesValue` of an attribute value: `None` for `null`.
fn optional_base64<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<u8>>, D::Error> {
    Ok(optional::<D, Encoded<Base64>>(deserializer)?.map(|bytes| bytes.0))
}

/// A message, read from the fields of a JSON object.
trait Message: Sized {
    /// The message's name, for errors.
    const NAME: &'static str;

    fn fields<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error>;
}

/// Reads a message from a JSON object and from nothing else. The readers `serde` derives
/// would also take an array, as the fields in the order they are declared.
struct ObjectVisitor<T>(PhantomData<T>);

impl<'de, T: Message> Visitor<'de> for ObjectVisitor<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "a JSON object for `{}`", T::NAME)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::fields(MapAccessDeserializer::new(map))
    }
}

/// Declares how each message is read: as an [`Element`], from the JSON object its `…Fields`
/// type describes.
macro_rules! messages {
    ($($message:ident: $fields:ident),* $(,)?) => {$(
        impl Message for $message {
            const NAME: &'static str = stringify!($message);

            fn fields<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                $fields::deserialize(deserializer)
            }
        }

        impl Element for $message {
            fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                deserializer.deserialize_map(ObjectVisitor(PhantomData))
            }
        }
    )*};
}

messages! {
    ArrayValue: ArrayValueFields,
    KeyValueList: KeyValueListFields,
    KeyValue: KeyValueFields,
    EntityRef: EntityRefFields,
    Resource: ResourceFields,
    InstrumentationScope: InstrumentationScopeFields,
    ValueType: ValueTypeFields,
    Sample: SampleFields,
    Profile: ProfileFields,
    ScopeProfiles: ScopeProfilesFields,
    ResourceProfiles: ResourceProfilesFields,
    Mapping: MappingFields,
    Line: LineFields,
    Location: LocationFields,
    Function: FunctionFields,
    Link: LinkFields,
    KeyValueAndUnit: KeyValueAndUnitFields,
    Stack: StackFields,
    ProfilesDictionary: ProfilesDictionaryFields,
    ExportProfilesServiceRequest: ExportProfilesServiceRequestFields,
}

/// The fields of an `AnyValue`: the members of its `oneof`, of which it sets at most one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnyValueFields {
    #[serde(default, alias = "string_value", deserialize_with = "optional")]
    string_value: Option<String>,
    #[serde(default, alias = "bool_value", deserialize_with = "optional")]
    bool_value: Option<bool>,
    #[serde(default, alias = "int_value", deserialize_with = "optional")]
    int_value: Option<i64>,
    #[serde(default, alias = "double_value", deserialize_with = "optional")]
    double_value: Option<f64>,
    #[serde(default, alias = "array_value", deserialize_with = "optional")]
    array_value: Option<ArrayValue>,
    #[serde(default, alias = "kvlist_value", deserialize_with = "optional")]
    kvlist_value: Option<KeyValueList>,
    #[serde(default, alias = "bytes_value", deserialize_with = "optional_base64")]
    bytes_value: Option<Vec<u8>>,
    #[serde(
        default,
        alias = "string_value_strindex",
        deserialize_with = "optional"
    )]
    string_value_strindex: Option<i32>,
}

impl Message for AnyValue {
    const NAME: &'static str = "AnyValue";

    fn fields<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let AnyValueFields {
            string_value,
            bool_value,
            int_value,
            double_value,
            array_value,
            kvlist_value,
            bytes_value,
            string_value_strindex,
        } = AnyValueFields::deserialize(deserializer)?;
        let mut set = [
            string_value.map(any_value::Value::StringValue),
            bool_value.map(any_value::Value::BoolValue),
            int_value.map(any_value::Value::IntValue),
            double_value.map(any_value::Value::DoubleValue),
            array_value.map(any_value::Value::ArrayValue),
            kvlist_value.map(any_value::Value::KvlistValue),
            bytes_value.map(any_value::Value::BytesValue),
            string_value_strindex.map(any_value::Value::StringValueStrindex),
        ]
        .into_iter()
        .flatten();
        let value = set.next();
        if set.next().is_some() {
            return Err(de::Error::custom(
                "an attribute value sets more than one of its fields",
            ));
        }
        Ok(Self { value })
    }
}

impl Element for AnyValue {
    fn element<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(remote = "ArrayValue", rename_all = "camelCase")]
struct ArrayValueFields {
    #[serde(default, deserialize_with = "list")]
    values: Vec<AnyValue>,
}

#[derive(Deserialize)]
#[serde(remote = "KeyValueList", rename_all = "camelCase")]
struct KeyValueListFields {
    #[serde(default, deserialize_with = "list")]
    values: Vec<KeyValue>,
}

#[derive(Deserialize)]
#[serde(remote = "KeyValue", rename_all = "camelCase")]
struct KeyValueFields {
    #[serde(default, deserialize_with = "field")]
    key: String,
    #[serde(default, deserialize_with = "optional")]
    value: Option<AnyValue>,
    #[serde(default, alias = "key_strindex", deserialize_with = "field")]
    key_strindex: i32,
}

#[derive(Deserialize)]
#[serde(remote = "EntityRef", rename_all = "camelCase")]
struct EntityRefFields {
    #[serde(default, alias = "schema_url", deserialize_with = "field")]
    schema_url: String,
    #[serde(default, deserialize_with = "field")]
    r#type: String,
    #[serde(default, alias = "id_keys", deserialize_with = "list")]
    id_keys: Vec<String>,
    #[serde(default, alias = "description_keys", deserialize_with = "list")]
    description_keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(remote = "Resource", rename_all = "camelCase")]
struct ResourceFields {
    #[serde(default, deserialize_with = "list")]
    attributes: Vec<KeyValue>,
    #[serde(
        default,
        alias = "dropped_attributes_count",
        deserialize_with = "field"
    )]
    dropped_attributes_count: u32,
    #[serde(default, alias = "entity_refs", deserialize_with = "list")]
    entity_refs: Vec<EntityRef>,
}

#[derive(Deserialize)]
#[serde(remote = "InstrumentationScope", rename_all = "camelCase")]
struct InstrumentationScopeFields {
    #[serde(default, deserialize_with = "field")]
    name: String,
    #[serde(default, deserialize_with = "field")]
    version: String,
    #[serde(default, deserialize_with = "list")]
    attributes: Vec<KeyValue>,
    #[serde(
        default,
        alias = "dropped_attributes_count",
        deserialize_with = "field"
    )]
    dropped_attributes_count: u32,
}

#[derive(Deserialize)]
#[serde(remote = "ValueType", rename_all = "camelCase")]
struct ValueTypeFields {
    #[serde(default, alias = "type_strindex", deserialize_with = "field")]
    type_strindex: i32,
    #[serde(default, alias = "unit_strindex", deserialize_with = "field")]
    unit_strindex: i32,
}

#[derive(Deserialize)]
#[serde(remote = "Sample", rename_all = "camelCase")]
struct SampleFields {
    #[serde(default, alias = "stack_index", deserialize_with = "field")]
    stack_index: i32,
    #[serde(default, alias = "attribute_indices", deserialize_with = "list")]
    attribute_indices: Vec<i32>,
    #[serde(default, alias = "link_index", deserialize_with = "field")]
    link_index: i32,
    #[serde(default, deserialize_with = "list")]
    values: Vec<i64>,
    #[serde(default, alias = "timestamps_unix_nano", deserialize_with = "list")]
    timestamps_unix_nano: Vec<u64>,
}

#[derive(Deserialize)]
#[serde(remote = "Profile", rename_all = "camelCase")]
struct ProfileFields {
    #[serde(default, alias = "sample_type", deserialize_with = "optional")]
    sample_type: Option<ValueType>,
    #[serde(default, deserialize_with = "list")]
    samples: Vec<Sample>,
    #[serde(default, alias = "time_unix_nano", deserialize_with = "field")]
    time_unix_nano: u64,
    #[serde(default, alias = "duration_nano", deserialize_with = "field")]
    duration_nano: u64,
    #[serde(default, alias = "period_type", deserialize_with = "optional")]
    period_type: Option<ValueType>,
    #[serde(default, deserialize_with = "field")]
    period: i64,
    #[serde(default, alias = "profile_id", deserialize_with = "profile_id")]
    profile_id: Vec<u8>,
    #[serde(
        default,
        alias = "dropped_attributes_count",
        deserialize_with = "field"
    )]
    dropped_attributes_count: u32,
    #[serde(default, alias = "original_payload_format", deserialize_with = "field")]
    original_payload_format: String,
    #[serde(default, alias = "original_payload", deserialize_with = "base64")]
    original_payload: Vec<u8>,
    #[serde(default, alias = "attribute_indices", deserialize_with = "list")]
    attribute_indices: Vec<i32>,
}

#[derive(Deserialize)]
#[serde(remote = "ScopeProfiles", rename_all = "camelCase")]
struct ScopeProfilesFields {
    #[serde(default, deserialize_with = "optional")]
    scope: Option<InstrumentationScope>,
    #[serde(default, deserialize_with = "list")]
    profiles: Vec<Profile>,
    #[serde(default, alias = "schema_url", deserialize_with = "field")]
    schema_url: String,
}

#[derive(Deserialize)]
#[serde(remote = "ResourceProfiles", rename_all = "camelCase")]
struct ResourceProfilesFields {
    #[serde(default, deserialize_with = "optional")]
    resource: Option<Resource>,
    #[serde(default, alias = "scope_profiles", deserialize_with = "list")]
    scope_profiles: Vec<ScopeProfiles>,
    #[serde(default, alias = "schema_url", deserialize_with = "field")]
    schema_url: String,
}

#[derive(Deserialize)]
#[serde(remote = "Mapping", rename_all = "camelCase")]
struct MappingFields {
    #[serde(default, alias = "memory_start", deserialize_with = "field")]
    memory_start: u64,
    #[serde(default, alias = "memory_limit", deserialize_with = "field")]
    memory_limit: u64,
    #[serde(default, alias = "file_offset", deserialize_with = "field")]
    file_offset: u64,
    #[serde(default, alias = "filename_strindex", deserialize_with = "field")]
    filename_strindex: i32,
    #[serde(default, alias = "attribute_indices", deserialize_with = "list")]
    attribute_indices: Vec<i32>,
}

#[derive(Deserialize)]
#[serde(remote = "Line", rename_all = "camelCase")]
struct LineFields {
    #[serde(default, alias = "function_index", deserialize_with = "field")]
    function_index: i32,
    #[serde(default, deserialize_with = "field")]
    line: i64,
    #[serde(default, deserialize_with = "field")]
    column: i64,
}

#[derive(Deserialize)]
#[serde(remote = "Location", rename_all = "camelCase")]
struct LocationFields {
    #[serde(default, alias = "mapping_index", deserialize_with = "field")]
    mapping_index: i32,
    #[serde(default, deserialize_with = "field")]
    address: u64,
    #[serde(default, deserialize_with = "list")]
    lines: Vec<Line>,
    #[serde(default, alias = "attribute_indices", deserialize_with = "list")]
    attribute_indices: Vec<i32>,
}

#[derive(Deserialize)]
#[serde(remote = "Function", rename_all = "camelCase")]
struct FunctionFields {
    #[serde(default, alias = "name_strindex", deserialize_with = "field")]
    name_strindex: i32,
    #[serde(default, alias = "system_name_strindex", deserialize_with = "field")]
    system_name_strindex: i32,
    #[serde(default, alias = "filename_strindex", deserialize_with = "field")]
    filename_strindex: i32,
    #[serde(default, alias = "start_line", deserialize_with = "field")]
    start_line: i64,
}

#[derive(Deserialize)]
#[serde(remote = "Link", rename_all = "camelCase")]
struct LinkFields {
    #[serde(default, alias = "trace_id", deserialize_with = "hex")]
    trace_id: Vec<u8>,
    #[serde(default, alias = "span_id", deserialize_with = "hex")]
    span_id: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(remote = "KeyValueAndUnit", rename_all = "camelCase")]
struct KeyValueAndUnitFields {
    #[serde(default, alias = "key_strindex", deserialize_with = "field")]
    key_strindex: i32,
    #[serde(default, deserialize_with = "optional")]
    value: Option<AnyValue>,
    #[serde(default, alias = "unit_strindex", deserialize_with = "field")]
    unit_strindex: i32,
}

#[derive(Deserialize)]
#[serde(remote = "Stack", rename_all = "camelCase")]
struct StackFields {
    #[serde(default, alias = "location_indices", deserialize_with = "list")]
    location_indices: Vec<i32>,
}

#[derive(Deserialize)]
#[serde(remote = "ProfilesDictionary", rename_all = "camelCase")]
#[expect(
    clippy::struct_field_names,
    reason = "the fields are those of `ProfilesDictionary`, which names each table a table"
)]
struct ProfilesDictionaryFields {
    #[serde(default, alias = "mapping_table", deserialize_with = "list")]
    mapping_table: Vec<Mapping>,
    #[serde(default, alias = "location_table", deserialize_with = "list")]
    location_table: Vec<Location>,
    #[serde(default, alias = "function_table", deserialize_with = "list")]
    function_table: Vec<Function>,
    #[serde(default, alias = "link_table", deserialize_with = "list")]
    link_table: Vec<Link>,
    #[serde(default, alias = "string_table", deserialize_with = "list")]
    string_table: Vec<String>,
    #[serde(default, alias = "attribute_table", deserialize_with = "list")]
    attribute_table: Vec<KeyValueAndUnit>,
    #[serde(default, alias = "stack_table", deserialize_with = "list")]
    stack_table: Vec<Stack>,
}

#[derive(Deserialize)]
#[serde(remote = "ExportProfilesServiceRequest", rename_all = "camelCase")]
struct ExportProfilesServiceRequestFields {
    #[serde(default, alias = "resource_profiles", deserialize_with = "list")]
    resource_profiles: Vec<ResourceProfiles>,
    #[serde(default, deserialize_with = "optional")]
    dictionary: Option<ProfilesDictionary>,
}

#[cfg(test)]
mod tests;
