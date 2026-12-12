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

//! The JSON functions the key-column rewrite applies to a key column with no
//! path left, answered from the value's spelling instead of a JSON parse.
//!
//! A key column holds, per row, the text of one top-level JSON value
//! ([`super::top_level_value`]), so `json_get_str(value)` only has to ask whether
//! the text is a JSON string, and `json_get_int(value)` whether it spells an
//! integer. [`JsonValueFunction`] is `f(value)` for one of the nine functions `f`
//! the rewrite applies: it answers a row itself when the whole text, with nothing
//! before or after it, is one of these plain forms ([`Plain`]):
//!
//! - a JSON string whose content has no control character and no escape `jiter`
//!   rejects (escapes decoded as `jiter` decodes them);
//! - an integer `-?(0|[1-9][0-9]*)` of at most 18 digits, which `jiter` reads as
//!   an `i64` of that value (`-0` is `0`);
//! - a decimal `-?(0|[1-9][0-9]*)\.[0-9]+` of at most 15 digits, whose value is
//!   the nearest `f64`: its digits form an integer below 2^53 and the power of ten
//!   dividing it is exact, so one division rounds correctly, as `jiter`'s float
//!   parser does;
//! - `true`, `false` and `null`.
//!
//! What each function returns for each form, from `datafusion-functions-json`
//! 0.55.6 over `jiter` 0.17.0 (`common.rs` `jiter_json_find`, then the function's
//! own file):
//!
//! | function         | string `s`            | integer `i`  | decimal `d`         | `true`/`false` | `null` |
//! |------------------|-----------------------|--------------|---------------------|----------------|--------|
//! | `json_get_str`   | `s`                   | NULL         | NULL                | NULL           | NULL   |
//! | `json_get_int`   | `s.parse::<i64>()`    | `i`          | `d` if integral     | NULL           | NULL   |
//! | `json_get_float` | `s.parse::<f64>()`    | `i as f64`   | `d`                 | NULL           | NULL   |
//! | `json_get_bool`  | `s.parse::<bool>()`   | NULL         | NULL                | the boolean    | NULL   |
//! | `json_get_json`  | the text              | the text     | the text            | the text       | `null` |
//! | `json_as_text`   | `s`                   | the text     | the text            | the text       | NULL   |
//! | `json_get`       | `str` member `s`      | `int` `i`    | `float` `d`         | `bool` member  | type 0 |
//! | `json_length`    | NULL                  | NULL         | NULL                | NULL           | NULL   |
//! | `json_get_array` | NULL                  | NULL         | NULL                | NULL           | NULL   |
//!
//! A SQL NULL row is NULL for every function (type 0 for `json_get`). Every other
//! row (an object, an array, an exponent, a longer number, an invalid escape, a
//! malformed or truncated value, leading or trailing bytes) is answered by the
//! function itself, called once per batch on just those rows. So is an input that
//! is not a string array, or a result type other than the one these answers are
//! built in, so every answer, NULL and type equals the function's on any text.

use std::sync::{Arc, LazyLock};

use arrow::array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow::array::{
    Array, ArrayRef, AsArray, NullArray, StringArray, UInt32Array, UnionArray, new_null_array,
};
use arrow::buffer::ScalarBuffer;
use arrow::compute::{interleave, take};
use arrow::datatypes::{DataType, Field, FieldRef, UnionFields, UnionMode};
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_functions_json::udfs::{
    json_as_text_udf, json_get_array_udf, json_get_bool_udf, json_get_float_udf, json_get_int_udf,
    json_get_json_udf, json_get_str_udf, json_get_udf, json_length_udf,
};

/// The functions the rewrite applies, and how [`JsonValueFunction`] answers each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Function {
    Get,
    GetStr,
    GetInt,
    GetFloat,
    GetBool,
    GetJson,
    GetArray,
    AsText,
    Length,
}

impl Function {
    const ALL: [Self; 9] = [
        Self::Get,
        Self::GetStr,
        Self::GetInt,
        Self::GetFloat,
        Self::GetBool,
        Self::GetJson,
        Self::GetArray,
        Self::AsText,
        Self::Length,
    ];

    /// The `datafusion-functions-json` function this answers as.
    fn original(self) -> Arc<ScalarUDF> {
        match self {
            Self::Get => json_get_udf(),
            Self::GetStr => json_get_str_udf(),
            Self::GetInt => json_get_int_udf(),
            Self::GetFloat => json_get_float_udf(),
            Self::GetBool => json_get_bool_udf(),
            Self::GetJson => json_get_json_udf(),
            Self::GetArray => json_get_array_udf(),
            Self::AsText => json_as_text_udf(),
            Self::Length => json_length_udf(),
        }
    }

    /// Name in plans: the original's, prefixed. Not registered with any session,
    /// so SQL cannot call it: the rewrite builds it into the plans it rewrites.
    fn name(self) -> &'static str {
        match self {
            Self::Get => "__cayenne_json_get",
            Self::GetStr => "__cayenne_json_get_str",
            Self::GetInt => "__cayenne_json_get_int",
            Self::GetFloat => "__cayenne_json_get_float",
            Self::GetBool => "__cayenne_json_get_bool",
            Self::GetJson => "__cayenne_json_get_json",
            Self::GetArray => "__cayenne_json_get_array",
            Self::AsText => "__cayenne_json_as_text",
            Self::Length => "__cayenne_json_length",
        }
    }
}

/// `f(value)` for one of the JSON functions the key-column rewrite applies, where
/// `value` is a key column: the same answers, NULLs and result field as `f`,
/// computed from each value's spelling where it is plain (see the module
/// documentation) and by `f` itself for every other row.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonValueFunction {
    function: Function,
    signature: Signature,
}

impl JsonValueFunction {
    fn new(function: Function) -> Self {
        Self {
            function,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    /// The answer this function computes, when a file can store it.
    pub(crate) fn answer(&self) -> Option<JsonAnswer> {
        JsonAnswer::ALL
            .into_iter()
            .find(|answer| answer.function() == self.function)
    }
}

/// A JSON function whose answer for one key a data file can store beside the key's
/// text, so a scan reads `f(json, key)` for those rows instead of computing it: one
/// of the four functions that answer each row with one typed scalar.
///
/// The answer for a row is `f`'s value function over the row's key text, which
/// equals `f(json, key)` of the row's document (see the parent module and this
/// module's documentation). A file stores it under
/// [`super::hidden_answer_column_name`], which names the function and the
/// versions of the rules both the text and the answer follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum JsonAnswer {
    /// `json_get_str`: the string, NULL for any other value.
    Str,
    /// `json_get_int`: the integer, an integral float, or a string parsing as one.
    Int,
    /// `json_get_float`: any number, or a string parsing as one.
    Float,
    /// `json_get_bool`: the boolean, or a string parsing as one.
    Bool,
}

impl JsonAnswer {
    /// Every function whose answer a file can store.
    pub const ALL: [Self; 4] = [Self::Str, Self::Int, Self::Float, Self::Bool];

    fn function(self) -> Function {
        match self {
            Self::Str => Function::GetStr,
            Self::Int => Function::GetInt,
            Self::Float => Function::GetFloat,
            Self::Bool => Function::GetBool,
        }
    }

    /// The function's SQL name, as a stored answer column's name spells it.
    #[must_use]
    pub fn function_name(self) -> &'static str {
        match self {
            Self::Str => "json_get_str",
            Self::Int => "json_get_int",
            Self::Float => "json_get_float",
            Self::Bool => "json_get_bool",
        }
    }

    /// The answer `udf`, one of the JSON functions, gives for a key with no path
    /// after it, when a file can store it. By identity, as the rewrite matches
    /// functions.
    pub(crate) fn of(udf: &ScalarUDF) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|answer| functions_of(answer.function()).0.as_ref() == udf)
    }

    /// The value function computing this answer from a key column.
    pub(crate) fn value_function(self) -> Arc<ScalarUDF> {
        Arc::clone(&functions_of(self.function()).1)
    }

    /// The answer's field over a key column: the function's own result field over
    /// a `Utf8View` key column, which a scan returns. Its type is the same over any
    /// string type: `return_type_check` in `datafusion-functions-json` changes it
    /// only for a dictionary, which a key column never is.
    ///
    /// # Errors
    ///
    /// When the function rejects a string argument.
    pub(crate) fn return_field(self) -> Result<FieldRef> {
        let arg_fields: [FieldRef; 1] = [Arc::new(Field::new("value", DataType::Utf8View, true))];
        self.value_function()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None],
            })
    }

    /// The answer for every row of `texts`, a key column in any string type: its
    /// value function over the column, as a projection evaluates it.
    ///
    /// # Errors
    ///
    /// Any error of the function.
    pub(crate) fn evaluate(self, texts: &ArrayRef) -> Result<ArrayRef> {
        let udf = self.value_function();
        let arg_fields: Vec<FieldRef> = vec![Arc::new(Field::new(
            "value",
            texts.data_type().clone(),
            true,
        ))];
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        })?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(texts))],
            arg_fields,
            number_rows: texts.len(),
            return_field,
            config_options: Arc::clone(&EVALUATE_CONFIG),
        })?
        .into_array(texts.len())
    }
}

/// The configuration a stored answer is computed under. Neither the value
/// functions nor the functions they fall back to read any of it.
static EVALUATE_CONFIG: LazyLock<Arc<ConfigOptions>> =
    LazyLock::new(|| Arc::new(ConfigOptions::default()));

/// `function`'s original and value function in [`FUNCTIONS`].
fn functions_of(function: Function) -> &'static (Arc<ScalarUDF>, Arc<ScalarUDF>) {
    &FUNCTIONS[function.slot()]
}

impl Function {
    /// Where this function is in [`Function::ALL`], and so in [`FUNCTIONS`].
    fn slot(self) -> usize {
        match self {
            Self::Get => 0,
            Self::GetStr => 1,
            Self::GetInt => 2,
            Self::GetFloat => 3,
            Self::GetBool => 4,
            Self::GetJson => 5,
            Self::GetArray => 6,
            Self::AsText => 7,
            Self::Length => 8,
        }
    }
}

/// The original functions and their value functions, in the same order.
static FUNCTIONS: LazyLock<Vec<(Arc<ScalarUDF>, Arc<ScalarUDF>)>> = LazyLock::new(|| {
    Function::ALL
        .into_iter()
        .map(|function| {
            (
                function.original(),
                Arc::new(ScalarUDF::new_from_impl(JsonValueFunction::new(function))),
            )
        })
        .collect()
});

/// The JSON functions the rewrite applies, by identity: a user's function of the
/// same name is a different function and is never rewritten.
pub(crate) fn is_rewritten_function(udf: &ScalarUDF) -> bool {
    FUNCTIONS
        .iter()
        .any(|(original, _)| original.as_ref() == udf)
}

/// The value function answering as `udf`, one of the functions the rewrite
/// applies, does on a key column with no remaining path.
pub(crate) fn value_function_for(udf: &ScalarUDF) -> Option<Arc<ScalarUDF>> {
    FUNCTIONS
        .iter()
        .find(|(original, _)| original.as_ref() == udf)
        .map(|(_, value)| Arc::clone(value))
}

impl ScalarUDFImpl for JsonValueFunction {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.function.original().return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // The original's field, metadata included, so a rewritten projection outputs
        // exactly what it did.
        self.function.original().return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let original = self.function.original();
        let values = match args.args.as_slice() {
            [ColumnarValue::Array(values)] => Arc::clone(values),
            _ => return original.invoke_with_args(args),
        };
        let Some(Answered { array, others }) =
            answer_plain_rows(self.function, values.as_ref(), args.return_type())?
        else {
            return original.invoke_with_args(args);
        };
        if others.is_empty() {
            return Ok(ColumnarValue::Array(array));
        }
        // Most rows need the function anyway: one call on the whole batch.
        if others.len() > values.len() / 2 {
            return original.invoke_with_args(args);
        }
        let Ok(rows) = others
            .iter()
            .map(|&row| u32::try_from(row))
            .collect::<std::result::Result<Vec<u32>, _>>()
        else {
            return original.invoke_with_args(args);
        };
        let subset = take(values.as_ref(), &UInt32Array::from(rows), None)?;
        let subset_rows = subset.len();
        let answers = original
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(subset)],
                arg_fields: args.arg_fields.clone(),
                number_rows: subset_rows,
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            })?
            .into_array(subset_rows)?;
        let mut order: Vec<(usize, usize)> = (0..array.len()).map(|row| (0, row)).collect();
        for (position, &row) in others.iter().enumerate() {
            order[row] = (1, position);
        }
        Ok(ColumnarValue::Array(interleave(
            &[array.as_ref(), answers.as_ref()],
            &order,
        )?))
    }
}

/// What [`answer_plain_rows`] answered: a result for every row, NULL in `others`,
/// the rows it left to the function.
struct Answered {
    array: ArrayRef,
    others: Vec<usize>,
}

/// One row of a key column, as the fast path sees it.
#[derive(Clone, Copy)]
enum Row<'r> {
    /// SQL NULL.
    Null,
    /// A plain value, and its whole text.
    Plain(Plain<'r>, &'r str),
    /// Anything else: the function answers it.
    Other,
}

/// `function`'s answer for every row of `values` it can give from the row's
/// spelling, the rows it cannot in [`Answered::others`]. `None` when `values` is not
/// a string array or the function's result is not of the type these answers are
/// built in (`return_type`), and the function answers every row.
fn answer_plain_rows(
    function: Function,
    values: &dyn Array,
    return_type: &DataType,
) -> Result<Option<Answered>> {
    // Every answer's text is at most its value's, so the bytes of the values in
    // `values` (not of the buffers a slice of them shares) bound a string result's.
    macro_rules! answer {
        ($values:expr, $bytes:expr) => {{
            let values = $values;
            let bytes = usize::try_from($bytes).unwrap_or(0);
            answer_rows(function, values.len(), bytes, values.iter(), return_type)
        }};
    }
    match values.data_type() {
        DataType::Utf8View => {
            let views = values.as_string_view();
            answer!(views, views.lengths().map(u64::from).sum::<u64>())
        }
        DataType::Utf8 => {
            let strings = values.as_string::<i32>();
            let offsets = strings.value_offsets();
            let bytes = offsets
                .last()
                .zip(offsets.first())
                .map_or(0, |(last, first)| last - first);
            answer!(strings, bytes)
        }
        DataType::LargeUtf8 => {
            let strings = values.as_string::<i64>();
            let offsets = strings.value_offsets();
            let bytes = offsets
                .last()
                .zip(offsets.first())
                .map_or(0, |(last, first)| last - first);
            answer!(strings, bytes)
        }
        _ => Ok(None),
    }
}

fn answer_rows<'a>(
    function: Function,
    len: usize,
    bytes: usize,
    texts: impl Iterator<Item = Option<&'a str>>,
    return_type: &DataType,
) -> Result<Option<Answered>> {
    let mut others = Vec::new();
    let mut scratch = String::new();
    let mut rows = texts.enumerate();
    // Calls `$on_row` with each row's `Row`, recording the rows the function answers.
    macro_rules! for_each_row {
        (|$row:ident| $on_row:expr) => {
            for (index, text) in rows.by_ref() {
                let $row = match text {
                    None => Row::Null,
                    Some(text) => match classify(text, &mut scratch) {
                        Some(plain) => Row::Plain(plain, text),
                        None => {
                            others.push(index);
                            Row::Other
                        }
                    },
                };
                $on_row
            }
        };
    }
    let array: ArrayRef = match (function, return_type) {
        (Function::GetStr | Function::GetJson | Function::AsText, DataType::Utf8) => {
            let mut out = StringBuilder::with_capacity(len, bytes);
            for_each_row!(|row| {
                let answer = match row {
                    Row::Null | Row::Other => None,
                    Row::Plain(plain, text) => text_answer(function, plain, text),
                };
                out.append_option(answer);
            });
            Arc::new(out.finish())
        }
        (Function::GetInt, DataType::Int64) => {
            let mut out = Int64Builder::with_capacity(len);
            for_each_row!(|row| out.append_option(match row {
                Row::Plain(Plain::Int(int), _) => Some(int),
                Row::Plain(Plain::Decimal(decimal), _) => float_to_int(decimal),
                Row::Plain(Plain::Str(string), _) => string.parse::<i64>().ok(),
                _ => None,
            }));
            Arc::new(out.finish())
        }
        (Function::GetFloat, DataType::Float64) => {
            let mut out = Float64Builder::with_capacity(len);
            for_each_row!(|row| out.append_option(match row {
                Row::Plain(Plain::Int(int), _) => Some(int_to_float(int)),
                Row::Plain(Plain::Decimal(decimal), _) => Some(decimal),
                Row::Plain(Plain::Str(string), _) => string.parse::<f64>().ok(),
                _ => None,
            }));
            Arc::new(out.finish())
        }
        (Function::GetBool, DataType::Boolean) => {
            let mut out = BooleanBuilder::with_capacity(len);
            for_each_row!(|row| out.append_option(match row {
                Row::Plain(Plain::True, _) => Some(true),
                Row::Plain(Plain::False, _) => Some(false),
                Row::Plain(Plain::Str(string), _) => string.parse::<bool>().ok(),
                _ => None,
            }));
            Arc::new(out.finish())
        }
        // No plain value is an array or an object.
        (Function::Length, DataType::UInt64) | (Function::GetArray, DataType::List(_)) => {
            for_each_row!(|_row| ());
            new_null_array(return_type, len)
        }
        (Function::Get, DataType::Union(fields, UnionMode::Sparse))
            if is_json_union_layout(fields) =>
        {
            let mut union = JsonUnionRows::new(len, bytes);
            for_each_row!(|row| union.push(row));
            union.finish(fields.clone())?
        }
        _ => return Ok(None),
    };
    Ok(Some(Answered { array, others }))
}

/// The answer of `json_get_str`, `json_get_json` or `json_as_text` for a plain
/// value whose whole text is `text`.
fn text_answer<'r>(function: Function, plain: Plain<'r>, text: &'r str) -> Option<&'r str> {
    match (function, plain) {
        (Function::GetStr | Function::AsText, Plain::Str(string)) => Some(string),
        // `json_as_text` of `null` is NULL; `json_get_str` of anything but a string.
        (Function::AsText, Plain::Null) | (Function::GetStr, _) => None,
        // `json_get_json` returns the value's text, `null` included; `json_as_text`
        // any other value's text.
        (Function::GetJson | Function::AsText, _) => Some(text),
        _ => None,
    }
}

/// `i` as `jiter`'s `f64::from(NumberInt::Int(i))` converts it.
#[expect(
    clippy::cast_precision_loss,
    reason = "the same rounding conversion jiter applies to an integer"
)]
fn int_to_float(int: i64) -> f64 {
    int as f64
}

/// `json_get_int`'s reading of a float (`float_to_int` in its `json_get_int.rs`): an
/// integral value inside the `i64` range as that integer, anything else NULL.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "the bounds are exact powers of two and the value is integral, as json_get_int checks"
)]
fn float_to_int(float: f64) -> Option<i64> {
    (float.fract() == 0.0 && float >= i64::MIN as f64 && float < -(i64::MIN as f64))
        .then_some(float as i64)
}

/// A value text whose answer every function gives without a JSON parse: the
/// whole text is one of these, with nothing before or after it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Plain<'r> {
    /// A JSON string, as `jiter` decodes it.
    Str(&'r str),
    /// An integer of at most [`MAX_INT_DIGITS`] digits.
    Int(i64),
    /// A decimal of at most [`MAX_DECIMAL_DIGITS`] digits, as the nearest `f64`.
    Decimal(f64),
    True,
    False,
    Null,
}

/// Most digits of an integer read without `jiter`: every 18-digit integer is an
/// `i64`, and `jiter` reads it as one.
const MAX_INT_DIGITS: usize = 18;

/// Most digits of a decimal read without `jiter`: its digits then form an integer
/// below 2^53, exact in an `f64`, as is the power of ten that divides it.
const MAX_DECIMAL_DIGITS: usize = 15;

/// `10^k` for `k` up to [`MAX_DECIMAL_DIGITS`], each exact in an `f64`.
const POWERS_OF_TEN: [f64; MAX_DECIMAL_DIGITS + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

/// The plain form of `text`, if it has one. A string with escapes is decoded into
/// `scratch`, which the returned value then borrows.
fn classify<'r>(text: &'r str, scratch: &'r mut String) -> Option<Plain<'r>> {
    let bytes = text.as_bytes();
    match bytes.first()? {
        b'"' => classify_string(text, scratch).map(Plain::Str),
        b'-' | b'0'..=b'9' => classify_number(bytes),
        b't' => (bytes == b"true").then_some(Plain::True),
        b'f' => (bytes == b"false").then_some(Plain::False),
        b'n' => (bytes == b"null").then_some(Plain::Null),
        _ => None,
    }
}

/// The decoded content of `text` when `text` is exactly one JSON string: `"`,
/// content `jiter` decodes to its end, `"`.
fn classify_string<'r>(text: &'r str, scratch: &'r mut String) -> Option<&'r str> {
    let content = text.strip_prefix('"')?.strip_suffix('"')?;
    if !has_special_byte(content.as_bytes()) {
        return Some(content);
    }
    scratch.clear();
    decode_string_content(content, scratch)?;
    Some(scratch.as_str())
}

/// Whether any of `bytes` ends a JSON string early (`"`), starts an escape (`\\`),
/// or is a control character `jiter` rejects in a string (below `0x20`).
fn has_special_byte(bytes: &[u8]) -> bool {
    // Branch-free, without an early exit, so it compiles to a vector loop.
    bytes.iter().fold(0_u8, |any, &byte| {
        any | u8::from(byte < 0x20) | u8::from(byte == b'"') | u8::from(byte == b'\\')
    }) != 0
}

/// Decodes `content`, the bytes between a JSON string's quotes, as `jiter`'s
/// `StringDecoder` does (`string_decoder.rs`), appending the result to `out`.
/// `None` for content `jiter` would not decode to its end: an unescaped quote
/// (the string would end early), a control character, an unknown escape, a
/// `\u` escape without four hex digits, a lone or unpaired surrogate.
fn decode_string_content(content: &str, out: &mut String) -> Option<()> {
    let bytes = content.as_bytes();
    let mut index = 0;
    // Start of the run of literal bytes not yet copied to `out`.
    let mut run = 0;
    while let Some(&byte) = bytes.get(index) {
        match byte {
            b'"' | 0x00..=0x1F => return None,
            b'\\' => {
                // Every delimiter is ASCII, so each run ends on a char boundary.
                out.push_str(content.get(run..index)?);
                let escape = *bytes.get(index + 1)?;
                index += 2;
                let decoded = match escape {
                    b'"' => '"',
                    b'\\' => '\\',
                    b'/' => '/',
                    b'b' => '\u{8}',
                    b'f' => '\u{c}',
                    b'n' => '\n',
                    b'r' => '\r',
                    b't' => '\t',
                    b'u' => {
                        let first = hex4(bytes.get(index..index + 4)?)?;
                        index += 4;
                        match first {
                            0xDC00..=0xDFFF => return None,
                            0xD800..=0xDBFF => {
                                if bytes.get(index..index + 2)? != b"\\u" {
                                    return None;
                                }
                                let second = hex4(bytes.get(index + 2..index + 6)?)?;
                                if !(0xDC00..=0xDFFF).contains(&second) {
                                    return None;
                                }
                                index += 6;
                                char::from_u32(
                                    (((u32::from(first) - 0xD800) << 10)
                                        | (u32::from(second) - 0xDC00))
                                        + 0x1_0000,
                                )?
                            }
                            _ => char::from_u32(u32::from(first))?,
                        }
                    }
                    _ => return None,
                };
                out.push(decoded);
                run = index;
            }
            _ => index += 1,
        }
    }
    out.push_str(content.get(run..)?);
    Some(())
}

/// Four hex digits, either case, as `jiter`'s `parse_u4` reads them.
fn hex4(digits: &[u8]) -> Option<u16> {
    digits.iter().try_fold(0_u16, |value, &digit| {
        let nibble = match digit {
            b'0'..=b'9' => digit - b'0',
            b'a'..=b'f' => digit - b'a' + 10,
            b'A'..=b'F' => digit - b'A' + 10,
            _ => return None,
        };
        Some((value << 4) | u16::from(nibble))
    })
}

/// The plain number `bytes` spells, if it spells one in full.
fn classify_number(bytes: &[u8]) -> Option<Plain<'static>> {
    let (negative, digits) = match bytes.split_first()? {
        (b'-', rest) => (true, rest),
        _ => (false, bytes),
    };
    let int_len = digits
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    // No digit, or a leading zero, which jiter rejects.
    if int_len == 0 || (digits[0] == b'0' && int_len > 1) {
        return None;
    }
    let (int_digits, rest) = digits.split_at(int_len);
    match rest {
        [] if int_len <= MAX_INT_DIGITS => {
            let magnitude = int_digits
                .iter()
                .fold(0_i64, |value, digit| value * 10 + i64::from(digit - b'0'));
            Some(Plain::Int(if negative { -magnitude } else { magnitude }))
        }
        [b'.', fraction @ ..]
            if !fraction.is_empty()
                && fraction.iter().all(u8::is_ascii_digit)
                && int_len + fraction.len() <= MAX_DECIMAL_DIGITS =>
        {
            let mantissa = int_digits
                .iter()
                .chain(fraction)
                .fold(0_u64, |value, digit| value * 10 + u64::from(digit - b'0'));
            let value = exact_float(mantissa) / POWERS_OF_TEN[fraction.len()];
            Some(Plain::Decimal(if negative { -value } else { value }))
        }
        _ => None,
    }
}

/// `mantissa`, below 10^15 and so below 2^53, exactly.
#[expect(
    clippy::cast_precision_loss,
    reason = "a mantissa of at most 15 digits is below 2^53, exact in an f64"
)]
fn exact_float(mantissa: u64) -> f64 {
    mantissa as f64
}

/// `json_get`'s union, built row by row as its own builder (`common_union.rs`
/// `JsonUnion`) builds it: a sparse union with one slot per row in every child.
struct JsonUnionRows {
    bools: BooleanBuilder,
    ints: Int64Builder,
    floats: Float64Builder,
    strings: StringBuilder,
    type_ids: Vec<i8>,
}

/// The member type ids of `json_get`'s union.
const TYPE_ID_NULL: i8 = 0;
const TYPE_ID_BOOL: i8 = 1;
const TYPE_ID_INT: i8 = 2;
const TYPE_ID_FLOAT: i8 = 3;
const TYPE_ID_STR: i8 = 4;

/// Whether `fields` are `json_get`'s union members, at the ids [`JsonUnionRows`]
/// builds them at.
fn is_json_union_layout(fields: &UnionFields) -> bool {
    let expected = [
        (TYPE_ID_NULL, "null", DataType::Null),
        (TYPE_ID_BOOL, "bool", DataType::Boolean),
        (TYPE_ID_INT, "int", DataType::Int64),
        (TYPE_ID_FLOAT, "float", DataType::Float64),
        (TYPE_ID_STR, "str", DataType::Utf8),
        (5, "array", DataType::Utf8),
        (6, "object", DataType::Utf8),
    ];
    fields.len() == expected.len()
        && fields
            .iter()
            .zip(expected)
            .all(|((id, field), (expected_id, name, data_type))| {
                id == expected_id && field.name() == name && field.data_type() == &data_type
            })
}

impl JsonUnionRows {
    fn new(capacity: usize, bytes: usize) -> Self {
        Self {
            bools: BooleanBuilder::with_capacity(capacity),
            ints: Int64Builder::with_capacity(capacity),
            floats: Float64Builder::with_capacity(capacity),
            strings: StringBuilder::with_capacity(capacity, bytes),
            type_ids: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, row: Row<'_>) {
        let (type_id, bool_, int, float, string) = match row {
            // SQL NULL and JSON `null` are both type 0 with every child NULL.
            Row::Null | Row::Other | Row::Plain(Plain::Null, _) => {
                (TYPE_ID_NULL, None, None, None, None)
            }
            Row::Plain(Plain::True, _) => (TYPE_ID_BOOL, Some(true), None, None, None),
            Row::Plain(Plain::False, _) => (TYPE_ID_BOOL, Some(false), None, None, None),
            Row::Plain(Plain::Int(int), _) => (TYPE_ID_INT, None, Some(int), None, None),
            Row::Plain(Plain::Decimal(float), _) => (TYPE_ID_FLOAT, None, None, Some(float), None),
            Row::Plain(Plain::Str(string), _) => (TYPE_ID_STR, None, None, None, Some(string)),
        };
        self.type_ids.push(type_id);
        self.bools.append_option(bool_);
        self.ints.append_option(int);
        self.floats.append_option(float);
        self.strings.append_option(string);
    }

    fn finish(mut self, fields: UnionFields) -> Result<ArrayRef> {
        let rows = self.type_ids.len();
        let children: Vec<ArrayRef> = vec![
            Arc::new(NullArray::new(rows)),
            Arc::new(self.bools.finish()),
            Arc::new(self.ints.finish()),
            Arc::new(self.floats.finish()),
            Arc::new(self.strings.finish()),
            // No plain value is an array or an object.
            Arc::new(StringArray::new_null(rows)),
            Arc::new(StringArray::new_null(rows)),
        ];
        Ok(Arc::new(UnionArray::try_new(
            fields,
            ScalarBuffer::from(self.type_ids),
            None,
            children,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{LargeStringArray, StringViewArray};
    use datafusion::common::ScalarValue;

    /// A small seeded generator, so a failure names the seed that reproduces it.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            // xorshift64*
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n).expect("n fits")).expect("fits")
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len())]
        }
    }

    /// Value texts at every edge of what the fast path reads: each JSON value kind,
    /// spellings it must leave to the functions, and texts a key column holds for a
    /// malformed value (the rest of its document).
    const EDGE_TEXTS: &[&str] = &[
        // Strings, plain and escaped.
        r#""""#,
        r#""a""#,
        r#""/api/v1/items""#,
        "\"é\"",
        "\"日本\"",
        "\"😀\"",
        "\"del\u{7f}\"",
        r#""\"""#,
        r#""\\""#,
        r#""\/""#,
        r#""\b\f\n\r\t""#,
        r#""\/api\/v1\/items""#,
        r#""\u0041""#,
        r#""\u00e9t\u00E9""#,
        r#""\u0000""#,
        r#""a\u0000b""#,
        r#""\u001f""#,
        r#""\uffff""#,
        r#""\ud83d\ude00""#,
        r#""\uD83D\uDE00 ok""#,
        r#""\u0031\u0032""#,
        // Escapes jiter rejects.
        r#""x\ud800""#,
        r#""\ud800x""#,
        r#""\udc00""#,
        r#""\ud800\u0041""#,
        r#""\ud800\ud800""#,
        r#""\ud800\""#,
        r#""\ud800\u""#,
        r#""\u12""#,
        r#""\u12g4""#,
        r#""\x41""#,
        r#""\'""#,
        r#""\""#,
        r#""\"#,
        // Control characters, unterminated strings, bytes around a string.
        "\"tab\tinside\"",
        "\"nl\ninside\"",
        "\"\u{1}\"",
        r#""abc"#,
        r#"""#,
        r#""a"b""#,
        r#""a" "#,
        r#" "a""#,
        r#""a"x"#,
        r#""a","b": 2}"#,
        // Strings the typed functions parse.
        r#""404""#,
        r#""-12""#,
        r#""1.5""#,
        r#""1e3""#,
        r#""inf""#,
        r#""NaN""#,
        r#""true""#,
        r#""false""#,
        r#""TRUE""#,
        r#"" 42""#,
        r#""+7""#,
        r#""9223372036854775808""#,
        r#""0x1F""#,
        // Integers.
        "0",
        "-0",
        "7",
        "-7",
        "200",
        "404",
        "999999999999999999",
        "-999999999999999999",
        "1000000000000000000",
        "9223372036854775807",
        "-9223372036854775808",
        "9223372036854775808",
        "-9223372036854775809",
        "18446744073709551615",
        "123456789012345678901234567890",
        "00",
        "01",
        "-01",
        "-",
        "--1",
        "+1",
        "200x",
        "200 ",
        " 200",
        "200,",
        "200}",
        // Decimals and exponents.
        "1.0",
        "-1.0",
        "2.5",
        "-0.0",
        "0.0",
        "0.1",
        "0.25",
        "-3.75",
        "123.456",
        "4.00000000000000",
        "12345678901234.5",
        "123456789012345.6",
        "0.12345678901234",
        "0.123456789012345",
        "99999999999999.9",
        "1.7976931348623157",
        "0.1000000000000000055511151231257827",
        "1.",
        ".5",
        "-.5",
        "1.5.5",
        "1..5",
        "1.5x",
        "1.5 ",
        "1e3",
        "1E3",
        "1e-3",
        "1.5e3",
        "2e0",
        "1e400",
        "-1e400",
        "NaN",
        "Infinity",
        "-Infinity",
        // Literals.
        "true",
        "false",
        "null",
        "truex",
        "true ",
        "tru",
        "nul",
        "nullx",
        "True",
        "FALSE",
        "t",
        "n",
        "f",
        // Arrays and objects, well-formed and not.
        "{}",
        "[]",
        r#"{"a":1}"#,
        r#"{"a": "b", "c": [1, 2]}"#,
        "[1,2]",
        r#"[1, "x", null, {"y": true}]"#,
        r#"[1, oops], "b": 2}"#,
        r#"{"x": 1"#,
        "[1, 2",
        "[",
        "{",
        // Not JSON.
        "",
        " ",
        "\t",
        "x",
        "undefined",
        "NULL",
        "'single'",
    ];

    /// One text of the kinds a logs table's key columns hold: paths, status codes,
    /// durations, flags, with escapes and the odd non-plain value.
    fn logs_text(rng: &mut Rng) -> String {
        match rng.below(20) {
            0..=5 => {
                let segments: Vec<String> = (0..=rng.below(4))
                    .map(|_| {
                        rng.pick(&["api", "v1", "items", "orders", "é", "x-y_z", "%20"])
                            .to_string()
                    })
                    .collect();
                let slash = *rng.pick(&["/", "/", "/", r"\/"]);
                format!("\"{slash}{}\"", segments.join(slash))
            }
            6..=9 => rng
                .pick(&["200", "201", "204", "404", "500", "503"])
                .to_string(),
            10..=12 => {
                let whole = rng.below(10_000);
                match rng.below(3) {
                    0 => whole.to_string(),
                    _ => format!("{whole}.{}", rng.below(1000)),
                }
            }
            13 => rng.pick(&["true", "false"]).to_string(),
            14 => "null".to_string(),
            15 => rng
                .pick(&[r#""\u00e9t\u00e9""#, r#""tab\there""#, r#""q\"uote""#])
                .to_string(),
            16 => rng
                .pick(&["1e3", "1.5E-2", "12345678901234567890"])
                .to_string(),
            17 => rng
                .pick(&[r#"{"a": 1}"#, "[1, 2]", r"[1, oops]}"])
                .to_string(),
            _ => (*rng.pick(EDGE_TEXTS)).to_string(),
        }
    }

    /// A text assembled from JSON fragments, mostly malformed, to reach spellings
    /// nobody listed.
    fn fuzz_text(rng: &mut Rng) -> String {
        const FRAGMENTS: &[&str] = &[
            "\"", "\\", "u", "d83d", "de00", "D800", "DC00", "00e9", "0", "1", "9", "12", "-", ".",
            "e", "E", "+", "true", "null", "fals", "a", "é", " ", "\t", "\n", "{", "}", "[", "]",
            ",", ":", "/", "n", "\u{1}", "x",
        ];
        let len = rng.below(9);
        (0..len).map(|_| *rng.pick(FRAGMENTS)).collect()
    }

    /// A number at the edges of the fast path's digit limits.
    fn number_text(rng: &mut Rng) -> String {
        let digits = |rng: &mut Rng, n: usize| -> String {
            (0..n)
                .map(|i| {
                    let digit = if i == 0 {
                        1 + rng.below(9)
                    } else {
                        rng.below(10)
                    };
                    char::from(b'0' + u8::try_from(digit).expect("a digit"))
                })
                .collect()
        };
        let sign = *rng.pick(&["", "", "-"]);
        let int_len = 1 + rng.below(20);
        let int = if rng.below(8) == 0 {
            "0".to_string()
        } else {
            digits(rng, int_len)
        };
        if rng.below(3) == 0 {
            format!("{sign}{int}")
        } else {
            let fraction_len = 1 + rng.below(17);
            let fraction: String = (0..fraction_len)
                .map(|_| char::from(b'0' + u8::try_from(rng.below(10)).expect("a digit")))
                .collect();
            format!("{sign}{int}.{fraction}")
        }
    }

    /// `udf(values)` with no path, as a projection evaluates it.
    fn call(udf: &ScalarUDF, values: &ArrayRef) -> (FieldRef, ArrayRef) {
        let arg_fields = vec![Arc::new(Field::new(
            "value",
            values.data_type().clone(),
            true,
        ))];
        let return_field = udf
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None],
            })
            .expect("return field");
        let result = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(values))],
                arg_fields,
                number_rows: values.len(),
                return_field: Arc::clone(&return_field),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .expect("invoke")
            .into_array(values.len())
            .expect("array");
        (return_field, result)
    }

    /// `texts` as each string encoding a key column can arrive in, and as a
    /// dictionary, which the value functions leave to the functions.
    fn encodings(texts: &[Option<String>]) -> Vec<ArrayRef> {
        let texts: Vec<Option<&str>> = texts.iter().map(Option::as_deref).collect();
        let utf8: ArrayRef = Arc::new(StringArray::from(texts.clone()));
        let dictionary = arrow::compute::cast(
            &utf8,
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        )
        .expect("dictionary");
        vec![
            Arc::new(StringViewArray::from(texts.clone())),
            utf8,
            Arc::new(LargeStringArray::from(texts)),
            dictionary,
        ]
    }

    /// Requires every value function to give its function's result field and
    /// array, row for row, over `texts` in every encoding, whole and as a slice
    /// (as a batch split from a larger one arrives); counts, per function, the
    /// non-NULL answers compared.
    fn assert_value_functions_match(label: &str, texts: &[Option<String>], answered: &mut [usize]) {
        for values in encodings(texts) {
            assert_arrays_match(label, &values, texts, answered);
            if values.len() > 2 {
                let sliced = values.slice(1, values.len() - 2);
                assert_arrays_match(
                    &format!("{label}, sliced"),
                    &sliced,
                    &texts[1..texts.len() - 1],
                    answered,
                );
            }
        }
    }

    fn assert_arrays_match(
        label: &str,
        values: &ArrayRef,
        texts: &[Option<String>],
        answered: &mut [usize],
    ) {
        for (slot, (original, value)) in FUNCTIONS.iter().enumerate() {
            let (expected_field, expected) = call(original, values);
            let (field, got) = call(value, values);
            assert_eq!(
                field,
                expected_field,
                "{label}: {} over {} returns another field",
                value.name(),
                values.data_type()
            );
            assert_eq!(
                got.data_type(),
                expected.data_type(),
                "{label}: {} over {} returns another type",
                value.name(),
                values.data_type()
            );
            for (row, text) in texts.iter().enumerate() {
                let want = ScalarValue::try_from_array(&expected, row).expect("expected");
                let have = ScalarValue::try_from_array(&got, row).expect("got");
                assert_eq!(
                    have,
                    want,
                    "{label}: {}({text:?}) over {}",
                    value.name(),
                    values.data_type()
                );
                answered[slot] += usize::from(!expected.is_null(row));
            }
            // Byte for byte: values, nulls and every child, floats by their bits.
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "{label}: {} over {}",
                value.name(),
                values.data_type()
            );
        }
    }

    /// Each value function answers exactly as its `datafusion-functions-json`
    /// function on the same text: per hand-written edge case alone (so a plain text
    /// is answered by the fast path, any other by the function), in batches where a
    /// minority of rows need the function (merged into the fast answers) and where
    /// most do (one call on the batch), and over seeded logs-like, number-edge and
    /// fuzzed texts.
    #[test]
    fn value_functions_answer_as_the_json_functions_do() {
        let mut answered = vec![0_usize; FUNCTIONS.len()];
        for text in EDGE_TEXTS {
            assert_value_functions_match("edge", &[Some((*text).to_string())], &mut answered);
        }
        // Each edge text among plain ones, a SQL NULL among them.
        let mut mixed: Vec<Option<String>> = Vec::new();
        for (index, text) in EDGE_TEXTS.iter().enumerate() {
            mixed.push(Some((*text).to_string()));
            mixed.push(Some(format!("\"/plain/{index}\"")));
            mixed.push(Some(index.to_string()));
            mixed.push((index % 5 != 0).then(|| "true".to_string()));
        }
        assert_value_functions_match("mixed", &mixed, &mut answered);
        let all: Vec<Option<String>> = EDGE_TEXTS.iter().map(|t| Some((*t).to_string())).collect();
        assert_value_functions_match("edges together", &all, &mut answered);
        for seed in [1_u64, 0x5eed, 20_261_128] {
            let mut rng = Rng(seed);
            let logs: Vec<Option<String>> = (0..4096)
                .map(|_| (rng.below(33) != 0).then(|| logs_text(&mut rng)))
                .collect();
            assert_value_functions_match(&format!("logs seed {seed}"), &logs, &mut answered);
            let numbers: Vec<Option<String>> =
                (0..4096).map(|_| Some(number_text(&mut rng))).collect();
            assert_value_functions_match(&format!("numbers seed {seed}"), &numbers, &mut answered);
            let fuzz: Vec<Option<String>> = (0..4096).map(|_| Some(fuzz_text(&mut rng))).collect();
            assert_value_functions_match(&format!("fuzz seed {seed}"), &fuzz, &mut answered);
        }
        // Every function answered many times, so the comparisons were not vacuous.
        for ((original, _), count) in FUNCTIONS.iter().zip(&answered) {
            assert!(
                *count >= 200,
                "{} answered only {count} times: the texts exercise too little",
                original.name()
            );
        }
    }

    /// A scalar argument, which a projection never passes a key column as, is
    /// answered by the function itself.
    #[test]
    fn a_scalar_value_is_answered_as_the_function_answers_it() {
        for text in EDGE_TEXTS.iter().map(|text| Some(*text)).chain([None]) {
            for (original, value) in FUNCTIONS.iter() {
                let answer = |udf: &ScalarUDF| {
                    let arg_fields = vec![Arc::new(Field::new("value", DataType::Utf8View, true))];
                    let return_field = udf
                        .return_field_from_args(ReturnFieldArgs {
                            arg_fields: &arg_fields,
                            scalar_arguments: &[None],
                        })
                        .expect("return field");
                    udf.invoke_with_args(ScalarFunctionArgs {
                        args: vec![ColumnarValue::Scalar(ScalarValue::Utf8View(
                            text.map(str::to_string),
                        ))],
                        arg_fields,
                        number_rows: 1,
                        return_field,
                        config_options: Arc::new(ConfigOptions::default()),
                    })
                    .expect("invoke")
                    .into_array(1)
                    .expect("array")
                };
                assert_eq!(
                    answer(value).as_ref(),
                    answer(original).as_ref(),
                    "{}({text:?})",
                    value.name()
                );
            }
        }
    }

    /// The fast path answers a logs table's values itself, leaving the functions
    /// only the values it cannot spell out; a fast path that left every row to the
    /// function would pass the comparison above, and fails here.
    #[test]
    fn the_fast_path_answers_plain_values_itself() {
        let mut rng = Rng(7);
        let texts: Vec<Option<String>> = (0..8192)
            .map(|_| {
                (rng.below(33) != 0).then(|| match rng.below(4) {
                    0 => format!("\"/api/v1/items/{}\"", rng.below(500)),
                    1 => format!("\"\\/api\\/v1\\/items\\/{}\"", rng.below(500)),
                    2 => rng.pick(&["200", "404", "500"]).to_string(),
                    _ => format!("{}.{}", rng.below(5000), rng.below(1000)),
                })
            })
            .collect();
        let values: ArrayRef = Arc::new(StringViewArray::from(
            texts.iter().map(Option::as_deref).collect::<Vec<_>>(),
        ));
        for function in Function::ALL {
            let return_type = function
                .original()
                .return_type(&[DataType::Utf8View])
                .expect("return type");
            let answered = answer_plain_rows(function, values.as_ref(), &return_type)
                .expect("answer")
                .unwrap_or_else(|| panic!("{function:?} must answer string views itself"));
            assert!(
                answered.others.is_empty(),
                "{function:?} left {} plain rows to the function",
                answered.others.len()
            );
        }
        // An object or a malformed value is the function's to answer, and only it.
        let values: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("200"),
            Some(r#"{"a": 1}"#),
            None,
            Some("[1, oops]}"),
            Some(r#""x\ud800""#),
            Some("1e3"),
        ]));
        let answered = answer_plain_rows(Function::GetInt, values.as_ref(), &DataType::Int64)
            .expect("answer")
            .expect("string views");
        assert_eq!(answered.others, vec![1, 3, 4, 5]);
    }

    /// Every byte value at every position of contents up to 24 bytes long, past
    /// where a vector loop starts: the scan finds exactly the bytes `jiter` stops
    /// a string at.
    #[test]
    fn special_bytes_are_found_at_every_position() {
        for len in 0..=24 {
            assert!(!has_special_byte(&vec![b'a'; len]), "{len} plain bytes");
            for position in 0..len {
                for byte in 0..=u8::MAX {
                    let mut content = vec![b'a'; len];
                    content[position] = byte;
                    assert_eq!(
                        has_special_byte(&content),
                        byte < 0x20 || byte == b'"' || byte == b'\\',
                        "byte {byte:#04x} at {position} of {len}"
                    );
                }
            }
        }
        // Special bytes beside each other and beside bytes with the high bit set.
        for content in [
            &b"\x80\x1f"[..],
            b"\xff\"",
            b"\\\x7f\x80\x81\x9f\xa0\xc2\x80",
        ] {
            assert!(has_special_byte(content), "{content:?}");
        }
        assert!(!has_special_byte(b"\x7f\x80\xff\xc3\xa9 !#[]~"));
    }

    #[test]
    fn plain_forms() {
        let mut scratch = String::new();
        let mut plain = |text: &str| classify(text, &mut scratch).map(|p| format!("{p:?}"));
        assert_eq!(plain(r#""a""#).as_deref(), Some(r#"Str("a")"#));
        assert_eq!(plain(r#""\/a\u00e9""#).as_deref(), Some(r#"Str("/aé")"#));
        assert_eq!(plain(r#""\ud83d\ude00""#).as_deref(), Some(r#"Str("😀")"#));
        assert_eq!(plain("-0").as_deref(), Some("Int(0)"));
        assert_eq!(
            plain("999999999999999999").as_deref(),
            Some("Int(999999999999999999)")
        );
        assert_eq!(plain("-0.0").as_deref(), Some("Decimal(-0.0)"));
        assert_eq!(
            plain("123456789012.345").as_deref(),
            Some("Decimal(123456789012.345)")
        );
        assert_eq!(plain("null").as_deref(), Some("Null"));
        for other in [
            "1000000000000000000",
            "1234567890123456.0",
            "01",
            "1e3",
            "1.",
            r#""\ud800""#,
            r#""a"b""#,
            "\"a\tb\"",
            "truex",
            " 1",
            "",
        ] {
            assert_eq!(plain(other), None, "{other:?} is not plain");
        }
    }

    #[test]
    fn every_function_is_in_its_slot() {
        for (slot, function) in Function::ALL.into_iter().enumerate() {
            assert_eq!(function.slot(), slot, "{function:?}");
            assert_eq!(functions_of(function).0.as_ref(), &*function.original());
        }
        for answer in JsonAnswer::ALL {
            assert_eq!(answer.function().original().name(), answer.function_name());
            assert_eq!(
                JsonAnswer::of(&answer.function().original()),
                Some(answer),
                "{answer:?}"
            );
            assert_eq!(answer.value_function().name(), answer.function().name());
        }
        for function in [Function::Get, Function::GetJson, Function::AsText] {
            assert_eq!(JsonAnswer::of(&function.original()), None, "{function:?}");
        }
    }

    /// The fingerprint of what the functions whose answers files store return over
    /// a fixed corpus of value texts, per [`super::super::JSON_ANSWER_SEMANTICS_VERSION`]
    /// it was recorded under.
    const RECORDED_ANSWER_FINGERPRINTS: [(u32, u64); 1] = [(1, 0xa833_bf56_c081_61f1)];

    /// FNV-1a over `bytes`, continuing from `hash`.
    fn fnv1a(mut hash: u64, bytes: &[u8]) -> u64 {
        for &byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash
    }

    /// The answers stored answer columns hold were recorded under the current
    /// [`super::super::JSON_ANSWER_SEMANTICS_VERSION`]: `json_get_str`,
    /// `json_get_int`, `json_get_float` and `json_get_bool` (the functions
    /// themselves, not their value functions) answer a fixed corpus of value texts
    /// exactly as when the version was recorded. A file's stored answers were
    /// computed by the functions linked when it was written; when the functions
    /// answer differently, the version must move so those answers are computed
    /// again rather than read.
    #[test]
    fn stored_answers_were_recorded_under_the_current_semantics_version() {
        let mut texts: Vec<Option<String>> = EDGE_TEXTS
            .iter()
            .map(|text| Some((*text).to_string()))
            .collect();
        texts.push(None);
        let mut rng = Rng(0x000a_75e5);
        for _ in 0..4096 {
            texts.push(Some(logs_text(&mut rng)));
            texts.push(Some(number_text(&mut rng)));
            texts.push(Some(fuzz_text(&mut rng)));
        }
        let values: ArrayRef = Arc::new(StringViewArray::from(
            texts.iter().map(Option::as_deref).collect::<Vec<_>>(),
        ));
        let mut fingerprint = 0xcbf2_9ce4_8422_2325_u64;
        for answer in JsonAnswer::ALL {
            let (_, answers) = call(&answer.function().original(), &values);
            fingerprint = fnv1a(fingerprint, answer.function_name().as_bytes());
            for row in 0..answers.len() {
                if answers.is_null(row) {
                    fingerprint = fnv1a(fingerprint, &[0xff]);
                    continue;
                }
                let bytes: Vec<u8> = match answers.data_type() {
                    DataType::Utf8 => {
                        let value = answers.as_string::<i32>().value(row);
                        let mut bytes = value.len().to_le_bytes().to_vec();
                        bytes.extend_from_slice(value.as_bytes());
                        bytes
                    }
                    DataType::Int64 => answers
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .value(row)
                        .to_le_bytes()
                        .to_vec(),
                    DataType::Float64 => answers
                        .as_primitive::<arrow::datatypes::Float64Type>()
                        .value(row)
                        .to_bits()
                        .to_le_bytes()
                        .to_vec(),
                    DataType::Boolean => vec![u8::from(answers.as_boolean().value(row))],
                    other => panic!("{} returns {other}", answer.function_name()),
                };
                fingerprint = fnv1a(fingerprint, &[0]);
                fingerprint = fnv1a(fingerprint, &bytes);
            }
        }
        let version = super::super::JSON_ANSWER_SEMANTICS_VERSION;
        let recorded = RECORDED_ANSWER_FINGERPRINTS
            .iter()
            .find(|(of, _)| *of == version)
            .map(|(_, fingerprint)| *fingerprint);
        assert_eq!(
            recorded,
            Some(fingerprint),
            "json_get_str, json_get_int, json_get_float or json_get_bool answer a value \
             differently than when JSON_ANSWER_SEMANTICS_VERSION {version} was recorded \
             (fingerprint {fingerprint:#018x}). Files store these answers, and would serve \
             the old ones: bump JSON_ANSWER_SEMANTICS_VERSION in crates/cayenne/src/json_shred.rs \
             and record ({}, {fingerprint:#018x}) in RECORDED_ANSWER_FINGERPRINTS, after \
             value_functions_answer_as_the_json_functions_do passes.",
            version + 1
        );
    }
}
