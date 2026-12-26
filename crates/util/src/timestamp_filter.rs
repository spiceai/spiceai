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

//! Shared timestamp filter conversion logic for building `DataFusion` filter
//! expressions from timestamp values.

use arrow::datatypes::DataType;
use datafusion::{
    logical_expr::{
        Expr, Operator, binary_expr, cast, lit, try_cast, utils::split_conjunction_owned,
    },
    prelude::{and, ident},
    scalar::ScalarValue,
};
use std::sync::Arc;

use crate::timezone;

/// Timestamp format for a column — determines how target filter expressions
/// are constructed.
#[derive(Debug, Clone)]
pub enum TimestampFormat {
    /// ISO 8601 string column of the given string type (`Utf8`, `LargeUtf8`,
    /// `Utf8View`). The type is the one text literals compared with the column take.
    Iso8601(DataType),
    /// Number column representing a unix epoch value, divided by `scale`
    /// to convert from nanoseconds.
    ///
    /// `scale = 1_000_000_000` → seconds, `scale = 1_000_000` → milliseconds.
    /// `data_type` is the column's own type, which the literal it is compared
    /// with takes: not every engine coerces the two sides of a comparison.
    UnixTimestamp { scale: u128, data_type: DataType },
    /// `Date64`, `Time32`, `Time64`
    Timestamp,
    /// `Timestamp(unit, tz)` — with optional timezone.
    Timestamptz(Option<Arc<str>>),
    /// `Date32`.
    Date,
}

/// Builds a filter expression for a single column and timestamp value.
///
/// Constructs `CAST(col AS Timestamp(ns, tz)) op literal` for timestamp columns,
/// or `col op literal_value` for unix integer columns.
///
/// `timestamp_in_nanos` is signed: a time before 1970 is a negative count.
#[must_use]
pub fn convert_timestamp_expr(
    timestamp_in_nanos: i128,
    time_column: &str,
    time_format: &TimestampFormat,
    op: Operator,
) -> Expr {
    match time_format {
        TimestampFormat::UnixTimestamp { scale, data_type } => {
            unix_comparison(time_column, data_type, timestamp_in_nanos, *scale, op)
        }
        // ISO 8601 strings are compared as instants, not as text. Text order only
        // matches time order when every value shares one spelling: a space separator
        // sorts before `T`, and an offset (`-07:00`) or `Z` suffix is ignored. Casting
        // parses each spelling to the UTC instant it names (a value without an offset
        // is read as UTC). Engines do not all parse a string the way `DataFusion`
        // does, so the pushdown gates keep that cast local; the text bound ANDed in
        // front of it is a superset of the rows it selects, written so every engine
        // compares it the same way, and is what a scan can push down.
        TimestampFormat::Iso8601(string_type) => {
            let exact = iso8601_instant_comparison(time_column, timestamp_in_nanos, op);
            match iso8601_text_superset(time_column, string_type, timestamp_in_nanos, op) {
                Some(superset) => and(superset, exact),
                None => exact,
            }
        }
        TimestampFormat::Date | TimestampFormat::Timestamp => {
            instant_comparison(time_column, timestamp_in_nanos, op)
        }
        TimestampFormat::Timestamptz(tz) => {
            // The cast carries the accelerator schema's timezone spelling, and the
            // DuckDB unparser renders `CAST(col AS Timestamp(ns, tz))` as
            // `col AT TIME ZONE '<tz>'`, which DuckDB resolves through ICU — named
            // zones only. Iceberg spells every `timestamptz` as the fixed offset
            // `+00:00`, so carrying that spelling through unchanged gets the whole
            // filter rejected with `Unknown TimeZone '+00:00'`, leaving the dataset
            // stuck retrying a refresh that can never bind (#12528).
            //
            // Naming the same zone in a spelling every engine knows leaves the
            // comparison unchanged. A non-UTC offset is left alone: it denotes a
            // different zone, so rewriting it would move the comparison.
            let tz = tz.as_ref().map(|tz| {
                if timezone::is_utc(tz) {
                    Arc::from(timezone::CANONICAL_UTC)
                } else {
                    Arc::clone(tz)
                }
            });

            binary_expr(
                cast(
                    ident(time_column),
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, tz.clone()),
                ),
                op,
                Expr::Literal(
                    ScalarValue::TimestampNanosecond(Some(saturating_i64(timestamp_in_nanos)), tz),
                    None,
                ),
            )
        }
    }
}

/// `col op <timestamp_in_nanos>` for an epoch column of `data_type`.
///
/// The bound is converted to the column's unit and written as a literal of the
/// column's own type: a comparison between a `bigint` column and an unsigned
/// literal is refused by engines that do not coerce (`Comparison requires equal
/// dtypes`). A column holds a negative count for a time before 1970, so the
/// bound is signed. A bound between two units selects the same rows of a
/// whole-number column as the bound itself (`secs >= 10.25` is `secs >= 11`).
///
/// A bound the column's type cannot hold is beyond every value of the column, so
/// the comparison has one answer for every row. It keeps its `col op literal`
/// shape: the literal becomes the nearest value of the type, and the operator the
/// one that gives that answer (`col > -5` on an unsigned column is
/// `col >= 0`, every row).
fn unix_comparison(
    time_column: &str,
    data_type: &DataType,
    timestamp_in_nanos: i128,
    scale: u128,
    op: Operator,
) -> Expr {
    let scale = i128::try_from(scale).unwrap_or(i128::MAX).max(1);
    let (units, op) = bound_in_units(
        timestamp_in_nanos,
        scale,
        op,
        data_type.is_floating(),
        unix_value_range(data_type),
    );
    binary_expr(
        ident(time_column),
        op,
        Expr::Literal(unix_literal(units, data_type), None),
    )
}

/// The bound `timestamp_in_nanos` of a comparison `op` as a count of `scale`
/// nanoseconds, with the operator to compare the count with, for a column
/// that holds counts from `lowest` to `highest`: whole counts alone, unless
/// `holds_fractions`. [`unix_comparison`] says how a bound between two counts
/// and a bound outside the range are written.
fn bound_in_units(
    timestamp_in_nanos: i128,
    scale: i128,
    op: Operator,
    holds_fractions: bool,
    (lowest, highest): (i128, i128),
) -> (i128, Operator) {
    let whole_units_below = timestamp_in_nanos.div_euclid(scale);
    // A whole-number column holds no value between two units, so a bound
    // between two units is exact as `> the unit below` or `>= the unit above`
    // (and `<=`, `<` the same way). A float column can hold a value between
    // them, and is compared with the unit below: a lower bound then reads no
    // fewer rows than the exact one, and an upper bound no more.
    let rounds_up = timestamp_in_nanos.rem_euclid(scale) != 0
        && !holds_fractions
        && matches!(op, Operator::GtEq | Operator::Lt);
    let units = if rounds_up {
        whole_units_below.saturating_add(1)
    } else {
        whole_units_below
    };
    if units < lowest {
        let op = match op {
            Operator::Gt | Operator::GtEq => Operator::GtEq,
            Operator::Lt | Operator::LtEq | Operator::Eq => Operator::Lt,
            other => other,
        };
        (lowest, op)
    } else if units > highest {
        let op = match op {
            Operator::Gt | Operator::GtEq | Operator::Eq => Operator::Gt,
            Operator::Lt | Operator::LtEq => Operator::LtEq,
            other => other,
        };
        (highest, op)
    } else {
        (units, op)
    }
}

/// The nanoseconds of a day, the unit a `Date32` counts.
const NANOS_IN_A_DAY: i128 = 86_400_000_000_000;
/// The nanoseconds of a millisecond, the unit a `Date64` counts.
const NANOS_IN_A_MILLISECOND: i128 = 1_000_000;

/// `col op <timestamp_in_nanos>` for a `Date32` or `Date64` column, as a
/// comparison of the column with a date of its own type. `None` for a column
/// of any other type, and for an operator that is not `<`, `<=`, `>` or `>=`.
///
/// A `Date32` counts days and is the midnight UTC of its day; a `Date64`
/// counts milliseconds. For every date a nanosecond timestamp can hold, the
/// comparison answers as `CAST(col AS Timestamp(ns)) op <timestamp_in_nanos>`
/// does, by the rule of [`unix_comparison`] for a bound between two units: a
/// cutoff with a time of day keeps the days after its own. It casts nothing,
/// so it also answers for a date before 1677 or after 2262, where that cast
/// fails.
#[must_use]
pub fn date_comparison(
    time_column: &str,
    data_type: &DataType,
    timestamp_in_nanos: i128,
    op: Operator,
) -> Option<Expr> {
    if !matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return None;
    }
    let (op, date) = match data_type {
        DataType::Date32 => {
            let range = (i128::from(i32::MIN), i128::from(i32::MAX));
            let (days, op) = bound_in_units(timestamp_in_nanos, NANOS_IN_A_DAY, op, false, range);
            (op, ScalarValue::Date32(Some(i32::try_from(days).ok()?)))
        }
        DataType::Date64 => {
            let range = (i128::from(i64::MIN), i128::from(i64::MAX));
            let (milliseconds, op) =
                bound_in_units(timestamp_in_nanos, NANOS_IN_A_MILLISECOND, op, false, range);
            (
                op,
                ScalarValue::Date64(Some(i64::try_from(milliseconds).ok()?)),
            )
        }
        _ => return None,
    };
    Some(binary_expr(
        ident(time_column),
        op,
        Expr::Literal(date, None),
    ))
}

/// The lowest and highest whole value a number column of `data_type` holds. A
/// float column has no such limit that a time reaches.
fn unix_value_range(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        DataType::UInt8 => (0, i128::from(u8::MAX)),
        DataType::UInt16 => (0, i128::from(u16::MAX)),
        DataType::UInt32 => (0, i128::from(u32::MAX)),
        DataType::UInt64 => (0, i128::from(u64::MAX)),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => (i128::MIN, i128::MAX),
        _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
    }
}

/// `units`, which is within [`unix_value_range`] of `data_type`, as a literal of
/// that type. Any type other than a number is compared as a 64-bit integer. A
/// count a 32-bit or 64-bit float cannot hold becomes the nearest value below
/// it, as [`unix_comparison`] promises for a float column.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss
)]
fn unix_literal(units: i128, data_type: &DataType) -> ScalarValue {
    type F16 = <arrow::datatypes::Float16Type as arrow::datatypes::ArrowPrimitiveType>::Native;
    match data_type {
        DataType::Int8 => ScalarValue::Int8(Some(units as i8)),
        DataType::Int16 => ScalarValue::Int16(Some(units as i16)),
        DataType::Int32 => ScalarValue::Int32(Some(units as i32)),
        DataType::UInt8 => ScalarValue::UInt8(Some(units as u8)),
        DataType::UInt16 => ScalarValue::UInt16(Some(units as u16)),
        DataType::UInt32 => ScalarValue::UInt32(Some(units as u32)),
        DataType::UInt64 => ScalarValue::UInt64(Some(units as u64)),
        DataType::Float16 => ScalarValue::Float16(Some(F16::from_f64(units as f64))),
        DataType::Float32 => {
            let nearest = units as f32;
            ScalarValue::Float32(Some(if nearest as i128 > units {
                nearest.next_down()
            } else {
                nearest
            }))
        }
        DataType::Float64 => {
            let nearest = units as f64;
            ScalarValue::Float64(Some(if nearest as i128 > units {
                nearest.next_down()
            } else {
                nearest
            }))
        }
        _ => ScalarValue::Int64(Some(units as i64)),
    }
}

/// `nanos` as the `i64` an Arrow nanosecond timestamp holds, saturating at the
/// ends of that range (the years 1677 and 2262) instead of wrapping around.
fn saturating_i64(nanos: i128) -> i64 {
    i64::try_from(nanos).unwrap_or(if nanos < 0 { i64::MIN } else { i64::MAX })
}

/// The string `col` with an ISO 8601 *basic* (compact) spelling rewritten to the
/// extended spelling, so the timestamp cast parses it.
///
/// ISO 8601 writes a calendar date as `YYYY-MM-DD` (extended) or `YYYYMMDD`
/// (basic), and a date-time as `YYYYMMDDTHHMMSS` with optional fraction and
/// offset. Arrow's timestamp parser only reads the extended spelling and fails
/// the whole filter on a basic one (`timestamp must contain at least 10
/// characters` for `YYYYMMDD`). Each rewrite only fires on a basic spelling:
/// an extended value has `-` after the year, `:` in its time, or `:` in its
/// offset, so it passes through unchanged and keeps its current behaviour,
/// errors included. A basic offset `+HHMM`/`-HHMM` gains its colon.
fn iso8601_extended_spelling(col: Expr) -> Expr {
    use datafusion::functions::regex::expr_fn::regexp_replace;
    let date = regexp_replace(
        col,
        lit("^([0-9]{4})([0-9]{2})([0-9]{2})"),
        lit("${1}-${2}-${3}"),
        None,
    );
    // `THHMM[SS]`: with seconds.
    let time = regexp_replace(
        date,
        lit(r"^(\d{4}-\d{2}-\d{2})[Tt ](\d{2})(\d{2})(\d{2}(?:\.\d+)?|\.\d+)"),
        lit("${1}T${2}:${3}:${4}"),
        None,
    );
    // `THHMM` without seconds, followed by the end or a zone.
    let time = regexp_replace(
        time,
        lit(r"^(\d{4}-\d{2}-\d{2})[Tt ](\d{2})(\d{2})($|[Zz]|[+-])"),
        lit("${1}T${2}:${3}:00${4}"),
        None,
    );
    // `THH` without minutes, followed by the end or a zone.
    let time = regexp_replace(
        time,
        lit(r"^(\d{4}-\d{2}-\d{2})[Tt ](\d{2})($|[Zz]|[+-])"),
        lit("${1}T${2}:00:00${3}"),
        None,
    );
    regexp_replace(time, lit(r"([+-]\d{2})(\d{2})$"), lit("${1}:${2}"), None)
}

/// Render `expr` with the ISO 8601 basic-to-extended rewrite wrapping of
/// `columns` removed, so a test can assert the comparison itself.
#[must_use]
pub fn without_iso8601_rewrite(expr: &str, columns: &[&str]) -> String {
    let mut out = expr.to_string();
    for column in columns {
        let rewritten = iso8601_extended_spelling(ident(*column)).to_string();
        out = out.replace(&rewritten, column);
    }
    out
}

/// `CAST(col AS Timestamp(ns)) op <timestamp_in_nanos>`.
fn instant_comparison(time_column: &str, timestamp_in_nanos: i128, op: Operator) -> Expr {
    binary_expr(
        cast(
            ident(time_column),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
        ),
        op,
        Expr::Literal(
            ScalarValue::TimestampNanosecond(Some(saturating_i64(timestamp_in_nanos)), None),
            None,
        ),
    )
}

/// `col op <timestamp_in_nanos>` for an ISO 8601 string column, over every
/// year it can spell.
///
/// A `Timestamp(ns)` spans only 1677–2262, so casting a sentinel such as
/// `9999-12-31T23:59:59Z` to it fails the whole filter. The comparison is made
/// in microseconds instead (±262,000 years), whose cast floors the instant, and
/// only a value within the bound's microsecond is compared in nanoseconds; that
/// value is in nanosecond range, and `TRY_CAST` leaves every other row NULL there
/// rather than failing. For `>`: `us > floor(b) OR (us = floor(b) AND ns > b)`.
fn iso8601_instant_comparison(time_column: &str, timestamp_in_nanos: i128, op: Operator) -> Expr {
    let bound = saturating_i64(timestamp_in_nanos);
    let bound_micros = bound.div_euclid(1_000);
    let micros = || {
        cast(
            iso8601_extended_spelling(ident(time_column)),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
        )
    };
    let micros_bound = || {
        Expr::Literal(
            ScalarValue::TimestampMicrosecond(Some(bound_micros), None),
            None,
        )
    };
    let within_bound_micro = || {
        binary_expr(micros(), Operator::Eq, micros_bound()).and(binary_expr(
            try_cast(
                iso8601_extended_spelling(ident(time_column)),
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            ),
            op,
            Expr::Literal(ScalarValue::TimestampNanosecond(Some(bound), None), None),
        ))
    };
    let strict = match op {
        Operator::Gt | Operator::GtEq => Operator::Gt,
        Operator::Lt | Operator::LtEq => Operator::Lt,
        Operator::Eq => return within_bound_micro(),
        _ => return instant_comparison(time_column, timestamp_in_nanos, op),
    };
    binary_expr(micros(), strict, micros_bound()).or(within_bound_micro())
}

/// A text comparison that every ISO 8601 value satisfying
/// `CAST(col AS Timestamp) op <timestamp_in_nanos>` also satisfies.
///
/// Every spelling starts with its local `YYYY-MM-DD`, and a UTC offset is less
/// than a day, so a value's local date is within one day of its UTC date. A value
/// after the bound therefore starts with a date no earlier than the day before
/// the bound's, and one before it with a date earlier than two days after. A
/// string compares against a bare `YYYY-MM-DD` by that prefix alone, so the
/// comparison is plain text in any engine. The literal takes the column's string
/// type, so an engine that compares without coercion sees matching types. `None`
/// for an operator with no such bound, or a bound outside the dates `chrono` can
/// spell.
fn iso8601_text_superset(
    time_column: &str,
    string_type: &DataType,
    timestamp_in_nanos: i128,
    op: Operator,
) -> Option<Expr> {
    let day =
        chrono::DateTime::from_timestamp_nanos(saturating_i64(timestamp_in_nanos)).date_naive();
    // A basic-format value starts `YYYYMMDD`, and `'0' > '-'`, so within one
    // calendar year it sorts after every extended value of that year. For `>`/`>=`
    // that only widens the bound, which stays a superset. For `<`/`<=` an expired
    // basic value of the bound's own year sorts after a `YYYY-MM-DD` literal of
    // that year, so the bound moves up to January 1 of the year after next: every
    // value before the bound has a local date at most one day after it, so its
    // year is at most the bound's year + 1 (when the bound is December 31), and
    // both spellings of that year sort before `<next year + 1>-01-01`.
    let (text_op, date) = match op {
        Operator::Gt | Operator::GtEq => (
            Operator::GtEq,
            day.checked_sub_days(chrono::Days::new(1))?
                .format("%Y-%m-%d")
                .to_string(),
        ),
        Operator::Lt | Operator::LtEq => {
            let year = chrono::Datelike::year(&day).checked_add(2)?;
            if !(0..=9999).contains(&year) {
                return None;
            }
            (Operator::Lt, format!("{year:04}-01-01"))
        }
        _ => return None,
    };
    let literal = match string_type {
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(date)),
        DataType::Utf8View => ScalarValue::Utf8View(Some(date)),
        _ => ScalarValue::Utf8(Some(date)),
    };
    Some(binary_expr(
        ident(time_column),
        text_op,
        Expr::Literal(literal, None),
    ))
}

/// Whether an Arrow `DataType` can only represent whole days.
///
/// `Date32` counts days since the epoch, and Arrow requires every `Date64` value to
/// be an exact multiple of `86_400_000` ms, so both cast to midnight. A value read out
/// of such a column therefore carries no information about the time of day.
///
/// This is deliberately keyed on the `DataType` rather than on [`TimestampFormat`]:
/// `Date64` shares the [`TimestampFormat::Timestamp`] arm with `Time32`/`Time64`,
/// which are legitimately sub-day.
#[must_use]
pub fn is_day_granular(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

/// Derive a [`TimestampFormat`] from an Arrow `DataType`.
///
/// `unix_timestamp_scale` is used only for integer/float columns:
/// - `Some(1_000_000_000)` — values are in seconds (divide nanos by 1B)
/// - `Some(1_000_000)` — values are in milliseconds (divide nanos by 1M)
/// - `None` — integer columns are not supported (returns `None` for them)
#[must_use]
pub fn data_type_to_timestamp_format(
    data_type: &DataType,
    unix_timestamp_scale: Option<u128>,
) -> Option<TimestampFormat> {
    match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64 => {
            let scale = unix_timestamp_scale?;
            Some(TimestampFormat::UnixTimestamp {
                scale,
                data_type: data_type.clone(),
            })
        }
        DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) => {
            Some(TimestampFormat::Timestamp)
        }
        DataType::Timestamp(_, tz) => Some(TimestampFormat::Timestamptz(tz.to_owned())),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Some(TimestampFormat::Iso8601(data_type.clone()))
        }
        DataType::Date32 => Some(TimestampFormat::Date),
        _ => {
            tracing::warn!("Data type is not supported yet: {data_type}");
            None
        }
    }
}

/// Converter that builds filter expressions from a timestamp value,
/// supporting an optional partition column.
///
/// Stores pre-resolved [`TimestampFormat`]s for both the main time column
/// and an optional partition column.
#[expect(clippy::struct_field_names)]
#[derive(Clone, Debug)]
pub struct TimestampFilterConvert {
    time_column: String,
    time_format: TimestampFormat,

    /// An optional column that represents the same time as `time_column`
    /// but is used for partitioning.
    time_partition_column: Option<String>,
    time_partition_format: Option<TimestampFormat>,

    /// Whether `time_column`'s Arrow type is day-granular ([`is_day_granular`]).
    /// Consulted by the high-water-mark builders only.
    time_is_day_granular: bool,
    /// Whether `time_partition_column`'s Arrow type is day-granular. A
    /// [`PartitionMark`] is then never later than the start of the day read from.
    time_partition_is_day_granular: bool,
}

/// What a refresh knows about `time_partition_column` at the time it reads from:
/// an append mark, or the start of a `refresh_data_window`.
///
/// A partition value is derived from the row's time and never decreases as the
/// time advances: an hour bucket, the first day of the month, a date in a local
/// time zone. How it is derived is not known here, so the time read from says
/// nothing about it: `2031-05-15T10:20Z` is in the bucket `10:00`, which sorts
/// *before* that time. Only a stored row's own partition value is a safe bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionMark {
    /// No stored row gives a bound. The filter compares the time column alone.
    Unbounded,
    /// The partition value, in nanoseconds, of the newest stored row at or
    /// before the time read from. Every later row is in that partition or a
    /// later one.
    ///
    /// The filter never bounds the partition later than that time itself (the
    /// start of its day for a day-granular partition column), so a stored value
    /// that is ahead of its row's time cannot exclude a partition the time is in.
    At(i128),
}

impl TimestampFilterConvert {
    /// Create a new converter with pre-resolved formats.
    ///
    /// Use [`data_type_to_timestamp_format`] to resolve formats from Arrow
    /// `DataType`s before calling this.
    #[must_use]
    pub fn new(
        time_column: String,
        time_format: TimestampFormat,
        time_partition_column: Option<String>,
        time_partition_format: Option<TimestampFormat>,
    ) -> Self {
        Self {
            time_column,
            time_format,
            time_partition_column,
            time_partition_format,
            time_is_day_granular: false,
            time_partition_is_day_granular: false,
        }
    }

    /// Record whether each column's Arrow type is day-granular, as reported by
    /// [`is_day_granular`].
    ///
    /// Both default to `false`, which keeps
    /// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark)
    /// on the exact mark for every column; set them whenever the source Arrow
    /// `DataType`s are available.
    ///
    /// When two converters are used against the two sides of one high-water
    /// comparison — a source filter and a dedupe filter — they must be given the
    /// *same* time-column flag. Deriving it separately from each side's own schema
    /// lets the two disagree, which widens one side only: the already-loaded rows
    /// then fall outside the dedupe's comparison set and the re-fetched rows are
    /// appended again on every refresh.
    #[must_use]
    pub fn with_day_granular_columns(
        mut self,
        time_is_day_granular: bool,
        time_partition_is_day_granular: bool,
    ) -> Self {
        self.time_is_day_granular = time_is_day_granular;
        self.time_partition_is_day_granular = time_partition_is_day_granular;
        self
    }

    /// Build a filter expression for the given timestamp (in nanoseconds).
    ///
    /// If a partition column is configured, the result is
    /// `time_expr AND partition_expr`.
    #[must_use]
    pub fn convert(&self, timestamp_in_nanos: i128, op: Operator) -> Expr {
        let bound = Bound {
            timestamp_in_nanos,
            op,
        };
        self.convert_with_bounds(bound, bound)
    }

    /// Build the `refresh_data_window` filter: rows newer than `start_in_nanos`.
    ///
    /// The time column compares `> start` exactly. The partition column is bounded
    /// by `partition`, never by the start: the partition that holds the window's
    /// oldest rows begins before it (see [`PartitionMark`]), so a comparison with
    /// the start leaves those rows out, and with a month or a year as the
    /// partition, most of the window. A row whose partition value is NULL passes
    /// the partition bound. Without a bound the time column alone selects the
    /// window, and the source reads every partition.
    #[must_use]
    pub fn convert_window_start(&self, start_in_nanos: i128, partition: PartitionMark) -> Expr {
        let time_expr = self.time_expr(Bound {
            timestamp_in_nanos: start_in_nanos,
            op: Operator::Gt,
        });
        self.and_partition_from(time_expr, start_in_nanos, partition)
    }

    /// Build a filter expression selecting rows *after* an append high-water mark
    /// that was itself read out of the time column.
    ///
    /// A day-granular time column (`Date32`/`Date64`) is compared inclusively
    /// against the **start of the mark's day**. Every one of its values casts to
    /// midnight, so once any row of day *D* is loaded the mark is *D*-midnight and
    /// a strict `>` excludes every other row of day *D* — they are skipped on each
    /// later refresh and lost for good once the source advances past *D*. Callers
    /// must pair this with an exact-row dedupe against the already-loaded rows,
    /// widened the same way, so the rows that come back are dropped instead of
    /// appended twice. Flooring also keeps the comparison on a day boundary when an
    /// overlap moved the mark off midnight.
    ///
    /// An ISO 8601 text column compares `>=` against the exact mark, so a row that
    /// reaches the source after a refresh at the same instant as the newest loaded
    /// row is still read; the same exact-row dedupe drops the copies already loaded.
    ///
    /// Sub-day columns (`Time32`, `Time64`, `Timestamp`) and epoch columns keep the
    /// strict `>` against the exact mark.
    ///
    /// The partition column is bounded by `partition`, never by the mark: see
    /// [`PartitionMark`]. A row whose partition value is NULL passes the partition
    /// bound, so the time column alone decides for it.
    #[must_use]
    pub fn convert_high_water_mark(
        &self,
        timestamp_in_nanos: i128,
        partition: PartitionMark,
    ) -> Expr {
        let time_expr = self.time_expr(high_water_mark_bound(
            timestamp_in_nanos,
            self.time_is_day_granular,
            Some(&self.time_format),
        ));
        self.and_partition_from(time_expr, timestamp_in_nanos, partition)
    }

    /// `time_expr`, with the partition column bounded by `partition` for rows read
    /// from `timestamp_in_nanos` on: at or after the stored partition value, never
    /// later than that time itself, and a NULL partition value passes.
    ///
    /// Each conjunct of the bound admits the NULL value on its own. The bound on an
    /// ISO 8601 text column is a text comparison a source can run and a cast that
    /// stays local: under one `OR` the two would stay local together, and the source
    /// would read every partition.
    fn and_partition_from(
        &self,
        time_expr: Expr,
        timestamp_in_nanos: i128,
        partition: PartitionMark,
    ) -> Expr {
        match (
            partition,
            &self.time_partition_column,
            &self.time_partition_format,
        ) {
            (
                PartitionMark::At(partition_in_nanos),
                Some(time_partition_column),
                Some(time_partition_format),
            ) => {
                let from_time = mark_bound(
                    timestamp_in_nanos,
                    self.time_partition_is_day_granular,
                    Operator::GtEq,
                );
                let at_or_after = convert_timestamp_expr(
                    partition_in_nanos.min(from_time.timestamp_in_nanos),
                    time_partition_column,
                    time_partition_format,
                    Operator::GtEq,
                );
                let no_partition = ident(time_partition_column).is_null();
                split_conjunction_owned(at_or_after)
                    .into_iter()
                    .map(|bound| bound.or(no_partition.clone()))
                    .fold(time_expr, and)
            }
            _ => time_expr,
        }
    }

    /// Build a filter expression selecting rows *at or after* a mark that is a value
    /// incoming rows can hold, rather than one read out of the time column.
    ///
    /// The lowest `time_column` bound of a set of source files is such a mark: a row
    /// exactly at it is among the incoming rows, so the stored rows it must be compared
    /// with start at it, inclusive. A day-granular time column is floored to its day as in
    /// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark).
    /// The partition column is not compared: nothing relates its values to the mark.
    #[must_use]
    pub fn convert_at_or_after_mark(&self, timestamp_in_nanos: i128) -> Expr {
        self.time_expr(at_or_after_mark_bound(
            timestamp_in_nanos,
            self.time_is_day_granular,
        ))
    }

    /// Build a filter expression selecting rows *at or before* a mark, by the time
    /// column alone.
    ///
    /// This is the complement of the rows a high-water mark still has to read, so
    /// the newest row it selects is the one a [`PartitionMark`] is read from.
    #[must_use]
    pub fn convert_at_or_before_mark(&self, timestamp_in_nanos: i128) -> Expr {
        self.time_expr(Bound {
            timestamp_in_nanos,
            op: Operator::LtEq,
        })
    }

    /// A plain text comparison that every row at or after a mark passes, when the
    /// time column is ISO 8601 text: the bound that
    /// [`convert_at_or_after_mark`](TimestampFilterConvert::convert_at_or_after_mark)
    /// puts in front of its exact comparison, alone.
    ///
    /// It parses nothing, so a stored value that is not a time passes or fails it as
    /// text and never fails the filter. `None` for a time column that is not text, and
    /// for a mark with no such bound: every row is then a candidate.
    #[must_use]
    pub fn iso8601_text_at_or_after_mark(&self, timestamp_in_nanos: i128) -> Option<Expr> {
        let TimestampFormat::Iso8601(string_type) = &self.time_format else {
            return None;
        };
        iso8601_text_superset(
            &self.time_column,
            string_type,
            timestamp_in_nanos,
            Operator::GtEq,
        )
    }

    /// The time column's half of a filter.
    fn time_expr(&self, time: Bound) -> Expr {
        convert_timestamp_expr(
            time.timestamp_in_nanos,
            &self.time_column,
            &self.time_format,
            time.op,
        )
    }

    /// Build the filter expression, applying a separate comparison to the time column
    /// and to the partition column.
    fn convert_with_bounds(&self, time: Bound, time_partition: Bound) -> Expr {
        let time_expr = self.time_expr(time);
        match (&self.time_partition_column, &self.time_partition_format) {
            (Some(time_partition_column), Some(time_partition_format)) => {
                let time_partition_expr = convert_timestamp_expr(
                    time_partition.timestamp_in_nanos,
                    time_partition_column,
                    time_partition_format,
                    time_partition.op,
                );
                and(time_expr, time_partition_expr)
            }
            _ => time_expr,
        }
    }
}

/// One column's half of a filter: the literal to compare against, and the operator.
#[derive(Clone, Copy)]
struct Bound {
    timestamp_in_nanos: i128,
    op: Operator,
}

/// Nanoseconds in a UTC day. Arrow dates carry no leap seconds, so this is exact.
const NANOS_PER_DAY: i128 = 86_400_000_000_000;

/// Round a mark down to midnight UTC of its own day.
///
/// `rem_euclid` is never negative, so subtracting it rounds toward negative
/// infinity: `1969-12-31T23:00Z` floors to midnight on the 31st, not to the epoch.
/// The subtraction saturates, and the literal built from the result saturates to
/// the range of an Arrow timestamp, so a mark within a day of the bottom of that
/// range gives an inclusive bound that admits every row.
fn floor_to_day(timestamp_in_nanos: i128) -> i128 {
    timestamp_in_nanos.saturating_sub(timestamp_in_nanos.rem_euclid(NANOS_PER_DAY))
}

/// The comparison a high-water mark implies for one column of `format`.
///
/// Day-granular columns compare `>=` against midnight of the mark's day, ISO 8601
/// text columns `>=` against the mark itself, and everything else `>` against the
/// mark itself. See
/// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark).
fn high_water_mark_bound(
    timestamp_in_nanos: i128,
    is_day_granular: bool,
    format: Option<&TimestampFormat>,
) -> Bound {
    let exact_op = if matches!(format, Some(TimestampFormat::Iso8601(_))) {
        Operator::GtEq
    } else {
        Operator::Gt
    };
    mark_bound(timestamp_in_nanos, is_day_granular, exact_op)
}

/// The comparison an inclusive mark implies for one column: `>=` the mark, floored to
/// midnight for a day-granular column. See
/// [`convert_at_or_after_mark`](TimestampFilterConvert::convert_at_or_after_mark).
fn at_or_after_mark_bound(timestamp_in_nanos: i128, is_day_granular: bool) -> Bound {
    mark_bound(timestamp_in_nanos, is_day_granular, Operator::GtEq)
}

/// A day-granular column compares `>=` against midnight of the mark's day; any other
/// column compares with `exact_op` against the mark itself.
fn mark_bound(timestamp_in_nanos: i128, is_day_granular: bool, exact_op: Operator) -> Bound {
    if is_day_granular {
        Bound {
            timestamp_in_nanos: floor_to_day(timestamp_in_nanos),
            op: Operator::GtEq,
        }
    } else {
        Bound {
            timestamp_in_nanos,
            op: exact_op,
        }
    }
}

/// Convert nanoseconds since Unix epoch to an ISO 8601 string.
///
/// Returns a string like `2024-01-25T20:43:41.000000000`.
#[must_use]
pub fn nanos_to_iso8601_string(nanos: u128) -> String {
    let format_max_timestamp = || {
        tracing::warn!(
            "Timestamp value {nanos}ns exceeds chrono range; saturating ISO 8601 filter literal to the maximum representable UTC timestamp"
        );
        chrono::DateTime::<chrono::Utc>::MAX_UTC
            .format("%Y-%m-%dT%H:%M:%S%.9f")
            .to_string()
    };

    let Ok(secs) = i64::try_from(nanos / 1_000_000_000) else {
        return format_max_timestamp();
    };
    let Ok(subsec_nanos) = u32::try_from(nanos % 1_000_000_000) else {
        unreachable!("nanosecond remainder always fits in u32")
    };

    let Some(datetime) = chrono::DateTime::from_timestamp(secs, subsec_nanos) else {
        return format_max_timestamp();
    };

    datetime.format("%Y-%m-%dT%H:%M:%S%.9f").to_string()
}

/// Parse an ISO 8601 string back to nanoseconds since Unix epoch, negative for a
/// time before 1970.
///
/// Tries RFC 3339 first, then `%Y-%m-%dT%H:%M:%S%.f` (no timezone).
#[must_use]
pub fn parse_iso8601_to_nanos(s: &str) -> Option<i128> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(i128::from(dt.timestamp_nanos_opt()?));
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Some(i128::from(dt.and_utc().timestamp_nanos_opt()?));
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Some(i128::from(
            date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_nanos_opt()?,
        ));
    }
    // ISO 8601 basic (compact) spellings, read as the extended spelling they name.
    let extended = iso8601_extended_spelling_str(s);
    if extended != s {
        return parse_iso8601_to_nanos(&extended);
    }
    None
}

/// [`iso8601_extended_spelling`] on one string, for values read outside a query.
///
/// Only a value starting with eight digits (`YYYYMMDD`) is rewritten; anything
/// else is returned as is.
fn iso8601_extended_spelling_str(s: &str) -> String {
    let bytes = s.as_bytes();
    if bytes.len() < 8 || !bytes[..8].iter().all(u8::is_ascii_digit) {
        return s.to_string();
    }
    let mut out = format!("{}-{}-{}", &s[..4], &s[4..6], &s[6..8]);
    let rest = &s[8..];
    if rest.is_empty() {
        return out;
    }
    let Some(time) = rest.strip_prefix(['T', 't', ' ']) else {
        // Not a date-time this rewrite knows; leave the original to fail as before.
        return s.to_string();
    };
    let digits = time.bytes().take_while(u8::is_ascii_digit).count();
    let (clock, tail) = time.split_at(digits);
    let clock = match clock.len() {
        6 => format!("{}:{}:{}", &clock[..2], &clock[2..4], &clock[4..]),
        4 if tail.is_empty() || tail.starts_with(['Z', 'z', '+', '-']) => {
            format!("{}:{}:00", &clock[..2], &clock[2..])
        }
        2 if tail.is_empty() || tail.starts_with(['Z', 'z', '+', '-']) => {
            format!("{clock}:00:00")
        }
        _ => return s.to_string(),
    };
    out.push('T');
    out.push_str(&clock);
    // A basic offset `+HHMM`/`-HHMM` at the end gains its colon, also after a
    // fractional second (`01:00:00.5-0500`).
    let tail_bytes = tail.as_bytes();
    if tail_bytes.len() >= 5 {
        let (prefix, offset) = tail.split_at(tail_bytes.len() - 5);
        let offset_bytes = offset.as_bytes();
        if matches!(offset_bytes[0], b'+' | b'-')
            && offset_bytes[1..].iter().all(u8::is_ascii_digit)
        {
            out.push_str(prefix);
            out.push_str(&offset[..3]);
            out.push(':');
            out.push_str(&offset[3..]);
            return out;
        }
    }
    out.push_str(tail);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, TimeUnit};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::{DefaultTableSource, TableProvider, empty::EmptyTable};
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::sql::unparser::Unparser;

    /// Helper: build a converter from a data type + optional scale, assert expr output.
    fn test_convert(
        data_type: &DataType,
        unix_scale: Option<u128>,
        timestamp: i128,
        expected: &str,
    ) {
        let format =
            data_type_to_timestamp_format(data_type, unix_scale).expect("format should resolve");
        let converter = TimestampFilterConvert::new("timestamp".to_string(), format, None, None);
        let expr = converter.convert(timestamp, Operator::Gt);
        assert_eq!(
            without_iso8601_rewrite(&expr.to_string(), &["timestamp"]),
            expected
        );
    }

    #[test]
    fn test_unix_millis() {
        test_convert(
            &DataType::Int64,
            Some(1_000_000),
            1_620_000_000_000_000_000,
            "timestamp > Int64(1620000000000)",
        );
    }

    #[test]
    fn test_preserves_mixed_case_column_when_unparsed() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col_Timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        let table_provider: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(Arc::clone(&schema)));
        let table_source = Arc::new(DefaultTableSource::new(table_provider));
        let converter = TimestampFilterConvert::new(
            "col_Timestamp".to_string(),
            TimestampFormat::Timestamptz(None),
            None,
            None,
        );
        let filter = converter.convert(1_620_000_000_000_000_000, Operator::Gt);

        let plan = LogicalPlanBuilder::scan("test_table", table_source, None)
            .expect("logical scan should be created")
            .filter(filter)
            .expect("filter should be applied")
            .build()
            .expect("logical plan should be built");
        let sql = Unparser::default()
            .plan_to_sql(&plan)
            .expect("logical plan should unparse")
            .to_string();

        assert!(
            sql.contains(r#""col_Timestamp""#),
            "mixed-case timestamp column should stay quoted in SQL, got: {sql}"
        );
        assert!(
            !sql.contains("col_timestamp"),
            "mixed-case timestamp column must not be normalized to lowercase, got: {sql}"
        );
    }

    #[test]
    fn test_unix_seconds() {
        test_convert(
            &DataType::Int64,
            Some(1_000_000_000),
            1_620_000_000_000_000_000,
            "timestamp > Int64(1620000000)",
        );
    }

    #[test]
    fn test_timestamp_no_tz() {
        test_convert(
            &DataType::Timestamp(TimeUnit::Second, None),
            None,
            1_620_000_000_000_000_000,
            "CAST(timestamp AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)",
        );
    }

    #[test]
    fn test_utf8_iso8601() {
        test_convert(
            &DataType::Utf8,
            None,
            1_620_000_000_000_000_000,
            "timestamp >= Utf8(\"2021-05-02\") AND (CAST(timestamp AS Timestamp(µs)) > TimestampMicrosecond(1620000000000000, None) OR CAST(timestamp AS Timestamp(µs)) = TimestampMicrosecond(1620000000000000, None) AND TRY_CAST(timestamp AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None))",
        );
    }

    #[test]
    fn test_timestamp_with_timezone() {
        let format = data_type_to_timestamp_format(
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            None,
        )
        .expect("should resolve");
        let converter = TimestampFilterConvert::new("timestamp".to_string(), format, None, None);
        let result = converter.convert(1_620_000_000_000_000_000, Operator::Gt);
        assert_eq!(
            result.to_string(),
            r#"CAST(timestamp AS Timestamp(ns, "UTC")) > TimestampNanosecond(1620000000000000000, Some("UTC"))"#,
        );
    }

    /// Builds the filter for a `Timestamp(ns, tz)` column and returns it rendered.
    fn convert_with_timezone(tz: &str) -> String {
        let format = data_type_to_timestamp_format(
            &DataType::Timestamp(TimeUnit::Nanosecond, Some(tz.into())),
            None,
        )
        .expect("should resolve");
        let converter = TimestampFilterConvert::new("timestamp".to_string(), format, None, None);
        converter
            .convert(1_620_000_000_000_000_000, Operator::Gt)
            .to_string()
    }

    /// Regression test for #12528. Iceberg maps every `timestamptz` to the fixed
    /// offset `+00:00`, which the `DuckDB` unparser renders as
    /// `AT TIME ZONE '+00:00'` — a spelling `DuckDB`'s ICU resolver rejects, so the
    /// filter has to name the zone in a form every engine accepts.
    #[test]
    fn a_fixed_offset_utc_column_is_named_utc() {
        let expected = r#"CAST(timestamp AS Timestamp(ns, "UTC")) > TimestampNanosecond(1620000000000000000, Some("UTC"))"#;

        for tz in ["+00:00", "-00:00", "+0000", "+00"] {
            assert_eq!(convert_with_timezone(tz), expected, "{tz} denotes UTC");
        }
        for tz in ["Z", "GMT", "Etc/UTC", "utc"] {
            assert_eq!(convert_with_timezone(tz), expected, "{tz} denotes UTC");
        }
    }

    /// A non-UTC zone must survive untouched — rewriting it would move the
    /// comparison to a different instant.
    #[test]
    fn a_non_utc_timezone_is_left_alone() {
        assert_eq!(
            convert_with_timezone("America/New_York"),
            r#"CAST(timestamp AS Timestamp(ns, "America/New_York")) > TimestampNanosecond(1620000000000000000, Some("America/New_York"))"#,
        );
        assert_eq!(
            convert_with_timezone("-05:00"),
            r#"CAST(timestamp AS Timestamp(ns, "-05:00")) > TimestampNanosecond(1620000000000000000, Some("-05:00"))"#,
        );
    }

    #[test]
    fn test_with_partition_column() {
        let time_format = data_type_to_timestamp_format(&DataType::Int64, Some(1_000_000))
            .expect("should resolve");
        let partition_format = data_type_to_timestamp_format(&DataType::Int64, Some(1_000_000))
            .expect("should resolve");

        let converter = TimestampFilterConvert::new(
            "timestamp".to_string(),
            time_format,
            Some("partition_ts".to_string()),
            Some(partition_format),
        );

        let result = converter.convert(1_620_000_000_000_000_000, Operator::Gt);
        assert_eq!(
            result.to_string(),
            "timestamp > Int64(1620000000000) AND partition_ts > Int64(1620000000000)",
        );
    }

    #[test]
    fn test_mixed_partition_formats() {
        let time_format = data_type_to_timestamp_format(&DataType::Int64, Some(1_000_000))
            .expect("should resolve");
        let partition_format =
            data_type_to_timestamp_format(&DataType::Timestamp(TimeUnit::Second, None), None)
                .expect("should resolve");

        let converter = TimestampFilterConvert::new(
            "timestamp".to_string(),
            time_format,
            Some("partition_ts".to_string()),
            Some(partition_format),
        );

        let result = converter.convert(1_620_000_000_000_000_000, Operator::Gt);
        assert_eq!(
            result.to_string(),
            "timestamp > Int64(1620000000000) AND CAST(partition_ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)",
        );
    }

    /// 2021-05-03T00:00:00Z, the instant the other tests in this module use.
    const TS_NANOS: i128 = 1_620_000_000_000_000_000;
    /// 2021-05-03T12:00:00Z — the same day, but with a time of day.
    const TS_MIDDAY_NANOS: i128 = 1_620_043_200_000_000_000;
    /// Expected high-water-mark filter for a day-granular column named `ts`.
    const TS_INCLUSIVE: &str =
        "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None)";
    /// Expected high-water-mark filter for a sub-day column named `ts`.
    const TS_STRICT: &str =
        "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)";

    /// Expected high-water-mark comparison for an ISO 8601 string column named `ts`.
    const ISO_INCLUSIVE: &str = "CAST(ts AS Timestamp(µs)) > TimestampMicrosecond(1620000000000000, None) OR CAST(ts AS Timestamp(µs)) = TimestampMicrosecond(1620000000000000, None) AND TRY_CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None)";

    /// Build the high-water-mark filter for a single column of `data_type`.
    fn high_water_mark_expr(data_type: &DataType) -> String {
        let format = data_type_to_timestamp_format(data_type, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(is_day_granular(data_type), false);
        without_iso8601_rewrite(
            &converter
                .convert_high_water_mark(TS_NANOS, PartitionMark::Unbounded)
                .to_string(),
            &["ts"],
        )
    }

    #[test]
    fn test_is_day_granular() {
        assert!(is_day_granular(&DataType::Date32));
        // Arrow requires Date64 values to be exact multiples of 86_400_000ms, so it is
        // day-granular too — even though it shares a TimestampFormat with Time32/Time64.
        assert!(is_day_granular(&DataType::Date64));

        assert!(!is_day_granular(&DataType::Time32(TimeUnit::Second)));
        assert!(!is_day_granular(&DataType::Time64(TimeUnit::Nanosecond)));
        assert!(!is_day_granular(&DataType::Utf8));
        assert!(!is_day_granular(&DataType::Int64));

        let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert!(!is_day_granular(&timestamp));
    }

    #[test]
    fn test_high_water_mark_is_inclusive_for_day_granular_types() {
        // Every value casts to midnight, so a strict `>` against a high-water mark drawn
        // from day D skips every other row of day D, permanently (#12492).
        assert_eq!(high_water_mark_expr(&DataType::Date32), TS_INCLUSIVE);
        assert_eq!(high_water_mark_expr(&DataType::Date64), TS_INCLUSIVE);
    }

    #[test]
    fn test_high_water_mark_stays_strict_for_sub_day_types() {
        // Time32/Time64 share TimestampFormat::Timestamp with Date64 but carry sub-day
        // precision, so widening them would re-read rows that are already loaded.
        let time32 = DataType::Time32(TimeUnit::Second);
        let time64 = DataType::Time64(TimeUnit::Nanosecond);
        let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, None);

        assert_eq!(high_water_mark_expr(&time32), TS_STRICT);
        assert_eq!(high_water_mark_expr(&time64), TS_STRICT);
        assert_eq!(high_water_mark_expr(&timestamp), TS_STRICT);
    }

    #[test]
    fn test_high_water_mark_is_inclusive_for_iso_text() {
        // A row at the instant of the newest loaded row is read again, and the append's
        // exact-row dedupe drops the copies already loaded, so one written later at that
        // instant still loads.
        assert_eq!(
            high_water_mark_expr(&DataType::Utf8),
            format!("ts >= Utf8(\"2021-05-02\") AND ({ISO_INCLUSIVE})")
        );
        let values = [
            Some("2021-05-02T23:59:59.999999999Z"),
            Some("2021-05-03T00:00:00Z"),
            Some("2021-05-03T09:00:00+09:00"),
            Some("2021-05-03T00:00:00.000000001Z"),
        ];
        let format = data_type_to_timestamp_format(&DataType::Utf8, None).expect("resolves");
        let mark = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .convert_high_water_mark(TS_NANOS, PartitionMark::Unbounded);
        assert_eq!(
            surviving_iso_rows(&DataType::Utf8, &values, &mark),
            vec![
                Some("2021-05-03T00:00:00Z".to_string()),
                Some("2021-05-03T09:00:00+09:00".to_string()),
                Some("2021-05-03T00:00:00.000000001Z".to_string()),
            ],
            "every spelling of the mark's instant, and what follows it",
        );
    }

    #[test]
    fn test_high_water_mark_defaults_to_strict() {
        // Without day-granularity information the converter keeps the old behaviour.
        let format = data_type_to_timestamp_format(&DataType::Date32, None).expect("resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None);
        assert_eq!(
            converter
                .convert_high_water_mark(TS_NANOS, PartitionMark::Unbounded)
                .to_string(),
            TS_STRICT,
        );
    }

    /// Build a converter for a sub-day `ts` column partitioned by a day-granular `day`.
    fn sub_day_time_with_day_partition() -> TimestampFilterConvert {
        let time_type = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let time_format =
            data_type_to_timestamp_format(&time_type, None).expect("time format resolves");
        let partition_format = data_type_to_timestamp_format(&DataType::Date32, None)
            .expect("partition format resolves");

        TimestampFilterConvert::new(
            "ts".to_string(),
            time_format,
            Some("day".to_string()),
            Some(partition_format),
        )
        .with_day_granular_columns(false, true)
    }

    #[test]
    fn test_high_water_mark_bounds_the_partition_by_the_stored_partition_value() {
        // A sub-day time column partitioned by day, with the mark at midday
        // (2021-05-03T12:00Z). The partition bound is the stored row's own partition
        // value, midnight of that day: `CAST(day) >= <midday>` is false for the
        // partition the new rows are in. A NULL partition value passes, so the time
        // column alone decides for that row.
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::At(TS_NANOS))
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None) AND (CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None) OR day IS NULL)",
        );
    }

    #[test]
    fn test_high_water_mark_bounds_a_partition_that_sorts_before_the_mark() {
        // The first day of the month as the partition of a mark on the third: the
        // bound is the first, which a bound taken from the mark's own day excludes.
        const MONTH_START: i128 = 1_619_827_200_000_000_000; // 2021-05-01T00:00:00Z
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::At(MONTH_START))
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None) AND (CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1619827200000000000, None) OR day IS NULL)",
        );
    }

    #[test]
    fn test_high_water_mark_never_bounds_the_partition_after_the_mark() {
        // A stored partition value a day ahead of its row's time: the bound stays at
        // the start of the mark's own day, where it was without a stored value.
        const NEXT_DAY: i128 = TS_NANOS + 86_400_000_000_000;
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::At(NEXT_DAY))
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None) AND (CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None) OR day IS NULL)",
        );
    }

    #[test]
    fn test_high_water_mark_without_a_partition_value_compares_the_time_column_alone() {
        // No stored row gives a partition value, so nothing may be assumed about how
        // the partition column relates to the mark.
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::Unbounded)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None)",
        );
    }

    #[test]
    fn test_at_or_after_mark_compares_the_time_column_alone() {
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_at_or_after_mark(TS_MIDDAY_NANOS)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(1620043200000000000, None)",
        );
    }

    #[test]
    fn the_text_bound_at_or_after_a_mark_is_the_day_before_it_for_iso_text_alone() {
        let iso_text = |string_type: DataType| {
            TimestampFilterConvert::new(
                "ts".to_string(),
                TimestampFormat::Iso8601(string_type),
                None,
                None,
            )
            .iso8601_text_at_or_after_mark(TS_MIDDAY_NANOS)
            .map(|bound| bound.to_string())
        };
        assert_eq!(
            [
                iso_text(DataType::Utf8),
                iso_text(DataType::LargeUtf8),
                iso_text(DataType::Utf8View),
            ],
            [
                Some("ts >= Utf8(\"2021-05-02\")".to_string()),
                Some("ts >= LargeUtf8(\"2021-05-02\")".to_string()),
                Some("ts >= Utf8View(\"2021-05-02\")".to_string()),
            ],
        );
        assert_eq!(
            sub_day_time_with_day_partition().iso8601_text_at_or_after_mark(TS_MIDDAY_NANOS),
            None,
        );
    }

    #[test]
    fn test_at_or_before_mark_compares_the_time_column_alone() {
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_at_or_before_mark(TS_MIDDAY_NANOS)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) <= TimestampNanosecond(1620043200000000000, None)",
        );
    }

    #[test]
    fn test_unix_bound_before_1970_is_a_signed_literal_rounded_down() {
        let format =
            data_type_to_timestamp_format(&DataType::Int64, Some(1_000_000)).expect("resolves");
        let converter = TimestampFilterConvert::new("ms".to_string(), format, None, None);
        // -1.5 ms is inside millisecond -2, so every value above the bound is -1 or later.
        assert_eq!(
            converter.convert(-1_500_000, Operator::Gt).to_string(),
            "ms > Int64(-2)"
        );
        // One hour before 1970.
        assert_eq!(
            converter
                .convert(-3_600_000_000_000, Operator::Lt)
                .to_string(),
            "ms < Int64(-3600000)"
        );
        assert_eq!(
            converter.convert(0, Operator::Gt).to_string(),
            "ms > Int64(0)"
        );
    }

    #[test]
    fn test_unix_bound_between_two_units_selects_the_rows_the_bound_selects() {
        // 10.25 s on a whole-second column: the rows at or after it start at 11, and
        // the rows before it end at 10.
        let between = 10_250_000_000;
        for (op, expected) in [
            (Operator::Gt, "secs > Int64(10)"),
            (Operator::GtEq, "secs >= Int64(11)"),
            (Operator::Lt, "secs < Int64(11)"),
            (Operator::LtEq, "secs <= Int64(10)"),
        ] {
            assert_eq!(
                unix_seconds_comparison(&DataType::Int64, between, op),
                expected
            );
        }
        // The same before 1970: -1.5 s is between -2 and -1.
        let between = -1_500_000_000;
        for (op, expected) in [
            (Operator::Gt, "secs > Int64(-2)"),
            (Operator::GtEq, "secs >= Int64(-1)"),
            (Operator::Lt, "secs < Int64(-1)"),
            (Operator::LtEq, "secs <= Int64(-2)"),
        ] {
            assert_eq!(
                unix_seconds_comparison(&DataType::Int64, between, op),
                expected
            );
        }
        // A whole bound is itself, and a bound between the last value of the type
        // and the next unit still has one answer for every row.
        assert_eq!(
            unix_seconds_comparison(&DataType::Int64, 10_000_000_000, Operator::GtEq),
            "secs >= Int64(10)"
        );
        assert_eq!(
            unix_seconds_comparison(&DataType::Int8, 127_250_000_000, Operator::GtEq),
            "secs > Int8(127)"
        );
        assert_eq!(
            unix_seconds_comparison(&DataType::Int8, 127_250_000_000, Operator::Lt),
            "secs <= Int8(127)"
        );
        // A float column can hold 10.5, so it is compared with the unit below.
        assert_eq!(
            unix_seconds_comparison(&DataType::Float64, between, Operator::GtEq),
            "secs >= Float64(-2)"
        );
    }

    #[test]
    fn test_unix_literal_of_a_float_column_never_rounds_up() {
        // A 32-bit float holds every 128th second near 1.7e9: 1699999999 is nearer
        // 1700000000 than 1699999872, and `secs > 1700000000` would skip a row at
        // 1700000000 that the bound selects.
        let format = data_type_to_timestamp_format(&DataType::Float32, Some(1_000_000_000))
            .expect("resolves");
        let converter = TimestampFilterConvert::new("secs".to_string(), format, None, None);
        let above = |seconds: f32| {
            binary_expr(
                ident("secs"),
                Operator::Gt,
                Expr::Literal(ScalarValue::Float32(Some(seconds)), None),
            )
        };
        assert_eq!(
            converter.convert(1_699_999_999_000_000_000, Operator::Gt),
            above(1_699_999_872.0)
        );
        assert_eq!(
            converter.convert(1_700_000_000_000_000_000, Operator::Gt),
            above(1_700_000_000.0)
        );
    }

    /// The comparison of a whole-number epoch column with a bound at a unit
    /// and between two units, for each operator, each side of 1970, in
    /// seconds and in milliseconds. A whole number is after a bound when it
    /// is after the unit at or below the bound, and at or before it when it
    /// is at or before that unit; it is at or after a bound when it is at or
    /// after the unit at or above the bound, and before it when it is before
    /// that unit.
    #[test]
    fn test_unix_bound_at_and_between_units_for_each_operator() {
        const SECOND: i128 = 1_000_000_000;
        const MILLISECOND: i128 = 1_000_000;
        // (the bound in nanoseconds, the unit at or below it, the unit at or
        // above it)
        let seconds = [
            (10 * SECOND, 10, 10),
            (10 * SECOND + 1, 10, 11),
            (10 * SECOND + SECOND / 4, 10, 11),
            (10 * SECOND - 1, 9, 10),
            (0, 0, 0),
            (-2 * SECOND, -2, -2),
            (-2 * SECOND + SECOND / 2, -2, -1),
            (-1, -1, 0),
        ];
        let milliseconds = [
            (1500 * MILLISECOND, 1500, 1500),
            (1500 * MILLISECOND + 1, 1500, 1501),
            (1500 * MILLISECOND + MILLISECOND / 4, 1500, 1501),
            (1500 * MILLISECOND - 1, 1499, 1500),
            (-2 * MILLISECOND, -2, -2),
            (-2 * MILLISECOND + MILLISECOND / 2, -2, -1),
            (-1, -1, 0),
        ];
        let mut wrong = Vec::new();
        for (column, scale, bounds) in [
            ("secs", SECOND, &seconds[..]),
            ("ms", MILLISECOND, &milliseconds[..]),
        ] {
            let format =
                data_type_to_timestamp_format(&DataType::Int64, Some(scale.unsigned_abs()))
                    .expect("resolves");
            let converter = TimestampFilterConvert::new(column.to_string(), format, None, None);
            for &(nanos, below, above) in bounds {
                for (op, unit) in [
                    (Operator::Gt, below),
                    (Operator::GtEq, above),
                    (Operator::Lt, above),
                    (Operator::LtEq, below),
                ] {
                    let expected = format!("{column} {op} Int64({unit})");
                    let written = converter.convert(nanos, op).to_string();
                    if written != expected {
                        wrong.push(format!("{nanos} ns: {written}, not {expected}"));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{} of 60 cells: {wrong:#?}", wrong.len());
    }

    /// The comparison `convert` builds for a seconds column of `data_type`.
    fn unix_seconds_comparison(data_type: &DataType, nanos: i128, op: Operator) -> String {
        let format =
            data_type_to_timestamp_format(data_type, Some(1_000_000_000)).expect("resolves");
        TimestampFilterConvert::new("secs".to_string(), format, None, None)
            .convert(nanos, op)
            .to_string()
    }

    #[test]
    fn test_unix_literal_takes_the_type_of_its_column() {
        // 2021-05-03T00:00:00Z. An engine that does not coerce refuses a comparison
        // between a column and a literal of another type.
        for (data_type, expected) in [
            (DataType::Int32, "secs < Int32(1620000000)"),
            (DataType::Int64, "secs < Int64(1620000000)"),
            (DataType::UInt32, "secs < UInt32(1620000000)"),
            (DataType::UInt64, "secs < UInt64(1620000000)"),
            (DataType::Float32, "secs < Float32(1620000000)"),
            (DataType::Float64, "secs < Float64(1620000000)"),
        ] {
            assert_eq!(
                unix_seconds_comparison(&data_type, TS_NANOS, Operator::Lt),
                expected
            );
        }
    }

    #[test]
    fn test_unix_bound_outside_the_column_type_keeps_its_answer() {
        // One second before 1970 on an unsigned column: every row is after it, and
        // none is before it.
        let before_1970 = -1_000_000_000;
        for (op, expected) in [
            (Operator::Gt, "secs >= UInt64(0)"),
            (Operator::GtEq, "secs >= UInt64(0)"),
            (Operator::Lt, "secs < UInt64(0)"),
            (Operator::LtEq, "secs < UInt64(0)"),
        ] {
            assert_eq!(
                unix_seconds_comparison(&DataType::UInt64, before_1970, op),
                expected
            );
        }
        // 2100-01-01T00:00:00Z on a 32-bit seconds column, which ends in 2038: no
        // row is after it, and every row is before it.
        let year_2100 = 4_102_444_800_000_000_000;
        for (op, expected) in [
            (Operator::Gt, "secs > Int32(2147483647)"),
            (Operator::GtEq, "secs > Int32(2147483647)"),
            (Operator::Lt, "secs <= Int32(2147483647)"),
            (Operator::LtEq, "secs <= Int32(2147483647)"),
        ] {
            assert_eq!(
                unix_seconds_comparison(&DataType::Int32, year_2100, op),
                expected
            );
        }
        // The same holds at the ends of the widest signed type.
        assert_eq!(
            unix_seconds_comparison(&DataType::Int64, i128::MIN, Operator::Gt),
            "secs >= Int64(-9223372036854775808)"
        );
        assert_eq!(
            unix_seconds_comparison(&DataType::Int64, i128::MAX, Operator::Lt),
            "secs <= Int64(9223372036854775807)"
        );
    }

    #[test]
    fn test_timestamp_bound_outside_the_nanosecond_range_saturates() {
        // A year-3000 mark read from a `Timestamp(s)` column is past the last
        // nanosecond timestamp (2262); wrapping it would give a bound in the past.
        let format =
            data_type_to_timestamp_format(&DataType::Timestamp(TimeUnit::Second, None), None)
                .expect("resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None);
        assert_eq!(
            converter
                .convert(32_503_680_000_000_000_000_000, Operator::Gt)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(9223372036854775807, None)"
        );
    }

    #[test]
    fn test_high_water_mark_floors_a_pre_1970_mark_in_signed_space() {
        // 1969-12-31T23:00:00Z, one hour before the epoch. Rounding toward zero would
        // floor it to the epoch itself, a day the mark is not in.
        let mark = -3_600_000_000_000_i128;

        let format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(true, false);

        // Midnight on 1969-12-31 — not some instant on the 30th.
        assert_eq!(
            converter
                .convert_high_water_mark(mark, PartitionMark::Unbounded)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(-86400000000000, None)",
        );
    }

    #[test]
    fn test_high_water_mark_floors_an_extreme_negative_mark_without_underflowing() {
        // The floor of a mark this low is before the first nanosecond timestamp. The
        // literal saturates to that timestamp, and an inclusive bound at the bottom of
        // the range admits every row.
        let mark = i128::from(i64::MIN);

        let format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(true, false);

        assert_eq!(
            converter
                .convert_high_water_mark(mark, PartitionMark::Unbounded)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(-9223372036854775808, None)",
        );
    }

    #[test]
    fn test_high_water_mark_floors_a_day_granular_time_column_too() {
        // A day-granular time column's own mark is already midnight, so flooring is
        // normally a no-op — except with `append_overlap`, which subtracts a duration and
        // can leave the mark mid-day. Flooring keeps the comparison on a day boundary
        // there rather than excluding the day the mark now falls inside.
        let format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(true, false);

        assert_eq!(
            converter
                .convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::Unbounded)
                .to_string(),
            TS_INCLUSIVE,
        );
    }

    #[test]
    fn test_convert_still_applies_one_operator_to_every_column() {
        // `convert` also builds the wall-clock refresh_data_window filter, which must
        // keep taking its operator verbatim.
        let time_format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("time format resolves");
        let partition_format = data_type_to_timestamp_format(&DataType::Date32, None)
            .expect("partition format resolves");
        let converter = TimestampFilterConvert::new(
            "ts".to_string(),
            time_format,
            Some("day".to_string()),
            Some(partition_format),
        )
        .with_day_granular_columns(true, true);

        assert_eq!(
            converter.convert(TS_NANOS, Operator::Gt).to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None) AND CAST(day AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)",
        );
    }

    /// Keeps the rows of a one-column string batch that `filter` selects.
    fn surviving_iso_rows(
        data_type: &DataType,
        values: &[Option<&str>],
        filter: &Expr,
    ) -> Vec<Option<String>> {
        use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch};
        use datafusion::arrow::compute::{cast, filter_record_batch};
        use datafusion::common::DFSchema;
        use datafusion::logical_expr::execution_props::ExecutionProps;
        use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
        use datafusion::physical_expr::create_physical_expr;

        let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type.clone(), true)]));
        let utf8: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(values.to_vec()));
        let column = cast(&utf8, data_type).expect("string array casts to the column type");
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("batch should build");
        let df_schema = DFSchema::try_from(Arc::clone(&schema)).expect("schema converts");
        let physical = create_physical_expr(
            filter,
            &df_schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )
        .expect("filter should plan without a type error");
        let mask = physical
            .evaluate(&batch)
            .and_then(|v| v.into_array(batch.num_rows()))
            .expect("filter should evaluate");
        let mask = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("filter yields booleans");
        let kept = filter_record_batch(&batch, mask).expect("filter applies");
        let kept = cast(kept.column(0), &DataType::Utf8).expect("back to utf8");
        let kept = kept
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("utf8");
        (0..kept.len())
            .map(|i| (!kept.is_null(i)).then(|| kept.value(i).to_string()))
            .collect()
    }

    /// The cutoff the ISO tests compare against: 2021-05-03T00:00:00Z.
    fn iso_converter(data_type: &DataType) -> TimestampFilterConvert {
        let format = data_type_to_timestamp_format(data_type, None).expect("resolves");
        TimestampFilterConvert::new("ts".to_string(), format, None, None)
    }

    #[test]
    fn iso_strings_compare_as_instants_not_text() {
        // Every value below is *after* the cutoff (2021-05-03T00:00:00Z) except the
        // first two. As text, the space-separated value sorts before the `T` cutoff and
        // the `-07:00` value (= 2021-05-03T06:00Z) sorts before it too; the `+09:00`
        // value (= 2021-05-02T23:00Z, expired) sorts after it.
        let values = [
            Some("2021-05-02T23:59:59"),
            Some("2021-05-03T08:00:00+09:00"),
            Some("2021-05-03 00:00:01"),
            Some("2021-05-02T23:00:00-07:00"),
            Some("2021-05-03T00:00:01Z"),
            Some("2021-05-03T00:00:00.5"),
        ];
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let keep = iso_converter(&data_type).convert(TS_NANOS, Operator::Gt);
            assert_eq!(
                surviving_iso_rows(&data_type, &values, &keep),
                vec![
                    Some("2021-05-03 00:00:01".to_string()),
                    Some("2021-05-02T23:00:00-07:00".to_string()),
                    Some("2021-05-03T00:00:01Z".to_string()),
                    Some("2021-05-03T00:00:00.5".to_string()),
                ],
                "{data_type}: rows after the cutoff, whatever their spelling",
            );
        }
    }

    /// The text bound in front of the instant comparison never drops a row the
    /// comparison selects, whatever the offset: a value's local date is within a
    /// day of its UTC date. The bound's literal takes the column's string type.
    #[test]
    fn iso_text_bound_is_a_superset_of_the_instant_comparison() {
        let values = [
            Some("2021-05-01T23:00:00-23:59"),           // 2021-05-02T22:59Z
            Some("2021-05-02T23:59:59.999999999-23:00"), // 2021-05-03T22:59Z
            Some("2021-05-04T00:30:00+23:00"),           // 2021-05-03T01:30Z
            Some("2021-05-04T23:59:59+23:59"),           // 2021-05-04T00:00:59Z
            Some("2021-05-03T00:00:00.000000001Z"),
            Some("2021-05-03"),
        ];
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
                let bounded = iso_converter(&data_type).convert(TS_NANOS, op);
                let exact = instant_comparison("ts", TS_NANOS, op);
                assert_eq!(
                    surviving_iso_rows(&data_type, &values, &bounded),
                    surviving_iso_rows(&data_type, &values, &exact),
                    "{data_type} {op}: {bounded}"
                );
            }
        }
    }

    /// A year the nanosecond range cannot hold still compares, and a value within
    /// the cutoff's microsecond is still compared to the nanosecond.
    #[test]
    fn iso_comparison_spans_every_spellable_year_at_nanosecond_precision() {
        let in_range = [
            Some("2021-05-02T23:59:59.999999999Z"),
            Some("2021-05-03T00:00:00Z"),
            Some("2021-05-03T00:00:00.000000001Z"),
            Some("2021-05-03T00:00:00.000000999Z"),
            Some("2021-05-03T00:00:00.000001Z"),
            Some("2021-05-03T09:00:00.000000001+09:00"),
        ];
        let mut values = in_range.to_vec();
        values.extend([Some("9999-12-31T23:59:59Z"), Some("0001-01-01T00:00:00Z")]);
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
                let filter = iso_converter(&data_type).convert(TS_NANOS, op);
                let mut expected = surviving_iso_rows(
                    &data_type,
                    &in_range,
                    &instant_comparison("ts", TS_NANOS, op),
                );
                expected.push(Some(
                    if matches!(op, Operator::Gt | Operator::GtEq) {
                        "9999-12-31T23:59:59Z"
                    } else {
                        "0001-01-01T00:00:00Z"
                    }
                    .to_string(),
                ));
                assert_eq!(
                    surviving_iso_rows(&data_type, &values, &filter),
                    expected,
                    "{data_type} {op}: {filter}"
                );
            }
        }
    }

    #[test]
    fn iso_delete_predicate_selects_exactly_the_expired_rows() {
        // The retention DELETE (`<`) is the complement of the keep side for non-NULL
        // values, and never matches a NULL timestamp.
        let values = [
            Some("2021-05-02 23:59:59"),
            Some("2021-05-03T08:00:00+09:00"),
            Some("2021-05-03T00:00:00Z"),
            Some("2021-05-03T01:00:00+00:00"),
            None,
        ];
        let delete = iso_converter(&DataType::LargeUtf8).convert(TS_NANOS, Operator::Lt);
        assert_eq!(
            surviving_iso_rows(&DataType::LargeUtf8, &values, &delete),
            vec![
                Some("2021-05-02 23:59:59".to_string()),
                Some("2021-05-03T08:00:00+09:00".to_string()),
            ],
        );
    }

    /// `refresh_data_window: 24h` before 2021-05-03T12:00Z is 2021-05-02T12:00Z
    /// (1619956800 s). The partition that holds the window's oldest rows starts
    /// before the window does, by a length nothing here knows, so the start
    /// itself never bounds the partition column.
    #[test]
    fn window_start_without_a_stored_partition_value_compares_the_time_column_alone() {
        let window_start = TS_MIDDAY_NANOS - 86_400_000_000_000;
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_window_start(window_start, PartitionMark::Unbounded)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1619956800000000000, None)",
        );
    }

    /// The text half of an ISO 8601 partition bound stays a conjunct of its own,
    /// with no cast in it, so a source can still evaluate it.
    #[test]
    fn an_iso_text_partition_bound_keeps_a_conjunct_a_source_can_run() {
        let time_format =
            data_type_to_timestamp_format(&DataType::Timestamp(TimeUnit::Nanosecond, None), None)
                .expect("time format resolves");
        let partition_format =
            data_type_to_timestamp_format(&DataType::Utf8, None).expect("text format resolves");
        let converter = TimestampFilterConvert::new(
            "ts".to_string(),
            time_format,
            Some("day_text".to_string()),
            Some(partition_format),
        );
        // The mark is 2021-05-03T12:00Z; the newest stored row at or before it is in
        // the partition '2021-05-03'.
        let conjuncts: Vec<String> = split_conjunction_owned(
            converter.convert_high_water_mark(TS_MIDDAY_NANOS, PartitionMark::At(TS_NANOS)),
        )
        .iter()
        .map(ToString::to_string)
        .collect();
        let [time, text_bound, instant_bound] = conjuncts.as_slice() else {
            panic!("expected the time bound and two partition bounds, got {conjuncts:?}");
        };
        assert_eq!(
            time,
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None)"
        );
        // A day of slack for a value written with an offset: the text bound is a
        // superset of the rows the instant bound selects.
        assert_eq!(
            text_bound,
            "day_text >= Utf8(\"2021-05-02\") OR day_text IS NULL"
        );
        assert!(
            instant_bound.starts_with("CAST(regexp_replace(")
                && instant_bound.ends_with(
                    " AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None) OR day_text IS NULL"
                ),
            "{instant_bound}"
        );
    }

    #[test]
    fn window_start_bounds_the_partition_by_the_stored_value_and_admits_a_null_one() {
        let window_start = TS_MIDDAY_NANOS - 86_400_000_000_000;
        // The newest stored row at or before the start is in the partition of
        // 2021-05-01 (1619827200 s): the first day of its month, say.
        let stored = 1_619_827_200_000_000_000;
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_window_start(window_start, PartitionMark::At(stored))
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1619956800000000000, None) AND (CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1619827200000000000, None) OR day IS NULL)",
        );
        // A stored value ahead of the start's own day (a date east of UTC) is capped
        // at that day, 2021-05-02 (1619913600 s).
        let ahead = 1_620_000_000_000_000_000;
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_window_start(window_start, PartitionMark::At(ahead))
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1619956800000000000, None) AND (CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1619913600000000000, None) OR day IS NULL)",
        );
    }

    #[test]
    fn test_int_column_without_scale_returns_none() {
        let result = data_type_to_timestamp_format(&DataType::Int64, None);
        assert!(result.is_none(), "Int64 without scale should return None");
    }

    #[test]
    fn test_unsupported_type_returns_none() {
        let result = data_type_to_timestamp_format(&DataType::Boolean, None);
        assert!(result.is_none(), "Boolean should return None");
    }

    #[test]
    fn test_nanos_to_iso8601_string() {
        assert_eq!(
            nanos_to_iso8601_string(1_620_000_000_000_000_000),
            "2021-05-03T00:00:00.000000000"
        );
        assert_eq!(
            nanos_to_iso8601_string(1_706_215_421_123_456_789),
            "2024-01-25T20:43:41.123456789"
        );
    }

    #[test]
    fn test_nanos_to_iso8601_string_out_of_range_does_not_truncate() {
        assert_eq!(
            nanos_to_iso8601_string(u128::MAX),
            chrono::DateTime::<chrono::Utc>::MAX_UTC
                .format("%Y-%m-%dT%H:%M:%S%.9f")
                .to_string()
        );
    }

    #[test]
    fn test_parse_iso8601_to_nanos() {
        // RFC 3339 with timezone
        assert_eq!(
            parse_iso8601_to_nanos("2021-05-03T00:00:00+00:00"),
            Some(1_620_000_000_000_000_000)
        );
        // Naive format without timezone
        assert_eq!(
            parse_iso8601_to_nanos("2021-05-03T00:00:00.000000000"),
            Some(1_620_000_000_000_000_000)
        );
        // With subsecond precision
        assert_eq!(
            parse_iso8601_to_nanos("2024-01-25T20:43:41.123456789"),
            Some(1_706_215_421_123_456_789)
        );
        // Invalid string
        assert_eq!(parse_iso8601_to_nanos("not-a-date"), None);
    }

    #[test]
    fn test_nanos_roundtrip() {
        let original: u128 = 1_706_215_421_123_456_789;
        let iso = nanos_to_iso8601_string(original);
        let parsed = parse_iso8601_to_nanos(&iso).expect("roundtrip should succeed");
        assert_eq!(
            i128::try_from(original).expect("the instant fits a signed value"),
            parsed
        );
    }

    /// Basic (compact) ISO 8601 spellings name the same instant as their extended
    /// spelling, and the filters select them by that instant.
    #[test]
    fn basic_iso8601_spellings_parse_to_the_same_instant_as_extended() {
        for (basic, extended) in [
            ("20210503", "2021-05-03"),
            ("20210503T060000", "2021-05-03T06:00:00"),
            ("20210503T0600", "2021-05-03T06:00:00"),
            ("20210503T06", "2021-05-03T06:00:00"),
            ("20210503T060000.5", "2021-05-03T06:00:00.5"),
            ("20210503T010000-0500", "2021-05-03T01:00:00-05:00"),
            ("20210503T010000.5-0500", "2021-05-03T01:00:00.5-05:00"),
            ("20210503T010000.125+0530", "2021-05-03T01:00:00.125+05:30"),
            ("20210503T060000Z", "2021-05-03T06:00:00Z"),
            ("2021-05-03", "2021-05-03"),
            ("2021-05-03T06:00:00+00:00", "2021-05-03T06:00:00+00:00"),
        ] {
            assert_eq!(
                parse_iso8601_to_nanos(basic),
                parse_iso8601_to_nanos(extended),
                "{basic} should parse as {extended}"
            );
            assert!(parse_iso8601_to_nanos(basic).is_some(), "{basic} parses");
        }
        assert_eq!(parse_iso8601_to_nanos("not-a-date"), None);
        assert_eq!(parse_iso8601_to_nanos("2021W18"), None);
    }

    #[test]
    fn basic_iso8601_dates_compare_as_instants_in_retention_filters() {
        // Cutoff 2021-05-03T00:00:00Z. Compact dates around it, including the
        // cutoff's own year, where text order puts `YYYYMMDD` after `YYYY-MM-DD`.
        let values = [
            Some("20201231"),
            Some("20210501"),
            Some("20210502"),
            Some("20210503"),
            Some("20210504"),
            Some("20211231"),
            Some("20210502T230000-0500"),
            Some("2021-05-02"),
            Some("2021-05-03"),
            None,
        ];
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
                let filter = iso_converter(&data_type).convert(TS_NANOS, op);
                let exact = iso8601_instant_comparison_reference(&values, op);
                assert_eq!(
                    surviving_iso_rows(&data_type, &values, &filter),
                    exact,
                    "{op} on {data_type} should select by instant"
                );
            }
        }
    }

    /// Rows of `values` whose instant satisfies `op` against the cutoff, computed
    /// from the parsed instants rather than from the filter under test.
    fn iso8601_instant_comparison_reference(
        values: &[Option<&str>],
        op: Operator,
    ) -> Vec<Option<String>> {
        values
            .iter()
            .filter(|value| {
                value.is_some_and(|v| {
                    let nanos = parse_iso8601_to_nanos(v).expect("test value parses");
                    match op {
                        Operator::Gt => nanos > TS_NANOS,
                        Operator::GtEq => nanos >= TS_NANOS,
                        Operator::Lt => nanos < TS_NANOS,
                        Operator::LtEq => nanos <= TS_NANOS,
                        _ => unreachable!(),
                    }
                })
            })
            .map(|value| value.map(str::to_string))
            .collect()
    }

    /// 2020-01-01T00:00:00Z, the midnight of day 18262 from 1970.
    const MIDNIGHT_2020: i128 = 1_577_836_800_000_000_000;

    fn date_literal(time_column: &str, op: Operator, date: ScalarValue) -> Expr {
        binary_expr(ident(time_column), op, Expr::Literal(date, None))
    }

    /// [`date_comparison`] writes the bound in the column's own unit. A bound
    /// that is a midnight is its own day for each operator; one with a time of
    /// day is the next day for `>=` and `<` and its own day for `>` and `<=`,
    /// and the same holds for a millisecond and a bound between two of them.
    /// A bound before 1970 is a negative count, rounded the same way.
    #[test]
    fn date_comparison_writes_the_bound_as_a_date() {
        const NINE: i128 = MIDNIGHT_2020 + 9 * 3_600_000_000_000;
        const NOON_1969_12_31: i128 = -43_200_000_000_000;
        for (nanos, op, days, milliseconds) in [
            (MIDNIGHT_2020, Operator::GtEq, 18_262, 1_577_836_800_000_i64),
            (MIDNIGHT_2020, Operator::Lt, 18_262, 1_577_836_800_000),
            (MIDNIGHT_2020, Operator::Gt, 18_262, 1_577_836_800_000),
            (MIDNIGHT_2020, Operator::LtEq, 18_262, 1_577_836_800_000),
            (NINE, Operator::GtEq, 18_263, 1_577_869_200_000),
            (NINE, Operator::Lt, 18_263, 1_577_869_200_000),
            (NINE, Operator::Gt, 18_262, 1_577_869_200_000),
            (NINE, Operator::LtEq, 18_262, 1_577_869_200_000),
            (NINE + 1, Operator::GtEq, 18_263, 1_577_869_200_001),
            (NINE + 1, Operator::Lt, 18_263, 1_577_869_200_001),
            (NINE + 1, Operator::Gt, 18_262, 1_577_869_200_000),
            (NINE + 1, Operator::LtEq, 18_262, 1_577_869_200_000),
            (NOON_1969_12_31, Operator::GtEq, 0, -43_200_000),
            (NOON_1969_12_31, Operator::Gt, -1, -43_200_000),
            (-1, Operator::GtEq, 0, 0),
            (-1, Operator::Lt, 0, 0),
            (-1, Operator::Gt, -1, -1),
            (-1, Operator::LtEq, -1, -1),
        ] {
            assert_eq!(
                date_comparison("t", &DataType::Date32, nanos, op),
                Some(date_literal("t", op, ScalarValue::Date32(Some(days)))),
                "Date32 {op} {nanos}"
            );
            assert_eq!(
                date_comparison("t", &DataType::Date64, nanos, op),
                Some(date_literal(
                    "t",
                    op,
                    ScalarValue::Date64(Some(milliseconds))
                )),
                "Date64 {op} {nanos}"
            );
        }
    }

    /// A bound no date of the type reaches has one answer for every row, and
    /// [`date_comparison`] writes it with the first or last date of the type.
    /// It has no form for another type of column or another operator.
    #[test]
    fn date_comparison_of_a_bound_no_date_reaches_and_of_other_columns() {
        for (nanos, op, written, date) in [
            (i128::MIN, Operator::GtEq, Operator::GtEq, i32::MIN),
            (i128::MIN, Operator::Gt, Operator::GtEq, i32::MIN),
            (i128::MIN, Operator::Lt, Operator::Lt, i32::MIN),
            (i128::MIN, Operator::LtEq, Operator::Lt, i32::MIN),
            (i128::MAX, Operator::GtEq, Operator::Gt, i32::MAX),
            (i128::MAX, Operator::Gt, Operator::Gt, i32::MAX),
            (i128::MAX, Operator::Lt, Operator::LtEq, i32::MAX),
            (i128::MAX, Operator::LtEq, Operator::LtEq, i32::MAX),
        ] {
            assert_eq!(
                date_comparison("t", &DataType::Date32, nanos, op),
                Some(date_literal("t", written, ScalarValue::Date32(Some(date)))),
                "{op} {nanos}"
            );
        }
        for other in [
            DataType::Int64,
            DataType::Utf8,
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ] {
            assert_eq!(
                date_comparison("t", &other, MIDNIGHT_2020, Operator::GtEq),
                None,
                "{other}"
            );
        }
        for op in [Operator::Eq, Operator::NotEq] {
            assert_eq!(
                date_comparison("t", &DataType::Date32, MIDNIGHT_2020, op),
                None,
                "{op}"
            );
        }
    }

    /// What `filter` answers for each of `values`, in the unit of the date
    /// column `data_type`: `None` where it has no answer. `Err` when it fails.
    fn date_answers(
        data_type: &DataType,
        values: &[Option<i64>],
        filter: &Expr,
    ) -> Result<Vec<Option<bool>>, String> {
        use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
        use datafusion::arrow::compute::cast;
        use datafusion::common::DFSchema;
        use datafusion::logical_expr::execution_props::ExecutionProps;
        use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
        use datafusion::physical_expr::create_physical_expr;

        let schema = Arc::new(Schema::new(vec![Field::new("t", data_type.clone(), true)]));
        let counts: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let column = cast(&counts, data_type).expect("a count is a date");
        assert_eq!(
            column.null_count(),
            values.iter().filter(|value| value.is_none()).count(),
            "each count is a date of the type"
        );
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("batch");
        let df_schema = DFSchema::try_from(Arc::clone(&schema)).expect("schema converts");
        let physical = create_physical_expr(
            filter,
            &df_schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )
        .map_err(|error| error.to_string())?;
        let answers = physical
            .evaluate(&batch)
            .and_then(|value| value.into_array(batch.num_rows()))
            .map_err(|error| error.to_string())?;
        let answers = answers
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("a filter answers with booleans");
        Ok(answers.iter().collect())
    }

    /// A seeded sequence of numbers for the sweep of [`date_comparison`].
    struct DateSweep(u64);

    impl DateSweep {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            mixed ^ (mixed >> 31)
        }
    }

    /// [`date_comparison`] answers for each date as the calendar does, and so
    /// as `CAST(col AS Timestamp(ns)) op bound` does for each date that cast
    /// can read: row for row, for both types of date and the four operators,
    /// over bounds that are a midnight, a whole millisecond or neither, before
    /// and after 1970, and before 1677 and after 2262, where the bound of the
    /// cast form is held at the first or last timestamp.
    ///
    /// The calendar's answer is whole-number arithmetic: the date in
    /// nanoseconds compared with the bound. The dates are those each side of
    /// the bound, the first and last a timestamp holds and their neighbours,
    /// dates centuries outside, the ends of the type, and no date.
    #[test]
    fn date_comparison_answers_as_the_cast_does_wherever_the_cast_answers() {
        const SEED: u64 = 0x0001_5542_da7e;
        const DAY: i128 = 86_400_000_000_000;
        const MILLISECOND: i128 = 1_000_000;
        let first_timestamp = i128::from(i64::MIN);
        let last_timestamp = i128::from(i64::MAX);

        let mut sweep = DateSweep(SEED);
        let mut bounds = vec![
            MIDNIGHT_2020,
            MIDNIGHT_2020 + 9 * 3_600_000_000_000 + 1,
            0,
            -1,
            -43_200_000_000_000,
            first_timestamp,
            last_timestamp,
            first_timestamp - 1000 * DAY - 7,
            last_timestamp + 1000 * DAY + 7,
        ];
        for draw in 0..48 {
            // A bound from 1000 days before the first timestamp to 1000 days
            // after the last, then held to a midnight or a millisecond for a
            // third of the draws each.
            let span = last_timestamp - first_timestamp + 2000 * DAY;
            let wide = (i128::from(sweep.next()) << 8) | i128::from(sweep.next() >> 56);
            let bound = first_timestamp - 1000 * DAY + wide % span;
            bounds.push(match draw % 3 {
                0 => bound - bound.rem_euclid(DAY),
                1 => bound - bound.rem_euclid(MILLISECOND),
                _ => bound,
            });
        }

        let (mut inside, mut outside) = (0_usize, 0_usize);
        for (data_type, unit, lowest, highest) in [
            (
                DataType::Date32,
                DAY,
                i128::from(i32::MIN),
                i128::from(i32::MAX),
            ),
            (
                DataType::Date64,
                MILLISECOND,
                i128::from(i64::MIN),
                i128::from(i64::MAX),
            ),
        ] {
            let last_read = last_timestamp.div_euclid(unit);
            let first_read = -last_read;
            let in_a_day = DAY / unit;
            for &bound in &bounds {
                let at = bound.div_euclid(unit);
                let day = bound.div_euclid(DAY) * in_a_day;
                let mut counts: Vec<i128> = vec![0, lowest, highest];
                counts.extend((-2..=2).map(|step| at + step));
                counts.extend((-1..=1).map(|step| day + step * in_a_day));
                counts.extend([first_read - 1, first_read, last_read, last_read + 1]);
                counts.extend([-135_140 * in_a_day, 2_932_896 * in_a_day]);
                let values: Vec<Option<i64>> = counts
                    .into_iter()
                    .filter(|count| (lowest..=highest).contains(count))
                    .map(|count| Some(i64::try_from(count).expect("a date of the type")))
                    .chain(std::iter::once(None))
                    .collect();
                for op in [Operator::Lt, Operator::LtEq, Operator::Gt, Operator::GtEq] {
                    let case = format!("seed {SEED:#x}: {data_type} {op} {bound}");
                    let calendar: Vec<Option<bool>> = values
                        .iter()
                        .map(|value| {
                            value.map(|value| {
                                let nanos = i128::from(value) * unit;
                                match op {
                                    Operator::Lt => nanos < bound,
                                    Operator::LtEq => nanos <= bound,
                                    Operator::Gt => nanos > bound,
                                    _ => nanos >= bound,
                                }
                            })
                        })
                        .collect();
                    let dated = date_comparison("t", &data_type, bound, op)
                        .unwrap_or_else(|| panic!("{case}: a date has a comparison"));
                    assert_eq!(
                        date_answers(&data_type, &values, &dated),
                        Ok(calendar.clone()),
                        "{case}: {dated} over {values:?}"
                    );
                    let cast_form = instant_comparison("t", bound, op);
                    for (value, expected) in values.iter().zip(&calendar) {
                        let read = value.is_none_or(|value| {
                            (first_read..=last_read).contains(&i128::from(value))
                        });
                        if !read {
                            outside += 1;
                            continue;
                        }
                        inside += 1;
                        assert_eq!(
                            date_answers(&data_type, &[*value], &cast_form),
                            Ok(vec![*expected]),
                            "{case}: {cast_form} of {value:?}"
                        );
                    }
                }
            }
        }
        assert!(
            inside > 4_000 && outside > 2_000,
            "seed {SEED:#x}: {inside} dates a timestamp holds and {outside} it does not"
        );
    }
}
