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
    logical_expr::{Expr, Operator, binary_expr, cast, lit},
    prelude::{and, ident},
    scalar::ScalarValue,
};
use std::sync::Arc;

use crate::timezone;

/// Timestamp format for a column — determines how target filter expressions
/// are constructed.
#[derive(Debug, Clone)]
pub enum TimestampFormat {
    /// ISO 8601 string column (`Utf8`, `LargeUtf8`, `Utf8View`).
    Iso8601(DataType),
    /// Integer column representing a unix epoch value, divided by `scale`
    /// to convert from nanoseconds.
    ///
    /// `scale = 1_000_000_000` → seconds, `scale = 1_000_000` → milliseconds.
    UnixTimestamp { scale: u128 },
    /// `Date64`, `Time32`, `Time64`
    Timestamp,
    /// `Timestamp(unit, tz)` — with optional timezone.
    Timestamptz(Option<Arc<str>>),
    /// `Date32`.
    Date,
}

#[derive(Clone, Copy, Debug)]
enum Iso8601Comparison {
    /// A native text comparison, including for engines without regular expressions.
    Lexical,
    /// Expand compact dates before comparing them in `DataFusion`.
    Normalize,
}

/// Builds a filter expression for a single column and timestamp value.
///
/// Constructs `CAST(col AS Timestamp(ns, tz)) op literal` for timestamp columns,
/// or `col op literal_value` for unix integer columns.
#[expect(clippy::cast_possible_truncation)]
fn convert_timestamp_expr(
    timestamp_in_nanos: u128,
    time_column: &str,
    time_format: &TimestampFormat,
    op: Operator,
    iso8601: Iso8601Comparison,
) -> Expr {
    match time_format {
        TimestampFormat::UnixTimestamp { scale } => binary_expr(
            ident(time_column),
            op,
            lit((timestamp_in_nanos / scale) as u64),
        ),
        TimestampFormat::Iso8601(data_type) => {
            let iso_string = nanos_to_iso8601_string(timestamp_in_nanos);
            if matches!(iso8601, Iso8601Comparison::Lexical) {
                return binary_expr(
                    ident(time_column),
                    op,
                    iso8601_literal(iso_string, data_type),
                );
            }
            bounded_iso8601_comparison(time_column, &iso_string, op, data_type)
        }
        TimestampFormat::Date | TimestampFormat::Timestamp => binary_expr(
            cast(
                ident(time_column),
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            ),
            op,
            Expr::Literal(
                ScalarValue::TimestampNanosecond(Some(timestamp_in_nanos as i64), None),
                None,
            ),
        ),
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
                    ScalarValue::TimestampNanosecond(Some(timestamp_in_nanos as i64), tz),
                    None,
                ),
            )
        }
    }
}

// A comparison between different Arrow string types can fail on paths
// that plan a physical filter directly. Type each bound like the column
// so file statistics can be used without casting the column.
fn iso8601_literal(value: String, data_type: &DataType) -> Expr {
    lit(match data_type {
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(value)),
        DataType::Utf8View => ScalarValue::Utf8View(Some(value)),
        _ => ScalarValue::Utf8(Some(value)),
    })
}

/// On this branch ISO comparisons are lexical, after expanding compact
/// spellings. Only two ranges can need that expansion to decide the result:
/// the cutoff day (the clock can change) and a digit immediately after the
/// cutoff year (a compact date can move to either side of the cutoff).
fn bounded_iso8601_comparison(
    column: &str,
    cutoff: &str,
    op: Operator,
    data_type: &DataType,
) -> Expr {
    let bound = |s| iso8601_literal(s, data_type);
    let text = ident(column);
    let exact = binary_expr(
        iso8601_extended_spelling(cast(text.clone(), DataType::Utf8)),
        op,
        lit(cutoff),
    );
    // The formatter prefixes years outside 0000..9999 with a sign.
    let Some((day, _)) = cutoff.split_once('T') else {
        return exact;
    };
    let Some((year, _)) = day.split_once('-') else {
        return exact;
    };
    if year.len() != 4 || year.starts_with('0') {
        return exact;
    }
    // The next byte after the last digit bounds every suffix, even for
    // 9999-12-31. This is a string bound, never parsed as a calendar date.
    let Some((prefix, digit)) = day.split_at_checked(9) else {
        return exact;
    };
    let Some(last @ b'0'..=b'9') = digit.bytes().next() else {
        return exact;
    };
    let after_day = bound(format!("{prefix}{}", char::from(last + 1)));
    let compact_start = bound(format!("{year}0"));
    let compact_end = bound(format!("{year}:"));
    match op {
        Operator::Gt | Operator::GtEq => {
            let later = text.clone().gt_eq(compact_end).or(text
                .clone()
                .gt_eq(after_day)
                .and(text.clone().lt(compact_start)));
            text.gt_eq(bound(day.to_string())).and(later.or(exact))
        }
        // Keep the plain comparisons as separate conjuncts so the delete
        // scan can skip files and zones before evaluating the residual.
        Operator::Lt | Operator::LtEq => text
            .clone()
            .lt(compact_end)
            .and(
                text.clone()
                    .lt(after_day)
                    .or(text.clone().gt_eq(compact_start)),
            )
            .and(text.lt(bound(day.to_string())).or(exact)),
        _ => exact,
    }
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
        let rewritten = iso8601_extended_spelling(cast(ident(*column), DataType::Utf8)).to_string();
        out = out.replace(&rewritten, column);
    }
    out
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
            Some(TimestampFormat::UnixTimestamp { scale })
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
#[derive(Clone, Debug)]
pub struct TimestampFilterConvert {
    time_column: String,
    time_format: TimestampFormat,
    iso8601: Iso8601Comparison,

    /// An optional column that represents the same time as `time_column`
    /// but is used for partitioning.
    time_partition_column: Option<String>,
    time_partition_format: Option<TimestampFormat>,

    /// Whether `time_column`'s Arrow type is day-granular ([`is_day_granular`]).
    /// Only consulted by [`TimestampFilterConvert::convert_high_water_mark`].
    time_is_day_granular: bool,
    /// Whether `time_partition_column`'s Arrow type is day-granular.
    time_partition_is_day_granular: bool,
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
            iso8601: Iso8601Comparison::Normalize,
            time_partition_column,
            time_partition_format,
            time_is_day_granular: false,
            time_partition_is_day_granular: false,
        }
    }

    /// Use native text comparisons on engines that cannot evaluate the
    /// compact-date rewrite. This applies to both time and partition columns.
    #[must_use]
    pub fn with_iso8601_rewrite(mut self, enabled: bool) -> Self {
        self.iso8601 = if enabled {
            Iso8601Comparison::Normalize
        } else {
            Iso8601Comparison::Lexical
        };
        self
    }

    /// Compare text in the source's native ordering. The caller rechecks
    /// the cutoff on the returned rows after expanding compact dates.
    #[must_use]
    pub fn lexical_source_filter(&self) -> Option<Self> {
        (matches!(self.iso8601, Iso8601Comparison::Normalize)
            && (matches!(self.time_format, TimestampFormat::Iso8601(_))
                || matches!(
                    self.time_partition_format,
                    Some(TimestampFormat::Iso8601(_))
                )))
        .then(|| self.clone().with_iso8601_rewrite(false))
    }

    /// Record whether each column's Arrow type is day-granular, as reported by
    /// [`is_day_granular`].
    ///
    /// Both default to `false`, which keeps
    /// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark)
    /// on strict `>` for every column; set them whenever the source Arrow
    /// `DataType`s are available.
    ///
    /// When two converters are used against the two sides of one high-water
    /// comparison — a source filter and a dedupe filter — they must be given the
    /// *same* flags. Deriving them separately from each side's own schema lets the
    /// two disagree, which widens one side only: the already-loaded rows then fall
    /// outside the dedupe's comparison set and the re-fetched rows are appended
    /// again on every refresh.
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
    pub fn convert(&self, timestamp_in_nanos: u128, op: Operator) -> Expr {
        let bound = Bound {
            timestamp_in_nanos,
            op,
        };
        self.convert_with_bounds(bound, bound)
    }

    /// Build a filter expression selecting rows *after* an append high-water mark
    /// that was itself read out of one of these columns.
    ///
    /// A day-granular column (`Date32`/`Date64`) is compared inclusively against the
    /// **start of the mark's day**. Every one of its values casts to midnight, so
    /// once any row of day *D* is loaded the mark is *D*-midnight and a strict `>`
    /// excludes every other row of day *D* — they are skipped on each later refresh
    /// and lost for good once the source advances past *D*. Callers must pair this
    /// with an exact-row dedupe against the already-loaded rows, widened the same
    /// way, so the rows that come back are dropped instead of appended twice.
    ///
    /// Flooring to the day is what makes a day-granular *partition* column work when
    /// the time column itself is sub-day: the mark then carries a time of day, and
    /// `CAST(day AS Timestamp) >= <midday>` is false for the very partition the new
    /// rows live in. Flooring is a no-op when the mark came from a day-granular
    /// column, since it is already midnight.
    ///
    /// Sub-day columns (`Time32`, `Time64`, `Timestamp`) keep the strict `>` against
    /// the exact mark: they carry the precision that makes it correct.
    #[must_use]
    pub fn convert_high_water_mark(&self, timestamp_in_nanos: u128) -> Expr {
        self.convert_with_bounds(
            high_water_mark_bound(timestamp_in_nanos, self.time_is_day_granular),
            high_water_mark_bound(timestamp_in_nanos, self.time_partition_is_day_granular),
        )
    }

    /// Build a filter expression selecting rows *at or after* a mark that is a value
    /// incoming rows can hold, rather than one read out of these columns.
    ///
    /// The lowest `time_column` bound of a set of source files is such a mark: a row
    /// exactly at it is among the incoming rows, so the stored rows it must be compared
    /// with start at it, inclusive. The day-granular handling is the same as
    /// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark).
    #[must_use]
    pub fn convert_at_or_after_mark(&self, timestamp_in_nanos: u128) -> Expr {
        self.convert_with_bounds(
            at_or_after_mark_bound(timestamp_in_nanos, self.time_is_day_granular),
            at_or_after_mark_bound(timestamp_in_nanos, self.time_partition_is_day_granular),
        )
    }

    /// Build the filter expression, applying a separate comparison to the time column
    /// and to the partition column.
    fn convert_with_bounds(&self, time: Bound, time_partition: Bound) -> Expr {
        let time_expr = convert_timestamp_expr(
            time.timestamp_in_nanos,
            &self.time_column,
            &self.time_format,
            time.op,
            self.iso8601,
        );
        match (&self.time_partition_column, &self.time_partition_format) {
            (Some(time_partition_column), Some(time_partition_format)) => {
                let time_partition_expr = convert_timestamp_expr(
                    time_partition.timestamp_in_nanos,
                    time_partition_column,
                    time_partition_format,
                    time_partition.op,
                    self.iso8601,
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
    timestamp_in_nanos: u128,
    op: Operator,
}

/// Nanoseconds in a UTC day. Arrow dates carry no leap seconds, so this is exact.
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Round a mark down to midnight UTC of its own day.
///
/// Done in **signed** space. A mark taken from an Arrow timestamp arrives here as
/// `i64 as u128`, so a pre-1970 value is a wrapped two's-complement number — it is only
/// meaningful again after the `as i64` that builds the literal. Flooring the wrapped
/// value with an unsigned modulo would produce a bound unrelated to the mark's day
/// (`1969-12-31T23:00Z` floors to some instant late on the 30th), and the day's own
/// partition would then fail its predicate. `rem_euclid` is never negative, so
/// subtracting it always rounds toward negative infinity.
/// `saturating_sub` because the plain subtraction underflows near `i64::MIN`: `rem_euclid`
/// is non-negative, so subtracting it from a mark within one day of the floor of the range
/// would panic in debug and wrap in release. Saturating clamps the bound to `i64::MIN`,
/// which for an inclusive `>=` comparison simply admits everything — safe, and the mark
/// would have to sit before 1678 to get there at all.
#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn floor_to_day(timestamp_in_nanos: u128) -> u128 {
    let signed = timestamp_in_nanos as i64;
    signed.saturating_sub(signed.rem_euclid(NANOS_PER_DAY)) as u128
}

/// The comparison a high-water mark implies for one column.
///
/// Day-granular columns compare `>=` against midnight of the mark's day; everything
/// else compares `>` against the mark itself. See
/// [`convert_high_water_mark`](TimestampFilterConvert::convert_high_water_mark).
fn high_water_mark_bound(timestamp_in_nanos: u128, is_day_granular: bool) -> Bound {
    mark_bound(timestamp_in_nanos, is_day_granular, Operator::Gt)
}

/// The comparison an inclusive mark implies for one column: `>=` the mark, floored to
/// midnight for a day-granular column. See
/// [`convert_at_or_after_mark`](TimestampFilterConvert::convert_at_or_after_mark).
fn at_or_after_mark_bound(timestamp_in_nanos: u128, is_day_granular: bool) -> Bound {
    mark_bound(timestamp_in_nanos, is_day_granular, Operator::GtEq)
}

/// A day-granular column compares `>=` against midnight of the mark's day; any other
/// column compares with `exact_op` against the mark itself.
fn mark_bound(timestamp_in_nanos: u128, is_day_granular: bool, exact_op: Operator) -> Bound {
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

/// Parse an ISO 8601 string back to nanoseconds since Unix epoch.
///
/// Tries RFC 3339 first, then `%Y-%m-%dT%H:%M:%S%.f` (no timezone).
#[expect(clippy::cast_sign_loss)]
#[must_use]
pub fn parse_iso8601_to_nanos(s: &str) -> Option<u128> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_nanos_opt()? as u128);
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Some(dt.and_utc().timestamp_nanos_opt()? as u128);
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_nanos_opt()? as u128);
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
        timestamp: u128,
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
            "timestamp > UInt64(1620000000000)",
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
            "timestamp > UInt64(1620000000)",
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
            r#"timestamp >= Utf8("2021-05-03") AND (timestamp >= Utf8("2021:") OR timestamp >= Utf8("2021-05-04") AND timestamp < Utf8("20210") OR timestamp > Utf8("2021-05-03T00:00:00.000000000"))"#,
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
            "timestamp > UInt64(1620000000000) AND partition_ts > UInt64(1620000000000)",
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
            "timestamp > UInt64(1620000000000) AND CAST(partition_ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)",
        );
    }

    /// 2021-05-03T00:00:00Z, the instant the other tests in this module use.
    const TS_NANOS: u128 = 1_620_000_000_000_000_000;
    /// 2021-05-03T12:00:00Z — the same day, but with a time of day.
    const TS_MIDDAY_NANOS: u128 = 1_620_043_200_000_000_000;
    /// Expected high-water-mark filter for a day-granular column named `ts`.
    const TS_INCLUSIVE: &str =
        "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None)";
    /// Expected high-water-mark filter for a sub-day column named `ts`.
    const TS_STRICT: &str =
        "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)";

    /// Build the high-water-mark filter for a single column of `data_type`.
    fn high_water_mark_expr(data_type: &DataType) -> String {
        let format = data_type_to_timestamp_format(data_type, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(is_day_granular(data_type), false);
        without_iso8601_rewrite(
            &converter.convert_high_water_mark(TS_NANOS).to_string(),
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
        assert_eq!(
            high_water_mark_expr(&DataType::Utf8),
            r#"ts >= Utf8("2021-05-03") AND (ts >= Utf8("2021:") OR ts >= Utf8("2021-05-04") AND ts < Utf8("20210") OR ts > Utf8("2021-05-03T00:00:00.000000000"))"#,
        );
    }

    #[test]
    fn test_high_water_mark_defaults_to_strict() {
        // Without day-granularity information the converter keeps the old behaviour.
        let format = data_type_to_timestamp_format(&DataType::Date32, None).expect("resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None);
        assert_eq!(
            converter.convert_high_water_mark(TS_NANOS).to_string(),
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
    fn test_high_water_mark_widens_a_day_partition_independently() {
        // A sub-day time column partitioned by day: the partition predicate is ANDed on,
        // so leaving it strict would exclude the whole current-day partition and stall
        // the append just as surely as a day-granular time column would.
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_NANOS)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None) AND CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None)",
        );
    }

    #[test]
    fn test_high_water_mark_floors_a_day_partition_to_midnight() {
        // The regression `>=` alone does not fix: with a sub-day time column the mark
        // carries a time of day, and every `day` value casts to midnight — so
        // `CAST(day) >= <midday>` is false for the partition the new rows are in and the
        // whole current day stays excluded. The partition literal has to be floored to
        // the start of the mark's day. Not `>=` at midday: 2021-05-03T12:00Z.
        assert_eq!(
            sub_day_time_with_day_partition()
                .convert_high_water_mark(TS_MIDDAY_NANOS)
                .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620043200000000000, None) AND CAST(day AS Timestamp(ns)) >= TimestampNanosecond(1620000000000000000, None)",
        );
    }

    #[test]
    fn test_high_water_mark_floors_a_pre_1970_mark_in_signed_space() {
        // 1969-12-31T23:00:00Z as the runtime delivers it: the mark is an `i64` epoch
        // value widened with `as u128`, so a negative one arrives two's-complement
        // wrapped and only means anything again after the `as i64` that builds the
        // literal. Flooring the wrapped value with an unsigned modulo would land on an
        // unrelated instant, and the mark's own day would fail its partition predicate.
        let mark = u128::MAX - 3_600_000_000_000 + 1;

        let format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(true, false);

        // Midnight on 1969-12-31 — not some instant on the 30th.
        assert_eq!(
            converter.convert_high_water_mark(mark).to_string(),
            "CAST(ts AS Timestamp(ns)) >= TimestampNanosecond(-86400000000000, None)",
        );
    }

    #[test]
    fn test_high_water_mark_floors_an_extreme_negative_mark_without_underflowing() {
        // The two's-complement wrap of i64::MIN, written without a signed cast: the floor of
        // a mark this low is less than i64::MIN, so subtracting the remainder outright would
        // panic in debug and wrap in release. It saturates instead, and an inclusive bound at
        // the bottom of the range simply admits every row.
        let mark = u128::MAX - (1u128 << 63) + 1;

        let format =
            data_type_to_timestamp_format(&DataType::Date32, None).expect("format resolves");
        let converter = TimestampFilterConvert::new("ts".to_string(), format, None, None)
            .with_day_granular_columns(true, false);

        assert_eq!(
            converter.convert_high_water_mark(mark).to_string(),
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
                .convert_high_water_mark(TS_MIDDAY_NANOS)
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
        assert_eq!(original, parsed);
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
    fn basic_iso8601_dates_compare_like_extended_dates_in_retention_filters() {
        // Cutoff 2021-05-03T00:00:00Z. Compact dates around it, including the
        // cutoff's own year, where text order puts `YYYYMMDD` after `YYYY-MM-DD`.
        let values = [
            Some("20201231"),
            Some("20210501"),
            Some("20210502"),
            Some("20210503"),
            Some("20210504"),
            Some("20211231"),
            Some("2021-05-02"),
            Some("2021-05-03"),
            None,
        ];
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
                let filter = iso_converter(&data_type).convert(TS_NANOS, op);
                // This branch compares ISO 8601 strings as text, so the
                // reference is the same filter over the extended spelling.
                let extended = extended_spellings(&values);
                let extended: Vec<Option<&str>> = extended.iter().map(|v| v.as_deref()).collect();
                let exact = surviving_iso_rows(&data_type, &extended, &filter);
                let actual: Vec<Option<String>> = surviving_iso_rows(&data_type, &values, &filter)
                    .into_iter()
                    .map(|v| v.map(|s| iso8601_extended_spelling_str(&s)))
                    .collect();
                assert_eq!(
                    actual, exact,
                    "{op} on {data_type} should select compact dates like their extended spelling"
                );
            }
        }
    }

    #[test]
    fn iso_guards_prune_files_without_casting_the_column() {
        use datafusion::common::{DFSchema, Statistics, stats::Precision};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::physical_optimizer::pruning::FilePruner;
        use datafusion::prelude::SessionContext;
        let ctx = SessionContext::new();
        for ty in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let schema = Arc::new(Schema::new(vec![Field::new("ts", ty.clone(), true)]));
            let df_schema = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
            let converter = iso_converter(&ty);
            let lexical = converter.lexical_source_filter().expect("source bound");
            let Expr::BinaryExpr(pushed) = lexical.convert(TS_NANOS, Operator::Gt) else {
                panic!("source must receive a binary comparison");
            };
            assert!(matches!(pushed.left.as_ref(), Expr::Column(_)));
            assert!(matches!(pushed.right.as_ref(), Expr::Literal(v, _) if v.data_type() == ty));
            // 2021-05-03. May 1 can be skipped on reads, May 4 on deletes.
            // Neither may skip the compact range straddling the cutoff.
            for (op, day, skip) in [
                (Operator::GtEq, "2021-05-01", true),
                (Operator::Lt, "2021-05-04", true),
                (Operator::Lt, "2021-05-01", false),
                (Operator::GtEq, "2021-05-04", false),
                (Operator::Lt, "20210501", false),
                (Operator::GtEq, "20210504", false),
            ] {
                let mut stats = Statistics::new_unknown(&schema);
                let stat = &mut stats.column_statistics[0];
                let value = ScalarValue::from(day).cast_to(&ty).expect("typed bound");
                stat.min_value = Precision::Exact(value.clone());
                stat.max_value = Precision::Exact(value);
                stat.null_count = Precision::Exact(0);
                stats.num_rows = Precision::Exact(10);
                let file =
                    PartitionedFile::new("events.vortex", 100).with_statistics(Arc::new(stats));
                let mut expr = converter.convert(TS_NANOS, op);
                if op == Operator::GtEq {
                    expr = expr.or(ident("ts").is_null());
                }
                let filter = ctx
                    .state()
                    .create_physical_expr(expr, &df_schema)
                    .expect("filter");
                let mut pruner = FilePruner::try_new(
                    filter,
                    &schema,
                    &file,
                    datafusion::physical_plan::metrics::Count::default(),
                )
                .expect("pruner");
                assert_eq!(
                    pruner.should_prune().expect("prune"),
                    skip,
                    "{ty} {day} {op}"
                );
            }
        }
    }

    #[test]
    fn bounded_comparisons_match_normalization_including_nulls() {
        use arrow::array::{ArrayRef, RecordBatch, StringArray};
        use datafusion::prelude::SessionContext;
        use rand::{RngExt, SeedableRng, rngs::StdRng};

        let ctx = SessionContext::new();
        let mut rng = StdRng::seed_from_u64(18421);
        let partitioned = TimestampFilterConvert::new(
            "ts".into(),
            TimestampFormat::Iso8601(DataType::Utf8),
            Some("part".into()),
            Some(TimestampFormat::Iso8601(DataType::Utf8)),
        );
        let single = iso_converter(&DataType::Utf8);
        for round in 0..24 {
            let year = rng.random_range(1971..2200);
            let (month, day) = match round {
                0 => (12, 30),
                1 => (12, 31),
                2 => (1, 1),
                3 => (1, 2),
                _ => (rng.random_range(1..=12), rng.random_range(1..=28)),
            };
            let date = chrono::NaiveDate::from_ymd_opt(year, month, day).expect("valid day");
            let seconds = date
                .and_hms_opt(0, 0, 0)
                .expect("midnight")
                .and_utc()
                .timestamp();
            let nanos = u128::try_from(seconds).expect("positive") * 1_000_000_000
                + rng.random_range(0..86_400_000_000_000);
            let cutoff = nanos_to_iso8601_string(nanos);
            let mut values = vec![
                None,
                Some(String::new()),
                Some(cutoff.clone()),
                Some(date.to_string()),
                Some(format!("{year}-1231")),
                Some(format!("{year}:")),
                Some(format!("{year}000000")),
                Some("unknown".into()),
                Some("💡".into()),
            ];
            for i in 0..192 {
                let d = date
                    + chrono::Duration::days(if i < 96 {
                        0
                    } else {
                        rng.random_range(-400..=400)
                    });
                let prefix = d.format(if rng.random_bool(0.5) {
                    "%Y%m%d"
                } else {
                    "%Y-%m-%d"
                });
                let clock = [
                    "",
                    "T12",
                    "T1430",
                    "T103000",
                    " 103000",
                    "t01:02:03",
                    "T20:00:00",
                    "x",
                ][i % 8];
                let frac = ["", ".1", ".100", ".123456"][rng.random_range(0..4)];
                let zone = ["", "Z", "+02:00", "-0500", "+0530", "junk"][rng.random_range(0..6)];
                values.push(Some(format!("{prefix}{clock}{frac}{zone}")));
            }
            let time: ArrayRef =
                Arc::new(StringArray::from_iter(values.iter().map(Option::as_deref)));
            values.rotate_left(3);
            let part: ArrayRef =
                Arc::new(StringArray::from_iter(values.iter().map(Option::as_deref)));
            let batch = RecordBatch::try_from_iter([("ts", time), ("part", part)]).expect("batch");
            let schema = datafusion::common::DFSchema::try_from(batch.schema()).expect("schema");
            let evaluate = |expr: Expr| {
                let filter = crate::expr::simplify_expr(expr, &batch.schema()).expect("simplify");
                ctx.state()
                    .create_physical_expr(filter, &schema)
                    .expect("plan")
                    .evaluate(&batch)
                    .expect("evaluate")
                    .into_array(batch.num_rows())
                    .expect("array")
            };
            for op in [Operator::Lt, Operator::LtEq, Operator::Gt, Operator::GtEq] {
                let exact = |name: &str| {
                    binary_expr(
                        iso8601_extended_spelling(cast(ident(name), DataType::Utf8)),
                        op,
                        lit(cutoff.clone()),
                    )
                };
                for (converter, expected) in [
                    (&single, exact("ts")),
                    (&partitioned, exact("ts").and(exact("part"))),
                ] {
                    let actual = evaluate(converter.convert(nanos, op));
                    assert_eq!(
                        actual.as_ref(),
                        evaluate(expected).as_ref(),
                        "{cutoff} {op}"
                    );
                }
            }
        }
    }

    /// `values` with each basic spelling replaced by its extended spelling.
    fn extended_spellings(values: &[Option<&str>]) -> Vec<Option<String>> {
        values
            .iter()
            .map(|v| v.map(iso8601_extended_spelling_str))
            .collect()
    }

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
        let simplified =
            crate::expr::simplify_expr(filter.clone(), &schema).expect("filter should simplify");
        let physical = create_physical_expr(
            &simplified,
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
}
