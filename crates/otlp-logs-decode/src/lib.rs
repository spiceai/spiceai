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

//! Decodes an OTLP logs export (`ExportLogsServiceRequest`) with its log records decoded in
//! parallel on the rayon pool.
//!
//! A log record is one length-delimited element of `ScopeLogs.log_records`, and no other field
//! affects how it decodes, so decoding each element on its own builds the `LogRecord` prost's
//! sequential decode builds. [`decode_export`] walks the protobuf wire format to find those
//! elements, decodes them in parallel, and decodes every other field with prost itself, from a
//! copy of the bytes that remain once the repeated field is taken out (so repeated, reordered and
//! unknown fields merge exactly as prost merges them). Whenever the walk is not certain to agree
//! with prost — a group, a key or length it cannot read, the repeated field framed as anything but
//! a message, a record or field prost rejects, nesting deep enough to approach prost's recursion
//! limit — it decodes the whole body with prost instead, so its result and its error are always
//! those of `ExportLogsServiceRequest::decode`.
//!
//! [`decode_parallel_within`] bounds the protobuf values the parallel decode reads, counted as a
//! caller that reads a body through a buffer that ends after a number of reads counts them, so a
//! small body of many empty entries cannot decode to more than that bound across its tasks.

use std::sync::atomic::{AtomicUsize, Ordering};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use prost::bytes::Buf;
use rayon::prelude::*;

/// Exports with fewer records decode sequentially. A record decoded on a rayon worker costs about
/// twice what it costs inside prost's single pass, and a parallel decode finishes only when its
/// slowest task does, so below a few thousand records prost's single pass finishes first at the
/// tail.
pub const PARALLEL_MIN_RECORDS: usize = 4_096;

/// The fewest records one rayon task decodes.
const MIN_RECORDS_PER_TASK: usize = 128;

/// The most rayon tasks one export's records are decoded by. An export decoded across every core
/// at once holds them all from concurrent queries until its slowest task ends; at most this many
/// tasks leave the rest of the pool to queries and to other exports, which fill it between them
/// under load.
pub const MAX_TASKS_PER_EXPORT: usize = 4;

/// The deepest `AnyValue` nesting (in attributes, a body, or a resource's or scope's attributes)
/// the parallel decode accepts. prost stops at 100 nested messages counted from the message it
/// starts at, and a record decoded on its own starts three messages shallower than it sits in the
/// export, so a record near that limit could decode alone yet fail within the export. Each
/// `AnyValue` level costs at most three messages (`AnyValue`, `KeyValueList`, `KeyValue`), so 16
/// levels stay far below the limit at either depth; deeper values decode sequentially.
const MAX_PARALLEL_VALUE_DEPTH: usize = 16;

/// `ExportLogsServiceRequest.resource_logs`.
const REQUEST_RESOURCE_LOGS: u32 = 1;
/// `ResourceLogs.scope_logs`.
const RESOURCE_LOGS_SCOPE_LOGS: u32 = 2;
/// `ScopeLogs.log_records`.
const SCOPE_LOGS_LOG_RECORDS: u32 = 2;

const WIRE_VARINT: u64 = 0;
const WIRE_FIXED64: u64 = 1;
const WIRE_LEN: u64 = 2;
const WIRE_FIXED32: u64 = 5;

/// Decodes an OTLP logs export, its log records in parallel when it holds at least
/// [`PARALLEL_MIN_RECORDS`] of them. The result is the one `ExportLogsServiceRequest::decode`
/// returns for the same body.
///
/// Blocks the calling thread until the records are decoded, so call it where blocking is allowed:
/// on the blocking pool or a rayon worker, never on an async runtime thread.
///
/// # Errors
///
/// Returns prost's error for a body prost cannot decode, exactly as
/// `ExportLogsServiceRequest::decode` returns it.
pub fn decode_export(body: &[u8]) -> Result<ExportLogsServiceRequest, prost::DecodeError> {
    decode_export_from(body, PARALLEL_MIN_RECORDS)
}

/// [`decode_export`] with the parallel path taken from `min_records` records up.
fn decode_export_from(
    body: &[u8],
    min_records: usize,
) -> Result<ExportLogsServiceRequest, prost::DecodeError> {
    match decode_parallel_from(body, min_records) {
        Some(request) => Ok(request),
        None => ExportLogsServiceRequest::decode(body),
    }
}

/// The parallel decode of `body`, or `None` when the export holds fewer than
/// [`PARALLEL_MIN_RECORDS`] records or the walk is not certain to agree with prost (see the
/// crate docs); [`decode_export`] then decodes it with prost.
#[must_use]
pub fn decode_parallel(body: &[u8]) -> Option<ExportLogsServiceRequest> {
    decode_parallel_from(body, PARALLEL_MIN_RECORDS)
}

/// [`decode_parallel`] that reads at most `max_values` protobuf values from `body` across all of
/// its tasks, or `None` when it would read more. A value is one read of the body as prost reads
/// it: a key, a length, a number, or a string or bytes value; each element of a repeated field
/// the walk frames counts its key and its length. Decoding a piece of the body on its own reads at
/// least the values prost reads for that piece within the whole body, so a body this accepts is
/// one a sequential decode bounded at `max_values` reads also accepts. A `None` may also come
/// from tasks holding budget another task needed, within [`MAX_TASKS_PER_EXPORT`] ×
/// [`BUDGET_CLAIM`] values of the bound, so the caller decodes the body sequentially, under the
/// same bound, whenever this returns `None`.
#[must_use]
pub fn decode_parallel_within(body: &[u8], max_values: usize) -> Option<ExportLogsServiceRequest> {
    decode_parallel_budgeted(body, PARALLEL_MIN_RECORDS, &ValueBudget::new(max_values))
}

/// [`decode_parallel`] for exports of at least `min_records` records.
fn decode_parallel_from(body: &[u8], min_records: usize) -> Option<ExportLogsServiceRequest> {
    decode_parallel_budgeted(body, min_records, &ValueBudget::new(usize::MAX))
}

/// [`decode_parallel_from`] that reads at most the values `budget` holds.
fn decode_parallel_budgeted(
    body: &[u8],
    min_records: usize,
    budget: &ValueBudget,
) -> Option<ExportLogsServiceRequest> {
    if !holds_at_least(body, min_records) {
        return None;
    }
    let mut reader = BudgetReader::new(budget);
    let request_fields = split_repeated(body, REQUEST_RESOURCE_LOGS)?;
    reader.frame(request_fields.repeated.len())?;
    let mut request = reader.decode::<ExportLogsServiceRequest>(&request_fields.rest)?;
    let mut records: Vec<&[u8]> = Vec::new();
    // Each scope with the number of records it holds, in export order.
    let mut scope_counts: Vec<usize> = Vec::new();
    for resource_bytes in request_fields.repeated {
        let resource_fields = split_repeated(resource_bytes, RESOURCE_LOGS_SCOPE_LOGS)?;
        reader.frame(resource_fields.repeated.len())?;
        let mut resource_logs = reader.decode::<ResourceLogs>(&resource_fields.rest)?;
        if !resource_logs.resource.as_ref().is_none_or(|resource| {
            attributes_within(&resource.attributes, MAX_PARALLEL_VALUE_DEPTH)
        }) {
            return None;
        }
        for scope_bytes in resource_fields.repeated {
            let scope_fields = split_repeated(scope_bytes, SCOPE_LOGS_LOG_RECORDS)?;
            reader.frame(scope_fields.repeated.len())?;
            let scope_logs = reader.decode::<ScopeLogs>(&scope_fields.rest)?;
            if !scope_logs
                .scope
                .as_ref()
                .is_none_or(|scope| attributes_within(&scope.attributes, MAX_PARALLEL_VALUE_DEPTH))
            {
                return None;
            }
            scope_counts.push(scope_fields.repeated.len());
            records.extend(scope_fields.repeated);
            resource_logs.scope_logs.push(scope_logs);
        }
        request.resource_logs.push(resource_logs);
    }
    if records.len() < min_records {
        return None;
    }
    // Give back what the walk's reader holds, so the record tasks can claim it.
    drop(reader);
    let decoded: Vec<LogRecord> = records
        .par_iter()
        .with_min_len(MIN_RECORDS_PER_TASK.max(records.len().div_ceil(MAX_TASKS_PER_EXPORT)))
        .map_init(
            || BudgetReader::new(budget),
            |reader, bytes| {
                reader
                    .decode::<LogRecord>(bytes)
                    .filter(record_within_depth)
            },
        )
        .collect::<Option<Vec<_>>>()?;
    let mut decoded = decoded.into_iter();
    let mut counts = scope_counts.into_iter();
    for scope_logs in request
        .resource_logs
        .iter_mut()
        .flat_map(|resource_logs| resource_logs.scope_logs.iter_mut())
    {
        let count = counts.next()?;
        scope_logs.log_records = decoded.by_ref().take(count).collect();
    }
    Some(request)
}

/// The most values one task takes from a decode's [`ValueBudget`] at a time. A task gives back
/// what it has not read when it ends, so the bound counts only values read; the claim size only
/// bounds how much budget the other tasks may be short of while one task holds it.
pub const BUDGET_CLAIM: usize = 4_096;

/// The protobuf values a decode may still read, shared by its tasks.
struct ValueBudget(AtomicUsize);

impl ValueBudget {
    fn new(max_values: usize) -> Self {
        Self(AtomicUsize::new(max_values))
    }

    /// Takes up to `want` values, fewer when fewer are left.
    fn take(&self, want: usize) -> usize {
        let mut left = self.0.load(Ordering::Relaxed);
        loop {
            let taken = left.min(want);
            match self.0.compare_exchange_weak(
                left,
                left - taken,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return taken,
                Err(actual) => left = actual,
            }
        }
    }

    fn give_back(&self, values: usize) {
        self.0.fetch_add(values, Ordering::Relaxed);
    }
}

/// One task's reads against a [`ValueBudget`]: it takes values from the budget in claims of
/// [`BUDGET_CLAIM`] and gives back what it has not read when dropped.
struct BudgetReader<'b> {
    budget: &'b ValueBudget,
    held: usize,
    /// Set once a read found the budget empty. The body then reads as ended, so prost stops.
    spent: bool,
}

impl<'b> BudgetReader<'b> {
    fn new(budget: &'b ValueBudget) -> Self {
        Self {
            budget,
            held: 0,
            spent: false,
        }
    }

    /// Counts one read, marking the reader spent when the budget has none left.
    fn read_one(&mut self) {
        if self.held == 0 {
            self.held = self.budget.take(BUDGET_CLAIM);
        }
        match self.held.checked_sub(1) {
            Some(held) => self.held = held,
            None => self.spent = true,
        }
    }

    /// Counts the key and the length of each of `elements` elements of a repeated field, or
    /// `None` when the budget holds fewer.
    fn frame(&mut self, elements: usize) -> Option<()> {
        let values = elements.checked_mul(2)?;
        let taken = self.budget.take(values);
        if taken < values {
            self.budget.give_back(taken);
            self.spent = true;
            return None;
        }
        Some(())
    }

    /// Decodes `bytes` as an `M`, counting its reads; `None` when prost rejects them or the
    /// budget ran out.
    fn decode<M: Message + Default>(&mut self, bytes: &[u8]) -> Option<M> {
        if self.spent {
            return None;
        }
        let decoded = M::decode(BudgetedBody {
            body: bytes,
            reader: self,
        })
        .ok();
        if self.spent {
            return None;
        }
        decoded
    }
}

impl Drop for BudgetReader<'_> {
    fn drop(&mut self) {
        self.budget.give_back(self.held);
    }
}

/// A piece of a body that counts each read against its [`BudgetReader`], and reads as ended once
/// the budget is spent.
struct BudgetedBody<'a, 'r, 'b> {
    body: &'a [u8],
    reader: &'r mut BudgetReader<'b>,
}

impl Buf for BudgetedBody<'_, '_, '_> {
    fn remaining(&self) -> usize {
        if self.reader.spent {
            0
        } else {
            self.body.len()
        }
    }

    fn chunk(&self) -> &[u8] {
        if self.reader.spent { &[] } else { self.body }
    }

    fn advance(&mut self, cnt: usize) {
        self.reader.read_one();
        self.body.advance(cnt);
    }

    /// prost reads a varint at the end of the body one byte at a time, up to the `remaining()`
    /// it measured before the first byte, so these reads come from the body even once the
    /// budget is spent.
    fn get_u8(&mut self) -> u8 {
        self.reader.read_one();
        self.body.get_u8()
    }
}

/// Whether `body` frames at least `min_records` log records, counted from the framing alone and
/// without allocating, so an export too small for the parallel path costs little more than prost's
/// decode. The count stops at the first field it cannot read; the walk then decides, so a count
/// that falls short only sends the export to prost.
fn holds_at_least(body: &[u8], min_records: usize) -> bool {
    let mut count = 0_usize;
    for_each_len_field(body, REQUEST_RESOURCE_LOGS, &mut |resource| {
        for_each_len_field(resource, RESOURCE_LOGS_SCOPE_LOGS, &mut |scope| {
            for_each_len_field(scope, SCOPE_LOGS_LOG_RECORDS, &mut |_| {
                count += 1;
                count < min_records
            })
        })
    });
    count >= min_records
}

/// Calls `visit` with each length-delimited element of field `field` in `message`, in order, until
/// it returns `false` (then returns `false`) or a field cannot be read (then returns `true`).
fn for_each_len_field(message: &[u8], field: u32, visit: &mut dyn FnMut(&[u8]) -> bool) -> bool {
    let mut buf = message;
    while !buf.is_empty() {
        let Some(key) = read_varint(&mut buf) else {
            return true;
        };
        let skip = match key & 0x7 {
            WIRE_VARINT => {
                if read_varint(&mut buf).is_none() {
                    return true;
                }
                continue;
            }
            WIRE_FIXED64 => 8,
            WIRE_FIXED32 => 4,
            WIRE_LEN => {
                let Some(len) = read_varint(&mut buf).and_then(|len| usize::try_from(len).ok())
                else {
                    return true;
                };
                let Some((payload, tail)) = buf.split_at_checked(len) else {
                    return true;
                };
                buf = tail;
                if key >> 3 == u64::from(field) && !visit(payload) {
                    return false;
                }
                continue;
            }
            _ => return true,
        };
        let Some(tail) = buf.get(skip..) else {
            return true;
        };
        buf = tail;
    }
    true
}

/// A message's bytes split into the elements of one repeated message field, in order, and every
/// other field, copied as it was framed.
struct Split<'a> {
    repeated: Vec<&'a [u8]>,
    rest: Vec<u8>,
}

/// Splits `message` into the elements of field `field` and the rest, or `None` when a field cannot
/// be read the way prost reads it: a key or length that is not a valid varint, a key above
/// `u32::MAX` or with field number 0, a group or an undefined wire type, a length past the end of
/// the message, or `field` framed as anything but length-delimited.
fn split_repeated(message: &[u8], field: u32) -> Option<Split<'_>> {
    let mut split = Split {
        repeated: Vec::new(),
        rest: Vec::new(),
    };
    let mut buf = message;
    while !buf.is_empty() {
        let field_start = buf;
        let key = read_varint(&mut buf)?;
        if key > u64::from(u32::MAX) {
            return None;
        }
        let number = u32::try_from(key >> 3).ok()?;
        if number == 0 {
            return None;
        }
        let payload = match key & 0x7 {
            WIRE_VARINT => {
                read_varint(&mut buf)?;
                None
            }
            WIRE_FIXED64 => {
                buf = buf.get(8..)?;
                None
            }
            WIRE_LEN => {
                let len = usize::try_from(read_varint(&mut buf)?).ok()?;
                let (payload, tail) = buf.split_at_checked(len)?;
                buf = tail;
                Some(payload)
            }
            WIRE_FIXED32 => {
                buf = buf.get(4..)?;
                None
            }
            _ => return None,
        };
        if number == field {
            split.repeated.push(payload?);
        } else {
            let framed = field_start.get(..field_start.len() - buf.len())?;
            split.rest.extend_from_slice(framed);
        }
    }
    Some(split)
}

/// Reads a base-128 varint as prost does, or `None` for one prost rejects: longer than ten bytes,
/// or a tenth byte above 1 (past 64 bits).
fn read_varint(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0_u64;
    for (index, &byte) in buf.iter().enumerate().take(10) {
        if index == 9 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte < 0x80 {
            *buf = buf.get(index + 1..)?;
            return Some(value);
        }
    }
    None
}

fn record_within_depth(record: &LogRecord) -> bool {
    record
        .body
        .as_ref()
        .is_none_or(|body| value_within(body, MAX_PARALLEL_VALUE_DEPTH))
        && attributes_within(&record.attributes, MAX_PARALLEL_VALUE_DEPTH)
}

fn attributes_within(attributes: &[KeyValue], levels: usize) -> bool {
    attributes.iter().all(|attribute| {
        attribute
            .value
            .as_ref()
            .is_none_or(|value| value_within(value, levels))
    })
}

/// Whether `value` nests at most `levels` `AnyValue`s deep, itself included.
fn value_within(value: &AnyValue, levels: usize) -> bool {
    let Some(below) = levels.checked_sub(1) else {
        return false;
    };
    match &value.value {
        Some(any_value::Value::ArrayValue(array)) => {
            array.values.iter().all(|value| value_within(value, below))
        }
        Some(any_value::Value::KvlistValue(list)) => attributes_within(&list.values, below),
        _ => true,
    }
}

#[cfg(test)]
mod tests;
