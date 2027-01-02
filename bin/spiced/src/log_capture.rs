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

//! In-memory ring buffer of recent log lines, fed by a `tracing` layer.
//!
//! This exists so Spice Cloud Connect can answer a `GetLogs` control
//! message: a standalone `spiced` has no pod / kube API to read logs from,
//! so it serves the most recent lines of its own log output instead. The
//! capture layer is installed alongside — never in place of — the terminal
//! `fmt` layer, so console logging is unaffected; it is only installed when
//! Cloud Connect is configured for the instance (see `init_tracing`).
//!
//! The buffer is bounded by line count and by bytes: it keeps at most
//! `capacity` of the most recent formatted lines and at most
//! [`DEFAULT_MAX_BYTES`] of allocated line storage, discarding the oldest, and
//! truncates any one line longer than [`MAX_LINE_BYTES`]. The per-event writer
//! stops buffering at the line limit too, so an oversized record never holds
//! more than [`MAX_LINE_BYTES`] here, even briefly. Log lines can carry values
//! the runtime received from outside (object keys, request fields, upstream
//! error text), so a count bound alone does not bound memory. There is no disk
//! I/O.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};

use tracing_subscriber::fmt::MakeWriter;

/// Default number of log lines retained in the ring buffer.
pub(crate) const DEFAULT_CAPACITY: usize = 10_000;

/// Most bytes of log lines retained in the ring buffer, whatever their count.
const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Longest single log line retained. A longer line keeps its first
/// `MAX_LINE_BYTES` (cut on a character boundary) and a marker naming how many
/// bytes were dropped.
const MAX_LINE_BYTES: usize = 16 * 1024;

/// Longest marker [`truncate_line`] appends: "… [truncated " (15 bytes), up to
/// 20 digits, and " bytes]\n" (8 bytes).
const TRUNCATION_MARKER_MAX_BYTES: usize = 43;

/// Process-global handle to the installed ring buffer. Set once by
/// [`install`] from `init_tracing` (the tracing subscriber is frozen at
/// startup via `set_global_default`, so the buffer must be wired in then).
/// `None` until installed — i.e. when Cloud Connect is not configured.
static CAPTURE: OnceLock<LogRingBuffer> = OnceLock::new();

struct Lines {
    lines: VecDeque<String>,
    /// Sum of `capacity()` over `lines`: the heap the retained lines hold,
    /// not only their text, so a line that keeps spare capacity is charged
    /// for it.
    bytes: usize,
}

/// A cloneable handle to the bounded log ring buffer. Clones share the same
/// underlying storage (`Arc`). Doubles as the `tracing` `MakeWriter` that
/// feeds it.
#[derive(Clone)]
pub(crate) struct LogRingBuffer {
    inner: Arc<Mutex<Lines>>,
    capacity: usize,
    max_bytes: usize,
    max_line_bytes: usize,
}

impl LogRingBuffer {
    fn new(capacity: usize) -> Self {
        Self::with_limits(capacity, DEFAULT_MAX_BYTES, MAX_LINE_BYTES)
    }

    fn with_limits(capacity: usize, max_bytes: usize, max_line_bytes: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            inner: Arc::new(Mutex::new(Lines {
                // Lines are pushed one at a time; don't reserve `capacity`
                // slots up front for a buffer that may stay mostly empty.
                lines: VecDeque::new(),
                bytes: 0,
            })),
            capacity,
            max_bytes,
            max_line_bytes: max_line_bytes.min(max_bytes),
        }
    }

    /// Append one already-formatted log record (may include a trailing
    /// newline). Truncates a record longer than the line limit, then evicts
    /// the oldest lines until both the line and byte limits hold.
    fn push(&self, line: String) {
        let line = truncate_line(line, self.max_line_bytes);
        let line_bytes = line.capacity();
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            // Recover from a poisoned lock: a captured log line is best-effort
            // and must never take down the runtime.
            Err(poisoned) => poisoned.into_inner(),
        };
        while guard.lines.len() >= self.capacity
            || (!guard.lines.is_empty() && guard.bytes + line_bytes > self.max_bytes)
        {
            match guard.lines.pop_front() {
                Some(evicted) => guard.bytes -= evicted.capacity(),
                None => break,
            }
        }
        guard.bytes += line_bytes;
        guard.lines.push_back(line);
    }

    /// Return the most recent `n` lines concatenated in chronological order.
    /// `n == 0` (or larger than the buffer) returns everything retained.
    /// Each stored record already carries its own trailing newline, so the
    /// records are joined verbatim.
    pub(crate) fn tail(&self, n: usize) -> String {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let take_from = if n == 0 {
            0
        } else {
            guard.lines.len().saturating_sub(n)
        };
        guard.lines.iter().skip(take_from).cloned().collect()
    }

    /// Heap held by the retained lines, checked against the accounted total.
    #[cfg(test)]
    fn retained_capacity(&self) -> usize {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let held: usize = guard.lines.iter().map(String::capacity).sum();
        assert_eq!(
            held, guard.bytes,
            "accounted bytes drifted from held capacity"
        );
        held
    }
}

/// `line` limited to `max_bytes` (see [`bounded_line`]), holding no spare
/// capacity, so the bytes the ring accounts for are the bytes it keeps alive.
fn truncate_line(mut line: String, max_bytes: usize) -> String {
    if line.len() <= max_bytes {
        line.shrink_to_fit();
        return line;
    }
    bounded_line(&line, 0, max_bytes)
}

/// A new string holding at most `max_bytes` of `text`, cut on a character
/// boundary and ending in a marker that names the dropped byte count (the
/// part of `text` cut here plus `already_dropped`, bytes a writer never
/// buffered) and a newline, so the record stays one line in
/// [`LogRingBuffer::tail`] output. The result is a fresh allocation sized to
/// what it keeps, never the original record's buffer.
fn bounded_line(text: &str, already_dropped: usize, max_bytes: usize) -> String {
    if already_dropped == 0 && text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut keep = max_bytes
        .saturating_sub(TRUNCATION_MARKER_MAX_BYTES)
        .min(text.len());
    while keep > 0 && !text.is_char_boundary(keep) {
        keep -= 1;
    }
    let dropped = (text.len() - keep).saturating_add(already_dropped);
    let mut line = String::with_capacity(keep + TRUNCATION_MARKER_MAX_BYTES);
    line.push_str(&text[..keep]);
    let _ = writeln!(line, "… [truncated {dropped} bytes]");
    line
}

/// Per-event writer handed to the `fmt` layer. Accumulates the formatted
/// bytes for a single event and commits them to the ring buffer on drop
/// (the `fmt` layer creates a fresh writer per event and drops it once the
/// record is fully written). It buffers at most the ring's line limit and
/// only counts the bytes past it, so an oversized record is never copied in
/// full.
pub(crate) struct RingWriter {
    ring: LogRingBuffer,
    buf: Vec<u8>,
    /// Bytes written past the line limit and not buffered.
    dropped: usize,
}

impl io::Write for RingWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let room = self.ring.max_line_bytes.saturating_sub(self.buf.len());
        let take = room.min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        self.dropped = self.dropped.saturating_add(data.len() - take);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for RingWriter {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        // Formatted records are UTF-8; lossy conversion is a defensive
        // fallback that can't fail rather than an expected path. A record cut
        // at the line limit may end inside a character; `bounded_line` cuts
        // back to a character boundary before the marker. Drop a partial
        // character the limit split, so it is counted as dropped rather than
        // kept as a replacement character.
        if self.dropped > 0
            && let Err(e) = std::str::from_utf8(&self.buf)
            && e.error_len().is_none()
        {
            self.dropped = self
                .dropped
                .saturating_add(self.buf.len() - e.valid_up_to());
            self.buf.truncate(e.valid_up_to());
        }
        let text = String::from_utf8_lossy(&self.buf);
        let line = bounded_line(&text, self.dropped, self.ring.max_line_bytes);
        self.ring.push(line);
    }
}

impl<'a> MakeWriter<'a> for LogRingBuffer {
    type Writer = RingWriter;

    fn make_writer(&'a self) -> Self::Writer {
        RingWriter {
            ring: self.clone(),
            buf: Vec::new(),
            dropped: 0,
        }
    }
}

/// Install the process-global ring buffer (idempotent) and return a handle.
/// Called from `init_tracing` only when Cloud Connect is configured, so the
/// capture layer's `MakeWriter` and the later `GetLogs` reader share one
/// buffer.
pub(crate) fn install(capacity: usize) -> LogRingBuffer {
    CAPTURE.get_or_init(|| LogRingBuffer::new(capacity)).clone()
}

/// Return the installed ring buffer, if `install` has run. The Cloud Connect
/// runtime handle uses this to serve `GetLogs`.
pub(crate) fn handle() -> Option<LogRingBuffer> {
    CAPTURE.get().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    #[test]
    fn tail_returns_most_recent_lines() {
        let ring = LogRingBuffer::new(100);
        for i in 0..5 {
            ring.push(format!("line {i}\n"));
        }
        assert_eq!(ring.tail(2), "line 3\nline 4\n");
        // n == 0 returns everything.
        assert_eq!(ring.tail(0), "line 0\nline 1\nline 2\nline 3\nline 4\n");
        // Asking for more than retained returns everything, not a panic.
        assert_eq!(ring.tail(999), "line 0\nline 1\nline 2\nline 3\nline 4\n");
    }

    #[test]
    fn buffer_is_bounded_and_evicts_oldest() {
        let ring = LogRingBuffer::new(3);
        for i in 0..10 {
            ring.push(format!("line {i}\n"));
        }
        // Only the last 3 survive.
        assert_eq!(ring.tail(0), "line 7\nline 8\nline 9\n");
    }

    #[test]
    fn ring_writer_commits_on_drop() {
        let ring = LogRingBuffer::new(10);
        {
            let mut w = ring.make_writer();
            w.write_all(b"2026-01-01 INFO target: hello\n")
                .expect("write to ring writer");
        } // drop commits.
        assert_eq!(ring.tail(1), "2026-01-01 INFO target: hello\n");
    }

    #[test]
    fn buffer_is_bounded_by_bytes_and_evicts_oldest() {
        // Room for 100 lines by count, but only 3 of these 10-byte lines by bytes.
        let ring = LogRingBuffer::with_limits(100, 35, 35);
        for i in 0..10 {
            ring.push(format!("line {i:04}\n"));
        }
        assert_eq!(ring.tail(0), "line 0007\nline 0008\nline 0009\n");
    }

    #[test]
    fn retained_bytes_stay_within_budget_for_maximum_size_lines() {
        let ring = LogRingBuffer::with_limits(DEFAULT_CAPACITY, 1024 * 1024, 64 * 1024);
        for i in 0..100 {
            ring.push(format!("{i:03}{}\n", "k".repeat(128 * 1024)));
        }
        let retained = ring.tail(0);
        assert!(
            retained.len() <= 1024 * 1024,
            "retained {} bytes, over the 1 MiB budget",
            retained.len()
        );
        // 1 MiB / (64 KiB per truncated line) lines fit; the newest is kept.
        assert_eq!(retained.lines().count(), 16);
        assert!(
            retained
                .lines()
                .last()
                .expect("a retained line")
                .starts_with("099k")
        );
    }

    #[test]
    fn oversized_records_through_the_writer_hold_no_more_than_the_budget() {
        let max_bytes = 1024 * 1024;
        let max_line = 64 * 1024;
        let ring = LogRingBuffer::with_limits(DEFAULT_CAPACITY, max_bytes, max_line);
        let payload = vec![b'k'; 1024 * 1024];
        for _ in 0..100 {
            let mut w = ring.make_writer();
            w.write_all(&payload).expect("write to ring writer");
            w.write_all(b"\n").expect("write to ring writer");
        }
        // The heap the lines hold, not only their text, stays in budget.
        let held = ring.retained_capacity();
        assert!(
            held <= max_bytes,
            "lines hold {held} bytes, over {max_bytes}"
        );
        let retained = ring.tail(0);
        assert_eq!(retained.lines().count(), max_bytes / max_line);
        // Each 1 MiB + newline record keeps 64 KiB - 43 bytes of text.
        let expected_tail = format!(
            "{}… [truncated {} bytes]\n",
            "k".repeat(max_line - TRUNCATION_MARKER_MAX_BYTES),
            1024 * 1024 + 1 - (max_line - TRUNCATION_MARKER_MAX_BYTES)
        );
        assert_eq!(ring.tail(1), expected_tail);
    }

    #[test]
    fn spare_capacity_of_a_pushed_line_is_not_retained() {
        let ring = LogRingBuffer::with_limits(DEFAULT_CAPACITY, 64 * 1024, 1024);
        for i in 0..3 {
            let mut line = String::with_capacity(1024 * 1024);
            writeln!(line, "line {i}").expect("write to a String");
            ring.push(line);
        }
        assert_eq!(ring.tail(0), "line 0\nline 1\nline 2\n");
        assert_eq!(ring.retained_capacity(), 21);
    }

    #[test]
    fn writer_cut_inside_a_character_counts_it_as_dropped() {
        let ring = LogRingBuffer::with_limits(10, 1024, 50);
        {
            let mut w = ring.make_writer();
            // 202 bytes; the 50-byte limit splits the 25th 'é'.
            w.write_all(format!("a{}\n", "é".repeat(100)).as_bytes())
                .expect("write to ring writer");
        }
        // 7 bytes kept ("aééé"), 195 dropped, no replacement character.
        assert_eq!(ring.tail(0), "aééé… [truncated 195 bytes]\n");
    }

    #[test]
    fn long_line_is_truncated_on_a_char_boundary_with_a_marker() {
        let ring = LogRingBuffer::with_limits(10, 1024, 50);
        // 'é' is 2 bytes, so byte 7 (50 - 43) falls inside a character.
        ring.push(format!("{}\n", "é".repeat(100)));
        assert_eq!(ring.tail(0), "ééé… [truncated 195 bytes]\n");
        // A line within the limit is kept verbatim.
        ring.push("short\n".to_string());
        assert_eq!(ring.tail(1), "short\n");
    }
}
