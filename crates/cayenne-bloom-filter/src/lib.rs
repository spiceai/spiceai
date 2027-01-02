/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Bloom filters over the zones of Cayenne's Vortex columns.
//!
//! A zone is [`ZONE_ROWS`] rows of one column. A file stores one filter per zone
//! of a column whose values an equality lookup would otherwise have to read: an
//! identifier such as a trace id, whose minimum and maximum say nothing about
//! which zone holds a value. A scan for `column = value` or `column IN (…)`
//! skips every zone whose filter does not hold the value.
//!
//! # Format, version 1
//!
//! A filter is a hint: the columns are stored as in a file without filters, and a
//! reader that does not know of the filters reads the file as one. What a file holds
//! under the metadata key [`METADATA_KEY`] never changes; a different format takes a
//! new key.
//!
//! - The file's segments end with a segment of one byte, or with an empty one if no
//!   column has filters. Before the byte are, for each top-level column in order, one
//!   segment for each 32 zones or part of them: the filters of these zones, end to
//!   end, or no bytes if the column has none. No layout refers to these segments.
//! - A filter is a split block Bloom filter exactly as [Parquet] defines it: 32-byte
//!   blocks of eight little-endian 32-bit words, end to end, Parquet's salts, and the
//!   XXH64 hash with seed 0 of the value's plain encoding.
//! - A string or binary value is hashed as its bytes, without a length. An
//!   integer of 32 bits or fewer is widened to 32 bits, by its sign when it is
//!   signed, and hashed as four little-endian bytes; a 64-bit one as eight.
//! - NULLs are not in the filter. The filter of a zone without values is all zeros.
//!
//! [Parquet]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md

mod filter;
mod lookup;
mod reader;
mod strategy;
mod values;

pub use reader::{filtered_columns, layout_reader, scan};
pub use strategy::{FilteredTable, with_zone_filters};

/// The metadata key of a file that says whether it has filters, for good (see the
/// crate's *Format*).
pub const METADATA_KEY: &str = "spice.bloom_filter.sbbf.v1";

/// The rows of one zone: those of a zone of Vortex's own statistics.
pub const ZONE_ROWS: usize = 8_192;

/// The bytes of a filter, one for each row of a zone. A filter of a zone of distinct
/// values then holds about 1 in 30 absent ones.
const FILTER_BYTES: usize = ZONE_ROWS;

/// How many zones' filters one segment holds, and a lookup reads at a time: 256 KiB.
const SEGMENT_ZONES: u64 = 32;
const _: () = assert!(SEGMENT_ZONES == u32::BITS as u64);
