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
//! A column with filters is a layout of the id [`LAYOUT_ID`]. What a file holds
//! under that id never changes; a different format takes a new id. A reader that does
//! not register the id cannot open a file that holds it.
//!
//! - The layout has two children: the column's own layout, and one non-null binary
//!   value for each zone, its filter. Its metadata is the rows of a zone and the
//!   blocks of a filter, each a little-endian `u32`. The last zone may be short.
//! - A filter is a split block Bloom filter exactly as [Parquet] defines it: 32-byte
//!   blocks of eight little-endian 32-bit words, end to end, Parquet's salts, and the
//!   XXH64 hash with seed 0 of the value's plain encoding.
//! - A string or binary value is hashed as its bytes, without a length. An
//!   integer of 32 bits or fewer is widened to 32 bits, by its sign when it is
//!   signed, and hashed as four little-endian bytes; a 64-bit one as eight.
//! - NULLs are not in the filter. The filter of a zone without values has no bytes.
//!
//! [Parquet]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md

mod filter;
mod layout;
mod lookup;
mod strategy;
mod values;

pub use layout::LAYOUT_ID;
pub use strategy::{ZONE_ROWS, with_zone_filters};

use vortex::editions::{
    Edition, EditionDeclaration, EditionFamily, EditionId, EditionMember, EditionSessionExt as _,
};
use vortex::error::VortexResult;
use vortex::layout::session::LayoutSessionExt as _;
use vortex::layout::{LayoutPlugin, LayoutPluginRef};
use vortex::session::VortexSession;

static FAMILY: EditionFamily = EditionFamily {
    name: "spice",
    origin: "spice",
    doc: "Components Spice.ai's Cayenne accelerator writes into its own Vortex files.",
};

const EDITION: EditionId = EditionId::new("spice", 2026, 12, 0);

static DECLARATION: EditionDeclaration = EditionDeclaration {
    edition: Edition {
        id: EDITION,
        immutable: true,
        min_library_version: None,
    },
    added: &[EditionMember::layout(&LAYOUT_ID)],
};

/// `session`, one of Vortex's default ones, able to write and read the filters and to
/// skip zones by them.
///
/// Every session that opens a Cayenne data file is one of these: any other fails to
/// open a file that holds filters. A session can be given more than once.
#[must_use]
pub fn with_filters(session: VortexSession) -> VortexSession {
    let registered = register(&session);
    // A session that did not take the edition fails every write of a filter.
    debug_assert!(registered.is_ok(), "{registered:?}");
    session
}

fn register(session: &VortexSession) -> VortexResult<()> {
    session.layouts().register(LayoutPluginRef::new_ref(
        &layout::Filtered as &dyn LayoutPlugin,
    ));
    if session.editions().find_family(FAMILY.name).is_none() {
        session.editions().declare_family(&FAMILY)?;
    }
    if session.editions().find(&EDITION).is_none() {
        session.register_edition(&DECLARATION)?;
    }
    session.enable_edition(EDITION)
}
