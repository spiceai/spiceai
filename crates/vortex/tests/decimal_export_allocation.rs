/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! A decimal column stored in 8 to 32 bits reaches Arrow's 16-byte `Decimal128` in one copy.
//! Vortex holds a `DECIMAL(15, 2)` in 8 bytes, so a scan that decodes it to that width first
//! allocates half as much again for every decimal column of every batch. The rows are the same
//! either way, so this measures what the export allocates.
//!
//! It is its own integration binary because it installs a global allocator. The count is per
//! thread, and the export runs on the calling thread.

#![expect(
    clippy::expect_used,
    reason = "set-up and helpers outside `#[test]` functions fail fast with `expect`"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use datafusion::arrow::array::{Array as _, AsArray as _, Decimal128Array};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field};
use rstest::rstest;
use vortex::VortexSessionDefault;
use vortex::array::arrays::{DictArray, PrimitiveArray, StructArray, WidenArray};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::arrow::ExecuteArrowExt;
use vortex::dtype::{DType, DecimalDType, NativePType, Nullability, PType};
use vortex::encodings::decimal_byte_parts::{DecimalByteParts, DecimalBytePartsArraySlotsExt as _};
use vortex::layout::arrays::shared::Shared;
use vortex::session::VortexSession;

struct Counting;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
}

/// Adds `bytes` to what this thread has allocated. A thread that is being torn down has no
/// counter left, and nothing measures it.
fn allocated(bytes: usize) {
    let _ = ALLOCATED.try_with(|total| total.set(total.get() + bytes));
}

// SAFETY: delegates every call to `System` and only adds bookkeeping.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size());
        // SAFETY: forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size());
        // SAFETY: forwarded unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        allocated(new_size.saturating_sub(layout.size()));
        // SAFETY: forwarded unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const ROWS: usize = 65_536;
/// Entries of the dictionary, whose entry 0 is null.
const ENTRIES: usize = 50;

/// How the column holds its values.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// One stored integer per row.
    Plain,
    /// A dictionary, with its values shared as the file reader shares them.
    Dictionary,
}

/// `values` as the decimal-byte-parts `DECIMAL(15, 2)` that a file read produces.
fn byte_parts<T: NativePType>(values: impl IntoIterator<Item = Option<T>>) -> ArrayRef {
    let stored = PrimitiveArray::from_option_iter(values).into_array();
    let msp = WidenArray::from_stored_integer(
        stored,
        DType::Primitive(PType::I64, Nullability::Nullable),
    )
    .expect("the stored width is narrower than i64");
    DecimalByteParts::try_new(msp, DecimalDType::new(15, 2))
        .expect("valid decimal byte parts")
        .into_array()
}

#[rstest]
#[case::i8(99_i8)]
#[case::i16(9_999_i16)]
#[case::i32(999_999_999_i32)]
fn a_narrow_decimal_reaches_arrow_in_one_copy<T>(
    #[case] largest: T,
    #[values(Shape::Plain, Shape::Dictionary)] shape: Shape,
) where
    T: NativePType + Into<i128> + TryFrom<i128, Error: std::fmt::Debug>,
{
    let largest: i128 = largest.into();
    // Null every seventh value; the largest and the smallest beside it.
    let value = |index: usize| match index % 7 {
        0 => None,
        1 => Some(largest),
        2 => Some(-largest),
        _ => Some(i128::try_from(index).expect("index fits") % (largest + 1)),
    };
    let stored = |value: Option<i128>| value.map(|v| T::try_from(v).expect("fits the width"));
    let (column, expected): (ArrayRef, Vec<Option<i128>>) = match shape {
        Shape::Plain => (
            byte_parts((0..ROWS).map(|row| stored(value(row)))),
            (0..ROWS).map(value).collect(),
        ),
        Shape::Dictionary => {
            let codes = PrimitiveArray::from_iter(
                (0..ROWS).map(|row| u8::try_from(row % ENTRIES).expect("code fits")),
            );
            let values = Shared::new(byte_parts((0..ENTRIES).map(|entry| stored(value(entry)))));
            (
                DictArray::try_new(codes.into_array(), values.into_array())
                    .expect("valid dictionary")
                    .into_array(),
                (0..ROWS).map(|row| value(row % ENTRIES)).collect(),
            )
        }
    };
    let expected = Decimal128Array::from(expected)
        .with_precision_and_scale(15, 2)
        .expect("valid decimals");
    let batch = StructArray::try_new(["amount"].into(), vec![column], ROWS, Validity::NonNullable)
        .expect("valid struct")
        .into_array();
    let target = Field::new_struct(
        "",
        vec![Field::new("amount", DataType::Decimal128(15, 2), true)],
        false,
    );
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();

    // The input still holds the narrow integers, so widening them is part of what is measured.
    let stored: Vec<_> = batch
        .depth_first_traversal()
        .filter_map(|array| {
            let parts = array.as_opt::<DecimalByteParts>()?;
            Some(
                WidenArray::to_stored_integer(parts.msp())
                    .dtype()
                    .as_ptype(),
            )
        })
        .collect();
    assert_eq!(stored, vec![T::PTYPE], "the integers the input stores");

    // The call a scan makes for each batch it reads.
    let before = ALLOCATED.get();
    let arrow = batch
        .execute_arrow(Some(&target), &mut ctx)
        .expect("the batch exports");
    let bytes = ALLOCATED.get() - before;

    let actual = arrow.as_struct().column(0);
    assert_eq!(actual.data_type(), expected.data_type());
    assert_eq!(actual.as_primitive::<Decimal128Type>(), &expected);

    let output = ROWS * size_of::<i128>();
    let intermediate = ROWS * size_of::<i64>();
    eprintln!("{shape:?}, {}: {bytes} B for a {output} B column", T::PTYPE);
    assert!(
        bytes >= output,
        "the export allocates its {output} B output on this thread, counted {bytes} B"
    );
    assert!(
        bytes < output + intermediate / 2,
        "the export allocated {bytes} B on this thread for a {output} B column; a 64-bit copy of \
         the values takes {intermediate} B"
    );
}
