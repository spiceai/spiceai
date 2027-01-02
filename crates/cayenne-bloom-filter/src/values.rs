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

//! The non-null values of a decoded array, and their hashes.

use vortex::array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex::array::buffer::BufferHandle;
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, IntoArray as _, match_each_integer_ptype};
use vortex::error::{VortexResult, vortex_bail};
use vortex::mask::Mask;

use crate::filter::{PlainInteger, hash, is_integer};

/// The hash of each non-null value of `values`, in order.
pub(crate) fn for_each_hash(
    values: &Canonical,
    ctx: &mut ExecutionCtx,
    mut each: impl FnMut(u64),
) -> VortexResult<()> {
    match values {
        Canonical::Null(_) => Ok(()),
        Canonical::VarBinView(array) => for_each_value(array, ctx, |value| each(hash(value))),
        Canonical::Primitive(array) if is_integer(array.ptype()) => {
            match_each_integer_ptype!(array.ptype(), |T| {
                for_each_integer::<T>(array, ctx, each)
            })
        }
        other => vortex_bail!("a Bloom filter cannot hold values of {}", other.dtype()),
    }
}

/// Each non-null value of `array`, in order.
pub(crate) fn for_each_value<'a>(
    array: &'a VarBinViewArray,
    ctx: &mut ExecutionCtx,
    mut each: impl FnMut(&'a [u8]),
) -> VortexResult<()> {
    let valid = valid_rows(&array.clone().into_array(), ctx)?;
    let buffers: Vec<_> = array
        .data_buffers()
        .iter()
        .map(BufferHandle::as_host)
        .collect();
    for (row, view) in array.views().iter().enumerate() {
        if !valid.value(row) {
            continue;
        }
        if view.is_inlined() {
            each(view.as_inlined().value());
        } else {
            let view = view.as_view();
            each(&buffers[view.buffer_index as usize][view.as_range()]);
        }
    }
    Ok(())
}

fn for_each_integer<T: vortex::dtype::NativePType + PlainInteger>(
    array: &PrimitiveArray,
    ctx: &mut ExecutionCtx,
    mut each: impl FnMut(u64),
) -> VortexResult<()> {
    let valid = valid_rows(&array.clone().into_array(), ctx)?;
    for (row, value) in array.as_slice::<T>().iter().enumerate() {
        if valid.value(row) {
            each(value.hash());
        }
    }
    Ok(())
}

pub(crate) fn valid_rows(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
    array.validity()?.execute_mask(array.len(), ctx)
}
