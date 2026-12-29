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

//! Measures what a test's thread allocates, so that a test can compare the
//! memory a parse is charged with the memory it takes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
    static MOST_HELD: Cell<usize> = const { Cell::new(0) };
}

struct Measured;

#[global_allocator]
static ALLOCATOR: Measured = Measured;

// A thread's counters cannot be read while it exits; what it allocates then is not counted.
fn allocated(bytes: usize) {
    let _ = HELD.try_with(|held| {
        let now = held.get().saturating_add(bytes);
        held.set(now);
        let _ = MOST_HELD.try_with(|most| most.set(most.get().max(now)));
    });
}

fn freed(bytes: usize) {
    let _ = HELD.try_with(|held| held.set(held.get().saturating_sub(bytes)));
}

// SAFETY: every call is passed to `System` unchanged.
unsafe impl GlobalAlloc for Measured {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc`.
        let block = unsafe { System.alloc(layout) };
        if !block.is_null() {
            allocated(layout.size());
        }
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc_zeroed`.
        let block = unsafe { System.alloc_zeroed(layout) };
        if !block.is_null() {
            allocated(layout.size());
        }
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // SAFETY: the caller meets the contract of `GlobalAlloc::dealloc`.
        unsafe { System.dealloc(block, layout) };
        freed(layout.size());
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::realloc`.
        let resized = unsafe { System.realloc(block, layout, new_size) };
        if !resized.is_null() {
            freed(layout.size());
            allocated(new_size);
        }
        resized
    }
}

/// Runs `run` and returns its result with the most bytes this thread held at
/// once while it ran, over what it held when `run` started. A block that is
/// resized counts as its new size, not as both sizes.
pub(crate) fn most_held_during<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = HELD.with(Cell::get);
    MOST_HELD.with(|most| most.set(before));
    let result = run();
    let most = MOST_HELD.with(Cell::get);
    (result, most.saturating_sub(before))
}
