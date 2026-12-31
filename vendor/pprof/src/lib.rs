// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified for the Spice test image. See README.md.

pub const MAX_DEPTH: usize = 48;
pub const MAX_THREAD_NAME: usize = 64;

mod collector;
mod error;
mod frames;
mod profiler;
mod report;
mod timer;

pub use self::error::{Error, Result};
pub use self::profiler::{ProfilerGuard, ProfilerGuardBuilder};
pub use self::report::{ReportBuilder, UnresolvedReport};
