// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modified for the Spice test image. See README.md.

use std::collections::HashMap;

use spin::RwLock;

use crate::frames::UnresolvedFrames;
use crate::profiler::Profiler;
use crate::timer::ReportTiming;

use crate::{Error, Result};

/// The presentation of an unsymbolicated report which is actually an `HashMap` from `UnresolvedFrames` to isize (count).
pub struct UnresolvedReport {
    /// key is a backtrace captured by profiler and value is count of it.
    pub data: HashMap<UnresolvedFrames, isize>,

    /// Collection frequency, start time, duration.
    pub timing: ReportTiming,
}

/// A builder of `UnresolvedReport`. It builds report from a running `Profiler`.
pub struct ReportBuilder<'a> {
    profiler: &'a RwLock<Option<Profiler>>,
    timing: Option<ReportTiming>,
}

impl<'a> ReportBuilder<'a> {
    pub(crate) fn new(
        profiler: &'a RwLock<Option<Profiler>>,
        timing: Option<ReportTiming>,
    ) -> Self {
        Self { profiler, timing }
    }

    /// Build an `UnresolvedReport`
    pub fn build_unresolved(&self) -> Result<UnresolvedReport> {
        let mut hash_map = HashMap::new();

        let state = self.profiler.read();
        let profiler = state.as_ref().ok_or(Error::NotRunning)?;
        if profiler.write_failed {
            return Err(std::io::Error::other("could not save CPU samples").into());
        }
        for entry in profiler.data.try_iter()? {
            *hash_map.entry(entry.item).or_default() += entry.count;
        }
        Ok(UnresolvedReport {
            data: hash_map,
            timing: self.timing.clone().ok_or(Error::NotRunning)?,
        })
    }
}
