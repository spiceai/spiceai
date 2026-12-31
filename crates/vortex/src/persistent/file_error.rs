// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! A failure to read or write a Vortex file that keeps the error behind it.

use std::error::Error;
use std::fmt::{self, Display, Formatter};

use datafusion_common::DataFusionError;

/// A step of reading or writing one file that failed. It keeps the error behind
/// it as its source, so the reader or writer of the table can tell a store that
/// could not be reached from a file that cannot be used.
#[derive(Debug)]
struct FileError {
    message: String,
    source: Box<dyn Error + Send + Sync>,
}

impl Display for FileError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for FileError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// A failure that says `message`, which names `source` too, and has `source` as
/// its source.
pub(super) fn file_error(
    message: String,
    source: impl Into<Box<dyn Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::External(Box::new(FileError {
        message,
        source: source.into(),
    }))
}
