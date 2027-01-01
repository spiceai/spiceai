// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::LazyLock;
use vortex::VortexSessionDefault;
use vortex::error::VortexResult;
use vortex::session::VortexSession;

/// Shared by scalar conversions and the cast probes that run without a scan session.
static CONVERSION_SESSION: LazyLock<VortexSession> = LazyLock::new(VortexSession::default);

#[cfg(test)]
mod cast_stats;
pub(crate) mod exprs;
mod scalars;
pub(crate) mod schema;
mod struct_pruning;

/// First-party trait for implementing conversion from `DataFusion` types to Vortex types.
pub(crate) trait FromDataFusion<D: ?Sized>: Sized {
    fn from_df(df: &D) -> VortexResult<Self>;
}

/// First-party trait for implementing conversion from Vortex to `DataFusion` types.
pub(crate) trait TryToDataFusion<D> {
    fn try_to_df(&self) -> VortexResult<D>;
}
