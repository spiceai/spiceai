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

//! Type-safe object storage with optimistic concurrency control (OCC).
//!
//! This crate provides a typed wrapper around [`object_store::ObjectStore`] that uses
//! conditional writes (ETags/If-Match headers) to detect concurrent modifications,
//! and the primitives every feature that keeps shared state in object storage
//! builds on:
//!
//! - [`conditional_put`]: a conditional write that never degrades into an
//!   unconditional one.
//! - [`retry_on_conflict`]: a bounded, jittered compare-and-swap loop.
//! - [`probe_conditional_writes`]: detects a store that ignores write conditions.
//! - [`LocalConditionalPut`]: conditional writes for a local directory.
//! - [`is_transient_object_store_failure`]: tells a store that could not be reached
//!   from one that refused.
//! - [`lease`]: which process holds a piece of shared state, when that holder
//!   counts as gone, and the generation that fences out a former holder.
//! - [`cleanup`]: the schedule and age rules of state cleanup.
//! - [`unfinished_uploads`]: lists and aborts the multipart uploads a stopped
//!   writer left, which no listing shows.

mod capabilities;
pub mod cleanup;
mod conditional;
mod failure;
pub mod headlog;
mod immutable;
pub mod lease;
pub mod local_conditional_put;
mod retry;
mod state;
pub mod store;
pub mod unfinished_uploads;
pub mod wal;

use snafu::Snafu;

pub use capabilities::{
    ConditionalWriteSupport, Enforcement, is_probe_object, probe_conditional_writes,
    probe_conditional_writes_with_error,
};
pub use conditional::{ConditionalWriteError, Expected, conditional_put, refused_as_conflict};
pub use failure::{is_caused_by, is_transient_object_store_failure};
pub use immutable::put_immutable;
pub use local_conditional_put::LocalConditionalPut;
pub use object_store::UpdateVersion;
pub use retry::{Attempt, ConflictRetry, RetryOnConflictError, retry_on_conflict};
pub use state::{Change, InsertResult, ModifyError, ObjectState, UpdateResult};
pub use unfinished_uploads::{UnfinishedUpload, UnfinishedUploads};

/// Errors that can occur during object state operations.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("Failed to serialize object for key {key}: {source}"))]
    Serialization {
        key: String,
        source: serde_json::Error,
    },

    #[snafu(display("Failed to deserialize object for key {key}: {source}"))]
    Deserialization {
        key: String,
        source: serde_json::Error,
    },

    #[snafu(display("Object store operation '{operation}' failed for key {key}: {source}"))]
    ObjectStore {
        key: String,
        operation: &'static str,
        source: object_store::Error,
    },
    #[snafu(display("Failed to write the object for key {key}: {source}"))]
    ConditionalWrite {
        key: String,
        source: Box<ConditionalWriteError>,
    },

    #[snafu(display(
        "The object store reported neither an ETag nor a version for key {key}, so it cannot be updated conditionally"
    ))]
    Unversioned { key: String },
}

impl Error {
    /// Convert this error into an `object_store::Error`, by either retrieving the internal
    /// `object_store::Error`, or providing a generic error.
    #[must_use]
    pub fn into_object_store(self, store: &'static str) -> object_store::Error {
        match self {
            Error::Deserialization { source, .. } | Error::Serialization { source, .. } => {
                object_store::Error::Generic {
                    store,
                    source: Box::new(source),
                }
            }
            Error::ObjectStore { source, .. } => source,
            Error::ConditionalWrite { .. } | Error::Unversioned { .. } => {
                object_store::Error::Generic {
                    store,
                    source: Box::new(self),
                }
            }
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
