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

//! The startup check of a `runtime.state` location.
//!
//! Instances that share a location are safe only if its store refuses a write
//! whose condition does not hold. Every instance with `runtime.state` runs
//! [`check_location`] at startup, and the location's writers wait in
//! [`StateLocationCheck::guard`] until it has passed.

use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, UpdateVersion,
};
use object_store_occ::{Enforcement, probe_conditional_writes_with_error};
use serde::{Deserialize, Serialize};
use snafu::prelude::*;
use tokio::sync::watch;

use crate::{StateFeature, canonical_location};

/// The version of the layout Spice writes in a state location. `_spice/format.json`
/// and the `format-version` of every snapshot `metadata.json` carry this number.
pub const FORMAT_VERSION: u32 = 1;

/// The object in a `runtime.state` location's `_spice/` folder that records its
/// [`FORMAT_VERSION`].
pub const FORMAT_FILE: &str = "format.json";

const MAX_FORMAT_WRITE_ATTEMPTS: usize = 3;

pub const RUNTIME_STATE_DOCS: &str =
    "https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";

const SAFE_STORES: &str = "Use a store that enforces conditional writes (Amazon S3, Azure Blob Storage, Google Cloud Storage, or a local directory).";

#[derive(Debug, Serialize, Deserialize)]
struct FormatRecord {
    #[serde(rename = "format-version")]
    format_version: u32,
    #[serde(
        default,
        deserialize_with = "deserialize_location",
        skip_serializing_if = "Option::is_none"
    )]
    location: Option<String>,
}

fn deserialize_location<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateLocationRole {
    Writer,
    ReadReplica { recorded_address: Arc<str> },
}

/// Why a `runtime.state` location did not pass its startup check.
#[derive(Debug, Snafu)]
pub enum CheckError {
    #[snafu(display(
        "Shared state location '{location}' accepted a write whose {condition} condition did not hold, so instances sharing it could overwrite each other's state. {SAFE_STORES} See: {RUNTIME_STATE_DOCS}"
    ))]
    ConditionsIgnored {
        location: String,
        condition: &'static str,
    },

    #[snafu(display(
        "Shared state location '{location}' does not support conditional writes, so instances sharing it could overwrite each other's state. {SAFE_STORES} See: {RUNTIME_STATE_DOCS}"
    ))]
    ConditionsUnsupported { location: String },

    #[snafu(display(
        "Shared state location '{location}' has format version {version}, and this version of Spice supports up to version {FORMAT_VERSION}. Upgrade Spice to a version that supports state format version {version}. See: {RUNTIME_STATE_DOCS}"
    ))]
    NewerFormat { location: String, version: u32 },

    #[snafu(display(
        "Shared state location '{location}' has an invalid '{path}', which must hold {{\"format-version\": {FORMAT_VERSION}}}: {source}. See: {RUNTIME_STATE_DOCS}"
    ))]
    InvalidFormatFile {
        location: String,
        path: Path,
        source: serde_json::Error,
    },

    #[snafu(display("{source}. See: {RUNTIME_STATE_DOCS}"))]
    InvalidLocation {
        #[snafu(source(from(crate::Error, Box::new)))]
        source: Box<crate::Error>,
    },

    /// The check could not finish, for example because the store refused a
    /// request or could not be reached. Running it again can pass.
    #[snafu(display("{cause}"))]
    Unfinished { cause: String },

    /// Keep the operation in the startup diagnostic and the store's answer for datasets.
    #[snafu(display("{cause}"))]
    Store {
        cause: String,
        source: Arc<ObjectStoreError>,
    },
}

impl CheckError {
    /// Whether running the check again can pass.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unfinished { .. } | Self::Store { .. })
    }

    fn store(cause: String, source: ObjectStoreError) -> Self {
        Self::Store {
            cause,
            source: Arc::new(source),
        }
    }

    #[must_use]
    pub fn unfinished(cause: impl Into<String>) -> Self {
        Self::Unfinished {
            cause: cause.into(),
        }
    }
}

/// Identifies a copy of another state location before probing for write access.
///
/// Writers must pass the conditional-write probe before creating or upgrading
/// the format file. If another writer publishes it first, use that record.
///
/// # Errors
///
/// Returns a [retryable error](CheckError::is_retryable) when the check could not finish, and
/// another variant when the location must not be used.
pub async fn check_location(
    store: &dyn ObjectStore,
    prefix: &Path,
    location: &str,
) -> Result<StateLocationRole, CheckError> {
    let address = canonical_location(location).context(InvalidLocationSnafu)?;
    let format_path = prefix.clone().join(FORMAT_FILE);
    let mut probed = false;
    for _ in 0..MAX_FORMAT_WRITE_ATTEMPTS {
        let existing = if let Some((bytes, version)) = read_format_file(store, &format_path).await?
        {
            let record = decode_format(&bytes, &format_path, location)?;
            validate_version(record.format_version, location)?;
            if let Some(recorded) = &record.location {
                if !canonical_location(recorded).is_ok_and(|canonical| canonical == *recorded) {
                    return Err(CheckError::InvalidFormatFile {
                        location: location.to_string(),
                        path: format_path,
                        source: serde::de::Error::custom(
                            "expected 'location' to be a canonical state location address",
                        ),
                    });
                }
                if *recorded != address {
                    return Ok(StateLocationRole::ReadReplica {
                        recorded_address: recorded.as_str().into(),
                    });
                }
            }
            Some((record, bytes, version))
        } else {
            None
        };

        if !probed {
            check_conditional_writes(store, prefix, location).await?;
            probed = true;
        }

        let (payload, mode) = match existing {
            Some((record, bytes, version)) => {
                if record.location.is_some() {
                    return Ok(StateLocationRole::Writer);
                }
                // A conditional update must name the version from the read.
                ensure!(
                    version.e_tag.is_some() || version.version.is_some(),
                    UnfinishedSnafu {
                        cause: format!(
                            "could not update '{format_path}': the store returned no version for the format file"
                        ),
                    }
                );
                (
                    add_format_address(&bytes, &address, &format_path)?,
                    PutMode::Update(version),
                )
            }
            None => (
                encode_format(
                    &FormatRecord {
                        format_version: FORMAT_VERSION,
                        location: Some(address.clone()),
                    },
                    &format_path,
                )?,
                PutMode::Create,
            ),
        };
        let updating = matches!(mode, PutMode::Update(_));
        let result = store
            .put_opts(&format_path, payload, PutOptions::from(mode))
            .await;
        match result {
            Ok(_) => return Ok(StateLocationRole::Writer),
            Err(ObjectStoreError::AlreadyExists { .. } | ObjectStoreError::Precondition { .. }) => {
            }
            Err(ObjectStoreError::NotFound { .. }) if updating => {}
            Err(err) => {
                let action = if updating { "update" } else { "create" };
                return Err(CheckError::store(
                    format!("could not {action} '{format_path}': {err}"),
                    err,
                ));
            }
        }
    }
    Err(CheckError::unfinished(format!(
        "could not write '{format_path}': the conditional write kept conflicting"
    )))
}

async fn check_conditional_writes(
    store: &dyn ObjectStore,
    prefix: &Path,
    location: &str,
) -> Result<(), CheckError> {
    let (support, error) = probe_conditional_writes_with_error(store, prefix).await;
    if support.update == Enforcement::Ignored {
        return ConditionsIgnoredSnafu {
            location,
            condition: "If-Match",
        }
        .fail();
    }
    if support.create == Enforcement::Ignored {
        return ConditionsIgnoredSnafu {
            location,
            condition: "If-None-Match",
        }
        .fail();
    }
    if support.create == Enforcement::Unsupported || support.update == Enforcement::Unsupported {
        return ConditionsUnsupportedSnafu { location }.fail();
    }
    if let Some(reason) = support.inconclusive_reason() {
        return Err(match error {
            Some(error) => CheckError::store(reason.to_owned(), error),
            None => CheckError::unfinished(reason),
        });
    }

    Ok(())
}

async fn read_format_file(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<Option<(Bytes, UpdateVersion)>, CheckError> {
    let result = match store.get(path).await {
        Ok(result) => result,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
        Err(err) => {
            return Err(CheckError::store(
                format!("could not read '{path}': {err}"),
                err,
            ));
        }
    };
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    let bytes = result
        .bytes()
        .await
        .map_err(|err| CheckError::store(format!("could not read '{path}': {err}"), err))?;
    Ok(Some((bytes, version)))
}

fn decode_format(bytes: &[u8], path: &Path, location: &str) -> Result<FormatRecord, CheckError> {
    serde_json::from_slice(bytes)
        .and_then(|record| {
            if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{') {
                Ok(record)
            } else {
                Err(serde::de::Error::custom("expected a JSON object"))
            }
        })
        .context(InvalidFormatFileSnafu {
            location,
            path: path.clone(),
        })
}

fn validate_version(version: u32, location: &str) -> Result<(), CheckError> {
    ensure!(
        version <= FORMAT_VERSION,
        NewerFormatSnafu { location, version }
    );
    Ok(())
}

fn encode_format(record: &FormatRecord, path: &Path) -> Result<PutPayload, CheckError> {
    serde_json::to_vec(record)
        .map(PutPayload::from)
        .map_err(|err| CheckError::unfinished(format!("could not encode '{path}': {err}")))
}

fn add_format_address(bytes: &[u8], address: &str, path: &Path) -> Result<PutPayload, CheckError> {
    let end = bytes
        .iter()
        .rposition(|&byte| byte == b'}')
        .ok_or_else(|| {
            CheckError::unfinished(format!(
                "could not update '{path}': the format file is not a JSON object"
            ))
        })?;
    // Preserve unknown fields, including numbers that cannot round-trip through f64.
    let mut updated = bytes[..end].to_vec();
    updated.extend_from_slice(br#","location":"#);
    serde_json::to_writer(&mut updated, address)
        .map_err(|err| CheckError::unfinished(format!("could not encode '{path}': {err}")))?;
    updated.extend_from_slice(&bytes[end..]);
    Ok(updated.into())
}

/// The latest completed attempt, retained during backoff and the following attempt.
#[derive(Debug, Clone)]
pub enum CheckAttempt {
    Retrying(Arc<CheckError>),
    Passed(StateLocationRole),
    Refused(Arc<str>),
}

/// The outcome of one `runtime.state` location's startup check, and the
/// features that keep state in it.
#[derive(Debug)]
pub struct StateLocationCheck {
    location: String,
    outcome: watch::Sender<Option<CheckAttempt>>,
    features: parking_lot::Mutex<BTreeSet<StateFeature>>,
    guarded: parking_lot::Mutex<BTreeSet<StateFeature>>,
    /// Set once the runtime has declared what its datasets keep in the
    /// location ([`Self::declare`]).
    declared: watch::Sender<bool>,
}

impl StateLocationCheck {
    #[must_use]
    pub fn new(location: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            location: location.into(),
            outcome: watch::Sender::new(None),
            features: parking_lot::Mutex::default(),
            guarded: parking_lot::Mutex::default(),
            declared: watch::Sender::new(false),
        })
    }

    #[must_use]
    pub fn location(&self) -> &str {
        &self.location
    }

    /// Records that `feature` keeps state in the location.
    pub fn record_feature(&self, feature: StateFeature) {
        self.features.lock().insert(feature);
    }

    /// Records the features the runtime's datasets keep in the location,
    /// decided before any of them opens it: a dataset records its own only once
    /// it opens the location, after the check has passed. A passed check
    /// reports its features once this has run ([`Self::wait_declared`]).
    pub fn declare(&self, features: impl IntoIterator<Item = StateFeature>) {
        self.features.lock().extend(features);
        self.declared.send_replace(true);
    }

    /// Waits until [`Self::declare`] has run.
    pub async fn wait_declared(&self) {
        let mut declared = self.declared.subscribe();
        // The sender lives as long as `self`, so the wait ends only once declared.
        let _ = declared.wait_for(|declared| *declared).await;
    }

    /// The features recorded with [`Self::record_feature`], [`Self::declare`]
    /// or [`Self::guard`].
    #[must_use]
    pub fn features(&self) -> Vec<StateFeature> {
        self.features.lock().iter().copied().collect()
    }

    /// The features whose writes wait for the check: those recorded with
    /// [`Self::guard`].
    #[must_use]
    pub fn guarded_features(&self) -> Vec<StateFeature> {
        self.guarded.lock().iter().copied().collect()
    }

    /// Wraps `feature`'s store in the location so that its writes wait until
    /// the check establishes a writer role. Writes fail for replicas and
    /// refused locations. Reads do not wait.
    #[must_use]
    pub fn guard(
        self: &Arc<Self>,
        feature: StateFeature,
        store: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        self.record_feature(feature);
        self.guarded.lock().insert(feature);
        Arc::new(GuardedStore {
            inner: store,
            check: Arc::clone(self),
        })
    }

    pub fn pass(&self, role: StateLocationRole) {
        self.outcome.send_replace(Some(CheckAttempt::Passed(role)));
    }

    pub fn retrying(&self, error: CheckError) {
        self.outcome
            .send_replace(Some(CheckAttempt::Retrying(Arc::new(error))));
    }

    /// Dataset loads retry independently. Only the first attempt can delay a load.
    pub async fn wait_for_attempt(&self) -> CheckAttempt {
        let mut outcome = self.outcome.subscribe();
        loop {
            if let Some(attempt) = outcome.borrow_and_update().as_ref() {
                return attempt.clone();
            }
            if let Err(err) = outcome.changed().await {
                return CheckAttempt::Refused(err.to_string().into());
            }
        }
    }

    /// The role of a location that has passed its check.
    #[must_use]
    pub fn role(&self) -> Option<StateLocationRole> {
        match &*self.outcome.borrow() {
            Some(CheckAttempt::Passed(role)) => Some(role.clone()),
            None | Some(CheckAttempt::Retrying(_) | CheckAttempt::Refused(_)) => None,
        }
    }

    /// Waits for a role or returns the reason the location was refused.
    ///
    /// # Errors
    ///
    /// Returns the refusal message when the location cannot be used.
    pub async fn wait_for_role(&self) -> Result<StateLocationRole, Arc<str>> {
        let mut outcome = self.outcome.subscribe();
        loop {
            match &*outcome.borrow_and_update() {
                Some(CheckAttempt::Passed(role)) => return Ok(role.clone()),
                Some(CheckAttempt::Refused(reason)) => return Err(Arc::clone(reason)),
                None | Some(CheckAttempt::Retrying(_)) => {}
            }
            // The sender is held by self while this future is pending.
            outcome
                .changed()
                .await
                .map_err(|err| Arc::from(err.to_string()))?;
        }
    }

    /// Refuses the location for `reason`: guarded writes fail with it.
    pub fn refuse(&self, reason: impl Into<Arc<str>>) {
        self.outcome
            .send_replace(Some(CheckAttempt::Refused(reason.into())));
    }

    /// Waits until the check has finished. Returns why it refused the
    /// location, or `None` when it passed.
    pub async fn finished(&self) -> Option<Arc<str>> {
        self.wait_for_role().await.err()
    }

    async fn wait_until_writable(&self) -> Result<(), ObjectStoreError> {
        match self.wait_for_role().await {
            Ok(StateLocationRole::Writer) => Ok(()),
            Ok(StateLocationRole::ReadReplica { recorded_address }) => {
                Err(ObjectStoreError::Generic {
                    store: "runtime.state",
                    source: Box::new(GuardError::ReadReplica {
                        recorded_address,
                        configured_address: self.location.clone(),
                    }),
                })
            }
            Err(reason) => Err(ObjectStoreError::Generic {
                store: "runtime.state",
                source: reason.to_string().into(),
            }),
        }
    }
}

#[derive(Debug, Snafu)]
enum GuardError {
    #[snafu(display("{}", replica_write_message(recorded_address, configured_address)))]
    ReadReplica {
        recorded_address: Arc<str>,
        configured_address: String,
    },
}

fn replica_write_message(recorded: &str, configured: &str) -> String {
    format!(
        "this instance is a read replica of '{recorded}' and does not write to the location '{configured}'"
    )
}

/// A store whose writes wait for a [`StateLocationCheck`] to pass.
#[derive(Debug)]
struct GuardedStore {
    inner: Arc<dyn ObjectStore>,
    check: Arc<StateLocationCheck>,
}

impl Display for GuardedStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl ObjectStore for GuardedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        self.check.wait_until_writable().await?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
        self.check.wait_until_writable().await?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, ObjectStoreError> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ObjectStoreError> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
    ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
        let inner = Arc::clone(&self.inner);
        let check = Arc::clone(&self.check);
        futures::stream::once(async move {
            match check.wait_until_writable().await {
                Ok(()) => inner.delete_stream(locations),
                Err(err) => futures::stream::iter([Err(err)]).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, ObjectStoreError> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), ObjectStoreError> {
        self.check.wait_until_writable().await?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<(), ObjectStoreError> {
        self.check.wait_until_writable().await?;
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    const LOCATION: &str = "s3://my-bucket/spice/";

    fn prefix() -> Path {
        Path::from("spice/_spice")
    }

    fn format_path() -> Path {
        prefix().join(FORMAT_FILE)
    }

    async fn put_format(store: &dyn ObjectStore, body: &'static str) {
        store
            .put(&format_path(), body.into())
            .await
            .expect("write format.json");
    }

    async fn format_bytes(store: &dyn ObjectStore) -> Bytes {
        store
            .get(&format_path())
            .await
            .expect("format.json exists")
            .bytes()
            .await
            .expect("read format.json")
    }

    async fn read_format(store: &dyn ObjectStore) -> serde_json::Value {
        serde_json::from_slice(&format_bytes(store).await).expect("format.json is JSON")
    }

    async fn listed(store: &dyn ObjectStore) -> Vec<Path> {
        store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list")
    }

    /// Exercises the startup check against memory with controlled store failures
    /// and concurrent format file writes.
    #[derive(Debug, Default)]
    struct TestStore {
        inner: InMemory,
        ignore_conditions: bool,
        fail_writes: AtomicBool,
        writes: AtomicUsize,
        deletes: AtomicUsize,
        format_reads: AtomicUsize,
        format_modes: parking_lot::Mutex<Vec<PutMode>>,
        format_write_barrier: Option<tokio::sync::Barrier>,
        replace_before_format_write: Option<&'static str>,
        conflict_on_format_update: bool,
    }

    impl Display for TestStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "TestStore")
        }
    }

    impl TestStore {
        fn ignoring_conditions() -> Self {
            Self {
                ignore_conditions: true,
                ..Self::default()
            }
        }

        fn failing_writes() -> Self {
            Self {
                fail_writes: AtomicBool::new(true),
                ..Self::default()
            }
        }

        fn write_error(&self) -> Result<(), ObjectStoreError> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(ObjectStoreError::PermissionDenied {
                    path: String::new(),
                    source: "Access Denied".into(),
                });
            }
            Ok(())
        }
    }

    #[async_trait]
    impl ObjectStore for TestStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult, ObjectStoreError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.write_error()?;
            if *location == format_path() {
                let attempt = {
                    let mut modes = self.format_modes.lock();
                    modes.push(opts.mode.clone());
                    modes.len()
                };
                if self.conflict_on_format_update && matches!(opts.mode, PutMode::Update(_)) {
                    tokio::task::yield_now().await;
                    return Err(ObjectStoreError::Precondition {
                        path: location.to_string(),
                        source: "injected update conflict".into(),
                    });
                }
                if attempt == 1
                    && let Some(body) = self.replace_before_format_write
                {
                    put_format(&self.inner, body).await;
                }
                if attempt <= 2
                    && let Some(barrier) = &self.format_write_barrier
                {
                    barrier.wait().await;
                }
            }
            let opts = if self.ignore_conditions {
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..opts
                }
            } else {
                opts
            };
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
            self.write_error()?;
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> Result<GetResult, ObjectStoreError> {
            if *location == format_path() {
                self.format_reads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
        ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            match self.write_error() {
                Ok(()) => self.inner.delete_stream(locations),
                Err(err) => futures::stream::iter([Err(err)]).boxed(),
            }
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> Result<ListResult, ObjectStoreError> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> Result<(), ObjectStoreError> {
            self.write_error()?;
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn replica_check_does_not_write_or_delete() {
        for fail_writes in [false, true] {
            let store = TestStore::default();
            put_format(
                &store.inner,
                r#"{"format-version":1,"location":"s3://original/spice"}"#,
            )
            .await;
            store.fail_writes.store(fail_writes, Ordering::SeqCst);

            let result = check_location(&store, &prefix(), LOCATION).await;

            assert_eq!(store.writes.load(Ordering::SeqCst), 0);
            assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
            assert_eq!(
                result.expect("the replica passes with read access"),
                StateLocationRole::ReadReplica {
                    recorded_address: "s3://original/spice".into(),
                }
            );
        }
    }

    #[tokio::test]
    async fn creates_format_file_when_missing_and_leaves_only_it() {
        let store = InMemory::new();
        assert_eq!(
            check_location(&store, &prefix(), LOCATION)
                .await
                .expect("an empty location passes"),
            StateLocationRole::Writer,
        );
        assert_eq!(
            format_bytes(&store).await,
            Bytes::from_static(br#"{"format-version":1,"location":"s3://my-bucket/spice"}"#),
        );
        assert_eq!(listed(&store).await, [format_path()]);
    }

    #[tokio::test]
    async fn adds_address_to_the_format_file_version_it_read() {
        let store = TestStore::default();
        put_format(
            &store.inner,
            r#"{"format-version":1,"extra":{"keep":[123456789012345678901234567890,null]}}"#,
        )
        .await;
        let (before, version) = read_format_file(&store.inner, &format_path())
            .await
            .expect("read seeded format file")
            .expect("seeded format file exists");

        assert_eq!(
            check_location(&store, &prefix(), LOCATION)
                .await
                .expect("version 1 passes"),
            StateLocationRole::Writer
        );
        assert_eq!(*store.format_modes.lock(), [PutMode::Update(version)]);
        assert_eq!(
            format_bytes(&store.inner).await,
            Bytes::from_static(br#"{"format-version":1,"extra":{"keep":[123456789012345678901234567890,null]},"location":"s3://my-bucket/spice"}"#)
        );

        assert_eq!(
            serde_json::to_vec(
                &decode_format(&before, &format_path(), LOCATION).expect("legacy file is readable")
            )
            .expect("encode legacy record"),
            Bytes::from_static(br#"{"format-version":1}"#),
        );
    }

    #[tokio::test]
    async fn persistent_format_update_conflicts_return_a_retryable_error() {
        let store = TestStore {
            conflict_on_format_update: true,
            ..TestStore::default()
        };
        let body = r#"{"format-version":1}"#;
        put_format(&store.inner, body).await;

        let err = tokio::time::timeout(
            Duration::from_secs(1),
            check_location(&store, &prefix(), LOCATION),
        )
        .await
        .expect("check must return after bounded format write conflicts")
        .expect_err("persistent conflicts must fail this check attempt");

        assert!(err.is_retryable());
        assert_eq!(
            err.to_string(),
            "could not write 'spice/_spice/format.json': the conditional write kept conflicting"
        );
        assert_eq!(store.format_modes.lock().len(), 3);
        assert_eq!(format_bytes(&store.inner).await, body);
    }

    #[tokio::test]
    async fn format_update_conflict_rereads_and_preserves_the_winners_content() {
        let store = TestStore {
            replace_before_format_write: Some(r#"{"format-version":1,"extra":"concurrent write"}"#),
            ..TestStore::default()
        };
        put_format(&store.inner, r#"{"format-version":1,"extra":"original"}"#).await;

        assert_eq!(
            check_location(&store, &prefix(), LOCATION)
                .await
                .expect("retry the update"),
            StateLocationRole::Writer
        );
        assert_eq!(store.format_reads.load(Ordering::SeqCst), 2);
        assert_eq!(
            read_format(&store.inner).await,
            serde_json::json!({"format-version":1,"location":"s3://my-bucket/spice","extra":"concurrent write"})
        );
    }

    #[tokio::test]
    async fn format_write_conflict_uses_the_winners_address() {
        const WINNER: &str = r#"{"format-version":1,"location":"s3://original/spice","extra":42}"#;
        for existing in [None, Some(r#"{"format-version":1}"#)] {
            let store = TestStore {
                replace_before_format_write: Some(WINNER),
                ..TestStore::default()
            };
            if let Some(existing) = existing {
                put_format(&store.inner, existing).await;
            }

            assert_eq!(
                check_location(&store, &prefix(), LOCATION)
                    .await
                    .expect("the winner names a replica"),
                StateLocationRole::ReadReplica {
                    recorded_address: "s3://original/spice".into()
                }
            );
            assert_eq!(store.format_reads.load(Ordering::SeqCst), 2);
            assert_eq!(format_bytes(&store.inner).await, WINNER);
        }
    }

    #[tokio::test]
    async fn concurrent_checks_write_one_format_file() {
        for existing in [None, Some(r#"{"format-version":1}"#)] {
            let store = TestStore {
                format_write_barrier: Some(tokio::sync::Barrier::new(2)),
                ..TestStore::default()
            };
            if let Some(existing) = existing {
                put_format(&store.inner, existing).await;
            }
            let prefix = prefix();
            let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    check_location(&store, &prefix, LOCATION),
                    check_location(&store, &prefix, LOCATION),
                )
            })
            .await
            .expect("both checks can finish");

            assert_eq!(
                first.expect("first check passes"),
                StateLocationRole::Writer
            );
            assert_eq!(
                second.expect("second check passes"),
                StateLocationRole::Writer
            );
            assert_eq!(store.format_reads.load(Ordering::SeqCst), 3);
            assert_eq!(
                format_bytes(&store.inner).await,
                Bytes::from_static(br#"{"format-version":1,"location":"s3://my-bucket/spice"}"#),
            );
            assert_eq!(listed(&store).await, [format_path()]);
        }
    }

    #[tokio::test]
    async fn a_matching_canonical_address_still_requires_conditional_writes() {
        let store = TestStore::default();
        let body = r#"{"format-version":1,"location":"s3://my-bucket/spice"}"#;
        put_format(&store.inner, body).await;

        assert_eq!(
            check_location(&store, &prefix(), "S3://MY-BUCKET/spice/")
                .await
                .expect("same location"),
            StateLocationRole::Writer
        );
        assert_eq!(format_bytes(&store.inner).await, body);
        assert!(store.format_modes.lock().is_empty());

        store.fail_writes.store(true, Ordering::SeqCst);
        let err = check_location(&store, &prefix(), "s3://my-bucket/spice")
            .await
            .expect_err("a writer must pass the conditional write probe");
        assert!(err.is_retryable());
        assert!(err.to_string().contains("Access Denied"), "{err}");
    }

    #[tokio::test]
    async fn configured_aliases_match_recorded_canonical_addresses() {
        for (body, configured) in [
            (
                r#"{"format-version":1,"location":"gs://bucket/spice"}"#,
                "gcs://bucket/spice/",
            ),
            (
                r#"{"format-version":1,"location":"abfs://container@account.dfs.core.windows.net/spice"}"#,
                "abfss://container@account.dfs.core.windows.net/spice/",
            ),
        ] {
            let store = TestStore::default();
            put_format(&store.inner, body).await;

            assert_eq!(
                check_location(&store, &prefix(), configured)
                    .await
                    .expect("the alias names the recorded location"),
                StateLocationRole::Writer,
                "{configured}"
            );
            assert_eq!(format_bytes(&store.inner).await, body);
            assert!(store.format_modes.lock().is_empty());
        }
    }

    #[tokio::test]
    async fn unusable_configured_address_is_a_permanent_error() {
        let store = TestStore::default();
        let err = check_location(&store, &prefix(), "not a URL")
            .await
            .expect_err("the configured location has no address");
        assert!(matches!(err, CheckError::InvalidLocation { .. }), "{err}");
        assert!(!err.is_retryable(), "{err}");
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn older_releases_read_a_format_record_with_an_address() {
        #[derive(Deserialize)]
        struct FormatVersion {
            #[serde(rename = "format-version")]
            format_version: u32,
        }

        let record: FormatVersion =
            serde_json::from_str(r#"{"format-version":1,"location":"s3://my-bucket/spice"}"#)
                .expect("a version-only reader accepts unfamiliar fields");
        assert_eq!(record.format_version, 1);
    }

    #[tokio::test]
    async fn refuses_a_newer_format_file_naming_the_upgrade() {
        let store = InMemory::new();
        put_format(&store, r#"{"format-version": 2}"#).await;
        let err = check_location(&store, &prefix(), LOCATION)
            .await
            .expect_err("version 2 is refused");

        assert!(matches!(err, CheckError::NewerFormat { version: 2, .. }));
        assert!(!err.is_retryable());
        assert_eq!(
            err.to_string(),
            format!(
                "Shared state location '{LOCATION}' has format version 2, and this version of Spice supports up to version 1. Upgrade Spice to a version that supports state format version 2. See: {RUNTIME_STATE_DOCS}"
            )
        );
    }

    #[tokio::test]
    async fn refuses_an_invalid_format_file() {
        for body in ["not json", r#"[1,"s3://original/spice"]"#] {
            let store = TestStore::default();
            put_format(&store.inner, body).await;
            let err = check_location(&store, &prefix(), LOCATION)
                .await
                .expect_err("an invalid format.json is refused");
            assert!(matches!(err, CheckError::InvalidFormatFile { .. }));
            assert!(!err.is_retryable());
            assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn refuses_a_noncanonical_recorded_address_without_writing() {
        for body in [
            r#"{"format-version":1,"location":"s3://original/spi\nce"}"#,
            r#"{"format-version":1,"location":"s3://ORIGINAL/spice"}"#,
            r#"{"format-version":1,"location":"not a URL"}"#,
        ] {
            let store = TestStore::default();
            put_format(&store.inner, body).await;

            let err = check_location(&store, &prefix(), LOCATION)
                .await
                .expect_err("a noncanonical recorded address is invalid");
            assert!(matches!(err, CheckError::InvalidFormatFile { .. }), "{err}");
            assert!(!err.is_retryable());
            assert_eq!(store.writes.load(Ordering::SeqCst), 0);
            assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
            assert_eq!(format_bytes(&store.inner).await, body);
        }
    }

    #[tokio::test]
    async fn refuses_a_store_that_ignores_conditions_with_the_spec_error() {
        let store = TestStore::ignoring_conditions();
        let err = check_location(&store, &prefix(), LOCATION)
            .await
            .expect_err("a store that ignores conditions is refused");

        assert!(!err.is_retryable());
        assert_eq!(
            err.to_string(),
            "Shared state location 's3://my-bucket/spice/' accepted a write whose If-Match condition did not hold, so instances sharing it could overwrite each other's state. Use a store that enforces conditional writes (Amazon S3, Azure Blob Storage, Google Cloud Storage, or a local directory). See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate"
        );
        assert!(
            listed(&store).await.is_empty(),
            "no format.json on a refused store"
        );
    }

    #[tokio::test]
    async fn a_store_that_refuses_writes_can_be_checked_again() {
        let store = TestStore::failing_writes();
        let err = check_location(&store, &prefix(), LOCATION)
            .await
            .expect_err("a store without write access cannot be checked");
        assert!(err.is_retryable(), "{err}");
        assert!(err.to_string().contains("Access Denied"), "{err}");

        store.fail_writes.store(false, Ordering::SeqCst);
        check_location(&store, &prefix(), LOCATION)
            .await
            .expect("the check passes once writes are allowed");
        assert_eq!(
            read_format(&store).await,
            serde_json::json!({"format-version":FORMAT_VERSION,"location":"s3://my-bucket/spice"})
        );
    }

    #[tokio::test]
    async fn retrying_check_reports_the_latest_failure_but_keeps_writes_waiting() {
        let check = StateLocationCheck::new(LOCATION);
        let mut role = std::pin::pin!(check.wait_for_role());
        let mut write = std::pin::pin!(check.wait_until_writable());
        let mut attempt = std::pin::pin!(check.wait_for_attempt());
        assert!(futures::poll!(&mut attempt).is_pending());
        assert!(futures::poll!(&mut role).is_pending());
        assert!(futures::poll!(&mut write).is_pending());

        let error = check_location(&TestStore::failing_writes(), &prefix(), LOCATION)
            .await
            .expect_err("the conditional write probe fails");
        check.retrying(error);
        let std::task::Poll::Ready(CheckAttempt::Retrying(error)) = futures::poll!(&mut attempt)
        else {
            panic!("a dataset must see the failed check attempt");
        };
        assert!(matches!(error.as_ref(), CheckError::Store { source, .. }
            if matches!(source.as_ref(), ObjectStoreError::PermissionDenied { .. })));
        check.retrying(CheckError::unfinished("second failure"));
        assert!(
            matches!(futures::poll!(std::pin::pin!(check.wait_for_attempt())),
            std::task::Poll::Ready(CheckAttempt::Retrying(error)) if error.to_string() == "second failure")
        );
        assert_eq!(check.role(), None);
        assert!(futures::poll!(&mut role).is_pending());
        assert!(futures::poll!(&mut write).is_pending());

        let replica = StateLocationRole::ReadReplica {
            recorded_address: "s3://writer/spice".into(),
        };
        check.pass(replica.clone());
        assert_eq!(role.await, Ok(replica.clone()));
        assert!(
            matches!(check.wait_for_attempt().await, CheckAttempt::Passed(role) if role == replica)
        );
        assert!(
            matches!(write.await, Err(ObjectStoreError::Generic { store: "runtime.state", source })
            if matches!(source.downcast_ref(), Some(GuardError::ReadReplica { .. })))
        );
    }

    #[tokio::test]
    async fn guarded_writes_wait_for_the_check_and_reads_do_not() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        inner
            .put(&Path::from("cluster/cluster.json"), "{}".into())
            .await
            .expect("seed");
        let check = StateLocationCheck::new(LOCATION);
        let store = check.guard(StateFeature::Scheduler, Arc::clone(&inner));

        store
            .get(&Path::from("cluster/cluster.json"))
            .await
            .expect("reads do not wait");

        let write = tokio::spawn({
            let store = Arc::clone(&store);
            async move { store.put(&Path::from("cluster/a.json"), "a".into()).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!write.is_finished(), "the write waits for the check");
        assert!(
            matches!(
                inner.head(&Path::from("cluster/a.json")).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "the write has not reached the store"
        );

        check.pass(StateLocationRole::Writer);
        write
            .await
            .expect("join")
            .expect("the write lands once the check passes");
        assert_eq!(check.features(), [StateFeature::Scheduler]);
        assert_eq!(check.guarded_features(), [StateFeature::Scheduler]);
    }

    #[tokio::test]
    async fn replica_guard_refuses_each_mutation_and_allows_reads() {
        let path = Path::from("original");
        let other = Path::from("would-be-copy");
        let inner = Arc::new(InMemory::new());
        inner
            .put(&path, "data".into())
            .await
            .expect("seed original");
        let check = StateLocationCheck::new("s3://copy/spice");
        let store = check.guard(
            StateFeature::Scheduler,
            Arc::clone(&inner) as Arc<dyn ObjectStore>,
        );

        assert_eq!(check.role(), None);
        let recorded_address = Arc::from("s3://original/spice");
        let expected_role = StateLocationRole::ReadReplica { recorded_address };
        let mut wait = std::pin::pin!(check.wait_for_role());
        assert!(futures::poll!(&mut wait).is_pending());
        check.pass(expected_role.clone());
        assert_eq!(check.role(), Some(expected_role.clone()));
        assert_eq!(wait.await, Ok(expected_role));
        assert_eq!(check.finished().await, None);

        let errors = [
            store.put(&path, "changed".into()).await.expect_err("put"),
            store
                .put_opts(&path, "changed".into(), PutOptions::default())
                .await
                .expect_err("put_opts"),
            store
                .put_multipart(&other)
                .await
                .expect_err("put_multipart"),
            store
                .put_multipart_opts(&other, PutMultipartOptions::default())
                .await
                .expect_err("put_multipart_opts"),
            store.copy(&path, &other).await.expect_err("copy"),
            store
                .copy_if_not_exists(&path, &other)
                .await
                .expect_err("copy_if_not_exists"),
            store
                .copy_opts(&path, &other, CopyOptions::default())
                .await
                .expect_err("copy_opts"),
            store.rename(&path, &other).await.expect_err("rename"),
            store
                .rename_if_not_exists(&path, &other)
                .await
                .expect_err("rename_if_not_exists"),
            store
                .rename_opts(&path, &other, RenameOptions::default())
                .await
                .expect_err("rename_opts"),
            store.delete(&path).await.expect_err("delete"),
            store
                .delete_stream(futures::stream::iter([Ok(path.clone())]).boxed())
                .try_collect::<Vec<_>>()
                .await
                .expect_err("delete_stream"),
        ];
        for err in errors {
            let ObjectStoreError::Generic {
                store: "runtime.state",
                source,
            } = err
            else {
                panic!("expected runtime.state error, got {err}");
            };
            assert!(matches!(
                source.downcast_ref(),
                Some(GuardError::ReadReplica { .. })
            ));
            assert_eq!(
                source.to_string(),
                "this instance is a read replica of 's3://original/spice' and does not write to the location 's3://copy/spice'"
            );
        }

        assert_eq!(listed(store.as_ref()).await, std::slice::from_ref(&path));
        assert_eq!(
            store
                .get(&path)
                .await
                .expect("get via guard")
                .bytes()
                .await
                .expect("read seeded bytes"),
            "data"
        );
    }

    #[tokio::test]
    async fn guarded_writes_fail_once_the_check_refuses() {
        let check = StateLocationCheck::new(LOCATION);
        let store = check.guard(StateFeature::RateControl, Arc::new(InMemory::new()));
        check.refuse("the store ignores conditions");

        let err = store
            .put(&Path::from("rate-control/a.json"), "a".into())
            .await
            .expect_err("a refused location takes no writes");
        assert!(err.to_string().contains("the store ignores conditions"));
        let deleted: Vec<_> = store
            .delete_stream(futures::stream::iter([Ok(Path::from("a"))]).boxed())
            .collect()
            .await;
        assert!(matches!(deleted.as_slice(), [Err(_)]));
        assert_eq!(
            check.finished().await.as_deref(),
            Some("the store ignores conditions")
        );
    }
}
