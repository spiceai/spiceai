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

//! Detects whether a store enforces conditional writes.
//!
//! Shared state is safe only if the store refuses a write whose condition does
//! not hold. Most stores either enforce `If-None-Match`/`If-Match` or reject
//! them outright, which [`crate::conditional_put`] reports. The dangerous case
//! is a store that accepts the headers and ignores them: every conditional
//! write then succeeds, and concurrent writers silently overwrite each other.
//! Nothing short of trying tells that case apart, so [`probe_conditional_writes`]
//! makes one throwaway object and checks that the store refuses a duplicate
//! create and an update at a stale version.

use object_store::client::{HttpError, HttpErrorKind};
use object_store::path::Path;
use object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion,
};

/// Whether a store enforces one kind of conditional write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Enforcement {
    /// The store refuses a write whose condition does not hold.
    Enforced,
    /// The store accepted a write whose condition did not hold: it ignores
    /// the condition, so concurrent writers overwrite each other.
    Ignored,
    /// The store rejects this kind of conditional write.
    Unsupported,
    /// The probe could not tell, for example because it lacked permission to
    /// write its probe object. Carries the reason.
    Unknown(String),
}

/// What [`probe_conditional_writes`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionalWriteSupport {
    /// Create-if-absent (`If-None-Match: *`).
    pub create: Enforcement,
    /// Update-at-version (`If-Match`).
    pub update: Enforcement,
}

impl ConditionalWriteSupport {
    /// Both kinds of conditional write are enforced.
    #[must_use]
    pub fn is_enforced(&self) -> bool {
        self.create == Enforcement::Enforced && self.update == Enforcement::Enforced
    }

    /// The store was seen accepting a write whose condition did not hold.
    #[must_use]
    pub fn ignores_conditions(&self) -> bool {
        self.create == Enforcement::Ignored || self.update == Enforcement::Ignored
    }

    /// The probe told, for both kinds of conditional write, whether the store
    /// enforces, ignores or rejects the condition.
    #[must_use]
    pub fn is_conclusive(&self) -> bool {
        !matches!(self.create, Enforcement::Unknown(_))
            && !matches!(self.update, Enforcement::Unknown(_))
    }

    /// Why the probe could not tell, or `None` when it told for both kinds of
    /// conditional write. Names the first kind left [`Enforcement::Unknown`].
    #[must_use]
    pub fn inconclusive_reason(&self) -> Option<&str> {
        [&self.create, &self.update]
            .into_iter()
            .find_map(|enforcement| match enforcement {
                Enforcement::Unknown(reason) => Some(reason.as_str()),
                Enforcement::Enforced | Enforcement::Ignored | Enforcement::Unsupported => None,
            })
    }

    /// Why shared state must not be kept in this store, worded to follow "the
    /// store …", or `None` when the probe found nothing that rules it out.
    #[must_use]
    pub fn refusal_reason(&self) -> Option<&'static str> {
        if self.ignores_conditions() {
            Some("accepted a write whose If-None-Match or If-Match condition did not hold")
        } else if self.create == Enforcement::Unsupported || self.update == Enforcement::Unsupported
        {
            Some("does not support conditional writes")
        } else {
            None
        }
    }
}

/// The start of the name of the object [`probe_conditional_writes`] writes.
const PROBE_OBJECT_PREFIX: &str = ".spice-conditional-write-probe-";

/// Whether `path` names an object [`probe_conditional_writes`] writes. The probe
/// expects some of its writes to be refused, so their refusals are not conflicts
/// with another writer.
#[must_use]
pub fn is_probe_object(path: &Path) -> bool {
    path.filename()
        .is_some_and(|name| name.starts_with(PROBE_OBJECT_PREFIX))
}

/// Probes `store` by writing, rewriting and deleting one object under
/// `prefix`, named `.spice-conditional-write-probe-<uuid>`.
///
/// Makes seven requests to a store that enforces both kinds of conditional write:
/// four writes, a read after each refused one, and the delete. A write whose
/// connection is cut is sent again. The probe object is deleted before returning; a
/// failed delete leaves one small object behind and does not change the result.
pub async fn probe_conditional_writes(
    store: &dyn ObjectStore,
    prefix: &Path,
) -> ConditionalWriteSupport {
    probe_conditional_writes_with_error(store, prefix).await.0
}

/// Like [`probe_conditional_writes`], retaining the store error behind
/// [`ConditionalWriteSupport::inconclusive_reason`] for callers that classify it.
pub async fn probe_conditional_writes_with_error(
    store: &dyn ObjectStore,
    prefix: &Path,
) -> (ConditionalWriteSupport, Option<ObjectStoreError>) {
    let location = prefix.clone().join(format!(
        "{PROBE_OBJECT_PREFIX}{}",
        uuid::Uuid::now_v7().simple()
    ));
    let support = run_probe(store, &location).await;
    if let Err(err) = store.delete(&location).await
        && !matches!(err, ObjectStoreError::NotFound { .. })
    {
        tracing::debug!("Failed to delete the conditional-write probe object {location}: {err}");
    }
    support
}

async fn run_probe(
    store: &dyn ObjectStore,
    location: &Path,
) -> (ConditionalWriteSupport, Option<ObjectStoreError>) {
    let failed_create = |err: ObjectStoreError| {
        let reason = Enforcement::Unknown(format!("could not write a probe object: {err}"));
        (
            ConditionalWriteSupport {
                create: reason.clone(),
                update: reason,
            },
            Some(err),
        )
    };

    // 1. Create the probe object. Only a store that reports it cannot create
    //    conditionally at all falls back to a plain write, so the update
    //    check still has an object to work with.
    let (first, create_supported) = match put(store, location, "probe-1", PutMode::Create).await {
        Ok(version) => (version, true),
        Err(NotWritten::Unsupported(err)) => {
            tracing::debug!("Conditional create is unsupported at {location}: {err}");
            match put(store, location, "probe-1", PutMode::Overwrite).await {
                Ok(version) => (version, false),
                Err(failure) => return failed_create(failure.into_error()),
            }
        }
        Err(failure) => return failed_create(failure.into_error()),
    };

    // Match inconclusive_reason's order when both requests fail.
    let mut first_error = None;
    let mut unknown = |operation: &str, err: ObjectStoreError| {
        let reason = Enforcement::Unknown(format!("{operation}: {err}"));
        first_error.get_or_insert(err);
        reason
    };

    // 2. A second create of the same object must be refused. A store that
    //    accepts it has moved the object to the version it returns.
    let (create, current) = if create_supported {
        match put(store, location, "probe-2", PutMode::Create).await {
            Err(NotWritten::Refused(_)) => (Enforcement::Enforced, first),
            Ok(version) => (Enforcement::Ignored, version),
            Err(NotWritten::Unsupported(_)) => (Enforcement::Unsupported, first),
            Err(NotWritten::Unknown(err)) => {
                (unknown("a duplicate create failed with", err), first)
            }
        }
    } else {
        (Enforcement::Unsupported, first)
    };

    // 3. An update at the current version must land, and 4. repeating it, now
    //    at a stale version, must be refused.
    let update = match put(store, location, "probe-3", PutMode::Update(current.clone())).await {
        Ok(_) => match put(store, location, "probe-4", PutMode::Update(current)).await {
            Err(NotWritten::Refused(ObjectStoreError::Precondition { .. })) => {
                Enforcement::Enforced
            }
            Ok(_) => Enforcement::Ignored,
            Err(failure) => unknown("a stale update failed with", failure.into_error()),
        },
        Err(NotWritten::Unsupported(_)) => Enforcement::Unsupported,
        Err(failure) => unknown(
            "an update at the current version failed with",
            failure.into_error(),
        ),
    };

    (ConditionalWriteSupport { create, update }, first_error)
}

/// How many times the probe sends a request again after its connection was cut. Each
/// cut takes one dead connection out of the client's pool, which can hold one for
/// every request that ran side by side, as when many datasets open at once.
const RESENDS: usize = 32;

/// How long after its first request [`landed`] may still start another. The client
/// resends a cut read by itself, so one request here can take several of its own.
const READ_BACK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Why no copy of a [`put`] is known to have landed.
enum NotWritten {
    /// The store refused the write because its condition did not hold.
    Refused(ObjectStoreError),
    /// The store rejects this kind of write.
    Unsupported(ObjectStoreError),
    /// Whether a copy landed is unknown: the write failed, or the read that would tell
    /// did, whose error says nothing about the write whatever its kind.
    Unknown(ObjectStoreError),
}

impl NotWritten {
    fn into_error(self) -> ObjectStoreError {
        match self {
            Self::Refused(err) | Self::Unsupported(err) | Self::Unknown(err) => err,
        }
    }
}

/// Writes `body` to the probe object, sending it again when the connection is cut
/// before the store answers. Succeeds when any copy landed.
///
/// Some stores (`MinIO`) close the connection after refusing a write without saying
/// so, and the probe's own refused writes come right before its other writes. The
/// client does not send a conditional write again by itself, because the lost one
/// may have been applied. The probe can, because nothing else writes its object and
/// each step writes its own `body`. Starting the whole probe over instead would meet
/// the same closed connection after its next refused write.
async fn put(
    store: &dyn ObjectStore,
    location: &Path,
    body: &'static str,
    mode: PutMode,
) -> Result<UpdateVersion, NotWritten> {
    let mut resends = 0;
    loop {
        let result = store
            .put_opts(location, body.into(), PutOptions::from(mode.clone()))
            .await
            .map(UpdateVersion::from);
        match result {
            Err(err) if resends < RESENDS && connection_was_cut(&err) => {
                resends += 1;
                tracing::debug!(
                    "Sending a conditional-write probe of {location} again ({resends} of {RESENDS}): {err}"
                );
            }
            // An earlier copy, sent here or by the client after a server error, may have
            // landed and moved the object on, which is what refused this one.
            Err(
                err @ (ObjectStoreError::AlreadyExists { .. }
                | ObjectStoreError::Precondition { .. }),
            ) => {
                return match landed(store, location, body).await {
                    Ok(Some(version)) => Ok(version),
                    Ok(None) => Err(NotWritten::Refused(err)),
                    // With no object there, no copy landed, and nothing explains the
                    // refusal.
                    Err(ObjectStoreError::NotFound { .. }) => Err(NotWritten::Unknown(err)),
                    Err(err) => Err(NotWritten::Unknown(err)),
                };
            }
            Err(
                err @ (ObjectStoreError::NotSupported { .. }
                | ObjectStoreError::NotImplemented { .. }),
            ) => return Err(NotWritten::Unsupported(err)),
            Err(err) => return Err(NotWritten::Unknown(err)),
            Ok(version) => return Ok(version),
        }
    }
}

/// The version the probe object is at if it holds `body`, or `None` if it holds what
/// another step wrote. The client resends a read by itself, but it can give up before
/// the pool is out of dead connections.
async fn landed(
    store: &dyn ObjectStore,
    location: &Path,
    body: &str,
) -> Result<Option<UpdateVersion>, ObjectStoreError> {
    let read = || async {
        let object = store.get(location).await?;
        let version = UpdateVersion {
            e_tag: object.meta.e_tag.clone(),
            version: object.meta.version.clone(),
        };
        Ok((object.bytes().await? == body.as_bytes()).then_some(version))
    };
    let started = tokio::time::Instant::now();
    let mut resends = 0;
    loop {
        match read().await {
            Err(err)
                if resends < RESENDS
                    && started.elapsed() < READ_BACK_WAIT
                    && connection_was_cut(&err) =>
            {
                resends += 1;
                tracing::debug!(
                    "Reading the conditional-write probe {location} again ({resends} of {RESENDS}): {err}"
                );
            }
            result => return result,
        }
    }
}

/// Whether the connection was cut before the store answered, which leaves unknown
/// whether the store applied the request.
fn connection_was_cut(err: &ObjectStoreError) -> bool {
    std::iter::successors(Some(err as &dyn std::error::Error), |err| err.source())
        .find_map(|err| err.downcast_ref::<HttpError>())
        .is_some_and(|err| err.kind() == HttpErrorKind::Interrupted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutPayload, PutResult, RenameOptions,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn prefix() -> Path {
        Path::from("state")
    }

    async fn assert_probe_leaves_nothing(store: &dyn ObjectStore) {
        use futures::TryStreamExt;
        let listed: Vec<_> = store
            .list(Some(&prefix()))
            .try_collect()
            .await
            .expect("list");
        assert!(listed.is_empty(), "probe object left behind: {listed:?}");
    }

    #[tokio::test]
    async fn in_memory_enforces_both() {
        let store = InMemory::new();
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert!(support.is_enforced(), "{support:?}");
        assert_probe_leaves_nothing(&store).await;
    }

    #[tokio::test]
    async fn local_conditional_put_enforces_both() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = crate::LocalConditionalPut::new(dir.path()).expect("store");
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert!(support.is_enforced(), "{support:?}");
    }

    #[tokio::test]
    async fn plain_local_filesystem_cannot_update() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store =
            object_store::local::LocalFileSystem::new_with_prefix(dir.path()).expect("local fs");
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert_eq!(support.create, Enforcement::Enforced, "{support:?}");
        assert_eq!(support.update, Enforcement::Unsupported, "{support:?}");
        assert!(!support.is_enforced());
    }

    /// What happened to a put whose answer did not reach the probe.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Cut {
        /// The store never saw it.
        Lost,
        /// The store answered it, and the answer was lost.
        Answered,
        /// The store answered it with a server error after applying it, so the client
        /// sent it again itself and got a refusal.
        ResentByClient,
    }

    /// A store that can cut the connection under chosen puts, and that can accept
    /// `If-None-Match`/`If-Match` and ignore them, the S3-compatible failure the
    /// probe exists to catch.
    #[derive(Debug, Default)]
    struct FaultyStore {
        inner: InMemory,
        ignores_conditions: bool,
        /// Refuses every update, at whatever version, as if it were stale.
        refuses_updates: bool,
        /// Refuses every create, as if the object existed.
        refuses_creates: bool,
        /// The put accepted whatever its condition, by its number from 1.
        ignores_condition_of: Option<usize>,
        /// The read that fails, by its number from 1, and its error.
        failing_read: Option<(usize, fn() -> ObjectStoreError)>,
        /// How long each read takes before its connection is cut.
        cut_reads_after: Option<Duration>,
        reads: AtomicUsize,
        /// The puts whose connection is cut, by their number from 1.
        cuts: Vec<(usize, Cut)>,
        puts: AtomicUsize,
    }

    impl std::fmt::Display for FaultyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultyStore")
        }
    }

    fn cut_connection() -> ObjectStoreError {
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        ObjectStoreError::Generic {
            store: "S3",
            source: Box::new(HttpError::new(HttpErrorKind::Interrupted, reset)),
        }
    }

    #[async_trait]
    impl ObjectStore for FaultyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            let number = self.puts.fetch_add(1, Ordering::SeqCst) + 1;
            let cut = self
                .cuts
                .iter()
                .find_map(|(put, cut)| (*put == number).then_some(*cut));
            if cut == Some(Cut::Lost) {
                return Err(cut_connection());
            }
            if (self.refuses_updates && matches!(opts.mode, PutMode::Update(_)))
                || (self.refuses_creates && opts.mode == PutMode::Create)
            {
                return match cut {
                    Some(_) => Err(cut_connection()),
                    None => Err(ObjectStoreError::Precondition {
                        path: location.to_string(),
                        source: "refused".into(),
                    }),
                };
            }
            let opts = if self.ignores_conditions || self.ignores_condition_of == Some(number) {
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..opts
                }
            } else {
                opts
            };
            let result = self.inner.put_opts(location, payload, opts).await;
            match cut {
                None => result,
                Some(Cut::ResentByClient) => Err(ObjectStoreError::Precondition {
                    path: location.to_string(),
                    source: "412 Precondition Failed".into(),
                }),
                Some(Cut::Lost | Cut::Answered) => Err(cut_connection()),
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let number = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(wait) = self.cut_reads_after {
                tokio::time::sleep(wait).await;
                return Err(cut_connection());
            }
            if let Some((failing, error)) = self.failing_read
                && failing == number
            {
                return Err(error());
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn a_store_that_ignores_conditions_is_caught() {
        let store = FaultyStore {
            ignores_conditions: true,
            ..FaultyStore::default()
        };
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert_eq!(support.create, Enforcement::Ignored, "{support:?}");
        assert_eq!(support.update, Enforcement::Ignored, "{support:?}");
        assert!(support.ignores_conditions());
        assert!(!support.is_enforced());
    }

    /// Whichever of the probe's writes loses its answer, and whether or not the store
    /// had applied it, the probe finds what it finds when every answer arrives.
    #[tokio::test]
    async fn a_cut_connection_does_not_change_the_result() {
        for ignores_conditions in [false, true] {
            let expected = if ignores_conditions {
                Enforcement::Ignored
            } else {
                Enforcement::Enforced
            };
            for put in 1..=4 {
                for (cut, puts) in [(Cut::Lost, 5), (Cut::Answered, 5), (Cut::ResentByClient, 4)] {
                    let store = FaultyStore {
                        ignores_conditions,
                        cuts: vec![(put, cut)],
                        ..FaultyStore::default()
                    };
                    let (support, error) =
                        probe_conditional_writes_with_error(&store, &prefix()).await;
                    let case = format!("put {put} {cut:?}, ignores {ignores_conditions}");
                    assert_eq!(support.create, expected, "{case}");
                    assert_eq!(support.update, expected, "{case}");
                    assert!(error.is_none(), "{case}: {error:?}");
                    assert_eq!(store.puts.load(Ordering::SeqCst), puts, "{case}");
                    assert_probe_leaves_nothing(&store).await;
                }
            }
        }
    }

    /// A store that keeps cutting the connection leaves the probe unable to tell,
    /// after a bounded number of requests and with the store's error.
    #[tokio::test]
    async fn a_connection_cut_every_time_is_inconclusive() {
        let store = FaultyStore {
            cuts: (3..=100).map(|put| (put, Cut::Lost)).collect(),
            ..FaultyStore::default()
        };
        let (support, error) = probe_conditional_writes_with_error(&store, &prefix()).await;
        assert_eq!(support.create, Enforcement::Enforced, "{support:?}");
        assert!(
            matches!(support.update, Enforcement::Unknown(_)),
            "{support:?}"
        );
        assert!(error.as_ref().is_some_and(connection_was_cut), "{error:?}");
        assert_eq!(store.puts.load(Ordering::SeqCst), 2 + 1 + RESENDS);
    }

    /// The client resends a read over and over before it reports the connection cut, so
    /// a store that cuts every read is given up on after a time, not a number of reads.
    #[tokio::test(start_paused = true)]
    async fn reads_cut_every_time_are_given_up_on_in_time() {
        for (wait, reads) in [(Duration::from_secs(20), 2), (Duration::ZERO, 1 + RESENDS)] {
            let store = FaultyStore {
                cut_reads_after: Some(wait),
                ..FaultyStore::default()
            };
            let (support, error) = probe_conditional_writes_with_error(&store, &prefix()).await;
            assert!(
                matches!(support.create, Enforcement::Unknown(_)),
                "{support:?}"
            );
            assert!(error.as_ref().is_some_and(connection_was_cut), "{error:?}");
            // Two refused writes are read back.
            assert_eq!(store.reads.load(Ordering::SeqCst), 2 * reads, "{wait:?}");
        }
    }

    /// A refusal of a write that was sent again proves nothing when no earlier copy
    /// landed: the store refuses updates it should accept.
    #[tokio::test]
    async fn a_refused_resend_that_never_landed_is_not_enforcement() {
        let store = FaultyStore {
            refuses_updates: true,
            cuts: vec![(3, Cut::Lost)],
            ..FaultyStore::default()
        };
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert_eq!(support.create, Enforcement::Enforced, "{support:?}");
        assert!(
            matches!(support.update, Enforcement::Unknown(_)),
            "{support:?}"
        );
    }

    /// A store that accepts one write it must refuse is caught although the answer is
    /// lost and the write sent again is refused.
    #[tokio::test]
    async fn an_accepted_write_is_caught_behind_a_refused_resend() {
        for (put, create, update) in [
            (2, Enforcement::Ignored, Enforcement::Enforced),
            (4, Enforcement::Enforced, Enforcement::Ignored),
        ] {
            let store = FaultyStore {
                ignores_condition_of: Some(put),
                cuts: vec![(put, Cut::Answered)],
                ..FaultyStore::default()
            };
            let support = probe_conditional_writes(&store, &prefix()).await;
            assert_eq!(support.create, create, "put {put}: {support:?}");
            assert_eq!(support.update, update, "put {put}: {support:?}");
        }
    }

    /// When the probe cannot read back whether a refused write had landed, it cannot
    /// tell, and reports the read's failure: an outage there is one that trying again
    /// can clear. No failure of the read, whatever its kind, says how the store treats
    /// the write's condition, not even for a store that accepted a stale write.
    #[tokio::test]
    async fn a_failed_read_back_is_inconclusive() {
        let failures: [fn() -> ObjectStoreError; 3] = [
            || ObjectStoreError::Generic {
                store: "S3",
                source: "503 Service Unavailable".into(),
            },
            || ObjectStoreError::Precondition {
                path: "probe".to_string(),
                source: "412 Precondition Failed".into(),
            },
            || ObjectStoreError::NotSupported {
                source: "not supported".into(),
            },
        ];
        // The refused create is read back first, so a later write's read is the second.
        for (put, read) in [(1, 1), (2, 1), (3, 2), (4, 2)] {
            for failure in failures {
                for accepted in [None, Some(put)] {
                    let store = FaultyStore {
                        failing_read: Some((read, failure)),
                        ignores_condition_of: accepted,
                        cuts: vec![(put, Cut::Answered)],
                        ..FaultyStore::default()
                    };
                    let (support, error) =
                        probe_conditional_writes_with_error(&store, &prefix()).await;
                    let case = format!("put {put}, accepted {accepted:?}: {support:?}");
                    let probed = if put <= 2 {
                        &support.create
                    } else {
                        &support.update
                    };
                    assert!(matches!(probed, Enforcement::Unknown(_)), "{case}");
                    assert_eq!(support.refusal_reason(), None, "{case}");
                    assert_eq!(
                        error.map(|error| std::mem::discriminant(&error)),
                        Some(std::mem::discriminant(&failure())),
                        "{case}"
                    );
                }
            }
        }
    }

    /// A stale write that landed is caught even when its answer and the first read of
    /// what refused its resend are both lost.
    #[tokio::test]
    async fn an_accepted_write_is_caught_after_a_cut_read_back() {
        let store = FaultyStore {
            ignores_condition_of: Some(4),
            cuts: vec![(4, Cut::Answered)],
            // The refused create is read back first.
            failing_read: Some((2, cut_connection)),
            ..FaultyStore::default()
        };
        let support = probe_conditional_writes(&store, &prefix()).await;
        assert_eq!(support.create, Enforcement::Enforced, "{support:?}");
        assert_eq!(support.update, Enforcement::Ignored, "{support:?}");
        assert_eq!(store.reads.load(Ordering::SeqCst), 3);
    }

    /// A store that refuses to create the probe object at all is reported with its
    /// refusal, not with the missing object the probe then fails to read back.
    #[tokio::test]
    async fn a_refused_first_create_keeps_the_refusal() {
        let store = FaultyStore {
            refuses_creates: true,
            ..FaultyStore::default()
        };
        let (support, error) = probe_conditional_writes_with_error(&store, &prefix()).await;
        assert!(
            matches!(support.create, Enforcement::Unknown(_)),
            "{support:?}"
        );
        assert!(
            matches!(error, Some(ObjectStoreError::Precondition { .. })),
            "{error:?}"
        );
    }

    /// A partial probe that already saw Ignored or Unsupported is enough to refuse the
    /// store, even when the other check is still Unknown. Callers that cache only
    /// `is_conclusive()` would keep re-probing; they must also cache when
    /// `refusal_reason()` is set.
    #[test]
    fn a_partial_refusal_is_cacheable_even_when_inconclusive() {
        let ignored_unknown = ConditionalWriteSupport {
            create: Enforcement::Ignored,
            update: Enforcement::Unknown("update not tried".into()),
        };
        assert!(!ignored_unknown.is_conclusive(), "{ignored_unknown:?}");
        assert_eq!(
            ignored_unknown.refusal_reason(),
            Some("accepted a write whose If-None-Match or If-Match condition did not hold"),
            "{ignored_unknown:?}"
        );

        let unsupported_unknown = ConditionalWriteSupport {
            create: Enforcement::Unsupported,
            update: Enforcement::Unknown("update not tried".into()),
        };
        assert!(
            !unsupported_unknown.is_conclusive(),
            "{unsupported_unknown:?}"
        );
        assert_eq!(
            unsupported_unknown.refusal_reason(),
            Some("does not support conditional writes"),
            "{unsupported_unknown:?}"
        );

        let unknown_unknown = ConditionalWriteSupport {
            create: Enforcement::Unknown("create failed".into()),
            update: Enforcement::Unknown("update not tried".into()),
        };
        assert!(!unknown_unknown.is_conclusive(), "{unknown_unknown:?}");
        assert!(
            unknown_unknown.refusal_reason().is_none(),
            "genuinely unknown must keep retrying: {unknown_unknown:?}"
        );
    }
}
