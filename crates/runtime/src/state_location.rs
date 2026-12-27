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

//! Runs the startup check of `runtime.state.location`.
//!
//! The check retries with backoff until it passes or refuses the location. Until
//! it passes the instance is not ready and writes through the stores that
//! [`StateLocationCheck::guard`] wraps wait. A refusal stops startup:
//! [`crate::Runtime::start_servers`] returns it.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use object_store::path::Path;
use runtime_state_location::{
    CheckError, StateFeature, StateLocationCheck, StateLocationRole, build_object_store,
    check_location,
};
use spicepod::component::runtime::RuntimeState;
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;
use util::fibonacci_backoff::FibonacciBackoffBuilder;

use crate::Runtime;
use crate::status::{ComponentStatus, RuntimeStatus};

/// The status key readiness waits on until the check passes.
pub(crate) const STATUS_KEY: &str = "state_location:runtime.state";

/// The startup check the runtime and its `DataFusion` share. It is set when the
/// runtime is built from a Spicepod with `runtime.state`, or, on a cluster
/// executor, when the scheduler's Spicepod arrives with one.
pub(crate) type SharedCheck = Arc<std::sync::OnceLock<Arc<StateLocationCheck>>>;

/// Whether the executors of a cluster with `state` share their accelerations
/// through it: only on an object store, which every node reaches as one store.
/// A `file://` location names a path on each node's own filesystem, which need
/// not be one disk, so each executor keeps its own copy.
pub(crate) fn executors_share_location(state: &RuntimeState) -> bool {
    location_is_shared(&state.location)
}

/// Whether `location` is an object store rather than a `file://` path
/// ([`executors_share_location`]).
pub(crate) fn location_is_shared(location: &str) -> bool {
    url::Url::parse(location).is_ok_and(|location| location.scheme() != "file")
}

/// Installs and starts the check of `state` on a cluster executor, which is built
/// without a Spicepod and learns `runtime.state` from the scheduler. Datasets
/// that keep state in the location wait for the check before opening it. Does
/// nothing when this runtime already has a check.
pub(crate) fn install_executor_check(rt: &Runtime, state: &RuntimeState) {
    let check = StateLocationCheck::new(&state.location);
    if rt.state_location_check.set(Arc::clone(&check)).is_ok() {
        spawn_check(rt, state.clone(), check);
    }
}

/// Spawns the startup check of `state` on `rt`.
pub(crate) fn spawn_check(rt: &Runtime, state: RuntimeState, check: Arc<StateLocationCheck>) {
    let status = rt.status();
    status.update_component_status(STATUS_KEY, ComponentStatus::Initializing);
    let shutdown = status.shutdown_token();
    let secrets = rt.secrets();
    let io_runtime = rt.tokio_io_runtime();
    let state = Arc::new(state);
    // Built on the first attempt that can build it, and kept for the next ones.
    let store = Arc::new(OnceCell::<(Arc<dyn ObjectStore>, Path)>::new());
    tokio::spawn(async move {
        run_check(&check, &status, &shutdown, || {
            let (secrets, io_runtime) = (Arc::clone(&secrets), io_runtime.clone());
            let (state, store) = (Arc::clone(&state), Arc::clone(&store));
            async move {
                let (store, prefix) = store
                    .get_or_try_init(|| async {
                        build_object_store(
                            secrets,
                            io_runtime,
                            &state.as_ref().into(),
                            StateFeature::StartupCheck,
                        )
                        .await
                        .map(|(store, prefix)| (store, Path::from(prefix)))
                        .map_err(|err| CheckError::unfinished(err.to_string()))
                    })
                    .await?;
                check_location(store.as_ref(), prefix, &state.location).await
            }
        })
        .await;
    });
}

/// Runs `attempt` with backoff until it passes or refuses the location, and
/// reports the outcome to `check` and `status`.
async fn run_check<F, Fut>(
    check: &StateLocationCheck,
    status: &RuntimeStatus,
    shutdown: &CancellationToken,
    mut attempt: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<StateLocationRole, CheckError>>,
{
    status.update_component_status(STATUS_KEY, ComponentStatus::Initializing);
    let mut backoff = FibonacciBackoffBuilder::new().max_retries(None).build();
    loop {
        let err = match attempt().await {
            Ok(role) => {
                let replica = match &role {
                    StateLocationRole::Writer => None,
                    StateLocationRole::ReadReplica { recorded_address } => {
                        Some(replica_message(check.location(), recorded_address))
                    }
                };
                status.update_component_status(STATUS_KEY, ComponentStatus::Ready);
                check.pass(role);
                if let Some(message) = replica {
                    tracing::info!("{message}");
                } else {
                    // A dataset records its state only once it opens the
                    // location, after the check passes, so the line waits for
                    // the runtime to declare what its datasets keep there.
                    tokio::select! {
                        () = check.wait_declared() => {
                            tracing::info!("{}", passed_message(check.location(), &check.features()));
                        }
                        () = shutdown.cancelled() => {}
                    }
                }
                return;
            }
            Err(err) => err,
        };
        status.update_component_status(STATUS_KEY, ComponentStatus::Error(Some(err.to_string())));
        if !err.is_retryable() {
            check.refuse(err.to_string());
            return;
        }
        let delay = backoff
            .next_duration()
            .unwrap_or_else(|| Duration::from_secs(300));
        tracing::warn!("{}", retry_message(check, &err, delay));
        check.retrying(err);
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = shutdown.cancelled() => return,
        }
    }
}

/// The passed check's line: whether accelerated datasets keep their state in
/// the location, and which other features do.
fn passed_message(location: &str, features: &[StateFeature]) -> String {
    let cayenne = features.iter().any(|feature| {
        matches!(
            feature,
            StateFeature::CayenneMetastore | StateFeature::CayenneData
        )
    });
    let others: Vec<_> = features
        .iter()
        .copied()
        .filter(|feature| {
            !matches!(
                feature,
                StateFeature::CayenneMetastore
                    | StateFeature::CayenneData
                    | StateFeature::StartupCheck
            )
        })
        .collect();
    let datasets = if cayenne {
        "Cayenne keeps the state of accelerated datasets in it"
    } else {
        "No accelerated dataset keeps state in it"
    };
    match feature_list(&others) {
        Some(others) => format!(
            "Shared state location '{location}' enforces conditional writes and holds state for {others}. {datasets}."
        ),
        None if !cayenne => format!(
            "Shared state location '{location}' enforces conditional writes. No enabled feature keeps state in it."
        ),
        None => {
            format!("Shared state location '{location}' enforces conditional writes. {datasets}.")
        }
    }
}

fn replica_message(configured: &str, recorded: &str) -> String {
    format!(
        "State location '{configured}' is a copy of '{recorded}', so this instance is a read replica: it serves the accelerated datasets stored there as they arrive, and does not write to the location."
    )
}

fn retry_message(check: &StateLocationCheck, err: &CheckError, delay: Duration) -> String {
    let location = check.location();
    let waiting = match feature_list(&check.guarded_features()) {
        Some(features) => {
            format!("the instance is not ready, and state writes for {features} wait")
        }
        None => "the instance is not ready".to_string(),
    };
    format!(
        "Could not check shared state location '{location}': {err}. An instance with 'runtime.state' needs read and write access to its location. Until the check passes, {waiting}. Retrying in {}s.",
        delay.as_secs().max(1)
    )
}

/// `a`, `a and b`, `a, b and c`, or `None` for no features.
fn feature_list(features: &[StateFeature]) -> Option<String> {
    let names: Vec<_> = features
        .iter()
        .map(|feature| feature.display_name())
        .collect();
    match names.as_slice() {
        [] => None,
        [only] => Some((*only).to_string()),
        [rest @ .., last] => Some(format!("{} and {last}", rest.join(", "))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const LOCATION: &str = "s3://my-bucket/spice/";

    fn status() -> Arc<RuntimeStatus> {
        RuntimeStatus::new()
    }

    fn component_status(status: &RuntimeStatus) -> Option<ComponentStatus> {
        status.get_all_statuses().get(STATUS_KEY).cloned()
    }

    /// Captures the log lines `run_check` writes, at INFO and above.
    struct Logs(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn capture_logs() -> (
        Arc<parking_lot::Mutex<Vec<u8>>>,
        tracing::subscriber::DefaultGuard,
    ) {
        let sink = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let writer = Arc::clone(&sink);
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || Logs(Arc::clone(&writer)))
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        (sink, tracing::subscriber::set_default(subscriber))
    }

    fn lines(sink: &parking_lot::Mutex<Vec<u8>>) -> Vec<String> {
        String::from_utf8_lossy(&sink.lock())
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Fails the first `failures` attempts with a retryable error, as a store
    /// without write access or a missing bucket does, then checks `store`.
    #[tokio::test(start_paused = true)]
    async fn retries_until_the_location_can_be_checked_then_passes() {
        let (sink, _logs) = capture_logs();
        let store = InMemory::new();
        let check = StateLocationCheck::new(LOCATION);
        let guarded = check.guard(StateFeature::Scheduler, Arc::new(InMemory::new()));
        check.record_feature(StateFeature::Snapshots);
        check.declare([StateFeature::CayenneMetastore, StateFeature::CayenneData]);
        let status = status();
        let attempts = AtomicUsize::new(0);

        let pending_write = tokio::spawn(async move {
            guarded
                .put(&Path::from("cluster/cluster.json"), "{}".into())
                .await
        });

        let (status_ref, attempts_ref, store_ref) = (&status, &attempts, &store);
        run_check(
            &check,
            &status,
            &CancellationToken::new(),
            move || async move {
                if attempts_ref.fetch_add(1, Ordering::SeqCst) < 2 {
                    let status = status_ref;
                    assert!(
                        !status.is_ready(),
                        "the instance is not ready while it waits"
                    );
                    return Err(CheckError::unfinished(
                        "could not write a probe object: The specified bucket does not exist",
                    ));
                }
                check_location(store_ref, &Path::from("spice/_spice"), LOCATION).await
            },
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(component_status(&status), Some(ComponentStatus::Ready));
        assert!(status.is_ready());
        assert_eq!(check.finished().await, None);
        pending_write
            .await
            .expect("join")
            .expect("a write that waited lands once the check passes");

        let logged = lines(&sink);
        let retries: Vec<_> = logged
            .iter()
            .filter(|line| line.contains(" WARN "))
            .collect();
        assert_eq!(retries.len(), 2, "each retry logs its cause: {logged:#?}");
        for retry in retries {
            assert!(
                retry.contains(
                    "Could not check shared state location 's3://my-bucket/spice/': could not write a probe object: The specified bucket does not exist. An instance with 'runtime.state' needs read and write access to its location. Until the check passes, the instance is not ready, and state writes for the cluster scheduler wait. Retrying in "
                ),
                "{retry}"
            );
        }
        let infos: Vec<_> = logged
            .iter()
            .filter(|line| line.contains(" INFO "))
            .collect();
        assert_eq!(infos.len(), 1, "one INFO line: {logged:#?}");
        assert!(
            infos[0].ends_with(
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes and holds state for the cluster scheduler and acceleration snapshots. Cayenne keeps the state of accelerated datasets in it."
            ),
            "{}",
            infos[0]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_stops_retrying_and_fails_waiting_writes() {
        let check = StateLocationCheck::new(LOCATION);
        let guarded = check.guard(StateFeature::RateControl, Arc::new(InMemory::new()));
        let status = status();
        let attempts = AtomicUsize::new(0);

        let attempts_ref = &attempts;
        run_check(
            &check,
            &status,
            &CancellationToken::new(),
            move || async move {
                attempts_ref.fetch_add(1, Ordering::SeqCst);
                Err(CheckError::NewerFormat {
                    location: LOCATION.to_string(),
                    version: 2,
                })
            },
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        let reason = check.finished().await.expect("the location is refused");
        assert!(reason.contains("has format version 2"), "{reason}");
        assert!(matches!(
            component_status(&status),
            Some(ComponentStatus::Error(Some(_)))
        ));
        assert!(!status.is_ready());
        guarded
            .put(&Path::from("rate-control/a.json"), "a".into())
            .await
            .expect_err("a refused location takes no writes");
    }

    #[tokio::test]
    async fn spawned_replica_check_is_ready_and_logs_the_startup_message_once() {
        const COPY: &str = "s3://replicated-bucket/spice";
        const ORIGINAL: &str = "s3://us-bucket/spice";
        const MESSAGE: &str = "State location 's3://replicated-bucket/spice' is a copy of 's3://us-bucket/spice', so this instance is a read replica: it serves the accelerated datasets stored there as they arrive, and does not write to the location.";
        assert_eq!(replica_message(COPY, ORIGINAL), MESSAGE);

        let (sink, _logs) = capture_logs();
        let dir = tempfile::tempdir().expect("replicated location");
        let metadata_dir = dir.path().join("_spice");
        std::fs::create_dir(&metadata_dir).expect("create replicated metadata directory");
        let format_path = metadata_dir.join("format.json");
        let format = r#"{"format-version":1,"location":"s3://us-bucket/spice"}"#;
        std::fs::write(&format_path, format).expect("seed the replicated format file");

        let rt = crate::builder::RuntimeBuilder::new().build().await;
        let state = RuntimeState {
            location: format!("file://{}", dir.path().display()),
            params: None,
        };
        let check = StateLocationCheck::new(&state.location);
        let message = replica_message(&state.location, ORIGINAL);
        spawn_check(&rt, state, Arc::clone(&check));

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), check.wait_for_role())
                .await
                .expect("replica check finishes"),
            Ok(StateLocationRole::ReadReplica {
                recorded_address: ORIGINAL.into()
            })
        );
        assert_eq!(component_status(&rt.status()), Some(ComponentStatus::Ready));
        assert_eq!(
            std::fs::read_to_string(&format_path).expect("read replica format file"),
            format
        );
        let logged = lines(&sink);
        let replica_logs: Vec<_> = logged
            .iter()
            .filter(|line| line.ends_with(&message))
            .collect();
        assert_eq!(replica_logs.len(), 1, "{logged:#?}");
        assert!(replica_logs[0].contains(" INFO "), "{logged:#?}");
    }

    #[test]
    fn passed_message_says_whether_cayenne_keeps_state_in_the_location() {
        use StateFeature::{
            CayenneData, CayenneMetastore, RateControl, ResultsCacheWarmup, Scheduler, Snapshots,
            StartupCheck,
        };
        let cases: [(&[StateFeature], &str); 5] = [
            (
                &[],
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes. No enabled feature keeps state in it.",
            ),
            (
                &[StartupCheck],
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes. No enabled feature keeps state in it.",
            ),
            (
                &[Scheduler, RateControl, ResultsCacheWarmup],
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes and holds state for the cluster scheduler, source rate control and SQL results cache warmup. No accelerated dataset keeps state in it.",
            ),
            (
                &[CayenneMetastore, CayenneData],
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes. Cayenne keeps the state of accelerated datasets in it.",
            ),
            (
                &[Snapshots, CayenneMetastore],
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes and holds state for acceleration snapshots. Cayenne keeps the state of accelerated datasets in it.",
            ),
        ];
        for (features, expected) in cases {
            assert_eq!(passed_message(LOCATION, features), expected, "{features:?}");
        }
    }

    /// A dataset records its state only once it opens the location, which it
    /// does after the check passes: the passed line waits for the runtime's
    /// declaration so that it names what the datasets keep there.
    #[tokio::test(start_paused = true)]
    async fn the_passed_line_waits_for_the_declared_features() {
        let (sink, _logs) = capture_logs();
        let store = Arc::new(InMemory::new());
        let check = StateLocationCheck::new(LOCATION);
        let status = status();
        let task = tokio::spawn({
            let (check, status) = (Arc::clone(&check), Arc::clone(&status));
            async move {
                run_check(&check, &status, &CancellationToken::new(), || {
                    let store = Arc::clone(&store);
                    async move {
                        check_location(store.as_ref(), &Path::from("spice/_spice"), LOCATION).await
                    }
                })
                .await;
            }
        });

        assert_eq!(check.wait_for_role().await, Ok(StateLocationRole::Writer));
        assert!(status.is_ready(), "the check passes before the declaration");
        tokio::time::sleep(Duration::from_secs(60)).await;
        let infos = |sink: &parking_lot::Mutex<Vec<u8>>| -> Vec<String> {
            lines(sink)
                .into_iter()
                .filter(|line| line.contains(" INFO "))
                .collect()
        };
        assert_eq!(
            infos(&sink),
            Vec::<String>::new(),
            "no line before the declaration"
        );

        check.declare([StateFeature::CayenneMetastore, StateFeature::CayenneData]);
        task.await.expect("the check reports once declared");
        let logged = infos(&sink);
        assert_eq!(logged.len(), 1, "{logged:#?}");
        assert!(
            logged[0].ends_with(
                "Shared state location 's3://my-bucket/spice/' enforces conditional writes. Cayenne keeps the state of accelerated datasets in it."
            ),
            "{}",
            logged[0]
        );
    }

    #[tokio::test]
    async fn spawned_check_passes_on_a_file_location_and_writes_format_json() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = RuntimeState {
            location: format!("file://{}", dir.path().display()),
            params: None,
        };
        let rt = crate::builder::RuntimeBuilder::new().build().await;
        let location = state.location.clone();
        let check = StateLocationCheck::new(&location);
        spawn_check(&rt, state, Arc::clone(&check));

        assert_eq!(check.wait_for_role().await, Ok(StateLocationRole::Writer));
        let format = std::fs::read_to_string(dir.path().join("_spice/format.json"))
            .expect("format.json is created");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&format).expect("JSON"),
            serde_json::json!({
                "format-version": runtime_state_location::FORMAT_VERSION,
                "location": location,
            })
        );
        assert_eq!(component_status(&rt.status()), Some(ComponentStatus::Ready));
    }
}
