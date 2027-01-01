// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Protocol histories through actual memory, durable-local, and optional S3 stores.
#![expect(
    clippy::expect_used,
    reason = "integration assertions identify failed operations"
)]

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};
use object_store_occ::headlog::{
    CheckpointUpload, Collected, Collector, DEFAULT_RETENTION, HeadLog, HeadLogConfig, INGEST_LOG,
    MAX_PACKS, NEWEST_PAYLOAD, Outcome, PageOut, Poll, PreparedAttempt, Reader, Record, Writer,
};
use object_store_occ::{Expected, LocalConditionalPut, conditional_put};
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore as GatedStore};
use prost::Message;

fn config() -> HeadLogConfig {
    HeadLogConfig {
        head_budget_bytes: 4096,
        batch_budget_bytes: 180,
        batch_max_records: 4,
        max_record_bytes: 100,
        // headlog_500_records_cold_open_and_lagging_poll lists 125 batches.
        max_listed_batches: 256,
        spill_above_bytes: 100,
        // A spilled payload's object is written before its head, unless a
        // test says otherwise.
        newest_payload_max_bytes: 0,
    }
}

struct Backend {
    store: Arc<dyn ObjectStore>,
    _directory: Option<tempfile::TempDir>,
    prefix: Path,
}

fn backends() -> Vec<Backend> {
    let directory = tempfile::tempdir().expect("tempdir");
    let local = LocalConditionalPut::new_durable(directory.path()).expect("durable local store");
    let mut result = vec![
        Backend {
            store: Arc::new(object_store::memory::InMemory::new()),
            _directory: None,
            prefix: Path::from("memory"),
        },
        Backend {
            store: Arc::new(local),
            _directory: Some(directory),
            prefix: Path::from("local"),
        },
    ];
    if let Ok(bucket) = std::env::var("AWS_S3_BUCKET") {
        let store = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .expect("S3 config");
        let base = std::env::var("AWS_S3_PREFIX").unwrap_or_default();
        result.push(Backend {
            store: Arc::new(store),
            _directory: None,
            prefix: Path::from(format!(
                "{}/headlog-test/{}",
                base.trim_matches('/'),
                uuid::Uuid::new_v4()
            )),
        });
    }
    result
}

async fn writer(backend: &Backend) -> Writer {
    HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), config())
        .await
        .expect("create");
    Writer::take_over(
        Arc::clone(&backend.store),
        backend.prefix.clone(),
        config(),
        1,
    )
    .await
    .expect("take over")
}

async fn append(writer: &mut Writer, payload: Bytes) -> PreparedAttempt {
    let attempt = writer.prepare(payload).await.expect("prepare");
    // The persisted receipt is the sole input to send, including after a restart.
    let receipt =
        serde_json::from_slice(&serde_json::to_vec(&attempt).expect("persist")).expect("recover");
    let next = writer.state().head.commit + 1;
    assert_eq!(
        writer.commit(&receipt).await.expect("commit"),
        Outcome::Accepted { commit: next }
    );
    receipt
}

#[tokio::test]
async fn headlog_500_records_cold_open_and_lagging_poll() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let (mut reader, empty) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("empty open");
        assert_eq!(
            empty.records,
            [] as [object_store_occ::headlog::RecordWithCommit; 0]
        );
        assert_eq!(reader.poll().await.expect("304"), Poll::Unchanged);
        let mut expected = Vec::new();
        let mut seen = Vec::new();
        for index in 0..500u64 {
            let payload = Bytes::from(format!(
                "{index:04}:{}",
                "x".repeat(usize::try_from(index % 65).expect("small remainder"))
            ));
            append(&mut writer, payload.clone()).await;
            expected.push(payload);
            if index % 73 == 72 || index == 499 {
                let Poll::Records(records) = reader.poll().await.expect("lagging poll") else {
                    panic!("new records required")
                };
                seen.extend(records.into_iter().map(|entry| entry.record.payload));
            }
        }
        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("cold open");
        assert_eq!(opened.records.len(), 500);
        for (index, entry) in opened.records.iter().enumerate() {
            assert_eq!(entry.commit, index as u64 + 1);
        }
        assert_eq!(
            opened
                .records
                .into_iter()
                .map(|entry| entry.record.payload)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(seen, expected);
        assert_eq!(reader.poll().await.expect("304"), Poll::Unchanged);
        println!(
            "{}: 500 ordered records, cold open and lagging polls agree",
            backend.prefix
        );
    }
}

#[derive(Debug)]
struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    mode: AtomicU8,
    gets: AtomicUsize,
    sends: parking_lot::Mutex<Vec<(Bytes, String)>>,
}
impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "headlog fault store")
    }
}
fn lost() -> object_store::Error {
    object_store::Error::Generic {
        store: "headlog test",
        source: "injected response loss".into(),
    }
}
#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.as_ref().ends_with("/head") && matches!(options.mode, PutMode::Update(_)) {
            let bytes = payload
                .iter()
                .flat_map(|chunk| chunk.iter().copied())
                .collect::<Vec<_>>();
            self.sends
                .lock()
                .push((bytes.into(), format!("{:?}", options.mode)));
            let mode = self.mode.swap(0, Ordering::SeqCst);
            if mode == 2 {
                return Err(lost());
            }
            if mode == 3 {
                self.mode.store(4, Ordering::SeqCst);
                return Err(lost());
            }
            if mode == 1 || mode == 5 {
                self.inner.put_opts(location, payload, options).await?;
                return Err(if mode == 5 {
                    object_store::Error::Precondition {
                        path: location.to_string(),
                        source: "accepted but SDK retry got 412".into(),
                    }
                } else {
                    lost()
                });
            }
        }
        self.inner.put_opts(location, payload, options).await
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if self.mode.load(Ordering::SeqCst) == 4 && location.as_ref().ends_with("/head") {
            return Err(lost());
        }
        self.inner.get_opts(location, options).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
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
}

#[tokio::test]
async fn headlog_uncertain_responses_identical_retry_and_restart() {
    for backend in backends() {
        let fault = Arc::new(FaultStore {
            inner: Arc::clone(&backend.store),
            mode: AtomicU8::new(0),
            gets: AtomicUsize::new(0),
            sends: parking_lot::Mutex::new(Vec::new()),
        });
        let store = Arc::clone(&fault);
        let store: Arc<dyn ObjectStore> = store;
        HeadLog::create(Arc::clone(&store), backend.prefix.clone(), config())
            .await
            .expect("create");
        let mut writer = Writer::take_over(Arc::clone(&store), backend.prefix.clone(), config(), 1)
            .await
            .expect("owner");
        for (index, mode) in [1, 2, 5, 0].into_iter().enumerate() {
            let attempt = writer
                .prepare(Bytes::from_static(b"one logical write"))
                .await
                .expect("prepare");
            fault.mode.store(mode, Ordering::SeqCst);
            let gets = fault.gets.load(Ordering::SeqCst);
            let sends = fault.sends.lock().len();
            assert_eq!(
                writer.commit(&attempt).await.expect("resolved"),
                Outcome::Accepted {
                    commit: index as u64 + 1
                }
            );
            if mode == 0 {
                assert_eq!(
                    fault.gets.load(Ordering::SeqCst),
                    gets,
                    "own success performs no GET"
                );
            }
            if mode == 2 {
                let sent = fault.sends.lock();
                assert_eq!(
                    sent[sends],
                    sent[sends + 1],
                    "retry uses IDENTICAL bytes AND condition"
                );
            }
            assert_eq!(
                writer.resolve(&attempt).await.expect("repeat resolution"),
                Outcome::Accepted {
                    commit: index as u64 + 1
                }
            );
        }
        let attempt = writer
            .prepare(Bytes::from_static(b"restart receipt"))
            .await
            .expect("prepare restart");
        let saved = serde_json::to_vec(&attempt).expect("persist before send");
        fault.mode.store(3, Ordering::SeqCst);
        let sends = fault.sends.lock().len();
        writer
            .commit(&attempt)
            .await
            .expect_err("unreadable head leaves undecided");
        assert_eq!(
            fault.sends.lock().len(),
            sends + 1,
            "no retry while head unreadable"
        );
        writer
            .prepare(Bytes::new())
            .await
            .expect_err("cannot replace undecided write");
        fault.mode.store(0, Ordering::SeqCst);
        let mut resumed = Writer::resume(Arc::clone(&store), backend.prefix.clone(), config(), 1)
            .await
            .expect("resume");
        let receipt = serde_json::from_slice(&saved).expect("recover exact receipt");
        fault.mode.store(4, Ordering::SeqCst);
        resumed
            .resolve(&receipt)
            .await
            .expect_err("restart resolution remains undecided");
        resumed
            .prepare(Bytes::new())
            .await
            .expect_err("recovered undecided receipt blocks replacement");
        fault.mode.store(0, Ordering::SeqCst);
        assert_eq!(
            resumed.resolve(&receipt).await.expect("resolve restart"),
            Outcome::Accepted { commit: 5 }
        );
        {
            let sent = fault.sends.lock();
            assert_eq!(sent[sends], *sent.last().expect("retry"));
        }
        let (_, opened) = Reader::open(store, backend.prefix).await.expect("open");
        assert_eq!(opened.records.len(), 5, "no duplicate applications");
    }
}

/// A writer of a new log in memory, behind the returned fault store. In memory
/// a request takes no time, so the paused clock moves only by the commit's
/// waits.
async fn writer_behind_faults() -> (Arc<GatedStore>, Backend, Writer) {
    let faults = Arc::new(GatedStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let backend = Backend {
        store: Arc::clone(&faults) as Arc<dyn ObjectStore>,
        _directory: None,
        prefix: Path::from("faults"),
    };
    let writer = writer(&backend).await;
    (faults, backend, writer)
}

fn is_head(path: &Path) -> bool {
    path.filename() == Some("head")
}

/// Commit `attempt`, failing the test when the commit has not returned after
/// half a minute of the test's clock.
async fn commit_promptly(
    writer: &mut Writer,
    attempt: &PreparedAttempt,
) -> object_store_occ::headlog::Result<Outcome> {
    tokio::time::timeout(Duration::from_secs(30), writer.commit(attempt))
        .await
        .expect("a commit returns while the store leaves a request unanswered")
}

/// The head write that the store does not answer is sent again unchanged, and
/// the copy that arrives after the head moved is refused.
#[tokio::test(start_paused = true)]
async fn headlog_unanswered_head_write_is_sent_again() {
    let (faults, backend, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"stalled"))
        .await
        .expect("prepare");
    faults.arm(Op::Cas, is_head, Fault::Hold);
    assert_eq!(
        commit_promptly(&mut writer, &attempt)
            .await
            .expect("committed"),
        Outcome::Accepted { commit: 1 }
    );
    let stalled = faults.wait_held(None).await;
    faults
        .deliver(stalled)
        .await
        .expect_err("the late copy is refused");
    append(&mut writer, Bytes::from_static(b"next")).await;
    faults
        .deliver(stalled)
        .await
        .expect_err("the late copy is refused after a later commit too");
    let (_, opened) = Reader::open(backend.store, backend.prefix)
        .await
        .expect("open");
    assert_eq!(
        opened
            .records
            .iter()
            .map(|record| record.record.payload.clone())
            .collect::<Vec<_>>(),
        vec![Bytes::from_static(b"stalled"), Bytes::from_static(b"next")]
    );
}

/// A store that takes longer than the wait to answer every head write still
/// commits: the first write stays in flight while its copies are sent.
#[tokio::test(start_paused = true)]
async fn headlog_slow_head_write_commits_beside_its_copies() {
    let (faults, _, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"slow"))
        .await
        .expect("prepare");
    for _ in 0..3 {
        faults.arm(Op::Cas, is_head, Fault::Hold);
    }
    let store = Arc::clone(&faults);
    let answered = tokio::spawn(async move {
        let first = store.wait_held(None).await;
        let second = store.wait_held(Some(first)).await;
        let third = store.wait_held(Some(second)).await;
        store.deliver(first).await.expect("the first write lands");
        store.respond(first).expect("the first write is awaited");
        for copy in [second, third] {
            store
                .deliver(copy)
                .await
                .expect_err("a copy of a write that landed is refused");
        }
    });
    let sent = tokio::time::Instant::now();
    assert_eq!(
        commit_promptly(&mut writer, &attempt)
            .await
            .expect("committed"),
        Outcome::Accepted { commit: 1 }
    );
    // The third copy is sent after two waits of 2 s. A commit that had given
    // up on the first write would wait a third time before it read the head.
    assert!(
        sent.elapsed() < Duration::from_secs(5),
        "the first write's answer ends the commit: {:?}",
        sent.elapsed()
    );
    answered.await.expect("the store answered");
    append(&mut writer, Bytes::from_static(b"next")).await;
}

/// A head write that succeeds while the head is read back confirms the commit,
/// even though that read gets no answer.
#[tokio::test(start_paused = true)]
async fn headlog_a_write_that_succeeds_during_the_read_back_is_accepted() {
    let (faults, _, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"slow"))
        .await
        .expect("prepare");
    faults.arm(Op::Cas, is_head, Fault::Hold);
    faults.gate_reads(is_head);
    let (outcome, ()) = tokio::join!(commit_promptly(&mut writer, &attempt), async {
        let slow = faults.wait_held(None).await;
        faults.wait_gated(1).await;
        faults.deliver(slow).await.expect("the write lands");
        faults.respond(slow).expect("its answer arrives");
    });
    assert_eq!(outcome.expect("accepted"), Outcome::Accepted { commit: 1 });
}

/// A head write's success confirms the commit when the read back fails at the
/// same moment.
#[tokio::test(start_paused = true)]
async fn headlog_a_write_that_succeeds_as_the_read_back_fails_is_accepted() {
    // Repeated because an unordered choice between the two answers would pick
    // the right one half of the time.
    for _ in 0..16 {
        let (faults, _, mut writer) = writer_behind_faults().await;
        let attempt = writer
            .prepare(Bytes::from_static(b"slow"))
            .await
            .expect("prepare");
        faults.arm(Op::Cas, is_head, Fault::Hold);
        faults.arm(Op::Get, is_head, Fault::Fail);
        faults.gate_reads(is_head);
        let (outcome, ()) = tokio::join!(commit_promptly(&mut writer, &attempt), async {
            let slow = faults.wait_held(None).await;
            faults.wait_gated(1).await;
            faults.deliver(slow).await.expect("the write lands");
            faults.respond(slow).expect("its answer arrives");
            faults.open_reads();
        });
        assert_eq!(outcome.expect("accepted"), Outcome::Accepted { commit: 1 });
    }
}

/// A copy of a head write that fails does not end the wait for a later copy.
#[tokio::test(start_paused = true)]
async fn headlog_a_failed_copy_leaves_a_later_one_its_time() {
    let (faults, _, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"slow"))
        .await
        .expect("prepare");
    let sent_so_far = || {
        let log = faults.log();
        log.iter().filter(|sent| sent.op == Op::Cas).count()
    };
    let before = sent_so_far();
    faults.arm(Op::Cas, is_head, Fault::Hold);
    faults.arm(Op::Cas, is_head, Fault::Hold);
    let (outcome, ()) = tokio::join!(commit_promptly(&mut writer, &attempt), async {
        let first = faults.wait_held(None).await;
        let second = faults.wait_held(Some(first)).await;
        faults.drop_response(first).expect("the first copy fails");
        tokio::time::sleep(Duration::from_secs(1)).await;
        faults.deliver(second).await.expect("the second lands");
        faults.respond(second).expect("its answer arrives");
    });
    assert_eq!(outcome.expect("accepted"), Outcome::Accepted { commit: 1 });
    assert_eq!(sent_so_far(), before + 1, "no third copy was sent");
}

/// While the store answers neither the head write nor the read that would
/// tell its outcome, a commit returns with the attempt undecided: nothing
/// replaces it, and it resolves once the head can be read.
#[tokio::test(start_paused = true)]
async fn headlog_unanswered_head_read_leaves_the_attempt_undecided() {
    let (faults, _, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"undecided"))
        .await
        .expect("prepare");
    faults.arm(Op::Cas, is_head, Fault::Hold);
    faults.gate_reads(is_head);
    commit_promptly(&mut writer, &attempt)
        .await
        .expect_err("the outcome is unknown");
    writer
        .prepare(Bytes::from_static(b"replacement"))
        .await
        .expect_err("an undecided attempt is not replaced");
    let stalled = faults.wait_held(None).await;
    faults.deliver(stalled).await.expect("the write lands late");
    faults.open_reads();
    assert_eq!(
        writer.resolve(&attempt).await.expect("resolved"),
        Outcome::Accepted { commit: 1 }
    );
}

/// Resolving an attempt waits for a store that does not answer, rather than
/// fail once per head read and use up its caller's retries.
#[tokio::test(start_paused = true)]
async fn headlog_resolving_waits_for_a_store_that_does_not_answer() {
    let (faults, _, mut writer) = writer_behind_faults().await;
    let attempt = writer
        .prepare(Bytes::from_static(b"undecided"))
        .await
        .expect("prepare");
    faults.arm(Op::Cas, is_head, Fault::Hold);
    faults.gate_reads(is_head);
    commit_promptly(&mut writer, &attempt)
        .await
        .expect_err("the outcome is unknown");
    let mut resolved = Box::pin(writer.resolve(&attempt));
    tokio::time::timeout(Duration::from_mins(2), &mut resolved)
        .await
        .expect_err("the store has not answered");
    faults.open_reads();
    assert_eq!(
        resolved.await.expect("resolved"),
        Outcome::Accepted { commit: 1 }
    );
}

#[tokio::test]
async fn headlog_takeover_fences_stale_owner_and_preserves_accepted_evidence() {
    for backend in backends() {
        let mut first = writer(&backend).await;
        let accepted = append(&mut first, Bytes::from_static(b"before takeover")).await;
        let stale = first
            .prepare(Bytes::from_static(b"must never land"))
            .await
            .expect("stale proposal");
        let mut second = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            2,
        )
        .await
        .expect("new owner");
        assert_eq!(
            first.commit(&stale).await.expect("fenced"),
            Outcome::Fenced { head_lease: 2 }
        );
        let mut recovered_old = Writer::resume(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            1,
        )
        .await
        .expect("recover old generation for resolution only");
        assert_eq!(
            recovered_old
                .resolve(&accepted)
                .await
                .expect("resolve historical receipt after restart and takeover"),
            Outcome::Accepted { commit: 1 }
        );
        assert_eq!(
            recovered_old
                .resolve(&stale)
                .await
                .expect("resolve stale receipt after restart and takeover"),
            Outcome::Fenced { head_lease: 2 }
        );
        recovered_old
            .prepare(Bytes::new())
            .await
            .expect_err("recovered fenced generation cannot prepare");

        first
            .prepare(Bytes::new())
            .await
            .expect_err("operation must fail");
        assert_eq!(
            first.resolve(&accepted).await.expect("prior acceptance"),
            Outcome::Accepted { commit: 1 }
        );
        append(&mut second, Bytes::from_static(b"after takeover")).await;
        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix)
            .await
            .expect("open");
        assert_eq!(
            opened
                .records
                .iter()
                .map(|r| r.record.generation)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }
}

#[tokio::test]
async fn headlog_checkpoint_publishes_on_next_commit_and_requires_reopen() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let (mut lagging, _) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("reader");
        let oldest = append(&mut writer, Bytes::from_static(b"oldest")).await;
        for _ in 0..19 {
            append(&mut writer, Bytes::from_static(b"later")).await;
        }
        let floor = writer.state().head.batches[1];
        writer
            .publish_checkpoint(floor - 1, Bytes::new())
            .await
            .expect_err("no split batches");
        writer
            .publish_checkpoint(floor, Bytes::from_static(b"caller state at floor"))
            .await
            .expect("stage checkpoint");
        let (_, before) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("unpublished root ignored");
        assert_eq!(before.floor, 0);
        append(&mut writer, Bytes::from_static(b"publishes floor")).await;
        assert_eq!(writer.state().head.floor, floor);
        assert_eq!(lagging.poll().await.expect("behind floor"), Poll::Reopen);
        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("checkpoint cold open");
        assert_eq!(
            opened.checkpoint_root,
            Some(Bytes::from_static(b"caller state at floor"))
        );
        assert_eq!(opened.records.first().expect("tail").commit, floor + 1);
        assert_eq!(opened.records.len() as u64, 21 - floor);
        assert_eq!(
            writer.resolve(&oldest).await.expect("retained evidence"),
            Outcome::Accepted { commit: 1 }
        );
        let checkpoint_path = backend
            .prefix
            .clone()
            .join("checkpoints")
            .join(format!("{floor:020}"));
        backend
            .store
            .delete(&checkpoint_path)
            .await
            .expect("remove referenced root");
        Reader::open(Arc::clone(&backend.store), backend.prefix)
            .await
            .expect_err("operation must fail");
    }
}

#[tokio::test]
async fn headlog_missing_listed_batch_is_an_error_for_open_and_poll() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let (mut reader, _) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("reader");
        for _ in 0..10 {
            append(&mut writer, Bytes::from_static(b"record")).await;
        }
        let path = backend
            .prefix
            .clone()
            .join("wal")
            .join("00000000000000000001");
        backend
            .store
            .delete(&path)
            .await
            .expect("remove listed batch");
        Reader::open(Arc::clone(&backend.store), backend.prefix)
            .await
            .expect_err("operation must fail");
        reader.poll().await.expect_err("operation must fail");
        assert_eq!(reader.state().head.commit, 0, "failed poll keeps cursor");
    }
}

#[tokio::test]
async fn headlog_creates_each_sealed_batch_once() {
    for backend in backends() {
        let store = Arc::new(object_store_sim::fault::FaultStore::new(Arc::clone(
            &backend.store,
        )));
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        HeadLog::create(Arc::clone(&shared), backend.prefix.clone(), config())
            .await
            .expect("create");
        let mut writer = Writer::take_over(shared, backend.prefix.clone(), config(), 1)
            .await
            .expect("take over");
        for i in 0..40u8 {
            append(&mut writer, Bytes::from(vec![i; 20])).await;
        }
        writer.wait_for_sealing().await;
        assert!(
            writer.sealing_error().is_none(),
            "{:?}",
            writer.sealing_error()
        );
        let creates = store
            .log()
            .into_iter()
            .filter(|applied| {
                applied.op == object_store_sim::Op::Create
                    && applied.path.as_ref().contains("/wal/")
            })
            .map(|applied| applied.path.to_string())
            .collect::<Vec<_>>();
        let batches = creates.iter().collect::<std::collections::BTreeSet<_>>();
        assert!(batches.len() >= 8, "too few sealed batches: {batches:?}");
        assert_eq!(
            creates.len(),
            batches.len(),
            "one create per sealed batch, got {creates:?}"
        );
    }
}

#[derive(Clone, PartialEq, Message)]
struct TestBatch {
    #[prost(bytes = "vec", repeated, tag = "1")]
    records: Vec<Vec<u8>>,
}

#[tokio::test]
async fn headlog_copy_preserves_original_unknown_fields_and_checks_duplicates() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        for _ in 0..3 {
            append(&mut writer, Bytes::from_static(b"original")).await;
        }
        let mut head = writer.state().head.clone();
        // Advisory field 100 is not understood by this binary. Re-encoding the
        // record would drop it; a sealer must copy the original bytes instead.
        head.window[0]
            .encoded
            .extend_from_slice(&[0xa0, 0x06, 0x07]);
        conditional_put(
            backend.store.as_ref(),
            &backend.prefix.clone().join("head"),
            head.encode_to_vec().into(),
            &Expected::Version(writer.state().version.clone()),
        )
        .await
        .expect("publish advisory field");
        let original_first = head.window[0].encoded.clone();
        let mut writer = Writer::resume(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            1,
        )
        .await
        .expect("resume observed bytes");
        let batch_path = backend
            .prefix
            .clone()
            .join("wal")
            .join("00000000000000000001");
        append(&mut writer, Bytes::from_static(b"fourth")).await;
        writer.wait_for_sealing().await;
        let original = writer
            .state()
            .head
            .window
            .iter()
            .map(|r| r.encoded.clone())
            .collect::<Vec<_>>();
        assert_eq!(original[0], original_first);
        let correct = TestBatch {
            records: original.clone(),
        }
        .encode_to_vec();
        assert_eq!(
            backend
                .store
                .get(&batch_path)
                .await
                .expect("inline copy")
                .bytes()
                .await
                .expect("bytes"),
            correct
        );
        // Next prepare encounters AlreadyExists and must verify identical bytes.
        append(&mut writer, Bytes::from_static(b"next")).await;
        let bytes = backend
            .store
            .get(&batch_path)
            .await
            .expect("sealed batch")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(
            TestBatch::decode(bytes).expect("decode batch").records,
            original
        );
        // A different immutable object cannot be silently accepted as a copy.
        for _ in 0..2 {
            append(&mut writer, Bytes::from_static(b"more")).await;
        }
        let next = writer.state().head.commit - writer.state().head.window.len() as u64 + 1;
        let path = backend
            .prefix
            .clone()
            .join("wal")
            .join(format!("{next:020}"));
        conditional_put(
            backend.store.as_ref(),
            &path,
            Bytes::from_static(b"different").into(),
            &Expected::Absent,
        )
        .await
        .expect("inject mismatched batch");
        append(
            &mut writer,
            Bytes::from_static(b"finalizes despite copy failure"),
        )
        .await;
        writer.wait_for_sealing().await;
        assert!(
            writer.sealing_error().is_some(),
            "post-acceptance copy error is observable"
        );
        let before = writer.state().head.commit;
        writer
            .prepare(Bytes::from_static(b"cannot drop"))
            .await
            .expect_err("operation must fail");
        assert_eq!(writer.state().head.commit, before);
    }
}

#[tokio::test]
async fn headlog_invalid_config_record_limit_and_unknown_features_fail_closed() {
    for backend in backends() {
        let bad = HeadLogConfig {
            head_budget_bytes: 200,
            ..config()
        };
        HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), bad)
            .await
            .expect_err("operation must fail");
        let mut writer = writer(&backend).await;
        writer
            .prepare(Bytes::from(vec![0; 101]))
            .await
            .expect_err("operation must fail");
        let mut head = writer.state().head.clone();
        head.features.push("unknown-required-action".into());
        conditional_put(
            backend.store.as_ref(),
            &backend.prefix.clone().join("head"),
            head.encode_to_vec().into(),
            &Expected::Version(writer.state().version.clone()),
        )
        .await
        .expect("newer format");
        Reader::open(Arc::clone(&backend.store), backend.prefix)
            .await
            .expect_err("operation must fail");
    }
}

/// A feature the application sets is listed by the commit after the request, stays through later
/// commits and a writer that takes the log over, and is gone with the commit after the request
/// to stop listing it. A reader of this version opens the log in each state.
#[tokio::test]
async fn headlog_lists_a_feature_the_application_sets_until_it_stops() {
    for backend in backends() {
        let features = |writer: &Writer| writer.state().head.features.clone();
        let mut writer = writer(&backend).await;
        append(&mut writer, Bytes::from_static(b"before")).await;
        assert_eq!(features(&writer), Vec::<String>::new());

        writer
            .set_feature(INGEST_LOG, true)
            .expect("a feature the application sets");
        assert_eq!(
            features(&writer),
            Vec::<String>::new(),
            "listed by a commit, not by the request"
        );
        append(&mut writer, Bytes::from_static(b"listed")).await;
        assert_eq!(features(&writer), vec![INGEST_LOG.to_string()]);
        append(&mut writer, Bytes::from_static(b"still listed")).await;
        assert_eq!(features(&writer), vec![INGEST_LOG.to_string()]);
        let (_, stored) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("this version reads the feature");
        assert_eq!(stored.state.head.features, vec![INGEST_LOG.to_string()]);

        let mut next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            writer.generation() + 1,
        )
        .await
        .expect("take the log over");
        append(&mut next, Bytes::from_static(b"another writer")).await;
        assert_eq!(
            features(&next),
            vec![INGEST_LOG.to_string()],
            "a writer that did not ask keeps what the head lists"
        );

        next.set_feature(INGEST_LOG, false).expect("stop listing");
        append(&mut next, Bytes::from_static(b"unlisted")).await;
        assert_eq!(features(&next), Vec::<String>::new());
        Reader::open(Arc::clone(&backend.store), backend.prefix)
            .await
            .expect("open without the feature");

        next.set_feature("unknown-required-action", true)
            .expect_err("a feature this version does not read");
        next.set_feature(NEWEST_PAYLOAD, false)
            .expect_err("a feature the log sets itself");
    }
}

#[tokio::test]
async fn headlog_resolution_rejected_and_below_floor_without_evidence_unresolved() {
    for backend in backends() {
        let mut first = writer(&backend).await;
        let rejected = first
            .prepare(Bytes::from_static(b"loser"))
            .await
            .expect("prepare loser");
        // Two handles in one externally arbitrated generation deliberately race
        // the same version to exercise OCC rejection independently of fencing.
        let mut winner = Writer::resume(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            1,
        )
        .await
        .expect("same owner handle");
        append(&mut winner, Bytes::from_static(b"winner")).await;
        assert_eq!(
            first.resolve(&rejected).await.expect("different record"),
            Outcome::Rejected
        );
        for _ in 0..11 {
            append(&mut winner, Bytes::from_static(b"tail")).await;
        }
        let floor = winner.state().head.batches[0];
        winner
            .publish_checkpoint(floor, Bytes::from_static(b"snapshot"))
            .await
            .expect("checkpoint");
        append(&mut winner, Bytes::from_static(b"publish floor")).await;
        assert_eq!(
            first.resolve(&rejected).await.expect("evidence expired"),
            Outcome::Unresolved
        );
    }
}

/// `Reader::attempt_landed_in` reads an attempt's outcome from the history a
/// reader fetched when it opened, without reading the store again: landed
/// once its record holds the commit it targeted, and still once a checkpoint
/// past that commit lists it; not landed once another record holds that
/// commit or a takeover moved the head off the version it replaces; unknown
/// while the head is still at that version, and past the attempt horizon
/// without evidence.
#[tokio::test]
async fn headlog_attempt_landed_in_reads_the_outcome_from_the_history_opened() {
    for backend in backends() {
        let store = &backend.store;
        let prefix = &backend.prefix;
        let open = || async move {
            Reader::open(Arc::clone(store), prefix.clone())
                .await
                .expect("open the log")
        };
        let landed_of = |attempt: PreparedAttempt| async move {
            let (reader, opened) = open().await;
            reader
                .attempt_landed_in(&opened, &attempt)
                .expect("the history answers")
        };
        let mut first = writer(&backend).await;
        let landed = append(&mut first, Bytes::from_static(b"landed")).await;
        assert_eq!(landed_of(landed.clone()).await, Some(true));

        let undecided = first
            .prepare(Bytes::from_static(b"undecided"))
            .await
            .expect("prepare undecided");
        let (mut before, opened_before) = open().await;
        assert_eq!(
            before
                .attempt_landed_in(&opened_before, &undecided)
                .expect("the history answers"),
            None,
            "the head is still at the version the attempt replaces"
        );
        // Reading moved nothing: the attempt still lands at its commit.
        assert_eq!(
            first.commit(&undecided).await.expect("commit undecided"),
            Outcome::Accepted { commit: 2 }
        );
        assert_eq!(
            before
                .attempt_landed_in(&opened_before, &undecided)
                .expect("the history answers"),
            None,
            "a reader answers from the history it opened, not the store"
        );
        assert!(
            matches!(before.poll().await.expect("poll"), Poll::Records(_)),
            "premise: the poll reads the commit"
        );
        assert_eq!(
            before
                .attempt_landed_in(&opened_before, &undecided)
                .expect("the history answers"),
            None,
            "a reader polled past the attempt still answers from the history it opened"
        );
        assert_eq!(landed_of(undecided).await, Some(true));

        // Two handles in one generation race the same version.
        let loser = first
            .prepare(Bytes::from_static(b"loser"))
            .await
            .expect("prepare loser");
        let mut winner = Writer::resume(Arc::clone(&backend.store), prefix.clone(), config(), 1)
            .await
            .expect("same owner handle");
        append(&mut winner, Bytes::from_static(b"winner")).await;
        assert_eq!(
            landed_of(loser.clone()).await,
            Some(false),
            "another record holds the commit the loser targeted"
        );

        let stale = winner
            .prepare(Bytes::from_static(b"stale"))
            .await
            .expect("prepare stale");
        assert_eq!(landed_of(stale.clone()).await, None);
        let mut second = Writer::take_over(Arc::clone(&backend.store), prefix.clone(), config(), 2)
            .await
            .expect("new owner");
        assert_eq!(
            landed_of(stale.clone()).await,
            Some(false),
            "the takeover moved the head off the version the stale attempt replaces"
        );
        assert_eq!(
            winner.commit(&stale).await.expect("send stale"),
            Outcome::Fenced { head_lease: 2 },
            "premise: the stale attempt can no longer land"
        );
        assert_eq!(landed_of(landed.clone()).await, Some(true));

        for _ in 0..11 {
            append(&mut second, Bytes::from_static(b"tail")).await;
        }
        let floor = second.state().head.batches[0];
        assert!(floor >= 3, "premise: the floor passes the loser's commit");
        second
            .publish_checkpoint(floor, Bytes::from_static(b"snapshot"))
            .await
            .expect("checkpoint");
        append(&mut second, Bytes::from_static(b"publish floor")).await;
        assert_eq!(
            second.state().head.floor,
            floor,
            "premise: the floor is published"
        );
        assert_eq!(
            landed_of(landed.clone()).await,
            Some(true),
            "the checkpoint lists the landed attempt"
        );
        assert_eq!(
            landed_of(loser).await,
            None,
            "below the floor, the checkpoint holds no evidence of the loser"
        );
        let elsewhere = Path::from(format!("{prefix}-elsewhere"));
        HeadLog::create(Arc::clone(&backend.store), elsewhere.clone(), config())
            .await
            .expect("create another log");
        let (other, opened_other) = Reader::open(Arc::clone(&backend.store), elsewhere)
            .await
            .expect("open the other log");
        other
            .attempt_landed_in(&opened_other, &landed)
            .expect_err("an attempt of another log");
    }
}

#[derive(Clone, PartialEq, Message)]
struct TestGroup {
    #[prost(bytes = "bytes", repeated, tag = "1")]
    payloads: Vec<Bytes>,
}

#[tokio::test]
async fn headlog_group_persists_before_send_and_upload_is_immutable() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let reference = writer
            .upload("pages/a", Bytes::from_static(b"page"))
            .await
            .expect("upload");
        assert!(
            reference
                .path
                .as_ref()
                .ends_with("/objects/00000000000000000001/pages/a")
        );
        let again = writer
            .upload("pages/a", Bytes::from_static(b"page"))
            .await
            .expect("identical create");
        assert_eq!(again, reference);
        writer
            .upload("pages/a", Bytes::from_static(b"different"))
            .await
            .expect_err("immutable conflict");
        let payloads = vec![
            Bytes::new(),
            Bytes::from_static(b"first"),
            Bytes::from_static(b"second"),
        ];
        let mut saved = Vec::new();
        let outcome = writer
            .commit_group(payloads.clone(), |attempt| {
                saved = serde_json::to_vec(attempt).expect("caller persists receipt");
                Ok(())
            })
            .await
            .expect("group commit");
        assert_ne!(saved, [] as [u8; 0]);
        assert_eq!(outcome, Outcome::Accepted { commit: 1 });
        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("group open");
        assert_eq!(
            opened.records.len(),
            1,
            "one CAS record for the whole queue"
        );
        assert_eq!(
            TestGroup::decode(opened.records[0].record.payload.clone())
                .expect("group payload")
                .payloads,
            payloads
        );
        let pending = writer
            .prepare(Bytes::from_static(b"undecided"))
            .await
            .expect("pending attempt");
        let accepted: PreparedAttempt =
            serde_json::from_slice(&saved).expect("old accepted receipt");
        writer
            .resolve(&accepted)
            .await
            .expect_err("old receipt must not clear a different pending attempt");
        assert_eq!(
            writer.commit(&pending).await.expect("pending acceptance"),
            Outcome::Accepted { commit: 2 }
        );
    }
}

#[tokio::test]
async fn headlog_byte_cut_waits_for_published_successor_and_exact_record_limit() {
    for backend in backends() {
        HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), config())
            .await
            .expect("create");
        let byte_config = HeadLogConfig {
            batch_max_records: 64,
            ..config()
        };
        let mut writer = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            byte_config,
            1,
        )
        .await
        .expect("owner");
        // 18 bytes attempt id + 2 generation + 2 payload header + 78 payload = R.
        append(&mut writer, Bytes::from(vec![7; 78])).await;
        let batch_path = backend
            .prefix
            .clone()
            .join("wal")
            .join("00000000000000000001");
        backend
            .store
            .get(&batch_path)
            .await
            .expect_err("a one-record non-final batch must not be sealed");
        let attempt = writer
            .prepare(Bytes::from(vec![9; 78]))
            .await
            .expect("second exact-limit record");
        backend
            .store
            .get(&batch_path)
            .await
            .expect_err("planned successor must not finalize batch");
        assert_eq!(
            writer.commit(&attempt).await.expect("publish successor"),
            Outcome::Accepted { commit: 2 }
        );
        writer.wait_for_sealing().await;
        let bytes = backend
            .store
            .get(&batch_path)
            .await
            .expect("now final")
            .bytes()
            .await
            .expect("batch bytes");
        let batch = TestBatch::decode(bytes).expect("batch");
        assert_eq!(batch.records.len(), 1, "two maximum records exceed B");
        assert_eq!(batch.records[0].len(), 100);
        writer
            .prepare(Bytes::from(vec![0; 79]))
            .await
            .expect_err("R + 1 must fail");
    }
}

#[tokio::test]
async fn headlog_budget_below_b_plus_r_plus_m_is_refused_at_construction() {
    for backend in backends() {
        // H >= B + R alone: a third maximum record cannot fit beside the
        // head's own fields, record envelopes and batch index.
        let bounds = HeadLogConfig {
            head_budget_bytes: 300,
            batch_budget_bytes: 200,
            max_record_bytes: 100,
            batch_max_records: 64,
            max_listed_batches: 16,
            spill_above_bytes: 100,
            newest_payload_max_bytes: 0,
        };
        let error = HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), bounds)
            .await
            .expect_err("H = 300 is below B + R + M");
        let overhead = bounds.head_overhead_bytes().expect("M");
        assert_eq!(
            error.to_string(),
            format!(
                "Invalid head log: head budget 300 is below B + R + M = 200 + 100 + {overhead}; \
                 raise head_budget_bytes or lower the batch or record budget"
            )
        );
        let feasible = HeadLogConfig {
            head_budget_bytes: 300 + overhead,
            ..bounds
        };
        HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), feasible)
            .await
            .expect("H = B + R + M");
        Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            bounds,
            1,
        )
        .await
        .err()
        .expect("a writer refuses the same infeasible budgets");
        let mut writer = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            feasible,
            1,
        )
        .await
        .expect("owner");
        // 78 payload bytes encode to a 100-byte record: every record is R.
        for _ in 0..20 {
            append(&mut writer, Bytes::from(vec![0; 78])).await;
        }
        let head = &writer.state().head;
        assert_eq!(head.commit, 20);
        assert_eq!(
            head.batches.len() * 2 + head.window.len(),
            20,
            "two maximum records per batch"
        );
    }
}

#[tokio::test]
async fn headlog_spills_large_records_and_verifies_them_on_read() {
    for backend in backends() {
        let spilling = HeadLogConfig {
            spill_above_bytes: 70,
            ..config()
        };
        HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), spilling)
            .await
            .expect("create");
        let mut writer = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            spilling,
            1,
        )
        .await
        .expect("owner");
        // Inline below the threshold, spilled above it, and spilled far above R.
        let payloads = [vec![1_u8; 10], vec![2; 78], vec![3; 10_000]];
        let mut receipts = vec![];
        for payload in &payloads {
            receipts.push(append(&mut writer, Bytes::from(payload.clone())).await);
        }
        let spilled = writer
            .state()
            .head
            .window
            .iter()
            .map(|r| {
                let record = Record::decode(r.encoded.as_slice()).expect("record");
                (
                    record.spilled.is_some(),
                    record.payload.len(),
                    r.encoded.len(),
                )
            })
            .collect::<Vec<_>>();
        // The reference record encodes to 58 bytes: id, generation, digest, length.
        assert_eq!(
            spilled,
            vec![(false, 10, 32), (true, 0, 58), (true, 0, 59)],
            "window keeps references, not payloads"
        );
        // Named by the commit its record proposed and the attempt that proposed it.
        let path = backend.prefix.clone().join("records").join(format!(
            "00000000000000000003-{}",
            hex(receipts[2].attempt_id())
        ));
        assert_eq!(
            backend
                .store
                .get(&path)
                .await
                .expect("spilled object")
                .bytes()
                .await
                .expect("bytes"),
            payloads[2]
        );
        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("open");
        assert_eq!(
            opened
                .records
                .iter()
                .map(|r| r.record.payload.to_vec())
                .collect::<Vec<_>>(),
            payloads.to_vec()
        );
        // A spilled object whose bytes no longer match the reference is an error,
        // never a wrong payload.
        backend
            .store
            .put(&path, Bytes::from(vec![4_u8; 10_000]).into())
            .await
            .expect("corrupt spilled object");
        let error = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("corrupt payload must fail the open");
        assert_eq!(
            error.to_string(),
            "Invalid head log: spilled payload does not match its reference"
        );
    }
}

#[derive(Clone, PartialEq, Message)]
struct TestCheckpoint {
    #[prost(bytes = "vec", repeated, tag = "1")]
    attempts: Vec<Vec<u8>>,
    #[prost(uint64, repeated, tag = "4")]
    seen_ms: Vec<u64>,
}

/// The checkpoint's encoding in a checkpoint object, by its trailer.
fn checkpoint_encoding(object: &[u8]) -> &[u8] {
    let len = object.len();
    assert_eq!(&object[len - 8..], b"SPKCKPT1", "trailer");
    let encoded = usize::try_from(u64::from_le_bytes(
        object[len - 16..len - 8].try_into().expect("length"),
    ))
    .expect("length");
    &object[len - 16 - encoded..len - 16]
}

async fn checkpoint_attempts(backend: &Backend, floor: u64) -> usize {
    let bytes = backend
        .store
        .get(
            &backend
                .prefix
                .clone()
                .join("checkpoints")
                .join(format!("{floor:020}")),
        )
        .await
        .expect("checkpoint")
        .bytes()
        .await
        .expect("checkpoint bytes");
    let checkpoint =
        TestCheckpoint::decode(checkpoint_encoding(&bytes)).expect("decode checkpoint");
    assert_eq!(checkpoint.attempts.len(), checkpoint.seen_ms.len());
    checkpoint.attempts.len()
}

/// Checkpoints drop attempt ids older than the horizon on the head's store
/// time, and such an attempt then resolves as `Unresolved`, never `Rejected`.
/// With the default horizon the same history keeps the evidence.
#[tokio::test]
async fn headlog_attempt_evidence_expires_after_the_horizon() {
    for (horizon, expired) in [
        (std::time::Duration::from_millis(50), true),
        (object_store_occ::headlog::DEFAULT_ATTEMPT_HORIZON, false),
    ] {
        for backend in backends() {
            let mut writer = writer(&backend).await;
            writer.set_attempt_horizon(horizon);
            let oldest = append(&mut writer, Bytes::from_static(b"oldest")).await;
            for _ in 0..7 {
                append(&mut writer, Bytes::from_static(b"early")).await;
            }
            let first = *writer.state().head.batches.last().expect("sealed batch");
            writer
                .publish_checkpoint(first, Bytes::from_static(b"first"))
                .await
                .expect("first checkpoint");
            append(&mut writer, Bytes::from_static(b"publishes first")).await;
            assert_eq!(checkpoint_attempts(&backend, first).await as u64, first);
            assert_eq!(
                writer.resolve(&oldest).await.expect("fresh evidence"),
                Outcome::Accepted { commit: 1 }
            );

            // Store time passes the horizon before the next checkpoint.
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            for _ in 0..8 {
                append(&mut writer, Bytes::from_static(b"late")).await;
            }
            let second = *writer.state().head.batches.last().expect("sealed batch");
            writer
                .publish_checkpoint(second, Bytes::from_static(b"second"))
                .await
                .expect("second checkpoint");
            append(&mut writer, Bytes::from_static(b"publishes second")).await;
            let kept = checkpoint_attempts(&backend, second).await as u64;
            if expired {
                assert_eq!(kept, second - first, "only attempts after the first floor");
                assert_eq!(
                    writer.resolve(&oldest).await.expect("expired evidence"),
                    Outcome::Unresolved
                );
            } else {
                assert_eq!(kept, second);
                assert_eq!(
                    writer.resolve(&oldest).await.expect("retained evidence"),
                    Outcome::Accepted { commit: 1 }
                );
            }
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, b| {
        use std::fmt::Write;
        let _ = write!(hex, "{b:02x}");
        hex
    })
}

/// The numbers that name the objects in one of a log's directories: a batch's
/// first commit, a spilled payload's commit, a checkpoint's commit.
async fn numbered(backend: &Backend, directory: &str) -> Vec<u64> {
    let listed: Vec<_> = backend
        .store
        .list(Some(&backend.prefix.clone().join(directory)))
        .try_collect()
        .await
        .expect("list");
    let mut numbers: Vec<u64> = listed
        .iter()
        .map(|meta| {
            let name = meta.location.filename().expect("object name");
            name.split('-')
                .next()
                .and_then(|n| n.parse().ok())
                .expect("numbered object")
        })
        .collect();
    numbers.sort_unstable();
    numbers
}

/// Records 1..=12, every even one spilled. Batches of four; returns the
/// writer with the second batch end staged as a checkpoint and published by a
/// thirteenth record, with that floor.
fn spilling_config() -> HeadLogConfig {
    spilling_config_with(0)
}

/// [`spilling_config`] whose spilled payloads of at most
/// `newest_payload_max_bytes` ride in the head that commits their record.
fn spilling_config_with(newest_payload_max_bytes: usize) -> HeadLogConfig {
    HeadLogConfig {
        spill_above_bytes: 70,
        newest_payload_max_bytes,
        ..config()
    }
}

async fn spilling_log(backend: &Backend) -> (Writer, Vec<Bytes>, Vec<PreparedAttempt>, u64) {
    spilling_log_with(backend, 0).await
}

/// [`spilling_log`] with [`spilling_config_with`].
async fn spilling_log_with(
    backend: &Backend,
    newest_payload_max_bytes: usize,
) -> (Writer, Vec<Bytes>, Vec<PreparedAttempt>, u64) {
    let spilling = spilling_config_with(newest_payload_max_bytes);
    HeadLog::create(Arc::clone(&backend.store), backend.prefix.clone(), spilling)
        .await
        .expect("create");
    let mut writer = Writer::take_over(
        Arc::clone(&backend.store),
        backend.prefix.clone(),
        spilling,
        1,
    )
    .await
    .expect("owner");
    let mut payloads = vec![];
    let mut receipts = vec![];
    for commit in 1..=12_u8 {
        let payload = Bytes::from(vec![commit; if commit % 2 == 0 { 80 } else { 10 }]);
        receipts.push(append(&mut writer, payload.clone()).await);
        payloads.push(payload);
    }
    writer.wait_for_sealing().await;
    let floor = writer.state().head.batches[1];
    writer
        .publish_checkpoint(floor, Bytes::from_static(b"root"))
        .await
        .expect("stage checkpoint");
    let payload = Bytes::from_static(b"publishes the floor");
    receipts.push(append(&mut writer, payload.clone()).await);
    payloads.push(payload);
    assert_eq!(writer.state().head.floor, floor);
    (writer, payloads, receipts, floor)
}

/// Batches, spilled payloads and checkpoints below the floor are deleted once
/// the floor is a retention old, and not before; what is above the floor, the
/// current checkpoint and the evidence that resolves an older commit stay.
#[tokio::test]
async fn headlog_collects_objects_below_the_floor_after_the_retention() {
    // With each spilled payload's object written before its head, and beside it.
    for (backend, newest_payload_max_bytes) in backends()
        .into_iter()
        .map(|backend| (backend, 0))
        .chain(backends().into_iter().map(|backend| (backend, 4096)))
    {
        let (mut writer, payloads, receipts, floor) =
            spilling_log_with(&backend, newest_payload_max_bytes).await;
        assert_eq!(floor, 8, "batches of four end at 4 and 8");
        // A second checkpoint, so one checkpoint is below the floor.
        for commit in 14..=16_u8 {
            let payload = Bytes::from(vec![commit; 10]);
            append(&mut writer, payload).await;
        }
        writer.wait_for_sealing().await;
        let ends = writer.state().head.batches.clone();
        let floor = *ends.last().expect("batch above the floor");
        writer
            .publish_checkpoint(floor, Bytes::from_static(b"second root"))
            .await
            .expect("stage second checkpoint");
        append(
            &mut writer,
            Bytes::from_static(b"publishes the second floor"),
        )
        .await;
        assert_eq!(floor, 12);
        let batches = numbered(&backend, "wal").await;
        let spilled = numbered(&backend, "records").await;
        assert_eq!(batches, vec![1, 5, 9, 13]);
        assert_eq!(spilled, vec![2, 4, 6, 8, 10, 12]);
        assert_eq!(numbered(&backend, "checkpoints").await, vec![8, 12]);

        // Within the retention nothing goes, even from a collector that has
        // seen the floor before.
        let mut patient = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            DEFAULT_RETENTION,
        );
        assert_eq!(patient.collect().await.expect("collect"), None);
        assert_eq!(patient.collect().await.expect("collect"), None);
        assert_eq!(numbered(&backend, "wal").await, batches);

        // Past it, everything below the floor goes, but only once a head
        // written after the floor's publication gives it a stamp: the head
        // that first shows a floor may carry a store time from before it was
        // published.
        let mut collector = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            std::time::Duration::ZERO,
        );
        assert_eq!(collector.collect().await.expect("collect"), None);
        append(&mut writer, Bytes::from_static(b"stamps the floor")).await;
        assert_eq!(
            collector.collect().await.expect("collect"),
            Some(Collected {
                floor: 12,
                deleted: 3 + 6 + 1
            })
        );
        assert_eq!(numbered(&backend, "wal").await, vec![13]);
        assert_eq!(numbered(&backend, "records").await, Vec::<u64>::new());
        assert_eq!(numbered(&backend, "checkpoints").await, vec![12]);
        // Nothing new is due until a newer floor is published.
        assert_eq!(collector.collect().await.expect("collect"), None);

        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("cold open after collection");
        assert_eq!(
            opened.checkpoint_root,
            Some(Bytes::from_static(b"second root"))
        );
        assert_eq!(
            opened.records.iter().map(|r| r.commit).collect::<Vec<_>>(),
            vec![13, 14, 15, 16, 17, 18]
        );
        assert_eq!(opened.records[0].record.payload, payloads[12]);
        // The first commit's batch is gone; the checkpoint still resolves it.
        assert_eq!(
            writer.resolve(&receipts[0]).await.expect("resolve"),
            Outcome::Accepted { commit: 1 }
        );
    }
}

/// A reader that read the head before a collection and fetches what it lists
/// only after the collection, past the retention, opens again from the newer
/// head: it returns that head's state, never a mix of the two.
#[tokio::test]
async fn headlog_open_overtaken_by_collection_reopens_from_the_newer_head() {
    for backend in backends() {
        let (mut writer, payloads, _, floor) = spilling_log(&backend).await;
        let gated = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
        let head = backend.prefix.clone().join("head");
        gated.gate_reads(move |path| path != &head);
        let reader_store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let prefix = backend.prefix.clone();
        let open = tokio::spawn(async move { Reader::open(reader_store, prefix).await });
        gated.wait_gated(1).await;

        // The reader holds the head with floor 8. A newer floor is published
        // and everything below it collected, including that head's checkpoint.
        writer.wait_for_sealing().await;
        let newer = *writer.state().head.batches.last().expect("sealed batch");
        writer
            .publish_checkpoint(newer, Bytes::from_static(b"newer root"))
            .await
            .expect("stage newer checkpoint");
        append(
            &mut writer,
            Bytes::from_static(b"publishes the newer floor"),
        )
        .await;
        let mut collector = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            std::time::Duration::ZERO,
        );
        assert_eq!(collector.collect().await.expect("collect"), None);
        append(&mut writer, Bytes::from_static(b"stamps the newer floor")).await;
        let collected = collector.collect().await.expect("collect");
        assert_eq!(collected.map(|c| c.floor), Some(newer));
        assert!(newer > floor);
        assert_eq!(numbered(&backend, "checkpoints").await, vec![newer]);

        gated.open_reads();
        let (reader, opened) = open.await.expect("join").expect("open retries");
        assert_eq!(reader.state().head.floor, newer);
        assert_eq!(opened.floor, newer);
        assert_eq!(
            opened.checkpoint_root,
            Some(Bytes::from_static(b"newer root"))
        );
        let expected: Vec<u64> = (newer + 1..=15).collect();
        assert_eq!(
            opened.records.iter().map(|r| r.commit).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            opened.records[0].record.payload,
            payloads[usize::try_from(newer).expect("small")]
        );
    }
}

/// `backend` behind a store whose clock a test can move, with a new log at its
/// prefix: a later write then carries a later `LastModified`, as it would after
/// real time passed.
async fn log_with_clock(backend: &Backend) -> Arc<GatedStore> {
    let gated = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
    HeadLog::create(
        Arc::clone(&gated) as Arc<dyn ObjectStore>,
        backend.prefix.clone(),
        config(),
    )
    .await
    .expect("create");
    gated
}

/// Writer 1 stages a checkpoint and stops before the commit that publishes it,
/// as a writer killed after the checkpoint's `PUT` does. Later, writer 2 takes
/// over and stages the checkpoint at the same commit with `root`. Returns the
/// successor, the commit, and what its checkpoint returned.
async fn checkpoint_after_a_stopped_writer(
    backend: &Backend,
    root: &'static [u8],
) -> (Writer, u64, object_store_occ::headlog::Result<()>) {
    let gated = log_with_clock(backend).await;
    let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
    let mut first = Writer::take_over(Arc::clone(&store), backend.prefix.clone(), config(), 1)
        .await
        .expect("first writer");
    for _ in 0..8 {
        append(&mut first, Bytes::from_static(b"before the checkpoint")).await;
    }
    let at = *first.state().head.batches.last().expect("sealed batch");
    first
        .publish_checkpoint(at, Bytes::from_static(b"root"))
        .await
        .expect("first writer stages the checkpoint");
    drop(first);
    gated.advance_clock(std::time::Duration::from_secs(5));
    let mut second = Writer::take_over(store, backend.prefix.clone(), config(), 2)
        .await
        .expect("successor");
    let staged = second
        .publish_checkpoint(at, Bytes::from_static(root))
        .await;
    (second, at, staged)
}

/// Regression test for #16711: a checkpoint that landed but was never published
/// does not block the next writer's checkpoint at the same commit, which then
/// publishes its floor on the next commit.
#[tokio::test]
async fn headlog_checkpoint_staged_by_a_stopped_writer_does_not_block_its_successor() {
    for backend in backends() {
        let (mut second, at, staged) = checkpoint_after_a_stopped_writer(&backend, b"root").await;
        staged.expect("the successor's checkpoint has the same bytes");
        append(&mut second, Bytes::from_static(b"publishes the floor")).await;
        assert_eq!(second.state().head.floor, at);
    }
}

/// The checkpoint at a commit is a function of the log: a different root there
/// is still refused, so an equal object is never confused with a real conflict.
#[tokio::test]
async fn headlog_checkpoint_with_a_different_root_is_still_refused() {
    for backend in backends() {
        let (_, _, staged) = checkpoint_after_a_stopped_writer(&backend, b"other root").await;
        let error = staged.expect_err("a different root at the same commit");
        assert!(
            error
                .to_string()
                .contains("immutable object already exists with different bytes"),
            "{error}"
        );
    }
}

/// Regression test for #16711: the checkpoint's `PUT` lands but its response is
/// lost, and the read that would confirm it fails too. The same writer's next
/// attempt, after the head's store time has moved, succeeds.
#[tokio::test]
async fn headlog_checkpoint_retried_after_a_lost_response_succeeds() {
    use object_store_sim::{Op, fault::Fault};
    for backend in backends() {
        let gated = log_with_clock(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let mut writer = Writer::take_over(store, backend.prefix.clone(), config(), 1)
            .await
            .expect("writer");
        for _ in 0..8 {
            append(&mut writer, Bytes::from_static(b"before the checkpoint")).await;
        }
        let at = *writer.state().head.batches.last().expect("sealed batch");
        let checkpoint = backend
            .prefix
            .clone()
            .join("checkpoints")
            .join(format!("{at:020}"));
        let path = checkpoint.clone();
        gated.arm(Op::Create, move |p| p == &path, Fault::DropResponse);
        let path = checkpoint.clone();
        gated.arm(Op::Get, move |p| p == &path, Fault::Fail);
        writer
            .publish_checkpoint(at, Bytes::from_static(b"root"))
            .await
            .expect_err("the response was lost and the store could not be read");
        backend
            .store
            .head(&checkpoint)
            .await
            .expect("the checkpoint landed");
        gated.advance_clock(std::time::Duration::from_secs(5));
        append(&mut writer, Bytes::from_static(b"moves the head's time")).await;
        writer
            .publish_checkpoint(at, Bytes::from_static(b"root"))
            .await
            .expect("the retry has the same bytes");
        append(&mut writer, Bytes::from_static(b"publishes the floor")).await;
        assert_eq!(writer.state().head.floor, at);
    }
}

/// A checkpoint staged at one batch end uploads while commits continue past
/// another sealed batch. Uploaded but not recorded, it leaves the floor where it
/// was; recorded, it publishes with the next commit, and a reader opens from it
/// with exactly the records above it, while the writer still resolves an
/// attempt below it. A pending attempt refuses both staging and recording.
#[tokio::test]
async fn headlog_checkpoint_staged_beside_commits_publishes_once_recorded() {
    for backend in backends() {
        // The upload reads the sealed batches; holding those reads keeps it in
        // flight while the next commits run.
        let gated = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        HeadLog::create(Arc::clone(&store), backend.prefix.clone(), config())
            .await
            .expect("create");
        let mut writer = Writer::take_over(Arc::clone(&store), backend.prefix.clone(), config(), 1)
            .await
            .expect("take over");
        let mut payloads = vec![];
        let mut receipts = vec![];
        for commit in 1..=8_u8 {
            let payload = Bytes::from(vec![commit; 10]);
            receipts.push(append(&mut writer, payload.clone()).await);
            payloads.push(payload);
        }
        writer.wait_for_sealing().await;
        let at = writer.state().head.batches[0];
        assert_eq!(at, 4, "batches of four end at 4 and 8");
        let wal = backend.prefix.clone().join("wal");
        gated.gate_reads(move |path| path.prefix_matches(&wal));
        let upload = tokio::spawn(
            writer
                .stage_checkpoint(at, Bytes::from_static(b"root at the first batch"))
                .expect("stage"),
        );
        gated.wait_gated(1).await;
        // Commits continue while the upload is held mid-flight, sealing another
        // batch.
        for commit in 9..=12_u8 {
            let payload = Bytes::from(vec![commit; 10]);
            receipts.push(append(&mut writer, payload.clone()).await);
            payloads.push(payload);
        }
        assert!(!upload.is_finished(), "the upload is still held");
        gated.open_reads();
        upload.await.expect("upload task").expect("upload");
        writer.wait_for_sealing().await;
        // Another batch sealed above the staged checkpoint (a batch is cut once
        // the window holds more than four records).
        assert_eq!(writer.state().head.batches, vec![4, 8]);

        // Uploaded but not recorded: the next commit keeps the floor.
        let payload = Bytes::from_static(b"commit 13");
        append(&mut writer, payload.clone()).await;
        payloads.push(payload);
        assert_eq!(writer.state().head.floor, 0);

        writer.record_checkpoint(at).expect("record");
        let payload = Bytes::from_static(b"publishes the floor");
        append(&mut writer, payload.clone()).await;
        payloads.push(payload);
        assert_eq!(writer.state().head.floor, at);

        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("open from the recorded floor");
        assert_eq!(
            opened.checkpoint_root,
            Some(Bytes::from_static(b"root at the first batch"))
        );
        assert_eq!(
            opened.records.iter().map(|r| r.commit).collect::<Vec<_>>(),
            (5..=14).collect::<Vec<u64>>()
        );
        assert_eq!(
            opened
                .records
                .iter()
                .map(|r| r.record.payload.clone())
                .collect::<Vec<_>>(),
            payloads[4..].to_vec()
        );
        assert_eq!(
            writer.resolve(&receipts[0]).await.expect("resolve"),
            Outcome::Accepted { commit: 1 }
        );

        // A pending attempt refuses staging and recording.
        let pending = writer
            .prepare(Bytes::from_static(b"pending"))
            .await
            .expect("prepare");
        let next = *writer.state().head.batches.last().expect("sealed batch");
        let Err(staging) = writer.stage_checkpoint(next, Bytes::from_static(b"root")) else {
            panic!("staging must be refused while an attempt is pending");
        };
        assert!(staging.to_string().contains("pending attempt"), "{staging}");
        let recording = writer
            .record_checkpoint(next)
            .expect_err("recording must be refused while an attempt is pending");
        assert!(
            recording.to_string().contains("pending attempt"),
            "{recording}"
        );
        assert_eq!(
            writer.commit(&pending).await.expect("commit"),
            Outcome::Accepted { commit: 15 }
        );
    }
}

/// A demoted writer's checkpoint upload can outlive its demotion. Held until
/// the next writer has checkpointed at the same batch end and published its
/// floor, the old upload lands as an equal copy rather than a refusal or an
/// overwrite. The old writer is fenced, a reader replays exactly the records
/// above the floor, attempts on both sides of it resolve, and a later writer
/// takes over from that floor and commits.
#[tokio::test]
async fn headlog_demoted_writers_checkpoint_upload_lands_after_the_successors() {
    for backend in backends() {
        let gated = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
        let gated_store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        HeadLog::create(Arc::clone(&gated_store), backend.prefix.clone(), config())
            .await
            .expect("create");
        let mut old = Writer::take_over(
            Arc::clone(&gated_store),
            backend.prefix.clone(),
            config(),
            1,
        )
        .await
        .expect("take over");
        let mut payloads = vec![];
        let mut receipts = vec![];
        for commit in 1..=8_u8 {
            let payload = Bytes::from(vec![commit; 10]);
            receipts.push(append(&mut old, payload.clone()).await);
            payloads.push(payload);
        }
        old.wait_for_sealing().await;
        let at = old.state().head.batches[0];
        assert_eq!(at, 4, "batches of four end at 4 and 8");
        // Every writer derives a batch end's root from the same committed
        // records, so both stage the same bytes.
        let root = Bytes::from_static(b"root at the first batch");
        let wal = backend.prefix.clone().join("wal");
        gated.gate_reads(move |path| path.prefix_matches(&wal));
        let late_upload = tokio::spawn(old.stage_checkpoint(at, root.clone()).expect("stage"));
        gated.wait_gated(1).await;
        let stale = old
            .prepare(Bytes::from_static(b"stale"))
            .await
            .expect("prepare");

        // The next writer reaches the store without the gate.
        let mut next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            2,
        )
        .await
        .expect("successor takes over");
        for commit in 9..=12_u8 {
            let payload = Bytes::from(vec![commit; 10]);
            receipts.push(append(&mut next, payload.clone()).await);
            payloads.push(payload);
        }
        next.stage_checkpoint(at, root.clone())
            .expect("successor stages")
            .await
            .expect("successor uploads");
        next.record_checkpoint(at).expect("successor records");
        let payload = Bytes::from_static(b"publishes the floor");
        receipts.push(append(&mut next, payload.clone()).await);
        payloads.push(payload);
        assert_eq!(next.state().head.floor, at);

        assert!(!late_upload.is_finished(), "the old upload is still held");
        gated.open_reads();
        late_upload
            .await
            .expect("upload task")
            .expect("the old upload lands as an equal copy");
        assert_eq!(
            old.commit(&stale).await.expect("fenced"),
            Outcome::Fenced { head_lease: 2 }
        );

        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("open from the successor's floor");
        assert_eq!(opened.checkpoint_root, Some(root.clone()));
        assert_eq!(
            opened.records.iter().map(|r| r.commit).collect::<Vec<_>>(),
            (5..=13).collect::<Vec<u64>>()
        );
        assert_eq!(
            opened
                .records
                .iter()
                .map(|r| r.record.payload.clone())
                .collect::<Vec<_>>(),
            payloads[4..].to_vec()
        );
        // Each writer resolves its own attempts: the old writer's first, now
        // below the successor's floor, and the successor's first above it.
        assert_eq!(
            old.resolve(&receipts[0])
                .await
                .expect("resolve below the floor"),
            Outcome::Accepted { commit: 1 }
        );
        assert_eq!(
            next.resolve(&receipts[8])
                .await
                .expect("resolve above the floor"),
            Outcome::Accepted { commit: 9 }
        );

        let mut later = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            3,
        )
        .await
        .expect("later writer takes over");
        assert_eq!(later.state().head.floor, at);
        append(&mut later, Bytes::from_static(b"after the race")).await;
        let (_, reopened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("reopen");
        assert_eq!(
            reopened.records.last().map(|r| r.record.payload.clone()),
            Some(Bytes::from_static(b"after the race"))
        );
        assert_eq!(reopened.checkpoint_root, Some(root));
    }
}

/// 100 bytes of `b`.
fn page(b: u8) -> Bytes {
    Bytes::from(vec![b; 100])
}

/// The page of 100 bytes of `b`, by digest and length only.
fn listed(b: u8) -> PageOut {
    PageOut::listed(blake3::hash(&page(b)).as_bytes().to_vec(), 100)
}

/// The root made of a page of 100 bytes of each of `contents`.
fn root_of(contents: &[u8]) -> Bytes {
    contents
        .iter()
        .flat_map(|b| vec![*b; 100])
        .collect::<Vec<u8>>()
        .into()
}

/// After seven more commits, stage `pages` as the checkpoint at the newest
/// batch end, record it, and publish its floor. Returns the floor and what
/// the upload wrote.
async fn floor_with(writer: &mut Writer, pages: Vec<PageOut>) -> (u64, CheckpointUpload) {
    for _ in 0..7 {
        append(writer, Bytes::from_static(b"between checkpoints")).await;
    }
    writer.wait_for_sealing().await;
    let at = *writer.state().head.batches.last().expect("batch");
    let upload = writer
        .stage_checkpoint_pages(at, move || pages)
        .expect("stage")
        .await
        .expect("upload");
    writer.record_checkpoint(at).expect("record");
    append(writer, Bytes::from_static(b"publishes the floor")).await;
    assert_eq!(writer.state().head.floor, at);
    (at, upload)
}

/// [`floor_with`] the pages `contents`, giving the bytes only of those in
/// `changed`, as a caller that encodes only what changed does.
async fn changed_floor(
    writer: &mut Writer,
    contents: &[u8],
    changed: &[u8],
) -> (u64, CheckpointUpload) {
    let pages = contents
        .iter()
        .map(|b| {
            if changed.contains(b) {
                PageOut::new(page(*b))
            } else {
                listed(*b)
            }
        })
        .collect();
    floor_with(writer, pages).await
}

/// The commits of a log's checkpoint objects, sorted.
async fn checkpoint_commits(backend: &Backend) -> Vec<u64> {
    numbered(backend, "checkpoints").await
}

/// The root a reader opens the log to.
async fn opened_root(backend: &Backend) -> Option<Bytes> {
    Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
        .await
        .expect("open")
        .1
        .checkpoint_root
}

fn checkpoint_path(backend: &Backend, at: u64) -> Path {
    backend
        .prefix
        .clone()
        .join("checkpoints")
        .join(format!("{at:020}"))
}

async fn object(backend: &Backend, at: u64) -> Bytes {
    backend
        .store
        .get(&checkpoint_path(backend, at))
        .await
        .expect("checkpoint object")
        .bytes()
        .await
        .expect("bytes")
}

/// Where a checkpoint object's pages start: after its 16-byte header and
/// its index.
fn pages_start(object: &[u8]) -> usize {
    16 + usize::try_from(u64::from_le_bytes(
        object[8..16].try_into().expect("index length"),
    ))
    .expect("index length")
}

/// The fields of a checkpoint a collector and reader check, as stored.
#[derive(Clone, PartialEq, Message)]
struct StoredCheckpoint {
    #[prost(bytes = "vec", tag = "2")]
    incarnation: Vec<u8>,
    #[prost(uint64, tag = "3")]
    commit: u64,
}

/// The checkpoint a checkpoint object holds, by its trailer.
fn unpack(object: &[u8]) -> StoredCheckpoint {
    StoredCheckpoint::decode(checkpoint_encoding(object)).expect("decode")
}

/// A checkpoint object with no pages, holding `checkpoint`, which lists no
/// pack: an empty root.
fn empty_object(checkpoint: &StoredCheckpoint) -> Bytes {
    let mut object = b"SPKPACK1".to_vec();
    object.extend_from_slice(&0_u64.to_le_bytes());
    let encoded = checkpoint.encode_to_vec();
    object.extend_from_slice(&encoded);
    object.extend_from_slice(&(encoded.len() as u64).to_le_bytes());
    object.extend_from_slice(b"SPKCKPT1");
    object.into()
}

/// A checkpoint opens to the concatenation of its pages. A later one writes
/// only the pages its floor does not use and keeps the rest in the older
/// objects; one that would keep fewer than half of an older object's pages
/// writes those again, reading them, so the object can go. A whole root is
/// one page.
#[tokio::test]
async fn headlog_checkpoint_reopens_reuses_and_repacks() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        assert_eq!(
            opened_root(&backend).await,
            Some(Bytes::from_static(b"root"))
        );

        let (_, upload) = changed_floor(&mut writer, &[1, 2, 3], &[1, 2, 3]).await;
        assert_eq!(
            (upload.pages, upload.uploaded_pages, upload.repacked_pages),
            (3, 3, 0)
        );
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3])));

        // Pages 1 and 3 stay in the first object, two of its three pages.
        let (_, upload) = changed_floor(&mut writer, &[1, 9, 3], &[9]).await;
        assert_eq!(
            (
                upload.pages,
                upload.uploaded_pages,
                upload.repacked_pages,
                upload.uploaded_bytes
            ),
            (3, 1, 0, 100)
        );
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 9, 3])));

        let (_, upload) = changed_floor(&mut writer, &[1, 9, 3, 5], &[5]).await;
        assert_eq!((upload.uploaded_pages, upload.repacked_pages), (1, 0));
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 9, 3, 5])));

        // Page 1 is one of the first object's three pages: it is read and
        // written again. Page 5 is all of its object's: it stays.
        let (_, upload) = changed_floor(&mut writer, &[1, 5, 7], &[7]).await;
        assert_eq!(
            (
                upload.uploaded_pages,
                upload.repacked_pages,
                upload.uploaded_bytes
            ),
            (2, 1, 200)
        );
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 5, 7])));

        // A whole root is a checkpoint of one page.
        for _ in 0..7 {
            append(&mut writer, Bytes::from_static(b"between checkpoints")).await;
        }
        writer.wait_for_sealing().await;
        let whole = *writer.state().head.batches.last().expect("batch");
        writer
            .stage_checkpoint(whole, Bytes::from_static(b"a whole root"))
            .expect("stage")
            .await
            .expect("upload");
        writer.record_checkpoint(whole).expect("record");
        append(&mut writer, Bytes::from_static(b"publishes the floor")).await;
        assert_eq!(
            opened_root(&backend).await,
            Some(Bytes::from_static(b"a whole root"))
        );
        assert_eq!(writer.state().head.features, Vec::<String>::new());
    }
}

/// A root whose kept pages interleave with new ones, across several objects,
/// opens in its order; a root that takes an object's pages in another order
/// than the object holds them writes the out-of-order ones again, and opens
/// in its own order.
#[tokio::test]
async fn headlog_checkpoint_rebuilds_page_order_across_objects() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        changed_floor(&mut writer, &[1, 2, 3, 4], &[1, 2, 3, 4]).await;
        let (_, upload) = changed_floor(&mut writer, &[5, 1, 6, 2, 3, 7, 4], &[5, 6, 7]).await;
        assert_eq!((upload.uploaded_pages, upload.repacked_pages), (3, 0));
        assert_eq!(
            opened_root(&backend).await,
            Some(root_of(&[5, 1, 6, 2, 3, 7, 4]))
        );
        // 3 keeps its place; 1 and 2 now follow it, against the first
        // object's order, so they are written again; 4 follows 3 and stays.
        let (_, upload) = changed_floor(&mut writer, &[3, 1, 2, 4, 5, 6, 7], &[]).await;
        assert_eq!(
            (upload.uploaded_pages, upload.repacked_pages),
            (2, 2),
            "pages 1 and 2 move"
        );
        assert_eq!(
            opened_root(&backend).await,
            Some(root_of(&[3, 1, 2, 4, 5, 6, 7]))
        );
    }
}

/// A page given without its bytes must be one the floor's checkpoint uses:
/// one an older checkpoint used, whose object may be gone, is refused.
#[tokio::test]
async fn headlog_checkpoint_refuses_a_page_the_floor_does_not_use() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        changed_floor(&mut writer, &[1, 2, 3], &[1, 2, 3]).await;
        changed_floor(&mut writer, &[1, 9, 3], &[9]).await;
        for _ in 0..7 {
            append(&mut writer, Bytes::from_static(b"between checkpoints")).await;
        }
        writer.wait_for_sealing().await;
        let at = *writer.state().head.batches.last().expect("batch");
        let refused = writer
            .stage_checkpoint_pages(at, || vec![PageOut::new(page(1)), listed(2)])
            .expect("stage")
            .await
            .expect_err("page 2 is not the floor's");
        assert!(
            refused.to_string().contains("not used by the floor"),
            "{refused}"
        );
    }
}

/// An older object whose index or pages changed under its name is refused,
/// by a reader and by a writer that reads its index.
#[tokio::test]
async fn headlog_checkpoint_refuses_a_changed_object() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let (first, _) = changed_floor(&mut writer, &[1, 2, 3], &[1, 2, 3]).await;
        changed_floor(&mut writer, &[1, 2, 3, 4], &[4]).await;
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3, 4])));
        let genuine = object(&backend, first).await;
        let start = pages_start(&genuine);
        let put = async |bytes: Vec<u8>| {
            backend
                .store
                .put(&checkpoint_path(&backend, first), Bytes::from(bytes).into())
                .await
                .expect("change the object in place");
        };

        let mut page_changed = genuine.to_vec();
        page_changed[start + 150] ^= 0xff;
        put(page_changed).await;
        let refused = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("a changed page is refused");
        assert!(
            refused.to_string().contains("does not match its digest"),
            "{refused}"
        );

        let mut index_changed = genuine.to_vec();
        index_changed[start - 1] ^= 0xff;
        put(index_changed).await;
        let refused = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("a changed index is refused");
        assert!(refused.to_string().contains("index differs"), "{refused}");
        // A writer that has not read the index before reads it, and refuses it.
        let mut next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            spilling_config(),
            2,
        )
        .await
        .expect("take over");
        for _ in 0..7 {
            append(&mut next, Bytes::from_static(b"between checkpoints")).await;
        }
        next.wait_for_sealing().await;
        let at = *next.state().head.batches.last().expect("batch");
        let refused = next
            .stage_checkpoint_pages(at, || vec![listed(1), listed(2), listed(3), listed(4)])
            .expect("stage")
            .await
            .expect_err("a changed index is refused");
        assert!(refused.to_string().contains("index differs"), "{refused}");
    }
}

/// Below the floor, the collector keeps each checkpoint object the floor's
/// checkpoint lists a pack in, however old, and deletes the others, an
/// abandoned attempt's included; it keeps any object above the floor. When
/// the floor's object is not the one the head published, it deletes no
/// checkpoint object, and a reader refuses it.
#[tokio::test]
async fn headlog_collects_checkpoint_objects_the_floor_no_longer_lists() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let (first, _) = changed_floor(&mut writer, &[1, 2, 3, 4], &[1, 2, 3, 4]).await;
        let (second, _) = changed_floor(&mut writer, &[1, 2, 3, 5], &[5]).await;
        // What attempts that never recorded leave: an object below the next
        // floor, and one above it, as an upload still running does.
        let incarnation = writer.state().head.incarnation.clone();
        let orphan = |commit| {
            empty_object(&StoredCheckpoint {
                incarnation: incarnation.clone(),
                commit,
            })
        };
        backend
            .store
            .put(
                &checkpoint_path(&backend, second + 1),
                orphan(second + 1).into(),
            )
            .await
            .expect("orphan below");
        let (third, _) = changed_floor(&mut writer, &[1, 2, 3, 6], &[6]).await;
        backend
            .store
            .put(
                &checkpoint_path(&backend, third + 1),
                orphan(third + 1).into(),
            )
            .await
            .expect("orphan above");
        let mut collector = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            std::time::Duration::ZERO,
        );
        assert_eq!(collector.collect().await.expect("collect"), None);
        append(&mut writer, Bytes::from_static(b"stamps the floor")).await;
        let collected = collector.collect().await.expect("collect").expect("due");
        assert_eq!(collected.floor, third);
        // The third keeps pages 1, 2 and 3 in the first object; the spilling
        // log's, the second's and the orphan below the floor go.
        assert_eq!(
            checkpoint_commits(&backend).await,
            vec![first, third, third + 1]
        );
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3, 6])));

        // A stale collector notes the third floor. A fenced writer's delayed
        // upload creates the third checkpoint again, listing no pack after
        // the collection deleted it. Collecting against it would delete the
        // first object, which the published third lists.
        let mut stale = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            std::time::Duration::ZERO,
        );
        assert_eq!(stale.collect().await.expect("collect"), None);
        let genuine = object(&backend, third).await;
        backend
            .store
            .delete(&checkpoint_path(&backend, third))
            .await
            .expect("delete the third checkpoint");
        backend
            .store
            .put_opts(
                &checkpoint_path(&backend, third),
                empty_object(&unpack(&genuine)).into(),
                PutMode::Create.into(),
            )
            .await
            .expect("the deleted checkpoint is created again");
        append(&mut writer, Bytes::from_static(b"stamps the third floor")).await;
        let collected = stale.collect().await.expect("collect").expect("due");
        assert_eq!(collected.floor, third);
        assert_eq!(
            checkpoint_commits(&backend).await,
            vec![first, third, third + 1],
            "nothing is deleted against a checkpoint that is not the head's"
        );
        let refused = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("a checkpoint that is not the head's is refused");
        assert!(
            refused
                .to_string()
                .contains("checkpoint does not match head"),
            "{refused}"
        );
    }
}

/// However many checkpoints each keep every page and add one, a checkpoint
/// lists at most [`MAX_PACKS`] objects, so a reader makes at most that many
/// reads of them and the collector keeps at most that many.
#[tokio::test]
async fn headlog_checkpoint_lists_at_most_max_packs_objects() {
    let requests = Arc::new(GatedStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let backend = Backend {
        store: Arc::clone(&requests) as Arc<dyn ObjectStore>,
        _directory: None,
        prefix: Path::from("memory"),
    };
    let (mut writer, ..) = spilling_log(&backend).await;
    let mut contents = Vec::new();
    for b in 0..(2 * u8::try_from(MAX_PACKS).expect("a small bound") + 3) {
        contents.push(b);
        changed_floor(&mut writer, &contents, &[b]).await;
    }
    let before = requests.log().len();
    assert_eq!(opened_root(&backend).await, Some(root_of(&contents)));
    let checkpoints = backend.prefix.clone().join("checkpoints");
    let reads = requests.log()[before..]
        .iter()
        .filter(|request| request.path.prefix_matches(&checkpoints))
        .count();
    assert!((2..=MAX_PACKS).contains(&reads), "{reads} checkpoint reads");
    let mut collector = Collector::new(
        Arc::clone(&backend.store),
        backend.prefix.clone(),
        std::time::Duration::ZERO,
    );
    assert_eq!(collector.collect().await.expect("collect"), None);
    append(&mut writer, Bytes::from_static(b"stamps the floor")).await;
    collector.collect().await.expect("collect").expect("due");
    let kept = checkpoint_commits(&backend).await.len();
    assert!(
        (2..=MAX_PACKS).contains(&kept),
        "{kept} checkpoint objects kept"
    );
    assert_eq!(kept, reads, "one read per object the floor lists");
    assert_eq!(opened_root(&backend).await, Some(root_of(&contents)));
}

/// A checkpoint that gives up older objects lands, and its writer stops before
/// the commit that publishes it. The published floor still lists those objects:
/// a collection keeps them, and a reader opens that floor's root. The next
/// writer's checkpoint there has the same bytes, and only a collection at the
/// floor it publishes deletes them; the largest object stays throughout.
#[tokio::test]
async fn headlog_objects_given_up_stay_until_the_floor_without_them_is_published() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let mut contents: Vec<u8> = (0..100).collect();
        let (largest, _) = changed_floor(&mut writer, &contents, &contents).await;
        let mut objects = vec![largest];
        while objects.len() < MAX_PACKS {
            let b = *contents.last().expect("a page") + 1;
            contents.push(b);
            let (at, upload) = changed_floor(&mut writer, &contents, &[b]).await;
            assert_eq!((upload.uploaded_pages, upload.repacked_pages), (1, 0));
            objects.push(at);
        }
        let collector = || {
            Collector::new(
                Arc::clone(&backend.store),
                backend.prefix.clone(),
                std::time::Duration::ZERO,
            )
        };
        let floor = writer.state().head.floor;
        let mut before = collector();
        assert_eq!(before.collect().await.expect("collect"), None);

        let old_root = root_of(&contents);
        let new = contents.last().expect("a page") + 1;
        contents.push(new);
        let pages = |contents: &[u8]| -> Vec<PageOut> {
            contents
                .iter()
                .map(|b| {
                    if *b == new {
                        PageOut::new(page(*b))
                    } else {
                        listed(*b)
                    }
                })
                .collect()
        };
        for _ in 0..8 {
            append(&mut writer, Bytes::from_static(b"between checkpoints")).await;
        }
        writer.wait_for_sealing().await;
        let at = *writer.state().head.batches.last().expect("batch");
        let staged = pages(&contents);
        let upload = writer
            .stage_checkpoint_pages(at, move || staged)
            .expect("stage")
            .await
            .expect("upload");
        assert_eq!(
            (upload.uploaded_pages, upload.repacked_beyond_max_packs),
            (MAX_PACKS, MAX_PACKS - 1)
        );
        drop(writer);

        let collected = before.collect().await.expect("collect").expect("due");
        assert_eq!(collected.floor, floor);
        objects.push(at);
        assert_eq!(checkpoint_commits(&backend).await, objects);
        assert_eq!(opened_root(&backend).await, Some(old_root));

        let mut next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            spilling_config(),
            2,
        )
        .await
        .expect("next writer");
        let staged = pages(&contents);
        let again = next
            .stage_checkpoint_pages(at, move || staged)
            .expect("stage")
            .await
            .expect("the same bytes");
        assert_eq!(again.uploaded_pages, upload.uploaded_pages);
        next.record_checkpoint(at).expect("record");
        append(&mut next, Bytes::from_static(b"publishes the floor")).await;
        assert_eq!(next.state().head.floor, at);
        let mut after = collector();
        assert_eq!(after.collect().await.expect("collect"), None);
        assert_eq!(checkpoint_commits(&backend).await, objects);
        append(&mut next, Bytes::from_static(b"stamps the floor")).await;
        after.collect().await.expect("collect").expect("due");
        assert_eq!(checkpoint_commits(&backend).await, vec![largest, at]);
        assert_eq!(opened_root(&backend).await, Some(root_of(&contents)));
    }
}

/// A checkpoint that landed unpublished with other bytes, as one of a version
/// that gives up other objects does, refuses the next writer's there. The
/// checkpoint at the next batch end lands and publishes, and the collector
/// deletes the one never published.
#[tokio::test]
async fn headlog_checkpoint_lands_past_one_another_version_left() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        changed_floor(&mut writer, &[1, 2, 3], &[1, 2, 3]).await;
        for _ in 0..8 {
            append(&mut writer, Bytes::from_static(b"between checkpoints")).await;
        }
        writer.wait_for_sealing().await;
        let left = *writer.state().head.batches.last().expect("batch");
        let other = empty_object(&StoredCheckpoint {
            incarnation: writer.state().head.incarnation.clone(),
            commit: left,
        });
        backend
            .store
            .put(&checkpoint_path(&backend, left), other.into())
            .await
            .expect("the other version's checkpoint");
        let refused = writer
            .stage_checkpoint_pages(left, || {
                vec![listed(1), listed(2), listed(3), PageOut::new(page(4))]
            })
            .expect("stage")
            .await
            .expect_err("other bytes are there");
        assert!(refused.to_string().contains("different bytes"), "{refused}");
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3])));

        let (at, _) = changed_floor(&mut writer, &[1, 2, 3, 4], &[4]).await;
        assert!(at > left);
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3, 4])));
        let mut collector = Collector::new(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            std::time::Duration::ZERO,
        );
        assert_eq!(collector.collect().await.expect("collect"), None);
        append(&mut writer, Bytes::from_static(b"stamps the floor")).await;
        collector.collect().await.expect("collect").expect("due");
        assert!(!checkpoint_commits(&backend).await.contains(&left));
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 3, 4])));
    }
}

/// A reader fetches each older object a checkpoint lists, its index and
/// pages, with one request, however far apart its kept pages lie: pages 1.5
/// MiB apart, which a store's range coalescing would fetch separately.
#[tokio::test]
async fn headlog_reader_reads_each_object_with_one_request() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let big = |b: u8| Bytes::from(vec![b; 3 << 19]);
        let (first, _) = floor_with(
            &mut writer,
            [1_u8, 2, 3, 4]
                .iter()
                .map(|b| PageOut::new(big(*b)))
                .collect(),
        )
        .await;
        floor_with(
            &mut writer,
            [1_u8, 2, 3, 5]
                .iter()
                .map(|b| PageOut::new(big(*b)))
                .collect(),
        )
        .await;
        let requests = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
        let (_, opened) = Reader::open(
            Arc::clone(&requests) as Arc<dyn ObjectStore>,
            backend.prefix.clone(),
        )
        .await
        .expect("open");
        assert_eq!(
            opened.checkpoint_root,
            Some([big(1), big(2), big(3), big(5)].concat().into())
        );
        let first = checkpoint_path(&backend, first);
        assert_eq!(
            requests
                .log()
                .iter()
                .filter(|request| request.path == first)
                .count(),
            1,
            "the first object's index and pages 1 to 3 in one request"
        );
    }
}

/// A writer reads the index of each older object its floor lists once: the
/// next checkpoint it stages reads only the floor's object, while a writer
/// that takes the log over reads each older object's index with one ranged
/// request, and not its pages.
#[tokio::test]
async fn headlog_writer_reads_each_older_index_once() {
    let requests = Arc::new(GatedStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let backend = Backend {
        store: Arc::clone(&requests) as Arc<dyn ObjectStore>,
        _directory: None,
        prefix: Path::from("memory"),
    };
    let (mut writer, ..) = spilling_log(&backend).await;
    let (first, _) = changed_floor(&mut writer, &[1, 2], &[1, 2]).await;
    let (second, _) = changed_floor(&mut writer, &[1, 2, 3], &[3]).await;
    let reads_of = |from: usize, at: u64| -> Vec<String> {
        let path = checkpoint_path(&backend, at);
        requests.log()[from..]
            .iter()
            .filter(|request| request.path == path && request.op == object_store_sim::Op::Get)
            .map(|request| request.mode.clone())
            .collect()
    };
    let before = requests.log().len();
    let (third, _) = changed_floor(&mut writer, &[1, 2, 3, 4], &[4]).await;
    assert_eq!(reads_of(before, first), Vec::<String>::new(), "cached");
    assert_eq!(reads_of(before, second).len(), 1, "the floor's object");

    let mut next = Writer::take_over(
        Arc::clone(&backend.store),
        backend.prefix.clone(),
        spilling_config(),
        2,
    )
    .await
    .expect("take over");
    let (first_index, second_index) = (
        format!("0..{}", pages_start(&object(&backend, first).await)),
        format!("0..{}", pages_start(&object(&backend, second).await)),
    );
    let index = |at: u64| {
        if at == first {
            first_index.clone()
        } else {
            second_index.clone()
        }
    };
    let before = requests.log().len();
    changed_floor(&mut next, &[1, 2, 3, 4, 5], &[5]).await;
    let first_reads = reads_of(before, first);
    assert_eq!(first_reads.len(), 1, "{first_reads:?}");
    assert!(first_reads[0].contains(&index(first)), "{first_reads:?}");
    let second_reads = reads_of(before, second);
    assert_eq!(second_reads.len(), 1, "{second_reads:?}");
    assert!(second_reads[0].contains(&index(second)), "{second_reads:?}");
    assert_eq!(reads_of(before, third).len(), 1, "the floor's object");
}

/// A checkpoint that writes an object's kept pages again reads only those
/// pages, never the gap between them, however small: pages 1 and 2 of an
/// object of seven 100-byte pages are one read, page 6 another, and the four
/// pages between are not read.
#[tokio::test]
async fn headlog_checkpoint_repacks_without_reading_gaps() {
    let requests = Arc::new(GatedStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let backend = Backend {
        store: Arc::clone(&requests) as Arc<dyn ObjectStore>,
        _directory: None,
        prefix: Path::from("memory"),
    };
    let (mut writer, ..) = spilling_log(&backend).await;
    let (first, _) = floor_with(
        &mut writer,
        (1..=7_u8).map(|b| PageOut::new(page(b))).collect(),
    )
    .await;
    floor_with(
        &mut writer,
        (1..=7_u8)
            .map(listed)
            .chain(std::iter::once(PageOut::new(page(9))))
            .collect(),
    )
    .await;
    let start = u64::try_from(pages_start(&object(&backend, first).await)).expect("start");
    let before = requests.log().len();
    let (_, upload) = floor_with(
        &mut writer,
        vec![listed(1), listed(2), listed(6), PageOut::new(page(8))],
    )
    .await;
    assert_eq!(
        (upload.repacked_pages, upload.repacked_bytes),
        (3, 300),
        "pages 1, 2 and 6 are three sevenths of the first object"
    );
    let path = checkpoint_path(&backend, first);
    let mut ranges: Vec<String> = requests.log()[before..]
        .iter()
        .filter(|request| request.path == path)
        .map(|request| request.mode.clone())
        .collect();
    ranges.sort();
    assert_eq!(ranges.len(), 2, "one read per run of pages: {ranges:?}");
    assert!(
        ranges[0].contains(&format!("{}..{}", start, start + 200))
            && ranges[1].contains(&format!("{}..{}", start + 500, start + 600)),
        "{ranges:?}"
    );
    assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 2, 6, 8])));
}

/// A page the root lists twice, which the floor keeps in an older object, is
/// read once and written twice.
#[tokio::test]
async fn headlog_checkpoint_repacks_a_page_listed_twice() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        floor_with(
            &mut writer,
            vec![
                PageOut::new(page(1)),
                PageOut::new(page(2)),
                PageOut::new(page(3)),
            ],
        )
        .await;
        floor_with(
            &mut writer,
            vec![listed(1), listed(2), listed(3), PageOut::new(page(4))],
        )
        .await;
        let (_, upload) = floor_with(&mut writer, vec![listed(1), listed(1)]).await;
        assert_eq!((upload.repacked_pages, upload.uploaded_pages), (2, 2));
        assert_eq!(opened_root(&backend).await, Some(root_of(&[1, 1])));
    }
}

/// A page of no bytes that a checkpoint writes again needs no read: a store
/// refuses an empty range, and the upload must not fail on it.
#[tokio::test]
async fn headlog_checkpoint_repacks_an_empty_page() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let empty = || PageOut::new(Bytes::new());
        let empty_listed = || PageOut::listed(blake3::hash(b"").as_bytes().to_vec(), 0);
        // The first object holds a large page, the empty page and page 4;
        // the second keeps all three; the third keeps only the empty page,
        // one of three, so it is written again. The empty page lies further
        // into the first object than the second object's length.
        let large = Bytes::from(vec![1_u8; 1 << 16]);
        let large_listed = PageOut::listed(blake3::hash(&large).as_bytes().to_vec(), 1 << 16);
        floor_with(
            &mut writer,
            vec![PageOut::new(large), empty(), PageOut::new(page(4))],
        )
        .await;
        floor_with(
            &mut writer,
            vec![
                large_listed,
                empty_listed(),
                listed(4),
                PageOut::new(page(2)),
            ],
        )
        .await;
        let (_, upload) =
            floor_with(&mut writer, vec![empty_listed(), PageOut::new(page(3))]).await;
        assert_eq!((upload.repacked_pages, upload.repacked_bytes), (1, 0));
        assert_eq!(opened_root(&backend).await, Some(page(3)));
    }
}

/// Only the checkpoint a writer last staged can be recorded: an earlier one
/// may keep pages that the later one, published first, does not use, and
/// whose objects the collector deletes. A writer that staged nothing records
/// nothing.
#[tokio::test]
async fn headlog_records_only_the_checkpoint_it_last_staged() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        for commit in 1..=12_u8 {
            append(&mut writer, Bytes::from(vec![commit; 10])).await;
        }
        writer.wait_for_sealing().await;
        let refused = writer
            .record_checkpoint(writer.state().head.batches[0])
            .expect_err("nothing was staged");
        assert!(
            refused.to_string().contains("this writer staged"),
            "{refused}"
        );
        let (first, second) = (
            writer.state().head.batches[0],
            writer.state().head.batches[1],
        );
        writer
            .stage_checkpoint_pages(first, move || vec![PageOut::new(page(1))])
            .expect("stage first")
            .await
            .expect("upload first");
        writer
            .stage_checkpoint_pages(second, move || vec![PageOut::new(page(2))])
            .expect("stage second")
            .await
            .expect("upload second");
        let refused = writer
            .record_checkpoint(first)
            .expect_err("the first is no longer the last staged");
        assert!(refused.to_string().contains("last staged"), "{refused}");
        writer
            .record_checkpoint(second)
            .expect("record the last staged");
        append(&mut writer, Bytes::from_static(b"publishes the floor")).await;
        assert_eq!(writer.state().head.floor, second);
        assert_eq!(opened_root(&backend).await, Some(page(2)));
    }
}

/// A checkpoint as an earlier version wrote it, with the whole root in it.
#[derive(Clone, PartialEq, Message)]
struct WholeRootCheckpoint {
    #[prost(bytes = "bytes", tag = "1")]
    root: Bytes,
    #[prost(bytes = "vec", tag = "3")]
    incarnation: Vec<u8>,
    #[prost(uint64, tag = "4")]
    commit: u64,
}

/// Logs an earlier version wrote are refused, never misread: a head listing
/// `paged-checkpoints` (or any feature but `newest-payload`) is refused, and so is a floor whose
/// checkpoint object holds a whole root, even when the head names its digest,
/// by a reader and by a writer's next checkpoint.
#[tokio::test]
async fn headlog_refuses_logs_of_other_checkpoint_forms() {
    for backend in backends() {
        let (writer, ..) = spilling_log(&backend).await;
        assert_eq!(writer.state().head.features, Vec::<String>::new());
        assert_eq!(
            opened_root(&backend).await,
            Some(Bytes::from_static(b"root"))
        );
        let floor = writer.state().head.floor;
        let old = WholeRootCheckpoint {
            root: Bytes::from_static(b"root"),
            incarnation: writer.state().head.incarnation.clone(),
            commit: floor,
        }
        .encode_to_vec();
        backend
            .store
            .put(&checkpoint_path(&backend, floor), old.clone().into())
            .await
            .expect("write a whole-root checkpoint");
        let mut head = writer.state().head.clone();
        head.floor_checkpoint = blake3::hash(&old).as_bytes().to_vec();
        conditional_put(
            backend.store.as_ref(),
            &backend.prefix.clone().join("head"),
            head.encode_to_vec().into(),
            &Expected::Version(writer.state().version.clone()),
        )
        .await
        .expect("name the whole-root checkpoint");
        let refused = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("a whole-root checkpoint is refused");
        assert!(
            refused.to_string().contains("header or trailer"),
            "{refused}"
        );
        // A writer reads no checkpoint to take the log over; its next
        // checkpoint reads the floor's, and is refused.
        let mut writer = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            config(),
            2,
        )
        .await
        .expect("take over");
        for _ in 0..7 {
            append(&mut writer, Bytes::from_static(b"between checkpoints")).await;
        }
        writer.wait_for_sealing().await;
        let at = *writer.state().head.batches.last().expect("batch");
        assert!(at > floor, "a later checkpoint");
        let refused = writer
            .stage_checkpoint(at, Bytes::from_static(b"next root"))
            .expect("stage")
            .await
            .expect_err("a whole-root floor checkpoint is refused");
        assert!(
            refused.to_string().contains("header or trailer"),
            "{refused}"
        );
    }
    for backend in backends() {
        let writer = writer(&backend).await;
        let mut head = writer.state().head.clone();
        head.features = vec!["paged-checkpoints".into()];
        conditional_put(
            backend.store.as_ref(),
            &backend.prefix.clone().join("head"),
            head.encode_to_vec().into(),
            &Expected::Version(writer.state().version.clone()),
        )
        .await
        .expect("rewrite the head");
        let refused = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("paged checkpoints are refused");
        assert!(refused.to_string().contains("features"), "{refused}");
    }
}

/// A log whose spilled payloads of at most 4,096 bytes ride in the head that
/// commits their record.
fn newest_payload_config() -> HeadLogConfig {
    HeadLogConfig {
        spill_above_bytes: 70,
        newest_payload_max_bytes: 4096,
        ..config()
    }
}

/// A new log with [`newest_payload_config`] behind a store whose requests a
/// test can hold or fail, and its first writer.
async fn newest_payload_log(backend: &Backend) -> (Arc<GatedStore>, Writer) {
    let gated = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
    let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
    HeadLog::create(
        Arc::clone(&store),
        backend.prefix.clone(),
        newest_payload_config(),
    )
    .await
    .expect("create");
    let writer = Writer::take_over(store, backend.prefix.clone(), newest_payload_config(), 1)
        .await
        .expect("owner");
    (gated, writer)
}

/// The object of the spilled payload of `receipt`'s record at `commit`.
fn spilled_object(backend: &Backend, commit: u64, receipt: &PreparedAttempt) -> Path {
    backend
        .prefix
        .clone()
        .join("records")
        .join(format!("{commit:020}-{}", hex(receipt.attempt_id())))
}

/// Matches the objects of a log's spilled payloads.
fn spilled_objects(backend: &Backend) -> impl Fn(&Path) -> bool + Send + Sync + 'static {
    let records = backend.prefix.clone().join("records");
    move |path| path.prefix_matches(&records)
}

/// Whether each window record of `writer`'s head is spilled, and its payload's
/// length in the window.
fn window_forms(writer: &Writer) -> Vec<(bool, usize)> {
    writer
        .state()
        .head
        .window
        .iter()
        .map(|entry| {
            let record = Record::decode(entry.encoded.as_slice()).expect("record");
            (record.spilled.is_some(), record.payload.len())
        })
        .collect()
}

async fn object_bytes(backend: &Backend, path: &Path) -> Option<Bytes> {
    match backend.store.get(path).await {
        Ok(result) => Some(result.bytes().await.expect("bytes")),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => panic!("read {path}: {error}"),
    }
}

async fn opened_payloads(backend: &Backend) -> Vec<Bytes> {
    let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
        .await
        .expect("open");
    opened
        .records
        .into_iter()
        .map(|entry| entry.record.payload)
        .collect()
}

/// A spilled payload within the bound rides in the head that commits its
/// record, beyond the head budget, while its own object is written beside
/// that head: a reader that opens or polls before the object exists takes the
/// payload from the head. The next head refers to the object and holds no
/// payload.
#[tokio::test]
async fn headlog_newest_payload_is_read_from_its_head_before_its_object_exists() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        let (mut polling, _) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("open before the commit");
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let large = Bytes::from(vec![7_u8; 4000]);
        let receipt = append(&mut writer, large.clone()).await;
        let held = gated.wait_held(None).await;
        let object = spilled_object(&backend, 1, &receipt);

        assert_eq!(writer.state().head.newest_payload, Some(large.clone()));
        assert_eq!(window_forms(&writer), vec![(true, 0)]);
        assert_eq!(writer.state().head.features, vec!["newest-payload"]);
        let stored = object_bytes(&backend, &backend.prefix.clone().join("head"))
            .await
            .expect("head");
        assert!(
            stored.len() > newest_payload_config().head_budget_bytes,
            "the stored head of {} bytes holds the payload outside its budget",
            stored.len()
        );
        assert_eq!(object_bytes(&backend, &object).await, None);
        assert_eq!(opened_payloads(&backend).await, vec![large.clone()]);
        match polling.poll().await.expect("poll") {
            Poll::Records(records) => assert_eq!(
                records
                    .into_iter()
                    .map(|entry| (entry.commit, entry.record.payload))
                    .collect::<Vec<_>>(),
                vec![(1, large.clone())]
            ),
            other => panic!("expected the record, got {other:?}"),
        }

        gated.deliver(held).await.expect("the object lands");
        gated.respond(held).expect("answer its write");
        let small = Bytes::from_static(b"small");
        append(&mut writer, small.clone()).await;
        assert_eq!(writer.state().head.newest_payload, None);
        assert_eq!(window_forms(&writer), vec![(true, 0), (false, 5)]);
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        assert_eq!(opened_payloads(&backend).await, vec![large, small]);
    }
}

/// The write of a payload's object beside its head fails: the commit stands,
/// and the next commit writes the object from the head's copy before its head
/// drops the payload. When that write fails too, no later head is prepared
/// and the head goes on holding the payload, until a write succeeds.
#[tokio::test]
async fn headlog_newest_payload_object_is_written_before_a_head_drops_the_payload() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Fail,
        );
        let first = Bytes::from(vec![1_u8; 3000]);
        let first_receipt = append(&mut writer, first.clone()).await;
        // Both writes of the second payload's object fail: the one beside
        // its head, and the next commit's.
        for _ in 0..2 {
            gated.arm_put(
                object_store_sim::Op::Create,
                |_, payload| {
                    payload
                        .iter()
                        .next()
                        .is_some_and(|chunk| chunk.first() == Some(&2))
                },
                object_store_sim::fault::Fault::Fail,
            );
        }
        let second = Bytes::from(vec![2_u8; 3000]);
        let second_receipt = append(&mut writer, second.clone()).await;
        let first_object = spilled_object(&backend, 1, &first_receipt);
        assert_eq!(
            object_bytes(&backend, &first_object).await,
            Some(first.clone()),
            "the second commit wrote the first payload's object"
        );
        let applied = gated
            .log()
            .into_iter()
            .filter(|applied| applied.path == first_object)
            .map(|applied| applied.op)
            .collect::<Vec<_>>();
        assert_eq!(
            applied
                .iter()
                .filter(|op| **op == object_store_sim::Op::Create)
                .count(),
            1,
            "created once, by the second commit, after the write beside its head failed: {applied:?}"
        );
        assert_eq!(writer.state().head.newest_payload, Some(second.clone()));

        let error = writer
            .prepare(Bytes::from_static(b"third"))
            .await
            .expect_err("no head drops a payload whose object is not written");
        assert!(
            matches!(error, object_store_occ::headlog::Error::Storage { .. }),
            "{error}"
        );
        assert_eq!(writer.state().head.commit, 2);
        assert_eq!(
            object_bytes(&backend, &spilled_object(&backend, 2, &second_receipt)).await,
            None
        );
        assert_eq!(
            opened_payloads(&backend).await,
            vec![first.clone(), second.clone()]
        );

        let third = Bytes::from_static(b"third");
        append(&mut writer, third.clone()).await;
        assert_eq!(
            object_bytes(&backend, &spilled_object(&backend, 2, &second_receipt)).await,
            Some(second.clone())
        );
        assert_eq!(opened_payloads(&backend).await, vec![first, second, third]);
    }
}

/// A writer stops after its head committed a payload and before the payload's
/// object was written. The next writer writes the object from the head it
/// takes over, and its own head holds no payload; a writer resumed at the same
/// generation writes it before its first commit.
#[tokio::test]
async fn headlog_next_writer_writes_the_newest_payload_object_a_stopped_writer_left() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let large = Bytes::from(vec![9_u8; 2500]);
        let receipt = append(&mut first, large.clone()).await;
        gated.wait_held(None).await;
        drop(first);
        let object = spilled_object(&backend, 1, &receipt);
        assert_eq!(object_bytes(&backend, &object).await, None);

        // Resumed at its own generation, the writer finds the payload in the
        // head and no write of its own to wait for.
        let mut resumed = Writer::resume(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            1,
        )
        .await
        .expect("resume");
        assert_eq!(resumed.state().head.newest_payload, Some(large.clone()));
        let prepared = resumed
            .prepare(Bytes::from_static(b"never sent"))
            .await
            .expect("prepare");
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        drop((resumed, prepared));
        backend.store.delete(&object).await.expect("delete");

        let mut second = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .expect("take over");
        assert_eq!(second.state().head.lease, 2);
        assert_eq!(second.state().head.newest_payload, None);
        assert_eq!(window_forms(&second), vec![(true, 0)]);
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        assert_eq!(opened_payloads(&backend).await, vec![large.clone()]);
        let small = Bytes::from_static(b"after the takeover");
        append(&mut second, small.clone()).await;
        assert_eq!(opened_payloads(&backend).await, vec![large, small]);
    }
}

/// A head whose payload is not the one its newest record refers to is refused
/// by a reader and by a writer taking the log over, which writes nothing; so
/// is a head that holds a payload without listing the feature.
#[tokio::test]
async fn headlog_head_payload_that_does_not_match_its_record_is_refused() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let receipt = append(&mut writer, Bytes::from(vec![5_u8; 1000])).await;
        gated.wait_held(None).await;
        drop(writer);
        let head_path = backend.prefix.clone().join("head");
        let stored = object_bytes(&backend, &head_path).await.expect("head");
        let head = object_store_occ::headlog::Head::decode(stored).expect("decode");

        let mut other_payload = head.clone();
        other_payload.newest_payload = Some(Bytes::from(vec![6_u8; 1000]));
        backend
            .store
            .put(&head_path, other_payload.encode_to_vec().into())
            .await
            .expect("replace the head");
        let refused = "Invalid head log: spilled payload does not match its reference";
        let error = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect_err("a reader refuses the payload");
        assert_eq!(error.to_string(), refused);
        let error = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .err()
        .expect("a takeover refuses the payload");
        assert_eq!(error.to_string(), refused);
        assert_eq!(
            object_bytes(&backend, &spilled_object(&backend, 1, &receipt)).await,
            None,
            "the refused takeover wrote no object"
        );

        for broken in [
            object_store_occ::headlog::Head {
                features: vec![],
                ..head.clone()
            },
            object_store_occ::headlog::Head {
                newest_payload: Some(Bytes::from(vec![5_u8; 999])),
                ..head.clone()
            },
        ] {
            backend
                .store
                .put(&head_path, broken.encode_to_vec().into())
                .await
                .expect("replace the head");
            let error = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect_err("an inconsistent head is refused");
            assert_eq!(
                error.to_string(),
                "Invalid head log: head holds a payload its newest record does not refer to"
            );
        }
    }
}

/// The record that fills a batch holds its payload in the head: the batch is
/// copied with the record's reference while the payload's object is still
/// unwritten, a head that would list the batch is not written while that
/// object cannot be, and a reader gets every payload before and after.
#[tokio::test]
async fn headlog_batch_of_a_record_whose_payload_the_head_holds() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        let mut payloads = vec![];
        for small in [b"one", b"two"] {
            payloads.push(Bytes::from_static(small));
            append(&mut writer, Bytes::from_static(small)).await;
        }
        payloads.push(Bytes::from_static(b"three"));
        append(&mut writer, Bytes::from_static(b"three")).await;
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let large = Bytes::from(vec![4_u8; 3500]);
        payloads.push(large.clone());
        let receipt = append(&mut writer, large.clone()).await;
        let held = gated.wait_held(None).await;
        writer.wait_for_sealing().await;
        assert!(writer.sealing_error().is_none());
        let batch = backend
            .prefix
            .clone()
            .join("wal")
            .join(format!("{:020}", 1));
        assert!(
            object_bytes(&backend, &batch).await.is_some(),
            "the batch of commits 1 to 4 is copied"
        );
        let object = spilled_object(&backend, 4, &receipt);
        assert_eq!(object_bytes(&backend, &object).await, None);
        assert_eq!(writer.state().head.batches, Vec::<u64>::new());
        assert_eq!(opened_payloads(&backend).await, payloads);

        // The next head would list the batch and drop the payload: neither
        // the write beside the head nor the next commit's can write the
        // object, so that head is not written.
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Fail,
        );
        gated
            .drop_response(held)
            .expect("the write beside the head fails");
        let error = writer
            .prepare(Bytes::from_static(b"five"))
            .await
            .expect_err("no head lists a batch while its record's payload has no object");
        assert!(
            matches!(error, object_store_occ::headlog::Error::Storage { .. }),
            "{error}"
        );
        let (stored, _) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("open");
        let stored = &stored.state().head;
        assert_eq!(
            (
                stored.commit,
                stored.batches.clone(),
                stored.newest_payload.clone()
            ),
            (4, vec![], Some(large.clone())),
            "the stored head still holds the payload and lists no batch"
        );
        assert_eq!(object_bytes(&backend, &object).await, None);
        assert_eq!(opened_payloads(&backend).await, payloads);

        payloads.push(Bytes::from_static(b"five"));
        append(&mut writer, Bytes::from_static(b"five")).await;
        assert_eq!(writer.state().head.batches, vec![4]);
        assert_eq!(writer.state().head.newest_payload, None);
        assert_eq!(object_bytes(&backend, &object).await, Some(large));
        assert_eq!(opened_payloads(&backend).await, payloads);
    }
}

/// A writer dropped while the object of its head's payload is being written
/// stops that write, so nothing of it outlives the writer. The next writer
/// writes the object from the head's copy, and the stopped write, if the store
/// still applies it, finds the object there.
#[tokio::test]
async fn headlog_dropped_writer_stops_the_write_of_its_payload_object() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let large = Bytes::from(vec![6_u8; 3000]);
        let receipt = append(&mut writer, large.clone()).await;
        let held = gated.wait_held(None).await;
        let object = spilled_object(&backend, 1, &receipt);
        assert!(
            Arc::strong_count(&gated) > 1,
            "premise: the writer and its write hold the store"
        );

        drop(writer);
        let started = std::time::Instant::now();
        while Arc::strong_count(&gated) > 1 {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the write of a dropped writer still holds the store: {} handles",
                Arc::strong_count(&gated)
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(object_bytes(&backend, &object).await, None);

        let next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .expect("the next writer");
        assert_eq!(next.state().head.newest_payload, None);
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        // A store may still apply the request of a stopped write. It carries
        // the same bytes: a store answers that the object exists, or accepts
        // the identical create, and the object is unchanged either way.
        let late = gated.deliver(held).await;
        assert!(
            matches!(late, Ok(_) | Err(object_store::Error::AlreadyExists { .. })),
            "a stopped write the store applies late finds the object: {late:?}"
        );
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        assert_eq!(opened_payloads(&backend).await, vec![large]);
    }
}

/// A spilled payload above the bound is written before the head that commits
/// its record, which holds no payload.
#[tokio::test]
async fn headlog_payload_above_the_bound_is_written_before_its_head() {
    for backend in backends() {
        let (gated, mut writer) = newest_payload_log(&backend).await;
        let large = Bytes::from(vec![8_u8; 4097]);
        let receipt = append(&mut writer, large.clone()).await;
        assert_eq!(writer.state().head.newest_payload, None);
        assert_eq!(writer.state().head.features, Vec::<String>::new());
        let object = spilled_object(&backend, 1, &receipt);
        let log = gated.log();
        let written = log
            .iter()
            .position(|applied| applied.path == object)
            .expect("the payload's object is written");
        let committed = log
            .iter()
            .rposition(|applied| applied.path == backend.prefix.clone().join("head"))
            .expect("the head is written");
        assert!(
            written < committed,
            "object at {written}, head at {committed}"
        );
        assert_eq!(opened_payloads(&backend).await, vec![large]);
    }
}

/// Hold the next conditional write of `backend`'s head sent through `gated`.
fn hold_next_head_write(gated: &GatedStore, backend: &Backend) {
    let head = backend.prefix.clone().join("head");
    gated.arm(
        object_store_sim::Op::Cas,
        move |path: &Path| *path == head,
        object_store_sim::fault::Fault::Hold,
    );
}

/// Let the store apply the held head write `id`, which it refuses because the
/// head changed after the write's sender read it, and give the sender that
/// refusal.
async fn refuse_head_write(gated: &GatedStore, id: u64) {
    let refused = gated.deliver(id).await;
    assert!(
        matches!(refused, Err(object_store::Error::Precondition { .. })),
        "the store refuses a write of a head that changed: {refused:?}"
    );
    gated.answer(id).expect("answer the refused write");
}

/// What a takeover's caller gets when the head was taken by someone else.
fn head_conflict(backend: &Backend) -> String {
    format!(
        "Head log conditional write error: Another writer changed '{}' first",
        backend.prefix.clone().join("head")
    )
}

/// The writer a takeover replaces may commit after the takeover read the head
/// and before it wrote its own. The takeover is then made again from that
/// head: it keeps the record committed in between, writes the object of that
/// record's payload when the head was the only place storing it, and fences
/// the writer it replaces.
#[tokio::test]
async fn headlog_takeover_overtaken_by_the_writer_it_replaces_is_made_again() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let before = Bytes::from_static(b"before the takeover");
        append(&mut first, before.clone()).await;

        hold_next_head_write(&gated, &backend);
        let taking_over = tokio::spawn(Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        ));
        let takeover_write = gated.wait_held(None).await;

        // The record committed in between has its payload in the head alone:
        // the write of the payload's own object never reaches the store.
        gated.arm(
            object_store_sim::Op::Create,
            spilled_objects(&backend),
            object_store_sim::fault::Fault::Hold,
        );
        let large = Bytes::from(vec![8_u8; 3000]);
        let receipt = append(&mut first, large.clone()).await;
        let payload_write = gated.wait_held(Some(takeover_write)).await;
        let object = spilled_object(&backend, 2, &receipt);
        assert_eq!(object_bytes(&backend, &object).await, None);

        refuse_head_write(&gated, takeover_write).await;
        let mut second = taking_over
            .await
            .expect("the takeover's task")
            .expect("the takeover is made again from the newer head");
        assert_eq!(
            (second.state().head.lease, second.state().head.commit),
            (2, 2)
        );
        assert_eq!(second.state().head.newest_payload, None);
        assert_eq!(
            window_forms(&second),
            vec![(false, before.len()), (true, 0)]
        );
        assert_eq!(object_bytes(&backend, &object).await, Some(large.clone()));
        assert_eq!(
            opened_payloads(&backend).await,
            vec![before.clone(), large.clone()]
        );

        // The writer it replaced is fenced once its own write of the payload's
        // object, applied late, has found the object there.
        let late = gated.deliver(payload_write).await;
        assert!(
            matches!(late, Ok(_) | Err(object_store::Error::AlreadyExists { .. })),
            "a late write of the payload's object finds the object: {late:?}"
        );
        gated.answer(payload_write).expect("answer the late write");
        let stale = first
            .prepare(Bytes::from_static(b"must never land"))
            .await
            .expect("a proposal of the replaced writer");
        assert_eq!(
            first.commit(&stale).await.expect("fenced"),
            Outcome::Fenced { head_lease: 2 }
        );
        let small = Bytes::from_static(b"after the takeover");
        append(&mut second, small.clone()).await;
        assert_eq!(opened_payloads(&backend).await, vec![before, large, small]);
    }
}

/// A takeover that finds the head at its own generation after its write was
/// refused does not make itself again: another candidate may have used the
/// generation, so its caller gets the conflict and the other candidate keeps
/// the log.
#[tokio::test]
async fn headlog_takeover_refused_by_a_head_at_its_generation_is_not_made_again() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let before = Bytes::from_static(b"before the takeover");
        append(&mut first, before.clone()).await;
        drop(first);

        hold_next_head_write(&gated, &backend);
        let taking_over = tokio::spawn(Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        ));
        let takeover_write = gated.wait_held(None).await;
        let mut other = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .expect("the other candidate");

        refuse_head_write(&gated, takeover_write).await;
        let error = taking_over
            .await
            .expect("the takeover's task")
            .err()
            .expect("the generation is the other candidate's");
        assert_eq!(error.to_string(), head_conflict(&backend));
        let small = Bytes::from_static(b"the other candidate's");
        append(&mut other, small.clone()).await;
        assert_eq!(opened_payloads(&backend).await, vec![before, small]);
    }
}

/// A takeover reads the head again a bounded number of times. While the writer
/// it replaces commits before each of its head writes, its caller gets the
/// conflict after the last of them, and the log stays that writer's.
#[tokio::test]
async fn headlog_takeover_overtaken_at_every_write_gives_its_caller_the_conflict() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        hold_next_head_write(&gated, &backend);
        let taking_over = tokio::spawn(Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        ));
        let mut held = gated.wait_held(None).await;
        let mut committed = Vec::new();
        for round in 0..=object_store_occ::headlog::TAKEOVER_REREADS {
            let payload = Bytes::from(format!("commit {round} overtakes the takeover"));
            append(&mut first, payload.clone()).await;
            committed.push(payload);
            if round < object_store_occ::headlog::TAKEOVER_REREADS {
                hold_next_head_write(&gated, &backend);
                refuse_head_write(&gated, held).await;
                held = gated.wait_held(Some(held)).await;
            } else {
                refuse_head_write(&gated, held).await;
            }
        }
        let error = taking_over
            .await
            .expect("the takeover's task")
            .err()
            .expect("every head write of the takeover was overtaken");
        assert_eq!(error.to_string(), head_conflict(&backend));

        let last = Bytes::from_static(b"still the first writer's log");
        append(&mut first, last.clone()).await;
        committed.push(last);
        assert_eq!(first.state().head.lease, 1);
        assert_eq!(opened_payloads(&backend).await, committed);
    }
}

/// A takeover's head write can land and still be answered with a conflict: the
/// store client's retry of a request whose first try landed fails its
/// condition. The head then holds the takeover's generation, which another
/// candidate could have written, so the takeover is not made again: its
/// caller gets the conflict, and resumes the generation once it has
/// arbitrated that it is its own.
#[tokio::test]
async fn headlog_takeover_that_landed_behind_a_conflict_is_resumed_by_its_caller() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let before = Bytes::from_static(b"before the takeover");
        append(&mut first, before.clone()).await;
        drop(first);

        let head = backend.prefix.clone().join("head");
        gated.arm(
            object_store_sim::Op::Cas,
            move |path: &Path| *path == head,
            object_store_sim::fault::Fault::RetriedConflict,
        );
        let error = Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .err()
        .expect("the store answered the write it applied with a conflict");
        assert_eq!(error.to_string(), head_conflict(&backend));

        let mut resumed = Writer::resume(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        )
        .await
        .expect("resume the generation the write took");
        assert_eq!(
            (resumed.state().head.lease, resumed.state().head.commit),
            (2, 1)
        );
        let small = Bytes::from_static(b"after the takeover");
        append(&mut resumed, small.clone()).await;
        assert_eq!(opened_payloads(&backend).await, vec![before, small]);
    }
}

/// Two candidates for one generation, both overtaken by the writer they
/// replace: the first whose write is refused is made again and takes the log;
/// the second then finds the head at its generation and gets the conflict, so
/// one writer holds the generation.
#[tokio::test]
async fn headlog_two_takeovers_at_one_generation_overtaken_together_leave_one_writer() {
    for backend in backends() {
        let (gated, mut first) = newest_payload_log(&backend).await;
        let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
        let before = Bytes::from_static(b"before the takeovers");
        append(&mut first, before.clone()).await;

        hold_next_head_write(&gated, &backend);
        hold_next_head_write(&gated, &backend);
        let one = tokio::spawn(Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        ));
        let write_of_one = gated.wait_held(None).await;
        let other = tokio::spawn(Writer::take_over(
            Arc::clone(&store),
            backend.prefix.clone(),
            newest_payload_config(),
            2,
        ));
        let write_of_other = gated.wait_held(Some(write_of_one)).await;
        let between = Bytes::from_static(b"committed in between");
        append(&mut first, between.clone()).await;

        refuse_head_write(&gated, write_of_one).await;
        let mut winner = one
            .await
            .expect("the first takeover's task")
            .expect("the first takeover is made again");
        assert_eq!(
            (winner.state().head.lease, winner.state().head.commit),
            (2, 2)
        );
        refuse_head_write(&gated, write_of_other).await;
        let error = other
            .await
            .expect("the second takeover's task")
            .err()
            .expect("the generation is the first takeover's");
        assert_eq!(error.to_string(), head_conflict(&backend));

        let small = Bytes::from_static(b"after the takeovers");
        append(&mut winner, small.clone()).await;
        assert_eq!(
            opened_payloads(&backend).await,
            vec![before, between, small]
        );
    }
}

#[tokio::test]
async fn headlog_copy_ignores_lower_head_in_same_incarnation() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let path = backend.prefix.clone().join("head");
        let previous = backend
            .store
            .get(&path)
            .await
            .expect("old head")
            .bytes()
            .await
            .expect("old head bytes");
        append(&mut writer, Bytes::from_static(b"first")).await;
        let (mut ordinary, _) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("ordinary reader");
        let (mut copy, _) =
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect("copy reader");
        backend
            .store
            .put(&path, previous.into())
            .await
            .expect("old head arrives");
        assert!(matches!(
            ordinary.poll().await,
            Err(object_store_occ::headlog::Error::Invalid { reason })
                if reason == "reader observed a replaced or regressing log"
        ));
        assert_eq!(copy.poll().await.expect("lower head"), Poll::Unchanged);
        assert_eq!(copy.state().head.commit, 1);
    }
}

#[tokio::test]
async fn headlog_copy_retries_batch_without_advancing() {
    for backend in backends() {
        let mut writer = writer(&backend).await;
        let (mut reader, _) =
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect("copy reader");
        for row in 1..=10 {
            append(&mut writer, Bytes::from(vec![row])).await;
        }
        let path = backend
            .prefix
            .clone()
            .join("wal")
            .join("00000000000000000001");
        let bytes = backend
            .store
            .get(&path)
            .await
            .expect("batch")
            .bytes()
            .await
            .expect("batch bytes");
        backend
            .store
            .delete(&path)
            .await
            .expect("batch has not arrived");
        assert_eq!(
            reader.poll().await.expect("pending batch"),
            Poll::NotArrived
        );
        assert_eq!(reader.state().head.commit, 0);
        backend
            .store
            .put(&path, bytes.into())
            .await
            .expect("batch arrives");
        let Poll::Records(records) = reader.poll().await.expect("arrived batch") else {
            panic!("expected ten records");
        };
        assert_eq!(
            records
                .iter()
                .map(|entry| (entry.commit, entry.record.payload[0]))
                .collect::<Vec<_>>(),
            (1..=10u8)
                .map(|row| (u64::from(row), row))
                .collect::<Vec<_>>()
        );
    }
}

/// A copy that has not yet received an older object its floor lists reports
/// it as not arrived, and opens once it has.
#[tokio::test]
async fn headlog_copy_open_reports_missing_checkpoint_object() {
    for backend in backends() {
        let (mut writer, ..) = spilling_log(&backend).await;
        let (first, _) = changed_floor(&mut writer, &[1, 2], &[1, 2]).await;
        let (floor, _) = changed_floor(&mut writer, &[1, 2, 3], &[3]).await;
        let path = checkpoint_path(&backend, first);
        let bytes = object(&backend, first).await;
        backend
            .store
            .delete(&path)
            .await
            .expect("object has not arrived");
        let requests = Arc::new(GatedStore::new(Arc::clone(&backend.store)));
        let copy = Arc::clone(&requests) as Arc<dyn ObjectStore>;
        assert!(matches!(
            Reader::open_with_late_arrival(copy, backend.prefix.clone()).await,
            Err(object_store_occ::headlog::Error::NotArrived {
                source: object_store::Error::NotFound { .. },
            })
        ));
        let head = backend.prefix.clone().join("head");
        assert_eq!(
            requests
                .log()
                .iter()
                .filter(|request| request.path == head)
                .count(),
            1,
            "a copy open reads only its original head",
        );
        backend
            .store
            .put(&path, bytes.into())
            .await
            .expect("object arrives");
        let (_, opened) =
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect("complete open");
        assert_eq!(opened.floor, floor);
        assert_eq!(opened.checkpoint_root, Some(root_of(&[1, 2, 3])));
    }
}

/// A copy of a log whose spilled payloads ride in their heads. The newest
/// record's payload is read from the head, before its object exists. A record
/// whose payload object has not arrived at the copy is not read: the open
/// reports it, and a poll retries without advancing until the object arrives.
#[tokio::test]
async fn headlog_copy_waits_for_a_payload_object_that_has_not_arrived() {
    for backend in backends() {
        let (_gated, mut writer) = newest_payload_log(&backend).await;
        let (mut reader, _) =
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect("copy reader");
        let payloads = |records: Vec<object_store_occ::headlog::RecordWithCommit>| {
            records
                .into_iter()
                .map(|entry| (entry.commit, entry.record.payload))
                .collect::<Vec<_>>()
        };

        let first = Bytes::from(vec![1; 100]);
        let first_receipt = append(&mut writer, first.clone()).await;
        assert_eq!(
            object_bytes(&backend, &spilled_object(&backend, 1, &first_receipt)).await,
            None,
            "the newest payload rides in the head and has no object yet"
        );
        let Poll::Records(records) = reader.poll().await.expect("the head's payload") else {
            panic!("expected the first record");
        };
        assert_eq!(payloads(records), vec![(1, first.clone())]);

        let second = Bytes::from(vec![2; 100]);
        let second_receipt = append(&mut writer, second.clone()).await;
        let third = Bytes::from(vec![3; 100]);
        append(&mut writer, third.clone()).await;
        let second_object = spilled_object(&backend, 2, &second_receipt);
        let second_bytes = object_bytes(&backend, &second_object)
            .await
            .expect("the second payload's object is written before a head drops the payload");
        backend
            .store
            .delete(&second_object)
            .await
            .expect("the second payload's object has not arrived");

        assert!(matches!(
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await,
            Err(object_store_occ::headlog::Error::NotArrived {
                source: object_store::Error::NotFound { .. },
            })
        ));
        assert_eq!(
            reader.poll().await.expect("a payload object is pending"),
            Poll::NotArrived
        );
        assert_eq!(reader.state().head.commit, 1);

        backend
            .store
            .put(&second_object, second_bytes.into())
            .await
            .expect("the second payload's object arrives");
        let Poll::Records(records) = reader.poll().await.expect("the arrived payload") else {
            panic!("expected the second and third records");
        };
        assert_eq!(
            payloads(records),
            vec![(2, second.clone()), (3, third.clone())]
        );
        let (_, opened) =
            Reader::open_with_late_arrival(Arc::clone(&backend.store), backend.prefix.clone())
                .await
                .expect("complete open");
        assert_eq!(
            payloads(opened.records),
            vec![(1, first), (2, second), (3, third)]
        );
    }
}

/// A head that holds its newest record's payload, above a packed floor: a
/// cold reader takes the root from the floor's pack and the payload from the
/// head, and a writer that takes the log over stages its next checkpoint on
/// that floor.
#[tokio::test]
async fn headlog_newest_payload_rides_above_a_packed_floor() {
    for backend in backends() {
        let (mut writer, mut payloads, _, floor) = spilling_log_with(&backend, 4096).await;
        assert_eq!(floor, 8, "batches of four end at 4 and 8");
        let spilled = Bytes::from(vec![14_u8; 80]);
        append(&mut writer, spilled.clone()).await;
        payloads.push(spilled.clone());
        assert_eq!(writer.state().head.newest_payload, Some(spilled.clone()));
        assert_eq!(writer.state().head.features, vec!["newest-payload"]);

        let (_, opened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("cold open");
        assert_eq!(opened.floor, 8);
        assert_eq!(opened.checkpoint_root, Some(Bytes::from_static(b"root")));
        assert_eq!(opened.state.head.newest_payload, Some(spilled.clone()));
        assert_eq!(
            opened
                .records
                .iter()
                .map(|entry| (entry.commit, entry.record.payload.clone()))
                .collect::<Vec<_>>(),
            (9..=14_u64)
                .zip(payloads[8..].iter().cloned())
                .collect::<Vec<_>>(),
            "records above the floor, the newest from the head"
        );

        let mut next = Writer::take_over(
            Arc::clone(&backend.store),
            backend.prefix.clone(),
            spilling_config_with(4096),
            2,
        )
        .await
        .expect("take over");
        drop(writer);
        for commit in 15..=17_u8 {
            append(&mut next, Bytes::from(vec![commit; 10])).await;
        }
        next.wait_for_sealing().await;
        let at = *next
            .state()
            .head
            .batches
            .last()
            .expect("batch above the floor");
        next.publish_checkpoint(at, Bytes::from_static(b"second root"))
            .await
            .expect("checkpoint on the packed floor");
        append(&mut next, Bytes::from(vec![18_u8; 80])).await;
        assert_eq!(next.state().head.floor, at);
        let (_, reopened) = Reader::open(Arc::clone(&backend.store), backend.prefix.clone())
            .await
            .expect("cold open on the new floor");
        assert_eq!(reopened.floor, at);
        assert_eq!(
            reopened.checkpoint_root,
            Some(Bytes::from_static(b"second root"))
        );
        assert_eq!(
            reopened.state.head.newest_payload,
            Some(Bytes::from(vec![18_u8; 80]))
        );
    }
}
