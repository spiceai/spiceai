// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic request delivery and response faults for protocol experiments.
//!
//! A rule matches one [`Op`] and a path predicate. The path is the object a
//! request writes or reads: the destination of a copy or rename, the upload's
//! path for every multipart step, each path of a delete stream, and the prefix
//! (empty when none) of a listing. What each [`Fault`] does per operation:
//!
//! | Operation | `Fail` | `DropResponse` | `Hold` |
//! |---|---|---|---|
//! | `Create`/`Cas`/`Put` | error, not applied | applied, error | captured until `deliver`/`respond` |
//! | `MultipartComplete` | error, object absent, upload still open | applied (object present), error | captured until `deliver`/`respond` |
//! | `MultipartBegin`/`Part`/`Abort` | error, not applied | applied, error | as `Fail` |
//! | `Delete` (per path) | error for that path, object kept | deleted, error for that path | captured until `deliver`/`respond`; later paths of the stream wait behind it |
//! | `Copy`/`Rename` | error, not applied | applied, error | as `Fail` |
//! | `Get`/`GetConditional`/`Head`/`List` | error, not sent | as `Fail` | as `Fail` |
//!
//! A read has no side effect, so a lost response is indistinguishable from a
//! failed request; listings report the error as their first item.
//!
//! `RetriedConflict` models a client that retried a write the store applied
//! but answered with a 5xx: the retry fails its condition. A `Create` or `Cas`
//! is applied and then answered as already existing or as a failed
//! precondition; a put the store refused keeps its own answer. Every other
//! operation treats it as `DropResponse`.
//!
//! `Stall` is `Hold`, and until the held put is delivered every other put of the
//! same bytes to the same path that no rule matches is held too: a writer that
//! resends a write the store has not answered gets no answer to its copies
//! either. Answering a held put whose caller stopped waiting fails the copies
//! still held, as the client's timeout would. For any other operation it is
//! `Hold`.
//!
//! Two more controls serve protocol replays: a read gate that holds plain GETs
//! of chosen paths, so a reader can read a head and fetch what it lists later,
//! and a store clock that runs ahead of or behind the process's, stamping each
//! object's `LastModified` when it is written, as a real store does.
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
    path::Path,
};
use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};

use super::Op;

type Predicate = Arc<dyn Fn(&Path) -> bool + Send + Sync>;
/// Matches a request by its path and, for a put, its bytes.
type RulePredicate = Arc<dyn Fn(&Path, Option<&PutPayload>) -> bool + Send + Sync>;
/// Async work executed immediately before a held request reaches storage.
pub type BeforeHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;
type SharedUpload = Arc<AsyncMutex<Box<dyn MultipartUpload>>>;

/// One-shot fault selected by operation and path predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Hold,
    /// [`Self::Hold`], for a put and its copies.
    Stall,
    DropResponse,
    Fail,
    /// Applied, then answered as the client's retry of it would be: a conflict.
    RetriedConflict,
}

struct Rule {
    op: Op,
    predicate: RulePredicate,
    fault: Fault,
    repeat: bool,
}

/// A captured request that `deliver` can apply, possibly more than once.
#[derive(Clone)]
enum Request {
    Put {
        payload: PutPayload,
        options: PutOptions,
    },
    Complete(SharedUpload),
    /// One path of a delete stream.
    Delete,
}

struct Held {
    path: Path,
    /// Whether the copies of this put are held until it is delivered.
    stalls_copies: bool,
    /// The stalled put this one was held as a copy of.
    copy_of: Option<u64>,
    request: Request,
    response: Option<oneshot::Sender<object_store::Result<PutResult>>>,
    first: Option<Result<PutResult, String>>,
    /// The kind of the first delivery's refusal, for [`FaultStore::answer`].
    first_refusal: Option<Refusal>,
    hook: Option<BeforeHook>,
}

/// A store's refusal of a conditional request, kept so it can be answered as one.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    AlreadyExists,
    Precondition,
    NotFound,
}

impl Refusal {
    fn of(err: &object_store::Error) -> Option<Self> {
        match err {
            object_store::Error::AlreadyExists { .. } => Some(Self::AlreadyExists),
            object_store::Error::Precondition { .. } => Some(Self::Precondition),
            object_store::Error::NotFound { .. } => Some(Self::NotFound),
            _ => None,
        }
    }

    fn error(self, path: &Path, message: String) -> object_store::Error {
        let path = path.to_string();
        let source = std::io::Error::other(message).into();
        match self {
            Self::AlreadyExists => object_store::Error::AlreadyExists { path, source },
            Self::Precondition => object_store::Error::Precondition { path, source },
            Self::NotFound => object_store::Error::NotFound { path, source },
        }
    }
}

/// A request actually applied to storage. Injected pre-I/O failures are excluded.
#[derive(Clone, Debug)]
pub struct Applied {
    pub path: Path,
    pub op: Op,
    pub mode: String,
    pub payload: Option<PutPayload>,
    pub result: Result<(), String>,
}

#[derive(Default)]
struct State {
    rules: Vec<Rule>,
    held: BTreeMap<u64, Held>,
    next: u64,
    log: Vec<Applied>,
    blocked: Vec<(Path, PutPayload, PutOptions)>,
    /// Plain GETs of matching paths wait here until the gate opens.
    read_gate: Option<Predicate>,
    /// Whether conditional GETs (`If-None-Match` polls) wait at the gate too.
    gate_polls: bool,
    /// GETs waiting at the gate now.
    gated: usize,
    /// How far the store's clock runs ahead of the inner store's, in
    /// milliseconds; negative when it runs behind. Each write takes the offset
    /// current when it lands.
    clock_offset_ms: i64,
    /// The clock offset each object was last written at, which every GET, HEAD
    /// and LIST adds to its `LastModified`, so an object's time stays fixed
    /// until it is written again, as in a real store.
    written_offset_ms: HashMap<Path, i64>,
}

/// Counts a GET as waiting at the gate until it passes or its caller drops it.
struct Gated<'a>(&'a Mutex<State>);

impl Drop for Gated<'_> {
    fn drop(&mut self) {
        self.0.lock().gated -= 1;
    }
}

impl State {
    /// Hold `request`, which is a copy of the stalled put `copy_of` if given.
    fn capture(
        &mut self,
        path: &Path,
        request: Request,
        stalls_copies: bool,
        copy_of: Option<u64>,
    ) -> oneshot::Receiver<object_store::Result<PutResult>> {
        let (sender, receiver) = oneshot::channel();
        let id = self.next;
        self.next += 1;
        self.held.insert(
            id,
            Held {
                path: path.clone(),
                stalls_copies,
                copy_of,
                request,
                response: Some(sender),
                first: None,
                first_refusal: None,
                hook: None,
            },
        );
        receiver
    }

    /// The stalled put, not delivered yet, that a put of `payload` to `path`
    /// is a copy of.
    fn stalled(&self, path: &Path, payload: &PutPayload) -> Option<u64> {
        let bytes = Bytes::from(payload.clone());
        self.held.iter().find_map(|(id, held)| {
            (held.stalls_copies
                && held.first.is_none()
                && held.path == *path
                && matches!(&held.request, Request::Put { payload: sent, .. }
                    if Bytes::from(sent.clone()) == bytes))
            .then_some(*id)
        })
    }

    /// Fail every held copy of the stalled put `id`.
    fn lose_copies(&mut self, id: u64) {
        for held in self.held.values_mut() {
            if held.copy_of == Some(id)
                && let Some(sender) = held.response.take()
            {
                let _ = sender.send(Err(injected("response lost")));
            }
        }
    }

    /// The clock offset `path` was last written at.
    fn offset_of(&self, path: &Path) -> chrono::TimeDelta {
        chrono::TimeDelta::milliseconds(self.written_offset_ms.get(path).copied().unwrap_or(0))
    }
}

/// State shared by the store and the multipart uploads it hands out.
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    applied: AsyncMutex<()>,
    captured: Notify,
    reads_opened: Notify,
}

impl Shared {
    fn fault(&self, op: Op, path: &Path) -> Option<Fault> {
        self.fault_for(op, path, None)
    }

    /// The fault of the first rule matching `op` on `path`, with `payload` for a put.
    fn fault_for(&self, op: Op, path: &Path, payload: Option<&PutPayload>) -> Option<Fault> {
        let mut state = self.state.lock();
        let index = state
            .rules
            .iter()
            .position(|r| r.op == op && (r.predicate)(path, payload))?;
        let fault = state.rules[index].fault;
        if !state.rules[index].repeat {
            state.rules.remove(index);
        }
        Some(fault)
    }

    fn record<T>(
        &self,
        path: &Path,
        op: Op,
        mode: &str,
        payload: Option<PutPayload>,
        answer: &object_store::Result<T>,
    ) {
        self.state.lock().log.push(Applied {
            path: path.clone(),
            op,
            mode: mode.into(),
            payload,
            result: answer.as_ref().map(|_| ()).map_err(ToString::to_string),
        });
    }

    /// Capture `request` and wait for `respond` or `drop_response`.
    async fn hold(
        &self,
        path: &Path,
        request: Request,
        stalls_copies: bool,
    ) -> object_store::Result<PutResult> {
        let response = self
            .state
            .lock()
            .capture(path, request, stalls_copies, None);
        self.response(response).await
    }

    /// Wait for the response to a request just captured.
    async fn response(
        &self,
        response: oneshot::Receiver<object_store::Result<PutResult>>,
    ) -> object_store::Result<PutResult> {
        self.captured.notify_waiters();
        response
            .await
            .map_err(|_| injected("response channel closed"))?
    }

    async fn complete(
        &self,
        path: &Path,
        upload: &SharedUpload,
    ) -> object_store::Result<PutResult> {
        let _guard = self.applied.lock().await;
        let answer = upload.lock().await.complete().await;
        self.record(
            path,
            Op::MultipartComplete,
            "multipart complete",
            None,
            &answer,
        );
        answer
    }
}

/// Faults remain independent of caller futures: dropping a caller does not cancel
/// a captured request, which may still land after a restart or takeover.
pub struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    shared: Arc<Shared>,
}

fn injected(reason: impl Into<String>) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultStore",
        source: std::io::Error::other(reason.into()).into(),
    }
}

/// The error a `Fail` (or a fault that acts as one) returns for `op`.
fn refused(op: Op) -> object_store::Error {
    injected(format!("{op:?} failed before I/O"))
}

fn lost() -> object_store::Error {
    injected("response lost after I/O")
}

/// Whether `fault` applies a request and then loses or replaces its answer.
fn drops_response(fault: Option<Fault>) -> bool {
    matches!(fault, Some(Fault::DropResponse | Fault::RetriedConflict))
}

/// What a client's retry of an applied conditional put `mode` to `path` reports:
/// its condition no longer holds, because the first try changed the object.
fn retried_conflict(path: &Path, mode: &PutMode) -> object_store::Error {
    let source = injected("applied, then the retry of a 5xx answer failed its condition").into();
    match mode {
        PutMode::Create => object_store::Error::AlreadyExists {
            path: path.to_string(),
            source,
        },
        PutMode::Update(_) => object_store::Error::Precondition {
            path: path.to_string(),
            source,
        },
        PutMode::Overwrite => lost(),
    }
}

/// Delete `path` from `inner` and log it.
async fn delete_one(
    inner: &Arc<dyn ObjectStore>,
    shared: &Shared,
    path: &Path,
) -> object_store::Result<Path> {
    let _guard = shared.applied.lock().await;
    let answer = inner
        .delete_stream(futures::stream::iter([Ok(path.clone())]).boxed())
        .next()
        .await
        .unwrap_or_else(|| Err(injected("delete returned no result")));
    shared.record(path, Op::Delete, "delete", None, &answer);
    answer
}

/// Whether `fault` stops a request that cannot be held before it reaches storage.
fn stops(fault: Option<Fault>) -> bool {
    matches!(fault, Some(Fault::Fail | Fault::Hold | Fault::Stall))
}

impl FaultStore {
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            shared: Arc::new(Shared::default()),
        }
    }

    /// Arm one matching request. Rules are consumed in insertion order.
    pub fn arm(
        &self,
        op: Op,
        predicate: impl Fn(&Path) -> bool + Send + Sync + 'static,
        fault: Fault,
    ) {
        self.shared.state.lock().rules.push(Rule {
            op,
            predicate: Arc::new(move |path, _| predicate(path)),
            fault,
            repeat: false,
        });
    }

    /// Arm one put (`Create`, `Cas` or `Put`) whose path and bytes match
    /// `predicate`, so a test can pick a write by what it writes. Rules are
    /// consumed in insertion order.
    pub fn arm_put(
        &self,
        op: Op,
        predicate: impl Fn(&Path, &PutPayload) -> bool + Send + Sync + 'static,
        fault: Fault,
    ) {
        self.shared.state.lock().rules.push(Rule {
            op,
            predicate: Arc::new(move |path, payload| {
                payload.is_some_and(|payload| predicate(path, payload))
            }),
            fault,
            repeat: false,
        });
    }

    /// Keep failing matching requests until rules are cleared.
    pub fn fail_while(&self, op: Op, predicate: impl Fn(&Path) -> bool + Send + Sync + 'static) {
        self.shared.state.lock().rules.push(Rule {
            op,
            predicate: Arc::new(move |path, _| predicate(path)),
            fault: Fault::Fail,
            repeat: true,
        });
    }

    pub fn clear_rules(&self) {
        self.shared.state.lock().rules.clear();
    }

    /// Exact single-request puts refused before I/O, for explicitly scheduled copy actions.
    #[must_use]
    pub fn blocked(&self) -> Vec<(Path, PutPayload, PutOptions)> {
        self.shared.state.lock().blocked.clone()
    }

    #[must_use]
    pub fn log(&self) -> Vec<Applied> {
        self.shared.state.lock().log.clone()
    }

    #[must_use]
    pub fn held_ids(&self) -> Vec<u64> {
        self.shared.state.lock().held.keys().copied().collect()
    }

    /// The bytes the held put `id` writes, or `None` for any other request.
    #[must_use]
    pub fn held_bytes(&self, id: u64) -> Option<Bytes> {
        match &self.shared.state.lock().held.get(&id)?.request {
            Request::Put { payload, .. } => Some(Bytes::from(payload.clone())),
            Request::Complete(_) | Request::Delete => None,
        }
    }

    /// Wait for a newly captured request without polling the executor.
    pub async fn wait_held(&self, after: Option<u64>) -> u64 {
        loop {
            let notified = self.shared.captured.notified();
            if let Some(id) = self
                .held_ids()
                .into_iter()
                .find(|id| after.is_none_or(|a| *id > a))
            {
                return id;
            }
            notified.await;
        }
    }

    /// Install a hook; it runs on each delivery, including duplicates.
    /// # Errors
    /// Unknown request id.
    pub fn before(&self, id: u64, hook: BeforeHook) -> object_store::Result<()> {
        self.shared
            .state
            .lock()
            .held
            .get_mut(&id)
            .ok_or_else(|| injected("unknown request"))?
            .hook = Some(hook);
        Ok(())
    }

    async fn put_inner(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let _guard = self.shared.applied.lock().await;
        let op = put_op(&options.mode);
        let mode = format!("{:?}", options.mode);
        let result = self.inner.put_opts(path, payload.clone(), options).await;
        if result.is_ok() {
            let mut state = self.shared.state.lock();
            let offset = state.clock_offset_ms;
            state.written_offset_ms.insert(path.clone(), offset);
        }
        self.shared.record(path, op, &mode, Some(payload), &result);
        result
    }

    /// Hold plain GETs of matching paths before I/O until [`Self::open_reads`],
    /// or until a replacement predicate releases them.
    pub fn gate_reads(&self, predicate: impl Fn(&Path) -> bool + Send + Sync + 'static) {
        self.shared.state.lock().read_gate = Some(Arc::new(predicate));
        self.shared.reads_opened.notify_waiters();
    }

    /// Hold conditional GETs (`If-None-Match` polls) of matching paths before
    /// I/O until [`Self::open_reads`], as [`Self::gate_reads`] holds plain ones,
    /// so a poll can be caught in flight.
    pub fn gate_polls(&self, predicate: impl Fn(&Path) -> bool + Send + Sync + 'static) {
        let mut state = self.shared.state.lock();
        state.read_gate = Some(Arc::new(predicate));
        state.gate_polls = true;
    }

    /// Release every GET held at the gate, and stop holding new ones.
    pub fn open_reads(&self) {
        {
            let mut state = self.shared.state.lock();
            state.read_gate = None;
            state.gate_polls = false;
        }
        self.shared.reads_opened.notify_waiters();
    }

    /// Wait until at least `count` GETs are held at the gate.
    pub async fn wait_gated(&self, count: usize) {
        loop {
            let notified = self.shared.captured.notified();
            if self.shared.state.lock().gated >= count {
                return;
            }
            notified.await;
        }
    }

    /// Run the store's clock ahead by `by`: an object written from now on
    /// carries a `LastModified` that much later than the inner store gives
    /// it. An object already written keeps its time until it is written again.
    pub fn advance_clock(&self, by: std::time::Duration) {
        let by = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        let mut state = self.shared.state.lock();
        state.clock_offset_ms = state.clock_offset_ms.saturating_add(by);
    }

    /// Run the store's clock behind by `by`: an object written from now on
    /// carries a `LastModified` that much earlier than the inner store gives
    /// it, as a store whose clock lags the process's does.
    pub fn set_clock_back(&self, by: std::time::Duration) {
        let by = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        let mut state = self.shared.state.lock();
        state.clock_offset_ms = state.clock_offset_ms.saturating_sub(by);
    }

    /// Wait at the read gate while it holds `path`.
    async fn wait_at_gate(&self, path: &Path) {
        let mut counted = None;
        loop {
            let notified = self.shared.reads_opened.notified();
            {
                let mut state = self.shared.state.lock();
                let held = state.read_gate.as_ref().is_some_and(|gate| gate(path));
                if !held {
                    return;
                }
                if counted.is_none() {
                    state.gated += 1;
                    counted = Some(Gated(&self.shared.state));
                }
            }
            self.shared.captured.notify_waiters();
            notified.await;
        }
    }

    /// Apply the exact original request, even if already delivered: the same
    /// bytes and condition for a put, another `complete` for a multipart
    /// completion (the inner store decides what a repeated completion does),
    /// the delete of its path for a delete.
    /// # Errors
    /// Unknown id or underlying storage failure.
    pub async fn deliver(&self, id: u64) -> object_store::Result<PutResult> {
        let (path, request, hook) = {
            let state = self.shared.state.lock();
            let h = state
                .held
                .get(&id)
                .ok_or_else(|| injected("unknown request"))?;
            (h.path.clone(), h.request.clone(), h.hook.clone())
        };
        if let Some(hook) = hook {
            hook().await;
        }
        let result = match request {
            Request::Put { payload, options } => self.put_inner(&path, payload, options).await,
            Request::Complete(upload) => self.shared.complete(&path, &upload).await,
            Request::Delete => {
                delete_one(&self.inner, &self.shared, &path)
                    .await
                    .map(|_| PutResult {
                        e_tag: None,
                        version: None,
                        extensions: object_store::Extensions::default(),
                    })
            }
        };
        if let Some(held) = self.shared.state.lock().held.get_mut(&id)
            && held.first.is_none()
        {
            held.first = Some(result.as_ref().cloned().map_err(ToString::to_string));
            held.first_refusal = result.as_ref().err().and_then(Refusal::of);
        }
        result
    }

    /// Release the first delivery's answer as the store gave it: a refused condition
    /// (already exists, failed precondition, not found) reaches the caller as that refusal
    /// rather than as the generic error [`Self::respond`] returns.
    /// # Errors
    /// Unknown id, undelivered request, or already released response.
    pub fn answer(&self, id: u64) -> object_store::Result<()> {
        let mut state = self.shared.state.lock();
        let held = state
            .held
            .get_mut(&id)
            .ok_or_else(|| injected("unknown request"))?;
        let result = held
            .first
            .clone()
            .ok_or_else(|| injected("not delivered"))?;
        let refusal = held.first_refusal;
        let path = held.path.clone();
        let sender = held
            .response
            .take()
            .ok_or_else(|| injected("response already released"))?;
        let answer = result.map_err(|message| match refusal {
            Some(refusal) => refusal.error(&path, message),
            None => injected(message),
        });
        if sender.send(answer).is_err() {
            state.lose_copies(id);
        }
        Ok(())
    }

    /// Release the first delivery's response; duplicates never replace it.
    /// # Errors
    /// Unknown id, undelivered request, or already released response.
    pub fn respond(&self, id: u64) -> object_store::Result<()> {
        let mut state = self.shared.state.lock();
        let held = state
            .held
            .get_mut(&id)
            .ok_or_else(|| injected("unknown request"))?;
        let result = held
            .first
            .clone()
            .ok_or_else(|| injected("not delivered"))?;
        let sender = held
            .response
            .take()
            .ok_or_else(|| injected("response already released"))?;
        if sender.send(result.map_err(injected)).is_err() {
            state.lose_copies(id);
        }
        Ok(())
    }

    /// Return an ambiguous transport error, including when the write landed.
    /// # Errors
    /// Unknown id or already released response.
    pub fn drop_response(&self, id: u64) -> object_store::Result<()> {
        let mut state = self.shared.state.lock();
        let sender = state
            .held
            .get_mut(&id)
            .and_then(|h| h.response.take())
            .ok_or_else(|| injected("no pending response"))?;
        if sender.send(Err(injected("response lost"))).is_err() {
            state.lose_copies(id);
        }
        Ok(())
    }

    /// A listing that is refused, or forwarded and logged as one request.
    fn listing(
        &self,
        prefix: Option<&Path>,
        mode: String,
        list: impl FnOnce(&dyn ObjectStore) -> BoxStream<'static, object_store::Result<ObjectMeta>>
        + Send
        + 'static,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let shared = Arc::clone(&self.shared);
        let prefix = prefix.cloned().unwrap_or_default();
        futures::stream::once(async move {
            if shared.fault(Op::List, &prefix).is_some() {
                return futures::stream::iter([Err(refused(Op::List))]).boxed();
            }
            let _guard = shared.applied.lock().await;
            let answer = list(inner.as_ref()).try_collect::<Vec<_>>().await;
            shared.record(&prefix, Op::List, &mode, None, &answer);
            match answer {
                Ok(mut objects) => {
                    {
                        let state = shared.state.lock();
                        for meta in &mut objects {
                            meta.last_modified += state.offset_of(&meta.location);
                        }
                    }
                    futures::stream::iter(objects.into_iter().map(Ok)).boxed()
                }
                Err(error) => futures::stream::iter([Err(error)]).boxed(),
            }
        })
        .flatten()
        .boxed()
    }
}

fn put_op(mode: &PutMode) -> Op {
    match mode {
        PutMode::Create => Op::Create,
        PutMode::Update(_) => Op::Cas,
        PutMode::Overwrite => Op::Put,
    }
}
impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let fault = self
            .shared
            .fault_for(put_op(&options.mode), path, Some(&payload));
        if fault.is_none() {
            // Found and held under one lock, so answering the stalled put in
            // between cannot miss this copy.
            let copy = {
                let mut state = self.shared.state.lock();
                state.stalled(path, &payload).map(|stalled| {
                    let request = Request::Put {
                        payload: payload.clone(),
                        options: options.clone(),
                    };
                    state.capture(path, request, false, Some(stalled))
                })
            };
            if let Some(response) = copy {
                return self.shared.response(response).await;
            }
        }
        match fault {
            Some(Fault::Fail) => {
                self.shared
                    .state
                    .lock()
                    .blocked
                    .push((path.clone(), payload, options));
                Err(injected("put failed before I/O"))
            }
            Some(fault @ (Fault::Hold | Fault::Stall)) => {
                self.shared
                    .hold(
                        path,
                        Request::Put { payload, options },
                        fault == Fault::Stall,
                    )
                    .await
            }
            fault => {
                let mode = options.mode.clone();
                let result = self.put_inner(path, payload, options).await;
                match fault {
                    Some(Fault::DropResponse) => Err(lost()),
                    Some(Fault::RetriedConflict) if result.is_ok() => {
                        Err(retried_conflict(path, &mode))
                    }
                    _ => result,
                }
            }
        }
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let op = if options.head {
            Op::Head
        } else if options.if_none_match.is_some() {
            Op::GetConditional
        } else {
            Op::Get
        };
        let gated =
            op == Op::Get || (op == Op::GetConditional && self.shared.state.lock().gate_polls);
        if gated {
            self.wait_at_gate(path).await;
        }
        if self.shared.fault(op, path).is_some() {
            return Err(injected("get failed before I/O"));
        }
        let _guard = self.shared.applied.lock().await;
        let mode = format!("{options:?}");
        let mut result = self.inner.get_opts(path, options).await;
        if let Ok(answer) = &mut result {
            answer.meta.last_modified += self.shared.state.lock().offset_of(path);
        }
        self.shared.record(path, op, &mode, None, &result);
        result
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let fault = self.shared.fault(Op::MultipartBegin, path);
        if stops(fault) {
            return Err(refused(Op::MultipartBegin));
        }
        let answer = {
            let _guard = self.shared.applied.lock().await;
            let answer = self.inner.put_multipart_opts(path, options).await;
            self.shared
                .record(path, Op::MultipartBegin, "multipart begin", None, &answer);
            answer
        };
        let upload = answer?;
        if drops_response(fault) {
            // The caller never learns of the upload, so it is left open, as an
            // orphaned upload is on a real store.
            return Err(lost());
        }
        Ok(Box::new(FaultUpload {
            inner: Arc::new(AsyncMutex::new(upload)),
            path: path.clone(),
            shared: Arc::clone(&self.shared),
        }))
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let inner = Arc::clone(&self.inner);
        let shared = Arc::clone(&self.shared);
        paths
            .then(move |path| {
                let inner = Arc::clone(&inner);
                let shared = Arc::clone(&shared);
                async move {
                    let path = path?;
                    let fault = shared.fault(Op::Delete, &path);
                    if matches!(fault, Some(Fault::Hold | Fault::Stall)) {
                        // In flight until delivered, and answered only when
                        // its response is released.
                        return shared
                            .hold(&path, Request::Delete, false)
                            .await
                            .map(|_| path);
                    }
                    if stops(fault) {
                        return Err(refused(Op::Delete));
                    }
                    let answer = delete_one(&inner, &shared, &path).await;
                    if answer.is_ok() && drops_response(fault) {
                        return Err(lost());
                    }
                    answer
                }
            })
            .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let owned = prefix.cloned();
        self.listing(prefix, "list".into(), move |inner| {
            inner.list(owned.as_ref())
        })
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let owned = prefix.cloned();
        let after = offset.clone();
        self.listing(prefix, format!("list after {offset}"), move |inner| {
            inner.list_with_offset(owned.as_ref(), &after)
        })
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let at = prefix.cloned().unwrap_or_default();
        if self.shared.fault(Op::List, &at).is_some() {
            return Err(refused(Op::List));
        }
        let _guard = self.shared.applied.lock().await;
        let mut answer = self.inner.list_with_delimiter(prefix).await;
        if let Ok(listed) = &mut answer {
            let state = self.shared.state.lock();
            for meta in &mut listed.objects {
                meta.last_modified += state.offset_of(&meta.location);
            }
        }
        self.shared
            .record(&at, Op::List, "delimiter", None, &answer);
        answer
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let fault = self.shared.fault(Op::Copy, to);
        if stops(fault) {
            return Err(refused(Op::Copy));
        }
        let _guard = self.shared.applied.lock().await;
        let mode = format!("copy from {from}: {options:?}");
        let answer = self.inner.copy_opts(from, to, options).await;
        self.shared.record(to, Op::Copy, &mode, None, &answer);
        if answer.is_ok() && drops_response(fault) {
            return Err(lost());
        }
        answer
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let fault = self.shared.fault(Op::Rename, to);
        if stops(fault) {
            return Err(refused(Op::Rename));
        }
        let _guard = self.shared.applied.lock().await;
        let mode = format!("rename from {from}: {options:?}");
        let answer = self.inner.rename_opts(from, to, options).await;
        self.shared.record(to, Op::Rename, &mode, None, &answer);
        if answer.is_ok() && drops_response(fault) {
            return Err(lost());
        }
        answer
    }
}

/// A multipart upload whose part, complete and abort requests are faultable.
/// A held completion keeps the upload, so a part or abort issued while it is
/// being delivered fails rather than racing it.
struct FaultUpload {
    inner: SharedUpload,
    path: Path,
    shared: Arc<Shared>,
}
impl fmt::Debug for FaultUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultUpload")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}
#[async_trait]
impl MultipartUpload for FaultUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let fault = self.shared.fault(Op::MultipartPart, &self.path);
        if stops(fault) {
            return Box::pin(futures::future::ready(Err(refused(Op::MultipartPart))));
        }
        let Ok(mut upload) = self.inner.try_lock() else {
            return Box::pin(futures::future::ready(Err(injected(
                "multipart upload busy with a held completion",
            ))));
        };
        let future = upload.put_part(data.clone());
        drop(upload);
        let shared = Arc::clone(&self.shared);
        let path = self.path.clone();
        Box::pin(async move {
            let _guard = shared.applied.lock().await;
            let answer = future.await;
            shared.record(
                &path,
                Op::MultipartPart,
                "multipart part",
                Some(data),
                &answer,
            );
            if answer.is_ok() && drops_response(fault) {
                return Err(lost());
            }
            answer
        })
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        match self.shared.fault(Op::MultipartComplete, &self.path) {
            Some(Fault::Fail) => Err(refused(Op::MultipartComplete)),
            Some(Fault::Hold | Fault::Stall) => {
                self.shared
                    .hold(
                        &self.path,
                        Request::Complete(Arc::clone(&self.inner)),
                        false,
                    )
                    .await
            }
            fault => {
                let answer = self.shared.complete(&self.path, &self.inner).await;
                if answer.is_ok() && drops_response(fault) {
                    return Err(lost());
                }
                answer
            }
        }
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        let fault = self.shared.fault(Op::MultipartAbort, &self.path);
        if stops(fault) {
            return Err(refused(Op::MultipartAbort));
        }
        let _guard = self.shared.applied.lock().await;
        let answer = self.inner.lock().await.abort().await;
        self.shared.record(
            &self.path,
            Op::MultipartAbort,
            "multipart abort",
            None,
            &answer,
        );
        if answer.is_ok() && drops_response(fault) {
            return Err(lost());
        }
        answer
    }
}
