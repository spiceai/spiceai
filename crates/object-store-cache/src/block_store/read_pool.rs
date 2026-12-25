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

//! The slab store's reader threads: a fixed set of threads that run its disk
//! reads, fed by one bounded queue.
//!
//! Tokio's blocking pool keeps its queue and its idle threads under one mutex
//! that every `spawn_blocking` in the process takes, and the warm tier spawns
//! one task per independent read. Handing a read to a thread here is one
//! queue push, which takes no lock while the threads are busy, and one wake
//! of an idle thread otherwise.
//!
//! - **Bounded threads.** The thread count bounds the reads in flight, so a
//!   stalled disk holds at most that many threads, as a semaphore of read
//!   slots would.
//! - **Bounded queue.** A submission that finds the queue full waits, without
//!   blocking its runtime thread, until a thread takes a job. Its caller's
//!   deadline bounds that wait like any other. Room a thread frees is not
//!   reserved for the longest waiter, so a new submission can take it first;
//!   the queue fills only when the disk falls behind, and then lookups past
//!   their deadline read from the object store anyway.
//! - **Cancellation.** A job learns whether its caller still waits for it.
//!   A job whose caller is gone is skipped before it reads, so reads a
//!   stalled disk left queued do not run once it recovers.
//! - **Panics.** A job that panics drops its reply, so its caller gets
//!   [`Stopped`], and its thread goes on with the next job.
//! - **Lifetime.** A waiting caller borrows the pool, so the pool outlives
//!   every caller still waiting; jobs still queued when it drops belong to
//!   callers that gave up. Dropping the pool drops those jobs, which frees
//!   their plans, and closes the queue. An idle thread ends at once; a thread inside a read ends when the read
//!   returns, so a stalled disk keeps at most the thread count alive past
//!   the pool, each holding only its own job.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

use crossbeam_channel::{Receiver, Sender, TrySendError};
use tokio::sync::{Notify, oneshot};

type Job = Box<dyn FnOnce() + Send + 'static>;

/// The job ended without an answer: it panicked, or the pool's threads are
/// gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stopped;

#[derive(Debug)]
pub(crate) struct ReadPool {
    jobs: Sender<Job>,
    #[cfg(any(test, feature = "test-util"))]
    threads: usize,
    /// The queue's far end, kept to drop the queued jobs with the pool.
    queued: Receiver<Job>,
    space: Arc<Space>,
    /// Holds the next submissions at points in `push`, so a test can run a
    /// thread's handoff at an exact place in them.
    #[cfg(test)]
    pauses: parking_lot::Mutex<Vec<Pause>>,
}

/// Where `push` stops for a test's `Pause`.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PauseAt {
    /// The first try found the queue full; not yet counted as waiting.
    Full,
    /// Counted as waiting, and the retry found the queue full too.
    Registered,
}

#[cfg(test)]
#[derive(Debug)]
struct Pause {
    at: PauseAt,
    reached: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

/// Wakes submissions waiting for room in the queue.
#[derive(Debug, Default)]
struct Space {
    /// Submissions waiting for room, so a thread that takes a job notifies
    /// only when one does.
    waiting: AtomicUsize,
    notify: Notify,
}

impl ReadPool {
    /// Starts `threads` threads named `name`, behind a queue of `queue` jobs.
    ///
    /// # Errors
    ///
    /// The OS refused to start a thread. Threads already started end when the
    /// queue closes, as the error drops it.
    pub(crate) fn new(threads: usize, queue: usize, name: &str) -> std::io::Result<Self> {
        let (jobs, rx) = crossbeam_channel::bounded::<Job>(queue.max(1));
        let space = Arc::new(Space::default());
        let threads = threads.max(1);
        for _ in 0..threads {
            let rx = rx.clone();
            let space = Arc::clone(&space);
            std::thread::Builder::new()
                .name(name.to_string())
                .spawn(move || work(&rx, &space))?;
        }
        Ok(Self {
            jobs,
            #[cfg(any(test, feature = "test-util"))]
            threads,
            queued: rx,
            space,
            #[cfg(test)]
            pauses: parking_lot::Mutex::new(Vec::new()),
        })
    }

    /// The threads that run jobs.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn threads(&self) -> usize {
        self.threads
    }

    /// Jobs waiting for a thread.
    #[cfg(test)]
    fn queued(&self) -> usize {
        self.queued.len()
    }

    /// Runs `f` on a reader thread and returns what it returned. `f` is given
    /// a check that is true once this call's future was dropped, so it can
    /// skip work no one waits for. Dropping the future before the job starts
    /// skips it.
    pub(crate) async fn run<T, F>(&self, f: F) -> Result<T, Stopped>
    where
        T: Send + 'static,
        F: FnOnce(&dyn Fn() -> bool) -> T + Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        let job: Job = Box::new(move || {
            if reply.is_closed() {
                return;
            }
            let out = f(&|| reply.is_closed());
            // The caller may have stopped waiting meanwhile.
            let _ = reply.send(out);
        });
        self.push(job).await?;
        answer.await.map_err(|_| Stopped)
    }

    async fn push(&self, mut job: Job) -> Result<(), Stopped> {
        loop {
            match self.jobs.try_send(job) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Disconnected(_)) => return Err(Stopped),
                Err(TrySendError::Full(back)) => job = back,
            }
            #[cfg(test)]
            self.pause_at(PauseAt::Full).await;
            // Register for a wake before counting this submission as waiting,
            // and retry after: a thread that took a job before it saw the
            // count left room this retry finds, and one that took a job after
            // it notifies this registration.
            let notified = self.space.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let _waiting = Waiting::new(&self.space.waiting);
            fence(Ordering::SeqCst);
            match self.jobs.try_send(job) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Disconnected(_)) => return Err(Stopped),
                Err(TrySendError::Full(back)) => job = back,
            }
            #[cfg(test)]
            self.pause_at(PauseAt::Registered).await;
            notified.await;
        }
    }
}

#[cfg(test)]
impl ReadPool {
    /// Stops the next submission that reaches `at` and is not stopped
    /// already, until the returned sender fires; the returned receiver fires
    /// when it gets there. Each call stops one more submission.
    fn pause_next(&self, at: PauseAt) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, reached_rx) = oneshot::channel();
        let (resume_tx, resume) = oneshot::channel();
        self.pauses.lock().push(Pause {
            at,
            reached,
            resume,
        });
        (reached_rx, resume_tx)
    }

    async fn pause_at(&self, at: PauseAt) {
        let pause = {
            let mut pauses = self.pauses.lock();
            let Some(i) = pauses.iter().position(|p| p.at == at) else {
                return;
            };
            pauses.remove(i)
        };
        let _ = pause.reached.send(());
        let _ = pause.resume.await;
    }
}

impl Drop for ReadPool {
    fn drop(&mut self) {
        // No submission can race this: each borrows the pool.
        while self.queued.try_recv().is_ok() {}
    }
}

/// Counts one waiting submission while it lives, dropped submissions too.
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn work(jobs: &Receiver<Job>, space: &Space) {
    while let Ok(job) = jobs.recv() {
        // Pairs with the fence in `push`: either this load sees the waiting
        // submission, or its retry sees the room this job left.
        fence(Ordering::SeqCst);
        if space.waiting.load(Ordering::SeqCst) > 0 {
            space.notify.notify_one();
        }
        // A panic drops the job's reply, which its caller sees as `Stopped`;
        // the thread goes on.
        let _ = std::panic::catch_unwind(AssertUnwindSafe(job));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    /// Every job runs once and answers its own caller, through a queue much
    /// smaller than the submissions, so submissions wait for room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_job_answers_its_caller_through_a_full_queue() {
        let pool = Arc::new(ReadPool::new(3, 2, "test-read").expect("pool"));
        let ran = Arc::new(AtomicUsize::new(0));
        let calls: Vec<_> = (0..500_u64)
            .map(|i| {
                let pool = Arc::clone(&pool);
                let ran = Arc::clone(&ran);
                tokio::spawn(async move {
                    pool.run(move |_| {
                        ran.fetch_add(1, Ordering::SeqCst);
                        i * 3
                    })
                    .await
                })
            })
            .collect();
        for (i, call) in calls.into_iter().enumerate() {
            let got = tokio::time::timeout(Duration::from_secs(30), call)
                .await
                .expect("every call answers")
                .expect("task")
                .expect("answer");
            assert_eq!(got, i as u64 * 3);
        }
        assert_eq!(ran.load(Ordering::SeqCst), 500);
    }

    /// Waits, bounded, until `ready` holds.
    async fn until(what: &str, ready: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(tokio::time::Instant::now() < deadline, "never: {what}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Submissions that find the queue full wait for room, and each one runs
    /// once its turn comes: none is lost and none is woken for nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn submissions_wait_for_room_and_all_run() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let first = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move {
                pool.run(move |_| {
                    let _ = started_tx.send(());
                    let _ = hold_rx.recv();
                    0_u64
                })
                .await
            })
        };
        started_rx.await.expect("first job started");
        // One fills the queue; the rest wait for room.
        let rest: Vec<_> = (1..=4_u64)
            .map(|i| {
                let pool = Arc::clone(&pool);
                tokio::spawn(async move { pool.run(move |_| i).await })
            })
            .collect();
        until("the queue fills and three submissions wait", || {
            pool.queued() == 1 && pool.space.waiting.load(Ordering::SeqCst) == 3
        })
        .await;
        hold_tx.send(()).expect("release the thread");
        let mut got = vec![
            tokio::time::timeout(Duration::from_secs(10), first)
                .await
                .expect("first answers")
                .expect("task")
                .expect("answer"),
        ];
        for call in rest {
            got.push(
                tokio::time::timeout(Duration::from_secs(10), call)
                    .await
                    .expect("a waiting submission answers")
                    .expect("task")
                    .expect("answer"),
            );
        }
        assert_eq!(got, vec![0, 1, 2, 3, 4]);
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
    }

    /// Awaits `fut`, failing the test after 10 s.
    async fn within<T>(what: &str, fut: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .unwrap_or_else(|_| panic!("never: {what}"))
    }

    /// Submits a job that fires the returned receiver when it starts. With
    /// `hold`, it then keeps its thread until the returned sender fires.
    fn submit_job(
        pool: &Arc<ReadPool>,
        hold: bool,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let pool = Arc::clone(pool);
        tokio::spawn(async move {
            pool.run(move |_| {
                let _ = started_tx.send(());
                if hold {
                    let _ = hold_rx.recv();
                }
            })
            .await
        });
        (started_rx, hold_tx)
    }

    /// Submits a job that answers `n` once it gets a thread.
    fn submit_answer(
        pool: &Arc<ReadPool>,
        n: u64,
    ) -> tokio::task::JoinHandle<Result<u64, Stopped>> {
        let pool = Arc::clone(pool);
        tokio::spawn(async move { pool.run(move |_| n).await })
    }

    /// Holds the pool's only thread with one job and queues `queued` quick
    /// jobs behind it. Returns the thread's release and each queued job's
    /// start.
    async fn hold_thread_and_queue(
        pool: &Arc<ReadPool>,
        queued: usize,
    ) -> (std::sync::mpsc::Sender<()>, Vec<oneshot::Receiver<()>>) {
        let (started, hold) = submit_job(pool, true);
        within("the holding job starts", started)
            .await
            .expect("the holding job started");
        let ran = (0..queued).map(|_| submit_job(pool, false).0).collect();
        until("the queued jobs fill the queue", || pool.queued() == queued).await;
        (hold, ran)
    }

    async fn answer(what: &str, call: tokio::task::JoinHandle<Result<u64, Stopped>>) -> u64 {
        within(what, call).await.expect("task").expect("answer")
    }

    /// A thread frees room after a submission found the queue full but
    /// before it counted itself as waiting, so the thread sees no waiter and
    /// wakes no one. The submission's retry after counting finds the room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn room_freed_before_a_submission_waits_is_found_by_its_retry() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (hold, queued_ran) = hold_thread_and_queue(&pool, 1).await;
        let (reached, resume) = pool.pause_next(PauseAt::Full);
        let late = submit_answer(&pool, 3);
        within("the submission finds the queue full", reached)
            .await
            .expect("reached");
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
        // The thread finishes, takes the queued job with no one waiting, runs
        // it, and goes idle: the queue has room and no wake is coming.
        hold.send(()).expect("release the thread");
        for ran in queued_ran {
            within("the queued job runs", ran).await.expect("ran");
        }
        until("the queue empties", || pool.queued() == 0).await;
        resume.send(()).expect("resume the submission");
        assert_eq!(answer("the retry finds the room", late).await, 3);
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
    }

    /// A submission counts itself as waiting and its retry still finds the
    /// queue full. The thread that takes the next job sees the count and
    /// wakes it, even though the submission has not started waiting yet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_thread_that_takes_a_job_wakes_a_counted_submission() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (hold, queued_ran) = hold_thread_and_queue(&pool, 1).await;
        let (reached, resume) = pool.pause_next(PauseAt::Registered);
        let late = submit_answer(&pool, 4);
        within("the submission counts itself and retries", reached)
            .await
            .expect("reached");
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 1);
        assert_eq!(pool.queued(), 1, "the retry found the queue full");
        // The thread takes the queued job while the submission is counted.
        hold.send(()).expect("release the thread");
        for ran in queued_ran {
            within("the queued job runs", ran).await.expect("ran");
        }
        until("the queue empties", || pool.queued() == 0).await;
        resume.send(()).expect("resume the submission");
        assert_eq!(
            answer("the thread's wake reaches the submission", late).await,
            4
        );
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
    }

    /// Two counted submissions each get their own wake from two jobs taken
    /// before either starts waiting; neither wake is lost to the other. The
    /// thread stays in the second job, so it takes no job of theirs that
    /// could wake a submission whose own wake was lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_counted_submissions_each_get_a_wake() {
        let pool = Arc::new(ReadPool::new(1, 2, "test-read").expect("pool"));
        let (started, hold_first) = submit_job(&pool, true);
        within("the first job starts", started)
            .await
            .expect("started");
        let (quick_ran, _) = submit_job(&pool, false);
        until("the quick job is queued", || pool.queued() == 1).await;
        let (last_started, hold_last) = submit_job(&pool, true);
        until("the queue fills", || pool.queued() == 2).await;
        let pauses = [
            pool.pause_next(PauseAt::Registered),
            pool.pause_next(PauseAt::Registered),
        ];
        let late = [submit_answer(&pool, 7), submit_answer(&pool, 8)];
        let mut resumes = Vec::new();
        for (reached, resume) in pauses {
            within("a submission counts itself and retries", reached)
                .await
                .expect("reached");
            resumes.push(resume);
        }
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 2);
        // The thread takes both queued jobs, each with two submissions
        // counted, and stays in the second one with the queue empty.
        hold_first.send(()).expect("release the first job");
        within("the quick job runs", quick_ran).await.expect("ran");
        within("the last job starts", last_started)
            .await
            .expect("started");
        until("the queue empties", || pool.queued() == 0).await;
        for resume in resumes {
            resume.send(()).expect("resume a submission");
        }
        // Each submission's own wake lets it queue its job while the thread
        // is still held.
        until("both woken submissions queue their jobs", || {
            pool.queued() == 2
        })
        .await;
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
        hold_last.send(()).expect("release the last job");
        let [a, b] = late;
        assert_eq!(answer("the first submission answers", a).await, 7);
        assert_eq!(answer("the second submission answers", b).await, 8);
    }

    /// A woken submission can lose the room to a newer one. It counts itself
    /// again and the next job a thread takes wakes it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_woken_submission_that_loses_the_room_is_woken_again() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (started, hold_first) = submit_job(&pool, true);
        within("the first job starts", started)
            .await
            .expect("started");
        let (second_started, hold_second) = submit_job(&pool, true);
        until("the second job fills the queue", || pool.queued() == 1).await;
        let (reached, resume) = pool.pause_next(PauseAt::Registered);
        let woken = submit_answer(&pool, 5);
        within("the submission counts itself and retries", reached)
            .await
            .expect("reached");
        // The thread takes the second job, which wakes the submission, and
        // stays in it.
        hold_first.send(()).expect("release the first job");
        within("the second job starts", second_started)
            .await
            .expect("started");
        until("the queue empties", || pool.queued() == 0).await;
        // A newer submission takes the room before the woken one retries.
        let newer = submit_answer(&pool, 6);
        until("the newer submission fills the queue", || {
            pool.queued() == 1
        })
        .await;
        let (reached_again, resume_again) = pool.pause_next(PauseAt::Registered);
        resume.send(()).expect("resume the woken submission");
        within(
            "the woken submission counts itself again and its retry finds the queue full",
            reached_again,
        )
        .await
        .expect("reached again");
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 1);
        assert_eq!(pool.queued(), 1, "the newer submission holds the room");
        // The thread takes the newer job, which wakes the submission again.
        hold_second.send(()).expect("release the second job");
        assert_eq!(answer("the newer submission answers", newer).await, 6);
        until("the queue empties", || pool.queued() == 0).await;
        resume_again.send(()).expect("resume the submission again");
        assert_eq!(
            answer("the woken submission is woken again", woken).await,
            5
        );
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
    }

    /// Dropping the pool drops the jobs still queued, so their callers stop
    /// waiting even while a thread is stuck in a read.
    #[tokio::test]
    async fn dropping_the_pool_drops_its_queued_jobs() {
        let pool = ReadPool::new(1, 4, "test-read").expect("pool");
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        pool.push(Box::new(move || {
            let _ = started_tx.send(());
            let _ = hold_rx.recv();
        }))
        .await
        .expect("queue the stuck job");
        started_rx.await.expect("the stuck job started");
        let (queued_tx, queued_rx) = oneshot::channel::<()>();
        pool.push(Box::new(move || {
            let _ = queued_tx.send(());
        }))
        .await
        .expect("queue a job behind it");
        assert_eq!(pool.queued(), 1);
        drop(pool);
        let answer = tokio::time::timeout(Duration::from_secs(10), queued_rx)
            .await
            .expect("dropping the pool released the queued job");
        assert!(answer.is_err(), "the queued job was dropped, not run");
        hold_tx.send(()).expect("release the thread");
    }

    /// A job that panics answers `Stopped`, and its thread runs the next job.
    #[tokio::test]
    async fn a_panicking_job_stops_alone() {
        let pool = ReadPool::new(1, 4, "test-read").expect("pool");
        let got: Result<(), Stopped> = pool.run(|_| panic!("the read panics")).await;
        assert_eq!(got, Err(Stopped));
        assert_eq!(pool.run(|_| 7).await, Ok(7));
    }

    /// A job whose caller dropped its call before the job started does not
    /// run, and one whose caller drops it mid-job sees the check turn true.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_call_skips_its_job() {
        let pool = Arc::new(ReadPool::new(1, 4, "test-read").expect("pool"));
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let saw_cancel = Arc::new(AtomicBool::new(false));
        // The only thread runs this job until released.
        let first = {
            let pool = Arc::clone(&pool);
            let saw_cancel = Arc::clone(&saw_cancel);
            tokio::spawn(async move {
                pool.run(move |cancelled| {
                    let _ = started_tx.send(());
                    let _ = hold_rx.recv();
                    saw_cancel.store(cancelled(), Ordering::SeqCst);
                })
                .await
            })
        };
        started_rx.await.expect("first job started");
        let skipped_ran = Arc::new(AtomicBool::new(false));
        let queued = {
            let pool = Arc::clone(&pool);
            let skipped_ran = Arc::clone(&skipped_ran);
            tokio::spawn(async move {
                pool.run(move |_| skipped_ran.store(true, Ordering::SeqCst))
                    .await
            })
        };
        // Wait for the second submission to reach the queue, then drop both
        // calls.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while pool.queued() == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the job was never queued"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        queued.abort();
        first.abort();
        let _ = queued.await;
        let _ = first.await;
        hold_tx.send(()).expect("release the thread");
        // A later job runs after both, so both have been taken by then.
        assert_eq!(pool.run(|_| 1).await, Ok(1));
        assert!(
            saw_cancel.load(Ordering::SeqCst),
            "the running job saw its caller go"
        );
        assert!(
            !skipped_ran.load(Ordering::SeqCst),
            "the queued job was skipped"
        );
    }
}
