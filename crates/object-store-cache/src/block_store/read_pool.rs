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
    /// Holds the next submission at one point in `push`, so a test can run a
    /// thread's handoff at an exact place in it.
    #[cfg(test)]
    pause: parking_lot::Mutex<Option<Pause>>,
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
            pause: parking_lot::Mutex::new(None),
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
    /// Stops the next submission that reaches `at` until the returned sender
    /// fires; the returned receiver fires when it gets there.
    fn pause_next(&self, at: PauseAt) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, reached_rx) = oneshot::channel();
        let (resume_tx, resume) = oneshot::channel();
        *self.pause.lock() = Some(Pause {
            at,
            reached,
            resume,
        });
        (reached_rx, resume_tx)
    }

    async fn pause_at(&self, at: PauseAt) {
        let pause = {
            let mut slot = self.pause.lock();
            match slot.take() {
                Some(pause) if pause.at == at => pause,
                other => {
                    *slot = other;
                    return;
                }
            }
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

    /// Fills a one-thread, one-slot pool: a job that holds the thread until
    /// the returned sender fires, and a quick job queued behind it that
    /// reports when it ran.
    async fn hold_thread_and_fill_queue(
        pool: &Arc<ReadPool>,
    ) -> (std::sync::mpsc::Sender<()>, oneshot::Receiver<()>) {
        let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        {
            let pool = Arc::clone(pool);
            tokio::spawn(async move {
                pool.run(move |_| {
                    let _ = started_tx.send(());
                    let _ = hold_rx.recv();
                })
                .await
            });
        }
        started_rx.await.expect("the holding job started");
        let (ran_tx, ran_rx) = oneshot::channel::<()>();
        {
            let pool = Arc::clone(pool);
            tokio::spawn(async move {
                pool.run(move |_| {
                    let _ = ran_tx.send(());
                })
                .await
            });
        }
        until("the queued job fills the queue", || pool.queued() == 1).await;
        (hold_tx, ran_rx)
    }

    /// A thread frees room after a submission found the queue full but
    /// before it counted itself as waiting, so the thread sees no waiter and
    /// wakes no one. The submission's retry after counting finds the room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn room_freed_before_a_submission_waits_is_found_by_its_retry() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (hold, queued_ran) = hold_thread_and_fill_queue(&pool).await;
        let (reached, resume) = pool.pause_next(PauseAt::Full);
        let late = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.run(|_| 3_u64).await })
        };
        reached.await.expect("the submission found the queue full");
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
        // The thread finishes, takes the queued job with no one waiting, runs
        // it, and goes idle: the queue has room and no wake is coming.
        hold.send(()).expect("release the thread");
        queued_ran.await.expect("the queued job ran");
        until("the queue empties", || pool.queued() == 0).await;
        resume.send(()).expect("resume the submission");
        let got = tokio::time::timeout(Duration::from_secs(10), late)
            .await
            .expect("the retry found the room")
            .expect("task")
            .expect("answer");
        assert_eq!(got, 3);
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 0);
    }

    /// A submission counts itself as waiting and its retry still finds the
    /// queue full. The thread that takes the next job sees the count and
    /// wakes it, even though the submission has not started waiting yet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_thread_that_takes_a_job_wakes_a_counted_submission() {
        let pool = Arc::new(ReadPool::new(1, 1, "test-read").expect("pool"));
        let (hold, queued_ran) = hold_thread_and_fill_queue(&pool).await;
        let (reached, resume) = pool.pause_next(PauseAt::Registered);
        let late = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.run(|_| 4_u64).await })
        };
        reached
            .await
            .expect("the submission counted itself and retried");
        assert_eq!(pool.space.waiting.load(Ordering::SeqCst), 1);
        assert_eq!(pool.queued(), 1, "the retry found the queue full");
        // The thread takes the queued job while the submission is counted.
        hold.send(()).expect("release the thread");
        queued_ran.await.expect("the queued job ran");
        until("the queue empties", || pool.queued() == 0).await;
        resume.send(()).expect("resume the submission");
        let got = tokio::time::timeout(Duration::from_secs(10), late)
            .await
            .expect("the thread's wake reached the submission")
            .expect("task")
            .expect("answer");
        assert_eq!(got, 4);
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
