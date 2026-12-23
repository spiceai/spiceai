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

//! The decode threads of this process, one for each model it serves.
//!
//! A decode thread owns its model's weights, contexts and caches, and frees them when it ends.
//! It ends when the model is dropped, or when the process is about to exit: a request, a cache or
//! a load that is still running can hold a model past the runtime that served it, and on Apple
//! GPUs ggml aborts a process that exits with Metal memory allocated. So the process stops
//! every thread itself, through [`Threads::stop_all`], whoever still holds its model.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use llms::chat::Error as ChatError;
use parking_lot::{Condvar, Mutex};

use crate::Job;

/// How long dropping a model, or stopping them all, waits for a decode thread to free its model.
const UNLOAD_WAIT: Duration = Duration::from_secs(30);

/// What a decode thread takes from its queue, in order.
pub(crate) enum Work {
    /// A request's choices, sent together so that the thread never starts the first before the
    /// others are queued.
    Decode(Vec<Job>),
    /// Wakes a thread that waits for work to find that it is stopping. The queue stays open as
    /// long as anything holds the model, so its closing does not.
    Stop,
}

/// The decode threads that may hold a model.
pub(crate) struct Threads(Mutex<Running>);

struct Running {
    /// Set once every thread has been told to stop, after which none starts.
    stopped: bool,
    threads: Vec<Arc<Thread>>,
}

/// One decode thread, as its model's handle and the list of threads hold it.
pub(crate) struct Thread {
    /// The model's name, for the log line when the thread is slow to stop.
    model: String,
    work: mpsc::Sender<Work>,
    /// Ends the load or the requests the thread is running.
    stopping: Arc<AtomicBool>,
    state: Mutex<State>,
    on_freed: Condvar,
}

/// What a decode thread does with its model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Loading,
    Serving,
    /// It has freed everything it held.
    Freed,
}

impl Thread {
    fn new(model: &str, work: mpsc::Sender<Work>, state: State) -> Arc<Self> {
        Arc::new(Self {
            model: model.to_string(),
            work,
            stopping: Arc::default(),
            state: Mutex::new(state),
            on_freed: Condvar::new(),
        })
    }

    /// Set when the thread is to stop.
    pub(crate) fn stopping(&self) -> &Arc<AtomicBool> {
        &self.stopping
    }

    /// Says that the thread has loaded its model, and stops soon after it is told to from now on.
    pub(crate) fn loaded(&self) {
        *self.state.lock() = State::Serving;
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        // Wakes the thread if it is waiting for work. If it has ended already, nothing takes this.
        let _ = self.work.send(Work::Stop);
    }

    /// Waits until the thread has freed its model, or until `deadline`.
    fn wait(&self, deadline: Instant) {
        let mut state = self.state.lock();
        while *state != State::Freed {
            if self.on_freed.wait_until(&mut state, deadline).timed_out() {
                break;
            }
        }
        if *state != State::Freed {
            tracing::debug!(
                "Model '{}' did not stop decoding within {}s of being unloaded; it is freed when it does.",
                self.model,
                UNLOAD_WAIT.as_secs()
            );
        }
    }
}

impl Threads {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Running {
            stopped: false,
            threads: Vec::new(),
        }))
    }

    /// Stops every thread, what it is loading or decoding included, and waits for up to
    /// [`UNLOAD_WAIT`] until each has freed its model, or only those that have loaded it when
    /// `loads_stop` is not set. None starts afterwards.
    pub(crate) fn stop_all(&self, loads_stop: bool) {
        let threads = {
            let mut running = self.0.lock();
            running.stopped = true;
            running.threads.clone()
        };
        for thread in &threads {
            thread.stop();
        }
        let deadline = Instant::now() + UNLOAD_WAIT;
        for thread in &threads {
            if loads_stop || *thread.state.lock() != State::Loading {
                thread.wait(deadline);
            }
        }
    }
}

/// Why a model does not load once every thread is told to stop.
pub(crate) fn shutting_down() -> ChatError {
    ChatError::FailedToLoadModel {
        source: "Spice is shutting down".into(),
    }
}

/// Reports that a thread has freed what it held when it is dropped, as it is on a panic too.
struct Freed {
    thread: Arc<Thread>,
    threads: &'static Threads,
}

impl Drop for Freed {
    fn drop(&mut self) {
        self.threads
            .0
            .lock()
            .threads
            .retain(|thread| !Arc::ptr_eq(thread, &self.thread));
        *self.thread.state.lock() = State::Freed;
        self.thread.on_freed.notify_all();
    }
}

/// A model's decode thread, as the model's handle holds it. Dropping it stops the thread and
/// waits, for up to [`UNLOAD_WAIT`], until the thread has freed the model, so a model that is
/// dropped holds no memory afterwards.
pub(crate) struct DecodeThread(Arc<Thread>);

impl DecodeThread {
    /// Starts a thread that runs `serve` with its queue and itself, which tells when to stop. What
    /// `serve` holds is freed when it returns.
    ///
    /// # Errors
    ///
    /// When `threads` were all stopped, as they are when the process is exiting, or the
    /// operating system starts no thread.
    pub(crate) fn spawn(
        threads: &'static Threads,
        model: &str,
        serve: impl FnOnce(&mpsc::Receiver<Work>, &Thread) + Send + 'static,
    ) -> Result<Self, ChatError> {
        let (work, queue) = mpsc::channel();
        let thread = Thread::new(model, work, State::Loading);
        {
            let mut running = threads.0.lock();
            if running.stopped {
                return Err(shutting_down());
            }
            running.threads.push(Arc::clone(&thread));
        }
        let freed = Freed {
            thread: Arc::clone(&thread),
            threads,
        };
        thread::Builder::new()
            .name("llama-cpp".to_string())
            .spawn(move || {
                // Declared first, so it is dropped last.
                let freed = freed;
                serve(&queue, &freed.thread);
            })
            .map_err(|e| ChatError::FailedToLoadModel {
                source: Box::new(e),
            })?;
        Ok(Self(thread))
    }

    /// A model's handle whose thread never runs, and the queue it fills.
    #[cfg(test)]
    pub(crate) fn queue_only(model: &str) -> (Self, mpsc::Receiver<Work>) {
        let (work, queue) = mpsc::channel();
        (Self(Thread::new(model, work, State::Freed)), queue)
    }

    /// Queues `jobs`, a request's choices, and returns whether the thread still takes jobs.
    pub(crate) fn decode(&self, jobs: Vec<Job>) -> bool {
        !self.0.stopping.load(Ordering::Relaxed) && self.0.work.send(Work::Decode(jobs)).is_ok()
    }

    /// Set when the thread is stopping, which ends its requests.
    pub(crate) fn stopping(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0.stopping)
    }
}

impl Drop for DecodeThread {
    fn drop(&mut self) {
        self.0.stop();
        self.0.wait(Instant::now() + UNLOAD_WAIT);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Stands for the model a thread holds: the count of those that are not freed.
    struct Held(Arc<Mutex<usize>>);

    impl Held {
        fn new(count: &Arc<Mutex<usize>>) -> Self {
            *count.lock() += 1;
            Self(Arc::clone(count))
        }
    }

    impl Drop for Held {
        fn drop(&mut self) {
            *self.0.lock() -= 1;
        }
    }

    fn threads() -> &'static Threads {
        Box::leak(Box::new(Threads::new()))
    }

    /// Holds a model until it takes [`Work::Stop`], as an idle decode thread does.
    fn idle(
        threads: &'static Threads,
        count: &Arc<Mutex<usize>>,
    ) -> Result<DecodeThread, ChatError> {
        let model = Held::new(count);
        DecodeThread::spawn(threads, "idle", move |queue, _| {
            let _model = model;
            while let Ok(Work::Decode(_)) = queue.recv() {}
        })
    }

    /// At exit a model is freed though its handle is still held, whether its thread is idle or in
    /// the middle of a load or a reply, and no model is loaded after that.
    #[test]
    fn stopping_all_threads_frees_models_that_are_still_held() {
        let (threads, count) = (threads(), Arc::default());
        let held = idle(threads, &count).expect("the thread starts");
        let model = Held::new(&count);
        let busy = DecodeThread::spawn(threads, "busy", move |_, thread| {
            let _model = model;
            while !thread.stopping().load(Ordering::Relaxed) {
                thread::yield_now();
            }
        })
        .expect("the thread starts");
        assert_eq!(*count.lock(), 2);

        threads.stop_all(true);
        assert_eq!(*count.lock(), 0, "both models are freed");
        let refused = idle(threads, &count).err().expect("no thread starts");
        assert!(refused.to_string().contains("shutting down"), "{refused}");
        assert_eq!(*count.lock(), 0);
        drop((held, busy));
    }

    /// Where a load cannot be stopped, exiting does not wait for it, but does for a model that is
    /// loaded.
    #[test]
    fn stopping_all_threads_can_leave_out_the_ones_that_load() {
        let (threads, count) = (threads(), Arc::default());
        let (finish, finished) = mpsc::channel::<()>();
        let model = Held::new(&count);
        let loading = DecodeThread::spawn(threads, "loading", move |_, _| {
            let _model = model;
            let _ = finished.recv();
        })
        .expect("the thread starts");
        let (ready, loaded) = mpsc::channel();
        let model = Held::new(&count);
        let serving = DecodeThread::spawn(threads, "serving", move |_, thread| {
            let _model = model;
            thread.loaded();
            ready.send(()).expect("the test waits");
            while !thread.stopping().load(Ordering::Relaxed) {
                thread::yield_now();
            }
            // Long enough for a stop that does not wait to be seen.
            thread::sleep(Duration::from_millis(50));
        })
        .expect("the thread starts");
        loaded.recv().expect("the model is loaded");

        let started = Instant::now();
        threads.stop_all(false);
        assert!(started.elapsed() < UNLOAD_WAIT, "{:?}", started.elapsed());
        assert_eq!(*count.lock(), 1, "the loaded model is freed");
        drop(finish);
        drop((loading, serving));
        assert_eq!(*count.lock(), 0);
    }

    /// Dropping one model frees it and leaves the others, and a thread that ended, on a panic
    /// too, is not waited for.
    #[test]
    fn dropping_a_model_frees_that_model() {
        let (threads, count) = (threads(), Arc::default());
        let first = idle(threads, &count).expect("the thread starts");
        let second = idle(threads, &count).expect("the thread starts");
        drop(first);
        assert_eq!(*count.lock(), 1);
        assert_eq!(threads.0.lock().threads.len(), 1);

        let model = Held::new(&count);
        let panics = DecodeThread::spawn(threads, "panics", move |_, _| {
            let _model = model;
            panic!("the decode thread fails");
        })
        .expect("the thread starts");
        let started = Instant::now();
        drop(panics);
        assert_eq!(*count.lock(), 1);
        drop(second);
        assert_eq!(*count.lock(), 0);
        assert!(started.elapsed() < UNLOAD_WAIT, "{:?}", started.elapsed());
        assert!(threads.0.lock().threads.is_empty());
    }
}
