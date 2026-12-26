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

//! Log-deduplication helpers: tracers that remember what they have already
//! logged so a repeated condition does not flood the log.
//!
//! The macros are `#[macro_export]`ed, so they are named from this crate's root
//! (`util::warn_once!`) while the tracer structs they operate on live here.

use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, Instant},
};

/// Traces a log with a given parameter once, to prevent log spam.
///
/// Not suitable for high-frequency logs.
pub struct OnceTracer {
    pub logged_values: Mutex<HashSet<String>>,
}

impl Default for OnceTracer {
    fn default() -> Self {
        Self::new()
    }
}

impl OnceTracer {
    #[must_use]
    pub fn new() -> Self {
        OnceTracer {
            logged_values: Mutex::new(HashSet::new()),
        }
    }
}

#[macro_export]
macro_rules! warn_once {
    ($tracer:expr, $msg:expr, $value:expr) => {{
        let mut logged_values = $tracer.logged_values.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Lock poisoned while logging: {poisoned}");
            poisoned.into_inner()
        });
        let msg = format!($msg, $value);
        if !logged_values.contains(&msg) {
            logged_values.insert(msg.clone());
            tracing::warn!("{}", msg);
        }
    }};
}

/// Traces a log with a given parameter at most once every N seconds, to prevent log spam.
///
/// Suitable for controlling log frequency. It holds only the keys logged within the last two
/// intervals, however many distinct keys come and go.
pub struct SpacedTracer {
    logged: Mutex<Logged>,
    /// Fixed at construction: the generations of `logged` are counted in it.
    interval: Duration,
}

/// When each key was last logged, by generation: fixed spans of one interval counted from
/// `epoch`. `current` holds the keys logged in generation `generation`, and `previous` those
/// of the one before it. A key of an older generation was logged more than an interval ago,
/// so it limits nothing, and is dropped.
///
/// Time is read forward only: a sample earlier than `latest`, the latest one seen (`epoch`
/// at first), counts as `latest`. `Instant` rarely steps back, but a key's age and the
/// generations are then never counted from a time later than the one a call is judged at.
struct Logged {
    current: HashMap<String, Instant>,
    previous: HashMap<String, Instant>,
    epoch: Instant,
    generation: u128,
    latest: Instant,
}

impl Logged {
    /// Whether a line keyed `key` may be logged at `now`, because none was within `interval`,
    /// and if so, records it as logged at `now`. Also returns the keys it dropped, for the
    /// caller to free once the lock is released.
    ///
    /// Every call that reaches a later generation drops the keys of the generations two or
    /// more behind it: each was logged before the previous generation began, more than an
    /// interval before `now`, so it logs again just as a key never seen does, and dropping it
    /// changes no answer.
    fn admit(
        &mut self,
        key: &str,
        now: Instant,
        interval: Duration,
    ) -> (bool, [HashMap<String, Instant>; 2]) {
        let mut dropped: [HashMap<String, Instant>; 2] = Default::default();
        // With no interval, every line is logged, and no key limits one.
        if interval.is_zero() {
            return (true, dropped);
        }
        let now = now.max(self.latest);
        self.latest = now;
        let generation = now.saturating_duration_since(self.epoch).as_nanos() / interval.as_nanos();
        if generation > self.generation {
            dropped[0] = std::mem::take(&mut self.previous);
            if generation == self.generation + 1 {
                self.previous = std::mem::take(&mut self.current);
            } else {
                dropped[1] = std::mem::take(&mut self.current);
            }
            self.generation = generation;
        }
        let last = self.current.get(key).or_else(|| self.previous.get(key));
        if last.is_some_and(|last| now.saturating_duration_since(*last) < interval) {
            return (false, dropped);
        }
        self.current.insert(key.to_string(), now);
        (true, dropped)
    }
}

impl SpacedTracer {
    #[must_use]
    pub fn new(interval: Duration) -> Self {
        Self::started_at(interval, Instant::now())
    }

    fn started_at(interval: Duration, start: Instant) -> Self {
        SpacedTracer {
            logged: Mutex::new(Logged {
                current: HashMap::new(),
                previous: HashMap::new(),
                epoch: start,
                generation: 0,
                latest: start,
            }),
            interval,
        }
    }

    /// Whether a line keyed `key` may be logged now, because none was within the interval, and
    /// if so, records it as logged now.
    #[must_use]
    pub fn admits(&self, key: &str) -> bool {
        let (admitted, dropped) = {
            let mut logged = self.logged.lock().unwrap_or_else(|poisoned| {
                tracing::error!("Lock poisoned while logging: {poisoned}");
                poisoned.into_inner()
            });
            // Read under the lock, so callers are judged in the order they take it.
            let now = Instant::now();
            logged.admit(key, now, self.interval)
        };
        // A past burst's keys are freed here, without holding the lock.
        drop(dropped);
        admitted
    }
}

#[macro_export]
macro_rules! info_spaced {
    ($tracer:expr, $msg:expr, $key:expr) => {{
        if $tracer.admits(&$key.to_string()) {
            tracing::info!($msg, $key);
        }
    }};
}

/// Logs a warning at most once per the tracer's interval for each key.
///
/// `warn_spaced!(tracer, key = k, "...", args)` limits on `k` and formats the message from the
/// remaining arguments, so the key never has to appear in the text.
/// `warn_spaced!(tracer, "...{}...", k)` limits on `k` and formats `k` into the message.
#[macro_export]
macro_rules! warn_spaced {
    ($tracer:expr, key = $key:expr, $($arg:tt)+) => {{
        let key = $key;
        if $tracer.admits(&*key) {
            tracing::warn!($($arg)+);
        }
    }};
    ($tracer:expr, $msg:expr, $key:expr) => {
        $crate::warn_spaced!($tracer, key = $key, $msg, $key)
    };
}

/// Logs an error at most once per the tracer's interval for each key.
///
/// Takes the same two forms as `warn_spaced!`.
#[macro_export]
macro_rules! error_spaced {
    ($tracer:expr, key = $key:expr, $($arg:tt)+) => {{
        let key = $key;
        if $tracer.admits(&*key) {
            tracing::error!($($arg)+);
        }
    }};
    ($tracer:expr, $msg:expr, $key:expr) => {
        $crate::error_spaced!($tracer, key = $key, $msg, $key)
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    impl SpacedTracer {
        fn admits_at(&self, key: &str, now: Instant) -> bool {
            self.logged
                .lock()
                .expect("the tracer's lock should not be poisoned")
                .admit(key, now, self.interval)
                .0
        }

        fn held(&self) -> usize {
            let logged = self
                .logged
                .lock()
                .expect("the tracer's lock should not be poisoned");
            logged.current.len() + logged.previous.len()
        }
    }

    /// A key logs once an interval, and the tracer drops the keys it no longer limits, so
    /// keys that each log once, such as one per refused configuration, do not pile up.
    #[test]
    fn a_spaced_tracer_holds_only_the_keys_it_still_limits() {
        let interval = Duration::from_secs(15);
        let start = Instant::now();
        let tracer = SpacedTracer::started_at(interval, start);
        let at = |seconds| start + Duration::from_secs(seconds);
        assert!(tracer.admits_at("a", start));
        for i in 0..1_000 {
            assert!(tracer.admits_at(&format!("refusal {i}"), start));
        }
        assert!(!tracer.admits_at("a", at(14)));
        assert!(tracer.admits_at("late", at(14)));
        assert_eq!(tracer.held(), 1_002);

        // An interval on, each key logs again once its own interval has passed, and a key
        // from the generation before still limits its lines.
        assert!(tracer.admits_at("a", at(15)));
        assert!(tracer.admits_at("refusal 7", at(20)));
        assert!(!tracer.admits_at("late", at(28)));

        // Two intervals on, the keys of the first are dropped, though one logged late in it
        // still limited its lines a moment before.
        assert!(tracer.admits_at("b", at(30)));
        assert_eq!(tracer.held(), 3);
        assert!(!tracer.admits_at("refusal 7", at(31)));

        // After a quiet spell, the first call drops every key logged before it.
        for i in 0..1_000 {
            assert!(tracer.admits_at(&format!("burst {i}"), at(300)));
        }
        assert_eq!(tracer.held(), 1_000);
        // A call that logs nothing drops them too: the burst goes at 331 s, two generations
        // on, as the call holds `c` back.
        assert!(tracer.admits_at("c", at(320)));
        assert!(!tracer.admits_at("c", at(331)));
        assert_eq!(tracer.held(), 1);
    }

    /// The tracer reads time forward only: a sample before it started, or earlier than one it
    /// has seen, counts as the latest it has seen, so it never holds a key older than two
    /// intervals of that time, and a key logged at such a sample is aged from that time.
    #[test]
    fn a_spaced_tracer_reads_time_forward_only() {
        let interval = Duration::from_secs(10);
        let start = Instant::now();
        let tracer = SpacedTracer::started_at(interval, start);
        let at = |seconds| start + Duration::from_secs(seconds);
        let before_start = start
            .checked_sub(Duration::from_secs(2))
            .expect("the clock should be past two seconds");
        assert!(tracer.admits_at("a", before_start));
        assert!(!tracer.admits_at("a", at(9)));
        assert!(tracer.admits_at("b", at(20)));
        assert_eq!(tracer.held(), 1);

        assert!(tracer.admits_at("d", at(30)));
        assert!(tracer.admits_at("e", at(28)));
        assert!(!tracer.admits_at("e", at(39)));
    }

    /// With no interval, every line is logged and no key is held.
    #[test]
    fn a_spaced_tracer_without_an_interval_logs_every_line() {
        let start = Instant::now();
        let tracer = SpacedTracer::started_at(Duration::ZERO, start);
        assert!(tracer.admits_at("a", start));
        assert!(tracer.admits_at("a", start));
        assert_eq!(tracer.held(), 0);
    }
}
