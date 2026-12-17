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
    pub interval: Duration,
}

/// When each key was last logged, and when keys the tracer no longer limits were last dropped.
struct Logged {
    times: HashMap<String, Instant>,
    pruned: Instant,
}

impl SpacedTracer {
    #[must_use]
    pub fn new(interval: Duration) -> Self {
        SpacedTracer {
            logged: Mutex::new(Logged {
                times: HashMap::new(),
                pruned: Instant::now(),
            }),
            interval,
        }
    }

    /// Whether a line keyed `key` may be logged now, because none was within the interval, and
    /// if so, records it as logged now.
    #[must_use]
    pub fn admits(&self, key: &str) -> bool {
        self.admits_at(key, Instant::now())
    }

    /// [`Self::admits`] at `now`.
    ///
    /// At most once an interval, it drops every key last logged an interval or more ago: such a
    /// key logs again just as a key never seen does, so dropping it changes no answer.
    fn admits_at(&self, key: &str, now: Instant) -> bool {
        let mut logged = self.logged.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Lock poisoned while logging: {poisoned}");
            poisoned.into_inner()
        });
        let interval = self.interval;
        if logged
            .times
            .get(key)
            .is_some_and(|last| now.saturating_duration_since(*last) < interval)
        {
            return false;
        }
        if now.saturating_duration_since(logged.pruned) >= interval {
            logged
                .times
                .retain(|_, last| now.saturating_duration_since(*last) < interval);
            logged.pruned = now;
        }
        logged.times.insert(key.to_string(), now);
        true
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

/// Logs a warning at most once per `$tracer.interval` for each key.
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

/// Logs an error at most once per `$tracer.interval` for each key.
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
        fn held(&self) -> usize {
            self.logged
                .lock()
                .expect("the tracer's lock should not be poisoned")
                .times
                .len()
        }
    }

    /// A key logs once an interval, and the tracer drops the keys it no longer limits, so
    /// keys that each log once, such as one per refused configuration, do not pile up.
    #[test]
    fn a_spaced_tracer_holds_only_the_keys_it_still_limits() {
        let interval = Duration::from_secs(15);
        let tracer = SpacedTracer::new(interval);
        let start = Instant::now();
        assert!(tracer.admits_at("a", start));
        assert!(!tracer.admits_at("a", start + Duration::from_secs(14)));
        for i in 0..1_000 {
            assert!(tracer.admits_at(&format!("refusal {i}"), start));
        }
        assert!(!tracer.admits_at("refusal 7", start + Duration::from_secs(14)));
        assert_eq!(tracer.held(), 1_001);

        // An interval on, each key logs again, and only the one just logged is held.
        assert!(tracer.admits_at("a", start + interval));
        assert_eq!(tracer.held(), 1);
        assert!(!tracer.admits_at("a", start + interval + Duration::from_secs(1)));
        assert!(tracer.admits_at("refusal 7", start + interval + Duration::from_secs(1)));
        assert_eq!(tracer.held(), 2);
    }
}
