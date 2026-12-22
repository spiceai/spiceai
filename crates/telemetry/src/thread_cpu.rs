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

use std::sync::Arc;

use opentelemetry::{KeyValue, metrics::Meter};
use parking_lot::Mutex;
use runtime_async::thread_cpu::{PoolTime, ThreadCpu};

#[derive(Clone, Copy, PartialEq)]
enum Counter {
    Cpu,
    Wait,
}

#[derive(Default)]
struct Samples {
    reader: ThreadCpu,
    values: Vec<PoolTime>,
    pending: Option<Counter>,
}

impl Samples {
    // OpenTelemetry invokes one callback per instrument. Share one procfs walk
    // in either order and refresh if another reader repeats the same callback.
    fn for_counter(&mut self, counter: Counter) -> &[PoolTime] {
        if self.pending.take() != Some(counter) {
            self.values = self.reader.sample();
            self.pending = Some(match counter {
                Counter::Cpu => Counter::Wait,
                Counter::Wait => Counter::Cpu,
            });
        }
        &self.values
    }
}

pub(super) fn register(meter: &Meter) {
    let samples = Arc::new(Mutex::new(Samples::default()));
    for (counter, name, description) in [
        (
            Counter::Cpu,
            "tokio_runtime_cpu_seconds",
            "User and system CPU seconds consumed by threads in each runtime.",
        ),
        (
            Counter::Wait,
            "tokio_runtime_cpu_wait_seconds",
            "Seconds runnable threads in each runtime spent waiting for a CPU.",
        ),
    ] {
        let samples = Arc::clone(&samples);
        let _ = meter
            .f64_observable_counter(name)
            .with_unit("s")
            .with_description(description)
            .with_callback(move |obs| {
                for time in samples.lock().for_counter(counter) {
                    let value = match counter {
                        Counter::Cpu => Some(time.cpu),
                        Counter::Wait => time.wait,
                    };
                    if let Some(seconds) = value {
                        obs.observe(seconds, &[KeyValue::new("runtime", time.runtime)]);
                    }
                }
            })
            .build();
    }
}
