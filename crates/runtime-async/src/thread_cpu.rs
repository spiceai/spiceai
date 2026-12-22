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

//! Linux thread accounting sampled only during metrics collection.

use std::{collections::HashMap, fs, time::Duration};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Pool {
    Main,
    Cpu,
    Interactive,
    Ingest,
    Refresh,
    CdcApply,
    Compaction,
    CompactionWriter,
    CayenneIndex,
    Rayon,
    Embedding,
    FulltextIndex,
    FulltextMerge,
    VortexIo,
    LocalStore,
    OtelExport,
    Other,
}

impl Pool {
    // Linux comm keeps only the first 15 bytes. Tokio uses the runtime's name
    // for its blocking threads too.
    fn from_comm(name: &str) -> Self {
        match name {
            "spice-main" => Self::Main,
            "spice-cpu" => Self::Cpu,
            "query-interacti" => Self::Interactive,
            "otlp-ingest" => Self::Ingest,
            "refresh-worker" => Self::Refresh,
            "cdc-apply-worke" => Self::CdcApply,
            "compaction-work" => Self::Compaction,
            "cayenne-compact" => Self::CompactionWriter,
            "cayenne-index-w" | "cayenne-first-l" => Self::CayenneIndex,
            "spice-rayon" => Self::Rayon,
            "spice-embed" => Self::Embedding,
            "thrd-tantivy-in" | "segment_updater" => Self::FulltextIndex,
            s if s.starts_with("merge_thread_") => Self::FulltextMerge,
            "vortex-blocking" | "vortex-current-" | "vortex-async-co" => Self::VortexIo,
            "occ-floor-sync" | "local-state-wri" => Self::LocalStore,
            "otel-logs-expor" => Self::OtelExport,
            _ => Self::Other,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Cpu => "cpu",
            Self::Interactive => "interactive",
            Self::Ingest => "otlp_ingest",
            Self::Refresh => "refresh",
            Self::CdcApply => "cdc_apply",
            Self::Compaction => "compaction",
            Self::CompactionWriter => "compaction_writer",
            Self::CayenneIndex => "cayenne_index",
            Self::Rayon => "rayon",
            Self::Embedding => "embedding",
            Self::FulltextIndex => "fulltext_index",
            Self::FulltextMerge => "fulltext_merge",
            Self::VortexIo => "vortex_io",
            Self::LocalStore => "local_store",
            Self::OtelExport => "otel_export",
            Self::Other => "other",
        }
    }
}

fn parse_stat(stat: &str) -> Option<(&str, u64, u64)> {
    // comm (field 2) can itself contain spaces and parentheses.
    let (_, rest) = stat.split_once('(')?;
    let (comm, rest) = rest.rsplit_once(')')?;
    let mut fields = rest.split_ascii_whitespace();
    let user: u64 = fields.nth(11)?.parse().ok()?; // field 14
    let system = fields.next()?.parse().ok()?;
    let birth_ticks = fields.nth(6)?.parse().ok()?; // field 22
    Some((comm, user.checked_add(system)?, birth_ticks))
}

#[derive(Default)]
struct Times {
    ticks: u64,
    wait: Option<Duration>,
}

impl Times {
    fn add_wait(&mut self, previous: &mut Self, schedstat: &str) {
        // Field 1 is time on CPU. Only field 2 counts runnable time off CPU.
        if let Some(ns) = schedstat
            .split_ascii_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u64>().ok())
        {
            let wait = Duration::from_nanos(ns);
            let last = previous.wait.get_or_insert_default();
            *self.wait.get_or_insert_default() += wait.saturating_sub(*last);
            *last = wait.max(*last);
        }
    }
}

#[derive(Default)]
struct Thread {
    start: u64,
    times: Times,
    seen: bool,
}

/// Cumulative CPU and run-queue wait for one runtime, in seconds.
pub struct PoolTime {
    pub runtime: &'static str,
    pub cpu: f64,
    pub wait: Option<f64>,
}

/// Add only increments to each pool so exiting threads leave their last
/// observed contribution behind. A reused TID has a different start time.
#[derive(Default)]
pub struct ThreadCpu {
    threads: HashMap<u32, Thread>,
    totals: HashMap<Pool, Times>,
}

impl ThreadCpu {
    /// Sample the calling process. Missing schedstat leaves CPU available.
    pub fn sample(&mut self) -> Vec<PoolTime> {
        // SAFETY: sysconf reads the system's clock tick frequency without pointers.
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let (Ok(hz @ 1..), Ok(tasks)) = (u32::try_from(hz), fs::read_dir("/proc/self/task")) else {
            return Vec::new();
        };

        let mut sampled = false;
        let mut complete = true;
        for task in tasks {
            let Ok(task) = task else {
                complete = false;
                continue;
            };
            let Ok(tid) = task.file_name().to_string_lossy().parse() else {
                continue;
            };
            let thread = self.threads.entry(tid).or_default();
            // Keep the baseline on a transient read failure.
            thread.seen = true;
            let path = task.path();
            let Ok(stat) = fs::read(path.join("stat")) else {
                continue;
            };
            let stat = String::from_utf8_lossy(&stat);
            let Some((comm, ticks, birth_ticks)) = parse_stat(&stat) else {
                continue;
            };
            sampled = true;
            if thread.start != birth_ticks {
                thread.start = birth_ticks;
                thread.times = Times::default();
            }
            let total = self.totals.entry(Pool::from_comm(comm)).or_default();
            total.ticks += ticks.saturating_sub(thread.times.ticks);
            thread.times.ticks = thread.times.ticks.max(ticks);

            if let Ok(sched) = fs::read_to_string(path.join("schedstat")) {
                total.add_wait(&mut thread.times, &sched);
            }
        }
        self.threads
            .retain(|_, t| std::mem::take(&mut t.seen) || !complete);
        if !sampled {
            return Vec::new();
        }
        self.totals
            .iter()
            .map(|(pool, times)| PoolTime {
                runtime: pool.label(),
                cpu: (Duration::from_secs(times.ticks) / hz).as_secs_f64(),
                wait: times.wait.map(|wait| wait.as_secs_f64()),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_with_embedded_parentheses() {
        let stat = "123 (name ) (here) S 1 2 3 4 5 6 7 8 9 10 17 25 0 0 20 0 1 0 12345 0";
        assert_eq!(parse_stat(stat), Some(("name ) (here", 42, 12345)));
    }

    #[test]
    fn wait_excludes_cpu_and_counts_each_interval_once() {
        let mut total = Times::default();
        let mut previous = Times::default();
        total.add_wait(&mut previous, "500000000 30000000 16");
        total.add_wait(&mut previous, "600000000 45000000 21");
        assert_eq!(total.wait, Some(Duration::from_millis(45)));
    }

    fn thread_time() -> Duration {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: ts points to writable storage for the calling thread's clock.
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut ts) };
        assert_eq!(rc, 0);
        Duration::new(
            ts.tv_sec.try_into().expect("seconds"),
            ts.tv_nsec.try_into().expect("nanoseconds"),
        )
    }

    #[test]
    fn cpu_stays_with_query_workers_after_exit() {
        let cpu = |times: &[PoolTime], name: &str| {
            times
                .iter()
                .find(|t| t.runtime == name)
                .map_or(0.0, |t| t.cpu)
        };
        let runtime = crate::ManagedTokioRuntime::builder()
            .with_thread_name("spice-cpu")
            .with_worker_threads(1)
            .build()
            .expect("start query runtime");
        let mut reader = ThreadCpu::default();
        let before = reader.sample();
        futures::executor::block_on(runtime.handle().spawn(async {
            let deadline = thread_time() + Duration::from_millis(200);
            while thread_time() < deadline {
                std::hint::spin_loop();
            }
        }))
        .expect("burn CPU on query worker");
        let after = reader.sample();
        // A second read of the idle worker must not add its lifetime CPU again.
        let again = reader.sample();
        drop(runtime);

        let query = cpu(&after, "cpu") - cpu(&before, "cpu");
        let other = cpu(&after, "other") - cpu(&before, "other");
        eprintln!("cpu={query:.3}s other={other:.3}s");
        assert!(query >= 0.150 && other < 0.150);
        assert!(cpu(&again, "cpu") - cpu(&after, "cpu") < 0.150);
        assert!(cpu(&reader.sample(), "cpu") >= cpu(&again, "cpu"));
    }
}
