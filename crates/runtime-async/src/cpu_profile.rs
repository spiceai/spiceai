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

//! Test image only. Keep debug info out of the measured process and resolve IPs offline.

use std::{
    env,
    io::{self, Write},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const HZ: i32 = 99;
const MAX_STACKS: usize = 1000;
/// Frames printed per stack, leaf first. Deep async stacks rarely repeat in full, so
/// stacks are merged on their leaf end to keep most samples inside the printed top.
const PRINT_DEPTH: usize = 20;

/// Start the process-wide profiler once, after the startup banner.
pub fn start() {
    if env::var("SPICED_TEST_CPU_PROFILE").as_deref() == Ok("0") {
        return;
    }
    if let Err(err) = thread::Builder::new().name("cpu-profile".into()).spawn(|| {
        if let Err(err) = run() {
            report_error(&err);
        }
    }) {
        report_error(&err);
    }
}

fn report_error(err: &dyn std::fmt::Display) {
    let message = err.to_string().replace(['\r', '\n'], " ");
    let _ = writeln!(io::stdout().lock(), "CPU_PROFILE error {message}");
}

fn seconds(key: &str, default: u32) -> io::Result<Duration> {
    let value = match env::var(key) {
        Err(env::VarError::NotPresent) => Some(default),
        Ok(value) => value.parse().ok(),
        Err(_) => None,
    };
    value
        .filter(|&n| n > 0)
        .map(|n| Duration::from_secs(n.into()))
        .ok_or_else(|| io::Error::other(format!("{key} must be a positive number of seconds")))
}

fn run() -> io::Result<()> {
    let every = seconds("SPICED_TEST_CPU_PROFILE_EVERY", 120)?;
    let duration = seconds("SPICED_TEST_CPU_PROFILE_SECS", 20)?;
    loop {
        let start = Instant::now();
        let builder = pprof::ProfilerGuardBuilder::default().frequency(HZ);
        #[cfg(target_os = "linux")]
        let builder = builder.blocklist(&["libc", "libgcc", "pthread", "vdso"]);
        let guard = builder.build().map_err(io::Error::other)?;
        thread::sleep(duration);
        let report = guard
            .report()
            .build_unresolved()
            .map_err(io::Error::other)?;
        drop(guard);
        print_report(report, duration)?;
        thread::sleep(every.saturating_sub(start.elapsed()));
    }
}

#[cfg(target_os = "linux")]
fn executable_maps() -> io::Result<Vec<String>> {
    use std::os::unix::fs::MetadataExt;

    let exe = std::fs::metadata("/proc/self/exe")?;
    let mut maps = Vec::new();
    for line in std::fs::read_to_string("/proc/self/maps")?.lines() {
        let mut fields = line.split_whitespace();
        let (Some(range), Some(perms), Some(offset), Some(device), Some(inode)) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            continue;
        };
        let Some((major, minor)) = device.split_once(':') else {
            continue;
        };
        if perms.contains('x')
            && inode.parse().ok() == Some(exe.ino())
            && u32::from_str_radix(major, 16).ok() == Some(libc::major(exe.dev()))
            && u32::from_str_radix(minor, 16).ok() == Some(libc::minor(exe.dev()))
            && let Some((_, path)) = line.split_once('/')
        {
            maps.push(format!("{range} {offset} /{path}"));
        }
    }
    if maps.is_empty() {
        return Err(io::Error::other("no executable mapping for /proc/self/exe"));
    }
    Ok(maps)
}

fn timestamp(time: SystemTime) -> io::Result<u64> {
    Ok(time
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_secs())
}

fn print_report(report: pprof::UnresolvedReport, duration: Duration) -> io::Result<()> {
    let begin = timestamp(report.timing.start_time)?;
    let end = timestamp(SystemTime::now())?;
    #[cfg(target_os = "linux")]
    let maps = executable_maps()?;
    let samples: isize = report.data.values().sum();
    let mut merged = std::collections::HashMap::new();
    for (stack, count) in report.data {
        let mut frames = [0usize; PRINT_DEPTH];
        frames.copy_from_slice(&stack.frames[..PRINT_DEPTH]);
        *merged.entry((frames, stack.thread_name)).or_insert(0isize) += count;
    }
    let mut stacks: Vec<_> = merged.into_iter().collect();
    stacks.sort_unstable_by_key(|(_, count)| std::cmp::Reverse(*count));
    let mut other = samples;

    // Unlike println!, a failed stdout write must stop just the sampler.
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "CPU_PROFILE begin ts={begin} pid={} hz={HZ} secs={} samples={samples}",
        std::process::id(),
        duration.as_secs()
    )?;
    #[cfg(target_os = "linux")]
    for map in maps {
        writeln!(out, "CPU_PROFILE map {map}")?;
    }
    for ((frames, thread_name), count) in stacks.into_iter().take(MAX_STACKS) {
        let name = String::from_utf8_lossy(&thread_name)
            .trim_end_matches('\0')
            .replace(char::is_whitespace, "_");
        let name = if name.is_empty() { "unnamed" } else { &name };
        other -= count;
        write!(out, "CPU_PROFILE stack count={count} thread={name} frames=")?;
        for (i, ip) in frames.iter().take_while(|&&ip| ip != 0).enumerate() {
            if i > 0 {
                write!(out, ";")?;
            }
            write!(out, "{ip:x}")?;
        }
        writeln!(out)?;
    }
    writeln!(out, "CPU_PROFILE other count={other}")?;
    writeln!(out, "CPU_PROFILE end ts={end}")
}
