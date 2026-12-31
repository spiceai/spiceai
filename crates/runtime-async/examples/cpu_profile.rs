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

//! Run with `cargo run -p runtime-async --example cpu_profile`.

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::{env, hint::black_box, process::Command, thread, time::Duration};

    #[inline(never)]
    fn burn_add() {
        let mut x = 1u64;
        loop {
            x = black_box(x.wrapping_add(17));
        }
    }

    #[inline(never)]
    fn burn_mul() {
        let mut x = 3u64;
        loop {
            x = black_box(x.wrapping_mul(13));
        }
    }

    // Isolate SIGPROF and capture the very same stdout a pod would collect.
    if env::args().nth(1).as_deref() == Some("--burn") {
        thread::Builder::new()
            .name("burn-add".into())
            .spawn(burn_add)?;
        thread::Builder::new()
            .name("burn-mul".into())
            .spawn(burn_mul)?;
        runtime_async::cpu_profile::start();
        thread::sleep(Duration::from_millis(3600));
        return Ok(());
    }

    let output = Command::new(env::current_exe()?)
        .arg("--burn")
        .env_remove("SPICED_TEST_CPU_PROFILE")
        .env("SPICED_TEST_CPU_PROFILE_EVERY", "2")
        .env("SPICED_TEST_CPU_PROFILE_SECS", "1")
        .output()?;
    let log = String::from_utf8_lossy(&output.stdout);
    print!("{log}");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let blocks: Vec<_> = log.split("CPU_PROFILE end ts=").collect();
    assert_eq!(blocks.len(), 3, "expected two complete profiles");
    for block in blocks.iter().take(2) {
        let begin = block
            .lines()
            .find(|line| line.starts_with("CPU_PROFILE begin ts="));
        let samples = begin
            .and_then(|line| line.split_once(" hz=99 secs=1 samples="))
            .and_then(|(_, n)| n.parse::<usize>().ok())
            .ok_or("missing sample count")?;
        assert!(samples > 0);
        #[cfg(target_os = "linux")]
        assert!(block.contains("CPU_PROFILE map "));
        for name in ["burn-add", "burn-mul"] {
            assert!(
                block
                    .lines()
                    .any(|line| line.starts_with("CPU_PROFILE stack count=")
                        && line.contains(&format!(" thread={name} frames="))
                        && line.contains(';')),
                "missing a multi-frame stack for {name}"
            );
        }
        let mut total = 0;
        for (_, fields) in block.lines().filter_map(|line| line.split_once(" count=")) {
            total += fields
                .split_whitespace()
                .next()
                .ok_or("missing count")?
                .parse::<usize>()?;
        }
        assert_eq!(total, samples);
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() {}
