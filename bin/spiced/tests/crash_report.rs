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

//! A crash report names the cargo profile the crashed `spiced` was built with.
//!
//! The report's `profile=` field tells a `release` build from a `release-lto`
//! one when a report is matched to the artifact that produced it. `spiced`'s
//! build script reads the profile from the layout of `OUT_DIR`, which cargo
//! chooses. The expected value comes from cargo, not from that build script:
//! cargo puts the binary under test in a directory named for its profile, in
//! every layout it has used.

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const SPICEPOD: &str = "version: v1\nkind: Spicepod\nname: crash-report\n";

/// The lines a crash report starts and ends with, on every platform.
const START_BANNER: &str = "=== native crash ===";
const END_BANNER: &str = "=== end native crash ===";

fn unused_local_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("read ephemeral address")
}

/// Every line `read` produces, sent to the returned channel from a thread of
/// its own, so the test can wait for them with a deadline.
fn lines_of(read: impl std::io::Read + Send + 'static) -> mpsc::Receiver<String> {
    let (lines_tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(read).lines().map_while(Result::ok) {
            if lines_tx.send(line).is_err() {
                break;
            }
        }
    });
    lines
}

/// Waits for `child` to exit, killing it after `timeout`.
fn wait_or_kill(child: &mut Child, timeout: Duration) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("poll spiced") {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

#[test]
fn crash_report_names_the_profile_spiced_was_built_with() {
    let binary = Path::new(env!("CARGO_BIN_EXE_spiced"));
    let expected = binary
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .expect("cargo puts the binary in its profile's directory");

    let dir = tempfile::tempdir().expect("creates the spicepod directory");
    std::fs::write(dir.path().join("spicepod.yaml"), SPICEPOD).expect("writes the spicepod");
    let mut child = Command::new(binary)
        // Each `spiced` claims its working directory as its instance directory.
        .current_dir(dir.path())
        .arg(dir.path())
        .args(["--http", &unused_local_addr().to_string()])
        .args(["--flight", &unused_local_addr().to_string()])
        .args(["--metrics", &unused_local_addr().to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start spiced");
    let stdout = lines_of(child.stdout.take().expect("piped stdout"));
    let stderr = lines_of(child.stderr.take().expect("piped stderr"));

    // `main` installs the crash handler before anything is logged, so the first
    // line on stdout means a signal now reaches it. A large debug binary can take
    // tens of seconds to load on a busy macOS builder.
    if let Err(error) = stdout.recv_timeout(Duration::from_mins(1)) {
        let status = wait_or_kill(&mut child, Duration::ZERO);
        panic!("spiced printed nothing to stdout ({error}); exit status: {status:?}");
    }

    // A `SIGABRT` from outside the process takes the same path as `abort()`.
    let pid = i32::try_from(child.id()).expect("a pid fits in pid_t");
    // SAFETY: `kill` has no memory-safety preconditions; `pid` is our own child.
    let sent = unsafe { libc::kill(pid, libc::SIGABRT) };
    assert_eq!(
        sent,
        0,
        "send SIGABRT to spiced: {}",
        std::io::Error::last_os_error()
    );

    // The report is whole once its closing banner is out. What `spiced` does
    // after reporting a `SIGABRT` sent from outside depends on the platform
    // (Linux raises it again; macOS's handler returns, and the process runs on),
    // and is not under test here, so the test stops `spiced` itself.
    let mut stderr_lines = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Some(left) = deadline.checked_duration_since(Instant::now()) {
        let Ok(line) = stderr.recv_timeout(left) else {
            break;
        };
        let end = line == END_BANNER;
        stderr_lines.push(line);
        if end {
            break;
        }
    }
    let _ = wait_or_kill(&mut child, Duration::ZERO);

    let report: Vec<&str> = stderr_lines
        .iter()
        .map(String::as_str)
        .skip_while(|line| *line != START_BANNER)
        .collect();
    assert!(
        report.first() == Some(&START_BANNER) && report.last() == Some(&END_BANNER),
        "no whole crash report on stderr within 30 s of SIGABRT:\n{}",
        stderr_lines.join("\n")
    );
    // Both platforms' reports put the identity line first.
    let identity = report[1];
    assert!(
        identity.starts_with("spiced="),
        "the crash report does not open with the identity line:\n{}",
        report.join("\n")
    );
    let profile = identity
        .split_whitespace()
        .find_map(|field| field.strip_prefix("profile="));
    assert_eq!(
        profile,
        Some(expected),
        "the crash report names a profile other than the one cargo built spiced with:\n{}",
        report.join("\n")
    );
}
