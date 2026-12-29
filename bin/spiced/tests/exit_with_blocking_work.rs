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

//! `spiced` exits after SIGTERM although blocking work it started never returns.
//!
//! Opening a named pipe that nobody writes to blocks its thread for good, as a
//! DNS lookup does for as long as no name server answers.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn unused_local_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("read ephemeral address")
}

/// Waits for `child` to exit, killing it after `timeout`.
fn wait_or_kill(child: &mut Child, timeout: Duration) -> Option<ExitStatus> {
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

/// Collects the lines of `spiced`'s log until one contains `text`.
fn wait_for(child: &mut Child, lines: &mpsc::Receiver<String>, log: &mut String, text: &str) {
    let deadline = Instant::now() + Duration::from_mins(1);
    while !log.contains(text) {
        let left = deadline.saturating_duration_since(Instant::now());
        match lines.recv_timeout(left) {
            Ok(line) => writeln!(log, "{line}").expect("write to a string"),
            Err(error) => {
                let status = wait_or_kill(child, Duration::ZERO);
                panic!("no '{text}' ({error}); exit status: {status:?}; spiced's log:\n{log}");
            }
        }
    }
}

/// Starts `spiced` on one file dataset, whose file a named pipe replaces once the
/// log contains `replace_after`, or before the start without it. Expects a clean
/// exit after a SIGTERM sent while the dataset is opening the pipe.
fn exits_while_opening_a_pipe(acceleration: &str, replace_after: Option<&str>) {
    let dir = tempfile::tempdir().expect("creates the spicepod directory");
    let file = dir.path().join("rows.csv");
    let pipe = dir.path().join("pipe");
    let made = Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .expect("run mkfifo");
    assert!(made.success(), "mkfifo: {made}");
    std::fs::write(&file, "id\n1\n").expect("writes the dataset's file");
    if replace_after.is_none() {
        std::fs::rename(&pipe, &file).expect("replaces the file by the pipe");
    }
    std::fs::write(
        dir.path().join("spicepod.yaml"),
        format!(
            "version: v1\nkind: Spicepod\nname: exit-with-blocking-work\ndatasets:\n  - from: file:{}\n    name: rows\n    params: {{ file_format: csv }}\n    acceleration: {acceleration}\n",
            file.display()
        ),
    )
    .expect("writes the spicepod");

    let mut child = Command::new(env!("CARGO_BIN_EXE_spiced"))
        // Each `spiced` claims its working directory as its instance directory.
        .current_dir(dir.path())
        .arg(dir.path())
        .args(["--http", &unused_local_addr().to_string()])
        .args(["--flight", &unused_local_addr().to_string()])
        .args(["--metrics", &unused_local_addr().to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start spiced");
    let (lines_tx, lines) = mpsc::channel();
    let stdout = child.stdout.take().expect("piped stdout");
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if lines_tx.send(line).is_err() {
                break;
            }
        }
    });

    let mut log = String::new();
    wait_for(&mut child, &lines, &mut log, "Dataset rows initializing");
    if let Some(text) = replace_after {
        wait_for(&mut child, &lines, &mut log, text);
        std::fs::rename(&pipe, &file).expect("replaces the file by the pipe");
    }
    // Nothing reports an open that blocks. If SIGTERM came before it, the last
    // assertion fails.
    std::thread::sleep(Duration::from_secs(3));

    let pid = i32::try_from(child.id()).expect("a pid fits in pid_t");
    // SAFETY: `kill` has no memory-safety preconditions; `pid` is our own child.
    let sent = unsafe { libc::kill(pid, libc::SIGTERM) };
    assert_eq!(
        sent,
        0,
        "send SIGTERM to spiced: {}",
        std::io::Error::last_os_error()
    );
    let status = wait_or_kill(&mut child, Duration::from_secs(20));
    for line in lines {
        writeln!(log, "{line}").expect("write to a string");
    }
    assert!(
        status.is_some_and(|status| status.success()),
        "spiced must exit cleanly within 20 s of SIGTERM; exit status: {status:?}; its log:\n{log}"
    );
    assert!(
        log.contains("was still running"),
        "the log must say that blocking work was cut off:\n{log}"
    );
}

#[test]
fn sigterm_ends_spiced_while_a_dataset_is_loading() {
    exits_while_opening_a_pipe("{ enabled: false }", None);
}

/// Refreshes run on a Tokio runtime of their own.
#[test]
fn sigterm_ends_spiced_while_an_acceleration_is_refreshing() {
    exits_while_opening_a_pipe(
        "{ enabled: true, refresh_mode: full, refresh_check_interval: 1s }",
        Some("All components are loaded"),
    );
}
