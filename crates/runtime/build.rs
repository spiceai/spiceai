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

fn main() {
    // The DuckLake integration tests load the installed libduckdb through
    // ADBC beside the bundled DuckDB, as `spiced` does: export nothing from
    // this package's test binaries on macOS, for the reason
    // `bin/spiced/build.rs` gives. A library links nothing itself, so this
    // reaches only those binaries.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg=-Wl,-exported_symbol,__mh_execute_header");
    }

    // The VCS SHA this runtime was built from, reported by `spice.runtime.build`.
    // `spiced`'s own build script sets the same variables for the binary, but the
    // runtime is a library and is not built with those set.
    let sha = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=GIT_COMMIT_SHA={sha}");
}

/// Output of `git` with these arguments, or `None` outside a git checkout.
fn git(args: &[&str]) -> Option<String> {
    std::process::Command::new("git")
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|out| !out.is_empty())
}
