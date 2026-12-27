# Contribution Guidelines

Thank you for your interest in Spice.ai!

This project welcomes contributions and suggestions.

Contributions come in many forms: submitting issues, writing code, participating in discussions and community calls.

This document provides the guidelines for how to contribute to the Spice.ai project.

## Issues

This section describes the guidelines for submitting issues

### Issue Types

There are 4 types of issues:

- Issue/Bug: You've found a bug with the code, and want to report it, or create an issue to track the bug.
- Issue/Discussion: You have something on your mind, which requires input from others in a discussion, before it eventually manifests as a proposal.
- Issue/Proposal: Used for items that propose a new idea or functionality. This allows feedback from others before code is written.
- Issue/Question: Use this issue type, if you need help or have a question.

### Before You File

Before you file an issue, make sure you've checked the following:

1. Check for existing issues
   - Before you create a new issue, please do a search in [open issues](https://github.com/spiceai/spiceai/issues) to see if the issue or feature request has already been filed.
   - If you find your issue already exists, make relevant comments and add your [reaction](https://github.com/blog/2119-add-reaction-to-pull-requests-issues-and-comments). Use a reaction:
     - 👍 up-vote
     - 👎 down-vote
1. For bugs
   - You have as much data as possible. This usually comes in the form of logs and/or stacktraces. Screenshots or screen recordings of the buggy behavior are very helpful.

## Contributing to Spice.ai

This section describes the guidelines for contributing code / docs to Spice.ai.

### Follow principles and guidelines

- [Principles](/docs/PRINCIPLES.md)
- [Style Guide](/docs/dev/style_guide.md)
- [Error Handling](/docs/dev/error_handling.md)
- [Metrics Naming](/docs/dev/metrics.md)
- [Profiling Tokio runtimes with dial9](/docs/dev/profiling_with_dial9.md)
- [Fork Patches and Their Guards](/docs/dev/fork_patches.md) — read before moving a `spiceai/*` fork pin

### Pull Requests

All contributions come through pull requests. To submit a proposed change, we recommend following this workflow:

1. Make sure there's an issue (bug or proposal) raised, which sets the expectations for the contribution you are about to make.
1. Fork the repo and create a new branch
1. Create your change
   - Code changes require tests
1. Update relevant documentation for the change
1. Commit and push your branch
1. Run `make signoff` to attest your change — it skips Rust lint/build/tests when the branch has no Rust-affecting files (`.rs`, Cargo/toolchain config), otherwise target-lints changed crates then full lint + unit tests, and records a sign-off on the exact commit you pushed (or `make signoff-remote` to run the same checks on a self-hosted GitHub Actions runner; see [CI Sign-off](/docs/dev/ci_signoff.md))
1. Open a PR. A single **Attestation** check validates your sign-off; that plus a review is what adds the PR to the merge queue, where the full test suite runs as the required gate
1. A maintainer of the project will be assigned, and you can expect a review within a few days

### Use work-in-progress PRs for early feedback

A good way to communicate before investing too much time is to create a "Work-in-progress" PR and share it with your reviewers. The standard way of doing this is to add a "[WIP]" prefix in your PR's title and assign the **do-not-merge** label. This will let people looking at your PR know that it is not well baked yet.

## Security Vulnerability Reporting

Spice.ai takes security and our users' trust very seriously. If you believe you have found a security issue in any of our open source projects, please responsibly disclose it by contacting security@spice.ai.

### Use of Third-party code

- Third-party code must include licenses.

## Building

`spiceai` consists of two main binaries. `spiced` is the runtime daemon written in Rust.
`spice` is the command line interface for end users, also written in Rust. All targets can
be built from Makefiles.

### Setting up your development environment

#### MacOS

```bash
# Install Xcode Command Line Tools
xcode-select --install

# Install Homebrew
# Note: Be sure to follow the steps in the Homebrew installation output to add Homebrew to your PATH.
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Install dependencies
brew install rust

# CMake and Protobuf are required by several components (gRPC/Flight, Databricks, and other connectors)
brew install cmake
brew install protobuf

# Clone SpiceAI OSS Repo
git clone https://github.com/spiceai/spiceai.git
cd spiceai

# Build and install OSS project in release mode
make install

# Build and install OSS project in dev mode
make install-dev

# Also you can specify specific features
SPICED_CUSTOM_FEATURES="postgres mysql" make install

# Run the following to temporarily add spice to your PATH.
# Add it to the end of your .bashrc or .zshrc to permanently add spice to your PATH.
export PATH="$PATH:$HOME/.spice/bin"

# Initialize and run a test app to ensure everything is working
cd ../
spice init test-app
cd test-app
spice run
```

#### Linux (Ubuntu)

```bash
# Install system dependencies
sudo apt update
sudo apt install build-essential curl openssl libssl-dev pkg-config protobuf-compiler cmake

# On arm64 (aarch64) also install clang and lld — the build uses the clang/lld
# linker for aarch64 targets (see .cargo/config.toml), and omitting them fails
# with `clang: error: invalid linker name in argument '-fuse-ld=lld'`.
# See docs/DISTRIBUTIONS.md ("Linux arm64 Notes") for details.
sudo apt install clang lld

# Install Rust
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y # install unattended
source $HOME/.cargo/env

# Clone SpiceAI OSS Repo
git clone https://github.com/spiceai/spiceai.git
cd spiceai

# Build and install OSS project in release mode
make install

# Build and install OSS project in dev mode
make install-dev

# Also you can specify specific features
SPICED_CUSTOM_FEATURES="postgres mysql" make install

# Run the following to temporarily add spice to your PATH.
# Add it to the end of your .bashrc or .zshrc to permanently add spice to your PATH.
export PATH="$PATH:$HOME/.spice/bin"

# Initialize and run a test app to ensure everything is working
cd ../
spice init test-app
cd test-app
spice run
```

#### VSCode Configuration

To configure VSCode to automatically apply the rustfmt style on save and to run the same Clippy rules we enforce in CI, copy the checked-in template to your (gitignored) workspace settings:

```bash
cp .vscode/settings.json.template .vscode/settings.json
```

The template is the canonical editor config — if CI lint rules change in the `Makefile`, update the template alongside them.

By default, `rust-analyzer` will attempt to rebuild all dependencies when a change is made to a `cargo.toml` file. To prevent this and only rebuild what has changed, add the following in your User Settings JSON file, setting the value to your architecture:

```json
   "rust-analyzer.cargo.target": "aarch64-apple-darwin",
```

To see all valid values use `rustc --print target-list`.

### Build Options

`spiced` is the default-member of the [Cargo workspace crate](https://doc.rust-lang.org/cargo/reference/workspaces.html).
Its manifests should allow custom builds where heavy dependencies are optional.

Other workspace crates shouldn't include large features by default. This makes excluding features less error prone.
Alternatively, crates that depend on those workspace crates need to set `default-features = false`.

A capability is its own crate, not a feature of a library crate: `cfg(feature)` and `dep:` gates belong only in `spiced` and `spice`.
For example, to support a newly popular database called `newdb`, add a `crates/data-connectors/connector-newdb` crate, then gate it from `spiced` in `bin/spiced/Cargo.toml`:

```toml
[dependencies]
connector-newdb = { path = "../../crates/data-connectors/connector-newdb", optional = true }

[features]
newdb = ["connector-newdb"]
```

To ship it in default builds, also add `"newdb"` to the `default` feature list; leave it out for an opt-in connector. Link it in `bin/spiced/src/lib.rs`:

```rust
#[cfg(feature = "newdb")]
use connector_newdb as _;
```

Add the feature to the Makefile feature lists. [Adding a data connector](docs/EXTENSIBILITY.md#adding-a-data-connector) has the full steps.
To build `spiced` with only `newdb` and some other desired features:

```console
SPICED_CUSTOM_FEATURES="newdb postgres" make build-spiced
```

Ideally none or few unused code warnings should be emitted. If not, consider refactorings.

**Thank You!** - Your contributions to open source, large or small, make projects like this possible. Thank you for taking the time to contribute.
