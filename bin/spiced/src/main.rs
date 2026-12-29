/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

// Larger async fns (`spiced::run`) overflow the default type-layout query depth
// under the full feature set; raise the recursion limit for layout computation.
#![recursion_limit = "256"]

#[cfg(feature = "dial9")]
mod dial9_recording;

use std::mem::size_of;
use std::time::{Duration, Instant};

// Spice runtime requires at least 64-bit pointer size (8 bytes).
// This compile-time assertion prevents building on 32-bit platforms.
const _: () = assert!(
    size_of::<usize>() >= 8,
    "Spice runtime requires a 64-bit platform (usize must be at least 8 bytes)"
);

use opentelemetry::global;
use rustls::crypto::{self, CryptoProvider};
use telemetry::noop::NoopMeterProvider;
use tokio::runtime::Runtime;
use util::in_tracing_context;

#[cfg(feature = "alloc-jemalloc")]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(feature = "alloc-mimalloc")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "alloc-system")]
#[global_allocator]
static ALLOC: std::alloc::System = std::alloc::System;

// snmalloc is the default allocator if no other allocator is selected
#[cfg(not(any(
    feature = "alloc-jemalloc",
    feature = "alloc-mimalloc",
    feature = "alloc-system"
)))]
#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

// Function to determine the allocator name at compile time
const fn get_allocator_name() -> Option<&'static str> {
    if cfg!(feature = "alloc-jemalloc-profiling") {
        Some("jemalloc-profiling")
    } else if cfg!(feature = "alloc-jemalloc") {
        Some("jemalloc")
    } else if cfg!(feature = "alloc-mimalloc") {
        Some("mimalloc")
    } else if cfg!(feature = "alloc-system") {
        Some("system")
    } else {
        None
    }
}

/// The line every run opens with: it names the build every later line came from,
/// plus the allocator when one was compiled in over the default.
fn log_startup_banner() {
    if let Some(allocator_name) = get_allocator_name() {
        tracing::info!(
            "Starting runtime {version} (allocator: {allocator_name})",
            version = get_version_string(),
        );
    } else {
        tracing::info!("Starting runtime {version}", version = get_version_string());
    }
}

fn main() {
    // Before anything else, so a fault during startup is still reported. A native
    // crash is not a panic: without this the process dies silently with exit 139.
    // Attaching runs before the banner but reports after it, so the banner stays the
    // first line of the log. The version goes in so a report names the build that
    // produced it, without the commit, which a crash report has as a field of its own.
    let crash_reporting = spiced::crash_handler::install(&version_without_commit());

    // `spice run` parses the arguments it starts this process with through the
    // same function, so both read them alike. Ending the parse here also drops
    // clap's parse state before startup: the enrollment key is left only in the
    // zeroizing `Args` value, which the Cloud Connect bootstrap removes
    // immediately.
    let args = spiced::try_parse_args(std::env::args_os()).unwrap_or_else(|err| err.exit());

    if args.version {
        println!("{}", get_version_string());
        return;
    }
    // Install the default AWS LC RS crypto provider for rusttls
    let _ = CryptoProvider::install_default(crypto::aws_lc_rs::default_provider());
    // jsonwebtoken panics on first use when Cargo feature unification enables
    // more than one of its crypto backends, so select one explicitly.
    let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();

    if args.repl {
        if let Err(err) = &crash_reporting {
            in_tracing_context(|| tracing::warn!("{err}"));
        }
        // The REPL is a Flight client, not the runtime: it sizes nothing, so it
        // keeps Tokio's own default runtime.
        let repl_runtime = match Runtime::new() {
            Ok(runtime) => runtime,
            Err(err) => {
                eprintln!("Unable to start Tokio runtime: {err}");
                std::process::exit(1);
            }
        };
        if let Err(e) = repl_runtime.block_on(repl::run(args.repl_config)) {
            eprintln!("SQL REPL Error: {e}");
        }
        return;
    }

    // Before the runtime opens a listener or an acceleration file, so every file
    // and connection it holds counts against the raised limit. Logged by `run`
    // once its subscriber, and the verbosity it is configured with, is installed.
    let open_file_limit = spiced::open_file_limit::raise();

    // Nothing may log before this: the banner dates the run and names the build, so
    // a line above it belongs to a build the reader cannot identify. Anything that
    // resolves earlier — the crash-handler attach above, the open file limit, the
    // spicepod, the CPU budget — reports here or later.
    in_tracing_context(|| {
        log_startup_banner();
        if let Err(err) = &crash_reporting {
            tracing::warn!("{err}");
        }
    });

    let runtime_failed = match load_and_run(args, open_file_limit) {
        Ok(()) => false,
        Err(err) => {
            in_tracing_context(|| {
                tracing::error!("{err}");
            });
            true
        }
    };

    // There is no global::shutdown_meter_provider, so we replace currently used meter provider with a noop one to clean up resources
    global::set_meter_provider(NoopMeterProvider::new());
    tracing::info!("Goodbye!");
    // Last, so the fatal error above and `Goodbye!` reach the OpenTelemetry
    // endpoint too: log export runs on its own runtime, which outlives the
    // query runtime that `load_and_run` has already dropped.
    spiced::otel_logs::shutdown();
    if runtime_failed {
        // Preserve startup and runtime failures in the process status observed
        // by the foreground launcher or supervisor.
        std::process::exit(1);
    }
}

/// Load the spicepod, resolve the CPU budget it configures, and only then build
/// the runtime that budget sizes.
///
/// The ordering is the point: `runtime.cpu.cores` lives in the spicepod, and the
/// budget sizes this runtime's own worker pool — so the spicepod has to be
/// parsed before the pool exists. It is loaded here on a throwaway
/// current-thread runtime and handed to `spiced::run`, so it is read exactly
/// once and all three configuration surfaces resolve through one path.
fn load_and_run(
    mut args: spiced::Args,
    open_file_limit: Option<spiced::open_file_limit::OpenFileLimit>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Claimed before anything this process does can be observed from outside
    // it: a second runtime in one instance directory must refuse before it
    // redeems an enrollment key, binds a listener, or dials the gateway. Held
    // for the rest of the process — the kernel releases it on exit, including a
    // crash — so it stays alive across `spiced::run` below.
    //
    // Inside the temporary subscriber, not beside it: claiming reports its own
    // degradation, and the global subscriber does not exist until `spiced::run`
    // installs one — so a warning emitted outside this context would be
    // dropped on the floor.
    let _instance = match in_tracing_context(spiced::claim_instance_directory) {
        Ok(claim) => claim,
        Err(message) => {
            in_tracing_context(|| tracing::error!("{message}"));
            std::process::exit(1);
        }
    };
    // One temporary subscriber for the whole window before `spiced::run` installs the
    // global one, so every line the spicepod load and the CPU budget emit — including
    // any added later — has somewhere to go. Both the bootstrap runtime and
    // `install_cpu_budget` run on this thread, which is what a thread-local default
    // covers. It ends here rather than wrapping `spiced::run`: a thread-local default
    // outranks the global subscriber, and would shadow it for the rest of the process.
    let app_bundle = in_tracing_context(|| {
        let bootstrap = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // The Cloud Connect state directory is checked, and state an earlier
        // version kept in the config directory moved into it, before anything
        // reads or writes it: the bootstrap below and the deployment read in
        // `build_app` both do.
        if let Err(err) = bootstrap.block_on(spiced::cloud_connect_prepare_state(&args)) {
            tracing::error!("{err}");
            std::process::exit(1);
        }
        // Cloud Connect `--token` bootstrap: enrollment must be durable
        // before the runtime is built, any listener binds, or readiness is
        // reachable — so it runs first, on the throwaway runtime. A terminal
        // enrollment failure exits 1 with nothing bound and no identity
        // persisted; retryable failures were already retried for up to the
        // headless budget inside the call.
        if let Err(err) = bootstrap.block_on(spiced::cloud_connect_bootstrap(&mut args)) {
            tracing::error!("{err}");
            std::process::exit(1);
        }
        let app_bundle = bootstrap.block_on(spiced::build_app(&args))?;
        drop(bootstrap);

        spiced::install_cpu_budget(&args, app_bundle.app.as_deref())?;
        Ok::<_, Box<dyn std::error::Error>>(app_bundle)
    })?;

    let main_worker_threads = cpu_budget::cpu_budget().main_runtime_worker_threads();
    #[cfg(not(feature = "dial9"))]
    let tokio_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(main_worker_threads)
        .enable_all()
        .build()?;
    #[cfg(feature = "dial9")]
    let (recorder, tokio_runtime) = dial9_recording::start(main_worker_threads)?;
    let result = tokio_runtime.block_on(spiced::run(args, app_bundle, open_file_limit));
    // However the run ended: a request, a cache or a load can hold a model past the runtime that
    // served it, as when a second signal cuts the shutdown short.
    spiced::unload_models();
    stop_runtime(tokio_runtime);
    #[cfg(feature = "dial9")]
    dial9_recording::finish(recorder);
    result?;
    Ok(())
}

/// How long the exit waits for blocking work that is still running once the
/// shutdown is done.
const BLOCKING_WORK_EXIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Stops the main runtime and, with it, the dedicated ones that
/// [`spiced::run`] leaves to it. Blocking work, such as a DNS lookup, cannot be
/// cancelled and can wait for as long as whatever it waits for stays silent, so
/// what still runs after [`BLOCKING_WORK_EXIT_TIMEOUT`] ends with the process.
fn stop_runtime(runtime: Runtime) {
    let started = Instant::now();
    runtime.shutdown_timeout(BLOCKING_WORK_EXIT_TIMEOUT);
    let waited = started.elapsed();
    if waited >= BLOCKING_WORK_EXIT_TIMEOUT {
        tracing::warn!(
            "Blocking work, such as a DNS lookup or a file read, was still running {:.1}s after the shutdown was done; exiting without waiting for it",
            waited.as_secs_f64()
        );
    }
}

/// The version `--version` prints and every run opens with, naming the commit it
/// was built from: `v2.5.0+models (6c9b6e4a7e)`.
fn get_version_string() -> String {
    format!("{} ({})", version_without_commit(), env!("GIT_COMMIT_HASH"))
}

/// The semver version of this build, without the commit: `v2.5.0+models`, or
/// `v2.5.0-unstable-dev+models` for a `dev` build.
fn version_without_commit() -> String {
    let dev = if cfg!(feature = "dev") { "-dev" } else { "" };
    format!("v{}{dev}{}", env!("CARGO_PKG_VERSION"), build_metadata())
}

/// Build metadata conforming to <https://semver.org/#spec-item-10>
///
/// Build metadata is always known at compile time, so return a string literal.
const fn build_metadata() -> &'static str {
    match (
        cfg!(feature = "models"),
        cfg!(feature = "metal"),
        cfg!(feature = "cuda"),
    ) {
        (true, true, true) => "+models.metal.cuda",
        (true, true, false) => "+models.metal",
        (true, false, true) => "+models.cuda",
        (true, false, false) => "+models",
        _ => "",
    }
}
