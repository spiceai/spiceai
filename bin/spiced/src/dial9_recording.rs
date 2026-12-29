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

//! Records the main and dedicated Tokio runtimes with dial9 when `DIAL9_ENABLED=true`.
//! See `docs/dev/profiling_with_dial9.md`.

use std::{io, time::Duration};

use dial9::{Dial9Handle, Dial9HandleTokioExt, Recorder, TokioAttachOptions, TokioHooks};
use runtime_async::ThreadStartFn;
use tokio::runtime::{Builder, Runtime};
use util::in_tracing_context;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Build the main runtime, and record it and every later dedicated runtime when
/// `DIAL9_ENABLED=true`.
///
/// # Errors
///
/// Fails if a runtime cannot be built, or if recording is on in a build without
/// `--cfg tokio_unstable`, whose trace would miss most tasks.
pub fn start(
    main_worker_threads: usize,
) -> Result<(Recorder, Runtime), Box<dyn std::error::Error>> {
    in_tracing_context(|| {
        let (recorder, runtime) = dial9::recorder_from_env_with(|builder| {
            builder.worker_threads(main_worker_threads);
        })?;
        if recorder.handle().is_enabled() {
            if !cfg!(tokio_unstable) {
                return Err("Failed to record with dial9: this build lacks `--cfg tokio_unstable`. Build with `make build-spiced-dial9`".into());
            }
            recorder.install_global_handle()?;
            runtime_async::install_runtime_build_hook(build_recorded_runtime)?;
            tracing::info!("Recording Tokio runtimes with dial9");
        }
        Ok((recorder, runtime))
    })
}

/// Drop the main runtime, whose workers flush their events as they stop, then
/// write out the last trace segment.
pub fn finish(recorder: Recorder, runtime: Runtime) {
    drop(runtime);
    recorder.graceful_shutdown(DRAIN_TIMEOUT);
}

fn build_recorded_runtime(
    builder: Builder,
    thread_name: Option<&str>,
    on_thread_start: Option<ThreadStartFn>,
) -> io::Result<Runtime> {
    let mut hooks = TokioHooks::default();
    if let Some(on_thread_start) = on_thread_start {
        hooks.on_thread_start(on_thread_start);
    }
    Dial9Handle::current().attach_tokio_runtime(
        builder,
        TokioAttachOptions::builder()
            // Only the DataFusion CPU runtime is built without a thread name.
            .runtime_name(thread_name.unwrap_or("cpu"))
            .task_tracking_enabled(true)
            .tokio_hooks(hooks)
            .build(),
    )
}
