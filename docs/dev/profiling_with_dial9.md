# Profiling Tokio runtimes with dial9

[dial9](https://github.com/dial9-rs/dial9) records every poll, wake, and worker park of a Tokio runtime. Use it to find tasks that hold a worker for a long time, tasks that wait in a run queue, and runtimes that are saturated or idle.

It is a development tool. `spiced` contains it only when it is built with the `dial9` Cargo feature, which is off by default and in every release build and Docker image.

## Build

```bash
make build-spiced-dial9     # target/dial9/release/spiced
```

The target adds two things to a normal release build:

- the `dial9` feature of `bin/spiced`;
- the compiler flags in `bin/spiced/.cargo/dial9.toml`: `--cfg tokio_unstable`, and frame pointers on Linux. A build of the feature without `tokio_unstable` refuses to record, because the trace would miss most tasks.

The flags change every crate's fingerprint, so the build has its own target directory, and the first one compiles everything. `SPICED_CUSTOM_FEATURES` and `RUST_PROFILE` work as they do for `make build-spiced`. Unset `RUSTFLAGS`, which would replace the flags from the config files.

## Record

```bash
DIAL9_ENABLED=true \
DIAL9_RUNTIME_NAME=main \
DIAL9_TRACE_DIR=/var/tmp/dial9 \
DIAL9_MAX_DISK_USAGE_MB=4096 \
DIAL9_GC_DEAD_NAMESPACES=false \
target/dial9/release/spiced
```

`spiced` logs `Recording Tokio runtimes with dial9`. Stop it with SIGINT or SIGTERM so it writes the last segment; a killed process loses it.

| Variable | Default | Use |
| --- | --- | --- |
| `DIAL9_ENABLED` | `false` | Records only when `true`. |
| `DIAL9_TRACE_DIR` | `/tmp/dial9-traces` | Each process writes to its own `<boot id>` subdirectory. |
| `DIAL9_GC_DEAD_NAMESPACES` | `true` | At startup, deletes the traces that exited processes left in the trace directory. Set `false` to keep earlier runs, or when several processes share the directory. |
| `DIAL9_MAX_DISK_USAGE_MB` | `1024` | Oldest segments are deleted beyond this. A busy `spiced` writes about 1 MB/s, so size it for the run. |
| `DIAL9_RUNTIME_NAME` | none | Names the main runtime. Without it, the analyzer shows `<unmapped>`. |
| `DIAL9_CPU_PROFILE_ENABLED` | `true` on Linux | Samples stacks, which shows what ran inside a long poll. Not available elsewhere. |

The [dial9 documentation](https://docs.rs/dial9/0.5.12/dial9/fn.recorder_from_env.html) lists the rest.

The trace covers the main runtime and every `ManagedTokioRuntime`, under its thread name (`cpu` for the DataFusion runtime). Runtimes built directly with `tokio::runtime::Builder`, such as the OpenTelemetry log exporter's, are not recorded.

## Analyze

```bash
node tools/dial9/rt_breakdown.js /var/tmp/dial9/<boot id>
```

The script needs Node.js and no packages. It reads the trace with the parser from the dial9 version in `Cargo.lock`, and prints:

- per runtime: utilization, polls, and the delay from wake to poll;
- per spawn location: how task lifetime splits into running, queued, and idle;
- per runtime and spawn location: busy time, longest poll, and total delay.

`--long '*' --long-ms 50` lists each poll of at least 50 ms. `--from-s` and `--to-s` select a time window, and `--every N` reads every Nth segment of a large trace. With `--every`, polls that cross into a skipped segment are left out.

For a timeline, run `cargo install dial9 --features cli` and `dial9 serve --local-dir <trace dir>`. Read a trace file locally rather than uploading it to a hosted viewer: it contains source paths and task names.

## Reading the numbers

- Compare only runs of the same dial9 binary. Its flags change how Tokio and every other crate compile, so its throughput and latency do not stand for a release build's, even with recording off.
- Running and busy time are the wall time of polls. A thread that the operating system deschedules during a poll still counts as running. A poll that calls `block_in_place` counts only until its worker moves on; the script says how many did.
