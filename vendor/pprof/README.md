# pprof 0.15.0 for the diagnostic image

Based on [tikv/pprof-rs at c2d6e7b](https://github.com/tikv/pprof-rs/tree/c2d6e7b9aa0abf405fcd435d949e6502771fbce0), Apache-2.0. Only the Linux and macOS sampler and unresolved report are included.

Upstream calls `Backtrace::new()` in the guard builder, which loads symbols even for an unresolved report. It also substitutes pthread IDs for names on macOS. This copy warms up with `new_unresolved()`, reads names on both platforms and starts stacks at the interrupted instruction without symbol lookup.

The collector groups by thread name and up to 48 raw instruction pointers. Its fixed-size records contain no pointers into live objects or uninitialized padding when spilled to a temporary file. The guard releases the collector between windows. Timer setup and collection errors propagate to the sampler.

Run `cargo run -p runtime-async --example cpu_profile` to check two windows with named workers.
