# futures-util (spiceai vendored fork)

The combinators behind the `futures` crate.

## Why this is vendored

This is a local, minimally modified fork of [`futures-util`] **v0.3.32**
(upstream: <https://github.com/rust-lang/futures-rs>, directory `futures-util`), pulled into the
spiceai tree via `[patch.crates-io]` in the workspace root `Cargo.toml`, so that Spice, Vortex,
DataFusion and Ballista all use it.

It fixes a lost wake-up in `future::Shared`. Upstream, a clone can wait forever:

1. Clone A polls the inner future. The inner future is woken during that poll, which takes the
   wakers registered so far: only A's.
2. Clone B is polled before A's poll returns. It registers its waker, sees that A is polling, and
   returns `Pending`.
3. A's poll returns `Pending`, and A is dropped, or not polled again.

The wake-up is spent and nothing wakes B. In Spice, the partitions of a scan share the reads of a
Vortex file through `Shared`, and a satisfied `LIMIT` or a tightened `TopK` filter drops one
partition's reads while another waits for them, so the query could wait forever. The queries of a
Cayenne table share the build of its scan view the same way.

## What changed vs. upstream 0.3.32

`src/future/future/shared.rs`, at the places marked `Spice change`: a wake-up that arrives while a
clone polls the inner future sets the state to `POLLING_WOKEN`. If that poll returns `Pending`, the
polling clone wakes the clones that registered meanwhile, and one of them polls the inner future.
It does so under the `wakers` lock, together with the return to `IDLE`, so every clone either
registers in time to be woken or no longer sees that poll. Only a wake-up of the inner future sets
`POLLING_WOKEN`, so the clones cannot keep waking each other.

A clone that waits while the inner future panics is still not woken, as upstream.

The rest of `src` is byte-for-byte 0.3.32. `Cargo.toml` leaves out the benches, the dev-dependency
and four lints, and allows `deprecated`. `LICENSE-MIT` and `LICENSE-APACHE` are upstream's.

## When to drop it

Drop this directory and its `[patch.crates-io]` line at the first upstream release that fixes
`Shared`. 0.3.32 to 0.3.34 have the fault.

At every `futures-util` upgrade, including one another crate's requirement forces:

1. Read `Shared::poll` in the new release. If a wake-up during a poll that returns `Pending` still
   reaches only the clones registered before it, re-vendor that release and re-apply the change.
   Cargo ignores a patch whose version no longer satisfies the requirement, with only a warning
   that the patch was not used.
2. Run these tests, which fail if the change is lost. All have to pass without this directory before
   it is dropped:
   - `a_dropped_partition_does_not_strand_a_read_it_shares` in `vortex-datafusion`
   - `a_dropped_join_partition_does_not_strand_the_build_it_shares` in `runtime-datafusion`
   - `a_cancelled_query_does_not_strand_the_scan_view_build_it_shares` in `cayenne`

[`futures-util`]: https://crates.io/crates/futures-util
