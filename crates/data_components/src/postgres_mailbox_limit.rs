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

//! The byte limit of a shared `PostgreSQL` replication slot's member mailboxes.
//! Compiled without the `postgres` feature, because the runtime counts the limit
//! in its startup memory reservation whether or not the connector is built in.

use std::sync::LazyLock;

/// Ceiling on the estimated Arrow bytes one member's mailbox may hold across
/// every buffered envelope (`MemberMailbox::buffered_bytes`).
///
/// Two effects make an item count alone a poor memory bound. The eager hold
/// already puts tens of transactions in each queued envelope, so `max_items`
/// envelopes is tens of times more data than the one-transaction-per-envelope
/// shape it was sized for; and tail folding only ever targets the newest
/// unclaimed envelope, so a stalled sink fills each of `max_items` envelopes to
/// the row limit in turn. This budget bounds both, and is set to the same order
/// as the eager stage's natural footprint at measured transaction shapes rather
/// than to the accelerator's much larger `max_coalesced_bytes`. Raise it only
/// against evidence from `member_mailbox_coalesce_limited_total`.
const DEFAULT_MAX_MAILBOX_BYTES: usize = 32 * 1024 * 1024;
const MAX_MAX_MAILBOX_BYTES: usize = 8 * 1024 * 1024 * 1024;

static MAX_MAILBOX_BYTES: LazyLock<usize> = LazyLock::new(|| {
    env_usize_in_range(
        "SPICE_POSTGRES_CDC_MAX_MAILBOX_BYTES",
        DEFAULT_MAX_MAILBOX_BYTES,
        MAX_MAX_MAILBOX_BYTES,
    )
});

/// The estimated Arrow bytes at which one member's mailbox stops admitting: what one
/// dataset on a shared replication slot buffers upstream of its change sink, give or
/// take the last transaction admitted below the limit. The runtime counts it in the
/// memory it reserves for that dataset.
#[must_use]
pub fn member_mailbox_max_bytes() -> usize {
    *MAX_MAILBOX_BYTES
}

pub(crate) fn env_usize_in_range(name: &'static str, default: usize, max: usize) -> usize {
    let Ok(raw) = std::env::var(name) else {
        return default;
    };
    match raw.parse::<usize>() {
        Ok(value) if value > 0 && value <= max => value,
        _ => {
            tracing::warn!(
                environment_variable = name,
                value = %raw,
                default,
                max,
                "invalid shared Postgres CDC mailbox setting; using default"
            );
            default
        }
    }
}
