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

// The cache runs on Unix only; elsewhere `NodeCache::open` returns
// `Error::UnsupportedPlatform`.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "test helpers fail the test on setup errors"
)]

mod block_store;

mod eviction;

mod mutations;

mod read_bytes;
mod read_path;
mod streaming;

mod tuning;

mod support;

mod write_through;
