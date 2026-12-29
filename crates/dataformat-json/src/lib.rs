/*
Copyright 2025 The Spice.ai OSS Authors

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

mod doc_scan;
mod stream;
pub use stream::*;
mod unnest;
pub use unnest::*;

pub mod file_format;
pub mod limits;
pub mod source;

pub use file_format::*;

#[cfg(test)]
mod scan_tests;

#[cfg(test)]
mod probe_tests;
