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

//! The object-native Cayenne metastore's record format: typed actions in
//! Protocol Buffers, the dataset state, a deterministic `apply`, and the
//! checkpoint that encodes a state as one record.

pub mod data_files;
pub use data_files::{DataFiles, FilesBelow};
pub mod proto;
pub mod snapshots;
pub mod state;

pub use proto::{Action, ObjRef, Record, action::Kind};
pub use snapshots::{Manifest, SnapshotDelta};
pub use state::{ApplyError, DatasetState, Prepared, TableState};

pub mod checkpoint;
pub use checkpoint::{state_as_record, state_as_root};
pub mod pages;
pub use pages::{PageEncoder, state_as_root_pages};
