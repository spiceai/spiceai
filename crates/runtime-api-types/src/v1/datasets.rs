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

//! Dataset API types for `/v1/datasets` endpoint.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::status::{ComponentError, ComponentStatus};

/// Dataset information returned by the `/v1/datasets` endpoint.
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub struct DatasetInfo {
    /// The source where the dataset is located (e.g., `postgres:syncs`)
    pub from: String,

    /// The name of the dataset
    pub name: String,

    /// Whether replication is enabled for the dataset
    pub replication_enabled: bool,

    /// Whether acceleration is enabled for the dataset
    pub acceleration_enabled: bool,

    /// The current status of the dataset. Only included when `status=true` query parameter is specified.
    /// Possible values: `Initializing`, `Ready`, `Disabled`, `Error`, `Refreshing`, `ShuttingDown`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ComponentStatus>,

    /// An optional error type/code for the dataset status.
    /// Only populated when `status=true` and the dataset status is `Error`.
    /// Example:
    /// `{ "category": "dataset", "type": "auth", "code": "dataset.auth" }`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ComponentError>,

    /// An optional message explaining a dataset error or why a replicated dataset is still loading.
    /// Only populated when `status=true` and a message was recorded.
    /// This value is intended for user-visible display.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,

    /// When the dataset's last successful refresh completed (RFC 3339), read from its
    /// acceleration's checkpoint at startup unless the dataset creates snapshots or
    /// was restored from one. Those datasets report it once a refresh completes.
    /// Only included when `status=true`, for an accelerated dataset with a known
    /// refresh completion time.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_refresh: Option<String>,

    /// When the dataset's next scheduled refresh is due (RFC 3339). Interval schedules
    /// include jitter. Cron schedules initially report the next cron time, then the
    /// jittered start time once the event fires, if jitter applies. A pending or
    /// unsuccessful refresh retains its due time even after that time passes.
    /// Only included when `status=true`, for an accelerated dataset with a refresh
    /// schedule.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub next_refresh: Option<String>,

    /// The instance that writes the dataset's acceleration, by its instance ID
    /// (`SPICE_INSTANCE_ID`, which defaults to the host name). With several
    /// instances on one state location this is the one instance writing the
    /// dataset; otherwise it is this instance. Only included when
    /// `status=true`, for an accelerated dataset whose writer is known.
    /// On a replicated copy, this reports the instance's role and the original state location.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub writer: Option<String>,

    /// Custom properties for the dataset
    #[serde(skip_serializing_if = "HashMap::is_empty", default)]
    pub properties: HashMap<String, serde_json::Value>,
}
