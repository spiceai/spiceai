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

pub mod connector;
pub mod table;

#[cfg(feature = "elasticsearch")]
pub mod elasticsearch;

use std::sync::Arc;

use crate::dataconnector::DataConnector;

/// `connector` without the full-text index it adds to its tables, which leaves their schema
/// as it is.
pub(crate) fn without_full_text(connector: &Arc<dyn DataConnector>) -> &Arc<dyn DataConnector> {
    if let Some(full_text) = connector
        .as_any()
        .downcast_ref::<connector::FullTextConnector>()
    {
        return full_text.source();
    }
    #[cfg(feature = "elasticsearch")]
    if let Some(full_text) = connector
        .as_any()
        .downcast_ref::<elasticsearch::ElasticsearchFullTextConnector>()
    {
        return full_text.source();
    }
    connector
}
