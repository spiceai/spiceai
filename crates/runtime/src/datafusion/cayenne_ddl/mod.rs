/*
Copyright 2026, Spice AI, Inc.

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

//! Runtime-side questions about Cayenne catalogs, answered by the engine.

use datafusion::catalog::CatalogProvider;

pub fn is_cayenne_catalog(provider: &dyn CatalogProvider) -> bool {
    data_accelerator_api::is_engine_catalog(provider)
}
