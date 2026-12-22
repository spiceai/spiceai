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

//! Cayenne DDL and DML for a cluster scheduler: statements are applied to the
//! scheduler's catalog and forwarded to the executors.

pub mod dml_planner;
pub mod handler;
pub mod physical_plans;

pub use dml_planner::DistributedCayenneDmlHandler;
pub use handler::DistributedCayenneDdlHandler;

use cayenne::catalog_provider::CayenneCatalogProvider;
use datafusion::catalog::CatalogProvider;

pub fn get_cayenne_provider(provider: &dyn CatalogProvider) -> Option<&CayenneCatalogProvider> {
    cayenne::ddl::get_cayenne_provider(provider)
}
