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

//! `local`: the data directory read directly from local disk, under the same
//! memory caches. The reference a disk cache aims for; it never touches the
//! remote store, whichever backend is configured.
//!
//! Parameters (default first):
//! - `page_cache=on|off`: `off` evicts the data directory from the OS page
//!   cache at open and reads through `F_NOCACHE` descriptors, so every read
//!   comes from the device (a working set larger than RAM). macOS only.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;

use super::{Arm, ArmContext, BuiltArm, NoCache, Params};
use crate::page_cache::{self, NoPageCacheLocal};

pub struct Local {
    page_cache: String,
}

impl Local {
    pub fn from_params(p: &mut Params) -> Result<Box<dyn Arm>> {
        Ok(Box::new(Self {
            page_cache: p.choice("page_cache", &["on", "off"])?,
        }))
    }
}

#[async_trait]
impl Arm for Local {
    fn name(&self) -> String {
        if self.page_cache == "on" {
            "local".to_string()
        } else {
            format!("local:page_cache={}", self.page_cache)
        }
    }

    fn params(&self) -> BTreeMap<String, String> {
        BTreeMap::from([("page_cache".to_string(), self.page_cache.clone())])
    }

    async fn build(&self, ctx: &ArmContext) -> Result<BuiltArm> {
        let fs = LocalFileSystem::new_with_prefix(&ctx.data_dir).with_context(|| {
            format!(
                "the local arm reads the data directory {}",
                ctx.data_dir.display()
            )
        })?;
        let store: Arc<dyn ObjectStore> = if self.page_cache == "off" {
            page_cache::ensure_supported()?;
            let dir = ctx.data_dir.clone();
            tokio::task::spawn_blocking(move || page_cache::evict_tree(&dir))
                .await?
                .with_context(|| {
                    format!("evicting {} from the page cache", ctx.data_dir.display())
                })?;
            Arc::new(NoPageCacheLocal(fs))
        } else {
            Arc::new(fs)
        };
        Ok(BuiltArm {
            setup_store: Arc::clone(&store),
            store,
            stats: Arc::new(NoCache),
            reader_depth: None,
        })
    }
}
