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

//! `mem`: the remote store under Cayenne's memory caches only (the process
//! segment cache and the footer cache, which the runner installs for every
//! arm). What Cayenne does today.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use object_store::ObjectStore;

use super::{Arm, ArmContext, BuiltArm, NoCache, Params};

/// `reader_depth=0`: Vortex splits in flight per opened file; 0 keeps the
/// default (`Auto`, which resolves to one here). The control arm of ideas I2:
/// the reader's own depth raised, with no cache logic.
pub struct Mem {
    reader_depth: u64,
}

impl Mem {
    pub fn from_params(params: &mut Params) -> Result<Box<dyn Arm>> {
        Ok(Box::new(Self {
            reader_depth: params.u64("reader_depth", 0)?,
        }))
    }
}

#[async_trait]
impl Arm for Mem {
    fn name(&self) -> String {
        if self.reader_depth == 0 {
            "mem".to_string()
        } else {
            format!("mem:reader_depth={}", self.reader_depth)
        }
    }

    fn params(&self) -> BTreeMap<String, String> {
        BTreeMap::from([("reader_depth".to_string(), self.reader_depth.to_string())])
    }

    async fn build(&self, ctx: &ArmContext) -> Result<BuiltArm> {
        Ok(BuiltArm {
            store: Arc::clone(&ctx.remote) as Arc<dyn ObjectStore>,
            setup_store: Arc::clone(&ctx.raw_remote),
            stats: Arc::new(NoCache),
            background: None,
            query_hook: None,
            reader_depth: (self.reader_depth > 0).then(|| usize::try_from(self.reader_depth)).transpose()?,
        })
    }
}
