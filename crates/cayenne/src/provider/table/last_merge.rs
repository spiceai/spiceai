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

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion_physical_plan::SendableRecordBatchStream;
use object_store::path::Path;
use parking_lot::Mutex;
use vortex_datafusion::VortexWriteObserver;

use super::CayenneTableProvider;
use crate::provider::Result;
use crate::provider::delta_encoding::WritePolicy;
use crate::provider::streaming::{ChunkCap, ChunkedSource};

/// Compressed sizes are known only after close. Track just the files of
/// this attempt, since a snapshot can also hold carried files.
#[derive(Debug, Default)]
struct Outputs(Mutex<Vec<(Path, u64)>>);

impl VortexWriteObserver for Outputs {
    fn batch_written(&self, _: &Path, _: u64, _: &RecordBatch) {}

    fn file_written(
        &self,
        path: &Path,
        size: u64,
        _: &vortex::file::Footer,
        _: Option<&[datafusion::scalar::ScalarValue]>,
        _: Option<u128>,
        _: Option<&str>,
    ) {
        self.0.lock().push((path.clone(), size));
    }
}

impl CayenneTableProvider {
    pub(super) async fn write_last_merge(
        &self,
        stream: SendableRecordBatchStream,
        snapshot: &str,
        policy: WritePolicy,
        rows: u64,
        files: u64,
        carried: &[super::JsonKeyColumn],
    ) -> Result<(u64, Vec<(Path, u64)>)> {
        let source = ChunkedSource::new(stream.schema(), stream);
        let outputs = Arc::new(Outputs::default());
        let mut written = 0_u64;
        for left in (1..=files.min(rows.max(1))).rev() {
            // Drain the final chunk to EOF, including any unexpected rows
            // or upstream error, so the pass's row check sees the whole stream.
            let cap = if left == 1 {
                usize::MAX
            } else {
                usize::try_from(rows.saturating_sub(written).div_ceil(left)).unwrap_or(usize::MAX)
            };
            let (n, _, _) = self
                .write_to_snapshot_with_schema(
                    Box::pin(source.next_chunk(ChunkCap::ExactRows(cap))),
                    self.context.target_file_size_bytes(),
                    snapshot,
                    1,
                    None,
                    WritePolicy {
                        single_file: true,
                        ..policy
                    },
                    None,
                    Some(Arc::clone(&outputs) as Arc<dyn VortexWriteObserver>),
                    self.subset_merge_schema(),
                    carried,
                )
                .await?;
            written = written.saturating_add(n);
        }
        let files = std::mem::take(&mut *outputs.0.lock());
        Ok((written, files))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryLimit};

    #[test]
    fn last_merge_fits_the_compaction_pool() {
        // Even at the CDC query budget floor, the default carve is 20% of half the host.
        let bytes = 48_usize * 1024 * 1024 * 1024 / 2 / 5;
        let pool = GreedyMemoryPool::new(bytes);
        let runs = util::stream_utils::max_merge_runs(&pool);
        assert_eq!(runs, 307);
        assert_eq!(
            runs.min(crate::provider::sorted_runs::MAX_REWRITE_SORTED_RUNS),
            256
        );
        assert_eq!(
            super::super::protected_merge_input_budget_for_pool(&MemoryLimit::Finite(bytes)),
            Some(4 * bytes as u64)
        );
    }
}
