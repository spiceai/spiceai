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

//! What a scan of data files costs, from the files its plan names and the
//! columns it reads of them.

use std::sync::Arc;
use std::time::Duration;

use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::Result;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;

use super::file_aggregate_exec::vortex_scan;

/// CPU time of opening a data file, whatever is read of it.
const PER_FILE_NANOS: f64 = 3_000_000.0;
/// CPU time of reading, filtering and aggregating a byte of a column, before
/// compression.
const PER_BYTE_NANOS: f64 = 1.0;

/// About how long the scans of data files in `plan` take one server that has the
/// files in its cache, with a core for each partition of `plan` or of a scan in
/// it.
pub(super) fn scan_time(plan: &Arc<dyn ExecutionPlan>) -> Result<Duration> {
    let (mut files, mut bytes) = (0.0, 0.0);
    let mut cores = plan.output_partitioning().partition_count().max(1);
    plan.apply(|node| {
        if let Some((config, source)) = vortex_scan(node) {
            cores = cores.max(node.output_partitioning().partition_count());
            let columns = columns_read(source);
            for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                let share = share_of_file(file);
                files += share;
                bytes += share * bytes_of(file, &columns);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let nanos = (files * PER_FILE_NANOS + bytes * PER_BYTE_NANOS) / as_f64(cores);
    let time = Duration::try_from_secs_f64(nanos / 1e9).unwrap_or(Duration::MAX);
    tracing::debug!(
        "Reading {bytes:.0} bytes of {files:.1} data files on {cores} cores takes about {time:?}"
    );
    Ok(time)
}

/// The columns `source` returns or filters by, by their place in the table.
fn columns_read(source: &dyn FileSource) -> Vec<usize> {
    let mut columns: Vec<usize> = source
        .projection()
        .into_iter()
        .flat_map(ProjectionExprs::column_indices)
        .chain(
            source
                .filter()
                .iter()
                .flat_map(collect_columns)
                .map(|column| column.index()),
        )
        .collect();
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// The part of `file` that a scan split into byte ranges reads.
fn share_of_file(file: &PartitionedFile) -> f64 {
    let size = file.object_meta.size;
    match &file.range {
        Some(range) if size > 0 => {
            as_f64(range.end.saturating_sub(range.start).max(0)) / as_f64(size)
        }
        _ => 1.0,
    }
}

/// The bytes of `columns` in `file`, or its size when they are not known.
fn bytes_of(file: &PartitionedFile, columns: &[usize]) -> f64 {
    file.statistics
        .as_ref()
        .and_then(|statistics| {
            columns
                .iter()
                .map(|column| {
                    let column = statistics.column_statistics.get(*column)?;
                    column.byte_size.get_value().copied()
                })
                .sum::<Option<usize>>()
        })
        .map_or_else(|| as_f64(file.object_meta.size), as_f64)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "an estimate does not need every digit"
)]
fn as_f64(count: impl TryInto<u64>) -> f64 {
    count.try_into().unwrap_or_default() as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_common::stats::Precision;
    use datafusion_common::{ColumnStatistics, Statistics};

    #[test]
    fn a_file_costs_the_columns_read_of_the_range_read() {
        let sized = |bytes| ColumnStatistics {
            byte_size: Precision::Exact(bytes),
            ..ColumnStatistics::new_unknown()
        };
        let mut file = PartitionedFile::new("a.vortex", 1_000);
        assert!((bytes_of(&file, &[0]) - 1_000.0).abs() < f64::EPSILON);
        file.statistics = Some(Arc::new(Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![sized(80), sized(5_000), ColumnStatistics::new_unknown()],
        }));
        assert!((bytes_of(&file, &[0]) - 80.0).abs() < f64::EPSILON);
        assert!((bytes_of(&file, &[0, 1]) - 5_080.0).abs() < f64::EPSILON);
        assert!((bytes_of(&file, &[0, 2]) - 1_000.0).abs() < f64::EPSILON);
        let half = file.with_range(500, 1_000);
        assert!((share_of_file(&half) - 0.5).abs() < f64::EPSILON);
    }
}
