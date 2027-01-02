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

use std::collections::BTreeMap;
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
/// CPU time of reading and aggregating a byte of a column, before compression.
const PER_BYTE_NANOS: f64 = 1.0;
/// CPU time of a byte of a column that the scan only filters by.
const PER_FILTERED_BYTE_NANOS: f64 = 0.3;

/// About how much sooner `servers` servers end the scans of data files in `plan`
/// than one that has the files in its cache, each with a core for each partition
/// of `plan` or of a scan in it. A file is read by one server.
pub(super) fn time_saved(plan: &Arc<dyn ExecutionPlan>, servers: usize) -> Result<Duration> {
    let (mut files, mut nanos) = (0.0, 0.0);
    let mut cores = plan.output_partitioning().partition_count().max(1);
    plan.apply(|node| {
        if let Some((config, source)) = vortex_scan(node) {
            cores = cores.max(node.output_partitioning().partition_count());
            let columns = columns_read(source);
            for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                let share = share_of_file(file);
                files += share;
                nanos += share * (PER_FILE_NANOS + read_nanos(file, &columns));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let alone = Duration::try_from_secs_f64(nanos / as_f64(cores) / 1e9).unwrap_or(Duration::MAX);
    let saved = saved_of(alone, files, servers);
    tracing::debug!(
        "Reading {files:.1} data files on {cores} cores takes about {alone:?}, and {saved:?} less on {servers} instances"
    );
    Ok(saved)
}

/// What `servers` servers save of the time `alone`, each reading whole files.
fn saved_of(alone: Duration, files: f64, servers: usize) -> Duration {
    alone.mul_f64(1.0 - 1.0 / as_f64(servers).min(files.round()).max(1.0))
}

/// The columns `source` returns or filters by, by their place in the table, and
/// what a byte of each costs.
fn columns_read(source: &dyn FileSource) -> Vec<(usize, f64)> {
    let mut columns: BTreeMap<usize, f64> = source
        .filter()
        .iter()
        .flat_map(collect_columns)
        .map(|column| (column.index(), PER_FILTERED_BYTE_NANOS))
        .collect();
    columns.extend(
        source
            .projection()
            .into_iter()
            .flat_map(ProjectionExprs::column_indices)
            .map(|column| (column, PER_BYTE_NANOS)),
    );
    columns.into_iter().collect()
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

/// CPU time of reading `columns` of `file`: of their bytes, or of the file's when
/// they are not known.
fn read_nanos(file: &PartitionedFile, columns: &[(usize, f64)]) -> f64 {
    file.statistics
        .as_ref()
        .and_then(|statistics| {
            columns
                .iter()
                .map(|(column, byte_nanos)| {
                    let column = statistics.column_statistics.get(*column)?;
                    Some(as_f64(*column.byte_size.get_value()?) * byte_nanos)
                })
                .sum::<Option<f64>>()
        })
        .unwrap_or_else(|| as_f64(file.object_meta.size) * PER_BYTE_NANOS)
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
    fn no_more_servers_save_time_than_there_are_files() {
        let saved = |files, servers| saved_of(Duration::from_secs(12), files, servers).as_secs();
        assert_eq!(saved(0.0, 3), 0);
        assert_eq!(saved(1.0, 3), 0);
        assert_eq!(saved(2.0, 3), 6);
        assert_eq!(saved(20.0, 3), 8);
    }

    #[test]
    fn a_file_costs_the_columns_read_of_the_range_read() {
        let sized = |bytes| ColumnStatistics {
            byte_size: Precision::Exact(bytes),
            ..ColumnStatistics::new_unknown()
        };
        let mut file = PartitionedFile::new("a.vortex", 1_000);
        let costs = |file: &PartitionedFile, columns: &[(usize, f64)], nanos: f64| {
            assert!((read_nanos(file, columns) - nanos).abs() < 1e-9);
        };
        costs(&file, &[(0, 1.0)], 1_000.0);
        file.statistics = Some(Arc::new(Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![sized(80), sized(5_000), ColumnStatistics::new_unknown()],
        }));
        costs(&file, &[(0, 1.0)], 80.0);
        costs(&file, &[(0, 1.0), (1, 0.5)], 2_580.0);
        costs(&file, &[(0, 0.5), (2, 1.0)], 1_000.0);
        let half = file.with_range(500, 1_000);
        assert!((share_of_file(&half) - 0.5).abs() < f64::EPSILON);
    }
}
