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

use arrow::datatypes::DataType;
use datafusion::{
    datasource::listing::ListingTableUrl, error::DataFusionError, execution::SessionState,
};
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use object_store::path::{DELIMITER, Path};
use object_store::{ObjectMeta, ObjectStore};
use snafu::prelude::*;
use util::format_datafusion_error;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to list files when inferring data partitions: {}",
        format_datafusion_error(source)
    ))]
    ListAllFiles { source: DataFusionError },

    #[snafu(display("Inconsistent partition columns found across files: {sorted_diff:?}"))]
    MixedPartitionValues { sorted_diff: [Vec<String>; 2] },

    #[snafu(display("File path '{file_path}' is not under the expected prefix '{prefix}'"))]
    FileNotContainedInPrefix { prefix: Path, file_path: Path },

    #[snafu(display(
        "Failed to access the object store: {}",
        format_datafusion_error(source)
    ))]
    ObjectStore { source: DataFusionError },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Infer the partitioning at the given path prefix on the provided object store.
pub(crate) async fn infer_partitions_with_types_prefix(
    state: &SessionState,
    table_path_prefix: &ListingTableUrl,
    file_extension: &str,
) -> Result<Vec<(String, DataType)>> {
    let store = state
        .runtime_env()
        .object_store(table_path_prefix)
        .context(ObjectStoreSnafu)?;
    let files = list_max_10_files(state, table_path_prefix, &store, file_extension).await?;

    infer_partitions_with_types_from_files(table_path_prefix, &files)
}

/// Infer the partitioning from a given list of files and a common prefix.
pub(crate) fn infer_partitions_with_types_from_files(
    table_path_prefix: &ListingTableUrl,
    files: &[ObjectMeta],
) -> Result<Vec<(String, DataType)>> {
    Ok(infer_partitions(table_path_prefix, files)?
        .into_iter()
        .map(|col_name| (col_name, DataType::Utf8))
        .collect::<Vec<_>>())
}

/// Infer the partitioning from one file's `key=value` parent directories under `table_path_prefix`.
///
/// Returns `None` if the file is not under the prefix, sits directly in it, or has a parent
/// directory that is not `key=value`. Such a file does not show the partition layout.
pub(crate) fn infer_partitions_with_types_from_hive_file(
    table_path_prefix: &ListingTableUrl,
    file: &ObjectMeta,
) -> Option<Vec<(String, DataType)>> {
    let mut path_parts = strip_prefix(table_path_prefix, &file.location)?.collect_vec();
    path_parts.pop(); // the file itself
    if path_parts.is_empty() {
        return None;
    }

    path_parts
        .into_iter()
        .map(|part| match part.split_once('=') {
            Some((key, _)) if !key.is_empty() => Some((key.to_string(), DataType::Utf8)),
            _ => None,
        })
        .collect()
}

/// Infer the partitioning from the `key=value` parent directories of a file outside
/// `table_path_prefix`, such as a `schema_source_path` sample kept in the data's layout.
///
/// Returns `None` if the file is under the prefix, has no `key=value` parent directory, or has
/// a `key=value` directory above a plain one, which leaves the layout ambiguous.
pub(crate) fn infer_partitions_with_types_from_sample_outside(
    table_path_prefix: &ListingTableUrl,
    file: &ObjectMeta,
) -> Option<Vec<(String, DataType)>> {
    if strip_prefix(table_path_prefix, &file.location).is_some() {
        return None;
    }
    let partition_column = |part: &str| match part.split_once('=') {
        Some((key, _)) if !key.is_empty() => Some((key.to_string(), DataType::Utf8)),
        _ => None,
    };
    let mut directories = file.location.as_ref().rsplit(DELIMITER).skip(1); // the file itself
    let mut partitions = directories
        .by_ref()
        .map_while(partition_column)
        .collect_vec();
    if partitions.is_empty() || directories.any(|part| part.contains('=')) {
        return None;
    }
    partitions.reverse();
    Some(partitions)
}

/// The log line for a dataset whose Hive partition columns come from its schema sample.
pub(crate) fn sample_partitions_message(
    dataset: &impl std::fmt::Display,
    partitions: &[(String, DataType)],
) -> String {
    format!(
        "Dataset '{dataset}' has no data files yet, so its Hive partition columns ({}) come from the folders of its `schema_source_path` file. Data files must use the same `key=value` layout; files outside it are not read.",
        partitions.iter().map(|(name, _)| name.as_str()).join(", ")
    )
}

async fn list_max_10_files(
    state: &SessionState,
    table_path: &ListingTableUrl,
    store: &dyn ObjectStore,
    file_extension: &str,
) -> Result<Vec<ObjectMeta>> {
    table_path
        .list_all_files(state, store, file_extension)
        .await
        .context(ListAllFilesSnafu)?
        .take(10)
        .try_collect()
        .await
        .context(ListAllFilesSnafu)
}

/// Infer the partitioning at the given path on the provided object store.
/// For performance reasons, it doesn't read all the files on disk
/// and therefore may fail to detect invalid partitioning.
///
/// Modified from: <https://github.com/apache/datafusion/blob/main/datafusion/core/src/datasource/listing/table.rs>
fn infer_partitions(
    table_path_prefix: &ListingTableUrl,
    files: &[ObjectMeta],
) -> Result<Vec<String>> {
    let stripped_path_parts = files.iter().map(|file| {
        Ok(strip_prefix(table_path_prefix, &file.location)
            .ok_or_else(|| {
                FileNotContainedInPrefixSnafu {
                    prefix: table_path_prefix.prefix().to_string(),
                    file_path: file.location.to_string(),
                }
                .build()
            })?
            .collect_vec())
    });

    let partition_keys = stripped_path_parts
        .map(|path_parts| {
            Ok(path_parts?
                .into_iter()
                .rev()
                .skip(1) // get parents only; skip the file itself
                .rev()
                .map(|s| s.split('=').take(1).collect())
                .collect_vec())
        })
        .collect::<Result<Vec<_>>>()?;

    match partition_keys.into_iter().all_equal_value() {
        Ok(v) => Ok(v),
        Err(None) => Ok(vec![]),
        Err(Some(diff)) => {
            let mut sorted_diff = [diff.0, diff.1];
            sorted_diff.sort();
            MixedPartitionValuesSnafu { sorted_diff }.fail()
        }
    }
}

/// Strips the prefix of this [`ListingTableUrl`] from the provided path, returning
/// an iterator of the remaining path segments
///
/// Modified from: <https://github.com/apache/datafusion/blob/main/datafusion/core/src/datasource/listing/url.rs>
fn strip_prefix<'a, 'b: 'a>(
    table_path: &'a ListingTableUrl,
    path: &'b Path,
) -> Option<impl Iterator<Item = &'b str> + 'a> {
    let mut stripped = path.as_ref().strip_prefix(table_path.prefix().as_ref())?;
    if !stripped.is_empty() && !table_path.prefix().as_ref().is_empty() {
        stripped = stripped.strip_prefix(DELIMITER)?;
    }
    Some(stripped.split_terminator(DELIMITER))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_object_meta(path: &str, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: object_store::path::Path::from(path),
            last_modified: chrono::Utc::now(),
            size,
            e_tag: None,
            version: None,
        }
    }

    #[test]
    fn test_infer_partitions_with_types_from_files() {
        let files = vec![
            create_test_object_meta("data/year=2023/month=01/file.parquet", 100),
            create_test_object_meta("data/year=2023/month=02/file.parquet", 100),
        ];

        let table_url =
            ListingTableUrl::parse("memory://bucket/data/").expect("Failed to parse table URL");
        println!("table_url.prefix(): {:?}", table_url.prefix());
        let result = infer_partitions_with_types_from_files(&table_url, &files)
            .expect("Failed to infer partitions");

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, "year");
        assert_eq!(result[1].0, "month");
        assert!(matches!(result[0].1, DataType::Utf8));
        assert!(matches!(result[1].1, DataType::Utf8));
    }

    #[test]
    fn test_infer_partitions_with_types_from_files_mixed_values() {
        let files = vec![
            create_test_object_meta("data/year=2023/month=01/file.parquet", 100),
            create_test_object_meta("data/year=2023/day=01/file.parquet", 100),
        ];

        let table_url =
            ListingTableUrl::parse("memory://bucket/data").expect("Failed to parse table URL");
        let result = infer_partitions_with_types_from_files(&table_url, &files);

        assert!(matches!(result, Err(Error::MixedPartitionValues { .. })));
    }

    #[test]
    fn test_infer_partitions_with_types_from_files_not_contained() {
        let files = vec![create_test_object_meta(
            "other/year=2023/month=01/file.parquet",
            100,
        )];

        let table_url =
            ListingTableUrl::parse("memory://bucket/data").expect("Failed to parse table URL");
        let result = infer_partitions_with_types_from_files(&table_url, &files);

        assert!(matches!(
            result,
            Err(Error::FileNotContainedInPrefix { .. })
        ));
    }

    #[test]
    fn test_infer_partitions_with_types_from_files_empty() {
        let files = vec![];
        let table_url = ListingTableUrl::parse("memory://data").expect("Failed to parse table URL");
        let result = infer_partitions_with_types_from_files(&table_url, &files)
            .expect("Expected empty partitions");
        assert_eq!(result, [] as [(String, DataType); 0]);
    }

    #[test]
    fn test_infer_partitions_with_types_from_hive_file() {
        let table_url =
            ListingTableUrl::parse("memory://bucket/data/").expect("Failed to parse table URL");
        let file = create_test_object_meta("data/year=2023/month=01/file.parquet", 100);

        let result = infer_partitions_with_types_from_hive_file(&table_url, &file)
            .expect("a file in key=value directories gives its partitions");

        assert_eq!(
            result,
            vec![
                ("year".to_string(), DataType::Utf8),
                ("month".to_string(), DataType::Utf8)
            ]
        );
    }

    #[test]
    fn test_infer_partitions_with_types_from_sample_outside() {
        let table_url =
            ListingTableUrl::parse("memory://bucket/data/").expect("Failed to parse table URL");
        let utf8 = |name: &str| (name.to_string(), DataType::Utf8);
        for (path, expected) in [
            (
                "schema-samples/events/year=2026/month=12/day=01/sample.jsonl.gz",
                Some(vec![utf8("year"), utf8("month"), utf8("day")]),
            ),
            // A `key=value` directory above a plain one leaves the layout ambiguous.
            ("other/year=2026/samples/EventMonth=12/file.parquet", None),
            ("env=prod/samples/year=2026/file.parquet", None),
            ("other/year=2026/samples/file.parquet", None),
            ("other/samples/key=value.parquet", None),
            ("other/year=2026/=x/file.parquet", None),
            ("sample.parquet", None),
            // Files under the table path are handled by the in-layout rule.
            ("data/year=2026/file.parquet", None),
        ] {
            let file = create_test_object_meta(path, 100);
            assert_eq!(
                infer_partitions_with_types_from_sample_outside(&table_url, &file),
                expected,
                "{path}"
            );
        }
    }

    #[test]
    fn test_sample_partitions_message() {
        let partitions = ["year", "month", "day"].map(|name| (name.to_string(), DataType::Utf8));
        assert_eq!(
            sample_partitions_message(&"events", &partitions),
            "Dataset 'events' has no data files yet, so its Hive partition columns (year, month, day) come from the folders of its `schema_source_path` file. Data files must use the same `key=value` layout; files outside it are not read."
        );
    }

    #[test]
    fn test_infer_partitions_with_types_from_hive_file_not_hive_layout() {
        let table_url =
            ListingTableUrl::parse("memory://bucket/data/").expect("Failed to parse table URL");

        for path in [
            "other/year=2023/file.parquet",
            "data/file.parquet",
            "data/_schema/file.parquet",
            "data/year=2023/_schema/file.parquet",
            "data/=2023/file.parquet",
        ] {
            let file = create_test_object_meta(path, 100);
            assert_eq!(
                infer_partitions_with_types_from_hive_file(&table_url, &file),
                None,
                "{path} does not show the partition layout"
            );
        }
    }

    #[test]
    fn test_strip_prefix() {
        let table_url =
            ListingTableUrl::parse("memory://bucket/data").expect("Failed to parse table URL");
        let path = object_store::path::Path::from("data/year=2023/month=01/file.parquet");

        let stripped = strip_prefix(&table_url, &path).expect("Failed to strip prefix");
        let parts: Vec<&str> = stripped.collect();

        assert_eq!(parts, vec!["year=2023", "month=01", "file.parquet"]);
    }

    #[test]
    fn test_strip_prefix_no_match() {
        let table_url =
            ListingTableUrl::parse("memory://data/path").expect("Failed to parse table URL");
        let path = object_store::path::Path::from("other/year=2023/month=01/file.parquet");

        let stripped = strip_prefix(&table_url, &path);
        assert!(stripped.is_none());
    }

    #[test]
    fn test_strip_prefix_empty() {
        let table_url =
            ListingTableUrl::parse("memory://bucket/data").expect("Failed to parse table URL");
        let path = object_store::path::Path::from("data");

        let stripped = strip_prefix(&table_url, &path).expect("Failed to strip prefix");
        assert_eq!(stripped.count(), 0);
    }
}
