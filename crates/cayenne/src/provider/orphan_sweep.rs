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

//! The orphan sweep of a table in the object-native location: the one place a
//! listing of the table's data is used, and only to find garbage.
//!
//! The table's data is flat: its data files sit directly under the table's
//! directory (`<write_id>_<n>.vortex`), its deletion vectors under
//! `deletions/`, its metastore blobs (schema, statistics, NDV sketches, PK
//! index, cold files' statistics and bloom filters) under `blobs/`, a staged
//! write in `_staging/<id>/`, and the lookup index in
//! `_lookup_index/`, whose run files follow their own rule: the sweep retires
//! a run file no run is registered for only once a data file it covers is
//! gone, since a run's name is derived from the files it covers and the same
//! run built again reuses it. That reclaims the run files no index sync
//! reconsiders (a removed index's, an idle table's).
//!
//! The sweep deletes nothing itself. It retires what it finds, in one commit
//! of a `RetireFiles` record through the dataset's log, and the retirement
//! sweep deletes those objects after the retention, as it does every retired
//! file. The judgment that an object is unnamed comes from this process's view
//! of the table; the commit is what licenses acting on it. It goes through the
//! log's fenced publication, so an instance another has taken writing the
//! dataset over from, whose view predates the new writer's commits, is refused
//! and retires nothing, however its clock or lease deadline reads. An object a
//! commit makes live in the meantime is left out of the record.
//!
//! A listed object is retired only when all of these hold:
//!
//! - no committed entry of the table names it, live or retired: a flat data
//!   file or a blob by its key (the manifest rows of every snapshot, the
//!   state's blob references, and the retirement record, whose files belong to
//!   the retirement sweep until it forgets them), a deletion vector by its
//!   name;
//! - no write of this process still holds it ([`super::uncommitted_files`],
//!   and the blobs the metastore uploaded without its state and has not
//!   committed yet), whatever its age, so an upload or a commit still in flight
//!   keeps its files (a deletion vector is held from before its upload until a
//!   commit names it, its writer deletes it, or a commit drops it);
//! - it is older than the age floor, measured on the store's clock: its
//!   `last_modified` against the time the store stamped on the dataset's head
//!   when it was last written, never the writer's clock or the time in its
//!   name. An object stamped after the head is young, so an object no commit
//!   since names waits for the next commit or the next open.
//!
//! The sweep does not run while the table's state cannot be read (a commit whose
//! outcome is unknown stops the dataset's log until it reads its state back),
//! while its retirement record is not settled (a change applied but not
//! committed, or a transaction reserving the table),
//! while an earlier write of the table could not learn whether it committed, or
//! while a transaction across datasets is prepared on the table: a prepared
//! transaction names files its commit would add. A file is never adopted.
//!
//! The sweep runs when the table opens, so the objects a write that crashed or
//! was fenced left behind are reclaimed even if the table is never written
//! again, and then at most every [`ORPHAN_SWEEP_INTERVAL`], after a commit or on
//! the background maintenance tick. The retirement sweep deletes what it
//! retired in batched requests and counts it under `op="orphan_file_sweep"`.
//!
//! **Unfinished multipart uploads.** A write that stops mid-upload (a crash, a
//! kill, or a graceful shutdown whose bounded wait for the aborts of its
//! stopped writes runs out, see [`crate::dataset_storage::wait_for_open_uploads`])
//! leaves the parts it sent. They never become an object, so the
//! listing above does not show them, but they take storage. When the
//! location's store can list them ([`object_store_occ::UnfinishedUploads`]),
//! the sweep also aborts each unfinished upload under the table's directory
//! that the store dates older than the same floor and no write of this process
//! holds. It aborts them at once, with no commit: an abort can only make an
//! upload fail to complete, and a write commits a file only after its upload
//! has completed, so no committed file is ever lost to one. An abort that
//! reaches an upload a live writer will still complete makes that write fail
//! and retry, so only the instance that writes the table aborts, the floor
//! keeps a write's own uploads (which stay open until its commit) out of reach
//! of another instance for an hour, and this process's own writes are never
//! touched.

use std::time::Duration;

use chrono::{DateTime, Utc};

/// How old an unnamed object must be, on the store's clock, before the orphan
/// sweep retires it. Far above the longest upload and commit resolution a
/// writer takes; a write still in progress in this process is protected
/// whatever its age.
pub(crate) const ORPHAN_AGE_FLOOR: Duration = Duration::from_hours(1);

/// The least time between two orphan sweeps of one table.
pub(crate) const ORPHAN_SWEEP_INTERVAL: Duration = Duration::from_mins(15);

/// What one orphan sweep did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrphanSweep {
    /// Why the sweep did not run, when it did not.
    pub skipped: Option<&'static str>,
    /// Objects retired, by the keys the retirement record names them by: a
    /// data or staged file relative to the table's directory, a deletion vector
    /// relative to the data path (`<table>/deletions/<file>`). The retirement
    /// sweep deletes them after the retention.
    pub retired: Vec<String>,
    /// Lookup-index run files no run is registered for that were retired,
    /// because a data file they cover is gone, by their keys relative to the
    /// table's directory.
    pub retired_index_runs: Vec<String>,
    /// Full-text run objects no run is registered for that were retired,
    /// because no data file they cover is readable, by their keys relative to
    /// the table's directory: the runs of writes that never committed, such
    /// as an aborted compaction's.
    pub retired_full_text_orphans: Vec<String>,
    /// Registered full-text runs that were unregistered and retired, because
    /// no data file they cover is readable any more.
    pub retired_full_text_runs: Vec<String>,
    /// Unnamed objects kept because they are younger than the floor.
    pub kept_young: usize,
    /// Unnamed objects kept because a write in this process holds them.
    pub kept_in_flight: usize,
    /// Unfinished multipart uploads aborted. A count, not their keys: a sweep
    /// of a large backlog holds one page of the listing, not a key per abort.
    pub aborted_uploads: usize,
    /// Unfinished uploads kept because the store dates them younger than the
    /// floor.
    pub uploads_kept_young: usize,
    /// Unfinished uploads kept because a write in this process holds their key.
    pub uploads_kept_in_flight: usize,
    /// Why the unfinished uploads were not looked at, when they were not: the
    /// store cannot list them, this instance does not write the table, or the
    /// store refused the listing.
    pub uploads_skipped: Option<String>,
}

/// Where a listed object sits, relative to the table's prefix.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Placement<'a> {
    /// `<file>` directly under the table's directory: a data file of a flat
    /// table, keyed by its name.
    Flat { file: &'a str },
    /// `deletions/<file>.arrow`: a deletion vector of a flat table.
    Deletion { file: &'a str },
    /// `blobs/<file>`: a metastore blob of the table, keyed by `blobs/<file>`.
    Blob { file: &'a str },
    /// `_staging/<id>/<file>`: `snapshot` is `_staging/<id>`.
    Staging { snapshot: String, file: &'a str },
    /// Anything else: the lookup index's, another sweep's, or not a data file.
    Other,
}

/// Classifies a key under the table's prefix.
pub(crate) fn placement(relative: &str) -> Placement<'_> {
    let mut parts = relative.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(dir), ..) if dir == super::constants::LOOKUP_INDEX_DIR_NAME => Placement::Other,
        (Some(file), None, None, None)
            if !file.is_empty() && !file.starts_with('_') && !file.starts_with('.') =>
        {
            Placement::Flat { file }
        }
        (Some(dir), Some(file), None, None) if is_deletion_vector_file(dir, file) => {
            Placement::Deletion { file }
        }
        (Some(dir), Some(file), None, None)
            if dir == crate::metastore::BLOB_DIR && !file.is_empty() =>
        {
            Placement::Blob { file }
        }
        (Some(staging), Some(id), Some(file), None)
            if staging == super::constants::STAGING_DIR_NAME =>
        {
            Placement::Staging {
                snapshot: format!("{staging}/{id}"),
                file,
            }
        }
        _ => Placement::Other,
    }
}

fn is_deletion_vector_file(dir: &str, file: &str) -> bool {
    dir == super::delete::vector_io::DELETION_DIR_NAME
        && std::path::Path::new(file)
            .extension()
            .is_some_and(|extension| extension == "arrow")
}

/// The file name of a deletion vector at `relative` (a key under the dataset's
/// data path): `<snapshot>/deletions/<file>.arrow`.
pub(crate) fn deletion_vector_name(relative: &str) -> Option<&str> {
    let mut parts = relative.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(_), Some(dir), Some(file), None) if is_deletion_vector_file(dir, file) => Some(file),
        _ => None,
    }
}

/// How much of a table's storage the unfinished uploads of writes that stopped
/// mid-upload keep, and what to change: the message of the warning a failed
/// listing or abort logs.
pub(crate) fn unfinished_uploads_failure(
    table: &str,
    action: &str,
    error: &dyn std::fmt::Display,
) -> String {
    format!(
        "Failed to {action} the unfinished multipart uploads of dataset '{table}' in its state location, \
         so the parts of writes that stopped mid-upload keep using storage. \
         Allow this instance to list and abort multipart uploads in the location \
         (`s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload` on S3), or add a lifecycle rule \
         that aborts incomplete multipart uploads \
         (https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html). \
         Cause: {error}"
    )
}

/// Tables whose failed listing or abort was already logged at `warn` in this
/// process: a refusal (a missing permission) repeats on every sweep, and is
/// logged at `debug` after the first.
static WARNED_UNFINISHED_UPLOADS: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(Default::default);

/// Logs a failed listing or abort of `table`'s unfinished uploads.
pub(crate) fn warn_unfinished_uploads_failed(
    table: &str,
    action: &str,
    error: &dyn std::fmt::Display,
) {
    let message = unfinished_uploads_failure(table, action, error);
    if WARNED_UNFINISHED_UPLOADS.lock().insert(table.to_string()) {
        tracing::warn!("{message}");
    } else {
        tracing::debug!("{message}");
    }
}

/// Whether an unnamed object last modified at `last_modified` is old enough to
/// delete when the store's clock reads `store_now` (the time it stamped on the
/// dataset's head). An object stamped after `store_now` (clock steps, a write
/// after the head's) is young.
pub(crate) fn older_than_floor(
    last_modified: DateTime<Utc>,
    store_now: DateTime<Utc>,
    floor: Duration,
) -> bool {
    store_now
        .signed_duration_since(last_modified)
        .to_std()
        .is_ok_and(|age| age >= floor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_separates_what_this_sweep_reclaims_from_other_sweeps() {
        assert_eq!(placement("cur/a.vortex"), Placement::Other);
        assert_eq!(placement("subset-src-x/d.vortex"), Placement::Other);
        assert_eq!(
            placement("_staging/w1/c.vortex"),
            Placement::Staging {
                snapshot: "_staging/w1".to_string(),
                file: "c.vortex"
            }
        );
        // A flat table's data files and deletion vectors.
        assert_eq!(
            placement("01a1_0.vortex"),
            Placement::Flat {
                file: "01a1_0.vortex"
            }
        );
        assert_eq!(
            placement("deletions/delete_01a1.arrow"),
            Placement::Deletion {
                file: "delete_01a1.arrow"
            }
        );
        assert_eq!(
            placement("blobs/0193c0de-0000-7000-8000-000000000000"),
            Placement::Blob {
                file: "0193c0de-0000-7000-8000-000000000000"
            }
        );
        assert_eq!(placement("blobs/x/y"), Placement::Other);
        // The lookup index, a deeper key, another file under `deletions/`, and
        // a reserved name at the top are ignored.
        assert_eq!(placement("_lookup_index/k/run.arrow"), Placement::Other);
        assert_eq!(placement("_lookup_index/x"), Placement::Other);
        assert_eq!(placement("deletions/e.vortex"), Placement::Other);
        assert_eq!(placement("cur/sub/f.vortex"), Placement::Other);
        assert_eq!(placement("_store_clock"), Placement::Other);
    }

    #[test]
    fn deletion_vectors_are_recognized_beside_the_table_prefix() {
        assert_eq!(
            deletion_vector_name("01a1bf18/deletions/delete_01a1.arrow"),
            Some("delete_01a1.arrow")
        );
        // A data file, a deeper key, another directory and another extension
        // are not deletion vectors.
        assert_eq!(deletion_vector_name("table/snap/a.vortex"), None);
        assert_eq!(deletion_vector_name("snap/deletions/sub/d.arrow"), None);
        assert_eq!(deletion_vector_name("snap/other/d.arrow"), None);
        assert_eq!(deletion_vector_name("snap/deletions/d.vortex"), None);
        assert_eq!(deletion_vector_name("_store_clock"), None);
    }

    #[test]
    fn a_failed_upload_listing_names_the_dataset_its_cost_and_both_fixes() {
        assert_eq!(
            unfinished_uploads_failure("sales.orders", "list", &"Access Denied"),
            "Failed to list the unfinished multipart uploads of dataset 'sales.orders' in its state location, \
             so the parts of writes that stopped mid-upload keep using storage. \
             Allow this instance to list and abort multipart uploads in the location \
             (`s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload` on S3), or add a lifecycle rule \
             that aborts incomplete multipart uploads \
             (https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html). \
             Cause: Access Denied"
        );
    }

    #[test]
    fn the_floor_is_measured_on_the_store_clock_and_a_stamp_after_the_head_is_young() {
        let now = DateTime::parse_from_rfc3339("2026-11-08T12:00:00Z")
            .expect("time")
            .with_timezone(&Utc);
        let floor = Duration::from_secs(3600);
        assert!(older_than_floor(
            now - chrono::Duration::seconds(3600),
            now,
            floor
        ));
        assert!(!older_than_floor(
            now - chrono::Duration::seconds(3599),
            now,
            floor
        ));
        assert!(!older_than_floor(
            now + chrono::Duration::seconds(5),
            now,
            floor
        ));
    }
}
