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

//! Whether a Cayenne data directory and metastore directory can collide on disk.
//!
//! One metastore holds the catalog — manifests, snapshot pointers, partition rows —
//! for *every* Cayenne table sharing a metadata directory, so a metastore that
//! resolves onto or beneath a data directory is a catalog that a recursive delete of
//! that data directory would take with it.
//!
//! Both configuration surfaces that pair these two directories ask the question here,
//! and they act on the answer differently:
//!
//! - The dataset-level accelerator refuses the recursive delete that a schema recreate
//!   performs, so for it the answer gates a destructive call.
//! - The catalog connector has no such call today, so for it the answer refuses the
//!   configuration at startup — where the operator can still edit the spicepod, rather
//!   than on the first teardown a later change introduces.
//!
//! Only the by-name question lives here: given the two configured strings, can the
//! directory they name overlap. Finding a metastore that no parameter names is a
//! property of what is on disk immediately before a delete, so it belongs beside that
//! delete rather than in this shared answer.
//!
//! Two entry points, differing only in whether an object-store data directory is exempted:
//! [`overlapping_metastore_dir`] for a caller whose data directory may genuinely be remote,
//! and [`overlapping_metastore_dir_local`] for one that treats every value as a filesystem
//! path. Picking the wrong one is not a style choice — see the latter for why the exemption
//! is unsound where it does not apply.

use std::path::{Component, Path, PathBuf};

use util::spice_paths::{absolute_dir as absolute_fs_dir, is_local_path};

/// Strip a `file:`/`file://` scheme (including an optional authority such as
/// `localhost`) so on-disk storage detection receives a real filesystem path;
/// shared with the Spicepod validation in `app` through `util`.
pub use util::spice_paths::fs_probe_path;

/// How long a data file of a dataset in the object-native location stays in
/// storage after the commit that removed it, counted from when the sweep first
/// observes the removal: a query on another instance that confirmed its head
/// before the removal finds every file for this long. A dropped dataset's
/// folder, and the folder `file_create` replaces, stay as long.
pub const DATA_FILE_RETENTION: std::time::Duration = std::time::Duration::from_hours(1);

/// Replaces [`DATA_FILE_RETENTION`], in seconds, for end-to-end tests that must
/// see a scan outlive it within a test's run time. Every instance on one
/// location must use the same value. Not a setting: the retention is fixed.
const TEST_DATA_FILE_RETENTION_ENV: &str = "SPICE_TEST_CAYENNE_DATA_FILE_RETENTION_SECS";

/// How long a query may read a dataset's data files after the state it reads
/// was confirmed current, and how long a removed file stays in storage after
/// the sweep first observes the removal: [`DATA_FILE_RETENTION`], unless an
/// end-to-end test shortens it.
#[must_use]
pub fn data_file_retention() -> std::time::Duration {
    static RETENTION: std::sync::LazyLock<std::time::Duration> = std::sync::LazyLock::new(|| {
        std::env::var(TEST_DATA_FILE_RETENTION_ENV)
            .ok()
            .and_then(|secs| secs.parse::<u64>().ok())
            .filter(|secs| *secs > 0)
            .map_or(DATA_FILE_RETENTION, std::time::Duration::from_secs)
    });
    #[cfg(test)]
    if let Some(retention) = test_retention::get() {
        return retention;
    }
    *RETENTION
}

/// Test-only override of [`data_file_retention`] on the current thread, so a
/// unit test can see a scan outlive it within its run time.
#[cfg(test)]
pub(crate) mod test_retention {
    use std::cell::Cell;
    use std::time::Duration;

    thread_local! {
        static OVERRIDE: Cell<Option<Duration>> = const { Cell::new(None) };
    }

    /// Restores the fixed retention on this thread when dropped.
    pub(crate) struct Restore;

    impl Drop for Restore {
        fn drop(&mut self) {
            OVERRIDE.with(|cell| cell.set(None));
        }
    }

    /// Shorten the retention to `retention` on this thread.
    pub(crate) fn set(retention: Duration) -> Restore {
        OVERRIDE.with(|cell| cell.set(Some(retention)));
        Restore
    }

    pub(super) fn get() -> Option<Duration> {
        OVERRIDE.with(Cell::get)
    }
}

/// How long the writer waits, after it first observes that a commit removed a
/// file, before it deletes the file: the retention plus a twelfth of it. A
/// query stops reading at the retention itself (see
/// [`data_file_retention`]), so a read already in flight then, and a
/// difference in clock rate between instances, never meet a deleted file.
#[must_use]
pub fn data_file_reclaim_after() -> std::time::Duration {
    let retention = data_file_retention();
    retention + retention / 12
}

/// How long a query that serves another instance's writes waits for its read
/// of the dataset head, counted from when the read was sent. A query that does
/// not have the head confirmed by then fails rather than answer from a state it
/// could not confirm (S in `docs/design/object-native-metastore.md`, 1.10).
pub const HEAD_CONFIRM_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// A duration for a user-facing message: whole hours, minutes or seconds, such
/// as "1 hour", "90 minutes" or "15 seconds".
#[must_use]
pub fn describe_duration(duration: std::time::Duration) -> String {
    let secs = duration.as_secs();
    let (amount, unit) = if secs >= 3600 && secs.is_multiple_of(3600) {
        (secs / 3600, "hour")
    } else if secs >= 60 && secs.is_multiple_of(60) {
        (secs / 60, "minute")
    } else {
        (secs, "second")
    };
    if amount == 1 {
        format!("1 {unit}")
    } else {
        format!("{amount} {unit}s")
    }
}

/// The state location (`runtime.state.location`) a dataset's data path in the
/// object-native location is under, for messages: `s3://bucket/state` for
/// `s3://bucket/state/cayenne/v1/datasets/<folder>/data`. Credentials and query
/// parameters are removed. `None` for any other path.
#[must_use]
pub fn state_location_of(data_path: &str) -> Option<String> {
    if !is_object_native_data_path(data_path) {
        return None;
    }
    let mut url = url::Url::parse(data_path).ok()?;
    let segments: Vec<String> = url
        .path()
        .trim_matches('/')
        .split('/')
        .map(str::to_string)
        .collect();
    // `<location>/cayenne/v1/datasets/<folder>/data`.
    let keep = segments.len().checked_sub(
        if segments.len() >= 5 && segments[segments.len() - 5] == "cayenne" {
            5
        } else {
            4
        },
    )?;
    url.set_path(&format!("/{}", segments[..keep].join("/")));
    url.set_query(None);
    url.set_fragment(None);
    // Fails only for a URL that cannot carry credentials, which then has none.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    Some(url.as_str().trim_end_matches('/').to_string())
}

/// Configuration error for data outside the object-native state location.
#[must_use]
pub fn object_native_data_path_refusal(dataset: &str) -> String {
    format!(
        "Failed to load dataset '{dataset}' (cayenne): With `runtime.params.cayenne_vnext` enabled, its data must be in `runtime.state.location`. Remove `cayenne_file_path`, `cayenne_s3_zone_ids`, and `cayenne_datalake_location`, use a supported refresh mode (full, append, or changes), and set `runtime.state.location` to an S3 or local file location. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// How a configured directory string becomes the filesystem path it names.
///
/// This is not a formatting preference — it decides *which directory* the overlap
/// question is asked about, so a caller that picks the wrong one gets a confident answer
/// about a path it never touches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathSpelling {
    /// The value may be a `file:` / `file://` URI naming a filesystem path, and an
    /// object-store value names no local directory at all. What the dataset-level
    /// accelerator accepts, because its own resolution hands those spellings on.
    Uri,
    /// The value *is* the filesystem path, character for character. What a caller that
    /// passes the string straight to `create_dir_all` must use: it will create
    /// `file:data` as a directory literally named `file:data`, so interpreting the
    /// prefix here would compare a directory that does not exist against a metastore
    /// sitting inside the one that does.
    Verbatim,
}

/// Make a configured Cayenne directory absolute without resolving it, treating it as a
/// filesystem path.
///
/// `Err` when the path cannot be placed — a relative path whose `current_dir()` lookup
/// fails. A path this cannot place is a path whose overlap with the metastore is
/// unknown, and every caller must refuse rather than assume.
fn absolute_dir(path: &str, spelling: PathSpelling) -> std::io::Result<PathBuf> {
    absolute_fs_dir(match spelling {
        PathSpelling::Uri => fs_probe_path(path),
        PathSpelling::Verbatim => path,
    })
}

/// Make a configured Cayenne *data* directory absolute, or `Ok(None)` when it is an
/// object-store location (`s3://…`) — which can never contain the metastore, since
/// `SQLite` cannot run on object storage.
///
/// The exemption belongs to the data path alone, because it is the data path a
/// recursive delete walks. It must not be applied to a metadata path: [`is_local_path`]
/// is a substring test, so a value merely *containing* `://` would be exempted while the
/// catalog code goes on treating it as the filesystem path it creates `cayenne.db` at —
/// disabling the check on a directory that never reached an object store.
///
/// `Err`, never the exemption, when the path cannot be placed: the exemption waves the
/// configuration through, so "cannot possibly overlap" and "cannot tell" must stay
/// distinguishable.
///
/// # Errors
///
/// Returns an error when a relative path cannot be placed against the working directory.
pub fn absolute_data_dir(path: &str) -> std::io::Result<Option<PathBuf>> {
    if !is_local_path(path) {
        return Ok(None);
    }
    absolute_dir(path, PathSpelling::Uri).map(Some)
}

/// A configured Cayenne *data* directory where a recursive delete would walk it: made
/// absolute ([`absolute_data_dir`]), then resolved component by component in filesystem
/// order, so a symlink or `..` leads where the filesystem leads it. A component that
/// does not exist yet resolves to itself. `Ok(None)` for an object-store location.
///
/// # Errors
///
/// Returns an error when the path cannot be placed against the working directory, or
/// when a component exists but cannot be resolved.
pub async fn resolved_data_dir(path: &str) -> std::io::Result<Option<PathBuf>> {
    let Some(absolute) = absolute_data_dir(path)? else {
        return Ok(None);
    };
    resolve_in_filesystem_order(&absolute).await.map(Some)
}

/// Resolve `absolute` component by component, in the order the filesystem would.
///
/// The order is the whole point: `..` names the parent of the directory the preceding
/// component *resolves to*, not its lexical parent. Collapsing `..` up front and
/// canonicalizing afterwards gets this backwards — with `link -> /data/subdir`,
/// `link/../catalog` is `/data/catalog`, but a lexical collapse yields `/catalog` and a
/// containment check against `/data` then passes something it must refuse. Resolving in
/// order keeps the accumulated path symlink-free, so `..` may simply pop it.
///
/// A component that does not exist yet resolves to itself — neither directory
/// necessarily exists when this runs at open time. That is the *only* `canonicalize`
/// failure this absorbs. Any other one (`PermissionDenied`, a transient filesystem
/// error) means the component could not be resolved, so a symlink may still be
/// unresolved and the containment check would run against a path the delete never walks;
/// those propagate, so the caller refuses instead of comparing a lexical path.
async fn resolve_in_filesystem_order(absolute: &Path) -> std::io::Result<PathBuf> {
    let mut resolved = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            Component::Prefix(_) | Component::RootDir => resolved.push(component),
            Component::Normal(name) => {
                resolved.push(name);
                match tokio::fs::canonicalize(&resolved).await {
                    Ok(real) => resolved = real,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
    }
    Ok(resolved)
}

/// Every location a recursive delete of `path` could reach, or `Err` when the path
/// cannot be resolved.
///
/// There is no object-store exemption here: this resolves a *metastore* directory, and
/// the metastore is only ever local — see [`absolute_data_dir`] for why applying the
/// exemption to this side disables the check rather than skipping an impossible case.
///
/// Two forms, because a symlink is both a place and a name:
///
/// 1. **Fully resolved** — where the directory's contents actually live.
/// 2. **The entry**: parent resolved, final component left literal. `remove_dir_all`
///    unlinks the *entry* it walks onto rather than following it, so a metastore
///    directory whose own last component is a symlink pointing out of the tree still
///    loses its link — the catalog file survives with nothing naming it, and the
///    connection pool keeps writing through handles nothing can reopen.
async fn overlap_candidates(path: &str, spelling: PathSpelling) -> std::io::Result<Vec<PathBuf>> {
    let absolute = absolute_dir(path, spelling)?;

    let mut candidates = vec![resolve_in_filesystem_order(&absolute).await?];
    if let (Some(parent), Some(name)) = (absolute.parent(), absolute.file_name()) {
        let entry = resolve_in_filesystem_order(parent).await?.join(name);
        if !candidates.contains(&entry) {
            candidates.push(entry);
        }
    }
    Ok(candidates)
}

/// `true` when `inner` is `outer` itself or lies beneath it — i.e. a recursive delete
/// of `outer` takes `inner` with it. Compares whole components, so `…/meta` does not
/// read as containing `…/metadata`.
fn dir_contains(outer: &Path, inner: &Path) -> bool {
    inner.starts_with(outer)
}

/// Detect the configuration in which deleting a Cayenne data directory destroys the
/// metastore.
///
/// One metastore holds the catalog — manifests, snapshot pointers, partition rows —
/// for *every* Cayenne table sharing a metadata directory. When the metastore directory
/// resolves onto or beneath the data directory, a recursive delete of that data
/// directory unlinks the shared catalog, and because the connection pool already holds
/// handles to the now-unlinked file the run appears healthy while the metastore is
/// simply gone on the next restart.
///
/// The stock dataset-level defaults collide on their own for a dataset named `metadata`:
/// the default data path yields `{spice_data}/metadata/` and the default metadata
/// directory yields `{spice_data}/metadata`. An explicit metadata directory set beneath
/// the data directory collides the same way.
///
/// Returns `Ok(Some((data_dir, metadata_dir)))` — resolved — when they overlap, naming
/// whichever metastore location the delete would reach; `Ok(None)` when they provably
/// cannot overlap — the data path is on object storage; and `Err` when either path
/// cannot be resolved, which the caller must treat as a refusal rather than as `Ok(None)`.
///
/// The data directory is compared in its fully resolved form only, because that is where
/// the recursive walk happens: `remove_dir_all` unlinks a final-component symlink rather
/// than descending it, so nothing beneath the target is deleted. What the unlink does
/// cost is every *name* under the alias, and a metastore configured through one is not
/// compared here — #13465.
///
/// # Errors
///
/// Returns an error when either directory cannot be resolved. A caller must refuse on
/// that error: a path whose location is unknown is a path whose overlap is unknown.
pub async fn overlapping_metastore_dir(
    data_dir: &str,
    metadata_dir: &str,
) -> std::io::Result<Option<(PathBuf, PathBuf)>> {
    let Some(absolute_data) = absolute_data_dir(data_dir)? else {
        return Ok(None);
    };
    compare_against(absolute_data, metadata_dir, PathSpelling::Uri).await
}

/// As [`overlapping_metastore_dir`], but for a caller that treats *every* `data_dir` as a
/// filesystem path.
///
/// Both of the URI accommodations are not merely unnecessary for such a caller, they are
/// unsound, and they fail the same way — the comparison describes a directory the caller
/// never creates:
///
/// - The **object-store exemption** rests on [`is_local_path`], a substring test, so a
///   local directory whose name merely contains `://` — `/tmp/q://data` — is exempted
///   outright while the caller goes on to create it.
/// - The **`file:` stripping** in [`fs_probe_path`] turns `file:data` into `data`, so the
///   check compares `{cwd}/data` while `create_dir_all` makes a directory literally named
///   `file:data`; a metastore configured inside *that* is never compared.
///
/// Both sides are read [`PathSpelling::Verbatim`] here for that reason, not just the data
/// side: this provider creates the metadata directory from its string too. The accelerator
/// can afford the URI reading because its own resolution genuinely produces those
/// spellings and because its delete is additionally gated on an exemption-free scan of
/// what is on disk; a caller with neither property must use this instead.
///
/// # Errors
///
/// Returns an error when either directory cannot be resolved, on the same terms as
/// [`overlapping_metastore_dir`].
pub async fn overlapping_metastore_dir_local(
    data_dir: &str,
    metadata_dir: &str,
) -> std::io::Result<Option<(PathBuf, PathBuf)>> {
    compare_against(
        absolute_dir(data_dir, PathSpelling::Verbatim)?,
        metadata_dir,
        PathSpelling::Verbatim,
    )
    .await
}

/// Resolve `absolute_data`, then report the first location a recursive delete of it would
/// reach that is also the metastore directory.
async fn compare_against(
    absolute_data: PathBuf,
    metadata_dir: &str,
    spelling: PathSpelling,
) -> std::io::Result<Option<(PathBuf, PathBuf)>> {
    let data = resolve_in_filesystem_order(&absolute_data).await?;
    Ok(overlap_candidates(metadata_dir, spelling)
        .await?
        .into_iter()
        .find(|candidate| dir_contains(&data, candidate))
        .map(|metadata| (data, metadata)))
}

#[cfg(test)]
mod tests {
    use super::{absolute_data_dir, overlapping_metastore_dir};

    /// The shape both configuration surfaces exist to refuse: the metastore sits
    /// beneath the directory a recursive delete would walk.
    #[tokio::test]
    async fn a_metastore_beneath_the_data_dir_overlaps() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("orders");
        let nested = data.join("metadata");

        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &nested.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_some(),
            "a metastore beneath the data directory is deleted with it"
        );
    }

    /// The two directories being the same directory is the same loss, and is the shape
    /// the stock defaults reach on their own for a table named `metadata`.
    #[tokio::test]
    async fn a_metastore_at_the_data_dir_itself_overlaps() {
        let base = tempfile::tempdir().expect("temp dir");
        let shared = base.path().join("metadata");

        assert!(
            overlapping_metastore_dir(&shared.to_string_lossy(), &shared.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_some(),
            "one directory serving as both is deleted with itself"
        );
    }

    /// Containment compares whole components, so a shared string prefix is not
    /// containment — refusing these would reject a configuration that is perfectly safe.
    #[tokio::test]
    async fn a_sibling_sharing_a_name_prefix_does_not_overlap() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("meta");
        let metastore = base.path().join("metadata");

        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &metastore.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_none(),
            "`meta` and `metadata` are siblings, not nested"
        );
    }

    /// `..` names the parent of what the preceding component *resolves to*. Collapsing
    /// it lexically before resolving would answer `/`-relative nonsense here and let a
    /// genuine overlap through.
    #[tokio::test]
    async fn a_parent_traversal_resolves_in_filesystem_order() {
        let base = tempfile::tempdir().expect("temp dir");
        let data = base.path().join("orders");
        std::fs::create_dir_all(data.join("inner")).expect("create the data tree");

        let traversed = data.join("inner").join("..").join("metadata");
        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &traversed.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_some(),
            "`orders/inner/../metadata` is `orders/metadata`, which the delete reaches"
        );
    }

    /// An object-store data directory can never hold a metastore, because the metastore
    /// is a local database file. That exemption is the data path's alone.
    #[tokio::test]
    async fn an_object_store_data_dir_cannot_overlap() {
        assert!(
            overlapping_metastore_dir("s3://bucket/orders/", "/var/spice/metadata")
                .await
                .expect("an object store is not a failure")
                .is_none(),
            "a metastore cannot live inside an object-store prefix"
        );
    }

    /// The exemption must not reach the *metadata* side: [`is_local_path`] is a
    /// substring test, so applying it there would wave through a directory the catalog
    /// still creates `cayenne.db` in.
    #[tokio::test]
    async fn a_metadata_dir_is_never_exempted_as_an_object_store() {
        let base = tempfile::tempdir().expect("temp dir");
        // A perfectly ordinary local directory whose name merely contains `://`.
        let data = base.path().join("orders");
        let nested = data.join("s3://metadata");

        assert!(
            overlapping_metastore_dir(&data.to_string_lossy(), &nested.to_string_lossy())
                .await
                .expect("the test paths resolve")
                .is_some(),
            "a local metadata directory is compared, whatever its name contains"
        );
    }

    #[test]
    fn absolute_data_dir_places_every_local_spelling_and_exempts_object_stores() {
        assert!(
            absolute_data_dir("relative/orders")
                .expect("a relative path resolves")
                .is_some_and(|path| path.is_absolute()),
            "a relative path is placed against the working directory"
        );
        assert_eq!(
            absolute_data_dir("/var/spice/orders").expect("an absolute path resolves"),
            Some(std::path::PathBuf::from("/var/spice/orders")),
        );
        assert_eq!(
            absolute_data_dir("file:///var/spice/orders").expect("a `file://` URI resolves"),
            Some(std::path::PathBuf::from("/var/spice/orders")),
        );
        assert_eq!(
            absolute_data_dir("s3://bucket/orders/").expect("an object store is not a failure"),
            None,
        );
    }
}

/// Whether `path` (a table's data path) is a dataset folder's `data` prefix in an
/// object-native location: `s3://<bucket>/…/v1/datasets/<folder>/data`, or
/// `file:///<directory>/…/v1/datasets/<folder>/data` for a local directory. The
/// child tables of a partitioned dataset's partitions have the data path
/// `…/data/<parent table id>` ([`partition_children_data_path`]).
///
/// This is where Cayenne puts a dataset's data files when the dataset is created
/// with its data in `runtime.state.location`, and the table path the metastore
/// records for it is the record of that placement. Such a table's data files are
/// the ones its commits name: scans read them from the committed state and never
/// list the location, and each write records its files before it returns.
#[must_use]
pub fn is_object_native_data_path(path: &str) -> bool {
    if !crate::is_object_store_path(path) {
        return false;
    }
    let Ok(url) = url::Url::parse(path) else {
        return false;
    };
    let segments: Vec<&str> = url.path().trim_matches('/').split('/').collect();
    matches!(
        segments.as_slice(),
        [.., "v1", "datasets", folder, "data"] if !folder.is_empty()
    ) || matches!(
        segments.as_slice(),
        [.., "v1", "datasets", folder, "data", parent] if !folder.is_empty() && !parent.is_empty()
    )
}

/// The data path of the partitions' child tables of the partitioned table whose
/// data path is `parent_path` and id is `parent_table_id`, when `parent_path` is a
/// dataset folder's `data` prefix in an object-native location:
/// `…/datasets/<folder>/data/<parent table id>`. A child keeps its files under
/// its own id below that, `…/data/<parent table id>/<child table id>/`, so the
/// whole dataset is one prefix and no name encodes a partition value. `None` for
/// any other data path, whose partitions keep their Hive-style directories.
#[must_use]
pub fn partition_children_data_path(parent_path: &str, parent_table_id: &str) -> Option<String> {
    let url = url::Url::parse(parent_path).ok()?;
    let segments: Vec<&str> = url.path().trim_matches('/').split('/').collect();
    matches!(
        segments.as_slice(),
        [.., "v1", "datasets", folder, "data"] if !folder.is_empty()
    )
    .then(|| format!("{}/{parent_table_id}", parent_path.trim_end_matches('/')))
}

#[cfg(test)]
mod replica_read_message_tests {
    use super::{describe_duration, state_location_of};
    use std::time::Duration;

    #[test]
    fn the_state_location_is_the_data_path_without_the_dataset_folder() {
        assert_eq!(
            state_location_of(
                "s3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data"
            )
            .as_deref(),
            Some("s3://bucket/state")
        );
        assert_eq!(
            state_location_of(
                "s3://key:secret@bucket/state/cayenne/v1/datasets/orders-0190c2c4/data?sig=abc"
            )
            .as_deref(),
            Some("s3://bucket/state")
        );
        assert_eq!(
            state_location_of("file:///var/spice/cayenne/v1/datasets/orders-0190c2c4/data")
                .as_deref(),
            Some("file:///var/spice")
        );
        assert_eq!(state_location_of("s3://bucket/orders/data"), None);
    }

    #[test]
    fn durations_read_in_whole_units() {
        assert_eq!(describe_duration(Duration::from_hours(1)), "1 hour");
        assert_eq!(describe_duration(Duration::from_mins(90)), "90 minutes");
        assert_eq!(describe_duration(Duration::from_secs(15)), "15 seconds");
        assert_eq!(describe_duration(Duration::from_secs(1)), "1 second");
    }
}

#[cfg(test)]
mod object_native_data_path_tests {
    use super::is_object_native_data_path;

    #[test]
    fn recognizes_only_a_dataset_folder_data_prefix() {
        assert!(is_object_native_data_path(
            "s3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data"
        ));
        assert!(is_object_native_data_path(
            "s3://bucket/cayenne/v1/datasets/orders-x/data/"
        ));
        assert!(!is_object_native_data_path("s3://bucket/cayenne/orders/"));
        assert!(!is_object_native_data_path(
            "s3://bucket/cayenne/v1/datasets/orders-x/head"
        ));
        assert!(!is_object_native_data_path("/var/spice/data/orders"));
        assert!(is_object_native_data_path(
            "file:///var/spice/state/cayenne/v1/datasets/orders-x/data"
        ));
        assert!(!is_object_native_data_path(
            "file:///var/spice/data/orders/"
        ));
        // A partition's child table, under its parent's id, and nothing deeper.
        assert!(is_object_native_data_path(
            "s3://bucket/cayenne/v1/datasets/orders-x/data/0190c2c4"
        ));
        assert!(!is_object_native_data_path(
            "s3://bucket/cayenne/v1/datasets/orders-x/data/0190c2c4/child"
        ));
    }

    #[test]
    fn partition_children_go_under_the_parent_table_id() {
        assert_eq!(
            super::partition_children_data_path(
                "file:///var/spice/state/cayenne/v1/datasets/orders-x/data/",
                "parent-id"
            )
            .as_deref(),
            Some("file:///var/spice/state/cayenne/v1/datasets/orders-x/data/parent-id")
        );
        // Outside the location, partitions keep their Hive-style directories.
        assert_eq!(
            super::partition_children_data_path("/var/spice/data/orders", "parent-id"),
            None
        );
        assert_eq!(
            super::partition_children_data_path("s3://bucket/cayenne/orders/", "parent-id"),
            None
        );
    }
}
