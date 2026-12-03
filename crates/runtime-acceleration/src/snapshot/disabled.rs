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

//! The messages for Spicepods that configure acceleration snapshots, which are
//! disabled: their settings are ignored, and a dataset that can only be served from
//! snapshots fails to load. An acceleration is kept in `runtime.state.location`.

/// The guide each message links to: how object-native accelerations replace each use
/// of snapshots, and where existing snapshot files are.
pub const SNAPSHOTS_REMOVAL_DOCS: &str =
    "https://spiceai.org/docs/features/data-acceleration/snapshots#removal";

/// The most dataset names [`snapshot_settings_ignored_warning`] lists.
const MAX_NAMED_DATASETS: usize = 5;

/// The warning for the datasets named `datasets`, whose acceleration snapshot
/// settings are ignored, or `None` when there are none.
#[must_use]
pub fn snapshot_settings_ignored_warning(datasets: &[&str]) -> Option<String> {
    let subject = match datasets {
        [] => return None,
        [dataset] => format!("dataset '{}' ignores its", dataset.escape_debug()),
        _ => format!("datasets {} ignore their", name_list(datasets)),
    };
    let kept = if datasets.len() == 1 {
        "This acceleration is"
    } else {
        "These accelerations are"
    };
    Some(format!(
        "Acceleration snapshots are disabled, so {subject} snapshot settings. {kept} kept in `runtime.state.location`. Remove the snapshot settings. See: {SNAPSHOTS_REMOVAL_DOCS}"
    ))
}

/// The cause of the load failure of a dataset that sets `setting`
/// (`refresh_mode: snapshot` or `file_format: snapshot`), which reads only snapshots.
#[must_use]
pub fn snapshot_only_dataset_message(setting: &str) -> String {
    format!(
        "acceleration snapshots are disabled, so `{setting}` has no data to serve. To serve an acceleration that another instance writes, give both instances the same dataset definition and `runtime.state.location`. See: {SNAPSHOTS_REMOVAL_DOCS}"
    )
}

/// The warning for a Spicepod with the top-level `snapshots` section.
#[must_use]
pub fn section_ignored_warning() -> String {
    format!(
        "The top-level `snapshots` section is ignored because acceleration snapshots are disabled. Remove the section. See: {SNAPSHOTS_REMOVAL_DOCS}"
    )
}

/// `'a', 'b' and 'c'`, or the first [`MAX_NAMED_DATASETS`] names and `and N more`.
/// Names are escaped: a quoted Spicepod identifier can carry a newline, which would
/// otherwise forge a second log line.
fn name_list(datasets: &[&str]) -> String {
    let quoted: Vec<String> = datasets
        .iter()
        .take(MAX_NAMED_DATASETS)
        .map(|name| format!("'{}'", name.escape_debug()))
        .collect();
    let more = datasets.len().saturating_sub(MAX_NAMED_DATASETS);
    match quoted.split_last() {
        Some((last, rest)) if more == 0 => format!("{} and {last}", rest.join(", ")),
        _ => format!("{} and {more} more", quoted.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOCS: &str = "https://spiceai.org/docs/features/data-acceleration/snapshots#removal";

    #[test]
    fn no_datasets_no_warning() {
        assert_eq!(snapshot_settings_ignored_warning(&[]), None);
    }

    #[test]
    fn one_dataset() {
        assert_eq!(
            snapshot_settings_ignored_warning(&["orders"]).as_deref(),
            Some(
                format!(
                    "Acceleration snapshots are disabled, so dataset 'orders' ignores its snapshot settings. This acceleration is kept in `runtime.state.location`. Remove the snapshot settings. See: {DOCS}"
                )
                .as_str()
            )
        );
    }

    #[test]
    fn names_every_dataset_up_to_five() {
        assert_eq!(
            snapshot_settings_ignored_warning(&["a", "b"]).as_deref(),
            Some(
                format!(
                    "Acceleration snapshots are disabled, so datasets 'a' and 'b' ignore their snapshot settings. These accelerations are kept in `runtime.state.location`. Remove the snapshot settings. See: {DOCS}"
                )
                .as_str()
            )
        );
        assert_eq!(
            snapshot_settings_ignored_warning(&["a", "b", "c", "d", "e"]).as_deref(),
            Some(
                format!(
                    "Acceleration snapshots are disabled, so datasets 'a', 'b', 'c', 'd' and 'e' ignore their snapshot settings. These accelerations are kept in `runtime.state.location`. Remove the snapshot settings. See: {DOCS}"
                )
                .as_str()
            )
        );
    }

    #[test]
    fn counts_datasets_past_five() {
        assert_eq!(
            snapshot_settings_ignored_warning(&["a", "b", "c", "d", "e", "f", "g"]).as_deref(),
            Some(
                format!(
                    "Acceleration snapshots are disabled, so datasets 'a', 'b', 'c', 'd', 'e' and 2 more ignore their snapshot settings. These accelerations are kept in `runtime.state.location`. Remove the snapshot settings. See: {DOCS}"
                )
                .as_str()
            )
        );
    }

    #[test]
    fn escapes_a_name_with_a_newline() {
        let warning = snapshot_settings_ignored_warning(&["bad\nname"]).expect("one dataset warns");
        assert!(!warning.contains('\n'), "one log line: {warning}");
        assert!(warning.contains(r"'bad\nname'"), "{warning}");
    }

    #[test]
    fn snapshot_only_dataset() {
        assert_eq!(
            snapshot_only_dataset_message("refresh_mode: snapshot"),
            format!(
                "acceleration snapshots are disabled, so `refresh_mode: snapshot` has no data to serve. To serve an acceleration that another instance writes, give both instances the same dataset definition and `runtime.state.location`. See: {DOCS}"
            )
        );
    }

    #[test]
    fn section() {
        assert_eq!(
            section_ignored_warning(),
            format!(
                "The top-level `snapshots` section is ignored because acceleration snapshots are disabled. Remove the section. See: {DOCS}"
            )
        );
    }
}
