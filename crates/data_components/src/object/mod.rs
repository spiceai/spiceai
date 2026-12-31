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

use std::{collections::HashSet, path::PathBuf, sync::Arc};

pub mod filter;
pub mod metadata;
pub mod text;

use futures::{StreamExt, future, stream::BoxStream};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use regex::Regex;
use snafu::ResultExt;
use url::Url;

#[derive(Debug, Clone)]
pub(crate) struct ObjectStoreContext {
    store: Arc<dyn ObjectStore>,

    // Directory-like prefix to filter objects in the store.
    prefix: Option<String>,

    selection: Selection,

    /// Whether an object listed under the prefix itself is a folder marker, the S3 key `notes/`,
    /// which is listed as `notes`. Reading it would read another object of that name.
    skip_prefix: bool,

    /// Whether the store lists folder markers without the slash that tells them from files.
    lists_markers: bool,
}

/// Which of the objects below the prefix a scan reads. [`ObjectStore::list`] does not filter
/// by name.
#[derive(Debug, Clone)]
enum Selection {
    All,
    /// The one object the URL names or, when it is a folder with a dot in its name, the objects
    /// below it whose file name matches.
    Object(Path, Option<Regex>),
    /// The objects whose file name matches.
    FileName(Regex),
}

impl ObjectStoreContext {
    pub fn try_new(
        store: Arc<dyn ObjectStore>,
        url: &Url,
        extension: Option<String>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (prefix, selection) = parse_prefix_and_selection(url, extension)?;
        Ok(Self {
            store,
            prefix: Some(prefix),
            selection,
            // A local path without a slash at its end can be a file.
            skip_prefix: url.path().ends_with('/') || url.scheme() != "file",
            lists_markers: !matches!(url.scheme(), "file" | "ftp" | "sftp"),
        })
    }

    pub(crate) fn list_prefix(&self) -> Option<Path> {
        self.prefix.as_deref().map(object_path)
    }

    /// The objects a scan reads.
    fn list(&self) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.select(self.store.list(self.list_prefix().as_ref()))
    }

    /// The objects of `listed` that a scan reads. S3 lists the folder marker `a.txt/` as `a.txt`,
    /// so there an empty object is looked up, and a location is read once.
    fn select(
        &self,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let ctx = self.clone();
        let store = Arc::clone(&self.store);
        let lists_markers = self.lists_markers;
        let mut seen = HashSet::new();
        listed
            .filter(move |meta| {
                future::ready(meta.as_ref().map_or(true, |meta| {
                    ctx.in_scan(meta) && (!lists_markers || seen.insert(meta.location.clone()))
                }))
            })
            .filter_map(move |meta| {
                let store = Arc::clone(&store);
                async move {
                    match meta {
                        Ok(meta) if lists_markers && meta.size == 0 => {
                            let found = store.head(&meta.location).await;
                            resolve_empty(meta, found)
                        }
                        meta => Some(meta),
                    }
                }
            })
            .boxed()
    }

    fn in_scan(&self, meta: &ObjectMeta) -> bool {
        if self.skip_prefix && self.list_prefix().as_ref() == Some(&meta.location) {
            return false;
        }
        match &self.selection {
            Selection::All => true,
            Selection::Object(path, regex) => {
                meta.location == *path
                    || (meta.location.prefix_matches(path)
                        && regex.as_ref().is_none_or(|r| file_name_matches(meta, r)))
            }
            Selection::FileName(regex) => file_name_matches(meta, regex),
        }
    }
}

/// What a scan reads for the empty object `listed`, given the lookup of its location.
fn resolve_empty(
    listed: ObjectMeta,
    found: object_store::Result<ObjectMeta>,
) -> Option<object_store::Result<ObjectMeta>> {
    match found {
        Err(object_store::Error::NotFound { .. }) => None,
        // Credentials that can list but not read still answer a metadata table.
        Err(
            object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. },
        ) => Some(Ok(listed)),
        // The listing holds the time in more digits.
        Ok(found)
            if found.size == listed.size
                && found.last_modified.timestamp() == listed.last_modified.timestamp() =>
        {
            Some(Ok(listed))
        }
        // A listing has no version.
        found => Some(found.map(|found| ObjectMeta {
            version: listed.version,
            ..found
        })),
    }
}

fn file_name_matches(meta: &ObjectMeta, regex: &Regex) -> bool {
    meta.location
        .filename()
        .is_some_and(|filename| regex.is_match(filename))
}

/// The path as a store lists it. `Path::from` alone percent-encodes it again: `café` would
/// name the folder `caf%C3%A9`.
fn object_path(path: &str) -> Path {
    Path::parse(path).unwrap_or_else(|_| Path::from(path))
}

pub(crate) fn get_prefix(url: &Url) -> Result<PathBuf, Box<dyn std::error::Error + Send + Sync>> {
    match url.scheme() {
        "ftp" | "sftp" => {
            // `Path` refuses the empty segment of `sftp://host//folder`.
            let path: Vec<&str> = url.path().split('/').filter(|s| !s.is_empty()).collect();
            let path = Path::from_url_path(path.join("/"))?;
            // The FTP and SFTP stores percent-encode the names they list, and then ask the
            // server for the encoded name, which can be another file's.
            if Path::from(path.as_ref()) != path {
                return Err(format!(
                    "Spice cannot read '/{path}' over FTP or SFTP, because the name holds a character it percent-encodes. Use a folder or file name of letters, digits, spaces, '-', '_' and '.'"
                )
                .into());
            }
            Ok(PathBuf::from(path.to_string()))
        }
        _ => {
            let (_, obj_prefix) = object_store::parse_url(url)?;
            let obj_prefix_path = PathBuf::from(&obj_prefix.to_string()); // Convert to std::path::PathBuf
            Ok(obj_prefix_path)
        }
    }
}

// The Rust `regex` crate uses a finite automaton approach that guarantees
// linear time complexity and is immune to catastrophic backtracking (ReDoS).
// However, we still limit regex length to prevent resource exhaustion during
// compilation and to catch obviously malicious patterns.
const MAX_REGEX_LENGTH: usize = 100;

fn parse_prefix_and_selection(
    url: &Url,
    extension: Option<String>,
) -> Result<(String, Selection), Box<dyn std::error::Error + Send + Sync>> {
    let path = get_prefix(url)?;
    let prefix = path.to_string_lossy().to_string();

    let regex = extension
        .map(|extension| file_name_regex(&extension))
        .transpose()?;

    // A folder's name can hold a dot too: `reports.v1/`.
    if !url.path().ends_with('/') && path.extension().is_some() {
        let filename = path.file_name().unwrap_or_default().to_string_lossy();
        let folder = prefix
            .strip_suffix(filename.as_ref())
            .unwrap_or_default()
            .to_string();
        return Ok((folder, Selection::Object(object_path(&prefix), regex)));
    }
    Ok((prefix, regex.map_or(Selection::All, Selection::FileName)))
}

fn file_name_regex(extension: &str) -> Result<Regex, Box<dyn std::error::Error + Send + Sync>> {
    let regex = format!(r"^.*{}$", regex::escape(extension));
    if regex.len() > MAX_REGEX_LENGTH {
        return Err(format!(
            "Regex pattern too long ({} chars). Maximum allowed: {MAX_REGEX_LENGTH}",
            regex.len()
        )
        .into());
    }
    Regex::new(&regex).boxed()
}

#[cfg(test)]
mod tests {

    #[test]
    fn selects_by_folder_and_file_url() {
        use super::*;

        let select = |url: &str, extension: Option<&str>| {
            let url = Url::parse(url).expect("valid url");
            let (prefix, selection) =
                parse_prefix_and_selection(&url, extension.map(str::to_string)).expect("parses");
            let selection = match selection {
                Selection::All => "all".to_string(),
                Selection::Object(path, _) => format!("object {path}"),
                Selection::FileName(regex) => format!("name {regex}"),
            };
            (prefix, selection)
        };
        let expected = |prefix: &str, selection: &str| (prefix.to_string(), selection.to_string());

        assert_eq!(select("file:///tmp/", None), expected("tmp", "all"));
        assert_eq!(
            select("file:///tmp/", Some(".txt")),
            expected("tmp", r"name ^.*\.txt$")
        );
        assert_eq!(
            select("s3://bucket/reports.v1/", Some(".txt")),
            expected("reports.v1", r"name ^.*\.txt$")
        );
        assert_eq!(
            select("s3://bucket/notes/report(1).txt", Some(".txt")),
            expected("notes/", "object notes/report(1).txt")
        );
        assert_eq!(
            select("sftp://user:pw@sftp.example.com:22/path/to/file.txt", None),
            expected("path/to/", "object path/to/file.txt")
        );
        assert_eq!(
            select("sftp://host/a%20b/m.txt", None),
            expected("a b/", "object a b/m.txt")
        );
        assert_eq!(
            select("file:///tmp/", Some(".csv.gz")),
            expected("tmp", r"name ^.*\.csv\.gz$")
        );
        for url in ["sftp://host/a%23b/", "ftp://host/50%25.txt"] {
            let error = get_prefix(&Url::parse(url).expect("valid url")).expect_err(url);
            assert!(error.to_string().contains("over FTP or SFTP"), "{error}");
        }
        assert_eq!(select("sftp://host//a//b/", None), expected("a/b", "all"));
        assert_eq!(
            select(
                "ftp://user:pw@ftp.example.com:21/path/to/file",
                Some(".txt")
            ),
            expected("path/to/file", r"name ^.*\.txt$")
        );
    }

    #[tokio::test]
    async fn lists_below_the_folder_the_url_names() {
        use super::*;
        use futures::TryStreamExt;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for location in [
            "caf\u{e9}/n.txt",
            "caf%C3%A9/n.txt",
            "a b/n.txt",
            "x[1]/n.txt",
        ] {
            let path = Path::parse(location).expect("a valid path");
            store.put(&path, "x".into()).await.expect("written");
        }
        for (url, expected) in [
            ("s3://bucket/caf\u{e9}/", "caf\u{e9}/n.txt"),
            ("s3://bucket/caf\u{e9}/n.txt", "caf\u{e9}/n.txt"),
            ("s3://bucket/caf%25C3%25A9/", "caf%C3%A9/n.txt"),
            ("s3://bucket/a%20b/", "a b/n.txt"),
        ] {
            let url = Url::parse(url).expect("valid url");
            let ctx = ObjectStoreContext::try_new(Arc::clone(&store), &url, Some(".txt".into()))
                .expect("parses");
            let found: Vec<String> = ctx
                .list()
                .map_ok(|meta| meta.location.to_string())
                .try_collect()
                .await
                .expect("lists");
            assert_eq!(found, [expected], "{url}");
        }
    }

    #[tokio::test]
    async fn leaves_out_folder_markers() {
        use super::*;
        use futures::TryStreamExt;

        // S3 lists the key `a.txt/` as `a.txt`.
        let meta = |key: &str| ObjectMeta {
            location: Path::parse(key).expect("a valid path"),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: if key.ends_with('/') { 0 } else { 7 },
            e_tag: None,
            version: None,
        };
        for (url, keys, expected) in [
            (
                "s3://bucket/a.txt/",
                &["a.txt/", "a.txt/b.txt", "a.txt/b.txt/"][..],
                "a.txt/b.txt",
            ),
            ("s3://bucket/d/n.txt", &["d/n.txt", "d/n.txt/"], "d/n.txt"),
            ("s3://bucket/d/", &["d/", "d/n.txt", "d/n.txt/"], "d/n.txt"),
            (
                "s3://bucket/d.v1",
                &["d.v1/a.csv", "d.v1/n.txt", "d.v10/n.txt", "xd.v1"],
                "d.v1/n.txt",
            ),
            // In the other order, and beside a marker without a file.
            (
                "s3://bucket/d.v1/",
                &["d.v1/m.txt/", "d.v1/n.txt/", "d.v1/n.txt"],
                "d.v1/n.txt",
            ),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            for key in keys.iter().filter(|key| !key.ends_with('/')) {
                let bytes = vec![b'x'; 7].into();
                store
                    .put(&meta(key).location, bytes)
                    .await
                    .expect("written");
            }
            let listed: Vec<_> = keys.iter().map(|key| Ok(meta(key))).collect();
            let url = Url::parse(url).expect("valid url");
            let ctx =
                ObjectStoreContext::try_new(store, &url, Some(".txt".into())).expect("parses");
            let found: Vec<_> = ctx
                .select(futures::stream::iter(listed).boxed())
                .try_collect()
                .await
                .expect("lists");
            let found: Vec<_> = found
                .iter()
                .map(|meta| (meta.location.as_ref(), meta.size))
                .collect();
            assert_eq!(found, [(expected, 7)], "{url}");
        }
    }

    #[test]
    fn resolves_an_empty_object_by_its_lookup() {
        use super::*;

        let meta = |size, millis, version: Option<&str>| ObjectMeta {
            location: Path::from("d/n.txt"),
            last_modified: chrono::DateTime::from_timestamp_millis(millis).expect("a valid time"),
            size,
            e_tag: None,
            version: version.map(str::to_string),
        };
        let error = |not_found| {
            let (path, source) = ("d/n.txt".to_string(), "refused".into());
            Err(if not_found {
                object_store::Error::NotFound { path, source }
            } else {
                object_store::Error::PermissionDenied { path, source }
            })
        };
        let listed = meta(0, 1_487, None);

        assert!(resolve_empty(listed.clone(), error(true)).is_none());
        for (found, expected) in [
            (error(false), listed.clone()),
            (Ok(meta(0, 1_000, Some("v1"))), listed.clone()),
            (Ok(meta(0, 2_000, Some("v1"))), meta(0, 2_000, None)),
            (Ok(meta(7, 1_000, Some("v1"))), meta(7, 1_000, None)),
        ] {
            let resolved = resolve_empty(listed.clone(), found)
                .expect("a row")
                .expect("no error");
            assert_eq!(resolved, expected);
        }
        let timeout = object_store::Error::Generic {
            store: "S3",
            source: "timed out".into(),
        };
        assert!(matches!(
            resolve_empty(listed, Err(timeout)),
            Some(Err(object_store::Error::Generic { .. }))
        ));
    }

    #[test]
    fn test_regex_length_limit() {
        use super::*;
        use std::sync::Arc;

        // Create a very long regex pattern
        let long_pattern = "a".repeat(101);
        let url = Url::parse("file:///tmp/").expect("valid url");

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let result = ObjectStoreContext::try_new(store, &url, Some(long_pattern));

        assert!(result.is_err());
        assert!(
            result
                .expect_err("should be an error")
                .to_string()
                .contains("too long")
        );
    }

    #[test]
    fn test_rust_regex_handles_complex_patterns() {
        use regex::Regex;

        // The Rust `regex` crate uses a finite automaton that guarantees linear time
        // and is immune to catastrophic backtracking (ReDoS). These patterns would be
        // problematic in PCRE/JavaScript regex engines but are safe here.
        let test_cases = vec![
            (r"^.*(abc)+xyz$", "testabcabcxyz"), // Pattern with quantifier
            (r"^.*(a|b)+c$", "aaabbbbc"),        // Alternation with quantifier
            (r"^.*([a-z]+)@.*$", "user@example.com"), // Character class with quantifier
            (r"^.*(test)+.*$", "mytesttestfile.txt"), // Multiple quantifiers
        ];

        for (pattern, test_str) in test_cases {
            let result = Regex::new(pattern);
            assert!(
                result.is_ok(),
                "Pattern '{}' should compile successfully: {:?}",
                pattern,
                result.err()
            );

            // Verify it actually matches the test string
            let re = result.expect("regex should compile");
            assert!(
                re.is_match(test_str),
                "Pattern '{pattern}' should match '{test_str}'"
            );
        }
    }
}
