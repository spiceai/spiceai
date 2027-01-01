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

use std::{path::PathBuf, sync::Arc};

pub mod filter;
pub mod metadata;
pub mod text;

use futures::{
    StreamExt, future,
    stream::{self, BoxStream},
};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use parking_lot::Mutex;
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

    /// Whether listing under an object's own path finds that object, so a scan of one object
    /// does not walk the folders beside it.
    lists_objects_by_path: bool,
}

/// Which of the objects below the prefix a scan reads. [`ObjectStore::list`] does not filter
/// by name.
#[derive(Debug, Clone)]
enum Selection {
    All,
    /// The one object the URL names or, when it is a folder with a dot in its name, the objects
    /// below it whose file name ends with this.
    Object(Path, Option<String>),
    /// The objects whose file name ends with this.
    Suffix(String),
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
            lists_markers: !matches!(
                runtime_object_store::registry::source_scheme(url.scheme()),
                "file" | "ftp" | "sftp" | "http" | "https" | "sharepoint"
            ),
            lists_objects_by_path: runtime_object_store::registry::source_scheme(url.scheme())
                == "sharepoint",
        })
    }

    pub(crate) fn list_prefix(&self) -> Option<Path> {
        self.prefix.as_deref().map(object_path)
    }

    /// The objects a scan reads.
    fn list(&self) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.read(self.store.list(self.listed_path().as_ref()))
    }

    fn listed_path(&self) -> Option<Path> {
        match &self.selection {
            Selection::Object(path, _) if self.lists_objects_by_path => Some(path.clone()),
            _ => self.list_prefix(),
        }
    }

    fn read(
        &self,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        match &self.selection {
            // Only a store without real folders can hold both `a.txt` and `a.txt/b.txt`.
            Selection::Object(path, _) if self.lists_markers => {
                let (ctx, path) = (self.clone(), path.clone());
                stream::once(ctx.read_file_or_folder(path, listed))
                    .flatten()
                    .boxed()
            }
            _ => self.select(listed),
        }
    }

    /// The object at `path` alone when there is one, and otherwise the objects below it. A store
    /// lists its keys in order, so the file `a.txt` comes before the marker `a.txt/`, and both
    /// before `a.txt/b.txt`.
    async fn read_file_or_folder(
        self,
        path: Path,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let ctx = self.clone();
        let mut listed = listed
            .filter(move |meta| future::ready(meta.as_ref().map_or(true, |meta| ctx.in_scan(meta))))
            .boxed();
        let one = |meta| stream::once(future::ready(meta)).boxed();
        let first = match listed.next().await {
            None => return stream::empty().boxed(),
            Some(Ok(meta)) if meta.location == path => {
                let found = self.store.head(&path).await;
                match resolve(meta, found) {
                    None => None,
                    Some(Ok(Listed::File(meta))) => return one(Ok(meta)),
                    Some(Ok(Listed::FileOrMarker(meta))) if meta.size > 0 => return one(Ok(meta)),
                    Some(Ok(Listed::FileOrMarker(meta))) => {
                        return one(match self.store.list(Some(&path)).next().await {
                            None => Ok(meta),
                            Some(Ok(_)) => Err(object_store::Error::PermissionDenied {
                                path: path.to_string(),
                                source: format!(
                                    "'{path}' is listed as an empty object and as a folder, and Spice is not allowed to read it to tell which one `from` names. Allow Spice to read '{path}', or end `from` with '/' to read the folder"
                                )
                                .into(),
                            }),
                            Some(Err(error)) => Err(error),
                        });
                    }
                    Some(Err(error)) => return one(Err(error)),
                }
            }
            Some(first) => Some(first),
        };
        let below = stream::iter(first)
            .chain(listed)
            .filter_map(move |meta| {
                future::ready(match meta {
                    Ok(meta) if meta.location == path && meta.size == 0 => None,
                    Ok(meta) if meta.location == path => Some(Err(object_store::Error::Generic {
                        store: "object store",
                        source: format!(
                            "'{path}' is a file and a folder, and the store listed the folder first. End `from` with '/' to read the folder"
                        )
                        .into(),
                    })),
                    meta => Some(meta),
                })
            })
            .boxed();
        self.select(below)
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
        let seen = Arc::new(Mutex::new(ReadFiles::default()));
        let files = Arc::clone(&seen);
        listed
            .filter(move |meta| {
                future::ready(meta.as_ref().map_or(true, |meta| {
                    ctx.in_scan(meta) && !(meta.size == 0 && files.lock().contains(&meta.location))
                }))
            })
            .filter_map(move |meta| {
                let store = Arc::clone(&store);
                async move {
                    match meta {
                        Ok(meta) if lists_markers && meta.size == 0 => {
                            let found = store.head(&meta.location).await;
                            resolve(meta, found)
                        }
                        meta => Some(meta.map(Listed::File)),
                    }
                }
            })
            .filter_map(move |listed| {
                future::ready(match listed {
                    Ok(listed) if lists_markers => listed.unless_read(&mut seen.lock()).map(Ok),
                    Ok(Listed::File(meta) | Listed::FileOrMarker(meta)) => Some(Ok(meta)),
                    Err(error) => Some(Err(error)),
                })
            })
            .boxed()
    }

    fn in_scan(&self, meta: &ObjectMeta) -> bool {
        if self.skip_prefix && self.list_prefix().as_ref() == Some(&meta.location) {
            return false;
        }
        match &self.selection {
            Selection::All => true,
            Selection::Object(path, suffix) => {
                meta.location == *path
                    || (meta.location.prefix_matches(path)
                        && suffix.as_ref().is_none_or(|s| file_name_ends_with(meta, s)))
            }
            Selection::Suffix(suffix) => file_name_ends_with(meta, suffix),
        }
    }
}

/// The files read so far whose location starts that of the last one. A store lists its keys in
/// order, so `a.txt` is still here when the marker `a.txt/` follows, and the rest can go.
#[derive(Default)]
struct ReadFiles(Vec<Path>);

impl ReadFiles {
    fn contains(&mut self, location: &Path) -> bool {
        while let Some(last) = self.0.last()
            && !location.as_ref().starts_with(last.as_ref())
        {
            self.0.pop();
        }
        self.0.last() == Some(location)
    }

    fn insert(&mut self, location: &Path) -> bool {
        let new = !self.contains(location);
        if new {
            self.0.push(location.clone());
        }
        new
    }
}

enum Listed {
    File(ObjectMeta),
    /// An object that could not be looked up.
    FileOrMarker(ObjectMeta),
}

impl Listed {
    /// The object, unless a file of its location is in `seen`. What can be a marker is not
    /// added, so it never hides a file that is listed after it.
    fn unless_read(self, seen: &mut ReadFiles) -> Option<ObjectMeta> {
        match self {
            Self::File(meta) => seen.insert(&meta.location).then_some(meta),
            Self::FileOrMarker(meta) => (!seen.contains(&meta.location)).then_some(meta),
        }
    }
}

/// What a scan reads for the object `listed`, given the lookup of its location. A store lists the
/// key `a.txt/` as `a.txt`, and the lookup finds only a file.
fn resolve(
    listed: ObjectMeta,
    found: object_store::Result<ObjectMeta>,
) -> Option<object_store::Result<Listed>> {
    match found {
        Err(object_store::Error::NotFound { .. }) => None,
        // Credentials that can list but not read still answer a metadata table.
        Err(
            object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. },
        ) => Some(Ok(Listed::FileOrMarker(listed))),
        // The listing holds the time in more digits.
        Ok(found)
            if found.size == listed.size
                && found.last_modified.timestamp() == listed.last_modified.timestamp() =>
        {
            Some(Ok(Listed::File(listed)))
        }
        // A listing has no version.
        found => Some(found.map(|found| {
            Listed::File(ObjectMeta {
                version: listed.version,
                ..found
            })
        })),
    }
}

fn file_name_ends_with(meta: &ObjectMeta, suffix: &str) -> bool {
    meta.location
        .filename()
        .is_some_and(|filename| filename.ends_with(suffix))
}

/// The path as a store lists it. `Path::from` alone percent-encodes it again: `café` would
/// name the folder `caf%C3%A9`.
fn object_path(path: &str) -> Path {
    Path::parse(path).unwrap_or_else(|_| Path::from(path))
}

pub(crate) fn get_prefix(url: &Url) -> Result<PathBuf, Box<dyn std::error::Error + Send + Sync>> {
    match runtime_object_store::registry::source_scheme(url.scheme()) {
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
        // `object_store::parse_url` does not know this scheme.
        "sharepoint" => Ok(PathBuf::from(Path::from_url_path(url.path())?.to_string())),
        _ => {
            let source_scheme = runtime_object_store::registry::source_scheme(url.scheme());
            let source_url = runtime_object_store::registry::replace_scheme(url, source_scheme)?;
            // The error quotes the URL, which can hold credentials.
            let (_, obj_prefix) =
                object_store::ObjectStoreScheme::parse(&source_url).map_err(|error| {
                    error
                        .to_string()
                        .replace(source_url.as_str(), &format!("{source_scheme}://..."))
                })?;
            let obj_prefix_path = PathBuf::from(&obj_prefix.to_string()); // Convert to std::path::PathBuf
            Ok(obj_prefix_path)
        }
    }
}

/// Whether `url` names a whole `SharePoint` drive. The id of a user or a site can hold a dot:
/// `sharepoint://users/ann@example.com`.
#[must_use]
pub fn is_drive_root(url: &Url) -> bool {
    url.scheme() == "sharepoint"
        && url.host_str() != Some("me")
        && !url.path().trim_start_matches('/').contains('/')
}

fn parse_prefix_and_selection(
    url: &Url,
    suffix: Option<String>,
) -> Result<(String, Selection), Box<dyn std::error::Error + Send + Sync>> {
    let path = get_prefix(url)?;
    let prefix = path.to_string_lossy().to_string();

    let filename = path.file_name().unwrap_or_default().to_string_lossy();
    // A folder's name can hold a dot too: `reports.v1/`.
    if !url.path().ends_with('/') && !is_drive_root(url) && filename.contains('.') {
        let folder = prefix
            .strip_suffix(filename.as_ref())
            .unwrap_or_default()
            .to_string();
        return Ok((folder, Selection::Object(object_path(&prefix), suffix)));
    }
    Ok((prefix, suffix.map_or(Selection::All, Selection::Suffix)))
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
                Selection::Suffix(suffix) => format!("suffix {suffix}"),
            };
            (prefix, selection)
        };
        let expected = |prefix: &str, selection: &str| (prefix.to_string(), selection.to_string());

        assert_eq!(select("file:///tmp/", None), expected("tmp", "all"));
        assert_eq!(
            select("file:///tmp/", Some(".txt")),
            expected("tmp", "suffix .txt")
        );
        assert_eq!(
            select("s3://bucket/reports.v1/", Some(".txt")),
            expected("reports.v1", "suffix .txt")
        );
        // A suffix is compared as text, whatever its length.
        let long = format!(".{}", "x".repeat(200));
        assert_eq!(
            select("s3://bucket/reports.v1/", Some(&long)),
            expected("reports.v1", &format!("suffix {long}"))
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
            expected("tmp", "suffix .csv.gz")
        );
        for url in ["sftp://host/a%23b/", "ftp://host/50%25.txt"] {
            let error = get_prefix(&Url::parse(url).expect("valid url")).expect_err(url);
            assert!(error.to_string().contains("over FTP or SFTP"), "{error}");
        }
        let error = get_prefix(
            &Url::parse("smb://ann:CANARY1@host/share/?k=CANARY2#user=ann&pass=CANARY3")
                .expect("valid url"),
        )
        .expect_err("a scheme that is not known");
        assert!(!format!("{error} {error:?}").contains("CANARY"), "{error}");
        assert!(error.to_string().contains("smb://..."), "{error}");
        // The user of an Azure URL is the container.
        assert_eq!(
            select("abfs://data@account.dfs.core.windows.net/d/n.txt", None),
            expected("d/", "object d/n.txt")
        );
        assert_eq!(select("sftp://host//a//b/", None), expected("a/b", "all"));
        assert_eq!(
            select(
                "ftp://user:pw@ftp.example.com:21/path/to/file",
                Some(".txt")
            ),
            expected("path/to/file", "suffix .txt")
        );
        assert_eq!(
            select("sharepoint://drives/b!d1/Shared%20Documents/", Some(".txt")),
            expected("b!d1/Shared Documents", "suffix .txt")
        );
        assert_eq!(
            select("sharepoint://me/notes/n.txt", None),
            expected("notes/", "object notes/n.txt")
        );
        assert_eq!(
            select("sharepoint://me/n.txt", None),
            expected("", "object n.txt")
        );
        for root in ["", "/"] {
            assert_eq!(
                select(&format!("sharepoint://users/ann@example.com{root}"), None),
                expected("ann@example.com", "all")
            );
        }
        assert_eq!(
            select("sharepoint://users/ann@example.com/n.txt", None),
            expected("ann@example.com/", "object ann@example.com/n.txt")
        );
    }

    /// `SharePoint` walks each folder below the path it lists; most stores list nothing for the
    /// path of an object itself.
    #[test]
    fn lists_one_object_by_its_own_path_on_sharepoint_only() {
        use super::*;

        for (url, expected) in [
            ("sharepoint://me/notes/n.txt", "notes/n.txt"),
            (
                "sharepoint://users/ann@example.com/n.txt",
                "ann@example.com/n.txt",
            ),
            ("sharepoint://me/notes/", "notes"),
            ("s3://bucket/notes/n.txt", "notes"),
            ("sftp://host/notes/n.txt", "notes"),
        ] {
            let store = Arc::new(object_store::memory::InMemory::new());
            let url = Url::parse(url).expect("valid url");
            let ctx = ObjectStoreContext::try_new(store, &url, None).expect("parses");
            assert_eq!(ctx.listed_path(), Some(Path::from(expected)), "{url}");
        }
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
    async fn reads_only_the_file_beside_a_folder_of_its_name() {
        use super::*;
        use futures::TryStreamExt;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for location in ["d/a.txt", "d/a.txt/b.txt", "d/v.1/b.txt"] {
            let path = Path::parse(location).expect("a valid path");
            store.put(&path, "x".into()).await.expect("written");
        }
        for (url, expected) in [
            ("s3://bucket/d/a.txt", "d/a.txt"),
            ("s3://bucket/d/a.txt/", "d/a.txt/b.txt"),
            ("s3://bucket/d/v.1", "d/v.1/b.txt"),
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
    async fn tells_an_empty_file_from_a_folder_of_its_name() {
        use super::*;
        use futures::TryStreamExt;

        for (sizes, url, expected) in [
            (
                &[("d/a.txt", 0), ("d/a.txt/b.txt", 1)][..],
                "s3://bucket/d/a.txt",
                &["d/a.txt"][..],
            ),
            (
                &[("d/a.txt", 0), ("d/a.txt/b.txt", 1)],
                "s3://bucket/d/a.txt/",
                &["d/a.txt/b.txt"],
            ),
            (&[("d/a.txt", 0)], "s3://bucket/d/a.txt", &["d/a.txt"]),
            (
                &[("d/.txt", 1), ("d/n.txt", 1)],
                "s3://bucket/d/.txt",
                &["d/.txt"],
            ),
            (
                &[("d/.v/n.txt", 1), ("d/n.txt", 1)],
                "s3://bucket/d/.v",
                &["d/.v/n.txt"],
            ),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            for (location, size) in sizes {
                let path = Path::parse(location).expect("a valid path");
                let bytes = vec![b'x'; *size].into();
                store.put(&path, bytes).await.expect("written");
            }
            let parsed = Url::parse(url).expect("valid url");
            let ctx =
                ObjectStoreContext::try_new(store, &parsed, Some(".txt".into())).expect("parses");
            let found: Vec<String> = ctx
                .list()
                .map_ok(|meta| meta.location.to_string())
                .try_collect()
                .await
                .expect("lists");
            assert_eq!(found, expected, "{url} {sizes:?}");
        }
    }

    /// What a dataset on `d/a.txt` reads from a store that lists `keys` in this order. Without
    /// `readable`, each lookup is refused, as with credentials that can only list.
    #[tokio::test]
    async fn reads_a_file_or_a_folder_and_never_both() {
        use super::*;
        use futures::TryStreamExt;

        const LIST_ONLY: &str = "not allowed to read it to tell";
        for (readable, keys, expected) in [
            (
                true,
                &["d/a.txt", "d/a.txt/b.txt"][..],
                Ok(&["d/a.txt"][..]),
            ),
            (true, &["d/a.txt/", "d/a.txt/b.txt"], Ok(&["d/a.txt/b.txt"])),
            (
                true,
                &["d/a.txt 0", "d/a.txt/", "d/a.txt/b.txt"],
                Ok(&["d/a.txt 0"]),
            ),
            (true, &["d/a.txt/"], Ok(&[])),
            (true, &["d/a.txt0", "d/b.txt"], Ok(&[])),
            (false, &["d/a.txt", "d/a.txt/b.txt"], Ok(&["d/a.txt"])),
            (
                true,
                &["d/a.txt/ 7", "d/a.txt/b.txt"],
                Ok(&["d/a.txt/b.txt"]),
            ),
            (
                false,
                &["d/a.txt/b.txt", "error"],
                Err("the next page failed"),
            ),
            (false, &["d/a.txt 0"], Ok(&["d/a.txt 0"])),
            (false, &["d/a.txt 0", "d/a.txt/b.txt"], Err(LIST_ONLY)),
            (false, &["d/a.txt 0", "d/a.txt/"], Err(LIST_ONLY)),
            (false, &["d/a.txt/", "d/a.txt/b.txt"], Err(LIST_ONLY)),
            (true, &["d/a.txt/b.txt", "d/a.txt/"], Ok(&["d/a.txt/b.txt"])),
            (
                true,
                &["d/a.txt/b.txt", "d/a.txt"],
                Err("listed the folder first"),
            ),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(ListingStore {
                readable,
                keys: keys.to_vec(),
            });
            let url = Url::parse("s3://bucket/d/a.txt").expect("valid url");
            let ctx =
                ObjectStoreContext::try_new(store, &url, Some(".txt".into())).expect("parses");
            let found: Result<Vec<_>, _> = ctx.list().try_collect().await;
            match (found, expected) {
                (Ok(found), Ok(expected)) => {
                    let found: Vec<String> = found
                        .iter()
                        .map(|meta| {
                            let empty = if meta.size == 0 { " 0" } else { "" };
                            format!("{}{empty}", meta.location)
                        })
                        .collect();
                    assert_eq!(found, expected, "{readable} {keys:?}");
                }
                (Err(error), Err(expected)) => {
                    assert!(error.to_string().contains(expected), "{error}");
                }
                (found, expected) => panic!("{readable} {keys:?}: {found:?}, not {expected:?}"),
            }
        }
    }

    /// A query with a `LIMIT` reads no page of the listing that it does not need.
    #[tokio::test]
    async fn a_limit_stops_the_listing() {
        use super::*;
        use arrow_array::RecordBatch;

        for (readable, keys) in [
            (true, &["d/a.txt", "error"]),
            (false, &["d/a.txt", "error"]),
            (false, &["d/a.txt/b.txt", "error"]),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(ListingStore {
                readable,
                keys: keys.to_vec(),
            });
            let url = Url::parse("s3://bucket/d/a.txt").expect("valid url");
            let ctx = datafusion::prelude::SessionContext::new();
            let text = text::ObjectStoreTextTable::try_new(
                Arc::clone(&store),
                &url,
                Some(".txt".into()),
                None,
                None,
            );
            ctx.register_table("text", Arc::new(text.expect("parses")))
                .expect("registers");
            let metadata =
                metadata::ObjectStoreMetadataTable::try_new(store, &url, Some(".txt".into()));
            ctx.register_table("metadata", metadata.expect("parses"))
                .expect("registers");
            for table in ["text", "metadata"] {
                let query = format!("SELECT location FROM {table}");
                let limited = ctx.sql(&format!("{query} LIMIT 1")).await.expect("plans");
                let rows = limited.collect().await.expect("one row");
                assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

                // One file is all there is to read, and a folder can have more.
                let all = ctx.sql(&query).await.expect("plans").collect().await;
                let folder = keys[0] != "d/a.txt";
                assert_eq!(all.is_err(), folder, "{table} {keys:?}: {all:?}");
            }
        }
    }

    /// Lists `keys` in their order, as S3 does: a key that ends with `/` is an empty marker, one
    /// that ends with ` 0` an empty file, one that ends with `/ 7` holds data although its name
    /// is a marker's, and `error` is a page that fails.
    #[derive(Debug)]
    struct ListingStore {
        readable: bool,
        keys: Vec<&'static str>,
    }

    impl std::fmt::Display for ListingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ListingStore")
        }
    }

    impl ListingStore {
        fn meta(key: &str) -> super::ObjectMeta {
            let name = key.trim_end_matches(" 0").trim_end_matches(" 7");
            super::ObjectMeta {
                location: super::Path::parse(name).expect("a valid path"),
                last_modified: chrono::DateTime::UNIX_EPOCH,
                size: if key.ends_with(" 0") || key.ends_with('/') {
                    0
                } else {
                    7
                },
                e_tag: None,
                version: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl super::ObjectStore for ListingStore {
        async fn get_opts(
            &self,
            location: &super::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            assert!(options.head, "only looked up");
            let path = location.to_string();
            if !self.readable {
                return Err(object_store::Error::PermissionDenied {
                    path,
                    source: "refused".into(),
                });
            }
            let file = |key: &&&str| key.trim_end_matches(" 0") == path;
            let Some(key) = self.keys.iter().find(file) else {
                return Err(object_store::Error::NotFound {
                    path,
                    source: "no such key".into(),
                });
            };
            let meta = Self::meta(key);
            Ok(object_store::GetResult {
                range: 0..meta.size,
                payload: object_store::GetResultPayload::Stream(super::StreamExt::boxed(
                    futures::stream::empty(),
                )),
                meta,
                attributes: object_store::Attributes::default(),
                extensions: object_store::Extensions::default(),
            })
        }

        fn list(
            &self,
            prefix: Option<&super::Path>,
        ) -> super::BoxStream<'static, object_store::Result<super::ObjectMeta>> {
            let prefix = prefix.map_or_default(|prefix| format!("{prefix}/"));
            let listed: Vec<_> = self
                .keys
                .iter()
                .filter(|key| **key == "error" || key.starts_with(&prefix))
                .map(|key| match *key {
                    "error" => Err(object_store::Error::Generic {
                        store: "test",
                        source: "the next page failed".into(),
                    }),
                    key => Ok(Self::meta(key)),
                })
                .collect();
            super::StreamExt::boxed(futures::stream::iter(listed))
        }

        async fn put_opts(
            &self,
            _: &super::Path,
            _: object_store::PutPayload,
            _: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            Err(object_store::Error::NotImplemented {
                operation: "put_opts".into(),
                implementer: "ListingStore".into(),
            })
        }

        async fn put_multipart_opts(
            &self,
            _: &super::Path,
            _: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            Err(object_store::Error::NotImplemented {
                operation: "put_multipart_opts".into(),
                implementer: "ListingStore".into(),
            })
        }

        fn delete_stream(
            &self,
            _: super::BoxStream<'static, object_store::Result<super::Path>>,
        ) -> super::BoxStream<'static, object_store::Result<super::Path>> {
            super::StreamExt::boxed(futures::stream::empty())
        }

        async fn list_with_delimiter(
            &self,
            _: Option<&super::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            Err(object_store::Error::NotImplemented {
                operation: "list_with_delimiter".into(),
                implementer: "ListingStore".into(),
            })
        }

        async fn copy_opts(
            &self,
            _: &super::Path,
            _: &super::Path,
            _: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            Err(object_store::Error::NotImplemented {
                operation: "copy_opts".into(),
                implementer: "ListingStore".into(),
            })
        }
    }

    /// Keys that sort between `a.txt` and `a.txt/` do not make a scan forget the file, and the
    /// others are not kept.
    #[test]
    fn keeps_only_files_whose_marker_can_follow() {
        use super::*;

        let mut read = ReadFiles::default();
        for i in 0..10_000 {
            assert!(read.insert(&Path::from(format!("d/{i:05}.txt"))));
            assert_eq!(read.0.len(), 1);
        }
        for key in [
            "d/a.txt",
            "d/a.txt b",
            "d/a.txt-1",
            "d/a.txt-10",
            "d/a.txt.gz",
        ] {
            assert!(read.insert(&Path::from(key)), "{key}");
        }
        assert!(read.contains(&Path::from("d/a.txt")));
        assert!(!read.insert(&Path::from("d/a.txt")));
        assert!(!read.contains(&Path::from("d/a.txt/b.txt")));
        assert!(!read.contains(&Path::from("d/b.txt")));
        assert_eq!(read.0, []);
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
                .read(futures::stream::iter(listed).boxed())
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

    /// Only an object store lists folder markers, so an empty file of an FTP server is read
    /// without a lookup. The registry's dataset key does not change that.
    #[tokio::test]
    async fn looks_up_empty_files_by_the_source_scheme() {
        use super::*;
        use futures::TryStreamExt;

        for (url, kept) in [
            ("ftp://host/d/", 1),
            ("sftp://host/d/", 1),
            ("s3://bucket/d/", 0),
            ("ftp+spice-5b2262617265222c2274225d-aa://host/d/", 1),
            ("sftp+spice-5b2262617265222c2274225d-aa://host/d/", 1),
            ("s3+spice-5b2262617265222c2274225d-aa://bucket/d/", 0),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let empty = ObjectMeta {
                location: Path::from("d/empty.txt"),
                last_modified: chrono::DateTime::UNIX_EPOCH,
                size: 0,
                e_tag: None,
                version: None,
            };
            let url = Url::parse(url).expect("valid url");
            let ctx = ObjectStoreContext::try_new(store, &url, None).expect("parses");
            let found: Vec<_> = ctx
                .read(futures::stream::iter([Ok(empty)]).boxed())
                .try_collect()
                .await
                .expect("lists");
            assert_eq!(found.len(), kept, "{url}");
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

        assert!(resolve(listed.clone(), error(true)).is_none());
        for (found, expected) in [
            (Ok(meta(0, 1_000, Some("v1"))), listed.clone()),
            (Ok(meta(0, 2_000, Some("v1"))), meta(0, 2_000, None)),
            (Ok(meta(7, 1_000, Some("v1"))), meta(7, 1_000, None)),
        ] {
            let Some(Ok(Listed::File(resolved))) = resolve(listed.clone(), found) else {
                panic!("a file");
            };
            assert_eq!(resolved, expected);
        }

        // Refused, it can still be a marker. It hides no file, in either order.
        let refused = || {
            resolve(listed.clone(), error(false))
                .expect("a row")
                .expect("no error")
        };
        let file = || Listed::File(meta(7, 1_000, None));
        let read = |objects: Vec<Listed>| -> Vec<u64> {
            let mut seen = ReadFiles::default();
            let read = objects.into_iter().filter_map(|o| o.unless_read(&mut seen));
            read.map(|meta| meta.size).collect()
        };
        assert_eq!(read(vec![file(), refused()]), [7]);
        assert_eq!(read(vec![refused(), file()]), [0, 7]);
        assert_eq!(read(vec![file(), file()]), [7]);

        let timeout = object_store::Error::Generic {
            store: "S3",
            source: "timed out".into(),
        };
        assert!(matches!(
            resolve(listed, Err(timeout)),
            Some(Err(object_store::Error::Generic { .. }))
        ));
    }
}
