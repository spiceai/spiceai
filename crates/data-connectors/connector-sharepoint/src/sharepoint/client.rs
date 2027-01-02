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
use std::sync::Arc;

use bytes::Bytes;
use data_components::object::text::{ParseReservation, parse_memory_refusal};
use data_components::resilient_http::read_bounded_error_body;
use datafusion::execution::memory_pool::MemoryReservation;
use document_parse::{Document, DocumentParser, ParseMemory};
use futures::{Stream, StreamExt};

use graph_rs_sdk::{
    GraphClient, GraphFailure, GraphResult, ODataQuery, default_drive::DefaultDriveApiClient,
    drives::DrivesIdApiClient, error::ErrorMessage,
};

use http::Response;

use super::{drive_items::DriveItem, error::Error};

/// How much of a refusal's body to read for its message.
const MAX_ERROR_BODY_BYTES: usize = 1024;

/// A page of a Microsoft Graph list, left as JSON.
type PageResult = Result<Response<Result<serde_json::Value, ErrorMessage>>, GraphFailure>;

/// Sends a request that the SDK has built.
///
/// Use this instead of the SDK's own `send`: when the connection fails, that one converts the
/// error with a `From` implementation that calls itself without end.
pub(crate) async fn send(
    request: impl Future<Output = GraphResult<reqwest::RequestBuilder>>,
) -> Result<reqwest::Response, Box<GraphFailure>> {
    request
        .await?
        .send()
        .await
        .map_err(|e| Box::new(GraphFailure::ReqwestError(e.without_url())))
}

/// Represents all the ways a Sharepoint [Drive](https://learn.microsoft.com/en-us/graph/api/resources/drive?view=graph-rest-1.0) can be identified.
#[derive(Default, Debug, Clone, PartialEq)]
pub enum PublicDrivePtr {
    DriveId(String),
    DriveName(String),
    UserId(String),
    GroupId(String),
    GroupName(String),

    SiteId(String),
    SiteName(String),

    #[default]
    Me,
}

/// Represents all the ways a Sharepoint [DriveItem](https://learn.microsoft.com/en-us/graph/api/resources/driveitem?view=graph-rest-1.0) can be identified.
#[derive(Default, Debug, Clone, PartialEq)]
pub enum DriveItemPtr {
    ItemId(String),
    ItemPath(String),

    #[default]
    Root,
}

/// Parse a spicepod dataset's `from` string into its [`DrivePtr`] and [`DriveItemPtr`] components.
///
/// The input string is expected to follow the format:
/// `sharepoint:<drive_type>:<drive_id>/<item_type>:<item_value>`.
///
/// - `<drive_type>` can be "me", "drive", "driveId", "user", "group", "groupId", "site", or "siteId".
/// - `<drive_id>` (optional) is a string identifier corresponding to the drive type. Only empty if `drive_type` is "me".
/// - `<item_type>` can be "root", "item", or "path".
/// - `<item_value>` is a string identifier or path corresponding to the item type. Only empty if `drive_type` is "root".
///
/// # Returns
///
/// A `Result` containing a tuple `(DrivePtr, DriveItemPtr)` if the parsing is successful,
/// or an `Error` if the input format is invalid.
///
/// # Errors
///
/// This function will return an `Error::InvalidDriveFormat` if the input string does not match
/// the expected format or contains an unknown `drive_type` or `item_type`.
///
/// # Example Formats
/// - `"sharepoint:driveId:b!-RIj2DuyvEyV1T4NlOaMHk8XkS_I8MdFlUCq1BlcjgmhRfAj3-Z8RY2VpuvV_tpd/id:01KLLPFP5RRWHNEMUG75BKNGSRXGDRL5C4"`
/// - `"sharepoint:me/root"`
/// - `"sharepoint:drive:Documents/path:/Documents"`
/// - `"sharepoint:site:contoso.sharepoint.com/root"`
/// - `"sharepoint:user:48d31887-5fad-4d73-a9f5-3c356e68a038/path:/documents/reports"`
pub fn parse_from(from: &str) -> Result<(PublicDrivePtr, DriveItemPtr), Error> {
    let (drive, item) = from
        .trim_start_matches("sharepoint:")
        .split_once('/')
        .ok_or(Error::InvalidDriveFormat {
            input: from.to_string(),
        })?;

    let drive_ptr = match drive.split_once(':') {
        None => {
            if drive != "me" {
                return Err(Error::InvalidDriveFormat {
                    input: drive.to_string(),
                });
            }
            PublicDrivePtr::Me
        }
        Some(("siteId", id)) => PublicDrivePtr::SiteId(id.to_string()),
        Some(("site", name)) => PublicDrivePtr::SiteName(name.to_string()),
        Some(("driveId", id)) => PublicDrivePtr::DriveId(id.to_string()),
        Some(("drive", name)) => PublicDrivePtr::DriveName(name.to_string()),
        Some(("user", id)) => PublicDrivePtr::UserId(id.to_string()),
        Some(("groupId", id)) => PublicDrivePtr::GroupId(id.to_string()),
        Some(("group", name)) => PublicDrivePtr::GroupName(name.to_string()),
        _ => {
            return Err(Error::InvalidDriveFormat {
                input: drive.to_string(),
            });
        }
    };

    let item_ptr = match item.split_once(':') {
        None => {
            if item != "root" {
                return Err(Error::InvalidDriveFormat {
                    input: item.to_string(),
                });
            }
            DriveItemPtr::Root
        }
        Some(("id", id)) => DriveItemPtr::ItemId(id.to_string()),
        Some(("path", path)) => DriveItemPtr::ItemPath(path.to_string()),
        _ => {
            return Err(Error::InvalidDriveFormat {
                input: item.to_string(),
            });
        }
    };

    Ok((drive_ptr, item_ptr))
}

/// Unique identifier for a drive. This is a subset of the `DrivePtr` enum types that uniquely identify a drive.
#[derive(Default, Debug, Clone, PartialEq)]
enum DrivePtr {
    DriveId(String),
    UserId(String),
    GroupId(String),
    SiteId(String),

    #[default]
    Me,
}

/// Resolves a `DrivePtr` into a `DriveId`. This ensures that the `DriveId` is unique and can be used to fetch drive items.
async fn resolve_drive_ptr(
    client: Arc<GraphClient>,
    drive: &PublicDrivePtr,
) -> Result<DrivePtr, Error> {
    match drive {
        PublicDrivePtr::DriveId(id) => Ok(DrivePtr::DriveId(id.clone())),
        PublicDrivePtr::UserId(id) => Ok(DrivePtr::UserId(id.clone())),
        PublicDrivePtr::GroupId(id) => Ok(DrivePtr::GroupId(id.clone())),
        PublicDrivePtr::SiteId(id) => Ok(DrivePtr::SiteId(id.clone())),
        PublicDrivePtr::Me => Ok(DrivePtr::Me),
        PublicDrivePtr::DriveName(name) => {
            let pages = client
                .drives()
                .list_drive()
                .select(&["id", "name"])
                .paging()
                .stream();
            let drive_id = find_by_name("drive", name, pages, "name")
                .await?
                .ok_or_else(|| Error::DriveNotFound {
                    drive: name.clone(),
                })?;
            Ok(DrivePtr::DriveId(drive_id))
        }
        PublicDrivePtr::GroupName(name) => {
            let pages = client
                .groups()
                .list_group()
                .select(&["id", "displayName"])
                .paging()
                .stream();
            let group_id = find_by_name("group", name, pages, "displayName")
                .await?
                .ok_or_else(|| Error::GroupNotFound {
                    group: name.clone(),
                })?;

            // Check if the group has a drive. The list above can't do this (with an $expand).
            let request = client.group(&group_id).drive().get_drive();
            match send(request.build()).await {
                Err(_) => {
                    return Err(Error::GroupHasNoDrive {
                        group: name.clone(),
                    });
                }
                Ok(r) if !r.status().is_success() => {
                    return Err(Error::GroupHasNoDrive {
                        group: name.clone(),
                    });
                }
                Ok(_) => {
                    tracing::debug!("Found a drive for sharepoint group '{name}'");
                }
            }

            Ok(DrivePtr::GroupId(group_id))
        }
        PublicDrivePtr::SiteName(name) => {
            let pages = client
                .sites()
                .list_site()
                .select(&["id", "name"])
                .paging()
                .stream();
            let site_id = find_by_name("site", name, pages, "name")
                .await?
                .ok_or_else(|| Error::SiteNotFound { site: name.clone() })?;
            // Check if the site has a drive. The list above can't do this (with an $expand).
            let request = client.site(&site_id).drive().get_drive();
            match send(request.build()).await {
                Err(_) => {
                    return Err(Error::SiteHasNoDrive { site: name.clone() });
                }
                Ok(r) if !r.status().is_success() => {
                    return Err(Error::SiteHasNoDrive { site: name.clone() });
                }
                Ok(_) => {
                    tracing::debug!("Found a drive for sharepoint site '{name}'");
                }
            }
            Ok(DrivePtr::SiteId(site_id))
        }
    }
}

/// Possible Microsoft Graph API endpoints to retrieve drive items, determined by the `DrivePtr` variant.
enum DriveApi {
    Id(DrivesIdApiClient),
    Default(DefaultDriveApiClient),
}

#[derive(Clone)]
pub struct SharepointClient {
    client: Arc<GraphClient>,
    drive: DrivePtr,
    drive_item: DriveItemPtr,
}

impl SharepointClient {
    pub async fn new(client: Arc<GraphClient>, from: &str) -> Result<Self, Error> {
        let (drive, drive_item) = parse_from(from)?;
        tracing::trace!("Parsed drive: {drive:?}, drive_item: {drive_item:?}");

        // Resolve `PublicDrivePtr`s into internal `DrivePtr`.
        let drive = resolve_drive_ptr(Arc::clone(&client), &drive).await?;

        Ok(Self {
            client,
            drive,
            drive_item,
        })
    }

    /// Returns the appropriate [`DriveApi`] for the given [`InternalDrivePtr`].
    fn drive_client(&self) -> DriveApi {
        match &self.drive {
            DrivePtr::DriveId(drive_id) => DriveApi::Id(self.client.drive(drive_id)),
            DrivePtr::UserId(user_id) => DriveApi::Default(self.client.user(user_id).drive()),
            DrivePtr::SiteId(site_id) => DriveApi::Default(self.client.site(site_id).drive()),
            DrivePtr::Me => DriveApi::Default(self.client.me().drive()),
            DrivePtr::GroupId(group_id) => DriveApi::Default(self.client.group(group_id).drive()),
        }
    }

    /// Streams pages of drive items from the Microsoft Graph API for the [`SharepointListExec`]'s selected drive and drive item.
    pub(crate) fn stream_drive_items(
        self: Arc<Self>,
        limit: Option<usize>,
    ) -> Result<impl Stream<Item = PageResult>, Box<GraphFailure>> {
        // Request docs: `<https://learn.microsoft.com/en-us/graph/api/driveitem-get?view=graph-rest-1.0&tabs=http#http-request>`
        let mut req = match self.drive_client() {
            DriveApi::Id(client) => match &self.drive_item {
                DriveItemPtr::ItemId(id) => client.item(id).list_children(),
                DriveItemPtr::ItemPath(path) => {
                    client.item_by_path(format!(":{path}:")).list_children()
                }
                DriveItemPtr::Root => client.item_by_path("").list_children(),
            },

            DriveApi::Default(client) => match &self.drive_item {
                DriveItemPtr::ItemId(id) => client.item(id).list_children(),
                DriveItemPtr::ItemPath(path) => {
                    client.item_by_path(format!(":{path}:")).list_children()
                }
                DriveItemPtr::Root => client.item_by_path("").list_children(),
            },
        };
        tracing::trace!("Streaming drive items from url={:#?}", req.url());

        // LIMIT `value`
        if let Some(value) = limit {
            req = req.top(value.to_string());
        }

        // TODO: Implement the following to improve efficiency.
        // req.filter() // `WHERE <expr>`
        // req.order_by() // `ORDER BY <expr>`
        // req.expand() // To include file content

        // `serde_json::Value`, not a typed page: the SDK replaces a typed page's deserialization
        // error with an empty `ErrorMessage`.
        req.paging().stream::<serde_json::Value>().map_err(Box::new)
    }

    /// Returns the content of the drive item `item`, charged to `reservation` as it is
    /// read, so a file the query memory pool cannot hold is refused instead of exhausting
    /// the process. On success the reservation keeps the charge for the returned bytes.
    pub(crate) async fn get_drive_item_content(
        &self,
        item: &DriveItem,
        reservation: &MemoryReservation,
    ) -> Result<Bytes, Error> {
        let request = match self.drive_client() {
            DriveApi::Id(client) => client.item(&item.id).get_items_content(),
            DriveApi::Default(client) => client.item(&item.id).get_items_content(),
        };
        let resp = send(request.build())
            .await
            .map_err(|source| Error::MicrosoftGraphFailure { source })?;
        // The SDK returns a refusal as a response, so its body would otherwise read as the file.
        let status = resp.status();
        if !status.is_success() {
            let body = read_bounded_error_body(resp, MAX_ERROR_BODY_BYTES).await;
            let message = serde_json::from_str::<ErrorMessage>(&body)
                .ok()
                .and_then(|e| e.message())
                .unwrap_or(body);
            return Err(Error::DownloadRefused {
                name: item.name.clone(),
                id: item.id.clone(),
                status: status.as_u16(),
                message: message.trim_end_matches('.').to_string(),
            });
        }
        http_body_limit::read_bytes(resp, http_body_limit::Limit::Reserve(reservation))
            .await
            .map_err(|source| match source {
                http_body_limit::Error::Read { source } => Error::MicrosoftGraphFailure {
                    source: Box::new(GraphFailure::ReqwestError(source.without_url())),
                },
                source @ http_body_limit::Error::MemoryLimit { .. } => {
                    Error::FileContentMemoryLimit {
                        name: item.name.clone(),
                        source,
                    }
                }
                source => Error::FileContentRead {
                    name: item.name.clone(),
                    source,
                },
            })
    }

    /// Downloads the file content for each drive item. Assumes that each field in `items` is in the `drive`.
    /// The entry of an item with nothing to download, such as a folder, is `None`.
    ///
    /// Each file, what parsing it allocates, and then the text made from it, are charged to
    /// `reservation` before they are held, and the charge for the returned text stays with
    /// `reservation`.
    pub(crate) async fn get_file_content(
        &self,
        items: &[DriveItem],
        formatter: Option<Arc<dyn DocumentParser>>,
        reservation: &MemoryReservation,
    ) -> Result<Vec<Option<String>>, Error> {
        let mut content: Vec<Option<String>> = Vec::with_capacity(items.len());
        for item in items {
            if !item.has_content() {
                content.push(None);
                continue;
            }
            let held_before = reservation.size();
            let raw = self.get_drive_item_content(item, reservation).await?;
            let memory_limit =
                |source: datafusion::error::DataFusionError| Error::FileContentMemoryLimit {
                    name: item.name.clone(),
                    source: http_body_limit::Error::MemoryLimit { source },
                };

            let text = if let Some(formatter) = &formatter {
                // Held until the text is taken from the document, then released.
                let parse_memory = Arc::new(ParseReservation::new(reservation.new_empty()));
                let parsed = formatter
                    .parse_within(&raw, Arc::clone(&parse_memory) as Arc<dyn ParseMemory>)
                    .await
                    .and_then(Document::into_flat_utf8);
                let text = match parsed {
                    Ok(text) => text,
                    Err(document_parse::Error::MemoryLimit { source, .. }) => {
                        return Err(memory_limit(parse_memory_refusal(source)));
                    }
                    Err(source) => return Err(Error::DocumentParsing { source }),
                };
                drop(raw);
                text
            } else {
                // Valid UTF-8 becomes the text, reusing the buffer it was read into.
                match String::from_utf8(Vec::from(raw)) {
                    Ok(text) => text,
                    Err(invalid) => {
                        // Each invalid byte can become a three-byte replacement character.
                        reservation
                            .try_grow(invalid.as_bytes().len().saturating_mul(3))
                            .map_err(memory_limit)?;
                        String::from_utf8_lossy(invalid.as_bytes()).into_owned()
                    }
                }
            };
            // The text replaces the bytes it was made from.
            reservation
                .try_resize(held_before.saturating_add(text.len()))
                .map_err(memory_limit)?;
            content.push(Some(text));
        }
        Ok(content)
    }
}

impl std::fmt::Debug for SharepointClient {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "SharepointClient drive={:?} drive_item={:?}",
            self.drive, self.drive_item
        )
    }
}

/// How many names the "not found" warning lists.
const MAX_LISTED_NAMES: usize = 100;

/// Returns the ID of the one object called `name` in `pages`, a Microsoft Graph list of drives,
/// groups or sites. `name_key` is the property that holds an object's name.
///
/// # Errors
///
/// Returns [`Error::AmbiguousName`] when several objects have that name: Graph does not keep names
/// unique, and choosing one could read another drive's data.
async fn find_by_name(
    kind: &'static str,
    name: &str,
    pages: Result<impl Stream<Item = PageResult>, GraphFailure>,
    name_key: &str,
) -> Result<Option<String>, Error> {
    let graph_failure = |source: GraphFailure| Error::MicrosoftGraphFailure {
        source: Box::new(source),
    };
    let mut pages = Box::pin(pages.map_err(graph_failure)?);
    let mut ids: Vec<String> = Vec::new();
    let mut others: Vec<String> = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.map_err(graph_failure)?;
        let status = page.status();
        let body = page
            .into_body()
            .map_err(|e| graph_failure(GraphFailure::ErrorMessage(e)))?;
        if !status.is_success() {
            return Err(graph_failure(GraphFailure::ErrorMessage(
                serde_json::from_value(body).unwrap_or_default(),
            )));
        }
        let Some(objects) = body.get("value").and_then(serde_json::Value::as_array) else {
            return Err(graph_failure(GraphFailure::error_kind(
                std::io::ErrorKind::InvalidData,
                "Unexpected response from list operation in Microsoft Graph",
            )));
        };
        for object in objects {
            let property = |key: &str| object.get(key).and_then(serde_json::Value::as_str);
            match (property(name_key), property("id")) {
                (Some(found), Some(id)) if found == name => {
                    if !ids.iter().any(|known| known == id) {
                        ids.push(id.to_string());
                    }
                }
                (Some(found), Some(_)) if others.len() < MAX_LISTED_NAMES => {
                    others.push(format!("'{found}'"));
                }
                (Some(_), Some(_)) => {}
                _ => tracing::debug!("Microsoft Graph listed a {kind} without a name or an id"),
            }
        }
    }

    if ids.len() > 1 {
        return Err(Error::AmbiguousName {
            kind,
            name: name.to_string(),
            ids,
        });
    }
    if ids.is_empty() {
        let subject = match kind {
            "drive" => "Drive with name",
            "group" => "Group with name",
            _ => "Site",
        };
        tracing::warn!(
            "{subject} '{name}' is not found. Available {kind}s: {}.",
            others.join(", ")
        );
    }
    Ok(ids.pop())
}

#[cfg(test)]
mod tests {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use crate::sharepoint::drive_items::{
        drive_items_to_record_batch,
        tests::{format_columns, recorded_drive_items},
    };

    use super::*;

    #[tokio::test]
    async fn folders_have_no_content() {
        // Content is fetched only for files, so this client never sends a request.
        let client = SharepointClient::new(
            Arc::new(GraphClient::new("unused-test-token")),
            "sharepoint:me/root",
        )
        .await
        .expect("client for 'me/root' should build without a request");
        let folders: Vec<DriveItem> = recorded_drive_items()
            .into_iter()
            .filter(|item| !item.has_content())
            .collect();

        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let content = client
            .get_file_content(&folders, None, &reservation)
            .await
            .expect("folders should not be downloaded");
        let batch = drive_items_to_record_batch(&folders, Some(content))
            .expect("drive items should convert to a record batch");

        assert_eq!(
            format_columns(&batch, &["name", "content"]),
            "+---------+---------+\n\
             | name    | content |\n\
             +---------+---------+\n\
             | General | NULL    |\n\
             +---------+---------+"
        );
    }
}
