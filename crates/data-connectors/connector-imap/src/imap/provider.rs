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

use std::{collections::HashMap, net::TcpStream, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use async_trait::async_trait;
use chrono::{DateTime, FixedOffset};
use datafusion::{
    catalog::{Session, TableProvider, streaming::StreamingTable},
    datasource::TableType,
    error::{DataFusionError, Result as DataFusionResult},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown},
    physical_plan::{ExecutionPlan, stream::RecordBatchReceiverStream, streaming::PartitionStream},
};
use imap_proto::Address;
use mailparse::{MailHeaderMap, dateparse, parse_content_type, parse_headers, parse_mail};
use snafu::prelude::*;

use super::{
    EmailMessage, Error, FailedToLogoutSnafu, FetchMessagesSnafu, ImapTableProvider,
    SearchMessagesSnafu, search,
};

/// An authenticated IMAP session with the dataset's mailbox selected.
type MailboxSession = ::imap::Session<Box<dyn ::imap::ImapConnection>>;

/// Most messages one `UID FETCH` asks for.
///
/// A scan fetches, decodes and hands on one page at a time, so what it holds in
/// memory tracks the page rather than the mailbox.
const MAX_PAGE_MESSAGES: usize = 256;

/// Most raw message bytes, by `RFC822.SIZE`, that one `BODY.PEEK[]` fetch asks
/// for.
///
/// The server sends the whole raw message, attachments included, and the client
/// buffers a command's complete response before returning it, so the page's
/// message count alone does not bound the bytes held. A message larger than
/// this is fetched on a page of its own.
const MAX_PAGE_BYTES: u64 = 32 * 1024 * 1024;

/// Most UIDs one `RFC822.SIZE` request asks for.
///
/// Even when no two UIDs are contiguous, 512 ten-digit UIDs and their separators
/// keep the identifier set under 6 KB, within the 8 KB command line RFC 7162
/// recommends servers accept. Pages are smaller still.
const MAX_SIZE_REQUEST_UIDS: usize = 512;

// A page's identifier set must fit in a size request's.
const _: () = assert!(MAX_PAGE_MESSAGES <= MAX_SIZE_REQUEST_UIDS);

/// Batches a scan may have fetched ahead of the consumer.
const PREFETCH_PAGES: usize = 2;

/// The message attributes a scan asks the server for, given whether the table
/// has a `content` column.
///
/// `ENVELOPE` backs the nine header columns and is always needed, and `INTERNALDATE` stands in for
/// a `Date:` header that is missing or unreadable. `BODY.PEEK[]`
/// is the *entire* raw message — every MIME part, attachments included — and is
/// read only to populate `content`, so a table without that column does not ask
/// for it: transferring a mailbox's attachments only to discard them dominates
/// scan cost (#12045).
///
/// `BODY.PEEK[HEADER]` is asked for in neither case. No column is built from
/// `Fetch::header()`; the header columns come from `ENVELOPE`, and `content`
/// comes from the raw message, which carries its own headers.
///
/// `.PEEK` keeps the server from setting `\Seen`, so a scan never mutates the
/// mailbox.
fn fetch_query(fetch_content: bool) -> &'static str {
    if fetch_content {
        "(ENVELOPE INTERNALDATE BODY.PEEK[])"
    } else {
        "(ENVELOPE INTERNALDATE)"
    }
}

/// Split ascending `uids` into the pages a content scan fetches, in order.
///
/// A page holds at most `max_messages` messages whose `RFC822.SIZE`s sum to at
/// most `max_bytes`. A message larger than `max_bytes` gets a page of its own,
/// and so does a message the server reported no size for, so that it is still
/// read (or found expunged) without being grouped with others on a size the scan
/// never learned. Every UID appears on exactly one page.
fn content_pages(
    uids: &[u32],
    sizes: &HashMap<u32, u32>,
    max_messages: usize,
    max_bytes: u64,
) -> Vec<Vec<u32>> {
    let mut pages = Vec::new();
    let mut page: Vec<u32> = Vec::new();
    let mut page_bytes: u64 = 0;

    for &uid in uids {
        let Some(size) = sizes.get(&uid).map(|size| u64::from(*size)) else {
            if !page.is_empty() {
                pages.push(std::mem::take(&mut page));
                page_bytes = 0;
            }
            pages.push(vec![uid]);
            continue;
        };

        if !page.is_empty()
            && (page.len() >= max_messages || page_bytes.saturating_add(size) > max_bytes)
        {
            pages.push(std::mem::take(&mut page));
            page_bytes = 0;
        }

        page.push(uid);
        page_bytes = page_bytes.saturating_add(size);
    }

    if !page.is_empty() {
        pages.push(page);
    }

    pages
}

fn decode(value: &[u8]) -> String {
    match String::from_utf8(value.to_vec()) {
        Ok(s) => s,
        Err(_) => charset::decode_latin1(value).to_string(),
    }
}

/// Deepest multipart nesting a message's text body is looked for in.
///
/// Matches Postfix's default `mime_nesting_limit`. Splitting a multipart part
/// scans its bytes for its boundary, so the work to walk a message grows with
/// its size times its depth; the cap bounds that work. A deeper message's
/// content is its raw decoded bytes, as for a message that cannot be parsed.
const MAX_MIME_DEPTH: usize = 100;

/// Most MIME parts a message's text body is looked for in, the message itself
/// included. A message with more parts is handled as one too deep.
const MAX_MIME_PARTS: usize = 10_000;

/// A MIME part found while walking a message: its bytes, headers included, are
/// `raw[start..end]`.
struct MimePart {
    start: usize,
    end: usize,
    depth: usize,
    /// Whether the part is a direct child of a `multipart/digest`, whose parts
    /// default to `message/rfc822` rather than `text/plain`.
    in_digest: bool,
}

/// The parts of a message that can hold its text body, as byte ranges of the
/// raw message.
struct TextParts {
    /// `text/plain` parts without subparts, in depth-first order.
    plain: Vec<(usize, usize)>,
    /// `text/html` parts without subparts, in depth-first order.
    html: Vec<(usize, usize)>,
    /// The end of the top-level part's own body: before its first boundary
    /// when it is multipart, else the end of the message.
    root_body_end: usize,
}

/// The first index at or after `start` where a line of `data` starts with
/// `key`, counting `start` itself as the start of a line.
///
/// `mailparse` splits multipart bodies at the same positions.
fn find_line_prefix(data: &[u8], start: usize, key: &[u8]) -> Option<usize> {
    let mut ix = start;
    loop {
        if data.get(ix..)?.starts_with(key) {
            return Some(ix);
        }
        let newline = data.get(ix..)?.iter().position(|&b| b == b'\n')?;
        ix += newline + 1;
    }
}

/// `ix`, moved back over one LF or CRLF that ends `data[start..ix]`, so the
/// line break before a boundary belongs to the boundary.
fn strip_trailing_crlf(data: &[u8], start: usize, mut ix: usize) -> usize {
    if ix > start && data.get(ix - 1) == Some(&b'\n') {
        ix -= 1;
        if ix > start && data.get(ix - 1) == Some(&b'\r') {
            ix -= 1;
        }
    }
    ix
}

/// Walk a raw message's MIME tree without recursion and find the parts that can
/// hold its text body.
///
/// The parts are split as `mailparse::parse_mail` splits them, but the tree is
/// walked with an explicit stack, so a deeply nested message cannot exhaust the
/// thread's stack. Returns `None` when `mailparse` could not parse the message,
/// or when it is nested deeper than [`MAX_MIME_DEPTH`] or has more than
/// [`MAX_MIME_PARTS`] parts.
fn find_text_parts(raw: &[u8]) -> Option<TextParts> {
    let mut found = TextParts {
        plain: Vec::new(),
        html: Vec::new(),
        root_body_end: raw.len(),
    };
    let mut stack = vec![MimePart {
        start: 0,
        end: raw.len(),
        depth: 0,
        in_digest: false,
    }];
    let mut parts_seen = 1;
    let mut children = Vec::new();

    while let Some(part) = stack.pop() {
        let data = raw.get(part.start..part.end)?;
        let (headers, ix_body) = parse_headers(data).ok()?;
        let ctype = headers
            .get_first_value("Content-Type")
            .map(|value| parse_content_type(&value));
        let mimetype = match &ctype {
            Some(ctype) => ctype.mimetype.as_str(),
            None if part.in_digest => "message/rfc822",
            None => "text/plain",
        };
        let boundary = ctype
            .as_ref()
            .and_then(|ctype| ctype.params.get("boundary"))
            .filter(|_| mimetype.starts_with("multipart/") && data.len() > ix_body)
            .map(|boundary| format!("--{boundary}"));

        children.clear();
        if let Some(boundary) = boundary {
            let boundary = boundary.as_bytes();
            let in_digest = mimetype == "multipart/digest";
            if let Some(ix_boundary_start) = find_line_prefix(data, ix_body, boundary) {
                if part.depth == 0 {
                    found.root_body_end = strip_trailing_crlf(data, ix_body, ix_boundary_start);
                }
                let mut ix_boundary_end = ix_boundary_start + boundary.len();
                while let Some(newline) = data
                    .get(ix_boundary_end..)
                    .and_then(|rest| rest.iter().position(|&b| b == b'\n'))
                {
                    let ix_part_start = ix_boundary_end + newline + 1;
                    let ix_part_boundary_start = find_line_prefix(data, ix_part_start, boundary);
                    let ix_part_end = ix_part_boundary_start.map_or(data.len(), |ix| {
                        strip_trailing_crlf(data, ix_part_start, ix)
                    });

                    parts_seen += 1;
                    if part.depth >= MAX_MIME_DEPTH || parts_seen > MAX_MIME_PARTS {
                        return None;
                    }
                    children.push(MimePart {
                        start: part.start + ix_part_start,
                        end: part.start + ix_part_end,
                        depth: part.depth + 1,
                        in_digest,
                    });

                    ix_boundary_end =
                        ix_part_boundary_start.map_or(data.len(), |ix| ix + boundary.len());
                    if ix_boundary_end + 2 > data.len()
                        || data.get(ix_boundary_end..ix_boundary_end + 2) == Some(b"--".as_slice())
                    {
                        break;
                    }
                }
            }
        }

        if children.is_empty() {
            if mimetype.eq_ignore_ascii_case("text/plain") {
                found.plain.push((part.start, part.end));
            } else if mimetype.eq_ignore_ascii_case("text/html") {
                found.html.push((part.start, part.end));
            }
        } else {
            // Popped last-in first-out, so the first child is walked next.
            stack.extend(children.drain(..).rev());
        }
    }

    Some(found)
}

/// The decoded body of the first part in `parts` whose body decodes.
///
/// Each part is a `text/*` part without subparts, so parsing it on its own
/// does not descend any further.
fn first_decoded_body(raw: &[u8], parts: &[(usize, usize)]) -> Option<String> {
    parts
        .iter()
        .find_map(|&(start, end)| parse_mail(raw.get(start..end)?).ok()?.get_body().ok())
}

/// Extract the human-readable text body from a raw RFC822 message.
///
/// The IMAP `BODY.PEEK[]` fetch returns the entire raw message — MIME headers,
/// multipart boundaries, and body parts still in their
/// `Content-Transfer-Encoding` (base64 / quoted-printable). Storing that
/// verbatim made `content` both bloated (attachment bytes and headers inline)
/// and, for the common base64 `text/plain` case, unreadable gibberish rather
/// than the message body (see #11549).
///
/// This walks the MIME tree preferring the decoded `text/plain` part, falls
/// back to the `text/html` part, then to the top-level decoded body, and
/// finally to the raw decoded bytes if the message cannot be parsed or is too
/// deeply nested or has too many parts to walk — so content is never silently
/// dropped. Attachment part bytes are never returned.
///
/// `ParsedMail::get_body` applies a part's `Content-Transfer-Encoding` and
/// charset. The message is never parsed whole with `mailparse::parse_mail`,
/// which recurses once per nesting level: only single parts that cannot nest
/// are.
fn extract_text_body(raw: &[u8]) -> String {
    if let Some(parts) = find_text_parts(raw) {
        if let Some(text) =
            first_decoded_body(raw, &parts.plain).or_else(|| first_decoded_body(raw, &parts.html))
        {
            return text;
        }
        // The top-level part cut before its first boundary: its headers and
        // its own body, without the parts that could nest.
        if let Some(body) = raw
            .get(..parts.root_body_end)
            .and_then(|top| parse_mail(top).ok())
            .and_then(|top| top.get_body().ok())
        {
            return body;
        }
    }

    // Parsing failed entirely — preserve the raw content rather than dropping it.
    decode(raw)
}

/// Parse an RFC822 `Date:` header into milliseconds since the Unix epoch.
///
/// `mailparse::dateparse` returns whole **seconds** since the epoch, but the
/// `date` column is stored in a `Timestamp(Millisecond)` array. The value must
/// therefore be scaled by 1000; without it every timestamp is 1000x too small
/// and — because a mailbox's dates span only a few million seconds — the entire
/// mailbox collapses onto a single near-epoch instant (see #11547).
fn parse_date_millis(raw: &str) -> Result<i64, mailparse::MailParseError> {
    dateparse(raw).map(|seconds| seconds.saturating_mul(1000))
}

/// `raw` with every comment, which may hold others and stand between any two parts of a date
/// (RFC 5322 §4.3), replaced by spaces.
fn without_comments(raw: &str) -> String {
    let (mut depth, mut escaped) = (0_usize, false);
    raw.chars()
        .map(|c| {
            let in_comment = depth > 0;
            match c {
                _ if escaped => escaped = false,
                '\\' if in_comment => escaped = true,
                '(' => depth += 1,
                ')' if in_comment => depth -= 1,
                _ => {}
            }
            if in_comment || depth > 0 { ' ' } else { c }
        })
        .collect()
}

/// When a message was sent, in milliseconds since the Unix epoch, or `None` when neither its
/// `Date:` header nor the server says.
///
/// A header that is missing or cannot be read gives way to `received`, the message's
/// `INTERNALDATE`, as RFC 5256 §2.2 defines a sent date.
fn sent_date_millis(
    header: Option<&[u8]>,
    received: impl FnOnce() -> Option<DateTime<FixedOffset>>,
) -> Option<i64> {
    header
        .and_then(|raw| {
            let raw = without_comments(&decode(raw));
            // `dateparse` reads forms RFC 5322 does not allow, but it takes a time zone for the
            // seconds when a header leaves those out, and returns 0 for text that holds no date.
            DateTime::parse_from_rfc2822(raw.trim())
                .map(|date| date.timestamp_millis())
                .ok()
                .or_else(|| parse_date_millis(&raw).ok().filter(|millis| *millis != 0))
        })
        .or_else(|| received().map(|date| date.timestamp_millis()))
}

/// The addresses of an envelope field.
///
/// A group such as `team: a@example.com, b@example.com;` arrives as its members between two
/// markers with no host: the first holds the group's name, the last nothing (RFC 3501 §7.4.2).
/// The members are returned and the markers are not, so `undisclosed-recipients:;` is an empty
/// list. A name with no host that no end marker follows is an address of its own, such as `root`.
fn addresses(list: &[Address<'_>]) -> Vec<Option<String>> {
    list.iter()
        .enumerate()
        .filter_map(|(i, address)| {
            let mailbox = address.mailbox.as_deref().map(decode);
            match (mailbox, address.host.as_deref().map(decode)) {
                (Some(mailbox), Some(host)) => Some(format!("{mailbox}@{host}")),
                (None, Some(host)) => Some(format!("@{host}")),
                (Some(mailbox), None) => {
                    let starts_group = list[i + 1..]
                        .iter()
                        .find(|next| next.host.is_none())
                        .is_some_and(|next| next.mailbox.is_none());
                    (!starts_group).then_some(mailbox)
                }
                (None, None) => None,
            }
        })
        .map(Some)
        .collect()
}

impl ImapTableProvider {
    /// Decode one `FETCH` response into rows.
    fn decode_messages(
        &self,
        fetches: &::imap::types::Fetches,
    ) -> Result<Vec<EmailMessage>, Error> {
        let mut messages = Vec::with_capacity(fetches.len());

        for message in fetches.iter() {
            let envelope = message.envelope().ok_or(Error::EnvelopeNotFound {
                segment: "envelope".to_string(),
            })?;
            let subject = envelope.subject.as_ref().map(|v| decode(v));
            let date = sent_date_millis(envelope.date.as_deref(), || message.internal_date())
                .ok_or(Error::EnvelopeNotFound {
                    segment: "date".to_string(),
                })?;
            let message_id = envelope.message_id.as_ref().map(|v| decode(v));
            let in_reply_to = envelope.in_reply_to.as_ref().map(|v| decode(v));
            let message_froms = envelope.from.as_deref().map(addresses);
            let message_tos = envelope.to.as_deref().map(addresses);
            let message_ccs = envelope.cc.as_deref().map(addresses);
            let message_blind_ccs = envelope.bcc.as_deref().map(addresses);
            let message_reply_tos = envelope.reply_to.as_deref().map(addresses);
            let body = if self.fetch_content {
                message.body().map(extract_text_body)
            } else {
                None
            };

            messages.push(EmailMessage {
                date,
                subject,
                from: message_froms,
                to: message_tos,
                cc: message_ccs,
                bcc: message_blind_ccs,
                reply_to: message_reply_tos,
                message_id,
                in_reply_to,
                body,
            });
        }

        Ok(messages)
    }
}

/// One scan of the mailbox, run on a blocking thread and handed on a page at a
/// time.
#[derive(Debug, Clone)]
struct MailboxScan {
    provider: ImapTableProvider,
    schema: SchemaRef,
    /// `SEARCH` criteria from the pushed-down filters, or `None` to scan the
    /// whole mailbox.
    criteria: Option<String>,
    limit: Option<usize>,
}

impl MailboxScan {
    /// Log in over `tcp` and fetch pages until the consumer closes or the scan has returned its
    /// row limit. Blocks the calling thread.
    fn run(
        &self,
        tcp: TcpStream,
        is_closed: impl Fn() -> bool,
        mut emit: impl FnMut(RecordBatch) -> bool,
    ) -> DataFusionResult<()> {
        let mut remaining = self.limit;
        if remaining == Some(0) || is_closed() {
            return Ok(());
        }
        let mut session = self.provider.session.login(tcp)?;
        let uids = self.candidate_uids(&mut session)?;

        let chunk_len = if self.provider.fetch_content {
            MAX_SIZE_REQUEST_UIDS
        } else {
            MAX_PAGE_MESSAGES
        };

        'chunks: for chunk in uids.chunks(chunk_len) {
            if remaining == Some(0) || is_closed() {
                break;
            }
            let pages = if self.provider.fetch_content {
                let sizes = message_sizes(&mut session, chunk)?;
                content_pages(chunk, &sizes, MAX_PAGE_MESSAGES, MAX_PAGE_BYTES)
            } else {
                vec![chunk.to_vec()]
            };

            for page in pages {
                let mut unread = page.as_slice();
                while !unread.is_empty() {
                    if remaining == Some(0) || is_closed() {
                        break 'chunks;
                    }
                    let count = unread.len().min(remaining.unwrap_or(usize::MAX));
                    let (requested, rest) = unread.split_at(count);
                    unread = rest;
                    // Messages can disappear after UID SEARCH. Count only the rows
                    // returned so the next request can replace any missing rows.
                    let Some(batch) = self.fetch_page(&mut session, requested)? else {
                        continue;
                    };
                    remaining = remaining.map(|limit| limit.saturating_sub(batch.num_rows()));
                    if !emit(batch) {
                        break 'chunks;
                    }
                }
            }
        }

        session.logout().context(FailedToLogoutSnafu)?; // good IMAP etiquette to not leave the session open
        // logging out will drop the session, which also drops the client, which drops the stream/connection
        Ok(())
    }

    /// The UIDs of the messages to read, ascending.
    ///
    /// Messages are addressed by UID: a concurrent `EXPUNGE` renumbers sequence
    /// numbers, so a set resolved up front could name different messages by the
    /// time a later page is fetched. UIDs never change. Ascending UID order is
    /// also mailbox order.
    fn candidate_uids(&self, session: &mut MailboxSession) -> Result<Vec<u32>, Error> {
        let criteria = self.criteria.as_deref().unwrap_or(search::ALL_MESSAGES);
        let mut uids: Vec<u32> = session
            .uid_search(criteria)
            .context(SearchMessagesSnafu { criteria })?
            .into_iter()
            .collect();
        uids.sort_unstable();

        Ok(uids)
    }

    /// Fetch one page of messages and build its rows, or `None` when none of
    /// them is still in the mailbox.
    fn fetch_page(
        &self,
        session: &mut MailboxSession,
        page: &[u32],
    ) -> DataFusionResult<Option<RecordBatch>> {
        let Some(uid_set) = search::id_set(page) else {
            return Ok(None);
        };

        let fetches = session
            .uid_fetch(uid_set, fetch_query(self.provider.fetch_content))
            .context(FetchMessagesSnafu)?;
        let messages = self.provider.decode_messages(&fetches)?;
        // Release the raw response before building the page's Arrow arrays.
        drop(fetches);

        if messages.is_empty() {
            return Ok(None);
        }

        Ok(Some(self.provider.build_recordbatch(messages)?))
    }
}

/// The `RFC822.SIZE` of each message in `uids` that is still in the mailbox.
fn message_sizes(session: &mut MailboxSession, uids: &[u32]) -> Result<HashMap<u32, u32>, Error> {
    let Some(uid_set) = search::id_set(uids) else {
        return Ok(HashMap::new());
    };

    let fetches = session
        .uid_fetch(uid_set, "(RFC822.SIZE)")
        .context(FetchMessagesSnafu)?;

    Ok(fetches
        .iter()
        .filter_map(|fetch| Some((fetch.uid?, fetch.size?)))
        .collect())
}

impl PartitionStream for MailboxScan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder =
            RecordBatchReceiverStream::builder(Arc::clone(&self.schema), PREFETCH_PAGES);
        let tx = builder.tx();
        let scan = self.clone();

        // The `imap` client blocks on its socket, so the scan runs on a blocking thread. A
        // blocking thread outlives a dropped stream, but this task does not: dropping `_close`
        // with it ends the connection the thread waits on. A failed send means the stream was
        // dropped, so the scan stops.
        builder.spawn(async move {
            let (tcp, _close) = scan.provider.session.connect().await?;
            tokio::task::spawn_blocking(move || {
                scan.run(
                    tcp,
                    || tx.is_closed(),
                    |batch| tx.blocking_send(Ok(batch)).is_ok(),
                )
            })
            .await
            .map_err(|source| DataFusionError::External(Box::new(source)))?
        });

        builder.build()
    }
}

#[async_trait]
impl TableProvider for ImapTableProvider {
    fn schema(&self) -> SchemaRef {
        let mut fields = vec![
            Field::new(
                "date",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("subject", DataType::Utf8, true),
            Field::new(
                "from",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "to",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "cc",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "bcc",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "reply_to",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("message_id", DataType::Utf8, true),
            Field::new("in_reply_to", DataType::Utf8, true),
        ];

        if self.fetch_content {
            fields.push(Field::new("content", DataType::Utf8, true));
        }

        Arc::new(Schema::new(fields))
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Report the filters the mailbox can narrow with `SEARCH`.
    ///
    /// Always `Inexact`: `SEARCH` matches on the calendar day a message was sent or
    /// received, so the server returns a superset of the rows the filter keeps and
    /// `DataFusion` has to apply it exactly on top.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| {
                if search::search_criteria([*filter]).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    /// Plan a scan that reads the mailbox when executed, a page at a time.
    ///
    /// Where the filters allow it, the server picks the candidate messages, so
    /// refresh cost tracks new mail rather than mailbox size (#11548). Rows are
    /// streamed: the scan never holds more than a few pages of fetched messages,
    /// however large the mailbox or its attachments.
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = self.schema();
        // Inexact filters run again above the scan. A limit here could drop
        // messages that those filters would keep.
        let limit = if filters.is_empty() { limit } else { None };
        let mailbox_scan = MailboxScan {
            provider: self.clone(),
            schema: Arc::clone(&schema),
            criteria: search::search_criteria(filters),
            limit,
        };

        let table = StreamingTable::try_new(
            schema,
            vec![Arc::new(mailbox_scan) as Arc<dyn PartitionStream>],
        )?;
        table.scan(state, projection, filters, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::imap::session::{ImapAuthMode, ImapSession};
    use arrow::array::{Array, TimestampMillisecondArray};
    use secrecy::SecretString;
    use std::fmt::Write as _;

    fn test_provider(fetch_content: bool) -> ImapTableProvider {
        let session = ImapSession::new(
            ImapAuthMode::Plain {
                username: SecretString::from("user"),
                password: SecretString::from("pass"),
            },
            Arc::from("localhost"),
            993,
            Arc::from("INBOX"),
        );
        ImapTableProvider::new(session, fetch_content)
    }

    fn message(date: i64) -> EmailMessage {
        EmailMessage {
            date,
            subject: Some("subject".to_string()),
            from: None,
            to: None,
            cc: None,
            bcc: None,
            reply_to: None,
            message_id: None,
            in_reply_to: None,
            body: None,
        }
    }

    #[test]
    fn parse_date_millis_scales_seconds_to_milliseconds() {
        let raw = "Tue, 1 Jul 2003 10:52:37 +0000";
        let seconds = dateparse(raw).expect("header parses to seconds");
        let millis = parse_date_millis(raw).expect("header parses to millis");

        // Regression for #11547: the stored value must be milliseconds — exactly
        // 1000x the raw seconds mailparse returns — not the seconds themselves.
        assert_eq!(millis, seconds * 1000);
        assert_eq!(millis, 1_057_056_757_000);
    }

    #[test]
    fn a_message_without_a_readable_date_was_sent_when_it_was_received() {
        // RFC 5256 §2.2.
        let received = DateTime::parse_from_rfc2822("Sat, 5 Jul 2003 08:00:00 +0200").ok();
        for header in [
            None,
            Some("yesterday"),
            Some(""),
            Some("1 Foo 2003"),
            Some("1 Jul"),
        ] {
            assert_eq!(
                sent_date_millis(header.map(str::as_bytes), || received),
                Some(1_057_384_800_000),
                "{header:?}"
            );
            assert_eq!(sent_date_millis(header.map(str::as_bytes), || None), None);
        }
        for (header, millis) in [
            ("Tue, 1 Jul 2003 10:52:37 +0000", 1_057_056_757_000),
            ("Thu, 1 Jan 1970 00:00:00 +0000", 0),
            ("Tue, 1 Jul 2003 10:52 -0400", 1_057_071_120_000),
            ("Tue, 1 Jul 2003 10:52 +0200", 1_057_049_520_000),
            (
                r"Tue, 1 Jul 2003 (a (b\) c) d) 10:52:37 (generated) +0200 (CEST)",
                1_057_049_557_000,
            ),
            // The wrong day of the week.
            ("Mon, 1 Jul 2003 10:52:37 +0000", 1_057_056_757_000),
        ] {
            assert_eq!(
                sent_date_millis(Some(header.as_bytes()), || received),
                Some(millis),
                "{header}"
            );
        }
    }

    #[test]
    fn a_group_is_read_as_its_members() {
        let list = |entries: &[(Option<&'static str>, Option<&'static str>)]| {
            let entries: Vec<_> = entries
                .iter()
                .map(|(mailbox, host)| Address {
                    name: None,
                    adl: None,
                    mailbox: mailbox.map(|v| v.as_bytes().into()),
                    host: host.map(|v| v.as_bytes().into()),
                })
                .collect();
            addresses(&entries)
                .into_iter()
                .map(|address| address.expect("an address is never null"))
                .collect::<Vec<_>>()
        };
        let (a, b, root) = (
            (Some("a"), Some("x.org")),
            (Some("b"), Some("x.org")),
            (Some("root"), None),
        );
        let (start, end) = ((Some("team"), None), (None, None));

        assert_eq!(list(&[start, end]), Vec::<String>::new());
        assert_eq!(list(&[start, a, b, end]), ["a@x.org", "b@x.org"]);
        assert_eq!(
            list(&[a, start, b, end, start, end, root]),
            ["a@x.org", "b@x.org", "root"]
        );
        assert_eq!(list(&[root, start, a, end]), ["root", "a@x.org"]);
        assert_eq!(list(&[(None, Some("x.org")), a]), ["@x.org", "a@x.org"]);
    }

    #[test]
    fn schema_date_column_is_timestamp_millis() {
        let schema = test_provider(false).schema();
        let date = schema.field_with_name("date").expect("date column exists");
        assert_eq!(
            date.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }

    #[test]
    fn build_recordbatch_preserves_distinct_send_times() {
        // Two messages a day apart. Before #11547's fix the seconds-in-a-Date64
        // column collapsed every message onto one near-epoch calendar day; the
        // millisecond timestamps must now stay distinct and exact.
        let provider = test_provider(false);
        let day_one = 1_057_056_757_000;
        let day_two = day_one + 86_400_000;
        let batch = provider
            .build_recordbatch(vec![message(day_one), message(day_two)])
            .expect("record batch builds");

        let dates = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("date column is a millisecond timestamp array");

        assert_eq!(dates.len(), 2);
        assert_eq!(dates.value(0), day_one);
        assert_eq!(dates.value(1), day_two);
        assert_ne!(dates.value(0), dates.value(1));
    }

    #[test]
    fn extract_text_body_decodes_base64_text_plain() {
        // Regression for #11549: a `text/plain` part sent as base64 must be
        // decoded to readable text, not stored as the raw base64 payload.
        let raw = b"Content-Type: text/plain; charset=utf-8\r\n\
                    Content-Transfer-Encoding: base64\r\n\r\n\
                    SGVsbG8sIHdvcmxkIQ==\r\n";
        assert_eq!(extract_text_body(raw), "Hello, world!");
    }

    #[test]
    fn extract_text_body_decodes_quoted_printable() {
        // Quoted-printable is the other common `text/plain` encoding; it must be
        // decoded (=C3=A9 -> é), preserving the message's actual characters.
        let raw = b"Content-Type: text/plain; charset=utf-8\r\n\
                    Content-Transfer-Encoding: quoted-printable\r\n\r\n\
                    Caf=C3=A9\r\n";
        assert_eq!(extract_text_body(raw).trim(), "Café");
    }

    #[test]
    fn extract_text_body_prefers_plain_over_html() {
        // multipart/alternative: the readable `text/plain` alternative is
        // preferred over the markup-laden `text/html` one.
        let raw = b"Content-Type: multipart/alternative; boundary=\"b\"\r\n\r\n\
                    --b\r\nContent-Type: text/plain\r\n\r\nplain body\r\n\
                    --b\r\nContent-Type: text/html\r\n\r\n<p>html body</p>\r\n\
                    --b--\r\n";
        let body = extract_text_body(raw);
        assert_eq!(body.trim(), "plain body");
        assert!(!body.contains("html body"), "html part leaked: {body:?}");
    }

    #[test]
    fn extract_text_body_falls_back_to_html_when_no_plain() {
        // When only a `text/html` part exists it is returned (decoded), rather
        // than falling through to the raw MIME.
        let raw = b"Content-Type: multipart/alternative; boundary=\"b\"\r\n\r\n\
                    --b\r\nContent-Type: text/html\r\n\r\n<p>only html</p>\r\n\
                    --b--\r\n";
        assert_eq!(extract_text_body(raw).trim(), "<p>only html</p>");
    }

    #[test]
    fn extract_text_body_excludes_attachment_bytes() {
        // multipart/mixed with a text part and a base64 attachment: only the
        // decoded text body is returned — the attachment payload (the source of
        // the ~320KB/message bloat in #11549) is never included.
        let raw = b"Content-Type: multipart/mixed; boundary=\"b\"\r\n\r\n\
                    --b\r\nContent-Type: text/plain\r\n\r\nreal message\r\n\
                    --b\r\nContent-Type: application/octet-stream\r\n\
                    Content-Transfer-Encoding: base64\r\n\
                    Content-Disposition: attachment; filename=\"a.bin\"\r\n\r\n\
                    AAAAAAAAAAAAAAAAAAA=\r\n\
                    --b--\r\n";
        let body = extract_text_body(raw);
        assert_eq!(body.trim(), "real message");
        assert!(
            !body.contains("AAAAAAAAAAAAAAAAAAA"),
            "attachment bytes leaked into content: {body:?}"
        );
    }

    #[test]
    fn extract_text_body_handles_single_part_plain() {
        // A simple non-multipart message decodes to its body.
        let raw = b"Content-Type: text/plain\r\n\r\njust some text\r\n";
        assert_eq!(extract_text_body(raw).trim(), "just some text");
    }

    /// The text body as `mailparse` finds it when it parses the whole message
    /// recursively: the reference the iterative walk must agree with.
    fn reference_text_body(raw: &[u8]) -> String {
        fn find(part: &mailparse::ParsedMail, mimetype: &str) -> Option<String> {
            if part.subparts.is_empty() {
                if part.ctype.mimetype.eq_ignore_ascii_case(mimetype) {
                    return part.get_body().ok();
                }
                return None;
            }
            part.subparts.iter().find_map(|sub| find(sub, mimetype))
        }

        if let Ok(parsed) = parse_mail(raw) {
            if let Some(text) = find(&parsed, "text/plain").or_else(|| find(&parsed, "text/html")) {
                return text;
            }
            if let Ok(body) = parsed.get_body() {
                return body;
            }
        }
        decode(raw)
    }

    /// A message nested `levels` multipart levels deep around one `text/plain`
    /// part, each level with its own fixed-width boundary.
    fn nested_message(levels: usize) -> Vec<u8> {
        let mut raw = String::from("Subject: nested\r\n");
        for level in 0..levels {
            write!(
                raw,
                "Content-Type: multipart/mixed; boundary=b{level:06}\r\n\r\n--b{level:06}\r\n"
            )
            .expect("write to a String");
        }
        raw.push_str("Content-Type: text/plain\r\n\r\ndeepest\r\n");
        raw.into_bytes()
    }

    #[test]
    fn extract_text_body_matches_mailparse_on_edge_cases() {
        let corpus: &[&[u8]] = &[
            // Preamble and epilogue around the parts.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\npreamble\r\n--b\r\n\
              Content-Type: text/plain\r\n\r\nbody\r\n--b--\r\nepilogue\r\n",
            // LF line endings and no closing boundary.
            b"Content-Type: multipart/mixed; boundary=b\n\n--b\nContent-Type: text/html\n\n<b>x</b>\n--b\n\
              Content-Type: text/plain\n\nplain",
            // A line that only starts with the delimiter (`--bb` for boundary
            // `b`) still splits the part, as mailparse matches by line prefix.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\r\n\
              one\r\n--bb\r\ntwo\r\n--b--\r\n",
            // Nested alternative inside mixed, with an attachment first.
            b"Content-Type: multipart/mixed; boundary=o\r\n\r\n--o\r\n\
              Content-Type: application/pdf\r\n\r\n%PDF\r\n--o\r\n\
              Content-Type: multipart/alternative; boundary=i\r\n\r\n--i\r\n\
              Content-Type: text/html\r\n\r\n<p>h</p>\r\n--i\r\nContent-Type: text/plain\r\n\r\np\r\n\
              --i--\r\n--o--\r\n",
            // Digest parts without a Content-Type default to message/rfc822.
            b"Content-Type: multipart/digest; boundary=d\r\n\r\n--d\r\n\r\nSubject: inner\r\n\r\n\
              inner body\r\n--d\r\nContent-Type: text/html\r\n\r\n<i>h</i>\r\n--d--\r\n",
            // A part without a Content-Type outside a digest is text/plain.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\r\nimplicit plain\r\n--b--\r\n",
            // No text part: the top-level body (the quoted-printable preamble).
            b"Content-Type: multipart/mixed; boundary=b\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n\
              Caf=C3=A9 preamble\r\n--b\r\nContent-Type: image/png\r\n\r\nPNG\r\n--b--\r\n",
            // Multipart without a boundary parameter, and one whose boundary never appears.
            b"Content-Type: multipart/mixed\r\n\r\nno boundary\r\n",
            b"Content-Type: multipart/mixed; boundary=zz\r\n\r\n--b\r\nnot a part\r\n",
            // A first text/plain part that does not decode falls through to the next.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\
              Content-Transfer-Encoding: base64\r\n\r\n@@@\r\n--b\r\nContent-Type: text/plain\r\n\r\n\
              second\r\n--b--\r\n",
            // A lone CR ends the headers of a part: mailparse cannot parse it.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\r\n\r\n\
              x\r\n--b--\r\n",
            // A boundary line at the very end, with nothing after it.
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b",
            b"Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n",
            b"",
            b"no headers at all",
        ];
        for (ix, raw) in corpus.iter().enumerate() {
            assert_eq!(
                extract_text_body(raw),
                reference_text_body(raw),
                "message {ix}: {:?}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn extract_text_body_matches_mailparse_on_generated_trees() {
        // A small seeded linear congruential generator, so every run builds the
        // same messages and a failure names the seed that reproduces it.
        struct Lcg(u64);
        impl Lcg {
            fn next(&mut self, bound: u64) -> u64 {
                self.0 = self
                    .0
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (self.0 >> 33) % bound
            }
        }

        fn part(rng: &mut Lcg, depth: usize, next_boundary: &mut usize, out: &mut String) {
            let eol = if rng.next(4) == 0 { "\n" } else { "\r\n" };
            if depth < 4 && rng.next(3) == 0 {
                let kind = match rng.next(4) {
                    0 => "mixed",
                    1 => "alternative",
                    2 => "digest",
                    _ => "related",
                };
                let boundary = format!("q{next_boundary:04}");
                *next_boundary += 1;
                write!(
                    out,
                    "Content-Type: multipart/{kind}; boundary=\"{boundary}\"{eol}{eol}"
                )
                .expect("write to a String");
                if rng.next(2) == 0 {
                    write!(out, "preamble{eol}").expect("write to a String");
                }
                for _ in 0..=rng.next(3) {
                    write!(out, "--{boundary}{eol}").expect("write to a String");
                    part(rng, depth + 1, next_boundary, out);
                    out.push_str(eol);
                }
                if rng.next(4) != 0 {
                    write!(out, "--{boundary}--{eol}").expect("write to a String");
                }
            } else {
                let headers: &[&str] = match rng.next(5) {
                    0 => &["Content-Type: text/plain"],
                    1 => &["Content-Type: text/html"],
                    2 => &["Content-Type: application/octet-stream"],
                    3 => &[
                        "Content-Type: text/plain",
                        "Content-Transfer-Encoding: base64",
                    ],
                    _ => &[],
                };
                for header in headers {
                    out.push_str(header);
                    out.push_str(eol);
                }
                out.push_str(eol);
                write!(out, "leaf {}", rng.next(1000)).expect("write to a String");
            }
        }

        let mut compared_multipart = 0;
        for seed in 0..500_u64 {
            let mut rng = Lcg(seed);
            let mut raw = String::new();
            part(&mut rng, 0, &mut 0, &mut raw);
            compared_multipart += usize::from(raw.contains("multipart/"));
            assert_eq!(
                extract_text_body(raw.as_bytes()),
                reference_text_body(raw.as_bytes()),
                "seed {seed}: {raw:?}"
            );
        }
        assert!(
            compared_multipart > 50,
            "only {compared_multipart} of 500 generated messages were multipart"
        );
    }

    #[test]
    fn extract_text_body_walks_a_message_at_the_depth_limit() {
        let raw = nested_message(MAX_MIME_DEPTH);
        assert_eq!(extract_text_body(&raw).trim(), "deepest");
    }

    #[test]
    fn content_pages_keep_every_uid_once_and_in_order() {
        // Paging must neither drop nor repeat a message: concatenated, the pages
        // are exactly the input UIDs. Seeded sizes span tiny to over-budget.
        let mut state: u64 = 0x5eed_1ace;
        let uids: Vec<u32> = (1..=2_000).map(|id| id * 3).collect();
        let sizes: HashMap<u32, u32> = uids
            .iter()
            .filter(|uid| *uid % 7 != 0)
            .map(|&uid| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let size = u32::try_from((state >> 33) % 5_000).expect("size fits in a u32");
                (uid, size)
            })
            .collect();

        let pages = content_pages(&uids, &sizes, 16, 10_000);
        let flattened: Vec<u32> = pages.iter().flatten().copied().collect();
        assert_eq!(flattened, uids, "seed 0x5eed_1ace");

        for page in &pages {
            assert!(!page.is_empty(), "empty page in {pages:?}");
            assert!(page.len() <= 16, "page over the message cap: {page:?}");
            if page.len() > 1 {
                let bytes: u64 = page
                    .iter()
                    .map(|uid| u64::from(*sizes.get(uid).expect("grouped messages have sizes")))
                    .sum();
                assert!(
                    bytes <= 10_000,
                    "page of {bytes} bytes over the cap: {page:?}"
                );
            }
        }
    }

    #[test]
    fn content_pages_split_at_the_byte_budget() {
        // Three 40-byte messages under a 100-byte budget: two fit exactly at
        // 80, the third would reach 120 and starts the next page.
        let sizes = HashMap::from([(1, 40), (2, 40), (3, 40)]);
        assert_eq!(
            content_pages(&[1, 2, 3], &sizes, 256, 100),
            vec![vec![1, 2], vec![3]]
        );

        // A page that lands exactly on the budget is kept whole.
        let sizes = HashMap::from([(1, 60), (2, 40), (3, 1)]);
        assert_eq!(
            content_pages(&[1, 2, 3], &sizes, 256, 100),
            vec![vec![1, 2], vec![3]]
        );
    }

    #[test]
    fn content_pages_split_at_the_message_cap() {
        let sizes: HashMap<u32, u32> = (1..=5).map(|uid| (uid, 1)).collect();
        assert_eq!(
            content_pages(&[1, 2, 3, 4, 5], &sizes, 2, 1_000),
            vec![vec![1, 2], vec![3, 4], vec![5]]
        );
    }

    #[test]
    fn content_pages_fetch_an_oversized_message_alone() {
        // A message larger than the whole budget is still read, on a page of
        // its own, without dragging its neighbours onto the same fetch.
        let sizes = HashMap::from([(1, 10), (2, 5_000), (3, 10)]);
        assert_eq!(
            content_pages(&[1, 2, 3], &sizes, 256, 100),
            vec![vec![1], vec![2], vec![3]]
        );
    }

    #[test]
    fn content_pages_fetch_a_message_without_a_size_alone() {
        // No `RFC822.SIZE` for UID 2 (expunged meanwhile, or a server that left
        // it out): it is still asked for, but alone, since its size is unknown.
        let sizes = HashMap::from([(1, 10), (3, 10), (4, 10)]);
        assert_eq!(
            content_pages(&[1, 2, 3, 4], &sizes, 256, 100),
            vec![vec![1], vec![2], vec![3, 4]]
        );
    }

    #[test]
    fn content_pages_of_no_uids_is_nothing_to_fetch() {
        assert_eq!(
            content_pages(&[], &HashMap::new(), 256, 100),
            Vec::<Vec<u32>>::new()
        );
    }

    #[test]
    fn page_identifier_sets_stay_within_the_command_line_limit() {
        // The widest identifier set a scan sends: a full size request of
        // non-contiguous ten-digit UIDs. It must stay within the 8 KB command
        // line RFC 7162 recommends servers accept.
        let uids: Vec<u32> = (0..u32::try_from(MAX_SIZE_REQUEST_UIDS).expect("fits in a u32"))
            .map(|i| u32::MAX - i * 2)
            .rev()
            .collect();
        let set = search::id_set(&uids).expect("a non-empty set");
        assert!(
            set.len() < 8 * 1024,
            "identifier set of {} bytes",
            set.len()
        );
    }

    #[test]
    fn fetch_query_asks_for_the_raw_message_only_to_fill_content() {
        // Regression for #12045: `BODY.PEEK[]` is the whole message — every MIME
        // part and attachment — and is read only to build `content`, so a table
        // without that column must not ask the server for it at all.
        assert_eq!(fetch_query(true), "(ENVELOPE INTERNALDATE BODY.PEEK[])");
        assert_eq!(fetch_query(false), "(ENVELOPE INTERNALDATE)");
    }

    #[test]
    fn fetch_query_matches_the_columns_the_schema_exposes() {
        // The attribute list and the schema must stay in step: the raw message is
        // asked for exactly when there is a `content` column to put it in. Adding
        // a column that needs another attribute, or gating `content` differently,
        // has to move both together.
        for fetch_content in [false, true] {
            let has_content_column = test_provider(fetch_content)
                .schema()
                .field_with_name("content")
                .is_ok();
            let asks_for_raw_message = fetch_query(fetch_content).contains("BODY.PEEK[]");

            assert_eq!(
                asks_for_raw_message, has_content_column,
                "fetch_content={fetch_content}: asked for the raw message={asks_for_raw_message}, \
                 but the schema exposes content={has_content_column}"
            );
        }
    }

    #[test]
    fn fetch_query_never_asks_for_an_unread_attribute() {
        // Nothing builds a column from `Fetch::header()`, so `BODY.PEEK[HEADER]`
        // is pure transfer cost in either configuration — the header columns come
        // from `ENVELOPE` and the raw message carries its own headers.
        for fetch_content in [false, true] {
            let query = fetch_query(fetch_content);

            assert!(
                !query.contains("BODY.PEEK[HEADER]"),
                "fetch_content={fetch_content}: {query} asks for a header section no column reads"
            );
            assert!(
                query.contains("ENVELOPE"),
                "fetch_content={fetch_content}: {query} must ask for the envelope"
            );
        }
    }

    #[test]
    fn fetch_query_is_a_valid_peeking_attribute_list() {
        // A scan must not mutate the mailbox: every body section is peeked, so the
        // server never sets `\Seen`. The list also has to stay parenthesized to be
        // valid `FETCH` syntax.
        for fetch_content in [false, true] {
            let query = fetch_query(fetch_content);

            assert!(
                query.starts_with('(') && query.ends_with(')'),
                "fetch_content={fetch_content}: {query} is not a parenthesized attribute list"
            );
            assert!(
                !query.contains("BODY[") && !query.contains("RFC822"),
                "fetch_content={fetch_content}: {query} fetches a body section without `.PEEK`, \
                 which would flag messages as read"
            );
        }
    }
}
