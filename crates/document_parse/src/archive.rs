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

//! Bounded decompression of Office Open XML packages (`.docx`, `.xlsx`, `.pptx`).
//!
//! An OOXML file is a zip archive, and deflate expands up to ~1000:1 per entry
//! (more with entries that share compressed data), so a document of a few
//! megabytes can inflate to many gigabytes. The `zip` crate decodes a deflate
//! entry to its end-of-stream marker rather than to the size the archive
//! declares, so declared sizes cannot be trusted: every limit here is enforced
//! on the bytes actually decompressed.

use bytes::Bytes;
use memchr::memmem;
use snafu::ResultExt;
use std::borrow::Cow;
use std::io::{Cursor, Read, Write};
use zip::{CompressionMethod, ZipArchive, ZipWriter, write::SimpleFileOptions};

use crate::{Charge, DocumentType, Error, Held, InternalParsingSnafu, Result};

const MIB: u64 = 1024 * 1024;

/// Largest decompressed size of a single package entry. Far above any
/// legitimate slide, document body, worksheet, or embedded image.
pub(crate) const MAX_ENTRY_BYTES: u64 = 64 * MIB;

/// Largest decompressed size of all the entries read from one package.
pub(crate) const MAX_PACKAGE_BYTES: u64 = 256 * MIB;

/// Largest text extracted from one document.
pub(crate) const MAX_TEXT_BYTES: u64 = 64 * MIB;

/// Most entries (files and directories) one package may hold. A large
/// workbook or a presentation with hundreds of slides holds a few thousand.
/// Every entry costs parsing, validation, and rebuilding work and metadata
/// whatever its size, so an empty entry is not free even though it adds
/// nothing to the decompressed-byte budget.
pub(crate) const MAX_ENTRIES: usize = 10_000;

/// Largest total length of the entry names in one package. Office part names
/// are tens of bytes; each name is held in memory several times while the
/// package is validated and rebuilt.
pub(crate) const MAX_NAME_BYTES: u64 = 4 * MIB;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub entry_bytes: u64,
    pub package_bytes: u64,
    pub entries: usize,
    pub name_bytes: u64,
}

impl Limits {
    pub(crate) const DEFAULT: Self = Self {
        entry_bytes: MAX_ENTRY_BYTES,
        package_bytes: MAX_PACKAGE_BYTES,
        entries: MAX_ENTRIES,
        name_bytes: MAX_NAME_BYTES,
    };
}

fn describe_bytes(bytes: u64) -> String {
    if bytes >= MIB && bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{bytes} bytes")
    }
}

/// How much an entry is decompressed at a time, so its buffer is charged before it grows.
const READ_CHUNK_BYTES: usize = 64 * 1024;

/// Tracks the decompressed bytes read from one package against [`Limits`], and
/// charges the memory that holds them before it is allocated.
pub(crate) struct DecompressionBudget {
    format: DocumentType,
    limits: Limits,
    consumed: u64,
    charge: Charge,
    /// What this budget has charged for the entries it read.
    charged: u64,
}

impl DecompressionBudget {
    pub(crate) fn new(format: DocumentType, limits: Limits, charge: Charge) -> Self {
        Self {
            format,
            limits,
            consumed: 0,
            charge,
            charged: 0,
        }
    }

    /// What this budget has charged for the entries it read, for the caller to release
    /// once it has freed them.
    pub(crate) fn charged(&self) -> u64 {
        self.charged
    }

    /// Decompresses one entry, failing as soon as it exceeds the per-entry
    /// limit or the package's remaining budget. Never reads more than one byte
    /// past whichever limit is lower. Each growth of the entry's buffer is
    /// charged before it is allocated.
    pub(crate) fn read_entry(&mut self, name: &str, entry: impl Read) -> Result<Vec<u8>> {
        let format = self.format;
        let remaining = self.limits.package_bytes.saturating_sub(self.consumed);
        let limit = self.limits.entry_bytes.min(remaining);

        let mut reader = entry.take(limit.saturating_add(1));
        let mut chunk = vec![0_u8; READ_CHUNK_BYTES];
        let mut data: Vec<u8> = Vec::new();
        loop {
            let n = match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    return Err(Error::InternalParsingError {
                        format,
                        source: Box::new(e),
                    });
                }
            };
            let needed = data.len().saturating_add(n);
            if needed > data.capacity() {
                let capacity = needed.max(data.capacity().saturating_mul(2));
                let growth = (capacity - data.capacity()) as u64;
                self.charge.grow(growth)?;
                self.charged = self.charged.saturating_add(growth);
                data.reserve_exact(capacity - data.len());
            }
            data.extend_from_slice(&chunk[..n]);
        }
        let read = data.len() as u64;

        if read > self.limits.entry_bytes {
            return Err(Error::DocumentTooLarge {
                format,
                reason: format!(
                    "archive entry '{name}' decompresses to more than {}, the per-entry limit",
                    describe_bytes(self.limits.entry_bytes)
                ),
            });
        }
        if read > remaining {
            return Err(Error::DocumentTooLarge {
                format,
                reason: format!(
                    "the archive decompresses to more than {} in total, the per-document limit",
                    describe_bytes(self.limits.package_bytes)
                ),
            });
        }
        self.consumed += read;
        Ok(data)
    }
}

/// Fails when extracted text of `len` bytes exceeds [`MAX_TEXT_BYTES`].
pub(crate) fn ensure_text_within_limit(len: u64, format: DocumentType) -> Result<()> {
    if len > MAX_TEXT_BYTES {
        return Err(Error::DocumentTooLarge {
            format,
            reason: format!(
                "the extracted text exceeds {}, the per-document limit",
                describe_bytes(MAX_TEXT_BYTES)
            ),
        });
    }
    Ok(())
}

/// Opens a zip archive, rejecting it when a local file header disagrees with
/// its central directory entry, two entries share a name, or entries overlap.
/// Such an archive can show different content to different zip readers ("zip
/// cloaking", GHSA-m665-v7pm-7grj), so it is refused before any entry is read.
///
/// An archive with more entries, or longer entry names in total, than
/// `limits` allows is refused before its local headers are validated, so the
/// work spent on its structure stays bounded however small its entries are.
pub(crate) fn open_consistent_archive(
    raw: &Bytes,
    format: DocumentType,
    limits: Limits,
) -> Result<ZipArchive<Cursor<Bytes>>> {
    let mut archive = ZipArchive::new(Cursor::new(raw.clone()))
        .boxed()
        .context(InternalParsingSnafu { format })?;
    ensure_structure_within_limits(&archive, format, limits)?;
    archive
        .validate_header_consistency()
        .boxed()
        .context(InternalParsingSnafu { format })?;
    Ok(archive)
}

/// Fails when the archive's central directory lists more entries, or longer
/// entry names in total, than `limits` allows.
fn ensure_structure_within_limits(
    archive: &ZipArchive<Cursor<Bytes>>,
    format: DocumentType,
    limits: Limits,
) -> Result<()> {
    if archive.len() > limits.entries {
        return Err(Error::DocumentTooLarge {
            format,
            reason: format!(
                "the archive holds more than {} entries, the per-document limit",
                limits.entries
            ),
        });
    }
    let name_bytes = archive
        .file_names_raw()
        .map(|name| name.len() as u64)
        .fold(0_u64, u64::saturating_add);
    if name_bytes > limits.name_bytes {
        return Err(Error::DocumentTooLarge {
            format,
            reason: format!(
                "the archive's entry names total more than {}, the per-document limit",
                describe_bytes(limits.name_bytes)
            ),
        });
    }
    Ok(())
}

/// Magic number of the OLE compound file format, which Office uses for
/// password-protected OOXML and the legacy binary formats (`.doc`, `.xls`).
const COMPOUND_FILE_MAGIC: [u8; 8] = [0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1];

/// [`rebuild_package_charged`] with no memory budget.
#[cfg(test)]
pub(crate) fn rebuild_package(raw: &Bytes, format: DocumentType, limits: Limits) -> Result<Bytes> {
    rebuild_package_charged(raw, format, limits, &Charge::unbounded(format))
}

/// Bytes a rebuilt package holds for each stored entry beyond its data and name: its
/// local header, its central directory record and any data descriptor or ZIP64
/// extra fields, rounded up generously.
const REBUILT_ENTRY_OVERHEAD_BYTES: u64 = 512;

/// Bytes a rebuilt package holds after its entries: the end of central directory
/// records, ZIP64 included, rounded up generously.
const REBUILT_PACKAGE_OVERHEAD_BYTES: u64 = 1024;

/// Decompresses every entry of an OOXML package within `limits` and returns an
/// equivalent package whose entries are stored uncompressed.
///
/// Third-party readers (`docx-rs`, `calamine`) decompress entries without any
/// size limit, so they are only ever handed the rebuilt package: what they
/// read is exactly the bytes checked here, with no second zip parser that
/// could interpret the original archive differently.
///
/// `charge` is charged before each allocation: every entry as it is decompressed, then
/// the rebuilt package, whose size is known once every entry has been read.
pub(crate) fn rebuild_package_charged(
    raw: &Bytes,
    format: DocumentType,
    limits: Limits,
    charge: &Charge,
) -> Result<Bytes> {
    if raw.starts_with(&COMPOUND_FILE_MAGIC) {
        return Err(std::io::Error::other(
            "the file is password-protected or in a legacy binary format; only unencrypted Office Open XML files are supported",
        ))
        .boxed()
        .context(InternalParsingSnafu { format });
    }

    let mut archive = open_consistent_archive(raw, format, limits)?;
    let mut budget = DecompressionBudget::new(format, limits, charge.clone());
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    let mut package_bytes = REBUILT_PACKAGE_OVERHEAD_BYTES;

    for index in 0..archive.len() {
        let entry = archive
            .by_index(index)
            .boxed()
            .context(InternalParsingSnafu { format })?;
        if entry.is_dir() {
            continue;
        }
        let name = entry
            .name()
            .boxed()
            .context(InternalParsingSnafu { format })?
            .into_owned();
        let data = budget.read_entry(&name, entry)?;
        // The name is written twice: in the local header and in the central directory.
        package_bytes = package_bytes
            .saturating_add(data.len() as u64)
            .saturating_add((name.len() as u64).saturating_mul(2))
            .saturating_add(REBUILT_ENTRY_OVERHEAD_BYTES);
        entries.push((name, data));
    }

    // Allocated whole, so the writer never grows it past what is charged here.
    charge.grow(package_bytes)?;
    let capacity = usize::try_from(package_bytes)
        .boxed()
        .context(InternalParsingSnafu { format })?;
    let mut writer = ZipWriter::new(Cursor::new(Vec::with_capacity(capacity)));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    for (name, data) in entries {
        writer
            .start_file(name, options)
            .boxed()
            .context(InternalParsingSnafu { format })?;
        writer
            .write_all(&data)
            .boxed()
            .context(InternalParsingSnafu { format })?;
    }

    let rebuilt = writer
        .finish()
        .boxed()
        .context(InternalParsingSnafu { format })?;
    // The entries were freed as they were written; the package holds their bytes now.
    charge.release(budget.charged());
    Ok(Bytes::from(rebuilt.into_inner()))
}

/// Bounds the bytes a PDF would decompress to, defending against a
/// content-stream bomb before the bytes reach `PDFium`, which applies each
/// stream's filter chain internally with no size limit.
///
/// A byte-level cap on archive entries (as [`rebuild_package_charged`] applies to
/// OOXML) cannot help here: the compression is inside the PDF's own stream
/// objects, not a surrounding zip. Instead every stream's declared `/Filter`
/// chain is applied through bounded decoders that fail as soon as the running
/// total crosses [`MAX_PACKAGE_BYTES`]. Applying the whole chain is what makes
/// a nested filter such as `[/FlateDecode /FlateDecode]` or
/// `[/ASCII85Decode /FlateDecode]` safe: a single pass would only measure the
/// small intermediate and let `PDFium` expand the rest unbounded. No decoder
/// reads past `MAX_PACKAGE_BYTES`, so scanning an 8 GiB bomb costs the CPU and
/// memory to decode the budget and no more.
///
/// The image codecs (`DCTDecode`, `JPXDecode`, `CCITTFaxDecode`, `JBIG2Decode`)
/// are not expanded here: their output is an image raster bounded by the
/// declared dimensions rather than a text content-stream bomb, so budgeting
/// stops at a terminal one. A general-purpose `LZWDecode`, the `Crypt` filter,
/// an unrecognised filter, or a `/Filter` we cannot resolve (an indirect
/// reference) is not decoded and cannot be bounded, so the document is rejected
/// rather than forwarded to `PDFium` with an unchecked expansion. A
/// `/DecodeParms` predictor is accepted only on the final stage of a chain that
/// ends in Flate (see [`apply_decode_parms`]).
///
/// Streams are found the way `PDFium` reads them, by parsing forward from each
/// object's `obj` keyword ([`pdf_streams`]), so no bytes in front of an object
/// (a decoy stream, an unterminated string, a comment) can hide it. Each
/// stream's dictionary is tokenised, not scanned for byte patterns. PDF
/// whitespace (including NUL) and `%` comments between tokens cannot hide a
/// key, and a `/Filter` that appears inside a string or a nested dictionary is
/// not the stream's filter. A `stream` word that does not follow an object's
/// dictionary is content, not a stream; a dictionary that cannot be parsed
/// fails closed.
///
/// Returns the bytes the PDF's streams decode to, those found inside object streams
/// included. `charge` is charged before each intermediate stage of a filter chain is
/// decoded, since that stage is held while the next one reads it, and before each
/// object stream is decoded, since its decoded bytes are held while they are searched.
pub(crate) fn pdf_decoded_len(raw: &Bytes, charge: &Charge) -> Result<u64> {
    let budget = MAX_PACKAGE_BYTES;
    let mut consumed: u64 = 0;

    let streams = pdf_streams(raw);
    // The measured lengths are kept for the object-stream pass.
    let _measured = charge.hold((streams.len() as u64).saturating_mul(size_of::<u64>() as u64))?;
    let mut decoded_lens = Vec::with_capacity(streams.len());
    for stream in &streams {
        let remaining = budget.saturating_sub(consumed);
        let decoded = decoded_len_within(stream, raw, remaining, charge)?;
        consumed = consumed.saturating_add(decoded);
        decoded_lens.push(decoded);
    }
    // Encrypted streams are ciphertext, which does not inflate, so the budget
    // cannot see what `PDFium` inflates after decrypting them. Encrypted PDFs
    // that open with an empty user password are included.
    if pdf_has_encrypt_entry(raw, &streams) {
        return Err(crate::Error::PdfEncrypted);
    }
    ensure_object_streams_within_budget(raw, &streams, &decoded_lens, &mut consumed, charge)?;
    Ok(consumed)
}

/// [`pdf_decoded_len`] with no memory budget.
#[cfg(test)]
pub(crate) fn ensure_pdf_within_budget(raw: &Bytes) -> Result<()> {
    pdf_decoded_len(raw, &Charge::unbounded(DocumentType::Pdf)).map(|_| ())
}

/// A declared PDF stream filter, classified by how its output is bounded.
///
/// `Flate`, `Ascii85`, `AsciiHex`, and `RunLength` are decoded here, so a chain
/// built from them is budgeted end to end. `Image` is a terminal codec whose
/// output is a raster bounded by the image's declared dimensions, not a text
/// content-stream expansion, so budgeting stops at it. `Unbounded` is a filter
/// whose expansion we cannot bound — general-purpose `LZWDecode`, the `Crypt`
/// filter, an unrecognised name, or a `/Filter` we could not resolve (an
/// indirect reference or an unparsable declaration) — and reaching one fails
/// the document closed rather than forwarding an unchecked stream to `PDFium`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PdfFilter {
    Flate,
    Ascii85,
    AsciiHex,
    RunLength,
    Image,
    Unbounded,
}

fn classify_filter(name: &[u8]) -> PdfFilter {
    match name {
        b"FlateDecode" | b"Fl" => PdfFilter::Flate,
        b"ASCII85Decode" | b"A85" => PdfFilter::Ascii85,
        b"ASCIIHexDecode" | b"AHx" => PdfFilter::AsciiHex,
        b"RunLengthDecode" | b"RL" => PdfFilter::RunLength,
        // Terminal image codecs: their output is a raster bounded by the
        // image's declared dimensions, so budgeting stops at them.
        b"DCTDecode" | b"DCT" | b"JPXDecode" | b"CCITTFaxDecode" | b"CCF" | b"JBIG2Decode" => {
            PdfFilter::Image
        }
        // `LZWDecode` is general-purpose compression we do not decode, `Crypt`
        // is encryption, and anything else is unrecognised. None can be bounded
        // here, so fail closed rather than forward an unchecked stream.
        _ => PdfFilter::Unbounded,
    }
}

/// One PDF stream object: the declared filter chain (empty when `/Filter` is
/// absent, i.e. stored uncompressed) and the byte offset of its data.
struct PdfStream {
    filters: Vec<PdfFilter>,
    data_start: usize,
    /// Byte offset of the stream dictionary.
    dict_start: usize,
}

/// The decompressed size `PDFium` would produce for one stream, capping every
/// decode at `remaining + 1` bytes so a bomb is detected without expanding it,
/// and failing once any stage crosses the remaining budget. A terminal
/// [`PdfFilter::Image`] stage stops budgeting (its raster is bounded by the
/// image's declared dimensions); a [`PdfFilter::Unbounded`] stage, or an image
/// codec anywhere but last, fails the document closed because its expansion
/// cannot be verified before the bytes reach `PDFium`.
fn decoded_len_within(
    stream: &PdfStream,
    raw: &[u8],
    remaining: u64,
    charge: &Charge,
) -> Result<u64> {
    let cap = remaining.saturating_add(1);
    // Declared before `buf`, so the charges are released after the buffers are freed.
    let mut held = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    let mut size: u64 = 0;
    let last = stream.filters.len().saturating_sub(1);
    for (idx, &filter) in stream.filters.iter().enumerate() {
        match filter {
            // A chain whose expansion we cannot bound (LZW, Crypt, an unknown
            // or unresolvable filter) is rejected rather than forwarded.
            PdfFilter::Unbounded => return Err(unverifiable_pdf_filter()),
            // A terminal image codec is a dimension-bounded raster; stop here.
            // An image codec that is not last means a malformed chain whose
            // continuation we cannot bound, so fail closed.
            PdfFilter::Image => {
                if idx == last {
                    return Ok(size);
                }
                return Err(unverifiable_pdf_filter());
            }
            _ => {}
        }
        let input: &[u8] = if idx == 0 {
            &raw[stream.data_start..]
        } else {
            &buf
        };
        // The final stage's bytes are never fed anywhere, so count them through a
        // sink instead of materializing: a bomb whose last stage is the one that
        // explodes then costs no memory to reject.
        if idx == last {
            size = count_decode(filter, input, cap);
            return ensure_within(size, remaining);
        }
        // This stage is held while the next one reads it, so it is charged first, and
        // released once the stream is measured.
        held.push(charge.hold(stage_memory_bound(filter, input, cap))?);
        let decoded = decode_stage(filter, input, cap);
        size = decoded.len() as u64;
        ensure_within(size, remaining)?;
        buf = decoded;
    }
    Ok(size)
}

/// The error for a PDF whose filter chain cannot be bounded before `PDFium`
/// would expand it: an indirect, `LZWDecode`, encrypted, or unrecognised
/// `/Filter`. Such a stream is refused rather than forwarded unchecked.
fn unverifiable_pdf_filter() -> Error {
    Error::DocumentTooLarge {
        format: DocumentType::Pdf,
        reason: "it declares a stream filter whose decompressed size cannot be verified \
                 (an indirect, LZW, encrypted, or unrecognised /Filter)"
            .to_owned(),
    }
}

fn ensure_within(size: u64, remaining: u64) -> Result<u64> {
    if size > remaining {
        return Err(Error::DocumentTooLarge {
            format: DocumentType::Pdf,
            reason: format!(
                "its compressed streams decompress to more than {}, the per-document limit",
                describe_bytes(MAX_PACKAGE_BYTES)
            ),
        });
    }
    Ok(size)
}

/// Counts the output of one filter stage without keeping it, reading no more
/// than `cap` bytes. Used for the final stage, whose bytes feed nothing: Flate
/// (the expanding filter that matters here) streams through a sink, so a bomb
/// whose last stage explodes costs no memory to reject. The ASCII filters only
/// shrink, so materializing them is already bounded by their input.
fn count_decode(filter: PdfFilter, data: &[u8], cap: u64) -> u64 {
    match filter {
        PdfFilter::Flate => inflate_counting(data, cap),
        other => decode_stage(other, data, cap).len() as u64,
    }
}

/// The most memory decoding one filter stage of `data` can hold, capped at `cap` output
/// bytes, with room for the growth of the buffer it is decoded into. Flate's output is
/// measured by inflating it once without keeping it, and counts both readings of the
/// bytes when [`inflate_partial`] holds both; the other filters' output cannot
/// pass a fixed multiple of their input (four bytes for each `z` in ASCII85, 128 for
/// each two-byte run in `RunLength`), and the ASCII filters read no further than their
/// end-of-data marker.
fn stage_memory_bound(filter: PdfFilter, data: &[u8], cap: u64) -> u64 {
    // The ASCII decoders stop at their end-of-data marker, which bounds their input.
    let until = |marker: u8| memchr::memchr(marker, data).unwrap_or(data.len()) as u64;
    let output = match filter {
        // Each reading is capped at `cap` by itself.
        PdfFilter::Flate => return inflate_partial_held(data, cap).saturating_mul(2),
        PdfFilter::Ascii85 => until(b'~').saturating_mul(4),
        PdfFilter::AsciiHex => until(b'>').div_ceil(2),
        PdfFilter::RunLength => (data.len() as u64).saturating_mul(64),
        PdfFilter::Image | PdfFilter::Unbounded => 0,
    };
    output.min(cap).saturating_mul(2)
}

/// Applies one filter stage, reading no more than `cap` output bytes. The
/// `Image` and `Unbounded` stages are resolved by [`decoded_len_within`] before
/// a stage is decoded, so they never reach here.
fn decode_stage(filter: PdfFilter, data: &[u8], cap: u64) -> Vec<u8> {
    match filter {
        PdfFilter::Flate => inflate_bounded(data, cap),
        PdfFilter::Ascii85 => ascii85_decode_bounded(data, cap),
        PdfFilter::AsciiHex => asciihex_decode_bounded(data, cap),
        PdfFilter::RunLength => runlength_decode_bounded(data, cap),
        PdfFilter::Image | PdfFilter::Unbounded => Vec::new(),
    }
}

/// Every stream object `PDFium` could decode in `raw`, each paired with its
/// declared filter chain.
///
/// `PDFium` reads an object by seeking to the offset the cross-reference table
/// gives for it and parsing `N G obj` there, whatever the bytes before that
/// offset are. So nothing before an object decides whether its stream is
/// budgeted: not an earlier stream whose payload seems to cover it, not a
/// literal string or `%` comment that seems to hold it, and not a malformed or
/// unterminated earlier object. Every `obj` keyword is a place `PDFium` may
/// start reading, and the object parsed forward from it is a stream when a
/// dictionary and then the `stream` keyword follow.
///
/// Two outcomes fail the document closed, as a single [`PdfFilter::Unbounded`]
/// stream. A dictionary this scan cannot parse could end wherever `PDFium`'s
/// more lenient parser ends it, so it fails closed when any `stream` keyword
/// follows it. And parsing from every `obj` lets objects nested in strings or
/// comments make the scan read the same bytes again, so it fails closed once its
/// work passes [`SCAN_WORK_PER_BYTE`] reads of each byte.
fn pdf_streams(raw: &[u8]) -> Vec<PdfStream> {
    let work_limit = raw
        .len()
        .saturating_mul(SCAN_WORK_PER_BYTE)
        .saturating_add(SCAN_WORK_ALLOWANCE);
    let mut work = 0usize;
    let mut streams = Vec::new();
    let mut last_dict_start = None;
    for pos in memmem::find_iter(raw, b"obj") {
        if !is_obj_keyword(raw, pos) {
            continue;
        }
        let from = pos + b"obj".len();
        let dict_start = from + ws_len(&raw[from..]);
        work = work.saturating_add(dict_start - from);
        // An `obj` in a comment just before a dictionary reaches the same
        // dictionary as the object's own keyword; it is one stream, counted once.
        if raw[dict_start..].starts_with(b"<<") && last_dict_start != Some(dict_start) {
            last_dict_start = Some(dict_start);
            match object_body(raw, dict_start, &mut work) {
                ObjectBody::NotAStream => {}
                ObjectBody::Stream(stream) => streams.push(stream),
                ObjectBody::Unparsable => {
                    // No `stream` keyword after it means no stream object
                    // starts anywhere later either, so the scan is complete.
                    if has_stream_keyword_from(raw, dict_start) {
                        streams.push(unverifiable_stream());
                    }
                    break;
                }
            }
        }
        if work > work_limit {
            streams.push(unverifiable_stream());
            break;
        }
    }
    streams
}

/// A document is read about once by [`pdf_streams`]. Past this many reads per
/// byte (plus [`SCAN_WORK_ALLOWANCE`]), objects are nested to make the scan
/// quadratic, and the document fails closed.
const SCAN_WORK_PER_BYTE: usize = 4;

/// Work [`pdf_streams`] may spend on any document, however small, before
/// [`SCAN_WORK_PER_BYTE`] applies.
const SCAN_WORK_ALLOWANCE: usize = 1024 * 1024;

/// What an object holds, parsed forward from its dictionary at `dict_start`.
enum ObjectBody {
    /// A dictionary with no `stream` keyword after it.
    NotAStream,
    Stream(PdfStream),
    /// A dictionary this scan cannot parse, so where it ends is unknown.
    Unparsable,
}

/// Parses the dictionary at `dict_start` and, after PDF whitespace and
/// comments, the `stream` keyword that makes it a stream object, adding the
/// bytes read to `work`.
fn object_body(raw: &[u8], dict_start: usize, work: &mut usize) -> ObjectBody {
    let Some(dict) = parse_dictionary(&raw[dict_start..], 0) else {
        return ObjectBody::Unparsable;
    };
    let dict_end = dict_start + dict.consumed;
    let keyword = dict_end + ws_len(&raw[dict_end..]);
    *work = work.saturating_add(keyword - dict_start);
    if !(raw[keyword..].starts_with(b"stream") && is_stream_keyword(raw, keyword)) {
        return ObjectBody::NotAStream;
    }
    let data_start = stream_data_start(raw, keyword + b"stream".len());
    *work = work.saturating_add(data_start - keyword);
    ObjectBody::Stream(PdfStream {
        filters: dict.filters,
        data_start,
        dict_start,
    })
}

/// A stream that fails the document closed when it is budgeted.
fn unverifiable_stream() -> PdfStream {
    PdfStream {
        filters: vec![PdfFilter::Unbounded],
        data_start: 0,
        dict_start: 0,
    }
}

/// `obj` at `pos` may be the keyword of an object header (`N G obj`) that
/// `PDFium` parses: whitespace separates it from the generation number before
/// it, and a token boundary follows it. `PDFium` reads only `0-9`, `+`, `-`, and
/// `.` as number characters, so the token before `obj` ends in one of them,
/// unless a `%` comment could sit between that number and `obj`: the
/// whitespace before `obj` crosses an end-of-line, and the line before it holds
/// a `%`. That case is taken as a header, so no header `PDFium` accepts is
/// missed. `endobj`, and `obj` after a word, as in page text such as
/// `(prefix obj << … >>stream)`, do not match.
fn is_obj_keyword(raw: &[u8], pos: usize) -> bool {
    if pos == 0 || !is_pdf_whitespace(raw[pos - 1]) || !token_ends(raw, pos + b"obj".len()) {
        return false;
    }
    let Some(last) = raw[..pos].iter().rposition(|&b| !is_pdf_whitespace(b)) else {
        return false;
    };
    if matches!(raw[last], b'0'..=b'9' | b'+' | b'-' | b'.') {
        return true;
    }
    // Only a header whose last token sits on an earlier line looks back along
    // that line, so each line is searched at most once and the scan stays
    // linear however many `obj` words one line holds.
    if memchr::memchr2(b'\n', b'\r', &raw[last + 1..pos]).is_none() {
        return false;
    }
    let line_start = memchr::memrchr2(b'\n', b'\r', &raw[..last]).map_or(0, |eol| eol + 1);
    memchr::memchr(b'%', &raw[line_start..=last]).is_some()
}

/// `stream` at `pos` is a keyword when it is a whole token: a token boundary
/// precedes it (`>` covers a dictionary closed flush against it, `>>stream`)
/// and one follows it. `streamX` is a different word to `PDFium`, `/stream` is a
/// name, and `endstream` is a different keyword, so none of them match.
fn is_stream_keyword(raw: &[u8], pos: usize) -> bool {
    (pos == 0 || is_pdf_whitespace(raw[pos - 1]) || raw[pos - 1] == b'>')
        && token_ends(raw, pos + b"stream".len())
}

/// Whether a `stream` keyword appears at or after `from`.
fn has_stream_keyword_from(raw: &[u8], from: usize) -> bool {
    memmem::find_iter(&raw[from..], b"stream").any(|rel| is_stream_keyword(raw, from + rel))
}

/// Where a stream's data begins: just past the first end-of-line (`\n`, `\r`,
/// or `\r\n`) after the `stream` keyword, which is where `PDFium` starts
/// reading it whatever sits between the keyword and that end-of-line.
fn stream_data_start(raw: &[u8], after_keyword: usize) -> usize {
    let Some(offset) = raw[after_keyword..]
        .iter()
        .position(|&b| b == b'\n' || b == b'\r')
    else {
        return raw.len();
    };
    let eol = after_keyword + offset;
    if raw[eol] == b'\r' && raw.get(eol + 1) == Some(&b'\n') {
        eol + 2
    } else {
        eol + 1
    }
}

/// Deepest nesting of arrays/dictionaries accepted while skipping a value.
/// Past this the parse fails closed rather than overflowing the stack on an
/// attacker-controlled nest.
const MAX_VALUE_DEPTH: usize = 32;

struct ParsedDict {
    consumed: usize,
    /// Empty when the dictionary declares no `/Filter`.
    filters: Vec<PdfFilter>,
}

/// Parses one `<< … >>` dictionary starting at `data[0]`, recording its
/// top-level `/Filter`. Nested dictionaries, strings, and arrays
/// are skipped as values, so a `/Filter` inside one of them cannot shadow the
/// real key. `depth` bounds how deep nested values may go.
fn parse_dictionary(data: &[u8], depth: usize) -> Option<ParsedDict> {
    if depth > MAX_VALUE_DEPTH || data.len() < 4 || &data[..2] != b"<<" {
        return None;
    }
    let mut i = 2;
    let mut filters: Option<Vec<PdfFilter>> = None;
    let mut decode_parms: Option<DecodeParms> = None;
    loop {
        i += ws_len(&data[i..]);
        if data.get(i..i + 2) == Some(b">>") {
            return Some(ParsedDict {
                consumed: i + 2,
                filters: apply_decode_parms(
                    filters.unwrap_or_default(),
                    decode_parms.unwrap_or(DecodeParms::NoPredictor),
                ),
            });
        }
        if data.get(i) != Some(&b'/') {
            return None;
        }
        let (name, name_len) = read_name(&data[i + 1..]);
        i += 1 + name_len;
        i += ws_len(&data[i..]);
        match name.as_ref() {
            b"Filter" => {
                let (value, value_len) = parse_filter_value(&data[i..], depth)?;
                i += value_len;
                // A duplicate key is undefined in PDF. Fail closed rather than
                // guess which value a reader applies.
                filters = Some(if filters.is_some() {
                    vec![PdfFilter::Unbounded]
                } else {
                    value
                });
            }
            // Resolved against the filter chain once the dictionary closes, so
            // the order of `/Filter` and `/DecodeParms` does not matter.
            b"DecodeParms" | b"DP" => {
                let value_start = i;
                let value_len = skip_value(&data[i..], depth + 1)?;
                // A duplicate key is undefined in PDF, as for `/Filter`.
                decode_parms = Some(if decode_parms.is_some() {
                    DecodeParms::Unverifiable
                } else {
                    parse_decode_parms(&data[value_start..value_start + value_len])
                });
                i += value_len;
            }
            _ => {
                i += skip_value(&data[i..], depth + 1)?;
            }
        }
    }
}

/// What a stream's `/DecodeParms` says about predictors (`/Predictor` or `/P`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DecodeParms {
    /// No entry declares a predictor.
    NoPredictor,
    /// Exactly one entry declares a predictor among its own keys.
    Predictor(PredictorEntry),
    /// A predictor cannot be ruled out or placed: an indirect reference, a
    /// predictor nested inside another value, more than one predicting entry,
    /// a duplicate key, or anything that does not parse.
    Unverifiable,
}

/// Where a predictor sits in `/DecodeParms`, which decides the filter stage it
/// applies to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PredictorEntry {
    /// A single dictionary, which applies to a single `/Filter`.
    Dictionary,
    /// Entry `n` of an array, which applies to filter `n` of the chain.
    ArrayIndex(usize),
}

/// The chain to budget once `/DecodeParms` is known.
///
/// A predictor on the final stage of a chain that ends in Flate is budgeted
/// as that stage's Flate output: `PDFium` (`chromium/7897`, see
/// `crate::pdfium`) emits fewer bytes from a PNG predictor than it reads and
/// the same number from a TIFF predictor, so the count already bounds it.
/// Cross-reference streams and PNG-predicted images use this shape. A predictor
/// on any earlier stage changes the bytes the next stage decodes, which this
/// scanner does not reproduce, so the chain fails closed.
fn apply_decode_parms(filters: Vec<PdfFilter>, decode_parms: DecodeParms) -> Vec<PdfFilter> {
    match decode_parms {
        DecodeParms::NoPredictor => filters,
        DecodeParms::Predictor(entry) if predicts_final_flate(&filters, entry) => filters,
        DecodeParms::Predictor(_) | DecodeParms::Unverifiable => vec![PdfFilter::Unbounded],
    }
}

fn predicts_final_flate(filters: &[PdfFilter], entry: PredictorEntry) -> bool {
    let applies_to_last = match entry {
        PredictorEntry::Dictionary => filters.len() == 1,
        PredictorEntry::ArrayIndex(n) => n + 1 == filters.len(),
    };
    applies_to_last && filters.last() == Some(&PdfFilter::Flate)
}

/// Classifies a `/DecodeParms` value: a direct dictionary, `null`, or an array
/// of those. An indirect reference (`5 0 R`) is not resolved.
fn parse_decode_parms(data: &[u8]) -> DecodeParms {
    if data.first() != Some(&b'[') {
        return match decode_parms_entry_predicts(data) {
            Some((false, _)) => DecodeParms::NoPredictor,
            Some((true, _)) => DecodeParms::Predictor(PredictorEntry::Dictionary),
            None => DecodeParms::Unverifiable,
        };
    }
    let mut i = 1;
    let mut index = 0;
    let mut predictor = None;
    loop {
        i += ws_len(&data[i..]);
        match data.get(i) {
            Some(b']') => {
                return predictor.map_or(DecodeParms::NoPredictor, |n| {
                    DecodeParms::Predictor(PredictorEntry::ArrayIndex(n))
                });
            }
            None => return DecodeParms::Unverifiable,
            Some(_) => {
                let Some((predicts, len)) = decode_parms_entry_predicts(&data[i..]) else {
                    return DecodeParms::Unverifiable;
                };
                if predicts && predictor.replace(index).is_some() {
                    return DecodeParms::Unverifiable;
                }
                i += len;
                index += 1;
            }
        }
    }
}

/// Whether one `/DecodeParms` entry declares a predictor among its own keys,
/// and how many bytes the entry takes: `Some((false, _))` for `null` or a
/// dictionary without one, `Some((true, _))` for a dictionary with one, and
/// `None` when that cannot be decided (an indirect reference, a predictor
/// nested inside another value, or a parse failure).
fn decode_parms_entry_predicts(data: &[u8]) -> Option<(bool, usize)> {
    if let Some(len) = skip_keyword(data, b"null") {
        return Some((false, len));
    }
    let (own, nested, len) = predictor_keys_in_dictionary(data, 0)?;
    (!nested).then_some((own, len))
}

/// Walks the dictionary at `data[0]` once and reports whether it has a
/// `/Predictor` or `/P` key of its own, whether a dictionary or array nested in
/// one of its other values has one, and how many bytes it takes. `None` when it
/// cannot be parsed or nests past [`MAX_VALUE_DEPTH`].
fn predictor_keys_in_dictionary(data: &[u8], depth: usize) -> Option<(bool, bool, usize)> {
    if depth > MAX_VALUE_DEPTH || !data.starts_with(b"<<") {
        return None;
    }
    let (mut own, mut nested) = (false, false);
    let mut i = 2;
    loop {
        i += ws_len(&data[i..]);
        if data.get(i..i + 2) == Some(b">>") {
            return Some((own, nested, i + 2));
        }
        if data.get(i) != Some(&b'/') {
            return None;
        }
        let (name, name_len) = read_name(&data[i + 1..]);
        i += 1 + name_len;
        i += ws_len(&data[i..]);
        let is_predictor = matches!(&*name, b"Predictor" | b"P");
        own |= is_predictor;
        let (inner, value_len) = predictor_in_value(&data[i..], depth + 1)?;
        nested |= inner && !is_predictor;
        i += value_len;
    }
}

/// Whether the value at `data[0]` holds a `/Predictor` or `/P` key, in it or in
/// any dictionary or array nested in it, and how many bytes the value takes.
/// The value is read once, nesting included. `None` when it cannot be parsed
/// or nests past [`MAX_VALUE_DEPTH`]; callers treat that as a predictor, so the
/// document fails closed.
fn predictor_in_value(data: &[u8], depth: usize) -> Option<(bool, usize)> {
    if depth > MAX_VALUE_DEPTH {
        return None;
    }
    match data.first() {
        Some(b'<') if data.get(1) == Some(&b'<') => {
            predictor_keys_in_dictionary(data, depth).map(|(own, nested, len)| (own || nested, len))
        }
        Some(b'[') => {
            let mut found = false;
            let mut i = 1;
            loop {
                i += ws_len(&data[i..]);
                match data.get(i) {
                    Some(b']') => return Some((found, i + 1)),
                    None => return None,
                    Some(_) => {
                        let (nested, value_len) = predictor_in_value(&data[i..], depth + 1)?;
                        found |= nested;
                        i += value_len;
                    }
                }
            }
        }
        _ => skip_value(data, depth).map(|len| (false, len)),
    }
}

/// The `/Filter` value at `data[0]` (already past whitespace): a name, an array
/// of names, or something whose chain cannot be resolved.
fn parse_filter_value(data: &[u8], depth: usize) -> Option<(Vec<PdfFilter>, usize)> {
    match data.first() {
        Some(b'/') => {
            let (name, name_len) = read_name(&data[1..]);
            Some((vec![classify_filter(&name)], 1 + name_len))
        }
        Some(b'[') => parse_filter_array(data, depth),
        Some(_) => {
            let consumed = skip_value(data, depth + 1)?;
            Some((vec![PdfFilter::Unbounded], consumed))
        }
        None => None,
    }
}

fn parse_filter_array(data: &[u8], depth: usize) -> Option<(Vec<PdfFilter>, usize)> {
    let mut i = 1;
    let mut filters = Vec::new();
    let mut unresolved = false;
    loop {
        i += ws_len(&data[i..]);
        match data.get(i) {
            Some(b']') => {
                let filters = if unresolved {
                    vec![PdfFilter::Unbounded]
                } else {
                    filters
                };
                return Some((filters, i + 1));
            }
            Some(b'/') => {
                let (name, name_len) = read_name(&data[i + 1..]);
                filters.push(classify_filter(&name));
                i += 1 + name_len;
            }
            Some(_) => {
                unresolved = true;
                i += skip_value(&data[i..], depth + 1)?;
            }
            None => return None,
        }
    }
}

/// Bytes consumed by one PDF value: a name, string, hex string, nested
/// dictionary, array, keyword, number, or indirect reference. `depth` counts
/// nested arrays and dictionaries; past [`MAX_VALUE_DEPTH`] the value is
/// rejected rather than recursing.
fn skip_value(data: &[u8], depth: usize) -> Option<usize> {
    if depth > MAX_VALUE_DEPTH {
        return None;
    }
    match data.first() {
        Some(b'/') => {
            let (_, name_len) = read_name(&data[1..]);
            Some(1 + name_len)
        }
        Some(b'(') => skip_literal_string(data),
        Some(b'<') => {
            if data.get(1) == Some(&b'<') {
                skip_dictionary(data, depth + 1)
            } else {
                skip_hex_string(data)
            }
        }
        Some(b'[') => skip_array(data, depth),
        Some(b't') => skip_keyword(data, b"true"),
        Some(b'f') => skip_keyword(data, b"false"),
        Some(b'n') => skip_keyword(data, b"null"),
        Some(b'+' | b'-' | b'.' | b'0'..=b'9') => skip_number_or_reference(data),
        _ => None,
    }
}

/// Skips the `<< … >>` dictionary at `data[0]` as a value, reading each byte
/// once. Only a stream's own dictionary declares its filters and parameters
/// ([`parse_dictionary`]); a nested one is skipped whole, so nesting never
/// multiplies the work.
fn skip_dictionary(data: &[u8], depth: usize) -> Option<usize> {
    if depth > MAX_VALUE_DEPTH || !data.starts_with(b"<<") {
        return None;
    }
    let mut i = 2;
    loop {
        i += ws_len(&data[i..]);
        if data.get(i..i + 2) == Some(b">>") {
            return Some(i + 2);
        }
        if data.get(i) != Some(&b'/') {
            return None;
        }
        let (_, name_len) = read_name(&data[i + 1..]);
        i += 1 + name_len;
        i += ws_len(&data[i..]);
        i += skip_value(&data[i..], depth + 1)?;
    }
}

fn skip_array(data: &[u8], depth: usize) -> Option<usize> {
    if depth > MAX_VALUE_DEPTH {
        return None;
    }
    let mut i = 1;
    loop {
        i += ws_len(&data[i..]);
        match data.get(i) {
            Some(b']') => return Some(i + 1),
            Some(_) => i += skip_value(&data[i..], depth + 1)?,
            None => return None,
        }
    }
}

fn skip_keyword(data: &[u8], keyword: &[u8]) -> Option<usize> {
    (data.starts_with(keyword) && token_ends(data, keyword.len())).then_some(keyword.len())
}

/// A number, or the `int int R` indirect reference that PDF writers use for
/// `/Length`. Consuming the whole reference is what lets the key after it parse.
fn skip_number_or_reference(data: &[u8]) -> Option<usize> {
    let i = skip_number(data)?;
    let gen_at = i + ws_len(&data[i..]);
    if let Some(gen_len) = skip_number(&data[gen_at..]) {
        let r_at = gen_at + gen_len + ws_len(&data[gen_at + gen_len..]);
        if data.get(r_at) == Some(&b'R') && token_ends(data, r_at + 1) {
            return Some(r_at + 1);
        }
    }
    Some(i)
}

fn skip_number(data: &[u8]) -> Option<usize> {
    let mut i = 0;
    if matches!(data.first(), Some(b'+' | b'-')) {
        i += 1;
    }
    let mut digits = 0usize;
    let mut dot = false;
    while i < data.len() {
        match data[i] {
            b'0'..=b'9' => {
                digits += 1;
                i += 1;
            }
            b'.' if !dot => {
                dot = true;
                i += 1;
            }
            _ => break,
        }
    }
    (digits > 0).then_some(i)
}

fn skip_literal_string(data: &[u8]) -> Option<usize> {
    let mut depth = 1i32;
    let mut i = 1;
    while i < data.len() && depth > 0 {
        match data[i] {
            b'\\' => {
                i += 1;
                if data.get(i).is_some_and(|b| is_octal(*b)) {
                    i += 1;
                    let mut extra = 1;
                    while extra < 3 && i < data.len() && is_octal(data[i]) {
                        i += 1;
                        extra += 1;
                    }
                } else if data.get(i) == Some(&b'\r') {
                    i += 1;
                    if data.get(i) == Some(&b'\n') {
                        i += 1;
                    }
                } else if i < data.len() {
                    i += 1;
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    (depth == 0).then_some(i)
}

fn skip_hex_string(data: &[u8]) -> Option<usize> {
    let mut i = 1;
    while i < data.len() {
        match data[i] {
            b'>' => return Some(i + 1),
            b if b.is_ascii_hexdigit() || is_pdf_whitespace(b) => i += 1,
            _ => return None,
        }
    }
    None
}

fn token_ends(data: &[u8], at: usize) -> bool {
    data.get(at)
        .is_none_or(|&b| is_pdf_whitespace(b) || is_pdf_delimiter(b))
}

fn is_octal(b: u8) -> bool {
    matches!(b, b'0'..=b'7')
}

/// Whitespace as `PDFium` tokenises it: NUL, tab, LF, form feed, CR, and space
/// (ISO 32000-1 §7.2.2), plus the bytes 0x80 and 0xFF, which `PDFium`'s
/// character table also treats as whitespace. A byte `PDFium` splits tokens on
/// must split them here too, or an object, a dictionary, or a `stream` keyword
/// written with it is a stream `PDFium` decodes and this scan never budgets.
/// Rust's `is_ascii_whitespace` leaves NUL out, which would split a `/Filter`
/// key from its value.
fn is_pdf_whitespace(b: u8) -> bool {
    matches!(b, 0x00 | 0x09 | 0x0A | 0x0C | 0x0D | 0x20 | 0x80 | 0xFF)
}

fn is_pdf_delimiter(b: u8) -> bool {
    matches!(
        b,
        b'(' | b')' | b'<' | b'>' | b'[' | b']' | b'{' | b'}' | b'/' | b'%'
    )
}

/// Bytes of leading PDF whitespace and `%` comments.
fn ws_len(data: &[u8]) -> usize {
    let mut i = 0;
    while i < data.len() {
        if is_pdf_whitespace(data[i]) {
            i += 1;
        } else if data[i] == b'%' {
            i += 1;
            while i < data.len() && data[i] != b'\n' && data[i] != b'\r' {
                i += 1;
            }
        } else {
            break;
        }
    }
    i
}

/// A PDF name token (without its leading `/`), with `#XX` escapes decoded,
/// and the number of raw bytes consumed. Decoding escapes is what makes an
/// obfuscated `/Fl#61teDecode` classify as `FlateDecode`. Escapes decode as
/// `PDFium` decodes them: `#` and the two bytes after it, wherever it is not
/// among the last two bytes of the name, with a digit that is not hex read as
/// 0, so `/Decode#5zarms` is `/DecodeParms`.
fn read_name(data: &[u8]) -> (Cow<'_, [u8]>, usize) {
    let len = data
        .iter()
        .position(|&b| is_pdf_whitespace(b) || is_pdf_delimiter(b))
        .unwrap_or(data.len());
    let token = &data[..len];
    if !token.contains(&b'#') {
        return (Cow::Borrowed(token), len);
    }
    let mut name = Vec::with_capacity(len);
    let mut i = 0;
    while i < len {
        if token[i] == b'#' && i + 2 < len {
            let hi = hex_value(token[i + 1]).unwrap_or(0);
            let lo = hex_value(token[i + 2]).unwrap_or(0);
            name.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        name.push(token[i]);
        i += 1;
    }
    (Cow::Owned(name), len)
}

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Inflates `data` as a zlib stream (PDF `/FlateDecode`), falling back to raw
/// deflate as `PDFium` does, returning the bytes produced but reading no more
/// than `limit` of them.
fn inflate_bounded(data: &[u8], limit: u64) -> Vec<u8> {
    inflate_partial(data, limit).0
}

/// Inflates `data` as Flate (zlib, then raw deflate) and returns the number of
/// bytes produced, reading no more than `limit` of them and discarding the
/// output. Holds no more than one decoder block, so counting an 8 GiB bomb
/// costs the CPU to inflate `limit` bytes and essentially no memory.
fn inflate_counting(data: &[u8], limit: u64) -> u64 {
    inflate_partial_counting(data, limit)
}

/// Inflates `data` with one Flate decoder (`zlib_header` selects the zlib
/// wrapper, otherwise raw deflate), producing at most `limit` bytes, and says
/// whether the stream finished without an error.
///
/// The decoder is driven directly rather than through `Read`: when a read
/// fails, `flate2`'s reader reports the error without returning the bytes that
/// call produced, so `read_to_end` and `copy` would lose them. Here the bytes
/// written by the failing call are kept, as `PDFium` keeps them. The output is
/// kept only when `keep` is set; otherwise it goes to a scratch buffer, so
/// counting a large stream costs little memory.
fn inflate_one(data: &[u8], zlib_header: bool, limit: u64, keep: bool) -> (Vec<u8>, u64, bool) {
    inflate_one_into(Vec::new(), data, zlib_header, limit, keep)
}

/// [`inflate_one`], with the output that is kept appended to `kept`.
fn inflate_one_into(
    mut kept: Vec<u8>,
    data: &[u8],
    zlib_header: bool,
    limit: u64,
    keep: bool,
) -> (Vec<u8>, u64, bool) {
    use flate2::{Decompress, FlushDecompress, Status};

    const CHUNK: usize = 64 * 1024;
    let mut decoder = Decompress::new(zlib_header);
    let mut scratch = vec![0u8; CHUNK];
    let mut input = data;
    let mut produced: u64 = 0;
    let mut ok = false;
    while produced < limit {
        let room = usize::try_from(limit - produced)
            .unwrap_or(CHUNK)
            .min(CHUNK);
        let before_in = decoder.total_in();
        let before_out = decoder.total_out();
        let result = decoder.decompress(input, &mut scratch[..room], FlushDecompress::None);
        let consumed = usize::try_from(decoder.total_in() - before_in).unwrap_or(input.len());
        let wrote = usize::try_from(decoder.total_out() - before_out).unwrap_or(0);
        if keep {
            kept.extend_from_slice(&scratch[..wrote]);
        }
        produced = produced.saturating_add(wrote as u64);
        input = &input[consumed.min(input.len())..];
        match result {
            Ok(Status::StreamEnd) => {
                ok = true;
                break;
            }
            Ok(_) if consumed == 0 && wrote == 0 => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    (kept, produced, ok)
}

/// Inflates `data` as zlib and, when that fails, as raw deflate, keeping the
/// bytes produced before an error, and says whether either decode finished
/// without an error.
///
/// A Flate stream can decode a large output and then fail, on a bad Adler-32
/// checksum or a truncated or corrupt tail. `PDFium` (`FlateUncompress` in
/// `chromium/7897`) keeps whatever was decoded before the failure, so those
/// bytes are kept here too: dropping them would charge such a stream close to
/// nothing. When the zlib decode fails, the raw deflate decode is tried as
/// well, and the larger of the two outputs is kept, so neither reading of the
/// bytes is charged less than it produces.
fn inflate_partial(data: &[u8], limit: u64) -> (Vec<u8>, bool) {
    let (zlib, _, zlib_ok) = inflate_one(data, true, limit, true);
    if zlib_ok && !zlib.is_empty() {
        return (zlib, true);
    }
    let (raw, _, raw_ok) = inflate_one(data, false, limit, true);
    if raw.len() > zlib.len() {
        (raw, raw_ok)
    } else {
        (zlib, zlib_ok || raw_ok)
    }
}

/// [`inflate_partial`] without keeping the output.
fn inflate_partial_counting(data: &[u8], limit: u64) -> u64 {
    let (_, zlib, zlib_ok) = inflate_one(data, true, limit, false);
    if zlib_ok && zlib > 0 {
        return zlib;
    }
    let (_, raw, _) = inflate_one(data, false, limit, false);
    zlib.max(raw)
}

/// The bytes [`inflate_partial`] holds at once for `data`: the zlib output and, when
/// the zlib decode does not finish, the raw deflate output beside it.
fn inflate_partial_held(data: &[u8], limit: u64) -> u64 {
    let (_, zlib, zlib_ok) = inflate_one(data, true, limit, false);
    if zlib_ok && zlib > 0 {
        return zlib;
    }
    let (_, raw, _) = inflate_one(data, false, limit, false);
    zlib.saturating_add(raw)
}

/// Inflates `data` as [`inflate_partial`] does, when its output is already
/// known to be `len` bytes long. Each of the two outputs is allocated at that
/// length, and charged first; the charges go to `held`. Fails closed when the
/// bytes inflate to more than `len`, since the rest would not be searched.
fn inflate_measured<'a>(
    data: &[u8],
    len: u64,
    charge: &'a Charge,
    held: &mut Vec<Held<'a>>,
) -> Result<Vec<u8>> {
    // One byte more lets the decoder report the end of the stream, or shows
    // that the stream does not end at `len`.
    let limit = len.saturating_add(1);
    let capacity = usize::try_from(limit).map_err(|_| unverifiable_object_stream())?;
    held.push(charge.hold(limit)?);
    let (zlib, _, zlib_ok) =
        inflate_one_into(Vec::with_capacity(capacity), data, true, limit, true);
    let output = if zlib_ok && !zlib.is_empty() {
        zlib
    } else {
        held.push(charge.hold(limit)?);
        let (raw, _, _) = inflate_one_into(Vec::with_capacity(capacity), data, false, limit, true);
        if raw.len() > zlib.len() { raw } else { zlib }
    };
    if output.len() as u64 > len {
        return Err(unverifiable_object_stream());
    }
    Ok(output)
}

/// Decodes one stage that is not Flate, when its output is already known to
/// be `len` bytes long. Its buffer grows as it fills, so `2 * (len + 1)` bytes
/// are charged first; the charge goes to `held`. Fails closed when the stage
/// decodes to more than `len`, as [`inflate_measured`] does.
fn decode_measured<'a>(
    filter: PdfFilter,
    data: &[u8],
    len: u64,
    charge: &'a Charge,
    held: &mut Vec<Held<'a>>,
) -> Result<Vec<u8>> {
    let limit = len.saturating_add(1);
    held.push(charge.hold(limit.saturating_mul(2))?);
    let decoded = decode_stage(filter, data, limit);
    if decoded.len() as u64 > len {
        return Err(unverifiable_object_stream());
    }
    Ok(decoded)
}

/// Decodes a PDF `/ASCII85Decode` stream up to `limit` output bytes. The output
/// is always smaller than the input, so this stage cannot be a bomb on its own;
/// it exists to feed the filter that follows it in a chain.
fn ascii85_decode_bounded(data: &[u8], limit: u64) -> Vec<u8> {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    let mut group = [0u8; 5];
    let mut count = 0usize;
    for &b in data {
        if out.len() as u64 >= limit as u64 {
            break;
        }
        match b {
            b'~' => break,
            b'z' if count == 0 => out.extend_from_slice(&[0, 0, 0, 0]),
            b'!'..=b'u' => {
                group[count] = b - b'!';
                count += 1;
                if count == 5 {
                    let value = group.iter().fold(0u32, |acc, &d| {
                        acc.wrapping_mul(85).wrapping_add(u32::from(d))
                    });
                    out.extend_from_slice(&value.to_be_bytes());
                    count = 0;
                }
            }
            _ => {} // whitespace and stray bytes are ignored, as in the spec
        }
    }
    if count > 1 {
        for slot in group.iter_mut().skip(count) {
            *slot = 84;
        }
        let value = group.iter().fold(0u32, |acc, &d| {
            acc.wrapping_mul(85).wrapping_add(u32::from(d))
        });
        out.extend_from_slice(&value.to_be_bytes()[..count - 1]);
    }
    out.truncate(limit);
    out
}

/// Decodes a PDF `/ASCIIHexDecode` stream up to `limit` output bytes. Like
/// ASCII85 its output is smaller than its input; it only feeds a later stage.
fn asciihex_decode_bounded(data: &[u8], limit: u64) -> Vec<u8> {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    let mut hi: Option<u8> = None;
    for &b in data {
        if out.len() >= limit {
            break;
        }
        let nibble = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            b'>' => break,
            _ => continue,
        };
        match hi.take() {
            None => hi = Some(nibble),
            Some(h) => out.push((h << 4) | nibble),
        }
    }
    if let Some(h) = hi {
        out.push(h << 4);
    }
    out.truncate(limit);
    out
}

/// Decodes a PDF `/RunLengthDecode` stream up to `limit` output bytes.
fn runlength_decode_bounded(data: &[u8], limit: u64) -> Vec<u8> {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    let mut i = 0;
    while i < data.len() && out.len() < limit {
        let length = data[i];
        i += 1;
        match length {
            128 => break, // end-of-data marker
            0..=127 => {
                let run = usize::from(length) + 1;
                let end = (i + run).min(data.len());
                out.extend_from_slice(&data[i..end]);
                i = end;
            }
            129..=255 => {
                let run = 257 - usize::from(length);
                if let Some(&byte) = data.get(i) {
                    out.resize(out.len() + run, byte);
                    i += 1;
                } else {
                    break;
                }
            }
        }
    }
    out.truncate(limit);
    out
}

/// Bounds what `PDFium` decodes from object streams (`/Type /ObjStm`), whose
/// decoded bytes hold objects that the raw scan in [`pdf_streams`] never sees:
/// `PDFium` parses an object stored in an object stream with the same parser
/// it uses for the file, so a dictionary followed by `stream` there is a
/// stream it decodes, even though the specification does not allow streams in
/// object streams.
///
/// Each object stream is decoded again, within the budget left after every
/// raw stream was counted, and its decoded bytes are charged to the budget.
/// The decoded bytes are then tokenised, the way the raw scan tokenises the
/// file, and every stream found in them is budgeted through its whole filter
/// chain; an object stream found in them is checked the same way, up to
/// [`MAX_OBJECT_STREAM_DEPTH`]. An object stream whose contents cannot be
/// checked fails the document closed: one that does not decode, one whose
/// predictor cannot be reversed, and every object stream in an encrypted
/// document, whose streams are encrypted.
///
/// `decoded_lens` holds what [`decoded_len_within`] returned for each of
/// `streams`.
fn ensure_object_streams_within_budget(
    raw: &[u8],
    streams: &[PdfStream],
    decoded_lens: &[u64],
    consumed: &mut u64,
    charge: &Charge,
) -> Result<()> {
    debug_assert_eq!(streams.len(), decoded_lens.len());
    for (stream, &decoded_len) in streams.iter().zip(decoded_lens) {
        if stream_dict_is_object_stream(&raw[stream.dict_start.min(raw.len())..]) {
            check_object_stream(stream, raw, decoded_len, consumed, 0, charge)?;
        }
    }
    Ok(())
}

/// How deeply object streams may nest inside one another before the document
/// fails closed. Object streams cannot hold streams, so any nesting is
/// already outside what a writer produces.
const MAX_OBJECT_STREAM_DEPTH: usize = 4;

/// The error for an object stream whose contents cannot be checked against
/// the budget.
fn unverifiable_object_stream() -> Error {
    Error::DocumentTooLarge {
        format: DocumentType::Pdf,
        reason: "it contains an object stream whose contents cannot be checked against the "
            .to_owned()
            + "decompression limit (an object stream that does not decode, uses a predictor "
            + "that cannot be reversed, or is encrypted)",
    }
}

/// Decodes one object stream, charges its decoded bytes, and budgets every
/// stream its decoded bytes hold.
///
/// The decoded bytes are kept while they are searched, and while any object
/// stream inside them is checked, so `charge` is charged for them before each
/// is decoded and until this returns. `decoded_len` is what
/// [`decoded_len_within`] returned for `stream`.
fn check_object_stream(
    stream: &PdfStream,
    raw: &[u8],
    decoded_len: u64,
    consumed: &mut u64,
    depth: usize,
    charge: &Charge,
) -> Result<()> {
    if depth > MAX_OBJECT_STREAM_DEPTH {
        return Err(unverifiable_object_stream());
    }
    let dict = &raw[stream.dict_start.min(raw.len())..];
    let data = object_stream_data(stream, raw);
    // Declared before `decoded`, so the charges are released after the buffers are freed.
    let mut held = Vec::new();
    // Decoding again may produce up to the whole per-document limit: a filtered
    // object stream's output was already charged once, so it only has to fit
    // the limit itself, not what is left after it was charged.
    let mut decoded = decode_chain_within(
        &stream.filters,
        data,
        decoded_len,
        MAX_PACKAGE_BYTES,
        charge,
        &mut held,
    )?
    .ok_or_else(unverifiable_object_stream)?;
    if let Some(params) = object_stream_predictor(dict) {
        held.push(charge.hold(predictor_memory_bound(
            decoded.len(),
            params,
            MAX_PACKAGE_BYTES,
        ))?);
        decoded = reverse_predictor(&decoded, params, MAX_PACKAGE_BYTES)
            .ok_or_else(unverifiable_object_stream)?;
        ensure_within(decoded.len() as u64, MAX_PACKAGE_BYTES)?;
    }
    // The object stream's own decoded bytes were already charged by the raw
    // pass when it is filtered, and an unfiltered one's bytes are stored, not
    // decompressed. Only streams found inside it are charged here.

    let mut index = charge.hold(0)?;
    for inner in streams_in_object_stream(dict, &decoded, &mut index)? {
        let remaining = MAX_PACKAGE_BYTES.saturating_sub(*consumed);
        let size = decoded_len_within(&inner, &decoded, remaining, charge)?;
        *consumed = consumed.saturating_add(size);
        if stream_dict_is_object_stream(&decoded[inner.dict_start..]) {
            check_object_stream(&inner, &decoded, size, consumed, depth + 1, charge)?;
        }
    }
    Ok(())
}

/// The stored bytes of an object stream. A filtered stream's decoder stops at
/// the end of its compressed data, so it reads from `data_start` on. An
/// unfiltered one's data is its `/Length` bytes when `endstream` follows them,
/// as the reader decides it, and otherwise runs to the `endstream` keyword
/// found outside strings and comments, so `endstream` inside a string does not
/// end it early.
fn object_stream_data<'a>(stream: &PdfStream, raw: &'a [u8]) -> &'a [u8] {
    let start = stream.data_start.min(raw.len());
    let data = &raw[start..];
    if !stream.filters.is_empty() {
        return data;
    }
    if let Some(len) = declared_length(&raw[stream.dict_start.min(raw.len())..], raw)
        && let Some(end) = data.get(..len)
    {
        let after = len + ws_len(&data[len..]);
        if data[after..].starts_with(b"endstream") {
            return end;
        }
    }
    &data[..endstream_outside_strings(data).unwrap_or(data.len())]
}

/// Offsets of every `trailer` keyword outside literal strings, hex strings,
/// comments, and the stream data ranges in `streams` (sorted by start). Stream
/// data is skipped whole: an encrypted stream is ciphertext, and a `(` in it
/// can otherwise open a literal string that runs past the trailer.
fn trailer_keywords_outside_strings(raw: &[u8], streams: &[(usize, usize)]) -> Vec<usize> {
    let mut found = Vec::new();
    let mut i = 0;
    let mut next_stream = 0;
    while i < raw.len() {
        while next_stream < streams.len() && streams[next_stream].1 <= i {
            next_stream += 1;
        }
        if let Some(&(start, end)) = streams.get(next_stream)
            && start <= i
            && i < end
        {
            i = end;
            continue;
        }
        match raw[i] {
            b'(' => i += skip_literal_string(&raw[i..]).unwrap_or(raw.len() - i),
            b'<' if raw.get(i + 1) != Some(&b'<') => {
                i += skip_hex_string(&raw[i..]).unwrap_or(1);
            }
            b'%' => {
                while i < raw.len() && raw[i] != b'\n' && raw[i] != b'\r' {
                    i += 1;
                }
            }
            _ => {
                if raw[i..].starts_with(b"trailer")
                    && (i == 0 || is_pdf_whitespace(raw[i - 1]) || is_pdf_delimiter(raw[i - 1]))
                    && token_ends(raw, i + b"trailer".len())
                {
                    found.push(i);
                }
                i += 1;
            }
        }
    }
    found
}

/// The `/Length` of the stream dictionary at `dict[0]`, when it is a direct
/// non-negative integer or an indirect reference to one in `raw`.
fn declared_length(dict: &[u8], raw: &[u8]) -> Option<usize> {
    let mut value = None;
    for_each_dict_entry(dict, |key, at| {
        if key == b"Length" {
            value = Some(at);
        }
    })?;
    let value = &dict[value?..];
    let first = parse_integer(value)?;
    let first_len = skip_number(value)?;
    let rest = &value[first_len..];
    let gen_at = ws_len(rest);
    let is_reference = gen_at > 0
        && skip_number(&rest[gen_at..]).is_some_and(|gen_len| {
            let r_at = gen_at + gen_len + ws_len(&rest[gen_at + gen_len..]);
            rest.get(r_at) == Some(&b'R') && token_ends(rest, r_at + 1)
        });
    if !is_reference {
        return usize::try_from(first).ok();
    }
    // Find `N G obj` followed by the integer.
    let obj_num = first.to_string();
    for at in memmem::find_iter(raw, b"obj") {
        if !is_obj_keyword(raw, at) {
            continue;
        }
        let header = raw[..at].trim_ascii_end();
        let header = header
            .rsplit(|b| is_pdf_whitespace(*b))
            .nth(1)
            .unwrap_or(b"");
        if header != obj_num.as_bytes() {
            continue;
        }
        let body = at + b"obj".len();
        let body = body + ws_len(&raw[body..]);
        return parse_integer(&raw[body..]).and_then(|n| usize::try_from(n).ok());
    }
    None
}

/// The offset of the first `endstream` keyword in `data` that is outside
/// literal strings, hex strings, and comments.
fn endstream_outside_strings(data: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i < data.len() {
        match data[i] {
            b'(' => i += skip_literal_string(&data[i..]).unwrap_or(data.len() - i),
            b'<' if data.get(i + 1) != Some(&b'<') => {
                i += skip_hex_string(&data[i..]).unwrap_or(1);
            }
            b'%' => {
                while i < data.len() && data[i] != b'\n' && data[i] != b'\r' {
                    i += 1;
                }
            }
            _ => {
                if data[i..].starts_with(b"endstream")
                    && (i == 0 || is_pdf_whitespace(data[i - 1]) || is_pdf_delimiter(data[i - 1]))
                    && token_ends(data, i + b"endstream".len())
                {
                    return Some(i);
                }
                i += 1;
            }
        }
    }
    None
}

/// Decodes `data` through `filters`, keeping the result, and fails once it
/// passes `remaining`. `None` when the chain ends in an image codec or the
/// data does not decode.
///
/// Every stage is kept, the last one included, so `charge` is charged before
/// each is decoded. The charges go to `held`, for the caller to keep for as
/// long as it keeps the result.
///
/// `last_len` is the length [`decoded_len_within`] measured for the last
/// stage, which is decoded once, to no more than that length, and charged
/// from it ([`inflate_measured`], [`decode_measured`]).
fn decode_chain_within<'a>(
    filters: &[PdfFilter],
    data: &[u8],
    last_len: u64,
    remaining: u64,
    charge: &'a Charge,
    held: &mut Vec<Held<'a>>,
) -> Result<Option<Vec<u8>>> {
    let cap = remaining.saturating_add(1);
    let mut current: Option<Vec<u8>> = None;
    let last = filters.len().saturating_sub(1);
    for (idx, &filter) in filters.iter().enumerate() {
        match filter {
            PdfFilter::Unbounded => return Err(unverifiable_pdf_filter()),
            PdfFilter::Image => {
                return if idx == last {
                    Ok(None)
                } else {
                    Err(unverifiable_pdf_filter())
                };
            }
            _ => {}
        }
        let input: &[u8] = current.as_deref().unwrap_or(data);
        let decoded = if idx != last {
            held.push(charge.hold(stage_memory_bound(filter, input, cap))?);
            if filter == PdfFilter::Flate {
                inflate_checked(input, cap)
            } else {
                decode_stage(filter, input, cap)
            }
        } else if filter == PdfFilter::Flate {
            inflate_measured(input, last_len, charge, held)?
        } else {
            decode_measured(filter, input, last_len, charge, held)?
        };
        ensure_within(decoded.len() as u64, remaining)?;
        current = Some(decoded);
    }
    if current.is_none() {
        // Stored bytes are borrowed, so an oversized stored object stream is
        // refused before anything is copied.
        ensure_within(data.len() as u64, remaining)?;
        held.push(charge.hold(data.len() as u64)?);
    }
    Ok(Some(current.unwrap_or_else(|| data.to_vec()))).and_then(|decoded| {
        if let Some(bytes) = &decoded {
            ensure_within(bytes.len() as u64, remaining)?;
        }
        Ok(decoded)
    })
}

/// Inflates `data` as [`inflate_bounded`] does, keeping the bytes produced
/// before an error.
fn inflate_checked(data: &[u8], limit: u64) -> Vec<u8> {
    // A damaged stream is not refused for being damaged: `PDFium` keeps and
    // reads whatever was decoded before the error, and that is what is checked.
    inflate_partial(data, limit).0
}

/// Calls `visit(key, value_start)` for each top-level entry of the dictionary
/// at `data[0]`, where `value_start` is the offset of the entry's value.
/// `None` when the dictionary does not parse.
fn for_each_dict_entry(data: &[u8], mut visit: impl FnMut(&[u8], usize)) -> Option<()> {
    if !data.starts_with(b"<<") {
        return None;
    }
    let mut i = 2;
    loop {
        i += ws_len(&data[i..]);
        if data.get(i..i + 2) == Some(b">>") {
            return Some(());
        }
        if data.get(i) != Some(&b'/') {
            return None;
        }
        let (name, name_len) = read_name(&data[i + 1..]);
        i += 1 + name_len;
        i += ws_len(&data[i..]);
        visit(&name, i);
        i += skip_value(&data[i..], 1)?;
    }
}

/// Whether the dictionary at `dict[0]` declares `/Type /ObjStm`, the way
/// `PDFium` decides a stream is an object stream: the `/Type` value must be a
/// direct name, and names are compared with `#XX` escapes decoded.
fn stream_dict_is_object_stream(dict: &[u8]) -> bool {
    let mut found = false;
    let parsed = for_each_dict_entry(dict, |key, value| {
        if key == b"Type" && dict.get(value) == Some(&b'/') {
            let (name, _) = read_name(&dict[value + 1..]);
            // A duplicate key is undefined; either value may be the one used.
            found |= name.as_ref() == b"ObjStm";
        }
    });
    parsed.is_some() && found
}

/// Whether the document is encrypted: a trailer dictionary, or a
/// cross-reference stream's dictionary, has an `/Encrypt` entry. Stream data is
/// not searched, so the word in page content does not count, and neither do
/// strings and comments inside those dictionaries.
fn pdf_has_encrypt_entry(raw: &[u8], streams: &[PdfStream]) -> bool {
    let dict_has_encrypt = |dict: &[u8]| {
        let mut found = false;
        let _ = for_each_dict_entry(dict, |key, value| {
            // `/Encrypt null` is no encryption dictionary.
            found |= key == b"Encrypt" && skip_keyword(&dict[value..], b"null").is_none();
        });
        found
    };
    let mut ranges: Vec<(usize, usize)> = streams
        .iter()
        .map(|stream| {
            let start = stream.data_start.min(raw.len());
            let data = &raw[start..];
            // The declared `/Length` is used only when `endstream` follows it
            // and the bytes it covers contain no `trailer` keyword, so it
            // cannot hide a trailer. Otherwise stream data ends at the first
            // `endstream` or `endobj`, whichever comes first. When that
            // keyword is not an `endstream` followed by `endobj`, it may be
            // data rather than the end of the stream, and the rest of the
            // object up to its `endobj` is stream data too, unless the next
            // object comes first.
            let declared =
                declared_length(&raw[stream.dict_start.min(raw.len())..], raw).filter(|&len| {
                    data.get(..len).is_some_and(|covered| {
                        memmem::find(covered, b"trailer").is_none()
                            && data[len + ws_len(&data[len..])..].starts_with(b"endstream")
                    })
                });
            let end = if let Some(len) = declared {
                start + len
            } else {
                let first_end = [b"endstream".as_slice(), b"endobj".as_slice()]
                    .iter()
                    .filter_map(|word| memmem::find(data, word))
                    .min();
                let mut end = first_end.map_or(raw.len(), |len| start + len);
                if let Some(len) = first_end {
                    let word_len = if data[len..].starts_with(b"endstream") {
                        b"endstream".len()
                    } else {
                        b"endobj".len()
                    };
                    let next = start + len + word_len;
                    let closed = word_len == b"endstream".len()
                        && raw[next + ws_len(&raw[next..])..].starts_with(b"endobj");
                    if !closed {
                        end = [
                            memmem::find(&raw[next..], b"endobj").map(|at| next + at),
                            memmem::find(&raw[next..], b" obj").map(|at| next + at),
                        ]
                        .into_iter()
                        .flatten()
                        .min()
                        .unwrap_or(raw.len());
                    }
                }
                end
            };
            (start, end)
        })
        .collect();
    ranges.sort_unstable();
    if streams
        .iter()
        .any(|stream| dict_has_encrypt(&raw[stream.dict_start.min(raw.len())..]))
    {
        return true;
    }
    trailer_keywords_outside_strings(raw, &ranges)
        .into_iter()
        .any(|at| {
            let inside_stream = ranges.iter().any(|&(start, end)| start <= at && at < end);
            let from = at + b"trailer".len();
            !inside_stream
                && (at == 0 || is_pdf_whitespace(raw[at - 1]) || is_pdf_delimiter(raw[at - 1]))
                && token_ends(raw, from)
                && dict_has_encrypt(&raw[from + ws_len(&raw[from..])..])
        })
}

/// Predictor parameters of an object stream.
#[derive(Clone, Copy)]
struct PredictorParams {
    predictor: i64,
    colors: usize,
    bits: usize,
    columns: usize,
}

/// The predictor an object stream's `/DecodeParms` declares, if any.
/// `Some` with predictor 0 means the parameters could not be read, which the
/// caller treats as a predictor that cannot be reversed. A predictor the
/// budget already rejects (not on the final Flate stage) never gets here,
/// because budgeting the stream fails first.
fn object_stream_predictor(dict: &[u8]) -> Option<PredictorParams> {
    let mut parms = None;
    for_each_dict_entry(dict, |key, value| {
        if key == b"DecodeParms" || key == b"DP" {
            parms = Some(value);
        }
    })?;
    let mut at = parms?;
    // An array of parameter dictionaries: the predicting entry is the one
    // that applies, and the budget only accepts it on the final stage.
    if dict.get(at) == Some(&b'[') {
        let mut i = at + 1;
        let mut chosen = None;
        loop {
            i += ws_len(&dict[i..]);
            match dict.get(i) {
                Some(b']') => break,
                Some(_) => {
                    if dict[i..].starts_with(b"<<") {
                        chosen = Some(i);
                    }
                    i += skip_value(&dict[i..], 2)?;
                }
                None => return None,
            }
        }
        at = chosen?;
    }
    if !dict[at..].starts_with(b"<<") {
        return (skip_keyword(&dict[at..], b"null").is_none()).then_some(PredictorParams {
            predictor: 0,
            colors: 1,
            bits: 8,
            columns: 1,
        });
    }
    let mut settings = PredictorParams {
        predictor: 1,
        colors: 1,
        bits: 8,
        columns: 1,
    };
    let mut unreadable = false;
    for_each_dict_entry(&dict[at..], |key, value| {
        let slot = match key {
            b"Predictor" | b"P" => Some(0),
            b"Colors" => Some(1),
            b"BitsPerComponent" => Some(2),
            b"Columns" => Some(3),
            _ => None,
        };
        let Some(slot) = slot else { return };
        match parse_integer(&dict[at + value..]) {
            Some(n) if slot == 0 => settings.predictor = n,
            Some(n) if n >= 1 => {
                let n = usize::try_from(n).unwrap_or(usize::MAX);
                match slot {
                    1 => settings.colors = n,
                    2 => settings.bits = n,
                    _ => settings.columns = n,
                }
            }
            _ => unreadable = true,
        }
    })?;
    if unreadable {
        settings.predictor = 0;
    }
    (settings.predictor > 1 || unreadable).then_some(settings)
}

fn parse_integer(data: &[u8]) -> Option<i64> {
    let len = skip_number(data)?;
    std::str::from_utf8(&data[..len]).ok()?.parse().ok()
}

/// The most memory [`reverse_predictor`] can hold for `input_len` bytes of input: its
/// output, which a padded final row can make it grow once, and two rows of working
/// space. A row longer than `limit` is refused before anything is allocated.
fn predictor_memory_bound(input_len: usize, p: PredictorParams, limit: u64) -> u64 {
    let row_len = (p.columns as u64)
        .saturating_mul(p.colors as u64)
        .saturating_mul(p.bits as u64)
        .saturating_add(7)
        / 8;
    let row_len = if row_len > limit { 0 } else { row_len };
    (input_len as u64).saturating_add(row_len).saturating_mul(3)
}

/// Reverses a TIFF (`/Predictor 2`) or PNG (`/Predictor 10` to `15`) predictor
/// on `data`. `None` when the parameters are unsupported or the data does not
/// fit them. The output is never longer than the input.
/// `limit` is the remaining budget: a row longer than it, or output that would
/// pass it, returns `None` before that memory is allocated.
fn reverse_predictor(data: &[u8], p: PredictorParams, limit: u64) -> Option<Vec<u8>> {
    if !matches!(p.bits, 1 | 2 | 4 | 8 | 16) || p.colors > 32 {
        return None;
    }
    let bits_per_pixel = p.colors.checked_mul(p.bits)?;
    let row_len = p.columns.checked_mul(bits_per_pixel)?.checked_add(7)? / 8;
    let bpp = bits_per_pixel.div_ceil(8).max(1);
    if row_len == 0 || row_len as u64 > limit {
        return None;
    }
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut out = Vec::with_capacity(data.len().min(limit));
    match p.predictor {
        2 => {
            if p.bits != 8 {
                return None;
            }
            for row in data.chunks(row_len) {
                if out.len().saturating_add(row.len()) > limit {
                    return None;
                }
                let start = out.len();
                out.extend_from_slice(row);
                for i in p.colors..row.len() {
                    out[start + i] = out[start + i].wrapping_add(out[start + i - p.colors]);
                }
            }
        }
        10..=15 => {
            let mut prev = vec![0u8; row_len];
            let mut pos = 0;
            while pos < data.len() {
                let filter = if p.predictor == 10 { 0 } else { data[pos] };
                pos += 1;
                // A short final row is padded, but never past the budget.
                if out.len().saturating_add(row_len) > limit {
                    return None;
                }
                let end = (pos + row_len).min(data.len());
                let mut row = data[pos..end].to_vec();
                row.resize(row_len, 0);
                pos = end;
                for i in 0..row_len {
                    let left = if i >= bpp { row[i - bpp] } else { 0 };
                    let up = prev[i];
                    let up_left = if i >= bpp { prev[i - bpp] } else { 0 };
                    let add = match filter {
                        0 => 0,
                        1 => left,
                        2 => up,
                        3 => (u16::midpoint(u16::from(left), u16::from(up)) & 0xff) as u8,
                        4 => paeth(left, up, up_left),
                        _ => return None,
                    };
                    row[i] = row[i].wrapping_add(add);
                }
                out.extend_from_slice(&row);
                prev = row;
            }
        }
        _ => return None,
    }
    Some(out)
}

fn paeth(left: u8, up: u8, up_left: u8) -> u8 {
    let p = i16::from(left) + i16::from(up) - i16::from(up_left);
    let (dl, du, dul) = (
        (p - i16::from(left)).abs(),
        (p - i16::from(up)).abs(),
        (p - i16::from(up_left)).abs(),
    );
    if dl <= du && dl <= dul {
        left
    } else if du <= dul {
        up
    } else {
        up_left
    }
}

/// The stream objects `PDFium` can reach inside the decoded bytes of an object
/// stream whose dictionary is `dict`.
///
/// `PDFium` does not read an object stream from its start: it reads the `/N`
/// pairs of object number and offset at the start, then parses the object at
/// `/First` plus each offset on its own (`CPDF_ObjectStream`). So each indexed
/// offset is parsed on its own here too, and an object is a stream when its
/// dictionary is followed by the `stream` keyword.
///
/// Fails closed when `/N` or `/First` is not a direct non-negative integer, or
/// an indexed object starts with a dictionary that does not parse.
///
/// The search keeps one bit for each byte of `data` and the list it returns,
/// which doubles as it fills. Both are charged to `index` before they are
/// allocated, every size the list takes included, since the old list is held
/// while the new one is filled. A found stream's list of filters is charged
/// once its dictionary has been read.
fn streams_in_object_stream(
    dict: &[u8],
    data: &[u8],
    index: &mut Held<'_>,
) -> Result<Vec<PdfStream>> {
    let (mut n, mut first) = (None, None);
    for_each_dict_entry(dict, |key, value| match key {
        b"N" => n = parse_integer(&dict[value..]).filter(|&v| v >= 0),
        b"First" => first = parse_integer(&dict[value..]).filter(|&v| v >= 0),
        _ => {}
    })
    .ok_or_else(unverifiable_object_stream)?;
    let (Some(n), Some(first)) = (n, first) else {
        return Err(unverifiable_object_stream());
    };
    let first = usize::try_from(first).unwrap_or(usize::MAX);

    let mut streams = Vec::new();
    let seen_len = data.len().div_ceil(8);
    index.grow(seen_len as u64)?;
    let mut seen = vec![0u8; seen_len];
    let mut i = 0;
    // Each pair takes at least two bytes, so more pairs than that are not read.
    for _ in 0..n.min(i64::try_from(data.len()).unwrap_or(i64::MAX)) {
        i += ws_len(&data[i.min(data.len())..]);
        if i >= data.len() {
            break;
        }
        // An index entry that is not a plain non-negative integer is read
        // differently by different readers, so the object stream fails closed.
        let Some((obj_num, obj_len)) = index_number(&data[i..]) else {
            return Err(unverifiable_object_stream());
        };
        i += obj_len;
        i += ws_len(&data[i.min(data.len())..]);
        if i >= data.len() {
            break;
        }
        let Some((offset, off_len)) = index_number(&data[i..]) else {
            return Err(unverifiable_object_stream());
        };
        i += off_len;
        if obj_num == 0 {
            continue;
        }
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        let at = first.saturating_add(offset).saturating_add(ws_len(
            data.get(first.saturating_add(offset)..).unwrap_or(&[]),
        ));
        if at >= data.len() || !data[at..].starts_with(b"<<") {
            continue;
        }
        let (seen_byte, seen_bit) = (at / 8, 1u8 << (at % 8));
        if seen[seen_byte] & seen_bit != 0 {
            continue;
        }
        seen[seen_byte] |= seen_bit;
        if let Some(stream) = stream_at(data, at)? {
            if streams.len() == streams.capacity() {
                let capacity = streams.capacity().saturating_mul(2).max(4);
                index.grow((capacity as u64).saturating_mul(size_of::<PdfStream>() as u64))?;
                streams.reserve_exact(capacity - streams.len());
            }
            index.grow(
                (stream.filters.capacity() as u64).saturating_mul(size_of::<PdfFilter>() as u64),
            )?;
            streams.push(stream);
        }
    }

    Ok(streams)
}

/// One token of an object stream's index: a plain non-negative integer and
/// the bytes it takes. `None` when the token is anything else.
fn index_number(data: &[u8]) -> Option<(i64, usize)> {
    let len = skip_number(data)?;
    if data.first() == Some(&b'-') || data[..len].contains(&b'.') {
        return None;
    }
    Some((parse_integer(&data[..len])?, len))
}

/// The stream object whose dictionary starts at `at`, if a `stream` keyword
/// follows that dictionary. Fails closed when the dictionary does not parse.
fn stream_at(data: &[u8], at: usize) -> Result<Option<PdfStream>> {
    let Some(dict) = parse_dictionary(&data[at..], 0) else {
        return Err(unverifiable_object_stream());
    };
    let dict_end = at + dict.consumed;
    let keyword = dict_end + ws_len(&data[dict_end..]);
    if !(data[keyword..].starts_with(b"stream") && is_stream_keyword(data, keyword)) {
        return Ok(None);
    }
    Ok(Some(PdfStream {
        filters: dict.filters,
        data_start: stream_data_start(data, keyword + b"stream".len()),
        dict_start: at,
    }))
}

#[cfg(test)]
pub(crate) mod test_support {
    use bytes::Bytes;
    use std::io::Write;
    use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

    /// The content of one entry of a test package.
    pub(crate) enum Part<'a> {
        Bytes(&'a [u8]),
        /// `prefix`, then `byte` repeated `len` times, then `suffix`: deflates
        /// to a tiny entry however large `len` is.
        Repeated {
            prefix: &'a [u8],
            byte: u8,
            len: usize,
            suffix: &'a [u8],
        },
    }

    /// Builds a deflate-compressed zip from `parts`, streaming repeated content
    /// in 1 MiB chunks so that building a bomb never holds it in memory.
    pub(crate) fn deflated_package(parts: &[(&str, Part<'_>)]) -> Bytes {
        let mut zip = ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .compression_level(Some(1));
        for (name, part) in parts {
            zip.start_file(*name, options).expect("start zip entry");
            match part {
                Part::Bytes(bytes) => zip.write_all(bytes).expect("write zip entry"),
                Part::Repeated {
                    prefix,
                    byte,
                    len,
                    suffix,
                } => {
                    zip.write_all(prefix).expect("write zip entry prefix");
                    let chunk = vec![*byte; 1024 * 1024];
                    let mut left = *len;
                    while left > 0 {
                        let n = left.min(chunk.len());
                        zip.write_all(&chunk[..n]).expect("write zip entry chunk");
                        left -= n;
                    }
                    zip.write_all(suffix).expect("write zip entry suffix");
                }
            }
        }
        Bytes::from(zip.finish().expect("finish zip").into_inner())
    }

    /// A structurally complete single-page PDF whose page `/Contents` stream
    /// carries `filter_decl` and `data`. Catalog, Pages, Page, xref, and trailer
    /// are all present, so `PDFium` would load and expand the stream if the
    /// preflight did not reject it first — the shape Copilot asked for as a
    /// loadable chained-filter regression fixture.
    pub(crate) fn loadable_pdf_with_content_stream(filter_decl: &[u8], data: &[u8]) -> Bytes {
        let mut content = Vec::new();
        content.extend_from_slice(b"<< /Length ");
        content.extend_from_slice(data.len().to_string().as_bytes());
        content.extend_from_slice(b" /Filter ");
        content.extend_from_slice(filter_decl);
        content.extend_from_slice(b" >>\nstream\n");
        content.extend_from_slice(data);
        content.extend_from_slice(b"\nendstream");

        let objs: [&[u8]; 4] = [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << >> >>",
            content.as_slice(),
        ];

        let mut out = b"%PDF-1.7\n".to_vec();
        let mut offsets = Vec::with_capacity(objs.len());
        for (i, body) in objs.iter().enumerate() {
            offsets.push(out.len());
            out.extend_from_slice(format!("{} 0 obj\n", i + 1).as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_pos = out.len();
        let n = objs.len() + 1;
        out.extend_from_slice(format!("xref\n0 {n}\n").as_bytes());
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            out.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
        }
        out.extend_from_slice(
            format!("trailer\n<< /Size {n} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF")
                .as_bytes(),
        );
        Bytes::from(out)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{Part, deflated_package, loadable_pdf_with_content_stream};
    use super::*;

    const LIMITS: Limits = Limits {
        entry_bytes: 1024,
        package_bytes: 4096,
        entries: MAX_ENTRIES,
        name_bytes: MAX_NAME_BYTES,
    };

    fn repeated(len: usize) -> Part<'static> {
        Part::Repeated {
            prefix: b"",
            byte: b'a',
            len,
            suffix: b"",
        }
    }

    fn too_large_reason(result: Result<Bytes>) -> String {
        match result {
            Err(Error::DocumentTooLarge {
                format: DocumentType::Docx,
                reason,
            }) => reason,
            Err(other) => panic!("expected a DocumentTooLarge error, got: {other}"),
            Ok(_) => panic!("expected a DocumentTooLarge error, but the package was accepted"),
        }
    }

    #[test]
    fn rebuilt_package_holds_the_same_entries_uncompressed() {
        let raw = deflated_package(&[
            ("a.xml", Part::Bytes(b"<a>first</a>")),
            ("dir/b.xml", repeated(1024)),
        ]);
        let rebuilt =
            rebuild_package(&raw, DocumentType::Docx, LIMITS).expect("package within limits");

        let mut archive = ZipArchive::new(Cursor::new(rebuilt)).expect("rebuilt package opens");
        let mut entries = Vec::new();
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).expect("entry");
            assert_eq!(entry.compression(), CompressionMethod::Stored);
            let name = entry.name().expect("entry name").into_owned();
            let mut data = Vec::new();
            entry.read_to_end(&mut data).expect("read entry");
            entries.push((name, data));
        }
        assert_eq!(
            entries,
            vec![
                ("a.xml".to_owned(), b"<a>first</a>".to_vec()),
                ("dir/b.xml".to_owned(), vec![b'a'; 1024]),
            ]
        );
    }

    #[test]
    fn rejects_an_entry_one_byte_over_the_entry_limit() {
        let raw = deflated_package(&[("big.xml", repeated(1025))]);
        assert_eq!(
            too_large_reason(rebuild_package(&raw, DocumentType::Docx, LIMITS)),
            "archive entry 'big.xml' decompresses to more than 1024 bytes, the per-entry limit"
        );
    }

    /// Entries each within the per-entry limit, together over the per-document
    /// limit — the shape of a bomb built from many entries, or from entries
    /// that share one compressed stream.
    #[test]
    fn rejects_entries_that_together_exceed_the_package_limit() {
        let raw = deflated_package(&[
            ("1.xml", repeated(1024)),
            ("2.xml", repeated(1024)),
            ("3.xml", repeated(1024)),
            ("4.xml", repeated(1024)),
        ]);
        rebuild_package(&raw, DocumentType::Docx, LIMITS)
            .expect("exactly at the package limit is accepted");

        let raw = deflated_package(&[
            ("1.xml", repeated(1024)),
            ("2.xml", repeated(1024)),
            ("3.xml", repeated(1024)),
            ("4.xml", repeated(1024)),
            ("5.xml", repeated(1)),
        ]);
        assert_eq!(
            too_large_reason(rebuild_package(&raw, DocumentType::Docx, LIMITS)),
            "the archive decompresses to more than 4096 bytes in total, the per-document limit"
        );
    }

    fn package_with_empty_entries(count: usize) -> Bytes {
        let names: Vec<String> = (0..count).map(|i| format!("e/{i:05}")).collect();
        let parts: Vec<(&str, Part<'_>)> = names
            .iter()
            .map(|name| (name.as_str(), Part::Bytes(b"")))
            .collect();
        deflated_package(&parts)
    }

    fn structure_reason<T>(result: Result<T>, expected_format: DocumentType) -> String {
        match result {
            Err(Error::DocumentTooLarge { format, reason }) if format == expected_format => reason,
            Err(other) => panic!("expected a DocumentTooLarge error, got: {other}"),
            Ok(_) => panic!("expected a DocumentTooLarge error, but the package was accepted"),
        }
    }

    /// Empty entries add nothing to the decompressed-byte budget, so the entry
    /// count is what bounds the work spent on them.
    #[test]
    fn rejects_a_package_one_entry_over_the_entry_limit() {
        let raw = package_with_empty_entries(MAX_ENTRIES);
        let rebuilt = rebuild_package(&raw, DocumentType::Docx, Limits::DEFAULT)
            .expect("exactly at the entry limit is accepted");
        let archive = ZipArchive::new(Cursor::new(rebuilt)).expect("rebuilt package opens");
        assert_eq!(archive.len(), MAX_ENTRIES);

        let raw = package_with_empty_entries(MAX_ENTRIES + 1);
        let expected = "the archive holds more than 10000 entries, the per-document limit";
        assert_eq!(
            structure_reason(
                rebuild_package(&raw, DocumentType::Xlsx, Limits::DEFAULT),
                DocumentType::Xlsx
            ),
            expected
        );
        assert_eq!(
            structure_reason(
                open_consistent_archive(&raw, DocumentType::Pptx, Limits::DEFAULT),
                DocumentType::Pptx
            ),
            expected
        );
    }

    #[test]
    fn rejects_entry_names_one_byte_over_the_name_limit() {
        let limits = Limits {
            name_bytes: 8,
            ..Limits::DEFAULT
        };
        let raw = deflated_package(&[("abcd", Part::Bytes(b"")), ("efgh", Part::Bytes(b""))]);
        rebuild_package(&raw, DocumentType::Docx, limits)
            .expect("names exactly at the name limit are accepted");

        let raw = deflated_package(&[("abcd", Part::Bytes(b"")), ("efghi", Part::Bytes(b""))]);
        assert_eq!(
            structure_reason(
                rebuild_package(&raw, DocumentType::Docx, limits),
                DocumentType::Docx
            ),
            "the archive's entry names total more than 8 bytes, the per-document limit"
        );
    }

    #[test]
    fn default_limits_are_described_in_mib() {
        let err = ensure_text_within_limit(MAX_TEXT_BYTES + 1, DocumentType::Xlsx)
            .expect_err("text over the limit");
        assert_eq!(
            err.to_string(),
            "Failed to parse XLSX document: the extracted text exceeds 64 MiB, the per-document \
             limit. Documents this large are not supported, and the file may be maliciously \
             crafted (for example, a decompression bomb). \
             See: https://spiceai.org/docs/features/document-processing"
        );
        ensure_text_within_limit(MAX_TEXT_BYTES, DocumentType::Xlsx)
            .expect("text exactly at the limit is accepted");
    }

    fn deflate(bytes: &[u8]) -> Vec<u8> {
        use flate2::{Compression, write::ZlibEncoder};
        use std::io::Write;
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::best());
        encoder.write_all(bytes).expect("deflate");
        encoder.finish().expect("finish deflate")
    }

    /// Deflates `n` space bytes without ever holding them, so a bomb's inner
    /// payload can be built however large `n` is.
    fn deflate_spaces(n: usize) -> Vec<u8> {
        use flate2::{Compression, write::ZlibEncoder};
        use std::io::Write;
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::best());
        let chunk = vec![b' '; 1024 * 1024];
        let mut left = n;
        while left > 0 {
            let k = left.min(chunk.len());
            encoder.write_all(&chunk[..k]).expect("deflate chunk");
            left -= k;
        }
        encoder.finish().expect("finish deflate")
    }

    fn ascii85_encode(data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for chunk in data.chunks(4) {
            let mut buf = [0u8; 4];
            buf[..chunk.len()].copy_from_slice(chunk);
            let mut value = u32::from_be_bytes(buf);
            let mut group = [0u8; 5];
            for slot in group.iter_mut().rev() {
                *slot = (value % 85) as u8 + b'!';
                value /= 85;
            }
            out.extend_from_slice(&group[..=chunk.len()]);
        }
        out.extend_from_slice(b"~>");
        out
    }

    /// Builds a one-stream PDF whose dictionary carries `dict_entries` verbatim
    /// (between the `/Length` entry and the `>>`), so a test can supply an
    /// escaped key, a comment, or an indirect `/Filter` reference.
    fn pdf_with_dict(dict_entries: &str, data: &[u8]) -> Bytes {
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n1 0 obj\n<< /Length ");
        pdf.extend_from_slice(data.len().to_string().as_bytes());
        pdf.push(b' ');
        pdf.extend_from_slice(dict_entries.as_bytes());
        pdf.extend_from_slice(b" >>\nstream\n");
        pdf.extend_from_slice(data);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        Bytes::from(pdf)
    }

    fn pdf_too_large_reason(raw: &Bytes) -> String {
        match ensure_pdf_within_budget(raw) {
            Err(Error::DocumentTooLarge {
                format: DocumentType::Pdf,
                reason,
            }) => reason,
            Err(other) => panic!("expected a DocumentTooLarge error, got: {other}"),
            Ok(()) => panic!("expected a DocumentTooLarge error, but the PDF was accepted"),
        }
    }

    #[test]
    fn ascii85_decodes_a_known_vector() {
        assert_eq!(ascii85_decode_bounded(b"9jqo^~>", 64), b"Man ");
        assert_eq!(ascii85_decode_bounded(b"z~>", 64), vec![0, 0, 0, 0]);
    }

    #[test]
    fn asciihex_decodes_bytes_and_a_trailing_nibble() {
        assert_eq!(asciihex_decode_bounded(b"48656C6C6F>", 64), b"Hello");
        assert_eq!(asciihex_decode_bounded(b"4>", 64), vec![0x40]);
    }

    #[test]
    fn runlength_decodes_literal_and_replicated_runs() {
        assert_eq!(
            runlength_decode_bounded(&[2, b'a', b'b', b'c', 254, b'x', 128], 64),
            b"abcxxx"
        );
    }

    #[test]
    fn reads_a_filter_name_and_a_filter_array() {
        let filters_of = |raw: &[u8]| -> Vec<Vec<PdfFilter>> {
            pdf_streams(raw).into_iter().map(|s| s.filters).collect()
        };
        assert_eq!(
            filters_of(b"1 0 obj << /Length 3 /Filter /FlateDecode >>stream\n"),
            vec![vec![PdfFilter::Flate]]
        );
        assert_eq!(
            filters_of(
                b"1 0 obj << /Filter [/ASCII85Decode /FlateDecode] /DecodeParms << /x 1 >> >>stream\n"
            ),
            vec![vec![PdfFilter::Ascii85, PdfFilter::Flate]]
        );
        assert_eq!(
            filters_of(b"1 0 obj << /Length 3 >>stream\n"),
            vec![Vec::<PdfFilter>::new()]
        );
    }

    /// A single-stage Flate scan measures only the first expansion, so a
    /// `[/FlateDecode /FlateDecode]` stream whose inner payload exceeds the
    /// budget must be caught by applying the whole chain. The fixture is a
    /// loadable single-page PDF (Catalog/Pages/Page/xref), so `PDFium` would
    /// expand the chain if the preflight missed it.
    #[test]
    fn rejects_a_nested_flate_bomb() {
        let over = usize::try_from(MAX_PACKAGE_BYTES).expect("fits usize") + 1024 * 1024;
        let data = deflate(&deflate_spaces(over));
        let pdf = loadable_pdf_with_content_stream(b"[/FlateDecode /FlateDecode]", &data);
        assert!(
            pdf.len() < 2 * 1024 * 1024,
            "the bomb should be small on the wire, was {} bytes",
            pdf.len()
        );
        assert!(
            pdf.windows(b"xref".len()).any(|w| w == b"xref"),
            "the fixture must be a loadable PDF with an xref"
        );
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// An ASCII85 wrapper makes the inner Flate data unreadable to a scan that
    /// only tries to inflate the raw stream bytes; decoding the chain in order
    /// still reaches the bomb. Same loadable single-page shape as the nested
    /// Flate fixture.
    #[test]
    fn rejects_an_ascii85_wrapped_flate_bomb() {
        let over = usize::try_from(MAX_PACKAGE_BYTES).expect("fits usize") + 1024 * 1024;
        let data = ascii85_encode(&deflate_spaces(over));
        let pdf = loadable_pdf_with_content_stream(b"[/ASCII85Decode /FlateDecode]", &data);
        assert!(
            pdf.len() < 2 * 1024 * 1024,
            "the bomb should be small on the wire, was {} bytes",
            pdf.len()
        );
        assert!(
            pdf.windows(b"/Type /Catalog".len())
                .any(|w| w == b"/Type /Catalog"),
            "the fixture must be a loadable PDF with a Catalog"
        );
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A legitimately chained stream well within the budget is accepted, so the
    /// filter-aware scan does not reject ordinary ASCII85+Flate content.
    #[test]
    fn accepts_a_small_chained_stream() {
        let data = ascii85_encode(&deflate(b"hello world"));
        let pdf = loadable_pdf_with_content_stream(b"[/ASCII85Decode /FlateDecode]", &data);
        ensure_pdf_within_budget(&pdf).expect("a small chained stream is within the budget");
    }

    const UNVERIFIABLE_REASON: &str = "it declares a stream filter whose decompressed size cannot be verified \
         (an indirect, LZW, encrypted, or unrecognised /Filter)";

    fn flate_bomb() -> Vec<u8> {
        let over = usize::try_from(MAX_PACKAGE_BYTES).expect("fits usize") + 1024 * 1024;
        deflate_spaces(over)
    }

    /// A `/Filter` key obscured with a `#XX` escape (`/Fil#74er` is `/Filter`)
    /// must still be recognised, so the Flate bomb behind it is budgeted.
    #[test]
    fn rejects_a_bomb_behind_an_escaped_filter_key() {
        let pdf = pdf_with_dict("/Fil#74er /FlateDecode", &flate_bomb());
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A filter name obscured with a `#XX` escape (`/Fl#61teDecode` is
    /// `/FlateDecode`) must classify as Flate, so its expansion is budgeted.
    #[test]
    fn rejects_a_bomb_behind_an_escaped_filter_name() {
        let pdf = pdf_with_dict("/Filter /Fl#61teDecode", &flate_bomb());
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A literal string that opens on one line and holds a `%` on the next is
    /// string text, not a comment, so the dictionary's `>>` after it still
    /// closes the dictionary and the Flate bomb behind it is budgeted.
    #[test]
    fn rejects_a_bomb_behind_a_multiline_literal_holding_a_percent() {
        let pdf = pdf_with_dict(
            "/Filter /FlateDecode /Note (harmless\n% literal)",
            &flate_bomb(),
        );
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// Each `/DecodeParms` value is read once per nesting level, so a stream
    /// dictionary nested sixteen deep in `/DecodeParms` costs linear time.
    /// Reading every level twice doubles the work per level; two thousand such
    /// streams then take minutes and trip the test timeout.
    #[test]
    fn scans_deeply_nested_decode_parms_in_linear_time() {
        let mut value = format!("({})", "x".repeat(64)).into_bytes();
        for _ in 0..16 {
            let mut outer = b"<< /DecodeParms ".to_vec();
            outer.extend_from_slice(&value);
            outer.extend_from_slice(b" >>");
            value = outer;
        }
        let mut pdf = b"%PDF-1.7\n".to_vec();
        for object in 1..=2000 {
            pdf.extend_from_slice(format!("{object} 0 obj\n").as_bytes());
            pdf.extend_from_slice(&value);
            pdf.extend_from_slice(b"\nstream\n\nendstream\nendobj\n");
        }
        assert_eq!(pdf_streams(&pdf).len(), 2000);
        ensure_pdf_within_budget(&Bytes::from(pdf))
            .expect("stored streams with nested parameters are within the budget");
    }

    /// A document packed with `stream` in comment lines or as a bare word,
    /// comment lines between a dictionary and its `stream`, or `<<` in a
    /// comment inside the dictionary is scanned in linear time, and the stream
    /// behind it is still found with its filter. A scan that re-read the
    /// document per occurrence would take minutes at these sizes and trip the
    /// test timeout.
    #[test]
    fn finds_a_stream_behind_megabytes_of_comments_and_stream_words() {
        let pdf = |before_dict: &[u8], in_dict: &[u8], gap: &[u8]| {
            let mut pdf = b"%PDF-1.7\n".to_vec();
            pdf.extend_from_slice(before_dict);
            pdf.extend_from_slice(b"1 0 obj\n<< /Length 3 /Filter /FlateDecode");
            pdf.extend_from_slice(in_dict);
            pdf.extend_from_slice(b" >>\n");
            pdf.extend_from_slice(gap);
            pdf.extend_from_slice(b"stream\nabc\nendstream\nendobj\n");
            pdf
        };
        let lt_comment = [b" % ".as_slice(), &b"<".repeat(500_000), b"\n"].concat();
        let shapes = [
            (
                "stream in comment lines",
                pdf(&b"% stream\n".repeat(200_000), b"", b""),
            ),
            (
                "bare stream words",
                pdf(&b"x stream\n".repeat(200_000), b"", b""),
            ),
            (
                "comment lines before stream",
                pdf(b"", b"", &b"%c\n".repeat(500_000)),
            ),
            ("<< inside a dictionary comment", pdf(b"", &lt_comment, b"")),
        ];
        for (shape, pdf) in shapes {
            let data_start = pdf.len() - b"abc\nendstream\nendobj\n".len();
            let found: Vec<(usize, Vec<PdfFilter>)> = pdf_streams(&pdf)
                .into_iter()
                .map(|stream| (stream.data_start, stream.filters))
                .collect();
            assert_eq!(found, vec![(data_start, vec![PdfFilter::Flate])], "{shape}");
        }
    }

    /// A comment between filter-array elements must not truncate the chain, so
    /// the second Flate stage of a nested bomb is still applied.
    #[test]
    fn rejects_a_bomb_with_a_comment_in_the_filter_array() {
        let data = deflate(&flate_bomb());
        let pdf = pdf_with_dict(
            "/Filter [/FlateDecode %drop the rest\n /FlateDecode]",
            &data,
        );
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// An indirect `/Filter` reference cannot be resolved by this scan, so the
    /// document is rejected rather than forwarded with an unchecked expansion.
    #[test]
    fn rejects_an_indirect_filter_reference() {
        let pdf = pdf_with_dict("/Filter 5 0 R", &flate_bomb());
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// A general-purpose `LZWDecode` stage is not decoded here; a chain that
    /// reaches one is rejected rather than left unbudgeted.
    #[test]
    fn rejects_an_lzw_filter_chain() {
        let pdf = pdf_with_dict("/Filter [/LZWDecode /FlateDecode]", b"anything at all");
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// An unrecognised filter name is rejected rather than silently skipped.
    #[test]
    fn rejects_an_unknown_filter() {
        let pdf = pdf_with_dict("/Filter /NotARealFilter", b"anything at all");
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// A terminal image codec produces a dimension-bounded raster, not a text
    /// content-stream bomb, so budgeting stops at it and the stream is accepted.
    #[test]
    fn accepts_a_terminal_image_codec() {
        let pdf = pdf_with_dict("/Filter /DCTDecode", b"\xff\xd8\xff\xe0 pretend jpeg bytes");
        ensure_pdf_within_budget(&pdf).expect("a terminal image codec stream is accepted");
    }

    /// Builds `1 0 obj << /Length N <dict entries> stream\n <data>`, splicing
    /// `/Length` in after `dict`'s opening `<<`, and asserts the one real
    /// stream's chain is actually budgeted: the final expansion exceeds
    /// `remaining`, so a scan that drops a stage, treats the stream as stored,
    /// or stops at a decoy image codec would accept it instead.
    fn assert_chain_budgeted(dict: &[u8], data: &[u8]) {
        let entries = dict
            .strip_prefix(b"<<")
            .expect("the dictionary under test opens with <<");
        let mut pdf = b"%PDF-1.7\n1 0 obj\n<< /Length ".to_vec();
        pdf.extend_from_slice(data.len().to_string().as_bytes());
        pdf.extend_from_slice(entries);
        pdf.extend_from_slice(b" stream\n");
        pdf.extend_from_slice(data);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        let streams = pdf_streams(&pdf);
        assert_eq!(streams.len(), 1, "expected exactly one stream object");
        let err = decoded_len_within(
            &streams[0],
            &pdf,
            8 * 1024,
            &Charge::unbounded(DocumentType::Pdf),
        )
        .expect_err("the declared chain must exceed the budget");
        match err {
            Error::DocumentTooLarge { reason, .. } => assert!(
                reason.contains("decompress to more than"),
                "expected the size budget to fire, got: {reason}"
            ),
            other => panic!("expected DocumentTooLarge, got: {other}"),
        }
    }

    fn double_flate() -> Vec<u8> {
        deflate(&deflate_spaces(20_000))
    }

    fn single_flate() -> Vec<u8> {
        deflate_spaces(20_000)
    }

    /// A comment between the dictionary closer and `stream` is whitespace. The
    /// double-Flate chain must still be read; guessing one Flate stage would
    /// only measure the small intermediate.
    #[test]
    fn rejects_a_chain_with_a_comment_before_stream() {
        let dict = b"<< /Filter [/FlateDecode /FlateDecode] >> % not a token\n";
        assert_chain_budgeted(dict, &double_flate());
    }

    /// A comment body may contain `>>` without ending the comment. That text
    /// must not be taken for the dictionary's closer.
    #[test]
    fn rejects_a_chain_with_closer_text_inside_the_comment() {
        let dict = b"<< /Filter [/FlateDecode /FlateDecode] >> % ignored >> ignored\n";
        assert_chain_budgeted(dict, &double_flate());
    }

    /// A second `%` inside a comment is still comment text. Taking the last `%`
    /// on the line would leave `ignored` as non-comment bytes and hide the
    /// stream; the first comment-starting `%` owns the rest of the line.
    #[test]
    fn rejects_a_chain_with_a_percent_inside_the_comment() {
        let dict = b"<< /Filter [/FlateDecode /FlateDecode] >> % ignored%again\n";
        assert_chain_budgeted(dict, &double_flate());
    }

    /// Same closer-in-comment case as a loadable single-page PDF: Catalog /
    /// Pages / Page / xref are present, and the comment sits between the
    /// content dictionary's `>>` and `stream`.
    #[test]
    fn rejects_a_loadable_bomb_with_closer_text_inside_the_comment() {
        let data = deflate(&flate_bomb());
        let mut content = Vec::new();
        content.extend_from_slice(b"<< /Length ");
        content.extend_from_slice(data.len().to_string().as_bytes());
        content.extend_from_slice(
            b" /Filter [/FlateDecode /FlateDecode] >> % ignored >> ignored\nstream\n",
        );
        content.extend_from_slice(&data);
        content.extend_from_slice(b"\nendstream");
        let objs: [&[u8]; 4] = [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << >> >>",
            content.as_slice(),
        ];
        let mut out = b"%PDF-1.7\n".to_vec();
        let mut offsets = Vec::with_capacity(objs.len());
        for (i, body) in objs.iter().enumerate() {
            offsets.push(out.len());
            out.extend_from_slice(format!("{} 0 obj\n", i + 1).as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_pos = out.len();
        let n = objs.len() + 1;
        out.extend_from_slice(format!("xref\n0 {n}\n").as_bytes());
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            out.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
        }
        out.extend_from_slice(
            format!("trailer\n<< /Size {n} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF")
                .as_bytes(),
        );
        let pdf = Bytes::from(out);
        assert!(pdf.windows(b"xref".len()).any(|w| w == b"xref"));
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// NUL is PDF whitespace, so it cannot hide the dictionary from `stream`
    /// nor split a `/Filter` key from its value.
    #[test]
    fn rejects_a_chain_with_nul_whitespace() {
        let mut before_keyword = b"<< /Filter [/FlateDecode /FlateDecode] >>".to_vec();
        before_keyword.push(0);
        assert_chain_budgeted(&before_keyword, &double_flate());

        let mut split_key = b"<< /Filter".to_vec();
        split_key.push(0);
        split_key.extend_from_slice(b"/FlateDecode >>\n");
        assert_chain_budgeted(&split_key, &single_flate());
    }

    /// A `/Filter` inside a string or a nested dictionary is not the stream's
    /// filter. The top-level Flate entry is.
    #[test]
    fn rejects_a_bomb_hidden_behind_a_decoy_filter() {
        assert_chain_budgeted(
            b"<< /Note (/Filter /DCTDecode) /Filter /FlateDecode >>\n",
            &single_flate(),
        );
        assert_chain_budgeted(
            b"<< /DecodeParms << /Filter /DCTDecode >> /Filter /FlateDecode >>\n",
            &single_flate(),
        );
        assert_chain_budgeted(b"<< /Filter /FlateDecode /Note (<<) >>\n", &single_flate());
        // A `%` inside a string on the dictionary's line is not a comment, so
        // it must not hide the closer or the real `/Filter`.
        assert_chain_budgeted(
            b"<< /Note (100% pure) /Filter /FlateDecode >>\n",
            &single_flate(),
        );
        assert_chain_budgeted(
            b"<< /Note (100 % pure) /Filter /FlateDecode >>\n",
            &single_flate(),
        );
        assert_chain_budgeted(
            b"<< /Note (% harmless) /Filter /FlateDecode >>\n",
            &single_flate(),
        );
    }

    /// The word `stream` inside content is not a stream object, so it is not
    /// given a guessed filter and cannot reject the document on its own.
    #[test]
    fn a_stream_word_inside_content_is_not_a_stream() {
        let pdf = pdf_with_dict("", b"hello stream world");
        let streams = pdf_streams(&pdf);
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].filters, [] as [PdfFilter; 0]);
    }

    /// An indirect `/Length` is how most writers declare a stream. It must not
    /// stop the dictionary parse before `/Filter` is read.
    #[test]
    fn reads_a_filter_after_an_indirect_length() {
        let raw = b"1 0 obj << /Length 4 0 R /Filter /FlateDecode >>stream\n";
        let streams = pdf_streams(raw);
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].filters, vec![PdfFilter::Flate]);
    }

    /// Unfiltered page content that happens to contain the word `stream` (and
    /// even a decoy `/Filter /LZWDecode`) must stay one stream with an empty
    /// filter chain. Scanning inside the payload would invent a second,
    /// unbounded stream and reject a legitimate document.
    #[test]
    fn accepts_content_that_mentions_stream_inside_the_payload() {
        let content = b"BT (<< /Filter /LZWDecode >>stream) Tj ET";
        // Build a loadable single-page PDF whose content stream is stored
        // (no `/Filter`) and whose `/Length` covers the whole payload.
        let mut content_obj = Vec::new();
        content_obj.extend_from_slice(b"<< /Length ");
        content_obj.extend_from_slice(content.len().to_string().as_bytes());
        content_obj.extend_from_slice(b" >>\nstream\n");
        content_obj.extend_from_slice(content);
        content_obj.extend_from_slice(b"\nendstream");
        let objs: [&[u8]; 4] = [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << >> >>",
            content_obj.as_slice(),
        ];
        let mut out = b"%PDF-1.7\n".to_vec();
        let mut offsets = Vec::with_capacity(objs.len());
        for (i, body) in objs.iter().enumerate() {
            offsets.push(out.len());
            out.extend_from_slice(format!("{} 0 obj\n", i + 1).as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_pos = out.len();
        let n = objs.len() + 1;
        out.extend_from_slice(format!("xref\n0 {n}\n").as_bytes());
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            out.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
        }
        out.extend_from_slice(
            format!("trailer\n<< /Size {n} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF")
                .as_bytes(),
        );
        let pdf = Bytes::from(out);

        let streams = pdf_streams(&pdf);
        assert_eq!(
            streams.len(),
            1,
            "payload text must not invent a second stream"
        );
        assert!(
            streams[0].filters.is_empty(),
            "an unfiltered content stream must stay unfiltered, got {:?}",
            streams[0].filters
        );
        ensure_pdf_within_budget(&pdf)
            .expect("ordinary text that mentions stream must not be rejected");
    }

    /// A direct `/Length 999999999` on an empty stream must not hide a later
    /// Flate bomb, as it would if the scan trusted the length and skipped to
    /// the end of the document.
    #[test]
    fn still_budgets_after_a_direct_length_decoy() {
        let bomb = flate_bomb();
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n");
        pdf.extend_from_slice(b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
        pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
        pdf.extend_from_slice(
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents [4 0 R 5 0 R] /Resources << >> >>\nendobj\n",
        );
        pdf.extend_from_slice(b"4 0 obj\n<< /Length 999999999 >>\nstream\nendstream\nendobj\n");
        pdf.extend_from_slice(b"5 0 obj\n<< /Length ");
        pdf.extend_from_slice(bomb.len().to_string().as_bytes());
        pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
        pdf.extend_from_slice(&bomb);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        let raw = Bytes::from(pdf);
        assert_eq!(pdf_streams(&raw).len(), 2);
        assert_eq!(
            pdf_too_large_reason(&raw),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// Object headers may use a tab between numbers (`6\t0 obj`). A Catalog
    /// string holding a fake object 6 with a huge value must not hide the later
    /// Flate bomb, as it would if the scan took that value for the empty
    /// stream's indirect `/Length`.
    #[test]
    fn still_budgets_when_the_real_length_object_uses_a_tab() {
        let bomb = flate_bomb();
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n");
        pdf.extend_from_slice(
            b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R /Note ( 6 0 obj\n99999999\nendobj) >>\nendobj\n",
        );
        pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
        pdf.extend_from_slice(
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents [4 0 R 5 0 R] /Resources << >> >>\nendobj\n",
        );
        pdf.extend_from_slice(b"4 0 obj\n<< /Length 6 0 R >>\nstream\nendstream\nendobj\n");
        pdf.extend_from_slice(b"5 0 obj\n<< /Length ");
        pdf.extend_from_slice(bomb.len().to_string().as_bytes());
        pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
        pdf.extend_from_slice(&bomb);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        // Real length object uses a tab between obj and generation numbers.
        pdf.extend_from_slice(b"6\t0 obj\n0\nendobj\n");
        let raw = Bytes::from(pdf);
        assert_eq!(pdf_streams(&raw).len(), 2);
        assert_eq!(
            pdf_too_large_reason(&raw),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A predictor on a stage that feeds another stage changes the bytes the
    /// next stage decodes. We do not reverse predictors, so such a stream is
    /// rejected rather than under-counted. A single `/DecodeParms` dictionary
    /// with a two-stage chain is that case.
    #[test]
    fn rejects_a_stream_with_decode_parms() {
        let data = deflate(&flate_bomb());
        let pdf = loadable_pdf_with_content_stream(
            b"[/FlateDecode /FlateDecode] /DecodeParms << /Predictor 12 /Columns 1 >>",
            &data,
        );
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// A predictor reached through an indirect `/DecodeParms` reference, alone
    /// or inside a parameter array, is not resolved, so the stream fails
    /// closed instead of feeding predictor-tagged bytes to the second Flate.
    #[test]
    fn rejects_a_predictor_bomb_behind_indirect_decode_parms() {
        // PNG predictor with `/Columns 1`: each byte gets a `0` (None) tag.
        let predicted: Vec<u8> = flate_bomb().into_iter().flat_map(|b| [0, b]).collect();
        let data = deflate(&predicted);
        for decode_parms in [b"5 0 R".as_slice(), b"[5 0 R null]".as_slice()] {
            let mut decl = b"[/FlateDecode /FlateDecode] /DecodeParms ".to_vec();
            decl.extend_from_slice(decode_parms);
            let pdf = loadable_pdf_with_content_stream(&decl, &data);
            assert_eq!(
                pdf_too_large_reason(&pdf),
                UNVERIFIABLE_REASON,
                "/DecodeParms {}",
                String::from_utf8_lossy(decode_parms)
            );
        }
    }

    /// `null` entries and direct predictor-free dictionaries, even ones with an
    /// indirect non-predictor value, still have their expansion budgeted.
    #[test]
    fn still_budgets_with_predictor_free_decode_parms() {
        let pdf = loadable_pdf_with_content_stream(
            b"/FlateDecode /DecodeParms [null << /Columns 5 0 R >>]",
            &flate_bomb(),
        );
        assert_eq!(
            pdf_too_large_reason(&pdf),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// PNG predictor rows with tag 0 (None): `columns` bytes per row, each row
    /// prefixed by its tag, as a PDF writer emits for `/Predictor 12`.
    fn png_predicted(data: &[u8], columns: usize) -> Vec<u8> {
        data.chunks(columns)
            .flat_map(|row| std::iter::once(0).chain(row.iter().copied()))
            .collect()
    }

    /// A predictor on a single Flate stage is how PDF 1.5 cross-reference
    /// streams and PNG-predicted images are written, so it is accepted, in
    /// either key order and with abbreviated keys.
    #[test]
    fn accepts_a_predictor_on_a_single_flate_stage() {
        let data = deflate(&png_predicted(b"hello world, predicted", 4));
        for decl in [
            b"/FlateDecode /DecodeParms << /Predictor 12 /Columns 4 >>".as_slice(),
            b"/FlateDecode /DecodeParms << /Predictor 15 /Colors 3 /BitsPerComponent 8 /Columns 4 >>"
                .as_slice(),
            b"/Fl /DP << /Predictor 12 /Columns 4 >>".as_slice(),
            b"[/FlateDecode] /DecodeParms [<< /Predictor 12 /Columns 4 >>]".as_slice(),
        ] {
            let pdf = loadable_pdf_with_content_stream(decl, &data);
            ensure_pdf_within_budget(&pdf).unwrap_or_else(|e| {
                panic!(
                    "/Filter {} should be accepted: {e}",
                    String::from_utf8_lossy(decl)
                )
            });
        }
        // `/DecodeParms` before `/Filter`.
        let pdf = pdf_with_dict(
            "/DecodeParms << /Predictor 12 /Columns 4 >> /Filter /FlateDecode",
            &data,
        );
        ensure_pdf_within_budget(&pdf).expect("key order does not matter");
    }

    /// A predictor on the final Flate stage of a longer chain is accepted when
    /// the earlier stages have no predictor.
    #[test]
    fn accepts_a_predictor_on_the_final_flate_stage_of_a_chain() {
        let data = ascii85_encode(&deflate(&png_predicted(b"hello world", 4)));
        let pdf = loadable_pdf_with_content_stream(
            b"[/ASCII85Decode /FlateDecode] /DecodeParms [null << /Predictor 12 /Columns 4 >>]",
            &data,
        );
        ensure_pdf_within_budget(&pdf).expect("a final-stage predictor is within the budget");
    }

    /// Accepting a final-stage predictor must not skip the budget: the Flate
    /// output in front of the predictor is still counted.
    #[test]
    fn still_budgets_a_flate_bomb_with_a_final_stage_predictor() {
        let bomb = flate_bomb();
        for (decl, data) in [
            (
                b"/FlateDecode /DecodeParms << /Predictor 15 /Columns 100 >>".as_slice(),
                bomb.clone(),
            ),
            (
                b"[/ASCII85Decode /FlateDecode] /DecodeParms [null << /Predictor 12 /Columns 1 >>]"
                    .as_slice(),
                ascii85_encode(&bomb),
            ),
        ] {
            let pdf = loadable_pdf_with_content_stream(decl, &data);
            assert_eq!(
                pdf_too_large_reason(&pdf),
                "its compressed streams decompress to more than 256 MiB, the per-document limit",
                "/Filter {}",
                String::from_utf8_lossy(decl)
            );
        }
    }

    /// Predictors that are not on the final Flate stage, or that cannot be
    /// placed, still fail closed.
    #[test]
    fn rejects_a_predictor_that_is_not_on_the_final_flate_stage() {
        let data = deflate(&deflate(&png_predicted(b"hello world", 1)));
        for decl in [
            // Predictor on the first of two Flate stages.
            b"[/FlateDecode /FlateDecode] /DecodeParms [<< /Predictor 12 /Columns 1 >> null]"
                .as_slice(),
            // Two predicting entries.
            b"[/FlateDecode /FlateDecode] /DecodeParms [<< /Predictor 12 >> << /Predictor 12 >>]"
                .as_slice(),
            // A predictor nested inside another value.
            b"/FlateDecode /DecodeParms << /X << /Predictor 12 >> >>".as_slice(),
            // An entry that is not a dictionary or `null`.
            b"[/FlateDecode /FlateDecode] /DecodeParms [/Predictor null]".as_slice(),
            // A predictor whose index is past the end of the chain.
            b"/FlateDecode /DecodeParms [null << /Predictor 12 >>]".as_slice(),
            // A predictor on a filter this scanner does not decode.
            b"/LZWDecode /DecodeParms << /Predictor 2 >>".as_slice(),
            // A predictor on an image codec.
            b"/DCTDecode /DecodeParms << /Predictor 12 >>".as_slice(),
            // A duplicate `/DecodeParms` key.
            b"/FlateDecode /DecodeParms << /Predictor 12 >> /DecodeParms null".as_slice(),
        ] {
            let pdf = loadable_pdf_with_content_stream(decl, &data);
            assert_eq!(
                pdf_too_large_reason(&pdf),
                UNVERIFIABLE_REASON,
                "/Filter {}",
                String::from_utf8_lossy(decl)
            );
        }
    }

    /// `PDFium` decodes a `#` escape whatever its two digits are, reading a
    /// digit that is not hex as 0, so `/Decode#5zarms` is `/DecodeParms` and
    /// `/#5zredictor` is `/Predictor` to it. A predictor on the first of two
    /// Flate stages, hidden behind either spelling, must still fail closed.
    #[test]
    fn rejects_a_predictor_behind_a_non_hex_name_escape() {
        let data = deflate(&deflate(&png_predicted(b"hello world", 1)));
        for decl in [
            b"[/FlateDecode /FlateDecode] /Decode#5zarms [<< /Predictor 12 /Columns 1 >> null]"
                .as_slice(),
            b"[/FlateDecode /FlateDecode] /DecodeParms [<< /#5zredictor 12 /Columns 1 >> null]"
                .as_slice(),
        ] {
            let pdf = loadable_pdf_with_content_stream(decl, &data);
            assert_eq!(
                pdf_too_large_reason(&pdf),
                UNVERIFIABLE_REASON,
                "/Filter {}",
                String::from_utf8_lossy(decl)
            );
        }
    }

    /// A predictor with no `/Filter` applies to nothing a reader decodes, but
    /// it is not a shape writers produce, so it fails closed.
    #[test]
    fn rejects_a_predictor_without_a_filter() {
        let pdf = pdf_with_dict("/DecodeParms << /Predictor 12 >>", b"hello");
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// A Catalog string that contains the bytes of a fake `N 0 obj` holding a
    /// huge `/Length` value must not hide a later Flate stream, as it would if
    /// the scan trusted the decoy and skipped to the end of the document. The
    /// empty stream's real length is 0.
    #[test]
    fn still_budgets_a_stream_after_an_indirect_length_decoy() {
        let bomb = flate_bomb();
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n");
        // Object 1: Catalog with a decoy string that looks like object 6.
        pdf.extend_from_slice(
            b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R /Note ( 6 0 obj\n99999999\nendobj) >>\nendobj\n",
        );
        pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
        pdf.extend_from_slice(
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents [4 0 R 5 0 R] /Resources << >> >>\nendobj\n",
        );
        // Object 4: empty stored stream whose /Length is the real object 6 (0).
        pdf.extend_from_slice(b"4 0 obj\n<< /Length 6 0 R >>\nstream\nendstream\nendobj\n");
        // Object 5: Flate bomb that must still be discovered and budgeted.
        pdf.extend_from_slice(b"5 0 obj\n<< /Length ");
        pdf.extend_from_slice(bomb.len().to_string().as_bytes());
        pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
        pdf.extend_from_slice(&bomb);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        // Object 6: the real /Length value is 0.
        pdf.extend_from_slice(b"6 0 obj\n0\nendobj\n");
        let raw = Bytes::from(pdf);
        let streams = pdf_streams(&raw);
        assert!(
            streams.len() >= 2,
            "the Flate stream after the empty one must still be discovered, got {} streams",
            streams.len()
        );
        assert_eq!(
            pdf_too_large_reason(&raw),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A `%` inside a literal string after whitespace, e.g. `( % literal)`, is
    /// not a comment. Treating it as one would lose the dictionary before
    /// `stream` and omit the Flate bomb.
    #[test]
    fn rejects_a_bomb_with_percent_after_space_inside_a_string() {
        assert_chain_budgeted(
            b"<< /Note ( % literal) /Filter /FlateDecode >>\n",
            &single_flate(),
        );
    }

    /// A comment may start immediately after a name (`/FlateDecode% …`) with no
    /// whitespace. The `<<` that follows on the comment must not become the
    /// dictionary opener.
    #[test]
    fn rejects_a_bomb_with_a_comment_glued_to_the_filter_name() {
        let data = flate_bomb();
        let mut dict = b"<< /Filter /FlateDecode% <<\n /Length ".to_vec();
        dict.extend_from_slice(data.len().to_string().as_bytes());
        dict.extend_from_slice(b" >>\n");
        assert_chain_budgeted(&dict, &data);
    }

    /// A `<<` that appears inside a `%` comment is not the dictionary opener.
    /// Taking it would parse a suffix with no `/Filter` and count the Flate
    /// stream as stored.
    #[test]
    fn rejects_a_bomb_when_a_comment_contains_a_dict_opener() {
        let data = flate_bomb();
        let mut dict = b"<< /Filter /FlateDecode % <<\n /Length ".to_vec();
        dict.extend_from_slice(data.len().to_string().as_bytes());
        dict.extend_from_slice(b" >>\n");
        assert_chain_budgeted(&dict, &data);
    }

    /// A payload containing the bytes `endstream` must not hide the following
    /// Flate bomb, as it would if the scan stopped at the embedded keyword and
    /// resumed inside the image. Covers both a direct and an indirect length.
    #[test]
    fn still_budgets_after_a_payload_with_embedded_endstream_bytes() {
        let bomb = flate_bomb();
        let image = b"aaa\nendstream\n(bbb";
        for length_decl in [
            image.len().to_string(),
            "6 0 R".to_owned(), // unique indirect → image.len()
        ] {
            let mut pdf = Vec::new();
            pdf.extend_from_slice(b"%PDF-1.7\n");
            pdf.extend_from_slice(b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
            pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
            pdf.extend_from_slice(
                b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents [4 0 R 5 0 R] /Resources << >> >>\nendobj\n",
            );
            pdf.extend_from_slice(b"4 0 obj\n<< /Length ");
            pdf.extend_from_slice(length_decl.as_bytes());
            pdf.extend_from_slice(b" >>\nstream\n");
            pdf.extend_from_slice(image);
            pdf.extend_from_slice(b"\nendstream\nendobj\n");
            pdf.extend_from_slice(b"5 0 obj\n<< /Length ");
            pdf.extend_from_slice(bomb.len().to_string().as_bytes());
            pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
            pdf.extend_from_slice(&bomb);
            pdf.extend_from_slice(b"\nendstream\nendobj\n");
            pdf.extend_from_slice(b"6 0 obj\n");
            pdf.extend_from_slice(image.len().to_string().as_bytes());
            pdf.extend_from_slice(b"\nendobj\n");
            let raw = Bytes::from(pdf);
            assert_eq!(
                pdf_streams(&raw).len(),
                2,
                "length decl {length_decl:?} must still discover both streams"
            );
            assert_eq!(
                pdf_too_large_reason(&raw),
                "its compressed streams decompress to more than 256 MiB, the per-document limit"
            );
        }
    }

    /// A legal `/Length +N` (optional leading plus) must still parse, so the
    /// stream is budgeted, not rejected as unboundable.
    #[test]
    fn budgets_a_stream_whose_length_has_a_leading_plus() {
        let data = single_flate();
        let mut dict = b"<< /Length +".to_vec();
        dict.extend_from_slice(data.len().to_string().as_bytes());
        dict.extend_from_slice(b" /Filter /FlateDecode >>\n");
        assert_chain_budgeted(&dict, &data);
    }

    /// An earlier unfiltered stream whose payload contains a `(` byte must not
    /// hide the following Flate stream.
    #[test]
    fn still_budgets_a_flate_stream_after_a_payload_with_a_paren_byte() {
        let bomb = flate_bomb();
        let image = b"\x28one pixel\x29"; // leading 0x28 == b'('
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n");
        pdf.extend_from_slice(b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
        pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
        pdf.extend_from_slice(
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents [4 0 R 5 0 R] /Resources << >> >>\nendobj\n",
        );
        pdf.extend_from_slice(b"4 0 obj\n<< /Length ");
        pdf.extend_from_slice(image.len().to_string().as_bytes());
        pdf.extend_from_slice(b" >>\nstream\n");
        pdf.extend_from_slice(image);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        pdf.extend_from_slice(b"5 0 obj\n<< /Length ");
        pdf.extend_from_slice(bomb.len().to_string().as_bytes());
        pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
        pdf.extend_from_slice(&bomb);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        let raw = Bytes::from(pdf);
        assert_eq!(pdf_streams(&raw).len(), 2);
        assert_eq!(
            pdf_too_large_reason(&raw),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A Catalog comment that ends with the word `stream` is not a stream
    /// object and must not consume the real Flate content stream.
    #[test]
    fn still_budgets_when_a_catalog_comment_mentions_stream() {
        let bomb = flate_bomb();
        let mut pdf = Vec::new();
        pdf.extend_from_slice(b"%PDF-1.7\n");
        pdf.extend_from_slice(b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >> % stream\nendobj\n");
        pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
        pdf.extend_from_slice(
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << >> >>\nendobj\n",
        );
        pdf.extend_from_slice(b"4 0 obj\n<< /Length ");
        pdf.extend_from_slice(bomb.len().to_string().as_bytes());
        pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
        pdf.extend_from_slice(&bomb);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        let raw = Bytes::from(pdf);
        assert_eq!(pdf_streams(&raw).len(), 1);
        assert_eq!(
            pdf_too_large_reason(&raw),
            "its compressed streams decompress to more than 256 MiB, the per-document limit"
        );
    }

    /// A literal string that contains dictionary-like text and the word
    /// `stream` must not hide the real Flate page stream behind it. Covers both
    /// a huge `/Length` decoy and a bare `<< >>stream` with no length.
    #[test]
    fn still_budgets_when_a_string_contains_a_fake_stream() {
        for note in [
            b" (<< /Length 99999999 >>stream\nplaceholder) ".as_slice(),
            b" (<< >>stream) ".as_slice(),
        ] {
            let bomb = flate_bomb();
            let mut pdf = Vec::new();
            pdf.extend_from_slice(b"%PDF-1.7\n1 0 obj\n<< /Type /Catalog /Pages 2 0 R /Note");
            pdf.extend_from_slice(note);
            pdf.extend_from_slice(b">>\nendobj\n");
            pdf.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n");
            pdf.extend_from_slice(
                b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << >> >>\nendobj\n",
            );
            pdf.extend_from_slice(b"4 0 obj\n<< /Length ");
            pdf.extend_from_slice(bomb.len().to_string().as_bytes());
            pdf.extend_from_slice(b" /Filter /FlateDecode >>\nstream\n");
            pdf.extend_from_slice(&bomb);
            pdf.extend_from_slice(b"\nendstream\nendobj\n");
            let raw = Bytes::from(pdf);
            assert_eq!(
                pdf_streams(&raw).len(),
                1,
                "the string must not invent a second stream"
            );
            assert_eq!(
                pdf_too_large_reason(&raw),
                "its compressed streams decompress to more than 256 MiB, the per-document limit"
            );
        }
    }

    /// Attacker-controlled nesting in a skipped value must fail closed without
    /// overflowing the stack. A nest past [`MAX_VALUE_DEPTH`] makes the
    /// dictionary unparsable, so the stream is unbounded and the document is
    /// rejected.
    #[test]
    fn rejects_a_dictionary_with_excessive_value_nesting() {
        let mut dict = b"<< /Filter /FlateDecode /Note ".to_vec();
        let depth = MAX_VALUE_DEPTH + 8;
        dict.extend(std::iter::repeat_n(b'[', depth));
        dict.extend(std::iter::repeat_n(b']', depth));
        dict.extend_from_slice(b" >>");
        let pdf = {
            let mut out = b"%PDF-1.7\n1 0 obj\n".to_vec();
            out.extend_from_slice(&dict);
            out.extend_from_slice(b"\nstream\nhello\nendstream\nendobj\n");
            Bytes::from(out)
        };
        assert_eq!(pdf_too_large_reason(&pdf), UNVERIFIABLE_REASON);
    }

    /// A loadable single-page PDF whose `/Contents` is object 5, with `decoy`
    /// written in front of it. The cross-reference table points at each
    /// object's header (its first `5 0`), so `PDFium` reads object 5 at its
    /// offset whatever the decoy bytes before it are. `contents` is object 5
    /// from its header on, or empty when `decoy` already holds it.
    fn pdf_with_decoy_before_contents(decoy: &[u8], contents: &[u8]) -> Bytes {
        let objs: [&[u8]; 3] = [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 5 0 R \
              /Resources << /Font << /F1 << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> >> >> >>",
        ];
        let mut out = b"%PDF-1.7\n".to_vec();
        let mut offsets = Vec::with_capacity(5);
        for (i, body) in objs.iter().enumerate() {
            offsets.push(out.len());
            out.extend_from_slice(format!("{} 0 obj\n", i + 1).as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        offsets.push(out.len());
        out.extend_from_slice(decoy);
        out.extend_from_slice(contents);
        let contents_at =
            offsets[3] + memmem::find(&out[offsets[3]..], b"5 0").expect("object 5 has a header");
        offsets.push(contents_at);
        let xref_pos = out.len();
        out.extend_from_slice(b"xref\n0 6\n0000000000 65535 f \n");
        for off in offsets {
            out.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
        }
        out.extend_from_slice(
            format!("trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF").as_bytes(),
        );
        Bytes::from(out)
    }

    /// Object 5, a Flate stream holding `data`, written as `prefix`, the header
    /// and dictionary, the `stream` keyword, `after_keyword`, then `data`.
    fn flate_contents_object(prefix: &[u8], after_keyword: &[u8], data: &[u8]) -> Vec<u8> {
        let mut obj = prefix.to_vec();
        obj.extend_from_slice(&contents_object_spelled(
            b"5 0 obj ",
            b" ",
            after_keyword,
            data,
        ));
        obj
    }

    /// Object 5, a Flate stream holding `data`, written as `header` (`5 0 obj`
    /// and what follows it), the dictionary, `before_keyword`, the `stream`
    /// keyword, `after_keyword`, then `data`.
    fn contents_object_spelled(
        header: &[u8],
        before_keyword: &[u8],
        after_keyword: &[u8],
        data: &[u8],
    ) -> Vec<u8> {
        let mut obj = header.to_vec();
        obj.extend_from_slice(b"<< /Length ");
        obj.extend_from_slice(data.len().to_string().as_bytes());
        obj.extend_from_slice(b" /Filter /FlateDecode >>");
        obj.extend_from_slice(before_keyword);
        obj.extend_from_slice(b"stream");
        obj.extend_from_slice(after_keyword);
        obj.extend_from_slice(data);
        obj.extend_from_slice(b"\nendstream\nendobj\n");
        obj
    }

    /// Each way of writing bytes in front of a page's Flate stream that made
    /// the scan skip it, as `(name, decoy, contents)` for
    /// [`pdf_with_decoy_before_contents`]. `PDFium` still reads the stream in
    /// every one, because it reads object 5 at the offset its cross-reference
    /// entry gives.
    fn decoys_before_contents(data: &[u8]) -> Vec<(&'static str, Vec<u8>, Vec<u8>)> {
        let plain = flate_contents_object(b"", b"\n", data);
        let mut spanning = b"4 0 obj\n<< /Length ".to_vec();
        spanning.extend_from_slice(plain.len().to_string().as_bytes());
        spanning.extend_from_slice(b" >>\nstream\n");
        spanning.extend_from_slice(&plain);
        spanning.extend_from_slice(b"endstream\nendobj\n");
        vec![
            (
                "a decoy `streamX` with /Length 0 (regression test for #15826)",
                b"4 0 obj\n<< /Length 0 >>streamX\nendobj\n".to_vec(),
                plain.clone(),
            ),
            (
                "a decoy stream whose /Length 0 has no endstream after it",
                b"4 0 obj\n<< /Length 0 >>\nstream\nendobj\n".to_vec(),
                plain.clone(),
            ),
            (
                "a decoy stream with no /Length and no endstream",
                b"4 0 obj\n<< >>\nstream\nendobj\n".to_vec(),
                plain.clone(),
            ),
            (
                "an unterminated literal string in an earlier object",
                b"4 0 obj\n(unterminated\nendobj\n".to_vec(),
                plain.clone(),
            ),
            (
                "a decoy stream whose verified /Length spans the object",
                spanning,
                Vec::new(),
            ),
            (
                "a comment that starts the object's header line",
                Vec::new(),
                flate_contents_object(b"%x ", b"\n", data),
            ),
            (
                "bytes between the stream keyword and its end-of-line",
                Vec::new(),
                flate_contents_object(b"", b"   \n", data),
            ),
            // `PDFium` reads bytes 0x80 and 0xFF as whitespace between tokens.
            (
                "byte 0x80 between the generation number and `obj`",
                Vec::new(),
                contents_object_spelled(b"5 0\x80obj ", b" ", b"\n", data),
            ),
            (
                "byte 0xFF between `obj` and the dictionary",
                Vec::new(),
                contents_object_spelled(b"5 0 obj\xff", b" ", b"\n", data),
            ),
            (
                "byte 0x80 between the dictionary and `stream`",
                Vec::new(),
                contents_object_spelled(b"5 0 obj ", b"\x80", b"\n", data),
            ),
            (
                "byte 0xFF between the dictionary and `stream`",
                Vec::new(),
                contents_object_spelled(b"5 0 obj ", b"\xff", b"\n", data),
            ),
            (
                "byte 0x80 between `stream` and its end-of-line",
                Vec::new(),
                contents_object_spelled(b"5 0 obj ", b" ", b"\x80\n", data),
            ),
            (
                "a comment between the generation number and `obj`",
                Vec::new(),
                contents_object_spelled(b"5 0 %c\nobj ", b" ", b"\n", data),
            ),
        ]
    }

    /// Page text that spells object syntax after a word that is not a number
    /// (`prefix obj << /Filter /LZWDecode >>stream`) is not an object header,
    /// so it neither adds a stream that cannot be budgeted nor hides one. The
    /// page stream is stored, so the text sits in the document as written, and
    /// `PDFium` must load it and read it back.
    #[tokio::test]
    async fn accepts_page_text_that_spells_object_syntax() {
        use crate::DocumentParser as _;
        for text in [
            b"(prefix obj << /Filter /LZWDecode >>stream) Tj".as_slice(),
            b"(see obj << /Unfinished) Tj".as_slice(),
        ] {
            let mut content = b"BT /F1 24 Tf 72 700 Td ".to_vec();
            content.extend_from_slice(text);
            content.extend_from_slice(b" ET");
            let mut object = b"5 0 obj << /Length ".to_vec();
            object.extend_from_slice(content.len().to_string().as_bytes());
            object.extend_from_slice(b" >> stream\n");
            object.extend_from_slice(&content);
            object.extend_from_slice(b"\nendstream\nendobj\n");
            let pdf = pdf_with_decoy_before_contents(b"", &object);
            let shown = String::from_utf8_lossy(text);
            ensure_pdf_within_budget(&pdf).unwrap_or_else(|e| {
                panic!("{shown}: page text must not be read as an object: {e}")
            });
            let read = crate::PdfParser::default()
                .parse(&pdf)
                .await
                .unwrap_or_else(|e| panic!("{shown}: PDFium should load the document: {e}"))
                .as_flat_utf8()
                .expect("flat utf8 text");
            assert!(
                read.contains("obj <<"),
                "{shown}: PDFium should read the page text, got {read:?}"
            );
        }
    }

    /// A single line holding a million `obj` words after other words is
    /// scanned in linear time, and the bomb after it is still budgeted. Looking
    /// back to the start of the line for every one of them would take minutes
    /// and trip the test timeout.
    #[test]
    fn budgets_a_bomb_after_a_line_of_obj_words() {
        let decoy = b"a obj ".repeat(1_000_000);
        let contents = flate_contents_object(b"\n", b"\n", &flate_bomb());
        let pdf = pdf_with_decoy_before_contents(&decoy, &contents);
        match ensure_pdf_within_budget(&pdf) {
            Err(Error::DocumentTooLarge { reason, .. }) => assert_eq!(
                reason,
                "its compressed streams decompress to more than 256 MiB, the per-document limit"
            ),
            other => panic!("expected the budget to reject the bomb, got {other:?}"),
        }
    }

    /// No bytes in front of an object can keep its stream out of the budget,
    /// because `PDFium` reads the object at its own offset. Every shape here
    /// was accepted with a Flate bomb behind it.
    #[test]
    fn budgets_a_bomb_whatever_precedes_its_object() {
        for (shape, decoy, contents) in decoys_before_contents(&flate_bomb()) {
            let pdf = pdf_with_decoy_before_contents(&decoy, &contents);
            match ensure_pdf_within_budget(&pdf) {
                Err(Error::DocumentTooLarge { reason, .. }) => assert_eq!(
                    reason,
                    "its compressed streams decompress to more than 256 MiB, the per-document limit",
                    "{shape}"
                ),
                other => panic!("{shape}: expected the budget to reject the bomb, got {other:?}"),
            }
        }
    }

    /// Differential check against `PDFium`: for each shape, `PDFium` extracts
    /// the text of the page's Flate stream, and the scan lists that same stream,
    /// with its filter and at the byte `PDFium` starts reading it from.
    #[tokio::test]
    async fn every_stream_pdfium_reads_is_scanned() {
        use crate::DocumentParser as _;
        let content = b"BT /F1 24 Tf 72 700 Td (PDFIUM READ THIS STREAM) Tj ET";
        let data = deflate(content);
        for (shape, decoy, contents) in decoys_before_contents(&data) {
            let pdf = pdf_with_decoy_before_contents(&decoy, &contents);
            let data_start = memmem::find(&pdf, &data).expect("the stream data is in the document");
            let scanned: Vec<(usize, Vec<PdfFilter>)> = pdf_streams(&pdf)
                .into_iter()
                .map(|stream| (stream.data_start, stream.filters))
                .collect();
            assert!(
                scanned.contains(&(data_start, vec![PdfFilter::Flate])),
                "{shape}: the scan must list the stream at {data_start}, got {scanned:?}"
            );
            let text = crate::PdfParser::default()
                .parse(&pdf)
                .await
                .unwrap_or_else(|e| panic!("{shape}: PDFium should load the document: {e}"))
                .as_flat_utf8()
                .expect("flat utf8 text");
            assert!(
                text.contains("PDFIUM READ THIS STREAM"),
                "{shape}: PDFium should read the page stream, got {text:?}"
            );
        }
    }

    /// A dictionary the scan cannot parse could end wherever `PDFium`'s more
    /// lenient parser ends it, so a `stream` keyword after it may begin a stream
    /// that cannot be budgeted: the document fails closed. With no `stream`
    /// keyword after it, no stream can start there, and the document is
    /// accepted.
    #[test]
    fn an_unparsable_dictionary_before_a_stream_fails_closed() {
        let unparsable = [
            b"4 0 obj\n<< /Note >>\nendobj\n".as_slice(),
            b"4 0 obj\n<< /Length 9 << /Filter /FlateDecode >> >>\nendobj\n",
        ];
        let contents = flate_contents_object(b"", b"\n", &deflate(b"BT ET"));
        for decoy in unparsable {
            let pdf = pdf_with_decoy_before_contents(decoy, &contents);
            assert_eq!(
                pdf_too_large_reason(&pdf),
                UNVERIFIABLE_REASON,
                "{}",
                String::from_utf8_lossy(decoy)
            );

            let mut after_every_stream = contents.clone();
            after_every_stream.extend_from_slice(decoy);
            let pdf = pdf_with_decoy_before_contents(b"", &after_every_stream);
            ensure_pdf_within_budget(&pdf)
                .expect("an unparsable dictionary after every stream cannot hide one");
        }
    }

    /// Objects nested inside each other's strings make a forward parse from
    /// every `obj` re-read the same bytes, quadratic in the nesting depth. The
    /// scan stops at its work limit and fails closed instead; reading every
    /// level would take minutes at this size and trip the test timeout.
    #[test]
    fn nested_objects_fail_closed_at_the_work_limit() {
        let depth = 100_000;
        let mut pdf = b"%PDF-1.7\n".to_vec();
        for level in 1..=depth {
            pdf.extend_from_slice(format!("{level} 0 obj << /Note (").as_bytes());
        }
        for _ in 0..depth {
            pdf.extend_from_slice(b") >>");
        }
        pdf.extend_from_slice(b"\nstream\n\nendstream\nendobj\n");
        let streams = pdf_streams(&pdf);
        assert_eq!(
            streams.last().map(|stream| stream.filters.clone()),
            Some(vec![PdfFilter::Unbounded])
        );
        assert_eq!(pdf_too_large_reason(&Bytes::from(pdf)), UNVERIFIABLE_REASON);
    }
}
