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

#![allow(clippy::missing_errors_doc)]

use async_trait::async_trait;
use bytes::Bytes;
use snafu::prelude::*;
use std::{
    any::Any,
    collections::HashMap,
    fmt::Display,
    sync::{Arc, LazyLock},
};
use tokio::sync::Mutex;

#[cfg(test)]
mod allocation;
mod archive;
mod docx;
mod pdf;
mod pdfium;
mod pdfium_encryption;
mod pptx;
mod xlsx;
pub use docx::DocxParser;
pub use pdf::PdfParser;
pub use pptx::PptxParser;
pub use xlsx::XlsxParser;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Internal parsing {format} document. Error: {source:?}"))]
    InternalParsingError {
        format: DocumentType,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to parse PDF document: the PDFium library could not be loaded ({reason}). \
        Docker images ship PDFium next to the runtime; for a standalone install, ensure the \
        host can reach GitHub so it can be downloaded automatically, or set the PDFIUM_LIB_PATH \
        environment variable to a directory containing the PDFium shared library. \
        See: https://spiceai.org/docs/features/document-processing"
    ))]
    PdfiumUnavailable { reason: String },

    #[snafu(display(
        "Failed to parse {format} document: {reason}. \
        Documents this large are not supported, and the file may be maliciously crafted (for example, a decompression bomb). \
        See: https://spiceai.org/docs/features/document-processing"
    ))]
    DocumentTooLarge {
        format: DocumentType,
        reason: String,
    },

    #[snafu(display(
        "Failed to parse {format} document: the memory it needs while it is parsed is more than the memory limit allows. Cause: {source}"
    ))]
    MemoryLimit {
        format: DocumentType,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to parse PDF document: the PDF is encrypted. This includes encrypted PDFs that open without a password. Save an unencrypted copy of the PDF and try again."
    ))]
    PdfEncrypted,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Runs CPU-bound document parsing on the blocking thread pool so it cannot
/// stall the async runtime (decompressing and parsing a large document can take
/// well over the ~100µs budget a runtime thread may hold). A panic inside the
/// closure, or runtime shutdown, surfaces as a structured parsing error for the
/// given `format` rather than propagating the panic.
pub(crate) async fn parse_blocking<T: Send + 'static>(
    format: DocumentType,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|source| Error::InternalParsingError {
            format,
            source: Box::new(source),
        })?
}

static DOCUMENT_PARSER_FACTORY_REGISTRY: LazyLock<
    Mutex<HashMap<String, Arc<dyn DocumentParserFactory>>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

// [`DocumentParserFactory`] added here should not hold live resources (e.g. cached connection pools).
// If a factory is ever added that owns a live resource, must reimplement an `unregister_all`.
pub async fn register_all() {
    register_parser_factory("docx", Arc::new(docx::DocxParserFactory {})).await;
    register_parser_factory("pdf", Arc::new(pdf::PdfParserFactory {})).await;
    register_parser_factory("pptx", Arc::new(pptx::PptxParserFactory {})).await;
    register_parser_factory("xlsx", Arc::new(xlsx::XlsxParserFactory {})).await;
}

/// Registry key for a format name or path suffix. A leading `.` is ignored and
/// the lookup is case-insensitive, so `pdf`, `PDF`, and `.PDF` all match.
fn parser_registry_key(name: &str) -> String {
    name.strip_prefix('.').unwrap_or(name).to_ascii_lowercase()
}

/// Look up a document parser by format name or file extension. The lookup is
/// case-insensitive and a leading `.` is ignored, so `pdf`, `PDF`, and `.PDF`
/// all resolve to the PDF parser.
pub async fn get_parser_factory(ext: &str) -> Option<Arc<dyn DocumentParserFactory>> {
    let key = parser_registry_key(ext);
    let registry = DOCUMENT_PARSER_FACTORY_REGISTRY.lock().await;
    registry.get(&key).cloned()
}

pub async fn register_parser_factory(
    name: &str,
    connector_factory: Arc<dyn DocumentParserFactory>,
) {
    let key = parser_registry_key(name);
    let mut registry = DOCUMENT_PARSER_FACTORY_REGISTRY.lock().await;
    registry.insert(key, connector_factory);
}

pub trait DocumentParserFactory: Send + Sync {
    fn create(&self, parser_options: &HashMap<String, String>) -> Result<Arc<dyn DocumentParser>>;

    /// Initialize a [`DocumentParser`] with all options set to default values
    fn default(&self) -> Arc<dyn DocumentParser>;

    /// Returns the table source as [`Any`] so that it can be
    /// downcast to a specific implementation.
    fn as_any(&self) -> &dyn Any;
}

/// Where a parse charges memory before it allocates it, so a caller can hold parsing to a
/// budget, such as a query's memory pool, and refuse a document before the memory is
/// allocated rather than after.
///
/// A parse releases what it charged for memory it frees before it returns. The caller
/// releases the rest once it no longer holds the parsed document; that charge covers the
/// document and the text taken from it.
pub trait ParseMemory: Send + Sync {
    /// Charge `bytes` more, or fail without charging them when the budget cannot hold them.
    fn try_grow(
        &self,
        bytes: usize,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Release `bytes` this parse charged and has freed.
    fn shrink(&self, bytes: usize);
}

/// No budget beyond the per-document limits: every charge is accepted.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnboundedParseMemory;

impl ParseMemory for UnboundedParseMemory {
    fn try_grow(
        &self,
        _bytes: usize,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    fn shrink(&self, _bytes: usize) {}
}

/// Charges the memory a parse is about to allocate to its [`ParseMemory`].
#[derive(Clone)]
pub(crate) struct Charge {
    memory: Arc<dyn ParseMemory>,
    format: DocumentType,
}

impl Charge {
    pub(crate) fn new(memory: Arc<dyn ParseMemory>, format: DocumentType) -> Self {
        Self { memory, format }
    }

    /// A charge with no budget beyond the per-document limits.
    #[cfg(test)]
    pub(crate) fn unbounded(format: DocumentType) -> Self {
        Self::new(Arc::new(UnboundedParseMemory), format)
    }

    /// Charge `bytes` before they are allocated, failing with [`Error::MemoryLimit`] when
    /// the budget cannot hold them.
    pub(crate) fn grow(&self, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
        self.memory
            .try_grow(bytes)
            .map_err(|source| Error::MemoryLimit {
                format: self.format,
                source,
            })
    }

    /// Release `bytes` charged with [`Charge::grow`] once their memory is freed.
    pub(crate) fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.memory
            .shrink(usize::try_from(bytes).unwrap_or(usize::MAX));
    }

    /// Charge `bytes` for memory held only while the returned guard lives.
    pub(crate) fn hold(&self, bytes: u64) -> Result<Held<'_>> {
        self.grow(bytes)?;
        Ok(Held {
            charge: self,
            bytes,
        })
    }
}

/// A charge released when it is dropped, for memory freed by then.
pub(crate) struct Held<'a> {
    charge: &'a Charge,
    bytes: u64,
}

impl Held<'_> {
    /// Charge `bytes` more before they are allocated, released with the rest.
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<()> {
        self.charge.grow(bytes)?;
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.charge.release(self.bytes);
    }
}

/// The memory a third-party reader (`docx-rs`, `calamine`, `PDFium`) may hold for each
/// byte of the decompressed input it is handed: its own copies of the input, the
/// document tree it builds, and the text rendered from it. These readers allocate
/// outside this crate's control, so their memory is charged from the size of their
/// input before they run.
pub(crate) const READER_BYTES_PER_INPUT_BYTE: u64 = 8;

#[async_trait]
pub trait DocumentParser: Send + Sync {
    /// Parse `raw` with no memory budget beyond the per-document limits.
    async fn parse(&self, raw: &Bytes) -> Result<Arc<dyn Document>> {
        self.parse_within(raw, Arc::new(UnboundedParseMemory)).await
    }

    /// Parse `raw`, charging `memory` before each large allocation the parse makes,
    /// including those of the third-party reader it uses. A document whose parse
    /// `memory` cannot hold fails with [`Error::MemoryLimit`] before that memory is
    /// allocated. The charge covers the returned document and the text taken from it,
    /// so the caller keeps it until it no longer holds either.
    async fn parse_within(
        &self,
        raw: &Bytes,
        memory: Arc<dyn ParseMemory>,
    ) -> Result<Arc<dyn Document>>;
}

pub trait Document {
    fn as_flat_utf8(&self) -> Result<String>;

    /// The document's text, consuming the document. A document that already
    /// holds its text as one `String` returns it without copying when this is
    /// the last reference, so a large text is never held twice at once.
    fn into_flat_utf8(self: Arc<Self>) -> Result<String> {
        self.as_flat_utf8()
    }

    fn type_(&self) -> DocumentType;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentType {
    Pdf,
    Docx,
    Pptx,
    Xlsx,
}

impl Display for DocumentType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DocumentType::Pdf => write!(f, "PDF"),
            DocumentType::Docx => write!(f, "DOCX"),
            DocumentType::Pptx => write!(f, "PPTX"),
            DocumentType::Xlsx => write!(f, "XLSX"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_parser_factory_is_case_insensitive() {
        register_all().await;
        for key in ["pdf", "PDF", "Pdf", ".pdf", ".PDF"] {
            assert!(
                get_parser_factory(key).await.is_some(),
                "parser lookup must find pdf for {key}"
            );
        }
        assert!(
            get_parser_factory("bin").await.is_none(),
            "unknown extensions still have no parser"
        );
    }

    #[tokio::test]
    async fn uppercase_pdf_extension_parses_sample() {
        register_all().await;
        let factory = get_parser_factory(".PDF")
            .await
            .expect("uppercase .PDF must resolve to the pdf parser");
        let doc = factory
            .default()
            .parse(&Bytes::from_static(include_bytes!(
                "../tests/fixtures/hello.pdf"
            )))
            .await
            .expect("sample PDF should parse");
        let text = doc.as_flat_utf8().expect("flat utf8 text");
        assert!(
            text.contains("Spice"),
            "expected extracted text to contain 'Spice', got: {text:?}"
        );
    }
}
