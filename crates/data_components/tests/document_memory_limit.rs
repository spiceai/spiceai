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

//! A document scan holds what parsing a document allocates to the query memory pool,
//! not only the text it returns.
//!
//! The `.docx` files here are built in memory with a plain zip writer. One holds a
//! small body beside a large part that compresses to a few kilobytes: its text fits
//! any pool, but reading it means decompressing the large part, so a pool smaller
//! than that part must refuse it before the part is decompressed.

#![allow(clippy::expect_used)]

use std::io::Write;
use std::sync::Arc;

use arrow::array::{Array, Int32Array};
use arrow::record_batch::RecordBatch;
use data_components::object::text::ObjectStoreTextTable;
use datafusion::catalog::TableProvider;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use document_parse::{DocumentParser, DocxParser};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use url::Url;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

const MIB: usize = 1024 * 1024;

/// The query memory pool every scan here runs under.
const POOL_BYTES: usize = 32 * MIB;

const CONTENT_TYPES: &[u8] = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/></Types>"#;
const PACKAGE_RELS: &[u8] = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>"#;
const DOCUMENT_RELS: &[u8] = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"></Relationships>"#;
const DOCUMENT: &[u8] = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>hello document</w:t></w:r></w:p></w:body></w:document>"#;

/// A `.docx` whose body is "hello document", with a part of `padding` zero bytes beside
/// it when `padding` is not zero.
fn docx(padding: usize) -> Vec<u8> {
    let mut zip = ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .compression_level(Some(9));
    for (name, bytes) in [
        ("[Content_Types].xml", CONTENT_TYPES),
        ("_rels/.rels", PACKAGE_RELS),
        ("word/_rels/document.xml.rels", DOCUMENT_RELS),
        ("word/document.xml", DOCUMENT),
    ] {
        zip.start_file(name, options).expect("start zip entry");
        zip.write_all(bytes).expect("write zip entry");
    }
    if padding > 0 {
        zip.start_file("word/media/padding.bin", options)
            .expect("start padding entry");
        let chunk = vec![0_u8; MIB];
        let mut left = padding;
        while left > 0 {
            let n = left.min(chunk.len());
            zip.write_all(&chunk[..n]).expect("write padding chunk");
            left -= n;
        }
    }
    zip.finish().expect("finish zip").into_inner()
}

/// `SELECT length(content) FROM docs` over the one file `docs/<name>` holding `body`,
/// under a pool of [`POOL_BYTES`]. Returns the rows, or the error's text.
async fn content_length(name: &str, body: Vec<u8>) -> Result<Vec<i32>, String> {
    let store = Arc::new(InMemory::new());
    store
        .put(&Path::from(format!("docs/{name}")), PutPayload::from(body))
        .await
        .expect("seed document");
    let store: Arc<dyn ObjectStore> = store;
    let parser: Arc<dyn DocumentParser> = Arc::new(DocxParser::default());
    let table = ObjectStoreTextTable::try_new(
        store,
        &Url::parse("memory:///docs/").expect("dataset url"),
        Some(".docx".to_string()),
        Some(parser),
        None,
    )
    .expect("document table")
    .with_source("docs", "memory");

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL_BYTES));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()
        .expect("runtime with a bounded pool");
    let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
    ctx.register_table("docs", Arc::new(table) as Arc<dyn TableProvider>)
        .expect("register document table");
    let batches: Vec<RecordBatch> = ctx
        .sql("SELECT length(content) AS len FROM docs")
        .await
        .expect("plan document scan")
        .collect()
        .await
        .map_err(|error| error.to_string())?;
    let mut lengths = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("length(content) is Int32");
        lengths.extend((0..column.len()).map(|row| column.value(row)));
    }
    Ok(lengths)
}

/// The control: the same document without the large part is read under the same pool,
/// so the refusal below is the large part's memory, not the document or the pool.
#[tokio::test]
async fn a_small_docx_is_read_under_a_small_pool() {
    let lengths = content_length("small.docx", docx(0))
        .await
        .expect("a small document fits the pool");
    assert_eq!(
        lengths,
        vec![i32::try_from("hello document".len()).expect("fits")]
    );
}

/// A `.docx` of a few kilobytes whose text is 14 bytes, but which decompresses to
/// 48 MiB. Reading it needs more memory than the 32 MiB pool holds, so the query is
/// refused, naming the file and the dataset, instead of decompressing it outside the
/// pool and returning the short text.
#[tokio::test]
async fn a_docx_that_decompresses_past_the_pool_is_refused() {
    let body = docx(48 * MIB);
    assert!(
        body.len() < MIB,
        "the document should be small on the wire, was {} bytes",
        body.len()
    );

    let error = content_length("padded.docx", body)
        .await
        .expect_err("a document whose parse passes the pool is refused");
    assert!(
        error.contains(
            "Failed to read document file 'docs/padded.docx' for dataset 'docs': holding the decoded data would pass the query memory limit"
        ),
        "unexpected error: {error}"
    );
    assert!(
        error.contains("Raise `runtime.query.memory_limit`"),
        "the error names the setting to raise: {error}"
    );
}
