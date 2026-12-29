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

//! Asks `PDFium` whether a document is encrypted by opening it once with a
//! password that cannot be the document's.
//!
//! The trailer scan in `archive` is a cheap first check, but a trailer can be
//! laid out so that the scan does not see its `/Encrypt` entry. `PDFium`
//! checks the password of an encrypted document before it reads the catalog,
//! so opening the document with a random password refuses an encrypted
//! document before its contents are expanded. A document that is not
//! encrypted ignores the password and opens.

use crate::{Error, Result};

/// Number of random bytes in the password; hex encoding doubles its length.
const PASSWORD_BYTES: usize = 16;

/// Refuses `raw` with [`Error::PdfEncrypted`] when `PDFium` reports that it is
/// encrypted, including when it needs a password to open and when it uses a
/// security handler `PDFium` does not support.
///
/// A document that `PDFium` fails to load for any other reason is left to the
/// extraction step, which reports that failure as it does today.
///
/// `PDFium` must already be loaded (`pdfium::ensure_loaded`).
pub(crate) fn refuse_if_encrypted(raw: &[u8]) -> Result<()> {
    let password = random_password()?;

    // `PDFium` is not thread-safe. `Library::init` takes the same process-wide
    // lock that liteparse holds while it extracts text. The document and the
    // lock are dropped at the end of this block, before extraction starts, so
    // extraction can take the lock.
    let encrypted = {
        let pdfium = liteparse_pdfium::Library::init();
        match pdfium.load_document_from_bytes(raw, Some(&password)) {
            Ok(document) => {
                drop(document);
                false
            }
            Err(
                liteparse_pdfium::PdfiumError::PasswordRequired
                | liteparse_pdfium::PdfiumError::UnsupportedSecurity,
            ) => true,
            Err(_) => false,
        }
    };

    if encrypted {
        Err(Error::PdfEncrypted)
    } else {
        Ok(())
    }
}

/// A new password from the operating system's random generator, hex encoded so
/// that it contains no NUL byte. It is never logged or put in an error.
fn random_password() -> Result<String> {
    let mut bytes = [0u8; PASSWORD_BYTES];
    getrandom::fill(&mut bytes).map_err(|e| Error::InternalParsingError {
        format: crate::DocumentType::Pdf,
        source: format!("could not generate a random value for the PDF encryption check: {e}")
            .into(),
    })?;
    Ok(hex::encode(bytes))
}
