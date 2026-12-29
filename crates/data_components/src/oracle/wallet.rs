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

//! Writes an Oracle auto-login wallet (`cwallet.sso`) from the base64
//! `wallet_sso_cert` parameter of an Oracle dataset or catalog.
//!
//! Every call decodes and writes its own certificate: no outcome is kept
//! between calls, so one component's invalid certificate never fails another
//! component, and a corrected certificate takes effect on the next load
//! without restarting the process.

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use snafu::{ResultExt, Snafu};
use std::fs;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

/// The file name the Oracle client reads an auto-login wallet from.
pub const WALLET_FILE_NAME: &str = "cwallet.sso";

/// Serializes wallet writes within this process, so two components loading at
/// once never interleave their writes to one wallet directory. It guards no
/// data, so a panic while it is held leaves nothing inconsistent and the lock
/// is taken over rather than reported as poisoned.
static WALLET_WRITE: Mutex<()> = Mutex::new(());

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to decode wallet certificate from base64. {source}"))]
    DecodeCertificate { source: base64::DecodeError },

    #[snafu(display("Failed to create wallet directory: {path}. {source}"))]
    CreateDirectory {
        path: String,
        source: std::io::Error,
    },

    #[snafu(display("Failed to write wallet certificate file: {path}. {source}"))]
    WriteFile {
        path: String,
        source: std::io::Error,
    },
}

/// Decodes `cert_base64` and writes it to `cwallet.sso` in `wallet_path`,
/// creating the directory when it is missing.
///
/// The certificate is decoded before anything is written, so an invalid one
/// leaves the wallet directory untouched. A file that already holds the same
/// certificate is left as it is; otherwise the certificate is written to a
/// temporary file in the same directory and renamed over `cwallet.sso`, so the
/// Oracle client never reads a partly written wallet.
///
/// # Errors
///
/// Returns an error when the certificate is not valid base64, or when the
/// directory or the file cannot be written.
pub fn write_wallet_certificate(cert_base64: &str, wallet_path: &str) -> Result<(), Error> {
    let certificate = BASE64_STANDARD
        .decode(cert_base64)
        .context(DecodeCertificateSnafu)?;

    let wallet_dir = Path::new(wallet_path);
    let wallet_file = wallet_dir.join(WALLET_FILE_NAME);

    let _guard = WALLET_WRITE.lock().unwrap_or_else(PoisonError::into_inner);

    fs::create_dir_all(wallet_dir).context(CreateDirectorySnafu {
        path: wallet_path.to_string(),
    })?;

    if fs::read(&wallet_file).is_ok_and(|existing| existing == certificate) {
        return Ok(());
    }

    let temporary_file = wallet_dir.join(format!(".{WALLET_FILE_NAME}.{}.tmp", std::process::id()));
    let written = fs::write(&temporary_file, &certificate)
        .and_then(|()| fs::rename(&temporary_file, &wallet_file));
    if let Err(source) = written {
        if let Err(cleanup) = fs::remove_file(&temporary_file)
            && cleanup.kind() != std::io::ErrorKind::NotFound
        {
            tracing::debug!(
                "Failed to remove the temporary Oracle wallet file {}: {cleanup}",
                temporary_file.display()
            );
        }
        return Err(source).context(WriteFileSnafu {
            path: wallet_file.display().to_string(),
        });
    }

    tracing::debug!("Wallet certificate saved at: {}", wallet_file.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temporary_directory(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "spice-oracle-wallet-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the clock is after the epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&dir).expect("the test directory is created");
        dir
    }

    /// An invalid certificate fails only its own call: the next call, for
    /// another directory or the same one, decodes and writes its own.
    #[test]
    fn an_invalid_certificate_does_not_fail_later_writes() {
        let root = temporary_directory("isolation");
        let first = root.join("first");
        let second = root.join("second");
        let first_path = first.to_str().expect("the path is UTF-8");
        let second_path = second.to_str().expect("the path is UTF-8");

        let error = write_wallet_certificate("not base64!", first_path)
            .expect_err("an invalid certificate is refused");
        assert!(
            matches!(error, Error::DecodeCertificate { .. }),
            "unexpected error: {error}"
        );
        assert!(
            !first.join(WALLET_FILE_NAME).exists(),
            "nothing is written for an invalid certificate"
        );

        // base64 of `wallet-two` and `wallet-one`
        write_wallet_certificate("d2FsbGV0LXR3bw==", second_path)
            .expect("a valid certificate is written after an invalid one");
        assert_eq!(
            fs::read(second.join(WALLET_FILE_NAME)).expect("the wallet is written"),
            b"wallet-two"
        );

        write_wallet_certificate("d2FsbGV0LW9uZQ==", first_path)
            .expect("a corrected certificate is written");
        assert_eq!(
            fs::read(first.join(WALLET_FILE_NAME)).expect("the wallet is written"),
            b"wallet-one"
        );

        // A new certificate for a directory replaces the old one, and leaves
        // no temporary file behind.
        write_wallet_certificate("d2FsbGV0LXR3bw==", first_path)
            .expect("a replacement certificate is written");
        assert_eq!(
            fs::read(first.join(WALLET_FILE_NAME)).expect("the wallet is written"),
            b"wallet-two"
        );
        let entries: Vec<_> = fs::read_dir(&first)
            .expect("the directory is listed")
            .map(|entry| entry.expect("the entry is read").file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from(WALLET_FILE_NAME)]);

        fs::remove_dir_all(&root).expect("the test directory is removed");
    }
}
