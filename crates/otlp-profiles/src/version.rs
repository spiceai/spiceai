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

//! The OTLP Profiles development version an export declares.
//!
//! OTLP marks the profiles signal *Development*: its schema can still change incompatibly,
//! and each such change raises the development version. An export declares the version of
//! its format in request metadata, so a receiver knows the format before it decodes a byte
//! (OTLP specification, *Profiles Development Version*):
//!
//! | Metadata | The receiver |
//! | --- | --- |
//! | Absent | Reads the export as version 1 |
//! | One well-formed value | Reads the export as that version |
//! | Malformed or repeated | Refuses the export before decoding it |
//!
//! A version the receiver does not read is refused before decoding too. This crate reads
//! [`SUPPORTED_VERSION`].

use snafu::prelude::*;

/// The development version this crate reads: the first one.
pub const SUPPORTED_VERSION: &str = "1";

/// The OTLP/HTTP request header that declares the version.
pub const HTTP_HEADER: &str = "OTLP-Profiles-Development-Version";

/// The OTLP/gRPC request metadata key that declares the version.
pub const GRPC_METADATA: &str = "otlp-profiles-development-version";

/// The most characters of a declared value an error keeps: a `u64`'s digits. The value comes
/// from the sender, so the error bounds what it repeats.
const MAX_REPORTED_CHARS: usize = 20;

/// Why an export's declared development version stops it from being read.
#[derive(Debug, Snafu, Clone, PartialEq, Eq)]
pub enum VersionError {
    /// The metadata has more than one value. OTLP requires exactly one, for the whole export.
    #[snafu(display("the development version is declared {count} times"))]
    Repeated { count: usize },
    /// The value is not a positive base-10 integer without leading zeros.
    #[snafu(display("'{value}' is not a development version"))]
    Malformed { value: String },
    /// The value is a version, and not one this crate reads.
    #[snafu(display("development version {version} is not supported"))]
    Unsupported { version: String },
}

/// `value` cut to [`MAX_REPORTED_CHARS`] characters, with an ellipsis when it was longer.
fn reported(value: &str) -> String {
    crate::shortened(value, MAX_REPORTED_CHARS)
}

/// Checks the development version an export declares. `values` is every value the request
/// carries for [`HTTP_HEADER`] or [`GRPC_METADATA`], one per header line or metadata entry;
/// none means the export is version 1.
///
/// # Errors
///
/// [`VersionError`] when the export must be refused before it is decoded: the metadata is
/// repeated or malformed, or names a version other than [`SUPPORTED_VERSION`].
pub fn check_development_version<'a>(
    values: impl IntoIterator<Item = &'a [u8]>,
) -> Result<(), VersionError> {
    let mut values = values.into_iter();
    let Some(value) = values.next() else {
        return Ok(());
    };
    let more = values.count();
    ensure!(more == 0, RepeatedSnafu { count: more + 1 });
    let well_formed =
        value.first().is_some_and(|first| *first != b'0') && value.iter().all(u8::is_ascii_digit);
    let text = String::from_utf8_lossy(value);
    ensure!(
        well_formed,
        MalformedSnafu {
            value: reported(&text)
        }
    );
    ensure!(
        text == SUPPORTED_VERSION,
        UnsupportedSnafu {
            version: reported(&text)
        }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(values: &[&str]) -> Result<(), VersionError> {
        check_development_version(values.iter().map(|value| value.as_bytes()))
    }

    /// The three rows of the specification's table, and its rule for a version the receiver
    /// does not read.
    #[test]
    fn an_export_is_read_only_as_version_one() {
        assert_eq!(check(&[]), Ok(()));
        assert_eq!(check(&["1"]), Ok(()));
        assert_eq!(
            check(&["2"]),
            Err(VersionError::Unsupported {
                version: "2".to_string()
            })
        );
        assert_eq!(
            check(&["10"]),
            Err(VersionError::Unsupported {
                version: "10".to_string()
            })
        );
        assert_eq!(check(&["1", "1"]), Err(VersionError::Repeated { count: 2 }));
        assert_eq!(
            check(&["1", "2", "3"]),
            Err(VersionError::Repeated { count: 3 })
        );
    }

    /// "The version value MUST be a positive base-10 integer without leading zeros."
    #[test]
    fn a_value_that_is_not_a_positive_integer_without_leading_zeros_is_malformed() {
        for value in [
            "", "0", "01", "001", "+1", "-1", "1.0", "1e0", " 1", "1 ", "1,1", "1, 2", "v1", "one",
            "١",
        ] {
            assert_eq!(
                check(&[value]),
                Err(VersionError::Malformed {
                    value: value.to_string()
                }),
                "value {value:?}"
            );
        }
        // Not UTF-8: reported with the replacement character.
        assert_eq!(
            check_development_version([&[0xff_u8, b'1'][..]]),
            Err(VersionError::Malformed {
                value: "\u{fffd}1".to_string()
            })
        );
    }

    /// A value of any length is a version when it is digits, and an error repeats at most
    /// 20 characters of it.
    #[test]
    fn a_long_value_is_cut_in_the_error() {
        let digits = "9".repeat(4096);
        assert_eq!(
            check(&[&digits]),
            Err(VersionError::Unsupported {
                version: format!("{}…", "9".repeat(20))
            })
        );
        let twenty = "1".repeat(20);
        assert_eq!(
            check(&[&twenty]),
            Err(VersionError::Unsupported {
                version: twenty.clone()
            })
        );
        let letters = "é".repeat(4096);
        assert_eq!(
            check(&[&letters]),
            Err(VersionError::Malformed {
                value: format!("{}…", "é".repeat(20))
            })
        );
    }
}
