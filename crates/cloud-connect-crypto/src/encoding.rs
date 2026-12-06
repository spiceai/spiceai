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

//! DER and PEM encoding for X25519 and X-Wing keys.
//!
//! Emitting is written out here rather than delegated to the `pem` crate, which
//! takes ownership of a `Vec` — that would put a copy of a private key in a
//! buffer the caller cannot reach or zeroize. Reading is written out here too
//! ([`decode_pem`]): it reads exactly the documents `pem::parse` reads, but
//! stages the base64 in a zeroizing buffer and decodes it with `base64ct`, in
//! constant time, into another, where `pem::parse` collects the base64 into an
//! ordinary `String` and frees it unwiped.

use base64::Engine as _;
use base64ct::Encoding as _;
use zeroize::Zeroizing;

use crate::suite::Suite;

/// PEM tag of a PKCS#8 private key.
pub(crate) const PRIVATE_KEY_PEM_TAG: &str = "PRIVATE KEY";
/// PEM tag of a `SubjectPublicKeyInfo` public key.
pub(crate) const PUBLIC_KEY_PEM_TAG: &str = "PUBLIC KEY";

/// Fixed DER prefix of an RFC 8410 X25519 `SubjectPublicKeyInfo`, followed by
/// the raw 32-byte public key:
/// `SEQUENCE { SEQUENCE { OID 1.3.101.110 }, BIT STRING (33, 0 unused) }`.
pub(crate) const X25519_SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, 0x03, 0x21, 0x00,
];

/// Fixed DER prefix of an RFC 8410 X25519 PKCS#8 v1 `PrivateKeyInfo`, followed
/// by the raw 32-byte private key: `SEQUENCE { INTEGER 0,
/// SEQUENCE { OID 1.3.101.110 }, OCTET STRING { OCTET STRING (32) } }`.
pub(crate) const X25519_PKCS8_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, 0x04, 0x22, 0x04, 0x20,
];

/// Fixed DER prefix of an X-Wing `SubjectPublicKeyInfo`, followed by the raw
/// 1216-byte encapsulation key, as draft-connolly-cfrg-xwing-kem section 5.8.1
/// and the Appendix D example lay it out: `SEQUENCE { SEQUENCE {
/// OID 1.3.6.1.4.1.62253.25722 }, BIT STRING (1217, 0 unused) }`, with no
/// algorithm parameters and the key bytes directly in the BIT STRING.
pub(crate) const XWING_SPKI_PREFIX: [u8; 24] = [
    0x30, 0x82, 0x04, 0xd4, 0x30, 0x0d, 0x06, 0x0b, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x83, 0xe6, 0x2d,
    0x81, 0xc8, 0x7a, 0x03, 0x82, 0x04, 0xc1, 0x00,
];

/// Fixed DER prefix of an X-Wing PKCS#8 v1 `PrivateKeyInfo`, followed by the
/// raw 32-byte decapsulation key, as section 5.8.2 and the Appendix D example
/// lay it out: `SEQUENCE { INTEGER 0, SEQUENCE { OID 1.3.6.1.4.1.62253.25722 },
/// OCTET STRING (32) }`. Unlike RFC 8410, the key is not wrapped in a second
/// OCTET STRING.
pub(crate) const XWING_PKCS8_PREFIX: [u8; 22] = [
    0x30, 0x34, 0x02, 0x01, 0x00, 0x30, 0x0d, 0x06, 0x0b, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x83, 0xe6,
    0x2d, 0x81, 0xc8, 0x7a, 0x04, 0x20,
];

/// The fixed `SubjectPublicKeyInfo` DER prefix of `suite`'s public keys.
pub(crate) const fn spki_prefix(suite: Suite) -> &'static [u8] {
    match suite {
        Suite::X25519 => &X25519_SPKI_PREFIX,
        Suite::XWing => &XWING_SPKI_PREFIX,
    }
}

/// The fixed PKCS#8 DER prefix of `suite`'s private keys.
pub(crate) const fn pkcs8_prefix(suite: Suite) -> &'static [u8] {
    match suite {
        Suite::X25519 => &X25519_PKCS8_PREFIX,
        Suite::XWing => &XWING_PKCS8_PREFIX,
    }
}

/// The suite whose PKCS#8 encoding `der` is, and the raw private key inside
/// it, or `None` when `der` is neither suite's exact layout.
pub(crate) fn split_pkcs8(der: &[u8]) -> Option<(Suite, &[u8])> {
    Suite::ALL.into_iter().find_map(|suite| {
        let prefix = pkcs8_prefix(suite);
        (der.len() == prefix.len() + suite.private_key_len() && der.starts_with(prefix))
            .then(|| (suite, &der[prefix.len()..]))
    })
}

/// The suite whose `SubjectPublicKeyInfo` encoding `der` is, and the raw public
/// key inside it, or `None` when `der` is neither suite's exact layout.
pub(crate) fn split_spki(der: &[u8]) -> Option<(Suite, &[u8])> {
    Suite::ALL.into_iter().find_map(|suite| {
        let prefix = spki_prefix(suite);
        (der.len() == prefix.len() + suite.public_key_len() && der.starts_with(prefix))
            .then(|| (suite, &der[prefix.len()..]))
    })
}

/// `pem` 3.0.6's `read_until`, kept exactly, quirks included (after a partial
/// match it resumes at the next byte, so `------BEGIN ` holds no match): the
/// text after the first match of `marker`, and the text before it.
fn read_until<'a>(input: &'a str, marker: &str) -> Option<(&'a str, &'a str)> {
    let (bytes, wanted) = (input.as_bytes(), marker.as_bytes());
    let mut index = 0;
    let mut found = 0;
    while bytes.len() - index >= wanted.len() - found {
        if bytes[index] == wanted[found] {
            found += 1;
        } else {
            found = 0;
        }
        index += 1;
        if found == wanted.len() {
            // The marker is ASCII, so both of its ends are character boundaries.
            return Some((&input[index..], &input[..index - found]));
        }
    }
    None
}

/// The label and body of the first PEM document in `input`, found exactly as
/// `pem` 3.0.6 finds them: from the first `-----BEGIN `, a label up to the next
/// `-----`, any `[ \t\r\n]`, then everything up to `-----END `, in which the
/// text before the first blank line (`\n\n`, else `\r\n\r\n`) is a header
/// block; then the END label, up to the next `-----`. Anything around the
/// document is ignored. `None` for what `pem::parse` refused: incomplete
/// framing, an empty label, labels that differ, or a header line without `:`.
fn first_pem_document(input: &str) -> Option<(&str, &str)> {
    let (rest, _) = read_until(input, "-----BEGIN ")?;
    let (rest, label) = read_until(rest, "-----")?;
    let rest = rest.trim_start_matches([' ', '\t', '\r', '\n']);
    let (rest, payload) = read_until(rest, "-----END ")?;
    let (_, end_label) = read_until(rest, "-----")?;
    let (headers, body) = read_until(payload, "\n\n")
        .or_else(|| read_until(payload, "\r\n\r\n"))
        .map_or(("", payload), |(body, headers)| (headers, body));
    (!label.is_empty() && label == end_label && headers.lines().all(|line| line.contains(':')))
        .then_some((label, body))
}

/// Decode the first PEM document in `input`, if it is labelled `label` and its
/// body decodes to a length `accepts` allows, reading exactly the documents
/// `pem::parse` reads (see [`first_pem_document`]): each whitespace character
/// (`char::is_whitespace`) in the body is dropped, as `pem` drops it, and the
/// rest must be padded standard base64.
///
/// No heap buffer holding the body is freed without being wiped. The base64,
/// without its whitespace, is staged in a zeroizing buffer sized to the body,
/// so it never grows, and `base64ct` decodes it, in constant time, into a
/// zeroizing buffer of exactly the decoded length. The label and that length
/// are checked before anything is decoded. Only where whitespace and padding
/// fall affects the time taken.
pub(crate) fn decode_pem(
    input: &str,
    label: &str,
    accepts: impl Fn(usize) -> bool,
) -> Option<Zeroizing<Vec<u8>>> {
    let (found_label, body) = first_pem_document(input)?;
    if found_label != label {
        return None;
    }
    let mut base64 = Zeroizing::new(Vec::with_capacity(body.len()));
    for character in body.chars().filter(|character| !character.is_whitespace()) {
        // Nothing outside ASCII is base64; `pem` refused it too.
        base64.push(u8::try_from(character).ok().filter(u8::is_ascii)?);
    }
    let padding = base64
        .iter()
        .rev()
        .take_while(|&&byte| byte == b'=')
        .count();
    if base64.len() % 4 != 0 || padding > 2 {
        return None;
    }
    let der_len = base64.len() / 4 * 3 - padding;
    if !accepts(der_len) {
        return None;
    }
    let mut der = Zeroizing::new(vec![0u8; der_len]);
    let decoded = base64ct::Base64::decode(base64.as_slice(), der.as_mut_slice())
        .ok()?
        .len();
    (decoded == der_len).then_some(der)
}

/// DER bytes whose base64 encoding is exactly one full PEM line. RFC 7468 wraps
/// the body at 64 characters, and 48 is a multiple of 3, so each chunk encodes
/// without padding and the concatenation equals the encoding of the whole
/// input.
const PEM_DER_BYTES_PER_LINE: usize = 48;

/// Base64 characters in one full PEM line: [`PEM_DER_BYTES_PER_LINE`] encoded.
const PEM_LINE_CHARS: usize = PEM_DER_BYTES_PER_LINE / 3 * 4;

/// Append a PEM document for `der` to `out`, with LF line endings to match the
/// PEM the rest of an instance's key material is written with.
///
/// Each line is encoded into a zeroizing 64-byte buffer and copied into
/// `out`, so a caller encoding key material ends up with every copy of it
/// either wiped or inside the one buffer it chose — pass a zeroizing one.
/// (`Engine::encode_string` would stage the base64 in a 1 KiB stack buffer it
/// never wipes.) For the same reason `out` must already have [`pem_len`] spare
/// capacity: growing mid-write copies what has been encoded so far into a fresh
/// allocation and frees the old one untouched.
pub(crate) fn write_pem(out: &mut String, tag: &str, der: &[u8]) {
    out.push_str("-----BEGIN ");
    out.push_str(tag);
    out.push_str("-----\n");
    let mut line = Zeroizing::new([0u8; PEM_LINE_CHARS]);
    for chunk in der.chunks(PEM_DER_BYTES_PER_LINE) {
        let Ok(written) =
            base64::engine::general_purpose::STANDARD.encode_slice(chunk, line.as_mut_slice())
        else {
            // Only a too-small output slice fails, and a chunk of at most 48
            // bytes encodes to at most 64 characters.
            unreachable!("a {}-byte chunk overflowed a PEM line", chunk.len());
        };
        // Base64 is ASCII, so each byte is one `char`.
        out.extend(line[..written].iter().copied().map(char::from));
        out.push('\n');
    }
    out.push_str("-----END ");
    out.push_str(tag);
    out.push_str("-----\n");
}

/// The exact length of the document [`write_pem`] produces, so a buffer holding
/// key material can be sized once and never reallocated.
pub(crate) fn pem_len(tag: &str, der: &[u8]) -> usize {
    let full_lines = der.len() / PEM_DER_BYTES_PER_LINE;
    let remainder = der.len() % PEM_DER_BYTES_PER_LINE;
    // Base64 emits 4 characters per 3 input bytes, padded up.
    let body = full_lines * (PEM_DER_BYTES_PER_LINE / 3 * 4) + remainder.div_ceil(3) * 4;
    let newlines = full_lines + usize::from(remainder != 0);
    "-----BEGIN -----\n".len() + "-----END -----\n".len() + 2 * tag.len() + body + newlines
}

/// PEM-encode `der` into a fresh `String`. For public material only — key
/// material must go through [`write_pem`] into a buffer the caller protects.
pub(crate) fn encode_pem(tag: &str, der: &[u8]) -> String {
    let mut pem = String::with_capacity(pem_len(tag, der));
    write_pem(&mut pem, tag, der);
    pem
}

/// Wrap a raw public key in its suite's `SubjectPublicKeyInfo` DER: RFC 8410
/// for X25519, draft-connolly-cfrg-xwing-kem for X-Wing.
pub(crate) fn spki_der(suite: Suite, public_key: &[u8]) -> Vec<u8> {
    let prefix = spki_prefix(suite);
    let mut der = Vec::with_capacity(prefix.len() + public_key.len());
    der.extend_from_slice(prefix);
    der.extend_from_slice(public_key);
    der
}

/// Reformattings of the PEM document for `der` under `label`, each with a
/// description, for checking a reader against `pem::parse`: the body broken
/// into lines of many widths with each separator, inside text before and after
/// it, and special cases. `pem` read some of them and refused others; which is
/// for `pem` to say, not this list.
#[cfg(test)]
pub(crate) fn reformattings(label: &str, der: &[u8]) -> Vec<(String, Zeroizing<String>)> {
    let body = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(der));
    let lines = |width: usize, separator: &str| {
        Zeroizing::new(
            body.as_bytes()
                .chunks(width.min(body.len()))
                .map(|line| std::str::from_utf8(line).expect("base64 is ASCII"))
                .collect::<Vec<_>>()
                .join(separator),
        )
    };
    let document = |width: usize, separator: &str| {
        Zeroizing::new(format!(
            "-----BEGIN {label}-----{separator}{}{separator}-----END {label}-----{separator}",
            lines(width, separator).as_str()
        ))
    };
    let written = document(64, "\n");

    let separators = [
        ("LF", "\n"),
        ("CRLF", "\r\n"),
        ("CR", "\r"),
        ("a space", " "),
        ("a tab", "\t"),
        ("nothing", ""),
    ];
    let widths = [
        1,
        2,
        3,
        4,
        5,
        7,
        8,
        16,
        32,
        48,
        60,
        63,
        64,
        65,
        76,
        80,
        usize::MAX,
    ];
    let befores = [
        ("nothing before", ""),
        ("text and LF before", "Encryption key\n"),
        ("text and CRLF before", "Encryption key\r\n"),
        ("text and CR before", "Encryption key\r"),
        ("text before on its line", "Encryption key: "),
        ("whitespace before", " \t\r\n"),
    ];
    let afters = [
        ("nothing after", String::new()),
        ("text after", "\ntrailing text".to_string()),
        ("whitespace after", "\r\n \t".to_string()),
        ("a second document after", written.to_string()),
    ];
    let mut corpus = Vec::new();
    for (separator_name, separator) in separators {
        for width in widths {
            let document = document(width, separator);
            for (before_name, before) in befores {
                for (after_name, after) in &afters {
                    corpus.push((
                        format!("{separator_name} at width {width}, {before_name}, {after_name}"),
                        Zeroizing::new(format!("{before}{}{after}", document.as_str())),
                    ));
                }
            }
        }
    }

    let begin = format!("-----BEGIN {label}-----\n");
    let end = format!("-----END {label}-----\n");
    let at_16 = lines(16, "\n");
    let (first_16, rest) = at_16.split_at(16);
    let mut special = vec![
        (
            "a header block",
            format!(
                "{begin}Proc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,00\n\n{}\n{end}",
                lines(64, "\n").as_str()
            ),
        ),
        (
            "a header block with CRLF",
            written
                .replace('\n', "\r\n")
                .replacen("-----\r\n", "-----\r\nComment: key\r\n\r\n", 1),
        ),
        (
            "a header line without a colon",
            written.replacen("-----\n", "-----\nComment\n\n", 1),
        ),
        (
            "a blank line inside the body",
            format!("{begin}{first_16}\n{rest}\n{end}"),
        ),
        (
            "a lower-case label",
            written.replace(label, &label.to_lowercase()),
        ),
        (
            "an END label that differs",
            written.replacen(&format!("END {label}"), "END CERTIFICATE", 1),
        ),
        (
            "a doubled space in the label",
            written.replace(label, &label.replace(' ', "  ")),
        ),
        ("no END line", written.replacen(&end, "", 1)),
        ("no BEGIN line", written.replacen(&begin, "", 1)),
        ("six dashes before BEGIN", format!("-{}", written.as_str())),
        (
            "another kind of document first",
            format!(
                "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n{}",
                written.as_str()
            ),
        ),
        (
            "text after BEGIN on its line",
            written.replacen("-----\n", "----- trailing\n", 1),
        ),
        (
            "a no-break space inside the body",
            format!("{begin}{first_16}\u{a0}{rest}\n{end}"),
        ),
        (
            "a line separator between lines",
            format!("{begin}{first_16}\u{2028}{rest}\n{end}"),
        ),
        (
            "a zero-width space inside the body",
            format!("{begin}{first_16}\u{200b}{rest}\n{end}"),
        ),
        (
            "a character outside base64 inside the body",
            format!("{begin}{first_16}*{rest}\n{end}"),
        ),
        (
            "the body without its last character",
            format!("{begin}{}\n{end}", &body[..body.len() - 1]),
        ),
        (
            "an extra '=' after the body",
            format!("{begin}{}=\n{end}", body.as_str()),
        ),
        (
            "the body's padding removed",
            format!("{begin}{}\n{end}", body.trim_end_matches('=')),
        ),
        ("only the BEGIN line", begin.clone()),
        ("empty", String::new()),
    ];
    // Where the body is padded, its last character has bits that must be zero;
    // setting one decodes to the same bytes in a lenient decoder.
    if let Some(last) = body.trim_end_matches('=').len().checked_sub(1)
        && body.ends_with('=')
    {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let value = ALPHABET
            .iter()
            .position(|&c| c == body.as_bytes()[last])
            .expect("base64");
        let mut noncanonical = body.to_string();
        noncanonical.replace_range(last..=last, &char::from(ALPHABET[value | 1]).to_string());
        special.push((
            "a non-zero bit in the padding",
            format!("{begin}{noncanonical}\n{end}"),
        ));
    }
    corpus.extend(
        special
            .into_iter()
            .map(|(name, document)| (name.to_string(), Zeroizing::new(document))),
    );
    corpus
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `pem_len` must be exact: it is what sizes the zeroizing buffer a private
    /// key is encoded into, and a short estimate would reallocate mid-write and
    /// strand a copy of the key in the freed allocation.
    #[test]
    fn pem_len_is_exact_for_every_body_shape() {
        // 0, 44 and 48 are the real cases (empty, SPKI, PKCS#8); the rest cover
        // the line-wrap boundary and each base64 padding remainder.
        for len in [0, 1, 2, 3, 44, 47, 48, 49, 95, 96, 97, 200] {
            let der = vec![0xab; len];
            for tag in [PRIVATE_KEY_PEM_TAG, PUBLIC_KEY_PEM_TAG, "X"] {
                let mut out = String::new();
                write_pem(&mut out, tag, &der);
                assert_eq!(
                    out.len(),
                    pem_len(tag, &der),
                    "pem_len mismatch for {len}-byte DER, tag {tag}"
                );
            }
        }
    }

    /// Each prefix's DER lengths have to add up to the key that follows it, or
    /// a parser reads past the end or stops short. Checked from the bytes
    /// rather than trusted from the comments above.
    #[test]
    fn every_prefix_encodes_the_length_of_its_key() {
        for suite in Suite::ALL {
            let spki = spki_der(suite, &vec![0u8; suite.public_key_len()]);
            let pkcs8 = [pkcs8_prefix(suite), &vec![0u8; suite.private_key_len()]].concat();
            for der in [spki, pkcs8] {
                // The outer SEQUENCE's length covers the rest of the document.
                let (header, body_len) = match der[1] {
                    len @ 0..=0x7f => (2, usize::from(len)),
                    0x82 => (4, usize::from(der[2]) << 8 | usize::from(der[3])),
                    other => panic!("unexpected length byte {other:#04x}"),
                };
                assert_eq!(der[0], 0x30, "{suite:?} starts with a SEQUENCE");
                assert_eq!(header + body_len, der.len(), "{suite:?} outer length");
            }
        }
        // The X-Wing OID, 1.3.6.1.4.1.62253.25722, in base-128 DER.
        let oid = [
            0x2b, 0x06, 0x01, 0x04, 0x01, 0x83, 0xe6, 0x2d, 0x81, 0xc8, 0x7a,
        ];
        assert_eq!(&XWING_SPKI_PREFIX[8..19], &oid);
        assert_eq!(&XWING_PKCS8_PREFIX[9..20], &oid);
    }

    #[test]
    fn split_pkcs8_names_the_suite_and_refuses_other_layouts() {
        for suite in Suite::ALL {
            let key = vec![7u8; suite.private_key_len()];
            let der = [pkcs8_prefix(suite), &key].concat();
            assert_eq!(split_pkcs8(&der), Some((suite, key.as_slice())));
            assert_eq!(split_pkcs8(&der[..der.len() - 1]), None, "{suite:?} short");
            assert_eq!(
                split_pkcs8(&[der.as_slice(), &[0]].concat()),
                None,
                "{suite:?} long"
            );
        }
        assert_eq!(split_pkcs8(&[]), None);
    }

    #[test]
    fn split_spki_names_the_suite_and_refuses_other_layouts() {
        for suite in Suite::ALL {
            let key = vec![7u8; suite.public_key_len()];
            let der = spki_der(suite, &key);
            assert_eq!(split_spki(&der), Some((suite, key.as_slice())));
            assert_eq!(split_spki(&der[..der.len() - 1]), None, "{suite:?} short");
            assert_eq!(
                split_spki(&[der.as_slice(), &[0]].concat()),
                None,
                "{suite:?} long"
            );
        }
        // One suite's prefix in front of the other's key length.
        let crossed = [&X25519_SPKI_PREFIX[..], &[7u8; 1216][..]].concat();
        assert_eq!(split_spki(&crossed), None);
        assert_eq!(split_spki(&[]), None);
    }

    /// Chunking the DER (rather than the encoded body) must still produce a
    /// document any PEM parser reads back as the original bytes.
    #[test]
    fn write_pem_wraps_at_64_characters_and_round_trips() {
        let der: Vec<u8> = (0..=200u8).collect();
        let encoded = encode_pem(PUBLIC_KEY_PEM_TAG, &der);

        let body: Vec<&str> = encoded
            .lines()
            .filter(|l| !l.starts_with("-----"))
            .collect();
        assert!(body.len() > 1, "the fixture must exercise wrapping");
        for line in &body {
            assert!(line.len() <= 64, "line over 64 chars: {}", line.len());
        }
        // Only the last line may be short — the rest are full.
        for line in &body[..body.len() - 1] {
            assert_eq!(line.len(), 64);
        }
        assert_eq!(
            pem::parse(&encoded).expect("parses").contents(),
            der.as_slice(),
            "the wrapped document must decode to the original DER"
        );
    }
}
