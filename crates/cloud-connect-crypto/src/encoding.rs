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
//! buffer the caller cannot reach or zeroize. Parsing still uses the crate:
//! tolerating whatever a peer wrote is the hard part, and the input is
//! already in the caller's hands.

use base64::Engine as _;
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
