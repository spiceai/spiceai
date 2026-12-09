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

//! The HPKE (RFC 9180) suites.
//!
//! There are two, and a recipient key belongs to exactly one of them:
//!
//! - [`Suite::X25519`]: `DHKEM(X25519, HKDF-SHA256)`, `info`
//!   `spice-cloud-connect/secrets/v1`. The original suite.
//! - [`Suite::XWing`]: the X-Wing hybrid KEM (ML-KEM-768 combined with
//!   X25519, draft-connolly-cfrg-xwing-kem), `info`
//!   `spice-cloud-connect/secrets/v2`. Its shared secret stays safe as long as
//!   either ML-KEM-768 or X25519 holds, so a payload recorded today cannot be
//!   opened later by breaking X25519 alone.
//!
//! Both use HKDF-SHA256 and ChaCha20-Poly1305. A recipient announces which
//! suite its key is for, and a sealer seals with that suite.
//!
//! Both seal layers use their recipient's suite and its `info` label; they are
//! domain-separated by their recipient keys and by the arity of their AAD (see
//! [`crate::SecretAddress`]). Every value here is part of the wire contract:
//! changing one makes previously sealed ciphertext un-openable, so a change
//! belongs in a new `info` label, not in an edit to an existing one.

/// HPKE `info` domain-separation label, as text. The version suffix is what a
/// future change to any of these parameters moves; the label is never edited in
/// place, because ciphertext already in flight is bound to it.
pub const HPKE_INFO_LABEL: &str = "spice-cloud-connect/secrets/v1";

/// [`HPKE_INFO_LABEL`] as the bytes HPKE takes. Every implementation must use
/// these bytes exactly.
pub const HPKE_INFO: &[u8] = HPKE_INFO_LABEL.as_bytes();

/// RFC 9180 registry id for the KEM of the X25519 suite:
/// `DHKEM(X25519, HKDF-SHA256)`.
pub const KEM_ID: u32 = 0x0020;

/// HPKE `info` label of the X-Wing suite, as text. A new label rather than a
/// reuse of [`HPKE_INFO_LABEL`], following the rule above: the KEM is one of
/// the parameters the label versions.
pub const XWING_HPKE_INFO_LABEL: &str = "spice-cloud-connect/secrets/v2";

/// [`XWING_HPKE_INFO_LABEL`] as the bytes HPKE takes.
pub const XWING_HPKE_INFO: &[u8] = XWING_HPKE_INFO_LABEL.as_bytes();

/// HPKE KEM id of X-Wing, `0x647a`, as draft-connolly-cfrg-xwing-kem
/// (section 7) requests it of IANA.
pub const XWING_KEM_ID: u32 = 0x647a;

/// Length of a raw X-Wing encapsulation (public) key.
pub const XWING_PUBLIC_KEY_LEN: usize = 1216;

/// Length of a raw X-Wing decapsulation (private) key: the 32-byte seed the
/// rest of the key is expanded from.
pub const XWING_PRIVATE_KEY_LEN: usize = 32;

/// Length of an X-Wing encapsulated key (`enc`): the ML-KEM-768 ciphertext
/// and the X25519 ephemeral public key.
pub const XWING_ENC_LEN: usize = 1120;

/// RFC 9180 registry id for the KDF of both suites: `HKDF-SHA256`.
pub const KDF_ID: u32 = 0x0001;
/// RFC 9180 registry id for the AEAD of both suites: `ChaCha20-Poly1305`.
pub const AEAD_ID: u32 = 0x0003;

/// Bytes the AEAD appends to a ciphertext: the Poly1305 authentication tag.
pub const AEAD_TAG_LEN: usize = 16;

/// Cap on the **secret payload** — the inner seal's plaintext, the serialized
/// `SecretPayload`. 1 MiB, the size of the Kubernetes `Secret` limit, but not
/// the same measure: Kubernetes counts value bytes only, and this counts the
/// serialized message, names and framing included. So a payload's values must
/// total a little less than 1 MiB to fit; one value of exactly 1 MiB, under one
/// name, serializes to 15 bytes over.
pub const MAX_SECRET_PLAINTEXT_SIZE: usize = 1 << 20;

/// Headroom over [`MAX_SECRET_PLAINTEXT_SIZE`] for what the two seal layers add
/// on top of the secret itself — the inner layer's encapsulated key, an AEAD
/// tag per layer, and the inner envelope's own framing.
///
/// The inner encapsulated key is the large part under X-Wing, so the headroom
/// is the largest one either suite produces ([`XWING_ENC_LEN`]) plus the
/// 1 KiB that covered everything when X25519, with its 32-byte key, was the
/// only suite. A smaller headroom would make a payload at exactly the inner cap
/// undeliverable to a recipient with an X-Wing enrolled key.
pub const SEALED_OVERHEAD_HEADROOM: usize = XWING_ENC_LEN + 1024;

/// Cap a recipient applies to a sealed blob **as it arrives**, before spending
/// anything on it. Applied to the outer blob, which bounds the inner envelope
/// nested inside it.
///
/// The caps form a chain that has to close, or a payload at exactly the inner
/// cap becomes undeliverable: the outer seal's plaintext is the
/// serialized inner envelope, which is *necessarily larger* than the secret it
/// wraps, so it cannot be held to [`MAX_SECRET_PLAINTEXT_SIZE`]. See
/// [`crate::SealLayer`], which is what keeps each layer to the right cap, and
/// `the_size_caps_let_a_maximum_sized_secret_through_both_layers` for the
/// arithmetic.
pub const MAX_SEALED_SECRETS_SIZE: usize = MAX_SECRET_PLAINTEXT_SIZE + SEALED_OVERHEAD_HEADROOM;

/// Length of a raw X25519 key, public or private (RFC 7748).
pub const X25519_KEY_LEN: usize = 32;

/// A sealed-secret HPKE suite. Each recipient key belongs to one.
///
/// Non-exhaustive so that a later suite is not a breaking change: a match
/// outside this crate needs a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Suite {
    /// `DHKEM(X25519, HKDF-SHA256)` / HKDF-SHA256 / ChaCha20-Poly1305, `info`
    /// [`HPKE_INFO_LABEL`].
    X25519,
    /// X-Wing (ML-KEM-768 + X25519) / HKDF-SHA256 / ChaCha20-Poly1305, `info`
    /// [`XWING_HPKE_INFO_LABEL`].
    XWing,
}

impl Suite {
    /// Every suite this build can seal to and open.
    pub const ALL: [Self; 2] = [Self::X25519, Self::XWing];

    /// A short stable name: `x25519` or `xwing`. Usable as a metric label.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::X25519 => "x25519",
            Self::XWing => "xwing",
        }
    }

    /// The HPKE KEM id a recipient announces for this suite.
    #[must_use]
    pub const fn kem_id(self) -> u32 {
        match self {
            Self::X25519 => KEM_ID,
            Self::XWing => XWING_KEM_ID,
        }
    }

    /// The HPKE KDF id: HKDF-SHA256 in both suites.
    #[must_use]
    pub const fn kdf_id(self) -> u32 {
        KDF_ID
    }

    /// The HPKE AEAD id: ChaCha20-Poly1305 in both suites.
    #[must_use]
    pub const fn aead_id(self) -> u32 {
        AEAD_ID
    }

    /// The `info` label, as text.
    #[must_use]
    pub const fn info_label(self) -> &'static str {
        match self {
            Self::X25519 => HPKE_INFO_LABEL,
            Self::XWing => XWING_HPKE_INFO_LABEL,
        }
    }

    /// The `info` label as the bytes HPKE takes.
    #[must_use]
    pub const fn info(self) -> &'static [u8] {
        self.info_label().as_bytes()
    }

    /// Length of a raw public key.
    #[must_use]
    pub const fn public_key_len(self) -> usize {
        match self {
            Self::X25519 => X25519_KEY_LEN,
            Self::XWing => XWING_PUBLIC_KEY_LEN,
        }
    }

    /// Length of a raw private key.
    #[must_use]
    pub const fn private_key_len(self) -> usize {
        match self {
            Self::X25519 => X25519_KEY_LEN,
            Self::XWing => XWING_PRIVATE_KEY_LEN,
        }
    }

    /// Length of the encapsulated key (`enc`) a seal produces.
    #[must_use]
    pub const fn enc_len(self) -> usize {
        match self {
            Self::X25519 => X25519_KEY_LEN,
            Self::XWing => XWING_ENC_LEN,
        }
    }

    /// The suite a recipient's announced ids name, or `None` when they name
    /// none this build supports.
    #[must_use]
    pub fn from_ids(kem: u32, kdf: u32, aead: u32) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|suite| suite.kem_id() == kem && suite.kdf_id() == kdf && suite.aead_id() == aead)
    }
}

pub(crate) type Kem = hpke::kem::X25519HkdfSha256;
pub(crate) type XWingKem = hpke::kem::XWing;
pub(crate) type Kdf = hpke::kdf::HkdfSha256;
pub(crate) type Aead = hpke::aead::ChaCha20Poly1305;

#[cfg(test)]
mod tests {
    use super::*;

    /// The suite ids are the ones announced on the wire, and the `info` label
    /// is what both sides feed HPKE. A silent edit to any of them strands every
    /// ciphertext already in flight, so pin the literals.
    #[test]
    fn the_wire_contract_constants_are_pinned() {
        assert_eq!(HPKE_INFO_LABEL, "spice-cloud-connect/secrets/v1");
        assert_eq!(HPKE_INFO, b"spice-cloud-connect/secrets/v1");
        assert_eq!(KEM_ID, 32);
        assert_eq!(KDF_ID, 1);
        assert_eq!(AEAD_ID, 3);
        assert_eq!(XWING_HPKE_INFO_LABEL, "spice-cloud-connect/secrets/v2");
        assert_eq!(XWING_HPKE_INFO, b"spice-cloud-connect/secrets/v2");
        assert_eq!(XWING_KEM_ID, 0x647a);
        assert_eq!(MAX_SECRET_PLAINTEXT_SIZE, 1_048_576);
        assert_eq!(MAX_SEALED_SECRETS_SIZE, 1_050_720);
    }

    /// The X-Wing sizes are the ones draft-connolly-cfrg-xwing-kem section 7
    /// lists (Npk 1216, Nsk 32, Nenc 1120), and the ones the KEM in use
    /// serializes to.
    #[test]
    fn the_xwing_sizes_match_the_draft_and_the_kem() {
        use hpke::Serializable;
        type Pk = <XWingKem as hpke::Kem>::PublicKey;
        type Sk = <XWingKem as hpke::Kem>::PrivateKey;
        type Enc = <XWingKem as hpke::Kem>::EncappedKey;
        assert_eq!(XWING_PUBLIC_KEY_LEN, 1216);
        assert_eq!(XWING_PRIVATE_KEY_LEN, 32);
        assert_eq!(XWING_ENC_LEN, 1120);
        assert_eq!(Pk::size(), XWING_PUBLIC_KEY_LEN);
        assert_eq!(Sk::size(), XWING_PRIVATE_KEY_LEN);
        assert_eq!(Enc::size(), XWING_ENC_LEN);
        assert_eq!(<XWingKem as hpke::Kem>::KEM_ID, 0x647a);
        assert_eq!(<Kem as hpke::Kem>::KEM_ID, 0x0020);
    }

    #[test]
    fn each_suite_is_found_by_exactly_its_own_ids() {
        for suite in Suite::ALL {
            assert_eq!(
                Suite::from_ids(suite.kem_id(), suite.kdf_id(), suite.aead_id()),
                Some(suite)
            );
            assert_eq!(
                Suite::from_ids(suite.kem_id(), suite.kdf_id(), 0x0001),
                None
            );
            assert_eq!(
                Suite::from_ids(suite.kem_id(), 0x0002, suite.aead_id()),
                None
            );
        }
        // DHKEM(P-256, HKDF-SHA256): a real KEM, but not one either suite uses.
        assert_eq!(Suite::from_ids(0x0010, KDF_ID, AEAD_ID), None);
        assert_eq!(Suite::X25519.info(), HPKE_INFO);
        assert_eq!(Suite::XWing.info(), XWING_HPKE_INFO);
    }
}
