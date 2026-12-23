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

//! The sealer side: a validated recipient public key, and `seal`.

use hpke::{Deserializable, Kem as KemTrait, OpModeS, Serializable};
use snafu::{OptionExt as _, ensure};

use crate::encoding::{PUBLIC_KEY_PEM_TAG, decode_pem, spki_prefix, split_spki};

use crate::error::{
    InvalidPublicKeySnafu, KeyIdMismatchSnafu, MissingPublicKeySnafu, PayloadTooLargeSnafu, Result,
    UnsupportedSuiteSnafu,
};
use crate::key_id::derive_key_id;
use crate::suite::{
    AEAD_TAG_LEN, Aead, Kdf, Kem, MAX_SEALED_SECRETS_SIZE, MAX_SECRET_PLAINTEXT_SIZE, Suite,
    XWingKem,
};

/// Which of the two layers a seal is performing.
///
/// The layers differ in *what their plaintext is*, and so in how large it may
/// legitimately be. Holding both to the secret-payload cap would make a payload
/// at exactly that cap impossible to deliver, because the outer
/// layer's plaintext is the inner envelope — which is always larger than the
/// secret inside it.
///
/// Only the caller knows which layer it is sealing, so that is a parameter; the
/// cap which follows from it is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealLayer {
    /// The inner seal, whose plaintext is the secret payload itself.
    Inner,
    /// The outer seal, whose plaintext is the serialized inner envelope.
    Outer,
}

impl SealLayer {
    /// The largest plaintext this layer may seal.
    ///
    /// `Inner` is bounded by the secret payload's own limit. `Outer` is bounded
    /// so the ciphertext it produces still fits the cap a recipient applies on
    /// arrival ([`MAX_SEALED_SECRETS_SIZE`]) — which is what makes the chain
    /// close for a maximum-sized secret.
    #[must_use]
    pub const fn max_plaintext_size(self) -> usize {
        match self {
            Self::Inner => MAX_SECRET_PLAINTEXT_SIZE,
            Self::Outer => MAX_SEALED_SECRETS_SIZE - AEAD_TAG_LEN,
        }
    }
}

/// One HPKE seal: the encapsulated key and the ciphertext, in the shape the
/// wire carries them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    /// The encapsulated KEM key. Fresh for every seal, which is what makes each
    /// ciphertext unique even when the plaintext and the AAD repeat.
    pub enc: Vec<u8>,
    /// The AEAD ciphertext, tag included.
    pub ciphertext: Vec<u8>,
}

/// A recipient public key that has been checked against its suite and against
/// its own `key_id`.
///
/// The type exists so those checks cannot be skipped: [`Self::seal`] is only
/// reachable through one of the constructors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipientKey {
    suite: Suite,
    key_id: String,
    public_key: Vec<u8>,
}

impl RecipientKey {
    /// Accept an X25519 public key on its own, deriving the `key_id` from it.
    ///
    /// Use this for a raw X25519 key that did not arrive with an announcement.
    /// The enrolled encryption key is stored as `SubjectPublicKeyInfo`, which
    /// names its suite: read it back with [`Self::from_spki_pem`], which takes
    /// the suite from the key rather than assuming X25519.
    ///
    /// # Errors
    /// Returns [`crate::Error::MissingPublicKey`] for an empty key and
    /// [`crate::Error::InvalidPublicKey`] when the bytes are not a valid X25519
    /// public key.
    pub fn from_public_key(public_key: &[u8]) -> Result<Self> {
        Self::from_public_key_for(Suite::X25519, public_key)
    }

    /// Accept a public key of `suite` on its own, deriving the `key_id` from it.
    ///
    /// An X-Wing key must be 1216 bytes and its ML-KEM-768 half must pass the
    /// encapsulation key check of FIPS 203 section 7.2.
    ///
    /// # Errors
    /// Returns [`crate::Error::MissingPublicKey`] for an empty key and
    /// [`crate::Error::InvalidPublicKey`] when the bytes are not a valid public
    /// key of `suite`.
    pub fn from_public_key_for(suite: Suite, public_key: &[u8]) -> Result<Self> {
        ensure!(!public_key.is_empty(), MissingPublicKeySnafu);
        let valid = match suite {
            Suite::X25519 => <Kem as KemTrait>::PublicKey::from_bytes(public_key).is_ok(),
            Suite::XWing => <XWingKem as KemTrait>::PublicKey::from_bytes(public_key).is_ok(),
        };
        ensure!(valid, InvalidPublicKeySnafu);
        Ok(Self {
            suite,
            key_id: derive_key_id(public_key),
            public_key: public_key.to_vec(),
        })
    }

    /// Accept a public key in the `SubjectPublicKeyInfo` PEM form that
    /// [`crate::EncryptionKeypair::public_key_spki_pem`] writes: the enrolled
    /// key as the control plane stores it. The suite comes from the key's
    /// algorithm identifier.
    ///
    /// Only the exact encodings this crate writes are accepted: RFC 8410 for
    /// X25519 and draft-connolly-cfrg-xwing-kem section 5.8.1 for X-Wing, each
    /// with no algorithm parameters. The key inside is then checked as
    /// [`Self::from_public_key_for`] checks it. The PEM is read as
    /// [`crate::EncryptionKeypair::from_pkcs8_pem`] reads it: exactly as
    /// `pem::parse` reads it.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPublicKey`] when `pem` is not such a
    /// document, or the key in it is not valid for its suite.
    pub fn from_spki_pem(pem: &str) -> Result<Self> {
        let der = decode_pem(pem, PUBLIC_KEY_PEM_TAG, |len| {
            Suite::ALL
                .into_iter()
                .any(|suite| len == spki_prefix(suite).len() + suite.public_key_len())
        })
        .context(InvalidPublicKeySnafu)?;
        Self::from_spki_der(&der)
    }

    /// Accept a public key in `SubjectPublicKeyInfo` DER form. See
    /// [`Self::from_spki_pem`], which this is without the PEM.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPublicKey`] when `der` is neither suite's
    /// exact `SubjectPublicKeyInfo` encoding, or the key in it is not valid for
    /// its suite.
    pub fn from_spki_der(der: &[u8]) -> Result<Self> {
        let (suite, public_key) = split_spki(der).context(InvalidPublicKeySnafu)?;
        Self::from_public_key_for(suite, public_key)
    }

    /// Accept a key a peer announced, validating the suite it names and the
    /// `key_id` it claims. Either suite is accepted; the key is checked as a
    /// key of the suite announced.
    ///
    /// The `key_id` is checked rather than trusted: it is what a recipient
    /// looks the private half up by, so an announcement whose id does not
    /// derive from its own key would seal to something the recipient cannot
    /// find, and fail closed at the far end with nothing to point at.
    ///
    /// # Errors
    /// Returns [`crate::Error::MissingPublicKey`],
    /// [`crate::Error::UnsupportedSuite`], [`crate::Error::InvalidPublicKey`],
    /// or [`crate::Error::KeyIdMismatch`].
    pub fn from_announcement(
        key_id: &str,
        kem: u32,
        kdf: u32,
        aead: u32,
        public_key: &[u8],
    ) -> Result<Self> {
        ensure!(!public_key.is_empty(), MissingPublicKeySnafu);
        let suite =
            Suite::from_ids(kem, kdf, aead).context(UnsupportedSuiteSnafu { kem, kdf, aead })?;
        let key = Self::from_public_key_for(suite, public_key)?;
        ensure!(key.key_id == key_id, KeyIdMismatchSnafu);
        Ok(key)
    }

    /// Build from parts already known to be valid — the public half of a
    /// keypair this process generated.
    pub(crate) fn from_validated_parts(suite: Suite, key_id: String, public_key: Vec<u8>) -> Self {
        Self {
            suite,
            key_id,
            public_key,
        }
    }

    /// The suite this key belongs to, and so the suite [`Self::seal`] uses.
    #[must_use]
    pub fn suite(&self) -> Suite {
        self.suite
    }

    /// The `key_id` a sealed payload names so the recipient can select the
    /// matching private key.
    #[must_use]
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// The raw public key bytes.
    #[must_use]
    pub fn public_key(&self) -> &[u8] {
        &self.public_key
    }

    /// HPKE-seal `plaintext` to this key (base mode, single-shot: a fresh
    /// encapsulation per message, so there is no context state to carry across
    /// reconnects).
    ///
    /// `plaintext` is opaque here. The outer layer seals an envelope whose
    /// contents the sealer cannot read, and neither layer's sealer should ever
    /// log what it was handed.
    ///
    /// `layer` says which of the two seals this is, which is what sets the cap
    /// on `plaintext` — see [`SealLayer`].
    ///
    /// # Errors
    /// Returns [`crate::Error::PayloadTooLarge`] when `plaintext` exceeds
    /// `layer.max_plaintext_size()`, or [`crate::Error::Seal`] when HPKE fails.
    pub fn seal(&self, layer: SealLayer, plaintext: &[u8], aad: &[u8]) -> Result<Sealed> {
        let limit = layer.max_plaintext_size();
        ensure!(
            plaintext.len() <= limit,
            PayloadTooLargeSnafu {
                len: plaintext.len(),
                limit,
            }
        );
        match self.suite {
            Suite::X25519 => {
                seal_with::<Kem>(&self.public_key, Suite::X25519.info(), plaintext, aad)
            }
            Suite::XWing => {
                seal_with::<XWingKem>(&self.public_key, Suite::XWing.info(), plaintext, aad)
            }
        }
    }
}

/// HPKE base-mode single-shot seal with KEM `K`, to a public key already
/// validated for it.
fn seal_with<K: KemTrait>(
    public_key: &[u8],
    info: &[u8],
    plaintext: &[u8],
    aad: &[u8],
) -> Result<Sealed> {
    let public_key =
        K::PublicKey::from_bytes(public_key).map_err(|_| crate::Error::InvalidPublicKey)?;
    let (enc, ciphertext) =
        hpke::single_shot_seal::<Aead, Kdf, K>(&OpModeS::Base, &public_key, info, plaintext, aad)
            .map_err(|_| crate::Error::Seal)?;
    Ok(Sealed {
        enc: enc.to_bytes().to_vec(),
        ciphertext,
    })
}

#[cfg(test)]
mod tests {
    use hpke::{OpModeR, single_shot_open};

    use super::*;
    use crate::EncryptionKeypair;
    use crate::error::Error;
    use crate::suite::{
        AEAD_ID, HPKE_INFO, KDF_ID, KEM_ID, XWING_ENC_LEN, XWING_HPKE_INFO, XWING_KEM_ID,
        XWING_PUBLIC_KEY_LEN,
    };

    fn xwing_keypair(seed_byte: u8) -> EncryptionKeypair {
        EncryptionKeypair::from_private_key_bytes_for(Suite::XWing, &[seed_byte; 32])
            .expect("any 32 bytes are an X-Wing private key")
    }

    #[test]
    fn from_spki_pem_reads_back_an_enrolled_key_of_either_suite() {
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let read = RecipientKey::from_spki_pem(&keypair.public_key_spki_pem())
                .unwrap_or_else(|err| panic!("{suite:?}: {err}"));
            assert_eq!(read.suite(), suite);
            assert_eq!(read.public_key(), keypair.public_key());
            assert_eq!(read.key_id(), keypair.key_id());
            // What it reads back is a key the keypair opens for.
            let sealed = read
                .seal(SealLayer::Inner, b"secret", b"aad")
                .expect("seal");
            let opened = keypair
                .open(&sealed.enc, &sealed.ciphertext, b"aad")
                .expect("open");
            assert_eq!(opened.as_slice(), b"secret");
        }
    }

    /// An enrolled key is read exactly as `pem::parse` reads it: the same
    /// corpus of reformattings as the private key, checked against `pem`.
    #[test]
    fn from_spki_pem_reads_exactly_what_pem_parse_reads() {
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let der = pem::parse(keypair.public_key_spki_pem())
                .expect("pem")
                .into_contents();
            let corpus = crate::encoding::reformattings(PUBLIC_KEY_PEM_TAG, &der);
            let mut reads = 0;
            for (form, document) in &corpus {
                let by_pem = pem::parse(document.as_str()).is_ok_and(|parsed| {
                    parsed.tag() == PUBLIC_KEY_PEM_TAG && parsed.contents() == der.as_slice()
                });
                let read = RecipientKey::from_spki_pem(document)
                    .ok()
                    .map(|read| read.key_id() == keypair.key_id());
                assert_eq!(read, by_pem.then_some(true), "{suite:?}: {form}");
                reads += usize::from(by_pem);
            }
            assert!(
                reads > corpus.len() / 2 && reads < corpus.len(),
                "{suite:?}: {reads} of {} read",
                corpus.len()
            );
        }
    }

    #[test]
    fn from_spki_pem_refuses_anything_but_a_valid_key_in_the_encoding_it_writes() {
        let keypair = xwing_keypair(3);
        let der = pem::parse(keypair.public_key_spki_pem())
            .expect("spki pem")
            .into_contents();
        let key_at = crate::encoding::XWING_SPKI_PREFIX.len();
        // An ML-KEM-768 half with a coefficient at or above the modulus.
        let mut unreduced = der.clone();
        unreduced[key_at] = 0xff;
        unreduced[key_at + 1] |= 0x0f;
        let p256 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("p256");
        let encode = |der: &[u8]| crate::encoding::encode_pem(PUBLIC_KEY_PEM_TAG, der);
        for (form, document) in [
            ("a private key", keypair.to_pkcs8_pem().to_string()),
            (
                "the key under another label",
                keypair
                    .public_key_spki_pem()
                    .replace("PUBLIC KEY", "CERTIFICATE"),
            ),
            ("a P-256 key", p256.public_key_pem()),
            ("an unreduced ML-KEM-768 half", encode(&unreduced)),
            ("a trailing byte", encode(&[der.as_slice(), &[0]].concat())),
            ("a missing byte", encode(&der[..der.len() - 1])),
            ("empty", String::new()),
        ] {
            assert!(
                matches!(
                    RecipientKey::from_spki_pem(&document),
                    Err(Error::InvalidPublicKey)
                ),
                "{form} must be refused"
            );
        }
        assert!(matches!(
            RecipientKey::from_spki_der(&unreduced),
            Err(Error::InvalidPublicKey)
        ));
        RecipientKey::from_spki_der(&der).expect("the DER itself is accepted");
    }

    fn fixture_public_key() -> Vec<u8> {
        hex::decode("49e4874e25fe389ed3c9fa2fd09d077907ecc5809c8619e2127128b6a72c7c7a")
            .expect("fixture public key hex")
    }

    #[test]
    fn from_public_key_derives_the_canonical_key_id() {
        let key = RecipientKey::from_public_key(&fixture_public_key()).expect("valid key");
        assert_eq!(key.key_id(), "c8dea1881b739590");
        assert_eq!(key.public_key(), fixture_public_key());
    }

    #[test]
    fn an_announcement_is_validated_not_trusted() {
        let public_key = fixture_public_key();
        let key_id = derive_key_id(&public_key);
        RecipientKey::from_announcement(&key_id, KEM_ID, KDF_ID, AEAD_ID, &public_key)
            .expect("a well-formed announcement is accepted");

        assert!(matches!(
            RecipientKey::from_announcement(&key_id, 0x0010, KDF_ID, AEAD_ID, &public_key),
            Err(Error::UnsupportedSuite { kem: 0x0010, .. })
        ));
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, KEM_ID, 0x0002, AEAD_ID, &public_key),
            Err(Error::UnsupportedSuite { kdf: 0x0002, .. })
        ));
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, KEM_ID, KDF_ID, 0x0001, &public_key),
            Err(Error::UnsupportedSuite { aead: 0x0001, .. })
        ));
        assert!(matches!(
            RecipientKey::from_announcement(
                "deadbeefdeadbeef",
                KEM_ID,
                KDF_ID,
                AEAD_ID,
                &public_key
            ),
            Err(Error::KeyIdMismatch)
        ));
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, KEM_ID, KDF_ID, AEAD_ID, &[]),
            Err(Error::MissingPublicKey)
        ));
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, KEM_ID, KDF_ID, AEAD_ID, &[7u8; 31]),
            Err(Error::InvalidPublicKey)
        ));
    }

    #[test]
    fn an_xwing_announcement_is_validated_as_an_xwing_key() {
        let xwing = xwing_keypair(0x11);
        let public_key = xwing.public_key();
        let key_id = derive_key_id(public_key);

        let key =
            RecipientKey::from_announcement(&key_id, XWING_KEM_ID, KDF_ID, AEAD_ID, public_key)
                .expect("a well-formed X-Wing announcement is accepted");
        assert_eq!(key.suite(), Suite::XWing);
        assert_eq!(key.public_key().len(), XWING_PUBLIC_KEY_LEN);

        // An X-Wing key announced under the X25519 KEM id, and the reverse, are
        // each checked as a key of the suite named, and refused.
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, KEM_ID, KDF_ID, AEAD_ID, public_key),
            Err(Error::InvalidPublicKey)
        ));
        let x25519 = fixture_public_key();
        assert!(matches!(
            RecipientKey::from_announcement(
                &derive_key_id(&x25519),
                XWING_KEM_ID,
                KDF_ID,
                AEAD_ID,
                &x25519
            ),
            Err(Error::InvalidPublicKey)
        ));

        // One byte short.
        let short = &public_key[..XWING_PUBLIC_KEY_LEN - 1];
        assert!(matches!(
            RecipientKey::from_announcement(
                &derive_key_id(short),
                XWING_KEM_ID,
                KDF_ID,
                AEAD_ID,
                short
            ),
            Err(Error::InvalidPublicKey)
        ));

        // The ML-KEM-768 half fails the FIPS 203 encapsulation key check: its
        // first coefficient decodes to 4095, which is not reduced mod 3329.
        let mut unreduced = public_key.to_vec();
        unreduced[0] = 0xff;
        unreduced[1] |= 0x0f;
        assert!(matches!(
            RecipientKey::from_announcement(
                &derive_key_id(&unreduced),
                XWING_KEM_ID,
                KDF_ID,
                AEAD_ID,
                &unreduced
            ),
            Err(Error::InvalidPublicKey)
        ));

        assert!(matches!(
            RecipientKey::from_announcement(
                "deadbeefdeadbeef",
                XWING_KEM_ID,
                KDF_ID,
                AEAD_ID,
                public_key
            ),
            Err(Error::KeyIdMismatch)
        ));
        assert!(matches!(
            RecipientKey::from_announcement(&key_id, XWING_KEM_ID, 0x0002, AEAD_ID, public_key),
            Err(Error::UnsupportedSuite {
                kem: XWING_KEM_ID,
                kdf: 0x0002,
                ..
            })
        ));
    }

    #[test]
    fn seal_round_trips_through_the_matching_private_key() {
        let keypair = EncryptionKeypair::derive(b"seal-round-trip");
        let key = RecipientKey::from_public_key(keypair.public_key()).expect("valid key");
        let sealed = key
            .seal(SealLayer::Inner, b"payload-bytes", b"aad-bytes")
            .expect("seal");

        assert_eq!(key.key_id(), keypair.key_id());
        let opened = keypair
            .open(&sealed.enc, &sealed.ciphertext, b"aad-bytes")
            .expect("open");
        assert_eq!(opened.as_slice(), b"payload-bytes");
    }

    #[test]
    fn an_xwing_seal_round_trips_and_carries_an_xwing_encapsulation() {
        let keypair = xwing_keypair(0x22);
        let key = RecipientKey::from_public_key_for(Suite::XWing, keypair.public_key())
            .expect("valid key");
        let sealed = key
            .seal(SealLayer::Inner, b"payload-bytes", b"aad-bytes")
            .expect("seal");

        assert_eq!(sealed.enc.len(), XWING_ENC_LEN);
        assert_eq!(key.key_id(), keypair.key_id());
        let opened = keypair
            .open(&sealed.enc, &sealed.ciphertext, b"aad-bytes")
            .expect("open");
        assert_eq!(opened.as_slice(), b"payload-bytes");
        assert!(matches!(
            keypair.open(&sealed.enc, &sealed.ciphertext, b"other-aad"),
            Err(Error::Open)
        ));
    }

    /// Each suite has its own `info`, so a seal cannot be opened as if it had
    /// been made under the other suite's parameters. Opens with HPKE directly,
    /// so the check does not lean on this crate's own `open`.
    #[test]
    fn an_xwing_seal_binds_the_xwing_info_label() {
        let seed = [0x33; 32];
        let keypair =
            EncryptionKeypair::from_private_key_bytes_for(Suite::XWing, &seed).expect("valid key");
        let sealed = keypair
            .recipient()
            .seal(SealLayer::Inner, b"payload", b"aad")
            .expect("seal");

        let private_key = <XWingKem as KemTrait>::PrivateKey::from_bytes(&seed).expect("seed");
        let enc = <XWingKem as KemTrait>::EncappedKey::from_bytes(&sealed.enc).expect("enc");
        let open = |info: &[u8]| {
            single_shot_open::<Aead, Kdf, XWingKem>(
                &OpModeR::Base,
                &private_key,
                &enc,
                info,
                &sealed.ciphertext,
                b"aad",
            )
        };
        assert_eq!(open(XWING_HPKE_INFO).expect("v2 info opens"), b"payload");
        assert!(
            open(HPKE_INFO).is_err(),
            "the X25519 suite's info must not open it"
        );
    }

    /// A fresh encapsulation per seal is what keeps two identical payloads from
    /// producing identical ciphertext.
    #[test]
    fn each_seal_encapsulates_a_fresh_key() {
        let keypair = EncryptionKeypair::derive(b"fresh-encapsulation");
        let key = keypair.recipient();
        let first = key.seal(SealLayer::Inner, b"same", b"same").expect("seal");
        let second = key.seal(SealLayer::Inner, b"same", b"same").expect("seal");
        assert_ne!(first.enc, second.enc);
        assert_ne!(first.ciphertext, second.ciphertext);
    }

    #[test]
    fn an_xwing_seal_encapsulates_a_fresh_key() {
        let key = xwing_keypair(0x44).recipient();
        let first = key.seal(SealLayer::Inner, b"same", b"same").expect("seal");
        let second = key.seal(SealLayer::Inner, b"same", b"same").expect("seal");
        assert_ne!(first.enc, second.enc);
        assert_ne!(first.ciphertext, second.ciphertext);
    }

    #[test]
    fn a_payload_over_its_layer_cap_is_rejected_before_it_is_sealed() {
        for key in [
            EncryptionKeypair::derive(b"size-cap").recipient(),
            xwing_keypair(0x55).recipient(),
        ] {
            for layer in [SealLayer::Inner, SealLayer::Outer] {
                let limit = layer.max_plaintext_size();
                key.seal(layer, &vec![0u8; limit], b"aad")
                    .expect("the cap itself must be accepted");
                assert!(
                    matches!(
                        key.seal(layer, &vec![0u8; limit + 1], b"aad"),
                        Err(Error::PayloadTooLarge { limit: l, .. }) if l == limit
                    ),
                    "{:?} {layer:?} accepted a plaintext over its cap",
                    key.suite()
                );
            }
        }
    }

    /// The outer layer's plaintext is the inner envelope, which is always bigger
    /// than the secret inside it. If both layers were held to the secret's own
    /// cap, a payload at exactly that cap could be sealed once and
    /// then never wrapped — undeliverable, with the failure landing on the
    /// component doing the wrapping rather than the one that set the size.
    ///
    /// Walks the real chain at the maximum size and checks it closes: the
    /// envelope is over the inner cap (so the distinction is load-bearing, not
    /// theoretical), the outer seal takes it, and what comes out is still small
    /// enough for a recipient's arrival cap to admit.
    ///
    /// Runs every pairing of inner and outer suite, since an X-Wing inner seal
    /// carries a 1120-byte encapsulated key inside the envelope the outer layer
    /// wraps. A cap sized for X25519 alone would refuse that envelope.
    ///
    /// The envelope here is a stand-in of the right size, since this crate
    /// knows no protobuf. `runtime-cloud-connect`'s
    /// `a_payload_at_the_inner_cap_opens_through_both_layers_in_every_suite`
    /// walks the same chain with the real messages and opens the result.
    #[test]
    fn the_size_caps_let_a_maximum_sized_secret_through_both_layers() {
        for inner_suite in Suite::ALL {
            for outer_suite in Suite::ALL {
                a_maximum_sized_secret_passes_both_layers(inner_suite, outer_suite);
            }
        }
    }

    /// What the serialized inner envelope adds on top of the seal it carries,
    /// beyond the encapsulated key and ciphertext: the `key_id` string and the
    /// proto framing around all three fields.
    const ENVELOPE_FRAMING_LEN: usize = 32;

    fn a_maximum_sized_secret_passes_both_layers(inner_suite: Suite, outer_suite: Suite) {
        let enrolled = EncryptionKeypair::generate_for(inner_suite).expect("enrolled key");
        let announced = EncryptionKeypair::generate_for(outer_suite).expect("announced key");

        let inner = enrolled
            .recipient()
            .seal(
                SealLayer::Inner,
                &vec![0xab; MAX_SECRET_PLAINTEXT_SIZE],
                b"inner-aad",
            )
            .expect("a payload at the inner cap seals");
        assert_eq!(inner.enc.len(), inner_suite.enc_len());

        // Stand in for the serialized envelope carrying that seal.
        let envelope_len = inner.enc.len() + inner.ciphertext.len() + ENVELOPE_FRAMING_LEN;
        assert!(
            envelope_len > MAX_SECRET_PLAINTEXT_SIZE,
            "the envelope must exceed the inner cap, or this proves nothing"
        );

        let outer = announced
            .recipient()
            .seal(SealLayer::Outer, &vec![0xcd; envelope_len], b"outer-aad")
            .unwrap_or_else(|error| {
                panic!(
                    "{inner_suite:?} inside {outer_suite:?}: the envelope wrapping a \
                     maximum-sized secret must seal: {error}"
                )
            });

        assert!(
            outer.ciphertext.len() <= MAX_SEALED_SECRETS_SIZE,
            "{inner_suite:?} inside {outer_suite:?}: the outer ciphertext ({}) must fit a \
             recipient's arrival cap ({MAX_SEALED_SECRETS_SIZE})",
            outer.ciphertext.len()
        );
        announced
            .open(&outer.enc, &outer.ciphertext, b"outer-aad")
            .expect("a recipient accepts and opens it");
    }
}
