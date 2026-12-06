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

//! The recipient side: the keypair a payload is sealed to, its encodings, and
//! `open`. A keypair belongs to one [`Suite`]: X25519, or the X-Wing hybrid of
//! ML-KEM-768 and X25519.
//!
//! An instance holds two kinds of these. The **enrolled** keypair is persisted
//! and its public half registered with the control plane, which seals the inner
//! layer to it; it rotates on every credential renewal. The **per-connection**
//! keypair is generated at connect time, announced on the stream, and never
//! persisted; the gateway seals the outer layer to it. Both are the same type
//! — what differs is who holds the public half and for how long.
//!
//! The identity keypair is *not* one of these: it is ECDSA P-256, a signing key
//! that cannot decrypt. Keeping the two separate is deliberate — the signing
//! scalar never enters the key-agreement path, so a key-extraction flaw in
//! decryption cannot escalate into forging the renewal proof-of-possession,
//! which would survive the next rotation.

use hpke::{Deserializable, Kem as KemTrait, OpModeR, Serializable};
use snafu::{OptionExt as _, ResultExt as _, ensure};
use zeroize::Zeroizing;

use crate::encoding::{
    PRIVATE_KEY_PEM_TAG, PUBLIC_KEY_PEM_TAG, decode_pem, encode_pem, pem_len, pkcs8_prefix,
    spki_der, split_pkcs8, write_pem,
};
use crate::error::{InvalidPrivateKeySnafu, RandomnessSnafu, Result, SealedPayloadTooLargeSnafu};
use crate::key_id::derive_key_id;
use crate::recipient::RecipientKey;
use crate::suite::{Aead, Kdf, Kem, MAX_SEALED_SECRETS_SIZE, Suite, XWingKem};

/// Bytes of input keying material fed to the KEM's deterministic key
/// derivation. 32 bytes matches the KEM's own secret size — more would not add
/// entropy the KEM can carry.
const KEYGEN_IKM_LEN: usize = 32;

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    /// How many private keys this thread has made from secret bytes.
    static PRIVATE_KEYS_CONSTRUCTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Count a private key made from secret bytes on this thread. Does nothing
/// unless this crate's own tests or the `test-util` feature compile the count
/// in.
///
/// [`EncryptionKeypair::derive`] and
/// [`EncryptionKeypair::from_private_key_bytes_for`] call this. They are the
/// only places this crate turns secret bytes into an hpke private key. Any new
/// place must call it too, or the tests that hold a function to loading no key
/// cannot see it. No lint can enforce that: hpke deserializes private keys,
/// public keys and encapsulated keys through the same trait method.
fn count_private_key_construction() {
    #[cfg(any(test, feature = "test-util"))]
    PRIVATE_KEYS_CONSTRUCTED.with(|count| count.set(count.get().saturating_add(1)));
}

/// A private key of one suite. Both zeroize on drop. The X-Wing key is boxed:
/// it carries its expanded encapsulation key, kilobytes beside X25519's 32
/// bytes, and its own `Drop` wipes the seed before the box is freed.
enum PrivateKey {
    X25519(<Kem as KemTrait>::PrivateKey),
    XWing(Box<<XWingKem as KemTrait>::PrivateKey>),
}

/// An HPKE recipient keypair, X25519 or X-Wing.
pub struct EncryptionKeypair {
    private_key: PrivateKey,
    public_key_bytes: Vec<u8>,
    key_id: String,
}

/// Prints the suite and key id only. The private key must never reach a
/// formatter.
impl std::fmt::Debug for EncryptionKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionKeypair")
            .field("suite", &self.suite())
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

impl EncryptionKeypair {
    /// Generate a fresh X25519 keypair from operating-system randomness.
    ///
    /// # Errors
    /// Returns [`crate::Error::Randomness`] when the OS randomness source
    /// fails. Deriving a keypair from a fallback is never correct here, so this
    /// is a hard failure rather than a degraded mode.
    pub fn generate() -> Result<Self> {
        Self::generate_for(Suite::X25519)
    }

    /// Generate a fresh keypair of `suite` from operating-system randomness.
    ///
    /// An X-Wing private key is its 32-byte seed, drawn here directly, which
    /// is `GenerateKeyPair` in draft-connolly-cfrg-xwing-kem section 5.2.
    ///
    /// # Errors
    /// Returns [`crate::Error::Randomness`] when the OS randomness source
    /// fails, as [`Self::generate`] does.
    pub fn generate_for(suite: Suite) -> Result<Self> {
        let mut ikm = Zeroizing::new([0u8; KEYGEN_IKM_LEN]);
        getrandom::fill(ikm.as_mut()).context(RandomnessSnafu)?;
        match suite {
            Suite::X25519 => Ok(Self::derive(ikm.as_ref())),
            Suite::XWing => Self::from_private_key_bytes_for(Suite::XWing, ikm.as_ref()),
        }
    }

    /// Derive an X25519 keypair deterministically from input keying material.
    ///
    /// Exposed for the conformance vectors and for tests, which need a keypair
    /// that is the same on every run so a failure is reproducible. Production
    /// key generation is [`Self::generate`]: `ikm` here is only as
    /// unpredictable as whatever produced it.
    #[must_use]
    pub fn derive(ikm: &[u8]) -> Self {
        count_private_key_construction();
        let (private_key, public_key) = Kem::derive_keypair(ikm);
        Self::from_parts(
            PrivateKey::X25519(private_key),
            public_key.to_bytes().to_vec(),
        )
    }

    /// Reconstruct an X25519 keypair from its raw 32-byte private key.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPrivateKey`] when the bytes are not a
    /// valid X25519 private key. The message never echoes the input.
    pub fn from_private_key_bytes(bytes: &[u8]) -> Result<Self> {
        Self::from_private_key_bytes_for(Suite::X25519, bytes)
    }

    /// Reconstruct a keypair of `suite` from its raw private key: 32 bytes for
    /// X25519, and for X-Wing the 32-byte seed the whole key expands from.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPrivateKey`] when the bytes are not a
    /// valid private key of `suite`. The message never echoes the input.
    pub fn from_private_key_bytes_for(suite: Suite, bytes: &[u8]) -> Result<Self> {
        count_private_key_construction();
        Ok(match suite {
            Suite::X25519 => {
                let private_key = <Kem as KemTrait>::PrivateKey::from_bytes(bytes)
                    .ok()
                    .context(InvalidPrivateKeySnafu)?;
                let public_key = Kem::sk_to_pk(&private_key).to_bytes().to_vec();
                Self::from_parts(PrivateKey::X25519(private_key), public_key)
            }
            Suite::XWing => {
                let private_key = <XWingKem as KemTrait>::PrivateKey::from_bytes(bytes)
                    .ok()
                    .context(InvalidPrivateKeySnafu)?;
                let public_key = XWingKem::sk_to_pk(&private_key).to_bytes().to_vec();
                Self::from_parts(PrivateKey::XWing(Box::new(private_key)), public_key)
            }
        })
    }

    fn from_parts(private_key: PrivateKey, public_key_bytes: Vec<u8>) -> Self {
        let key_id = derive_key_id(&public_key_bytes);
        Self {
            private_key,
            public_key_bytes,
            key_id,
        }
    }

    /// Restore a keypair from a PKCS#8 PEM private key.
    ///
    /// The document is read exactly as `pem::parse` read keys before this
    /// crate decoded them itself, so every key that loaded then loads now: the
    /// first PEM document in the input, with any text around it, any line
    /// endings and wrapping, whitespace anywhere in the body, and headers.
    /// `from_pkcs8_pem_reads_exactly_what_pem_parse_read` checks that against
    /// `pem` itself. [`Self::to_pkcs8_pem`] writes the RFC 7468 form.
    ///
    /// No heap buffer holding the key is freed without being wiped: the base64
    /// is staged in a zeroizing buffer that never grows, and `base64ct` decodes
    /// it, in constant time, into a zeroizing buffer of exactly the DER's
    /// length. The label is checked, and the decoded length checked against the
    /// two encodings, before anything is decoded: a document of another kind
    /// is never decoded at all.
    ///
    /// The suite is read from the key's algorithm identifier, so this restores
    /// either kind. Only the exact encoding [`Self::to_pkcs8_pem`] writes is
    /// accepted: a version 1 `PrivateKeyInfo` with no attributes and no public
    /// key. A recipient only ever reads back a key it wrote itself, so a
    /// fixed-layout check is the whole parser, and there is no general DER
    /// parser running over private key material to get wrong.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPrivateKey`] when `pem` is neither an
    /// RFC 8410 X25519 nor an X-Wing (draft-connolly-cfrg-xwing-kem section
    /// 5.8.2) PKCS#8 private key. The message never echoes the input.
    pub fn from_pkcs8_pem(pem: &str) -> Result<Self> {
        let der = decode_pkcs8_pem(pem)?;
        let (suite, raw) = split_pkcs8(&der).context(InvalidPrivateKeySnafu)?;
        Self::from_private_key_bytes_for(suite, raw)
    }

    /// The suite of a PKCS#8 PEM private key, without loading the key.
    ///
    /// Reads the document as [`Self::from_pkcs8_pem`] does and checks the same
    /// exact layout, then stops at the algorithm identifier. No key is
    /// constructed or expanded, so nothing derived from it reaches the stack,
    /// and the decoded document stays in a zeroizing buffer. What decoding
    /// itself leaves on the stack is the same as for an import: the crate
    /// README lists it. For a caller that only needs to know which kind of key
    /// it holds, such as a renewal choosing the suite of the key that replaces
    /// it. `reading_the_suite_loads_no_key` checks that it calls neither of
    /// the crate's key constructors.
    ///
    /// # Errors
    /// As [`Self::from_pkcs8_pem`], for exactly the same inputs:
    /// `from_pkcs8_pem_reads_exactly_what_pem_parse_read` checks both.
    pub fn suite_of_pkcs8_pem(pem: &str) -> Result<Suite> {
        let der = decode_pkcs8_pem(pem)?;
        let (suite, _) = split_pkcs8(&der).context(InvalidPrivateKeySnafu)?;
        Ok(suite)
    }

    /// How many private keys this thread has made from secret bytes through
    /// [`Self::derive`] and [`Self::from_private_key_bytes_for`], which every
    /// generation, derivation and load in this crate goes through. A key made
    /// by calling hpke directly is not counted. Compiled in only by the
    /// `test-util` feature, for a test that checks that something promising
    /// not to load a key loads none.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    #[must_use]
    pub fn private_keys_constructed_on_this_thread() -> usize {
        PRIVATE_KEYS_CONSTRUCTED.with(std::cell::Cell::get)
    }

    /// Serialize the private key as PKCS#8 PEM, for persistence.
    ///
    /// No buffer of this crate's holding the encoded key is ever freed or left
    /// behind without being zeroized: the returned buffer zeroizes on drop, the
    /// key is written straight into a zeroizing DER buffer, and each base64
    /// line is staged in a zeroizing line buffer. A caller that wants a `secrecy::SecretString`
    /// should build one from `as_str()` — that allocates exactly the length it
    /// needs, so the conversion does not strand a copy in a grown allocation,
    /// and the buffer here is wiped when it drops.
    #[must_use]
    pub fn to_pkcs8_pem(&self) -> Zeroizing<String> {
        let prefix = pkcs8_prefix(self.suite());
        let der = match &self.private_key {
            PrivateKey::X25519(key) => pkcs8_der(prefix, key),
            PrivateKey::XWing(key) => pkcs8_der(prefix, key.as_ref()),
        };

        let mut pem = Zeroizing::new(String::with_capacity(pem_len(PRIVATE_KEY_PEM_TAG, &der)));
        write_pem(&mut pem, PRIVATE_KEY_PEM_TAG, &der);
        pem
    }

    /// Serialize the public key as SPKI PEM — the form the control plane stores
    /// at enrollment and seals the inner layer to.
    #[must_use]
    pub fn public_key_spki_pem(&self) -> String {
        encode_pem(
            PUBLIC_KEY_PEM_TAG,
            &spki_der(self.suite(), &self.public_key_bytes),
        )
    }

    /// The suite this keypair belongs to, which is the suite a sealer must use.
    #[must_use]
    pub fn suite(&self) -> Suite {
        match self.private_key {
            PrivateKey::X25519(_) => Suite::X25519,
            PrivateKey::XWing(_) => Suite::XWing,
        }
    }

    /// The raw public key bytes, as announced on the wire and as
    /// [`derive_key_id`] hashes them.
    #[must_use]
    pub fn public_key(&self) -> &[u8] {
        &self.public_key_bytes
    }

    /// The `key_id` a sealed payload names to select this key.
    #[must_use]
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// This keypair's public half, as a sealer would hold it. Used by tests and
    /// by any component that seals to itself; production sealers build a
    /// [`RecipientKey`] from what the recipient announced.
    #[must_use]
    pub fn recipient(&self) -> RecipientKey {
        RecipientKey::from_validated_parts(
            self.suite(),
            self.key_id.clone(),
            self.public_key_bytes.clone(),
        )
    }

    /// Open a sealed payload (HPKE base mode, single-shot). The returned buffer
    /// zeroizes on drop.
    ///
    /// `ciphertext` is bounded by [`MAX_SEALED_SECRETS_SIZE`] before anything is
    /// spent on it. The AEAD tag is at the *end*, so a peer that sends a
    /// gigabyte of noise would otherwise get a gigabyte allocated and decrypted
    /// before the tag check rejects it. The cap is applied here rather than left
    /// to the caller because every recipient needs it and this is the one place
    /// they all share; a caller that also bounds the message on arrival is not
    /// duplicating anything that hurts.
    ///
    /// # Errors
    /// Returns [`crate::Error::SealedPayloadTooLarge`] when `ciphertext` is over
    /// the cap, and [`crate::Error::Open`] on any other failure. `Open` carries
    /// no cause: which check failed is what an attacker probing a recipient
    /// would want to learn.
    pub fn open(&self, enc: &[u8], ciphertext: &[u8], aad: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        ensure!(
            ciphertext.len() <= MAX_SEALED_SECRETS_SIZE,
            SealedPayloadTooLargeSnafu {
                len: ciphertext.len(),
                limit: MAX_SEALED_SECRETS_SIZE,
            }
        );
        match &self.private_key {
            PrivateKey::X25519(key) => {
                open_with::<Kem>(key, Suite::X25519.info(), enc, ciphertext, aad)
            }
            PrivateKey::XWing(key) => {
                open_with::<XWingKem>(key, Suite::XWing.info(), enc, ciphertext, aad)
            }
        }
    }
}

/// `prefix` followed by the raw private key, in a zeroizing buffer of exactly
/// that length.
///
/// The key is written straight into the buffer. `Serializable::to_bytes`
/// would return it by value first, which leaves a copy of the key in the
/// caller's stack frame that nothing wipes.
fn pkcs8_der<K: Serializable>(prefix: &[u8], key: &K) -> Zeroizing<Vec<u8>> {
    let mut der = Zeroizing::new(vec![0u8; prefix.len() + K::size()]);
    let (head, raw) = der.split_at_mut(prefix.len());
    head.copy_from_slice(prefix);
    key.write_exact(raw);
    der
}

/// HPKE base-mode single-shot open with KEM `K`. Every failure is the same
/// causeless [`crate::Error::Open`].
fn open_with<K: KemTrait>(
    private_key: &K::PrivateKey,
    info: &[u8],
    enc: &[u8],
    ciphertext: &[u8],
    aad: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    let encapped = K::EncappedKey::from_bytes(enc).map_err(|_| crate::Error::Open)?;
    hpke::single_shot_open::<Aead, Kdf, K>(
        &OpModeR::Base,
        private_key,
        &encapped,
        info,
        ciphertext,
        aad,
    )
    .map(Zeroizing::new)
    .map_err(|_| crate::Error::Open)
}

/// The enrolled encryption keys an instance holds: the key the control plane
/// currently seals to, plus the one it superseded at the last renewal.
///
/// The control plane switches to a rotated key the moment it commits the
/// renewal, so a payload sealed moments earlier can arrive after the instance
/// has rotated. Keeping the superseded key for one renewal interval covers that
/// window; nothing older is retained.
pub struct EncryptionKeyring {
    current: EncryptionKeypair,
    previous: Option<EncryptionKeypair>,
}

/// Prints key ids only.
impl std::fmt::Debug for EncryptionKeyring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionKeyring")
            .field("current", &self.current.key_id())
            .field(
                "previous",
                &self.previous.as_ref().map(EncryptionKeypair::key_id),
            )
            .finish()
    }
}

impl EncryptionKeyring {
    #[must_use]
    pub fn new(current: EncryptionKeypair, previous: Option<EncryptionKeypair>) -> Self {
        Self { current, previous }
    }

    /// Restore the keyring from the persisted PKCS#8 PEMs.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidPrivateKey`] when either PEM is not a
    /// usable key of either suite — an unusable one is an error, not a silently smaller
    /// keyring, because a keyring missing its previous key fails closed on
    /// exactly the payloads the overlap exists to cover.
    pub fn from_pkcs8_pems(current: &str, previous: Option<&str>) -> Result<Self> {
        Ok(Self::new(
            EncryptionKeypair::from_pkcs8_pem(current)?,
            previous
                .map(EncryptionKeypair::from_pkcs8_pem)
                .transpose()?,
        ))
    }

    /// The key a sealed payload's `key_id` names — the current key first, then
    /// the superseded one. `None` when it names neither, which is a fail-closed
    /// rejection: the payload was sealed to a key this instance does not hold.
    #[must_use]
    pub fn select(&self, key_id: &str) -> Option<&EncryptionKeypair> {
        if self.current.key_id() == key_id {
            return Some(&self.current);
        }
        self.previous
            .as_ref()
            .filter(|previous| previous.key_id() == key_id)
    }

    /// The key currently enrolled with the control plane.
    #[must_use]
    pub fn current(&self) -> &EncryptionKeypair {
        &self.current
    }

    /// The `key_id` of [`Self::current`].
    #[must_use]
    pub fn current_key_id(&self) -> &str {
        self.current.key_id()
    }
}

/// Decode a PKCS#8 PEM private key into a zeroizing buffer, refusing before
/// decoding anything a document whose label or decoded length fits neither
/// suite's encoding.
fn decode_pkcs8_pem(pem: &str) -> Result<Zeroizing<Vec<u8>>> {
    decode_pem(pem, PRIVATE_KEY_PEM_TAG, |len| {
        Suite::ALL
            .into_iter()
            .any(|suite| len == pkcs8_prefix(suite).len() + suite.private_key_len())
    })
    .context(InvalidPrivateKeySnafu)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::{X25519_PKCS8_PREFIX, XWING_PKCS8_PREFIX, XWING_SPKI_PREFIX};
    use crate::error::Error;
    use crate::suite::{
        MAX_SEALED_SECRETS_SIZE, X25519_KEY_LEN, XWING_PRIVATE_KEY_LEN, XWING_PUBLIC_KEY_LEN,
    };
    use crate::{SealLayer, SecretAddress};

    fn raw_private_key(keypair: &EncryptionKeypair) -> Vec<u8> {
        match &keypair.private_key {
            PrivateKey::X25519(key) => key.to_bytes().to_vec(),
            PrivateKey::XWing(key) => key.to_bytes().to_vec(),
        }
    }

    fn address(key_id: &str) -> SecretAddress {
        SecretAddress::new("cell_x", "publicorg-7", "spicepod-secrets", key_id)
            .expect("a well-formed address")
    }

    #[test]
    fn round_trip_and_aad_binding() {
        let keypair = EncryptionKeypair::generate().expect("keygen");
        assert_eq!(keypair.key_id(), derive_key_id(keypair.public_key()));

        let address = address(keypair.key_id());
        let aad = address.outer_aad("ctrl-1").expect("outer aad");
        let sealed = keypair
            .recipient()
            .seal(SealLayer::Inner, b"super-secret", &aad)
            .expect("seal");

        let opened = keypair
            .open(&sealed.enc, &sealed.ciphertext, &aad)
            .expect("open");
        assert_eq!(opened.as_slice(), b"super-secret");

        // A payload addressed to a different instance must not open.
        let elsewhere = SecretAddress::new(
            "cell_y",
            "publicorg-7",
            "spicepod-secrets",
            keypair.key_id(),
        )
        .expect("address")
        .outer_aad("ctrl-1")
        .expect("outer aad");
        assert!(matches!(
            keypair.open(&sealed.enc, &sealed.ciphertext, &elsewhere),
            Err(Error::Open)
        ));
    }

    /// The AEAD tag is at the end of the ciphertext, so without a length check
    /// first, a peer sending noise gets all of it allocated and decrypted before
    /// the tag rejects it. The cap has to be enforced from the length alone,
    /// before any of that work.
    #[test]
    fn open_rejects_an_oversized_ciphertext_without_decrypting_it() {
        let keypair = EncryptionKeypair::derive(b"arrival-cap");
        let enc = [0u8; 32];

        assert!(matches!(
            keypair.open(&enc, &vec![0u8; MAX_SEALED_SECRETS_SIZE + 1], b"aad"),
            Err(Error::SealedPayloadTooLarge {
                limit: MAX_SEALED_SECRETS_SIZE,
                ..
            })
        ));

        // At the cap it is a normal open attempt again — rejected on the tag,
        // not on the length, so the cap is not quietly cutting valid payloads
        // short.
        assert!(matches!(
            keypair.open(&enc, &vec![0u8; MAX_SEALED_SECRETS_SIZE], b"aad"),
            Err(Error::Open)
        ));
    }

    #[test]
    fn fresh_keypairs_differ() {
        let a = EncryptionKeypair::generate().expect("keygen");
        let b = EncryptionKeypair::generate().expect("keygen");
        assert_ne!(a.public_key(), b.public_key());
        assert_ne!(a.key_id(), b.key_id());
    }

    #[test]
    fn derive_is_deterministic_and_generate_is_not() {
        let a = EncryptionKeypair::derive(b"conformance-vector-ikm");
        let b = EncryptionKeypair::derive(b"conformance-vector-ikm");
        assert_eq!(a.public_key(), b.public_key());
        assert_ne!(
            EncryptionKeypair::derive(b"a different ikm").public_key(),
            a.public_key()
        );
        assert_ne!(
            EncryptionKeypair::generate().expect("keygen").public_key(),
            a.public_key()
        );
    }

    #[test]
    fn pkcs8_pem_round_trips_the_same_recipient_key() {
        let keypair = EncryptionKeypair::generate().expect("keygen");
        let pem = keypair.to_pkcs8_pem();
        assert!(
            pem.starts_with("-----BEGIN PRIVATE KEY-----\n")
                && pem.ends_with("-----END PRIVATE KEY-----\n"),
            "the persisted key must be PKCS#8 PEM with LF line endings"
        );

        // The restored keypair is the SAME recipient: same public key, same
        // key_id, and it opens a payload sealed to the original.
        let restored = EncryptionKeypair::from_pkcs8_pem(&pem).expect("restore from PEM");
        assert_eq!(restored.public_key(), keypair.public_key());
        assert_eq!(restored.key_id(), keypair.key_id());

        let aad = address(keypair.key_id()).inner_aad();
        let sealed = keypair
            .recipient()
            .seal(SealLayer::Inner, b"across-a-restart", &aad)
            .expect("seal");
        let opened = restored
            .open(&sealed.enc, &sealed.ciphertext, &aad)
            .expect("open after restore");
        assert_eq!(opened.as_slice(), b"across-a-restart");
    }

    #[test]
    fn public_key_spki_pem_is_rfc_8410_x25519() {
        use x509_parser::prelude::FromDer;

        let keypair = EncryptionKeypair::generate().expect("keygen");
        let spki_pem = keypair.public_key_spki_pem();
        assert!(spki_pem.starts_with("-----BEGIN PUBLIC KEY-----\n"));

        // Parse it the way the control plane does — as a SubjectPublicKeyInfo —
        // and confirm the algorithm OID is id-X25519 (1.3.101.110) and the key
        // is the raw 32 bytes `key_id` is derived from.
        let der = pem::parse(&spki_pem).expect("spki pem");
        let (rest, spki) =
            x509_parser::x509::SubjectPublicKeyInfo::from_der(der.contents()).expect("spki der");
        assert!(rest.is_empty(), "no trailing bytes");
        assert_eq!(spki.algorithm.algorithm.to_id_string(), "1.3.101.110");
        assert_eq!(spki.subject_public_key.data.as_ref(), keypair.public_key());
        assert_eq!(keypair.key_id(), derive_key_id(keypair.public_key()));
    }

    #[test]
    fn from_pkcs8_pem_rejects_anything_that_is_not_an_x25519_private_key() {
        // Not PEM at all.
        assert!(matches!(
            EncryptionKeypair::from_pkcs8_pem("not a pem"),
            Err(Error::InvalidPrivateKey)
        ));
        // Right shape, wrong tag.
        let keypair = EncryptionKeypair::generate().expect("keygen");
        EncryptionKeypair::from_pkcs8_pem(&keypair.public_key_spki_pem())
            .expect_err("an SPKI public key must not load as a private key");
        // A P-256 PKCS#8 key (the identity key's algorithm) must be rejected —
        // the encryption key is X25519 and nothing else.
        let p256 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("p256");
        EncryptionKeypair::from_pkcs8_pem(&p256.serialize_pem())
            .expect_err("a P-256 key must not load as an X25519 encryption key");
        // Correct prefix, truncated key.
        let mut short = X25519_PKCS8_PREFIX.to_vec();
        short.extend_from_slice(&[0u8; X25519_KEY_LEN - 1]);
        EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &short))
            .expect_err("a truncated key must be rejected");
        // Correct length, something other than the expected prefix.
        let mut wrong_prefix = vec![0u8; X25519_PKCS8_PREFIX.len()];
        wrong_prefix.extend_from_slice(&[7u8; X25519_KEY_LEN]);
        EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &wrong_prefix))
            .expect_err("a key without the X25519 PKCS#8 prefix must be rejected");
    }

    #[test]
    fn keyring_selects_the_key_a_payload_names_and_nothing_else() {
        let current = EncryptionKeypair::generate().expect("current");
        let previous = EncryptionKeypair::generate().expect("previous");
        let current_id = current.key_id().to_string();
        let previous_id = previous.key_id().to_string();
        let keyring = EncryptionKeyring::new(current, Some(previous));

        assert_eq!(
            keyring.select(&current_id).map(EncryptionKeypair::key_id),
            Some(current_id.as_str())
        );
        assert_eq!(
            keyring.select(&previous_id).map(EncryptionKeypair::key_id),
            Some(previous_id.as_str())
        );
        assert_eq!(keyring.current_key_id(), current_id);

        // A key the instance does not hold selects nothing — the fail-closed
        // case.
        let stranger = EncryptionKeypair::generate().expect("stranger");
        assert!(keyring.select(stranger.key_id()).is_none());
        assert!(keyring.select("").is_none());

        // Before the first renewal there is no previous key to fall back to.
        let fresh = EncryptionKeypair::generate().expect("fresh");
        let fresh_id = fresh.key_id().to_string();
        let no_previous = EncryptionKeyring::new(fresh, None);
        assert!(no_previous.select(&fresh_id).is_some());
        assert!(no_previous.select(&previous_id).is_none());
    }

    /// The rotation overlap: a payload the control plane sealed to key N must
    /// still open after the instance has rotated to N+1.
    #[test]
    fn keyring_opens_a_payload_sealed_to_the_superseded_key() {
        let previous = EncryptionKeypair::generate().expect("previous");
        let previous_id = previous.key_id().to_string();
        let aad = address(&previous_id).inner_aad();
        let sealed = previous
            .recipient()
            .seal(SealLayer::Inner, b"sealed-before-the-rotation", &aad)
            .expect("seal");

        // The instance renews, so the key the payload was sealed to becomes the
        // superseded one.
        let keyring = EncryptionKeyring::new(
            EncryptionKeypair::generate().expect("current"),
            Some(previous),
        );
        assert_ne!(keyring.current_key_id(), previous_id);

        let opened = keyring
            .select(&previous_id)
            .expect("the superseded key is still held")
            .open(&sealed.enc, &sealed.ciphertext, &aad)
            .expect("open with the superseded key");
        assert_eq!(opened.as_slice(), b"sealed-before-the-rotation");
    }

    #[test]
    fn keyring_from_pkcs8_pems_restores_both_keys() {
        let current = EncryptionKeypair::generate().expect("current");
        let previous = EncryptionKeypair::generate().expect("previous");
        let current_pem = current.to_pkcs8_pem();
        let previous_pem = previous.to_pkcs8_pem();
        let keyring = EncryptionKeyring::from_pkcs8_pems(&current_pem, Some(&previous_pem))
            .expect("restore keyring");
        assert!(keyring.select(current.key_id()).is_some());
        assert!(keyring.select(previous.key_id()).is_some());

        // An unusable PEM on either side is an error, not a silently smaller
        // keyring.
        EncryptionKeyring::from_pkcs8_pems("garbage", None)
            .expect_err("an unusable current key is an error");
        EncryptionKeyring::from_pkcs8_pems(&current_pem, Some("garbage"))
            .expect_err("an unusable previous key is an error");
    }

    #[test]
    fn debug_never_leaks_the_private_key() {
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let rendered = format!("{keypair:?}");
            let raw_private = hex::encode(raw_private_key(&keypair));
            assert!(!rendered.contains(&raw_private), "must not leak the key");
            assert!(
                rendered.contains(keypair.key_id()),
                "the key id is safe to show: {rendered}"
            );
            assert!(
                rendered.contains(&format!("{suite:?}")),
                "the suite is safe to show: {rendered}"
            );
        }

        let keyring = EncryptionKeyring::new(
            EncryptionKeypair::generate_for(Suite::XWing).expect("current"),
            Some(EncryptionKeypair::generate().expect("previous")),
        );
        let rendered = format!("{keyring:?}");
        assert!(rendered.contains(keyring.current_key_id()));
        assert!(!rendered.contains(&hex::encode(raw_private_key(keyring.current()))));
    }

    #[test]
    fn generate_for_xwing_yields_fresh_full_size_keys() {
        let a = EncryptionKeypair::generate_for(Suite::XWing).expect("keygen");
        let b = EncryptionKeypair::generate_for(Suite::XWing).expect("keygen");
        for keypair in [&a, &b] {
            assert_eq!(keypair.suite(), Suite::XWing);
            assert_eq!(keypair.public_key().len(), XWING_PUBLIC_KEY_LEN);
            assert_eq!(raw_private_key(keypair).len(), XWING_PRIVATE_KEY_LEN);
            assert_eq!(keypair.key_id(), derive_key_id(keypair.public_key()));
        }
        assert_ne!(a.public_key(), b.public_key());
        assert_ne!(a.key_id(), b.key_id());
        assert_eq!(
            EncryptionKeypair::generate().expect("keygen").suite(),
            Suite::X25519
        );
    }

    #[test]
    fn an_xwing_pkcs8_pem_round_trips_the_same_recipient_key() {
        let keypair = EncryptionKeypair::generate_for(Suite::XWing).expect("keygen");
        let pem = keypair.to_pkcs8_pem();
        assert!(
            pem.starts_with("-----BEGIN PRIVATE KEY-----\n")
                && pem.ends_with("-----END PRIVATE KEY-----\n"),
            "the persisted key must be PKCS#8 PEM with LF line endings"
        );
        let der = pem::parse(pem.as_str()).expect("pem");
        assert_eq!(
            &der.contents()[..XWING_PKCS8_PREFIX.len()],
            XWING_PKCS8_PREFIX
        );
        assert_eq!(
            der.contents().len(),
            XWING_PKCS8_PREFIX.len() + XWING_PRIVATE_KEY_LEN
        );

        let restored = EncryptionKeypair::from_pkcs8_pem(&pem).expect("restore from PEM");
        assert_eq!(restored.suite(), Suite::XWing);
        assert_eq!(restored.public_key(), keypair.public_key());
        assert_eq!(restored.key_id(), keypair.key_id());

        let aad = address(keypair.key_id()).inner_aad();
        let sealed = keypair
            .recipient()
            .seal(SealLayer::Inner, b"across-a-restart", &aad)
            .expect("seal");
        let opened = restored
            .open(&sealed.enc, &sealed.ciphertext, &aad)
            .expect("open after restore");
        assert_eq!(opened.as_slice(), b"across-a-restart");
    }

    #[test]
    fn an_xwing_public_key_spki_pem_carries_the_xwing_oid_and_the_raw_key() {
        use x509_parser::prelude::FromDer;

        let keypair = EncryptionKeypair::generate_for(Suite::XWing).expect("keygen");
        let der = pem::parse(keypair.public_key_spki_pem()).expect("spki pem");
        assert_eq!(
            &der.contents()[..XWING_SPKI_PREFIX.len()],
            XWING_SPKI_PREFIX
        );

        // Parsed as a SubjectPublicKeyInfo by an independent DER parser: the
        // algorithm is id-XWing (1.3.6.1.4.1.62253.25722) with no parameters,
        // and the key is the raw 1216 bytes `key_id` is derived from.
        let (rest, spki) =
            x509_parser::x509::SubjectPublicKeyInfo::from_der(der.contents()).expect("spki der");
        assert!(rest.is_empty(), "no trailing bytes");
        assert_eq!(
            spki.algorithm.algorithm.to_id_string(),
            "1.3.6.1.4.1.62253.25722"
        );
        assert!(spki.algorithm.parameters.is_none());
        assert_eq!(spki.subject_public_key.data.as_ref(), keypair.public_key());
    }

    #[test]
    fn from_pkcs8_pem_rejects_a_malformed_xwing_private_key() {
        for len in [XWING_PRIVATE_KEY_LEN - 1, XWING_PRIVATE_KEY_LEN + 1] {
            let mut der = XWING_PKCS8_PREFIX.to_vec();
            der.extend_from_slice(&vec![7u8; len]);
            assert!(
                matches!(
                    EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &der)),
                    Err(Error::InvalidPrivateKey)
                ),
                "a {len}-byte X-Wing key must be rejected"
            );
        }
        // An X-Wing seed under the X25519 prefix is a 32-byte X25519 key, so it
        // loads, but as X25519: the algorithm identifier decides the suite, not
        // the bytes.
        let mut der = X25519_PKCS8_PREFIX.to_vec();
        der.extend_from_slice(&[7u8; XWING_PRIVATE_KEY_LEN]);
        let restored = EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &der))
            .expect("a 32-byte X25519 key");
        assert_eq!(restored.suite(), Suite::X25519);
    }

    /// A well-formed RFC 5958 key carrying an optional attribute (a PKCS#9
    /// `friendlyName`) is still refused, for both suites: the loader accepts
    /// only the encoding `to_pkcs8_pem` writes. See [`EncryptionKeypair::from_pkcs8_pem`].
    #[test]
    fn from_pkcs8_pem_accepts_only_the_encoding_it_writes() {
        // [0] { SEQUENCE { friendlyName (1.2.840.113549.1.9.20), SET { BMPString "k" } } }
        const FRIENDLY_NAME_ATTRIBUTES: [u8; 21] = [
            0xa0, 0x13, 0x30, 0x11, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09,
            0x14, 0x31, 0x04, 0x1e, 0x02, 0x00, 0x6b,
        ];
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let pem = keypair.to_pkcs8_pem();
            let mut der = pem::parse(pem.as_str()).expect("pem").into_contents();
            EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &der))
                .expect("the encoding it writes loads");

            // Append the attributes and grow the outer SEQUENCE's short-form
            // length to cover them.
            der[1] += u8::try_from(FRIENDLY_NAME_ATTRIBUTES.len()).expect("short length");
            der.extend_from_slice(&FRIENDLY_NAME_ATTRIBUTES);
            assert!(
                matches!(
                    EncryptionKeypair::from_pkcs8_pem(&encode_pem(PRIVATE_KEY_PEM_TAG, &der)),
                    Err(Error::InvalidPrivateKey)
                ),
                "{suite:?}: a key with attributes must be refused"
            );
        }
    }

    /// Every document `pem::parse` read as a key, back when it loaded keys,
    /// still loads as that key, and every one it refused is still refused:
    /// thousands of reformattings of each suite's key file, checked against
    /// `pem` 3.0.6 itself. A key file moved, edited or rewrapped since it was
    /// written cannot stop an upgraded instance from reconnecting.
    #[test]
    fn from_pkcs8_pem_reads_exactly_what_pem_parse_read() {
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let der = Zeroizing::new(
                pem::parse(keypair.to_pkcs8_pem().as_str())
                    .expect("pem")
                    .into_contents(),
            );
            let corpus = crate::encoding::reformattings(PRIVATE_KEY_PEM_TAG, &der);
            let mut loads = Vec::new();
            for (form, document) in &corpus {
                let previously = pem::parse(document.as_str()).is_ok_and(|parsed| {
                    parsed.tag() == PRIVATE_KEY_PEM_TAG && parsed.contents() == der.as_slice()
                });
                let now = EncryptionKeypair::from_pkcs8_pem(document)
                    .ok()
                    .map(|loaded| loaded.key_id() == keypair.key_id());
                assert_eq!(now, previously.then_some(true), "{suite:?}: {form}");
                assert_eq!(
                    EncryptionKeypair::suite_of_pkcs8_pem(document).ok(),
                    previously.then_some(suite),
                    "{suite:?}: {form}: suite_of_pkcs8_pem reads what from_pkcs8_pem reads"
                );
                if previously {
                    loads.push(form.as_str());
                }
            }
            // Neither reader takes everything, or nothing; and the forms a
            // strict RFC 7468 reader refuses are among those that load.
            assert!(
                loads.len() > corpus.len() / 2 && loads.len() < corpus.len(),
                "{suite:?}: {} of {} load",
                loads.len(),
                corpus.len()
            );
            for form in [
                "LF at width 60, nothing before, nothing after",
                "LF at width 2, nothing before, nothing after",
                "CR at width 64, text and CR before, nothing after",
                "a space at width 64, nothing before, nothing after",
                "LF at width 64, text before on its line, a second document after",
                "a header block",
                "a no-break space inside the body",
            ] {
                assert!(loads.contains(&form), "{suite:?}: {form} loads");
            }
        }
    }

    /// The X-Wing suite against a known answer from outside this crate and
    /// outside the `x-wing` crate: draft-ietf-hpke-pq's reference vector for
    /// exactly this suite, X-Wing with HKDF-SHA256 and ChaCha20-Poly1305
    /// (`testdata/hpke_pq_xwing_vector.json` says where it comes from). The
    /// draft-vector tests drive `x-wing` directly; this one goes through the
    /// crate's own key loader and its own `open_with`, so it also pins how
    /// `hpke` feeds X-Wing's shared secret into the key schedule. The vector's
    /// `info` stands in for the crate's, which only this crate uses.
    #[test]
    fn the_xwing_suite_opens_the_hpke_pq_reference_vector() {
        let file: serde_json::Value =
            serde_json::from_str(include_str!("../testdata/hpke_pq_xwing_vector.json"))
                .expect("vector json");
        let vector = &file["vector"];
        let hex_field =
            |name: &str| hex::decode(vector[name].as_str().expect("hex field")).expect("hex");
        let suite = Suite::XWing;
        assert_eq!(vector["mode"], 0, "base mode");
        assert_eq!(vector["kem_id"], suite.kem_id());
        assert_eq!(vector["kdf_id"], suite.kdf_id());
        assert_eq!(vector["aead_id"], suite.aead_id());

        let keypair = EncryptionKeypair::from_private_key_bytes_for(suite, &hex_field("skRm"))
            .expect("skRm is an X-Wing seed");
        assert_eq!(keypair.public_key(), hex_field("pkRm").as_slice());
        let PrivateKey::XWing(private_key) = &keypair.private_key else {
            panic!("an X-Wing keypair holds an X-Wing key");
        };

        // A single-shot open is sequence number 0: the vector's first encryption.
        let first = &vector["encryptions"][0];
        let field = |name: &str| hex::decode(first[name].as_str().expect("hex")).expect("hex");
        assert_eq!(
            field("nonce"),
            hex_field("base_nonce"),
            "the first encryption"
        );
        let opened = open_with::<XWingKem>(
            private_key,
            &hex_field("info"),
            &hex_field("enc"),
            &field("ct"),
            &field("aad"),
        )
        .expect("the reference ciphertext opens");
        assert_eq!(opened.as_slice(), field("pt").as_slice());

        // And a wrong `info` does not: the label is bound into the key schedule.
        assert!(matches!(
            open_with::<XWingKem>(
                private_key,
                suite.info(),
                &hex_field("enc"),
                &field("ct"),
                &field("aad"),
            ),
            Err(Error::Open)
        ));
    }

    /// `suite_of_pkcs8_pem` loads no key, in either suite; `from_pkcs8_pem`,
    /// the control, loads exactly one. A suite read that loaded the key would
    /// leave on the stack what loading does there, which the heap scan in
    /// `tests/heap_residue.rs` cannot see.
    #[test]
    fn reading_the_suite_loads_no_key() {
        let loaded = EncryptionKeypair::private_keys_constructed_on_this_thread;
        for suite in Suite::ALL {
            let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
            let pem = keypair.to_pkcs8_pem();

            let before = loaded();
            assert_eq!(
                EncryptionKeypair::suite_of_pkcs8_pem(&pem).ok(),
                Some(suite)
            );
            assert_eq!(
                loaded(),
                before,
                "{suite:?}: reading the suite loaded a key"
            );

            let imported = EncryptionKeypair::from_pkcs8_pem(&pem).expect("the key loads");
            assert_eq!(imported.key_id(), keypair.key_id());
            assert_eq!(loaded(), before + 1, "{suite:?}: an import loads one key");
        }
    }

    #[test]
    fn from_private_key_bytes_for_xwing_takes_exactly_a_seed() {
        for len in [
            0,
            XWING_PRIVATE_KEY_LEN - 1,
            XWING_PRIVATE_KEY_LEN + 1,
            2400,
        ] {
            assert!(
                matches!(
                    EncryptionKeypair::from_private_key_bytes_for(Suite::XWing, &vec![1u8; len]),
                    Err(Error::InvalidPrivateKey)
                ),
                "a {len}-byte X-Wing private key must be rejected"
            );
        }
        let seed = [9u8; XWING_PRIVATE_KEY_LEN];
        let a = EncryptionKeypair::from_private_key_bytes_for(Suite::XWing, &seed).expect("seed");
        let b = EncryptionKeypair::from_private_key_bytes_for(Suite::XWing, &seed).expect("seed");
        assert_eq!(a.public_key(), b.public_key(), "the seed is the whole key");
    }

    /// The migration: an instance enrolled with an X25519 key renews onto an
    /// X-Wing one. A payload sealed to the superseded X25519 key in the overlap
    /// still opens, and one sealed to the new key opens too.
    #[test]
    fn a_keyring_spanning_both_suites_opens_a_payload_for_either() {
        let previous = EncryptionKeypair::generate().expect("previous");
        let current = EncryptionKeypair::generate_for(Suite::XWing).expect("current");
        let keyring = EncryptionKeyring::from_pkcs8_pems(
            &current.to_pkcs8_pem(),
            Some(&previous.to_pkcs8_pem()),
        )
        .expect("restore a mixed keyring");
        assert_eq!(keyring.current().suite(), Suite::XWing);

        for (sealer, payload) in [
            (&previous, b"sealed-to-the-x25519-key".as_slice()),
            (&current, b"sealed-to-the-xwing-key".as_slice()),
        ] {
            let aad = address(sealer.key_id()).inner_aad();
            let sealed = sealer
                .recipient()
                .seal(SealLayer::Inner, payload, &aad)
                .expect("seal");
            let opened = keyring
                .select(sealer.key_id())
                .expect("the keyring holds the key the payload names")
                .open(&sealed.enc, &sealed.ciphertext, &aad)
                .expect("open");
            assert_eq!(opened.as_slice(), payload);
        }
    }

    /// An encapsulation from one suite is refused by a key of the other. Both
    /// fail as the causeless `Open`.
    #[test]
    fn an_encapsulation_from_the_other_suite_does_not_open() {
        let x25519 = EncryptionKeypair::generate().expect("x25519");
        let xwing = EncryptionKeypair::generate_for(Suite::XWing).expect("xwing");
        let to_x25519 = x25519
            .recipient()
            .seal(SealLayer::Inner, b"payload", b"aad")
            .expect("seal");
        let to_xwing = xwing
            .recipient()
            .seal(SealLayer::Inner, b"payload", b"aad")
            .expect("seal");
        assert!(matches!(
            xwing.open(&to_x25519.enc, &to_x25519.ciphertext, b"aad"),
            Err(Error::Open)
        ));
        assert!(matches!(
            x25519.open(&to_xwing.enc, &to_xwing.ciphertext, b"aad"),
            Err(Error::Open)
        ));
    }
}
