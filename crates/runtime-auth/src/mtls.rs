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

//! mTLS-derived auth principals and channel identity.
//!
//! Two types live here:
//!
//! - [`MtlsPrincipal`] implements [`AuthPrincipal`] and is set on the
//!   request's [`AuthRequestContext`] **only** in mTLS-as-identity
//!   mode (the [`IdentitySource`] computed at startup is `Channel`).
//!   When the principal is set, the existing
//!   [`crate::layer::http::AuthMiddleware`] /
//!   [`crate::layer::flight::BasicAuthMiddleware`] short-circuits
//!   without invoking the underlying credential verifier (API-key
//!   validator).
//!
//! - [`ChannelIdentity`] is **always** populated when a verified peer
//!   cert was presented, regardless of mode. It lives on the request
//!   extensions for audit / task-history use; it never participates
//!   in authorization. In mTLS-as-channel mode it identifies the
//!   calling service while the auth principal identifies the human
//!   end-user.

use std::borrow::Cow;

use sha2::{Digest, Sha256};
use x509_certificate::X509Certificate;
use x509_parser::{
    certificate::X509Certificate as ParsedCertificate, oid_registry::OID_X509_EXT_SUBJECT_ALT_NAME,
};

use crate::AuthPrincipal;

/// Where the request's auth principal comes from. Computed once at
/// startup from `runtime.auth` and `runtime.tls.client_auth`, then
/// threaded into the HTTP and Flight middleware stacks.
///
/// The selection is deliberately done at startup (not per-request) so
/// the middleware ordering — does the mTLS layer set a principal that
/// the auth layer should respect, or does the auth layer set the only
/// principal? — is invariant for the process lifetime. Operators
/// flipping this require a restart, which matches how `runtime.auth`
/// and `client_auth` are themselves immutable for a given process.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Default)]
pub enum IdentitySource {
    /// No auth configured. Every request runs as the existing
    /// anonymous principal (`stable_id` returns `None`, `groups` empty).
    /// Reads work; writes are rejected by existing `groups()` checks.
    /// This is the out-of-the-box default and the only mode in which
    /// `spiced` runs without authentication.
    #[default]
    Anonymous,
    /// The TLS client cert is the auth principal. Selected when
    /// `runtime.auth` is unconfigured and `runtime.tls.client_auth` is
    /// `required`. The mTLS layer sets [`MtlsPrincipal`] on the request
    /// context; the auth layer's short-circuit fires and never calls
    /// the API-key verifier (which isn't configured anyway).
    /// "mTLS-as-identity" mode.
    Channel,
    /// The configured `runtime.auth` mechanism (API key today, OIDC
    /// later) is the auth principal. mTLS, if enabled, only protects
    /// the channel and contributes a [`ChannelIdentity`] to the
    /// request extensions for audit. "mTLS-as-channel" mode.
    RuntimeAuth,
}

/// Identity of the peer at the TLS layer. Always populated when the
/// per-protocol mTLS layer saw a verified peer cert, regardless of
/// [`IdentitySource`].
///
/// Independent of the auth principal: in mTLS-as-channel mode,
/// `ChannelIdentity` and `auth_principal` describe two different
/// actors (the calling service and the end user, respectively).
///
/// Cloning is cheap (small struct, owned strings) and safe to share
/// across threads.
#[derive(Debug, Clone)]
pub struct ChannelIdentity {
    /// The X.509 Subject DN, e.g. `CN=client-1`. Empty string when
    /// the cert leaf has no Subject (degenerate setup).
    pub identity: String,
    /// The X.509 Subject DN. Mirrors [`Self::identity`] today; kept
    /// as a separate field so the audit / task-history surface can
    /// rely on a stable "raw subject" slot independent of any
    /// future identity-promotion logic.
    pub subject_dn: String,
    /// SHA-256 of the leaf cert DER. Useful for audit ("which exact
    /// cert was used?") and as a last-resort cache namespace
    /// fallback.
    pub cert_fingerprint: [u8; 32],
}

/// The mTLS-as-identity auth principal. Set on the request's
/// [`AuthRequestContext`] **only** when the configured
/// [`IdentitySource`] is [`IdentitySource::Channel`] AND a verified
/// peer cert was presented.
///
/// Inert on the wire — never serialised, never logged in full
/// (`stable_id` carries only digests).
#[derive(Debug, Clone)]
pub struct MtlsPrincipal {
    /// The X.509 Subject DN (e.g. `CN=client-1`). Used for
    /// [`AuthPrincipal::username`].
    pub identity: String,
    /// X.509 Subject DN, rendered for display. Empty string for
    /// cert-Subject-less leaves.
    pub subject_dn: String,
    /// SHA-256 over what names the client and survives a renewal by the
    /// same CA: the public key of the CA certificate that signed the leaf,
    /// and the DER of the leaf's issuer name, subject name and subject
    /// alternative names, each labelled and length-prefixed. The basis
    /// for [`AuthPrincipal::stable_id`]. `None` when the leaf has no
    /// subject, or when no CA certificate known to the listener verifies
    /// the leaf's signature.
    pub identity_digest: Option<[u8; 32]>,
    /// SHA-256 of the leaf cert DER. The basis for `stable_id` when
    /// [`Self::identity_digest`] is `None`.
    pub cert_fingerprint: [u8; 32],
}

/// Always-`read_write` ACL group set returned by [`MtlsPrincipal`].
/// Matches the "verified mTLS principal" baseline: every cert that
/// passes verification is treated as a fully-trusted writer.
/// Per-cert group mapping is an out-of-scope follow-up.
const MTLS_GROUPS: &[&str] = &["read_write"];

impl AuthPrincipal for MtlsPrincipal {
    fn username(&self) -> &str {
        &self.identity
    }

    fn groups(&self) -> &[&str] {
        MTLS_GROUPS
    }

    /// Stable opaque id for cache-namespacing. **Must be stable
    /// across cert rotation for the same identity** — see the
    /// [`AuthPrincipal::stable_id`] contract.
    ///
    /// The id scopes what the caller owns (its async and active
    /// queries) and its results cache, so two clients must never share
    /// one. A Subject DN alone does not name a client uniquely: every
    /// CA in the client CA bundle names its own subjects, two CAs may
    /// carry the same name, and a rendered DN drops attributes.
    ///
    /// Resolution order:
    ///
    /// 1. [`Self::identity_digest`] → `mtls:id:<64-hex>`. Bound to the
    ///    key of the CA that signed the certificate and to the exact
    ///    DER of its names, so it is stable across renewal by the same
    ///    CA key for the same subject and names, and distinct for any
    ///    certificate another CA key signed.
    /// 2. Fingerprint fallback → `mtls:fp:<32-hex>`. Hit when the cert
    ///    has no Subject DN, or its signer is not among the CA
    ///    certificates the listener knows (for example a CA removed by a
    ///    reload after the handshake). Unique to the one certificate, so
    ///    the scope does not survive its rotation.
    ///
    /// Two distinct prefixes (`mtls:id:`, `mtls:fp:`) so the
    /// namespace can never accidentally collide across the two
    /// resolution paths.
    fn stable_id(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Owned(match &self.identity_digest {
            Some(digest) => prefixed_hex("mtls:id:", digest),
            None => prefixed_hex("mtls:fp:", &self.cert_fingerprint[..16]),
        }))
    }
}

/// `prefix` followed by the lowercase hex of `bytes`.
fn prefixed_hex(prefix: &str, bytes: &[u8]) -> String {
    let mut id = String::with_capacity(prefix.len() + bytes.len() * 2);
    id.push_str(prefix);
    for byte in bytes {
        id.push(HEX[usize::from(byte >> 4)] as char);
        id.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    id
}

/// SHA-256 over what names the client of `leaf`: the public key of the
/// certificate among `issuer_candidates` that signed it, and the DER of
/// the leaf's issuer name, subject name and subject alternative name
/// extensions. Each field is labelled and length-prefixed, so no two
/// different field values hash the same input. The names are hashed as
/// encoded, not as rendered, because a rendering drops attributes (`DC`,
/// `UID`, `emailAddress`, ...).
///
/// `None` when the leaf has no subject or no candidate's key verifies
/// the leaf's signature.
fn identity_digest<'a>(
    leaf: &ParsedCertificate<'_>,
    issuer_candidates: impl IntoIterator<Item = &'a [u8]>,
) -> Option<[u8; 32]> {
    leaf.subject().iter().next()?;
    let issuer_key = issuer_public_key(leaf, issuer_candidates)?;
    let mut hasher = Sha256::new();
    hash_field(&mut hasher, b"issuer_key", &issuer_key);
    hash_field(&mut hasher, b"issuer", leaf.issuer().as_raw());
    hash_field(&mut hasher, b"subject", leaf.subject().as_raw());
    for extension in leaf.extensions() {
        if extension.oid == OID_X509_EXT_SUBJECT_ALT_NAME {
            hash_field(&mut hasher, b"san", extension.value);
        }
    }
    Some(hasher.finalize().into())
}

/// DER `SubjectPublicKeyInfo` of the certificate among `candidates` that
/// signed `leaf`: its subject is the leaf's issuer name and its key
/// verifies the leaf's signature. A name alone is not enough, since two
/// trusted CAs may share one, and any trusted CA can issue an
/// intermediate with another CA's name; only the signing key cannot be
/// borrowed.
fn issuer_public_key<'a>(
    leaf: &ParsedCertificate<'_>,
    candidates: impl IntoIterator<Item = &'a [u8]>,
) -> Option<Vec<u8>> {
    let issuer = leaf.issuer().as_raw();
    candidates.into_iter().find_map(|der| {
        let (_, candidate) = x509_parser::parse_x509_certificate(der).ok()?;
        let key = candidate.public_key();
        (candidate.subject().as_raw() == issuer && leaf.verify_signature(Some(key)).is_ok())
            .then(|| key.raw.to_vec())
    })
}

fn hash_field(hasher: &mut Sha256, label: &[u8], value: &[u8]) {
    hasher.update(label);
    hasher.update((value.len() as u64).to_le_bytes());
    hasher.update(value);
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// The display identity, display Subject DN and fingerprint of a leaf
/// cert.
fn display_identity(leaf_der: &[u8]) -> Option<(String, String, [u8; 32])> {
    let cert_fingerprint: [u8; 32] = Sha256::digest(leaf_der).into();
    let cert = X509Certificate::from_der(leaf_der).ok()?;
    // `user_friendly_str()` renders a readable subject (e.g.
    // `CN=client-1`) for display only: it drops attributes, so it never
    // decides identity. Cert leaves with an empty subject are
    // represented as the empty string.
    let subject_dn = cert.subject_name().user_friendly_str().unwrap_or_default();
    // The identity is the Subject DN, falling back to a
    // fingerprint-prefixed sentinel when the subject is empty.
    let identity = if subject_dn.is_empty() {
        prefixed_hex("mtls:fp:", &cert_fingerprint[..16])
    } else {
        subject_dn.clone()
    };
    Some((identity, subject_dn, cert_fingerprint))
}

/// Build an [`MtlsPrincipal`] from the DER bytes of a verified peer
/// cert.
///
/// `issuer_candidates` are the DER certificates that may have signed the
/// leaf: the intermediates the client presented and the CA certificates
/// the listener trusts. The principal's stable id is bound to the one
/// whose key verifies the leaf's signature; when none does, the id falls
/// back to the leaf fingerprint.
///
/// **The cert MUST already have been verified** by rustls's
/// [`rustls::server::danger::ClientCertVerifier`] — this function does
/// not re-validate the chain; it only identifies the leaf's signer.
///
/// Returns `None` only when the leaf DER itself is unparseable, which
/// would be a rustls bug — we still return `None` rather than
/// panicking so a malformed-but-verified cert can't crash the server.
#[must_use]
pub fn principal_from_cert<'a>(
    leaf_der: &[u8],
    issuer_candidates: impl IntoIterator<Item = &'a [u8]>,
) -> Option<MtlsPrincipal> {
    let (identity, subject_dn, cert_fingerprint) = display_identity(leaf_der)?;
    let identity_digest = x509_parser::parse_x509_certificate(leaf_der)
        .ok()
        .and_then(|(_, leaf)| identity_digest(&leaf, issuer_candidates));

    Some(MtlsPrincipal {
        identity,
        subject_dn,
        identity_digest,
        cert_fingerprint,
    })
}

/// Companion to [`principal_from_cert`] that returns the
/// [`ChannelIdentity`] (always-on audit identity, regardless of
/// [`IdentitySource`]).
#[must_use]
pub fn channel_identity_from_cert(leaf_der: &[u8]) -> Option<ChannelIdentity> {
    let (identity, subject_dn, cert_fingerprint) = display_identity(leaf_der)?;
    Some(ChannelIdentity {
        identity,
        subject_dn,
        cert_fingerprint,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Three client certificates with the Subject DN `CN=client` and no
    // subject alternative names: `A1` and `A2` (a renewal, with a new
    // key) issued by `CN=Spice test client CA a`, `B1` issued by
    // `CN=Spice test client CA b`.
    const CLIENT_A1: &str = "-----BEGIN CERTIFICATE-----
MIIBjDCCATKgAwIBAgIUW95VHpSwMnXNoxjejK85ZHplH9UwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWU3BpY2UgdGVzdCBjbGllbnQgQ0EgYTAgFw0yNjEyMjIxMDUx
NDhaGA8yMTI2MTEyODEwNTE0OFowETEPMA0GA1UEAwwGY2xpZW50MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEyO73raHZ3JOKen7fcqVti416COq0Mc27RvPu5scH
AAx4R6sDv/BhhGFwT5NWe59GCkDBWfwAg1veNDvNTXfpwaNWMFQwDAYDVR0TAQH/
BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwIwHwYDVR0j
BBgwFoAUScdc7yOSSd5J271//DC6ld7J3zAwCgYIKoZIzj0EAwIDSAAwRQIgQOuH
h7wartfNACZ/E98r0x1WvxTQQeIqrvcNcfMy1NUCIQCsSnaHXOcfSn2eQ3GywUc/
gPREtey5OZS0unuDSWbbug==
-----END CERTIFICATE-----";
    const CLIENT_A2: &str = "-----BEGIN CERTIFICATE-----
MIIBjTCCATKgAwIBAgIUW95VHpSwMnXNoxjejK85ZHplH9YwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWU3BpY2UgdGVzdCBjbGllbnQgQ0EgYTAgFw0yNjEyMjIxMDUx
NDhaGA8yMTI2MTEyODEwNTE0OFowETEPMA0GA1UEAwwGY2xpZW50MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAElmzi2ycCVN1IAvFGe6VE+BeqQHTRdzXkj8zk6iH3
351mczcfX8a7h6Y+RK5ZT4dEbPSejZEVpq1/lxmgde5epqNWMFQwDAYDVR0TAQH/
BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwIwHwYDVR0j
BBgwFoAUScdc7yOSSd5J271//DC6ld7J3zAwCgYIKoZIzj0EAwIDSQAwRgIhAKLn
9YCbErBcs80P/qmV5Xty2J5ANk9KxHg/U7ho7qhlAiEAxNI/MDG/V808nQOKFVsg
++d5q+dZAa1jRve4fEe+dkU=
-----END CERTIFICATE-----";
    const CLIENT_B1: &str = "-----BEGIN CERTIFICATE-----
MIIBjDCCATKgAwIBAgIUbt/IjwLa7V9g9gntYefDFLzkupYwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWU3BpY2UgdGVzdCBjbGllbnQgQ0EgYjAgFw0yNjEyMjIxMDUx
NDhaGA8yMTI2MTEyODEwNTE0OFowETEPMA0GA1UEAwwGY2xpZW50MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEXpPhMKfWqoWLWfRTC+CwMr6aRVZwDJB95FgL2ZN3
WdyvAZtcoE/HKHWdqBBtWw4W6NpXOKhHsKcMRD/JKCcWtqNWMFQwDAYDVR0TAQH/
BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwIwHwYDVR0j
BBgwFoAU6hXLl8RUaVPw5PsAKGKCZi9hCK0wCgYIKoZIzj0EAwIDSAAwRQIgScFN
VEDQrpx8godIoxZViFGr8cluns6x9o+nSinvv+sCIQCIWE/xMu5UUz3pHeWYmHqz
UzrVWEFa0rtOlVYTEd8Uqg==
-----END CERTIFICATE-----";

    /// The client CAs used by the identity tests: `CN=Spice test client CA a`
    /// and `b`, two CAs named `CN=kubernetes` with different keys
    /// (`k1`, `k2`), two `CN=Issuing CA` CAs that differ only in `DC`
    /// (`d1`, `d2`), and `CN=Spice test client CA n`.
    const CLIENT_CAS: &str = include_str!("../../../test/tls/client_cas_same_subject.pem");

    /// Client certificates, in order: `CN=client` from `k1`, its renewal
    /// with a new key, `CN=client` from `k2`; `CN=svc` from `d1` and from
    /// `d2`; from CA `n`, `UID=alice,O=Acme`, `UID=bob,O=Acme`,
    /// `CN=user,emailAddress=alice@acme.test` and
    /// `CN=user,emailAddress=bob@acme.test`.
    const CLIENT_CERTS: &str = include_str!("../../../test/tls/client_certs_same_subject.pem");

    fn der(pem: &str) -> Vec<u8> {
        x509_certificate::CapturedX509Certificate::from_pem(pem)
            .expect("test certificate PEM parses")
            .constructed_data()
            .to_vec()
    }

    fn ders(pem: &str) -> Vec<Vec<u8>> {
        x509_certificate::CapturedX509Certificate::from_pem_multiple(pem)
            .expect("test certificate bundle parses")
            .iter()
            .map(|cert| cert.constructed_data().to_vec())
            .collect()
    }

    /// The principal of `leaf_der`, with every test client CA as a
    /// candidate issuer.
    fn principal_der(leaf_der: &[u8]) -> MtlsPrincipal {
        let anchors = ders(CLIENT_CAS);
        assert_eq!(anchors.len(), 7, "the test client CA bundle");
        principal_from_cert(leaf_der, anchors.iter().map(Vec::as_slice))
            .expect("test certificate DER parses")
    }

    fn principal(pem: &str) -> MtlsPrincipal {
        principal_der(&der(pem))
    }

    fn stable_id(principal: &MtlsPrincipal) -> String {
        principal
            .stable_id()
            .expect("stable_id is always Some for an MtlsPrincipal")
            .into_owned()
    }

    fn issuer_bound_id(principal: &MtlsPrincipal) -> String {
        let id = stable_id(principal);
        assert!(id.starts_with("mtls:id:"), "{id}");
        id
    }

    /// A certificate with a Subject DN is identified by its issuer,
    /// subject and names: `mtls:id:` and 64 hex digits.
    #[test]
    fn stable_id_uses_issuer_and_subject() {
        let p = principal(CLIENT_A1);
        assert_eq!(p.subject_dn, "CN=client");
        assert_eq!(p.username(), "CN=client");
        assert_eq!(p.groups(), &["read_write"]);
        let id = stable_id(&p);
        let digest = id
            .strip_prefix("mtls:id:")
            .expect("stable_id of a certificate with a subject starts with mtls:id:");
        assert_eq!(digest.len(), 64, "{id}");
        assert!(
            digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "{id}"
        );
        assert!(!id.contains("client"), "{id}");
    }

    /// A certificate renewed by the same CA for the same subject, with a
    /// new key, MUST produce the same `stable_id`, so the client keeps
    /// what it owns and its results cache.
    #[test]
    fn stable_id_survives_cert_rotation() {
        let before = principal(CLIENT_A1);
        let after = principal(CLIENT_A2);
        assert_ne!(before.cert_fingerprint, after.cert_fingerprint);
        assert_eq!(issuer_bound_id(&before), issuer_bound_id(&after));

        let certs = ders(CLIENT_CERTS);
        let k1 = principal_der(&certs[0]);
        let k1_renewed = principal_der(&certs[1]);
        assert_ne!(k1.cert_fingerprint, k1_renewed.cert_fingerprint);
        assert_eq!(issuer_bound_id(&k1), issuer_bound_id(&k1_renewed));
    }

    /// The same Subject DN from another trusted CA is another client:
    /// it MUST NOT share the first client's `stable_id`, which scopes
    /// the async and active queries it owns and its results cache.
    #[test]
    fn stable_id_differs_for_same_subject_from_other_issuer() {
        let a = principal(CLIENT_A1);
        let b = principal(CLIENT_B1);
        assert_eq!(a.subject_dn, b.subject_dn);
        assert_ne!(issuer_bound_id(&a), issuer_bound_id(&b));
    }

    /// Certificates that differ only where a rendered DN cannot show it
    /// name different clients: the same subject from two CAs that share
    /// one name but not a key, the same subject from issuers that differ
    /// only in `DC`, and subjects of one CA that differ only in `UID` or
    /// `emailAddress`. Each pair MUST get two `stable_id`s.
    #[test]
    fn stable_id_differs_where_the_rendered_names_collide() {
        let certs: Vec<MtlsPrincipal> = ders(CLIENT_CERTS)
            .iter()
            .map(|der| principal_der(der))
            .collect();
        assert_eq!(certs.len(), 9, "the test client certificates");
        for (first, second, what) in [
            (
                0,
                2,
                "same subject, CAs named CN=kubernetes with different keys",
            ),
            (3, 4, "same subject, issuers that differ only in DC"),
            (5, 6, "same CA, subjects that differ only in UID"),
            (7, 8, "same CA, subjects that differ only in emailAddress"),
        ] {
            let (first, second) = (&certs[first], &certs[second]);
            assert_eq!(first.subject_dn, second.subject_dn, "{what}");
            assert_ne!(issuer_bound_id(first), issuer_bound_id(second), "{what}");
        }
    }

    /// A certificate whose signer is not among the candidate issuers
    /// (here, none) is identified by its own fingerprint, never by its
    /// names alone.
    #[test]
    fn stable_id_without_a_known_signer_is_the_fingerprint() {
        let a1 = der(CLIENT_A1);
        let unknown =
            principal_from_cert(&a1, std::iter::empty()).expect("test certificate DER parses");
        assert_eq!(unknown.identity_digest, None);
        assert_eq!(
            stable_id(&unknown),
            prefixed_hex("mtls:fp:", &unknown.cert_fingerprint[..16])
        );

        // A CA with the leaf's issuer name but another key is not its
        // signer: `CN=client` from `k2` against `k1` alone.
        let certs = ders(CLIENT_CERTS);
        let k1 = ders(CLIENT_CAS)
            .into_iter()
            .nth(2)
            .expect("the bundle holds k1");
        let from_k2 =
            principal_from_cert(&certs[2], [k1.as_slice()]).expect("test certificate DER parses");
        assert_eq!(from_k2.identity_digest, None);
    }

    /// Empty Subject → fingerprint fallback. Cache will invalidate
    /// on rotation in this case (acceptable trade-off for a
    /// degenerate operator setup).
    #[test]
    fn stable_id_falls_back_to_fingerprint() {
        let p = MtlsPrincipal {
            identity: "mtls:fp:0011223344556677".to_string(),
            subject_dn: String::new(),
            identity_digest: None,
            cert_fingerprint: [
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
        };
        assert_eq!(
            p.stable_id()
                .expect("stable_id is always Some for an MtlsPrincipal"),
            "mtls:fp:00112233445566778899aabbccddeeff"
        );
    }
}
