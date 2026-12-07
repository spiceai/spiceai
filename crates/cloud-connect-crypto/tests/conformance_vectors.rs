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

//! Guards the committed conformance artifact.
//!
//! `testdata/conformance_vectors.json` is what implementations in other
//! languages assert against, so it has to keep saying what this crate does. The
//! first test below fails whenever the two drift; the others read the file the
//! way a consumer that has never seen this crate would, and rebuild the
//! expected bytes from the documented rules alone.

use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use cloud_connect_crypto::vectors::{ConformanceSuite, conformance_suite_json};
use sha2::{Digest as _, Sha256};

/// The X25519 public key RFC 7748 section 6.1 gives for Alice's private key,
/// which is the private key of the X25519 key encoding vector.
const RFC_7748_ALICE_PUBLIC_KEY_HEX: &str =
    "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";

/// Set to any value to rewrite the committed artifact from the generator.
const UPDATE_ENV: &str = "UPDATE_CLOUD_CONNECT_VECTORS";

fn vectors_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/conformance_vectors.json")
}

/// Whether this run is regenerating the artifact rather than checking it.
fn regenerating() -> bool {
    std::env::var_os(UPDATE_ENV).is_some()
}

/// The artifact as a consumer reads it. On a regeneration run the first test
/// is rewriting the file, so this reads what the generator produced rather
/// than racing it.
fn artifact() -> ConformanceSuite {
    let json = if regenerating() {
        conformance_suite_json().expect("build the conformance suite")
    } else {
        std::fs::read_to_string(vectors_path()).expect("read the committed conformance artifact")
    };
    serde_json::from_str(&json).expect("parse the artifact")
}

#[test]
fn the_committed_artifact_matches_the_generator() {
    let path = vectors_path();
    let generated = conformance_suite_json().expect("build the conformance suite");

    if regenerating() {
        std::fs::write(&path, &generated).expect("rewrite the committed conformance artifact");
    }

    let committed =
        std::fs::read_to_string(&path).expect("read the committed conformance artifact");
    assert_eq!(
        committed,
        generated,
        "{} is stale. If the change to the contract is intended, regenerate it with \
         `{UPDATE_ENV}=1 cargo test -p cloud-connect-crypto` and land the same change in every \
         other implementation in the same review — a vector moving on its own means one side \
         will stop being able to open the other's payloads.",
        path.display()
    );
}

/// Rebuilds every AAD from the committed `canonical` components using nothing
/// but the documented rule — NUL-joined UTF-8, no trailing separator — the way
/// an implementation reading this file for the first time would.
///
/// The point is independence: [`conformance_suite_json`] and the crate's own
/// AAD builder are the same code, so comparing them to each other cannot catch
/// a rule that is wrong in both. This can.
#[test]
fn the_committed_aads_are_reproducible_from_the_rule_alone() {
    let suite = artifact();

    let separator = hex::decode(&suite.canonicalization.separator_hex).expect("separator hex");
    let join = |parts: &[&str]| -> String {
        let mut bytes: Vec<u8> = Vec::new();
        for (i, part) in parts.iter().enumerate() {
            if i > 0 {
                bytes.extend_from_slice(&separator);
            }
            bytes.extend_from_slice(part.as_bytes());
        }
        hex::encode(bytes)
    };

    for vector in &suite.aad {
        let c = &vector.canonical;
        assert_eq!(
            join(&[&c.external_id, &c.namespace, &c.secret_name, &c.key_id]),
            vector.inner_aad_hex,
            "inner AAD is not reproducible from the rule in {}",
            vector.name
        );
        assert_eq!(
            join(&[
                &c.external_id,
                &c.namespace,
                &c.secret_name,
                &c.key_id,
                &c.command_id
            ]),
            vector.outer_aad_hex,
            "outer AAD is not reproducible from the rule in {}",
            vector.name
        );

        // The trimmed components must already be canonical; the verbatim ones
        // must be untouched.
        assert_eq!(c.namespace, c.namespace.trim(), "{}", vector.name);
        assert_eq!(c.secret_name, c.secret_name.trim(), "{}", vector.name);
        assert_eq!(c.external_id, vector.input.external_id, "{}", vector.name);
        assert_eq!(c.key_id, vector.input.key_id, "{}", vector.name);
        assert_eq!(c.command_id, vector.input.command_id, "{}", vector.name);
    }

    assert!(
        !suite.aad.is_empty() && !suite.rejected.is_empty() && !suite.key_id.is_empty(),
        "the artifact must carry vectors in all three sections"
    );
}

/// PEM as both suites write it: base64 in 64-column lines, LF line endings,
/// a trailing newline.
fn pem(tag: &str, der: &[u8]) -> String {
    let body = BASE64.encode(der);
    let lines: Vec<String> = body
        .as_bytes()
        .chunks(64)
        .map(|line| String::from_utf8_lossy(line).into_owned())
        .collect();
    format!(
        "-----BEGIN {tag}-----\n{}\n-----END {tag}-----\n",
        lines.join("\n")
    )
}

/// Rebuilds every key encoding from the committed suite parameters using only
/// the documented layout: the suite's fixed DER prefix followed by the raw
/// key, armored as PEM, and the `key_id` as the first eight bytes of SHA-256
/// over the raw public key, in lowercase hex.
///
/// Two of the expected values come from outside this crate entirely: the
/// X25519 public key is RFC 7748's, and the X-Wing documents are the X-Wing
/// draft's Appendix D.
#[test]
fn the_committed_key_encodings_are_reproducible_from_the_layout_alone() {
    let suite = artifact();
    let names: Vec<&str> = suite.suites.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["x25519", "xwing"], "both suites, in a stable order");

    for vector in &suite.key_encodings {
        let parameters = suite
            .suites
            .iter()
            .find(|parameters| parameters.name == vector.suite)
            .unwrap_or_else(|| panic!("{}: no suite named {}", vector.name, vector.suite));
        let public_key = hex::decode(&vector.public_key_hex).expect("public key hex");
        let private_key = hex::decode(&vector.private_key_hex).expect("private key hex");
        assert_eq!(
            public_key.len(),
            parameters.public_key_len,
            "{}",
            vector.name
        );
        assert_eq!(
            private_key.len(),
            parameters.private_key_len,
            "{}",
            vector.name
        );

        let spki_prefix = hex::decode(&parameters.spki_der_prefix_hex).expect("SPKI prefix hex");
        let pkcs8_prefix =
            hex::decode(&parameters.pkcs8_der_prefix_hex).expect("PKCS#8 prefix hex");
        assert_eq!(
            pem("PUBLIC KEY", &[spki_prefix, public_key.clone()].concat()),
            vector.public_key_spki_pem,
            "{}: SPKI",
            vector.name
        );
        assert_eq!(
            pem("PRIVATE KEY", &[pkcs8_prefix, private_key].concat()),
            vector.private_key_pkcs8_pem,
            "{}: PKCS#8",
            vector.name
        );
        assert_eq!(
            hex::encode(&Sha256::digest(&public_key)[..8]),
            vector.key_id,
            "{}: key_id",
            vector.name
        );
    }

    let by_suite = |name: &str| {
        suite
            .key_encodings
            .iter()
            .find(|vector| vector.suite == name)
            .unwrap_or_else(|| panic!("no key encoding vector for {name}"))
    };
    assert_eq!(
        by_suite("x25519").public_key_hex,
        RFC_7748_ALICE_PUBLIC_KEY_HEX
    );

    let draft: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/xwing_draft11_vectors.json"),
        )
        .expect("read the X-Wing draft vectors"),
    )
    .expect("parse the X-Wing draft vectors");
    let xwing = by_suite("xwing");
    assert_eq!(
        xwing.private_key_pkcs8_pem,
        draft["appendix_d"]["private_key_pem"]
    );
    assert_eq!(
        xwing.public_key_spki_pem,
        draft["appendix_d"]["public_key_pem"]
    );
}
