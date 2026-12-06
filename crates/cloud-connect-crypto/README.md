# cloud-connect-crypto

The sealed-secret wire crypto for Spice Cloud Connect: the HPKE suites, `key_id`
derivation, both AAD forms and the canonicalisation of their inputs, the
recipient keypair and its encodings, `seal`, and `open`.

More than one component has to produce these bytes identically — the sealer of
each of the two layers, and the recipient that opens both. This crate is the
single Rust source for all of them, and the normative reference for
implementations that are not Rust.

## Why it is a crate and not a file each side copies

When each component keeps its own copy of ~20 lines of byte concatenation, a
component that starts canonicalising one field differently produces ciphertext
that opens nowhere. HPKE reports only that authentication failed: nothing in the
failure points at the field that diverged, and the payload fails closed at the
far end with no diagnosable cause. That has happened more than once, each time
on a different field, and each time it took a cross-component audit to find.

Stating the rule in prose closes the class by convention. A shared crate closes
it by construction, which is the difference between a rule several teams have to
remember and a rule the compiler enforces.

[`SecretAddress`](src/aad.rs) is where that happens: it is the only way to reach
either AAD, it canonicalises on the way in, and both forms come off the same
canonical value, so the two layers of one payload cannot disagree about a
component.

## The contract

```text
suite   HPKE (RFC 9180) base mode, one of:
          x25519  DHKEM(X25519, HKDF-SHA256) / HKDF-SHA256 / ChaCha20-Poly1305
                  ids 0x0020 / 0x0001 / 0x0003, info spice-cloud-connect/secrets/v1
          xwing   X-Wing (ML-KEM-768 + X25519) / HKDF-SHA256 / ChaCha20-Poly1305
                  ids 0x647a / 0x0001 / 0x0003, info spice-cloud-connect/secrets/v2
key_id  hex(SHA-256(raw KEM public key)[..8])

outer AAD   external_id 0x00 namespace 0x00 secret_name 0x00 key_id 0x00 command_id
inner AAD   external_id 0x00 namespace 0x00 secret_name 0x00 key_id
```

Canonicalisation: `namespace` and `secret_name` are trimmed exactly once, on
ingest; `external_id`, `key_id`, and `command_id` are verbatim; nothing is
Unicode-normalised or case-folded; no component may contain the separator byte.
**Adding a component means deciding its rule first and implementing it
everywhere in one change.**

Each layer is sealed with its own recipient's suite, named by the key: the
announcement carries the KEM id for a per-connection key, and the SPKI
algorithm identifier carries it for an enrolled key. The two layers of one
payload may use different suites. `RecipientKey::from_announcement` reads the
first and `RecipientKey::from_spki_pem` the second; `from_public_key` takes a
raw key and assumes X25519.

### The X-Wing suite

X-Wing is draft-connolly-cfrg-xwing-kem (draft 11), the hybrid of ML-KEM-768
(FIPS 203) and X25519. Its shared secret holds unless both halves are broken,
so a payload recorded today cannot be opened later by breaking X25519 alone,
which is the threat a future quantum computer poses to the X25519 suite.

```text
public key    1216 bytes: ML-KEM-768 encapsulation key || X25519 public key
private key   32 bytes: the seed the whole key expands from
enc           1120 bytes: ML-KEM-768 ciphertext || X25519 ephemeral public key
OID           1.3.6.1.4.1.62253.25722 (id-XWing), no parameters
SPKI          308204d4 300d 060b2b0601040183e62d81c87a 038204c100 || public key
PKCS#8        3034 020100 300d 060b2b0601040183e62d81c87a 0420 || private key
```

The PKCS#8 `privateKey` OCTET STRING holds the 32-byte seed directly, as the
draft's section 5.8.2 specifies, with no inner OCTET STRING as RFC 8410 has
for X25519. An announced or enrolled public key must be exactly 1216 bytes, and
its ML-KEM-768 half must pass the encapsulation key check of FIPS 203 section
7.2; one that fails is refused as invalid rather than sealed to. The KEM is the
`x-wing` crate through `hpke`, and `tests/xwing_draft_vectors.rs` holds it to
the draft's test vectors and its Appendix D key encodings.

### Moving a deployment to X-Wing

A key can only be sealed to by a sealer that knows its suite. An older sealer
refuses an X-Wing announcement as an unsupported suite, and an older recipient
cannot load an X-Wing private key. So the order is:

1. Every sealer and recipient runs a build of this crate with the X-Wing suite.
   Nothing changes on the wire yet: every key is still X25519.
2. Recipients announce X-Wing per-connection keys. This protects the outer
   layer, which is what crosses the network.
3. Recipients enroll X-Wing keys at their next renewal. The keyring keeps the
   superseded X25519 key for one renewal interval, so a payload sealed to it in
   that window still opens.

Steps 2 and 3 are not in any build yet: today every recipient announces and
enrolls X25519 keys, and turning each step on is a later change.

Rolling a step back means going back to announcing or enrolling X25519 keys,
which every build still accepts. The change that turns on step 3 has to carry
that switch back: the runtime renews an encryption key into the suite it
already has, so neither a restart nor a renewal moves a recipient off X-Wing by
itself. Downgrading a component to a build without the X-Wing suite is a
different matter after step 3, because such a build cannot load an X-Wing
private key. Before downgrading a recipient that has enrolled one:

1. Switch it back to an X25519 key at a renewal. Its keyring keeps the X-Wing
   key as the previous key.
2. Wait for that previous key to be retired. The runtime retires it once a
   payload sealed to the new X25519 key opens, which the app's next deployment
   produces.
3. Downgrade.

A recipient downgraded before step 2 finishes logs that its previous key could
not be parsed and continues without it. A payload sealed to the X-Wing key
before the rotation then fails to open until the app is deployed again.

Trimming means Rust's `str::trim` — leading and trailing characters with the
Unicode `White_Space` property. That is not what every language's `trim` does:
JavaScript's also removes `U+FEFF`, which `White_Space` does not include. An
implementation in another language has to match this rule rather than reach for
its own trim.

## Using it from another repository

```toml
[dependencies]
cloud-connect-crypto = { git = "https://github.com/spiceai/spiceai.git", rev = "<full 40-char sha>" }
```

Pin a full 40-character SHA — reproducible and unambiguous. Bump it in the same
review as any change to the contract.

Nothing in the crate is environment-specific: it knows nothing about Kubernetes,
transport, storage, or the generated proto types, so a caller adapts its own
`SecretsKey` / `ApplySecrets` message types at the boundary and keeps every byte
decision here.

### Replacing a local copy

The crate produces the same bytes as the copies it replaces, but the API is not
identical, and one size cap changed value. Three differences are worth knowing
before the swap:

- **There are no free AAD functions.** Both forms come off a `SecretAddress`,
  which is built from the message fields once and canonicalises them. A sealer
  that trims on ingest keeps doing so — trimming is idempotent, and the values
  it puts on the wire should be `address.namespace()` / `address.secret_name()`.
  For the two layers of one payload, build the address once and re-point it at
  the outer recipient with `with_key_id`.
- **`seal` takes a `SealLayer`, and the outer layer's cap is larger than the
  inner one's.** The two layers seal different things: the inner seals the secret
  payload, the outer seals the serialized envelope wrapping it. That envelope is
  *always* bigger than the secret inside it — an encapsulated key, an AEAD tag,
  and its own framing — so holding the outer layer to the inner 1 MiB cap makes
  a payload at exactly that cap sealable once and then impossible to wrap.
  `SealLayer::Outer` is bounded instead so its ciphertext still fits a
  recipient's arrival cap. A copy that capped both layers at 1 MiB has this bug;
  the fix widens what is accepted, so nothing that worked before stops working.
- **The two size caps are named apart.** `MAX_SECRET_PLAINTEXT_SIZE` (1 MiB)
  caps the inner payload, the serialized `SecretPayload`. It is the size of the
  Kubernetes `Secret` limit but not the same measure: Kubernetes counts value
  bytes only, so a `Secret` whose values total 1 MiB serializes to more than
  the cap and is refused;
  `MAX_SEALED_SECRETS_SIZE` (1 MiB + 2144 bytes) caps a sealed blob as it
  *arrives* and is enforced inside `open`, so an oversized ciphertext is refused
  on its length before anything is decrypted rather than after the AEAD tag at
  the end of it fails. The headroom is the X-Wing encapsulated key (1120 bytes)
  plus the 1 KiB that sufficed when X25519 was the only suite. Only a payload
  whose inner layer is sealed to an X-Wing key can exceed the old 1 MiB + 1 KiB,
  and only a recipient running a build with the larger cap can enroll one, so
  raising the cap refuses nothing that an older recipient accepted.

Smaller ones: failures are a typed `Error` rather than a `String`, `open` and
`seal` are on the key types, `to_pkcs8_pem` returns a `Zeroizing<String>` (build
a `SecretString` from `as_str()` if that is what a caller stores), and an
announced key is validated by `RecipientKey::from_announcement`, which takes the
announcement's fields rather than a generated proto type — adapt at the
boundary.

### Private keys in memory

Within this crate, no heap buffer is freed while it holds a private key.
`EncryptionKeypair::from_pkcs8_pem` stages the key's base64 in a zeroizing
buffer that never grows, and decodes it with `base64ct`, in constant time,
into another; `suite_of_pkcs8_pem` reads it the same way and stops at the
algorithm identifier; `to_pkcs8_pem` encodes into one. `tests/heap_residue.rs`
checks this: its allocator scans every block freed during an import, a suite
read, an export or a rejected import for any run carrying 48 bits of the key,
as raw bytes or as the document's base64, joined or as the document lays it out
across line endings. Imports, suite reads and rejections are checked with the key file as written, with CRLF or
CR line endings or spaces in their place, wrapped at 60 or at 2, and on one
line. It cannot see fewer bits than that in one block, the key in an encoding
the crate never handles (hex), secrets derived from the key such as X-Wing's
expanded ML-KEM and X25519 keys, or copies on the stack.

The loader reads exactly the documents the `pem` crate read when it loaded
keys: the first PEM document in the input, with any text around it, any line
endings and wrapping, whitespace anywhere in the body, and headers. A key file
moved, edited or rewrapped since it was written therefore still loads after an
upgrade. A test checks this against `pem` itself over thousands of
reformattings of each suite's key, both ways.

That covers what this crate does with a key. A caller that keeps the PEM
`to_pkcs8_pem` returns in an ordinary `String`, as `runtime-cloud-connect` does
for an identity's encryption key, frees that copy unwiped unless it wipes it
itself.

Copies on the stack are best-effort. `hpke` and `x-wing` return keys by value,
and `x-wing` expands the seed into stack arrays it does not wipe, on every
X-Wing open. `base64ct` checks the last group of base64 it decodes by encoding
that group's 3 bytes again into a 4-byte stack buffer it does not wipe: for
both key layouts, those are the key's last 3 bytes, as the 4 characters the
document ends with. It also decodes a last partial group through stack buffers,
but neither layout has one, since both DERs (48 and 54 bytes) are whole groups.
Those need fixing upstream. A suite read loads no key, so it adds nothing of
`hpke`'s or `x-wing`'s to that. `reading_the_suite_loads_no_key` checks that it
calls neither of the crate's key constructors, and `runtime-cloud-connect`
checks the same of the renewal's suite read. Neither check would see a suite
read that called `hpke` directly. No lint can rule that out either, because
`hpke` reads private keys, public keys and encapsulated keys through the same
trait method. So the rule that every private key is made through those
constructors rests on review.

## For an implementation that is not Rust

`testdata/conformance_vectors.json` is a language-neutral artifact — both
suites' parameters, one key per suite in its SPKI and PKCS#8 encodings, the
canonicalisation rule, `key_id` derivations, both AAD forms over inputs chosen
to break a naive implementation, and the inputs that must be *rejected* — with
all bytes hex-encoded. Read it, apply your implementation to each `input`, and
assert byte equality against `canonical`, `inner_aad_hex`, `outer_aad_hex`,
`key_id`, and the PEM documents. A divergence then fails your CI instead of
surfacing as an unexplained open failure in a customer's cluster.

Version 2 of the artifact replaced the single `suite` object with a `suites`
list and added `key_encodings`. The X25519 values are unchanged.

`testdata/xwing_draft11_vectors.json` is the X-Wing draft's own test vectors
(Appendix C) and example keys (Appendix D), copied from the draft. An
implementation should hold its X-Wing KEM to those too: this crate's artifact
pins what is Spice's, and the draft pins X-Wing.

`testdata/hpke_pq_xwing_vector.json` is draft-ietf-hpke-pq's reference vector
for HPKE with exactly the X-Wing suite (X-Wing, HKDF-SHA256, ChaCha20-Poly1305)
under its own `info`. It pins the HPKE layer over the KEM: how the shared
secret enters the key schedule. An implementation should open its first
ciphertext.

Vectors worth reading before writing the code: `bom_is_not_whitespace`,
`verbatim_components_keep_their_padding`, `empty_command_id`, and the
`unicode_nfc` / `unicode_nfd` pair.

The artifact carries no ciphertext. HPKE encapsulates a fresh key per seal, so a
ciphertext is not reproducible and pinning one would prove nothing; every
component-level interop fixture that does pin one stays where it is, unchanged.

Regenerate with:

```sh
UPDATE_CLOUD_CONNECT_VECTORS=1 cargo test -p cloud-connect-crypto
```

Regeneration is meant to be deliberate and reviewable. The committed file moving
in a diff is the signal that the contract moved and that every other
implementation has to move with it in the same change.

## Changing anything here

Every constant, every join, and the canonicalisation rule are wire contract. A
change to any of them makes ciphertext already in flight un-openable, so it is
not a refactor: it needs a new `info` label and a rollout that covers both, not
an edit to the existing one.
