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

//! No heap allocation is freed while it still holds a private key.
//!
//! This binary's global allocator scans each block as it is freed, while a test
//! here has armed it, for any part of the private key in the forms the crate
//! handles it in: the raw key; the base64 characters of a PEM document that
//! encode only key bits, joined as a decoder collects them; and those
//! characters as that document lays them out, with whatever line endings fall
//! among them. Any run carrying 48 key bits counts: 6 raw bytes, or 8 base64
//! characters. So a key copied in pieces, decoded partway, or cut at a line is
//! found as surely as a whole one. A chance match is a 2^-48 event for each
//! needle and position. A buffer that zeroizes on drop is wiped before it
//! reaches the allocator, so it never matches. An ordinary `String` or `Vec`
//! that held the key does, and so does the old block a growing buffer leaves
//! behind.
//!
//! The import and rejection tests feed in the forms of document a key file can
//! take: as written, with CRLF or CR line endings or spaces in their place,
//! wrapped at 60 or at 2, and on one line. Each arms the layout of the
//! document it feeds in.
//!
//! Out of reach here: fewer than 48 key bits in one block; the key in an
//! encoding the crate never handles, such as hex; secrets derived from the
//! key, such as X-Wing's expanded ML-KEM and X25519 keys; and copies on the
//! stack, which the README lists.
//!
//! The search is C's `memmem`, not Rust reads. A block being freed can hold
//! bytes Rust treats as uninitialized (spare capacity, padding, `MaybeUninit`),
//! which no Rust read may touch, while C may read any byte of an allocated
//! object through `unsigned char`. Every block is handed out zeroed, so bytes
//! an earlier block left behind are never counted against a later one.
//!
//! The allocator serves the whole binary, but only an armed scan does any
//! work, and only these tests arm it, one at a time. What the scan cannot see
//! is a write the compiler removed: a copy into a buffer that is freed right
//! after. That can only hide residue, never invent it.
//!
//! Built only on Linux and macOS, which both provide `memmem` through `libc`.

#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

use base64::Engine as _;
use cloud_connect_crypto::{EncryptionKeypair, Suite};
use zeroize::Zeroizing;

struct ScanningAllocator;

#[global_allocator]
static ALLOCATOR: ScanningAllocator = ScanningAllocator;

/// The shortest run of the raw key, in bytes, that counts as residue: 48 bits.
const MIN_KEY_RUN: usize = 6;
/// The shortest run of the key's base64, in characters, that counts: 48 bits.
const MIN_BASE64_RUN: usize = 8;

/// How many needles one scan holds at most, and the longest: 8 characters with
/// one line ending among them is at most 10 bytes.
const MAX_NEEDLES: usize = 256;
const NEEDLE_CAPACITY: usize = 16;

// The needles live in fixed atomics: the allocator cannot allocate, and a lock
// here could be taken by the allocator while the arming thread holds it.
static NEEDLES: [[AtomicU8; NEEDLE_CAPACITY]; MAX_NEEDLES] =
    [const { [const { AtomicU8::new(0) }; NEEDLE_CAPACITY] }; MAX_NEEDLES];
static NEEDLE_LENS: [AtomicUsize; MAX_NEEDLES] = [const { AtomicUsize::new(0) }; MAX_NEEDLES];
static NEEDLE_COUNT: AtomicUsize = AtomicUsize::new(0);
static ARMED: AtomicBool = AtomicBool::new(false);
static HITS: AtomicUsize = AtomicUsize::new(0);
/// Serializes the tests that arm the scan, since they share the needles.
static SCAN: Mutex<()> = Mutex::new(());

// `realloc` is deliberately not overridden: the trait's default allocates the
// new block, copies, and calls `dealloc` on the old one, so the block a growing
// buffer abandons is scanned like any other.
unsafe impl GlobalAlloc for ScanningAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // Zeroed, so that what an earlier block left in this memory is never
        // counted when this one is freed.
        // SAFETY: the caller upholds `alloc`'s contract, which is
        // `alloc_zeroed`'s.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged; the caller upholds `alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if ARMED.load(Ordering::Acquire)
            // SAFETY: the caller hands back a block of `layout.size()` bytes
            // that this allocator allocated and has not yet freed.
            && unsafe { holds_a_secret(ptr, layout.size()) }
        {
            HITS.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: forwarded unchanged; the caller upholds `dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// Whether the `size` bytes at `ptr` contain any armed needle, each looked for
/// with `memmem`.
///
/// # Safety
/// `ptr` must point to `size` bytes of one live allocation.
unsafe fn holds_a_secret(ptr: *const u8, size: usize) -> bool {
    (0..NEEDLE_COUNT.load(Ordering::Relaxed)).any(|needle| {
        let len = NEEDLE_LENS[needle].load(Ordering::Relaxed);
        let mut bytes = [0u8; NEEDLE_CAPACITY];
        for (at, byte) in bytes[..len].iter_mut().enumerate() {
            *byte = NEEDLES[needle][at].load(Ordering::Relaxed);
        }
        // SAFETY: `ptr..ptr + size` is one allocation, per this function's
        // contract, and `bytes` holds `len` bytes.
        let found = unsafe { libc::memmem(ptr.cast(), size, bytes.as_ptr().cast(), len) };
        !found.is_null()
    })
}

/// A private key in the forms the scan looks for, and the PEM document and DER
/// they come from.
struct KeyMaterial {
    pem: Zeroizing<String>,
    der: Zeroizing<Vec<u8>>,
    raw_key: Zeroizing<Vec<u8>>,
    /// The base64 characters that encode only key bits, joined.
    key_base64: Zeroizing<Vec<u8>>,
    /// Where those characters start among the document's base64 characters.
    first_key_char: usize,
}

/// `keypair`'s private key in each form the scan looks for.
///
/// Both PKCS#8 layouts end with the raw key, after a 16-byte (X25519) or
/// 22-byte (X-Wing) prefix, so the key is the last `suite.private_key_len()`
/// bytes of the DER. Base64 character `i` carries bits `6i` to `6i + 5`, so the
/// characters from `ceil(4 * prefix / 3)` on carry key bits only.
///
/// The temporaries that decode the document here are ordinary buffers, freed
/// before any scan is armed.
fn key_material(keypair: &EncryptionKeypair) -> KeyMaterial {
    let pem = keypair.to_pkcs8_pem();
    let body = Zeroizing::new(
        pem.lines()
            .filter(|line| !line.starts_with("-----"))
            .collect::<String>(),
    );
    let der = Zeroizing::new(
        base64::engine::general_purpose::STANDARD
            .decode(body.as_str())
            .expect("the body is base64"),
    );
    let prefix_len = der.len() - keypair.suite().private_key_len();
    let raw_key = Zeroizing::new(der[prefix_len..].to_vec());
    let first_key_char = (4 * prefix_len).div_ceil(3);
    let key_base64 =
        Zeroizing::new(body.trim_end_matches('=').as_bytes()[first_key_char..].to_vec());
    KeyMaterial {
        pem,
        der,
        raw_key,
        key_base64,
        first_key_char,
    }
}

/// Where each base64 character of `document`'s body is, in order: every byte
/// between the end of `-----BEGIN …-----` and the start of `-----END` that is
/// not whitespace.
fn base64_positions(document: &str) -> Vec<usize> {
    let after_begin = document.find("-----BEGIN ").expect("a BEGIN line") + "-----BEGIN ".len();
    let body_start = after_begin
        + document[after_begin..]
            .find("-----")
            .expect("the BEGIN line's end")
        + "-----".len();
    let end = document.find("-----END ").expect("an END line");
    (body_start..end)
        .filter(|&at| !document.as_bytes()[at].is_ascii_whitespace())
        .collect()
}

/// The needles for `key` as `layout` writes it: every 6-byte run of the raw
/// key, every 8-character run of its key-only base64 joined, and every 8 of
/// those characters as `layout` places them, when a line ending falls among
/// them.
fn needles(key: &KeyMaterial, layout: &str) -> Vec<Zeroizing<Vec<u8>>> {
    let positions = base64_positions(layout);
    let key_chars = &positions[key.first_key_char..key.first_key_char + key.key_base64.len()];
    let bytes = layout.as_bytes();
    assert!(
        key_chars
            .iter()
            .map(|&at| bytes[at])
            .eq(key.key_base64.iter().copied()),
        "the layout holds this key"
    );
    let wrapped = key_chars
        .windows(MIN_BASE64_RUN)
        .map(|run| &bytes[run[0]..=run[MIN_BASE64_RUN - 1]])
        .filter(|run| run.len() > MIN_BASE64_RUN);
    key.raw_key
        .windows(MIN_KEY_RUN)
        .chain(key.key_base64.windows(MIN_BASE64_RUN))
        .chain(wrapped)
        .map(|run| Zeroizing::new(run.to_vec()))
        .collect()
}

/// Run `operation` with the scan armed for `key` as `layout` writes it, and
/// return what it returned with the number of freed blocks that held part of
/// it. Anything `operation` drops before returning is scanned; its return
/// value is not.
fn freed_with_residue<T>(
    key: &KeyMaterial,
    layout: &str,
    operation: impl FnOnce() -> T,
) -> (T, usize) {
    let needles = needles(key, layout);
    let _serial = SCAN.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(
        needles.len() <= MAX_NEEDLES,
        "at most {MAX_NEEDLES} needles"
    );
    for (slot, needle) in needles.iter().enumerate() {
        assert!(
            needle.len() <= NEEDLE_CAPACITY,
            "a needle is at most {NEEDLE_CAPACITY} bytes"
        );
        for (at, &value) in needle.iter().enumerate() {
            NEEDLES[slot][at].store(value, Ordering::Relaxed);
        }
        NEEDLE_LENS[slot].store(needle.len(), Ordering::Relaxed);
    }
    NEEDLE_COUNT.store(needles.len(), Ordering::Relaxed);
    HITS.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Release);
    let output = operation();
    ARMED.store(false, Ordering::Release);
    (output, HITS.load(Ordering::Relaxed))
}

/// How many freed blocks held the key when a copy of `bytes` was dropped with
/// the scan armed for `key` as `layout` writes it: 1 if the copy holds a run of
/// it, else 0.
fn found(key: &KeyMaterial, layout: &str, bytes: &[u8]) -> usize {
    let ((), hits) = freed_with_residue(key, layout, || {
        drop(std::hint::black_box(bytes.to_vec()));
    });
    hits
}

/// The forms of document the loader accepts, each made from one the crate
/// wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    AsWritten,
    CrlfLineEndings,
    CrLineEndings,
    SpacesForLineEndings,
    WrappedAt60,
    WrappedAt2,
    OnOneLine,
}

const FORMS: [Form; 7] = [
    Form::AsWritten,
    Form::CrlfLineEndings,
    Form::CrLineEndings,
    Form::SpacesForLineEndings,
    Form::WrappedAt60,
    Form::WrappedAt2,
    Form::OnOneLine,
];

impl Form {
    /// `pem`, a document the crate wrote, in this form.
    fn of(self, pem: &str) -> Zeroizing<String> {
        Zeroizing::new(match self {
            Self::AsWritten => pem.to_string(),
            Self::CrlfLineEndings => pem.replace('\n', "\r\n"),
            Self::CrLineEndings => pem.replace('\n', "\r"),
            Self::SpacesForLineEndings => pem.replace('\n', " "),
            Self::WrappedAt60 => rewrapped(pem, 60),
            Self::WrappedAt2 => rewrapped(pem, 2),
            Self::OnOneLine => rewrapped(pem, usize::MAX),
        })
    }
}

/// `pem` with its base64 wrapped at `width` characters.
fn rewrapped(pem: &str, width: usize) -> String {
    let lines = pem.lines().collect::<Vec<_>>();
    let (begin, rest) = lines.split_first().expect("a BEGIN line");
    let (end, body) = rest.split_last().expect("an END line");
    let body = body.concat();
    let wrapped = body
        .as_bytes()
        .chunks(width.min(body.len()))
        .map(|line| std::str::from_utf8(line).expect("ASCII"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{begin}\n{wrapped}\n{end}\n")
}

/// The scan is not vacuous: an ordinary buffer holding all or part of the key,
/// in any of its forms, dropped while it is armed, is found; one holding less
/// than 48 key bits is not. The sizes here are that 48-bit rule written out (6
/// bytes, 8 characters), not the constants the scan uses, so a change to those
/// fails here.
#[test]
fn the_scan_finds_a_key_freed_without_being_wiped() {
    for suite in Suite::ALL {
        let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
        let key = key_material(&keypair);
        let key_len = key.raw_key.len();
        let copies: [(&str, &[u8], usize); 7] = [
            ("the raw key", &key.raw_key, 1),
            ("6 bytes from inside the raw key", &key.raw_key[3..9], 1),
            (
                "the last 6 bytes of the raw key",
                &key.raw_key[key_len - 6..],
                1,
            ),
            // What decoding only the first PEM line yields: for X-Wing, the
            // prefix and the first 26 bytes of the key.
            ("the first line's DER", &key.der[..48], 1),
            ("8 key characters", &key.key_base64[..8], 1),
            ("5 key bytes", &key.raw_key[..5], 0),
            ("7 key characters", &key.key_base64[..7], 0),
        ];
        for (copy, bytes, expected) in copies {
            assert_eq!(found(&key, &key.pem, bytes), expected, "{suite:?}: {copy}");
        }

        for form in FORMS {
            let document = form.of(&key.pem);
            let positions = base64_positions(&document);
            let key_range = key.first_key_char..key.first_key_char + key.key_base64.len();
            let key_chars = &positions[key_range.clone()];

            // The body's lines are its runs of adjacent base64 characters. A
            // line is found when it holds 8 of the key's characters: X-Wing's
            // 8-character last line as written is; X25519's 4-character last
            // line wrapped at 60, and any line wrapped at 2, are not.
            let mut lines: Vec<std::ops::Range<usize>> = Vec::new();
            for at in 0..positions.len() {
                match lines.last_mut() {
                    Some(line) if positions[at] == positions[at - 1] + 1 => line.end = at + 1,
                    _ => lines.push(at..at + 1),
                }
            }
            let line_bytes = |line: &std::ops::Range<usize>| {
                &document.as_bytes()[positions[line.start]..=positions[line.end - 1]]
            };
            let key_chars_in = |line: &std::ops::Range<usize>| {
                line.clone().filter(|at| key_range.contains(at)).count()
            };
            let (first, last) = (&lines[0], &lines[lines.len() - 1]);
            let layout_copies: [(&str, &[u8], usize); 3] = [
                ("the document", document.as_bytes(), 1),
                (
                    "its first body line",
                    line_bytes(first),
                    usize::from(key_chars_in(first) >= 8),
                ),
                (
                    "its last body line",
                    line_bytes(last),
                    usize::from(key_chars_in(last) >= 8),
                ),
            ];
            for (copy, bytes, expected) in layout_copies {
                assert_eq!(
                    found(&key, &document, bytes),
                    expected,
                    "{suite:?}, {form:?}: {copy}"
                );
            }

            // Around each line break among the key's characters: 4 on each side
            // are found, though neither side alone is a run, and 3 before with
            // 4 after are not.
            let breaks = (0..key_chars.len() - 1)
                .filter(|&at| key_chars[at + 1] != key_chars[at] + 1)
                .collect::<Vec<_>>();
            let spans_a_break = match form {
                Form::AsWritten
                | Form::CrlfLineEndings
                | Form::CrLineEndings
                | Form::SpacesForLineEndings => suite == Suite::XWing,
                Form::WrappedAt60 | Form::WrappedAt2 => true,
                Form::OnOneLine => false,
            };
            assert_eq!(
                !breaks.is_empty(),
                spans_a_break,
                "{suite:?}, {form:?}: line breaks among the key's characters"
            );
            for at in breaks
                .into_iter()
                .filter(|&at| at >= 3 && at + 4 < key_chars.len())
            {
                let four_and_four = &document.as_bytes()[key_chars[at - 3]..=key_chars[at + 4]];
                let three_and_four = &document.as_bytes()[key_chars[at - 2]..=key_chars[at + 4]];
                assert_eq!(
                    found(&key, &document, four_and_four),
                    1,
                    "{suite:?}, {form:?}: 4 + 4 around the break"
                );
                assert_eq!(
                    found(&key, &document, three_and_four),
                    0,
                    "{suite:?}, {form:?}: 3 + 4 around the break"
                );
            }
        }
    }
}

#[test]
fn exporting_a_private_key_frees_no_copy_of_it() {
    for suite in Suite::ALL {
        let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
        let key = key_material(&keypair);
        let (len, hits) = freed_with_residue(&key, &key.pem, || keypair.to_pkcs8_pem().len());
        assert_eq!(len, key.pem.len());
        assert_eq!(
            hits, 0,
            "{suite:?}: export freed {hits} block(s) holding the key"
        );
    }
}

#[test]
fn importing_a_private_key_frees_no_copy_of_it() {
    for suite in Suite::ALL {
        let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
        let key = key_material(&keypair);
        for form in FORMS {
            let document = form.of(&key.pem);
            let (loaded, hits) = freed_with_residue(&key, &document, || {
                // The loaded keypair is dropped here too, so its own drop is scanned.
                EncryptionKeypair::from_pkcs8_pem(&document)
                    .map(|loaded| loaded.key_id() == keypair.key_id())
            });
            assert_eq!(
                loaded.ok(),
                Some(true),
                "{suite:?}, {form:?}: the key loads back"
            );
            assert_eq!(
                hits, 0,
                "{suite:?}, {form:?}: import freed {hits} block(s) holding the key"
            );

            let (read, hits) = freed_with_residue(&key, &document, || {
                EncryptionKeypair::suite_of_pkcs8_pem(&document)
            });
            assert_eq!(
                read.ok(),
                Some(suite),
                "{suite:?}, {form:?}: the suite reads back"
            );
            assert_eq!(
                hits, 0,
                "{suite:?}, {form:?}: reading the suite freed {hits} block(s) holding the key"
            );
        }
    }
}

/// A rejected document is the caller's to wipe, but nothing the loader made
/// from it may be freed holding the key: not when it is refused before
/// decoding, partway through, or after decoding all of it, in any form.
#[test]
fn rejecting_a_private_key_frees_no_copy_of_it() {
    for suite in Suite::ALL {
        let keypair = EncryptionKeypair::generate_for(suite).expect("keygen");
        let key = key_material(&keypair);

        // A layout neither suite has, at a length one of them does: the whole
        // body decodes, then the layout check refuses it. Only the prefix
        // changes, so the key's characters are where they were.
        let mut unknown = key.der.clone();
        unknown[2] ^= 0x01;
        let unknown = Zeroizing::new(format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            base64::engine::general_purpose::STANDARD
                .encode(unknown.as_slice())
                .as_bytes()
                .chunks(64)
                .map(|line| std::str::from_utf8(line).expect("ASCII"))
                .collect::<Vec<_>>()
                .join("\n")
        ));

        for form in FORMS {
            let document = form.of(&key.pem);

            // The eighth base64 character from the end replaced with one
            // outside the alphabet. The decoder still writes what it decodes
            // into the loader's buffer before it reports the error: for X-Wing
            // as written, the whole first line, 26 bytes of the key. (Spoiling
            // the very last character instead fails the decoder's padding
            // check before it writes anything.)
            let positions = base64_positions(&document);
            let spoiled = positions[positions.len() - 8];
            let mut corrupt = Zeroizing::new(document.to_string());
            corrupt.replace_range(spoiled..=spoiled, "*");

            let mislabeled = Zeroizing::new(document.replace("PRIVATE KEY", "PUBLIC KEY"));
            let unknown = form.of(&unknown);

            for (case, rejected) in [
                ("refused before decoding (PUBLIC KEY label)", &mislabeled),
                ("refused partway through decoding", &corrupt),
                ("refused after decoding (unknown layout)", &unknown),
            ] {
                let (refused, hits) = freed_with_residue(&key, &document, || {
                    EncryptionKeypair::from_pkcs8_pem(rejected).is_err()
                });
                assert!(
                    refused,
                    "{suite:?}, {form:?}: {case}: the document is refused"
                );
                assert_eq!(
                    hits, 0,
                    "{suite:?}, {form:?}: {case}: rejection freed {hits} block(s) holding the key"
                );
            }
        }
    }
}
