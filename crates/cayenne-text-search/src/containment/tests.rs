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

use super::*;

const LIMITS: BuildLimits = BuildLimits {
    memory_bytes: 64 << 20,
    header_bytes: 16 << 20,
};
const ALL: MatchLimits = MatchLimits {
    postings: usize::MAX,
    bitmaps: usize::MAX,
};
const FILE: &str = "0193c0de_0.vortex";
const FILE_BYTES: u64 = 4_242;

fn encode(rows: &[Option<&str>]) -> Vec<u8> {
    let mut builder = RunBuilder::new(LIMITS);
    for (row, value) in rows.iter().enumerate() {
        builder.add_row(row as u64, *value).expect("add a row");
    }
    builder
        .finish(FILE, FILE_BYTES, rows.len() as u64)
        .expect("encode the run")
}

fn decode(run: &[u8]) -> Dictionary {
    let size = run.len() as u64;
    let header = Dictionary::header_bytes(run, size).expect("header size");
    let header = usize::try_from(header).expect("a header that fits memory");
    Dictionary::decode(Bytes::copy_from_slice(&run[..header]), size).expect("decode the header")
}

fn rows_containing(run: &[u8], needle: &str) -> Vec<u32> {
    let dictionary = decode(run);
    let Matches::Postings(postings) = dictionary.matches(needle, ALL) else {
        panic!("no limit is set");
    };
    let mut rows = RoaringBitmap::new();
    for posting in postings {
        let start = usize::try_from(posting.start).expect("offset");
        let end = usize::try_from(posting.end).expect("offset");
        add_posting(&run[start..end], dictionary.row_count(), &mut rows).expect("a posting");
    }
    rows.iter().collect()
}

/// The reference answer, from the text itself.
fn brute_force(rows: &[Option<&str>], needle: &str) -> Vec<u32> {
    (0_u32..)
        .zip(rows)
        .filter(|(_, value)| value.is_some_and(|value| value.contains(needle)))
        .map(|(row, _)| row)
        .collect()
}

#[test]
fn a_needle_selects_exactly_the_rows_that_contain_it() {
    let long = format!("{}retry{}", "a".repeat(300), "Z".repeat(400));
    let rows = [
        Some("will retry now"),
        Some("retrying"),
        Some("xretry9"),
        Some("RETRY Retry"),
        Some("ret etr try"),
        // The needle split over two rows, and over a separator.
        Some("ends with ret"),
        Some("ry starts here"),
        None,
        Some(""),
        Some("é"),
        Some("éretryé"),
        Some("re\u{301}try"),
        Some("日本retry語"),
        Some("re_try re%try re\\try"),
        Some(long.as_str()),
        Some("retry"),
        Some("retry\0retry"),
    ];
    let run = encode(&rows);
    assert_eq!(
        rows_containing(&run, "retry"),
        [0, 1, 2, 10, 12, 14, 15, 16]
    );
    assert_eq!(rows_containing(&run, "RETRY"), [3]);
    assert_eq!(rows_containing(&run, "etryZ"), [14]);
    assert_eq!(rows_containing(&run, "absent"), [] as [u32; 0]);
    for needle in [
        "retry", "RETRY", "Retry", "aaaa", "ZZZZ", "etry", "start", "tarts",
    ] {
        assert_eq!(
            rows_containing(&run, needle),
            brute_force(&rows, needle),
            "{needle}"
        );
    }
}

/// Seeded texts over an alphabet small enough that needles occur by chance,
/// inside tokens, at their ends, and across separators.
#[test]
fn random_texts_match_the_reference_for_every_needle() {
    const SEED: u64 = 0x5eed_1234;
    let mut state = SEED;
    let mut next = |bound: usize| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut word = state;
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((word ^ (word >> 31)) % bound as u64).expect("below a usize")
    };
    let alphabet = ["a", "b", "A", "1", "a", "b", " ", "_", "é", "-"];
    let texts: Vec<Option<String>> = (0..3_000)
        .map(|_| {
            (next(20) != 0).then(|| {
                let length = next(40);
                (0..length)
                    .map(|_| alphabet[next(alphabet.len())])
                    .collect()
            })
        })
        .collect();
    let rows: Vec<Option<&str>> = texts.iter().map(Option::as_deref).collect();
    let run = encode(&rows);
    let mut found = 0;
    for _ in 0..300 {
        let needle: String = (0..4 + next(3)).map(|_| alphabet[next(6)]).collect();
        let expected = brute_force(&rows, &needle);
        found += expected.len();
        assert_eq!(
            rows_containing(&run, &needle),
            expected,
            "seed {SEED:#x}, needle {needle}"
        );
    }
    assert!(found > 1_000, "the needles occur in the texts: {found}");
}

#[test]
fn only_a_plain_needle_between_wildcards_is_answered() {
    assert_eq!(needle("%retry%"), Some("retry"));
    assert_eq!(needle("%abc1%"), Some("abc1"));
    for pattern in [
        "",
        "%",
        "%%",
        "%%%",
        "%abc%",
        "retry",
        "%retry",
        "retry%",
        "%re_try%",
        "%re%try%",
        "%%retry%",
        "%re\\_try%",
        "%re\\%try%",
        "%retry\\%",
        "%re try%",
        "%réessai%",
        "%re-try%",
    ] {
        assert_eq!(needle(pattern), None, "{pattern}");
    }
}

/// The bytes of a small run, written out by hand from the format's table.
#[test]
fn the_encoding_matches_its_specification() {
    let words =
        |words: &[u64]| -> Vec<u8> { words.iter().flat_map(|word| word.to_le_bytes()).collect() };
    let halves =
        |words: &[u32]| -> Vec<u8> { words.iter().flat_map(|word| word.to_le_bytes()).collect() };
    let mut expected = [
        words(&[2, 101, 3, 9, 2, 10, 3]),
        b"f.v".to_vec(),
        b"abcd\0wxyz\0".to_vec(),
        halves(&[0, 5]),
        words(&[101, 110, 115]),
    ]
    .concat();
    // 56 + 3 + 10 + 8 + 24 = 101 header bytes.
    expected.push(0);
    expected.extend(halves(&[0, 2]));
    expected.push(0);
    expected.extend(halves(&[2]));

    let mut builder = RunBuilder::new(LIMITS);
    for (row, value) in [Some("abcd abcd x"), None, Some("wxyz-abcd")]
        .into_iter()
        .enumerate()
    {
        builder.add_row(row as u64, value).expect("add a row");
    }
    let run = builder.finish("f.v", 9, 3).expect("encode");
    assert_eq!(run, expected);
    let dictionary = decode(&run);
    assert!(dictionary.covers("f.v", 9));
    assert!(!dictionary.covers("f.v", 10));
    assert!(!dictionary.covers("g.v", 9));
}

#[test]
fn a_file_over_a_limit_has_no_run() {
    let text = "x".repeat(1_000);
    let mut builder = RunBuilder::new(BuildLimits {
        header_bytes: 1_000,
        ..LIMITS
    });
    assert_eq!(builder.add_row(0, Some(&text)), Err(BuildError::OverLimit));
    let mut builder = RunBuilder::new(BuildLimits {
        memory_bytes: 1_000,
        ..LIMITS
    });
    assert_eq!(builder.add_row(0, Some(&text)), Err(BuildError::OverLimit));
    assert_eq!(
        RunBuilder::new(LIMITS).add_row(1 << 32, None),
        Err(BuildError::OverLimit)
    );
}

#[test]
fn a_run_needs_every_row_exactly_once() {
    for (rows, row_count) in [
        (&[0_u64, 1][..], 3),
        (&[0, 1, 1], 3),
        (&[0, 1, 3], 3),
        (&[0, 1, 2], 2),
    ] {
        let mut builder = RunBuilder::new(LIMITS);
        for row in rows {
            builder.add_row(*row, Some("token")).expect("add a row");
        }
        assert!(
            matches!(
                builder.finish(FILE, FILE_BYTES, row_count),
                Err(BuildError::InvalidInput { .. })
            ),
            "rows {rows:?} of {row_count}"
        );
    }
    // Order does not matter.
    let mut builder = RunBuilder::new(LIMITS);
    for row in [2_u64, 0, 1] {
        builder.add_row(row, Some("token")).expect("add a row");
    }
    let run = builder.finish(FILE, FILE_BYTES, 3).expect("encode");
    assert_eq!(rows_containing(&run, "token"), [0, 1, 2]);
}

#[test]
fn matches_stop_at_the_limits() {
    let texts: Vec<String> = (0..40).map(|row| format!("common word{row:04}")).collect();
    // Every other row, so that the bitmap of "common" is not one short run.
    let rows: Vec<Option<&str>> = texts
        .iter()
        .flat_map(|text| [Some(text.as_str()), None])
        .collect();
    let dictionary = decode(&encode(&rows));
    let limits = |postings, bitmaps| MatchLimits { postings, bitmaps };
    // "word" is in 40 tokens of one row each; "common" is one bitmap.
    assert_eq!(
        dictionary.matches("word", limits(39, 0)),
        Matches::OverLimit
    );
    assert!(matches!(
        dictionary.matches("word", limits(40, 0)),
        Matches::Postings(postings) if postings.len() == 40
    ));
    assert_eq!(
        dictionary.matches("ommo", limits(40, 0)),
        Matches::OverLimit
    );
    assert!(matches!(
        dictionary.matches("ommo", limits(1, 1)),
        Matches::Postings(postings) if postings.len() == 1
    ));
}

/// Every truncation, and every changed byte of the header, is refused or
/// still decodes to a dictionary whose lookups stay in bounds.
#[test]
fn a_damaged_run_never_panics() {
    let run = encode(&[Some("alpha beta"), None, Some("gamma alpha")]);
    let size = run.len() as u64;
    let header = usize::try_from(Dictionary::header_bytes(&run, size).expect("header"))
        .expect("header size");
    for length in 0..header {
        Dictionary::decode(Bytes::copy_from_slice(&run[..length]), size)
            .expect_err("a truncated header");
    }
    for at in 0..header {
        for bit in 0..8 {
            let mut damaged = run[..header].to_vec();
            damaged[at] ^= 1 << bit;
            if let Ok(dictionary) = Dictionary::decode(damaged.into(), size)
                && let Matches::Postings(postings) = dictionary.matches("alph", ALL)
            {
                assert!(postings.iter().all(|posting| posting.end <= size));
            }
        }
    }
    let mut rows = RoaringBitmap::new();
    for posting in [
        &[][..],
        &[KIND_LIST],
        &[KIND_LIST, 1, 0, 0],
        // Row 3 of a file of 3 rows, then rows out of order.
        &[KIND_LIST, 3, 0, 0, 0],
        &[KIND_LIST, 1, 0, 0, 0, 0, 0, 0, 0],
        &[KIND_BITMAP, 9, 9],
        &[7, 0, 0, 0, 0],
    ] {
        assert!(add_posting(posting, 3, &mut rows).is_err(), "{posting:?}");
    }
    assert!(rows.is_empty());
}

#[test]
fn names_and_keys_identify_their_file_and_column() {
    assert_eq!(covered_file(&run_name(FILE)), Some(FILE));
    assert_eq!(covered_file("deadbeef.fts"), None);
    assert_eq!(covered_file(".like"), None);
    assert!(index_key("body").starts_with(INDEX_KEY_PREFIX));
    assert_ne!(index_key("body"), index_key("Body"));
}
