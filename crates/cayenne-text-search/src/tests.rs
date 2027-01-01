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

const BODY: FullTextColumn<'_> = FullTextColumn {
    name: "body",
    analyzer: "test-analyzer-v1",
};

// A fixture written by hand from the format in the crate documentation, not by the
// encoder. Three rows: [NULL, "fox red xx fox"] in a.vortex and ["red reds"] in b.vortex.
// The analyzer drops "xx" and keeps its position. "reds" is front-coded against "red", and
// every listing is one partial (varint) block.
fn fixture() -> Vec<u8> {
    let words =
        |values: &[u64]| -> Vec<u8> { values.iter().flat_map(|word| word.to_le_bytes()).collect() };
    [
        // Prefix: encoding 4, header_bytes 90.
        &words(&[4, 90])[..],
        // Sizes: rows_bytes 8, positions_bytes 5.
        &[8, 5],
        // Files: 2, then (path, row count, row lengths bytes).
        &[2, 8],
        b"a.vortex",
        &[2, 10, 8],
        b"b.vortex",
        &[1, 10],
        // Dictionary root: 3 terms, 1 page, 41 page bytes; page 0 starts with "fox" at offset
        // 0 of the pages.
        &[3, 1, 41, 3],
        b"fox",
        &[0],
        // Page 0: a 7-byte block index of 1 block; block 0 starts with "fox" at offset 0 of
        // the page's blocks, ROWS and POSITIONS. Then the block.
        &[7, 1, 3],
        b"fox",
        &[0, 0, 0],
        // "fox": shared 0, suffix "fox", 1 listing: file 0, 1 posting, rows 2 bytes,
        // positions 2 bytes.
        &[0, 3],
        b"fox",
        &[1, 0, 1, 2, 2],
        // "red": shared 0, suffix "red", 2 listings: file 0 (1, 2, 1), file 0 + 1 (1, 2, 1).
        &[0, 3],
        b"red",
        &[2, 0, 1, 2, 1, 1, 1, 2, 1],
        // "reds": shared 3 ("red"), suffix "s", 1 listing: file 1 (1, 2, 1).
        &[3, 1],
        b"s",
        &[1, 1, 1, 2, 1],
        // ROWS, at 90. Each slice: no skip table, then (row gap, frequency - 1).
        // fox/a: row 1, frequency 2. red/a: row 1, frequency 1. red/b and reds/b: row 0.
        &[1, 1],
        &[1, 0],
        &[0, 0],
        &[0, 0],
        // POSITIONS, at 98. fox/a: 0 and 3 (gap 3 - 0 - 1 = 2). red/a: 1. red/b: 0. reds/b: 1.
        &[0, 2],
        &[1],
        &[0],
        &[1],
        // Row lengths, at 103. a.vortex: one block at offset 8, width 4, 0 and 14 packed as
        // 0 | 14 << 4. b.vortex: one block at offset 8, width 4, 8.
        &words(&[8]),
        &[4, 224],
        &words(&[8]),
        &[4, 8],
    ]
    .concat()
}

#[test]
fn encoding_matches_v1_fixture() {
    let file_a = IndexedFile {
        name: "a.vortex",
        rows: &[
            IndexedRow {
                byte_len: 0,
                tokens: &[],
            },
            IndexedRow {
                byte_len: 14,
                tokens: &[
                    Token {
                        term: "fox",
                        position: 0,
                    },
                    Token {
                        term: "red",
                        position: 1,
                    },
                    Token {
                        term: "fox",
                        position: 3,
                    },
                ],
            },
        ],
    };
    let file_b = IndexedFile {
        name: "b.vortex",
        rows: &[IndexedRow {
            byte_len: 8,
            tokens: &[
                Token {
                    term: "red",
                    position: 0,
                },
                Token {
                    term: "reds",
                    position: 1,
                },
            ],
        }],
    };
    let run = encode_run(&[file_b, file_a]).expect("encode input files");
    let expected = fixture();
    assert_eq!(run.bytes, expected);
    assert_eq!(run.row_count, 3);
    assert_eq!(run.bytes.len() as u64, 123);
    let digest = blake3::hash(&expected).to_hex();
    assert_eq!(run.run_name(), format!("{digest}.fts"));
    let key = BODY.index_key();
    let key_bytes =
        b"cayenne:full-text-index\x04\0\0\0\0\0\0\0\x04\0\0\0\0\0\0\0bodytest-analyzer-v1";
    assert_eq!(key, format!("fts-v1-{}", blake3::hash(key_bytes).to_hex()));
    assert_eq!(
        object_path(&Path::from("root/table-id"), &key, &run.run_name()).as_ref(),
        format!("root/table-id/_fts_index/{key}/{digest}.fts")
    );
    assert_ne!(
        key,
        FullTextColumn {
            analyzer: "test-analyzer-v2",
            ..BODY
        }
        .index_key()
    );
    assert_ne!(
        key,
        FullTextColumn {
            name: "title",
            ..BODY
        }
        .index_key()
    );
}

#[test]
fn header_decodes_from_an_object_store_prefix() {
    let bytes = fixture();
    assert_eq!(Header::byte_len(&bytes[..16], 123), Ok(90));
    let header = Header::decode(&bytes[..90], 123).expect("decode header only");
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count, file.row_lengths_bytes.clone()))
            .collect::<Vec<_>>(),
        [("a.vortex", 2, 103..113), ("b.vortex", 1, 113..123)]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .map(|entry| entry.term.as_str())
            .collect::<Vec<_>>(),
        ["fox", "red", "reds"]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .flat_map(|entry| &entry.listings)
            .map(|list| (
                list.file_id,
                list.posting_count,
                list.rows_bytes.clone(),
                list.positions_bytes.clone()
            ))
            .collect::<Vec<_>>(),
        [
            (0, 1, 90..92, 98..100),
            (0, 1, 92..94, 100..101),
            (1, 1, 94..96, 101..102),
            (1, 1, 96..98, 102..103)
        ]
    );
    assert_eq!(header.rows_bytes, 90..98);
    assert_eq!(header.positions_bytes, 98..103);
}

#[test]
fn dictionary_filter_validates_skipped_entries() {
    // In the documented fixture, "red" is skipped and "reds" shares its prefix.
    for (index, value, reason) in [
        (78, 0, "unknown or out-of-order posting file ID"),
        (75, 0, "empty posting list"),
        (82, 4, "invalid shared term prefix"),
        (70, b'a', "empty or out-of-order term"),
    ] {
        let mut bytes = fixture();
        bytes[index] = value;
        let header = RunHeader::decode(&bytes, bytes.len() as u64).expect("decode root");
        let page = header
            .dictionary
            .decode_page(0, &bytes[49..90])
            .expect("decode fixture page");
        assert_eq!(
            page.decode_block_matching(0, |_, suffix| suffix == "s")
                .err(),
            Some(Error::InvalidRun { reason }),
            "corrupt byte {index}"
        );
    }
}

#[test]
fn malformed_headers_fail_before_requesting_body_ranges() {
    let invalid = |reason| Some(Error::InvalidRun { reason });
    let bytes = fixture();
    assert_eq!(
        Header::decode(&bytes[..89], 123).err(),
        invalid("truncated header")
    );
    let corrupt = |index: usize, value: u8| {
        let mut bytes = fixture();
        bytes[index] = value;
        Header::decode(&bytes, 123).err()
    };
    assert_eq!(
        corrupt(0, 1),
        Some(Error::UnsupportedEncoding { encoding: 1 })
    );
    // 11 row-length bytes for a.vortex put the row lengths past the end of the run.
    assert_eq!(
        corrupt(29, 11),
        invalid("row lengths must end at the end of the run")
    );
    // 8 bytes cannot hold the index and a block for a.vortex.
    assert_eq!(
        corrupt(29, 8),
        invalid("row lengths too short for the file's rows")
    );
    // The page's block index names ROWS offset 1 for the first block.
    assert_eq!(
        corrupt(56, 1),
        invalid("dictionary index disagrees with its blocks")
    );
    // The root names pages larger than the header.
    assert_eq!(
        corrupt(43, 42),
        invalid("dictionary pages size disagrees with the header size")
    );
    // The second "red" listing repeats file 0.
    assert_eq!(
        corrupt(78, 0),
        invalid("unknown or out-of-order posting file ID")
    );
    // The first "red" listing has no postings.
    assert_eq!(corrupt(75, 0), invalid("empty posting list"));
    // "reds" shares 4 bytes with the 3-byte "red".
    assert_eq!(corrupt(82, 4), invalid("invalid shared term prefix"));
}

#[test]
fn file_without_tokens_still_has_one_length_per_row() {
    let run = encode_run(&[IndexedFile {
        name: "a.vortex",
        rows: &[
            IndexedRow {
                byte_len: 0,
                tokens: &[],
            },
            IndexedRow {
                byte_len: 5,
                tokens: &[],
            },
        ],
    }])
    .expect("encode file with no tokens");
    let header = Header::decode(&run.bytes, run.bytes.len() as u64).expect("decode header");
    assert_eq!(header.terms.len(), 0);
    assert_eq!(header.rows_bytes, 33..33);
    assert_eq!(header.positions_bytes, 33..33);
    assert_eq!(header.files[0].row_lengths_bytes, 33..43);
    // One block at offset 8: width 3, then 0 | 5 << 3.
    assert_eq!(&run.bytes[33..43], &[8, 0, 0, 0, 0, 0, 0, 0, 3, 40]);
}

#[test]
fn rejects_repeated_positions_for_a_term_in_one_row() {
    let error = encode_run(&[IndexedFile {
        name: "a.vortex",
        rows: &[IndexedRow {
            byte_len: 3,
            tokens: &[
                Token {
                    term: "red",
                    position: 0,
                },
                Token {
                    term: "red",
                    position: 0,
                },
            ],
        }],
    }])
    .err();
    assert_eq!(
        error,
        Some(Error::InvalidRun {
            reason: "positions for a row and term must increase"
        })
    );
}

#[test]
fn separate_file_builders_encode_like_one_build() {
    let mut a = FileBuilder::default();
    a.end_row(0).expect("null row");
    for (term, position) in [("fox", 0), ("red", 1), ("fox", 3)] {
        a.add_token(term, position).expect("add token");
    }
    a.end_row(14).expect("end row");
    let mut b = FileBuilder::default();
    b.add_token("red", 0).expect("add token");
    b.add_token("reds", 1).expect("add token");
    b.end_row(8).expect("end row");
    assert_eq!(a.row_count(), 2);

    let run = encode_files([("b.vortex", &b), ("a.vortex", &a)]).expect("encode");
    assert_eq!(run.bytes, fixture());
    assert_eq!(run.row_count, 3);
    // The builders are only read, so a retried publication can encode them again.
    let again = encode_files([("a.vortex", &a), ("b.vortex", &b)]).expect("encode again");
    assert_eq!(again.bytes, run.bytes);
    assert_eq!(
        encode_files([("a.vortex", &a), ("a.vortex", &b)]).err(),
        Some(Error::InvalidRun {
            reason: "duplicate data file"
        })
    );
}

#[test]
fn dictionary_blocks_split_across_merged_files() {
    // More terms than one dictionary block, spread over two files, with shared terms.
    let mut a = FileBuilder::default();
    let mut b = FileBuilder::default();
    let mut one = RunBuilder::default();
    one.start_file("a.vortex").expect("start a");
    for index in 0..40_u64 {
        let term = format!("t{index:02}");
        a.add_token(&term, 0).expect("add token");
        a.end_row(3).expect("end row");
        one.add_token(&term, 0).expect("add token");
        one.end_row(3).expect("end row");
    }
    one.start_file("b.vortex").expect("start b");
    for index in (20..70_u64).step_by(2) {
        let term = format!("t{index:02}");
        b.add_token(&term, 0).expect("add token");
        b.add_token(&term, 2).expect("add token");
        b.end_row(5).expect("end row");
        one.add_token(&term, 0).expect("add token");
        one.add_token(&term, 2).expect("add token");
        one.end_row(5).expect("end row");
    }
    let merged = encode_files([("b.vortex", &b), ("a.vortex", &a)]).expect("encode");
    assert_eq!(merged.bytes, one.finish().expect("encode one").bytes);
    let header = Header::decode(&merged.bytes, merged.bytes.len() as u64).expect("decode");
    assert_eq!(header.terms.len(), 55);
    assert_eq!(
        header
            .terms
            .iter()
            .find(|entry| entry.term == "t30")
            .map(|entry| entry.listings.len()),
        Some(2)
    );
}

/// One file of 100 rows; row `i` has the one term `t{i:03}`, so the dictionary has four blocks.
fn hundred_terms() -> EncodedRun {
    let mut builder = RunBuilder::default();
    builder.start_file("a.vortex").expect("start file");
    for row in 0..100 {
        builder
            .add_token(&format!("t{row:03}"), 0)
            .expect("add token");
        builder.end_row(4).expect("end row");
    }
    builder.finish().expect("encode")
}

#[test]
fn the_index_end_is_found_from_the_first_bytes() {
    let run = hundred_terms();
    let size = run.bytes.len() as u64;
    let header_len = Header::byte_len(&run.bytes, size).expect("header size");
    let end = RunHeader::index_end(&run.bytes, size)
        .expect("index end")
        .expect("whole run");
    assert!(end < header_len, "the blocks follow the index");
    // The bytes up to the index end are enough to find it.
    let prefix = usize::try_from(end).expect("end");
    assert_eq!(
        RunHeader::index_end(&run.bytes[..prefix], size).expect("index end"),
        Some(end)
    );
    // The fixed prefix alone is not.
    assert_eq!(RunHeader::index_end(&run.bytes[..20], size), Ok(None));
}

#[test]
fn a_run_header_decodes_without_its_pages_and_pages_decode_alone() {
    let run = hundred_terms();
    let size = run.bytes.len() as u64;
    let end = RunHeader::index_end(&run.bytes, size)
        .expect("index end")
        .expect("whole run");
    let header = RunHeader::decode(&run.bytes[..usize::try_from(end).expect("end")], size)
        .expect("decode without pages");
    let dictionary = &header.dictionary;
    assert_eq!(header.files.len(), 1);
    assert_eq!(dictionary.term_count(), 100);
    // Four blocks fit one page.
    assert_eq!(dictionary.page_count(), 1);

    // One page, decoded from its own bytes, equals the same terms of a full decode.
    let full = Header::decode(&run.bytes, size).expect("full decode");
    let range = dictionary.page_bytes(0);
    let bytes = &run.bytes
        [usize::try_from(range.start).expect("start")..usize::try_from(range.end).expect("end")];
    let page = dictionary.decode_page(0, bytes).expect("decode page 0");
    assert_eq!(page.block_count(), 4);
    let block = page.decode_block(2).expect("decode block 2");
    assert_eq!(block.len(), 32);
    for (decoded, expected) in block.iter().zip(&full.terms[64..96]) {
        assert_eq!(decoded.term, expected.term);
        assert_eq!(
            decoded.listings[0].rows_bytes,
            expected.listings[0].rows_bytes
        );
        assert_eq!(
            decoded.listings[0].positions_bytes,
            expected.listings[0].positions_bytes
        );
    }
    assert_eq!(page.decode_block(3).expect("last block").len(), 4);
    assert_eq!(
        page.decode_block(9).err(),
        Some(Error::BlockNotLoaded { block: 9 })
    );
    // A page cut short loses part of its last block.
    let short = dictionary
        .decode_page(0, &bytes[..bytes.len() - 1])
        .expect("the block index is whole");
    assert!(short.decode_block(3).is_err());
}

#[test]
fn a_term_needs_one_page_and_one_block() {
    use std::ops::Bound;

    let run = hundred_terms();
    let header = RunHeader::decode(&run.bytes, run.bytes.len() as u64).expect("decode");
    let dictionary = &header.dictionary;
    assert_eq!(dictionary.page_of("t050"), Some(0));
    // Before the first term no page can hold a term.
    assert_eq!(dictionary.page_of("a"), None);
    let range = dictionary.page_bytes(0);
    let page = dictionary
        .decode_page(
            0,
            &run.bytes[usize::try_from(range.start).expect("start")
                ..usize::try_from(range.end).expect("end")],
        )
        .expect("decode page");
    assert_eq!(page.block_of("t050"), Some(1));
    assert_eq!(page.block_of("t000"), Some(0));
    assert_eq!(page.block_of("zzz"), Some(3));
    assert_eq!(
        page.blocks_between(
            Bound::Included(b"t030".as_slice()),
            Bound::Excluded(b"t070".as_slice())
        ),
        0..3
    );
    assert_eq!(
        page.blocks_between(Bound::Unbounded, Bound::Unbounded),
        0..4
    );
}

#[test]
fn pages_hold_at_most_64_blocks_and_32_kib() {
    use std::ops::Bound;

    // 20,000 terms: 625 blocks. Short terms fill pages by block count, long ones by size.
    for width in [8, 400] {
        let words = (0..20_000)
            .map(|word| format!("{word:0width$}"))
            .collect::<Vec<_>>();
        let mut builder = RunBuilder::default();
        builder.start_file("a.vortex").expect("start file");
        for word in &words {
            builder.add_token(word, 0).expect("add token");
            builder.end_row(4).expect("end row");
        }
        let run = builder.finish().expect("encode");
        let size = run.bytes.len() as u64;
        let header = RunHeader::decode(&run.bytes, size).expect("decode");
        let dictionary = &header.dictionary;
        assert!(dictionary.page_count() > 1, "{width}");
        let mut terms = Vec::new();
        let mut blocks_per_page = Vec::new();
        for index in 0..dictionary.page_count() {
            let range = dictionary.page_bytes(index);
            let bytes = &run.bytes[usize::try_from(range.start).expect("start")
                ..usize::try_from(range.end).expect("end")];
            let page = dictionary.decode_page(index, bytes).expect("decode page");
            blocks_per_page.push(page.block_count());
            // A page of two blocks or more stays within the target.
            assert!(page.block_count() <= 64);
            assert!(page.block_count() == 1 || range.end - range.start <= 32 << 10);
            let first = terms.len();
            for block in 0..page.block_count() {
                terms.extend(page.decode_block(block).expect("decode block"));
            }
            assert_eq!(dictionary.page_of(&terms[first].term), Some(index));
        }
        // Short terms: full pages of 64 blocks. Long terms: about 2.5 blocks of 13 KiB each.
        if width == 8 {
            assert_eq!(blocks_per_page[0], 64);
        } else {
            assert!(blocks_per_page[0] < 64);
        }
        assert_eq!(
            terms.iter().map(|entry| &entry.term).collect::<Vec<_>>(),
            words.iter().collect::<Vec<_>>()
        );
        let bound = Bound::Included(words[7_777].as_bytes());
        assert_eq!(dictionary.pages_between(bound, bound).len(), 1);
        let full = Header::decode(&run.bytes, size).expect("full decode");
        assert_eq!(full.terms.len(), 20_000);
    }
}
