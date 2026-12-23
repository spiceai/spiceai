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

// Independent v2 fixture for three rows: [NULL, "fox red xx fox"] in a.vortex,
// and ["red"] in b.vortex. The analyzer drops "xx" and preserves its position.
// Each posting list is varints: row delta, frequency, first position, position deltas.
fn fixture() -> Vec<u8> {
    let words =
        |values: &[u64]| -> Vec<u8> { values.iter().flat_map(|word| word.to_le_bytes()).collect() };
    [
        &words(&[3, 65])[..],
        // Postings bytes; 2 files: name, rows.
        &[10, 2, 8],
        b"a.vortex",
        &[2, 8],
        b"b.vortex",
        &[1],
        // 2 terms, 1 block, 18 block bytes; block 0: first term, offset 0, postings 0.
        &[2, 1, 18, 3],
        b"fox",
        &[0, 0],
        // fox: no shared prefix, 3 suffix bytes; 1 list: file 0, 4 bytes.
        &[0, 3],
        b"fox",
        &[1, 0, 4],
        // red: 2 lists: file 0, 3 bytes; file 0 + 1, 3 bytes.
        &[0, 3],
        b"red",
        &[2, 0, 3, 1, 3],
        // fox in a: row 1, 2 positions: 0, 3.
        &[1, 2, 0, 3],
        // red in a: row 1, 1 position: 1. red in b: row 0, 1 position: 0.
        &[1, 1, 1, 0, 1, 0],
        &words(&[0, 14, 3]),
    ]
    .concat()
}

#[test]
fn encoding_matches_v3_fixture() {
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
            byte_len: 3,
            tokens: &[Token {
                term: "red",
                position: 0,
            }],
        }],
    };
    let run = encode_run(&[file_b, file_a]).expect("encode input files");
    let expected = fixture();
    assert_eq!(run.bytes, expected);
    assert_eq!(run.row_count, 3);
    assert_eq!(run.bytes.len() as u64, 99);
    let digest = blake3::hash(&expected).to_hex();
    assert_eq!(run.run_name(), format!("{digest}.fts"));
    let key = BODY.index_key();
    let key_bytes =
        b"cayenne:full-text-index\x03\0\0\0\0\0\0\0\x04\0\0\0\0\0\0\0bodytest-analyzer-v1";
    assert_eq!(key, format!("fts-v3-{}", blake3::hash(key_bytes).to_hex()));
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
    assert_eq!(Header::byte_len(&bytes[..16], 99), Ok(65));
    let header = Header::decode(&bytes[..65], 99).expect("decode header only");
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count, file.row_lengths.clone()))
            .collect::<Vec<_>>(),
        [("a.vortex", 2, 75..91), ("b.vortex", 1, 91..99)]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .map(|entry| entry.term.as_str())
            .collect::<Vec<_>>(),
        ["fox", "red"]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .flat_map(|entry| &entry.listings)
            .map(|list| (list.file_id, list.bytes.clone()))
            .collect::<Vec<_>>(),
        [(0, 65..69), (0, 69..72), (1, 72..75)]
    );
    assert_eq!(header.postings, 65..75);
}

#[test]
fn malformed_headers_fail_before_requesting_body_ranges() {
    let mut bytes = fixture();
    assert_eq!(
        Header::decode(&bytes[..64], 99).err(),
        Some(Error::InvalidRun {
            reason: "truncated header"
        })
    );
    bytes[0] = 2;
    assert_eq!(
        Header::decode(&bytes, 99).err(),
        Some(Error::UnsupportedEncoding { encoding: 2 })
    );
    bytes[0] = 3;
    // red's second list is longer than the postings section.
    bytes[64] = 127;
    assert_eq!(
        Header::decode(&bytes, 99).err(),
        Some(Error::InvalidRun {
            reason: "invalid posting list"
        })
    );
    bytes[64] = 3;
    // "red" becomes "aed", which sorts before "fox".
    bytes[57] = b'a';
    assert_eq!(
        Header::decode(&bytes, 99).err(),
        Some(Error::InvalidRun {
            reason: "terms out of order"
        })
    );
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
    assert_eq!(header.postings, 31..31);
    assert_eq!(header.files[0].row_lengths, 31..47);
    assert_eq!(
        &run.bytes[31..47],
        &[0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0]
    );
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
fn absorbed_single_file_builders_encode_like_one_build() {
    // Each file is built alone under a placeholder name, then absorbed under its final name.
    let mut a = RunBuilder::default();
    a.start_file("tmp/a").expect("start a");
    a.end_row(0).expect("null row");
    for (term, position) in [("fox", 0), ("red", 1), ("fox", 3)] {
        a.add_token(term, position).expect("add token");
    }
    a.end_row(14).expect("end row");
    let mut b = RunBuilder::default();
    b.start_file("tmp/b").expect("start b");
    b.add_token("red", 0).expect("add token");
    b.end_row(3).expect("end row");

    let mut run = RunBuilder::default();
    run.absorb(b, &["b.vortex"]).expect("absorb b");
    run.absorb(a, &["a.vortex"]).expect("absorb a");
    assert_eq!(run.row_count(), 3);
    assert_eq!(run.finish().expect("encode").bytes, fixture());
}

/// Dictionary blocks where only block `.0` is loaded.
struct Only<'a>(usize, &'a crate::ContiguousBlocks<'a>);
impl crate::DictionaryBlocks for Only<'_> {
    fn block(&self, index: &crate::DictionaryIndex, block: usize) -> Option<&[u8]> {
        (block == self.0)
            .then(|| self.1.block(index, block))
            .flatten()
    }
}

#[test]
fn dictionary_lookups_cross_block_boundaries() {
    // 100 terms in 4 blocks; term i occurs in row i.
    let words: Vec<String> = (0..100).map(|i| format!("t{i:03}")).collect();
    let tokens: Vec<[Token<'_>; 1]> = words
        .iter()
        .map(|term| [Token { term, position: 0 }])
        .collect();
    let rows: Vec<IndexedRow<'_>> = tokens
        .iter()
        .map(|tokens| IndexedRow {
            byte_len: 4,
            tokens,
        })
        .collect();
    let run = encode_run(&[IndexedFile {
        name: "a.vortex",
        rows: &rows,
    }])
    .expect("encode run");
    let size = run.bytes.len() as u64;
    let header = crate::RunHeader::decode(&run.bytes, size).expect("decode");
    let index = &header.dictionary;
    assert_eq!(index.len(), 100);
    assert_eq!(index.block_count(), 4);
    // The index ends where the blocks start, and can be found from a short prefix.
    let index_end = crate::RunHeader::index_end(&run.bytes, size)
        .expect("index end")
        .expect("whole run is enough");
    assert_eq!(index_end, index.blocks_section().start);
    assert_eq!(
        crate::RunHeader::index_end(&run.bytes[..20], size).expect("short prefix"),
        None
    );
    // Decoding needs only the bytes up to the end of the index.
    let short = &run.bytes[..usize::try_from(index_end).expect("fits")];
    assert_eq!(
        crate::RunHeader::decode(short, size)
            .expect("decode without blocks")
            .dictionary
            .blocks_section(),
        index.blocks_section()
    );
    let section = index.blocks_section();
    let all_blocks = crate::ContiguousBlocks(
        &run.bytes[usize::try_from(section.start).expect("fits")
            ..usize::try_from(section.end).expect("fits")],
    );
    let dictionary = crate::Dictionary {
        index,
        blocks: &all_blocks,
    };
    let mut previous_end = index.postings().start;
    for word in &words {
        let lists = dictionary.get(word).expect("lookup").expect("term present");
        assert_eq!(lists.len(), 1);
        assert_eq!(lists[0].bytes.start, previous_end, "{word}");
        previous_end = lists[0].bytes.end;
    }
    assert_eq!(previous_end, index.postings().end);
    for missing in ["a", "t", "t0315", "t099a", "u"] {
        assert_eq!(dictionary.get(missing).expect("lookup"), None, "{missing}");
    }
    // A batch lookup over several blocks, unsorted, with misses and a repeated term, agrees
    // with one lookup per term.
    let mut batch: Vec<String> = words.iter().rev().step_by(3).cloned().collect();
    batch.extend(["a", "t", "t0315", "t099a", "u", "t050", "t050"].map(str::to_owned));
    let many = dictionary.get_many(&batch).expect("batch lookup");
    for (term, lists) in batch.iter().zip(&many) {
        assert_eq!(*lists, dictionary.get(term).expect("lookup"), "{term}");
    }
    assert!(many.iter().filter(|lists| lists.is_some()).count() > 30);
    // A scan from inside block 1 to inside block 2 needs only those blocks.
    let lower = std::ops::Bound::Excluded("t040".as_bytes());
    let upper = std::ops::Bound::Included("t070".as_bytes());
    assert_eq!(index.blocks_between(lower, upper), 1..3);
    let mut seen = Vec::new();
    dictionary
        .for_each_between(lower, upper, |term, _| {
            seen.push(term.to_owned());
            std::ops::ControlFlow::Continue(())
        })
        .expect("scan");
    assert_eq!(seen, words[41..=70]);

    // With only some blocks loaded, a lookup reads its own block and nothing else.
    for (word, block) in [
        ("t000", 0),
        ("t031", 0),
        ("t032", 1),
        ("t063", 1),
        ("t099", 3),
    ] {
        let term = std::ops::Bound::Included(word.as_bytes());
        assert_eq!(index.blocks_between(term, term), block..block + 1, "{word}");
        let only = Only(block, &all_blocks);
        let sparse = crate::Dictionary {
            index,
            blocks: &only,
        };
        assert!(sparse.get(word).expect("lookup").is_some(), "{word}");
    }
    // A term between the last term of block 0 and the first of block 1 needs block 0 only.
    let gap = std::ops::Bound::Included("t031a".as_bytes());
    assert_eq!(index.blocks_between(gap, gap), 0..1);
    let only = Only(0, &all_blocks);
    let sparse = crate::Dictionary {
        index,
        blocks: &only,
    };
    assert_eq!(sparse.get("t031a").expect("lookup"), None);
    assert!(matches!(
        sparse.get("t050"),
        Err(crate::Error::BlockNotLoaded { block: 1 })
    ));
    // The eager decode lists every term, in order.
    let all = Header::decode(&run.bytes, run.bytes.len() as u64).expect("decode all");
    assert_eq!(
        all.terms
            .iter()
            .map(|entry| entry.term.as_str())
            .collect::<Vec<_>>(),
        words
    );
}
