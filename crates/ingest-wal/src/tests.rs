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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::engine::Engine;
use crate::format::{BLOCK, FRAME_HEADER, checksum, frame_len};
use crate::sim::{Rng, SimDisk};
use crate::storage::{SegmentFile, Storage};
use crate::{Error, Log, Options, Unreadable};

type Records = Vec<(u64, Vec<u8>)>;

fn options(blocks: usize, max_segments: usize) -> Options {
    Options {
        segment_bytes: blocks * BLOCK,
        max_segments,
        max_group_bytes: 2 * BLOCK,
        recovered_size: None,
    }
}

fn open(
    disk: &SimDisk,
    options: Options,
    from_seq: u64,
) -> (Result<Engine<SimDisk>, Error>, Records) {
    let mut records = Records::new();
    let engine = Engine::open(
        disk.clone(),
        options,
        None,
        from_seq,
        &mut |seq, payload| {
            records.push((seq, payload.to_vec()));
        },
    );
    (engine, records)
}

fn at(value: u64) -> usize {
    usize::try_from(value).expect("a small number")
}

fn payload(tag: u64, len: usize) -> Vec<u8> {
    let mut rng = Rng(tag.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    (0..len).map(|_| rng.next().to_le_bytes()[0]).collect()
}

#[test]
fn power_loss_splits_an_unaligned_write_at_the_device_sector_boundary() {
    let mut seen = BTreeSet::new();
    for seed in 1..=16 {
        let disk = SimDisk::default();
        let mut file = disk.create(0, 10 * 512).expect("create simulated segment");
        file.write_at(4600, &[0xa5; 32])
            .expect("write across two device sectors");
        disk.power_loss(&mut Rng(seed));
        seen.insert(disk.durable(0)[4600..4632].to_vec());
    }

    let expected = BTreeSet::from([
        vec![0; 32],
        vec![0xa5; 8].into_iter().chain(vec![0; 24]).collect(),
        vec![0; 8].into_iter().chain(vec![0xa5; 24]).collect(),
        vec![0xa5; 32],
    ]);
    assert_eq!(seen, expected);
}

#[test]
fn a_reopened_log_replays_the_records_that_were_not_released() {
    let disk = SimDisk::default();
    let (engine, records) = open(&disk, options(4, 4), 1);
    let mut engine = engine.expect("open an empty log");
    assert_eq!(records, vec![]);

    let sent: Vec<Vec<u8>> = (1..=7)
        .map(|seq| payload(seq, 900 * at(seq) % 2500))
        .collect();
    let mut taken = 0;
    while taken < sent.len() {
        let group: Vec<&[u8]> = sent[taken..].iter().map(Vec::as_slice).collect();
        taken += engine.append(&group).expect("append a group");
    }
    assert_eq!(engine.next_seq(), 8);
    engine.release_through(2);
    drop(engine);

    let (engine, records) = open(&disk, options(4, 4), 3);
    let expected: Records = (3..=7)
        .map(|seq| (seq, sent[at(seq) - 1].clone()))
        .collect();
    assert_eq!(records, expected);
    assert_eq!(engine.expect("reopen").next_seq(), 8);
}

#[test]
fn a_full_log_takes_no_record_until_a_release_frees_a_segment() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 2), 1).0.expect("open");
    let record = payload(1, 3000);
    let group: [&[u8]; 1] = [&record];
    assert_eq!(engine.append(&group).expect("first segment"), 1);
    assert_eq!(engine.append(&group).expect("second segment"), 1);
    assert_eq!(engine.append(&group).expect("a full log"), 0);
    assert_eq!(engine.next_seq(), 3);

    engine.release_through(1);
    assert_eq!(engine.append(&group).expect("after the release"), 1);
    drop(engine);

    let (engine, records) = open(&disk, options(2, 2), 2);
    assert_eq!(records, vec![(2, record.clone()), (3, record.clone())]);
    assert_eq!(engine.expect("reopen").next_seq(), 4);
}

#[test]
fn an_idle_witness_preserves_the_release_that_preceded_its_roll() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 2), 1).0.expect("open");
    let record = payload(1, 3000);
    let group: [&[u8]; 1] = [&record];
    assert_eq!(engine.append(&group).expect("first acknowledgement"), 1);
    engine.release_through(1);
    engine.witness().expect("idle witness and successor roll");
    assert_eq!(
        engine.append(&group).expect("append after the idle roll"),
        1
    );
    assert_eq!(engine.next_seq(), 3);
}

/// Three records, each a write of its own, with a byte of the second one changed on the device.
fn second_of_three_unreadable() -> (SimDisk, Vec<Vec<u8>>) {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    for record in &sent {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    drop(engine);
    disk.flip(0, 2 * BLOCK + 40);
    (disk, sent)
}

fn first_segment() -> std::path::PathBuf {
    std::path::PathBuf::from("sim/000000.seg")
}

#[test]
fn an_acknowledged_record_that_cannot_be_read_is_reported_and_the_rest_is_read() {
    let (disk, sent) = second_of_three_unreadable();
    let before = disk.durable(0);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    let mut engine = engine.expect("the log opens to be read");
    assert_eq!(
        engine.unreadable(),
        Some(&Unreadable {
            path: first_segment(),
            seq: 2,
            records: 1,
        })
    );
    assert_eq!(engine.skipped(), 0);
    match engine.append(&[b"more".as_slice()]) {
        Err(Error::Unreadable { path, seq: 2 }) => assert_eq!(path, first_segment()),
        other => panic!("expected the append to be refused, got {other:?}"),
    }
    assert_eq!(
        disk.durable(0),
        before,
        "the segment's file is left as it is"
    );

    // The same is found at each open until the file is put right or taken away.
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    assert_eq!(
        engine
            .expect("open")
            .unreadable()
            .map(|found| found.records),
        Some(1)
    );
    assert_eq!(disk.durable(0), before);
}

#[test]
fn a_record_that_cannot_be_read_and_was_released_is_not_reported() {
    let (disk, sent) = second_of_three_unreadable();
    let (engine, records) = open(&disk, options(8, 2), 3);
    assert_eq!(records, vec![(3, sent[2].clone())]);
    let mut engine = engine.expect("open");
    assert_eq!(engine.unreadable(), None);
    assert_eq!(engine.skipped(), 0);
    assert_eq!(engine.append(&[b"four".as_slice()]).expect("append"), 1);
    drop(engine);
    assert_eq!(
        open(&disk, options(8, 2), 3).1,
        vec![(3, sent[2].clone()), (4, b"four".to_vec())]
    );
}

#[test]
fn a_log_whose_unreadable_file_is_put_right_reads_every_record() {
    let (disk, sent) = second_of_three_unreadable();
    drop(
        open(&disk, options(8, 2), 1)
            .0
            .expect("the log opens to be read"),
    );
    assert!(
        disk.durable(1).iter().any(|byte| *byte != 0),
        "precondition: a copy of the readable records was kept"
    );

    disk.flip(0, 2 * BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    let all: Records = (1..).zip(sent.iter().cloned()).collect();
    assert_eq!(records, all);
    let mut engine = engine.expect("open");
    assert_eq!(engine.unreadable(), None);
    assert_eq!(engine.skipped(), 0);
    assert!(
        disk.durable(1).iter().all(|byte| *byte == 0),
        "the kept copy is wiped for reuse"
    );
    assert_eq!(engine.append(&[b"four".as_slice()]).expect("append"), 1);
    drop(engine);
    let (_, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records.len(), 4);
    assert_eq!(records[3], (4, b"four".to_vec()));
}

#[test]
fn a_log_whose_unreadable_file_is_taken_away_goes_on_without_its_unreadable_records() {
    let (disk, sent) = second_of_three_unreadable();
    drop(
        open(&disk, options(8, 2), 1)
            .0
            .expect("the log opens to be read"),
    );
    let taken = disk.remove(0).expect("the segment's file");

    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    let mut engine = engine.expect("open");
    assert_eq!(engine.unreadable(), None);
    assert_eq!(engine.skipped(), 1);
    assert_eq!(engine.next_seq(), 4, "no record is numbered as a lost one");
    assert_eq!(engine.append(&[b"four".as_slice()]).expect("append"), 1);
    drop(engine);

    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(
        records,
        vec![
            (1, sent[0].clone()),
            (3, sent[2].clone()),
            (4, b"four".to_vec())
        ]
    );
    assert_eq!(engine.expect("reopen").skipped(), 1);
    let (engine, records) = open(&disk, options(8, 2), 3);
    assert_eq!(records, vec![(3, sent[2].clone()), (4, b"four".to_vec())]);
    assert_eq!(
        engine.expect("reopen past the lost record").skipped(),
        0,
        "a lost record before the ones asked for is not counted"
    );

    // Put back after the log went on without it, the file is refused: one of the two would
    // have to be dropped.
    disk.put(0, taken);
    match open(&disk, options(8, 2), 1).0 {
        Err(Error::Inconsistent { reason, .. }) => {
            assert_eq!(reason, "repeats a segment number");
        }
        other => panic!("expected the file to be refused, got {:?}", other.err()),
    }
}

#[test]
fn a_file_put_back_with_other_records_unreadable_is_read_as_it_is_now() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=4).map(|seq| payload(seq, 100)).collect();
    for record in &sent {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    drop(engine);
    disk.flip(0, 2 * BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(
        records.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        [1, 3, 4]
    );
    assert_eq!(
        engine
            .expect("the log opens to be read")
            .unreadable()
            .map(|found| found.seq),
        Some(2)
    );
    let first_copy = disk.durable(1);

    // The second record is put right, and the third cannot be read.
    disk.flip(0, 2 * BLOCK + 40);
    disk.flip(0, 3 * BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    let now_read = vec![
        (1, sent[0].clone()),
        (2, sent[1].clone()),
        (4, sent[3].clone()),
    ];
    assert_eq!(records, now_read);
    assert_eq!(
        engine.expect("the log opens to be read").unreadable(),
        Some(&Unreadable {
            path: first_segment(),
            seq: 3,
            records: 1,
        })
    );
    assert!(
        disk.durable(1).iter().all(|byte| *byte == 0),
        "the copy of the file as it was is dropped"
    );
    assert_ne!(disk.durable(2), first_copy);

    // Opened again, the file reads the same: the copy stays as it is.
    let copy = disk.durable(2);
    drop(
        open(&disk, options(8, 2), 1)
            .0
            .expect("the log opens to be read"),
    );
    assert_eq!(disk.durable(2), copy);
    assert_eq!(disk.slots().expect("slots"), vec![0, 1, 2]);

    disk.remove(0).expect("the segment's file");
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, now_read);
    let engine = engine.expect("open");
    assert_eq!((engine.skipped(), engine.next_seq()), (1, 5));
}

#[test]
fn records_after_an_unreadable_one_in_the_same_write_are_read() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=4).map(|seq| payload(seq, 100)).collect();
    let group: Vec<&[u8]> = sent.iter().map(Vec::as_slice).collect();
    assert_eq!(engine.append(&group).expect("one group of four"), 4);
    idle(&mut engine);
    drop(engine);
    // Records 2 and 3 of the group: each frame is 136 bytes, after a 32-byte header.
    disk.flip(0, BLOCK + 136 + 40);
    disk.flip(0, BLOCK + 2 * 136 + 40);

    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (4, sent[3].clone())]);
    assert_eq!(
        engine.expect("the log opens to be read").unreadable(),
        Some(&Unreadable {
            path: first_segment(),
            seq: 2,
            records: 2,
        })
    );

    disk.remove(0).expect("the segment's file");
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (4, sent[3].clone())]);
    let mut engine = engine.expect("open");
    assert_eq!((engine.skipped(), engine.next_seq()), (2, 5));
    assert_eq!(engine.append(&[b"five".as_slice()]).expect("append"), 1);
    drop(engine);
    let (engine, records) = open(&disk, options(8, 2), 4);
    assert_eq!(records, vec![(4, sent[3].clone()), (5, b"five".to_vec())]);
    assert_eq!(engine.expect("reopen").skipped(), 0);
}

#[test]
fn an_unreadable_record_in_an_earlier_segment_leaves_the_later_ones_read() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 4), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 3000)).collect();
    for record in &sent {
        assert_eq!(
            engine.append(&[record.as_slice()]).expect("a segment each"),
            1
        );
    }
    drop(engine);
    disk.flip(1, BLOCK + 40);

    let (engine, records) = open(&disk, options(2, 4), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    assert_eq!(
        engine.expect("the log opens to be read").unreadable(),
        Some(&Unreadable {
            path: std::path::PathBuf::from("sim/000001.seg"),
            seq: 2,
            records: 1,
        })
    );

    disk.remove(1).expect("the second segment's file");
    let (engine, records) = open(&disk, options(2, 4), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    let mut engine = engine.expect("open");
    assert_eq!((engine.skipped(), engine.next_seq()), (1, 4));
    assert_eq!(engine.append(&[b"four".as_slice()]).expect("append"), 1);
    drop(engine);
    assert_eq!(open(&disk, options(2, 4), 1).1.len(), 3);
}

#[test]
fn a_segment_file_that_is_gone_without_a_kept_copy_is_reported() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 4), 1).0.expect("open");
    for seq in 1..=3 {
        let record = payload(seq, 3000);
        assert_eq!(
            engine.append(&[record.as_slice()]).expect("a segment each"),
            1
        );
    }
    drop(engine);
    disk.remove(1).expect("the second segment's file");

    match open(&disk, options(2, 4), 1).0 {
        Err(Error::MissingRecords {
            path,
            from_seq: 2,
            oldest: 3,
        }) => assert_eq!(path, std::path::PathBuf::from("sim/000002.seg")),
        other => panic!("expected record 2 to be missing, got {:?}", other.err()),
    }
}

#[test]
fn a_power_loss_while_the_copy_is_kept_changes_nothing() {
    let (disk, sent) = second_of_three_unreadable();
    let before = disk.durable(0);
    // The copy is the open's only write: it fails, and so does the open.
    disk.fail_after(0);
    assert!(matches!(
        open(&disk, options(8, 2), 1).0,
        Err(Error::Io {
            action: "create",
            ..
        })
    ));
    disk.power_loss(&mut Rng(7));
    assert_eq!(disk.durable(0), before);

    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    assert_eq!(
        engine.expect("open").unreadable().map(|found| found.seq),
        Some(2)
    );
}

#[test]
fn a_corrupted_acknowledged_tail_is_preserved_and_refuses_writes() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=2).map(|seq| payload(seq, 100)).collect();
    for record in &sent {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    drop(engine);

    disk.flip(0, 2 * BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone())]);
    let mut engine = engine.expect("keep the damaged segment");
    assert_eq!(engine.unreadable().map(|record| record.seq), Some(2));
    assert_eq!(
        engine
            .append(&[&payload(3, 100)])
            .expect_err("refuse after damage")
            .to_string(),
        format!(
            "record 2 of '{}' failed its checksum",
            first_segment().display()
        )
    );
    assert_ne!(disk.durable(0)[2 * BLOCK + 40], 0);
    drop(engine);
    let (reopened, replayed) = open(&disk, options(8, 2), 1);
    assert_eq!(replayed, vec![(1, sent[0].clone())]);
    assert_eq!(
        reopened
            .expect("reopen")
            .unreadable()
            .map(|record| record.seq),
        Some(2)
    );
}

#[test]
fn a_damaged_record_after_group_padding_keeps_later_group_records() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    assert_eq!(engine.append(&[&sent[0]]).expect("first group"), 1);
    assert_eq!(
        engine
            .append(&[sent[1].as_slice(), sent[2].as_slice()])
            .expect("second group"),
        2
    );
    drop(engine);

    disk.flip(0, 2 * BLOCK + 40);
    let (engine, rows) = open(&disk, opts, 1);
    assert_eq!(rows, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    let engine = engine.expect("replay around damaged record");
    assert_eq!(
        engine
            .unreadable()
            .map(|record| (record.seq, record.records)),
        Some((2, 1))
    );
}

#[test]
fn a_torn_unacknowledged_tail_does_not_claim_a_lost_record() {
    let opts = options(8, 2);
    let first = payload(1, 100);
    let second = payload(2, 3000);
    let mut saw_torn_tail = false;
    for seed in 1..=32 {
        let disk = SimDisk::default();
        let mut engine = open(&disk, opts, 1).0.expect("open");
        assert_eq!(engine.append(&[&first]).expect("acknowledge first"), 1);
        disk.fail_after(1);
        assert!(matches!(
            engine.append(&[&second]),
            Err(Error::Io { action: "sync", .. })
        ));
        drop(engine);
        disk.power_loss(&mut Rng(seed));
        let image = disk.durable(0);
        let had_partial_header = image[2 * BLOCK..2 * BLOCK + FRAME_HEADER]
            .iter()
            .any(|byte| *byte != 0);
        let (engine, records) = open(&disk, opts, 1);
        assert!(
            records == vec![(1, first.clone())]
                || records == vec![(1, first.clone()), (2, second.clone())],
            "seed {seed}: {records:?}"
        );
        saw_torn_tail |= had_partial_header && records.len() == 1;
        let mut engine = engine.expect("reopen torn, unacknowledged tail");
        assert!(engine.unreadable().is_none(), "seed {seed}");
        assert_eq!(engine.next_seq(), records.len() as u64 + 1, "seed {seed}");
        assert_eq!(engine.append(&[b"later"]).expect("continue"), 1);
    }
    assert!(
        saw_torn_tail,
        "a seeded power loss must tear the second record"
    );
}

#[test]
fn an_acknowledged_tail_with_a_damaged_header_is_not_erased() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    for seq in 1..=2 {
        assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
    }
    drop(engine);

    disk.flip(0, 2 * BLOCK);
    let before = disk.durable(0);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, payload(1, 100))]);
    let mut engine = engine.expect("preserve damaged tail");
    assert_eq!(engine.unreadable().map(|record| record.seq), Some(2));
    assert!(matches!(
        engine.append(&[b"later"]),
        Err(Error::Unreadable { seq: 2, .. })
    ));
    assert_eq!(disk.durable(0), before);
}

#[test]
fn an_acknowledged_tail_with_a_zeroed_sector_is_not_erased() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    for seq in 1..=2 {
        assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
    }
    drop(engine);

    let mut segment = disk.remove(0).expect("segment");
    segment[2 * BLOCK..2 * BLOCK + 512].fill(0);
    disk.put(0, segment);
    let before = disk.durable(0);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, payload(1, 100))]);
    let mut engine = engine.expect("preserve zeroed tail");
    assert_eq!(engine.unreadable().map(|record| record.seq), Some(2));
    assert!(matches!(
        engine.append(&[b"later"]),
        Err(Error::Unreadable { seq: 2, .. })
    ));
    assert_eq!(disk.durable(0), before);
}

#[test]
fn a_first_acknowledged_record_with_a_zeroed_sector_is_not_reused() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    assert_eq!(engine.append(&[&payload(1, 3000)]).expect("append"), 1);
    drop(engine);

    let mut segment = disk.remove(0).expect("segment");
    segment[BLOCK..BLOCK + 512].fill(0);
    disk.put(0, segment);
    let before = disk.durable(0);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, [] as [(u64, std::vec::Vec<u8>); 0]);
    let mut engine = engine.expect("preserve zeroed first record");
    assert_eq!(engine.unreadable().map(|record| record.seq), Some(1));
    assert!(matches!(
        engine.append(&[b"later"]),
        Err(Error::Unreadable { seq: 1, .. })
    ));
    assert_eq!(disk.durable(0), before);
}

#[test]
fn a_zeroed_header_with_a_damaged_header_witness_keeps_the_inline_evidence() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    assert_eq!(engine.append(&[&payload(1, 3000)]).expect("append"), 1);
    drop(engine);

    let mut segment = disk.remove(0).expect("segment");
    segment[BLOCK..BLOCK + 512].fill(0);
    segment[BLOCK - FRAME_HEADER + 24] ^= 1;
    disk.put(0, segment);
    let before = disk.durable(0);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, [] as [(u64, std::vec::Vec<u8>); 0]);
    let mut engine = engine.expect("preserve damaged record");
    assert_eq!(engine.unreadable().map(|record| record.seq), Some(1));
    assert!(matches!(
        engine.append(&[b"later"]),
        Err(Error::Unreadable { seq: 1, .. })
    ));
    assert_eq!(disk.durable(0), before);
}

#[test]
fn unknown_record_boundaries_after_a_zeroed_header_are_preserved() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    assert_eq!(
        engine
            .append(&sent.iter().map(Vec::as_slice).collect::<Vec<_>>())
            .expect("group"),
        3
    );
    drop(engine);

    let mut segment = disk.remove(0).expect("segment");
    segment[BLOCK..BLOCK + FRAME_HEADER].fill(0);
    disk.put(0, segment);
    let before = disk.durable(0);
    let (engine, records) = open(&disk, opts, 1);
    // The first length is gone, so scanning payload bytes for a frame-shaped
    // value could serve arbitrary input as a row. Keep the complete group for
    // repair and refuse new writes instead.
    assert_eq!(records, [] as [(u64, std::vec::Vec<u8>); 0]);
    let mut engine = engine.expect("preserve the group");
    assert_eq!(
        engine
            .unreadable()
            .map(|record| (record.seq, record.records)),
        Some((1, 3))
    );
    assert!(matches!(
        engine.append(&[b"later"]),
        Err(Error::Unreadable { seq: 1, .. })
    ));
    assert_eq!(disk.durable(0), before);
}

fn rewrite_header(disk: &SimDisk, slot: u32, change: impl FnOnce(&mut [u8])) {
    let mut block = disk.durable(slot)[..BLOCK].to_vec();
    change(&mut block);
    let mut file = Storage::open(disk, slot).expect("open the segment").0;
    file.write_at(0, &block).expect("write the header");
    file.sync().expect("sync the header");
}

#[test]
fn a_segment_of_a_newer_format_is_refused_and_left_alone() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
    drop(engine);
    rewrite_header(&disk, 0, |block| {
        block[8] = 3;
        let mut log_id = [0; 16];
        log_id.copy_from_slice(&block[16..32]);
        let sum = checksum(&log_id, &block[..48], &block[56..80]);
        block[48..56].copy_from_slice(&sum.to_le_bytes());
    });
    let before = disk.durable(0);

    match open(&disk, options(4, 2), 1).0 {
        Err(Error::Inconsistent { reason, .. }) => {
            assert_eq!(reason, "was written by a newer version of the log");
        }
        other => panic!("expected the segment to be refused, got {:?}", other.err()),
    }
    assert_eq!(disk.durable(0), before);
}

#[test]
fn a_segment_with_a_damaged_version_and_checksum_is_read_by_its_records() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
    drop(engine);
    let written = disk.durable(0);
    rewrite_header(&disk, 0, |block| {
        block[8] ^= 1;
        block[48] ^= 1;
    });

    let (engine, records) = open(&disk, options(4, 2), 1);
    assert_eq!(records, vec![(1, b"record".to_vec())]);
    assert_eq!(engine.expect("recover from intact frames").next_seq(), 2);
    assert_eq!(disk.durable(0)[..BLOCK], written[..BLOCK]);
}

/// Seven records over three segments, in slots 0 to 2: records 1 to 3, 4 to 6, and 7.
fn seven_records_in_three_segments() -> (SimDisk, Vec<Vec<u8>>) {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 3), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=7).map(|seq| payload(seq, 100)).collect();
    for record in &sent {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    (disk, sent)
}

#[test]
fn a_segment_with_a_damaged_header_is_read_by_its_records_and_gets_its_header_back() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
    drop(engine);
    let written = disk.durable(0);
    rewrite_header(&disk, 0, |block| block[33] ^= 1);

    let (engine, records) = open(&disk, options(4, 2), 1);
    let mut engine = engine.expect("the segment is known by the record it starts with");
    assert_eq!(records, vec![(1, b"record".to_vec())]);
    assert_eq!(engine.unreadable(), None);
    assert_eq!(
        disk.durable(0)[..BLOCK],
        written[..BLOCK],
        "the header is as the log wrote it"
    );
    assert_eq!(engine.append(&[b"more".as_slice()]).expect("append"), 1);
    drop(engine);

    let (engine, records) = open(&disk, options(4, 2), 1);
    assert_eq!(
        records,
        vec![(1, b"record".to_vec()), (2, b"more".to_vec())]
    );
    assert_eq!(engine.expect("open").next_seq(), 3);
}

#[test]
fn a_damaged_header_of_any_segment_leaves_every_record_read() {
    for damaged in 0..3_u32 {
        let (disk, sent) = seven_records_in_three_segments();
        let written = disk.durable(damaged);
        rewrite_header(&disk, damaged, |block| block[33] ^= 1);

        let (engine, records) = open(&disk, options(4, 3), 1);
        let mut engine = engine.unwrap_or_else(|error| panic!("slot {damaged}: {error}"));
        let expected: Records = (1..).zip(sent.iter().cloned()).collect();
        assert_eq!(records, expected, "slot {damaged}");
        assert_eq!(engine.next_seq(), 8, "slot {damaged}");
        assert_eq!(
            disk.durable(damaged)[..BLOCK],
            written[..BLOCK],
            "slot {damaged}: the header is as the log wrote it"
        );
        assert_eq!(
            engine.append(&[b"next".as_slice()]).expect("append"),
            1,
            "slot {damaged}"
        );
    }
}

#[test]
fn a_damaged_header_of_the_segment_a_log_is_read_from_leaves_its_records_read() {
    let (disk, sent) = seven_records_in_three_segments();
    rewrite_header(&disk, 1, |block| block[33] ^= 1);

    let (engine, records) = open(&disk, options(4, 3), 5);
    let expected: Records = (5..).zip(sent[4..].iter().cloned()).collect();
    assert_eq!(records, expected);
    assert_eq!(engine.expect("open").next_seq(), 8);
}

#[test]
fn a_released_segment_with_a_damaged_header_is_not_taken_for_a_later_one() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=7).map(|seq| payload(seq, 100)).collect();
    for record in &sent[..6] {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    // Records 1 to 3 are stored elsewhere: slot 0 still holds them, and is free for the next
    // segment. Its header is damaged as a header torn while the next segment starts would be.
    engine.release_through(3);
    drop(engine);
    rewrite_header(&disk, 0, |block| block[33] ^= 1);

    let (engine, records) = open(&disk, options(4, 2), 4);
    let mut engine = engine.expect("open");
    let expected: Records = (4..).zip(sent[3..6].iter().cloned()).collect();
    assert_eq!(records, expected);
    assert_eq!(engine.next_seq(), 7);
    assert_eq!(engine.append(&[sent[6].as_slice()]).expect("append"), 1);
    drop(engine);

    let (engine, records) = open(&disk, options(4, 2), 4);
    let expected: Records = (4..).zip(sent[3..].iter().cloned()).collect();
    assert_eq!(records, expected);
    assert_eq!(engine.expect("open").next_seq(), 8);
}

/// Logs of two to four segments with some of their records released, for many seeds, and the
/// header of one file of each damaged: a segment in use, one whose records were released, or one
/// that was wiped. Every record that was not released is read, and the log goes on at the next.
#[test]
fn a_damaged_header_of_any_file_leaves_the_records_that_were_not_released_read() {
    let count = |len: usize| u64::try_from(len).expect("a small number");
    for seed in 1..=400_u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let segments = 2 + rng.pick(3);
        let disk = SimDisk::default();
        let mut engine = open(&disk, options(4, segments), 1).0.expect("open");
        let mut sent: Vec<Vec<u8>> = Vec::new();
        let mut released = 0_u64;
        for _ in 0..4 + rng.pick(24) {
            if rng.below(4) == 0 {
                released += rng.below(count(sent.len()) - released + 1);
                engine.release_through(released);
            } else {
                let record = payload(count(sent.len()) + 1, 60 + rng.pick(200));
                if engine.append(&[record.as_slice()]).expect("append") == 1 {
                    sent.push(record);
                }
            }
        }
        drop(engine);
        let slots = Storage::slots(&disk).expect("the log's files");
        let damaged = slots[rng.pick(slots.len())];
        rewrite_header(&disk, damaged, |block| block[33] ^= 1);

        let from = released + 1;
        let (engine, records) = open(&disk, options(4, segments), from);
        let engine = engine.unwrap_or_else(|error| panic!("seed {seed}, slot {damaged}: {error}"));
        let expected: Records = (from..).zip(sent[at(released)..].iter().cloned()).collect();
        assert_eq!(records, expected, "seed {seed}, slot {damaged}");
        assert_eq!(
            engine.next_seq(),
            count(sent.len()) + 1,
            "seed {seed}, slot {damaged}"
        );
    }
}

#[test]
fn a_damaged_header_that_lost_the_logs_id_is_reported_when_no_other_file_gives_it() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
    drop(engine);
    rewrite_header(&disk, 0, |block| block[20] ^= 1);
    let before = disk.durable(0);

    match open(&disk, options(4, 2), 1).0 {
        Err(Error::Inconsistent { reason, path }) => {
            assert_eq!(
                reason,
                "has an unreadable header, and may hold records that are not released"
            );
            assert_eq!(path, std::path::PathBuf::from("sim/000000.seg"));
        }
        other => panic!("expected a report, got {:?}", other.err()),
    }
    assert_eq!(disk.durable(0), before, "the file is left alone");
}

fn idle(engine: &mut Engine<SimDisk>) {
    engine.witness().expect("write a witness");
}

#[test]
fn a_damaged_record_of_the_last_group_is_reported_once_the_log_has_been_idle() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    let group: Vec<&[u8]> = sent.iter().map(Vec::as_slice).collect();
    assert_eq!(engine.append(&group).expect("one group of three"), 3);
    idle(&mut engine);
    drop(engine);

    disk.flip(0, BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(2, sent[1].clone()), (3, sent[2].clone())]);
    assert_eq!(
        engine.expect("the log opens to be read").unreadable(),
        Some(&Unreadable {
            path: first_segment(),
            seq: 1,
            records: 1,
        })
    );
}

#[test]
fn a_damaged_last_record_of_the_last_group_is_reported_once_the_log_has_been_idle() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    let group: Vec<&[u8]> = sent.iter().map(Vec::as_slice).collect();
    assert_eq!(engine.append(&group).expect("one group of three"), 3);
    idle(&mut engine);
    drop(engine);

    disk.flip(0, BLOCK + 2 * 136 + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (2, sent[1].clone())]);
    assert_eq!(
        engine.expect("the log opens to be read").unreadable(),
        Some(&Unreadable {
            path: first_segment(),
            seq: 3,
            records: 1,
        })
    );

    disk.remove(0).expect("the segment's file");
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone()), (2, sent[1].clone())]);
    let mut engine = engine.expect("open");
    assert_eq!((engine.skipped(), engine.next_seq()), (1, 4));
    assert_eq!(engine.append(&[b"four".as_slice()]).expect("append"), 1);
    drop(engine);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records.len(), 3);
    assert_eq!(records[2], (4, b"four".to_vec()));
    assert_eq!(engine.expect("reopen").skipped(), 1);
}

#[test]
fn a_log_that_restarted_past_its_end_names_the_records_it_no_longer_holds() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 4), 1).0.expect("open");
    for seq in 1..=2 {
        let record = payload(seq, 3000);
        assert_eq!(
            engine.append(&[record.as_slice()]).expect("a segment each"),
            1
        );
    }
    drop(engine);

    let (engine, records) = open(&disk, options(2, 4), 20);
    assert_eq!(records, vec![]);
    let mut engine = engine.expect("the caller stored records 3 to 19 elsewhere");
    assert_eq!(engine.next_seq(), 20);
    assert_eq!(engine.append(&[b"twenty".as_slice()]).expect("append"), 1);
    drop(engine);

    let (engine, records) = open(&disk, options(2, 4), 20);
    assert_eq!(records, vec![(20, b"twenty".to_vec())]);
    drop(engine.expect("reopen where it restarted"));

    match open(&disk, options(2, 4), 15).0 {
        Err(Error::MissingRecords {
            from_seq: 15,
            oldest: 20,
            ..
        }) => {}
        other => panic!(
            "expected records 15 to 19 to be missing, got {:?}",
            other.err()
        ),
    }
}

#[test]
fn a_reopened_log_keeps_to_a_smaller_bound_on_its_segments() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 4), 1).0.expect("open");
    let record = payload(1, 3000);
    let group: [&[u8]; 1] = [&record];
    for _ in 0..4 {
        assert_eq!(engine.append(&group).expect("a segment each"), 1);
    }
    engine.release_through(3);
    drop(engine);

    let mut engine = open(&disk, options(2, 2), 4)
        .0
        .expect("reopen with two segments");
    assert_eq!(engine.append(&group).expect("the second segment"), 1);
    assert_eq!(
        engine.append(&group).expect("a third would pass the bound"),
        0
    );
}

#[test]
fn a_segment_file_whose_creation_was_interrupted_does_not_stop_the_log() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let options = Options::new(4 * BLOCK, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open");
    assert_eq!(
        log.append(b"record".to_vec())
            .wait_blocking()
            .expect("append"),
        1
    );
    drop(log);
    let others = [
        "unrelated.tmp",
        "group.seg.tmp",
        "1.seg.tmp",
        "0000001.seg.tmp",
    ];
    for name in others {
        std::fs::write(dir.path().join(name), name).expect("unrelated temporary file");
    }
    let interrupted = crate::storage::Directory::<false>(dir.path().to_path_buf()).in_progress(1);
    std::fs::write(&interrupted, vec![0u8; BLOCK]).expect("a file one block long");

    let mut replayed = Records::new();
    let reopened = Log::open(dir.path(), options, 1, &mut |seq, record| {
        replayed.push((seq, record.to_vec()));
    });
    assert_eq!(replayed, vec![(1, b"record".to_vec())]);
    let log = reopened.unwrap_or_else(|error| panic!("the log did not reopen: {error}"));
    for seq in 2..=8 {
        let ack = log.append(vec![7; 3 * BLOCK - 64]).wait_blocking();
        assert_eq!(ack.expect("append into a new segment"), seq);
        log.release_through(seq);
    }
    assert!(dir.path().join("000001.seg").exists());
    assert!(!dir.path().join("000001.seg.tmp").exists());
    for name in others {
        assert_eq!(
            std::fs::read_to_string(dir.path().join(name)).expect("preserved"),
            name
        );
    }
}

/// Appends, releases and loses power at random, several times over, and requires of every reopen
/// that it replays exactly the records from the first one not released: each acknowledged record,
/// then at most the records of the group that was being written, with the bytes they were given.
fn lose_power_at_random(seed: u64, skip_syncs: bool) -> Result<(), String> {
    let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
    let options = options(2 + rng.pick(4), 2 + rng.pick(3));
    let disk = SimDisk::default();
    if skip_syncs {
        disk.skip_syncs();
    }
    let mut sent: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let (mut acknowledged, mut released, mut tag) = (0u64, 0u64, 0u64);
    let mut engine = open(&disk, options, 1)
        .0
        .map_err(|error| format!("open: {error}"))?;

    for step in 0..400 {
        let fail = |what: String| Err(format!("seed {seed} step {step}: {what}"));
        let mut in_flight: Vec<Vec<u8>> = Vec::new();
        let outcome = match rng.below(12) {
            0 => {
                released += rng.below(acknowledged - released + 1);
                engine.release_through(released);
                Ok(())
            }
            1 => {
                disk.fail_after(rng.below(5));
                Ok(())
            }
            2 => engine.witness(),
            _ => {
                for _ in 0..=rng.below(3) {
                    tag += 1;
                    let len = match rng.below(4) {
                        0 => 0,
                        1 => 4032,
                        _ => rng.pick(options.max_record_bytes() + 1),
                    };
                    in_flight.push(payload(tag, len));
                }
                let group: Vec<&[u8]> = in_flight.iter().map(Vec::as_slice).collect();
                engine.append(&group).map(|taken| {
                    for record in in_flight.drain(..taken) {
                        acknowledged += 1;
                        sent.insert(acknowledged, record);
                    }
                    if taken == 0 {
                        released = acknowledged;
                        engine.release_through(released);
                    }
                    in_flight.clear();
                })
            }
        };
        if outcome.is_ok() {
            continue;
        }

        drop(engine);
        let mut reopened = None;
        for attempt in 0..3 {
            disk.power_loss(&mut rng);
            if attempt == 0 && rng.below(3) == 0 {
                disk.fail_after(rng.below(4));
            }
            let (result, records) = open(&disk, options, released + 1);
            match result {
                Ok(engine) => {
                    reopened = Some((engine, records));
                    break;
                }
                Err(Error::Io { .. }) => {}
                Err(error) => return fail(format!("reopen: {error}")),
            }
        }
        let Some((next, records)) = reopened else {
            return fail("the log did not reopen".to_string());
        };
        if next.unreadable().is_some() || next.skipped() != 0 {
            return fail(format!(
                "reopened with {:?} unreadable and {} records skipped",
                next.unreadable(),
                next.skipped()
            ));
        }
        let replayed: Vec<u64> = records.iter().map(|(seq, _)| *seq).collect();
        let through = released + records.len() as u64;
        if replayed != (released + 1..=through).collect::<Vec<_>>() {
            return fail(format!(
                "replayed {replayed:?} from record {}",
                released + 1
            ));
        }
        if through < acknowledged {
            return fail(format!(
                "acknowledged through {acknowledged}, replayed through {through}"
            ));
        }
        for (seq, record) in records {
            let given = if seq <= acknowledged {
                sent.get(&seq)
            } else {
                in_flight.get(at(seq - acknowledged - 1))
            };
            if given != Some(&record) {
                return fail(format!("record {seq} is not the record that was appended"));
            }
            sent.insert(seq, record);
        }
        if next.next_seq() != through + 1 {
            return fail(format!(
                "the log continues at {}, not {}",
                next.next_seq(),
                through + 1
            ));
        }
        acknowledged = through;
        engine = next;
    }
    Ok(())
}

#[test]
fn acknowledged_records_survive_power_loss() {
    for seed in 1..=300 {
        if let Err(failure) = lose_power_at_random(seed, false) {
            panic!("{failure}");
        }
    }
}

#[test]
fn the_power_loss_test_fails_on_a_device_that_does_not_sync() {
    let failures = (1..=300)
        .filter(|seed| lose_power_at_random(*seed, true).is_err())
        .count();
    assert!(
        failures > 0,
        "a log that is never synced must lose an acknowledged record"
    );
}

#[test]
fn a_directory_holds_one_open_log_at_a_time() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let options = Options::new(16 * BLOCK, 4);
    let first = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open");
    match Log::open(dir.path(), options, 1, &mut |_, _| {}) {
        Err(Error::InUse { path }) => assert_eq!(path, dir.path()),
        other => panic!("expected the directory to be in use, got {:?}", other.err()),
    }
    assert_eq!(
        first
            .append(b"one".to_vec())
            .wait_blocking()
            .expect("the first log still takes records"),
        1
    );
    drop(first);

    let mut replayed = Vec::new();
    let again = Log::open(dir.path(), options, 1, &mut |seq, payload| {
        replayed.push((seq, payload.to_vec()));
    })
    .expect("open once the first log is closed");
    assert_eq!(replayed, vec![(1, b"one".to_vec())]);
    assert_eq!(again.first_new_record(), 2);
}

#[test]
fn appends_from_several_threads_are_acknowledged_in_order_in_a_directory() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let options = Options::new(16 * BLOCK, 4);
    let log = Arc::new(Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open"));
    let writers: Vec<_> = (0..4u64)
        .map(|writer| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                let mut acknowledged = Vec::new();
                for index in 0..150u64 {
                    let record = payload(writer * 1000 + index, 200 + (at(index) * 37) % 3000);
                    let seq = log
                        .append(record.clone())
                        .wait_blocking()
                        .expect("an acknowledgement");
                    if let Some((last, _)) = acknowledged.last() {
                        assert!(seq > *last, "a writer's records are numbered in its order");
                    }
                    log.release_through(seq.saturating_sub(8));
                    acknowledged.push((seq, record));
                }
                acknowledged
            })
        })
        .collect();
    let mut sent = BTreeMap::new();
    for writer in writers {
        sent.extend(writer.join().expect("a writer thread"));
    }
    assert_eq!(
        sent.keys().copied().collect::<Vec<_>>(),
        (1..=600).collect::<Vec<_>>()
    );
    let too_large = log
        .append(vec![0; options.max_record_bytes() + 1])
        .wait_blocking();
    assert!(
        matches!(too_large, Err(Error::RecordTooLarge { max, .. }) if max == options.max_record_bytes())
    );
    drop(Arc::into_inner(log).expect("the last handle"));

    let mut replayed = Records::new();
    let reopened = Log::open(dir.path(), options, 593, &mut |seq, record| {
        replayed.push((seq, record.to_vec()));
    })
    .expect("reopen");
    let expected: Records = (593..=600).map(|seq| (seq, sent[&seq].clone())).collect();
    assert_eq!(replayed, expected);
    assert_eq!(
        reopened
            .append(b"next".to_vec())
            .wait_blocking()
            .expect("append"),
        601
    );
}

#[test]
fn a_blank_header_does_not_make_an_acknowledged_segment_free() {
    let disk = SimDisk::default();
    let opts = options(4, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    assert_eq!(engine.append(&[b"only record"]).expect("append"), 1);
    drop(engine);
    rewrite_header(&disk, 0, |block| block.fill(0));
    let before = disk.durable(0);
    assert!(matches!(
        open(&disk, opts, 1).0,
        Err(Error::Inconsistent { .. })
    ));
    assert_eq!(disk.durable(0), before);
}

#[test]
fn the_next_record_survives_a_damaged_witness() {
    let disk = SimDisk::default();
    let opts = options(6, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    assert_eq!(engine.append(&[b"one"]).expect("append"), 1);
    idle(&mut engine);
    assert_eq!(engine.append(&[b"two"]).expect("append"), 1);
    idle(&mut engine);
    drop(engine);
    disk.flip(0, 2 * BLOCK + 24);
    for _ in 0..2 {
        let (engine, records) = open(&disk, opts, 1);
        assert_eq!(records, vec![(1, b"one".to_vec()), (2, b"two".to_vec())]);
        let engine = engine.expect("reopen");
        assert_eq!(engine.next_seq(), 3);
        assert!(engine.unreadable().is_none());
    }
}

#[test]
fn the_last_group_of_a_full_log_is_witnessed() {
    let disk = SimDisk::default();
    let opts = options(2, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open");
    assert_eq!(engine.append(&[b"one"]).expect("append"), 1);
    assert_eq!(engine.append(&[b"two"]).expect("append"), 1);
    idle(&mut engine);
    drop(engine);
    disk.flip(1, BLOCK + 32);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, b"one".to_vec())]);
    let engine = engine.expect("reopen");
    assert_eq!(
        engine.unreadable().map(|u| (u.seq, u.records)),
        Some((2, 1))
    );
    assert_eq!(engine.next_seq(), 3);
}

#[test]
fn closing_a_full_log_wakes_the_append_that_holds_it_open() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let opts = options(2, 2);
    let log = std::sync::Arc::new(Log::open(dir.path(), opts, 1, &mut |_, _| {}).expect("open"));
    for seq in 1..=2 {
        assert_eq!(
            log.append(payload(seq, 100))
                .wait_blocking()
                .expect("store"),
            seq
        );
    }
    let request = std::sync::Arc::clone(&log);
    let ack = request.append(payload(3, 100));
    let (send, receive) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let result = ack.wait_blocking();
        drop(request);
        send.send(result).expect("deliver result");
    });
    log.stop()
        .blocking_recv()
        .expect("stop")
        .expect("final witness");
    assert!(matches!(
        receive.recv_timeout(std::time::Duration::from_secs(3)),
        Ok(Err(Error::Closed))
    ));
    worker.join().expect("request completed");
    assert!(matches!(
        Log::open(dir.path(), opts, 1, &mut |_, _| {}),
        Err(Error::InUse { .. })
    ));
    drop(log);
    let mut replay = Vec::new();
    let _log = Log::open(dir.path(), opts, 1, &mut |seq, bytes| {
        replay.push((seq, bytes.to_vec()));
    })
    .expect("reopen");
    assert_eq!(replay, vec![(1, payload(1, 100)), (2, payload(2, 100))]);
}

#[test]
fn losing_the_writer_reply_does_not_prove_the_append_was_refused() {
    let (reply, ack) = tokio::sync::oneshot::channel();
    let pending = crate::Ack(Ok(ack));
    drop(reply);
    assert!(matches!(pending.wait_blocking(), Err(Error::ReplyLost)));
}

fn stop_after_releases(releases: usize) -> ([crate::Result<u64>; 4], u64, Records) {
    let disk = SimDisk::default();
    let mut opts = options(2, 2);
    opts.max_group_bytes = FRAME_HEADER;
    let mut engine = open(&disk, opts, 1).0.expect("open log");
    for _ in 0..2 {
        assert_eq!(engine.append(&[b"seed"]).expect("seed the log"), 1);
    }
    assert_eq!(engine.append(&[b"full"]).expect("no space"), 0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let acks = [(); 4].map(|()| {
        let (reply, ack) = tokio::sync::oneshot::channel();
        commands
            .send(crate::Command::Append(Vec::new().into(), reply))
            .expect("queue an empty frame");
        ack
    });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    for _ in 0..releases {
        commands
            .send(crate::Command::Release(2))
            .expect("make space");
    }
    commands
        .send(crate::Command::Stop(stop))
        .expect("queue stop");
    drop(commands);
    crate::write(engine, &receiver, test_cursor());
    stopped.blocking_recv().expect("stop reply").expect("stop");
    let replies = acks.map(|ack| ack.blocking_recv().expect("worker reply"));
    let (reopened, records) = open(&disk, opts, 3);
    let engine = reopened.expect("reopen");
    assert_eq!(engine.unreadable(), None);
    (replies, engine.next_seq(), records)
}

#[test]
fn a_queued_stop_closes_a_backlog_when_space_is_released() {
    let (replies, next, records) = stop_after_releases(1);
    assert!(
        matches!(
            replies.as_slice(),
            [
                Err(Error::Closed),
                Err(Error::Closed),
                Err(Error::Closed),
                Err(Error::Closed)
            ]
        ),
        "{replies:?}"
    );
    assert_eq!(records, Records::new());
    assert_eq!(next, 3);
}

#[test]
fn a_release_between_queued_appends_keeps_one_commit_group() {
    assert_eq!(frame_after_third_record(&[1]), (4, false, 2));
}

#[test]
fn a_second_queued_release_ends_the_current_commit_group() {
    // Even with spare capacity, lookahead stops at the second release
    // so a stream of releases cannot delay a ready write.
    assert_eq!(frame_after_third_record(&[1, 2]), (4, true, 3));
}

fn frame_after_third_record(releases: &[u64]) -> (u64, bool, u64) {
    let dir = tempfile::tempdir().expect("temporary log");
    let storage = crate::storage::Directory::<false>(dir.path().to_path_buf());
    let segment = storage.path(0);
    let opts = Options::new(8 * BLOCK, 2);
    let mut engine = Engine::open(storage, opts, None, 1, &mut |_, _| {}).expect("open");
    let id = *engine.log_id();
    assert_eq!(engine.append(&[b"a", b"b"]).expect("seed"), 2);
    let mut cursor = crate::Cursor::open(dir.path()).expect("claim cursor");
    cursor.publish(&id, 2).expect("publish seed");

    // Queue the entire burst before starting the writer, independent of thread timing.
    let (commands, receiver) = std::sync::mpsc::channel();
    let acks = [3, 4].map(|seq| {
        if seq == 4 {
            for &through in releases {
                commands
                    .send(crate::Command::Release(through))
                    .expect("release seed");
            }
        }
        let (reply, ack) = tokio::sync::oneshot::channel();
        commands
            .send(crate::Command::Append(payload(seq, 100).into(), reply))
            .expect("queue record");
        ack
    });
    // The next release has a stop behind it. It must still be handled
    // after publishing the pending writes, even with the sender gone.
    commands
        .send(crate::Command::Release(2))
        .expect("release second seed");
    let (stop, stopped) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Stop(stop))
        .expect("queue stop");
    drop(commands);
    crate::write(engine, &receiver, cursor);
    stopped.blocking_recv().expect("stop reply").expect("stop");
    for (seq, ack) in (3..=4).zip(acks) {
        assert_eq!(ack.blocking_recv().expect("reply").expect("ack"), seq);
    }
    // Skip the segment header, the seed group and record 3. The next
    // frame is either record 4 in the same group or an inline witness.
    let bytes = std::fs::read(segment).expect("read segment");
    let following = crate::format::decode_frame(&bytes, 2 * BLOCK + frame_len(100), &id)
        .expect("frame following record 3");

    let mut replay = Records::new();
    let _log = Log::open(dir.path(), opts, 3, &mut |seq, data| {
        replay.push((seq, data.to_vec()));
    })
    .expect("reopen after releasing the seed");
    assert_eq!(replay, vec![(3, payload(3, 100)), (4, payload(4, 100))]);
    (following.seq, following.witness, following.durable)
}

#[test]
fn a_deferred_release_frees_the_only_reusable_segment() {
    let dir = tempfile::tempdir().expect("temporary log");
    let storage = crate::storage::Directory::<false>(dir.path().to_path_buf());
    let opts = options(2, 2);
    let mut engine = Engine::open(storage, opts, None, 1, &mut |_, _| {}).expect("open");
    // Each segment has space for one group. Releasing record 1 alone
    // leaves record 2 live in the first segment.
    assert_eq!(engine.append(&[b"a", b"b"]).expect("first group"), 2);
    assert_eq!(engine.append(&[b"third"]).expect("second group"), 1);
    assert_eq!(engine.append(&[b"no room"]).expect("full log"), 0);
    let mut cursor = crate::Cursor::open(dir.path()).expect("claim cursor");
    cursor.publish(engine.log_id(), 3).expect("publish seed");

    let (commands, receiver) = std::sync::mpsc::channel();
    let (send_ack, ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(payload(4, 100).into(), send_ack))
        .expect("queue record");
    for through in [1, 2] {
        commands
            .send(crate::Command::Release(through))
            .expect("release seed");
    }
    // No later command can unblock the pending append if the writer
    // loses the second release during lookahead.
    drop(commands);
    crate::write(engine, &receiver, cursor);
    assert_eq!(ack.blocking_recv().expect("reply").expect("ack"), 4);

    let mut replay = Records::new();
    let _log = Log::open(dir.path(), opts, 3, &mut |seq, data| {
        replay.push((seq, data.to_vec()));
    })
    .expect("reopen after segment reuse");
    assert_eq!(replay, vec![(3, b"third".to_vec()), (4, payload(4, 100))]);
}

#[test]
fn a_stream_of_releases_cannot_starve_a_ready_group() {
    // A second release does not need to wake the worker. It can start
    // writing, even while further releases keep the channel nonempty.
    let (replies, next, records) = stop_after_releases(64);
    assert!(
        matches!(
            replies.as_slice(),
            [Ok(3), Ok(4), Err(Error::Closed), Err(Error::Closed)]
        ),
        "{replies:?}"
    );
    assert_eq!(records, vec![(3, vec![]), (4, vec![])]);
    assert_eq!(next, 5);
}

#[test]
fn a_full_group_of_empty_records_is_published_before_a_queued_stop() {
    let disk = SimDisk::default();
    let mut opts = options(8, 2);
    opts.max_group_bytes = 2 * FRAME_HEADER;
    let engine = open(&disk, opts, 1).0.expect("open log");
    let (commands, receiver) = std::sync::mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let acks = [1, 2].map(|id| {
        let (reply, ack) = tokio::sync::oneshot::channel();
        commands
            .send(crate::Command::Append(Vec::new().into(), reply))
            .expect("queue empty record");
        (id, ack)
    });
    commands
        .send(crate::Command::Stop(stop))
        .expect("queue stop");
    drop(commands);
    crate::write(engine, &receiver, test_cursor());
    stopped.blocking_recv().expect("stop reply").expect("stop");
    for (id, ack) in acks {
        assert_eq!(
            ack.blocking_recv()
                .expect("reply")
                .expect("acknowledgement"),
            id
        );
    }
    assert_eq!(open(&disk, opts, 1).1, vec![(1, vec![]), (2, vec![])]);
}

#[test]
fn an_append_queued_after_stop_is_explicitly_refused() {
    let disk = SimDisk::default();
    let opts = options(2, 2);
    let engine = open(&disk, opts, 1).0.expect("open log");
    let (commands, receiver) = std::sync::mpsc::channel();
    let (stop_reply, stopped) = tokio::sync::oneshot::channel();
    let (append_reply, append_result) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Stop(stop_reply))
        .expect("queue stop");
    commands
        .send(crate::Command::Append(payload(1, 100).into(), append_reply))
        .expect("queue append after stop");
    drop(commands);

    crate::write(engine, &receiver, test_cursor());
    drop(receiver);
    stopped.blocking_recv().expect("stop reply").expect("stop");
    assert!(matches!(
        append_result.blocking_recv(),
        Ok(Err(Error::Closed))
    ));
    assert_eq!(open(&disk, opts, 1).1, [] as [(u64, Vec<u8>); 0]);
}

#[test]
fn a_valid_format_one_position_is_preserved_when_its_segments_are_missing() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let epoch = [7; 16];
    let through = 2_u64.to_le_bytes();
    let mut cursor = Vec::from(epoch);
    cursor.extend_from_slice(&through);
    cursor.extend_from_slice(&checksum(&epoch, &through, &[]).to_le_bytes());
    let path = dir.path().join(crate::CURSOR);
    std::fs::write(&path, &cursor).expect("write a valid format-one cursor");

    let result = Log::open(dir.path(), options(2, 2), 1, &mut |_, _| {});
    assert!(matches!(result, Err(Error::Inconsistent { .. })));
    assert_eq!(std::fs::read(path).expect("read preserved cursor"), cursor);
}

#[test]
fn an_append_rejected_after_writer_failure_was_not_written() {
    let disk = SimDisk::default();
    let opts = options(2, 2);
    let mut engine = open(&disk, opts, 1).0.expect("open log");
    engine.ensure_segment().expect("start the first segment");
    disk.fail_after(0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let (first_reply, first_ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(
            b"first".to_vec().into(),
            first_reply,
        ))
        .expect("queue first append");
    let writer = std::thread::spawn(move || crate::write(engine, &receiver, test_cursor()));
    assert!(matches!(
        first_ack.blocking_recv(),
        Ok(Err(Error::Io { .. }))
    ));
    let (second_reply, second_ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(
            b"second".to_vec().into(),
            second_reply,
        ))
        .expect("queue second append after writer failure");
    assert!(matches!(
        second_ack.blocking_recv(),
        Ok(Err(Error::RejectedAfterFailure { .. }))
    ));
    drop(commands);
    writer.join().expect("join writer");
    assert_eq!(open(&disk, opts, 1).1, [] as [(u64, Vec<u8>); 0]);
}

#[test]
fn a_failed_group_refuses_its_unattempted_suffix() {
    let disk = SimDisk::default();
    let mut opts = options(8, 2);
    opts.max_group_bytes = 4096;
    let mut engine = open(&disk, opts, 1).0.expect("open log");
    engine.ensure_segment().expect("start the first segment");
    disk.fail_after(0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let (first_reply, first_ack) = tokio::sync::oneshot::channel();
    let (second_reply, second_ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(payload(1, 3000).into(), first_reply))
        .expect("queue first append");
    commands
        .send(crate::Command::Append(
            payload(2, 3000).into(),
            second_reply,
        ))
        .expect("queue unattempted append");
    drop(commands);
    crate::write(engine, &receiver, test_cursor());
    assert!(matches!(
        first_ack.blocking_recv(),
        Ok(Err(Error::Io { .. }))
    ));
    assert!(matches!(
        second_ack.blocking_recv(),
        Ok(Err(Error::RejectedAfterFailure { .. }))
    ));
    assert_eq!(open(&disk, opts, 1).1, [] as [(u64, Vec<u8>); 0]);
}

#[test]
fn a_failed_segment_setup_refuses_all_unattempted_exports() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let engine = open(&disk, opts, 1).0.expect("open log");
    disk.fail_after(0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let (first_reply, first_ack) = tokio::sync::oneshot::channel();
    let (second_reply, second_ack) = tokio::sync::oneshot::channel();
    for (payload, reply) in [
        (b"first".to_vec(), first_reply),
        (b"second".to_vec(), second_reply),
    ] {
        commands
            .send(crate::Command::Append(payload.into(), reply))
            .expect("queue append");
    }
    drop(commands);
    crate::write(engine, &receiver, test_cursor());
    for ack in [first_ack, second_ack] {
        assert!(matches!(
            ack.blocking_recv(),
            Ok(Err(Error::RejectedAfterFailure { cause }))
                if matches!(cause.as_ref(), Error::Io { action: "create", .. })
        ));
    }
    assert_eq!(open(&disk, opts, 1).1, [] as [(u64, Vec<u8>); 0]);
}

#[test]
fn restarting_past_the_log_can_be_interrupted_while_clearing_a_segment() {
    let opts = options(2, 4);
    for seed in 1..=64 {
        for operation in 0..8 {
            let disk = SimDisk::default();
            let mut engine = open(&disk, opts, 1).0.expect("open");
            for seq in 1..=2 {
                assert_eq!(engine.append(&[&payload(seq, 3000)]).expect("append"), 1);
            }
            drop(engine);
            disk.fail_after(operation);
            let (restart, rows) = open(&disk, opts, 20);
            assert_eq!(rows, [] as [(u64, std::vec::Vec<u8>); 0]);
            assert!(
                matches!(restart, Err(Error::Io { .. })),
                "fault {operation}"
            );
            drop(restart);
            disk.power_loss(&mut Rng(seed));
            let (reopened, rows) = open(&disk, opts, 20);
            let mut engine =
                reopened.unwrap_or_else(|e| panic!("seed {seed}, operation {operation}: {e}"));
            assert_eq!(engine.next_seq(), 20);
            assert_eq!(rows, [] as [(u64, std::vec::Vec<u8>); 0]);
            assert_eq!(engine.append(&[b"twenty"]).expect("reuse"), 1);
            drop(engine);
            let (reopened, rows) = open(&disk, opts, 20);
            assert_eq!(reopened.expect("open after reuse").next_seq(), 21);
            assert_eq!(rows, vec![(20, b"twenty".to_vec())]);
        }
    }
}

#[test]
fn restoring_a_header_preserves_the_last_witness() {
    let opts = options(2, 2);
    let disk = SimDisk::default();
    let mut engine = open(&disk, opts, 1).0.expect("open");
    for seq in 1..=2 {
        assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
    }
    idle(&mut engine);
    drop(engine);
    disk.flip(1, 48);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, payload(1, 100)), (2, payload(2, 100))]);
    drop(engine.expect("recover header"));
    disk.flip(1, BLOCK + 32);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, payload(1, 100))]);
    assert_eq!(engine.expect("open").unreadable().map(|u| u.seq), Some(2));
}

#[test]
fn the_copy_of_a_full_segment_replays_the_last_readable_record() {
    // The group witness leaves no room, exactly one frame header,
    // or more than one frame header before the next block.
    for length in [1984, 1952, 1920] {
        check_last_readable_record(length);
    }
}

#[test]
fn an_interrupted_clear_of_an_adopted_released_segment_restarts() {
    let opts = options(2, 2);
    for cut in 0..16 {
        let disk = SimDisk::default();
        let mut engine = open(&disk, opts, 1).0.expect("open");
        let first = payload(1, 100);
        let broken = payload(2, 2016);
        let last = payload(3, 1920);
        assert_eq!(engine.append(&[&first]).expect("ack first"), 1);
        assert_eq!(engine.append(&[&broken, &last]).expect("ack group"), 2);
        idle(&mut engine);
        drop(engine);
        disk.flip(1, BLOCK + 32);
        let (engine, _) = open(&disk, opts, 1);
        assert_eq!(
            engine.expect("keep copy").unreadable().map(|u| u.seq),
            Some(2)
        );
        disk.remove(1).expect("remove damaged original");
        drop(open(&disk, opts, 1).0.expect("adopt kept copy"));

        disk.fail_after(cut);
        let _ = open(&disk, opts, 20);
        disk.power_loss(&mut Rng(0xabc0 + cut));
        let (reopened, rows) = open(&disk, opts, 20);
        assert_eq!(rows, [] as [(u64, Vec<u8>); 0], "cut {cut}");
        assert_eq!(
            reopened
                .expect("resume clearing released segment")
                .next_seq(),
            20
        );
    }
}

#[test]
fn a_recovered_append_after_adoption_gets_a_new_witness() {
    let opts = options(8, 2);
    let (disk, sent) = second_of_three_unreadable();
    let (engine, _) = open(&disk, opts, 1);
    assert_eq!(
        engine.expect("keep a copy").unreadable().map(|u| u.seq),
        Some(2)
    );
    disk.remove(0).expect("remove damaged original");
    let (engine, rows) = open(&disk, opts, 1);
    assert_eq!(rows, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    let mut engine = engine.expect("adopt kept copy");
    assert_eq!(engine.skipped(), 1);

    let fourth = payload(4, 100);
    disk.fail_after(2);
    assert!(matches!(
        engine.append(&[fourth.as_slice()]),
        Err(Error::Io { .. })
    ));
    disk.power_loss(&mut Rng(0x4242));
    drop(engine);

    let (reopened, rows) = open(&disk, opts, 1);
    assert_eq!(
        rows,
        vec![
            (1, sent[0].clone()),
            (3, sent[2].clone()),
            (4, fourth.clone())
        ],
    );
    let mut reopened = reopened.expect("replay the synced but unwitnessed record");
    assert_eq!(reopened.next_seq(), 5);
    let before = disk.durable(1);
    idle(&mut reopened);
    let after = disk.durable(1);
    assert!(after != before, "idle must witness the recovered record");
    drop(reopened);

    let offset = after
        .windows(fourth.len())
        .position(|window| window == fourth)
        .expect("find the recovered fourth record");
    disk.flip(1, offset);
    let (damaged, rows) = open(&disk, opts, 1);
    assert_eq!(rows, vec![(1, sent[0].clone()), (3, sent[2].clone())]);
    assert_eq!(
        damaged
            .expect("report the damaged fourth record")
            .unreadable()
            .map(|u| u.seq),
        Some(4),
    );
}

#[test]
fn an_unreadable_committed_prefix_does_not_block_an_adopted_suffix() {
    let opts = options(8, 2);
    let (disk, _) = second_of_three_unreadable();
    let (engine, _) = open(&disk, opts, 1);
    drop(engine.expect("keep a copy of damaged record"));
    disk.remove(0).expect("remove damaged original");
    let (engine, _) = open(&disk, opts, 1);
    let mut engine = engine.expect("adopt kept copy");
    assert_eq!(engine.skipped(), 1);
    assert_eq!(
        engine.append(&[b"intact suffix"]).expect("append suffix"),
        1
    );
    drop(engine);
    disk.fail_reads_overlapping(1, BLOCK + 32, BLOCK + 33);

    let (reopened, rows) = open(&disk, opts, 4);
    assert_eq!(rows, vec![(4, b"intact suffix".to_vec())]);
    assert_eq!(
        reopened
            .expect("read suffix past committed bytes")
            .next_seq(),
        5
    );
}

#[test]
fn a_skipped_adopted_prefix_preserves_the_header_witness_for_a_damaged_suffix() {
    let opts = options(8, 2);
    let (disk, _) = second_of_three_unreadable();
    drop(open(&disk, opts, 1).0.expect("keep damaged segment"));
    disk.remove(0).expect("remove damaged original");
    let mut engine = open(&disk, opts, 1).0.expect("adopt kept copy");
    let later = b"later acknowledged export";
    assert_eq!(
        engine
            .append(&[later.as_slice()])
            .expect("acknowledge suffix"),
        1
    );
    drop(engine);

    let mut image = disk.durable(1);
    let mut log_id = [0; 16];
    log_id.copy_from_slice(&image[16..32]);
    assert_eq!(
        crate::format::decode_frame(&image, BLOCK - FRAME_HEADER, &log_id)
            .expect("header acknowledgement witness")
            .durable,
        4
    );
    let payload = image
        .windows(later.len())
        .position(|bytes| bytes == later)
        .expect("find the later export");
    let frame = payload - FRAME_HEADER;
    let inline_witness = frame + frame_len(later.len());
    image[frame..payload].fill(0);
    image[inline_witness..inline_witness + FRAME_HEADER].fill(0);
    disk.put(1, image);

    let (reopened, rows) = open(&disk, opts, 4);
    assert_eq!(rows, [] as [(u64, Vec<u8>); 0]);
    assert_eq!(
        reopened
            .expect("locate the damaged acknowledged suffix")
            .unreadable()
            .map(|found| found.seq),
        Some(4)
    );
}

#[test]
fn an_unreadable_committed_kept_copy_does_not_block_a_later_segment() {
    let opts = options(2, 4);
    let disk = SimDisk::default();
    let mut engine = open(&disk, opts, 1).0.expect("open log");
    for seq in 1..=3 {
        assert_eq!(engine.append(&[&payload(seq, 3000)]).expect("append"), 1);
    }
    drop(engine);
    disk.flip(1, BLOCK + 32);
    let (engine, _) = open(&disk, opts, 1);
    assert_eq!(
        engine
            .expect("keep damaged second segment")
            .unreadable()
            .map(|u| u.seq),
        Some(2)
    );
    disk.remove(1).expect("remove damaged second segment");
    disk.fail_reads_overlapping(3, BLOCK + 32, BLOCK + 33);

    let (reopened, rows) = open(&disk, opts, 3);
    assert_eq!(rows, vec![(3, payload(3, 3000))]);
    assert_eq!(reopened.expect("read later segment").next_seq(), 4);
}

fn check_last_readable_record(length: usize) {
    let opts = options(2, 2);
    let disk = SimDisk::default();
    let mut engine = open(&disk, opts, 1).0.expect("open");
    let first = payload(1, 100);
    let broken = payload(2, 2016);
    let last = payload(3, length);
    assert_eq!(engine.append(&[&first]).expect("first segment"), 1);
    assert_eq!(engine.append(&[&broken, &last]).expect("fill segment"), 2);
    idle(&mut engine);
    drop(engine);
    disk.flip(1, BLOCK + 32);
    let (engine, rows) = open(&disk, opts, 1);
    assert_eq!(engine.expect("read").unreadable().map(|u| u.seq), Some(2));
    let expected = vec![(1, first), (3, last)];
    assert_eq!(rows, expected);
    disk.remove(1).expect("move out original");
    let (engine, rows) = open(&disk, opts, 1);
    assert_eq!(rows, expected);
    let engine = engine.expect("adopt the copy");
    assert_eq!(engine.skipped(), 1);
    assert_eq!(engine.next_seq(), 4);
}

#[test]
fn a_partial_terminal_witness_does_not_hide_synced_records() {
    let opts = options(2, 2);
    let disk = SimDisk::default();
    let mut engine = open(&disk, opts, 1).0.expect("open");
    for seq in 1..=2 {
        assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
    }
    idle(&mut engine);
    drop(engine);
    let mut segment = disk.remove(1).expect("full segment");
    let witness = &mut segment[BLOCK - crate::format::FRAME_HEADER..BLOCK];
    let intact = witness.to_vec();
    witness[16..].fill(0);
    assert_ne!(witness, intact.as_slice());
    assert_ne!(witness, &[0; crate::format::FRAME_HEADER]);
    disk.put(1, segment);
    let (engine, records) = open(&disk, opts, 1);
    assert_eq!(records, vec![(1, payload(1, 100)), (2, payload(2, 100))]);
    assert_eq!(engine.expect("reopen").next_seq(), 3);
}

#[test]
fn a_torn_terminal_witness_never_changes_acknowledged_records() {
    let opts = options(2, 2);
    for operation in 0..2 {
        for seed in 1..=32 {
            let disk = SimDisk::default();
            let mut engine = open(&disk, opts, 1).0.expect("open");
            for seq in 1..=2 {
                assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
            }
            disk.fail_after(operation);
            assert!(matches!(engine.witness(), Err(Error::Io { .. })));
            drop(engine);
            disk.power_loss(&mut Rng(seed));
            let (engine, records) = open(&disk, opts, 1);
            assert_eq!(records, vec![(1, payload(1, 100)), (2, payload(2, 100))]);
            assert_eq!(engine.expect("reopen").next_seq(), 3);
        }
    }
}

#[test]
fn a_failed_full_log_witness_answers_the_waiting_append() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(2, 2), 1).0.expect("open");
    for seq in 1..=2 {
        assert_eq!(engine.append(&[&payload(seq, 100)]).expect("append"), 1);
    }
    disk.fail_after(0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let (reply, ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(payload(3, 100).into(), reply))
        .expect("queue");
    let writer = std::thread::spawn(move || crate::write(engine, &receiver, test_cursor()));
    let (send, result) = std::sync::mpsc::channel();
    let listener = std::thread::spawn(move || send.send(ack.blocking_recv()).expect("result"));
    let outcome = result.recv_timeout(std::time::Duration::from_secs(3));
    drop(commands);
    writer.join().expect("writer");
    listener.join().expect("listener");
    assert!(
        matches!(outcome, Ok(Ok(Err(Error::RejectedAfterFailure { .. })))),
        "{outcome:?}"
    );
}

#[test]
fn a_failed_position_update_refuses_the_unattempted_group_suffix() {
    let disk = SimDisk::default();
    let opts = options(2, 2);
    let engine = open(&disk, opts, 1).0.expect("open log");
    let (commands, receiver) = std::sync::mpsc::channel();
    let (first_reply, first_ack) = tokio::sync::oneshot::channel();
    let (second_reply, second_ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(payload(1, 3000).into(), first_reply))
        .expect("queue first append");
    commands
        .send(crate::Command::Append(
            payload(2, 3000).into(),
            second_reply,
        ))
        .expect("queue second append");
    let file = tempfile::NamedTempFile::new().expect("test cursor");
    let mut cursor = test_cursor();
    cursor.file = std::fs::File::open(file.path()).expect("read-only cursor");
    drop(commands);
    crate::write(engine, &receiver, cursor);
    assert!(matches!(
        first_ack.blocking_recv(),
        Ok(Err(Error::Io { .. }))
    ));
    assert!(matches!(
        second_ack.blocking_recv(),
        Ok(Err(Error::RejectedAfterFailure { .. }))
    ));
    assert_eq!(open(&disk, opts, 1).1, vec![(1, payload(1, 3000))]);
}

#[test]
fn shutdown_reports_a_failed_final_witness() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(3, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[&payload(1, 100)]).expect("append"), 1);
    disk.fail_after(0);
    let (commands, receiver) = std::sync::mpsc::channel();
    let (reply, ack) = tokio::sync::oneshot::channel();
    commands.send(crate::Command::Stop(reply)).expect("stop");
    crate::write(engine, &receiver, test_cursor());
    let result = ack.blocking_recv();
    assert!(
        matches!(
            result,
            Ok(Err(Error::Io {
                action: "write",
                ..
            }))
        ),
        "{result:?}"
    );
}

#[test]
fn followers_read_an_inactive_log_without_taking_over_or_repairing_it() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let options = Options::new(16 * BLOCK, 4);
    let log = Log::open(dir, options, 1, &mut |_, _| {}).expect("writer");
    for record in 1..=2 {
        assert_eq!(
            log.append(payload(record, 70))
                .wait_blocking()
                .expect("sync"),
            record
        );
    }
    assert!(matches!(
        Log::inspect(dir, options, 1, &mut |_, _| panic!(
            "inspected a live writer"
        )),
        Err(Error::InUse { .. })
    ));
    drop(log);
    let temp = dir.join("000001.seg.tmp");
    std::fs::write(&temp, b"unfinished").expect("leave an unfinished write");
    let segment = dir.join("000000.seg");
    let mut image = std::fs::read(&segment).expect("read log");
    image[48] ^= 0x40;
    std::fs::write(&segment, &image).expect("damage header");
    let mut rows = Vec::new();
    let damage = Log::inspect(dir, options, 2, &mut |seq, data| {
        rows.push((seq, data.to_vec()));
        assert!(matches!(
            Log::open(dir, options, 1, &mut |_, _| panic!("overlapping writer")),
            Err(Error::InUse { .. })
        ));
        let mut other = Vec::new();
        let result = Log::inspect(dir, options, 1, &mut |id, bytes| {
            other.push((id, bytes.to_vec()));
        });
        assert!(matches!(result, Ok(None)));
        assert_eq!(other, vec![(1, payload(1, 70)), (2, payload(2, 70))]);
    })
    .expect("inspect");
    assert!(damage.is_none());
    assert_eq!(rows, vec![(2, payload(2, 70))]);
    assert_eq!(std::fs::read(&segment).expect("read again"), image);
    assert_eq!(
        std::fs::read(&temp).expect("unmodified temporary file"),
        b"unfinished"
    );
    let next = Log::open(dir, options, 2, &mut |_, _| {}).expect("next writer");
    assert_eq!(next.first_new_record(), 3);
    assert!(!temp.exists());
    assert_ne!(std::fs::read(&segment).expect("repaired"), image);
}

#[test]
fn adopting_two_damaged_segments_leaves_room_to_continue() {
    for encoded in [false, true] {
        let disk = SimDisk::default();
        let mut opts = options(4, 2);
        if encoded {
            opts = opts.with_recovered_size(|bytes| Some(bytes.len()));
        }
        let mut engine = open(&disk, opts, 1).0.expect("open");
        for (id, len) in [(1, 9000), (2, 100)] {
            assert_eq!(engine.append(&[&payload(id, len)]).expect("append"), 1);
        }
        idle(&mut engine);
        drop(engine);
        for slot in 0..=1 {
            disk.flip(slot, BLOCK + 32);
        }
        for slot in 0..=1 {
            let (opened, rows) = open(&disk, opts, 1);
            assert_eq!(rows, [] as [(u64, std::vec::Vec<u8>); 0]);
            let engine = opened.expect("open with damaged segment");
            assert_eq!(
                engine.unreadable().map(|u| u.seq),
                Some(u64::from(slot) + 1)
            );
            drop(engine);
            disk.remove(slot).expect("move damaged segment out");
        }
        let (opened, rows) = open(&disk, opts, 1);
        assert_eq!(rows, [] as [(u64, std::vec::Vec<u8>); 0]);
        let mut engine = opened.expect("recover copies");
        assert_eq!(engine.next_seq(), 3);
        let next = payload(3, 100);
        let taken = if encoded {
            engine.append_records(std::iter::once((next.as_slice(), Some(4096))))
        } else {
            engine.append(&[&next])
        };
        assert_eq!(taken.expect("continue"), 1, "encoded={encoded}");
        drop(engine);
        let (opened, rows) = open(&disk, opts, 1);
        assert_eq!(opened.expect("reopen").next_seq(), 4);
        assert_eq!(rows, vec![(3, payload(3, 100))]);
    }
}

fn test_cursor() -> crate::Cursor {
    crate::Cursor {
        initialized: false,
        epoch: [7; 16],
        file: tempfile::tempfile().expect("create test cursor"),
        path: "test snapshot".into(),
    }
}

#[test]
fn snapshot_reads_the_synced_suffix_without_taking_writer_ownership() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let options = Options::new(16 * BLOCK, 4);
    assert_eq!(
        Log::snapshot(dir, options, 1).expect("no writer yet"),
        vec![]
    );
    assert_eq!(std::fs::read_dir(dir).expect("list").count(), 0);
    let log = Log::open(dir, options, 1, &mut |_, _| {}).expect("writer");
    for id in 1..=3 {
        assert_eq!(
            log.append(payload(id, 70)).wait_blocking().expect("sync"),
            id
        );
        let expected = (2..=id).map(|n| (n, payload(n, 70))).collect::<Vec<_>>();
        assert_eq!(
            Log::snapshot(dir, options, 2).expect("live suffix"),
            expected
        );
        assert!(matches!(
            Log::open(dir, options, 1, &mut |_, _| {}),
            Err(Error::InUse { .. })
        ));
    }
    drop(log);
    assert_eq!(
        Log::snapshot(dir, options, 3).expect("inactive suffix"),
        vec![(3, payload(3, 70))]
    );
}

#[test]
fn snapshot_of_a_prefix_ignores_damage_after_its_captured_position() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let opts = Options::new(8 * BLOCK, 2);
    let log = Log::open(dir, opts, 1, &mut |_, _| {}).expect("writer");
    let first = payload(1, 100);
    assert_eq!(log.append(first.clone()).wait_blocking().expect("first"), 1);
    let prior_position = std::fs::read(dir.join(crate::CURSOR)).expect("first position");
    let second = payload(2, 100);
    assert_eq!(
        log.append(second.clone()).wait_blocking().expect("second"),
        2
    );
    let latest_position = std::fs::read(dir.join(crate::CURSOR)).expect("second position");
    std::fs::write(dir.join(crate::CURSOR), prior_position).expect("capture prior position");
    let segment = dir.join("000000.seg");
    let mut image = std::fs::read(&segment).expect("segment");
    let offsets = image
        .windows(second.len())
        .enumerate()
        .filter_map(|(at, bytes)| (bytes == second).then_some(at))
        .collect::<Vec<_>>();
    assert_eq!(offsets.len(), 1, "find the second record's payload");
    image[offsets[0]] ^= 1;
    std::fs::write(&segment, image).expect("damage later record");

    assert_eq!(
        Log::snapshot(dir, opts, 1).expect("prefix is intact"),
        vec![(1, first)]
    );
    std::fs::write(dir.join(crate::CURSOR), latest_position).expect("restore second position");
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Unreadable { seq: 2, .. })
    ));
    drop(log);
}

#[test]
fn a_replica_names_an_unreadable_record_while_the_writer_holds_the_damaged_log() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let opts = Options::new(8 * BLOCK, 2);
    let sent = (1..=3).map(|id| payload(id, 100)).collect::<Vec<_>>();
    {
        let writer = Log::open(dir, opts, 1, &mut |_, _| {}).expect("writer");
        for (at, bytes) in sent.iter().enumerate() {
            assert_eq!(
                writer.append(bytes.clone()).wait_blocking().expect("sync"),
                at as u64 + 1
            );
        }
    }
    let segment = dir.join("000000.seg");
    let original = std::fs::read(&segment).expect("segment");
    let mut damaged = original.clone();
    let offsets = damaged
        .windows(sent[1].len())
        .enumerate()
        .filter_map(|(at, bytes)| (bytes == sent[1]).then_some(at))
        .collect::<Vec<_>>();
    assert_eq!(offsets.len(), 1, "find the second record's payload");
    damaged[offsets[0]] ^= 1;
    std::fs::write(&segment, damaged).expect("damage second record");

    let owner = Log::open(dir, opts, 1, &mut |_, _| {}).expect("open damaged log");
    assert_eq!(owner.unreadable().map(|found| found.seq), Some(2));
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Unreadable { seq: 2, .. })
    ));
    std::fs::write(&segment, original).expect("restore segment");
    assert_eq!(
        Log::snapshot(dir, opts, 1).expect("read repaired segment"),
        sent.into_iter()
            .enumerate()
            .map(|(at, bytes)| (at as u64 + 1, bytes))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_replica_refuses_a_torn_cursor_until_it_is_restored() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let opts = options(2, 2);
    let log = Log::open(dir, opts, 1, &mut |_, _| {}).expect("writer");
    assert_eq!(
        log.append(payload(1, 100)).wait_blocking().expect("sync"),
        1
    );
    let cursor = dir.join(crate::CURSOR);
    let original = std::fs::read(&cursor).expect("synced position");
    let mut bytes = original.clone();
    bytes[16] ^= 1;
    std::fs::write(&cursor, bytes).expect("damage the cursor");
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Inconsistent { .. })
    ));
    drop(log);
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Inconsistent { .. })
    ));
    std::fs::write(&cursor, original).expect("restore the acknowledged position");
    assert_eq!(
        Log::snapshot(dir, opts, 1).expect("read inactive log"),
        vec![(1, payload(1, 100))]
    );
    std::fs::remove_file(dir.join(crate::LOCK_FILE)).expect("remove lock");
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Inconsistent { .. })
    ));
}

#[test]
fn snapshots_during_segment_reuse_include_the_last_acknowledged_record() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let opts = options(2, 3);
    let log = Log::open(dir, opts, 1, &mut |_, _| {}).expect("writer");
    assert_eq!(
        log.append(payload(1, 3000)).wait_blocking().expect("sync"),
        1
    );
    for id in 2..=32 {
        log.release_through(id - 2);
        let ack = log.append(payload(id, 3000));
        let captured = Log::snapshot(dir, opts, id - 1).expect("concurrent read");
        let mut expected = vec![(id - 1, payload(id - 1, 3000))];
        if captured.len() == 2 {
            expected.push((id, payload(id, 3000)));
        }
        assert_eq!(captured, expected);
        assert_eq!(ack.wait_blocking().expect("sync"), id);
        assert_eq!(
            Log::snapshot(dir, opts, id).expect("read after sync"),
            vec![(id, payload(id, 3000))]
        );
    }
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::MissingRecords { .. })
    ));
}

#[test]
fn a_stale_position_from_an_old_writer_cannot_hide_an_acknowledged_record() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let dir = dir.path();
    let opts = options(2, 2);
    let log = Log::open(dir, opts, 1, &mut |_, _| {}).expect("writer");
    let stale = std::fs::read(dir.join(crate::CURSOR)).expect("before append");
    assert_eq!(
        log.append(payload(1, 100)).wait_blocking().expect("sync"),
        1
    );
    drop(log);
    // An incompatible appender holds LOCK but never claims the cursor.
    let _owner = crate::lock(dir).expect("legacy owner");
    std::fs::write(dir.join(crate::CURSOR), stale).expect("restore an old hint");
    assert!(matches!(
        Log::snapshot(dir, opts, 1),
        Err(Error::Inconsistent { .. })
    ));
}

#[test]
fn a_failed_position_update_refuses_an_acknowledgement() {
    let disk = SimDisk::default();
    let opts = options(2, 2);
    let engine = open(&disk, opts, 1).0.expect("open");
    let (commands, receiver) = std::sync::mpsc::channel();
    let (reply, ack) = tokio::sync::oneshot::channel();
    let file = tempfile::NamedTempFile::new().expect("test cursor");
    let mut cursor = test_cursor();
    cursor.file = std::fs::File::open(file.path()).expect("read-only cursor");
    commands
        .send(crate::Command::Append(payload(1, 100).into(), reply))
        .expect("queue");
    drop(commands);
    crate::write(engine, &receiver, cursor);
    assert_eq!(open(&disk, opts, 1).1, vec![(1, payload(1, 100))]);
    assert!(matches!(
        ack.blocking_recv().expect("answer"),
        Err(Error::Io { .. })
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn a_failed_cursor_data_sync_refuses_the_acknowledgement() {
    let dir = tempfile::tempdir().expect("log directory");
    let storage = crate::storage::Directory::<false>(dir.path().to_path_buf());
    let engine = Engine::open(storage, Options::default(), None, 1, &mut |_, _| {}).expect("open");
    let mut cursor = crate::Cursor::open(dir.path()).expect("claim cursor");
    cursor
        .publish(engine.log_id(), 0)
        .expect("initial publication");
    // Linux accepts a seek and write to /dev/null but rejects the sync.
    cursor.file = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .expect("open sink that fails to sync");
    let (commands, receiver) = std::sync::mpsc::channel();
    let (reply, ack) = tokio::sync::oneshot::channel();
    commands
        .send(crate::Command::Append(payload(1, 100).into(), reply))
        .expect("queue export");
    drop(commands);
    crate::write(engine, &receiver, cursor);
    let result = ack.blocking_recv().expect("writer reply");
    assert!(
        matches!(
            &result,
            Err(Error::Io {
                action: "sync the acknowledged position in",
                source,
                ..
            }) if source.kind() == std::io::ErrorKind::InvalidInput
        ),
        "{result:?}"
    );
}
#[test]
fn a_group_stops_at_the_last_record_that_fits_decoded() {
    let disk = SimDisk::default();
    let opts = options(8, 2);
    let (result, seen) = open(&disk, opts, 1);
    let mut engine = result.expect("open");
    assert_eq!(seen, Records::new());
    // A raw segment has one header block plus a frame and a witness
    // header. The decoded part may fill its usable payload exactly.
    let capacity = opts.segment_bytes - BLOCK - 2 * FRAME_HEADER;
    let first = (&b"a"[..], Some(capacity / 2));
    let second = (&b"b"[..], Some(capacity / 2));
    let expansion = (&b"c"[..], Some(2));
    let inputs = [first, second, expansion];
    assert_eq!(engine.append_records(inputs.into_iter()).expect("group"), 2);
    // The remaining budget is usable by bytes with no expansion. Fill
    // the entire segment exactly, then require the next byte to roll.
    let rest = vec![b'd'; opts.segment_bytes - capacity];
    let last = (&b"e"[..], None);
    assert_eq!(
        engine
            .append_records([(rest.as_slice(), None), last].into_iter())
            .expect("raw bytes"),
        1
    );
    assert_eq!(
        engine.append_records([last].into_iter()).expect("suffix"),
        1
    );
    drop(engine);
    let (result, records) = open(&disk, opts, 1);
    assert_eq!(result.expect("recover").unreadable(), None);
    assert_eq!(
        records,
        [(1, vec![b'a']), (2, vec![b'b']), (3, rest), (4, vec![b'e'])]
    );
}
