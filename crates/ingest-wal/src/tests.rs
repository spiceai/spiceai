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

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::engine::Engine;
use crate::format::{BLOCK, checksum};
use crate::sim::{Rng, SimDisk};
use crate::storage::{SegmentFile, Storage};
use crate::{Error, Log, Options};

type Records = Vec<(u64, Vec<u8>)>;

fn options(blocks: usize, max_segments: usize) -> Options {
    Options {
        segment_bytes: blocks * BLOCK,
        max_segments,
        max_group_bytes: 2 * BLOCK,
    }
}

fn open(
    disk: &SimDisk,
    options: Options,
    from_seq: u64,
) -> (Result<Engine<SimDisk>, Error>, Records) {
    let mut records = Records::new();
    let engine = Engine::open(disk.clone(), options, from_seq, &mut |seq, payload| {
        records.push((seq, payload.to_vec()));
    });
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
fn an_acknowledged_record_that_cannot_be_read_is_reported() {
    let disk = SimDisk::default();
    let mut engine = open(&disk, options(8, 2), 1).0.expect("open");
    let sent: Vec<Vec<u8>> = (1..=3).map(|seq| payload(seq, 100)).collect();
    for record in &sent {
        assert_eq!(engine.append(&[record.as_slice()]).expect("append"), 1);
    }
    drop(engine);

    disk.flip(0, 2 * BLOCK + 40);
    let (engine, records) = open(&disk, options(8, 2), 1);
    assert_eq!(records, vec![(1, sent[0].clone())]);
    match engine {
        Err(Error::Unreadable {
            path,
            seq: 2,
            acknowledged_through: 2,
        }) => assert_eq!(path, std::path::PathBuf::from("sim/000000.seg")),
        other => panic!("expected record 2 to be reported, got {:?}", other.err()),
    }
    assert_eq!(
        disk.durable(0)[3 * BLOCK + 32..3 * BLOCK + 132],
        sent[2][..],
        "the records after it are left in place"
    );
}

#[test]
fn a_torn_last_record_ends_the_log_without_an_error() {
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
    assert_eq!(
        engine
            .expect("a torn last record is not an error")
            .next_seq(),
        2
    );
    assert!(disk.durable(0)[2 * BLOCK..].iter().all(|byte| *byte == 0));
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
        block[8] = 2;
        let mut log_id = [0; 16];
        log_id.copy_from_slice(&block[16..32]);
        let sum = checksum(&log_id, &block[..48], &[]);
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
fn a_damaged_header_is_reported_unless_its_records_were_released() {
    for damaged in [33, 20] {
        let disk = SimDisk::default();
        let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
        assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
        drop(engine);
        rewrite_header(&disk, 0, |block| block[damaged] ^= 1);
        let before = disk.durable(0);

        match open(&disk, options(4, 2), 1).0 {
            Err(Error::Inconsistent { reason, path }) => {
                assert_eq!(
                    reason,
                    "has an unreadable header, and may hold records that are not released"
                );
                assert_eq!(path, std::path::PathBuf::from("sim/000000.seg"));
            }
            other => panic!("byte {damaged}: expected a report, got {:?}", other.err()),
        }
        assert_eq!(
            disk.durable(0),
            before,
            "byte {damaged}: the file is left alone"
        );
    }

    let disk = SimDisk::default();
    let mut engine = open(&disk, options(4, 2), 1).0.expect("open");
    assert_eq!(engine.append(&[b"record".as_slice()]).expect("append"), 1);
    drop(engine);
    rewrite_header(&disk, 0, |block| block[33] ^= 1);
    let (engine, records) = open(&disk, options(4, 2), 2);
    assert_eq!(records, vec![]);
    assert_eq!(engine.expect("its one record was released").next_seq(), 2);
    assert!(
        disk.durable(0).iter().all(|byte| *byte == 0),
        "the file is wiped for reuse"
    );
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
    assert_eq!(records, vec![]);
    match engine {
        Err(Error::Unreadable {
            seq: 1,
            acknowledged_through: 3,
            ..
        }) => {}
        other => panic!("expected record 1 to be reported, got {:?}", other.err()),
    }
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
    let interrupted = crate::storage::Directory(dir.path().to_path_buf()).in_progress(1);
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
                        1 => 4064,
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
