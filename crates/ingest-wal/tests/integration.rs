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

#![expect(
    clippy::expect_used,
    reason = "integration test helpers report acknowledgement failures with context"
)]

mod missing_segment;

/// A reader may still hold a checkpoint that predates a writer's release.
/// Two slots of 64 KiB hold at most two 40 KiB records, even if each encodes
/// as one byte. A stale read must fail rather than return an incomplete prefix.
#[test]
fn a_replica_cannot_expand_a_reused_segment_past_its_decoded_capacity() {
    use ingest_wal::{Error, Log, Options};

    for reopen in [false, true] {
        let dir = tempfile::tempdir().expect("log directory");
        let options = Options::new(64 * 1024, 2).with_recovered_size(|_| Some(40 * 1024));
        let mut log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
        let charge = 40 * 1024;
        let over = options.max_record_bytes() + 1;
        assert!(matches!(
            wait_result(log.append_encoded(vec![0], over)),
            Err(Error::RecordTooLarge { bytes, max }) if bytes == over && max == options.max_record_bytes()
        ));
        assert_eq!(wait_ack(log.append_encoded(vec![1], charge)), 1);
        if reopen {
            drop(log);
            let mut replay = Vec::new();
            log = Log::open_required(dir.path(), options, 1, &mut |id, data| {
                replay.push((id, data.to_vec()));
            })
            .expect("reopen");
            assert_eq!(replay, [(1, vec![1])]);
        } else {
            log.release_through(1);
        }
        let second = log.append_encoded(vec![2], charge);
        let third = log.append_encoded(vec![3], charge);
        assert_eq!(wait_ack(second), 2);
        if reopen {
            log.release_through(1);
        }
        assert_eq!(wait_ack(third), 3);
        let stale = Log::snapshot_required(dir.path(), options, 1);
        assert!(
            matches!(
                stale,
                Err(Error::MissingRecords {
                    from_seq: 1,
                    oldest: 2,
                    ..
                })
            ),
            "{stale:?}"
        );
        let expected = [(2, vec![2]), (3, vec![3])];
        assert_eq!(
            Log::snapshot_required(dir.path(), options, 2).expect("current snapshot"),
            expected
        );
        drop(log);
        let mut replay = Vec::new();
        let _log = Log::open_required(dir.path(), options, 2, &mut |id, data| {
            replay.push((id, data.to_vec()));
        })
        .expect("reopen after reuse");
        assert_eq!(replay, expected);
    }
}

#[test]
fn reopening_small_encoded_appends_reuses_room_in_the_current_segment() {
    use ingest_wal::{Log, Options};

    let dir = tempfile::tempdir().expect("log directory");
    let options =
        Options::new(64 * 1024, 2).with_recovered_size(|bytes| (bytes.len() == 1).then_some(4096));
    let mut expected = Vec::new();
    for id in 1_u8..=2 {
        let mut replay = Vec::new();
        let writer = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
            replay.push((seq, bytes.to_vec()));
        })
        .expect("reopen without a checkpoint");
        assert_eq!(replay, expected);
        assert_eq!(
            wait_ack(writer.append_encoded(vec![id], 4096)),
            u64::from(id)
        );
        expected.push((u64::from(id), vec![id]));
    }
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1).expect("both records"),
        expected
    );
    let segments = std::fs::read_dir(dir.path())
        .expect("slots")
        .map(|entry| entry.expect("slot").path())
        .filter(|name| name.extension().is_some_and(|ext| ext == "seg"))
        .count();
    assert_eq!(
        segments, 1,
        "an idle restart must leave the second slot available"
    );
}

#[test]
fn a_raw_writer_cannot_reuse_an_unmeasured_encoded_tail() {
    use ingest_wal::{Log, Options};

    let dir = tempfile::tempdir().expect("log directory");
    let raw = Options::new(64 * 1024, 2);
    let charge = 40 * 1024;
    let encoded = raw.with_recovered_size(|_| Some(40 * 1024));
    let writer = Log::open(dir.path(), encoded, 1, &mut |_, _| {}).expect("open encoded");
    assert_eq!(wait_ack(writer.append_encoded(vec![1], charge)), 1);
    drop(writer);
    let mut replay = Vec::new();
    let writer = Log::open_required(dir.path(), raw, 1, &mut |id, bytes| {
        replay.push((id, bytes.to_vec()));
    })
    .expect("reopen without a size callback");
    assert_eq!(replay, [(1, vec![1])]);
    assert_eq!(wait_ack(writer.append(vec![2; charge])), 2);
    drop(writer);
    let snapshot = Log::snapshot_required(dir.path(), raw, 1).expect("complete snapshot");
    assert_eq!(snapshot, [(1, vec![1]), (2, vec![2; charge])]);
    let slots = std::fs::read_dir(dir.path())
        .expect("slots")
        .map(|e| e.expect("slot").path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "seg"))
        .count();
    assert_eq!(slots, 2, "two 40 KiB exports cannot share a 64 KiB segment");
}

/// The second record keeps the first segment live while a writer advances
/// its checkpoint past the first. A replica may still read both records.
/// Reopening without a decoder must never replenish the raw suffix budget.
#[test]
fn repeated_reopens_count_the_raw_suffix_and_pre_checkpoint_expansion() {
    use ingest_wal::{Log, Options};

    const SEGMENT: usize = 64 * 1024;
    // The format has a 4 KiB file header and 32-byte frame and witness headers.
    const PAYLOAD: usize = SEGMENT - 4096 - 2 * 32;
    let raw = Options::new(SEGMENT, 2);
    let encoded = raw.with_recovered_size(|_| Some(PAYLOAD / 2));
    for reopen in [raw, raw.with_recovered_size(|_| None)] {
        let dir = tempfile::tempdir().expect("log directory");
        let writer = Log::open(dir.path(), encoded, 1, &mut |_, _| {}).expect("encoded writer");
        let mut expected = vec![(1, vec![1]), (2, vec![2])];
        for (id, bytes) in &expected {
            assert_eq!(
                wait_ack(writer.append_encoded(bytes.clone(), PAYLOAD / 2)),
                *id
            );
        }
        writer.release_through(1);
        drop(writer);

        // Two stored bytes and both suffixes use the entire conservative
        // allowance. One more raw byte detects an omitted released record.
        for (id, len, slots) in [(3, 1024, 1), (4, SEGMENT - PAYLOAD - 1026, 1), (5, 1, 2)] {
            let mut replay = Vec::new();
            let writer = Log::open_required(dir.path(), reopen, 2, &mut |seq, data| {
                replay.push((seq, data.to_vec()));
            })
            .expect("resume after record one");
            assert_eq!(replay, expected[1..]);
            let data = vec![u8::try_from(id).expect("small sequence"); len];
            assert_eq!(wait_ack(writer.append(data.clone())), id);
            expected.push((id, data));
            drop(writer);
            let stale = Log::snapshot_required(dir.path(), raw, 1).expect("earlier reader");
            assert_eq!(stale, expected);
            let count = std::fs::read_dir(dir.path())
                .expect("segment directory")
                .map(|entry| entry.expect("file").path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
                .count();
            assert_eq!(count, slots, "after export {id}");
        }
    }
}

fn wait_ack(ack: ingest_wal::Ack) -> u64 {
    wait_result(ack).expect("append acknowledged")
}

fn wait_result(ack: ingest_wal::Ack) -> ingest_wal::Result<u64> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let task = std::thread::spawn(move || sender.send(ack.wait_blocking()));
    let result = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("writer made progress");
    task.join()
        .expect("waiter joined")
        .expect("acknowledgement sent");
    result
}

/// An older writer can admit payloads by their physical sizes alone. If
/// recovery can prove the segment is over budget, it has no raw suffix room.
#[test]
fn a_known_overfull_tail_cannot_accept_even_one_more_byte() {
    use ingest_wal::{Log, Options};
    const CHARGE: usize = 40 * 1024;
    let dir = tempfile::tempdir().expect("log directory");
    let raw = Options::new(64 * 1024, 2);
    let writer = Log::open(dir.path(), raw, 1, &mut |_, _| {}).expect("older writer");
    assert_eq!(wait_ack(writer.append(vec![1])), 1);
    assert_eq!(wait_ack(writer.append(vec![2])), 2);
    drop(writer);
    let mut replay = Vec::new();
    let reader = raw.with_recovered_size(|_| Some(CHARGE));
    let writer = Log::open_required(dir.path(), reader, 1, &mut |id, bytes| {
        replay.push((id, bytes.to_vec()));
    })
    .expect("measure both records");
    assert_eq!(replay, [(1, vec![1]), (2, vec![2])]);
    assert_eq!(wait_ack(writer.append(vec![3])), 3);
    drop(writer);
    assert_eq!(
        Log::snapshot_required(dir.path(), reader, 1).expect("all exports"),
        [(1, vec![1]), (2, vec![2]), (3, vec![3])]
    );
    let slots = std::fs::read_dir(dir.path())
        .expect("segments")
        .map(|entry| entry.expect("file").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .count();
    assert_eq!(slots, 2, "two prior 40 KiB records exceed 64 KiB");
}

/// An earlier reader can still need a record that this writer has released.
/// Losing its frame header doesn't make its decoded bytes available for reuse.
#[test]
fn a_damaged_released_frame_cannot_replenish_the_segment_budget() {
    use ingest_wal::{Log, Options};

    const CHARGE: usize = 18 * 1024;
    let dir = tempfile::tempdir().expect("log directory");
    let options = Options::new(64 * 1024, 2).with_recovered_size(|_| Some(CHARGE));
    let writer = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("writer");
    for id in 1_u8..=3 {
        assert_eq!(
            wait_ack(writer.append_encoded(vec![id; 80], CHARGE)),
            u64::from(id)
        );
    }
    writer.release_through(1);
    drop(writer);

    let segment = dir.path().join("000000.seg");
    let mut image = std::fs::read(&segment).expect("read first segment");
    let header = image
        .windows(80)
        .position(|b| b == [1; 80])
        .expect("record one")
        - 32;
    image[header] ^= 1;
    std::fs::write(&segment, image).expect("damage released frame header");
    let mut replay = Vec::new();
    let writer = Log::open_required(dir.path(), options, 2, &mut |id, data| {
        replay.push((id, data.to_vec()));
    })
    .expect("replay after the checkpoint");
    assert_eq!(replay, [(2, vec![2; 80]), (3, vec![3; 80])]);
    assert!(writer.unreadable().is_none());
    assert_eq!(wait_ack(writer.append_encoded(vec![4; 80], CHARGE)), 4);
    drop(writer);

    let mut image = std::fs::read(&segment).expect("segment after append");
    image[header] ^= 1;
    std::fs::write(&segment, image).expect("restore released frame");
    let expected: Vec<_> = (1_u8..=4).map(|id| (u64::from(id), vec![id; 80])).collect();
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1).expect("earlier reader"),
        expected
    );
    let slots = std::fs::read_dir(dir.path())
        .expect("segments")
        .map(|entry| entry.expect("segment").path())
        .filter(|name| name.extension().is_some_and(|ext| ext == "seg"))
        .count();
    assert_eq!(slots, 2, "four 18 KiB records exceed 64 KiB");
}

/// Recovery copies only the readable payloads. They keep their original
/// decoded charges, and a missing record must not occupy decoded memory.
#[test]
fn an_adopted_tail_counts_the_readable_encoded_records() {
    use ingest_wal::{Log, Options};
    const CHARGE: usize = 18 * 1024;
    let dir = tempfile::tempdir().expect("log directory");
    let options = Options::new(64 * 1024, 2).with_recovered_size(|_| Some(CHARGE));
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("encoded writer");
    for id in 1_u8..=3 {
        assert_eq!(
            wait_ack(log.append_encoded(vec![id; 80], CHARGE)),
            u64::from(id)
        );
    }
    drop(log);
    let original = dir.path().join("000000.seg");
    let mut image = std::fs::read(&original).expect("read segment");
    let middle = image
        .windows(80)
        .position(|bytes| bytes == [2; 80])
        .expect("second export");
    image[middle] ^= 1;
    std::fs::write(&original, image).expect("damage only the second export");
    let damaged =
        Log::open_required(dir.path(), options, 1, &mut |_, _| {}).expect("keep readable copy");
    assert_eq!(damaged.unreadable().map(|report| report.seq), Some(2));
    drop(damaged);
    std::fs::rename(&original, dir.path().join("corrupted")).expect("remove damaged original");

    let mut expected = vec![(1, vec![1; 80]), (3, vec![3; 80])];
    // With the missing record gone, three intact exports fit. Four do not.
    for (id, slots) in [(4_u8, 1), (5, 2)] {
        let mut replay = Vec::new();
        let writer = Log::open_required(dir.path(), options, 1, &mut |seq, bytes| {
            replay.push((seq, bytes.to_vec()));
        })
        .expect("adopt retained copy");
        assert_eq!(writer.skipped(), 1);
        assert_eq!(replay, expected);
        let data = vec![id; 80];
        assert_eq!(
            wait_ack(writer.append_encoded(data.clone(), CHARGE)),
            u64::from(id)
        );
        expected.push((u64::from(id), data));
        drop(writer);
        let count = std::fs::read_dir(dir.path())
            .expect("segments")
            .map(|entry| entry.expect("segment entry").path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "seg"))
            .count();
        assert_eq!(count, slots, "after export {id}");
    }
    let mut replay = Vec::new();
    let reopened = Log::open_required(dir.path(), options, 1, &mut |id, data| {
        replay.push((id, data.to_vec()));
    })
    .expect("read the extended log");
    assert_eq!(reopened.skipped(), 1);
    assert_eq!(replay, expected);
}
