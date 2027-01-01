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

use ingest_wal::{Error, Log, Options};

#[test]
fn losing_the_newest_unreleased_segment_must_not_return_a_shorter_log() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open the writer log");
    assert_eq!(
        log.append(vec![1; 5000])
            .wait_blocking()
            .expect("first ack"),
        1
    );
    assert_eq!(
        log.append(vec![2; 5000])
            .wait_blocking()
            .expect("second ack"),
        2
    );
    drop(log);

    let segments: Vec<_> = std::fs::read_dir(dir.path())
        .expect("list segment files")
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .collect();
    assert_eq!(segments.len(), 2, "newest segment must have no successor");
    let last = segments
        .into_iter()
        .find(|path| {
            std::fs::read(path)
                .expect("read segment")
                .windows(5000)
                .any(|w| w == [2; 5000])
        })
        .expect("segment holding the second acknowledged record");
    std::fs::remove_file(last).expect("remove only the newest segment");

    let mut replayed = Vec::new();
    let reopened = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    });
    assert_eq!(
        replayed,
        [] as [(u64, Vec<u8>); 0],
        "a refused open cannot deliver a partial replay"
    );
    assert!(matches!(
        reopened,
        Err(Error::Inconsistent {
            reason: "is missing an acknowledged ingest log position; restore the log from backup",
            ..
        })
    ));
}

#[test]
fn a_crash_before_the_first_cursor_position_needs_no_repair() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    std::fs::File::create(dir.path().join("SNAPSHOT"))
        .expect("simulate a crash after opening the first cursor");
    let options = Options::new(16384, 4);
    let mut replayed = Vec::new();
    let log = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("an empty log has no acknowledged position to recover");
    assert_eq!(replayed, [] as [(u64, std::vec::Vec<u8>); 0]);
    assert_eq!(log.append(vec![7]).wait_blocking().expect("first ack"), 1);
}

#[test]
fn an_empty_published_log_reopens_after_losing_its_first_header() {
    for blank in [false, true] {
        let dir = tempfile::tempdir().expect("temporary log directory");
        let options = Options::new(16384, 4);
        let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open the empty writer");
        drop(log);

        let first = dir.path().join("000000.seg");
        if blank {
            std::fs::write(&first, vec![0; 16384]).expect("simulate a blank first header");
        } else {
            std::fs::remove_file(&first).expect("simulate interrupted first segment creation");
        }

        let mut replayed = Vec::new();
        let reopened = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
            replayed.push((seq, bytes.to_vec()));
        })
        .expect("recover an empty log using its published identity");
        assert_eq!(replayed, [] as [(u64, Vec<u8>); 0]);
        assert_eq!(
            reopened
                .append(vec![9])
                .wait_blocking()
                .expect("acknowledge its first record"),
            1
        );
        drop(reopened);
        assert_eq!(
            Log::snapshot(dir.path(), options, 1).expect("read the first record"),
            vec![(1, vec![9])]
        );
    }
}

#[test]
fn a_damaged_version_byte_does_not_hide_an_intact_acknowledged_record() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(
        log.append(vec![42])
            .wait_blocking()
            .expect("acknowledge record"),
        1
    );
    drop(log);

    let segment = dir.path().join("000000.seg");
    let mut bytes = std::fs::read(&segment).expect("read segment");
    bytes[8] ^= 1;
    std::fs::write(&segment, bytes).expect("damage version byte");
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1).expect("read intact record"),
        vec![(1, vec![42])]
    );
    let mut replayed = Vec::new();
    let reopened = Log::open_required(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("repair the damaged version byte");
    assert_eq!(replayed, vec![(1, vec![42])]);
    drop(reopened);
    assert_eq!(
        std::fs::read(&segment).expect("read repaired segment")[8],
        2
    );
}

#[test]
fn a_partial_successor_header_does_not_hide_prior_acknowledgements() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(log.append(vec![1]).wait_blocking().expect("ack 1"), 1);
    assert_eq!(log.append(vec![2]).wait_blocking().expect("ack 2"), 2);
    drop(log);

    let mut partial = vec![0; 16384];
    partial[..8].copy_from_slice(b"SPICEWAL");
    std::fs::write(dir.path().join("000001.seg"), partial)
        .expect("simulate an interrupted successor header write");
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1).expect("read acknowledged records"),
        vec![(1, vec![1]), (2, vec![2])]
    );
    let mut replayed = Vec::new();
    let reopened = Log::open_required(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("recover after an interrupted successor header");
    assert_eq!(replayed, vec![(1, vec![1]), (2, vec![2])]);
    drop(reopened);
}

#[test]
fn an_inactive_reader_does_not_omit_intact_records_after_a_stale_cursor() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(log.append(vec![1]).wait_blocking().expect("first ack"), 1);
    let prior = std::fs::read(dir.path().join("SNAPSHOT")).expect("first position");
    assert_eq!(log.append(vec![2]).wait_blocking().expect("second ack"), 2);
    drop(log);
    std::fs::write(dir.path().join("SNAPSHOT"), prior).expect("restore stale position");

    assert_eq!(
        Log::snapshot(dir.path(), options, 1).expect("inspect inactive log"),
        vec![(1, vec![1]), (2, vec![2])]
    );
}

#[test]
fn a_required_snapshot_refuses_a_missing_directory() {
    let root = tempfile::tempdir().expect("temporary state root");
    let dir = root.path().join("ingest-wal");
    let options = Options::new(16384, 4);
    let log = Log::open(&dir, options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(log.append(vec![3]).wait_blocking().expect("acknowledge"), 1);
    drop(log);
    std::fs::rename(&dir, root.path().join("saved-log")).expect("move log out of state");

    assert!(matches!(
        Log::snapshot_required(&dir, options, 1),
        Err(Error::Inconsistent {
            reason: "required ingest log has no segment; restore it from backup",
            ..
        })
    ));
}

#[test]
fn a_required_writer_refuses_an_unrelated_segment_name() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    std::fs::File::create(dir.path().join("saved.seg"))
        .expect("leave only a file outside the WAL segment naming scheme");

    let mut replayed = Vec::new();
    assert!(matches!(
        Log::open_required(dir.path(), options, 1, &mut |seq, bytes| {
            replayed.push((seq, bytes.to_vec()));
        }),
        Err(Error::Inconsistent {
            reason: "required ingest log has no segment; restore it from backup",
            ..
        })
    ));
    assert_eq!(replayed, [] as [(u64, Vec<u8>); 0]);
    assert!(!dir.path().join("000000.seg").exists());
}

#[test]
fn a_reader_cursor_lock_makes_writer_claim_retryable() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("first writer");
    assert_eq!(log.append(vec![4]).wait_blocking().expect("acknowledge"), 1);
    drop(log);

    let cursor = std::fs::File::open(dir.path().join("SNAPSHOT")).expect("open cursor");
    cursor.try_lock_shared().expect("reader holds cursor");
    let mut replayed = Vec::new();
    assert!(matches!(
        Log::open(dir.path(), options, 1, &mut |seq, bytes| {
            replayed.push((seq, bytes.to_vec()));
        }),
        Err(Error::InUse { .. })
    ));
    assert_eq!(
        replayed,
        [] as [(u64, Vec<u8>); 0],
        "failed opens cannot deliver records"
    );
    drop(cursor);
    Log::open(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("second writer opens after reader releases cursor");
    assert_eq!(replayed, vec![(1, vec![4])]);
}

#[test]
fn an_adopted_gap_is_visible_as_an_explicitly_discarded_position() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(log.append(vec![7]).wait_blocking().expect("acknowledge"), 1);
    drop(log);

    let segment = dir.path().join("000000.seg");
    let mut bytes = std::fs::read(&segment).expect("read segment");
    bytes[4128] ^= 1;
    std::fs::write(&segment, bytes).expect("damage acknowledged record");
    let damaged = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("open the unreadable log without acknowledging new records");
    assert!(damaged.unreadable().is_some());
    drop(damaged);

    std::fs::remove_file(&segment).expect("explicitly remove the damaged segment");
    let adopted = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("adopt the kept copy after explicit removal");
    assert_eq!(adopted.skipped(), 1);
    drop(adopted);
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1)
            .expect("a follower must recognize the explicitly discarded position"),
        []
    );

    let resumed = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("continue after the explicit discard");
    assert_eq!(
        resumed.append(vec![8]).wait_blocking().expect("next ack"),
        2
    );
    drop(resumed);
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 1)
            .expect("the follower reads the next record after the adopted gap"),
        vec![(2, vec![8])]
    );
}

#[test]
fn an_empty_log_replaces_an_oversized_invalid_cursor_before_acknowledging() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    std::fs::write(dir.path().join("SNAPSHOT"), [0; 64])
        .expect("simulate an interrupted cursor initialization");
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("an empty log has no position to recover");
    assert_eq!(log.append(vec![7]).wait_blocking().expect("first ack"), 1);
    drop(log);

    let mut replayed = Vec::new();
    let reopened = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("an acknowledged record must survive reopening");
    assert_eq!(replayed, vec![(1, vec![7])]);
    drop(reopened);
    assert_eq!(
        std::fs::metadata(dir.path().join("SNAPSHOT"))
            .expect("read cursor size")
            .len(),
        48
    );
}

#[test]
fn a_refused_open_preserves_the_damaged_segment_for_repair() {
    use std::collections::BTreeMap;

    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(16384, 4);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(
        log.append(b"canary".to_vec())
            .wait_blocking()
            .expect("acknowledge"),
        1
    );
    drop(log);

    let segment = dir.path().join("000000.seg");
    let original = std::fs::read(&segment).expect("read acknowledged segment");
    let mut damaged = original.clone();
    damaged[4064..4096].fill(0);
    damaged[4136..].fill(0);
    damaged[4128] ^= 1;
    std::fs::write(&segment, &damaged).expect("damage record and witness");
    let files = || {
        std::fs::read_dir(dir.path())
            .expect("list ingest log directory")
            .map(|entry| {
                let entry = entry.expect("read ingest log entry");
                (
                    entry.file_name(),
                    std::fs::read(entry.path()).expect("read ingest log file"),
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let before = files();

    assert!(matches!(
        Log::open(dir.path(), options, 1, &mut |_, _| {}),
        Err(Error::Inconsistent {
            reason: "is missing an acknowledged ingest log position; restore the log from backup",
            ..
        })
    ));
    assert_eq!(
        files(),
        before,
        "a refused open must preserve every log file"
    );

    std::fs::write(&segment, original).expect("restore the acknowledged segment");
    let mut replayed = Vec::new();
    let repaired = Log::open(dir.path(), options, 1, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("open the repaired log");
    assert_eq!(replayed, [(1, b"canary".to_vec())]);
    drop(repaired);
}

#[test]
fn an_adopted_copy_must_not_hide_damage_to_a_later_acknowledged_export() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(4096 * 12, 2);
    let segment = dir.path().join("000000.seg");
    let damage = |path: &std::path::Path, value: u8| {
        let mut bytes = std::fs::read(path).expect("read segment to damage");
        let at = bytes
            .windows(32)
            .position(|window| window == [value; 32])
            .expect("find the exact acknowledged record");
        bytes[at] ^= 1;
        std::fs::write(path, bytes).expect("damage only the selected record");
    };

    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    assert_eq!(log.append(vec![11; 80]).wait_blocking().expect("ack 1"), 1);
    assert_eq!(log.append(vec![12; 80]).wait_blocking().expect("ack 2"), 2);
    drop(log);
    damage(&segment, 11);
    let damaged = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("keep readable copy");
    assert_eq!(damaged.unreadable().map(|record| record.seq), Some(1));
    drop(damaged);
    let kept_path = dir.path().join("000001.seg");
    let kept_bytes = std::fs::read(&kept_path).expect("keep the recovery copy for repair");
    damage(&kept_path, 12);
    std::fs::rename(&segment, dir.path().join("moved")).expect("discard damaged original");
    assert!(matches!(
        Log::open(dir.path(), options, 1, &mut |_, _| {}),
        Err(Error::Inconsistent {
            path,
            reason: "changed after its kept copy was written; restore it from backup"
        }) if path == kept_path
    ));
    std::fs::write(&kept_path, kept_bytes).expect("restore the recovery copy");
    let adopted = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("adopt kept copy");
    assert_eq!(adopted.skipped(), 1);
    assert_eq!(
        adopted.append(vec![13; 80]).wait_blocking().expect("ack 3"),
        3
    );
    drop(adopted);
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 3).expect("read intact third export"),
        [(3, vec![13; 80])]
    );

    let adopted_path = dir.path().join("000001.seg");
    let adopted_bytes = std::fs::read(&adopted_path).expect("keep adopted copy for repair");
    let copied_offset = adopted_bytes
        .windows(32)
        .position(|window| window == [12; 32])
        .expect("find the retained second export");
    damage(&adopted_path, 12);
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 3)
            .expect("the committed copied prefix is no longer needed"),
        [(3, vec![13; 80])]
    );
    let mut replayed = Vec::new();
    let writer = Log::open_required(dir.path(), options, 3, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("resume after the committed copied prefix");
    assert_eq!(replayed, [(3, vec![13; 80])]);
    assert_eq!(
        writer.append(vec![14; 80]).wait_blocking().expect("ack 4"),
        4
    );
    drop(writer);
    assert_eq!(
        Log::snapshot_required(dir.path(), options, 3).expect("read the remaining suffix"),
        [(3, vec![13; 80]), (4, vec![14; 80])]
    );
    assert!(matches!(
        Log::snapshot_required(dir.path(), options, 2),
        Err(Error::Inconsistent {
            path,
            reason: "changed after its kept copy was adopted; restore it from backup"
        }) if path == adopted_path
    ));
    let mut updated = std::fs::read(&adopted_path).expect("read copy after fourth export");
    updated[copied_offset] = adopted_bytes[copied_offset];
    std::fs::write(&adopted_path, updated).expect("restore only the copied record");

    let later = std::fs::read_dir(dir.path())
        .expect("list segments")
        .map(|entry| entry.expect("read segment entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "seg"))
        .find(|path| {
            std::fs::read(path)
                .expect("read segment")
                .windows(32)
                .any(|window| window == [13; 32])
        })
        .expect("find newly acknowledged export");
    damage(&later, 13);
    assert!(matches!(
        Log::snapshot_required(dir.path(), options, 3),
        Err(Error::Unreadable { seq: 3, .. })
    ));
}

#[test]
fn a_damaged_kept_copy_before_adoption_does_not_block_a_committed_prefix() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(4096 * 2, 4);
    let writer = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    for seq in 1..=3 {
        assert_eq!(
            writer
                .append(vec![u8::try_from(seq).expect("small record number"); 3000])
                .wait_blocking()
                .expect("acknowledge record"),
            seq
        );
    }
    drop(writer);
    let before: Vec<_> = std::fs::read_dir(dir.path())
        .expect("list original segments")
        .map(|entry| entry.expect("read directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .collect();

    let segment_with = |value: u8| {
        std::fs::read_dir(dir.path())
            .expect("list segment files")
            .map(|entry| entry.expect("read directory entry").path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
            .find(|path| {
                std::fs::read(path)
                    .expect("read segment")
                    .windows(32)
                    .any(|window| window == [value; 32])
            })
            .expect("find segment holding the selected acknowledged record")
    };
    let second = segment_with(2);
    let third = segment_with(3);

    let damage = |path: &std::path::Path, value: u8| {
        let mut bytes = std::fs::read(path).expect("read segment");
        let at = bytes
            .windows(32)
            .position(|window| window == [value; 32])
            .expect("find acknowledged payload");
        bytes[at] ^= 1;
        std::fs::write(path, bytes).expect("damage selected payload");
    };
    damage(&second, 2);
    let inspected = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("inspect damaged second segment and keep its copy");
    assert_eq!(inspected.unreadable().map(|record| record.seq), Some(2));
    drop(inspected);
    let kept = std::fs::read_dir(dir.path())
        .expect("list segments after inspection")
        .map(|entry| entry.expect("read directory entry").path())
        .find(|path| path.extension().is_some_and(|ext| ext == "seg") && !before.contains(path))
        .expect("find kept copy made by inspection");
    let mut copy = std::fs::read(&kept).expect("read kept copy");
    copy[4096 - 32] ^= 1;
    std::fs::write(&kept, copy).expect("damage kept-copy witness");
    std::fs::rename(&second, dir.path().join("removed-second"))
        .expect("move damaged second segment out of the log");

    assert_eq!(
        Log::snapshot_required(dir.path(), options, 3)
            .expect("read the intact acknowledged suffix past the committed prefix"),
        [(3, vec![3; 3000])]
    );
    let mut replayed = Vec::new();
    let resumed = Log::open_required(dir.path(), options, 3, &mut |seq, bytes| {
        replayed.push((seq, bytes.to_vec()));
    })
    .expect("resume after the committed kept copy");
    assert_eq!(replayed, [(3, vec![3; 3000])]);
    drop(resumed);
    assert!(matches!(
        Log::snapshot_required(dir.path(), options, 2),
        Err(Error::MissingRecords {
            path,
            from_seq: 2,
            oldest: 3,
        }) if path == third
    ));
}

#[test]
fn recopying_an_adopted_segment_cannot_discard_an_intact_export() {
    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(4096 * 12, 2);
    let original = dir.path().join("000000.seg");
    let writer = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    for (seq, value) in [(1, 11), (2, 12)] {
        assert_eq!(
            writer
                .append(vec![value; 80])
                .wait_blocking()
                .expect("acknowledge export"),
            seq
        );
    }
    drop(writer);
    let damage = |path: &std::path::Path, value: u8| {
        let mut bytes = std::fs::read(path).expect("read segment");
        let at = bytes
            .windows(32)
            .position(|window| window == [value; 32])
            .expect("find selected export");
        bytes[at] ^= 1;
        std::fs::write(path, bytes).expect("damage only selected export");
    };
    damage(&original, 11);
    let inspected = Log::open(dir.path(), options, 1, &mut |_, _| {})
        .expect("inspect the first damaged export");
    assert_eq!(inspected.unreadable().map(|record| record.seq), Some(1));
    drop(inspected);
    std::fs::rename(&original, dir.path().join("removed-original"))
        .expect("move damaged original out of the log");
    let adopted = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("adopt the kept copy");
    assert_eq!(adopted.skipped(), 1);
    assert_eq!(
        adopted.append(vec![13; 80]).wait_blocking().expect("ack 3"),
        3
    );
    drop(adopted);

    let adopted_path = dir.path().join("000001.seg");
    damage(&adopted_path, 13);
    let inspected_again = Log::open(dir.path(), options, 3, &mut |_, _| {})
        .expect("inspect the later damaged export");
    assert_eq!(
        inspected_again.unreadable().map(|record| record.seq),
        Some(3)
    );
    drop(inspected_again);
    std::fs::rename(&adopted_path, dir.path().join("removed-adopted"))
        .expect("move adopted segment out of the log");

    assert!(matches!(
        Log::snapshot_required(dir.path(), options, 2),
        Err(Error::Inconsistent {
            path,
            reason: "required ingest log has no segment; restore it from backup"
        }) if path == dir.path()
    ));
}

#[test]
fn a_segment_from_another_log_cannot_replace_an_acknowledged_export() {
    let dir = tempfile::tempdir().expect("temporary root");
    let options = Options::new(16384, 2);
    for name in ["left", "right"] {
        let log = Log::open(&dir.path().join(name), options, 1, &mut |_, _| {})
            .expect("open independent log");
        assert_eq!(
            log.append(name.as_bytes().to_vec())
                .wait_blocking()
                .expect("acknowledge export"),
            1
        );
    }
    let left_first = std::fs::read(dir.path().join("left/000000.seg"))
        .expect("read the left log's first segment");
    let right_first = std::fs::read(dir.path().join("right/000000.seg"))
        .expect("read the right log's first segment");
    assert_eq!(&left_first[40..48], &right_first[40..48]);
    std::fs::copy(
        dir.path().join("right/000000.seg"),
        dir.path().join("left/000000.seg"),
    )
    .expect("replace only the segment, leaving the left cursor");
    let swapped_segment = dir.path().join("left/000000.seg");
    assert!(matches!(
        Log::snapshot_required(&dir.path().join("left"), options, 1),
        Err(Error::Inconsistent { path, reason: "belongs to another log" }) if path == swapped_segment
    ));
    let mut replayed = Vec::new();
    assert!(matches!(
        Log::open_required(&dir.path().join("left"), options, 1, &mut |seq, bytes| {
            replayed.push((seq, bytes.to_vec()));
        }),
        Err(Error::Inconsistent { path, reason: "belongs to another log" }) if path == swapped_segment
    ));
    assert_eq!(replayed, [] as [(u64, Vec<u8>); 0]);
}

#[test]
fn a_released_full_segment_stays_released_after_an_idle_witness_roll() {
    use std::{io::Read, sync::mpsc, thread, time::Duration};

    let dir = tempfile::tempdir().expect("temporary log directory");
    let options = Options::new(Options::SEGMENT_BYTES, 2);
    let log = Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("open writer");
    let max = log.max_record_bytes();
    assert_eq!(log.append(vec![1; max]).wait_blocking().expect("ack 1"), 1);
    log.release_through(1);
    // A new headed segment proves the idle witness rolled before the append.
    let successor = dir.path().join("000001.seg");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut magic = [0; 8];
        if std::fs::File::open(&successor)
            .and_then(|mut file| file.read_exact(&mut magic))
            .is_ok()
            && magic == *b"SPICEWAL"
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the idle writer did not publish a successor segment"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let ack = log.append(vec![2; max]);
    let (sent, received) = mpsc::channel();
    thread::spawn(move || {
        sent.send(ack.wait_blocking())
            .expect("report second acknowledgement");
    });
    let first = received.recv_timeout(Duration::from_secs(10));
    if first.is_err() {
        // Let the old implementation finish so the test process can shut down.
        log.release_through(1);
        let second = received.recv_timeout(Duration::from_secs(10));
        assert!(
            second.is_ok(),
            "the duplicate release must unblock the old writer"
        );
    }
    assert!(
        matches!(&first, Ok(Ok(2))),
        "a released segment must acknowledge the next export as record 2: {first:?}"
    );
}
