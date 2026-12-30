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
        32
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
