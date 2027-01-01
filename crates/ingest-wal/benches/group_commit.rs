// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Run with `cargo bench -p ingest-wal --bench group_commit` on a local disk.
//! Compare a drain that releases the previous burst halfway through submission
//! with the same writes when the drain is idle. Time through acknowledgement,
//! then reopen and check every byte. Even one block per record fits one segment.

use std::time::Instant;

use ingest_wal::{Log, Options};

const RECORDS: u32 = 10_240;

fn payload(seq: u32) -> Vec<u8> {
    seq.to_le_bytes().repeat(256)
}

fn measure(width: u32, release: bool) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let log = Log::open(dir.path(), Options::default(), 1, &mut |_, _| {
        panic!("new log already holds a record")
    })?;
    let mut samples = Vec::new();
    let mut pending = Vec::new();
    let start = Instant::now();
    for base in (0..RECORDS).step_by(usize::try_from(width)?) {
        for index in 1..=width {
            if release && base > 0 && index == width / 2 + 1 {
                log.release_through(u64::from(base));
            }
            let seq = base + index;
            let data = payload(seq);
            pending.push((seq, Instant::now(), log.append(data)));
        }
        for (seq, sent, ack) in pending.drain(..) {
            assert_eq!(ack.wait_blocking()?, u64::from(seq));
            samples.push(sent.elapsed());
        }
    }
    let elapsed = start.elapsed();
    drop(log);

    let mut replayed = 0;
    let _reopened = Log::open(dir.path(), Options::default(), 1, &mut |seq, data| {
        replayed += 1;
        assert_eq!(seq, u64::from(replayed));
        assert_eq!(data, payload(replayed));
    })?;
    assert_eq!(replayed, RECORDS);
    samples.sort_unstable();
    let percentile = |rank: usize| samples[(samples.len() * rank).div_ceil(1000) - 1];
    println!(
        "width={width} release={release} replayed={replayed} exports/s={:.0} p99={:?} p99.9={:?}",
        f64::from(RECORDS) / elapsed.as_secs_f64(),
        percentile(990),
        percentile(999),
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for width in [8, 32, 128] {
        measure(width, false)?;
        measure(width, true)?;
    }
    Ok(())
}
