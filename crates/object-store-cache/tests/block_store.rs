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

//! The slab store's contract: bytes round-trip and survive a reopen, a
//! same-length corruption, a truncation or another block's entry is a miss
//! (never other bytes), interrupted writes leave nothing behind, a slab whose
//! files do not verify is quarantined alone, and the rescan and reclaim paths.

use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use bytes::Bytes;
use futures::FutureExt;
use object_store_cache::testing::{
    BlockKey, BlockStore, ObjectKey, SlabPutEvent, SlabPutHook, SlabStore, StoredMeta, entry_len,
};
use tokio::sync::Notify;

use crate::support::{
    dat_bytes, data, find_in_slabs, find_once, flip_byte, reclaim_one, slab_dir, slab_files,
    slab_names,
};

const MIB: usize = 1 << 20;

async fn open(dir: &Path) -> Arc<dyn BlockStore> {
    SlabStore::open(dir, 8 * MIB as u64)
        .await
        .expect("open slab store")
}

/// True when `got` is exactly `want` (compares without printing 1 MiB values).
fn same(got: Option<&Bytes>, want: &Bytes) -> bool {
    got == Some(want)
}

fn key(i: u64) -> BlockKey {
    BlockKey::new(
        ObjectKey {
            store: "s3://bucket".into(),
            path: format!("data/file-{}.vortex", i / 16).into(),
            block_size: MIB as u64,
        },
        i % 16,
    )
}

/// Deterministic bytes for block `seed`.
fn block(seed: u64, len: usize) -> Bytes {
    data(seed, u64::try_from(len).expect("len"))
}

/// The slab file and offset of the first data byte of `data`.
fn locate(dir: &Path, data: &[u8]) -> (PathBuf, u64) {
    find_once(
        &slab_dir(dir),
        None,
        &data[..64],
        "expected one copy of the block",
    )
}

#[tokio::test]
async fn round_trip_survives_reopen() {
    let sizes = [1usize, 4095, 4096, 4097, MIB, 3 * MIB + 7];
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut expected = Vec::new();
        for (i, len) in sizes
            .iter()
            .copied()
            .chain(std::iter::repeat_n(MIB, 12))
            .enumerate()
        {
            expected.push((key(i as u64), block(i as u64, len)));
        }
        let store = open(tmp.path()).await;
        for (k, v) in &expected {
            store
                .put(k, v.clone(), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        for (k, v) in &expected {
            assert!(
                same(store.get(k).await.expect("get").as_ref(), v),
                "{k:?} before reopen"
            );
        }
        assert!(store.get(&key(999)).await.expect("get").is_none());
        assert_eq!(store.len(), expected.len() as u64);
        let total: u64 = expected.iter().map(|(_, v)| v.len() as u64).sum();
        assert_eq!(store.resident_bytes(), total);
        store.close().await.expect("close");
        drop(store);

        let store = open(tmp.path()).await;
        for (k, v) in &expected {
            assert!(
                same(store.get(k).await.expect("get").as_ref(), v),
                "{k:?} after reopen"
            );
        }
        assert_eq!(store.len(), expected.len() as u64, "after reopen");
        assert_eq!(store.resident_bytes(), total, "after reopen");
        assert_eq!(store.counters().corrupt_reads, 0);
        store.close().await.expect("close");
    }
}

#[tokio::test]
async fn same_length_corruption_is_a_miss() {
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = open(tmp.path()).await;
        let entries: Vec<_> = (0..8).map(|i| (key(i), block(i, MIB))).collect();
        for (k, v) in &entries {
            store
                .put(k, v.clone(), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        store.close().await.expect("close");
        drop(store);
        let store = open(tmp.path()).await;

        let (k3, v3) = &entries[3];
        let (path, data_at) = locate(tmp.path(), v3);
        flip_byte(&path, data_at + 777_777, 0x5A);

        assert!(
            store.get(k3).await.expect("get").is_none(),
            "corrupt block served"
        );
        assert!(
            store.get(k3).await.expect("get").is_none(),
            "corrupt block kept"
        );
        assert_eq!(store.counters().corrupt_reads, 1);
        for (i, (k, v)) in entries.iter().enumerate() {
            if i != 3 {
                assert!(
                    same(store.get(k).await.expect("get").as_ref(), v),
                    "key {i}"
                );
            }
        }
        store.close().await.expect("close");
    }
}

#[tokio::test]
async fn digest_collision_is_a_miss() {
    // Another block's whole entry where this key's entry is: the stored key
    // differs, so the entry is a miss, never the other block's bytes.
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open");
    store
        .put(&key(1), block(1, 4096), &StoredMeta::NONE)
        .await
        .expect("put");
    store
        .put(&key(2), block(2, 4096), &StoredMeta::NONE)
        .await
        .expect("put");
    let (path1, data1) = store.data_location(&key(1)).expect("located");
    let (path2, data2) = store.data_location(&key(2)).expect("located");
    let entry_len = 4096 + 4096;
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path1)
        .expect("open");
    let mut entry = vec![0u8; entry_len];
    f.read_exact_at(&mut entry, data1 - 4096)
        .expect("read entry 1");
    drop(f);
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&path2)
        .expect("open");
    f.write_all_at(&entry, data2 - 4096)
        .expect("overwrite entry 2");
    drop(f);
    assert!(store.get(&key(2)).await.expect("get").is_none());
    assert_eq!(store.counters().corrupt_reads, 1);
    assert!(same(
        store.get(&key(1)).await.expect("get").as_ref(),
        &block(1, 4096)
    ));
}

#[tokio::test]
async fn truncated_entry_is_a_miss() {
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = open(tmp.path()).await;
        let v = block(7, MIB);
        store
            .put(&key(7), v.clone(), &StoredMeta::NONE)
            .await
            .expect("put");
        let (path, data_at) = locate(tmp.path(), &v);
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open");
        f.set_len(data_at + MIB as u64 - 1).expect("truncate");
        assert!(store.get(&key(7)).await.expect("get").is_none());
        assert_eq!(store.len(), 0);
    }
}

#[tokio::test]
async fn interrupted_write_leftovers_are_removed_on_open() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    store
        .put(&key(1), block(1, 4096), &StoredMeta::NONE)
        .await
        .expect("put");
    store.close().await.expect("close");
    std::fs::write(
        tmp.path().join("slabs").join("slab-00000009.idx.tmp"),
        b"torn",
    )
    .expect("tmp");
    let store = open(tmp.path()).await;
    assert!(
        !tmp.path()
            .join("slabs")
            .join("slab-00000009.idx.tmp")
            .exists()
    );
    assert_eq!(store.len(), 1);
}

#[tokio::test]
async fn unsealed_slab_is_rescanned_and_torn_tail_dropped() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open");
    for i in 0..5 {
        store
            .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    // No close: the active slab has no `.idx`, as after a crash. Tear the last
    // entry's data so its CRC fails (the header still verifies).
    let (path, at) = store.data_location(&key(4)).expect("located");
    drop(store);
    flip_byte(&path, at + 5, 0x5A);
    assert!(!tmp.path().join("slabs").join("slab-00000000.idx").exists());

    // The rescan checks every entry's data, so the torn entry is not listed
    // (and so never read as a corrupt entry).
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("reopen");
    assert!(tmp.path().join("slabs").join("slab-00000000.idx").exists());
    assert_eq!(store.len(), 4);
    for i in 0..4 {
        assert!(same(
            store.get(&key(i)).await.expect("get").as_ref(),
            &block(i, 100_000)
        ));
    }
    assert!(store.get(&key(4)).await.expect("get").is_none());
    assert_eq!(store.counters().corrupt_reads, 0);
}

#[tokio::test]
async fn slab_torn_in_its_first_entry_is_not_quarantined() {
    // A crash while the first entry of a new active slab was being written,
    // after later entries landed: its first page is zeros (nothing written
    // yet), or its header landed and its data did not. Either is a torn
    // write, not corruption or another format: nothing is listed (the scan
    // cannot trust what follows) and the slab is not quarantined.
    for header_landed in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        for i in 0..4 {
            store
                .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        let (path, at) = store.data_location(&key(0)).expect("located");
        drop(store);
        assert!(!tmp.path().join("slabs").join("slab-00000000.idx").exists());
        if header_landed {
            flip_byte(&path, at + 5, 0x5A);
        } else {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("open dat");
            std::os::unix::fs::FileExt::write_all_at(
                &file,
                &vec![0u8; usize::try_from(entry_len(100_000)).expect("len")],
                0,
            )
            .expect("zero the first entry");
        }

        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("reopen");
        assert_eq!(
            store.counters().quarantined_slabs,
            0,
            "header_landed={header_landed}"
        );
        assert_eq!(store.len(), 0, "header_landed={header_landed}");
        for i in 0..4 {
            assert!(
                store.get(&key(i)).await.expect("get").is_none(),
                "header_landed={header_landed} key {i}"
            );
        }
        // The store keeps working.
        store
            .put(&key(9), block(9, 4096), &StoredMeta::NONE)
            .await
            .expect("put after reopen");
        assert!(same(
            store.get(&key(9)).await.expect("get").as_ref(),
            &block(9, 4096)
        ));
    }
}

#[tokio::test]
async fn torn_tail_is_not_relisted() {
    // A torn tail in the slab active at a crash (no `.idx`), and a
    // same-length corruption in a sealed slab (listed by its `.idx`). Over
    // three reopens neither is served, and the corruption is counted once:
    // the first read finds it and tombstones it.
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = 3 * entry_len(100_000);
    let store = SlabStore::open(tmp.path(), slab).await.expect("open");
    for i in 0..5 {
        store
            .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    // Keys 0, 1 and 2 fill slab 0, which the fourth put sealed; keys 3 and 4 are in
    // slab 1, left without an index.
    let (sealed_path, sealed_at) = store.data_location(&key(1)).expect("located");
    let (torn_path, torn_at) = store.data_location(&key(4)).expect("located");
    drop(store);
    assert!(tmp.path().join("slabs").join("slab-00000000.idx").exists());
    assert!(!tmp.path().join("slabs").join("slab-00000001.idx").exists());
    flip_byte(&sealed_path, sealed_at + 99, 0x5A);
    flip_byte(&torn_path, torn_at + 5, 0x5A);

    let mut corrupt = Vec::new();
    for round in 0..3 {
        let store = SlabStore::open(tmp.path(), slab).await.expect("reopen");
        let mut served = Vec::new();
        for i in 0..5 {
            if let Some(b) = store.get(&key(i)).await.expect("get") {
                assert!(same(Some(&b), &block(i, 100_000)), "round {round} key {i}");
                served.push(i);
            }
        }
        assert_eq!(served, vec![0, 2, 3], "round {round}");
        assert_eq!(store.len(), 3, "round {round}");
        corrupt.push(store.counters().corrupt_reads);
    }
    assert_eq!(corrupt, vec![1, 0, 0], "corrupt reads per reopen");
}

#[tokio::test]
async fn removed_entry_stays_removed_after_restart() {
    for sealed in [true, false] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        for i in 0..6 {
            store
                .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        if sealed {
            store.close().await.expect("close");
        }
        store.remove(&key(1)).await.expect("remove");
        store.remove(&key(4)).await.expect("remove");
        drop(store);
        for round in 0..2 {
            let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
                .await
                .expect("reopen");
            let mut served = Vec::new();
            for i in 0..6 {
                if let Some(b) = store.get(&key(i)).await.expect("get") {
                    assert!(same(Some(&b), &block(i, 100_000)), "key {i}");
                    served.push(i);
                }
            }
            assert_eq!(served, vec![0, 2, 3, 5], "sealed={sealed} round {round}");
            assert_eq!(store.len(), 4, "sealed={sealed} round {round}");
            assert_eq!(store.counters().corrupt_reads, 0);
        }
        // A removed key written again is listed again after a restart.
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("reopen");
        store
            .put(&key(4), block(4, 100_000), &StoredMeta::NONE)
            .await
            .expect("put again");
        store.close().await.expect("close");
        drop(store);
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("reopen");
        assert!(same(
            store.get(&key(4)).await.expect("get").as_ref(),
            &block(4, 100_000)
        ));
        assert_eq!(store.len(), 5, "sealed={sealed}: rewritten key");
    }
}

#[tokio::test]
async fn slab_reclaim_drops_the_emptiest_slab() {
    let tmp = tempfile::tempdir().expect("tempdir");
    // 1 MiB slabs hold three 256 KiB entries each (4 KiB header + 256 KiB).
    let store = SlabStore::open(tmp.path(), MIB as u64).await.expect("open");
    for i in 0..12 {
        store
            .put(&key(i), block(i, 256 << 10), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    store.close().await.expect("close");
    assert_eq!(store.slab_count(), 4);
    // Slab 1 holds keys 3, 4, 5: remove two, reclaim, the third goes with it.
    store.remove(&key(3)).await.expect("remove");
    store.remove(&key(4)).await.expect("remove");
    let freed = reclaim_one(&*store).await.expect("reclaim");
    assert_eq!(freed, Some(3 * ((256 << 10) + 4096)));
    assert_eq!(store.slab_count(), 3);
    assert!(store.get(&key(5)).await.expect("get").is_none());
    assert_eq!(store.len(), 9);
    // Removing every entry of a slab deletes it.
    for i in 0..3 {
        store.remove(&key(i)).await.expect("remove");
    }
    assert_eq!(store.slab_count(), 2);
    assert!(!tmp.path().join("slabs").join("slab-00000000.dat").exists());
    for i in 6..12 {
        assert!(same(
            store.get(&key(i)).await.expect("get").as_ref(),
            &block(i, 256 << 10)
        ));
    }
}

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
}

#[tokio::test]
async fn holes_in_unsealed_slab_drop_later_entries_and_disk_matches_files() {
    // Two writes into the active slab failed after reserving their regions
    // (entries 2 and 3), later writes completed, and the process stopped
    // before the slab was sealed. A failed write leaves its region without a
    // header: zeros where a later write extended the file. The scan stops at
    // the first hole, so entry 4 is dropped with it (a later miss): past a
    // region that does not verify, entry boundaries cannot be trusted.
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open");
    for i in 0..5 {
        store
            .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    let mut holes = Vec::new();
    for i in [2, 3] {
        let (path, data_at) = store.data_location(&key(i)).expect("located");
        holes.push((path, data_at - 4096));
    }
    drop(store);
    let zeros = vec![0u8; usize::try_from(entry_len(100_000)).expect("len")];
    for (path, at) in &holes {
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open slab");
        f.write_all_at(&zeros, *at)
            .expect("zero the failed write's region");
    }
    assert!(!tmp.path().join("slabs").join("slab-00000000.idx").exists());

    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("reopen");
    let mut recovered = Vec::new();
    for i in 0..5 {
        if let Some(b) = store.get(&key(i)).await.expect("get") {
            assert!(same(Some(&b), &block(i, 100_000)), "entry {i} bytes");
            recovered.push(i);
        }
    }
    assert_eq!(recovered, vec![0, 1], "entries recovered before the holes");
    assert_eq!(store.len(), 2);
    assert_eq!(
        store.disk_bytes(),
        dat_bytes(tmp.path()),
        "disk accounting vs slab files on disk"
    );
    assert_eq!(store.counters().corrupt_reads, 0);
}

/// The bytes of a complete slab entry for `k` holding `data`, as a slab store
/// writes it (header page, data, padding).
async fn encoded_entry(k: &BlockKey, data: &Bytes) -> Vec<u8> {
    let scratch = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(scratch.path(), 8 * MIB as u64)
        .await
        .expect("open scratch store");
    store
        .put(k, data.clone(), &StoredMeta::NONE)
        .await
        .expect("put");
    let (path, data_at) = store.data_location(k).expect("located");
    drop(store);
    let file = std::fs::read(path).expect("read scratch slab");
    let start = usize::try_from(data_at - 4096).expect("start");
    let len = usize::try_from(entry_len(data.len() as u64)).expect("len");
    file[start..start + len].to_vec()
}

#[tokio::test]
async fn stray_header_in_a_hole_is_not_an_entry() {
    // 1. A complete entry for key 9 (header, key, data and CRC all valid)
    // sits inside entry 0's payload, and entry 0's own header is damaged. A
    // scan that looks past the damage finds key 9's entry, which was never
    // put, and would serve its bytes.
    let tmp = tempfile::tempdir().expect("tempdir");
    let fake = block(900, 4096);
    let mut payload = encoded_entry(&key(9), &fake).await;
    payload.extend_from_slice(&block(0, 100_000 - payload.len()));
    let payload = Bytes::from(payload);
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open");
    store
        .put(&key(0), payload.clone(), &StoredMeta::NONE)
        .await
        .expect("put 0");
    for i in 1..5 {
        store
            .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    let (path, entry0_data) = store.data_location(&key(0)).expect("located");
    drop(store);
    flip_byte(&path, entry0_data - 4096, 0x5A);
    assert!(!tmp.path().join("slabs").join("slab-00000000.idx").exists());
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("reopen");
    let served = store.get(&key(9)).await.expect("get 9");
    assert!(
        served.is_none(),
        "a key that was never put is served from inside another entry's payload ({} bytes, fabricated: {})",
        served.as_ref().map_or(0, Bytes::len),
        served.as_ref() == Some(&fake)
    );
    // Nothing past the damaged entry is listed: the scan stops there.
    assert_eq!(store.len(), 0);
    assert_eq!(store.disk_bytes(), dat_bytes(tmp.path()));
    drop(store);

    // 2. Entry 2's region holds no entry, but its second page holds a header
    // that verifies (a copy of entry 4's) with other data after it. The scan
    // stops at the hole: entries 0 and 1 are kept, nothing after it is.
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open");
    for i in 0..5 {
        store
            .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    let (path, entry2_data) = store.data_location(&key(2)).expect("located");
    let (_, entry4_data) = store.data_location(&key(4)).expect("located");
    drop(store);
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("open slab");
    let mut header4 = vec![0u8; 4096];
    f.read_exact_at(&mut header4, entry4_data - 4096)
        .expect("read entry 4's header");
    let zeros = vec![0u8; usize::try_from(entry_len(100_000)).expect("len")];
    f.write_all_at(&zeros, entry2_data - 4096).expect("hole");
    f.write_all_at(&header4, entry2_data).expect("stray header");
    drop(f);

    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("reopen");
    let mut recovered = Vec::new();
    for i in 0..5 {
        if let Some(b) = store.get(&key(i)).await.expect("get") {
            assert!(same(Some(&b), &block(i, 100_000)), "entry {i} bytes");
            recovered.push(i);
        }
    }
    assert_eq!(recovered, vec![0, 1]);
    assert_eq!(store.len(), 2);
    assert_eq!(store.disk_bytes(), dat_bytes(tmp.path()));
}

#[tokio::test]
async fn torn_tombstone_tail_does_not_hide_later_removals() {
    // (1) An append torn while the store runs (a write that failed part way)
    // is cut off by the next append, so a removal after it is read back.
    // (2) A torn tail left when the process stopped makes the slab's
    // tombstones unverifiable: the slab is quarantined at the next open, so
    // no removed block can come back.
    for sealed in [true, false] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let del = tmp.path().join("slabs").join("slab-00000000.del");
        let tear = || {
            use std::io::Write as _;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&del)
                .expect("open tombstones");
            // A tombstone append torn after 5 of its 12 bytes.
            f.write_all(&[0xA5; 5]).expect("torn tail");
        };
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        for i in 0..6 {
            store
                .put(&key(i), block(i, 100_000), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        if sealed {
            store.close().await.expect("close");
        }
        store.remove(&key(1)).await.expect("remove 1");
        tear();
        store.remove(&key(4)).await.expect("remove 4");
        if !sealed {
            store.close().await.expect("close");
        }
        drop(store);
        for round in 0..2 {
            let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
                .await
                .expect("reopen");
            assert_eq!(store.counters().quarantined_slabs, 0, "sealed={sealed}");
            let mut served = Vec::new();
            for i in 0..6 {
                if let Some(b) = store.get(&key(i)).await.expect("get") {
                    assert!(same(Some(&b), &block(i, 100_000)), "key {i}");
                    served.push(i);
                }
            }
            assert_eq!(
                served,
                vec![0, 2, 3, 5],
                "sealed={sealed} round {round}: a removal after the torn tail came back"
            );
        }

        tear();
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("reopen with a torn tail");
        assert_eq!(store.counters().quarantined_slabs, 1, "sealed={sealed}");
        assert_eq!(store.len(), 0, "sealed={sealed}");
        for i in 0..6 {
            assert!(
                store.get(&key(i)).await.expect("get").is_none(),
                "sealed={sealed}: key {i} served from a quarantined slab"
            );
        }
        assert!(
            slab_names(tmp.path()).is_empty(),
            "{:?}",
            slab_names(tmp.path())
        );
    }
}

fn object_block(path: &str, index: u64) -> BlockKey {
    BlockKey::new(
        ObjectKey {
            store: "s3://bucket".into(),
            path: path.into(),
            block_size: MIB as u64,
        },
        index,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tombstone_racing_reclaim_leaves_no_sidecar() {
    // Slabs of three entries: slab 0 holds x0, y0, y1 and slab 1 holds x1,
    // x2, x3. Removing object x appends tombstones to slab 0 and then slab 1.
    // Slab 0's append waits on a named pipe; meanwhile slab 1, now empty, is
    // reclaimed. Slab 1's append then runs against a slab that is gone.
    let tmp = tempfile::tempdir().expect("tempdir");
    let len: usize = 100_000;
    let store = SlabStore::open(tmp.path(), 3 * entry_len(len as u64))
        .await
        .expect("open");
    let keys = [
        object_block("x", 0),
        object_block("y", 0),
        object_block("y", 1),
        object_block("x", 1),
        object_block("x", 2),
        object_block("x", 3),
    ];
    for (i, k) in keys.iter().enumerate() {
        store
            .put(k, block(i as u64, len), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    store.close().await.expect("close");
    assert_eq!(store.slab_count(), 2);
    let slabs = tmp.path().join("slabs");
    let fifo = slabs.join("slab-00000000.del");
    let c_path = std::ffi::CString::new(fifo.to_str().expect("utf-8")).expect("path");
    // SAFETY: `c_path` is a valid NUL-terminated path that outlives the call.
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o644) };
    assert_eq!(rc, 0, "mkfifo: {}", std::io::Error::last_os_error());

    let remover = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            let x = object_store_cache::testing::ObjectKey {
                store: Arc::from("s3://bucket"),
                path: Arc::from("x"),
                block_size: MIB as u64,
            };
            store.remove_objects(&[x]).await
        })
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while store.len() != 2 {
        assert!(std::time::Instant::now() < deadline, "x was not forgotten");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // Slab 1 has nothing live left; slab 0 still holds y. Checked after the
    // pipe is read, so a failure does not leave the append blocked.
    let freed = reclaim_one(&*store).await;
    let slab1_gone = !slabs.join("slab-00000001.dat").exists();
    // Let slab 0's append through.
    let reader = tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let mut buf = Vec::new();
        std::fs::File::open(&fifo)
            .expect("open pipe")
            .read_to_end(&mut buf)
            .expect("read pipe");
        buf.len()
    });
    assert_eq!(reader.await.expect("join"), 12, "slab 0's tombstone");
    assert_eq!(freed.expect("reclaim"), Some(3 * entry_len(len as u64)));
    assert!(slab1_gone);
    let outcome = remover.await.expect("join");
    eprintln!("remove_objects: {outcome:?}");
    assert!(
        !slabs.join("slab-00000001.del").exists(),
        "tombstones of a reclaimed slab were recreated: {:?}",
        slab_names(tmp.path())
    );
    assert_eq!(
        slab_names(tmp.path()),
        vec![
            "slab-00000000.dat".to_string(),
            "slab-00000000.del".to_string(),
            "slab-00000000.idx".to_string()
        ]
    );
}

#[tokio::test]
async fn second_copy_of_a_key_stays_removed_after_restart() {
    for sealed in [true, false] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        // Two physical copies of key 0 (a put written again), then key 1.
        store
            .put(&key(0), block(0, 100_000), &StoredMeta::NONE)
            .await
            .expect("put 0");
        store
            .put(&key(0), block(0, 100_000), &StoredMeta::NONE)
            .await
            .expect("put 0 again");
        store
            .put(&key(1), block(1, 100_000), &StoredMeta::NONE)
            .await
            .expect("put 1");
        if sealed {
            store.close().await.expect("close");
        }
        store.remove(&key(0)).await.expect("remove 0");
        assert!(store.get(&key(0)).await.expect("get").is_none());
        drop(store);
        for round in 0..2 {
            let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
                .await
                .expect("reopen");
            assert!(
                store.get(&key(0)).await.expect("get 0").is_none(),
                "sealed={sealed} round {round}: the removed key came back"
            );
            assert!(same(
                store.get(&key(1)).await.expect("get 1").as_ref(),
                &block(1, 100_000)
            ));
            assert_eq!(store.len(), 1, "sealed={sealed} round {round}");
        }
    }
}

/// How many descriptors this process holds open on files that are unlinked
/// and whose (device, inode) is in `inodes`.
fn open_unlinked(inodes: &std::collections::HashSet<(i128, i128)>) -> usize {
    let mut n = 0;
    for fd in 0..16_384 {
        let mut st = std::mem::MaybeUninit::<libc::stat>::zeroed();
        // SAFETY: `st` points to writable memory of the right type; `fstat`
        // fills it on success and fails with `EBADF` for a closed descriptor.
        if unsafe { libc::fstat(fd, st.as_mut_ptr()) } != 0 {
            continue;
        }
        // SAFETY: `fstat` returned 0, so it initialized `st`.
        let st = unsafe { st.assume_init() };
        let id = (i128::from(st.st_dev), i128::from(st.st_ino));
        if st.st_nlink == 0 && inodes.contains(&id) {
            n += 1;
        }
    }
    n
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reclaimed_slab_descriptor_is_not_cached() {
    use std::os::unix::fs::MetadataExt as _;
    // One entry per slab. Readers keep reading a slab's entry while it is
    // reclaimed; a reader that opens the slab file just before it is unlinked
    // must not leave that descriptor in the store's descriptor cache, where
    // it would keep the unlinked file's space allocated.
    let tmp = tempfile::tempdir().expect("tempdir");
    let len = 4096;
    let slabs = 256u64;
    {
        let store = SlabStore::open(tmp.path(), entry_len(len as u64))
            .await
            .expect("open");
        for i in 0..slabs {
            store
                .put(&key(i), block(i, len), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        store.close().await.expect("close");
    }
    // Reopened, so no descriptor is cached yet.
    let store = SlabStore::open(tmp.path(), entry_len(len as u64))
        .await
        .expect("reopen");
    let inodes: std::collections::HashSet<(i128, i128)> =
        std::fs::read_dir(tmp.path().join("slabs"))
            .expect("list")
            .map(|e| e.expect("entry").path())
            .filter(|p| p.extension().is_some_and(|e| e == "dat"))
            .map(|p| {
                let m = std::fs::metadata(&p).expect("stat");
                (i128::from(m.dev()), i128::from(m.ino()))
            })
            .collect();
    assert_eq!(inodes.len() as u64, slabs);
    for i in 0..slabs {
        let readers: Vec<_> = (0..6)
            .map(|_| {
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    for _ in 0..10_000 {
                        if store.get(&key(i)).await.expect("get").is_none() {
                            return;
                        }
                    }
                })
            })
            .collect();
        tokio::task::yield_now().await;
        // The oldest slab, `i`, is the one reclaimed.
        let freed = reclaim_one(&*store).await.expect("reclaim");
        assert_eq!(freed, Some(entry_len(len as u64)), "slab {i}");
        for r in readers {
            r.await.expect("reader");
        }
    }
    assert_eq!(store.slab_count(), 0);
    let stale = open_unlinked(&inodes);
    assert_eq!(
        stale, 0,
        "descriptors of reclaimed slab files still open (their space is never freed)"
    );
}

#[tokio::test]
async fn reopen_with_smaller_slab_size_accounts_whole_files() {
    for sealed in [true, false] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        for i in 0..6 {
            store
                .put(&key(i), block(i, MIB), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        if sealed {
            store.close().await.expect("close");
        }
        drop(store);

        // The slab size is now 2 MiB: one 1 MiB entry per new slab.
        let store = SlabStore::open(tmp.path(), 2 * MIB as u64)
            .await
            .expect("reopen");
        assert_eq!(store.len(), 6, "sealed={sealed}: entries listed");
        for i in 0..6 {
            assert!(
                same(
                    store.get(&key(i)).await.expect("get").as_ref(),
                    &block(i, MIB)
                ),
                "sealed={sealed}: entry {i}"
            );
        }
        assert_eq!(
            store.disk_bytes(),
            dat_bytes(tmp.path()),
            "sealed={sealed}: disk accounting vs slab files on disk"
        );
    }
}

#[tokio::test]
async fn failed_reclaim_keeps_the_slab_accounted_and_retries() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), MIB as u64).await.expect("open");
    for i in 0..12 {
        store
            .put(&key(i), block(i, 256 << 10), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    store.close().await.expect("close");
    assert_eq!(store.slab_count(), 4);
    let slabs = tmp.path().join("slabs");

    // Unlinking fails: the slab files stay on disk.
    set_mode(&slabs, 0o555);
    let failed = reclaim_one(&*store).await;
    set_mode(&slabs, 0o755);
    assert!(
        failed.is_err(),
        "reclaim with an unwritable directory: {failed:?}"
    );
    assert!(slabs.join("slab-00000000.dat").exists());
    assert_eq!(
        store.disk_bytes(),
        dat_bytes(tmp.path()),
        "a slab whose files could not be removed is still counted"
    );
    assert_eq!(store.slab_count(), 4);

    // The next reclaim retries that slab and removes its files.
    let freed = reclaim_one(&*store).await.expect("reclaim");
    assert_eq!(freed, Some(3 * ((256 << 10) + 4096)));
    assert!(!slabs.join("slab-00000000.dat").exists());
    assert!(!slabs.join("slab-00000000.idx").exists());
    assert_eq!(store.slab_count(), 3);
    assert_eq!(store.disk_bytes(), dat_bytes(tmp.path()));
}

#[tokio::test]
async fn failed_index_write_does_not_leak_the_reservation() {
    // One entry per slab, so the second put seals the first slab and writes
    // its index.
    let tmp = tempfile::tempdir().expect("tempdir");
    let len = 100_000;
    let store = SlabStore::open(tmp.path(), entry_len(len as u64))
        .await
        .expect("open");
    store
        .put(&key(0), block(0, len), &StoredMeta::NONE)
        .await
        .expect("put 0");

    // The index write of slab 0 fails: its temporary name is a directory.
    let blocker = tmp.path().join("slabs").join("slab-00000000.idx.tmp");
    std::fs::create_dir(&blocker).expect("block the index write");
    let second = store.put(&key(1), block(1, len), &StoredMeta::NONE).await;
    assert!(
        second.is_err(),
        "put with a failing index write: {second:?}"
    );
    std::fs::remove_dir(&blocker).expect("restore");

    store
        .put(&key(2), block(2, len), &StoredMeta::NONE)
        .await
        .expect("put 2");
    store.close().await.expect("close");

    // Every slab can be reclaimed: nothing is left reserved.
    while reclaim_one(&*store).await.expect("reclaim").is_some() {}
    assert_eq!(
        store.slab_count(),
        0,
        "slabs left: {:?}, disk_bytes {}",
        slab_names(tmp.path()),
        store.disk_bytes()
    );
    assert_eq!(store.disk_bytes(), 0);
    assert!(
        slab_names(tmp.path()).is_empty(),
        "{:?}",
        slab_names(tmp.path())
    );
}

#[tokio::test]
async fn failed_index_rename_leaves_no_temporary() {
    // One entry per slab, so each put seals the slab before it and writes
    // that slab's index. Three times, the index's final name is a directory:
    // the temporary is written and the rename fails. No temporary may stay
    // behind, uncounted, and once every slab is reclaimed nothing is left.
    let tmp = tempfile::tempdir().expect("tempdir");
    let len = 100_000;
    let store = SlabStore::open(tmp.path(), entry_len(len as u64))
        .await
        .expect("open");
    let slabs = tmp.path().join("slabs");
    store
        .put(&key(0), block(0, len), &StoredMeta::NONE)
        .await
        .expect("put 0");
    for i in 1..=3u64 {
        let blocker = slabs.join(format!("slab-{:08}.idx", i - 1));
        std::fs::create_dir(&blocker).expect("block the index rename");
        let sealing = store.put(&key(i), block(i, len), &StoredMeta::NONE).await;
        assert!(
            sealing.is_err(),
            "put {i} with a failing index: {sealing:?}"
        );
        std::fs::remove_dir(&blocker).expect("restore");
        let leftovers: Vec<String> = slab_names(tmp.path())
            .into_iter()
            .filter(|n| Path::new(n).extension().is_some_and(|e| e == "tmp"))
            .collect();
        assert!(leftovers.is_empty(), "after put {i}: {leftovers:?}");
    }
    store.close().await.expect("close");
    while reclaim_one(&*store).await.expect("reclaim").is_some() {}
    assert_eq!(store.disk_bytes(), 0);
    assert!(
        slab_names(tmp.path()).is_empty(),
        "{:?}",
        slab_names(tmp.path())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_put_does_not_leak_the_reservation() {
    use futures::FutureExt;
    let tmp = tempfile::tempdir().expect("tempdir");
    let len = MIB;
    let store = SlabStore::open(tmp.path(), entry_len(len as u64))
        .await
        .expect("open");
    store
        .put(&key(0), block(0, len), &StoredMeta::NONE)
        .await
        .expect("put 0");

    // Poll a put once and drop it while its write is running.
    let mut cancelled = false;
    for i in 1..20 {
        if store
            .put(&key(i), block(i, len), &StoredMeta::NONE)
            .now_or_never()
            .is_none()
        {
            cancelled = true;
            break;
        }
    }
    assert!(cancelled, "no put was still running after its first poll");
    store.close().await.expect("close");

    // Once the cancelled write has finished, every slab can be reclaimed.
    // Polled: the write runs on a blocking thread the test cannot join.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        while reclaim_one(&*store).await.expect("reclaim").is_some() {}
        if store.slab_count() == 0 || std::time::Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        store.slab_count(),
        0,
        "slabs never reclaimable: {:?}, disk_bytes {}",
        slab_names(tmp.path()),
        store.disk_bytes()
    );
    assert_eq!(store.disk_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_write_racing_reclaim_leaves_no_orphan_index() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let len = 100_000;
    let store = SlabStore::open(tmp.path(), entry_len(len as u64))
        .await
        .expect("open");
    store
        .put(&key(0), block(0, len), &StoredMeta::NONE)
        .await
        .expect("put 0");

    // A named pipe at slab 0's temporary index name: the index write blocks
    // on opening it until the test reads it.
    let slabs = tmp.path().join("slabs");
    let fifo = slabs.join("slab-00000000.idx.tmp");
    let c_path = std::ffi::CString::new(fifo.to_str().expect("utf-8")).expect("path");
    // SAFETY: `c_path` is a valid NUL-terminated path that outlives the call.
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o644) };
    assert_eq!(rc, 0, "mkfifo: {}", std::io::Error::last_os_error());

    // The second put seals slab 0; its index write waits on the pipe.
    let writer = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { store.put(&key(1), block(1, len), &StoredMeta::NONE).await })
    };
    // Reclaim slab 0 while its index write waits. Slab 0 is sealed once the
    // second put has started slab 1 (until then, slab 0 is the active slab,
    // which a reclaim would take as well, and no index would be written).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while store.slab_count() != 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "slab 0 was never sealed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // Checked after the pipe is read, so a failure does not leave the index
    // write blocked.
    let freed = reclaim_one(&*store).await;
    let slab0_gone = !slabs.join("slab-00000000.dat").exists();
    // Let the index write finish.
    let reader = tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let mut buf = Vec::new();
        std::fs::File::open(&fifo)
            .expect("open pipe")
            .read_to_end(&mut buf)
            .expect("read pipe");
        buf.len()
    });
    assert!(reader.await.expect("join") > 0, "the index was written");
    assert_eq!(
        freed.expect("reclaim"),
        Some(entry_len(len as u64)),
        "slab 0 reclaimed"
    );
    assert!(slab0_gone);
    let put = writer.await.expect("join");
    eprintln!("second put: {put:?}");

    assert!(
        !slabs.join("slab-00000000.idx").exists(),
        "an index without its slab: {:?}",
        slab_names(tmp.path())
    );
    // The second entry, in slab 1, is intact and served.
    assert!(
        same(
            store.get(&key(1)).await.expect("get 1").as_ref(),
            &block(1, len)
        ),
        "the second entry's bytes"
    );
    assert!(store.get(&key(0)).await.expect("get 0").is_none());
    assert_eq!(store.counters().corrupt_reads, 0);
}

#[tokio::test]
async fn slab_id_at_u32_max_does_not_overflow() {
    let tmp = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(tmp.path().join("slabs")).expect("mkdir");
    std::fs::write(tmp.path().join("slabs").join("slab-4294967295.dat"), b"").expect("plant");
    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open with a slab numbered u32::MAX");
    // No slab number is left for a new slab: the put fails, nothing panics.
    let put = store.put(&key(1), block(1, 4096), &StoredMeta::NONE).await;
    assert!(
        matches!(&put, Err(object_store_cache::Error::NoSlabId { path }) if *path == tmp.path().join("slabs")),
        "{put:?}"
    );
    assert!(store.get(&key(1)).await.expect("get").is_none());
    assert_eq!(
        slab_names(tmp.path()),
        vec![
            "slab-4294967295.dat".to_string(),
            "slab-4294967295.idx".to_string()
        ]
    );
}

/// A slab whose files cannot be read at open (an I/O error, not a file that
/// does not verify) fails the open, as a cache open too, and nothing in the
/// directory changes; a later open that can read it serves every block.
#[tokio::test]
async fn unreadable_slab_files_fail_the_open_and_are_kept() {
    // Three slabs of three entries. Slab 0's index cannot be read (a
    // directory is in its place) and slab 1 has no index and a `.dat` that
    // cannot be opened.
    let tmp = tempfile::tempdir().expect("tempdir");
    // The slab store sits where the cache keeps its blocks.
    let dir = tmp.path().join(object_store_cache::testing::BLOCKS_DIR);
    let dir = dir.as_path();
    let len = 4096;
    let slab = 3 * entry_len(len as u64);
    {
        let store = SlabStore::open(dir, slab).await.expect("open");
        for i in 0..9 {
            store
                .put(&key(i), block(i, len), &StoredMeta::NONE)
                .await
                .expect("put");
        }
        store.close().await.expect("close");
    }
    let slabs = slab_dir(dir);
    std::fs::remove_file(slabs.join("slab-00000000.idx")).expect("rm idx 0");
    std::fs::create_dir(slabs.join("slab-00000000.idx")).expect("idx 0 dir");
    std::fs::remove_file(slabs.join("slab-00000001.idx")).expect("rm idx 1");
    set_mode(&slabs.join("slab-00000001.dat"), 0o000);
    let names = slab_names(dir);
    let dats = slab_files(dir, "dat");

    let opened = SlabStore::open(dir, slab).await;
    assert!(
        opened.is_err(),
        "the open must fail with two unreadable slabs"
    );
    assert_eq!(slab_names(dir), names, "no file changed");
    let cache = object_store_cache::NodeCache::open(object_store_cache::NodeCacheConfig {
        budget_bytes: 64 * MIB as u64,
        ..crate::support::config(tmp.path())
    })
    .await;
    assert!(cache.is_err(), "the cache stays off: {:?}", cache.err());
    assert_eq!(slab_names(dir), names, "no file changed");
    assert_eq!(slab_files(dir, "dat"), dats, "no slab changed");

    // Once the files can be read, every block is served again.
    std::fs::remove_dir(slabs.join("slab-00000000.idx")).expect("rm idx 0 dir");
    set_mode(&slabs.join("slab-00000001.dat"), 0o600);
    let store = SlabStore::open(dir, slab).await.expect("reopen");
    assert_eq!(store.counters().quarantined_slabs, 0);
    for i in 0..9 {
        assert!(
            same(
                store.get(&key(i)).await.expect("get").as_ref(),
                &block(i, len)
            ),
            "block {i} after the files can be read"
        );
    }
}

#[tokio::test]
async fn untombstonable_superseded_copy_quarantines_only_its_slab() {
    // Two slabs list the same block (a write repeated before the older copy
    // was tombstoned). Open tombstones the older copy; when that append
    // fails, the older copy's slab is dropped instead of failing the open,
    // and the newer copy is served.
    let tmp = tempfile::tempdir().expect("tempdir");
    let v = block(1, 4096);
    {
        let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
            .await
            .expect("open");
        store
            .put(&key(1), v.clone(), &StoredMeta::NONE)
            .await
            .expect("put");
        store.close().await.expect("close");
    }
    let slabs = tmp.path().join("slabs");
    std::fs::copy(
        slabs.join("slab-00000000.dat"),
        slabs.join("slab-00000001.dat"),
    )
    .expect("copy dat");
    std::fs::copy(
        slabs.join("slab-00000000.idx"),
        slabs.join("slab-00000001.idx"),
    )
    .expect("copy idx");
    // Readable (no tombstones), not appendable.
    std::fs::write(slabs.join("slab-00000000.del"), b"").expect("del");
    set_mode(&slabs.join("slab-00000000.del"), 0o400);

    let store = SlabStore::open(tmp.path(), 8 * MIB as u64)
        .await
        .expect("open with an untombstonable older copy");
    assert_eq!(store.counters().quarantined_slabs, 1);
    assert_eq!(store.len(), 1);
    assert!(same(store.get(&key(1)).await.expect("get").as_ref(), &v));
    assert_eq!(
        slab_names(tmp.path()),
        vec![
            "slab-00000001.dat".to_string(),
            "slab-00000001.idx".to_string()
        ],
        "the older copy's slab is gone, its files with it"
    );
}

/// A newer copy of a block supersedes the older one, whose tombstone cannot be
/// written (a directory sits where its slab's tombstone file goes) while
/// another block keeps that slab live. Once the newer copy is removed, a
/// reopened store does not list the older one.
#[tokio::test]
async fn failed_superseded_copy_tombstone_never_brings_the_copy_back() {
    const LEN: usize = 10_000;
    // Two entries per slab: the first copy and another block fill slab 0, and
    // the second copy goes to slab 1.
    const SLAB: u64 = 2 * (4096 + 12_288);
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), SLAB)
        .await
        .expect("open slab store");
    let (k, other) = (key(1), key(2));
    store
        .put(&k, block(1, LEN), &StoredMeta::NONE)
        .await
        .expect("put the first copy");
    store
        .put(&other, block(3, LEN), &StoredMeta::NONE)
        .await
        .expect("put another block");
    let del = tmp.path().join("slabs").join("slab-00000000.del");
    std::fs::create_dir(&del).expect("block slab 0's tombstone file");
    let superseded = store.put(&k, block(2, LEN), &StoredMeta::NONE).await;
    store.remove(&k).await.expect("remove the newer copy");
    assert_eq!(store.get(&k).await.expect("get"), None);
    drop(store);
    std::fs::remove_dir(&del).expect("unblock");

    let reopened = SlabStore::open(tmp.path(), SLAB).await.expect("reopen");
    assert_eq!(
        reopened.get(&k).await.expect("get").map(|b| b.len()),
        None,
        "a copy came back"
    );
    // Slab 0 was dropped whole, the other block with it.
    assert_eq!(reopened.len(), 0);
    assert!(
        matches!(superseded, Ok(true)),
        "the older copy's slab was dropped, so the put is durable: {superseded:?}"
    );
}

fn e_tag(e_tag: &str) -> StoredMeta {
    StoredMeta {
        e_tag: Some(e_tag.to_string()),
        ..StoredMeta::NONE
    }
}

/// An object's resident blocks are of one version: a put whose e-tag or
/// version differs from theirs is refused and not listed, before and after a
/// reopen, until the object's blocks are removed.
#[tokio::test]
async fn put_of_another_version_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    store
        .put(&key(0), block(0, 1000), &e_tag("A"))
        .await
        .expect("put of A");
    let refused = store.put(&key(1), block(1, 1000), &e_tag("B")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "a put of B beside blocks of A: {refused:?}"
    );
    assert!(!store.contains(&key(1)), "the refused block is not listed");
    let versioned = |version: &str| StoredMeta {
        version: Some(version.to_string()),
        ..e_tag("A")
    };
    store
        .put(&key(1), block(1, 1000), &versioned("1"))
        .await
        .expect("a put of A that adds a version");
    store
        .put(&key(2), block(2, 1000), &StoredMeta::NONE)
        .await
        .expect("a put that names no version");
    let refused = store.put(&key(3), block(3, 1000), &versioned("2")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "a put of another version id: {refused:?}"
    );
    // Another object (key 16 is block 0 of the next file) has its own version.
    store
        .put(&key(16), block(16, 1000), &e_tag("B"))
        .await
        .expect("another object");
    drop(store);

    let store = open(tmp.path()).await;
    let refused = store.put(&key(3), block(3, 1000), &e_tag("B")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "after a reopen: {refused:?}"
    );
    store
        .remove_objects(&[key(0).object().clone()])
        .await
        .expect("remove the object");
    store
        .put(&key(3), block(3, 1000), &e_tag("B"))
        .await
        .expect("once removed, another version may be written");
    assert_eq!(store.len(), 2, "block 3 of B and the other object");
}

/// Bytes in the tombstone files of the slabs under `dir`.
fn tombstone_bytes(dir: &Path) -> u64 {
    slab_files(dir, "del").iter().map(|(_, len)| len).sum()
}

/// A block a read filled, then written again by an upload of the same
/// version, stays one copy: no tombstone, no second copy on disk, and a
/// reopened store serves the bytes.
#[tokio::test]
async fn same_version_put_of_a_listed_block_writes_no_second_copy() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    let bytes = block(0, 100_000);
    store
        .put(&key(0), bytes.clone(), &e_tag("A"))
        .await
        .expect("fill");
    let before = dat_bytes(tmp.path());
    store
        .put(&key(0), bytes.clone(), &e_tag("A"))
        .await
        .expect("upload of the same version");
    assert_eq!(store.len(), 1);
    assert_eq!(tombstone_bytes(tmp.path()), 0, "a copy was superseded");
    assert_eq!(dat_bytes(tmp.path()), before, "a second copy was written");
    find_in_slabs(tmp.path(), &bytes[..64]);
    assert!(same(
        store.get(&key(0)).await.expect("get").as_ref(),
        &bytes
    ));
    drop(store);

    let store = open(tmp.path()).await;
    assert_eq!(store.len(), 1);
    assert!(same(
        store.get(&key(0)).await.expect("get").as_ref(),
        &bytes
    ));
}

fn versioned(version: &str) -> StoredMeta {
    StoredMeta {
        version: Some(version.to_string()),
        ..StoredMeta::NONE
    }
}

/// A put of a listed block replaces the copy, with a tombstone, unless it
/// shares an e-tag or a version with the copy's object: a copy not proven
/// identical is never trusted. Each case gets a fresh store; `first` fills
/// the block, `second` writes different bytes (of `second_len` bytes) of it.
async fn assert_replaced(first: &StoredMeta, second: &StoredMeta, second_len: usize, why: &str) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    store
        .put(&key(0), block(0, 100_000), first)
        .await
        .expect("fill");
    let newer = block(1, second_len);
    let written = store
        .put(&key(0), newer.clone(), second)
        .await
        .expect("second put");
    assert!(written, "{why}: the put was skipped");
    assert!(tombstone_bytes(tmp.path()) > 0, "{why}: old copy kept");
    assert!(
        same(store.get(&key(0)).await.expect("get").as_ref(), &newer),
        "{why}: the old bytes are served"
    );
    assert_eq!(store.len(), 1, "{why}");
}

#[tokio::test]
async fn put_of_a_listed_block_without_proof_of_the_same_version_replaces_it() {
    // The cached object names an e-tag, the put a version: nothing compared.
    assert_replaced(&e_tag("A"), &versioned("v1"), 100_000, "one-sided field").await;
    // The put names no version.
    assert_replaced(&e_tag("A"), &StoredMeta::NONE, 100_000, "no version").await;
    // The cached object names a size only; the put adds an e-tag and size.
    let sized = StoredMeta {
        size: Some(1 << 30),
        ..StoredMeta::NONE
    };
    let sized_tag = StoredMeta {
        e_tag: Some("A".into()),
        ..sized.clone()
    };
    assert_replaced(&sized, &sized_tag, 100_000, "cached side names a size only").await;
    // Same version, other length: the cached copy is not this write's.
    assert_replaced(&e_tag("A"), &e_tag("A"), 90_000, "other length").await;

    // Another version of the object is refused, and the copy kept.
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    let kept = block(0, 100_000);
    store
        .put(&key(0), kept.clone(), &e_tag("A"))
        .await
        .expect("fill");
    let refused = store.put(&key(0), block(3, 100_000), &e_tag("B")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "another version: {refused:?}"
    );
    assert_eq!(tombstone_bytes(tmp.path()), 0);
    assert!(same(store.get(&key(0)).await.expect("get").as_ref(), &kept));
}

/// A skipped put still gives the object's record the fields it names: a
/// later put of another version id is refused.
#[tokio::test]
async fn skipped_put_merges_its_metadata_into_the_object() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    let bytes = block(0, 100_000);
    store
        .put(&key(0), bytes.clone(), &e_tag("A"))
        .await
        .expect("fill");
    let more = StoredMeta {
        version: Some("v1".into()),
        ..e_tag("A")
    };
    let written = store
        .put(&key(0), bytes.clone(), &more)
        .await
        .expect("same version, more fields");
    assert!(!written, "the put was written");
    assert_eq!(tombstone_bytes(tmp.path()), 0);
    let refused = store.put(&key(1), block(1, 1000), &versioned("v2")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "the merged version id v1 was not recorded: {refused:?}"
    );
}

/// A put that names only some of the version fields keeps the object's
/// recorded e-tag: a later put of another e-tag is still refused.
#[tokio::test]
async fn put_naming_part_of_the_version_keeps_the_recorded_e_tag() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    store
        .put(&key(0), block(0, 1000), &e_tag("A"))
        .await
        .expect("put of A");
    store
        .put(
            &key(1),
            block(1, 1000),
            &StoredMeta {
                version: Some("2".to_string()),
                ..StoredMeta::NONE
            },
        )
        .await
        .expect("a put naming only a version id");
    let refused = store.put(&key(2), block(2, 1000), &e_tag("B")).await;
    assert!(
        matches!(refused, Err(object_store_cache::Error::OtherVersion { .. })),
        "a put of B beside blocks of A: {refused:?}"
    );
    assert!(!store.contains(&key(2)), "the refused block is not listed");
}

/// A process can stop after a different-version entry reaches the unsealed
/// slab but before its refusal tombstone is durable. Reopening may retain one
/// version or the other, but it must never list blocks from both as one object.
#[tokio::test]
async fn refused_entry_without_its_tombstone_cannot_mix_versions_after_reopen() {
    refused_entry_crash_lists_one_version(8 * MIB as u64, &e_tag("A"), &e_tag("B")).await;
}

/// As above, with each entry in its own slab: the refused entry and the
/// listed one are in different slabs, both rescanned at the reopen.
#[tokio::test]
async fn refused_entry_in_another_slab_cannot_mix_versions_after_reopen() {
    refused_entry_crash_lists_one_version(entry_len(1000), &e_tag("A"), &e_tag("B")).await;
}

/// The same for two versions that differ only in size: the size is part of
/// the version, so an object lists blocks of one size, in one slab and in
/// two.
#[tokio::test]
async fn different_size_versions_on_disk_list_one() {
    let sized = |size: u64| StoredMeta {
        size: Some(size),
        ..StoredMeta::NONE
    };
    for slab_bytes in [8 * MIB as u64, entry_len(1000)] {
        refused_entry_crash_lists_one_version(slab_bytes, &sized(16 * MIB as u64), &sized(17))
            .await;
    }
}

/// Block 1 of version `b` is written, then block 0 of version `a` is put and
/// listed, then `b`'s entry is refused and the process stops before its
/// tombstone is written. Reopens `slab_bytes` slabs and checks that the
/// object lists blocks of one version, each with its own bytes.
async fn refused_entry_crash_lists_one_version(slab_bytes: u64, a: &StoredMeta, b: &StoredMeta) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SlabStore::open(tmp.path(), slab_bytes)
        .await
        .expect("open slab store");
    let written_reached = Arc::new(Notify::new());
    let release_written = Arc::new(Notify::new());
    let refused_reached = Arc::new(Notify::new());
    store.set_put_hook(SlabPutHook(Some(Arc::new({
        let written_reached = Arc::clone(&written_reached);
        let release_written = Arc::clone(&release_written);
        let refused_reached = Arc::clone(&refused_reached);
        let b = b.clone();
        move |event| {
            let written_reached = Arc::clone(&written_reached);
            let release_written = Arc::clone(&release_written);
            let refused_reached = Arc::clone(&refused_reached);
            let b = b.clone();
            async move {
                match event {
                    SlabPutEvent::Written(meta) if meta == b => {
                        written_reached.notify_one();
                        release_written.notified().await;
                    }
                    SlabPutEvent::Refused => {
                        refused_reached.notify_one();
                        futures::future::pending::<()>().await;
                    }
                    SlabPutEvent::Written(_) => {}
                }
            }
            .boxed()
        }
    }))));
    let writing_b = tokio::spawn({
        let store = Arc::clone(&store);
        let b = b.clone();
        async move { store.put(&key(1), block(1, 1000), &b).await }
    });
    written_reached.notified().await;
    store.put(&key(0), block(0, 1000), a).await.expect("put A");
    release_written.notify_one();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        refused_reached.notified(),
    )
    .await
    .expect("B's entry was refused");
    assert!(
        slab_files(tmp.path(), "del").is_empty(),
        "the refused entry has not reached its tombstone"
    );
    writing_b.abort();
    assert!(writing_b.await.expect_err("aborted put").is_cancelled());
    drop(store);

    let reopened = SlabStore::open(tmp.path(), slab_bytes)
        .await
        .expect("reopen slab store");
    let resident: Vec<u64> = (0..=1).filter(|i| reopened.contains(&key(*i))).collect();
    assert!(
        resident == [0] || resident == [1],
        "one reopened object must contain blocks of only A or only B: {resident:?}"
    );
    for i in resident {
        assert!(
            same(
                reopened.get(&key(i)).await.expect("get").as_ref(),
                &block(i, 1000)
            ),
            "resident block {i} retains its own version's bytes"
        );
    }
}

/// Puts of two versions of one object racing each other: the blocks listed
/// are all of one version, and the same blocks are listed after a reopen
/// that rescans the unsealed slab.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_puts_of_two_versions_list_one() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    let puts = (0..16u64).map(|i| {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            let meta = e_tag(if i % 2 == 0 { "A" } else { "B" });
            store.put(&key(i), block(i, 100_000), &meta).await
        })
    });
    let results = futures::future::join_all(puts).await;
    let mut listed = Vec::new();
    for (i, joined) in results.into_iter().enumerate() {
        match joined.expect("put task") {
            Ok(_) => listed.push(i as u64),
            Err(object_store_cache::Error::OtherVersion { .. }) => {}
            Err(e) => panic!("put {i}: {e}"),
        }
    }
    let parity = listed.first().expect("one version is listed") % 2;
    assert_eq!(
        listed,
        (0..16).filter(|i| i % 2 == parity).collect::<Vec<_>>(),
        "every put of the first version listed, none of the other"
    );
    let resident = |store: &Arc<dyn BlockStore>| -> Vec<u64> {
        (0..16).filter(|i| store.contains(&key(*i))).collect()
    };
    assert_eq!(resident(&store), listed);
    drop(store);
    let store = open(tmp.path()).await;
    assert_eq!(resident(&store), listed, "after a reopen");
    for i in &listed {
        assert!(same(
            store.get(&key(*i)).await.expect("get").as_ref(),
            &block(*i, 100_000)
        ));
    }
}

/// A reclaim counts a slab's bytes as freed before its files go, so a reader
/// that takes the counters, then the volume's space, then the counters again
/// (as the cache's capacity does) never counts the slab both as its own use
/// and as free space: its use less what was freed meanwhile is at most the
/// bytes its slab files hold at the moment of the volume read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reclaim_counts_bytes_freed_before_the_files_go() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let len: usize = 4096;
    let store = SlabStore::open(tmp.path(), 3 * entry_len(len as u64))
        .await
        .expect("open");
    for i in 0..6 {
        store
            .put(&key(i), block(i, len), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    store.close().await.expect("close");
    assert_eq!(store.slab_count(), 2);
    let freed_before = store.counters().freed_bytes;
    let used_before = store.disk_bytes();
    // At the volume read: the bytes of the slab files, and the freed count.
    let seen = Arc::new(parking_lot::Mutex::new(None));
    let weak = Arc::downgrade(&store);
    store.set_reclaim_hook(Some(object_store_cache::testing::ReadHook(Arc::new({
        let seen = Arc::clone(&seen);
        let dir = tmp.path().to_path_buf();
        move || {
            let on_disk: u64 = slab_files(&dir, "dat").iter().map(|(_, len)| len).sum();
            let freed = weak.upgrade().map(|s| s.counters().freed_bytes);
            *seen.lock() = Some((on_disk, freed));
        }
    }))));
    let reclaimed = reclaim_one(&*store).await.expect("reclaim");
    assert!(reclaimed.is_some(), "a slab was reclaimed");
    let (on_disk, freed) = seen.lock().take().expect("the hook ran");
    let freed_during = freed.expect("store alive") - freed_before;
    let own = used_before - freed_during;
    assert!(
        own <= on_disk,
        "use counted {own} bytes while the slab files held {on_disk}: the reclaimed slab is counted twice"
    );
}

/// The parts `reads` find among the blocks of an object of `size` bytes.
async fn found(
    store: &dyn BlockStore,
    size: u64,
    reads: &[(BlockKey, std::ops::Range<u64>)],
) -> Vec<Option<Bytes>> {
    store
        .get_parts(size, reads, &AtomicUsize::new(0))
        .await
        .found
}

/// Blocks of an object whose metadata holds no size (an upload's, before it
/// completes) are never served, nor are blocks asked for as an object of
/// another size. Once the object's size is noted they are, each at the
/// length that size gives it.
#[tokio::test]
async fn blocks_are_served_only_for_the_size_their_object_holds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = open(tmp.path()).await;
    let size = 2 * MIB as u64 + 10;
    let blocks = [block(0, MIB), block(1, MIB), block(2, 10)];
    for (i, bytes) in blocks.iter().enumerate() {
        store
            .put(&key(i as u64), bytes.clone(), &StoredMeta::NONE)
            .await
            .expect("put");
    }
    let reads: Vec<_> = blocks
        .iter()
        .zip(0..)
        .map(|(bytes, i)| (key(i), 0..bytes.len() as u64))
        .collect();
    assert_eq!(
        found(&*store, size, &reads).await,
        vec![None, None, None],
        "served with no size known"
    );
    store.note_meta(
        key(0).object(),
        &StoredMeta {
            size: Some(size),
            ..StoredMeta::NONE
        },
    );
    let got = found(&*store, size, &reads).await;
    for (i, bytes) in blocks.iter().enumerate() {
        assert!(same(got[i].as_ref(), bytes), "block {i} once sized");
    }
    assert_eq!(
        found(&*store, size + 1, &reads).await,
        vec![None, None, None],
        "served as an object of another size"
    );
    assert_eq!(store.counters().corrupt_reads, 0);
}

/// A slab whose entries of an object were all removed still names the
/// object in its index; that names neither the object's size nor its version
/// at the next open. Blocks written after the removal without a size stay
/// unservable.
#[tokio::test]
async fn removed_entries_lend_no_metadata_at_open() {
    let tmp = tempfile::tempdir().expect("tempdir");
    // Two entries per slab.
    let slab_bytes = 2 * entry_len(1000);
    let store = SlabStore::open(tmp.path(), slab_bytes).await.expect("open");
    let (p, q, r) = (key(0), key(16), key(32));
    let old = StoredMeta {
        e_tag: Some("A".to_string()),
        size: Some(1000),
        ..StoredMeta::NONE
    };
    store.put(&p, block(0, 1000), &old).await.expect("put p");
    // Another object keeps the first slab live once p's entry is removed.
    store.put(&r, block(3, 1000), &old).await.expect("put r");
    // Seals the first slab: its index names p with size and e-tag.
    store.put(&q, block(1, 1000), &old).await.expect("put q");
    assert_eq!(
        slab_files(tmp.path(), "idx").len(),
        1,
        "the first slab is indexed"
    );
    store
        .remove_objects(std::slice::from_ref(p.object()))
        .await
        .expect("remove p");
    store
        .put(&p, block(2, 1000), &StoredMeta::NONE)
        .await
        .expect("put p without a size");
    store.close().await.expect("close");
    drop(store);

    let reopened = SlabStore::open(tmp.path(), slab_bytes)
        .await
        .expect("reopen");
    assert!(reopened.contains(&p), "the block written after the removal");
    let info = reopened
        .object_info(&p.object().store, &p.object().path, p.object().block_size)
        .expect("p holds a block");
    assert_eq!(
        *info.meta,
        StoredMeta::NONE,
        "p's metadata after the reopen"
    );
    assert_eq!(found(&*reopened, 1000, &[(p, 0..1000)]).await, vec![None]);
}

/// A block written again (a read's fill and an upload's copy of one version)
/// keeps the metadata recorded for its object, though the older copy was
/// the object's only block: in memory and after a reopen.
#[tokio::test]
async fn rewritten_only_block_keeps_the_object_metadata() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let k = key(0);
    let at = chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("time");
    let full = StoredMeta {
        e_tag: Some("e1".to_string()),
        last_modified: Some(at),
        version: None,
        size: Some(1000),
    };
    let upload = StoredMeta {
        last_modified: None,
        ..full.clone()
    };
    let bytes = block(5, 1000);
    {
        let store = open(tmp.path()).await;
        store.put(&k, bytes.clone(), &full).await.expect("fill");
        store
            .put(&k, bytes.clone(), &upload)
            .await
            .expect("upload copy");
        let info = store
            .object_info(&k.object().store, &k.object().path, k.object().block_size)
            .expect("the object holds a block");
        assert_eq!(*info.meta, full, "metadata after the rewrite");
        store.close().await.expect("close");
    }
    let store = open(tmp.path()).await;
    let info = store
        .object_info(&k.object().store, &k.object().path, k.object().block_size)
        .expect("the object holds a block after the reopen");
    assert_eq!(*info.meta, full, "metadata after the reopen");
    assert!(same(store.get(&k).await.expect("get").as_ref(), &bytes));
}
