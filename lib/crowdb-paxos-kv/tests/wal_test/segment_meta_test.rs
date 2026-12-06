// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The segment metadata file: seal lengths, GC removals, rewrite and rebuild.

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::wal::gc::run_gc_with_watermark;
use crowdb_paxos_kv::wal::record::{SegmentEpoch, WALRecord};
use crowdb_paxos_kv::wal::replay::{replay_group, ReplayResult};
use crowdb_paxos_kv::wal::segment_meta::{load_segment_meta, SEGMENT_META_FILE};
use crowdb_paxos_kv::wal::wal_engine::WalEngine;
use crowdb_paxos_kv::wal::{IoBackend, WalConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn record(slot: u64) -> WALRecord {
    WALRecord::from_accepted(
        1,
        &PxLogEntry {
            slot,
            ballot: PxBallot::new(1, 1),
            term: 1,
            payload: Bytes::from(format!("value-{slot}")).into(),
        },
    )
}

fn epoch(bits: u128) -> SegmentEpoch {
    SegmentEpoch::from_bits(bits).unwrap()
}

fn config(root: &Path) -> WalConfig {
    WalConfig {
        wal_disks: vec![root.to_path_buf()],
        wal_segment_size: 1024 * 1024,
        ..Default::default()
    }
}

fn segment_file(root: &Path, id: u64) -> PathBuf {
    root.join(format!("group1/seg-{id:07}.ck"))
}

async fn restart(backend: &Arc<IoBackend>, config: &WalConfig) -> (Arc<WalEngine>, ReplayResult) {
    let mut replay = replay_group(backend, &config.wal_disks, 1).await.unwrap();
    let wal = WalEngine::create_from_replay(
        backend.clone(),
        config.clone(),
        1,
        replay.max_segment_id,
        std::mem::take(&mut replay.index),
        &replay.pending_entries,
    )
    .await
    .unwrap();
    // A flush is answered after the writer has recorded the unsealed segments.
    wal.flush_all().await.unwrap();
    (wal, replay)
}

fn slots(replay: &ReplayResult) -> Vec<u64> {
    replay.records.iter().map(|record| record.slot).collect()
}

/// Segments 1..=count each hold the slot of their number and are sealed;
/// segment count + 1 is the empty active segment.
async fn sealed_segments(backend: &Arc<IoBackend>, config: &WalConfig, count: u64) -> Arc<WalEngine> {
    let wal = WalEngine::create(backend.clone(), config.clone(), 1)
        .await
        .unwrap();
    for slot in 1..=count {
        assert_eq!(wal.append(&record(slot)).await.unwrap().segment_id, slot);
        wal.seal_all().await.unwrap();
    }
    wal
}

#[tokio::test]
async fn a_sealed_segment_is_read_below_its_seal_length_only() {
    for backend in [IoBackend::File, IoBackend::block_device()] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-meta-seal");
        let backend = Arc::new(backend);
        let config = config(root.path());
        drop(sealed_segments(&backend, &config, 2).await);
        let group = root.path().join("group1");
        let meta = load_segment_meta(&backend, &group, 1).await.unwrap();
        let sealed = *meta.sealed(1).unwrap();
        assert_eq!((sealed.min_slot, sealed.max_slot, sealed.record_count), (1, 1, 1));
        assert_eq!(sealed.max_term, 1);
        assert_eq!(sealed.vote, None);
        assert!(meta.sealed(2).is_some());
        // The active segment has no entry.
        assert!(meta.sealed(3).is_none());

        // After the seal length: bytes that are not zero, and a valid record
        // frame of this very segment. Neither is read and nothing is cut.
        let file = segment_file(root.path(), 1);
        let end = usize::try_from(sealed.seal_length).unwrap();
        let mut bytes = std::fs::read(&file).unwrap()[..end].to_vec();
        bytes.extend_from_slice(&record(9).encode_at(sealed.epoch.unwrap(), sealed.seal_length));
        bytes.extend_from_slice(&[0xA5; 100]);
        std::fs::write(&file, &bytes).unwrap();
        let replay = replay_group(&backend, &config.wal_disks, 1).await.unwrap();
        assert_eq!(slots(&replay), [1, 2]);
        assert_eq!(std::fs::read(&file).unwrap(), bytes);

        // An invalid frame below the seal length is corruption.
        let mut corrupt = bytes.clone();
        corrupt[end - 30] ^= 1;
        std::fs::write(&file, &corrupt).unwrap();
        assert!(replay_group(&backend, &config.wal_disks, 1).await.is_err());
        assert_eq!(std::fs::read(&file).unwrap(), corrupt);
        // So is a file shorter than its seal length, and a missing file.
        std::fs::write(&file, &bytes[..end - 1]).unwrap();
        assert!(replay_group(&backend, &config.wal_disks, 1).await.is_err());
        std::fs::remove_file(&file).unwrap();
        assert!(replay_group(&backend, &config.wal_disks, 1).await.is_err());
        std::fs::write(&file, &bytes).unwrap();
        assert_eq!(
            slots(&replay_group(&backend, &config.wal_disks, 1).await.unwrap()),
            [1, 2]
        );
    }
}

#[tokio::test]
async fn a_crashed_tail_is_sealed_at_its_first_invalid_frame_and_never_written_again() {
    for backend in [IoBackend::File, IoBackend::block_device()] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-meta-crash");
        let backend = Arc::new(backend);
        let config = config(root.path());
        let wal = WalEngine::create(backend.clone(), config.clone(), 1)
            .await
            .unwrap();
        let mut end = 0;
        for slot in 1..=3 {
            end = wal.append(&record(slot)).await.unwrap().file_offset;
        }
        end += record(3).encode_at(epoch(1), end).len() as u64;
        wal.flush_all().await.unwrap();
        drop(wal);
        // The crash left a torn record after the last complete one.
        let file = segment_file(root.path(), 1);
        let mut bytes = std::fs::read(&file).unwrap()[..usize::try_from(end).unwrap()].to_vec();
        let torn = record(4).encode_at(epoch(1), end);
        bytes.extend_from_slice(&torn[..torn.len() - 7]);
        std::fs::write(&file, &bytes).unwrap();

        let (wal, replay) = restart(&backend, &config).await;
        assert_eq!(slots(&replay), [1, 2, 3]);
        assert_eq!(replay.pending_entries.len(), 1);
        assert_eq!(replay.pending_entries[0].entry.segment_id, 1);
        assert_eq!(replay.pending_entries[0].entry.seal_length, end);
        // The file keeps the torn bytes; its length is in the metadata file.
        assert_eq!(std::fs::read(&file).unwrap(), bytes);
        let group = root.path().join("group1");
        let sealed = *load_segment_meta(&backend, &group, 1)
            .await
            .unwrap()
            .sealed(1)
            .unwrap();
        assert_eq!(
            (sealed.seal_length, sealed.max_slot, sealed.record_count),
            (end, 3, 3)
        );
        // New records go to a new segment.
        let location = wal.append(&record(4)).await.unwrap();
        assert_eq!((location.segment_id, location.file_offset), (2, 0));
        wal.flush_all().await.unwrap();
        drop(wal);
        assert_eq!(std::fs::read(&file).unwrap(), bytes);

        // Segment 1 is now read by its entry; only the new tail is scanned.
        let (wal, replay) = restart(&backend, &config).await;
        assert_eq!(slots(&replay), [1, 2, 3, 4]);
        let unsealed: Vec<_> = replay
            .pending_entries
            .iter()
            .map(|segment| segment.entry.segment_id)
            .collect();
        assert_eq!(unsealed, [2]);
        assert_eq!(wal.append(&record(5)).await.unwrap().segment_id, 3);
    }
}

#[tokio::test]
async fn gc_records_a_removal_before_the_unlink_and_restart_finishes_it() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-meta-gc");
    let backend = Arc::new(IoBackend::File);
    let config = config(root.path());
    let group = root.path().join("group1");
    let wal = sealed_segments(&backend, &config, 4).await;
    let first = segment_file(root.path(), 1);
    let bytes = std::fs::read(&first).unwrap();

    // Only segment 1 is below the watermark.
    assert_eq!(run_gc_with_watermark(&wal, 2).await.unwrap(), 1);
    wal.flush_all().await.unwrap();
    assert!(!first.exists());
    let meta = load_segment_meta(&backend, &group, 1).await.unwrap();
    assert!(meta.is_removed(1));
    assert!(meta.sealed(1).is_none());
    assert_eq!(
        meta.live().map(|entry| entry.segment_id).collect::<Vec<_>>(),
        [2, 3, 4]
    );
    drop(wal);

    // The unlink was not durable: the file is back after the crash. Its
    // removal is recorded, so its records are not replayed and the writer
    // finishes the unlink.
    std::fs::write(&first, &bytes).unwrap();
    let (wal, replay) = restart(&backend, &config).await;
    assert_eq!(slots(&replay), [2, 3, 4]);
    assert!(!first.exists());
    drop(wal);

    // A sealed segment that disappears without a recorded removal is lost data.
    std::fs::remove_file(segment_file(root.path(), 3)).unwrap();
    assert!(replay_group(&backend, &config.wal_disks, 1).await.is_err());
}

#[tokio::test]
async fn the_metadata_file_is_rewritten_once_removed_segments_outnumber_live_ones() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-meta-rewrite");
    let backend = Arc::new(IoBackend::File);
    let config = config(root.path());
    let group = root.path().join("group1");
    let file = group.join(SEGMENT_META_FILE);
    let wal = sealed_segments(&backend, &config, 4).await;
    let four_sealed = std::fs::metadata(&file).unwrap().len();

    // One removed, three live: the removal is appended.
    assert_eq!(run_gc_with_watermark(&wal, 2).await.unwrap(), 1);
    wal.flush_all().await.unwrap();
    assert!(std::fs::metadata(&file).unwrap().len() > four_sealed);
    // Segment 4 proves the highest term and stays. Three removed, one live:
    // the file is rewritten with the live entry alone.
    assert_eq!(run_gc_with_watermark(&wal, 4).await.unwrap(), 2);
    wal.flush_all().await.unwrap();
    assert_eq!(std::fs::metadata(&file).unwrap().len(), four_sealed / 4);
    assert!(!group.join("segments.meta.tmp").exists());
    let meta = load_segment_meta(&backend, &group, 1).await.unwrap();
    assert_eq!(meta.live().map(|entry| entry.segment_id).collect::<Vec<_>>(), [4]);
    assert!((1..=3).all(|id| !meta.is_removed(id) && meta.sealed(id).is_none()));
    // Removed segment ids are not reused after the rewrite forgot them.
    assert_eq!(wal.append(&record(5)).await.unwrap().segment_id, 5);

    // Entries appended after the rewrite land in the new file.
    wal.seal_all().await.unwrap();
    drop(wal);
    let meta = load_segment_meta(&backend, &group, 1).await.unwrap();
    assert_eq!(
        meta.live().map(|entry| entry.segment_id).collect::<Vec<_>>(),
        [4, 5]
    );
    let (_wal, replay) = restart(&backend, &config).await;
    assert_eq!(slots(&replay), [4, 5]);
}

#[tokio::test]
async fn the_metadata_file_is_rebuilt_by_scanning_and_continues_after_a_torn_entry() {
    for backend in [IoBackend::File, IoBackend::block_device()] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-meta-rebuild");
        let backend = Arc::new(backend);
        let config = config(root.path());
        let group = root.path().join("group1");
        let file = group.join(SEGMENT_META_FILE);
        drop(sealed_segments(&backend, &config, 3).await);
        let before = load_segment_meta(&backend, &group, 1).await.unwrap();

        // Without the file every segment is scanned and gets its entry back.
        std::fs::remove_file(&file).unwrap();
        let (wal, replay) = restart(&backend, &config).await;
        assert_eq!(slots(&replay), [1, 2, 3]);
        assert_eq!(replay.pending_entries.len(), 4);
        drop(wal);
        let rebuilt = load_segment_meta(&backend, &group, 1).await.unwrap();
        for id in 1..=3 {
            assert_eq!(rebuilt.sealed(id), before.sealed(id));
        }
        assert_eq!(rebuilt.sealed(4).unwrap().seal_length, 0);

        // A torn entry at the end: reading stops before it and the next
        // entries are written from there.
        let mut bytes = std::fs::read(&file).unwrap();
        let valid = bytes.iter().rposition(|byte| *byte != 0).unwrap() + 1;
        bytes.truncate(valid);
        let torn = bytes[..40].to_vec();
        bytes.extend_from_slice(&torn);
        std::fs::write(&file, &bytes).unwrap();
        let (wal, replay) = restart(&backend, &config).await;
        assert_eq!(slots(&replay), [1, 2, 3]);
        // Segment 5 was the empty active segment of the previous start.
        assert_eq!(wal.append(&record(6)).await.unwrap().segment_id, 6);
        wal.seal_all().await.unwrap();
        drop(wal);
        let meta = load_segment_meta(&backend, &group, 1).await.unwrap();
        assert_eq!(
            meta.live().map(|entry| entry.segment_id).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5, 6]
        );
        assert_eq!(
            slots(&replay_group(&backend, &config.wal_disks, 1).await.unwrap()),
            [1, 2, 3, 6]
        );
    }
}
