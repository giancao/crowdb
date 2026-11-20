// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL scan: segment epochs, the search after an invalid position, the
//! classification of segments, and the check and repair entries.

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::wal::record::{SegmentEpoch, WALRecord};
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::scan::{
    repair_group, scan_group, Damage, GroupScan, MetadataUse, RepairMode, SegmentScan, SegmentState,
};
use crowdb_paxos_kv::wal::segment_meta::{load_segment_meta, SealedEntry, SEGMENT_META_FILE};
use crowdb_paxos_kv::wal::wal_engine::WalEngine;
use crowdb_paxos_kv::wal::{IoBackend, WalConfig};
use crowdb_protocol::frame::{encode_frame, local_frame_id, FrameType, MAX_FRAME_BYTES};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const READ_WINDOW: usize = 1024 * 1024;

fn record_with(slot: u64, payload: Vec<u8>) -> WALRecord {
    WALRecord::from_accepted(
        1,
        &PxLogEntry {
            slot,
            ballot: PxBallot::new(1, 1),
            term: 1,
            payload: Bytes::from(payload).into(),
        },
    )
}

fn record(slot: u64) -> WALRecord {
    record_with(slot, format!("value-{slot}").into_bytes())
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

/// Segment 1 of group 1 without a seal entry, holding exactly `bytes`.
fn write_segment(root: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(root.join("group1")).unwrap();
    std::fs::write(segment_file(root, 1), bytes).unwrap();
}

/// Records of `epoch` laid out back to back from offset 0; returns the bytes
/// and the offset where each record starts, plus the end.
fn layout(epoch: SegmentEpoch, records: &[WALRecord]) -> (Vec<u8>, Vec<usize>) {
    let mut bytes = Vec::new();
    let mut offsets = Vec::new();
    for record in records {
        offsets.push(bytes.len());
        bytes.extend_from_slice(&record.encode_at(epoch, bytes.len() as u64));
    }
    offsets.push(bytes.len());
    (bytes, offsets)
}

/// Scan group 1 of `root`; returns the scan and the slots read, in order.
async fn scan(root: &Path, metadata: MetadataUse) -> (GroupScan, Vec<u64>) {
    let mut slots = Vec::new();
    let scan = scan_group(
        &Arc::new(IoBackend::File),
        &[root.to_path_buf()],
        1,
        metadata,
        |_, _, _, record| slots.push(record.slot),
    )
    .await
    .unwrap();
    (scan, slots)
}

/// Invalid regions of a segment as `(start, end)`.
fn regions(segment: &SegmentScan) -> Vec<(u64, u64)> {
    segment
        .invalid
        .iter()
        .map(|region| (region.start, region.end))
        .collect()
}

/// Name, segment bytes, expected invalid regions, expected slots read.
type DamageCase = (&'static str, Vec<u8>, Vec<(u64, u64)>, Vec<u64>);

async fn scan_one(root: &Path) -> (SegmentScan, Vec<u64>) {
    let (mut scan, slots) = scan(root, MetadataUse::Read).await;
    assert_eq!(scan.segments.len(), 1);
    (scan.segments.remove(0), slots)
}

async fn replay_slots(root: &Path) -> std::io::Result<Vec<u64>> {
    replay_group(&Arc::new(IoBackend::File), &[root.to_path_buf()], 1)
        .await
        .map(|replay| replay.records.iter().map(|record| record.slot).collect())
}

fn files(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(root.join("group1"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect();
    files.sort();
    files
}

/// Segments 1..=count each hold the slot of their number and are sealed;
/// segment count + 1 is the empty active segment. Returns the sealed entries.
async fn sealed_segments(root: &Path, count: u64) -> Vec<SealedEntry> {
    let backend = Arc::new(IoBackend::File);
    let wal = WalEngine::create(backend.clone(), config(root), 1).await.unwrap();
    for slot in 1..=count {
        assert_eq!(wal.append(&record(slot)).await.unwrap().segment_id, slot);
        wal.seal_all().await.unwrap();
    }
    drop(wal);
    let meta = load_segment_meta(&backend, &root.join("group1"), 1)
        .await
        .unwrap();
    (1..=count).map(|id| *meta.sealed(id).unwrap()).collect()
}

/// The entry frame of a sealed segment, as the metadata file holds it.
fn sealed_entry_frame(entry: &SealedEntry) -> Vec<u8> {
    let (vote_term, voted_for) = entry.vote.unwrap_or_default();
    let mut payload = vec![1];
    payload.extend_from_slice(&entry.segment_id.to_le_bytes());
    payload.extend_from_slice(&entry.seal_length.to_le_bytes());
    payload.extend_from_slice(&entry.min_slot.to_le_bytes());
    payload.extend_from_slice(&entry.max_slot.to_le_bytes());
    payload.extend_from_slice(&entry.record_count.to_le_bytes());
    payload.extend_from_slice(&entry.max_term.to_le_bytes());
    payload.push(u8::from(entry.vote.is_some()));
    payload.extend_from_slice(&vote_term.to_le_bytes());
    payload.extend_from_slice(&voted_for.to_le_bytes());
    payload.extend_from_slice(&entry.epoch.map_or(0, SegmentEpoch::bits).to_le_bytes());
    encode_frame(FrameType::Wal, local_frame_id(1, u64::MAX), &payload, 0).unwrap()
}

fn append_entry(root: &Path, entry: &SealedEntry) {
    let path = root.join("group1").join(SEGMENT_META_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(&sealed_entry_frame(entry));
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn a_torn_tail_ends_the_segment_and_no_other_epoch_is_read() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-tail");
    let ours = epoch(7);
    let (valid, offsets) = layout(ours, &[record(1), record(2)]);
    let end = offsets[2] as u64;
    let other = record(9).encode_at(epoch(8), end);
    // A record of this epoch whose payload is a whole record of another one.
    let carrier = record_with(3, other.clone()).encode_at(ours, end);
    let multi = record_with(3, vec![5; 150_000]).encode_at(ours, end);
    assert!(multi.len() > 2 * MAX_FRAME_BYTES);
    let mut broken_carrier = carrier.clone();
    broken_carrier[0] ^= 1;
    for (name, tail) in [
        ("nothing", Vec::new()),
        ("zeros", vec![0; 4096]),
        ("garbage", vec![0xA5; 4096]),
        ("cut record", carrier[..carrier.len() - 7].to_vec()),
        ("record of another epoch", other.clone()),
        ("frame bytes of another epoch in a payload", broken_carrier),
        // The leading frames of a record whose last frame was not written.
        ("cut group", multi[..multi.len() - 9].to_vec()),
        ("first frame of a group", multi[..MAX_FRAME_BYTES].to_vec()),
    ] {
        let mut bytes = valid.clone();
        bytes.extend_from_slice(&tail);
        write_segment(root.path(), &bytes);
        let (segment, slots) = scan_one(root.path()).await;
        assert_eq!(segment.state, SegmentState::Unsealed, "{name}");
        assert_eq!(slots, [1, 2], "{name}");
        assert!(segment.invalid.is_empty(), "{name}");
        let found = segment.found.unwrap();
        assert_eq!((found.seal_length, found.record_count), (end, 2), "{name}");
        assert_eq!(
            (found.min_slot, found.max_slot, found.max_term),
            (1, 2, 1),
            "{name}"
        );
        assert_eq!(found.epoch, Some(ours), "{name}");
        assert_eq!(segment.repair_entry(), Some(found), "{name}");
        assert_eq!(replay_slots(root.path()).await.unwrap(), [1, 2], "{name}");
    }

    // A segment without any frame has no epoch and seals empty.
    write_segment(root.path(), &[0x33; 100]);
    let (segment, slots) = scan_one(root.path()).await;
    assert_eq!(segment.state, SegmentState::Unsealed);
    assert!(slots.is_empty());
    let found = segment.found.unwrap();
    assert_eq!((found.seal_length, found.record_count, found.epoch), (0, 0, None));
}

#[tokio::test]
async fn a_valid_frame_after_an_invalid_region_makes_the_segment_damaged() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-damage");
    let ours = epoch(7);
    let big = record_with(3, vec![5; 150_000]);
    let (valid, at) = layout(ours, &[record(1), record(2), big, record(4), record(5)]);

    let mut cases: Vec<DamageCase> = Vec::new();
    let mut flipped = valid.clone();
    flipped[at[1] + 20] ^= 1;
    cases.push((
        "damaged record",
        flipped,
        vec![(at[1] as u64, at[2] as u64)],
        vec![1, 3, 4, 5],
    ));
    // The first frame is unreadable: the epoch comes from the next valid one.
    let mut headless = valid.clone();
    headless[..at[1]].fill(0xEE);
    cases.push((
        "damaged first record",
        headless,
        vec![(0, at[1] as u64)],
        vec![2, 3, 4, 5],
    ));
    // The first frame of a group is lost: its other frames are valid frames
    // of this segment that form no record.
    let mut orphans = valid.clone();
    orphans[at[2] + 40] ^= 1;
    cases.push((
        "damaged first frame of a group",
        orphans,
        vec![(at[2] as u64, at[3] as u64)],
        vec![1, 2, 4, 5],
    ));
    // A group that lost its last frame, with records after it.
    let mut cut_group = valid[..at[3] - 9].to_vec();
    cut_group.extend_from_slice(&[0; 9]);
    let moved = layout(ours, &[record(1), record(2), record_with(3, vec![5; 150_000])])
        .0
        .len();
    assert_eq!(moved, at[3]);
    cut_group.extend_from_slice(&valid[at[3]..]);
    cases.push((
        "cut group before more records",
        cut_group,
        vec![(at[2] as u64, at[3] as u64)],
        vec![1, 2, 4, 5],
    ));
    // The front of the last write is lost and its back is on disk.
    let mut back_only = valid[..at[4]].to_vec();
    back_only[at[3]..].fill(0);
    back_only.extend_from_slice(&valid[at[4]..]);
    cases.push((
        "only the back of the last write",
        back_only,
        vec![(at[3] as u64, at[4] as u64)],
        vec![1, 2, 3, 5],
    ));
    // Damage in two places, the second one up to the end.
    let mut twice = valid.clone();
    twice[at[0] + 20] ^= 1;
    twice[at[4] + 20] ^= 1;
    cases.push((
        "two regions",
        twice,
        vec![(0, at[1] as u64), (at[4] as u64, at[5] as u64)],
        vec![2, 3, 4],
    ));

    for (name, bytes, invalid, expected_slots) in cases {
        write_segment(root.path(), &bytes);
        let before = files(root.path());
        let (segment, slots) = scan_one(root.path()).await;
        assert_eq!(
            segment.state,
            SegmentState::Damaged(Damage::InvalidRegions),
            "{name}"
        );
        assert_eq!(regions(&segment), invalid, "{name}");
        assert_eq!(slots, expected_slots, "{name}");
        let found = segment.found.unwrap();
        assert_eq!(found.seal_length, invalid[0].0, "{name}");
        assert_eq!(found.epoch, Some(ours), "{name}");
        assert_eq!(found.record_count as usize, expected_slots.len(), "{name}");
        let after = expected_slots
            .iter()
            .filter(|slot| at[usize::try_from(**slot).unwrap() - 1] as u64 >= invalid[0].0)
            .count();
        assert_eq!(segment.records_after_invalid as usize, after, "{name}");
        assert_eq!(segment.repair_entry(), None, "{name}");

        // Replay refuses the group, and no repair writes anything.
        assert!(replay_slots(root.path()).await.is_err(), "{name}");
        for mode in [RepairMode::Partial, RepairMode::Rebuild] {
            let repair = repair_group(&Arc::new(IoBackend::File), &[root.path().to_path_buf()], 1, mode)
                .await
                .unwrap();
            assert_eq!(repair.entries_written, 0, "{name}");
            assert_eq!(repair.scan.damaged().count(), 1, "{name}");
        }
        assert_eq!(files(root.path()), before, "{name}");
    }
}

#[tokio::test]
async fn the_search_finds_a_frame_at_any_distance() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-search");
    let ours = epoch(7);
    let (head, offsets) = layout(ours, &[record(1)]);
    let start = offsets[1];
    // Around a read window, where the frame's magic straddles two windows,
    // and several windows away. The gap bytes hold magics that start nothing.
    for gap in [
        1,
        READ_WINDOW - 2,
        READ_WINDOW - 1,
        READ_WINDOW,
        3 * READ_WINDOW + 5,
    ] {
        let mut bytes = head.clone();
        bytes.extend((0..gap).map(|index| if index % 2 == 0 { 0xC3 } else { 0xCA }));
        if gap % 2 == 1 {
            // Keep the gap from ending in the first byte of a magic.
            *bytes.last_mut().unwrap() = 0x11;
        }
        let next = bytes.len();
        bytes.extend_from_slice(&record(2).encode_at(ours, next as u64));
        write_segment(root.path(), &bytes);
        let (segment, slots) = scan_one(root.path()).await;
        assert_eq!(slots, [1, 2], "{gap}");
        assert_eq!(regions(&segment), [(start as u64, next as u64)], "{gap}");
        assert_eq!(segment.records_after_invalid, 1, "{gap}");
    }
}

#[tokio::test]
async fn the_check_reads_only_and_repeats_its_result() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-check");
    let entries = sealed_segments(root.path(), 3).await;
    let before = files(root.path());
    let (first, slots) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(slots, [1, 2, 3]);
    assert_eq!(first.max_segment_id, 4);
    let states: Vec<_> = first
        .segments
        .iter()
        .map(|segment| (segment.segment_id, segment.state))
        .collect();
    assert_eq!(
        states,
        [
            (1, SegmentState::Consistent),
            (2, SegmentState::Consistent),
            (3, SegmentState::Consistent),
            (4, SegmentState::Unsealed),
        ]
    );
    for (segment, entry) in first.segments.iter().zip(&entries) {
        assert!(entry.epoch.is_some());
        assert_eq!((segment.entry, segment.found), (Some(*entry), Some(*entry)));
    }
    // Every segment has its own epoch.
    assert_ne!(entries[0].epoch, entries[1].epoch);
    assert_eq!(scan(root.path(), MetadataUse::Read).await.0, first);
    assert_eq!(files(root.path()), before);

    // Without the metadata every segment is scanned as one without an entry
    // and gives the facts its entry holds.
    let (ignored, slots) = scan(root.path(), MetadataUse::Ignore).await;
    assert_eq!(slots, [1, 2, 3]);
    for (segment, entry) in ignored.segments.iter().zip(&entries) {
        assert_eq!(segment.state, SegmentState::Unsealed);
        assert_eq!((segment.entry, segment.found), (None, Some(*entry)));
    }
    assert_eq!(files(root.path()), before);
}

#[tokio::test]
async fn a_sealed_segment_is_held_to_its_entry() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-sealed");
    let entries = sealed_segments(root.path(), 2).await;
    let file = segment_file(root.path(), 1);
    let original = std::fs::read(&file).unwrap();
    let state = |scan: &GroupScan| scan.segments[0].state;

    // The same records under another epoch are not the sealed segment.
    let replaced = record(1).encode_at(epoch(99), 0);
    assert_eq!(replaced.len() as u64, entries[0].seal_length);
    std::fs::write(&file, &replaced).unwrap();
    let (scanned, slots) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(state(&scanned), SegmentState::Damaged(Damage::InvalidRegions));
    assert_eq!(regions(&scanned.segments[0]), [(0, entries[0].seal_length)]);
    assert_eq!(slots, [2]);

    // Invalid bytes below the seal length are damage even when nothing follows.
    let mut cut = original.clone();
    let last = cut.len() - 1;
    cut[last] ^= 1;
    std::fs::write(&file, &cut).unwrap();
    let (scanned, _) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(state(&scanned), SegmentState::Damaged(Damage::InvalidRegions));

    std::fs::write(&file, &original[..original.len() - 1]).unwrap();
    let (scanned, _) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(
        state(&scanned),
        SegmentState::Damaged(Damage::ShorterThanSeal {
            file_len: entries[0].seal_length - 1
        })
    );
    assert_eq!(scanned.segments[0].found, None);

    std::fs::remove_file(&file).unwrap();
    let (scanned, slots) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(state(&scanned), SegmentState::Damaged(Damage::FileMissing));
    assert_eq!(scanned.segments[0].entry, Some(entries[0]));
    assert_eq!(slots, [2]);
    assert!(replay_slots(root.path()).await.is_err());

    std::fs::write(&file, &original).unwrap();
    assert_eq!(replay_slots(root.path()).await.unwrap(), [1, 2]);
}

#[tokio::test]
async fn repairs_restore_the_metadata_and_replay_reads_the_same_records() {
    let backend = Arc::new(IoBackend::File);
    let meta_bytes = |root: &Path| std::fs::read(root.join("group1").join(SEGMENT_META_FILE)).unwrap();
    let set_meta = |root: &Path, bytes: &[u8]| {
        std::fs::write(root.join("group1").join(SEGMENT_META_FILE), bytes).unwrap();
    };

    for (name, mode) in [
        ("missing file", RepairMode::Partial),
        ("cut entry", RepairMode::Partial),
        ("miscounting entry", RepairMode::Partial),
        ("unreadable file", RepairMode::Rebuild),
        ("miscounting entry", RepairMode::Rebuild),
    ] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-repair");
        let entries = sealed_segments(root.path(), 3).await;
        assert_eq!(replay_slots(root.path()).await.unwrap(), [1, 2, 3]);
        let intact = meta_bytes(root.path());
        let wrong = SealedEntry {
            record_count: 5,
            max_slot: 77,
            max_term: 9,
            vote: Some((9, 4)),
            ..entries[1]
        };
        // Sealed entries the repair is expected to write.
        let written = match (name, mode) {
            ("missing file", _) => {
                std::fs::remove_file(root.path().join("group1").join(SEGMENT_META_FILE)).unwrap();
                4
            }
            ("cut entry", _) => {
                set_meta(root.path(), &intact[..intact.len() - 3]);
                2
            }
            ("unreadable file", _) => {
                set_meta(root.path(), &[0x5A; 300]);
                4
            }
            (_, RepairMode::Partial) => {
                append_entry(root.path(), &wrong);
                2
            }
            (_, RepairMode::Rebuild) => {
                append_entry(root.path(), &wrong);
                4
            }
        };
        if name == "miscounting entry" {
            let (scanned, _) = scan(root.path(), MetadataUse::Read).await;
            assert_eq!(scanned.segments[1].state, SegmentState::EntryMismatch);
            assert_eq!(scanned.segments[1].entry, Some(wrong));
            assert_eq!(scanned.segments[1].found, Some(entries[1]));
        }

        let repair = repair_group(&backend, &[root.path().to_path_buf()], 1, mode)
            .await
            .unwrap();
        assert_eq!(repair.entries_written, written, "{name} {mode:?}");
        let (scanned, slots) = scan(root.path(), MetadataUse::Read).await;
        assert_eq!(slots, [1, 2, 3], "{name} {mode:?}");
        for (segment, entry) in scanned.segments.iter().zip(&entries) {
            assert_eq!(segment.state, SegmentState::Consistent, "{name} {mode:?}");
            assert_eq!(segment.entry, Some(*entry), "{name} {mode:?}");
        }
        // The segment that was active is sealed empty.
        assert_eq!(scanned.segments[3].state, SegmentState::Consistent);
        assert_eq!(scanned.segments[3].entry.unwrap().seal_length, 0);
        assert_eq!(
            replay_slots(root.path()).await.unwrap(),
            [1, 2, 3],
            "{name} {mode:?}"
        );
        // A second repair has nothing to do.
        let again = repair_group(&backend, &[root.path().to_path_buf()], 1, RepairMode::Partial)
            .await
            .unwrap();
        assert_eq!(again.entries_written, 0, "{name} {mode:?}");
    }
}

#[tokio::test]
async fn startup_appends_the_entries_the_scan_calls_for() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-startup");
    let backend = Arc::new(IoBackend::File);
    let entries = sealed_segments(root.path(), 2).await;
    append_entry(
        root.path(),
        &SealedEntry {
            record_count: 5,
            ..entries[0]
        },
    );
    let mut replay = replay_group(&backend, &[root.path().to_path_buf()], 1)
        .await
        .unwrap();
    let pending: Vec<_> = replay
        .pending_entries
        .iter()
        .map(|pending| pending.entry)
        .collect();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0], entries[0]);
    assert_eq!((pending[1].segment_id, pending[1].seal_length), (3, 0));
    let wal = WalEngine::create_from_replay(
        backend.clone(),
        config(root.path()),
        1,
        replay.max_segment_id,
        std::mem::take(&mut replay.index),
        &replay.pending_entries,
    )
    .await
    .unwrap();
    wal.flush_all().await.unwrap();
    drop(wal);
    let (scanned, slots) = scan(root.path(), MetadataUse::Read).await;
    assert_eq!(slots, [1, 2]);
    assert_eq!(scanned.segments[0].state, SegmentState::Consistent);
    assert_eq!(scanned.segments[0].entry, Some(entries[0]));
}
