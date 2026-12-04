// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL scan: segment epochs, where a segment without an entry ends, the
//! search after an invalid position below a seal length, the classification
//! of segments, and the check and repair entries.

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry, PxProposalNumber};
use crowdb_paxos_kv::wal::record::{SegmentEpoch, WALRecord};
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::scan::{
    journal_bytes_from, read_slot_range, repair_group, scan_group, Damage, GroupScan, MetadataUse,
    RepairMode, SegmentScan, SegmentState,
};
use crowdb_paxos_kv::wal::segment_meta::{load_segment_meta, SealedEntry, SEGMENT_META_FILE};
use crowdb_paxos_kv::wal::wal_engine::WalEngine;
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalConfig};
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

/// Segments whose bytes are invalid before valid frames, and the offsets of the
/// records in the intact layout.
fn damage_cases(ours: SegmentEpoch) -> (Vec<DamageCase>, Vec<usize>) {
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
    (cases, at)
}

/// Without an entry the segment ends at its first invalid position. Nothing
/// after it was acknowledged, so it is neither read nor reported.
async fn ends_at_the_first_invalid_position(
    root: &Path,
    name: &str,
    bytes: &[u8],
    first_invalid: u64,
    before_invalid: &[u64],
    ours: SegmentEpoch,
) {
    let _ = std::fs::remove_file(root.join("group1").join(SEGMENT_META_FILE));
    write_segment(root, bytes);
    let (segment, slots) = scan_one(root).await;
    assert_eq!(segment.state, SegmentState::Unsealed, "{name}");
    assert!(segment.invalid.is_empty(), "{name}");
    assert_eq!(segment.records_after_invalid, 0, "{name}");
    assert_eq!(slots, before_invalid, "{name}");
    let found = segment.found.unwrap();
    assert_eq!(found.seal_length, first_invalid, "{name}");
    assert_eq!(found.record_count as usize, before_invalid.len(), "{name}");
    assert_eq!(found.epoch, (first_invalid > 0).then_some(ours), "{name}");
    assert_eq!(segment.repair_entry(), Some(found), "{name}");
    assert_eq!(replay_slots(root).await.unwrap(), before_invalid, "{name}");
}

/// The same bytes below a seal length were all acknowledged: damage.
async fn is_damaged_below_a_seal_length(
    root: &Path,
    name: &str,
    bytes: &[u8],
    invalid: &[(u64, u64)],
    expected_slots: &[u64],
    before_invalid: &[u64],
    ours: SegmentEpoch,
) {
    let first_invalid = invalid[0].0;
    let meta = root.join("group1").join(SEGMENT_META_FILE);
    let sealed = SealedEntry {
        segment_id: 1,
        seal_length: bytes.len() as u64,
        min_slot: 1,
        max_slot: 5,
        record_count: 5,
        max_term: 1,
        vote: None,
        epoch: Some(ours),
    };
    std::fs::write(&meta, sealed_entry_frame(&sealed)).unwrap();
    let before = files(root);
    let (segment, slots) = scan_one(root).await;
    assert_eq!(
        segment.state,
        SegmentState::Damaged(Damage::InvalidRegions),
        "{name}"
    );
    assert_eq!(regions(&segment), invalid, "{name}");
    assert_eq!(slots, expected_slots, "{name}");
    let found = segment.found.unwrap();
    assert_eq!(found.seal_length, first_invalid, "{name}");
    assert_eq!(found.epoch, Some(ours), "{name}");
    assert_eq!(found.record_count as usize, expected_slots.len(), "{name}");
    assert_eq!(
        segment.records_after_invalid as usize,
        expected_slots.len() - before_invalid.len(),
        "{name}"
    );
    assert_eq!(segment.repair_entry(), None, "{name}");

    // Replay refuses the group, and a partial repair writes nothing.
    assert!(replay_slots(root).await.is_err(), "{name}");
    let disks = [root.to_path_buf()];
    let repair = repair_group(&Arc::new(IoBackend::File), &disks, 1, RepairMode::Partial)
        .await
        .unwrap();
    assert_eq!(repair.entries_written, 0, "{name}");
    assert_eq!(repair.scan.damaged().count(), 1, "{name}");
    assert_eq!(files(root), before, "{name}");

    // A rebuild reads no entry, so it seals the segment like an unsealed one.
    let repair = repair_group(&Arc::new(IoBackend::File), &disks, 1, RepairMode::Rebuild)
        .await
        .unwrap();
    assert_eq!(repair.entries_written, 1, "{name}");
    assert_eq!(repair.scan.damaged().count(), 0, "{name}");
    assert_eq!(replay_slots(root).await.unwrap(), before_invalid, "{name}");
}

#[tokio::test]
async fn an_unsealed_segment_ends_at_its_first_invalid_position_and_a_sealed_one_is_damaged() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-damage");
    let ours = epoch(7);
    let (cases, at) = damage_cases(ours);
    for (name, bytes, invalid, expected_slots) in cases {
        let first_invalid = invalid[0].0;
        let before_invalid: Vec<u64> = expected_slots
            .iter()
            .copied()
            .filter(|slot| (at[usize::try_from(*slot).unwrap() - 1] as u64) < first_invalid)
            .collect();
        ends_at_the_first_invalid_position(root.path(), name, &bytes, first_invalid, &before_invalid, ours)
            .await;
        is_damaged_below_a_seal_length(
            root.path(),
            name,
            &bytes,
            &invalid,
            &expected_slots,
            &before_invalid,
            ours,
        )
        .await;
    }
}

/// An interrupted write leaves invalid bytes where its record starts. A valid
/// frame of the segment that starts no record there is something else.
#[tokio::test]
async fn a_valid_frame_that_starts_no_record_is_damage_without_an_entry_too() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-not-record");
    let ours = epoch(7);
    let (mut bytes, offsets) = layout(ours, &[record(1)]);
    let end = offsets[1];
    // The frames of a record after its first one, where a record must start.
    let multi = record_with(3, vec![5; 150_000]).encode_at(ours, end as u64);
    bytes.extend_from_slice(&multi[MAX_FRAME_BYTES..]);
    write_segment(root.path(), &bytes);
    let (segment, slots) = scan_one(root.path()).await;
    assert_eq!(segment.state, SegmentState::Damaged(Damage::InvalidRegions));
    assert_eq!(slots, [1]);
    assert_eq!(regions(&segment), [(end as u64, bytes.len() as u64)]);
    assert_eq!(segment.repair_entry(), None);
    assert!(replay_slots(root.path()).await.is_err());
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
        // The search runs below a seal length, where the gap is damage.
        let sealed = SealedEntry {
            segment_id: 1,
            seal_length: bytes.len() as u64,
            min_slot: 1,
            max_slot: 2,
            record_count: 2,
            max_term: 1,
            vote: None,
            epoch: Some(ours),
        };
        std::fs::write(
            root.path().join("group1").join(SEGMENT_META_FILE),
            sealed_entry_frame(&sealed),
        )
        .unwrap();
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
    // The last byte of the last frame's id: its write time follows, which
    // no CRC covers.
    let mut cut = original.clone();
    let last = cut.len() - 7;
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

fn accepted_record(slot: u64, term: u64, ballot: PxBallot, value: &str) -> WALRecord {
    WALRecord::from_accepted(
        1,
        &PxLogEntry {
            slot,
            ballot,
            term,
            payload: Bytes::from(value.to_owned()).into(),
        },
    )
}

/// Segment 1: slots 1..=3. Segment 2: slots 4..=6. Segment 3: a re-accept of
/// slot 2 in a later term under a lower ballot, a promise of slot 5, and
/// slot 7. Segment 4: a vote only. Segment 5 stays the unsealed active
/// segment with slot 8.
async fn slot_range_segments(root: &Path) {
    let accepted = accepted_record;
    let segments = [
        vec![
            accepted(1, 1, PxBallot::new(0, 1), "a1"),
            accepted(2, 1, PxBallot::new(0, 9), "a2"),
            accepted(3, 1, PxBallot::new(0, 1), "a3"),
        ],
        vec![
            accepted(4, 1, PxBallot::new(0, 1), "a4"),
            accepted(5, 1, PxBallot::new(0, 1), "a5"),
            accepted(6, 1, PxBallot::new(0, 1), "a6"),
        ],
        vec![
            accepted(2, 2, PxBallot::new(0, 2), "b2"),
            WALRecord::from_promised(1, 2, 5, PxBallot::new(1, 2)),
            accepted(7, 2, PxBallot::new(0, 2), "b7"),
        ],
        vec![WALRecord::from_vote_granted(1, 3, 2)],
    ];
    let wal = WalEngine::create(Arc::new(IoBackend::File), config(root), 1)
        .await
        .unwrap();
    for records in &segments {
        for record in records {
            wal.append(record).await.unwrap();
        }
        wal.seal_all().await.unwrap();
    }
    wal.append(&accepted(8, 3, PxBallot::new(0, 2), "c8"))
        .await
        .unwrap();
    wal.flush_all().await.unwrap();
}

#[tokio::test]
async fn a_slot_range_is_read_from_the_sealed_segments_that_hold_it() {
    let number = PxProposalNumber::new;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-range");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    slot_range_segments(root.path()).await;
    let before = files(root.path());

    let read = read_slot_range(&backend, &disks, 1, 2, 5).await.unwrap();
    // Segment 4 holds no slot and is not read; neither is the active one.
    assert_eq!(read.segments_read, [1, 2, 3]);
    assert_eq!(read.unsealed_segments, [5]);
    let found: Vec<_> = read
        .slots
        .iter()
        .map(|(slot, journal)| {
            let accepted = journal.accepted.as_ref().unwrap();
            (
                *slot,
                journal.promised.unwrap(),
                accepted.term,
                String::from_utf8(accepted.payload.to_bytes().to_vec()).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            // The later term's proposal is the newer one although its
            // ballot is lower.
            (2, number(2, PxBallot::new(0, 2)), 2, "b2".to_owned()),
            (3, number(1, PxBallot::new(0, 1)), 1, "a3".to_owned()),
            (4, number(1, PxBallot::new(0, 1)), 1, "a4".to_owned()),
            // The later promise raised the slot's number; its value stays.
            (5, number(2, PxBallot::new(1, 2)), 1, "a5".to_owned()),
        ]
    );

    // Segment 3 spans slots 2..=7, so it is read for slot 6 although it
    // holds no record of it: an entry gives a segment's slot range only.
    let read = read_slot_range(&backend, &disks, 1, 6, 6).await.unwrap();
    assert_eq!(read.segments_read, [2, 3]);
    assert_eq!(read.slots.keys().copied().collect::<Vec<_>>(), [6]);
    // A range one segment spans reads that segment only.
    let read = read_slot_range(&backend, &disks, 1, 1, 1).await.unwrap();
    assert_eq!(read.segments_read, [1]);
    assert_eq!(read.slots.keys().copied().collect::<Vec<_>>(), [1]);
    // Slots no sealed segment holds: nothing is read.
    let read = read_slot_range(&backend, &disks, 1, 8, 20).await.unwrap();
    assert!(read.segments_read.is_empty() && read.slots.is_empty());
    assert_eq!(files(root.path()), before);

    // The sealed part of the range is what a full replay restores.
    let replay = replay_group(&backend, &disks, 1).await.unwrap();
    let read = read_slot_range(&backend, &disks, 1, 1, 7).await.unwrap();
    for record in replay
        .records
        .iter()
        .filter(|record| (1..=7).contains(&record.slot))
    {
        let journal = &read.slots[&record.slot];
        match record.to_log_entry() {
            Some(entry) => assert_eq!(journal.accepted.as_ref(), Some(&entry)),
            None => assert!(journal.promised.unwrap() >= number(record.term, record.ballot)),
        }
    }
}

/// The journal a group holds from a slot on is counted by segment: every
/// sealed segment whose highest slot is not below it, whole. A segment of
/// votes only holds no slot, and an unsealed segment the caller did not
/// name as active is not counted. No segment is read or changed.
#[tokio::test]
async fn the_journal_from_a_slot_on_is_counted_by_whole_segments() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-journal-bytes");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    slot_range_segments(root.path()).await;
    let before = files(root.path());
    let meta = load_segment_meta(&backend, &root.path().join("group1"), 1)
        .await
        .unwrap();
    let sealed = |id: u64| meta.sealed(id).unwrap().seal_length;
    assert!(sealed(4) > 0, "the vote segment holds a record");

    let from = |first: u64| journal_bytes_from(&backend, &disks, 1, first, &[]);
    // Segments 1, 2 and 3 hold slots; segment 3 reaches slot 7.
    assert_eq!(from(1).await.unwrap(), sealed(1) + sealed(2) + sealed(3));
    // Slot 0 belongs to votes: asking from it counts the same segments.
    assert_eq!(from(0).await.unwrap(), sealed(1) + sealed(2) + sealed(3));
    // Slot 3 is the last of segment 1: the segment counts whole.
    assert_eq!(from(3).await.unwrap(), sealed(1) + sealed(2) + sealed(3));
    assert_eq!(from(4).await.unwrap(), sealed(2) + sealed(3));
    assert_eq!(from(7).await.unwrap(), sealed(3));
    assert_eq!(from(8).await.unwrap(), 0);
    assert_eq!(files(root.path()), before);
}

/// The engine adds the written part of the segment its writer appends to,
/// whatever slots that segment holds: it is where the next slots go.
#[tokio::test]
async fn the_journal_from_a_slot_on_includes_the_active_segment() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-journal-bytes-active");
    let backend = Arc::new(IoBackend::File);
    let wal = WalEngine::create(backend.clone(), config(root.path()), 1)
        .await
        .unwrap();
    assert_eq!(wal.journal_bytes_from(1).await.unwrap(), 0);

    wal.append(&accepted_record(1, 1, PxBallot::new(0, 1), "a1"))
        .await
        .unwrap();
    let one = wal.journal_bytes_from(1).await.unwrap();
    assert!(one > 0);
    wal.append(&accepted_record(2, 1, PxBallot::new(0, 1), "a2"))
        .await
        .unwrap();
    let two = wal.journal_bytes_from(1).await.unwrap();
    assert!(two > one);
    // Asked from a slot the active segment does not hold yet.
    assert_eq!(wal.journal_bytes_from(9).await.unwrap(), two);

    // Sealed, the segment counts by its seal entry: once, and only for the
    // slots it reaches.
    wal.seal_all().await.unwrap();
    let meta = load_segment_meta(&backend, &root.path().join("group1"), 1)
        .await
        .unwrap();
    assert_eq!(
        wal.journal_bytes_from(1).await.unwrap(),
        meta.sealed(1).unwrap().seal_length
    );
    assert_eq!(wal.journal_bytes_from(3).await.unwrap(), 0);
    wal.append(&accepted_record(3, 1, PxBallot::new(0, 1), "a3"))
        .await
        .unwrap();
    let active = wal.journal_bytes_from(3).await.unwrap();
    assert!(active > 0);
    assert_eq!(
        wal.journal_bytes_from(1).await.unwrap(),
        meta.sealed(1).unwrap().seal_length + active
    );
}

#[tokio::test]
async fn a_damaged_segment_fails_the_slot_ranges_it_spans() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-range-damage");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    slot_range_segments(root.path()).await;
    let file = segment_file(root.path(), 2);
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[20] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    let error = read_slot_range(&backend, &disks, 1, 2, 5).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        read_slot_range(&backend, &disks, 1, 1, 3)
            .await
            .unwrap()
            .segments_read,
        [1, 3]
    );
}

/// The writer's active segment is read up to what it has written: a record
/// is found by a range read as soon as its append is acknowledged, with no
/// seal in between.
#[tokio::test]
async fn a_slot_range_is_read_from_the_written_part_of_the_active_segment() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-active");
    active_segment_is_read(Arc::new(IoBackend::File), config(root.path())).await;
}

/// The same over the block backend, whose writer rewrites the last unit of
/// the segment as it appends.
#[tokio::test]
async fn a_slot_range_is_read_from_the_written_part_of_an_active_block_segment() {
    let backend = Arc::new(IoBackend::MemBlock(crowdb_paxos_kv::wal::MemBlockDevice::new()));
    active_segment_is_read(backend, config(Path::new("/wal-scan-active"))).await;
}

async fn active_segment_is_read(backend: Arc<IoBackend>, wal_config: WalConfig) {
    let wal = WalEngine::create(backend, wal_config, 1).await.unwrap();
    let value = |read: &crowdb_paxos_kv::wal::scan::SlotRangeRead, slot: u64| {
        read.slots.get(&slot).and_then(|journal| {
            journal
                .accepted
                .as_ref()
                .map(|entry| String::from_utf8(entry.payload.to_bytes().to_vec()).unwrap())
        })
    };

    // Nothing written yet: nothing to read, and no segment is named.
    let read = wal.read_slot_range(1, 10).await.unwrap();
    assert!(read.slots.is_empty() && read.segments_read.is_empty());

    wal.append(&accepted_record(1, 1, PxBallot::new(0, 1), "a1"))
        .await
        .unwrap();
    wal.append(&accepted_record(2, 1, PxBallot::new(0, 1), "a2"))
        .await
        .unwrap();
    let read = wal.read_slot_range(1, 10).await.unwrap();
    assert_eq!(read.segments_read, [1]);
    assert!(read.unsealed_segments.is_empty());
    assert_eq!(value(&read, 1).as_deref(), Some("a1"));
    assert_eq!(value(&read, 2).as_deref(), Some("a2"));

    // A later record of the same segment, and a re-accept of slot 1 in a
    // later term.
    wal.append(&accepted_record(3, 1, PxBallot::new(0, 1), "a3"))
        .await
        .unwrap();
    wal.append(&accepted_record(1, 2, PxBallot::new(0, 2), "b1"))
        .await
        .unwrap();
    let read = wal.read_slot_range(1, 3).await.unwrap();
    assert_eq!(value(&read, 1).as_deref(), Some("b1"));
    assert_eq!(value(&read, 3).as_deref(), Some("a3"));
    // The active segment holds slots 1..=3 only.
    let read = wal.read_slot_range(4, 9).await.unwrap();
    assert!(read.slots.is_empty() && read.segments_read.is_empty());

    // After a seal the same records are read from the sealed segment, and
    // new ones from the next active segment.
    wal.seal_all().await.unwrap();
    wal.append(&accepted_record(4, 2, PxBallot::new(0, 2), "b4"))
        .await
        .unwrap();
    let read = wal.read_slot_range(1, 4).await.unwrap();
    assert_eq!(read.segments_read, [1, 2]);
    assert_eq!(value(&read, 1).as_deref(), Some("b1"));
    assert_eq!(value(&read, 2).as_deref(), Some("a2"));
    assert_eq!(value(&read, 4).as_deref(), Some("b4"));
}

/// Readers run against a writer that appends and seals: every record
/// acknowledged before a read began is in what the read returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_read_finds_every_acknowledged_record_while_the_writer_runs() {
    const SLOTS: u64 = 400;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-scan-active-race");
    let mut wal_config = config(root.path());
    // Small segments: the writer rotates many times under the readers.
    wal_config.wal_segment_size = 2048;
    let wal = WalEngine::create(Arc::new(IoBackend::File), wal_config, 1)
        .await
        .unwrap();
    let acknowledged = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writer = tokio::spawn({
        let (wal, acknowledged) = (wal.clone(), acknowledged.clone());
        async move {
            for slot in 1..=SLOTS {
                wal.append(&accepted_record(
                    slot,
                    1,
                    PxBallot::new(0, 1),
                    &format!("v{slot}"),
                ))
                .await
                .unwrap();
                acknowledged.store(slot, std::sync::atomic::Ordering::Release);
            }
        }
    });
    let mut reads = 0;
    loop {
        let through = acknowledged.load(std::sync::atomic::Ordering::Acquire);
        if through != 0 {
            let read = wal.read_slot_range(1, through).await.unwrap();
            for slot in 1..=through {
                let accepted = read
                    .slots
                    .get(&slot)
                    .and_then(|journal| journal.accepted.as_ref())
                    .unwrap_or_else(|| panic!("slot {slot} of 1..={through} was acknowledged and not read"));
                assert_eq!(
                    accepted.payload.to_bytes().as_ref(),
                    format!("v{slot}").as_bytes()
                );
            }
            reads += 1;
        }
        if through == SLOTS {
            break;
        }
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
    assert!(reads > 1, "the reads did not overlap the writer");
}

/// Segment 1: slots 1..=3 of term 1 and a vote of term 2. Segment 2: slots
/// 4..=6 of term 2. Segment 3: slots 7 and 8 of term 3. All sealed; segment
/// 4 is the empty active one.
async fn covered_segments(root: &Path) {
    let accepted = accepted_record;
    let wal = WalEngine::create(Arc::new(IoBackend::File), config(root), 1)
        .await
        .unwrap();
    let segments = [
        vec![
            accepted(1, 1, PxBallot::new(0, 1), "a1"),
            accepted(2, 1, PxBallot::new(0, 1), "a2"),
            accepted(3, 1, PxBallot::new(0, 1), "a3"),
            WALRecord::from_vote_granted(1, 2, 7),
        ],
        vec![
            accepted(4, 2, PxBallot::new(0, 7), "b4"),
            accepted(5, 2, PxBallot::new(0, 7), "b5"),
            accepted(6, 2, PxBallot::new(0, 7), "b6"),
        ],
        vec![
            accepted(7, 3, PxBallot::new(0, 2), "c7"),
            accepted(8, 3, PxBallot::new(0, 2), "c8"),
        ],
    ];
    for records in segments {
        for record in records {
            wal.append(&record).await.unwrap();
        }
        wal.seal_all().await.unwrap();
    }
}

fn damage(root: &Path, segment: u64) {
    let file = segment_file(root, segment);
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[40] ^= 1;
    std::fs::write(&file, bytes).unwrap();
}

/// A replica whose engine holds every slot through C does not read the
/// sealed segments at or below C: their entries give the term and the vote.
/// The segments here are damaged after they were sealed, so reading one
/// would fail the replay.
#[tokio::test]
async fn a_replay_after_the_engines_coverage_does_not_read_the_segments_behind_it() {
    use crowdb_paxos_kv::wal::replay::replay_group_after;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-replay-after");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    covered_segments(root.path()).await;
    let slots = |replay: &crowdb_paxos_kv::wal::replay::ReplayResult| {
        replay
            .records
            .iter()
            .filter(|record| record.slot != 0)
            .map(|record| record.slot)
            .collect::<Vec<_>>()
    };

    let full = replay_group(&backend, &disks, 1).await.unwrap();
    assert_eq!(slots(&full), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!((full.current_term, full.voted_for), (3, None));
    assert!(full.unread_segments.is_empty());

    // A coverage inside segment 1 reads every segment and returns the slots
    // after it.
    let partial = replay_group_after(&backend, &disks, 1, 2).await.unwrap();
    assert!(partial.unread_segments.is_empty());
    assert_eq!(slots(&partial), [3, 4, 5, 6, 7, 8]);

    damage(root.path(), 1);
    damage(root.path(), 2);
    let before = files(root.path());
    assert_eq!(
        replay_group(&backend, &disks, 1).await.unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );

    let replay = replay_group_after(&backend, &disks, 1, 6).await.unwrap();
    assert_eq!(replay.unread_segments, [1, 2]);
    assert_eq!(slots(&replay), [7, 8]);
    assert_eq!(
        (replay.current_term, replay.voted_for),
        (full.current_term, full.voted_for)
    );
    assert_eq!(replay.max_segment_id, full.max_segment_id);

    // Every slot is covered: the log tip is still read, from the segment
    // that can hold the highest accepted slot, and nothing else is.
    let replay = replay_group_after(&backend, &disks, 1, 8).await.unwrap();
    assert_eq!(replay.unread_segments, [1, 2]);
    let tip = replay.records.iter().find(|record| record.slot != 0).unwrap();
    assert_eq!(slots(&replay), [8]);
    assert_eq!((tip.term, tip.to_log_entry().unwrap().slot), (3, 8));
    assert_eq!(replay.current_term, 3);
    assert_eq!(files(root.path()), before);

    // A coverage that falls back below a damaged segment reads it again.
    assert_eq!(
        replay_group_after(&backend, &disks, 1, 5)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    // An unread segment must still be as long as its seal length.
    let file = segment_file(root.path(), 1);
    let bytes = std::fs::read(&file).unwrap();
    std::fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(
        replay_group_after(&backend, &disks, 1, 6)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
}

/// The vote of the highest term may be in a segment that is not read: its
/// entry carries it.
#[tokio::test]
async fn the_vote_of_an_unread_segment_is_taken_from_its_entry() {
    use crowdb_paxos_kv::wal::replay::replay_group_after;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-replay-after-vote");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    let wal = WalEngine::create(backend.clone(), config(root.path()), 1)
        .await
        .unwrap();
    // Segment 1: slot 1 and the vote of term 5. Segment 2: slot 2.
    wal.append(&accepted_record(1, 1, PxBallot::new(0, 1), "a1"))
        .await
        .unwrap();
    wal.append(&WALRecord::from_vote_granted(1, 5, 9)).await.unwrap();
    wal.seal_all().await.unwrap();
    wal.append(&accepted_record(2, 1, PxBallot::new(0, 1), "a2"))
        .await
        .unwrap();
    wal.seal_all().await.unwrap();
    drop(wal);

    let full = replay_group(&backend, &disks, 1).await.unwrap();
    assert_eq!((full.current_term, full.voted_for), (5, Some(9)));
    let replay = replay_group_after(&backend, &disks, 1, 1).await.unwrap();
    assert_eq!(replay.unread_segments, [1]);
    assert_eq!((replay.current_term, replay.voted_for), (5, Some(9)));
}

/// A replay that read invalid data names the damaged segments, the same
/// ones every time. One that could not read reports no damage: a failed
/// read says nothing about what the journal holds.
#[tokio::test]
async fn a_replay_tells_journal_damage_from_a_read_error() {
    use crowdb_paxos_kv::wal::replay::{journal_damage, replay_group_after};
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-replay-damage-kind");
    let backend = Arc::new(IoBackend::File);
    let disks = [root.path().to_path_buf()];
    covered_segments(root.path()).await;
    let healthy = std::fs::read(segment_file(root.path(), 3)).unwrap();

    damage(root.path(), 3);
    let error = replay_group_after(&backend, &disks, 1, 6).await.unwrap_err();
    let found = journal_damage(&error).expect("invalid data is damage").clone();
    assert_eq!(found.group_id, 1);
    let [segment] = found.segments.as_slice() else {
        panic!("one damaged segment: {found:?}");
    };
    assert_eq!((segment.segment_id, segment.damage), (3, Damage::InvalidRegions));
    assert!(!segment.invalid.is_empty());
    assert!(
        error.to_string().contains("segment 3 has invalid regions"),
        "{error}"
    );
    let again = replay_group_after(&backend, &disks, 1, 6).await.unwrap_err();
    assert_eq!(journal_damage(&again), Some(&found));

    std::fs::write(segment_file(root.path(), 3), &healthy[..healthy.len() - 1]).unwrap();
    let error = replay_group_after(&backend, &disks, 1, 6).await.unwrap_err();
    let short = journal_damage(&error).expect("a short sealed segment is damage");
    assert!(matches!(
        short.segments[0].damage,
        Damage::ShorterThanSeal { file_len } if file_len == healthy.len() as u64 - 1
    ));

    std::fs::remove_file(segment_file(root.path(), 3)).unwrap();
    let error = replay_group_after(&backend, &disks, 1, 6).await.unwrap_err();
    let missing = journal_damage(&error).expect("a missing sealed segment is damage");
    assert_eq!(missing.segments[0].damage, Damage::FileMissing);

    // The same journal on a device that fails its reads.
    let device = MemBlockDevice::new();
    let backend = Arc::new(IoBackend::MemBlock(device.clone()));
    let disks = [PathBuf::from("/journal")];
    let wal = WalEngine::create(
        backend.clone(),
        WalConfig {
            wal_disks: disks.to_vec(),
            ..WalConfig::default()
        },
        1,
    )
    .await
    .unwrap();
    wal.append(&record(1)).await.unwrap();
    wal.seal_all().await.unwrap();
    drop(wal);
    assert!(replay_group(&backend, &disks, 1).await.is_ok());
    device.controller().inject_io_error(true);
    let error = replay_group(&backend, &disks, 1).await.unwrap_err();
    assert!(journal_damage(&error).is_none(), "{error}");
}

/// Two sealed segments both end at slot 8. A cold reader must inspect
/// both for the highest accepted proposal, even when its Tree covers 8.
/// The vote-only segment contributes its vote from its seal alone.
#[tokio::test]
async fn a_cold_reader_visits_both_tip_candidates_and_preserves_the_sealed_vote() {
    use crowdb_paxos_kv::wal::replay::replay_group_after;
    const ROOT: &str = "CROWDB_TEST_COLD_TIP_JOURNAL";
    if let Some(root) = std::env::var_os(ROOT) {
        let disks = [PathBuf::from(root)];
        let backend = Arc::new(IoBackend::File);
        let replay = replay_group_after(&backend, &disks, 1, 8).await.unwrap();
        // The final rotation also created empty active segment 5.
        assert_eq!(replay.max_segment_id, 5);
        assert_eq!(replay.unread_segments, [1, 4]);
        assert_eq!((replay.current_term, replay.voted_for), (9, Some(3)));
        let entries: Vec<_> = replay
            .records
            .iter()
            .filter_map(WALRecord::to_log_entry)
            .collect();
        assert_eq!(
            entries,
            [accepted_record(8, 7, PxBallot::new(0, 2), "chosen")
                .to_log_entry()
                .unwrap()]
        );
        // Selecting a root before slot 1 requires the corrupt segment too.
        assert_eq!(
            replay_group_after(&backend, &disks, 1, 0)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        return;
    }
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("cold-tip-segments");
    let wal = WalEngine::create(Arc::new(IoBackend::File), config(root.path()), 1)
        .await
        .unwrap();
    for record in [
        accepted_record(1, 1, PxBallot::new(0, 1), "first"),
        accepted_record(2, 1, PxBallot::new(0, 1), "second"),
    ] {
        wal.append(&record).await.unwrap();
    }
    wal.seal_all().await.unwrap();
    for (term, value) in [(3, "old"), (7, "chosen")] {
        wal.append(&accepted_record(8, term, PxBallot::new(0, 2), value))
            .await
            .unwrap();
        wal.seal_all().await.unwrap();
    }
    wal.append(&WALRecord::from_vote_granted(1, 9, 3)).await.unwrap();
    wal.seal_all().await.unwrap();
    drop(wal);
    damage(root.path(), 1);
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "scan_test::a_cold_reader_visits_both_tip_candidates_and_preserves_the_sealed_vote",
        ])
        .env(ROOT, root.path())
        .output()
        .await
        .unwrap();
    let output = String::from_utf8_lossy(&status.stdout);
    assert!(
        status.status.success() && output.contains("1 passed"),
        "{output}\n{}",
        String::from_utf8_lossy(&status.stderr)
    );
}
