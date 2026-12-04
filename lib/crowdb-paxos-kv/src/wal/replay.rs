// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL replay (R5).
//!
//! Scans the group's segments (see `scan.rs`): each sealed segment up to its
//! seal length, each segment without a seal entry up to where its valid
//! frames end. Rebuilds acceptor state, `current_term` and `voted_for`.
//! Replay only reads: it never truncates or rewrites a file.

use std::fmt;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use tracing::{debug, error, warn};

use crate::paxos::roles::SlotIndex;
use crate::paxos::{PxGroupId, PxNodeId, PxTerm};

use super::index::{SegmentIndex, SegmentMeta, SlotLocation};
use super::record::WALRecord;
use super::scan::{scan_group_after, scan_unread_segment, Damage, GroupScan, MetadataUse, SegmentState};
use super::segment_meta::SealedEntry;
use super::IoBackend;

mod records;

/// One segment of a journal that a scan cannot repair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DamagedSegment {
    pub disk_idx: usize,
    pub segment_id: u64,
    pub damage: Damage,
    /// Invalid regions of the segment, in file order.
    pub invalid: Vec<Range<u64>>,
    /// Records read after the first invalid region.
    pub records_after_invalid: u32,
}

/// The journal of a group holds data that was read and is not valid: what
/// this replica promised, accepted or voted may be lost. A replay that ends
/// with a read error does not report this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalDamage {
    pub group_id: PxGroupId,
    /// The damaged segments, by segment id.
    pub segments: Vec<DamagedSegment>,
}

impl JournalDamage {
    /// The damage of a scan, if any of its segments is damaged.
    fn of(group_id: PxGroupId, scan: &GroupScan) -> Option<Self> {
        let segments: Vec<DamagedSegment> = scan
            .damaged()
            .filter_map(|segment| match segment.state {
                SegmentState::Damaged(damage) => Some(DamagedSegment {
                    disk_idx: segment.disk_idx,
                    segment_id: segment.segment_id,
                    damage,
                    invalid: segment.invalid.clone(),
                    records_after_invalid: segment.records_after_invalid,
                }),
                _ => None,
            })
            .collect();
        (!segments.is_empty()).then_some(Self { group_id, segments })
    }

    /// The damaged segments and what is wrong with each, in one line.
    #[must_use]
    pub fn summary(&self) -> String {
        let segments: Vec<String> = self
            .segments
            .iter()
            .map(|segment| {
                let what = match segment.damage {
                    Damage::InvalidRegions => format!("has invalid regions {:?}", segment.invalid),
                    Damage::ShorterThanSeal { file_len } => {
                        format!("is {file_len} bytes long, shorter than its seal length")
                    }
                    Damage::FileMissing => "has no file".to_string(),
                };
                format!("segment {} {what}", segment.segment_id)
            })
            .collect();
        segments.join("; ")
    }
}

impl fmt::Display for JournalDamage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the journal of group {} is damaged: {}",
            self.group_id,
            self.summary()
        )
    }
}

impl std::error::Error for JournalDamage {}

/// The journal damage a replay ended with, if that is why it failed.
#[must_use]
pub fn journal_damage(error: &io::Error) -> Option<&JournalDamage> {
    error.get_ref()?.downcast_ref()
}

/// Result of replaying all WAL segments for a group.
#[derive(Debug)]
pub struct ReplayResult {
    /// Vote records followed by slot-ordered highest accepted and promised ballots.
    pub records: Vec<WALRecord>,
    /// Rebuilt segment index.
    pub index: SegmentIndex,
    /// Highest `segment_id` found (used to resume segment id counter).
    pub max_segment_id: u64,
    /// Reconstructed `current_term` (max term across all records).
    pub current_term: PxTerm,
    /// Reconstructed `voted_for` from the latest `VoteGranted` record for `current_term`.
    pub voted_for: Option<PxNodeId>,
    /// Sealed entries the scan calls for. The writer of each disk appends
    /// them before it writes again.
    pub pending_entries: Vec<PendingSealedEntry>,
    /// Sealed segments whose data was not read, by segment id: their
    /// records are all at or below the slot the replay starts after.
    pub unread_segments: Vec<u64>,
}

/// A sealed entry to append: for a segment without one (the active segment
/// of a crashed process, or one sealed just before the crash), or for a
/// segment whose entry counts its records differently than the scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingSealedEntry {
    /// No durable seal existed. Preserve this fact across segment repair retries.
    pub unsealed: bool,
    pub disk_idx: usize,
    pub entry: SealedEntry,
}

/// Replay all WAL segments for a group across all disk paths.
///
/// ## Procedure
///
/// 1. Scan the group: each disk's segment metadata file and
///    `disk/groupN/seg-*.ck`, ordered by `segment_id`.
/// 2. A segment with a sealed entry is read in `[0, seal_length)`: every
///    frame there must be a valid record of the entry's epoch. Bytes after
///    the seal length are not read.
/// 3. A segment without an entry ends at the first position that is not a
///    valid frame. A valid frame that cannot begin a record can still
///    establish damage. Replay leaves the file as it is.
/// 4. A segment GC recorded as removed is not read.
/// 5. Damage aborts replay, including invalid records below the seal length
///    and missing or truncated sealed segments.
/// 6. Rebuild acceptor state (highest-ballot wins per slot), `current_term`
///    from max term and `voted_for` from the latest `VoteGranted`.
///
/// # Errors
/// Returns IO error if segments cannot be read or a segment is damaged.
pub async fn replay_group(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
) -> io::Result<ReplayResult> {
    replay(backend, disk_paths, group_id, None).await
}

/// [`replay_group`] for a replica whose engine durably holds every slot
/// through `covered`. The journal behind that slot is history: the sealed
/// segments whose records are all at or below it are not read.
///
/// - `current_term` and `voted_for` take the highest term and the vote that
///   the entries of the unread segments record.
/// - Slot records at or below `covered` are not returned, except the
///   accepted record of the highest slot: the log tip that votes compare.
///   Unread segments are read, highest slot range first, while they may
///   hold a higher accepted slot than the one found.
///
/// # Errors
/// As [`replay_group`]; an unread segment shorter than its seal length is
/// damaged.
pub async fn replay_group_after(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    covered: SlotIndex,
) -> io::Result<ReplayResult> {
    replay(backend, disk_paths, group_id, Some(covered)).await
}

/// One verified record of a segment: its place in the index and its part
/// in the acceptor and election state.
fn take_record(
    index: &mut SegmentIndex,
    records: &mut records::ReplayRecords,
    disk_idx: usize,
    segment_id: u64,
    file_offset: u64,
    record: WALRecord,
) {
    if record.slot != 0 {
        index.insert(
            record.slot,
            SlotLocation {
                disk_idx,
                segment_id,
                file_offset,
            },
        );
    }
    records.push(record);
}

/// Scan the group's segments, leaving unread the sealed ones at or below
/// `covered` unless the log tip may be in them.
async fn scan_for_replay(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    covered: Option<SlotIndex>,
    index: &mut SegmentIndex,
    records: &mut records::ReplayRecords,
) -> io::Result<GroupScan> {
    let mut scan = scan_group_after(
        backend,
        disk_paths,
        group_id,
        MetadataUse::Read,
        covered,
        |disk_idx, segment_id, file_offset, record| {
            take_record(index, records, disk_idx, segment_id, file_offset, record);
        },
    )
    .await?;

    // The log tip may be in a segment that was not read: read those that
    // can hold an accepted slot at or above the one found, highest first.
    loop {
        let tip_slot = records.tip_slot();
        let Some(position) = scan
            .segments
            .iter()
            .enumerate()
            .filter(|(_, segment)| segment.state == SegmentState::NotRead)
            .filter_map(|(position, segment)| Some((position, segment.entry?.max_slot)))
            .filter(|(_, max_slot)| *max_slot != 0 && *max_slot >= tip_slot)
            .max_by_key(|(_, max_slot)| *max_slot)
            .map(|(position, _)| position)
        else {
            break;
        };
        let (disk_idx, segment_id) = (
            scan.segments[position].disk_idx,
            scan.segments[position].segment_id,
        );
        scan.segments[position] = scan_unread_segment(
            backend,
            disk_paths,
            group_id,
            &scan.segments[position],
            |file_offset, record| take_record(index, records, disk_idx, segment_id, file_offset, record),
        )
        .await?;
    }
    Ok(scan)
}

async fn replay(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    covered: Option<SlotIndex>,
) -> io::Result<ReplayResult> {
    let mut verified_records = records::ReplayRecords::after(covered.unwrap_or(0));
    let mut index = SegmentIndex::new();
    let scan = scan_for_replay(
        backend,
        disk_paths,
        group_id,
        covered,
        &mut index,
        &mut verified_records,
    )
    .await?;

    if let Some(damage) = JournalDamage::of(group_id, &scan) {
        error!(g = group_id, "critical: {damage}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, damage));
    }

    let mut pending_entries = Vec::new();
    let mut unread_segments = Vec::new();
    for segment in &scan.segments {
        if let (SegmentState::NotRead, Some(entry)) = (segment.state, segment.entry) {
            // Its entry stands for its records.
            verified_records.note_unread(entry.max_term, entry.vote);
            unread_segments.push(segment.segment_id);
            index.register_segment(SegmentMeta {
                segment_id: segment.segment_id,
                disk_idx: segment.disk_idx,
                min_slot: entry.min_slot,
                max_slot: entry.max_slot,
                record_count: entry.record_count,
                max_term: entry.max_term,
                vote_term: entry.vote.map(|(term, _)| term),
            });
            continue;
        }
        let Some(found) = segment.found else {
            continue;
        };
        match segment.state {
            SegmentState::Unsealed => debug!(
                group_id,
                segment_id = segment.segment_id,
                seal_length = found.seal_length,
                "replay: segment without a seal entry ends where its valid frames end"
            ),
            SegmentState::EntryMismatch => warn!(
                group_id,
                segment_id = segment.segment_id,
                entry = ?segment.entry,
                scanned = ?found,
                "replay: sealed entry does not match the segment's records"
            ),
            SegmentState::Consistent | SegmentState::NotRead | SegmentState::Damaged(_) => {}
        }
        if let Some(entry) = segment.repair_entry() {
            pending_entries.push(PendingSealedEntry {
                unsealed: segment.state == SegmentState::Unsealed,
                disk_idx: segment.disk_idx,
                entry,
            });
        }
        index.register_segment(SegmentMeta {
            segment_id: segment.segment_id,
            disk_idx: segment.disk_idx,
            min_slot: found.min_slot,
            max_slot: found.max_slot,
            record_count: found.record_count,
            max_term: found.max_term,
            vote_term: found.vote.map(|(term, _)| term),
        });
    }

    debug!(
        group_id,
        total_records = verified_records.scanned,
        max_segment_id = scan.max_segment_id,
        "replay: scan complete"
    );

    let current_term = verified_records.current_term;
    let voted_for = verified_records.voted_for;

    Ok(ReplayResult {
        records: verified_records.into_records(),
        index,
        max_segment_id: scan.max_segment_id,
        current_term,
        voted_for,
        pending_entries,
        unread_segments,
    })
}
