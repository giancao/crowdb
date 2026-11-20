// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL replay (R5).
//!
//! Scans the group's segments (see `scan.rs`): each sealed segment up to its
//! seal length, each segment without a seal entry up to where its valid
//! frames end. Rebuilds acceptor state, `current_term` and `voted_for`.
//! Replay only reads: it never truncates or rewrites a file.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use tracing::{debug, error, warn};

use crate::paxos::{PxGroupId, PxNodeId, PxTerm};

use super::index::{SegmentIndex, SegmentMeta, SlotLocation};
use super::record::WALRecord;
use super::scan::{scan_group, MetadataUse, SegmentState};
use super::segment_meta::SealedEntry;
use super::IoBackend;

mod records;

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
}

/// A sealed entry to append: for a segment without one (the active segment
/// of a crashed process, or one sealed just before the crash), or for a
/// segment whose entry counts its records differently than the scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingSealedEntry {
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
///    valid record, provided no valid frame of its epoch follows. Its file
///    is left as it is.
/// 4. A segment GC recorded as removed is not read.
/// 5. A damaged segment aborts: an invalid position below a seal length or
///    before a later valid frame, a file shorter than its seal length, or a
///    sealed segment whose file is missing.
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
    let mut verified_records = records::ReplayRecords::default();
    let mut index = SegmentIndex::new();
    let scan = scan_group(
        backend,
        disk_paths,
        group_id,
        MetadataUse::Read,
        |disk_idx, segment_id, file_offset, record| {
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
            verified_records.push(record);
        },
    )
    .await?;

    if let Some(damaged) = scan.damaged().next() {
        let msg = format!(
            "critical: WAL segment {} of group {group_id} on disk {} is damaged ({:?}, invalid regions {:?},              {} records after them). next step: fail node out of group and rebuild from peers.",
            damaged.segment_id,
            disk_paths[damaged.disk_idx].display(),
            damaged.state,
            damaged.invalid,
            damaged.records_after_invalid,
        );
        error!(g = group_id, segment_id = damaged.segment_id, "{msg}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, msg));
    }

    let mut pending_entries = Vec::new();
    for segment in &scan.segments {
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
            SegmentState::Consistent | SegmentState::Damaged(_) => {}
        }
        if let Some(entry) = segment.repair_entry() {
            pending_entries.push(PendingSealedEntry {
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
    })
}
