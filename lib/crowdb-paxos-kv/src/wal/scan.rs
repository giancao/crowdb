// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL scan: one read of a group's segments and segment metadata that
//! replay, the read-only check and both repairs share.
//!
//! A segment is read record by record. A segment without a sealed entry
//! ends at its first position that is not a valid record: writes are
//! acknowledged in order, so nothing after an interrupted write was. Below
//! a seal length every byte belongs to a record, so there the scan searches
//! on, byte by byte, for the next valid frame of the segment's epoch: the
//! bytes up to it are an invalid region, the segment is damaged, and the
//! records after it are still read for the report.
//!
//! The scan only reads. [`repair_group`] writes the entries a scan calls for.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use crate::paxos::roles::{PxLogEntry, PxProposalNumber, SlotIndex};
use crate::paxos::PxGroupId;

use super::record::{RecordError, RecordType, SegmentEpoch, WALRecord};
use super::segment::{parse_segment_filename, FramesAt, SegmentReader};
use super::segment_meta::{
    load_segment_meta, rebuild_segment_meta, segment_path, SealedEntry, SegmentMetaEntries, SegmentMetaWriter,
};
use super::IoBackend;

/// Why a segment is damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Damage {
    /// Bytes that are not valid records where records must be: anywhere
    /// below a seal length. Without an entry, only a valid frame that starts
    /// no record where a record must start.
    InvalidRegions,
    /// The file ends before its seal length.
    ShorterThanSeal { file_len: u64 },
    /// A sealed segment that GC did not remove has no file.
    FileMissing,
}

/// What a scan concludes about one segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentState {
    /// Its entry and its records agree.
    Consistent,
    /// It has no entry and its records end at the first invalid position,
    /// whatever follows it.
    Unsealed,
    /// Its records are valid up to the seal length, but the entry counts
    /// them differently.
    EntryMismatch,
    /// Its entry says that every record is at or below the slot the caller
    /// starts from. The file is at least as long as the seal length and was
    /// not read: the entry stands for its records.
    NotRead,
    Damaged(Damage),
}

/// Scan result of one segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentScan {
    pub disk_idx: usize,
    pub segment_id: u64,
    /// Its sealed entry in the metadata file, when the scan used the file.
    pub entry: Option<SealedEntry>,
    /// What the scan read: the counters cover every record read, and the
    /// seal length is the end of the records before the first invalid
    /// position. `None` when the file could not be scanned at all.
    pub found: Option<SealedEntry>,
    /// Invalid regions of a damaged segment, in file order.
    pub invalid: Vec<Range<u64>>,
    /// Records read after the first invalid region.
    pub records_after_invalid: u32,
    pub state: SegmentState,
}

impl SegmentScan {
    /// The entry a repair appends for this segment, if it needs one.
    #[must_use]
    pub fn repair_entry(&self) -> Option<SealedEntry> {
        match self.state {
            SegmentState::Unsealed | SegmentState::EntryMismatch => self.found,
            SegmentState::Consistent | SegmentState::NotRead | SegmentState::Damaged(_) => None,
        }
    }
}

/// Scan result of one group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupScan {
    /// Every segment that has a file or a live sealed entry, by segment id.
    pub segments: Vec<SegmentScan>,
    /// Highest segment id of any file or metadata entry.
    pub max_segment_id: u64,
}

impl GroupScan {
    /// Segments a scan cannot repair.
    pub fn damaged(&self) -> impl Iterator<Item = &SegmentScan> {
        self.segments
            .iter()
            .filter(|segment| matches!(segment.state, SegmentState::Damaged(_)))
    }
}

/// Whether a scan reads the segment metadata file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataUse {
    /// Sealed segments are read up to their seal length with their entry's
    /// epoch; removed segments are not read.
    Read,
    /// Every segment file is scanned as one without an entry.
    Ignore,
}

/// Counters of the records read from one segment.
#[derive(Default)]
struct Counters {
    min_slot: Option<u64>,
    max_slot: u64,
    record_count: u32,
    max_term: u64,
    vote: Option<(u64, u64)>,
}

impl Counters {
    fn add(&mut self, record: &WALRecord) {
        if record.slot != 0 {
            self.min_slot = Some(self.min_slot.map_or(record.slot, |slot| slot.min(record.slot)));
            self.max_slot = self.max_slot.max(record.slot);
        }
        self.record_count += 1;
        self.max_term = self.max_term.max(record.term);
        if record.record_type == RecordType::VoteGranted
            && self.vote.map_or(true, |(term, _)| record.term >= term)
        {
            self.vote = Some((record.term, record.voted_for_id().unwrap_or(0)));
        }
    }
}

/// Read one segment through `reader`, whose limit and expected epoch the
/// caller has set. Returns the end of the records before the first invalid
/// position, the invalid regions and the number of records after the first.
async fn scan_records(
    reader: &mut SegmentReader,
    sealed: bool,
    counters: &mut Counters,
    visit: &mut impl FnMut(u64, WALRecord),
) -> io::Result<(u64, Vec<Range<u64>>, u32)> {
    let mut invalid: Vec<Range<u64>> = Vec::new();
    let mut valid_end = None;
    let mut after_invalid = 0;
    loop {
        let position = reader.offset();
        match reader.next_record().await {
            Ok(Some((record, offset))) => {
                counters.add(&record);
                if valid_end.is_some() {
                    after_invalid += 1;
                }
                visit(offset, record);
            }
            Ok(None) => break,
            Err((RecordError::Io(kind), offset)) => {
                // A failed read does not show where the records end.
                return Err(io::Error::new(
                    kind,
                    format!(
                        "cannot read WAL segment {} at offset {offset}",
                        reader.path().display()
                    ),
                ));
            }
            Err(_) => {
                valid_end.get_or_insert(position);
                let frames = reader.frames_at(position).await?;
                if !sealed && invalid.is_empty() && !matches!(frames, FramesAt::NotRecord(_)) {
                    // Without an entry the records end at their first invalid
                    // position. A writer acknowledges its writes in order, so
                    // nothing past that position was acknowledged, whether or
                    // not valid frames of a later write lie there.
                    break;
                }
                let next = match frames {
                    // Valid frames that are not a record are not a torn tail:
                    // an interrupted write cannot leave one where a record starts.
                    FramesAt::NotRecord(end) => Some(end),
                    FramesAt::IncompleteGroup(end) => reader.find_frame(end).await?,
                    FramesAt::None => reader.find_frame(position).await?,
                };
                // Nothing valid follows: the content ends here. Below a seal
                // length the records must reach that length.
                let end = next.unwrap_or(reader.end());
                if next.is_some() || sealed || !invalid.is_empty() {
                    match invalid.last_mut() {
                        Some(last) if last.end == position => last.end = end,
                        _ => invalid.push(position..end),
                    }
                }
                if next.is_none() {
                    break;
                }
                reader.seek(end);
            }
        }
    }
    Ok((valid_end.unwrap_or(reader.end()), invalid, after_invalid))
}

async fn scan_segment(
    backend: &IoBackend,
    path: &std::path::Path,
    group_id: PxGroupId,
    disk_idx: usize,
    segment_id: u64,
    entry: Option<SealedEntry>,
    visit: &mut impl FnMut(u64, WALRecord),
) -> io::Result<SegmentScan> {
    let mut reader = SegmentReader::open(backend, path, group_id)
        .await
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot recover WAL segment {}: {error}", path.display()),
            )
        })?;
    let mut scan = SegmentScan {
        disk_idx,
        segment_id,
        entry,
        found: None,
        invalid: Vec::new(),
        records_after_invalid: 0,
        state: SegmentState::Consistent,
    };
    if let Some(entry) = &entry {
        if reader.limit(entry.seal_length).is_err() {
            scan.state = SegmentState::Damaged(Damage::ShorterThanSeal {
                file_len: reader.end(),
            });
            return Ok(scan);
        }
        if let Some(epoch) = entry.epoch {
            if reader.epoch().is_some_and(|stored| stored != epoch) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "seal and bound WAL segment epochs differ",
                ));
            }
            reader.expect_epoch(epoch);
        }
    }
    let mut counters = Counters::default();
    let (valid_end, invalid, after_invalid) =
        scan_records(&mut reader, entry.is_some(), &mut counters, visit).await?;
    let found = SealedEntry {
        segment_id,
        seal_length: valid_end,
        min_slot: counters.min_slot.unwrap_or(0),
        max_slot: counters.max_slot,
        record_count: counters.record_count,
        max_term: counters.max_term,
        vote: counters.vote,
        epoch: entry.map_or(reader.epoch(), |entry| entry.epoch),
    };
    scan.state = match &entry {
        _ if !invalid.is_empty() => SegmentState::Damaged(Damage::InvalidRegions),
        None => SegmentState::Unsealed,
        Some(entry) if entry.same_records(&found) => SegmentState::Consistent,
        Some(_) => SegmentState::EntryMismatch,
    };
    scan.found = Some(found);
    scan.invalid = invalid;
    scan.records_after_invalid = after_invalid;
    Ok(scan)
}

/// Scan every WAL segment of a group across its disks, in segment id order.
/// `visit` receives each record read with its disk index, segment id and
/// offset, including the records after an invalid region of a damaged
/// segment. Nothing is written.
///
/// # Errors
/// Returns IO error if a directory, metadata file or segment cannot be read.
/// A segment that is read but damaged is reported in the result instead.
pub async fn scan_group(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    metadata: MetadataUse,
    visit: impl FnMut(usize, u64, u64, WALRecord),
) -> io::Result<GroupScan> {
    scan_group_after(backend, disk_paths, group_id, metadata, None, visit).await
}

/// [`scan_group`] that does not read the sealed segments whose records are
/// all at or below `covered`: a caller that starts from that slot needs
/// their entries only. Such a segment is checked to be as long as its seal
/// length and reported as [`SegmentState::NotRead`].
///
/// # Errors
/// As [`scan_group`].
pub async fn scan_group_after(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    metadata: MetadataUse,
    covered: Option<SlotIndex>,
    mut visit: impl FnMut(usize, u64, u64, WALRecord),
) -> io::Result<GroupScan> {
    let mut files: Vec<(u64, usize, PathBuf)> = Vec::new();
    let mut metas = Vec::with_capacity(disk_paths.len());
    let mut group = GroupScan::default();
    for (disk_idx, disk_path) in disk_paths.iter().enumerate() {
        let group_dir = disk_path.join(format!("group{group_id}"));
        if !backend.exists(&group_dir).await {
            metas.push(SegmentMetaEntries::default());
            continue;
        }
        let meta = match metadata {
            MetadataUse::Read => load_segment_meta(backend, &group_dir, group_id).await?,
            MetadataUse::Ignore => SegmentMetaEntries::default(),
        };
        group.max_segment_id = group.max_segment_id.max(meta.max_segment_id());
        let mut found = BTreeSet::new();
        for entry_path in backend.read_dir(&group_dir).await? {
            let Some(segment_id) = entry_path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(parse_segment_filename)
            else {
                continue;
            };
            found.insert(segment_id);
            group.max_segment_id = group.max_segment_id.max(segment_id);
            // GC recorded the removal; the writer finishes the unlink.
            if !meta.is_removed(segment_id) {
                files.push((segment_id, disk_idx, entry_path));
            }
        }
        for lost in meta.live().filter(|entry| !found.contains(&entry.segment_id)) {
            group.segments.push(SegmentScan {
                disk_idx,
                segment_id: lost.segment_id,
                entry: Some(*lost),
                found: None,
                invalid: Vec::new(),
                records_after_invalid: 0,
                state: SegmentState::Damaged(Damage::FileMissing),
            });
        }
        metas.push(meta);
    }
    files.sort_by_key(|&(segment_id, ..)| segment_id);
    for (segment_id, disk_idx, path) in files {
        let entry = metas[disk_idx].sealed(segment_id).copied();
        if let (Some(entry), Some(covered)) = (entry, covered) {
            if entry.max_slot <= covered {
                group
                    .segments
                    .push(unread_segment(backend, &path, group_id, disk_idx, entry).await?);
                continue;
            }
        }
        let scan = scan_segment(
            backend,
            &path,
            group_id,
            disk_idx,
            segment_id,
            entry,
            &mut |offset, record| visit(disk_idx, segment_id, offset, record),
        )
        .await?;
        group.segments.push(scan);
    }
    group.segments.sort_by_key(|segment| segment.segment_id);
    Ok(group)
}

/// A sealed segment that is not read: only its length is checked.
async fn unread_segment(
    backend: &IoBackend,
    path: &std::path::Path,
    group_id: PxGroupId,
    disk_idx: usize,
    entry: SealedEntry,
) -> io::Result<SegmentScan> {
    let mut reader = SegmentReader::open(backend, path, group_id).await?;
    let state = if reader.limit(entry.seal_length).is_err() {
        SegmentState::Damaged(Damage::ShorterThanSeal {
            file_len: reader.end(),
        })
    } else {
        SegmentState::NotRead
    };
    Ok(SegmentScan {
        disk_idx,
        segment_id: entry.segment_id,
        entry: Some(entry),
        found: None,
        invalid: Vec::new(),
        records_after_invalid: 0,
        state,
    })
}

/// Read a segment that [`scan_group_after`] left unread.
///
/// # Errors
/// Returns IO error if the segment cannot be read. A segment that is read
/// but damaged is reported in the result.
pub async fn scan_unread_segment(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    segment: &SegmentScan,
    mut visit: impl FnMut(u64, WALRecord),
) -> io::Result<SegmentScan> {
    let path = segment_path(
        &disk_paths[segment.disk_idx].join(format!("group{group_id}")),
        segment.segment_id,
    );
    scan_segment(
        backend,
        &path,
        group_id,
        segment.disk_idx,
        segment.segment_id,
        segment.entry,
        &mut visit,
    )
    .await
}

/// How much a repair writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairMode {
    /// Append an entry for each segment that has none or whose entry counts
    /// its records differently.
    Partial,
    /// Discard the metadata files and write new ones from the segments.
    Rebuild,
}

/// Result of [`repair_group`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Repair {
    pub scan: GroupScan,
    /// Sealed entries written. Zero when a segment is damaged.
    pub entries_written: usize,
}

/// Scan a group and write the segment metadata the scan calls for. Nothing
/// is written when any segment is damaged: a scan cannot repair records.
/// No writer of this group's WAL may be running.
///
/// # Errors
/// Returns IO error if the scan cannot read or the metadata cannot be written.
pub async fn repair_group(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    mode: RepairMode,
) -> io::Result<Repair> {
    let metadata = match mode {
        RepairMode::Partial => MetadataUse::Read,
        RepairMode::Rebuild => MetadataUse::Ignore,
    };
    let scan = scan_group(backend, disk_paths, group_id, metadata, |_, _, _, _| {}).await?;
    let mut entries_written = 0;
    if scan.damaged().next().is_some() {
        return Ok(Repair {
            scan,
            entries_written,
        });
    }
    for (disk_idx, disk_path) in disk_paths.iter().enumerate() {
        let group_dir = disk_path.join(format!("group{group_id}"));
        if !backend.exists(&group_dir).await {
            continue;
        }
        let on_disk = scan
            .segments
            .iter()
            .filter(|segment| segment.disk_idx == disk_idx);
        match mode {
            RepairMode::Partial => {
                let entries: Vec<SealedEntry> = on_disk.filter_map(SegmentScan::repair_entry).collect();
                if entries.is_empty() {
                    continue;
                }
                let mut writer = SegmentMetaWriter::open(backend.clone(), &group_dir, group_id).await?;
                writer.seal(&entries).await?;
                entries_written += entries.len();
            }
            RepairMode::Rebuild => {
                let entries: Vec<SealedEntry> = on_disk.filter_map(|segment| segment.found).collect();
                rebuild_segment_meta(backend, &group_dir, group_id, &entries).await?;
                entries_written += entries.len();
            }
        }
    }
    Ok(Repair {
        scan,
        entries_written,
    })
}

/// What the journal holds for one slot: the state an acceptor has after
/// replaying the slot's records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlotJournal {
    /// Highest number the slot was promised to or accepted at.
    pub promised: Option<PxProposalNumber>,
    /// Accepted proposal with the highest number; of equal ones, the one
    /// written last.
    pub accepted: Option<PxLogEntry>,
}

/// The written part of the segment a disk's writer is appending to. The
/// writer publishes it before it acknowledges the records of a batch, so a
/// reader that takes it finds every acknowledged record of that segment
/// below `written_len`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActiveTail {
    pub disk_idx: usize,
    pub segment_id: u64,
    pub epoch: SegmentEpoch,
    /// Bytes from the start of the file that hold complete records.
    pub written_len: u64,
    /// Lowest and highest slot of its records; both 0 without slot records.
    pub min_slot: SlotIndex,
    pub max_slot: SlotIndex,
}

/// Result of [`read_slot_range`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlotRangeRead {
    /// Every slot of the range that has a record in a segment that was read.
    pub slots: BTreeMap<SlotIndex, SlotJournal>,
    /// Segments that were read, in the order they were read: sealed ones,
    /// and the written part of an active one the caller named.
    pub segments_read: Vec<u64>,
    /// Segments without a seal entry that the caller did not name as
    /// active. Their records are not in `slots`.
    pub unsealed_segments: Vec<u64>,
}

/// Read what the sealed segments of a group hold for the slots `first..=last`.
/// Only segments whose slot range meets the requested one are read, each
/// once and in segment order; nothing read is kept after the call returns.
///
/// # Errors
/// Returns IO error if metadata or a segment cannot be read, and
/// `InvalidData` if a segment that must be read is damaged: a damaged
/// journal does not say what a slot holds.
pub async fn read_slot_range(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    first: SlotIndex,
    last: SlotIndex,
) -> io::Result<SlotRangeRead> {
    read_slot_range_with_active(backend, disk_paths, group_id, first, last, &[]).await
}

/// Bytes of journal a group holds in segments that may carry slots at or
/// above `first`: the seal length of every sealed segment whose highest slot
/// is not below `first`, and the written part of the segments in `active`.
/// A segment counts whole, so the segment that holds `first` adds what it
/// holds below `first` as well. The caller takes `active` from the writers
/// before this reads the segment metadata; a segment sealed in between is
/// counted once, as sealed. No segment is read.
///
/// # Errors
/// Returns IO error if segment metadata cannot be read.
pub async fn journal_bytes_from(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    first: SlotIndex,
    active: &[ActiveTail],
) -> io::Result<u64> {
    let mut bytes = 0u64;
    for (disk_idx, disk_path) in disk_paths.iter().enumerate() {
        let group_dir = disk_path.join(format!("group{group_id}"));
        if !backend.exists(&group_dir).await {
            continue;
        }
        let meta = load_segment_meta(backend, &group_dir, group_id).await?;
        // Slot 0 belongs to votes; a segment without slot records has
        // `max_slot` 0.
        bytes += meta
            .live()
            .filter(|entry| entry.max_slot >= first.max(1))
            .map(|entry| entry.seal_length)
            .sum::<u64>();
        bytes += active
            .iter()
            .filter(|tail| tail.disk_idx == disk_idx)
            .filter(|tail| meta.sealed(tail.segment_id).is_none() && !meta.is_removed(tail.segment_id))
            .map(|tail| tail.written_len)
            .sum::<u64>();
    }
    Ok(bytes)
}

/// [`read_slot_range`] that also reads the written part of the segments in
/// `active`. The caller takes `active` from the writers before this reads
/// the segment metadata: a segment sealed in between is then found sealed.
///
/// # Errors
/// As [`read_slot_range`].
pub async fn read_slot_range_with_active(
    backend: &Arc<IoBackend>,
    disk_paths: &[PathBuf],
    group_id: PxGroupId,
    first: SlotIndex,
    last: SlotIndex,
    active: &[ActiveTail],
) -> io::Result<SlotRangeRead> {
    let mut read = SlotRangeRead::default();
    let mut sealed: Vec<(usize, PathBuf, SealedEntry)> = Vec::new();
    for (disk_idx, disk_path) in disk_paths.iter().enumerate() {
        let group_dir = disk_path.join(format!("group{group_id}"));
        if !backend.exists(&group_dir).await {
            continue;
        }
        let meta = load_segment_meta(backend, &group_dir, group_id).await?;
        for entry_path in backend.read_dir(&group_dir).await? {
            let Some(segment_id) = entry_path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(parse_segment_filename)
            else {
                continue;
            };
            if meta.is_removed(segment_id) {
                continue;
            }
            match meta.sealed(segment_id) {
                // Slot 0 belongs to votes; a segment without slot records has
                // `max_slot` 0.
                Some(entry) if entry.max_slot >= first.max(1) && entry.min_slot <= last => {
                    sealed.push((disk_idx, entry_path, *entry));
                }
                Some(_) => {}
                None => match active
                    .iter()
                    .find(|tail| tail.disk_idx == disk_idx && tail.segment_id == segment_id)
                {
                    // Read like a sealed segment, up to what was written
                    // when the tail was taken.
                    Some(tail) if tail.max_slot >= first.max(1) && tail.min_slot <= last => {
                        sealed.push((
                            disk_idx,
                            entry_path,
                            SealedEntry {
                                segment_id,
                                seal_length: tail.written_len,
                                min_slot: tail.min_slot,
                                max_slot: tail.max_slot,
                                record_count: 0,
                                max_term: 0,
                                vote: None,
                                epoch: Some(tail.epoch),
                            },
                        ));
                    }
                    Some(_) => {}
                    None => read.unsealed_segments.push(segment_id),
                },
            }
        }
    }
    sealed.sort_by_key(|(_, _, entry)| entry.segment_id);
    read.unsealed_segments.sort_unstable();
    for (disk_idx, path, entry) in sealed {
        let slots = &mut read.slots;
        let scan = scan_segment(
            backend,
            &path,
            group_id,
            disk_idx,
            entry.segment_id,
            Some(entry),
            &mut |_, record| {
                if record.slot < first || record.slot > last {
                    return;
                }
                let slot = slots.entry(record.slot).or_default();
                let number = PxProposalNumber::new(record.term, record.ballot);
                if slot.promised.map_or(true, |promised| number > promised) {
                    slot.promised = Some(number);
                }
                if let Some(accepted) = record.to_log_entry() {
                    let newer = slot
                        .accepted
                        .as_ref()
                        .map_or(true, |current| number >= current.number());
                    if newer {
                        slot.accepted = Some(accepted);
                    }
                }
            },
        )
        .await?;
        if let SegmentState::Damaged(damage) = scan.state {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "WAL segment {} of group {group_id} is damaged ({damage:?}, invalid regions {:?})",
                    entry.segment_id, scan.invalid
                ),
            ));
        }
        read.segments_read.push(entry.segment_id);
    }
    Ok(read)
}
