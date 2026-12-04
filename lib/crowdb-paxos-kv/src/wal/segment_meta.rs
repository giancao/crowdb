// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Segment metadata file of one WAL disk.
//!
//! `segments.meta` in the group directory is an append-only list of entry
//! frames. A sealed entry gives a segment its seal length; a removed entry
//! records that GC is deleting the segment. Records are read only below the
//! seal length, so the bytes after it are never inspected.
//!
//! ```text
//! entry frame   write frame, type Wal, footer id {group, u64::MAX}
//!   payload     kind u8 (1 sealed, 2 removed) | segment_id u64
//!               sealed adds: seal_length u64 | min_slot u64 | max_slot u64
//!                            | record_count u32 | max_term u64
//!                            | has_vote u8 | vote_term u64 | voted_for u64
//!                            | epoch u128
//! ```
//!
//! The file can be rebuilt from the segments: a segment without an entry is
//! scanned (see `scan.rs`), and the length the scan gives becomes its entry.
//! Entries are facts that never change, so a later entry for a segment
//! replaces an earlier one and reading stops at the first invalid frame.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{
    encode_frame, frame_length_from_prefix, local_frame_id, parse_frame, FrameCodec, FrameType,
};

use crate::paxos::PxGroupId;

use super::record::{write_time_debug_ms, SegmentEpoch};
use super::{IoBackend, OpenOptions, WalFile};

pub const SEGMENT_META_FILE: &str = "segments.meta";
const REWRITE_FILE: &str = "segments.meta.tmp";

const KIND_SEALED: u8 = 1;
const KIND_REMOVED: u8 = 2;
const REMOVED_BYTES: usize = 1 + 8;
const SEALED_BYTES: usize = REMOVED_BYTES + 8 + 8 + 8 + 4 + 8 + 1 + 8 + 8 + 16;

/// Footer id of every entry frame. No segment epoch has `u64::MAX` as its
/// low half, so an entry frame is never a frame of a segment.
const fn meta_frame_id(group_id: PxGroupId) -> ChunkId {
    local_frame_id(group_id, u64::MAX)
}

pub(super) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("seg-{segment_id:07}.ck"))
}

/// What a sealed segment holds. Its records are the valid frames in
/// `[0, seal_length)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedEntry {
    pub segment_id: u64,
    pub seal_length: u64,
    /// Lowest and highest slot of its records; both 0 without slot records.
    pub min_slot: u64,
    pub max_slot: u64,
    pub record_count: u32,
    pub max_term: u64,
    /// Term and voted node of its latest vote for its highest vote term.
    pub vote: Option<(u64, u64)>,
    /// Epoch of its frames. Only a segment without frames may have none.
    pub epoch: Option<SegmentEpoch>,
}

impl SealedEntry {
    /// Whether both entries describe the same records: everything but the
    /// seal length and the epoch, which a scan takes from the entry.
    #[must_use]
    pub fn same_records(&self, other: &Self) -> bool {
        (
            self.min_slot,
            self.max_slot,
            self.record_count,
            self.max_term,
            self.vote,
        ) == (
            other.min_slot,
            other.max_slot,
            other.record_count,
            other.max_term,
            other.vote,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    Sealed(SealedEntry),
    Removed(u64),
}

fn encode_entry(group_id: PxGroupId, entry: Entry, out: &mut Vec<u8>) {
    let mut payload = Vec::with_capacity(SEALED_BYTES);
    match entry {
        Entry::Removed(segment_id) => {
            payload.push(KIND_REMOVED);
            payload.extend_from_slice(&segment_id.to_le_bytes());
        }
        Entry::Sealed(sealed) => {
            let (vote_term, voted_for) = sealed.vote.unwrap_or_default();
            payload.push(KIND_SEALED);
            payload.extend_from_slice(&sealed.segment_id.to_le_bytes());
            payload.extend_from_slice(&sealed.seal_length.to_le_bytes());
            payload.extend_from_slice(&sealed.min_slot.to_le_bytes());
            payload.extend_from_slice(&sealed.max_slot.to_le_bytes());
            payload.extend_from_slice(&sealed.record_count.to_le_bytes());
            payload.extend_from_slice(&sealed.max_term.to_le_bytes());
            payload.push(u8::from(sealed.vote.is_some()));
            payload.extend_from_slice(&vote_term.to_le_bytes());
            payload.extend_from_slice(&voted_for.to_le_bytes());
            payload.extend_from_slice(&sealed.epoch.map_or(0, SegmentEpoch::bits).to_le_bytes());
        }
    }
    let frame = encode_frame(
        FrameType::Wal,
        meta_frame_id(group_id),
        &payload,
        write_time_debug_ms(),
    )
    .expect("a segment metadata entry fits one frame");
    out.extend_from_slice(&frame);
}

fn decode_entry(payload: &[u8]) -> Option<Entry> {
    let u64_at = |offset: usize| {
        Some(u64::from_le_bytes(
            payload.get(offset..offset + 8)?.try_into().ok()?,
        ))
    };
    let segment_id = u64_at(1)?;
    match (*payload.first()?, payload.len()) {
        (KIND_REMOVED, REMOVED_BYTES) => Some(Entry::Removed(segment_id)),
        (KIND_SEALED, SEALED_BYTES) => {
            let has_vote = payload[45];
            if has_vote > 1 {
                return None;
            }
            let seal_length = u64_at(9)?;
            let epoch = u128::from_le_bytes(payload[62..78].try_into().ok()?);
            let epoch = match SegmentEpoch::from_bits(epoch) {
                Some(epoch) => Some(epoch),
                None if epoch == 0 && seal_length == 0 => None,
                None => return None,
            };
            Some(Entry::Sealed(SealedEntry {
                segment_id,
                seal_length,
                min_slot: u64_at(17)?,
                max_slot: u64_at(25)?,
                record_count: u32::from_le_bytes(payload[33..37].try_into().ok()?),
                max_term: u64_at(37)?,
                vote: (has_vote == 1).then_some((u64_at(46)?, u64_at(54)?)),
                epoch,
            }))
        }
        _ => None,
    }
}

/// The entries of one metadata file.
#[derive(Clone, Debug, Default)]
pub struct SegmentMetaEntries {
    sealed: BTreeMap<u64, SealedEntry>,
    removed: BTreeSet<u64>,
    /// End of the valid entries; the next entry is written here.
    valid_len: u64,
    high_watermark: u64,
    stale_seals: usize,
}

impl SegmentMetaEntries {
    /// The entry of a sealed segment that GC has not removed.
    #[must_use]
    pub fn sealed(&self, segment_id: u64) -> Option<&SealedEntry> {
        if self.removed.contains(&segment_id) {
            return None;
        }
        self.sealed.get(&segment_id)
    }

    /// Whether GC recorded the removal of this segment.
    #[must_use]
    pub fn is_removed(&self, segment_id: u64) -> bool {
        self.removed.contains(&segment_id)
    }

    /// Sealed segments that GC has not removed, in id order.
    pub fn live(&self) -> impl Iterator<Item = &SealedEntry> {
        self.sealed
            .values()
            .filter(|entry| !self.removed.contains(&entry.segment_id))
    }

    /// Highest segment id any entry names.
    #[must_use]
    pub fn max_segment_id(&self) -> u64 {
        let sealed = self.sealed.keys().next_back().copied().unwrap_or(0);
        sealed
            .max(self.high_watermark)
            .max(self.removed.iter().next_back().copied().unwrap_or(0))
    }

    fn apply(&mut self, entry: Entry) {
        match entry {
            Entry::Sealed(sealed) => {
                self.removed.remove(&sealed.segment_id);
                self.sealed.insert(sealed.segment_id, sealed);
            }
            Entry::Removed(segment_id) => {
                self.removed.insert(segment_id);
            }
        }
    }
}

/// Read the metadata file of one WAL disk's group directory. A missing file
/// has no entries. Reading stops at the first position that is not a valid
/// entry frame of this group.
///
/// # Errors
/// Returns IO error if the file exists and cannot be read.
///
/// # Panics
/// Panics if the file length exceeds `usize`.
pub async fn load_segment_meta(
    backend: &IoBackend,
    group_dir: &Path,
    group_id: PxGroupId,
) -> io::Result<SegmentMetaEntries> {
    #[cfg(unix)]
    if let IoBackend::LocalVolumes(set) = backend {
        let (bytes, high, bindings) = set.metadata(group_dir)?;
        let mut meta = decode_meta(&bytes, group_id);
        if meta.valid_len != bytes.len() as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid committed WAL seal metadata",
            ));
        }
        // Removing the binding commits GC. An older seal stream can still
        // name that segment until compaction. Segment numbers never repeat.
        if meta.max_segment_id() > high {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL seal exceeds allocation high watermark",
            ));
        }
        let total_seals = meta.sealed.len();
        meta.sealed.retain(|id, _| bindings.contains_key(id));
        meta.stale_seals = total_seals - meta.sealed.len();
        if meta.sealed.values().any(|e| {
            e.epoch.map(SegmentEpoch::bits) != Some(u128::from_le_bytes(bindings[&e.segment_id].identity))
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL seal epoch differs from its binding",
            ));
        }
        meta.high_watermark = high;
        return Ok(meta);
    }
    let path = group_dir.join(SEGMENT_META_FILE);
    if !backend.exists(&path).await {
        return Ok(SegmentMetaEntries::default());
    }
    let mut file = backend.open(&path, OpenOptions::read_only()).await?;
    let mut bytes = vec![0; usize::try_from(file.len().await?).expect("metadata file fits memory")];
    file.read_exact_at(&mut bytes, 0).await?;
    Ok(decode_meta(&bytes, group_id))
}

fn decode_meta(bytes: &[u8], group_id: PxGroupId) -> SegmentMetaEntries {
    let mut meta = SegmentMetaEntries::default();
    let id = meta_frame_id(group_id);
    let mut offset = 0;
    while let Ok(length) = frame_length_from_prefix(&bytes[offset..]) {
        let Some(frame) = bytes.get(offset..offset + length) else {
            break;
        };
        let Ok(frame) = parse_frame(frame, id) else {
            break;
        };
        if frame.header.frame_type != FrameType::Wal || frame.header.codec != FrameCodec::None {
            break;
        }
        let Some(entry) = decode_entry(frame.payload) else {
            break;
        };
        meta.apply(entry);
        offset += length;
    }
    meta.valid_len = offset as u64;
    meta
}

/// Write side of one disk's metadata file, owned by that disk's writer.
pub(super) struct SegmentMetaWriter {
    backend: Arc<IoBackend>,
    dir: PathBuf,
    group_id: PxGroupId,
    file: Option<WalFile>,
    meta: SegmentMetaEntries,
    /// Removed segments whose file is known to be gone.
    unlinked: BTreeSet<u64>,
}

impl SegmentMetaWriter {
    /// Open the metadata file for appending after its valid entries, and
    /// finish the removal of segments GC recorded but did not unlink.
    pub(super) async fn open(backend: Arc<IoBackend>, dir: &Path, group_id: PxGroupId) -> io::Result<Self> {
        let meta = load_segment_meta(&backend, dir, group_id).await?;
        let file = match backend.as_ref() {
            #[cfg(unix)]
            IoBackend::LocalVolumes(_) => None,
            _ => {
                let file = backend
                    .open(dir.join(SEGMENT_META_FILE), OpenOptions::create_rw())
                    .await?;
                backend.sync_dir(dir).await?;
                Some(file)
            }
        };
        let mut writer = Self {
            backend,
            dir: dir.to_path_buf(),
            group_id,
            file,
            meta,
            unlinked: BTreeSet::new(),
        };
        let removed: Vec<u64> = writer.meta.removed.iter().copied().collect();
        for segment_id in removed {
            let path = segment_path(&writer.dir, segment_id);
            match writer.backend.unlink(&path).await {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            writer.unlinked.insert(segment_id);
        }
        if writer.meta.stale_seals > writer.meta.live().count() {
            writer.compact_if_possible().await?;
        }
        Ok(writer)
    }

    async fn compact_if_possible(&mut self) -> io::Result<()> {
        match self.rewrite().await {
            #[cfg(unix)]
            Err(e) if self.file.is_none() && crowdb_common::local_disk::allocation_refused(&e) => Ok(()),
            result => result,
        }
    }

    async fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        for entry in entries {
            encode_entry(self.group_id, *entry, &mut bytes);
        }
        match (&mut self.file, self.backend.as_ref()) {
            (Some(file), _) => {
                file.write_at(&bytes, self.meta.valid_len).await?;
                file.fdatasync().await?;
            }
            #[cfg(unix)]
            (None, IoBackend::LocalVolumes(set)) => super::block_backend::blocking_io(|| {
                set.write_meta(&self.dir, self.meta.valid_len, false, &bytes)
            })?,
            _ => return Err(io::Error::other("WAL metadata writer is absent")),
        }
        self.meta.valid_len += bytes.len() as u64;
        for entry in entries {
            self.meta.apply(*entry);
        }
        Ok(())
    }

    /// Record sealed segments. Durable when this returns.
    pub(super) async fn seal(&mut self, sealed: &[SealedEntry]) -> io::Result<()> {
        let mut entries = Vec::with_capacity(sealed.len());
        for &entry in sealed {
            #[cfg(unix)]
            if let IoBackend::LocalVolumes(set) = self.backend.as_ref() {
                match set.file(&segment_path(&self.dir, entry.segment_id), None) {
                    Ok(file) if entry.epoch != Some(file.epoch) || entry.seal_length > file.len() => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "seal does not match local segment binding",
                        ))
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound && entry.seal_length == 0 => continue,
                    Err(e) => return Err(e),
                }
            }
            entries.push(Entry::Sealed(entry));
        }
        self.append(&entries).await
    }

    /// Record that GC is about to unlink these segments. Durable when this
    /// returns; only then may their files be removed.
    pub(super) async fn remove(&mut self, segment_ids: &[u64]) -> io::Result<()> {
        let entries: Vec<Entry> = segment_ids.iter().copied().map(Entry::Removed).collect();
        self.append(&entries).await
    }

    /// The files of these removed segments are gone. Rewrites the file
    /// without their entries once removed segments outnumber the rest.
    pub(super) async fn unlinked(&mut self, segment_ids: &[u64]) -> io::Result<()> {
        #[cfg(unix)]
        if matches!(self.backend.as_ref(), IoBackend::LocalVolumes(_)) {
            for &id in segment_ids {
                self.meta.apply(Entry::Removed(id));
            }
        }
        self.unlinked.extend(
            segment_ids
                .iter()
                .filter(|segment_id| self.meta.removed.contains(segment_id)),
        );
        if self.unlinked.len() + self.meta.stale_seals > self.meta.live().count() {
            self.compact_if_possible().await?;
        }
        Ok(())
    }

    /// Replace the file with one that holds only the entries still needed:
    /// write a temporary file, make it durable, rename it over the file and
    /// make the rename durable before anything is appended to it.
    async fn rewrite(&mut self) -> io::Result<()> {
        let mut kept = SegmentMetaEntries::default();
        let mut bytes = Vec::new();
        for sealed in self.meta.sealed.values() {
            if self.unlinked.contains(&sealed.segment_id) {
                continue;
            }
            for entry in [
                Some(Entry::Sealed(*sealed)),
                self.meta
                    .removed
                    .contains(&sealed.segment_id)
                    .then_some(Entry::Removed(sealed.segment_id)),
            ]
            .into_iter()
            .flatten()
            {
                encode_entry(self.group_id, entry, &mut bytes);
                kept.apply(entry);
            }
        }
        kept.valid_len = bytes.len() as u64;
        kept.high_watermark = self.meta.high_watermark;
        replace_file(&self.backend, &self.dir, self.meta.valid_len, &bytes).await?;
        if self.file.is_some() {
            self.file = Some(
                self.backend
                    .open(self.dir.join(SEGMENT_META_FILE), OpenOptions::read_write())
                    .await?,
            );
        }
        self.meta = kept;
        self.unlinked.clear();
        Ok(())
    }
}

/// Replace the metadata file of `dir` with `bytes`: a temporary file made
/// durable, renamed over the file, and the rename made durable.
async fn replace_file(backend: &IoBackend, dir: &Path, expected_length: u64, bytes: &[u8]) -> io::Result<()> {
    #[cfg(unix)]
    if let IoBackend::LocalVolumes(set) = backend {
        return super::block_backend::blocking_io(|| set.write_meta(dir, expected_length, true, bytes));
    }
    let temporary = dir.join(REWRITE_FILE);
    let mut options = OpenOptions::create_rw();
    options.truncate = true;
    let mut file = backend.open(&temporary, options).await?;
    if !bytes.is_empty() {
        file.write_at(bytes, 0).await?;
    }
    file.fsync().await?;
    backend.rename(&temporary, dir.join(SEGMENT_META_FILE)).await?;
    backend.sync_dir(dir).await
}

/// Replace the metadata file of `dir` with one that holds exactly these
/// sealed entries. No writer of this disk may be running.
pub(super) async fn rebuild_segment_meta(
    backend: &IoBackend,
    dir: &Path,
    group_id: PxGroupId,
    sealed: &[SealedEntry],
) -> io::Result<()> {
    let mut bytes = Vec::new();
    for entry in sealed {
        encode_entry(group_id, Entry::Sealed(*entry), &mut bytes);
    }
    let len = match backend {
        #[cfg(unix)]
        IoBackend::LocalVolumes(set) => set.metadata(dir)?.0.len() as u64,
        _ => 0,
    };
    replace_file(backend, dir, len, &bytes).await
}
