// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL segment file: record append, seal, reader.
//!
//! ## On-disk layout
//!
//! ```text
//! record frame | record frame | ... | bytes that are never read
//! ```
//!
//! A segment has no header or footer of its own. Every record is a write
//! frame whose footer id is the segment's random epoch (see record.rs); the
//! segment id comes from the file name and the group from the directory.
//! A sealed segment's length and epoch are its entry in the segment metadata
//! file (see `segment_meta.rs`); a segment is never written after its seal.
//! Without an entry both are found by scanning the segment (see `scan.rs`).

use std::io;
use std::path::{Path, PathBuf};

use crate::paxos::roles::SlotIndex;
use crate::paxos::PxGroupId;

use super::record::{
    parse_segment_frame, RecordError, SegmentEpoch, WALRecord, MIN_RECORD_SIZE, RECORD_LENGTH_PREFIX_BYTES,
};
use crowdb_protocol::frame::{
    frame_length_from_prefix, FrameExtension, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES,
    FRAME_HEADER_PREFIX_BYTES, FRAME_MAGIC,
};

use super::segment_meta::SealedEntry;
use super::{IoBackend, OpenOptions, WalFile};

mod read_buffer;

/// Write-side handle to one WAL segment file.
pub struct WalSegment {
    file: WalFile,
    path: PathBuf,
    pub segment_id: u64,
    #[allow(dead_code)]
    pub group_id: PxGroupId,
    epoch: SegmentEpoch,
    /// Current write offset (bytes from file start).
    write_offset: u64,
    pub min_slot: SlotIndex,
    pub max_slot: SlotIndex,
    pub record_count: u32,
    pub(super) max_term: u64,
    pub(super) vote_term: Option<u64>,
    /// Node of the latest vote for `vote_term`.
    pub(super) voted_for: u64,
    sealed: bool,
}

impl WalSegment {
    /// Create a new, empty segment file with a new random epoch.
    ///
    /// # Errors
    /// Returns IO error if the file cannot be created or no entropy is available.
    pub async fn create(
        backend: &IoBackend,
        dir: &Path,
        segment_id: u64,
        group_id: PxGroupId,
    ) -> io::Result<Self> {
        let epoch = SegmentEpoch::generate()?;
        let filename = format!("seg-{segment_id:07}.ck");
        let path = dir.join(filename);
        backend.create_dir_all(dir).await?;
        let file = backend.new_segment(&path, epoch).await?;
        // The file's directory entry must survive a power loss before any
        // record in it is acknowledged.
        backend.sync_dir(dir).await?;

        Ok(Self {
            file,
            path,
            segment_id,
            group_id,
            epoch,
            write_offset: 0,
            min_slot: u64::MAX,
            max_slot: 0,
            record_count: 0,
            max_term: 0,
            vote_term: None,
            voted_for: 0,
            sealed: false,
        })
    }

    pub(super) fn reserve_batch(&mut self, end: u64) -> io::Result<()> {
        self.file.reserve_batch(end)
    }

    /// Epoch carried by every frame of this segment.
    #[must_use]
    pub fn epoch(&self) -> SegmentEpoch {
        self.epoch
    }

    /// Count a vote record: the latest vote for the highest vote term wins.
    pub(super) fn note_vote(&mut self, term: u64, voted_for: u64) {
        if self.vote_term.map_or(true, |current| term >= current) {
            self.vote_term = Some(term);
            self.voted_for = voted_for;
        }
    }

    /// What the segment metadata file records when this segment is sealed.
    #[must_use]
    pub(super) fn sealed_entry(&self) -> SealedEntry {
        SealedEntry {
            segment_id: self.segment_id,
            seal_length: self.write_offset,
            min_slot: if self.max_slot == 0 { 0 } else { self.min_slot },
            max_slot: self.max_slot,
            record_count: self.record_count,
            max_term: self.max_term,
            vote: self.vote_term.map(|term| (term, self.voted_for)),
            epoch: Some(self.epoch),
        }
    }

    /// Append a record to this segment. Returns the file offset of the record.
    ///
    /// Does **not** durably flush — that is the flush worker's job (W5).
    ///
    /// # Panics
    /// Panics if called on a sealed segment.
    ///
    /// # Errors
    /// Returns IO error if the write fails.
    pub async fn append(&mut self, record: &WALRecord) -> io::Result<u64> {
        assert!(!self.sealed, "append to sealed segment");
        let offset = self.write_offset;
        let encoded = record.encode_at(self.epoch, offset);
        self.file.write_at(&encoded, offset).await?;
        self.write_offset += encoded.len() as u64;

        if record.slot != 0 {
            if record.slot < self.min_slot {
                self.min_slot = record.slot;
            }
            if record.slot > self.max_slot {
                self.max_slot = record.slot;
            }
        }
        self.record_count += 1;
        self.max_term = self.max_term.max(record.term);
        if record.record_type == super::record::RecordType::VoteGranted {
            self.note_vote(record.term, record.voted_for_id().unwrap_or(0));
        }
        Ok(offset)
    }

    /// Seal the segment: make its records durable and mark it immutable.
    /// Nothing is written to the segment; the caller records its seal length
    /// in the segment metadata file.
    ///
    /// # Errors
    /// Returns IO error if the durable flush fails.
    pub async fn seal(&mut self) -> io::Result<()> {
        if self.sealed {
            return Ok(());
        }
        self.file.fdatasync().await?;
        self.sealed = true;
        Ok(())
    }

    /// Leave this segment after a failed write. It ends at `len`, what it
    /// held before that write, and takes no more; the bytes of the failed
    /// write stay in the file, past the seal length the caller records.
    pub(super) fn abandon(&mut self, len: u64) {
        self.write_offset = len;
        self.sealed = true;
    }

    /// Current logical file length (write offset).
    #[must_use]
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> u64 {
        self.write_offset
    }

    /// Whether this segment has reached the given size threshold.
    #[must_use]
    pub(super) fn is_full(&self, threshold: u64) -> bool {
        self.write_offset >= threshold
    }

    #[must_use]
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Expose the file handle for durable flush operations.
    #[allow(dead_code)]
    pub(super) fn file_mut(&mut self) -> &mut WalFile {
        &mut self.file
    }

    /// Expose the file handle for durable flush operations.
    pub fn file(&self) -> &WalFile {
        &self.file
    }

    /// Write raw bytes at the given offset and advance `write_offset`.
    /// Does NOT flush — caller must call `fdatasync`.
    ///
    /// # Panics
    /// Panics if called on a sealed segment.
    ///
    /// # Errors
    /// Returns IO error if the write fails.
    #[allow(dead_code)]
    pub(super) async fn write_raw(&mut self, data: &[u8], offset: u64) -> io::Result<()> {
        assert!(!self.sealed, "write_raw to sealed segment");
        self.file.write_at(data, offset).await?;
        self.write_offset = offset + data.len() as u64;
        Ok(())
    }

    /// Write multiple non-contiguous buffers at the current `write_offset` in a
    /// single vectored write and advance `write_offset`. Does NOT flush — caller
    /// must call `fdatasync`.
    ///
    /// # Panics
    /// Panics if called on a sealed segment.
    ///
    /// # Errors
    /// Returns IO error if the write fails.
    pub(super) async fn write_raw_vectored(&mut self, bufs: &[std::io::IoSlice<'_>]) -> io::Result<()> {
        assert!(!self.sealed, "write_raw_vectored to sealed segment");
        let offset = self.write_offset;
        let written = self.file.write_vectored_at(bufs, offset).await?;
        self.write_offset += written as u64;
        Ok(())
    }

    /// Durably flush the segment file (fdatasync).
    ///
    /// # Errors
    /// Returns IO error if the sync fails.
    pub async fn fdatasync(&self) -> io::Result<()> {
        self.file.fdatasync().await
    }

    /// Explicit durable flush for shutdown/close. Calls `fsync` (real
    /// `sync_all`) — use this when a final flush is needed before
    /// dropping the segment.
    ///
    /// # Errors
    /// Returns IO error if the sync fails.
    pub async fn flush(&self) -> io::Result<()> {
        self.file.flush().await
    }
}

/// The frames found at a position that does not start a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FramesAt {
    /// No valid frame of this segment starts there.
    None,
    /// The leading frames of a record whose later frames are absent, ending
    /// at the given offset. A write that was cut short leaves this.
    IncompleteGroup(u64),
    /// Valid frames of this segment that are not a record, ending at the
    /// given offset.
    NotRecord(u64),
}

/// Open an existing segment and read its records and frames.
pub struct SegmentReader {
    file: WalFile,
    path: PathBuf,
    pub segment_id: u64,
    pub group_id: PxGroupId,
    /// Epoch its frames must carry; taken from the first valid frame when
    /// the caller did not give one.
    epoch: Option<SegmentEpoch>,
    /// Read cursor within the file.
    offset: u64,
    /// End of the bytes that may hold records: the file size, or the seal
    /// length once [`limit`](Self::limit) is set.
    file_len: u64,
    buffer: read_buffer::SegmentReadBuffer,
}

impl SegmentReader {
    /// Open an existing segment file of `group_id`. The segment id comes
    /// from the file name.
    ///
    /// # Errors
    /// Returns IO error if the file cannot be opened or is not named as a segment.
    pub async fn open(backend: &IoBackend, path: &Path, group_id: PxGroupId) -> io::Result<Self> {
        let segment_id = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(parse_segment_filename)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("not a segment file: {}", path.display()),
                )
            })?;
        let mut file = backend.open(path, OpenOptions::read_only()).await?;
        let epoch = match &file.inner {
            #[cfg(unix)]
            super::WalFileInner::Local(f) => Some(f.epoch),
            _ => None,
        };
        let file_len = file.len().await?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            segment_id,
            group_id,
            epoch,
            offset: 0,
            file_len,
            buffer: read_buffer::SegmentReadBuffer::default(),
        })
    }

    /// Read cursor: the end of the last record read, or where
    /// [`seek`](Self::seek) put it.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// End of the bytes this reader reads.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.file_len
    }

    /// Epoch of the segment's frames, once known.
    #[must_use]
    pub fn epoch(&self) -> Option<SegmentEpoch> {
        self.epoch
    }

    /// Accept only frames of `epoch`.
    pub fn expect_epoch(&mut self, epoch: SegmentEpoch) {
        self.epoch = Some(epoch);
    }

    /// Continue reading at `offset`.
    pub fn seek(&mut self, offset: u64) {
        self.offset = offset;
    }

    /// Read records only below `seal_length`. Bytes after it are never read.
    ///
    /// # Errors
    /// Returns an error when the file is shorter than its seal length.
    pub fn limit(&mut self, seal_length: u64) -> io::Result<()> {
        if seal_length > self.file_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "segment {} is {} bytes, shorter than its seal length {seal_length}",
                    self.path.display(),
                    self.file_len
                ),
            ));
        }
        self.file_len = seal_length;
        Ok(())
    }

    /// Read the next record. Returns `None` at the end of the readable bytes.
    /// Returns `Err` with `RecordError` details at a position that is not a
    /// valid record of this segment; what the bytes there are, zero or not,
    /// makes no difference. The cursor stays at that position.
    ///
    /// # Panics
    /// Panics if the record size exceeds `usize`.
    ///
    /// # Errors
    /// Returns `RecordError` if the record is corrupted or truncated.
    pub async fn next_record(&mut self) -> Result<Option<(WALRecord, u64)>, (RecordError, u64)> {
        if self.offset >= self.file_len {
            return Ok(None);
        }
        let remaining = self.file_len - self.offset;
        let record_offset = self.offset;
        let prefix_len =
            usize::try_from(remaining.min(RECORD_LENGTH_PREFIX_BYTES as u64)).expect("bounded prefix");
        let prefix = self
            .buffer
            .read(&mut self.file, self.file_len, self.offset, prefix_len)
            .await
            .map_err(|error| (RecordError::Io(error.kind()), self.offset))?;
        if remaining < MIN_RECORD_SIZE as u64 {
            return Err((RecordError::Truncated, self.offset));
        }
        let total = WALRecord::encoded_len(&prefix).map_err(|error| (error, self.offset))?;
        if total > remaining {
            return Err((RecordError::Truncated, self.offset));
        }

        let buf = self
            .buffer
            .read(
                &mut self.file,
                self.file_len,
                self.offset,
                usize::try_from(total).expect("record size exceeds usize"),
            )
            .await
            .map_err(|error| (RecordError::Io(error.kind()), self.offset))?;

        let epoch = if let Some(epoch) = self.epoch {
            epoch
        } else {
            let (_, epoch) = parse_segment_frame(&buf, None).map_err(|error| (error, self.offset))?;
            self.epoch = Some(epoch);
            epoch
        };
        match WALRecord::decode(&buf, self.group_id, epoch, record_offset) {
            Ok((record, consumed)) => {
                self.offset += consumed as u64;
                Ok(Some((record, record_offset)))
            }
            Err(e) => Err((e, self.offset)),
        }
    }

    /// The valid frame of this segment that starts at `offset`: its
    /// extension and length. `None` when the bytes there are not one.
    async fn frame_at(&mut self, offset: u64) -> io::Result<Option<(FrameExtension, u64)>> {
        let Some(remaining) = self.file_len.checked_sub(offset) else {
            return Ok(None);
        };
        if remaining < (FRAME_HEADER_BYTES + FRAME_FOOTER_BYTES) as u64 {
            return Ok(None);
        }
        let prefix = self
            .buffer
            .read(&mut self.file, self.file_len, offset, FRAME_HEADER_PREFIX_BYTES)
            .await?;
        let Ok(length) = frame_length_from_prefix(&prefix) else {
            return Ok(None);
        };
        if length as u64 > remaining {
            return Ok(None);
        }
        let bytes = self
            .buffer
            .read(&mut self.file, self.file_len, offset, length)
            .await?;
        let Ok((frame, epoch)) = parse_segment_frame(&bytes, self.epoch) else {
            return Ok(None);
        };
        self.epoch = Some(epoch);
        Ok(Some((frame.header.extension, length as u64)))
    }

    /// What the frames at `offset` are, given that no record starts there.
    ///
    /// # Errors
    /// Returns IO error if the segment cannot be read.
    pub(super) async fn frames_at(&mut self, offset: u64) -> io::Result<FramesAt> {
        let Some((extension, length)) = self.frame_at(offset).await? else {
            return Ok(FramesAt::None);
        };
        let mut end = offset + length;
        let FrameExtension::First { frame_count, .. } = extension else {
            return Ok(FramesAt::NotRecord(end));
        };
        for ordinal in 1..frame_count {
            let expected = FrameExtension::Continuation {
                first_offset: offset,
                ordinal,
            };
            match self.frame_at(end).await? {
                Some((extension, length)) if extension == expected => end += length,
                _ => return Ok(FramesAt::IncompleteGroup(end)),
            }
        }
        Ok(FramesAt::NotRecord(end))
    }

    /// Offset of the first valid frame of this segment at or after `from`.
    /// Every byte position is tried: a frame after damaged bytes does not
    /// start where the bytes before it say it should.
    ///
    /// # Errors
    /// Returns IO error if the segment cannot be read.
    ///
    /// # Panics
    /// Panics if a read window does not fit `usize`.
    pub(super) async fn find_frame(&mut self, from: u64) -> io::Result<Option<u64>> {
        let mut position = from;
        while position < self.file_len {
            let length = usize::try_from((self.file_len - position).min(read_buffer::READ_AHEAD as u64))
                .expect("bounded window");
            let window = self
                .buffer
                .read(&mut self.file, self.file_len, position, length)
                .await?;
            let mut searched = 0;
            while let Some(found) = window[searched..]
                .windows(FRAME_MAGIC.len())
                .position(|bytes| bytes == FRAME_MAGIC)
            {
                let offset = position + (searched + found) as u64;
                if self.frame_at(offset).await?.is_some() {
                    return Ok(Some(offset));
                }
                searched += found + 1;
            }
            if length as u64 == self.file_len - position {
                break;
            }
            // The last byte of this window may start a magic.
            position += (length - 1) as u64;
        }
        Ok(None)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Parse a segment filename to extract the `segment_id`.
/// Expected format: `seg-NNNNNNN.ck`
#[must_use]
pub(crate) fn parse_segment_filename(name: &str) -> Option<u64> {
    let name = name.strip_prefix("seg-")?.strip_suffix(".ck")?;
    name.parse().ok()
}
