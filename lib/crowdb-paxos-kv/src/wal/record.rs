// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL record codec: every record is one write frame.
//!
//! ## On-disk byte layout
//!
//! ```text
//! write frame header   type = Wal, codec none, clear_bytes = 33
//! payload  clear part  kind u8 | term u64 | slot u64 | ballot round u64 | ballot leader u64
//!          body        record payload
//! write frame footer   crc32c | id = local {0xFF | segment epoch} | write time
//! ```
//!
//! The CRC covers the header and the payload. The id and the write time are
//! filled when the record is placed in a segment, so every replica that
//! journals the same proposal writes the same header, payload and CRC.
//!
//! A record whose clear part and payload exceed one frame is a group of
//! frames that all carry a frame extension. The first frame holds the total
//! length, the frame count and the clear part; each continuation holds the
//! segment offset of the first frame and its ordinal. The record exists only
//! when the whole group is present.

use bytes::{Bytes, BytesMut};
use crowdb_common::ec_isal::{crc32c_combine, crc32c_update};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{
    frame_length_from_prefix, parse_frame, parse_header, set_frame_write_time, write_frame_header,
    FrameCodec, FrameError, FrameExtension, FrameHeader, FrameLayout, FrameType, ParsedFrame,
    FRAME_EXTENDED_HEADER_BYTES, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES, FRAME_HEADER_PREFIX_BYTES,
    LOCAL_FRAME_ID_TYPE, MAX_FRAME_EXTENDED_PAYLOAD_BYTES, MAX_FRAME_PAYLOAD_BYTES,
};

use crate::paxos::roles::{ProposalPayload, PxBallot, PxLogEntry, SlotIndex};
use crate::paxos::{PxGroupId, PxTerm};

/// Record fields stored as the frame's clear part.
pub const RECORD_CLEAR_BYTES: usize = 1 + 8 + 8 + 8 + 8;

/// Smallest encoded record: one frame with an empty payload.
pub const MIN_RECORD_SIZE: usize = FRAME_HEADER_BYTES + RECORD_CLEAR_BYTES + FRAME_FOOTER_BYTES;

/// Largest payload a record can carry in one frame.
pub const MAX_SINGLE_FRAME_PAYLOAD: usize = MAX_FRAME_PAYLOAD_BYTES - RECORD_CLEAR_BYTES;

const SINGLE_PREFIX_BYTES: usize = FRAME_HEADER_BYTES + RECORD_CLEAR_BYTES;
const GROUP_HEAD_BYTES: usize = FRAME_EXTENDED_HEADER_BYTES + RECORD_CLEAR_BYTES;

const EPOCH_BITS: u32 = 120;

/// Random identity of one segment. Every frame of the segment carries it in
/// its footer id, so bytes that only look like a frame of this group and
/// segment number are not read as its records.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SegmentEpoch(u128);

// The halves of an epoch are taken apart and put together on purpose.
#[allow(clippy::cast_possible_truncation)]
impl SegmentEpoch {
    /// An epoch from its 120 bits. Zero stands for "no epoch", and the low
    /// 64 bits `u64::MAX` belong to the id of segment metadata entries.
    #[must_use]
    pub const fn from_bits(bits: u128) -> Option<Self> {
        if bits == 0 || bits >> EPOCH_BITS != 0 || bits as u64 == u64::MAX {
            return None;
        }
        Some(Self(bits))
    }

    /// A new random epoch.
    ///
    /// # Errors
    /// Returns an error when the system has no entropy to give.
    pub fn generate() -> std::io::Result<Self> {
        loop {
            let mut bytes = [0; 16];
            getrandom::getrandom(&mut bytes[..15])
                .map_err(|error| std::io::Error::other(format!("no entropy for a segment epoch: {error}")))?;
            if let Some(epoch) = Self::from_bits(u128::from_le_bytes(bytes)) {
                return Ok(epoch);
            }
        }
    }

    #[must_use]
    pub const fn bits(self) -> u128 {
        self.0
    }

    /// Footer id of every frame in the segment.
    #[must_use]
    pub const fn frame_id(self) -> ChunkId {
        ChunkId {
            high: ((LOCAL_FRAME_ID_TYPE as u64) << 56) | (self.0 >> 64) as u64,
            low: self.0 as u64,
        }
    }

    /// The epoch a footer id names; `None` when it is not a segment frame id.
    #[must_use]
    pub const fn from_frame_id(id: ChunkId) -> Option<Self> {
        if (id.high >> 56) as u8 != LOCAL_FRAME_ID_TYPE {
            return None;
        }
        Self::from_bits((((id.high & ((1 << 56) - 1)) as u128) << 64) | id.low as u128)
    }
}

/// Footer id of every frame in the segment of `epoch`.
#[must_use]
pub const fn segment_frame_id(epoch: SegmentEpoch) -> ChunkId {
    epoch.frame_id()
}

/// Validate the frame that starts `data` as a frame of a segment: its
/// header, CRC and id. With `epoch` the id must be that epoch; without it
/// any segment epoch is taken, and returned.
///
/// # Errors
/// Returns `RecordError` when the bytes are not such a frame.
///
/// # Panics
/// Never: the footer is checked to be present before its id is read.
pub fn parse_segment_frame(
    data: &[u8],
    epoch: Option<SegmentEpoch>,
) -> Result<(ParsedFrame<'_>, SegmentEpoch), RecordError> {
    let length = frame_length_from_prefix(data)?;
    let footer = data
        .get(length - FRAME_FOOTER_BYTES..length)
        .ok_or(RecordError::Truncated)?;
    let found = SegmentEpoch::from_frame_id(ChunkId {
        high: u64::from_be_bytes(footer[4..12].try_into().expect("eight bytes")),
        low: u64::from_be_bytes(footer[12..20].try_into().expect("eight bytes")),
    })
    .filter(|found| epoch.map_or(true, |expected| expected == *found))
    .ok_or(RecordError::Frame(FrameError::ChunkIdMismatch))?;
    let frame = parse_frame(data, found.frame_id())?;
    if !is_record_frame(&frame) {
        return Err(RecordError::BadLayout);
    }
    Ok((frame, found))
}

/// Discriminant for [`RecordType`]. Stable; append-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordType {
    Promised = 0,
    Accepted = 1,
    VoteGranted = 2,
}

impl RecordType {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Promised),
            1 => Some(Self::Accepted),
            2 => Some(Self::VoteGranted),
            _ => None,
        }
    }
}

/// Typed decode error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordError {
    /// The bytes end before the record does.
    Truncated,
    /// A frame of the record fails write frame validation, including its CRC and id.
    Frame(FrameError),
    /// The frames are valid but do not form one WAL record.
    BadLayout,
    BadRecordType(u8),
    /// The bytes could not be read. This says nothing about where records end.
    Io(std::io::ErrorKind),
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "truncated record"),
            Self::Frame(error) => write!(f, "invalid record frame: {error}"),
            Self::BadLayout => write!(f, "frames do not form a WAL record"),
            Self::BadRecordType(t) => write!(f, "bad record type: {t}"),
            Self::Io(kind) => write!(f, "read failed: {kind}"),
        }
    }
}

impl std::error::Error for RecordError {}

impl From<FrameError> for RecordError {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Incomplete { .. } => Self::Truncated,
            other => Self::Frame(other),
        }
    }
}

/// One WAL record (in-memory representation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WALRecord {
    pub record_type: RecordType,
    pub group_id: PxGroupId,
    pub term: PxTerm,
    pub slot: SlotIndex,
    pub ballot: PxBallot,
    pub payload: ProposalPayload,
}

/// One frame of a record that spans several frames.
#[derive(Clone, Debug)]
struct GroupFrame {
    head: [u8; GROUP_HEAD_BYTES],
    head_len: usize,
    payload_len: usize,
    /// CRC of this frame's payload bytes alone; the header of a continuation
    /// changes when the record is placed.
    payload_crc: u32,
    footer: [u8; FRAME_FOOTER_BYTES],
}

#[derive(Clone, Debug)]
enum Frames {
    Single {
        prefix: [u8; SINGLE_PREFIX_BYTES],
        footer: [u8; FRAME_FOOTER_BYTES],
    },
    Group(Vec<GroupFrame>),
}

/// Zero-copy write frames for a single WAL record.
///
/// The fixed-size header pieces are stored inline; the payload retains its immutable owners
/// without copying. [`Self::place`] must run before the frames are written.
#[derive(Clone, Debug)]
pub struct RecordFrame {
    frames: Frames,
    payload: ProposalPayload,
}

impl RecordFrame {
    /// Upper bound of the slices [`Self::append_io_slices`] adds.
    pub(crate) fn io_slice_count(&self) -> usize {
        match &self.frames {
            Frames::Single { .. } => 2 + self.payload.part_count(),
            Frames::Group(frames) => 3 * frames.len() + self.payload.part_count(),
        }
    }

    /// Total on-disk size of the record: every frame's header, payload and footer.
    #[must_use]
    pub fn total_len(&self) -> usize {
        match &self.frames {
            Frames::Single { prefix, footer } => prefix.len() + self.payload.len() + footer.len(),
            Frames::Group(frames) => frames
                .iter()
                .map(|frame| frame.head_len + frame.payload_len + FRAME_FOOTER_BYTES)
                .sum(),
        }
    }

    /// Bind the record to the segment and offset it is written at, at the
    /// writer's time. The CRC covers neither the id nor the time; only a
    /// continuation header names the offset.
    pub fn place(&mut self, epoch: SegmentEpoch, offset: u64, write_time_debug_ms: u64) {
        let id = segment_frame_id(epoch);
        match &mut self.frames {
            Frames::Single { footer, .. } => set_footer(footer, id, write_time_debug_ms),
            Frames::Group(frames) => {
                for (ordinal, frame) in frames.iter_mut().enumerate() {
                    if ordinal != 0 {
                        frame.head[FRAME_HEADER_BYTES..FRAME_HEADER_BYTES + 8]
                            .copy_from_slice(&offset.to_le_bytes());
                        let crc = crc32c_combine(
                            crc32c_update(0, &frame.head[..frame.head_len]),
                            frame.payload_crc,
                            frame.payload_len as u64,
                        );
                        frame.footer[..4].copy_from_slice(&crc.to_le_bytes());
                    }
                    set_footer(&mut frame.footer, id, write_time_debug_ms);
                }
            }
        }
    }

    /// Append this record's slices to `slices` so the whole batch can be written
    /// with a single vectored write.
    ///
    /// # Panics
    /// Panics if the payload is shorter than the frames encoded from it.
    pub fn append_io_slices<'a>(&'a self, slices: &mut Vec<std::io::IoSlice<'a>>) {
        match &self.frames {
            Frames::Single { prefix, footer } => {
                slices.push(std::io::IoSlice::new(prefix));
                slices.extend(self.payload.parts().map(std::io::IoSlice::new));
                slices.push(std::io::IoSlice::new(footer));
            }
            Frames::Group(frames) => {
                let mut parts = self.payload.parts();
                let mut part: &'a [u8] = &[];
                for frame in frames {
                    slices.push(std::io::IoSlice::new(&frame.head[..frame.head_len]));
                    let mut remaining = frame.payload_len;
                    while remaining != 0 {
                        if part.is_empty() {
                            part = parts.next().expect("record payload covers its frames");
                            continue;
                        }
                        let (now, later) = part.split_at(remaining.min(part.len()));
                        slices.push(std::io::IoSlice::new(now));
                        remaining -= now.len();
                        part = later;
                    }
                    slices.push(std::io::IoSlice::new(&frame.footer));
                }
            }
        }
    }
}

/// The parts of a footer no CRC covers: the owner id and the writer's time.
fn set_footer(footer: &mut [u8; FRAME_FOOTER_BYTES], id: ChunkId, write_time_debug_ms: u64) {
    footer[4..12].copy_from_slice(&id.high.to_be_bytes());
    footer[12..20].copy_from_slice(&id.low.to_be_bytes());
    set_frame_write_time(write_time_debug_ms, footer).expect("a footer has the footer's length");
}

/// The wall clock a writer stamps its frames with; debug information only.
pub(crate) fn write_time_debug_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

impl WALRecord {
    fn clear_part(&self) -> [u8; RECORD_CLEAR_BYTES] {
        let mut clear = [0; RECORD_CLEAR_BYTES];
        clear[0] = self.record_type as u8;
        clear[1..9].copy_from_slice(&self.term.to_le_bytes());
        clear[9..17].copy_from_slice(&self.slot.to_le_bytes());
        clear[17..25].copy_from_slice(&self.ballot.round.to_le_bytes());
        clear[25..33].copy_from_slice(&self.ballot.leader_id.to_le_bytes());
        clear
    }

    /// Zero-copy write frames. Holds the fixed-size pieces and borrows the
    /// payload via `Bytes`. The payload is not copied; cloning the frame only
    /// bumps the ref-count.
    ///
    /// # Panics
    /// Panics if the payload needs more than `u32::MAX` frames.
    #[must_use]
    pub fn encode_frame(&self) -> RecordFrame {
        let payload_len = self.payload.len();
        let clear = self.clear_part();
        let header = |extension, stored: usize, clear_bytes: usize| FrameHeader {
            frame_type: FrameType::Wal,
            extension,
            codec: FrameCodec::None,
            stored_bytes: u16::try_from(stored).expect("frame payload fits one frame"),
            clear_bytes: u16::try_from(clear_bytes).expect("clear part fits one frame"),
            padding_length: 0,
            raw_bytes: u16::try_from(stored - clear_bytes).expect("frame payload fits one frame"),
        };
        if payload_len <= MAX_SINGLE_FRAME_PAYLOAD {
            let mut prefix = [0; SINGLE_PREFIX_BYTES];
            write_frame_header(
                &header(
                    FrameExtension::None,
                    RECORD_CLEAR_BYTES + payload_len,
                    RECORD_CLEAR_BYTES,
                ),
                &mut prefix[..FRAME_HEADER_BYTES],
            )
            .expect("record header is a valid write frame header");
            prefix[FRAME_HEADER_BYTES..].copy_from_slice(&clear);
            let crc = self
                .payload
                .parts()
                .fold(crc32c_update(0, &prefix), crc32c_update);
            let mut footer = [0; FRAME_FOOTER_BYTES];
            footer[..4].copy_from_slice(&crc.to_le_bytes());
            return RecordFrame {
                frames: Frames::Single { prefix, footer },
                payload: self.payload.clone(),
            };
        }

        let total = RECORD_CLEAR_BYTES + payload_len;
        let count = total.div_ceil(MAX_FRAME_EXTENDED_PAYLOAD_BYTES);
        let mut frames = Vec::with_capacity(count);
        let mut parts = self.payload.parts();
        let mut part: &[u8] = &[];
        for ordinal in 0..count {
            let stored =
                MAX_FRAME_EXTENDED_PAYLOAD_BYTES.min(total - ordinal * MAX_FRAME_EXTENDED_PAYLOAD_BYTES);
            let clear_bytes = if ordinal == 0 { RECORD_CLEAR_BYTES } else { 0 };
            let extension = if ordinal == 0 {
                FrameExtension::First {
                    total_bytes: total as u64,
                    frame_count: u32::try_from(count).expect("record frame count fits u32"),
                }
            } else {
                FrameExtension::Continuation {
                    first_offset: 0,
                    ordinal: u32::try_from(ordinal).expect("record frame count fits u32"),
                }
            };
            let mut head = [0; GROUP_HEAD_BYTES];
            let head_len = FRAME_EXTENDED_HEADER_BYTES + clear_bytes;
            write_frame_header(
                &header(extension, stored, clear_bytes),
                &mut head[..FRAME_EXTENDED_HEADER_BYTES],
            )
            .expect("record header is a valid write frame header");
            head[FRAME_EXTENDED_HEADER_BYTES..head_len].copy_from_slice(&clear[..clear_bytes]);
            let payload_len = stored - clear_bytes;
            let mut payload_crc = 0;
            let mut remaining = payload_len;
            while remaining != 0 {
                if part.is_empty() {
                    part = parts.next().expect("record payload covers its frames");
                    continue;
                }
                let (now, later) = part.split_at(remaining.min(part.len()));
                payload_crc = crc32c_update(payload_crc, now);
                remaining -= now.len();
                part = later;
            }
            let crc = crc32c_combine(
                crc32c_update(0, &head[..head_len]),
                payload_crc,
                payload_len as u64,
            );
            let mut footer = [0; FRAME_FOOTER_BYTES];
            footer[..4].copy_from_slice(&crc.to_le_bytes());
            frames.push(GroupFrame {
                head,
                head_len,
                payload_len,
                payload_crc,
                footer,
            });
        }
        RecordFrame {
            frames: Frames::Group(frames),
            payload: self.payload.clone(),
        }
    }

    /// Encode to the on-disk bytes of a record written at `offset` of the
    /// segment of `epoch`.
    ///
    /// This is kept for tests and cold callers. The hot path uses
    /// [`Self::encode_frame`] to avoid copying the payload.
    #[must_use]
    pub fn encode_at(&self, epoch: SegmentEpoch, offset: u64) -> Vec<u8> {
        let mut frame = self.encode_frame();
        frame.place(epoch, offset, write_time_debug_ms());
        let mut slices = Vec::with_capacity(frame.io_slice_count());
        frame.append_io_slices(&mut slices);
        let mut buf = Vec::with_capacity(frame.total_len());
        for slice in &slices {
            buf.extend_from_slice(slice);
        }
        buf
    }

    /// Bytes of the record that starts with `data`, from its first header.
    /// `data` needs the first frame's header: 23 bytes cover every case.
    ///
    /// # Errors
    /// Returns `RecordError` if the bytes cannot start a record.
    pub fn encoded_len(data: &[u8]) -> Result<u64, RecordError> {
        let first = frame_length_from_prefix(data)?;
        if data[3] == 0 {
            return Ok(first as u64);
        }
        match parse_header(data)?.extension {
            FrameExtension::First { total_bytes, .. } => {
                Ok(FrameLayout::Extended.physical_length(total_bytes)?)
            }
            _ => Err(RecordError::BadLayout),
        }
    }

    /// Decode one record of `group_id` from `data`, which was read at
    /// `offset` of the segment of `epoch`. Returns `(record, bytes_consumed)`.
    ///
    /// # Errors
    /// Returns `RecordError` if the data is truncated, a frame fails its
    /// header, CRC or id check, or the frames do not form one record.
    ///
    /// # Panics
    /// Never: the clear part is checked to hold every fixed field first.
    pub fn decode(
        data: &[u8],
        group_id: PxGroupId,
        epoch: SegmentEpoch,
        offset: u64,
    ) -> Result<(Self, usize), RecordError> {
        let id = segment_frame_id(epoch);
        let first = parse_frame(data, id)?;
        if !is_record_frame(&first) || usize::from(first.header.clear_bytes) != RECORD_CLEAR_BYTES {
            return Err(RecordError::BadLayout);
        }
        let clear = first.clear_part();
        let record_type = RecordType::from_u8(clear[0]).ok_or(RecordError::BadRecordType(clear[0]))?;
        let field =
            |start: usize| u64::from_le_bytes(clear[start..start + 8].try_into().expect("eight bytes"));
        let (payload, consumed) = match first.header.extension {
            FrameExtension::None => (Bytes::copy_from_slice(first.stored_body()), first.physical_length),
            FrameExtension::First {
                total_bytes,
                frame_count,
            } => {
                // A record that fits one frame is never written as a group.
                let total = usize::try_from(total_bytes).map_err(|_| RecordError::BadLayout)?;
                if total <= MAX_FRAME_PAYLOAD_BYTES
                    || frame_count as usize != total.div_ceil(MAX_FRAME_EXTENDED_PAYLOAD_BYTES)
                    || first.payload.len() != MAX_FRAME_EXTENDED_PAYLOAD_BYTES
                {
                    return Err(RecordError::BadLayout);
                }
                let mut payload = BytesMut::with_capacity(total - RECORD_CLEAR_BYTES);
                payload.extend_from_slice(first.stored_body());
                let mut cursor = first.physical_length;
                for ordinal in 1..frame_count {
                    let frame = parse_frame(data.get(cursor..).ok_or(RecordError::Truncated)?, id)?;
                    let expected = MAX_FRAME_EXTENDED_PAYLOAD_BYTES
                        .min(total - ordinal as usize * MAX_FRAME_EXTENDED_PAYLOAD_BYTES);
                    if !is_record_frame(&frame)
                        || frame.header.clear_bytes != 0
                        || frame.payload.len() != expected
                        || frame.header.extension
                            != (FrameExtension::Continuation {
                                first_offset: offset,
                                ordinal,
                            })
                    {
                        return Err(RecordError::BadLayout);
                    }
                    payload.extend_from_slice(frame.payload);
                    cursor += frame.physical_length;
                }
                (payload.freeze(), cursor)
            }
            FrameExtension::Continuation { .. } => return Err(RecordError::BadLayout),
        };

        Ok((
            Self {
                record_type,
                group_id,
                term: field(1),
                slot: field(9),
                ballot: PxBallot::new(field(17), field(25)),
                payload: payload.into(),
            },
            consumed,
        ))
    }

    // ── Accepted payload helpers ───────────────────────────

    /// Encode a [`PxLogEntry`] into a `WALRecord` with `RecordType::Accepted`.
    #[must_use]
    pub fn from_accepted(group_id: PxGroupId, entry: &PxLogEntry) -> Self {
        Self {
            record_type: RecordType::Accepted,
            group_id,
            term: entry.term,
            slot: entry.slot,
            ballot: entry.ballot,
            payload: entry.payload.clone(),
        }
    }

    /// Encode a `Promised` record (no payload).
    #[must_use]
    pub fn from_promised(group_id: PxGroupId, term: PxTerm, slot: SlotIndex, ballot: PxBallot) -> Self {
        Self {
            record_type: RecordType::Promised,
            group_id,
            term,
            slot,
            ballot,
            payload: Bytes::new().into(),
        }
    }

    /// Encode a `VoteGranted` record. Payload carries `voted_for_id`.
    #[must_use]
    pub fn from_vote_granted(group_id: PxGroupId, term: PxTerm, voted_for_id: u64) -> Self {
        Self {
            record_type: RecordType::VoteGranted,
            group_id,
            term,
            slot: 0,
            ballot: PxBallot::new(0, 0),
            payload: Bytes::copy_from_slice(&voted_for_id.to_le_bytes()).into(),
        }
    }

    /// Decode the `Accepted` payload back to a [`PxLogEntry`].
    ///
    /// The WAL header fields (slot, ballot, term) are merged with the payload
    /// bytes.
    #[must_use]
    pub fn to_log_entry(&self) -> Option<PxLogEntry> {
        if self.record_type != RecordType::Accepted {
            return None;
        }
        Some(PxLogEntry {
            slot: self.slot,
            ballot: self.ballot,
            term: self.term,
            payload: self.payload.clone(),
        })
    }

    /// For `VoteGranted` records, extract the `voted_for` node id.
    #[must_use]
    pub fn voted_for_id(&self) -> Option<u64> {
        if self.record_type != RecordType::VoteGranted {
            return None;
        }
        let payload = self.payload.contiguous()?;
        Some(u64::from_le_bytes(payload.get(..8)?.try_into().ok()?))
    }
}

fn is_record_frame(frame: &ParsedFrame<'_>) -> bool {
    frame.header.frame_type == FrameType::Wal && frame.header.codec == FrameCodec::None
}

/// Bytes needed to learn a record's encoded length.
pub(super) const RECORD_LENGTH_PREFIX_BYTES: usize = FRAME_EXTENDED_HEADER_BYTES;
const _: () = assert!(FRAME_HEADER_PREFIX_BYTES <= RECORD_LENGTH_PREFIX_BYTES);
