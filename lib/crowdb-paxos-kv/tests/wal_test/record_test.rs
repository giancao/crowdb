// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `WALRecord` codec tests (W2).

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::wal::record::{
    segment_frame_id, RecordError, RecordType, SegmentEpoch, WALRecord, MAX_SINGLE_FRAME_PAYLOAD,
    MIN_RECORD_SIZE, RECORD_CLEAR_BYTES,
};
use crowdb_protocol::frame::{
    parse_frame, FrameCodec, FrameError, FrameExtension, FrameType, FRAME_EXTENDED_HEADER_BYTES,
    FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES, MAX_FRAME_BYTES, MAX_FRAME_EXTENDED_PAYLOAD_BYTES,
};

const GROUP: u64 = 1;
const EPOCH: SegmentEpoch = match SegmentEpoch::from_bits(9) {
    Some(epoch) => epoch,
    None => panic!("valid epoch"),
};
const OFFSET: u64 = 4096;

fn decode(bytes: &[u8]) -> Result<(WALRecord, usize), RecordError> {
    WALRecord::decode(bytes, GROUP, EPOCH, 0)
}

fn restamp(frame: &mut [u8]) {
    let footer = frame.len() - FRAME_FOOTER_BYTES;
    let crc = crowdb_common::ec_isal::crc32c_update(0, &frame[..footer]);
    frame[footer..footer + 4].copy_from_slice(&crc.to_le_bytes());
}

fn accepted(payload: Vec<u8>) -> WALRecord {
    WALRecord::from_accepted(
        GROUP,
        &PxLogEntry {
            slot: 42,
            ballot: PxBallot::new(3, 7),
            term: 10,
            payload: Bytes::from(payload).into(),
        },
    )
}

#[test]
fn bytes_that_do_not_start_a_frame_are_rejected() {
    assert!(matches!(
        decode(&[0; 128]),
        Err(RecordError::Frame(FrameError::UnknownMagic))
    ));
    assert!(matches!(decode(&[0xC3, 0xCA, 1]), Err(RecordError::Truncated)));
    // The record format before the write frame.
    let mut old = vec![0; 128];
    old[..4].copy_from_slice(&55_u32.to_le_bytes());
    old[4..8].copy_from_slice(&0x4352_4F57_u32.to_le_bytes());
    assert!(matches!(
        decode(&old),
        Err(RecordError::Frame(FrameError::UnknownMagic))
    ));
}

#[test]
fn a_record_is_one_wal_write_frame_with_a_clear_header() {
    let record = accepted(b"hello world".to_vec());
    assert_eq!(record.record_type, RecordType::Accepted);
    let encoded = record.encode_at(EPOCH, 0);
    assert_eq!(encoded.len(), MIN_RECORD_SIZE + 11);
    assert_eq!(MIN_RECORD_SIZE, 70);

    let frame = parse_frame(&encoded, segment_frame_id(EPOCH)).unwrap();
    assert_eq!(frame.header.frame_type, FrameType::Wal);
    assert_eq!(frame.header.extension, FrameExtension::None);
    assert_eq!(frame.header.codec, FrameCodec::None);
    assert_eq!(usize::from(frame.header.clear_bytes), RECORD_CLEAR_BYTES);
    assert_eq!(frame.stored_body(), b"hello world");
    // kind | term | slot | ballot round | ballot leader
    let clear = frame.clear_part();
    assert_eq!(clear[0], RecordType::Accepted as u8);
    assert_eq!(clear[1..9], 10_u64.to_le_bytes());
    assert_eq!(clear[9..17], 42_u64.to_le_bytes());
    assert_eq!(clear[17..25], 3_u64.to_le_bytes());
    assert_eq!(clear[25..33], 7_u64.to_le_bytes());
    // The id is a local id that carries the segment epoch in its low 120 bits.
    assert_eq!((frame.chunk_id.high, frame.chunk_id.low), (0xFF << 56, 9));
    assert_eq!(SegmentEpoch::from_frame_id(frame.chunk_id), Some(EPOCH));
    let wide = SegmentEpoch::from_bits((0x00AB_CDEF_u128 << 64) | 5).unwrap();
    assert_eq!(
        (wide.frame_id().high, wide.frame_id().low),
        ((0xFF << 56) | 0x00AB_CDEF, 5)
    );
    assert_eq!(SegmentEpoch::from_frame_id(wide.frame_id()), Some(wide));
    // No epoch is zero, wider than 120 bits, or ends in the metadata entry id.
    for bits in [
        0,
        1 << 120,
        u128::from(u64::MAX),
        (7 << 64) | u128::from(u64::MAX),
    ] {
        assert_eq!(SegmentEpoch::from_bits(bits), None, "{bits:#x}");
    }
    let generated = SegmentEpoch::generate().unwrap();
    assert_ne!(generated, SegmentEpoch::generate().unwrap());
    assert_eq!(SegmentEpoch::from_bits(generated.bits()), Some(generated));

    // The payload is written from its owner without a copy.
    let mut zero_copy = record.encode_frame();
    zero_copy.place(EPOCH, 0, 42);
    let mut slices = Vec::new();
    zero_copy.append_io_slices(&mut slices);
    let [prefix, payload, footer] = slices.as_slice() else {
        panic!("a single-frame record uses three slices");
    };
    assert_eq!(prefix.len(), FRAME_HEADER_BYTES + RECORD_CLEAR_BYTES);
    assert_eq!(payload.as_ptr(), record.payload.contiguous().unwrap().as_ptr());
    assert_eq!(footer.len(), FRAME_FOOTER_BYTES);
    assert_eq!(zero_copy.total_len(), encoded.len());

    let (decoded, consumed) = decode(&encoded).unwrap();
    assert_eq!(consumed, encoded.len());
    assert_eq!(WALRecord::encoded_len(&encoded).unwrap(), encoded.len() as u64);
    assert_eq!(decoded.group_id, GROUP);
    let recovered = decoded.to_log_entry().unwrap();
    assert_eq!(recovered.slot, 42);
    assert_eq!(recovered.ballot, PxBallot::new(3, 7));
    assert_eq!(recovered.term, 10);
    assert_eq!(recovered.payload.to_bytes(), Bytes::from_static(b"hello world"));
}

#[test]
fn encode_decode_roundtrip_promised() {
    let record = WALRecord::from_promised(GROUP, 20, 100, PxBallot::new(1, 3));
    assert_eq!(record.record_type, RecordType::Promised);
    assert!(record.payload.is_empty());

    let encoded = record.encode_at(EPOCH, 0);
    assert_eq!(encoded.len(), MIN_RECORD_SIZE);
    let (decoded, consumed) = decode(&encoded).unwrap();
    assert_eq!(consumed, encoded.len());
    assert_eq!(decoded, record);
}

#[test]
fn encode_decode_roundtrip_vote_granted() {
    let record = WALRecord::from_vote_granted(GROUP, 15, 42);
    assert_eq!(record.record_type, RecordType::VoteGranted);
    assert_eq!(record.slot, 0);

    let (decoded, _) = decode(&record.encode_at(EPOCH, 0)).unwrap();
    assert_eq!(decoded.record_type, RecordType::VoteGranted);
    assert_eq!(decoded.term, 15);
    assert_eq!(decoded.voted_for_id(), Some(42));
}

/// Replicas that journal the same proposal write the same header, payload
/// and CRC: the segment's id and the time of the write, which differ from
/// one replica to the next, are in the footer and outside the CRC.
#[test]
fn a_record_placed_twice_differs_only_in_its_id_and_write_time() {
    let other_epoch = SegmentEpoch::from_bits(77).unwrap();
    for length in [100, MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 5] {
        let record = accepted(vec![7; length]);
        let bytes = |epoch, time| {
            let mut frame = record.encode_frame();
            frame.place(epoch, OFFSET, time);
            let mut slices = Vec::new();
            frame.append_io_slices(&mut slices);
            slices
                .iter()
                .flat_map(|slice| slice.to_vec())
                .collect::<Vec<u8>>()
        };
        let (here, there) = (bytes(EPOCH, 1_000), bytes(other_epoch, 2_000_000));
        assert_eq!(here.len(), there.len());
        let mut start = 0;
        while start < here.len() {
            let frame = parse_frame(&here[start..], segment_frame_id(EPOCH)).unwrap();
            let other = parse_frame(&there[start..], segment_frame_id(other_epoch)).unwrap();
            assert_eq!(
                (frame.write_time_debug_ms, other.write_time_debug_ms),
                (1_000, 2_000_000)
            );
            // Header, payload and CRC.
            let covered = start + frame.physical_length - FRAME_FOOTER_BYTES + 4;
            assert_eq!(here[start..covered], there[start..covered], "{length} at {start}");
            start += frame.physical_length;
        }
        assert_eq!(
            WALRecord::decode(&there, GROUP, other_epoch, OFFSET).unwrap().0,
            record
        );
    }
}

#[test]
fn decode_truncated_returns_error() {
    let encoded = WALRecord::from_promised(GROUP, 1, 1, PxBallot::new(0, 0)).encode_at(EPOCH, 0);
    for end in [0, 6, 16, encoded.len() - 5, encoded.len() - 1] {
        assert!(
            matches!(decode(&encoded[..end]), Err(RecordError::Truncated)),
            "{end}"
        );
    }
}

#[test]
fn corruption_wrong_segment_and_wrong_layout_are_rejected() {
    let encoded = accepted(vec![7; 100]).encode_at(EPOCH, 0);
    for offset in [
        FRAME_HEADER_BYTES,
        FRAME_HEADER_BYTES + RECORD_CLEAR_BYTES + 3,
        encoded.len() - FRAME_FOOTER_BYTES,
    ] {
        let mut corrupt = encoded.clone();
        corrupt[offset] ^= 0xFF;
        assert!(
            matches!(
                decode(&corrupt),
                Err(RecordError::Frame(FrameError::ChecksumMismatch))
            ),
            "{offset}"
        );
    }
    // A record of another segment epoch, as left behind in the same place.
    assert!(matches!(
        WALRecord::decode(&encoded, GROUP, SegmentEpoch::from_bits(10).unwrap(), 0),
        Err(RecordError::Frame(FrameError::ChunkIdMismatch))
    ));
    // A valid frame of another type, or without the record's clear part, is not a record.
    let mut other_type = encoded.clone();
    other_type[2] = FrameType::BtreePage as u8;
    restamp(&mut other_type);
    assert!(matches!(decode(&other_type), Err(RecordError::BadLayout)));
    let mut no_clear = encoded.clone();
    no_clear[7..9].copy_from_slice(&0_u16.to_le_bytes());
    no_clear[9..11].copy_from_slice(&133_u16.to_le_bytes());
    restamp(&mut no_clear);
    assert!(matches!(decode(&no_clear), Err(RecordError::BadLayout)));
    let mut bad_kind = encoded;
    bad_kind[FRAME_HEADER_BYTES] = 9;
    restamp(&mut bad_kind);
    assert!(matches!(decode(&bad_kind), Err(RecordError::BadRecordType(9))));
}

#[test]
fn noop_entry_roundtrip() {
    let record = accepted(Vec::new());
    let (decoded, _) = decode(&record.encode_at(EPOCH, 0)).unwrap();
    assert!(decoded.to_log_entry().unwrap().payload.is_empty());
}

#[test]
fn a_payload_beyond_one_frame_is_a_group_that_exists_only_when_complete() {
    let largest_single = accepted(vec![1; MAX_SINGLE_FRAME_PAYLOAD]);
    let encoded = largest_single.encode_at(EPOCH, 0);
    assert_eq!(encoded.len(), MAX_FRAME_BYTES);
    assert_eq!(decode(&encoded).unwrap().0, largest_single);

    for length in [
        MAX_SINGLE_FRAME_PAYLOAD + 1,
        2 * MAX_FRAME_EXTENDED_PAYLOAD_BYTES - RECORD_CLEAR_BYTES,
        200_000,
    ] {
        let payload: Vec<u8> = (0..length)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect();
        let record = accepted(payload);
        let encoded = record.encode_at(EPOCH, OFFSET);
        let frames = (RECORD_CLEAR_BYTES + length).div_ceil(MAX_FRAME_EXTENDED_PAYLOAD_BYTES);
        assert_eq!(
            encoded.len(),
            RECORD_CLEAR_BYTES + length + frames * (FRAME_EXTENDED_HEADER_BYTES + FRAME_FOOTER_BYTES)
        );
        assert_eq!(WALRecord::encoded_len(&encoded).unwrap(), encoded.len() as u64);
        let id = segment_frame_id(EPOCH);
        let first = parse_frame(&encoded, id).unwrap();
        assert_eq!(
            first.header.extension,
            FrameExtension::First {
                total_bytes: (RECORD_CLEAR_BYTES + length) as u64,
                frame_count: u32::try_from(frames).unwrap()
            }
        );
        assert_eq!(usize::from(first.header.clear_bytes), RECORD_CLEAR_BYTES);
        let second = parse_frame(&encoded[MAX_FRAME_BYTES..], id).unwrap();
        assert_eq!(
            second.header.extension,
            FrameExtension::Continuation {
                first_offset: OFFSET,
                ordinal: 1
            }
        );
        assert_eq!(second.header.clear_bytes, 0);

        let (decoded, consumed) = WALRecord::decode(&encoded, GROUP, EPOCH, OFFSET).unwrap();
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, record);

        // Every frame is written from the payload's owner.
        let mut zero_copy = record.encode_frame();
        zero_copy.place(EPOCH, OFFSET, 42);
        let mut slices = Vec::new();
        zero_copy.append_io_slices(&mut slices);
        assert_eq!(slices.len(), 3 * frames);
        assert_eq!(slices[1].as_ptr(), record.payload.contiguous().unwrap().as_ptr());
        assert_eq!(
            slices.iter().map(|slice| slice.len()).sum::<usize>(),
            encoded.len()
        );

        // Missing tail, a continuation of another record, and a wrong offset.
        assert!(matches!(
            WALRecord::decode(&encoded[..encoded.len() - 1], GROUP, EPOCH, OFFSET),
            Err(RecordError::Truncated)
        ));
        assert!(matches!(
            WALRecord::decode(&encoded[..MAX_FRAME_BYTES], GROUP, EPOCH, OFFSET),
            Err(RecordError::Truncated)
        ));
        assert!(matches!(
            WALRecord::decode(&encoded, GROUP, EPOCH, OFFSET + 1),
            Err(RecordError::BadLayout)
        ));
        assert!(matches!(
            WALRecord::decode(&encoded[MAX_FRAME_BYTES..], GROUP, EPOCH, OFFSET),
            Err(RecordError::BadLayout)
        ));
        let mut damaged = encoded.clone();
        damaged[MAX_FRAME_BYTES + FRAME_EXTENDED_HEADER_BYTES] ^= 1;
        assert!(matches!(
            WALRecord::decode(&damaged, GROUP, EPOCH, OFFSET),
            Err(RecordError::Frame(FrameError::ChecksumMismatch))
        ));
    }
}
