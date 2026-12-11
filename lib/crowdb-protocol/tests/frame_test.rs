// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{
    chunk_frame_type, encode_frame, encode_frame_parts, encode_frame_regions, encode_frames,
    encode_stored_frame, frame_id_type, frame_length_from_prefix, local_frame_id, merge_adjacent_locations,
    parse_frame, parse_frame_views, parse_header, ChunkLocation, FrameCodec, FrameError, FrameExtension,
    FrameHeader, FrameType, FRAME_EXTENDED_HEADER_BYTES, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES,
    FRAME_HEADER_PREFIX_BYTES, FRAME_MAGIC, MAX_FRAME_BYTES, MAX_FRAME_EXTENDED_PAYLOAD_BYTES,
    MAX_FRAME_PAYLOAD_BYTES,
};

const fn chunk(frame_type: FrameType) -> ChunkId {
    ChunkId {
        high: ((frame_type as u64) << 56) + 7,
        low: 11,
    }
}

const CHUNK: ChunkId = chunk(FrameType::S3Shared);
const DEDICATED: ChunkId = chunk(FrameType::S3Dedicated);

const ALL_TYPES: [FrameType; 10] = [
    FrameType::Wal,
    FrameType::BtreePage,
    FrameType::PageIndex,
    FrameType::Stream,
    FrameType::S3Dedicated,
    FrameType::S3Shared,
    FrameType::IcebergTableDedicated,
    FrameType::IcebergTableShared,
    FrameType::DatasetDedicated,
    FrameType::DatasetShared,
];

/// Recompute the CRC after a test edits header or payload bytes.
fn restamp(frame: &mut [u8]) {
    let footer = frame.len() - FRAME_FOOTER_BYTES;
    let crc = crowdb_common::ec_isal::crc32c_update(0, &frame[..footer]);
    frame[footer..footer + 4].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn layout_constants_match_the_format() {
    assert_eq!(FRAME_MAGIC, [0xC3, 0xCA]);
    assert!(std::str::from_utf8(&FRAME_MAGIC).is_err());
    assert_eq!(FRAME_HEADER_BYTES, 11);
    assert_eq!(FRAME_EXTENDED_HEADER_BYTES, 23);
    assert_eq!(FRAME_FOOTER_BYTES, 26);
    assert_eq!(MAX_FRAME_PAYLOAD_BYTES, 65499);
    assert_eq!(MAX_FRAME_EXTENDED_PAYLOAD_BYTES, 65487);
    let frame = encode_frame(FrameType::S3Shared, CHUNK, &[1, 2, 3], 42).unwrap();
    assert_eq!(
        frame[..FRAME_HEADER_BYTES],
        [0xC3, 0xCA, 6, 0, 0, 3, 0, 0, 0, 3, 0]
    );
    assert_eq!(frame[FRAME_HEADER_BYTES..FRAME_HEADER_BYTES + 3], [1, 2, 3]);
    // The footer: CRC, id, then the writer's time.
    let footer = &frame[frame.len() - FRAME_FOOTER_BYTES..];
    assert_eq!(footer[4..12], CHUNK.high.to_be_bytes());
    assert_eq!(footer[12..20], CHUNK.low.to_be_bytes());
    assert_eq!(footer[20..], [42, 0, 0, 0, 0, 0]);
}

#[test]
fn every_type_round_trips_on_its_chunk_and_on_a_local_id() {
    for frame_type in ALL_TYPES {
        let local = local_frame_id(0x0012_3456_789A_BCDE, 99);
        assert_eq!(frame_id_type(local), Ok(None));
        assert_eq!(chunk_frame_type(chunk(frame_type)), Ok(frame_type));
        if frame_type == FrameType::Stream {
            // A Stream append is always a group of extended frames.
            assert_eq!(
                encode_frame(frame_type, chunk(frame_type), b"payload", 42).err(),
                Some(FrameError::InvalidExtension)
            );
            continue;
        }
        for id in [chunk(frame_type), local] {
            let frame = encode_frame(frame_type, id, b"payload", (1 << 48) + 42).unwrap();
            let parsed = parse_frame(&frame, id).unwrap();
            assert_eq!(parsed.header.frame_type, frame_type);
            assert_eq!(parsed.header.extension, FrameExtension::None);
            assert_eq!(parsed.header.codec, FrameCodec::None);
            // Only the low 48 bits of the time are stored.
            assert_eq!(parsed.write_time_debug_ms, 42);
            assert_eq!(parsed.payload, b"payload");
            assert_eq!(parsed.chunk_id, id);
            assert_eq!(parsed.physical_length, frame.len());
            assert_eq!(
                frame_length_from_prefix(&frame[..FRAME_HEADER_PREFIX_BYTES]),
                Ok(frame.len())
            );
        }
    }
    assert_eq!(
        chunk_frame_type(local_frame_id(1, 2)),
        Err(FrameError::TypeMismatch)
    );
}

#[test]
fn a_frame_on_a_chunk_must_carry_that_chunks_type() {
    assert_eq!(
        encode_frame(FrameType::S3Dedicated, CHUNK, b"x", 1).err(),
        Some(FrameError::TypeMismatch)
    );
    assert_eq!(
        encode_frame(FrameType::S3Shared, ChunkId { high: 7, low: 11 }, b"x", 1).err(),
        Some(FrameError::TypeMismatch)
    );
    // A frame prepared for one type and placed on a chunk of another is rejected on read.
    let mut frame = encode_frame(FrameType::S3Shared, CHUNK, b"x", 1).unwrap();
    let footer = frame.len() - FRAME_FOOTER_BYTES;
    frame[footer + 4..footer + 12].copy_from_slice(&DEDICATED.high.to_be_bytes());
    assert_eq!(
        parse_frame(&frame, DEDICATED).err(),
        Some(FrameError::TypeMismatch)
    );
    assert_eq!(
        parse_frame_views(&[&frame], DEDICATED).err(),
        Some(FrameError::TypeMismatch)
    );
    // All-zero bytes are neither a frame nor a local id.
    assert_eq!(
        parse_frame(&[0; 64], ChunkId::default()).err(),
        Some(FrameError::UnknownMagic)
    );
    assert!(frame_id_type(ChunkId::default()).is_err());
}

#[test]
fn split_frame_views_verify_without_assembling_payload() {
    let payload = vec![0x6b; 1024];
    let frame = encode_frame(FrameType::S3Shared, CHUNK, &payload, 42).unwrap();
    let boundaries = [3, 11, 127, frame.len() - 9, frame.len() - 2];
    let mut views = Vec::new();
    let mut start = 0;
    for end in boundaries.into_iter().chain(std::iter::once(frame.len())) {
        views.push(&frame[start..end]);
        start = end;
    }
    let parsed = parse_frame_views(&views, CHUNK).unwrap();
    assert_eq!(parsed.header.frame_type, FrameType::S3Shared);
    assert_eq!(parsed.physical_length, frame.len());

    let mut corrupted = frame;
    corrupted[127] ^= 1;
    let mut start = 0;
    let mut damaged = Vec::new();
    for end in boundaries.into_iter().chain(std::iter::once(corrupted.len())) {
        damaged.push(&corrupted[start..end]);
        start = end;
    }
    assert_eq!(
        parse_frame_views(&damaged, CHUNK).err(),
        Some(FrameError::ChecksumMismatch)
    );
}

#[test]
fn frame_crc_matches_bitwise_reference_across_header_and_payload() {
    for length in [0, 1, 17, 1024, MAX_FRAME_PAYLOAD_BYTES] {
        let payload: Vec<u8> = (0..length)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect();
        let frame = encode_frame(FrameType::S3Dedicated, DEDICATED, &payload, 42).unwrap();
        let footer = frame.len() - FRAME_FOOTER_BYTES;
        let mut crc = 0_u32;
        for byte in &frame[..footer] {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82F6_3B78 & (0_u32.wrapping_sub(crc & 1)));
            }
        }
        assert_eq!(frame[footer..footer + 4], crc.to_le_bytes());
        assert_eq!(parse_frame(&frame, DEDICATED).unwrap().payload, payload);
    }
}

#[test]
fn frame_round_trips_and_has_canonical_maximum_size() {
    let payload = vec![0xA5; MAX_FRAME_PAYLOAD_BYTES];
    let frame = encode_frame(FrameType::S3Dedicated, DEDICATED, &payload, 42).unwrap();
    assert_eq!(frame.len(), MAX_FRAME_BYTES);
    let decoded = parse_frame(&frame, DEDICATED).unwrap();
    assert_eq!(decoded.header.frame_type, FrameType::S3Dedicated);
    assert_eq!(decoded.header.header_bytes(), FRAME_HEADER_BYTES);
    assert_eq!(decoded.payload, payload);
    assert_eq!(decoded.physical_length, MAX_FRAME_BYTES);
    assert_eq!(
        encode_frame(
            FrameType::S3Dedicated,
            DEDICATED,
            &vec![0; MAX_FRAME_PAYLOAD_BYTES + 1],
            42
        )
        .err(),
        Some(FrameError::PayloadTooLarge)
    );
}

#[test]
fn separated_frame_regions_match_contiguous_encoding() {
    let payload = vec![0x5a; MAX_FRAME_PAYLOAD_BYTES];
    let expected = encode_frame(FrameType::S3Dedicated, DEDICATED, &payload, 42).unwrap();
    let mut header = [0; FRAME_HEADER_BYTES];
    let mut footer = [0; FRAME_FOOTER_BYTES];
    encode_frame_regions(
        FrameType::S3Dedicated,
        DEDICATED,
        &payload,
        42,
        &mut header,
        &mut footer,
    )
    .unwrap();

    assert_eq!(&expected[..header.len()], &header);
    assert_eq!(&expected[header.len()..header.len() + payload.len()], &payload);
    assert_eq!(&expected[header.len() + payload.len()..], &footer);
    let mut short_header = [0; FRAME_HEADER_BYTES - 1];
    assert_eq!(
        encode_frame_regions(
            FrameType::S3Dedicated,
            DEDICATED,
            &payload,
            42,
            &mut short_header,
            &mut footer,
        ),
        Err(FrameError::InvalidRegionLength)
    );
}

#[test]
fn large_payload_has_full_interior_and_variable_tail_frames() {
    let payload = vec![0xA5; MAX_FRAME_PAYLOAD_BYTES + 7];
    let frames = encode_frames(FrameType::S3Dedicated, DEDICATED, &payload, 42).unwrap();
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].len(), MAX_FRAME_BYTES);
    assert_eq!(parse_frame(&frames[1], DEDICATED).unwrap().payload, &[0xA5; 7]);
    assert!(encode_frames(FrameType::S3Dedicated, DEDICATED, &[], 42)
        .unwrap()
        .is_empty());
}

#[test]
fn clear_part_is_readable_without_decoding_the_compressed_body() {
    let clear: Vec<u8> = (0..128).collect();
    let body = vec![0x33; 4000];
    let id = chunk(FrameType::BtreePage);
    let frame = encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        id,
        &clear,
        &body,
        true,
        42,
    )
    .unwrap();
    assert!(frame.len() < FRAME_HEADER_BYTES + clear.len() + body.len());
    // Header and clear part alone.
    let header = parse_header(&frame[..FRAME_HEADER_BYTES]).unwrap();
    assert_eq!(header.codec, FrameCodec::Lz4);
    assert_eq!(usize::from(header.clear_bytes), clear.len());
    assert_eq!(usize::from(header.raw_bytes), body.len());
    assert_eq!(frame[FRAME_HEADER_BYTES..FRAME_HEADER_BYTES + clear.len()], clear);

    let parsed = parse_frame(&frame, id).unwrap();
    assert_eq!(parsed.clear_part(), clear);
    assert_eq!(
        parsed.stored_body().len() + clear.len(),
        usize::from(header.stored_bytes)
    );
    let decoded = parsed.decode().unwrap();
    assert_eq!(decoded[..clear.len()], clear);
    assert_eq!(decoded[clear.len()..], body);
}

#[test]
fn a_body_that_does_not_shrink_is_stored_as_written() {
    // A short high-entropy body grows under LZ4.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let body: Vec<u8> = (0..512)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect();
    let id = chunk(FrameType::BtreePage);
    for clear in [&[][..], &[9, 9, 9][..]] {
        let frame = encode_frame_parts(
            FrameType::BtreePage,
            FrameExtension::None,
            id,
            clear,
            &body,
            true,
            42,
        )
        .unwrap();
        let parsed = parse_frame(&frame, id).unwrap();
        assert_eq!(parsed.header.codec, FrameCodec::None);
        assert_eq!(usize::from(parsed.header.raw_bytes), body.len());
        assert_eq!(parsed.stored_body(), body);
        assert_eq!(parsed.decode().unwrap().len(), clear.len() + body.len());
    }
    let plain = encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        id,
        &[],
        &[0; 4000],
        false,
        42,
    )
    .unwrap();
    assert_eq!(parse_frame(&plain, id).unwrap().header.codec, FrameCodec::None);
    assert!(encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        id,
        &[0; 100],
        &vec![0; MAX_FRAME_PAYLOAD_BYTES - 99],
        true,
        42
    )
    .is_err());
}

#[test]
fn every_header_violation_is_rejected_before_the_payload_is_decoded() {
    let id = chunk(FrameType::BtreePage);
    let clear = [7_u8; 16];
    let compressed = encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        id,
        &clear,
        &[0x44; 2000],
        true,
        42,
    )
    .unwrap();
    assert_eq!(
        parse_frame(&compressed, id).unwrap().header.codec,
        FrameCodec::Lz4
    );
    let plain = encode_frame(FrameType::BtreePage, id, &[0x44; 200], 42).unwrap();
    let reject = |base: &[u8], edit: &dyn Fn(&mut Vec<u8>)| {
        let mut frame = base.to_vec();
        edit(&mut frame);
        restamp(&mut frame);
        let error = parse_frame(&frame, id).err().expect("frame must be rejected");
        assert_eq!(
            parse_frame_views(&[&frame], id).err(),
            Some(error.clone_for_test())
        );
        error
    };
    assert_eq!(reject(&plain, &|f| f[0] = 0xC4), FrameError::UnknownMagic);
    assert_eq!(reject(&plain, &|f| f[1] = 0xCB), FrameError::UnknownMagic);
    assert_eq!(reject(&plain, &|f| f[2] = 0), FrameError::UnknownType(0));
    assert_eq!(reject(&plain, &|f| f[2] = 11), FrameError::UnknownType(11));
    assert_eq!(reject(&plain, &|f| f[2] = 0xFF), FrameError::UnknownType(0xFF));
    assert_eq!(reject(&plain, &|f| f[3] = 0x04), FrameError::InvalidFlags(0x04));
    assert_eq!(reject(&plain, &|f| f[3] = 0x02), FrameError::InvalidFlags(0x02));
    assert_eq!(reject(&plain, &|f| f[4] = 2), FrameError::UnsupportedTransform(2));
    assert_eq!(
        reject(&plain, &|f| f[4] = 0x10),
        FrameError::UnsupportedTransform(0x10)
    );
    assert_eq!(
        reject(&compressed, &|f| f[4] = 0x11),
        FrameError::UnsupportedTransform(0x11)
    );
    // clear_bytes above stored_bytes.
    assert_eq!(
        reject(&plain, &|f| f[7..9].copy_from_slice(&201_u16.to_le_bytes())),
        FrameError::InvalidPayloadLengths
    );
    // Untransformed: raw_bytes must equal the stored body.
    assert_eq!(
        reject(&plain, &|f| f[9..11].copy_from_slice(&199_u16.to_le_bytes())),
        FrameError::InvalidPayloadLengths
    );
    // Compressed: raw_bytes must exceed the stored body and fit one frame.
    let stored_body = u16::from_le_bytes([compressed[5], compressed[6]]) - 16;
    assert_eq!(
        reject(&compressed, &|f| f[9..11]
            .copy_from_slice(&stored_body.to_le_bytes())),
        FrameError::InvalidPayloadLengths
    );
    assert_eq!(
        reject(&compressed, &|f| f[9..11]
            .copy_from_slice(&65484_u16.to_le_bytes())),
        FrameError::InvalidPayloadLengths
    );
    // A stored length past 64 KiB is rejected from the prefix alone.
    let mut oversized = plain.clone();
    oversized[5..7].copy_from_slice(&65500_u16.to_le_bytes());
    assert_eq!(
        frame_length_from_prefix(&oversized),
        Err(FrameError::FrameTooLarge)
    );
    assert_eq!(parse_frame(&oversized, id).err(), Some(FrameError::FrameTooLarge));

    let mut damaged = compressed.clone();
    damaged[FRAME_HEADER_BYTES + 20] ^= 1;
    assert_eq!(
        parse_frame(&damaged, id).err(),
        Some(FrameError::ChecksumMismatch)
    );
    assert_eq!(
        parse_frame(&compressed, chunk(FrameType::PageIndex)).err(),
        Some(FrameError::ChunkIdMismatch)
    );
    assert!(matches!(
        parse_frame(&plain[..plain.len() - 1], id),
        Err(FrameError::Incomplete { .. })
    ));

    // A body that passes every check but is not valid LZ4 fails only when decoded.
    let mut garbage = compressed.clone();
    for byte in &mut garbage[FRAME_HEADER_BYTES + 16..FRAME_HEADER_BYTES + 24] {
        *byte = 0xFF;
    }
    restamp(&mut garbage);
    let parsed = parse_frame(&garbage, id).unwrap();
    assert_eq!(parsed.decode().err(), Some(FrameError::CorruptPayload));
}

trait CloneForTest {
    fn clone_for_test(&self) -> Self;
}

impl CloneForTest for FrameError {
    fn clone_for_test(&self) -> Self {
        match self {
            Self::UnknownMagic => Self::UnknownMagic,
            Self::UnknownType(value) => Self::UnknownType(*value),
            Self::InvalidFlags(value) => Self::InvalidFlags(*value),
            Self::UnsupportedTransform(value) => Self::UnsupportedTransform(*value),
            Self::InvalidPayloadLengths => Self::InvalidPayloadLengths,
            other => panic!("unexpected rejection {other:?}"),
        }
    }
}

/// The CRC covers the header and the payload only. Writers of the same
/// content, each with its own id and time, produce the same header, payload
/// and CRC; and a damaged time does not invalidate a frame.
#[test]
fn the_crc_covers_neither_the_id_nor_the_write_time() {
    let other = ChunkId {
        high: CHUNK.high + 1,
        low: 99,
    };
    let first = encode_frame(FrameType::S3Shared, CHUNK, b"payload", 1_000).unwrap();
    let second = encode_frame(FrameType::S3Shared, other, b"payload", 2_000_000).unwrap();
    let covered = first.len() - FRAME_FOOTER_BYTES + 4;
    assert_eq!(first[..covered], second[..covered]);
    assert_ne!(first[covered..], second[covered..]);
    assert_eq!(parse_frame(&first, CHUNK).unwrap().write_time_debug_ms, 1_000);
    assert_eq!(
        parse_frame(&second, other).unwrap().write_time_debug_ms,
        2_000_000
    );

    let mut edited = first.clone();
    let time = edited.len() - 6;
    edited[time..].copy_from_slice(&[0xFF; 6]);
    let parsed = parse_frame(&edited, CHUNK).unwrap();
    assert_eq!(parsed.payload, b"payload");
    assert_eq!(parsed.write_time_debug_ms, (1 << 48) - 1);
    assert_eq!(
        parse_frame_views(&[&edited], CHUNK).unwrap().write_time_debug_ms,
        (1 << 48) - 1
    );
}

/// Revision 3 kept the time in the header, under the CRC. Its frames have
/// the same magic and the same length. The CRC rejects an ordinary one; an
/// extended one already fails on the extension its shifted bytes spell.
#[test]
fn revision_three_frames_are_rejected() {
    for (hex, id, error) in [
        (
            "c3ca0600000300000003002a000000000001020347b25e9a0600000000000007000000000000000b",
            CHUNK,
            FrameError::ChecksumMismatch,
        ),
        (
            "c3ca0401000300000003002a00000000000300000000000000010000000102037afa420b0400000000000007000000000000000b",
            chunk(FrameType::Stream),
            FrameError::InvalidGroup,
        ),
    ] {
        let bytes: Vec<u8> = hex
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert_eq!(parse_frame(&bytes, id).err().as_ref(), Some(&error));
        assert_eq!(parse_frame_views(&[&bytes], id).err().as_ref(), Some(&error));
    }
}

#[test]
fn revision_two_frames_are_rejected() {
    // Ordinary and grouped revision 2 frames with payload 010203.
    for hex in [
        "02010f0003002a0000000000000000010203af5aa0ae0000000000000007000000000000000b",
        "02031b0003002a00000000000000010300000000000000010000000102037190e7b80000000000000007000000000000000b",
    ] {
        let bytes: Vec<u8> = hex
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        let id = ChunkId { high: 7, low: 11 };
        assert_eq!(parse_frame(&bytes, id).err(), Some(FrameError::UnknownMagic));
        assert_eq!(parse_frame_views(&[&bytes], id).err(), Some(FrameError::UnknownMagic));
    }
}

#[test]
fn stored_frames_require_a_consistent_header() {
    let id = chunk(FrameType::BtreePage);
    let header = FrameHeader {
        frame_type: FrameType::BtreePage,
        extension: FrameExtension::None,
        codec: FrameCodec::Lz4,
        padding_length: 0,
        stored_bytes: 12,
        clear_bytes: 4,
        raw_bytes: 100,
    };
    let frame = encode_stored_frame(header, id, &[1; 4], &[2; 8], 42).unwrap();
    let parsed = parse_frame(&frame, id).unwrap();
    assert_eq!(parsed.header, header);
    assert_eq!(parsed.write_time_debug_ms, 42);
    assert!(encode_stored_frame(header, id, &[1; 5], &[2; 8], 42).is_err());
    assert!(encode_stored_frame(
        FrameHeader {
            raw_bytes: 8,
            ..header
        },
        id,
        &[1; 4],
        &[2; 8],
        42
    )
    .is_err());
    assert!(encode_stored_frame(header, chunk(FrameType::PageIndex), &[1; 4], &[2; 8], 42).is_err());
}

#[test]
fn frame_rejects_corruption_and_wrong_chunk() {
    let mut frame = encode_frame(FrameType::S3Shared, CHUNK, b"payload", 42).unwrap();
    frame[FRAME_HEADER_BYTES] ^= 1;
    assert!(matches!(
        parse_frame(&frame, CHUNK),
        Err(FrameError::ChecksumMismatch)
    ));

    let frame = encode_frame(FrameType::S3Shared, CHUNK, b"payload", 42).unwrap();
    assert!(matches!(
        parse_frame(
            &frame,
            ChunkId {
                high: CHUNK.high,
                low: 12
            }
        ),
        Err(FrameError::ChunkIdMismatch)
    ));
}

#[test]
fn location_maps_large_object_subrange_to_containing_frames() {
    let logical = (MAX_FRAME_PAYLOAD_BYTES as u64) + 10;
    let location = ChunkLocation {
        chunk_id: CHUNK,
        frame_offset: 4096,
        logical_length: logical,
    };
    assert_eq!(
        location.physical_length().unwrap(),
        (MAX_FRAME_BYTES + FRAME_HEADER_BYTES + 10 + FRAME_FOOTER_BYTES) as u64
    );
    assert_eq!(
        location
            .physical_range_for_subrange((MAX_FRAME_PAYLOAD_BYTES as u64 - 1)..logical)
            .unwrap(),
        4096..(4096 + location.physical_length().unwrap())
    );
}

#[test]
fn only_frame_aligned_locations_merge() {
    let aligned = ChunkLocation {
        chunk_id: CHUNK,
        frame_offset: 0,
        logical_length: MAX_FRAME_PAYLOAD_BYTES as u64,
    };
    let adjacent = ChunkLocation {
        chunk_id: CHUNK,
        frame_offset: MAX_FRAME_BYTES as u64,
        logical_length: 3,
    };
    let merged = merge_adjacent_locations(&[aligned, adjacent]).unwrap();
    assert_eq!(merged.len(), 1);

    let tail = ChunkLocation {
        chunk_id: CHUNK,
        frame_offset: 0,
        logical_length: 3,
    };
    let next = ChunkLocation {
        chunk_id: CHUNK,
        frame_offset: tail.end_offset().unwrap(),
        logical_length: 3,
    };
    assert_eq!(merge_adjacent_locations(&[tail, next]).unwrap().len(), 2);
}

#[test]
fn encoding_payload_views_preserves_pointers_and_canonical_bytes() {
    let payload = bytes::Bytes::from_static(b"multiple payload pieces");
    let pieces = vec![payload.slice(..7), payload.slice(7..13), payload.slice(13..)];
    let pointers: Vec<_> = pieces.iter().map(|view| view.as_ptr()).collect();
    let encoded = crowdb_protocol::frame::encode_frame_views(FrameType::S3Shared, CHUNK, pieces, 42).unwrap();
    assert_eq!(
        encoded[1..4].iter().map(|view| view.as_ptr()).collect::<Vec<_>>(),
        pointers
    );
    assert_eq!(
        encoded.concat(),
        encode_frame(FrameType::S3Shared, CHUNK, &payload, 42).unwrap()
    );
    let refs: Vec<_> = encoded.iter().map(bytes::Bytes::as_ref).collect();
    assert_eq!(
        parse_frame_views(&refs, CHUNK).unwrap().physical_length,
        payload.len() + FRAME_HEADER_BYTES + FRAME_FOOTER_BYTES
    );
}
