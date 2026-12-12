// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use bytes::Bytes;
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{
    encode_append_group_views, encode_frame, encode_frame_group_views, encode_frame_parts,
    encode_frame_regions, encode_frame_views, encode_stored_frame, local_frame_id, parse_append_group,
    parse_frame, parse_frame_views, AppendGroupValidator, ChunkLocation, FrameCodec, FrameError,
    FrameExtension, FrameHeader, FrameLayout, FrameType, FRAME_EXTENDED_HEADER_BYTES, FRAME_FOOTER_BYTES,
    FRAME_HEADER_BYTES, MAX_FRAME_BYTES, MAX_FRAME_EXTENDED_PAYLOAD_BYTES, MAX_FRAME_PAYLOAD_BYTES,
};

const fn chunk(frame_type: FrameType) -> ChunkId {
    ChunkId {
        high: ((frame_type as u64) << 56) + 7,
        low: 11,
    }
}

const CHUNK: ChunkId = chunk(FrameType::Stream);

fn vectors() -> impl Iterator<Item = (&'static str, Vec<u8>)> {
    include_str!("data/frame-vectors.txt")
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (name, hex) = line.split_once(' ').unwrap();
            let bytes = hex
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            (name, bytes)
        })
}

fn vector_type(name: &str) -> FrameType {
    match name {
        "wal" | "local" => FrameType::Wal,
        "btree-page" | "clear" => FrameType::BtreePage,
        "page-index" => FrameType::PageIndex,
        "s3-dedicated" => FrameType::S3Dedicated,
        "s3-shared" | "s3-shared-padded" => FrameType::S3Shared,
        "iceberg-dedicated" => FrameType::IcebergTableDedicated,
        "iceberg-shared" => FrameType::IcebergTableShared,
        "dataset-dedicated" => FrameType::DatasetDedicated,
        "dataset-shared" => FrameType::DatasetShared,
        _ => FrameType::Stream,
    }
}

fn padded_shared_vector() -> Vec<u8> {
    let kind = FrameType::S3Shared;
    let mut header = FrameHeader::plain(kind, FrameExtension::None, 3).unwrap();
    header.padding_length = 1;
    encode_stored_frame(header, chunk(kind), &[], &[1, 2, 3], 42).unwrap()
}

#[test]
fn padded_frame_checks_length_bounds_and_authenticates_only_through_the_footer() {
    use crowdb_protocol::frame::{parse_frame_content, parse_frame_content_views};
    let id = chunk(FrameType::S3Shared);
    let mut bytes = padded_shared_vector();
    let end = bytes.len() - 1;
    bytes[end] = 0xc3;
    let parsed = parse_frame(&bytes, id).unwrap();
    assert_eq!(parsed.payload, &[1, 2, 3]);
    assert_eq!(parsed.physical_length, bytes.len());
    assert_eq!(
        parse_frame_content(&bytes[..end], id).unwrap().header,
        parsed.header
    );
    assert_eq!(
        parse_frame_content_views(&[&bytes[..9], &bytes[9..end]], id)
            .unwrap()
            .header,
        parsed.header
    );
    let incomplete = FrameError::Incomplete {
        required_bytes: bytes.len(),
    };
    assert_eq!(parse_frame(&bytes[..end], id).err(), Some(incomplete.clone()));
    assert_eq!(parse_frame_views(&[&bytes[..end]], id).err(), Some(incomplete));
    bytes.push(0);
    bytes[7] = 2;
    assert_eq!(parse_frame(&bytes, id).err(), Some(FrameError::ChecksumMismatch));
    bytes[7] = 0;
    assert_eq!(parse_frame(&bytes, id).err(), Some(FrameError::InvalidFlags(4)));
    bytes[7..9].copy_from_slice(&u16::MAX.to_le_bytes());
    assert_eq!(parse_frame(&bytes, id).err(), Some(FrameError::FrameTooLarge));
}

#[test]
fn prepared_padding_updates_match_a_fresh_encoding() {
    use crowdb_protocol::frame::set_prepared_frame_padding;
    let kind = FrameType::DatasetShared;
    let id = chunk(kind);
    for size in [0, 3, 5000, MAX_FRAME_PAYLOAD_BYTES - 1] {
        let payload = vec![0x71; size];
        let mut header = [0; FRAME_HEADER_BYTES];
        let mut footer = [0; FRAME_FOOTER_BYTES];
        encode_frame_regions(kind, id, &payload, 42, &mut header, &mut footer).unwrap();
        for padding in [1, 0] {
            set_prepared_frame_padding(&mut header, &mut footer, padding).unwrap();
            let mut fields = FrameHeader::plain(kind, FrameExtension::None, size).unwrap();
            fields.padding_length = padding;
            let expected = encode_stored_frame(fields, id, &[], &payload, 42).unwrap();
            assert_eq!(&expected[..FRAME_HEADER_BYTES], header);
            assert_eq!(
                &expected[FRAME_HEADER_BYTES + size..fields.encoded_length()],
                footer
            );
        }
    }
}

/// The C++ test reads the same file and must produce the same bytes.
#[test]
fn both_languages_read_all_shared_vectors_and_emit_the_same_bytes() {
    // The page vectors have a test of their own.
    let vectors: Vec<_> = vectors()
        .filter(|(name, _)| !name.starts_with("tree-page-"))
        .collect();
    assert_eq!(vectors.len(), 14);
    for (name, bytes) in vectors {
        let frame_type = vector_type(name);
        let id = if name == "local" {
            local_frame_id(7, 11)
        } else {
            chunk(frame_type)
        };
        let parsed = parse_frame(&bytes, id).unwrap();
        assert_eq!(parsed.header.frame_type, frame_type, "{name}");
        assert_eq!(parsed.write_time_debug_ms, 42);
        let encoded = match name {
            "s3-shared-padded" => {
                assert_eq!(parsed.header.padding_length, 1);
                padded_shared_vector()
            }
            "first" => encode_append_group_views(id, 4096, &Bytes::from_static(&[1, 2, 3]), 42)
                .unwrap()
                .concat(),
            "continuation" => {
                assert_eq!(
                    parsed.header.extension,
                    FrameExtension::Continuation {
                        first_offset: 4096,
                        ordinal: 1
                    }
                );
                assert_eq!(parsed.payload, &[1, 2, 3]);
                continue;
            }
            "clear" => {
                assert_eq!(parsed.clear_part(), &[9, 8]);
                encode_frame_parts(
                    frame_type,
                    FrameExtension::None,
                    id,
                    &[9, 8],
                    &[1, 2, 3],
                    false,
                    42,
                )
                .unwrap()
            }
            _ => encode_frame(frame_type, id, &[1, 2, 3], 42).unwrap(),
        };
        assert_eq!(encoded, bytes, "{name}");
        assert_eq!(parsed.decode().unwrap().len(), parsed.header.decoded_bytes());
        for split in 0..bytes.len() {
            let views = [&bytes[..split], &[], &bytes[split..]];
            let scattered = parse_frame_views(&views, id).unwrap();
            assert_eq!(scattered.header, parsed.header, "{name} at {split}");
            assert_eq!(scattered.physical_length, bytes.len());
        }
    }
}

#[test]
fn ordinary_regions_and_views_preserve_payload_ownership() {
    for frame_type in [
        FrameType::S3Shared,
        FrameType::S3Dedicated,
        FrameType::BtreePage,
        FrameType::PageIndex,
    ] {
        let id = chunk(frame_type);
        let payload = Bytes::from(vec![0x91; MAX_FRAME_PAYLOAD_BYTES]);
        let mut header = [0; FRAME_HEADER_BYTES];
        let mut footer = [0; FRAME_FOOTER_BYTES];
        encode_frame_regions(frame_type, id, &payload, 42, &mut header, &mut footer).unwrap();
        let views = encode_frame_views(frame_type, id, vec![payload.clone()], 42).unwrap();
        assert_eq!(views[1].as_ptr(), payload.as_ptr());
        let bytes = views.concat();
        assert_eq!(bytes.len(), MAX_FRAME_BYTES);
        assert_eq!(&bytes[..header.len()], header);
        assert_eq!(&bytes[bytes.len() - footer.len()..], footer);
        assert_eq!(
            parse_frame(&bytes, id).unwrap().header.extension,
            FrameExtension::None
        );
        assert!(encode_frame(frame_type, id, &vec![0; MAX_FRAME_PAYLOAD_BYTES + 1], 42).is_err());
    }
    assert!(encode_frame(FrameType::Stream, CHUNK, &[1], 42).is_err());
}

#[test]
fn a_group_of_another_type_uses_the_same_extension_and_cannot_mix_types() {
    let id = local_frame_id(3, 9);
    let payload = Bytes::from(vec![0x17; MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 5]);
    let bytes = encode_frame_group_views(FrameType::Wal, id, 0, &payload, 42)
        .unwrap()
        .concat();
    let group = parse_append_group(&bytes, id, 0).unwrap();
    assert_eq!(group.frame_count, 2);
    assert_eq!(group.logical_length, payload.len() as u64);
    assert_eq!(parse_frame(&bytes, id).unwrap().header.frame_type, FrameType::Wal);
    // The continuation of a Stream group at the same id and offset does not complete a Wal group.
    let other = encode_frame_group_views(FrameType::Stream, id, 0, &payload, 42)
        .unwrap()
        .concat();
    let mixed = [&bytes[..MAX_FRAME_BYTES], &other[MAX_FRAME_BYTES..]].concat();
    assert_eq!(
        parse_append_group(&mixed, id, 0).err(),
        Some(FrameError::InvalidGroup)
    );
    assert_eq!(
        encode_frame_group_views(FrameType::Wal, CHUNK, 0, &payload, 42).err(),
        Some(FrameError::TypeMismatch)
    );
    // An append takes the type of its chunk: Stream or Wal, nothing else.
    let wal = chunk(FrameType::Wal);
    let append = encode_append_group_views(wal, 0, &payload, 42).unwrap().concat();
    assert_eq!(
        parse_frame(&append, wal).unwrap().header.frame_type,
        FrameType::Wal
    );
    assert_eq!(
        encode_append_group_views(chunk(FrameType::S3Shared), 0, &payload, 42).err(),
        Some(FrameError::InvalidExtension)
    );
    assert!(encode_append_group_views(id, 0, &payload, 42).is_err());
}

#[test]
fn grouped_append_is_zero_copy_and_requires_every_follower() {
    for length in [
        1,
        MAX_FRAME_EXTENDED_PAYLOAD_BYTES,
        MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 1,
        3 * MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 17,
    ] {
        let payload = Bytes::from(vec![0x51; length]);
        let views = encode_append_group_views(CHUNK, 4096, &payload, 42).unwrap();
        for (index, parts) in views.chunks_exact(3).enumerate() {
            assert_eq!(
                parts[1].as_ptr(),
                payload.slice(index * MAX_FRAME_EXTENDED_PAYLOAD_BYTES..).as_ptr()
            );
        }
        let bytes = views.concat();
        let group = parse_append_group(&bytes, CHUNK, 4096).unwrap();
        assert_eq!(group.logical_length, length as u64);
        assert_eq!(
            group.physical_length,
            FrameLayout::Extended.physical_length(length as u64).unwrap()
        );
        assert_eq!(
            group.frame_count as usize,
            length.div_ceil(MAX_FRAME_EXTENDED_PAYLOAD_BYTES)
        );
        for cursor in (0..bytes.len()).step_by(MAX_FRAME_BYTES) {
            for end in [
                cursor.saturating_sub(1),
                cursor,
                (cursor + 1).min(bytes.len() - 1),
            ] {
                assert!(
                    parse_append_group(&bytes[..end], CHUNK, 4096).is_err(),
                    "length={length}, end={end}"
                );
            }
        }
        assert!(parse_append_group(&bytes[..bytes.len() - 1], CHUNK, 4096).is_err());
        if group.frame_count > 1 {
            assert!(parse_append_group(&bytes, CHUNK, 4097).is_err());
        }
    }
}

#[test]
fn valid_crc_does_not_make_reordered_or_cross_group_followers_valid() {
    let payload = Bytes::from(vec![0x51; MAX_FRAME_EXTENDED_PAYLOAD_BYTES * 3]);
    let views = encode_append_group_views(CHUNK, 4096, &payload, 42).unwrap();
    let frames: Vec<_> = views.chunks_exact(3).map(<[Bytes]>::concat).collect();
    let reordered = [frames[0].clone(), frames[2].clone(), frames[1].clone()].concat();
    assert_eq!(
        parse_append_group(&reordered, CHUNK, 4096).err(),
        Some(FrameError::InvalidGroup)
    );
    let other = encode_append_group_views(CHUNK, 8192, &payload, 42).unwrap();
    let mixed = [frames[0].clone(), other[3..6].concat(), frames[2].clone()].concat();
    assert_eq!(
        parse_append_group(&mixed, CHUNK, 4096).err(),
        Some(FrameError::InvalidGroup)
    );
    let mut damaged = views.concat();
    damaged[MAX_FRAME_BYTES + 18] ^= 1;
    assert!(parse_append_group(&damaged, CHUNK, 4096).is_err());
}

/// The writer's time is debug information: the frames of one append need
/// not carry the same one.
#[test]
fn frames_of_one_append_may_carry_different_write_times() {
    let payload = Bytes::from(vec![0x51; MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 1]);
    let mut bytes = encode_append_group_views(CHUNK, 4096, &payload, 42)
        .unwrap()
        .concat();
    let time = bytes.len() - 6;
    bytes[time..].copy_from_slice(&[7, 0, 0, 0, 0, 0]);
    let head = parse_frame(&bytes, CHUNK).unwrap();
    let tail = parse_frame(&bytes[head.physical_length..], CHUNK).unwrap();
    assert_eq!((head.write_time_debug_ms, tail.write_time_debug_ms), (42, 7));
    let group = parse_append_group(&bytes, CHUNK, 4096).unwrap();
    assert_eq!(group.frame_count, 2);
    assert_eq!(group.logical_length, payload.len() as u64);
}

#[test]
fn group_validator_keeps_previous_boundary_until_finish() {
    let bytes = encode_append_group_views(
        CHUNK,
        4096,
        &Bytes::from(vec![7; MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 1]),
        42,
    )
    .unwrap()
    .concat();
    let head = parse_frame(&bytes, CHUNK).unwrap();
    let validator = AppendGroupValidator::new(4096, &head).unwrap();
    assert!(!validator.is_complete());
    assert_eq!(validator.finish().err(), Some(FrameError::InvalidGroup));
    let mut validator = AppendGroupValidator::new(4096, &head).unwrap();
    let tail = parse_frame(&bytes[head.physical_length..], CHUNK).unwrap();
    assert!(validator
        .push(4096 + head.physical_length as u64 + 1, &tail)
        .is_err());
    validator.push(4096 + head.physical_length as u64, &tail).unwrap();
    assert!(validator.is_complete());
    assert!(validator.push(4096 + bytes.len() as u64, &tail).is_err());
    assert_eq!(validator.finish().unwrap().physical_length, bytes.len() as u64);
}

#[test]
fn geometry_maps_boundaries_and_rejects_overflow_for_each_revision() {
    for layout in [FrameLayout::Ordinary, FrameLayout::Extended] {
        let capacity = layout.payload_capacity();
        let location = ChunkLocation {
            chunk_id: CHUNK,
            frame_offset: 4096,
            logical_length: capacity * 2 + 7,
        };
        let end = 4096 + layout.physical_length(location.logical_length).unwrap();
        assert_eq!(
            layout
                .physical_range(location, capacity - 1..capacity + 1)
                .unwrap(),
            4096..4096 + 2 * MAX_FRAME_BYTES as u64
        );
        assert_eq!(
            layout
                .physical_range(location, capacity * 2..capacity * 2 + 7)
                .unwrap(),
            4096 + 2 * MAX_FRAME_BYTES as u64..end
        );
        assert!(layout.physical_length(u64::MAX).is_err());
        assert!(layout
            .physical_range(
                ChunkLocation {
                    frame_offset: u64::MAX,
                    ..location
                },
                0..1
            )
            .is_err());
        assert!(layout
            .physical_range(location, 0..location.logical_length + 1)
            .is_err());
        assert_eq!(layout.physical_length(0).unwrap(), 0);
    }
}

#[test]
fn malformed_extensions_fail_without_panics_and_the_crc_excludes_the_footer() {
    let restamp = |frame: &mut Vec<u8>| {
        let footer = frame.len() - FRAME_FOOTER_BYTES;
        let crc = crowdb_common::ec_isal::crc32c_update(0, &frame[..footer]);
        frame[footer..footer + 4].copy_from_slice(&crc.to_le_bytes());
    };
    let group = encode_append_group_views(CHUNK, 4096, &Bytes::from_static(&[1, 2, 3]), 42)
        .unwrap()
        .concat();
    // A first frame without a total length or frame count, and a continuation with ordinal zero.
    for (range, flags) in [(11..19, 0x01), (19..23, 0x01), (19..23, 0x03)] {
        let mut bytes = group.clone();
        bytes[3] = flags;
        bytes[range].fill(0);
        restamp(&mut bytes);
        assert_eq!(parse_frame(&bytes, CHUNK).err(), Some(FrameError::InvalidGroup));
        assert_eq!(
            parse_frame_views(&[&bytes], CHUNK).err(),
            Some(FrameError::InvalidGroup)
        );
    }
    // Clearing the extended flag shifts the payload; the lengths no longer describe the bytes.
    let mut bytes = group.clone();
    bytes[3] = 0;
    restamp(&mut bytes);
    assert!(parse_frame(&bytes, CHUNK).is_err());
    assert!(parse_frame(&group[..FRAME_EXTENDED_HEADER_BYTES - 1], CHUNK).is_err());

    let id = chunk(FrameType::S3Shared);
    let mut bytes = encode_frame(FrameType::S3Shared, id, &[1, 2, 3], 42).unwrap();
    let footer = bytes.len() - FRAME_FOOTER_BYTES;
    let prefix_crc = crowdb_common::ec_isal::crc32c_update(0, &bytes[..footer]);
    let footer_inclusive_crc = crowdb_common::ec_isal::crc32c_update(prefix_crc, &bytes[footer + 4..]);
    bytes[footer..footer + 4].copy_from_slice(&footer_inclusive_crc.to_le_bytes());
    assert_eq!(parse_frame(&bytes, id).err(), Some(FrameError::ChecksumMismatch));
    assert_eq!(
        parse_frame_views(&[&bytes], id).err(),
        Some(FrameError::ChecksumMismatch)
    );
    assert!(encode_append_group_views(CHUNK, 0, &Bytes::new(), 42).is_err());
    assert!(encode_append_group_views(CHUNK, u64::MAX, &Bytes::from_static(b"x"), 42).is_err());
}

/// The local id of a Tree page that is on no chunk: the frame type, then the page number.
const PAGE: ChunkId = local_frame_id((FrameType::BtreePage as u64) << 48, 1);

fn page_vector(name: &str) -> Vec<u8> {
    vectors()
        .find(|(found, _)| *found == name)
        .unwrap_or_else(|| panic!("{name} is absent"))
        .1
}

/// What this encoder writes for the page of `tree-page-raw`, compressed.
fn compressed_page() -> Vec<u8> {
    let raw = page_vector("tree-page-raw");
    let stored = parse_frame(&raw, PAGE).unwrap();
    let image = stored.decode().unwrap();
    let clear = stored.clear_part();
    encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        PAGE,
        clear,
        &image[clear.len()..],
        true,
        stored.write_time_debug_ms,
    )
    .unwrap()
}

/// One Tree page three times: stored as written, compressed by the C++ encoder
/// and compressed by this one. Each language reads all three; the C++ side is
/// the Tree's `page_compression_test.cpp`.
#[test]
fn both_languages_read_the_compressed_page_the_other_wrote() {
    let raw = page_vector("tree-page-raw");
    let stored = parse_frame(&raw, PAGE).unwrap();
    assert_eq!(stored.header.frame_type, FrameType::BtreePage);
    assert_eq!(stored.header.codec, FrameCodec::None);
    let image = stored.decode().unwrap();
    assert_eq!(image.len(), 4096);
    for name in ["tree-page-lz4-cpp", "tree-page-lz4-rust"] {
        let bytes = page_vector(name);
        assert!(bytes.len() < raw.len(), "{name}");
        let parsed = parse_frame(&bytes, PAGE).unwrap();
        assert_eq!(parsed.header.codec, FrameCodec::Lz4, "{name}");
        assert_eq!(parsed.clear_part(), stored.clear_part(), "{name}");
        assert_eq!(parsed.decode().unwrap(), image, "{name}");
    }
    assert_eq!(compressed_page(), page_vector("tree-page-lz4-rust"));
}

/// Regenerates `tests/data/frame-vectors.txt`; run with `--ignored --nocapture`.
/// The `tree-page-raw` and `tree-page-lz4-cpp` lines come from the Tree's
/// `PageCompression.DISABLED_PrintSharedPageVectors`.
#[test]
#[ignore = "prints the shared vectors"]
fn print_shared_vectors() {
    let hex = |bytes: &[u8]| {
        use std::fmt::Write;
        bytes.iter().fold(String::new(), |mut text, byte| {
            write!(text, "{byte:02x}").unwrap();
            text
        })
    };
    for name in [
        "wal",
        "btree-page",
        "page-index",
        "s3-dedicated",
        "s3-shared",
        "iceberg-dedicated",
        "iceberg-shared",
        "dataset-dedicated",
        "dataset-shared",
    ] {
        let frame_type = vector_type(name);
        println!(
            "{name} {}",
            hex(&encode_frame(frame_type, chunk(frame_type), &[1, 2, 3], 42).unwrap())
        );
    }
    println!("s3-shared-padded {}", hex(&padded_shared_vector()));
    println!(
        "local {}",
        hex(&encode_frame(FrameType::Wal, local_frame_id(7, 11), &[1, 2, 3], 42).unwrap())
    );
    println!(
        "clear {}",
        hex(&encode_frame_parts(
            FrameType::BtreePage,
            FrameExtension::None,
            chunk(FrameType::BtreePage),
            &[9, 8],
            &[1, 2, 3],
            false,
            42
        )
        .unwrap())
    );
    println!(
        "first {}",
        hex(
            &encode_append_group_views(CHUNK, 4096, &Bytes::from_static(&[1, 2, 3]), 42)
                .unwrap()
                .concat()
        )
    );
    let group = encode_append_group_views(
        CHUNK,
        4096,
        &Bytes::from(vec![0; MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 3]),
        42,
    )
    .unwrap();
    // The second frame of a two-frame group, re-encoded over the short payload.
    let mut header = group[3].to_vec();
    header[5..7].copy_from_slice(&3_u16.to_le_bytes());
    header[9..11].copy_from_slice(&3_u16.to_le_bytes());
    let mut frame = [header.as_slice(), &[1, 2, 3]].concat();
    let crc = crowdb_common::ec_isal::crc32c_update(0, &frame);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&CHUNK.high.to_be_bytes());
    frame.extend_from_slice(&CHUNK.low.to_be_bytes());
    frame.extend_from_slice(&[42, 0, 0, 0, 0, 0]);
    println!("continuation {}", hex(&frame));
    println!("tree-page-lz4-rust {}", hex(&compressed_page()));
}
