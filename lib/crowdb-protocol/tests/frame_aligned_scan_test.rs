// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Ordinary-mode prefix scan over objects padded to the chunk's bitmap unit.

use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{
    encode_frame, encode_stored_frame, FrameExtension, FrameHeader, FramePrefixScanner, FrameScanConfig,
    FrameScanMode, FrameScanStop, FrameType,
};

const CHUNK: ChunkId = ChunkId {
    high: 6 << 56,
    low: 9,
};
const UNIT: usize = 4096;

fn config(limit: usize, required_end: usize) -> FrameScanConfig {
    FrameScanConfig {
        chunk_id: CHUNK,
        mode: FrameScanMode::Ordinary,
        physical_start: 0,
        physical_limit: limit as u64,
        required_end: required_end as u64,
        logical_start: 0,
        max_append_bytes: 64 * 1024 * 1024,
        align: u32::try_from(UNIT).unwrap(),
    }
}

/// One single-frame object followed by zero padding to the next unit boundary.
fn padded_object(payload_len: usize, fill: u8) -> (Vec<u8>, usize) {
    let mut header = FrameHeader::plain(FrameType::S3Shared, FrameExtension::None, payload_len).unwrap();
    let encoded = header.encoded_length();
    header.padding_length = u16::try_from(encoded.next_multiple_of(UNIT) - encoded).unwrap();
    let bytes = encode_stored_frame(header, CHUNK, &[], &vec![fill; payload_len], 1).unwrap();
    (bytes, encoded)
}

fn feed(scanner: &mut FramePrefixScanner, bytes: &[u8], step: usize) -> Vec<(u64, u64)> {
    let mut extents = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() && scanner.stop() == FrameScanStop::Running {
        let end = (offset + step).min(bytes.len());
        let mut consumed = offset;
        while consumed < end && scanner.stop() == FrameScanStop::Running {
            let batch = scanner.push(consumed as u64, &bytes[consumed..end], 16).unwrap();
            extents.extend(
                batch
                    .extents
                    .iter()
                    .map(|extent| (extent.physical_offset, extent.physical_length)),
            );
            consumed += batch.consumed;
        }
        offset = end;
    }
    extents
}

#[test]
fn padding_between_aligned_objects_is_skipped_and_counted_in_the_prefix() {
    let (first, _) = padded_object(1000, 0x31);
    let (second, _) = padded_object(5000, 0x32);
    assert_eq!((first.len(), second.len()), (UNIT, 2 * UNIT));
    let mut image = [first, second].concat();
    let written = image.len();
    image.resize(written + 2 * UNIT, 0);

    for step in [1, 7, 4096, image.len()] {
        let mut scanner = FramePrefixScanner::new(config(image.len(), written)).unwrap();
        let extents = feed(&mut scanner, &image, step);
        assert_eq!(
            extents,
            vec![(0, UNIT as u64), (UNIT as u64, (2 * UNIT) as u64)],
            "step {step}"
        );
        let summary = scanner.finish().unwrap();
        assert_eq!(summary.stop, FrameScanStop::NotOfChunk);
        assert_eq!(summary.physical_end, written as u64);
        assert_eq!(summary.logical_end, 6000);
    }
}

#[test]
fn exactly_filled_units_need_no_padding_and_reach_exact_capacity() {
    let overhead = FrameHeader::plain(FrameType::S3Shared, FrameExtension::None, 0)
        .unwrap()
        .encoded_length();
    let (first, _) = padded_object(UNIT - overhead, 0x31);
    let (second, _) = padded_object(2 * UNIT - overhead, 0x32);
    let image = [first, second].concat();
    let mut scanner = FramePrefixScanner::new(config(image.len(), image.len())).unwrap();
    assert_eq!(feed(&mut scanner, &image, 512).len(), 2);
    let summary = scanner.finish().unwrap();
    assert_eq!(summary.stop, FrameScanStop::ExactCapacity);
    assert_eq!(summary.physical_end, image.len() as u64);
}

#[test]
fn shared_padding_ignores_even_a_valid_frame_of_the_same_chunk() {
    let full = encode_frame(
        FrameType::S3Shared,
        CHUNK,
        &vec![0x55; crowdb_protocol::frame::MAX_FRAME_PAYLOAD_BYTES],
        1,
    )
    .unwrap();
    let (mut first, encoded) = padded_object(1000, 0x31);
    let (next, _) = padded_object(100, 0x32);
    let decoy = encode_frame(FrameType::S3Shared, CHUNK, b"valid frame in padding", 1).unwrap();
    let padding = &mut first[encoded..];
    padding.fill(0xa5);
    padding[..decoy.len()].copy_from_slice(&decoy);
    let second = full.len() + UNIT;
    let image = [full.clone(), first, next].concat();
    for step in [1, 37, UNIT, image.len()] {
        let mut scanner = FramePrefixScanner::new(config(image.len(), image.len())).unwrap();
        assert_eq!(
            feed(&mut scanner, &image, step),
            vec![
                (0, full.len() as u64),
                (full.len() as u64, UNIT as u64),
                (second as u64, UNIT as u64),
            ]
        );
        assert_eq!(scanner.finish().unwrap().stop, FrameScanStop::ExactCapacity);
    }
}

#[test]
fn scan_without_chunk_alignment_uses_the_declared_span() {
    let (padded, _) = padded_object(1000, 0x31);
    let plain = encode_frame(FrameType::S3Shared, CHUNK, b"next", 1).unwrap();
    let image = [padded, plain.clone()].concat();
    let mut unaligned = config(image.len(), image.len());
    unaligned.align = 0;
    let mut scanner = FramePrefixScanner::new(unaligned).unwrap();
    assert_eq!(
        feed(&mut scanner, &image, 1),
        vec![(0, UNIT as u64), (UNIT as u64, plain.len() as u64)]
    );
    assert_eq!(scanner.finish().unwrap().physical_end, image.len() as u64);
}

#[test]
fn declared_padding_must_fit_inside_the_chunk_and_match_its_bitmap_geometry() {
    let (bytes, end) = padded_object(100, 3);
    let mut bounded = config(bytes.len() - 1, 0);
    bounded.align = 0;
    let mut scanner = FramePrefixScanner::new(bounded).unwrap();
    assert!(feed(&mut scanner, &bytes[..end], 9).is_empty());
    assert_eq!(scanner.finish().unwrap().physical_end, 0);
    let plain = encode_frame(FrameType::S3Shared, CHUNK, &[3; 100], 1).unwrap();
    let mut scanner = FramePrefixScanner::new(config(UNIT, UNIT)).unwrap();
    assert!(scanner.push(0, &plain, 1).is_err());
}

#[test]
fn tree_pack_scan_skips_nonzero_alignment_and_embedded_frames() {
    for kind in [FrameType::BtreePage, FrameType::PageIndex] {
        let owner = ChunkId {
            high: (kind as u64) << 56,
            low: 7,
        };
        let frame = |value| {
            let header = FrameHeader::plain(kind, FrameExtension::None, 17).unwrap();
            encode_stored_frame(header, owner, &[], &[value; 17], 42).unwrap()
        };
        let first = frame(1);
        let fake = frame(2);
        let mut image = first.clone();
        image.resize(UNIT, 0xa5);
        image[first.len()..first.len() + fake.len()].copy_from_slice(&fake);
        image.extend(frame(3));
        image.resize(2 * UNIT, 0x71);
        let mut setup = config(image.len(), image.len());
        setup.chunk_id = owner;
        for step in [1, UNIT, 2 * UNIT] {
            let mut scanner = FramePrefixScanner::new(setup).unwrap();
            assert_eq!(
                feed(&mut scanner, &image, step),
                [(0, first.len() as u64), (UNIT as u64, first.len() as u64)]
            );
            assert_eq!(scanner.finish().unwrap().physical_end, (2 * UNIT) as u64);
        }
    }
}
