// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_protocol::frame::{
    encode_stored_frame, FrameError, FrameExtension, FrameHeader, FrameScanConfig, FrameType,
};

/// Bytes that are not a frame of the chunk. Past the required end the prefix
/// ends before them, with whatever came before; with them required, the
/// observation fails at `offset`.
fn assert_not_of_chunk(
    config: FrameScanConfig,
    bytes: &[u8],
    offset: usize,
    fragment: usize,
    extents: usize,
) {
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    Test::feed(&mut scanner, bytes, fragment, extents).unwrap();
    let summary = scanner.finish().unwrap();
    assert_eq!(
        (summary.stop, summary.physical_end),
        (FrameScanStop::NotOfChunk, offset as u64)
    );
    let mut required = config;
    required.required_end = bytes.len() as u64;
    let mut scanner = FramePrefixScanner::new(required).unwrap();
    assert!(matches!(
        Test::feed(&mut scanner, bytes, fragment, extents),
        Err(FrameScanError::Frame { offset: at, .. }) if at == offset as u64
    ));
    assert_eq!(scanner.stop(), FrameScanStop::Failed);
    assert!(matches!(scanner.finish(), Err(FrameScanError::FailedObservation)));
}

/// Only a frame whose checksum and chunk id both match is the chunk's data.
/// A block keeps what its previous owner wrote, so anything else past the
/// required end is where the chunk's data ends, not a damaged replica.
#[test]
fn a_frame_with_a_wrong_checksum_or_chunk_id_ends_the_prefix_and_fails_only_where_data_is_required() {
    let first = Test::group(0, 1);
    let second = Test::group(first.len(), 1);
    // A payload byte, and the last byte of the id: the write time follows it.
    for offset in [27, second.len() - 7] {
        let mut bad = second.clone();
        bad[offset] ^= 1;
        let bytes = [first.as_slice(), bad.as_slice()].concat();
        assert_not_of_chunk(Test::config(bytes.len()), &bytes, first.len(), 1024, 16);
    }
}

#[test]
fn wrong_roles_and_unsupported_revisions_are_not_frames_of_the_chunk() {
    let mut unsupported = Test::group(0, 1);
    unsupported[..2].copy_from_slice(&0x0302_u16.to_le_bytes());
    // A Stream frame without a frame extension is not part of any append.
    let ordinary = encode_stored_frame(
        FrameHeader::plain(FrameType::Stream, FrameExtension::None, 4).unwrap(),
        Test::CHUNK,
        &[],
        b"data",
        1,
    )
    .unwrap();
    for bytes in [unsupported, ordinary] {
        assert_not_of_chunk(Test::config(bytes.len()), &bytes, 0, 1024, 16);
    }
    let bytes = Test::group(0, 1);
    let mut config = Test::config(bytes.len());
    config.mode = FrameScanMode::Ordinary;
    assert_not_of_chunk(config, &bytes, 0, 1024, 16);
}

#[test]
fn a_header_that_claims_more_than_the_allocated_capacity_is_not_a_frame_of_the_chunk() {
    let mut bytes = Test::group(0, 1);
    bytes[5..7].copy_from_slice(&100_u16.to_le_bytes());
    let mut scanner = FramePrefixScanner::new(Test::config(bytes.len())).unwrap();
    Test::feed(&mut scanner, &bytes, 1024, 16).unwrap();
    assert_eq!(scanner.finish().unwrap().stop, FrameScanStop::NotOfChunk);
    let mut config = Test::config(bytes.len());
    config.required_end = bytes.len() as u64;
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    assert!(matches!(
        Test::feed(&mut scanner, &bytes, 1024, 16),
        Err(FrameScanError::Frame {
            source: FrameError::InvalidRegionLength,
            ..
        })
    ));
}

#[test]
fn grouped_checkpoints_must_be_covered_exact_append_boundaries() {
    let first = Test::group(0, 1);
    let bytes = [first.clone(), Test::group(first.len(), 1)].concat();
    let mut config = Test::config(bytes.len());
    config.required_end = first.len() as u64 + 1;
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    assert!(matches!(
        Test::feed(&mut scanner, &bytes, 1024, 16),
        Err(FrameScanError::CheckpointBoundary { .. })
    ));
    let mut bytes = Test::group(0, 1);
    bytes.resize(100, 0);
    config.physical_limit = bytes.len() as u64;
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    assert!(matches!(
        Test::feed(&mut scanner, &bytes, 1024, 16),
        Err(FrameScanError::RequiredPrefix { .. })
    ));
}

#[test]
fn declared_group_limits_and_arithmetic_overflow_stop_the_scan_without_allocating_group_payloads() {
    let bytes = Test::group(0, MAX_FRAME_EXTENDED_PAYLOAD_BYTES + 1);
    let mut config = Test::config(bytes.len());
    config.max_append_bytes = 1;
    // An append larger than the chunk takes is not one of its appends.
    assert_not_of_chunk(config, &bytes, 0, 65536, 1);
    let mut config = Test::config(bytes.len());
    config.logical_start = u64::MAX;
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    assert!(matches!(
        Test::feed(&mut scanner, &bytes, 65536, 1),
        Err(FrameScanError::Frame {
            source: FrameError::LengthOverflow,
            ..
        })
    ));
}

#[test]
fn input_and_output_budgets_reject_gaps_and_unbounded_batches() {
    let bytes = Test::group(0, 1);
    let mut scanner = FramePrefixScanner::new(Test::config(bytes.len())).unwrap();
    assert!(matches!(
        scanner.push(1, &bytes[..1], 1),
        Err(FrameScanError::OutOfOrder)
    ));
    for budget in [0, 1025] {
        let mut scanner = FramePrefixScanner::new(Test::config(bytes.len())).unwrap();
        assert!(matches!(
            scanner.push(0, &bytes, budget),
            Err(FrameScanError::InvalidBounds)
        ));
    }
    let mut config = Test::config(1024 * 1024 + 1);
    let mut scanner = FramePrefixScanner::new(config).unwrap();
    assert!(matches!(
        scanner.push(0, &vec![0; 1024 * 1024 + 1], 1),
        Err(FrameScanError::InvalidBounds)
    ));
    config.required_end = config.physical_limit + 1;
    assert!(FramePrefixScanner::new(config).is_err());
}
