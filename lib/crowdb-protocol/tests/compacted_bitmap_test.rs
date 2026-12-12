// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unit tests for compacted Shared chunk `stored_bitmap` mapping, rank/select,
//! range clearing, and metadata codec round-trip.

use crowdb_protocol::chunk_bitmap::{
    bit_is_set, build_stored_bitmap, clear_range, is_compacted, is_compacted_strip_well_formed,
    logical_range_to_physical, max_shared_chunk_bytes, max_shared_chunk_kb, physical_unit_to_logical,
    popcount, rank_ones, select_one, strip_live_logical_units, strip_logical_bytes, zeroed,
    BITMAP_UNIT_BYTES, MAX_SHARED_BITMAP_UNITS, SHARED_COARSE_UNIT_BYTES,
};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkStrip, ChunkType};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::{decode_chunk_record, encode_chunk_record};

#[test]
fn shared_chunk_capacity_limits_cap_both_classes_at_8192_units() {
    assert_eq!(MAX_SHARED_BITMAP_UNITS, 8_192);
    assert_eq!(max_shared_chunk_bytes(BITMAP_UNIT_BYTES), 32 * 1024 * 1024);
    assert_eq!(max_shared_chunk_kb(BITMAP_UNIT_BYTES), 32 * 1024);
    assert_eq!(
        max_shared_chunk_bytes(SHARED_COARSE_UNIT_BYTES),
        256 * 1024 * 1024
    );
    assert_eq!(max_shared_chunk_kb(SHARED_COARSE_UNIT_BYTES), 256 * 1024);
}

#[test]
fn stored_bitmap_rank_select_and_logical_to_physical_translation() {
    let unit = BITMAP_UNIT_BYTES;
    let logical_units = vec![5, 6, 7, 20, 21, 100];
    let (offset_kb, logical_count, stored) = build_stored_bitmap(&logical_units, unit).unwrap();
    assert_eq!(offset_kb, 5 * 4);
    assert_eq!(logical_count, 96);
    assert_eq!(stored.len(), 12);
    assert_eq!(popcount(&stored), 6);

    let mut usage = zeroed(1024, unit).unwrap();
    for phys in 0..6_u32 {
        usage[(phys / 8) as usize] |= 1_u8 << (phys % 8);
    }
    let strip = ChunkStrip {
        chunk_offset: offset_kb,
        strip_sequence: 4,
        unit_kb: 1024,
        capacity: 1024,
        sealed_length: 6 * 4,
        usage_bitmap: usage,
        logical_unit_count: logical_count,
        stored_bitmap: stored,
        ..ChunkStrip::default()
    };
    assert!(is_compacted(&strip));
    assert!(is_compacted_strip_well_formed(&strip, unit));
    assert_eq!(strip_logical_bytes(&strip, unit), Some((5 * 4096, 101 * 4096)));

    // Contiguous live object [5, 8) maps to physical [0, 3) including unaligned sub-ranges.
    assert_eq!(
        logical_range_to_physical(&strip, unit, 5 * 4096 + 123, 7 * 4096 + 777),
        Some((123, 2 * 4096 + 777))
    );
    // Second run [20, 22) maps to physical [3, 5).
    assert_eq!(
        logical_range_to_physical(&strip, unit, 20 * 4096, 22 * 4096),
        Some((3 * 4096, 5 * 4096))
    );
    // Isolated unit 100 maps to physical unit 5.
    assert_eq!(
        logical_range_to_physical(&strip, unit, 100 * 4096 + 10, 100 * 4096 + 50),
        Some((5 * 4096 + 10, 5 * 4096 + 50))
    );
    // Any overlap with a removed hole returns None.
    assert_eq!(logical_range_to_physical(&strip, unit, 7 * 4096, 9 * 4096), None);
    assert_eq!(
        logical_range_to_physical(&strip, unit, 10 * 4096, 11 * 4096),
        None
    );

    // Reverse select_one maps every physical unit back to its exact logical unit.
    for (phys, &expected_logical) in logical_units.iter().enumerate() {
        let phys_u32 = u32::try_from(phys).unwrap();
        assert_eq!(
            physical_unit_to_logical(&strip, unit, phys_u32),
            Some(expected_logical)
        );
        assert_eq!(
            select_one(&strip.stored_bitmap, phys_u32),
            Some(expected_logical - 5)
        );
        assert_eq!(rank_ones(&strip.stored_bitmap, expected_logical - 5), phys_u32);
    }
    assert_eq!(physical_unit_to_logical(&strip, unit, 6), None);
    assert_eq!(strip_live_logical_units(&strip, unit), Some(logical_units));
}

#[test]
fn clear_range_on_compacted_strip_clears_physical_bits_and_folds_on_round_two() {
    let unit = BITMAP_UNIT_BYTES;
    let initial_units = vec![0, 1, 10, 11, 12, 50];
    let (offset_kb, logical_count, stored) = build_stored_bitmap(&initial_units, unit).unwrap();
    let mut usage = zeroed(1024, unit).unwrap();
    for phys in 0..6_u32 {
        usage[(phys / 8) as usize] |= 1_u8 << (phys % 8);
    }
    let mut chunk = Chunk {
        id: Some(ChunkId {
            high: (u64::from(ChunkType::S3Shared as u8) << 56) | 7,
            low: 9,
        }),
        state: ChunkState::Sealed as i32,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: unit,
        capacity: 32 * 1024,
        strips: vec![ChunkStrip {
            chunk_offset: offset_kb,
            strip_sequence: 10,
            unit_kb: 1024,
            capacity: 1024,
            sealed_length: 6 * 4,
            usage_bitmap: usage,
            logical_unit_count: logical_count,
            stored_bitmap: stored.clone(),
            ..ChunkStrip::default()
        }],
        ..Chunk::default()
    };

    // Clearing a logical range that was already removed during compaction is a no-op.
    assert!(!clear_range(&mut chunk, 3 * 4096, 8 * 4096));
    // Clear units [10, 12) (physical units 2 and 3).
    assert!(clear_range(&mut chunk, 10 * 4096, 12 * 4096));
    // stored_bitmap stays untouched so physical offsets of surviving units never drift.
    assert_eq!(chunk.strips[0].stored_bitmap, stored);
    assert!(bit_is_set(&chunk.strips[0].usage_bitmap, 0));
    assert!(bit_is_set(&chunk.strips[0].usage_bitmap, 1));
    assert!(!bit_is_set(&chunk.strips[0].usage_bitmap, 2));
    assert!(!bit_is_set(&chunk.strips[0].usage_bitmap, 3));
    assert!(bit_is_set(&chunk.strips[0].usage_bitmap, 4));
    assert!(bit_is_set(&chunk.strips[0].usage_bitmap, 5));
    // Repeated clear is idempotent.
    assert!(!clear_range(&mut chunk, 10 * 4096, 12 * 4096));

    // Round-2 compaction folds live units directly into a single-level stored_bitmap.
    let round2_live = strip_live_logical_units(&chunk.strips[0], unit).unwrap();
    assert_eq!(round2_live, vec![0, 1, 12, 50]);
    let (r2_off, r2_cnt, r2_stored) = build_stored_bitmap(&round2_live, unit).unwrap();
    assert_eq!((r2_off, r2_cnt, popcount(&r2_stored)), (0, 51, 4));
    assert!(r2_stored.len() <= 1024);

    // Metadata codec round-trips compacted strip fields intact.
    let bytes = encode_chunk_record(&chunk).unwrap();
    let decoded = decode_chunk_record(&bytes).unwrap();
    assert_eq!(decoded, chunk);
}

#[test]
fn malformed_compacted_strip_variants_are_rejected() {
    let unit = BITMAP_UNIT_BYTES;
    let (offset_kb, logical_count, stored) = build_stored_bitmap(&[4, 8], unit).unwrap();
    let mut usage = zeroed(1024, unit).unwrap();
    usage[0] = 0b0000_0011;
    let valid = ChunkStrip {
        chunk_offset: offset_kb,
        capacity: 1024,
        sealed_length: 8,
        usage_bitmap: usage,
        logical_unit_count: logical_count,
        stored_bitmap: stored,
        ..ChunkStrip::default()
    };
    assert!(is_compacted_strip_well_formed(&valid, unit));

    // Wrong sealed_length.
    let mut bad_sealed = valid.clone();
    bad_sealed.sealed_length = 12;
    assert!(!is_compacted_strip_well_formed(&bad_sealed, unit));

    // Trailing set bit beyond logical_unit_count in stored_bitmap.
    let mut bad_tail = valid.clone();
    *bad_tail.stored_bitmap.last_mut().unwrap() |= 0b1000_0000;
    assert!(!is_compacted_strip_well_formed(&bad_tail, unit));

    // usage_bitmap has bit set beyond stored_units (2).
    let mut bad_usage = valid.clone();
    bad_usage.usage_bitmap[0] = 0b0000_0111;
    assert!(!is_compacted_strip_well_formed(&bad_usage, unit));

    // Whole-chunk worst-case checkerboard (every alternate unit in 8192 units) stays <= 1 KiB.
    let checkerboard: Vec<u32> = (0..MAX_SHARED_BITMAP_UNITS).step_by(2).collect();
    let (_, count, bitmap) = build_stored_bitmap(&checkerboard, unit).unwrap();
    assert_eq!(count, MAX_SHARED_BITMAP_UNITS - 1);
    assert_eq!(bitmap.len(), 1024);
}
