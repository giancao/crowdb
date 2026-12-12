// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A non-default `DiskDB` allocation unit drives every strip offset, size and
//! physical position.

mod common;

use bytes::Bytes;
use common::cluster::{seed_hardware_with_unit_size, seeded_dg_ids, ChunkdbHarness, DiskdbServer, KvCluster};
use common::diskio_stub::TestDiskio;
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_protocol::chunk_bitmap::{is_well_formed, BITMAP_UNIT_BYTES};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkType, MirrorStrip, Strip, StripType};

const UNIT_KB: u32 = 512;
const WIDE_UNITS: u32 = 4;
const COPIES: usize = 2;

fn mirror(strip: &crowdb_protocol::chunkdb::rpc::ChunkStrip) -> &MirrorStrip {
    let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
        panic!("expected a mirror strip");
    };
    mirror
}

/// Every byte encodes its logical position, so a misplaced range cannot match.
fn logical_byte(position: usize) -> u8 {
    u8::try_from((position / 4096 * 31 + position) % 251).unwrap()
}

/// Read a logical chunk range from one mirror copy, crossing strips as needed.
async fn read_copy(io: &ConversionDiskIo, chunk: &Chunk, copy: usize, start: usize, end: usize) -> Vec<u8> {
    let mut data = Vec::new();
    for strip in &chunk.strips {
        let strip_start = strip.chunk_offset as usize * 1024;
        let strip_end = strip_start + strip.capacity as usize * 1024;
        let (from, to) = (start.max(strip_start), end.min(strip_end));
        if from < to {
            let bytes = io
                .read_segment_range(
                    &mirror(strip).segments[copy],
                    u64::from(strip.unit_kb) * 1024,
                    u64::try_from(from - strip_start).unwrap(),
                    u32::try_from(to - from).unwrap(),
                )
                .await
                .unwrap();
            data.extend_from_slice(&bytes);
        }
    }
    data
}

#[tokio::test]
async fn half_mebibyte_units_place_std_and_wide_strips_by_their_own_geometry() {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware_with_unit_size(&hardware, UNIT_KB * 1024).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let registry = cluster.make_service_registry_client();
    let mut disks = Vec::new();
    for (index, group) in seeded_dg_ids().into_iter().enumerate() {
        let index = u64::try_from(index).unwrap();
        disks.push(TestDiskio::start(&registry, 9000 + index, 100 + index, 10 + index, group).await);
    }
    let io = ConversionDiskIo::connect(&registry, &hardware).await.unwrap();

    let allocated = harness
        .handler
        .allocate_chunk_owned(
            None,
            UNIT_KB,
            1,
            StripType::Mirror,
            0,
            0,
            u32::try_from(COPIES).unwrap(),
            ChunkType::S3Shared,
            17,
            30_000,
            Vec::new(),
            BITMAP_UNIT_BYTES,
        )
        .await
        .unwrap();
    let id = allocated.id.unwrap();
    harness
        .handler
        .append_chunk(
            &id,
            allocated.modify_ts,
            1,
            StripType::Mirror,
            0,
            0,
            u32::try_from(COPIES).unwrap(),
            WIDE_UNITS,
        )
        .await
        .unwrap();
    let chunk = harness.store.get_chunk(&id).await.unwrap();

    // A 1 MiB assumption would start the wide strip at 1,024 KiB and size it
    // 4,096 KiB; the recorded geometry follows the 512 KiB unit instead.
    assert_eq!(chunk.strips.len(), 2);
    for (strip, (units, offset_kb)) in chunk.strips.iter().zip([(1, 0), (WIDE_UNITS, UNIT_KB)]) {
        assert_eq!(strip.unit_kb, UNIT_KB);
        assert_eq!(strip.chunk_offset, offset_kb);
        assert_eq!(strip.capacity, units * UNIT_KB);
        let bitmap_bytes = usize::try_from(units * UNIT_KB * 1024 / BITMAP_UNIT_BYTES / 8).unwrap();
        assert_eq!(strip.usage_bitmap, vec![0; bitmap_bytes]);
        assert!(is_well_formed(
            &strip.usage_bitmap,
            strip.capacity,
            BITMAP_UNIT_BYTES
        ));
        let segments = &mirror(strip).segments;
        assert_eq!(segments.len(), COPIES);
        assert!(segments.iter().all(|segment| segment.unit_count == units));
    }

    assert_disjoint_physical_ranges(&chunk);
    assert_round_trip(&io, &chunk).await;
}

/// Physical ranges on one disk zone never overlap at the real unit size.
fn assert_disjoint_physical_ranges(chunk: &Chunk) {
    let mut ranges: Vec<_> = chunk
        .strips
        .iter()
        .flat_map(|strip| {
            mirror(strip).segments.iter().map(|segment| {
                let start = segment.unit_offset * u64::from(UNIT_KB) * 1024;
                let end = start + u64::from(segment.unit_count) * u64::from(UNIT_KB) * 1024;
                (segment.disk_id.unwrap().low, segment.zone_index, start, end)
            })
        })
        .collect();
    ranges.sort_unstable();
    for pair in ranges.windows(2) {
        assert!(
            pair[0].0 != pair[1].0 || pair[0].1 != pair[1].1 || pair[0].3 <= pair[1].2,
            "{pair:?}"
        );
    }
}

/// Write every logical byte to both copies, then read across the std/wide boundary and back.
async fn assert_round_trip(io: &ConversionDiskIo, chunk: &Chunk) {
    let total = chunk
        .strips
        .iter()
        .map(|strip| strip.capacity as usize * 1024)
        .sum::<usize>();
    assert_eq!(total, (1 + WIDE_UNITS as usize) * UNIT_KB as usize * 1024);
    let logical: Vec<u8> = (0..total).map(logical_byte).collect();
    for strip in &chunk.strips {
        let start = strip.chunk_offset as usize * 1024;
        let data = Bytes::copy_from_slice(&logical[start..start + strip.capacity as usize * 1024]);
        for segment in &mirror(strip).segments {
            io.write_segment(segment, u64::from(strip.unit_kb) * 1024, data.clone())
                .await
                .unwrap();
        }
    }

    let boundary = UNIT_KB as usize * 1024;
    for copy in 0..COPIES {
        assert_eq!(
            read_copy(io, chunk, copy, boundary - 7, boundary + 4096 + 7).await,
            logical[boundary - 7..boundary + 4096 + 7]
        );
        assert_eq!(read_copy(io, chunk, copy, 0, total).await, logical);
    }
}
