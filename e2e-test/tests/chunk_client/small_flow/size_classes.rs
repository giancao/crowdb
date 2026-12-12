// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_chunk_client::{reclaim_location, ReclaimOutcome};

// Interleave the classes. Objects 2 and 3 straddle the strict 0.9 cutoff.
const SIZES: [usize; 8] = [8192, 256 * KIB, 36_408, 36_409, 5000, 65_000, 8193, 40_000];
const UNITS: [u64; 8] = [4096, 32768, 4096, 32768, 4096, 32768, 4096, 32768];

async fn write_classes(stack: &E2eStack) -> Vec<Location> {
    let mut locations = Vec::new();
    let mut ends = [0_u64; 2];
    let mut fixed_bytes = 0;
    let mut padding_by_class = [0_u64; 2];
    for (index, (&size, &unit)) in SIZES.iter().zip(&UNITS).enumerate() {
        let mut writer = stack
            .client
            .prepare_shared_object_write_for_key(size, b"same-route")
            .await
            .unwrap();
        writer
            .on_data(Bytes::from(vec![u8::try_from(index).unwrap(); size]))
            .await
            .unwrap();
        let loc = writer.on_finish().await.unwrap().remove(0);
        let class = usize::from(unit == 32768);
        let chunk = stack.query_chunk(&loc).await;
        assert_eq!(u64::from(chunk.bitmap_unit_bytes), unit);
        assert_eq!(chunk.state, ChunkState::Active as i32);
        assert_eq!(loc.offset, ends[class]);
        let allocated = loc.length.next_multiple_of(unit);
        assert_eq!(allocated - loc.length, u64::from(loc.padding_length));
        assert_eq!(chunk.strips[0].usage_bitmap.len() as u64, MIB as u64 / unit / 8);
        ends[class] += allocated;
        fixed_bytes += loc.length.next_multiple_of(4096);
        padding_by_class[class] += u64::from(loc.padding_length);
        locations.push(loc);
        assert_eq!(locations[index].chunk_id, locations[class].chunk_id);
    }
    assert_ne!(locations[0].chunk_id, locations[1].chunk_id);
    let metrics = stack.client.small_write_metrics();
    assert_eq!(metrics.active_pipelines, 1);
    assert_eq!(metrics.reserved_bytes, 0);
    let exported =
        crowdb_access_s3::metrics::S3Metrics::default().render_prometheus(None, Some(&stack.client));
    for (index, unit, class) in [(0, 4096, metrics.bitmap_4k), (1, 32768, metrics.bitmap_32k)] {
        assert_eq!(class.objects, 4);
        assert_eq!(class.encoded_bytes + class.padding_bytes, ends[index]);
        assert_eq!(class.padding_bytes, padding_by_class[index]);
        for (field, value) in [
            ("objects", class.objects),
            ("encoded_bytes", class.encoded_bytes),
            ("padding_bytes", class.padding_bytes),
        ] {
            let line = format!("crowdb_s3_shared_{field}_total{{bitmap_unit_bytes=\"{unit}\"}} {value}");
            assert!(exported.lines().any(|actual| actual == line), "missing {line}");
        }
    }
    let padding_bytes: u64 = padding_by_class.iter().sum();
    eprintln!("4k_baseline={fixed_bytes} occupied_4k={} occupied_32k={} padding={padding_bytes} pipelines={} reserved={} shadow={}", ends[0], ends[1], metrics.active_pipelines, metrics.reserved_bytes, metrics.shadow_bytes);
    // Retire the final coarse object while the writer owns the cursor.
    let tail = locations.last().unwrap();
    let (allocator, _) = real_write_parts(stack).await;
    assert_eq!(
        reclaim_location(allocator.as_ref(), tail).await.unwrap(),
        ReclaimOutcome::Accepted
    );
    let active = stack.query_chunk(tail).await;
    assert_eq!(active.acknowledged_cursor, ends[1]);
    assert_eq!(active.state, ChunkState::Active as i32);
    stack.client.shutdown_small_writes().await.unwrap();
    locations
}

#[tokio::test]
#[ignore = "requires the owned file-backed restart fixture"]
async fn interleaved_classes_preserve_locations_and_retire_only_owned_units_after_restart() {
    let stack = E2eStack::start(SmallWritePolicy {
        object_limit: 256 * KIB,
        chunk_capacity: 64 * MIB as u64,
        conversion_enabled: false,
        small_strip_prefetch_count: 1,
        ..policy()
    })
    .await;
    let path = std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap())
        .join("shared-locations.json");
    if std::env::var("CROWDB_E2E_PHASE").as_deref() == Ok("write") {
        let locations = write_classes(&stack).await;
        std::fs::write(path, serde_json::to_vec(&locations).unwrap()).unwrap();
        return;
    }
    let locations: Vec<Location> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let (allocator, _) = real_write_parts(&stack).await;
    let tail = locations.last().unwrap();
    let sealed = stack.query_chunk(tail).await;
    for bit in tail.offset / 32768..sealed.acknowledged_cursor / 32768 {
        assert_eq!(
            sealed.strips[0].usage_bitmap[usize::try_from(bit / 8).unwrap()] & (1 << (bit % 8)),
            0
        );
    }
    for (index, loc) in locations[..locations.len() - 1].iter().enumerate() {
        let body = stack
            .client
            .read_object(std::slice::from_ref(loc))
            .await
            .unwrap()
            .concat();
        assert_eq!(body, vec![u8::try_from(index).unwrap(); SIZES[index]]);
    }
    for index in [2, 3] {
        let loc = &locations[index];
        let unit = UNITS[index];
        let chunk = stack.query_chunk(loc).await;
        assert_eq!(chunk.state, ChunkState::Sealed as i32);
        assert_eq!(u64::from(chunk.bitmap_unit_bytes), unit);
        let mut expected = chunk.strips[0].usage_bitmap.clone();
        for bit in loc.offset / unit..(loc.offset + loc.length).div_ceil(unit) {
            let byte = &mut expected[usize::try_from(bit / 8).unwrap()];
            let mask = 1 << (bit % 8);
            assert_ne!(*byte & mask, 0);
            *byte &= !mask;
        }
        for _ in 0..2 {
            assert_eq!(
                reclaim_location(allocator.as_ref(), loc).await.unwrap(),
                ReclaimOutcome::Accepted
            );
            assert_eq!(stack.query_chunk(loc).await.strips[0].usage_bitmap, expected);
        }
    }
    for index in [0, 1, 4, 5, 6] {
        let data = stack
            .client
            .read_object(std::slice::from_ref(&locations[index]))
            .await
            .unwrap()
            .concat();
        assert_eq!(data, vec![u8::try_from(index).unwrap(); SIZES[index]]);
    }
}
