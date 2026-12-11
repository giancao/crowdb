// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bitmap chunks start with exact-length all-zero strip bitmaps.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, UNIT_SIZE_BYTES};
use std::sync::Arc;

use crowdb_chunkdb::lifecycle::{
    LifecycleError, LifecycleHandler, ReservationFence, ReservationUpdate, ReserveGroupSpec,
};
use crowdb_protocol::chunk_bitmap::{is_well_formed, BITMAP_UNIT_BYTES};
use crowdb_protocol::chunkdb::rpc::{ChunkType, StripReservationAction, StripType};
use crowdb_protocol::common::ChunkId;

#[tokio::test]
async fn bitmap_types_allocate_and_append_zeroed_bitmaps_and_reject_mismatched_units() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let unit_kb = UNIT_SIZE_BYTES / 1024;
    for (chunk_type, unit) in [
        (ChunkType::BtreePage, BITMAP_UNIT_BYTES),
        (ChunkType::PageIndex, BITMAP_UNIT_BYTES),
        (ChunkType::S3Shared, BITMAP_UNIT_BYTES),
        (ChunkType::S3Shared, 32 * 1024),
        (ChunkType::IcebergTableShared, BITMAP_UNIT_BYTES),
        (ChunkType::IcebergTableShared, 32 * 1024),
        (ChunkType::DatasetShared, BITMAP_UNIT_BYTES),
        (ChunkType::DatasetShared, 32 * 1024),
    ] {
        let expected_bytes = usize::try_from(UNIT_SIZE_BYTES / unit / 8).unwrap();
        let chunk = harness
            .handler
            .allocate_chunk_owned(
                None,
                unit_kb,
                2,
                StripType::Mirror,
                0,
                0,
                3,
                chunk_type,
                17,
                30_000,
                Vec::new(),
                unit,
            )
            .await
            .unwrap();
        assert_eq!(chunk.bitmap_unit_bytes, unit);
        for strip in &chunk.strips {
            assert_eq!(strip.usage_bitmap, vec![0; expected_bytes]);
            assert!(is_well_formed(&strip.usage_bitmap, strip.capacity, unit));
        }
        let id = chunk.id.unwrap();
        assert_eq!(harness.store.get_chunk(&id).await.unwrap(), chunk);

        let appended = harness
            .handler
            .append_chunk(&id, chunk.modify_ts, 1, StripType::Mirror, 0, 0, 3, 1)
            .await
            .unwrap();
        assert_eq!(appended.strips.len(), 1);
        let persisted = harness.store.get_chunk(&id).await.unwrap();
        assert_eq!(persisted.bitmap_unit_bytes, unit);
        assert_eq!(persisted.strips.len(), 3);
        assert!(persisted
            .strips
            .iter()
            .all(|strip| strip.usage_bitmap == vec![0; expected_bytes]));
    }

    let dedicated = harness
        .handler
        .allocate_chunk(
            None,
            unit_kb,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Dedicated,
            0,
            0,
        )
        .await
        .unwrap();
    assert_eq!(dedicated.bitmap_unit_bytes, 0);
    assert!(dedicated.strips.iter().all(|strip| strip.usage_bitmap.is_empty()));
}

/// The types without a bitmap allocate none, and a unit that does not belong
/// to the type, either way round, is refused.
#[tokio::test]
async fn types_without_a_bitmap_allocate_none_and_mismatched_units_are_rejected() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let unit_kb = UNIT_SIZE_BYTES / 1024;
    // A stream chunk names its owner.
    for chunk_type in [
        ChunkType::IcebergTableDedicated,
        ChunkType::DatasetDedicated,
        ChunkType::Stream,
        ChunkType::Wal,
    ] {
        let plain = harness
            .handler
            .allocate_chunk_owned(
                None,
                unit_kb,
                1,
                StripType::Mirror,
                0,
                0,
                3,
                chunk_type,
                17,
                30_000,
                owner_key(chunk_type),
                0,
            )
            .await
            .unwrap();
        assert_eq!(plain.bitmap_unit_bytes, 0, "{chunk_type:?}");
        assert!(plain.strips.iter().all(|strip| strip.usage_bitmap.is_empty()));
    }

    for (chunk_type, unit) in [
        (ChunkType::S3Shared, 0),
        (ChunkType::BtreePage, 0),
        (ChunkType::PageIndex, 0),
        (ChunkType::IcebergTableShared, 0),
        (ChunkType::DatasetShared, 0),
        (ChunkType::S3Shared, 16 * 1024),
        (ChunkType::BtreePage, 32 * 1024),
        (ChunkType::PageIndex, 32 * 1024),
        (ChunkType::S3Dedicated, BITMAP_UNIT_BYTES),
        (ChunkType::IcebergTableDedicated, BITMAP_UNIT_BYTES),
        (ChunkType::DatasetDedicated, BITMAP_UNIT_BYTES),
        (ChunkType::Stream, BITMAP_UNIT_BYTES),
        (ChunkType::Wal, BITMAP_UNIT_BYTES),
    ] {
        let result = harness
            .handler
            .allocate_chunk_owned(
                None,
                unit_kb,
                1,
                StripType::Mirror,
                0,
                0,
                3,
                chunk_type,
                17,
                30_000,
                owner_key(chunk_type),
                unit,
            )
            .await;
        assert!(
            matches!(result, Err(LifecycleError::InvalidRequest(_))),
            "{chunk_type:?} with unit {unit}"
        );
    }
}

/// Stream and WAL chunks are allocated for a named stream.
fn owner_key(chunk_type: ChunkType) -> Vec<u8> {
    if matches!(chunk_type, ChunkType::Stream | ChunkType::Wal) {
        crowdb_protocol::chunk_stream::StreamName::generate().chunk_owner_key()
    } else {
        Vec::new()
    }
}

#[tokio::test]
async fn cursor_advance_and_seal_mark_only_the_newly_confirmed_range() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    // No lock-map cache: the test edits the stored record directly to model a durable clear.
    let handler = LifecycleHandler::new(
        Arc::clone(&harness.store),
        Arc::clone(&harness.allocator),
        harness.topology.clone(),
    );
    let unit_kb = UNIT_SIZE_BYTES / 1024;
    let unit = u64::from(BITMAP_UNIT_BYTES);
    let chunk = handler
        .allocate_chunk(
            None,
            unit_kb,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            17,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();

    // Two units become valid; everything after the cursor stays zero.
    let advanced = handler
        .advance_chunk_write(&id, 17, chunk.modify_ts, 2 * unit, None, 30_000)
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[0], 0b0000_0011);
    assert!(advanced.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));

    // A durable clear below the cursor is not restored by a later advance.
    let mut cleared = harness.store.get_chunk(&id).await.unwrap();
    cleared.strips[0].usage_bitmap[0] &= !0b0000_0001;
    cleared.modify_ts += 1;
    harness.store.put_chunk(&cleared).await.unwrap();
    let advanced = handler
        .advance_chunk_write(&id, 17, cleared.modify_ts, 5 * unit, None, 30_000)
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[0], 0b0001_1110);

    // Seal confirms the tail; the earlier clear and the seal length both hold.
    let sealed = handler.seal_chunk_bytes(&id, 9 * unit).await.unwrap();
    assert_eq!(sealed.acknowledged_cursor, 9 * unit);
    assert_eq!(sealed.strips[0].usage_bitmap[0], 0b1111_1110);
    assert_eq!(sealed.strips[0].usage_bitmap[1], 0b0000_0001);
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), sealed);

    // Chunks without a bitmap are untouched by cursor advances.
    let dedicated = handler
        .allocate_chunk(
            None,
            unit_kb,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Dedicated,
            23,
            30_000,
        )
        .await
        .unwrap();
    let advanced = handler
        .advance_chunk_write(
            &dedicated.id.unwrap(),
            23,
            dedicated.modify_ts,
            unit,
            None,
            30_000,
        )
        .await
        .unwrap();
    assert!(advanced.strips[0].usage_bitmap.is_empty());
}

/// A reserved strip carries a zeroed bitmap while it is hidden. Confirming it
/// marks the range from the previous cursor to the confirmed one: the rest of
/// the old strip and the first units of the new one.
#[tokio::test]
async fn confirming_a_reserved_strip_marks_the_confirmed_range_in_both_strips() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    let unit = u64::from(BITMAP_UNIT_BYTES);
    let writer_epoch = 41;
    let chunk = handler
        .allocate_chunk(
            None,
            UNIT_SIZE_BYTES / 1024,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            writer_epoch,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let first_end = u64::from(chunk.strips[0].capacity) * 1024;
    let group_id = ChunkId { high: 211, low: 1 };
    let mut fence = ReservationFence {
        expected_modify_ts: chunk.modify_ts,
        writer_epoch,
        lease_generation: 1,
        lease_ms: 30_000,
    };
    let spec = ReserveGroupSpec {
        reservation_offset_kb: None,
        strip_size: 1,
        strip_count: 1,
        copy_count: 3,
        conversion_data_num: 0,
        conversion_code_num: 0,
    };
    let reserved = handler
        .reserve_strip_group(&id, &group_id, fence, spec)
        .await
        .unwrap();
    assert_eq!(reserved.chunk.strips.len(), 1);
    let hidden = reserved.group.unwrap().strips[0].clone();
    assert!(is_well_formed(
        &hidden.usage_bitmap,
        hidden.capacity,
        BITMAP_UNIT_BYTES
    ));
    assert!(!hidden.usage_bitmap.is_empty());
    assert!(hidden.usage_bitmap.iter().all(|byte| *byte == 0));

    // Two units are confirmed in the first strip before the reserved one is used.
    let advanced = handler
        .advance_chunk_write(
            &id,
            writer_epoch,
            reserved.chunk.modify_ts,
            2 * unit,
            None,
            30_000,
        )
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[0], 0b0000_0011);

    // The writer filled the first strip and three units of the reserved one.
    let cursor = first_end + 3 * unit;
    fence.expected_modify_ts = advanced.modify_ts;
    let mut update = ReservationUpdate {
        failed_parity: None,
        strip_sequence: hidden.strip_sequence,
        action: StripReservationAction::Consume,
        acknowledged_cursor: cursor,
        closed_strip_sequence: Some(chunk.strips[0].strip_sequence),
    };
    handler
        .mutate_strip_reservation(&id, &group_id, fence, update)
        .await
        .unwrap();
    update.action = StripReservationAction::Confirm;
    let confirmed = handler
        .mutate_strip_reservation(&id, &group_id, fence, update)
        .await
        .unwrap()
        .chunk;
    assert_eq!(confirmed.strips.len(), 2);
    assert_eq!(confirmed.acknowledged_cursor, cursor);
    assert!(confirmed.strips[0].usage_bitmap.iter().all(|byte| *byte == 0xff));
    assert_eq!(confirmed.strips[1].usage_bitmap[0], 0b0000_0111);
    assert!(confirmed.strips[1].usage_bitmap[1..]
        .iter()
        .all(|byte| *byte == 0));
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), confirmed);
}
