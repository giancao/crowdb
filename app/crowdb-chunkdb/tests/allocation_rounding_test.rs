// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, UNIT_SIZE_BYTES};
use crowdb_protocol::chunkdb::rpc::{ChunkType, Strip, StripType};

#[tokio::test]
async fn requested_strip_capacity_rounds_up_to_complete_disk_units() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let unit_kb = UNIT_SIZE_BYTES / 1024;
    for requested in [unit_kb - 1, unit_kb, unit_kb + 1] {
        let chunk = harness
            .handler
            .allocate_chunk(
                None,
                requested,
                2,
                StripType::Mirror,
                0,
                0,
                3,
                ChunkType::BtreePage,
                17,
                30_000,
            )
            .await
            .unwrap();
        let expected_units = requested.div_ceil(unit_kb);
        assert_eq!(chunk.capacity, 2 * expected_units * unit_kb);
        assert_eq!(chunk.strips.len(), 2);
        for (index, strip) in chunk.strips.iter().enumerate() {
            assert!(
                strip.capacity >= requested,
                "requested {requested} KiB, allocated {} KiB",
                strip.capacity
            );
            assert_eq!(strip.capacity, expected_units * unit_kb);
            assert_eq!(strip.chunk_offset, u32::try_from(index).unwrap() * strip.capacity);
            let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
                panic!("expected mirror layout")
            };
            assert_eq!(mirror.segments.len(), 3);
            assert!(mirror
                .segments
                .iter()
                .all(|segment| segment.unit_count == expected_units));
        }
        assert_eq!(harness.store.get_chunk(&chunk.id.unwrap()).await.unwrap(), chunk);
    }
}

#[tokio::test]
async fn stream_and_wal_replacement_require_a_mirror_layout() {
    use crowdb_protocol::chunk_stream::StreamName;
    use crowdb_protocol::chunkdb::rpc::EcStrip;
    use crowdb_protocol::common::ChunkId;

    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    for kind in [ChunkType::Stream, ChunkType::Wal] {
        let chunk = harness
            .handler
            .allocate_chunk_owned(
                None,
                1024,
                1,
                StripType::Mirror,
                0,
                0,
                2,
                kind,
                17,
                30_000,
                StreamName { high: 2, low: 7 }.chunk_owner_key(),
                0,
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        let mut replacement = chunk.strips[0].clone();
        let Some(Strip::MirrorStrip(mirror)) = replacement.strip.take() else {
            panic!("expected mirror layout");
        };
        replacement.strip_type = StripType::Ec as i32;
        replacement.strip = Some(Strip::EcStrip(EcStrip {
            data_num: 1,
            code_num: 1,
            segments: mirror.segments,
            ..EcStrip::default()
        }));
        let error = harness
            .handler
            .replace_chunk_strip_range(
                &id,
                chunk.modify_ts,
                0,
                &chunk.strips,
                &[replacement],
                ChunkId { high: 1, low: 17 },
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("stream replacement requires a mirror strip"),
            "{error}"
        );
        assert_eq!(harness.handler.query_chunk(&id).await.unwrap(), chunk);
    }
}
