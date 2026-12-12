// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_diskio_client::{DiskioClient, DiskioClientConfig};

#[path = "../../../crowdb-diskio-client/tests/common/synchronized_peer.rs"]
#[allow(dead_code)]
mod peer;

#[tokio::test]
async fn sends_only_the_encoded_object_to_each_mirror() {
    for kind in [
        ChunkType::S3Shared,
        ChunkType::IcebergTableShared,
        ChunkType::DatasetShared,
    ] {
        let peers = [
            peer::TestDiskioPeer::recording().await,
            peer::TestDiskioPeer::recording().await,
        ];
        let routes = peers
            .iter()
            .enumerate()
            .map(|(i, p)| p.route(crowdb_diskio_client::DiskId::new(i as u64 + 1, 0)))
            .collect();
        let native = DiskioClient::connect_for_tests(routes, DiskioClientConfig::default()).unwrap();
        let mut config = policy();
        config.chunk_type = kind;
        config.mirror_copies = 2;
        config.object_limit = 4 << 20;
        config.max_batch_bytes = 5 << 20;
        config.memory_budget = 32 << 20;
        let client = ChunkIoClient::from_parts_with_small_policy(
            Arc::new(MockAllocator::default()),
            Arc::new(crowdb_chunk_client::RoutedDiskWriter::from_client_for_tests(
                Arc::new(native),
            )),
            config,
        )
        .unwrap();
        for size in [5000, 65536, 1_100_000] {
            let mut writer = client
                .prepare_shared_object_write_for_key(size, b"wire")
                .await
                .unwrap();
            writer.on_data(Bytes::from(vec![0x5a; size])).await.unwrap();
            let loc = writer.on_finish().await.unwrap().remove(0);
            assert!(loc.padding_length > 0);
            for p in &peers {
                assert_eq!(p.counts.bytes.swap(0, Ordering::Relaxed) as u64, loc.length);
                assert_eq!(
                    p.counts.physical_bytes.swap(0, Ordering::Relaxed) as u64,
                    loc.length + u64::from(loc.padding_length)
                );
            }
        }
        client.shutdown_small_writes().await.unwrap();
    }
}
