// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_protocol::chunk_bitmap::BITMAP_UNIT_BYTES;

/// A writer process that dies leaves its chunk Active, with the confirmed
/// cursor behind what it wrote. Once the writer liveness has run out the
/// finalizer scans the chunk, seals it after the last object every replica
/// holds and marks the units of those objects valid.
///
/// The liveness is the shortest `ChunkDB` accepts, twenty seconds. The seal
/// follows about seven seconds later: the finalizer first lets every write
/// request the dead writer may still have in flight age out, and the fixture
/// gives it the five seconds a test `DiskIO` admits.
#[tokio::test]
#[ignore = "requires the owned release storage containers"]
async fn finalizer_seals_what_an_interrupted_small_writer_left_and_marks_its_units() {
    let stack = E2eStack::start_with_chunkdb_options(
        policy(),
        ChunkdbStartOptions {
            writer_liveness_ms: 20_000,
            ..ChunkdbStartOptions::default()
        },
    )
    .await;
    let endpoints = stack.cluster.mgmt_endpoints.clone();
    // The writer and its connections live on a runtime of their own. Shutting
    // that runtime down without draining the client leaves what a killed
    // process leaves: no seal, and cursor commits still in flight are lost.
    let objects = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let objects = runtime.block_on(async move {
            let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(endpoints)));
            let service = ServiceRegistryClient::from_shared(kv.clone());
            let hardware = HardwareClient::from_shared(kv);
            let chunkdb = Arc::new(ChunkdbClient::new(
                service.clone(),
                Arc::new(ChunkdbRpcTransport::new()),
            ));
            chunkdb.refresh_endpoints().await.unwrap();
            let disk_writer = Arc::new(RoutedDiskWriter::connect(&service, &hardware).await.unwrap());
            let client = ChunkIoClient::from_parts_with_small_policy(chunkdb, disk_writer, policy()).unwrap();
            // Twenty objects of sixteen units each cross the first 1 MiB strip.
            let mut objects = Vec::new();
            for value in 1..=20_u8 {
                let data = Bytes::from(vec![value; 60 * KIB]);
                let location = write_object(&client, data.clone()).await;
                objects.push((data, location));
            }
            std::mem::forget(client);
            objects
        });
        runtime.shutdown_background();
        objects
    })
    .join()
    .unwrap();

    let unit = u64::from(BITMAP_UNIT_BYTES);
    let (_, last) = objects.last().unwrap();
    assert!(objects
        .iter()
        .all(|(_, location)| location.chunk_id == last.chunk_id && location.offset % unit == 0));
    let end = (last.offset + last.length).next_multiple_of(unit);
    assert!(end > MIB as u64, "the objects cross the first strip");
    let sealed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let chunk = stack.query_chunk(last).await;
            if chunk.state == ChunkState::Sealed as i32 {
                break chunk;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the finalizer seals the chunk once the writer liveness has run out");
    assert_eq!(sealed.chunk_type, ChunkType::S3Shared as i32);
    assert_eq!(sealed.bitmap_unit_bytes, BITMAP_UNIT_BYTES);
    assert_eq!(sealed.acknowledged_cursor, end);
    assert!(sealed.strips.len() >= 2);
    // Every unit below the seal is valid and none above it.
    let mut strip_start = 0;
    for strip in &sealed.strips {
        let units = u64::from(strip.capacity) * KIB as u64 / unit;
        for bit in 0..units {
            let index = usize::try_from(bit).unwrap();
            let valid = strip.usage_bitmap[index / 8] >> (index % 8) & 1 == 1;
            assert_eq!(
                valid,
                strip_start + bit * unit < end,
                "unit {bit} of the strip at {strip_start}"
            );
        }
        strip_start += units * unit;
    }
    for (data, location) in &objects {
        assert_eq!(
            stack
                .client
                .read_object(std::slice::from_ref(location))
                .await
                .unwrap()
                .concat(),
            *data
        );
    }
}
