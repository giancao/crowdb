// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_chunk_client::{reclaim_location, ReclaimOutcome};

/// A location the small writer returned is reclaimed through the real
/// `ChunkDB`: the units of that object, padding included, become invalid, its
/// neighbours stay valid and readable, and a repeated notification changes
/// nothing.
#[tokio::test]
#[ignore = "requires the owned release storage containers"]
async fn reclaiming_a_small_object_retires_its_units_and_keeps_its_neighbours() {
    let stack = E2eStack::start(policy()).await;
    let (allocator, _) = real_write_parts(&stack).await;
    // One unit, two units (5000 bytes encode past the first unit), one unit.
    let payloads = [vec![1_u8; 1000], vec![2_u8; 5000], vec![3_u8; 1000]];
    let mut locations = Vec::new();
    for payload in &payloads {
        locations.push(write_object(&stack.client, Bytes::from(payload.clone())).await);
    }
    assert!(locations
        .iter()
        .all(|location| location.chunk_id == locations[0].chunk_id));
    assert_eq!(
        locations
            .iter()
            .map(|location| location.offset)
            .collect::<Vec<_>>(),
        [0, 4096, 3 * 4096]
    );
    let middle = &locations[1];
    let active = stack.query_chunk(middle).await;
    assert_eq!(active.state, ChunkState::Active as i32);
    assert_eq!(active.acknowledged_cursor, 0);
    let mut request = crowdb_protocol::chunkdb::rpc::DeleteChunkRangeRequest::one(
        middle.chunk_id.unwrap(),
        u32::try_from(middle.offset).unwrap(),
        u32::try_from(middle.length).unwrap(),
    );
    request.valid_length = middle.offset + middle.length + u64::from(middle.padding_length);
    let proxy = crate::common::rpc_response_proxy::TestResponseProxy::chunkdb().await;
    proxy.armed.store(true, Ordering::SeqCst);
    let first = ChunkdbRpcTransport::new()
        .send_delete_chunk_range(&proxy.endpoint, &request)
        .await;
    assert!(first.is_err());
    assert_eq!(proxy.dropped.load(Ordering::SeqCst), 1);
    let cleared = stack.query_chunk(middle).await;
    assert_eq!(cleared.state, ChunkState::Active as i32);
    assert_eq!(cleared.acknowledged_cursor, 3 * 4096);
    assert_eq!(cleared.strips[0].usage_bitmap[0], 0b0000_0001);
    for index in [0, 2] {
        assert_eq!(
            stack
                .client
                .read_object(std::slice::from_ref(&locations[index]))
                .await
                .unwrap()
                .concat(),
            payloads[index]
        );
    }
    // A repeated notification is accepted and writes nothing.
    assert_eq!(
        reclaim_location(allocator.as_ref(), &locations[1]).await.unwrap(),
        ReclaimOutcome::Accepted
    );
    assert_eq!(stack.query_chunk(&locations[1]).await, cleared);
    stack.client.shutdown_small_writes().await.unwrap();
    // Sealing retires unused prefetched strips. Their cleanup worker also updates
    // the chunk revision, so take the no-write baseline after it finishes.
    let sealed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let chunk = stack.query_chunk(middle).await;
            if chunk.cleanup_intents.is_empty() {
                break chunk;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("retired prefetched strips should finish cleanup");
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, 4 * 4096);
    assert_eq!(sealed.strips[0].usage_bitmap[0], 0b0000_1001);
    assert!(sealed.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));
    // A range that does not start on a unit is refused and changes nothing.
    let mut shifted = locations[0].clone();
    shifted.offset += 100;
    shifted.length = 500;
    let refused = reclaim_location(allocator.as_ref(), &shifted).await;
    assert!(
        !matches!(refused, Ok(ReclaimOutcome::Accepted)),
        "an unaligned range was accepted: {refused:?}"
    );
    assert_eq!(stack.query_chunk(&locations[1]).await, sealed);
}
