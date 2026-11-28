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
    stack.client.shutdown_small_writes().await.unwrap();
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
    let sealed = stack.query_chunk(&locations[1]).await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, 4 * 4096);
    assert_eq!(sealed.strips[0].usage_bitmap[0], 0b0000_1111);

    assert_eq!(
        reclaim_location(allocator.as_ref(), &locations[1]).await.unwrap(),
        ReclaimOutcome::Accepted
    );
    let cleared = stack.query_chunk(&locations[1]).await;
    assert_eq!(cleared.strips[0].usage_bitmap[0], 0b0000_1001);
    assert!(cleared.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));
    // Clearing units moves neither the seal nor the layout.
    assert_eq!(cleared.state, ChunkState::Sealed as i32);
    assert_eq!(cleared.acknowledged_cursor, sealed.acknowledged_cursor);
    assert_eq!(cleared.sealed_length, sealed.sealed_length);
    assert_eq!(cleared.strips.len(), sealed.strips.len());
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
    // A range that does not start on a unit is refused and changes nothing.
    let mut shifted = locations[0].clone();
    shifted.offset += 100;
    shifted.length = 500;
    let refused = reclaim_location(allocator.as_ref(), &shifted).await;
    assert!(
        !matches!(refused, Ok(ReclaimOutcome::Accepted)),
        "an unaligned range was accepted: {refused:?}"
    );
    assert_eq!(stack.query_chunk(&locations[1]).await, cleared);
}
