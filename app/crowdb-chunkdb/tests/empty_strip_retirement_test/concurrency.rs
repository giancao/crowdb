// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

#[tokio::test]
async fn an_append_racing_the_last_active_strip_retirement_keeps_its_logical_tail() {
    let test = TestRetirement::start(Duration::from_secs(60)).await;
    let original = test.written_chunk(1).await;
    let id = original.id.unwrap();
    let closed = test
        .handler
        .advance_chunk_write(
            &id,
            WRITER_EPOCH,
            original.modify_ts,
            original.acknowledged_cursor,
            Some(0),
            30_000,
        )
        .await
        .unwrap();
    let (reclaimed, append) = tokio::join!(
        test.retire(id, 0, STRIP_BYTES),
        test.handler
            .append_chunk(&id, closed.modify_ts, 1, StripType::Mirror, 0, 0, 3, 1),
    );
    assert!(!reclaimed);
    let durable = test.harness.store.get_chunk(&id).await.unwrap();
    assert_eq!(durable.state, ChunkState::Active as i32);
    assert_eq!(durable.cleanup_intents.len(), 1);
    assert_eq!(
        durable.cleanup_intents[0].retired_segments,
        segments(&original.strips[0])
    );
    let outcome = append.unwrap();
    if outcome.strips.is_empty() {
        assert_eq!(outcome.chunk.as_ref(), Some(&durable));
        assert!(durable.strips.is_empty());
        assert_eq!(durable.capacity, original.capacity);
        assert_eq!(durable.next_strip_sequence, 1);
    } else {
        assert_eq!(outcome.strips, durable.strips);
        assert_eq!(durable.strips.len(), 1);
        assert_eq!(durable.strips[0].strip_sequence, 1);
        assert_eq!(durable.strips[0].chunk_offset, original.capacity);
        assert_eq!(durable.capacity, original.capacity + durable.strips[0].capacity);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_paused_cleanup_rpc_allows_an_independent_write_and_replays_a_completed_free() {
    let test = TestRetirement::start(Duration::ZERO).await;
    let retired = test.written_chunk(1).await;
    let other = test.written_chunk(1).await;
    let id = retired.id.unwrap();
    test.seal(&retired).await;
    test.retire(id, 0, STRIP_BYTES).await;
    test.handler.run_due_cleanup(&id).await.unwrap();
    let persisted = test.harness.store.get_chunk(&id).await.unwrap();
    let intent = &persisted.cleanup_intents[0];
    tokio::time::sleep(Duration::from_millis(
        intent.not_before_ms.saturating_sub(wall_ms()),
    ))
    .await;
    // One free reached DiskDB before its reply could be recorded by ChunkDB.
    test.harness
        .pool
        .free_blocks(vec![intent.retired_segments[0]])
        .await
        .unwrap();
    assert_eq!(test.harness.store.get_chunk(&id).await.unwrap(), persisted);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap().to_string();
    let original = test.harness.pool.endpoint_snapshot_for_tests();
    let endpoint = original
        .first()
        .unwrap()
        .1
        .strip_prefix("http://")
        .unwrap()
        .to_owned();
    test.harness.pool.replace_endpoints_for_tests(
        original
            .iter()
            .map(|(group, _)| (*group, proxy_addr.clone()))
            .collect(),
    );
    let (observed, mut requests) = mpsc::unbounded_channel();
    let (resume, gate) = watch::channel(false);
    let proxy = tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let observed = observed.clone();
            let mut gate = gate.clone();
            let endpoint = endpoint.clone();
            tokio::spawn(async move {
                client.readable().await.unwrap();
                let _ = observed.send(());
                gate.wait_for(|released| *released).await.unwrap();
                let mut server = TcpStream::connect(endpoint).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    let progress = async {
        requests.recv().await.unwrap();
        let sealed = test.seal(&other).await;
        assert_eq!(sealed.state, ChunkState::Sealed as i32);
        assert_eq!(test.harness.store.get_chunk(&id).await.unwrap(), persisted);
        resume.send(true).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(Box::pin(test.run_cleanup_at(wall_ms())), progress);
    })
    .await
    .expect("independent write and resumed cleanup");
    proxy.abort();
    assert_eq!(
        test.cleanup_task(id).await.unwrap().state,
        ChunkTaskState::Completed
    );
    assert!(test
        .harness
        .store
        .get_chunk(&id)
        .await
        .unwrap()
        .cleanup_intents
        .is_empty());
    let kv = test.cluster.make_ddb_kv_client();
    for segment in &intent.retired_segments {
        let zone = kv
            .read_zone_records(
                (STORE_ID, DATA_GROUP_ID),
                &segment.disk_id.unwrap(),
                segment.zone_index,
            )
            .await
            .unwrap();
        assert_eq!(
            zone.free
                .iter()
                .filter(|fact| fact.key.unit_offset == segment.unit_offset
                    && fact.value.pre_allocation_ts == segment.allocation_ts
                    && fact.value.previous_owner == segment.owner_chunk)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn a_reservation_beyond_the_retired_tail_protects_its_empty_strip_until_terminal_confirm() {
    use crowdb_chunkdb::lifecycle::{ReservationFence, ReservationUpdate, ReserveGroupSpec};
    use crowdb_protocol::chunkdb::rpc::StripReservationAction;
    let test = TestRetirement::start(Duration::from_secs(60)).await;
    let original = test.written_chunk(1).await;
    let id = original.id.unwrap();
    test.handler
        .advance_chunk_write(
            &id,
            WRITER_EPOCH,
            original.modify_ts,
            original.acknowledged_cursor,
            Some(0),
            30_000,
        )
        .await
        .unwrap();
    test.retire(id, 0, STRIP_BYTES).await;
    let empty = test.handler.query_chunk(&id).await.unwrap();
    assert!(empty.strips.is_empty());
    let group_id = ChunkId { high: 198, low: 2 };
    let mut fence = ReservationFence {
        expected_modify_ts: empty.modify_ts,
        writer_epoch: WRITER_EPOCH,
        lease_generation: 1,
        lease_ms: 30_000,
    };
    let plan = test
        .handler
        .reserve_strip_group(
            &id,
            &group_id,
            fence,
            ReserveGroupSpec {
                reservation_offset_kb: None,
                strip_size: 1,
                strip_count: 2,
                copy_count: 3,
                conversion_data_num: 0,
                conversion_code_num: 0,
            },
        )
        .await
        .unwrap();
    assert!(plan.chunk.strips.is_empty());
    let group = plan.group.unwrap();
    assert_eq!(group.strips[0].chunk_offset, original.capacity);
    assert_eq!(group.strips[0].strip_sequence, 1);
    fence.expected_modify_ts = plan.chunk.modify_ts;
    for (index, strip) in group.strips.iter().enumerate() {
        for action in [StripReservationAction::Consume, StripReservationAction::Confirm] {
            let result = test
                .handler
                .mutate_strip_reservation(
                    &id,
                    &group_id,
                    fence,
                    ReservationUpdate {
                        failed_parity: None,
                        strip_sequence: strip.strip_sequence,
                        action,
                        acknowledged_cursor: u64::from(strip.chunk_offset + strip.capacity) * 1024,
                        closed_strip_sequence: Some(strip.strip_sequence),
                    },
                )
                .await
                .unwrap();
            fence.expected_modify_ts = result.chunk.modify_ts;
        }
        if index == 0 {
            test.retire(id, strip.chunk_offset * 1024, strip.capacity * 1024)
                .await;
            let protected = test.harness.store.get_chunk(&id).await.unwrap();
            assert_eq!(protected.strips.len(), 1);
            assert!(protected.strips[0].usage_bitmap.iter().all(|byte| *byte == 0));
            assert_eq!(protected.cleanup_intents, empty.cleanup_intents);
            fence.expected_modify_ts = protected.modify_ts;
        }
    }
    let settled = test.harness.store.get_chunk(&id).await.unwrap();
    assert_eq!(settled.strips.len(), 1);
    assert_eq!(
        settled.strips[0].chunk_offset,
        original.capacity + group.strips[0].capacity
    );
    assert_eq!(settled.strips[0].strip_sequence, group.strips[1].strip_sequence);
    assert!(settled.strips[0].usage_bitmap.iter().all(|byte| *byte == 0xff));
    assert_eq!(settled.cleanup_intents.len(), 2);
    assert_eq!(
        settled.cleanup_intents[1].retired_segments,
        segments(&group.strips[0])
    );
}
