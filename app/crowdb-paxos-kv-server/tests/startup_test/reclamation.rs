// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_paxos_kv::kv::CrowdbTreeEngine;
use crowdb_paxos_kv::wal::gc::run_gc_pass;

/// Segments that hold records, and indexed slots.
fn retained(wal: &WalEngine) -> (usize, usize) {
    let segments = wal.index().segments_snapshot();
    (
        segments
            .iter()
            .filter(|segment| segment.record_count != 0)
            .count(),
        wal.index().slot_count(),
    )
}

/// Slots 1 to 20 accepted in term 3, over several small segments.
async fn journal_twenty_accepted_slots(backend: &Arc<IoBackend>, config: &PaxosKvConfig) {
    let mut wal_config = WalConfig::with_root(store_wal_root(&config.wal_root, 0));
    wal_config.wal_segment_size = 256;
    let wal = WalEngine::create(backend.clone(), wal_config, 1).await.unwrap();
    for slot in 1..=20 {
        let entry = PxLogEntry {
            slot,
            ballot: PxBallot::new(3, 1),
            term: 3,
            payload: Bytes::from(encode_put_payload(b"key", &slot.to_le_bytes())).into(),
        };
        wal.append(&WALRecord::from_accepted(1, &entry)).await.unwrap();
    }
    wal.seal_all().await.unwrap();
}

#[tokio::test]
async fn restored_wal_keeps_old_segments_visible_to_safe_reclamation() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup-wal-reclamation");
    let config = PaxosKvConfig {
        wal_root: temp.path().join("wal"),
        config_root: temp.path().join("conf"),
        data_root: temp.path().join("data"),
        ..PaxosKvConfig::for_tests()
    };
    let backend = Arc::new(IoBackend::File);
    journal_twenty_accepted_slots(&backend, &config).await;
    let group = create_group_with_wal(
        0,
        1,
        1,
        PxLocalReplicaRole::Leader,
        &config,
        backend.clone(),
        CrowdbTreeStoreKind::Disk,
    )
    .await
    .unwrap();
    let restored_wal = group.local_replica().wal().unwrap();
    assert_eq!(
        restored_wal.index().slot_count(),
        20,
        "startup discarded replayed slot locations"
    );
    assert!(restored_wal.index().segments_snapshot().len() > 2);
    assert_eq!(
        run_gc_pass(restored_wal, 20).await.unwrap(),
        0,
        "no durable Tree coverage yet"
    );
    // The restore applies nothing. The accepted slots reach the Tree once
    // they are named chosen, which writes nothing to the journal.
    let replica = group.local_replica();
    for slot in 1..=20 {
        let accepted = replica.accepted_at(slot).await.unwrap();
        assert!(replica.on_chosen_notice(slot, accepted.number()));
    }
    replica.await_apply_fence(20).await;
    let engine = group.local_replica().learner.engine();
    engine.flush_async().unwrap().await.unwrap().status().unwrap();
    let report = engine.persist_snapshot_async().unwrap().await.unwrap();
    report.status.unwrap();
    assert_eq!(report.durable_coverage, 20);
    let tree = engine
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .unwrap()
        .handle();
    let close = tree.close_result().unwrap();
    let release = tree.page_store_release_service().unwrap();
    drop(tree);
    // The apply loop holds the Tree.
    let report = group.shutdown(std::time::Duration::from_secs(5)).await;
    assert!(report.is_clean(), "{:?}", report.errors);
    drop(group);
    close.wait().await.unwrap();
    release.shutdown().await;
    let restarted = create_group_with_wal(
        0,
        1,
        1,
        PxLocalReplicaRole::Leader,
        &config,
        backend.clone(),
        CrowdbTreeStoreKind::Disk,
    )
    .await
    .unwrap();
    let restarted_wal = restarted.local_replica().wal().unwrap();
    assert_eq!(
        restarted_wal.snapshot_slot(),
        20,
        "restored durable floor must be immediately available"
    );
    // A lagging learner blocks GC of every segment that holds records. The
    // empty segments earlier starts left behind hold nothing to retain.
    let before = retained(restarted_wal);
    run_gc_pass(restarted_wal, 1).await.unwrap();
    assert_eq!(retained(restarted_wal), before);
    assert!(
        run_gc_pass(restarted_wal, 20).await.unwrap() > 0,
        "safe old segments must be reclaimable after restart"
    );
    let replay = replay_group(&backend, &[store_wal_root(&config.wal_root, 0)], 1)
        .await
        .unwrap();
    assert!(
        replay.records.len() < 20,
        "reclaimed history must not return on the next restart"
    );
    assert_eq!(replay.current_term, 3);
    assert_eq!(
        restarted.local_replica().learner.engine_get(b"key").await,
        Some((20, 20_u64.to_le_bytes().to_vec()))
    );
}
