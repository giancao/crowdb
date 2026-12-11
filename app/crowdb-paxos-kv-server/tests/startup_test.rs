// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group::ProposeResult;
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::local_replica::PxLocalReplicaRole;
use crowdb_paxos_kv::common::config::{PaxosKvConfig, WalConfig};
use crowdb_paxos_kv::kv::CrowdbTreeStoreKind;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry, PxProposalNumber};
use crowdb_paxos_kv::wal::record::WALRecord;
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::{IoBackend, WalEngine};
use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, LocalGroup};
use crowdb_paxos_kv_server::recovery::startup::{create_group_with_wal, store_wal_root};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;

/// The lowest term of a group's first membership epoch: the terms a
/// journal of that epoch holds are above it.
const FIRST_EPOCH_TERM: u64 = crowdb_paxos_kv::paxos::membership_epoch_floor(1);

#[cfg(target_os = "linux")]
#[path = "startup_test/reclamation.rs"]
mod reclamation;

fn encode_put_payload(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&1u16.to_le_bytes()); // 1 op (u16 LE)
    buf.push(0); // kind = Put
    let key_len = u32::try_from(key.len()).expect("key length exceeds u32");
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(key);
    let value_len = u32::try_from(value.len()).expect("value length exceeds u32");
    buf.extend_from_slice(&value_len.to_le_bytes());
    buf.extend_from_slice(value);
    buf
}

/// The Tree is opened before the WAL is touched. A creation that fails there
/// has recorded which replica this node is, and leaves no WAL directory: a
/// later restore scan does not find a group it could not start.
#[tokio::test]
async fn group_creation_that_fails_to_open_the_tree_keeps_its_identity_and_leaves_no_wal() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup-identity");
    let blocked_tree = temp.path().join("blocked-tree");
    std::fs::write(&blocked_tree, b"not a directory").unwrap();
    let config = PaxosKvConfig {
        wal_root: temp.path().join("wal"),
        config_root: temp.path().join("conf"),
        data_root: blocked_tree,
        ..PaxosKvConfig::for_tests()
    };
    let result = create_group_with_wal(
        0,
        1,
        2,
        PxLocalReplicaRole::Leader,
        &config,
        Arc::new(IoBackend::detect()),
        CrowdbTreeStoreKind::Mem,
    )
    .await;
    assert!(result.is_err());
    let groups = crowdb_paxos_kv_server::recovery::restore::scan_local_groups(&config.wal_root)
        .await
        .unwrap();
    assert!(groups.is_empty(), "the WAL was created before the Tree opened");
    let persisted = crowdb_paxos_kv::cluster::node_config::NodeConfigStore::new(&config.config_root)
        .load()
        .await
        .unwrap();
    assert_eq!(
        persisted.group(0, 1).map(|group| group.replica_id),
        Some(2),
        "an interrupted creation must never restore using CLI replica 1"
    );
}

#[tokio::test]
async fn restore_rejects_corrupt_node_config_instead_of_using_cli_replica() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup-corrupt-config");
    let config = PaxosKvConfig {
        wal_root: temp.path().join("wal"),
        config_root: temp.path().join("conf"),
        data_root: temp.path().join("data"),
        ..PaxosKvConfig::for_tests()
    };
    let backend = Arc::new(IoBackend::detect());

    create_group_with_wal(
        0,
        1,
        7,
        PxLocalReplicaRole::Follower,
        &config,
        backend,
        CrowdbTreeStoreKind::Mem,
    )
    .await
    .unwrap();
    tokio::fs::write(config.config_root.join("node-config.json"), b"{broken")
        .await
        .unwrap();

    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    let error = load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await
    .expect_err("corrupt node config must block restore");
    assert!(
        error.contains("failed to read persisted replica identity"),
        "{error}"
    );
}

#[tokio::test]
async fn startup_passes_wal_segment_tuning_to_the_group_writer() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup-wal-tuning");
    let mut config = PaxosKvConfig {
        wal_root: temp.path().join("wal"),
        config_root: temp.path().join("conf"),
        data_root: temp.path().join("data"),
        ..PaxosKvConfig::for_tests()
    };
    config.wal.wal_segment_size = 512;

    let group = create_group_with_wal(
        0,
        1,
        1,
        PxLocalReplicaRole::Follower,
        &config,
        Arc::new(IoBackend::detect()),
        CrowdbTreeStoreKind::Mem,
    )
    .await
    .unwrap();
    let wal = group.local_replica().wal().unwrap().clone();
    for slot in 1..=8 {
        let entry = PxLogEntry {
            slot,
            ballot: PxBallot::new(slot, 1),
            term: slot,
            payload: Bytes::from(vec![u8::try_from(slot).unwrap(); 1024]).into(),
        };
        wal.append(&WALRecord::from_accepted(group.group_id(), &entry))
            .await
            .unwrap();
    }
    wal.seal_all().await.unwrap();

    let replay = replay_group(
        &Arc::new(IoBackend::detect()),
        &[store_wal_root(&config.wal_root, 0)],
        1,
    )
    .await
    .unwrap();
    assert!(
        replay.max_segment_id > 1,
        "configured 512-byte segments must rotate"
    );
}

#[tokio::test]
async fn create_group_with_wal_restores_and_resumes_at_next_slot() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup");
    let wal_root = temp.path().join("wal-root");
    let config_root = temp.path().join("conf-root");
    let backend = Arc::new(IoBackend::detect());
    let store_id = 9;
    let group_id = 11;
    let replica_id = 7;

    let config = WalConfig::with_root(store_wal_root(&wal_root, store_id));
    let wal = WalEngine::create(backend.clone(), config.clone(), group_id)
        .await
        .unwrap();

    wal.append(&WALRecord::from_promised(
        group_id,
        2,
        1,
        PxBallot::new(2, replica_id),
    ))
    .await
    .unwrap();

    // Replay may apply slot 2 only after a real accepted entry completes slot 1.
    // A promise alone does not establish an empty slot.
    wal.append(&WALRecord::from_accepted(
        group_id,
        &PxLogEntry {
            slot: 1,
            ballot: PxBallot::new(2, replica_id),
            term: FIRST_EPOCH_TERM + 2,
            payload: Bytes::new().into(),
        },
    ))
    .await
    .unwrap();

    let accepted_entry = PxLogEntry {
        slot: 2,
        ballot: PxBallot::new(3, replica_id),
        term: FIRST_EPOCH_TERM + 3,
        payload: Bytes::from(encode_put_payload(b"restore-key", b"restore-value")).into(),
    };
    wal.append(&WALRecord::from_accepted(group_id, &accepted_entry))
        .await
        .unwrap();
    wal.append(&WALRecord::from_vote_granted(group_id, FIRST_EPOCH_TERM + 5, 99))
        .await
        .unwrap();
    wal.seal_all().await.unwrap();

    let data_root = temp.path().join("data-root");
    let config = PaxosKvConfig {
        wal_root: wal_root.clone(),
        config_root: config_root.clone(),
        data_root: data_root.clone(),
        ..PaxosKvConfig::for_tests()
    };
    let group = create_group_with_wal(
        store_id,
        group_id,
        replica_id,
        PxLocalReplicaRole::Leader,
        &config,
        backend.clone(),
        CrowdbTreeStoreKind::Mem,
    )
    .await
    .unwrap();

    let replica = group.local_replica();
    assert_eq!(replica.current_term(), FIRST_EPOCH_TERM + 5);
    assert_eq!(replica.voted_for(), Some(99));
    assert_eq!(replica.accepted_at(2).await, Some(accepted_entry.clone()));
    assert_eq!(
        replica.promised_at(1).await,
        Some(PxProposalNumber::new(
            FIRST_EPOCH_TERM + 2,
            PxBallot::new(2, replica_id)
        ))
    );
    // Accepted is not chosen: the restore applies nothing. Alone in its
    // group, the replica is elected and its recovery decides both slots.
    assert!(replica.learner.engine_get(b"restore-key").await.is_none());
    assert!(!group.leader_read_ready());
    group.elect_and_recover_for_tests().await;
    assert_eq!(
        replica.learner.engine_get(b"restore-key").await.map(|(_, v)| v),
        Some(b"restore-value".to_vec()),
        "recovery applies accepted slot 2"
    );

    let result = group
        .propose(encode_put_payload(b"new-key", b"new-value"), Some(55), Some(1))
        .await;
    match result {
        ProposeResult::Chosen { slot } => assert_eq!(slot, 3),
        other => panic!("expected chosen proposal after restore, got {other:?}"),
    }

    let replay_wal_dir = store_wal_root(&config.wal_root, store_id);
    let replay = replay_group(&backend, &[replay_wal_dir], group_id).await.unwrap();
    assert!(replay.records.iter().any(|record| {
        record.slot == 3
            && matches!(
                record.record_type,
                crowdb_paxos_kv::wal::record::RecordType::Accepted
            )
    }));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn create_group_with_wal_crowdb_tree_block_backend_persists_across_restart() {
    use crowdb_paxos_kv::kv::CrowdbTreeEngine;

    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("startup");
    let wal_root = temp.path().join("wal-root");
    let config_root = temp.path().join("conf-root");
    let data_root = temp.path().join("data-root");
    let backend = Arc::new(IoBackend::detect());
    let store_id = 21;
    let group_id = 5;
    let replica_id = 1;

    let config = PaxosKvConfig {
        wal_root: wal_root.clone(),
        config_root: config_root.clone(),
        data_root: data_root.clone(),
        ..PaxosKvConfig::for_tests()
    };
    let group = create_group_with_wal(
        store_id,
        group_id,
        replica_id,
        PxLocalReplicaRole::Leader,
        &config,
        backend.clone(),
        CrowdbTreeStoreKind::Disk,
    )
    .await
    .unwrap();

    let ct_path =
        crowdb_paxos_kv_server::recovery::startup::store_crowdb_tree_path(&data_root, store_id, group_id);
    assert!(ct_path.is_dir(), "expected a Block Tree at {}", ct_path.display());

    group.local_replica().become_leader();
    group.stamp_proposing_term(group.local_replica().current_term());
    let result = group
        .propose(encode_put_payload(b"ct-key", b"ct-value"), Some(1), Some(1))
        .await;
    match result {
        ProposeResult::Chosen { slot } => assert_eq!(slot, 1),
        other => panic!("expected chosen proposal, got {other:?}"),
    }
    assert_eq!(
        group
            .local_replica()
            .learner
            .engine_get(b"ct-key")
            .await
            .map(|(_, v)| v),
        Some(b"ct-value".to_vec())
    );

    let tree = group
        .local_replica()
        .learner
        .engine()
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .unwrap()
        .handle();
    let close = tree.close_result().unwrap();
    let release = tree.page_store_release_service().unwrap();
    drop(tree);
    drop(group);
    close.wait().await.unwrap();
    release.shutdown().await;

    let restarted = create_group_with_wal(
        store_id,
        group_id,
        replica_id,
        PxLocalReplicaRole::Leader,
        &config,
        backend.clone(),
        CrowdbTreeStoreKind::Disk,
    )
    .await
    .unwrap();
    // The value was not checkpointed: it is in the journal, and reaches the
    // Tree again through the restarted leader's recovery.
    restarted.elect_and_recover_for_tests().await;

    assert_eq!(
        restarted
            .local_replica()
            .learner
            .engine_get(b"ct-key")
            .await
            .map(|(_, v)| v),
        Some(b"ct-value".to_vec()),
        "crowdb-tree-backed KV state must survive a simulated restart"
    );
}
