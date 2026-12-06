// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;

#[path = "crash_handoff.rs"]
mod crash_handoff;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_replays_acknowledged_child_writes_before_materialization() {
    Box::pin(check_split_recovery(false)).await;
}

pub(super) async fn check_split_recovery(materialized_before_restart: bool) {
    let stack = TestRuntimeStack::start().await;
    let (transition, mut entry, checkpoint_generation) =
        prepare_and_close(&stack, materialized_before_restart).await;
    // The catalog was not republished: the child still reads through its parent.
    let host = if materialized_before_restart {
        storage(&stack.cluster, &stack.io, &stack.process).await
    } else {
        entry.owner.instance_id = 72;
        entry.owner.rpc_endpoint = "127.0.0.1:2".into();
        entry.owner_epoch += 1;
        let (io, process) = runtime_clients(stack.cluster.make_crowdb_client(), 72).await;
        storage(&stack.cluster, &io, &process).await
    };
    let mut parent_entry = entry.clone();
    parent_entry.partition_id = transition.parent_id;
    parent_entry.range = crowdb_protocol::chunk_kv::KeyRange {
        start: transition.parent_range.start.clone(),
        end: Some(transition.split_key.clone()),
    };
    parent_entry.owner_epoch = transition.parent_next_epoch + u64::from(!materialized_before_restart);
    parent_entry.artifact = transition.retained_parent_artifact.clone();
    let parent = host
        .recover_split_parent(&parent_entry, transition.transition_id)
        .await
        .unwrap();
    parent.activate_recovered(parent_entry.owner_epoch).unwrap();
    assert!(matches!(
        parent.checkpoint(parent_entry.owner_epoch).await,
        Err(crowdb_chunk_kv::ChunkKvError::SplitRetry(_))
    ));
    let recovered = host.recover_partition(&entry).await.unwrap();
    if materialized_before_restart {
        assert!(!recovered.is_prepared_split_child());
        recovered.activate_recovered(entry.owner_epoch).unwrap();
    } else {
        assert!(recovered.is_prepared_split_child());
        recovered.activate_recovered_overlay(entry.owner_epoch).unwrap();
        assert_eq!(
            parent
                .get(parent_entry.owner_epoch, b"a", None)
                .await
                .unwrap()
                .unwrap()
                .value,
            vec![b'v'; 20_000]
        );
    }
    for (key, fill) in [(b"z".as_slice(), b'v'), (b"zz", b'w')] {
        assert_eq!(
            recovered
                .get(entry.owner_epoch, key, None)
                .await
                .unwrap()
                .unwrap()
                .value,
            vec![fill; 20_000]
        );
    }
    let (request, operation) = put(4, b"zzz", b'x');
    recovered
        .mutate(entry.owner_epoch, request, operation)
        .await
        .unwrap();
    if !materialized_before_restart {
        let mut passes = 0;
        while !recovered
            .materialize_split_ownership(entry.owner_epoch)
            .await
            .unwrap()
            .complete
        {
            passes += 1;
            assert!(passes < 1024);
        }
    }
    let next = recovered.checkpoint(entry.owner_epoch).await.unwrap();
    assert!(next.root_manifest_generation > checkpoint_generation);

    parent
        .release_generation_pin(crowdb_chunk_kv::TransitionId {
            high: transition.transition_id.high,
            low: transition.transition_id.low,
        })
        .await
        .unwrap();
    parent.checkpoint(parent_entry.owner_epoch).await.unwrap();
    parent
        .suspend_for_shutdown(parent_entry.owner_epoch)
        .await
        .unwrap();
    recovered.suspend_for_shutdown(entry.owner_epoch).await.unwrap();
    tokio::task::spawn_blocking(move || drop((parent, recovered)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
}

fn put(sequence: u64, key: &[u8], fill: u8) -> (RequestId, MutationOperation) {
    (
        RequestId {
            client_high: 99,
            client_low: 1,
            client_sequence: sequence,
        },
        MutationOperation::Put {
            key: key.to_vec(),
            value: vec![fill; 20_000],
        },
    )
}

async fn prepare_and_close(
    stack: &TestRuntimeStack,
    materialized_before_restart: bool,
) -> (
    crowdb_protocol::chunk_kv::SplitTransition,
    crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry,
    u64,
) {
    use crowdb_chunk_kv_server::Group0ControlStore;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let parent = host.bootstrap_partition(&bootstrap).await.unwrap();
    parent.activate_recovered(1).unwrap();
    for (sequence, key) in [(1, b"a"), (2, b"z")] {
        let (request, operation) = put(sequence, key, b'v');
        parent.mutate(1, request, operation).await.unwrap();
    }
    parent.checkpoint(1).await.unwrap();
    let transition = live_split_transition(&bootstrap);
    Group0ControlStore::from_client(stack.cluster.make_crowdb_client())
        .persist_split_transition(&transition, 0)
        .await
        .unwrap();
    let prepared = host.prepare_split(&parent, &transition, 8).await.unwrap();
    let artifact = prepared.artifact.clone();
    let child = prepared.child.open_warmed(PartitionConfig::default()).unwrap();
    parent.complete_local_split_handoff(&artifact).await.unwrap();

    let checkpoint_generation = if materialized_before_restart {
        let mut passes = 0;
        while !child.materialize_split_ownership(1).await.unwrap().complete {
            passes += 1;
            assert!(passes < 1_024, "materialization did not finish");
        }
        let materialized = child.checkpoint(1).await.unwrap();
        assert!(materialized.root_manifest_generation > artifact.child.root_manifest_generation);
        assert!(materialized.applied_seq >= artifact.cutover_seq);
        materialized.root_manifest_generation
    } else {
        artifact.child.root_manifest_generation
    };
    // One record that only the child's own WAL holds.
    let (request, operation) = put(3, b"zz", b'w');
    child.mutate(1, request, operation).await.unwrap();

    let retained = parent.split_ingress().unwrap().retained_parent();
    child.suspend_for_shutdown(1).await.unwrap();
    retained.suspend_for_shutdown(2).await.unwrap();
    tokio::task::spawn_blocking(move || drop((child, retained, parent)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);

    let entry = split_child_entry_with_overlay(&transition, &artifact.child);
    (transition, entry, checkpoint_generation)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_releases_the_unpublished_child_pin_without_a_writer_handle() {
    use crowdb_chunk_kv_server::TransitionStorage;
    use crowdb_paxos_kv_client::{GetOutcome, ReadMode};
    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let parent = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let mut split = live_split_transition(&parent);
    split.phase = crowdb_protocol::chunk_kv::SplitPhase::Aborted;
    split.failure = Some("owner excluded".into());
    host.release_aborted_child_pin(&split).await.unwrap();
    let child_config = BootstrapPartitionConfig {
        partition_id: split.child.partition_id,
        tree_id: split.child.artifact.tree_id,
        stream_name: split.child.artifact.stream_name,
        owner_epoch: split.child.owner_epoch,
        metadata_group_id: 1,
    };
    let child = host.bootstrap_partition(&child_config).await.unwrap();
    child.activate_recovered(1).unwrap();
    let id = crowdb_chunk_kv::TransitionId {
        high: split.transition_id.high,
        low: split.transition_id.low,
    };
    child.checkpoint_with_pin(1, id).await.unwrap();
    child.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(child)).await.unwrap();
    host.drain_pin_releases().await;
    let mut key = b"\0crowdb/chunk-kv/root/v1/".to_vec();
    key.extend_from_slice(&child_config.tree_id.to_be_bytes());
    key.extend_from_slice(b"/pin/");
    key.extend_from_slice(&id.high.to_be_bytes());
    key.extend_from_slice(&id.low.to_be_bytes());
    let kv = stack.cluster.make_crowdb_client();
    assert!(matches!(
        kv.get(0, 1, &key, ReadMode::Linearizable, None).await.unwrap(),
        GetOutcome::Found { .. }
    ));
    let mut wrong = split.clone();
    wrong.child.partition_id.low += 1;
    assert!(host.release_aborted_child_pin(&wrong).await.is_err());
    let mut unrelated = split.clone();
    unrelated.transition_id.low += 1;
    host.release_aborted_child_pin(&unrelated).await.unwrap();
    let mut active = split.clone();
    active.phase = crowdb_protocol::chunk_kv::SplitPhase::ParentPreparing;
    active.failure = None;
    assert!(host.release_aborted_child_pin(&active).await.is_err());
    assert!(matches!(
        kv.get(0, 1, &key, ReadMode::Linearizable, None).await.unwrap(),
        GetOutcome::Found { .. }
    ));
    host.release_aborted_child_pin(&split).await.unwrap();
    host.release_aborted_child_pin(&split).await.unwrap();
    assert!(matches!(
        kv.get(0, 1, &key, ReadMode::Linearizable, None).await.unwrap(),
        GetOutcome::NotFound
    ));
}
