// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/metadata.rs"]
mod metadata;
#[path = "common/process.rs"]
mod test_process;

use crowdb_chunk_kv::{
    memory::MemoryPartitionTree, Checkpoint, MutationOperation, Partition, PartitionConfig, PartitionId,
    PartitionLifecycle, PartitionRange, PartitionTree, PreparedSplitWriterArtifact, StreamPartitionJournal,
};
use crowdb_chunk_kv_server::ChunkKvService;
use crowdb_chunk_stream::{
    memory::MemoryStreamStore, ChunkStream, StreamConfig, StreamName, StreamRecord, StreamRecordState,
};
use crowdb_protocol::chunk_kv::{
    ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogHead, ChunkKvRangeCatalogPage, ChunkKvRangeCatalogPageRef,
    ChunkKvRangeCatalogPartitionState, Id128, KeyRange, OwnerDescriptor, PartitionArtifact,
    SplitChildAssignment, SplitPhase, SplitReadinessProof, SplitTransition, TailOverlayArtifact,
};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_split_records_tree_completion_without_a_live_transfer() {
    use crowdb_chunk_kv_server::storage::open_root_catalog_with_process_for_tests;
    use crowdb_tree_ffi::chunk::test_util::TestPageChunkStore;

    let metadata = metadata::TestMetadata::start().await;
    let entry = entry(&transition(), false);
    let partition = recovered(&entry).await;
    assert!(transfer_initialization_pending(&partition).await);
    let catalog = open_root_catalog_with_process_for_tests(
        metadata.client.clone(),
        0,
        1,
        &entry,
        test_process::TestProcess::authority(1),
    )
    .await
    .unwrap();
    let backend = TestPageChunkStore::new(entry.artifact.tree_id, entry.owner_epoch).unwrap();
    let pages = backend.page_store(0).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        catalog.complete_tree_recovery_for_tests(&partition, &pages),
    )
    .await
    .expect("completed split replay must not wait for a transfer command")
    .unwrap();
    assert!(transfer_initialization_pending(&partition).await);
    partition.close().await.unwrap();
}

async fn transfer_initialization_pending(partition: &Partition) -> bool {
    use std::future::Future;
    let mut completion = std::pin::pin!(partition.await_transfer_initialization());
    std::future::poll_fn(|context| std::task::Poll::Ready(completion.as_mut().poll(context).is_pending()))
        .await
}

#[tokio::test]
async fn committed_split_proves_both_recovered_writers_and_rejects_mismatches() {
    let transition = transition();
    transition.validate().unwrap();
    for retained in [true, false] {
        let entry = entry(&transition, retained);
        let partition = recovered(&entry).await;
        let service = ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap();
        install(&service, &entry, &partition);
        if !retained {
            assert!(service
                .activate_recovered_partition(entry.partition_id, 2)
                .is_err());
        }
        let mut uncommitted = transition.clone();
        uncommitted.phase = SplitPhase::ChildPrepared;
        assert!(service
            .activate_recovered_split_partition(entry.partition_id, 2, &uncommitted)
            .is_err());
        let mut wrong = transition.clone();
        wrong.transition_id.low += 1;
        assert!(service
            .activate_recovered_split_partition(entry.partition_id, 2, &wrong)
            .is_err());
        let mut wrong_owner = transition.clone();
        if retained {
            wrong_owner.parent_owner.instance_id = 2;
        } else {
            wrong_owner.child.owner.instance_id = 2;
        }
        assert!(wrong_owner.validate().is_err());
        assert!(service
            .activate_recovered_split_partition(entry.partition_id, 2, &wrong_owner)
            .is_err());
        let mut wrong_artifact = transition.clone();
        if retained {
            wrong_artifact.retained_parent_artifact.tree_id += 1;
            wrong_artifact
                .readiness_proof
                .as_mut()
                .unwrap()
                .retained_parent_artifact = wrong_artifact.retained_parent_artifact.clone();
        } else {
            wrong_artifact.child.artifact.tree_id += 1;
        }
        if retained {
            assert!(wrong_artifact.validate().is_err());
        } else {
            wrong_artifact.validate().unwrap();
        }
        assert!(service
            .activate_recovered_split_partition(entry.partition_id, 2, &wrong_artifact)
            .is_err());
        assert!(service
            .activate_recovered_split_partition(entry.partition_id, 1, &transition)
            .is_err());
        assert_eq!(partition.lifecycle(), PartitionLifecycle::Prepared);
        service
            .activate_recovered_split_partition(entry.partition_id, 2, &transition)
            .unwrap();
        assert_eq!(partition.lifecycle(), PartitionLifecycle::Serving);
        service
            .activate_recovered_split_partition(entry.partition_id, 2, &transition)
            .unwrap();
    }
}

#[tokio::test]
async fn recovered_successor_requires_the_same_takeover_of_both_split_halves() {
    let split = transition();
    let mut parent = entry(&split, true);
    let mut child = entry(&split, false);
    let owner = OwnerDescriptor {
        instance_id: 3,
        rpc_endpoint: "127.0.0.1:17003".into(),
    };
    parent.owner = owner.clone();
    child.owner = owner;
    parent.owner_epoch += 2;
    child.owner_epoch += 2;
    for valid in [false, true] {
        let mut sibling = parent.clone();
        if !valid {
            sibling.owner_epoch -= 1;
        }
        let partition = recovered(&child).await;
        let service = ChunkKvService::new(test_process::TestProcess::authority(3), 4).unwrap();
        install_pair(&service, &child, sibling, &partition);
        assert_eq!(
            service
                .activate_recovered_split_partition(child.partition_id, child.owner_epoch, &split)
                .is_ok(),
            valid
        );
    }
}

#[tokio::test]
async fn committed_split_recovers_both_writers_after_the_same_owner_changes_address() {
    let transition = transition();
    for retained in [true, false] {
        let mut entry = entry(&transition, retained);
        entry.owner.rpc_endpoint = "192.0.2.12:7401".into();
        let partition = recovered(&entry).await;
        let service = ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap();
        install(&service, &entry, &partition);
        service
            .activate_recovered_split_partition(entry.partition_id, entry.owner_epoch, &transition)
            .unwrap();
        assert_eq!(partition.lifecycle(), PartitionLifecycle::Serving);
    }
}

#[tokio::test]
async fn dependent_parent_and_child_require_split_proof_until_the_overlay_is_gone() {
    let transition = transition();
    for retained in [true, false] {
        let mut clean = entry(&transition, retained);
        clean.artifact.tail_overlay = None;
        let partition = recovered(&clean).await;
        let service = ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap();
        install(&service, &clean, &partition);
        assert_eq!(
            service.catalog_overlay_transition_id(clean.partition_id),
            retained.then_some(transition.transition_id)
        );
        let sibling = entry(&transition, !retained);
        assert_eq!(
            service.catalog_overlay_transition_id(sibling.partition_id),
            retained.then_some(transition.transition_id),
        );
        if retained {
            service
                .activate_recovered_split_partition(clean.partition_id, clean.owner_epoch, &transition)
                .unwrap();
        } else {
            service
                .activate_recovered_partition(clean.partition_id, clean.owner_epoch)
                .unwrap();
        }
        assert_eq!(partition.lifecycle(), PartitionLifecycle::Serving);
        assert!(service
            .activate_recovered_partition(clean.partition_id, clean.owner_epoch - 1)
            .is_err());
    }
}

/// A child whose materialized tree was checkpointed before its owner
/// restarted is recovered from that root and carries no overlay artifact,
/// while the catalog still names the overlay. The committed split proves the
/// assignment all the same, and the child starts serving as an ordinary
/// recovered writer.
#[tokio::test]
async fn committed_split_activates_a_child_recovered_from_a_root_that_contains_its_overlay() {
    let transition = transition();
    let published = entry(&transition, false);
    assert!(published.artifact.tail_overlay.is_some());
    let mut without_overlay = published.clone();
    without_overlay.artifact.tail_overlay = None;
    let partition = recovered(&without_overlay).await;
    assert!(!partition.is_prepared_split_child());
    let service = ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap();
    install(&service, &published, &partition);
    assert_eq!(partition.lifecycle(), PartitionLifecycle::Prepared);
    service
        .activate_recovered_split_partition(published.partition_id, 2, &transition)
        .unwrap();
    assert_eq!(partition.lifecycle(), PartitionLifecycle::Serving);
}

#[tokio::test]
async fn materialized_catalog_replaces_unactivated_overlay_with_independent_recovery() {
    let transition = transition();
    let original = entry(&transition, false);
    let overlay = recovered(&original).await;
    let service = ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap();
    install(&service, &original, &overlay);
    let mut clean = original;
    clean.artifact.tail_overlay = None;
    clean.transition_id = None;
    assert!(
        !service.hosts_catalog_assignment(&clean),
        "a prepared overlay cannot serve a materialized catalog without independent recovery"
    );
    let mut page = ChunkKvRangeCatalogPage {
        generation: 2,
        page_index: 0,
        checksum: [0; 32],
        entries: vec![clean.clone()],
    };
    let plain = recovered(&clean).await;
    service
        .reconcile_partitions(std::slice::from_ref(&page), std::slice::from_ref(&plain))
        .unwrap();
    let mut sibling = entry(&transition, true);
    sibling.artifact.tail_overlay = None;
    sibling.transition_id = None;
    page.entries.push(sibling);
    page.entries
        .sort_by(|left, right| left.range.start.cmp(&right.range.start));
    page.seal().unwrap();
    let mut head = ChunkKvRangeCatalogHead {
        generation: 2,
        previous_generation: Some(1),
        checksum: [0; 32],
        pages: vec![ChunkKvRangeCatalogPageRef {
            page_generation: 2,
            page_index: 0,
            first_key: Vec::new(),
            page_checksum: page.checksum,
        }],
    };
    head.seal().unwrap();
    service.install_catalog(&head, &[page]).unwrap();
    service
        .activate_recovered_partition(clean.partition_id, 2)
        .unwrap();
    assert_eq!(plain.lifecycle(), PartitionLifecycle::Serving);
    assert_eq!(overlay.lifecycle(), PartitionLifecycle::Prepared);
}

fn transition() -> SplitTransition {
    let parent_id = Id128 { high: 1, low: 1 };
    let overlay = TailOverlayArtifact {
        source_partition_id: parent_id,
        source_epoch: 1,
        source_stream_name: StreamName { high: 1, low: 1 },
        source_stream_generation: 1,
        replay_offset: 0,
        cutover_offset: 0,
        base_root_manifest_generation: 1,
        base_tree_manifest: 1,
        base_applied_seq: 1,
        cutover_seq: 1,
        target_stream_start_seq: 2,
    };
    let retained = PartitionArtifact {
        tree_id: 1,
        stream_name: StreamName { high: 1, low: 1 },
        tail_overlay: None,
    };
    let child = PartitionArtifact {
        tree_id: 3,
        stream_name: StreamName { high: 1, low: 3 },
        tail_overlay: Some(overlay.clone()),
    };
    let owner = OwnerDescriptor {
        instance_id: 1,
        rpc_endpoint: "127.0.0.1:12000".into(),
    };
    SplitTransition {
        transition_id: Id128 { high: 9, low: 9 },
        parent_id,
        parent_range: KeyRange {
            start: Vec::new(),
            end: None,
        },
        parent_owner: owner.clone(),
        parent_epoch: 1,
        parent_artifact: PartitionArtifact {
            tree_id: 1,
            stream_name: overlay.source_stream_name,
            tail_overlay: None,
        },
        retained_parent_artifact: retained.clone(),
        parent_next_epoch: 2,
        split_key: b"m".to_vec(),
        child: SplitChildAssignment {
            partition_id: Id128 { high: 1, low: 2 },
            range: KeyRange {
                start: b"m".to_vec(),
                end: None,
            },
            owner,
            owner_epoch: 2,
            artifact: child,
        },
        planned_at_ms: 0,
        phase: SplitPhase::CatalogCommitted,
        handoff_proof: None,
        recovery_assignment: None,
        readiness_proof: Some(SplitReadinessProof {
            cutover_seq: 1,
            parent_next_epoch: 2,
            retained_parent_artifact: retained,
            retained_parent_tree_manifest: 1,
            retained_parent_root_manifest_generation: 1,
            retained_parent_applied_seq: 1,
            child_applied_seq: 1,
            child_tree_manifest: 1,
            child_root_manifest_generation: 1,
            child_tail_overlay: overlay,
        }),
        failure: None,
    }
}

fn entry(transition: &SplitTransition, retained: bool) -> ChunkKvRangeCatalogEntry {
    ChunkKvRangeCatalogEntry {
        partition_id: if retained {
            transition.parent_id
        } else {
            transition.child.partition_id
        },
        range: if retained {
            KeyRange {
                start: Vec::new(),
                end: Some(transition.split_key.clone()),
            }
        } else {
            transition.child.range.clone()
        },
        owner: transition.parent_owner.clone(),
        owner_epoch: 2,
        state: ChunkKvRangeCatalogPartitionState::Serving,
        artifact: if retained {
            transition.retained_parent_artifact.clone()
        } else {
            transition.child.artifact.clone()
        },
        transition_id: Some(transition.transition_id),
    }
}

async fn recovered(entry: &ChunkKvRangeCatalogEntry) -> Partition {
    let store = Arc::new(MemoryStreamStore::new(4096));
    let name = entry.artifact.stream_name;
    let stream = ChunkStream::create(
        StreamRecord {
            purpose: crowdb_protocol::chunk_stream::StreamPurpose::Wal,
            stream_name: name,
            metadata_group_id: 1,
            record_version: 1,
            state: StreamRecordState::Active,
            consumer_kind: Some("chunk-kv-partition".into()),
            consumer_id: None,
            created_at_ms: StreamRecord::creation_time_ms(),
        },
        entry.owner_epoch,
        StreamConfig::default(),
        store.clone(),
        store.clone(),
        store,
    )
    .await
    .unwrap();
    let tree = Arc::new(MemoryPartitionTree::with_tree_id(entry.artifact.tree_id));
    tree.apply(
        1,
        &MutationOperation::Put {
            key: entry.range.start.clone(),
            value: vec![1],
        },
    )
    .await
    .unwrap();
    let Some(overlay) = entry.artifact.tail_overlay.as_ref() else {
        return recover_plain(
            entry,
            tree,
            Arc::new(StreamPartitionJournal::new(stream, name).unwrap()),
        )
        .await;
    };
    Partition::recover_prepared(
        PreparedSplitWriterArtifact {
            partition_id: PartitionId {
                high: entry.partition_id.high,
                low: entry.partition_id.low,
            },
            range: PartitionRange {
                start: Some(entry.range.start.clone()),
                end: entry.range.end.clone(),
            },
            ownership_epoch: entry.owner_epoch,
            tree_id: entry.artifact.tree_id,
            tree_manifest: 1,
            root_manifest_generation: 1,
            stream_name: name,
            base_applied_seq: 1,
            parent_id: PartitionId {
                high: overlay.source_partition_id.high,
                low: overlay.source_partition_id.low,
            },
            parent_epoch: 1,
            parent_stream_name: overlay.source_stream_name,
            parent_stream_generation: 1,
            parent_replay_offset: 0,
            parent_cutover_offset: 0,
            applied_seq: 1,
            child_stream_start_seq: 2,
        },
        Checkpoint {
            tree_id: entry.artifact.tree_id,
            tree_manifest: 1,
            root_manifest_generation: 1,
            applied_seq: 1,
            stream_name: name,
            stream_generation: 1,
            replay_offset: 0,
        },
        PartitionConfig::default(),
        tree,
        Arc::new(StreamPartitionJournal::new(stream, name).unwrap()),
    )
    .await
    .unwrap()
}

async fn recover_plain(
    entry: &ChunkKvRangeCatalogEntry,
    tree: Arc<MemoryPartitionTree>,
    journal: Arc<StreamPartitionJournal>,
) -> Partition {
    Partition::recover_prepared_assignment(
        PartitionId {
            high: entry.partition_id.high,
            low: entry.partition_id.low,
        },
        PartitionRange {
            start: Some(entry.range.start.clone()),
            end: entry.range.end.clone(),
        },
        entry.owner_epoch,
        Checkpoint {
            tree_id: entry.artifact.tree_id,
            tree_manifest: 1,
            root_manifest_generation: 1,
            applied_seq: 1,
            stream_name: entry.artifact.stream_name,
            stream_generation: 1,
            replay_offset: 0,
        },
        PartitionConfig::default(),
        tree,
        journal,
    )
    .await
    .unwrap()
}

fn install(service: &ChunkKvService, entry: &ChunkKvRangeCatalogEntry, partition: &Partition) {
    let transition = transition();
    let sibling = self::entry(&transition, entry.partition_id != transition.parent_id);
    install_pair(service, entry, sibling, partition);
}

fn install_pair(
    service: &ChunkKvService,
    entry: &ChunkKvRangeCatalogEntry,
    sibling: ChunkKvRangeCatalogEntry,
    partition: &Partition,
) {
    let mut page = ChunkKvRangeCatalogPage {
        generation: 1,
        page_index: 0,
        entries: vec![entry.clone(), sibling],
        checksum: [0; 32],
    };
    page.entries.sort_by(|a, b| a.range.start.cmp(&b.range.start));
    page.seal().unwrap();
    let mut head = ChunkKvRangeCatalogHead {
        generation: 1,
        previous_generation: None,
        pages: vec![ChunkKvRangeCatalogPageRef {
            page_generation: 1,
            page_index: 0,
            first_key: Vec::new(),
            page_checksum: page.checksum,
        }],
        checksum: [0; 32],
    };
    head.seal().unwrap();
    assert!(page.entries.contains(entry));
    service.install_catalog(&head, &[page]).unwrap();
    service.install_partition(partition).unwrap();
}
