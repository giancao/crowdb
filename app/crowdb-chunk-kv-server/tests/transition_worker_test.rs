// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/process.rs"]
mod test_process;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use crowdb_chunk_kv::memory::MemoryPartitionTree;
use crowdb_chunk_kv::{
    Checkpoint, Partition, PartitionConfig, PartitionId, PartitionJournal, PartitionLifecycle,
    PartitionRange, PartitionTree, PreparedSplitWriterArtifact, SplitArtifact, SplitChild, SplitPlan,
    StreamPartitionJournal, TransitionId,
};
use crowdb_chunk_kv_server::{
    ChunkKvService, Group0ControlStore, Group0Kv, Group0KvError, MonitorError, PreparedLocalSplit,
    TransitionExecutor, TransitionProcessor, TransitionStorage, VersionedValue,
};
use crowdb_chunk_stream::memory::MemoryStreamStore;
use crowdb_chunk_stream::{
    ChunkStream, StreamChunkStore, StreamConfig, StreamMetadataStore, StreamName, StreamRecord,
    StreamRecordState, StreamRegistry,
};
use crowdb_protocol::chunk_kv::{
    AuthorityReleaseProof, ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogHead, ChunkKvRangeCatalogPage,
    ChunkKvRangeCatalogPageRef, ChunkKvRangeCatalogPartitionState, Id128, KeyRange, OwnerDescriptor,
    PartitionArtifact, SplitChildAssignment, SplitPhase, SplitTransition, TargetReadinessProof,
    TransferPhase, TransferReadinessLimits, TransferTransition,
};
use tokio::sync::Mutex;

#[derive(Default)]
struct MemoryKv {
    values: Mutex<HashMap<Vec<u8>, VersionedValue>>,
}

#[async_trait]
impl Group0Kv for MemoryKv {
    async fn get(&self, key: &[u8]) -> Result<Option<VersionedValue>, Group0KvError> {
        Ok(self.values.lock().await.get(key).cloned())
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, VersionedValue)>, Group0KvError> {
        let values = self.values.lock().await;
        let mut found = values
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        found.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        Ok(found)
    }

    async fn put_cas(&self, key: &[u8], value: &[u8], expected_revision: u64) -> Result<(), Group0KvError> {
        let mut values = self.values.lock().await;
        let current_revision = values.get(key).map_or(0, |value| value.revision);
        if current_revision != expected_revision {
            return Err(Group0KvError::CasFailed { current_revision });
        }
        let revision = current_revision.saturating_add(1);
        values.insert(
            key.to_vec(),
            VersionedValue {
                value: value.to_vec(),
                revision,
            },
        );
        Ok(())
    }
}

fn id(low: u64) -> Id128 {
    Id128 { high: 1, low }
}

fn owner(instance_id: u64) -> OwnerDescriptor {
    OwnerDescriptor {
        instance_id,
        rpc_endpoint: format!("127.0.0.1:{}", 9000 + instance_id),
    }
}

fn artifact(tree_id: u64) -> PartitionArtifact {
    PartitionArtifact {
        tree_id,
        stream_name: StreamName {
            high: 5,
            low: tree_id,
        },
        tail_overlay: None,
    }
}

async fn partition(
    partition_id: Id128,
    range: KeyRange,
    epoch: u64,
    artifact: &PartitionArtifact,
    prepared: bool,
) -> Partition {
    partition_with_tree(partition_id, range, epoch, artifact, prepared)
        .await
        .0
}

/// The partition together with its tree, which records the pins released on it.
async fn partition_with_tree(
    partition_id: Id128,
    range: KeyRange,
    epoch: u64,
    artifact: &PartitionArtifact,
    prepared: bool,
) -> (Partition, Arc<MemoryPartitionTree>) {
    let store = Arc::new(MemoryStreamStore::new(4_096));
    let stream = ChunkStream::create(
        StreamRecord {
            purpose: crowdb_protocol::chunk_stream::StreamPurpose::Wal,
            stream_name: artifact.stream_name,
            metadata_group_id: 7,
            record_version: 1,
            state: StreamRecordState::Active,
            consumer_kind: Some("chunk-kv-partition".into()),
            consumer_id: None,
            created_at_ms: StreamRecord::creation_time_ms(),
        },
        epoch,
        StreamConfig::default(),
        store.clone() as Arc<dyn StreamRegistry>,
        store.clone() as Arc<dyn StreamMetadataStore>,
        store as Arc<dyn StreamChunkStore>,
    )
    .await
    .unwrap();
    let memory = Arc::new(MemoryPartitionTree::with_tree_id(artifact.tree_id));
    let tree: Arc<dyn PartitionTree> = memory.clone();
    let journal: Arc<dyn PartitionJournal> =
        Arc::new(StreamPartitionJournal::new(stream, artifact.stream_name).unwrap());
    let partition_range = PartitionRange {
        start: Some(range.start),
        end: range.end,
    };
    let partition = if prepared {
        Partition::recover_prepared_assignment(
            PartitionId {
                high: partition_id.high,
                low: partition_id.low,
            },
            partition_range,
            epoch,
            Checkpoint {
                tree_id: artifact.tree_id,
                tree_manifest: 0,
                root_manifest_generation: 1,
                applied_seq: 0,
                stream_name: artifact.stream_name,
                stream_generation: 1,
                replay_offset: 0,
            },
            PartitionConfig::default(),
            tree,
            journal,
        )
        .await
        .unwrap()
    } else {
        Partition::open(
            PartitionId {
                high: partition_id.high,
                low: partition_id.low,
            },
            partition_range,
            epoch,
            PartitionConfig::default(),
            tree,
            journal,
        )
        .unwrap()
    };
    (partition, memory)
}

struct FakeStorage {
    recovered: Partition,
    split: SplitArtifact,
    expected_split_parent_range: Option<PartitionRange>,
}

struct LiveCatchupStorage {
    recovered: Partition,
    recover_calls: AtomicUsize,
    catchup_calls: AtomicUsize,
}

#[async_trait]
impl TransitionStorage for LiveCatchupStorage {
    async fn recover_split_parent(
        &self,
        _: &ChunkKvRangeCatalogEntry,
        _: Id128,
    ) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn recover_handoff_child(&self, _: &SplitTransition) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn release_aborted_child_pin(&self, _: &SplitTransition) -> Result<(), MonitorError> {
        panic!("unexpected split abort")
    }

    async fn recover_partition(&self, _entry: &ChunkKvRangeCatalogEntry) -> Result<Partition, MonitorError> {
        self.recover_calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.recovered.clone())
    }

    async fn catch_up_transfer_target(
        &self,
        target: &Partition,
        _entry: &ChunkKvRangeCatalogEntry,
    ) -> Result<(), MonitorError> {
        assert_eq!(
            target.snapshot().partition_id,
            self.recovered.snapshot().partition_id
        );
        self.catchup_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn prepare_transfer_source(
        &self,
        _source: &Partition,
        transition: &TransferTransition,
    ) -> Result<PartitionArtifact, MonitorError> {
        Ok(transition.target_artifact.clone())
    }

    async fn prepare_split(
        &self,
        _parent: &Partition,
        _transition: &SplitTransition,
        _max_catchup_lag_records: u64,
    ) -> Result<PreparedLocalSplit, MonitorError> {
        Err(MonitorError::PlanFailed("split is not used".into()))
    }
}

#[async_trait]
impl TransitionStorage for FakeStorage {
    async fn recover_split_parent(
        &self,
        _: &ChunkKvRangeCatalogEntry,
        _: Id128,
    ) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn recover_handoff_child(&self, _: &SplitTransition) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn release_aborted_child_pin(&self, _: &SplitTransition) -> Result<(), MonitorError> {
        panic!("unexpected split abort")
    }

    async fn recover_partition(&self, _entry: &ChunkKvRangeCatalogEntry) -> Result<Partition, MonitorError> {
        Ok(self.recovered.clone())
    }

    async fn prepare_transfer_source(
        &self,
        _source: &Partition,
        transition: &TransferTransition,
    ) -> Result<PartitionArtifact, MonitorError> {
        Ok(transition.target_artifact.clone())
    }

    async fn prepare_split(
        &self,
        parent: &Partition,
        transition: &SplitTransition,
        _max_catchup_lag_records: u64,
    ) -> Result<PreparedLocalSplit, MonitorError> {
        if let Some(expected) = &self.expected_split_parent_range {
            assert_eq!(&parent.snapshot().range, expected);
        }
        let child = partition(
            transition.child.partition_id,
            transition.child.range.clone(),
            transition.child.owner_epoch,
            &transition.child.artifact,
            true,
        )
        .await;
        let retained_parent = partition(
            transition.parent_id,
            KeyRange {
                start: transition.parent_range.start.clone(),
                end: Some(transition.split_key.clone()),
            },
            transition.parent_next_epoch,
            &transition.retained_parent_artifact,
            true,
        )
        .await;
        Ok(PreparedLocalSplit {
            artifact: self.split.clone(),
            retained_parent,
            child,
        })
    }
}

fn transfer(phase: TransferPhase) -> TransferTransition {
    let source_artifact = artifact(11);
    let mut target_artifact = source_artifact.clone();
    target_artifact.stream_name = StreamName { high: 5, low: 12 };
    target_artifact.tail_overlay = Some(crowdb_protocol::chunk_kv::TailOverlayArtifact {
        source_partition_id: id(1),
        source_epoch: 3,
        source_stream_name: source_artifact.stream_name,
        source_stream_generation: 1,
        replay_offset: 0,
        cutover_offset: 0,
        base_root_manifest_generation: 1,
        base_tree_manifest: 1,
        base_applied_seq: 0,
        cutover_seq: 0,
        target_stream_start_seq: 1,
    });
    TransferTransition {
        transition_id: id(90),
        partition_id: id(1),
        range: KeyRange {
            start: Vec::new(),
            end: None,
        },
        source: owner(1),
        source_epoch: 3,
        target: owner(2),
        target_epoch: 4,
        artifact: source_artifact,
        target_artifact,
        readiness_limits: TransferReadinessLimits {
            max_tail_records: 100,
            max_tail_bytes: 1_000_000,
            max_estimated_catchup_ms: 1_000,
            prepare_deadline_ms: 1_000,
            forwarding_grace_ms: 1_000,
        },
        planned_at_ms: 0,
        old_grant_expires_at_ms: 100,
        phase,
        release_proof: None,
        readiness_proof: None,
        catchup_proof: None,
        failure: None,
    }
}

#[tokio::test]
async fn returning_source_releases_its_writer_after_durable_lease_exclusion() {
    for (epoch, prepared) in [(3, false), (3, true), (4, true)] {
        let store = Arc::new(Group0ControlStore::new(Arc::new(MemoryKv::default())));
        let mut transition = transfer(TransferPhase::TargetPreparing);
        transition.target_artifact = transition.artifact.clone();
        transition.release_proof = Some(AuthorityReleaseProof::LeaseExpired {
            activation_not_before_ms: 105,
        });
        store.persist_transfer_transition(&transition, 0).await.unwrap();
        let source = partition(id(1), KeyRange::default(), epoch, &artifact(11), prepared).await;
        let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
        service.install_partition(&source).unwrap();
        let executor = Arc::new(
            TransitionExecutor::with_storage(
                1,
                service,
                Arc::new(FakeStorage {
                    recovered: source.clone(),
                    split: split_artifact(&split_transition()),
                    expected_split_parent_range: None,
                }),
                8,
            )
            .unwrap(),
        );
        let processor = TransitionProcessor::new(1, store, executor);
        processor.tick().await.unwrap();
        processor.tick().await.unwrap();
        assert_eq!(
            source.lifecycle(),
            if epoch == 3 {
                PartitionLifecycle::TransferQuiesced
            } else {
                PartitionLifecycle::Prepared
            }
        );
    }
}

fn split_transition() -> SplitTransition {
    SplitTransition {
        transition_id: id(91),
        parent_id: id(1),
        parent_range: KeyRange {
            start: Vec::new(),
            end: None,
        },
        parent_owner: owner(1),
        parent_epoch: 3,
        parent_artifact: artifact(11),
        retained_parent_artifact: artifact(11),
        parent_next_epoch: 4,
        split_key: b"m".to_vec(),
        child: SplitChildAssignment {
            partition_id: id(3),
            range: KeyRange {
                start: b"m".to_vec(),
                end: None,
            },
            owner: owner(1),
            owner_epoch: 4,
            artifact: artifact(13),
        },
        planned_at_ms: 0,
        phase: SplitPhase::ParentPreparing,
        handoff_proof: None,
        recovery_assignment: None,
        readiness_proof: None,
        failure: None,
    }
}

fn split_artifact(transition: &SplitTransition) -> SplitArtifact {
    let child = |assignment: &SplitChildAssignment| PreparedSplitWriterArtifact {
        partition_id: PartitionId {
            high: assignment.partition_id.high,
            low: assignment.partition_id.low,
        },
        range: PartitionRange {
            start: Some(assignment.range.start.clone()),
            end: assignment.range.end.clone(),
        },
        ownership_epoch: assignment.owner_epoch,
        tree_id: assignment.artifact.tree_id,
        tree_manifest: 2,
        root_manifest_generation: 2,
        stream_name: assignment.artifact.stream_name,
        base_applied_seq: 8,
        parent_id: PartitionId {
            high: transition.parent_id.high,
            low: transition.parent_id.low,
        },
        parent_epoch: transition.parent_epoch,
        parent_stream_name: StreamName { high: 5, low: 11 },
        parent_stream_generation: 1,
        parent_replay_offset: 0,
        parent_cutover_offset: 8,
        applied_seq: 8,
        child_stream_start_seq: 9,
    };
    SplitArtifact {
        transition_id: TransitionId {
            high: transition.transition_id.high,
            low: transition.transition_id.low,
        },
        parent_id: PartitionId {
            high: transition.parent_id.high,
            low: transition.parent_id.low,
        },
        parent_epoch: transition.parent_epoch,
        parent_next_epoch: transition.parent_next_epoch,
        shared_view_generation: 0,
        cutover_seq: 8,
        retained_parent: child(&SplitChildAssignment {
            partition_id: transition.parent_id,
            range: KeyRange {
                start: transition.parent_range.start.clone(),
                end: Some(transition.split_key.clone()),
            },
            owner: transition.parent_owner.clone(),
            owner_epoch: transition.parent_next_epoch,
            artifact: transition.retained_parent_artifact.clone(),
        }),
        child: child(&transition.child),
    }
}

#[tokio::test]
async fn source_worker_quiesces_before_returning_release_proof() {
    let parent_artifact = artifact(11);
    let source = partition(
        id(1),
        KeyRange {
            start: Vec::new(),
            end: None,
        },
        3,
        &parent_artifact,
        false,
    )
    .await;
    let unused = partition(id(9), KeyRange::default(), 1, &artifact(99), true).await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
    service.install_partition(&source).unwrap();
    let worker = TransitionExecutor::with_storage(
        1,
        service,
        Arc::new(FakeStorage {
            recovered: unused,
            split: split_artifact(&split_transition()),
            expected_split_parent_range: None,
        }),
        8,
    )
    .unwrap();

    assert_eq!(
        worker
            .fence_transfer_source(&{
                let mut transition = transfer(TransferPhase::TargetPreparing);
                transition.phase = TransferPhase::AwaitingFence;
                transition.readiness_proof = Some(TargetReadinessProof {
                    target_instance_id: 2,
                    target_epoch: 4,
                    artifact: transition.target_artifact.clone(),
                    durable_tail: 0,
                });
                transition
            })
            .await
            .unwrap(),
        AuthorityReleaseProof::ExplicitFence {
            source_instance_id: 1,
            source_epoch: 3,
            durable_tail: 0,
            durable_tail_offset: 0,
        }
    );
    assert_eq!(source.lifecycle(), PartitionLifecycle::TransferQuiesced);
}

#[tokio::test]
async fn target_worker_recovers_but_does_not_activate_assignment() {
    let target_artifact = transfer(TransferPhase::TargetPreparing).target_artifact;
    let recovered = partition(id(1), KeyRange::default(), 4, &target_artifact, true).await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
    let worker = TransitionExecutor::with_storage(
        2,
        Arc::clone(&service),
        Arc::new(FakeStorage {
            recovered: recovered.clone(),
            split: split_artifact(&split_transition()),
            expected_split_parent_range: None,
        }),
        8,
    )
    .unwrap();

    let proof = worker
        .prepare_transfer_target(&transfer(TransferPhase::TargetPreparing))
        .await
        .unwrap();
    assert_eq!(proof.target_instance_id, 2);
    assert_eq!(proof.target_epoch, 4);
    assert_eq!(proof.durable_tail, 0);
    assert_eq!(recovered.lifecycle(), PartitionLifecycle::Prepared);
    let transition = transfer(TransferPhase::TargetPreparing);
    service
        .reconcile_partitions(
            &[crowdb_protocol::chunk_kv::ChunkKvRangeCatalogPage {
                generation: 2,
                page_index: 0,
                checksum: [0; 32],
                entries: vec![ChunkKvRangeCatalogEntry {
                    partition_id: transition.partition_id,
                    range: transition.range,
                    owner: transition.source,
                    owner_epoch: transition.source_epoch,
                    state: crowdb_protocol::chunk_kv::ChunkKvRangeCatalogPartitionState::Serving,
                    artifact: transition.artifact,
                    transition_id: None,
                }],
            }],
            &[],
        )
        .unwrap();
    assert!(
        service
            .registry_observation(1024, 0)
            .hosted
            .iter()
            .any(|hosted| { hosted.partition_id == id(1) && hosted.owner_epoch == 4 && !hosted.recovering }),
        "a catalog refresh before cutover must retain the prepared target readiness"
    );
    assert_eq!(recovered.lifecycle(), PartitionLifecycle::Prepared);
    let transition = transfer(TransferPhase::TargetPreparing);
    let assignment = ChunkKvRangeCatalogEntry {
        partition_id: transition.partition_id,
        range: transition.range,
        owner: transition.target,
        owner_epoch: transition.target_epoch,
        state: crowdb_protocol::chunk_kv::ChunkKvRangeCatalogPartitionState::Prepared,
        artifact: transition.target_artifact,
        transition_id: Some(transition.transition_id),
    };
    assert!(service.hosts_catalog_assignment(&assignment));
    service
        .reconcile_partitions(
            &[crowdb_protocol::chunk_kv::ChunkKvRangeCatalogPage {
                generation: 3,
                page_index: 0,
                checksum: [0; 32],
                entries: vec![assignment],
            }],
            &[],
        )
        .unwrap();
    assert_eq!(service.registry_observation(1024, 0).hosted.len(), 1);
    assert_eq!(recovered.lifecycle(), PartitionLifecycle::Prepared);
}

#[tokio::test]
async fn final_target_catchup_reuses_the_live_prepared_partition() {
    let mut transition = transfer(TransferPhase::CatchupPublished);
    transition.readiness_proof = Some(TargetReadinessProof {
        target_instance_id: 2,
        target_epoch: 4,
        artifact: transition.target_artifact.clone(),
        durable_tail: 0,
    });
    transition.release_proof = Some(AuthorityReleaseProof::ExplicitFence {
        source_instance_id: 1,
        source_epoch: 3,
        durable_tail: 0,
        durable_tail_offset: 0,
    });
    transition.validate().unwrap();
    let recovered = partition(
        id(1),
        transition.range.clone(),
        transition.target_epoch,
        &transition.target_artifact,
        true,
    )
    .await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
    service.install_partition(&recovered).unwrap();
    let storage = Arc::new(LiveCatchupStorage {
        recovered,
        recover_calls: AtomicUsize::new(0),
        catchup_calls: AtomicUsize::new(0),
    });
    let worker = TransitionExecutor::with_storage(2, service, storage.clone(), 8).unwrap();

    let proof = worker.prepare_transfer_target(&transition).await.unwrap();

    assert_eq!(proof.durable_tail, 0);
    assert_eq!(storage.catchup_calls.load(Ordering::Relaxed), 1);
    assert_eq!(storage.recover_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn split_worker_reports_only_a_common_child_frontier() {
    let transition = split_transition();
    let parent = partition(
        id(1),
        transition.parent_range.clone(),
        3,
        &transition.parent_artifact,
        false,
    )
    .await;
    let unused = partition(id(9), KeyRange::default(), 1, &artifact(99), true).await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
    service.install_partition(&parent).unwrap();
    let worker = TransitionExecutor::with_storage(
        1,
        service,
        Arc::new(FakeStorage {
            recovered: unused,
            split: split_artifact(&transition),
            expected_split_parent_range: None,
        }),
        8,
    )
    .unwrap();

    let proof = worker.prepare_split_parent(&transition).await.unwrap();
    assert_eq!(proof.cutover_seq, 8);
    assert_eq!(proof.child_applied_seq, 8);
    assert_eq!(proof.parent_next_epoch, 4);
    assert_eq!(
        worker.prepare_split_parent(&transition).await.unwrap(),
        proof,
        "a durable readiness retry requires the child handle to remain installed"
    );
}

fn local_split_plan(transition: &SplitTransition) -> SplitPlan {
    SplitPlan {
        transition_id: TransitionId {
            high: transition.transition_id.high,
            low: transition.transition_id.low,
        },
        parent_id: PartitionId {
            high: transition.parent_id.high,
            low: transition.parent_id.low,
        },
        parent_epoch: transition.parent_epoch,
        parent_range: PartitionRange {
            start: Some(transition.parent_range.start.clone()),
            end: transition.parent_range.end.clone(),
        },
        parent_next_epoch: transition.parent_next_epoch,
        split_key: transition.split_key.clone(),
        child: SplitChild {
            partition_id: PartitionId {
                high: transition.child.partition_id.high,
                low: transition.child.partition_id.low,
            },
            range: PartitionRange {
                start: Some(transition.child.range.start.clone()),
                end: transition.child.range.end.clone(),
            },
            ownership_epoch: transition.child.owner_epoch,
        },
    }
}

fn zero_seq_split_artifact(transition: &SplitTransition) -> SplitArtifact {
    let mut artifact = split_artifact(transition);
    artifact.shared_view_generation = 1;
    artifact.cutover_seq = 0;
    for writer in [&mut artifact.retained_parent, &mut artifact.child] {
        writer.base_applied_seq = 0;
        writer.applied_seq = 0;
        writer.parent_cutover_offset = 0;
        writer.child_stream_start_seq = 1;
    }
    artifact
}

async fn install_zero_seq_local_split(
    service: &ChunkKvService,
    parent: &Partition,
    transition: &SplitTransition,
) -> Partition {
    let retained = partition(
        transition.parent_id,
        KeyRange {
            start: transition.parent_range.start.clone(),
            end: Some(transition.split_key.clone()),
        },
        transition.parent_next_epoch,
        &transition.retained_parent_artifact,
        true,
    )
    .await;
    let child = partition(
        transition.child.partition_id,
        transition.child.range.clone(),
        transition.child.owner_epoch,
        &transition.child.artifact,
        true,
    )
    .await;
    let artifact = zero_seq_split_artifact(transition);
    retained.activate_recovered(transition.parent_next_epoch).unwrap();
    child.activate_recovered(transition.child.owner_epoch).unwrap();
    let plan = local_split_plan(transition);
    parent.begin_split(plan.clone()).await.unwrap();
    parent
        .install_split_ingress(retained.clone(), child)
        .await
        .unwrap();
    parent.begin_split_finalization(plan.transition_id).await.unwrap();
    parent.record_split_artifact(artifact.clone()).await.unwrap();
    service.record_local_split_ready(&artifact).await.unwrap();
    retained
}

async fn service_after_local_split(first: &SplitTransition) -> (Arc<ChunkKvService>, Partition) {
    let parent = partition(
        first.parent_id,
        first.parent_range.clone(),
        first.parent_epoch,
        &first.parent_artifact,
        false,
    )
    .await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 8).unwrap());
    service.install_partition(&parent).unwrap();
    let retained = install_zero_seq_local_split(&service, &parent, first).await;
    (service, retained)
}

#[tokio::test]
async fn repeated_local_split_uses_current_retained_writer() {
    let first = split_transition();
    let (service, retained) = service_after_local_split(&first).await;

    let second = SplitTransition {
        transition_id: id(92),
        parent_id: first.parent_id,
        parent_range: KeyRange {
            start: first.parent_range.start,
            end: Some(first.split_key),
        },
        parent_owner: owner(1),
        parent_epoch: 4,
        parent_artifact: first.retained_parent_artifact.clone(),
        retained_parent_artifact: first.retained_parent_artifact,
        parent_next_epoch: 5,
        split_key: b"g".to_vec(),
        child: SplitChildAssignment {
            partition_id: id(4),
            range: KeyRange {
                start: b"g".to_vec(),
                end: Some(b"m".to_vec()),
            },
            owner: owner(1),
            owner_epoch: 5,
            artifact: artifact(15),
        },
        planned_at_ms: 0,
        phase: SplitPhase::ParentPreparing,
        handoff_proof: None,
        recovery_assignment: None,
        readiness_proof: None,
        failure: None,
    };
    let unused = partition(id(9), KeyRange::default(), 1, &artifact(99), true).await;
    let worker = TransitionExecutor::with_storage(
        1,
        Arc::clone(&service),
        Arc::new(FakeStorage {
            recovered: unused,
            split: split_artifact(&second),
            expected_split_parent_range: Some(retained.snapshot().range),
        }),
        8,
    )
    .unwrap();

    worker.prepare_split_parent(&second).await.unwrap();
    install_zero_seq_local_split(&service, &retained, &second).await;
}

#[tokio::test]
async fn processor_persists_target_preparing_before_readiness() {
    let kv = Arc::new(MemoryKv::default());
    let store = Arc::new(Group0ControlStore::new(kv));
    let transition = transfer(TransferPhase::TargetPreparing);
    assert_eq!(
        store.persist_transfer_transition(&transition, 0).await.unwrap(),
        1
    );
    let recovered = partition(id(1), KeyRange::default(), 4, &transition.target_artifact, true).await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
    let executor = Arc::new(
        TransitionExecutor::with_storage(
            2,
            service,
            Arc::new(FakeStorage {
                recovered,
                split: split_artifact(&split_transition()),
                expected_split_parent_range: None,
            }),
            8,
        )
        .unwrap(),
    );
    let processor = TransitionProcessor::new(2, Arc::clone(&store), executor);

    processor.tick().await.unwrap();
    let (stored, revision) = store
        .load_transfer_transition(transition.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.phase, TransferPhase::TargetPrepared);
    assert!(stored.readiness_proof.is_some());
    assert_eq!(revision, 2);
}

#[tokio::test]
async fn processor_recovers_durable_prepared_target_and_cleans_authoritative_abort() {
    for phase in [TransferPhase::TargetPrepared, TransferPhase::AwaitingFence] {
        let store = Arc::new(Group0ControlStore::new(Arc::new(MemoryKv::default())));
        let mut transition = transfer(phase);
        transition.readiness_proof = Some(TargetReadinessProof {
            target_instance_id: 2,
            target_epoch: 4,
            artifact: transition.target_artifact.clone(),
            durable_tail: 0,
        });
        store.persist_transfer_transition(&transition, 0).await.unwrap();
        let recovered = partition(id(1), KeyRange::default(), 4, &transition.target_artifact, true).await;
        let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
        let storage = Arc::new(LiveCatchupStorage {
            recovered: recovered.clone(),
            recover_calls: AtomicUsize::new(0),
            catchup_calls: AtomicUsize::new(0),
        });
        let executor =
            Arc::new(TransitionExecutor::with_storage(2, service.clone(), storage.clone(), 8).unwrap());
        let processor = TransitionProcessor::new(2, store.clone(), executor);
        processor.tick().await.unwrap();
        processor.tick().await.unwrap();
        assert_eq!(storage.recover_calls.load(Ordering::Relaxed), 1);
        assert_eq!(recovered.lifecycle(), PartitionLifecycle::Prepared);
        assert_eq!(service.registry_observation(1024, 0).hosted.len(), 1);
        let (stored, revision) = store
            .load_transfer_transition(transition.transition_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.phase, phase);
        assert_eq!(revision, 1, "recovery must not rewind the durable transition");
        let mut machine = crowdb_chunk_kv_server::TransferStateMachine::restore(stored).unwrap();
        machine.abort("authoritative cancellation").unwrap();
        store
            .persist_transfer_transition(machine.transition(), revision)
            .await
            .unwrap();
        processor.tick().await.unwrap();
        assert!(service.registry_observation(1024, 0).hosted.is_empty());
        processor.tick().await.unwrap();
        assert!(service.registry_observation(1024, 0).hosted.is_empty());
    }
}

#[tokio::test]
async fn processor_resumes_planned_split_through_durable_readiness() {
    let kv = Arc::new(MemoryKv::default());
    let store = Arc::new(Group0ControlStore::new(kv));
    let mut transition = split_transition();
    transition.phase = SplitPhase::Planned;
    store.persist_split_transition(&transition, 0).await.unwrap();
    let parent = partition(
        id(1),
        transition.parent_range.clone(),
        3,
        &transition.parent_artifact,
        false,
    )
    .await;
    let recovered = partition(id(9), KeyRange::default(), 1, &artifact(99), true).await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
    service.install_partition(&parent).unwrap();
    let executor = Arc::new(
        TransitionExecutor::with_storage(
            1,
            service,
            Arc::new(FakeStorage {
                recovered,
                split: split_artifact(&transition),
                expected_split_parent_range: None,
            }),
            8,
        )
        .unwrap(),
    );
    let processor = TransitionProcessor::new(1, Arc::clone(&store), executor);

    processor.tick().await.unwrap();
    let (stored, revision) = store
        .load_split_transition(transition.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.phase, SplitPhase::ChildPrepared);
    assert_eq!(stored.readiness_proof.unwrap().cutover_seq, 8);
    assert_eq!(revision, 3);
}

#[tokio::test]
async fn failed_transfer_does_not_starve_independent_split_processing() {
    let store = Arc::new(Group0ControlStore::new(Arc::new(MemoryKv::default())));
    let mut failing = transfer(TransferPhase::SourcePreparing);
    failing.partition_id = id(404);
    store.persist_transfer_transition(&failing, 0).await.unwrap();
    let mut split = split_transition();
    split.phase = SplitPhase::Planned;
    store.persist_split_transition(&split, 0).await.unwrap();
    let parent = partition(
        split.parent_id,
        split.parent_range.clone(),
        split.parent_epoch,
        &split.parent_artifact,
        false,
    )
    .await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
    service.install_partition(&parent).unwrap();
    let executor = Arc::new(
        TransitionExecutor::with_storage(
            1,
            service,
            Arc::new(FakeStorage {
                recovered: partition(id(9), KeyRange::default(), 1, &artifact(99), true).await,
                split: split_artifact(&split),
                expected_split_parent_range: None,
            }),
            8,
        )
        .unwrap(),
    );
    let processor = TransitionProcessor::new(1, store.clone(), executor);
    let failure = processor.tick().await.unwrap_err();
    assert!(failure
        .to_string()
        .contains("transfer source partition is not hosted"));
    let (stored, _) = store
        .load_split_transition(split.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.phase, SplitPhase::ChildPrepared);
    assert_eq!(stored.readiness_proof.unwrap().cutover_seq, 8);
}

fn transition_pin(id: Id128) -> crowdb_chunk_kv::TransitionId {
    crowdb_chunk_kv::TransitionId {
        high: id.high,
        low: id.low,
    }
}

/// The target of a committed transfer stops before it releases the pin on the
/// source's base root, and the partition moves on to another instance. The
/// pin is keyed by the transfer, so the instance that hosts the partition now
/// releases it. The source's fenced handle of the old epoch leaves it to them.
#[tokio::test]
async fn the_current_host_releases_the_pin_of_a_committed_transfer_it_took_no_part_in() {
    for (instance, epoch, releases) in [(3_u64, 5_u64, 1_u64), (1, 3, 0)] {
        let store = Arc::new(Group0ControlStore::new(Arc::new(MemoryKv::default())));
        let mut transition = transfer(TransferPhase::CatalogCommitted);
        let proof = TargetReadinessProof {
            target_instance_id: 2,
            target_epoch: 4,
            artifact: transition.target_artifact.clone(),
            durable_tail: 0,
        };
        transition.release_proof = Some(AuthorityReleaseProof::LeaseExpired {
            activation_not_before_ms: 105,
        });
        transition.readiness_proof = Some(proof.clone());
        transition.catchup_proof = Some(proof);
        store.persist_transfer_transition(&transition, 0).await.unwrap();
        let (hosted, tree) = partition_with_tree(
            transition.partition_id,
            KeyRange::default(),
            epoch,
            &transition.target_artifact,
            false,
        )
        .await;
        let service =
            Arc::new(ChunkKvService::new(test_process::TestProcess::authority(instance), 4).unwrap());
        service.install_partition(&hosted).unwrap();
        let executor = Arc::new(
            TransitionExecutor::with_storage(
                instance,
                service,
                Arc::new(FakeStorage {
                    recovered: hosted.clone(),
                    split: split_artifact(&split_transition()),
                    expected_split_parent_range: None,
                }),
                8,
            )
            .unwrap(),
        );
        TransitionProcessor::new(instance, store, executor)
            .tick()
            .await
            .unwrap();
        let (calls, last) = tree.unpinned_for_tests();
        assert_eq!(calls, releases, "instance {instance}");
        if releases != 0 {
            assert_eq!(last, transition_pin(transition.transition_id));
        }
    }
}

/// A split its named owner prepared and the monitor then committed.
async fn committed_split(store: &Arc<Group0ControlStore>) -> SplitTransition {
    let mut transition = split_transition();
    transition.phase = SplitPhase::Planned;
    store.persist_split_transition(&transition, 0).await.unwrap();
    let parent = partition(
        transition.parent_id,
        transition.parent_range.clone(),
        transition.parent_epoch,
        &transition.parent_artifact,
        false,
    )
    .await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(1), 4).unwrap());
    service.install_partition(&parent).unwrap();
    let executor = Arc::new(
        TransitionExecutor::with_storage(
            1,
            service,
            Arc::new(FakeStorage {
                recovered: partition(id(9), KeyRange::default(), 1, &artifact(99), true).await,
                split: split_artifact(&transition),
                expected_split_parent_range: None,
            }),
            8,
        )
        .unwrap(),
    );
    TransitionProcessor::new(1, Arc::clone(store), executor)
        .tick()
        .await
        .unwrap();
    let (mut committed, revision) = store
        .load_split_transition(transition.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.phase, SplitPhase::ChildPrepared);
    committed.phase = SplitPhase::CatalogCommitted;
    store
        .persist_split_transition(&committed, revision)
        .await
        .unwrap();
    committed
}

/// The catalog after both sides of `split` moved to `successor` and the child
/// was materialized: one epoch on, no overlay and no split marker.
fn materialized_split_catalog(
    split: &SplitTransition,
    successor: &OwnerDescriptor,
) -> (ChunkKvRangeCatalogHead, ChunkKvRangeCatalogPage) {
    let entry =
        |partition_id, range: KeyRange, owner_epoch, artifact: &PartitionArtifact| ChunkKvRangeCatalogEntry {
            partition_id,
            range,
            owner: successor.clone(),
            owner_epoch,
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: PartitionArtifact {
                tail_overlay: None,
                ..artifact.clone()
            },
            transition_id: None,
        };
    let mut page = ChunkKvRangeCatalogPage {
        generation: 1,
        page_index: 0,
        entries: vec![
            entry(
                split.parent_id,
                KeyRange {
                    start: Vec::new(),
                    end: Some(split.split_key.clone()),
                },
                split.parent_next_epoch + 1,
                &split.retained_parent_artifact,
            ),
            entry(
                split.child.partition_id,
                split.child.range.clone(),
                split.child.owner_epoch + 1,
                &split.child.artifact,
            ),
        ],
        checksum: [0; 32],
    };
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
    (head, page)
}

/// The owner of a split stops after the catalog cleared the split's markers
/// and before it released the two pins, and both sides move to another
/// instance. That instance hosts the partitions, so it releases the pins
/// although the split names another owner, and only once its catalog shows
/// the child independent.
#[tokio::test]
async fn the_current_host_releases_the_pins_of_a_split_whose_owner_is_gone() {
    let store = Arc::new(Group0ControlStore::new(Arc::new(MemoryKv::default())));
    let committed = committed_split(&store).await;
    let (parent, parent_tree) = partition_with_tree(
        committed.parent_id,
        KeyRange {
            start: Vec::new(),
            end: Some(committed.split_key.clone()),
        },
        committed.parent_next_epoch + 1,
        &committed.retained_parent_artifact,
        false,
    )
    .await;
    let (child, child_tree) = partition_with_tree(
        committed.child.partition_id,
        committed.child.range.clone(),
        committed.child.owner_epoch + 1,
        &committed.child.artifact,
        false,
    )
    .await;
    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
    service.install_partition(&parent).unwrap();
    service.install_partition(&child).unwrap();
    let executor = Arc::new(
        TransitionExecutor::with_storage(
            2,
            service.clone(),
            Arc::new(FakeStorage {
                recovered: partition(id(9), KeyRange::default(), 1, &artifact(99), true).await,
                split: split_artifact(&committed),
                expected_split_parent_range: None,
            }),
            8,
        )
        .unwrap(),
    );
    let processor = TransitionProcessor::new(2, Arc::clone(&store), executor);

    // This instance has no catalog yet that shows the child independent.
    processor.tick().await.unwrap();
    assert_eq!(parent_tree.unpinned_for_tests().0, 0);
    assert_eq!(child_tree.unpinned_for_tests().0, 0);

    let (head, page) = materialized_split_catalog(&committed, &owner(2));
    service.install_catalog(&head, &[page]).unwrap();
    processor.tick().await.unwrap();
    let pin = transition_pin(committed.transition_id);
    assert_eq!(parent_tree.unpinned_for_tests(), (1, pin));
    assert_eq!(child_tree.unpinned_for_tests(), (1, pin));
}

struct RecordingTransferStorage {
    recovered_streams: Mutex<Vec<StreamName>>,
}

#[async_trait]
impl TransitionStorage for RecordingTransferStorage {
    async fn recover_split_parent(
        &self,
        _: &ChunkKvRangeCatalogEntry,
        _: Id128,
    ) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn recover_handoff_child(&self, _: &SplitTransition) -> Result<Partition, MonitorError> {
        panic!("unexpected reassignment")
    }
    async fn release_aborted_child_pin(&self, _: &SplitTransition) -> Result<(), MonitorError> {
        panic!("unexpected split abort")
    }

    async fn recover_partition(&self, entry: &ChunkKvRangeCatalogEntry) -> Result<Partition, MonitorError> {
        self.recovered_streams
            .lock()
            .await
            .push(entry.artifact.stream_name);
        Ok(partition(
            entry.partition_id,
            entry.range.clone(),
            entry.owner_epoch,
            &entry.artifact,
            true,
        )
        .await)
    }

    async fn catch_up_transfer_target(
        &self,
        _: &Partition,
        _: &ChunkKvRangeCatalogEntry,
    ) -> Result<(), MonitorError> {
        Ok(())
    }

    async fn prepare_transfer_source(
        &self,
        _: &Partition,
        transition: &TransferTransition,
    ) -> Result<PartitionArtifact, MonitorError> {
        Ok(transition.target_artifact.clone())
    }

    async fn prepare_split(
        &self,
        _: &Partition,
        _: &SplitTransition,
        _: u64,
    ) -> Result<PreparedLocalSplit, MonitorError> {
        Err(MonitorError::PlanFailed("split is not used".into()))
    }
}

#[tokio::test]
async fn lease_expired_transfer_replaces_stale_prepared_overlay_target() {
    let mut transition = transfer(TransferPhase::TargetPreparing);
    let overlay_stream = transition.target_artifact.stream_name;
    let original_stream = transition.artifact.stream_name;
    assert_ne!(overlay_stream, original_stream);

    let service = Arc::new(ChunkKvService::new(test_process::TestProcess::authority(2), 4).unwrap());
    let storage = Arc::new(RecordingTransferStorage {
        recovered_streams: Mutex::new(Vec::new()),
    });
    let worker = TransitionExecutor::with_storage(2, Arc::clone(&service), storage.clone(), 8).unwrap();

    // First preparation stages the live-transfer target on its new stream.
    let first = worker.prepare_transfer_target(&transition).await.unwrap();
    assert_eq!(first.artifact.stream_name, overlay_stream);

    // Source lease exclusion discards the unpublished overlay and switches the
    // same transfer back to the original stream at the same target epoch.
    transition.target_artifact = transition.artifact.clone();
    transition.readiness_proof = None;
    transition.catchup_proof = None;
    transition.release_proof = Some(AuthorityReleaseProof::LeaseExpired {
        activation_not_before_ms: 105,
    });
    transition.phase = TransferPhase::TargetPreparing;
    transition.validate().unwrap();

    let second = worker.prepare_transfer_target(&transition).await.unwrap();
    assert_eq!(second.artifact.stream_name, original_stream);
    assert_eq!(
        *storage.recovered_streams.lock().await,
        vec![overlay_stream, original_stream]
    );
    let serving = ChunkKvRangeCatalogEntry {
        partition_id: transition.partition_id,
        range: transition.range.clone(),
        owner: transition.target.clone(),
        owner_epoch: transition.target_epoch,
        state: ChunkKvRangeCatalogPartitionState::Serving,
        artifact: transition.target_artifact.clone(),
        transition_id: Some(transition.transition_id),
    };
    assert!(service.hosts_catalog_assignment(&serving));
    service
        .reconcile_partitions(
            &[ChunkKvRangeCatalogPage {
                generation: 4,
                page_index: 0,
                checksum: [0; 32],
                entries: vec![serving],
            }],
            &[],
        )
        .unwrap();
}
