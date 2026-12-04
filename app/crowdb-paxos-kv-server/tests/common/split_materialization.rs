// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::catalog_publication::{replace_json, tick};
use super::*;
use crowdb_protocol::chunk_stream::{StreamProcessLease, StreamPurpose};
use crowdb_protocol::key::StreamProcessLeaseKey;

#[path = "split_materialization/transfer.rs"]
mod transfer;

struct TestMaterialization {
    control: Group0ControlPlane,
    split: SplitTransition,
    head: ChunkKvRangeCatalogHead,
    page: ChunkKvRangeCatalogPage,
}

#[tokio::test]
async fn both_sides_can_finish_before_the_split_commit_status_is_persisted() {
    let (control, prepared) = assert_chunk_kv_split_plan(2, u64::MAX).await;
    replace_json(
        &control,
        ChunkKvSplitKey {
            transition_id: prepared.transition_id,
        }
        .to_path(),
        &prepared,
    )
    .await;
    test_process::TestProcessLease::seed(&control, 1).await;
    let (before, original) = current_catalog(&control).await;
    observe_partitions(&control, &original.entries, true).await;
    tick(&control).await.unwrap();
    let (head, page) = current_catalog(&control).await;
    assert_eq!(head.generation, before.generation + 1);
    for (mut expected, actual) in original.entries.into_iter().zip(page.entries) {
        expected.artifact.tail_overlay = None;
        expected.transition_id = None;
        assert_eq!(actual, expected);
    }
    let committed: SplitTransition = get_json(
        &control,
        &ChunkKvSplitKey {
            transition_id: prepared.transition_id,
        }
        .to_path(),
    )
    .await;
    assert_eq!(committed.phase, SplitPhase::CatalogCommitted);
}

#[tokio::test]
async fn a_ready_single_partition_transfer_cannot_publish_over_a_split_marker() {
    let fixture = TestMaterialization::committed_split().await;
    fixture.seed_parent_transfer().await;
    test_process::TestProcessLease::seed(&fixture.control, 1).await;
    observe_partitions(&fixture.control, &fixture.page.entries, false).await;
    let error = tick(&fixture.control).await.unwrap_err();
    assert!(error.contains("cannot supersede a marked split"), "{error}");
    assert_eq!(current_catalog(&fixture.control).await.0, fixture.head);
    let grant: ServingGrant = get_json(&fixture.control, &ServingGrantKey { instance_id: 1 }.to_path()).await;
    for entry in &fixture.page.entries {
        assert!(grant
            .assignments
            .iter()
            .any(|a| a.partition_id == entry.partition_id && a.owner_epoch == entry.owner_epoch));
    }
}

#[tokio::test]
async fn materialized_child_alone_keeps_both_markers_until_the_parent_finishes() {
    let fixture = TestMaterialization::committed_split().await;
    observe_partition(&fixture.control, &fixture.page.entries[1], true).await;
    tick(&fixture.control).await.unwrap();
    assert_eq!(current_catalog(&fixture.control).await.0, fixture.head);
    fixture.observe_pair().await;
    tick(&fixture.control).await.unwrap();
    let (_, page) = current_catalog(&fixture.control).await;
    assert!(page.entries.iter().all(|entry| entry.transition_id.is_none()));
}

#[tokio::test]
async fn split_materialization_rejects_changed_assignment_or_reused_marker() {
    for mismatch in 0..3 {
        let mut fixture = TestMaterialization::committed_split().await;
        match mismatch {
            0 => fixture.page.entries[1].owner_epoch += 1,
            1 => fixture.page.entries[1].artifact.tree_id += 1,
            2 => fixture.page.entries[0].transition_id = None,
            _ => unreachable!(),
        }
        fixture.publish_page().await;
        fixture.observe_pair().await;
        let error = tick(&fixture.control)
            .await
            .expect_err("changed split identity must be rejected");
        assert!(error.contains("materialized split"), "{error}");
        assert_eq!(current_catalog(&fixture.control).await.0, fixture.head);
    }
}

#[tokio::test]
async fn uncommitted_split_still_requires_both_published_assignments() {
    let mut fixture = TestMaterialization::committed_split().await;
    fixture.page.entries[0].transition_id = None;
    fixture.publish_page().await;
    replace_json(
        &fixture.control,
        ChunkKvSplitKey {
            transition_id: fixture.split.transition_id,
        }
        .to_path(),
        &fixture.split,
    )
    .await;
    assert_eq!(fixture.split.phase, SplitPhase::ChildPrepared);
    fixture.observe_pair().await;
    assert!(tick(&fixture.control).await.is_err());
    assert_eq!(current_catalog(&fixture.control).await.0, fixture.head);
}

#[tokio::test]
async fn owner_exclusion_aborts_only_an_unpublished_split_without_handoff() {
    for phase in [SplitPhase::Planned, SplitPhase::ParentPreparing] {
        let (control, mut split) = planned_split(2, u64::MAX).await;
        split.phase = phase;
        let key = ChunkKvSplitKey {
            transition_id: split.transition_id,
        }
        .to_path();
        replace_json(&control, key.clone(), &split).await;
        let stale_revision = control.get(key.as_bytes()).await.unwrap().revision;
        let (head, page) = current_catalog(&control).await;
        let original: InstanceValue = get_json(
            &control,
            &InstanceKey {
                service: "chunk-kv".into(),
                instance_id: split.parent_owner.instance_id,
            }
            .to_path(),
        )
        .await;
        let mut stale = test_process::TestProcessLease::idle_instance(1, &page.entries[0].owner.rpc_endpoint);
        stale.last_heartbeat_ms = 1;
        for instance in [
            stale,
            test_process::TestProcessLease::idle_instance(2, "127.0.0.1:17002"),
        ] {
            replace_json(
                &control,
                InstanceKey {
                    service: "chunk-kv".into(),
                    instance_id: instance.instance_id,
                }
                .to_path(),
                &instance,
            )
            .await;
        }
        let lease_key = StreamProcessLeaseKey {
            purpose: StreamPurpose::Wal,
            instance_id: 1,
        }
        .to_path();
        test_process::TestProcessLease::seed(&control, 1).await;
        tick(&control).await.unwrap();
        assert!(planned_transfers(&control).await.is_empty());
        let mut lease: StreamProcessLease = get_json(&control, &lease_key).await;
        lease.expires_at_ms = 1;
        lease.grant_sequence = 1;
        lease.grant_expires_at_ms = u64::MAX;
        replace_json(&control, lease_key.clone(), &lease).await;
        tick(&control).await.unwrap();
        assert!(planned_transfers(&control).await.is_empty());
        lease.grant_expires_at_ms = 1;
        replace_json(&control, lease_key, &lease).await;
        tick(&control).await.unwrap();
        let aborted: SplitTransition = get_json(&control, &key).await;
        assert_eq!(aborted.phase, SplitPhase::Aborted);
        assert!(aborted.handoff_proof.is_none());
        assert!(control
            .compare_and_put(
                Bytes::from(key),
                Bytes::from(serde_json::to_vec(&split).unwrap()),
                stale_revision
            )
            .await
            .is_err());
        tick(&control).await.unwrap();
        let transfers = planned_transfers(&control).await;
        assert_eq!(transfers.len(), 1);
        let transfer = &transfers[0];
        assert_eq!(transfer.partition_id, split.parent_id);
        assert_eq!(transfer.range, split.parent_range);
        assert_eq!(transfer.artifact, split.parent_artifact);
        assert_eq!(transfer.target.instance_id, 2);
        assert_eq!(transfer.target_epoch, split.parent_epoch + 1);
        assert_eq!(current_catalog(&control).await.0, head);
        assert_parent_can_split_again(&control, transfer.clone(), original, &split).await;
    }
}

async fn assert_parent_can_split_again(
    control: &Group0ControlPlane,
    mut transfer: TransferTransition,
    mut observation: InstanceValue,
    aborted: &SplitTransition,
) {
    use crowdb_paxos_kv_server::background::domain_monitor::ChunkKvRangeMonitorDriver;
    let proof = TargetReadinessProof {
        target_instance_id: transfer.target.instance_id,
        target_epoch: transfer.target_epoch,
        artifact: transfer.artifact.clone(),
        durable_tail: 11,
    };
    transfer.phase = TransferPhase::TargetReady;
    transfer.readiness_proof = Some(proof.clone());
    transfer.catchup_proof = Some(proof);
    replace_json(
        control,
        ChunkKvTransferKey {
            transition_id: transfer.transition_id,
        }
        .to_path(),
        &transfer,
    )
    .await;
    tick(control).await.unwrap();
    let (_, page) = current_catalog(control).await;
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].range, aborted.parent_range);
    assert_eq!(page.entries[0].owner, transfer.target);
    observation.instance_id = transfer.target.instance_id;
    observation.rpc_endpoint = transfer.target.rpc_endpoint;
    observation
        .extra
        .as_mut()
        .unwrap()
        .chunk_kv
        .as_mut()
        .unwrap()
        .hosted[0]
        .owner_epoch = transfer.target_epoch;
    replace_json(
        control,
        InstanceKey {
            service: "chunk-kv".into(),
            instance_id: observation.instance_id,
        }
        .to_path(),
        &observation,
    )
    .await;
    let mut policy = descriptor();
    policy.domain = "chunk-kv".into();
    policy.service_registry_name = "chunk-kv".into();
    policy.chunk_kv_range_balance = Some(ChunkKvRangeBalancePolicy {
        target_partitions_per_owner: 2,
        cooldown_ms: 1,
        ..ChunkKvRangeBalancePolicy::default()
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            ChunkKvRangeMonitorDriver::new()
                .tick(control, &policy)
                .await
                .unwrap();
            let splits = control
                .scan_all_prefix(Bytes::from(ChunkKvSplitKey::text_prefix_all()), 16)
                .await
                .unwrap();
            if let Some(planned) = splits
                .iter()
                .map(|r| serde_json::from_slice::<SplitTransition>(&r.value).unwrap())
                .find(|s| s.phase == SplitPhase::Planned)
            {
                assert_ne!(planned.transition_id, aborted.transition_id);
                assert_ne!(planned.child.artifact, aborted.child.artifact);
                assert_eq!(planned.parent_epoch, transfer.target_epoch);
                assert_eq!(planned.parent_id, transfer.partition_id);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn expired_split_owners_move_as_a_pair_until_child_materialization() {
    let fixture = TestMaterialization::committed_split().await;
    let control = &fixture.control;
    let original_child = fixture.page.entries[1].clone();
    let mut previous = (fixture.head, fixture.page);
    for (source, target) in [(1, 2), (2, 3)] {
        let mut stale =
            test_process::TestProcessLease::idle_instance(source, &previous.1.entries[0].owner.rpc_endpoint);
        stale.last_heartbeat_ms = 1;
        let endpoint = format!("127.0.0.1:{}", 17000 + target);
        let healthy = test_process::TestProcessLease::idle_instance(target, &endpoint);
        for observation in [stale, healthy] {
            replace_json(
                control,
                InstanceKey {
                    service: "chunk-kv".into(),
                    instance_id: observation.instance_id,
                }
                .to_path(),
                &observation,
            )
            .await;
        }
        tick(control).await.unwrap();
        let current = current_catalog(control).await;
        assert_eq!(current.0.generation, previous.0.generation + 1);
        for (old, actual) in previous.1.entries.iter().zip(&current.1.entries) {
            let mut expected = old.clone();
            expected.owner = OwnerDescriptor {
                instance_id: target,
                rpc_endpoint: endpoint.clone(),
            };
            expected.owner_epoch += 1;
            assert_eq!(*actual, expected);
        }
        tick(control).await.unwrap();
        assert_eq!(current_catalog(control).await.0, current.0);
        assert!(planned_transfers(control).await.is_empty());
        previous = current;
    }
    observe_partition(control, &original_child, true).await;
    tick(control).await.unwrap();
    assert_eq!(current_catalog(control).await.0, previous.0);
    test_process::TestProcessLease::seed(control, 3).await;
    observe_partitions(control, &previous.1.entries, true).await;
    tick(control).await.unwrap();
    let (head, page) = current_catalog(control).await;
    assert_eq!(head.generation, previous.0.generation + 1);
    let grant: ServingGrant = get_json(control, &ServingGrantKey { instance_id: 3 }.to_path()).await;
    assert_eq!(grant.catalog_generation, head.generation);
    assert_eq!(grant.assignments.len(), 2);
    for entry in &page.entries {
        assert!(grant
            .assignments
            .iter()
            .any(|a| a.partition_id == entry.partition_id && a.owner_epoch == entry.owner_epoch));
    }
    assert!(page
        .entries
        .iter()
        .all(|e| e.owner.instance_id == 3 && e.transition_id.is_none() && e.artifact.tail_overlay.is_none()));
}

#[tokio::test]
async fn unpublished_handoff_moves_twice_and_a_returning_source_cannot_get_a_grant() {
    let (control, mut split) = planned_split(2, u64::MAX).await;
    split.phase = SplitPhase::ParentPreparing;
    split.handoff_proof = ready_split(split.clone()).child.artifact.tail_overlay;
    let key = ChunkKvSplitKey {
        transition_id: split.transition_id,
    }
    .to_path();
    replace_json(&control, key.clone(), &split).await;
    let original = current_catalog(&control).await;
    for (source, target) in [(1, 2), (2, 3)] {
        for id in [source, target] {
            let mut instance =
                test_process::TestProcessLease::idle_instance(id, &format!("127.0.0.1:{}", 17000 + id));
            if id == source {
                instance.last_heartbeat_ms = 1;
            }
            replace_json(
                &control,
                InstanceKey {
                    service: "chunk-kv".into(),
                    instance_id: id,
                }
                .to_path(),
                &instance,
            )
            .await;
        }
        tick(&control).await.unwrap();
        let next: SplitTransition = get_json(&control, &key).await;
        assert_eq!(next.handoff_proof, split.handoff_proof);
        assert_eq!(next.preparing_owner().instance_id, target);
        assert_eq!(next.retained_writer_epoch(), split.retained_writer_epoch() + 1);
        assert_eq!(next.child_writer_epoch(), split.child_writer_epoch() + 1);
        assert_eq!(current_catalog(&control).await, original);
        assert!(planned_transfers(&control).await.is_empty());
        split = next;
    }
    test_process::TestProcessLease::seed(&control, 1).await;
    observe_partition(&control, &original.1.entries[0], false).await;
    tick(&control).await.unwrap();
    assert!(control
        .get(ServingGrantKey { instance_id: 1 }.to_path().as_bytes())
        .await
        .unwrap()
        .value
        .is_none());
    let ready = ready_split(split);
    replace_json(&control, key.clone(), &ready).await;
    tick(&control).await.unwrap();
    let (head, page) = current_catalog(&control).await;
    assert_eq!(head.generation, original.0.generation + 1);
    let published: SplitTransition = get_json(&control, &key).await;
    assert_eq!(published.phase, SplitPhase::CatalogCommitted);
    assert!(published.matches_marked_pair(&page.entries[0], &page.entries[1]));
    assert!(page.entries.iter().all(|entry| entry.owner.instance_id == 3));
}

async fn report_recovery_instance(control: &Group0ControlPlane, id: u64, slots: u64, alive: bool) {
    let mut instance =
        test_process::TestProcessLease::idle_instance(id, &format!("127.0.0.1:{}", 17000 + id));
    if !alive {
        instance.last_heartbeat_ms = 1;
    }
    instance
        .extra
        .as_mut()
        .unwrap()
        .chunk_kv
        .as_mut()
        .unwrap()
        .max_hosted_partitions = slots;
    replace_json(
        control,
        InstanceKey {
            service: "chunk-kv".into(),
            instance_id: id,
        }
        .to_path(),
        &instance,
    )
    .await;
}

#[tokio::test]
async fn aborted_split_reassigns_the_complete_parent_after_the_first_target_dies() {
    let (control, split) = planned_split(2, u64::MAX).await;
    report_recovery_instance(&control, 1, 4, false).await;
    report_recovery_instance(&control, 2, 1, true).await;
    tick(&control).await.unwrap();
    let transfers = planned_transfers(&control).await;
    assert_eq!(transfers.len(), 1);
    let first = &transfers[0];
    assert_eq!(first.target.instance_id, 2);
    let key = ChunkKvTransferKey {
        transition_id: first.transition_id,
    }
    .to_path();
    let stale = control.get(key.as_bytes()).await.unwrap().revision;
    report_recovery_instance(&control, 2, 1, false).await;
    report_recovery_instance(&control, 3, 1, true).await;
    test_process::TestProcessLease::seed(&control, 2).await;
    tick(&control).await.unwrap();
    assert_eq!(&planned_transfers(&control).await[0], first);
    let lease_key = StreamProcessLeaseKey {
        purpose: StreamPurpose::Wal,
        instance_id: 2,
    }
    .to_path();
    let mut lease: StreamProcessLease = get_json(&control, &lease_key).await;
    lease.expires_at_ms = 1;
    replace_json(&control, lease_key, &lease).await;
    tick(&control).await.unwrap();
    let retried: TransferTransition = get_json(&control, &key).await;
    assert_eq!(retried.target.instance_id, 3);
    assert_eq!(retried.target_epoch, first.target_epoch + 1);
    assert_eq!(retried.range, split.parent_range);
    assert_eq!(retried.target_artifact, split.parent_artifact);
    assert_eq!(retried.release_proof, first.release_proof);
    assert_eq!(retried.phase, TransferPhase::TargetPreparing);
    assert!(control
        .compare_and_put(
            Bytes::from(key),
            Bytes::from(serde_json::to_vec(first).unwrap()),
            stale
        )
        .await
        .is_err());
    tick(&control).await.unwrap();
    assert_eq!(planned_transfers(&control).await, [retried]);
}

#[tokio::test]
async fn handoff_recovery_requires_space_for_both_partitions() {
    let (control, mut split) = planned_split(2, u64::MAX).await;
    split.phase = SplitPhase::ParentPreparing;
    split.handoff_proof = ready_split(split.clone()).child.artifact.tail_overlay;
    let key = ChunkKvSplitKey {
        transition_id: split.transition_id,
    }
    .to_path();
    replace_json(&control, key.clone(), &split).await;
    report_recovery_instance(&control, 1, 4, false).await;
    report_recovery_instance(&control, 2, 1, true).await;
    tick(&control).await.unwrap();
    let waiting: SplitTransition = get_json(&control, &key).await;
    assert_eq!(waiting, split);
    report_recovery_instance(&control, 3, 2, true).await;
    tick(&control).await.unwrap();
    let assigned: SplitTransition = get_json(&control, &key).await;
    assert_eq!(assigned.preparing_owner().instance_id, 3);
    assert_eq!(assigned.child_writer_owner().instance_id, 3);
}

#[tokio::test]
async fn a_split_with_two_initial_owners_cannot_publish_readiness() {
    let (control, split) = planned_split(2, u64::MAX).await;
    let original = current_catalog(&control).await;
    let mut bad = ready_split(split);
    bad.handoff_proof = bad.readiness_proof.as_ref().map(|p| p.child_tail_overlay.clone());
    bad.child.owner = OwnerDescriptor {
        instance_id: 7,
        rpc_endpoint: "127.0.0.1:17007".into(),
    };
    assert!(bad.validate().is_err());
    replace_json(
        &control,
        ChunkKvSplitKey {
            transition_id: bad.transition_id,
        }
        .to_path(),
        &bad,
    )
    .await;
    assert!(tick(&control).await.is_err());
    assert_eq!(current_catalog(&control).await, original);
}

async fn planned_transfers(control: &Group0ControlPlane) -> Vec<TransferTransition> {
    control
        .scan_all_prefix(Bytes::from(ChunkKvTransferKey::text_prefix_all()), 16)
        .await
        .unwrap()
        .iter()
        .map(|item| serde_json::from_slice(&item.value).unwrap())
        .collect()
}

impl TestMaterialization {
    async fn committed_split() -> Self {
        let (control, split) = assert_chunk_kv_split_plan(2, u64::MAX).await;
        let (head, page) = current_catalog(&control).await;
        Self {
            control,
            split,
            head,
            page,
        }
    }

    async fn seed_parent_transfer(&self) -> TransferTransition {
        let parent = &self.page.entries[0];
        let target = OwnerDescriptor {
            instance_id: 2,
            rpc_endpoint: "127.0.0.1:17002".into(),
        };
        let proof = TargetReadinessProof {
            target_instance_id: target.instance_id,
            target_epoch: parent.owner_epoch + 1,
            artifact: parent.artifact.clone(),
            durable_tail: 11,
        };
        let transfer = TransferTransition {
            transition_id: Id128 { high: 97, low: 98 },
            partition_id: parent.partition_id,
            range: parent.range.clone(),
            source: parent.owner.clone(),
            source_epoch: parent.owner_epoch,
            target: target.clone(),
            target_epoch: proof.target_epoch,
            artifact: parent.artifact.clone(),
            target_artifact: parent.artifact.clone(),
            readiness_limits: TransferReadinessLimits {
                max_tail_records: 100,
                max_tail_bytes: 1_000_000,
                max_estimated_catchup_ms: 1_000,
                prepare_deadline_ms: 1_000,
                forwarding_grace_ms: 1_000,
            },
            planned_at_ms: 0,
            old_grant_expires_at_ms: 1,
            phase: TransferPhase::TargetReady,
            release_proof: Some(AuthorityReleaseProof::LeaseExpired {
                activation_not_before_ms: 2,
            }),
            readiness_proof: Some(proof.clone()),
            catchup_proof: Some(proof),
            failure: None,
        };
        transfer.validate().unwrap();
        put_json(
            &self.control,
            ChunkKvTransferKey {
                transition_id: transfer.transition_id,
            }
            .to_path(),
            &transfer,
        )
        .await;
        transfer
    }

    async fn transferred_materialized_parent() -> Self {
        let mut fixture = Self::committed_split().await;
        fixture.observe_pair().await;
        tick(&fixture.control).await.unwrap();
        (fixture.head, fixture.page) = current_catalog(&fixture.control).await;
        assert!(fixture
            .page
            .entries
            .iter()
            .all(|entry| entry.transition_id.is_none()));
        let transfer = fixture.seed_parent_transfer().await;
        for id in [1, 2] {
            test_process::TestProcessLease::seed(&fixture.control, id).await;
        }
        let mut moved = fixture.page.entries[0].clone();
        moved.owner = transfer.target;
        moved.owner_epoch = transfer.target_epoch;
        observe_partition(&fixture.control, &moved, false).await;
        tick(&fixture.control).await.unwrap();
        (fixture.head, fixture.page) = current_catalog(&fixture.control).await;
        assert_eq!(
            fixture.page.entries[0].transition_id,
            Some(transfer.transition_id)
        );
        fixture
    }

    async fn observe_pair(&self) {
        observe_partitions(&self.control, &self.page.entries, true).await;
    }

    async fn publish_page(&mut self) {
        self.page.generation += 1;
        self.page.seal().unwrap();
        self.head.previous_generation = Some(self.head.generation);
        self.head.generation = self.page.generation;
        self.head.pages[0].page_generation = self.page.generation;
        self.head.pages[0].page_checksum = self.page.checksum;
        self.head.seal().unwrap();
        self.head
            .validate_pages(std::slice::from_ref(&self.page))
            .unwrap();
        put_json(
            &self.control,
            ChunkKvRangeCatalogPageKey {
                generation: self.page.generation,
                page_index: 0,
            }
            .to_path(),
            &self.page,
        )
        .await;
        replace_json(&self.control, ChunkKvRangeCatalogHeadKey.to_path(), &self.head).await;
    }
}

async fn observe_partition(
    control: &Group0ControlPlane,
    entry: &ChunkKvRangeCatalogEntry,
    independent: bool,
) {
    observe_partitions(control, std::slice::from_ref(entry), independent).await;
}

async fn observe_partitions(
    control: &Group0ControlPlane,
    entries: &[ChunkKvRangeCatalogEntry],
    independent: bool,
) {
    let entry = &entries[0];
    let instance = InstanceValue {
        instance_id: entry.owner.instance_id,
        rpc_endpoint: entry.owner.rpc_endpoint.clone(),
        last_heartbeat_ms: u64::MAX,
        ttl_ms: 15_000,
        extra: Some(ServiceExtra {
            chunk_kv: Some(ChunkKvExtra {
                process_epoch: 1,
                hosted: entries
                    .iter()
                    .map(|entry| HostedPartition {
                        partition_id: entry.partition_id,
                        owner_epoch: entry.owner_epoch,
                        recovering: false,
                    })
                    .collect(),
                partition_loads: entries
                    .iter()
                    .map(|entry| ChunkKvPartitionLoad {
                        partition_id: entry.partition_id,
                        independently_recoverable: independent,
                        ..ChunkKvPartitionLoad::default()
                    })
                    .collect(),
                ..ChunkKvExtra::default()
            }),
            ..ServiceExtra::default()
        }),
    };
    replace_json(
        control,
        InstanceKey {
            service: "chunk-kv".into(),
            instance_id: instance.instance_id,
        }
        .to_path(),
        &instance,
    )
    .await;
}

async fn current_catalog(control: &Group0ControlPlane) -> (ChunkKvRangeCatalogHead, ChunkKvRangeCatalogPage) {
    let head: ChunkKvRangeCatalogHead = get_json(control, &ChunkKvRangeCatalogHeadKey.to_path()).await;
    let page = get_json(
        control,
        &ChunkKvRangeCatalogPageKey {
            generation: head.pages[0].page_generation,
            page_index: 0,
        }
        .to_path(),
    )
    .await;
    (head, page)
}
