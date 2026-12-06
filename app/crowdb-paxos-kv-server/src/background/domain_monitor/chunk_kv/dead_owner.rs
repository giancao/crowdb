// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Lease-excluded recovery of whole partitions and dependent split pairs.

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group_operations::{KvGroupMutation, KvGroupOperationError, KvGroupScanItem};
use crowdb_protocol::chunk_kv::{
    AuthorityReleaseProof, ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, DomainFailurePolicy,
    DomainMonitorDescriptor, OwnerDescriptor, SplitPhase, SplitRecoveryAssignment, SplitTransition,
    TransferPhase, TransferTransition,
};
use crowdb_protocol::key::{ChunkKvTransferKey, TextKey};
use std::collections::{HashMap, HashSet};

use super::{
    catalog, operation_error, read_grant_expiry, read_instances, read_splits, read_transfers, transfer_id,
    wall_time_ms,
};
use crate::group0_control_plane::Group0ControlPlane;

#[allow(clippy::too_many_lines)]
pub(super) async fn plan(
    control: &Group0ControlPlane,
    descriptor: &DomainMonitorDescriptor,
    live_processes: &HashSet<u64>,
) -> Result<(), String> {
    if descriptor.failure_policy != DomainFailurePolicy::AutomaticSharedStorage {
        return Ok(());
    }
    let Some(catalog) = catalog::load_current(control).await? else {
        return Ok(());
    };
    let now_ms = wall_time_ms();
    let instances = read_instances(control, descriptor).await?;
    let active = read_transfers(control).await?;
    // A lease-excluded target may die after opening the original stream but
    // before it can publish readiness. Its assignment still fences the source.
    let mut preparing_transfers = HashMap::new();
    let mut busy_owners = HashSet::new();
    let mut transitioning_partitions = HashSet::new();
    for (transition, row) in &active {
        if transition.phase == TransferPhase::TargetPreparing
            && matches!(
                transition.release_proof,
                Some(AuthorityReleaseProof::LeaseExpired { .. })
            )
            && transition.target_artifact == transition.artifact
        {
            preparing_transfers.insert(transition.partition_id, (transition, row));
        }
        if !matches!(
            transition.phase,
            TransferPhase::CatalogCommitted | TransferPhase::Aborted
        ) {
            busy_owners.insert(transition.source.instance_id);
            busy_owners.insert(transition.target.instance_id);
            transitioning_partitions.insert(transition.partition_id);
        }
    }
    // A split may already have durable child authority even while the old
    // parent remains published. A competing transfer cannot infer its recovery
    // boundary from the parent catalog entry alone.
    //
    // The catalog commit does not finish a split: the child still reads
    // through its parent until the catalog clears the split markers. Only
    // the pair may move while the dependency remains.
    let marked: HashSet<_> = catalog
        .pages
        .iter()
        .flat_map(|page| &page.entries)
        .filter_map(|entry| entry.transition_id)
        .collect();
    let active_transfers = transitioning_partitions.clone();
    let mut committed = HashMap::new();
    let mut unpublished = HashMap::new();
    for (split, row) in read_splits(control).await? {
        match split.phase {
            SplitPhase::Aborted => {}
            SplitPhase::CatalogCommitted => {
                if marked.contains(&split.transition_id) {
                    transitioning_partitions.insert(split.parent_id);
                    transitioning_partitions.insert(split.child.partition_id);
                    committed.insert(split.parent_id, split);
                }
            }
            _ => {
                transitioning_partitions.insert(split.parent_id);
                transitioning_partitions.insert(split.child.partition_id);
                busy_owners.insert(split.preparing_owner().instance_id);
                busy_owners.insert(split.child_writer_owner().instance_id);
                if matches!(split.phase, SplitPhase::Planned | SplitPhase::ParentPreparing)
                    && split.readiness_proof.is_none()
                {
                    unpublished.insert(split.parent_id, (split, row));
                }
            }
        }
    }
    let healthy_before = now_ms.saturating_sub(descriptor.suspect_after_ms);
    let dead_before = now_ms.saturating_sub(descriptor.dead_after_ms);
    let mut targets: Vec<_> = instances
        .values()
        .filter(|instance| {
            instance.last_heartbeat_ms >= healthy_before && !busy_owners.contains(&instance.instance_id)
        })
        .collect();
    targets.sort_by_key(|instance| {
        let hosted = instance
            .extra
            .as_ref()
            .and_then(|extra| extra.chunk_kv.as_ref())
            .map_or(usize::MAX, |extra| extra.hosted.len());
        (hosted, instance.instance_id)
    });
    // Account for published assignments even before their first heartbeat.
    let mut assigned: HashMap<u64, HashSet<_>> = HashMap::new();
    for entry in catalog.pages.iter().flat_map(|page| &page.entries) {
        assigned
            .entry(entry.owner.instance_id)
            .or_default()
            .insert(entry.partition_id);
    }
    for entry in catalog.pages.iter().flat_map(|page| &page.entries) {
        let pending = unpublished.get(&entry.partition_id).filter(|(split, _)| {
            entry.transition_id.is_none()
                && entry.artifact.tail_overlay.is_none()
                && split.parent_epoch == entry.owner_epoch
                && split.parent_owner.instance_id == entry.owner.instance_id
                && split.parent_artifact == entry.artifact
                && split.parent_range == entry.range
                && (split.handoff_proof.is_some() || !active_transfers.contains(&entry.partition_id))
        });
        let pair = committed.get(&entry.partition_id);
        let retry = preparing_transfers
            .get(&entry.partition_id)
            .copied()
            .filter(|(transfer, _)| {
                pending.is_none()
                    && pair.is_none()
                    && entry.transition_id.is_none()
                    && entry.artifact.tail_overlay.is_none()
                    && entry.owner.instance_id == transfer.source.instance_id
                    && entry.owner_epoch == transfer.source_epoch
                    && entry.artifact == transfer.artifact
                    && entry.range == transfer.range
            });
        let excluded_owner = if let Some((transfer, _)) = retry {
            transfer.target.instance_id
        } else {
            pending.map_or(entry.owner.instance_id, |(split, _)| {
                split.preparing_owner().instance_id
            })
        };
        if entry.state != ChunkKvRangeCatalogPartitionState::Serving
            || live_processes.contains(&excluded_owner)
            || (pending.is_none()
                && pair.is_none()
                && retry.is_none()
                && (transitioning_partitions.contains(&entry.partition_id)
                    || busy_owners.contains(&entry.owner.instance_id)))
            || instances
                .get(&excluded_owner)
                .is_some_and(|instance| instance.last_heartbeat_ms >= dead_before)
        {
            continue;
        }
        let dependent_child = pair.map(|split| split.child.partition_id).or_else(|| {
            pending
                .filter(|(split, _)| split.handoff_proof.is_some())
                .map(|(split, _)| split.child.partition_id)
        });
        let Some(target) = targets.iter().copied().find(|target| {
            if target.instance_id == excluded_owner
                || retry.is_some() && target.instance_id == entry.owner.instance_id
            {
                return false;
            }
            let Some(extra) = target.extra.as_ref().and_then(|extra| extra.chunk_kv.as_ref()) else {
                return false;
            };
            let mut hosted = assigned.get(&target.instance_id).cloned().unwrap_or_default();
            hosted.extend(extra.hosted.iter().map(|hosted| hosted.partition_id));
            hosted.insert(entry.partition_id);
            hosted.extend(dependent_child);
            hosted.len() as u64 <= extra.max_hosted_partitions
        }) else {
            continue;
        };
        let old_grant_expires_at_ms =
            if retry.is_some() || pair.is_some() || pending.is_some_and(|(s, _)| s.handoff_proof.is_some()) {
                super::read_grant(control, excluded_owner)
                    .await?
                    .map_or(0, |grant| grant.expires_at_ms)
            } else {
                read_grant_expiry(control, entry).await?
            };
        let activation_not_before_ms = old_grant_expires_at_ms
            .checked_add(descriptor.max_clock_skew_ms)
            .ok_or_else(|| "lease exclusion boundary overflowed".to_string())?;
        if now_ms < activation_not_before_ms {
            continue;
        }
        let target = OwnerDescriptor {
            instance_id: target.instance_id,
            rpc_endpoint: target.rpc_endpoint.clone(),
        };
        if let Some((transfer, row)) = retry {
            let mut next = transfer.clone();
            next.target = target;
            next.target_epoch = next
                .target_epoch
                .checked_add(1)
                .ok_or("transfer target epoch overflow")?;
            next.readiness_limits.prepare_deadline_ms = now_ms.saturating_add(descriptor.lease_duration_ms);
            next.validate().map_err(|error| error.to_string())?;
            return super::persist_transition(control, row, &next).await;
        }
        if let Some(split) = pair {
            return catalog::reassign_split(control, catalog, split, &target).await;
        }
        if let Some((split, row)) = pending.filter(|(split, _)| split.handoff_proof.is_some()) {
            let mut next = split.clone();
            next.recovery_assignment = Some(SplitRecoveryAssignment {
                owner: target,
                parent_epoch: split
                    .retained_writer_epoch()
                    .checked_add(1)
                    .ok_or("split parent epoch overflow")?,
                child_epoch: split
                    .child_writer_epoch()
                    .checked_add(1)
                    .ok_or("split child epoch overflow")?,
            });
            next.validate().map_err(|error| error.to_string())?;
            control
                .compare_and_put(
                    row.key.clone(),
                    Bytes::from(serde_json::to_vec(&next).map_err(|e| e.to_string())?),
                    row.revision,
                )
                .await
                .map_err(|e| operation_error(&e))?;
            return Ok(());
        }
        let transition = dead_transfer(
            entry,
            target,
            now_ms,
            descriptor.lease_duration_ms,
            old_grant_expires_at_ms,
            activation_not_before_ms,
        )?;
        transition.validate().map_err(|error| error.to_string())?;
        persist(control, &transition, pending).await?;
        return Ok(());
    }
    Ok(())
}

fn dead_transfer(
    entry: &ChunkKvRangeCatalogEntry,
    target: OwnerDescriptor,
    now_ms: u64,
    lease_duration_ms: u64,
    old_grant_expires_at_ms: u64,
    activation_not_before_ms: u64,
) -> Result<TransferTransition, String> {
    let target_epoch = entry
        .owner_epoch
        .checked_add(1)
        .ok_or_else(|| "chunk-KV owner epoch overflowed".to_string())?;
    let transition_id = transfer_id(entry, target.instance_id, target_epoch);
    Ok(TransferTransition {
        transition_id,
        partition_id: entry.partition_id,
        range: entry.range.clone(),
        source: entry.owner.clone(),
        source_epoch: entry.owner_epoch,
        target,
        target_epoch,
        artifact: entry.artifact.clone(),
        target_artifact: entry.artifact.clone(),
        readiness_limits: crowdb_protocol::chunk_kv::TransferReadinessLimits {
            max_tail_records: 65_536,
            max_tail_bytes: 256 * 1024 * 1024,
            max_estimated_catchup_ms: lease_duration_ms,
            prepare_deadline_ms: now_ms.saturating_add(lease_duration_ms),
            forwarding_grace_ms: lease_duration_ms,
        },
        planned_at_ms: now_ms,
        old_grant_expires_at_ms,
        phase: TransferPhase::TargetPreparing,
        release_proof: Some(AuthorityReleaseProof::LeaseExpired {
            activation_not_before_ms,
        }),
        readiness_proof: None,
        catchup_proof: None,
        failure: None,
    })
}

async fn persist(
    control: &Group0ControlPlane,
    transition: &TransferTransition,
    abort: Option<&(SplitTransition, KvGroupScanItem)>,
) -> Result<(), String> {
    let transition_id = transition.transition_id;
    let path = ChunkKvTransferKey { transition_id }.to_path();
    let encoded = serde_json::to_vec(&transition).map_err(|error| error.to_string())?;
    if let Some((split, prior)) = abort {
        // Handoff and abort both compare this exact revision. A worker that
        // wins handoff must never have its parent transferred on its own.
        let mut aborted = split.clone();
        aborted.phase = SplitPhase::Aborted;
        aborted.failure = Some("parent owner expired before split handoff".into());
        aborted.validate().map_err(|error| error.to_string())?;
        if control
            .get(path.as_bytes())
            .await
            .map_err(|e| e.to_string())?
            .value
            .is_some()
        {
            return Err("split abort conflicts with an existing parent transfer".into());
        }
        let mutations = [
            KvGroupMutation::Put {
                key: prior.key.clone(),
                value: Bytes::from(serde_json::to_vec(&aborted).map_err(|e| e.to_string())?),
            },
            KvGroupMutation::Put {
                key: Bytes::from(path),
                value: Bytes::from(encoded),
            },
        ];
        control
            .compare_and_batch(&mutations, prior.key.clone(), prior.revision)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
    match control
        .compare_and_put(Bytes::from(path.clone()), Bytes::from(encoded), 0)
        .await
    {
        Ok(_) => Ok(()),
        Err(KvGroupOperationError::CompareFailed { .. }) => {
            let current = control
                .get(path.as_bytes())
                .await
                .map_err(|error| operation_error(&error))?;
            let persisted: TransferTransition = serde_json::from_slice(
                current
                    .value
                    .as_deref()
                    .ok_or_else(|| "transfer create race disappeared".to_string())?,
            )
            .map_err(|error| error.to_string())?;
            if &persisted == transition {
                return Ok(());
            }
            Err("deterministic transfer identity conflicts".into())
        }
        Err(error) => Err(error.to_string()),
    }
}
