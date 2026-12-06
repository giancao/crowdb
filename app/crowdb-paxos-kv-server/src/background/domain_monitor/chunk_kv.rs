// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Chunk-KV range cutover and serving-grant monitor.

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group_operations::{KvGroupOperationError, KvGroupScanItem};
use crowdb_protocol::chunk_kv::{
    AuthorityReleaseProof, ChunkKvRangeCatalogEntry, DomainMonitorDescriptor, Id128, ServingAssignment,
    ServingGrant, SplitPhase, SplitTransition, TransferPhase, TransferTransition,
};
use crowdb_protocol::common::InstanceValue;
use crowdb_protocol::key::{ChunkKvSplitKey, ChunkKvTransferKey, InstanceKey, ServingGrantKey, TextKey};
use sha2::{Digest, Sha256};
use tracing::info;

use crate::group0_control_plane::Group0ControlPlane;

use super::{DomainMonitorDriver, DomainMonitorFuture};

mod balance;
mod catalog;
mod dead_owner;
mod grants;
mod liveness;

pub struct ChunkKvRangeMonitorDriver;

impl ChunkKvRangeMonitorDriver {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Default for ChunkKvRangeMonitorDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DomainMonitorDriver for ChunkKvRangeMonitorDriver {
    fn domain(&self) -> &'static str {
        "chunk-kv"
    }

    fn driver_version(&self) -> u32 {
        1
    }

    fn tick<'a>(
        &'a self,
        control: &'a Group0ControlPlane,
        descriptor: &'a DomainMonitorDescriptor,
    ) -> DomainMonitorFuture<'a> {
        Box::pin(async move {
            if catalog::refresh_endpoints(control, descriptor).await? {
                return Ok(());
            }
            let live_processes = liveness::live_processes(control, descriptor.max_clock_skew_ms).await?;
            dead_owner::plan(control, descriptor, &live_processes).await?;
            advance_dead_owner_exclusion(control, descriptor, &live_processes).await?;
            balance::plan(control, descriptor).await?;
            authorize_live_source_fences(control, descriptor).await?;
            let (excluded, publication_error) = publish_ready_transitions(control).await?;
            grants::issue(control, descriptor, excluded).await?;
            publication_error.map_or(Ok(()), Err)
        })
    }
}

async fn advance_dead_owner_exclusion(
    control: &Group0ControlPlane,
    descriptor: &DomainMonitorDescriptor,
    live_processes: &HashSet<u64>,
) -> Result<(), String> {
    let now_ms = wall_time_ms();
    let dead_before = now_ms.saturating_sub(descriptor.dead_after_ms);
    let instances = read_instances(control, descriptor).await?;
    for (mut transition, item) in read_transfers(control).await? {
        if !matches!(
            transition.phase,
            TransferPhase::TargetPrepared | TransferPhase::AwaitingFence
        ) || transition.release_proof.is_some()
            || live_processes.contains(&transition.source.instance_id)
            || instances
                .get(&transition.source.instance_id)
                .is_some_and(|instance| instance.last_heartbeat_ms >= dead_before)
        {
            continue;
        }
        let activation_not_before_ms = transition
            .old_grant_expires_at_ms
            .checked_add(descriptor.max_clock_skew_ms)
            .ok_or_else(|| "lease exclusion boundary overflowed".to_string())?;
        if now_ms < activation_not_before_ms {
            continue;
        }
        transition.target_artifact = transition.artifact.clone();
        transition.readiness_proof = None;
        transition.catchup_proof = None;
        transition.release_proof = Some(AuthorityReleaseProof::LeaseExpired {
            activation_not_before_ms,
        });
        transition.phase = TransferPhase::TargetPreparing;
        transition.validate().map_err(|error| error.to_string())?;
        persist_transition(control, &item, &transition).await?;
    }
    Ok(())
}

async fn authorize_live_source_fences(
    control: &Group0ControlPlane,
    descriptor: &DomainMonitorDescriptor,
) -> Result<(), String> {
    let healthy_after = wall_time_ms().saturating_sub(descriptor.suspect_after_ms);
    let instances = read_instances(control, descriptor).await?;
    for (mut transition, item) in read_transfers(control).await? {
        if transition.phase != TransferPhase::TargetPrepared || transition.release_proof.is_some() {
            continue;
        }
        let target_ready = instances
            .get(&transition.target.instance_id)
            .filter(|instance| instance.last_heartbeat_ms >= healthy_after)
            .and_then(|instance| instance.extra.as_ref())
            .and_then(|extra| extra.chunk_kv.as_ref())
            .is_some_and(|extra| {
                extra.hosted.iter().any(|hosted| {
                    hosted.partition_id == transition.partition_id
                        && hosted.owner_epoch == transition.target_epoch
                        && !hosted.recovering
                })
            });
        if !target_ready {
            continue;
        }
        transition.phase = TransferPhase::AwaitingFence;
        transition.validate().map_err(|error| error.to_string())?;
        persist_transition(control, &item, &transition).await?;
    }
    Ok(())
}

type AssignmentKey = (u64, Id128, u64);
#[derive(Default)]
struct ReleasedAssignments {
    transfers: HashSet<AssignmentKey>,
    split_recoveries: HashSet<AssignmentKey>,
    split_ids: HashSet<Id128>,
}

impl ReleasedAssignments {
    fn contains(&self, entry: &ChunkKvRangeCatalogEntry) -> bool {
        let key = (entry.owner.instance_id, entry.partition_id, entry.owner_epoch);
        self.split_recoveries.contains(&key)
            || (self.transfers.contains(&key)
                && !entry.transition_id.is_some_and(|id| self.split_ids.contains(&id)))
    }
}

async fn publish_ready_transitions(
    control: &Group0ControlPlane,
) -> Result<(ReleasedAssignments, Option<String>), String> {
    let mut publication_error = None;
    let mut excluded = ReleasedAssignments::default();
    let splits = read_splits(control).await?;
    let pending_parents: HashSet<_> = splits
        .iter()
        .filter(|(s, _)| !matches!(s.phase, SplitPhase::Aborted | SplitPhase::CatalogCommitted))
        .map(|(s, _)| (s.parent_id, s.parent_epoch, s.parent_owner.instance_id))
        .collect();
    for (mut transition, item) in read_transfers(control).await? {
        if pending_parents.contains(&(
            transition.partition_id,
            transition.source_epoch,
            transition.source.instance_id,
        )) {
            continue;
        }
        if transition.release_proof.is_some() {
            excluded.transfers.insert((
                transition.source.instance_id,
                transition.partition_id,
                transition.source_epoch,
            ));
        }
        let next = match transition.phase {
            TransferPhase::TargetCatchingUp => TransferPhase::CatchupPublished,
            TransferPhase::TargetReady => TransferPhase::CatalogCommitted,
            _ => continue,
        };
        if let Err(error) = catalog::publish_transfer(control, &transition).await {
            // A stale single-partition intent cannot block split publication
            // or renewal of unrelated assignments in this monitor tick.
            publication_error.get_or_insert(error);
            continue;
        }
        transition.phase = next;
        transition.validate().map_err(|error| error.to_string())?;
        persist_transition(control, &item, &transition).await?;
    }
    for (mut transition, item) in splits {
        excluded.split_ids.insert(transition.transition_id);
        if transition.recovery_assignment.is_some() && transition.phase == SplitPhase::ParentPreparing {
            excluded.split_recoveries.insert((
                transition.parent_owner.instance_id,
                transition.parent_id,
                transition.parent_epoch,
            ));
        }
        if transition.phase == SplitPhase::ChildPrepared {
            let generation = catalog::publish_split(control, &transition).await?;
            transition.phase = SplitPhase::CatalogCommitted;
            transition.validate().map_err(|error| error.to_string())?;
            persist_transition(control, &item, &transition).await?;
            info!(
                transition_id_high = transition.transition_id.high,
                transition_id_low = transition.transition_id.low,
                parent_id_high = transition.parent_id.high,
                parent_id_low = transition.parent_id.low,
                parent_next_epoch = transition.retained_writer_epoch(),
                child_id_high = transition.child.partition_id.high,
                child_id_low = transition.child.partition_id.low,
                catalog_generation = generation,
                "local split catalog committed"
            );
        }
    }
    Ok((excluded, publication_error))
}

pub(super) async fn read_instances(
    control: &Group0ControlPlane,
    descriptor: &DomainMonitorDescriptor,
) -> Result<HashMap<u64, InstanceValue>, String> {
    let prefix = InstanceKey::text_prefix_for_service(&descriptor.service_registry_name);
    let items = control
        .scan_all_prefix(Bytes::from(prefix), 256)
        .await
        .map_err(|error| operation_error(&error))?;
    let mut instances = HashMap::new();
    for item in items {
        let value: InstanceValue = serde_json::from_slice(&item.value).map_err(|error| error.to_string())?;
        if instances.insert(value.instance_id, value).is_some() {
            return Err("duplicate chunk-KV instance observation".into());
        }
    }
    Ok(instances)
}

pub(super) async fn read_transfers(
    control: &Group0ControlPlane,
) -> Result<Vec<(TransferTransition, KvGroupScanItem)>, String> {
    let items = control
        .scan_all_prefix(Bytes::from(ChunkKvTransferKey::text_prefix_all()), 128)
        .await
        .map_err(|error| operation_error(&error))?;
    items
        .into_iter()
        .map(|item| {
            let transition: TransferTransition = decode_transition(&item)?;
            transition.validate().map_err(|error| error.to_string())?;
            Ok((transition, item))
        })
        .collect()
}

pub(super) async fn read_splits(
    control: &Group0ControlPlane,
) -> Result<Vec<(SplitTransition, KvGroupScanItem)>, String> {
    let items = control
        .scan_all_prefix(Bytes::from(ChunkKvSplitKey::text_prefix_all()), 128)
        .await
        .map_err(|error| operation_error(&error))?;
    items
        .into_iter()
        .map(|item| {
            let transition: SplitTransition = decode_transition(&item)?;
            transition.validate().map_err(|error| error.to_string())?;
            Ok((transition, item))
        })
        .collect()
}

async fn read_grant_expiry(
    control: &Group0ControlPlane,
    entry: &ChunkKvRangeCatalogEntry,
) -> Result<u64, String> {
    let Some(grant) = read_grant(control, entry.owner.instance_id).await? else {
        return Ok(0);
    };
    let assignment = ServingAssignment {
        partition_id: entry.partition_id,
        owner_epoch: entry.owner_epoch,
    };
    Ok(if grant.assignments.contains(&assignment) {
        grant.expires_at_ms
    } else {
        0
    })
}

async fn read_grant(control: &Group0ControlPlane, instance_id: u64) -> Result<Option<ServingGrant>, String> {
    let path = ServingGrantKey { instance_id }.to_path();
    let read = control
        .get(path.as_bytes())
        .await
        .map_err(|error| operation_error(&error))?;
    let Some(bytes) = read.value else {
        return Ok(None);
    };
    let grant: ServingGrant = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    grant.validate().map_err(|error| error.to_string())?;
    if grant.instance_id != instance_id {
        return Err("serving grant differs from its key".into());
    }
    Ok(Some(grant))
}

pub(super) fn transfer_id(
    entry: &ChunkKvRangeCatalogEntry,
    target_instance_id: u64,
    target_epoch: u64,
) -> Id128 {
    let mut digest = Sha256::new();
    digest.update(b"chunk-kv-transfer-v1");
    digest.update(entry.partition_id.high.to_be_bytes());
    digest.update(entry.partition_id.low.to_be_bytes());
    digest.update(entry.owner.instance_id.to_be_bytes());
    digest.update(entry.owner_epoch.to_be_bytes());
    digest.update(target_instance_id.to_be_bytes());
    digest.update(target_epoch.to_be_bytes());
    let digest = digest.finalize();
    Id128 {
        high: u64::from_be_bytes(digest[0..8].try_into().unwrap_or([0; 8])),
        low: u64::from_be_bytes(digest[8..16].try_into().unwrap_or([0; 8])),
    }
}

fn decode_transition<T>(item: &KvGroupScanItem) -> Result<T, String>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_slice(&item.value).map_err(|error| error.to_string())
}

async fn persist_transition<T>(
    control: &Group0ControlPlane,
    prior: &KvGroupScanItem,
    transition: &T,
) -> Result<(), String>
where
    T: serde::Serialize,
{
    let encoded = serde_json::to_vec(transition).map_err(|error| error.to_string())?;
    control
        .compare_and_put(prior.key.clone(), Bytes::from(encoded), prior.revision)
        .await
        .map(|_| ())
        .map_err(|error| operation_error(&error))
}

pub(super) fn operation_error(error: &KvGroupOperationError) -> String {
    error.to_string()
}

pub(super) fn wall_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}
