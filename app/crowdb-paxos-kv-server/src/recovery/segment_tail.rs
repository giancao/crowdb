// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Recovery owns this journal before the store publishes a voting replica.
use crowdb_paxos_kv::{
    cluster::{
        group::PxGroup,
        local_replica::{PxLocalReplica, PxLocalReplicaRole},
        node_config::NodeConfigStore,
    },
    common::config::PaxosKvConfig,
    rpc::PxRpcTransport,
    wal::{replay::ReplayResult, IoBackend, SegmentRepairWal, WalConfig},
};
use std::{fmt, io, sync::Arc};

#[derive(Debug)]
pub(super) struct IsolatedTail {
    reason: String,
    pub(super) retry: bool,
}
impl fmt::Display for IsolatedTail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.reason.fmt(f)
    }
}
impl std::error::Error for IsolatedTail {}

pub(super) async fn replay_before_serving(
    config: &PaxosKvConfig,
    backend: &Arc<IoBackend>,
    wal: &WalConfig,
    store: u64,
    group: u64,
    replica: u64,
    covered: u64,
) -> io::Result<ReplayResult> {
    let replay = super::damaged::replay_confirmed(backend, &wal.wal_disks, group, covered).await?;
    if matches!(backend.as_ref(), IoBackend::LocalVolumes(_))
        && replay.pending_entries.iter().any(|e| e.unsealed)
    {
        recover(
            config,
            backend.clone(),
            wal.clone(),
            store,
            group,
            replica,
            covered,
            &replay,
        )
        .await?;
    }
    Ok(replay)
}

#[allow(clippy::too_many_arguments)]
async fn recover(
    config: &PaxosKvConfig,
    backend: Arc<IoBackend>,
    wal_config: WalConfig,
    store: u64,
    group: u64,
    replica: u64,
    covered: u64,
    replay: &ReplayResult,
) -> io::Result<()> {
    let isolate =
        |reason: String, retry| io::Error::new(io::ErrorKind::InvalidData, IsolatedTail { reason, retry });
    let membership = NodeConfigStore::new(&config.config_root)
        .load_group(store, group)
        .await?
        .ok_or_else(|| isolate("isolated active WAL has no recorded membership".into(), false))?;
    if !membership.members.iter().any(|m| m.replica_id == replica)
        || covered < membership.membership_boundary_slot
    {
        return Err(isolate(
            "isolated active WAL crosses an unverified membership boundary".into(),
            false,
        ));
    }
    let mut peers = PxGroup::new(group, PxLocalReplica::new(replica, PxLocalReplicaRole::Follower));
    peers.apply_config(&membership);
    super::member_routes::apply(&peers, &config.config_root, store)
        .map_err(|e| isolate(format!("isolated WAL peer routes unavailable: {e}"), true))?;
    let transport = Arc::new(PxRpcTransport::for_recovery(config.node.cluster_id.as_deref()));
    for m in &membership.members {
        if let Some(r) = peers.get_remote_replica(m.replica_id) {
            r.set_rpc_transport(transport.clone());
        }
    }
    let mut writer = SegmentRepairWal::from_replay(backend, wal_config, group, replay)?;
    let mut summary = (0usize, 0usize);
    let mut tip = covered;
    let mut after = covered;
    let mut quorum = true;
    let mut missing_payloads = 0;
    while let Some(first) = after.checked_add(1) {
        let window = peers.repair_segment_window(&mut writer, first, u64::MAX).await?;
        tip = tip.max(window.peer_tip);
        missing_payloads += window.missing_payloads;
        summary.0 += window.written;
        summary.1 += window.unproven.len();
        quorum &= window.trusted_quorum;
        after = window.last_queried;
        if !window.trusted_quorum || after >= tip {
            break;
        }
    }
    // A quorum can prove a chosen value; it cannot reconstruct this identity's
    // earlier private promises or election vote. Keep the original unsealed
    // entry as the durable repair marker until membership retires this replica.
    let reason = format!("active WAL isolated through peer slot {tip}, trusted quorum {quorum}, {} recovered accepts, {} unresolved slots; replica {replica} requires replacement", summary.0, summary.1);
    let remote_voters = membership
        .members
        .iter()
        .filter(|m| m.replica_id != replica && m.voting)
        .count();
    let majority = membership.members.iter().filter(|m| m.voting).count() / 2 + 1;
    Err(isolate(
        reason,
        remote_voters >= majority && (!quorum || missing_payloads > 0),
    ))
}

/// Retry only the isolated journal. Retirement and replacement take the same
/// membership guard. No voting group or local reader is installed by this task.
pub(super) fn retry_when_peers_return(
    registry: &Arc<crate::store_registry::PaxosKvStoreRegistry>,
    damage: &super::damaged::DamagedGroup,
) {
    let (store_id, group_id, replica_id, detected) = (
        damage.store_id,
        damage.group_id,
        damage.replica_id,
        damage.detected_unix_ms,
    );
    let registry = Arc::downgrade(registry);
    tokio::spawn(async move {
        let mut delay = std::time::Duration::from_secs(1);
        loop {
            tokio::time::sleep(delay).await;
            let Some(registry) = registry.upgrade() else {
                return;
            };
            let Some(store) = registry.get_store(store_id) else {
                return;
            };
            let _guard = store.membership_guard(group_id).lock_owned().await;
            let Some(mut current) = registry.damaged_group(store_id, group_id) else {
                return;
            };
            if current.replica_id != replica_id
                || current.detected_unix_ms != detected
                || store.get_group(group_id).is_some()
            {
                return;
            }
            let error = match retry_unpublished(&registry, &current).await {
                Ok(()) => return,
                Err(e) => e,
            };
            let again = error
                .get_ref()
                .and_then(|e| e.downcast_ref::<IsolatedTail>())
                .map_or(true, |e| e.retry);
            current.reason = error.to_string();
            registry.add_damaged(&current);
            if !again {
                return;
            }
            delay = (delay * 2).min(std::time::Duration::from_secs(30));
        }
    });
}

async fn retry_unpublished(
    registry: &crate::store_registry::PaxosKvStoreRegistry,
    damage: &super::damaged::DamagedGroup,
) -> io::Result<()> {
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        return Ok(());
    };
    let (store, group, replica) = (damage.store_id, damage.group_id, damage.replica_id);
    let cfg = &registry.config;
    let mut wal = cfg.wal.clone();
    let (set, medium) = host.group(store, group, replica, wal.wal_segment_size, false)?;
    wal.wal_disks = set.pipeline_paths().to_vec();
    let engine = super::startup::open_crowdb_tree_engine(
        &cfg.data_root,
        store,
        group,
        registry.crowtree_store_kind,
        cfg,
        registry.tree_runtime.clone(),
        Some(medium),
    )
    .await?;
    let covered = engine.resume_from_slot();
    let backend = Arc::new(IoBackend::LocalVolumes(set));
    replay_before_serving(cfg, &backend, &wal, store, group, replica, covered).await?;
    Ok(())
}
