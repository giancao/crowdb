// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Snapshot/WAL catch-up before changing the existing voting set.

use crate::{
    clients::http::ServerClient,
    error::{Error, Result},
};
use crowdb_paxos_kv_client::GroupMembershipSnapshot;
use crowdb_protocol::kv_membership::{GroupMember, GroupMembership, GroupMembershipState};
use crowdb_protocol::mgmt::{GroupStatus, RemoteReplicaInfo};
use std::time::Duration;

pub(super) async fn bootstrap(
    ctx: &crate::ops::OpContext,
) -> Result<Option<crowdb_protocol::mgmt::SystemBootstrapIdentity>> {
    match ctx
        .kv()
        .get(
            0,
            0,
            crate::deployment::CLUSTER_KEY,
            crowdb_paxos_kv_client::ReadMode::Linearizable,
            None,
        )
        .await?
    {
        crowdb_paxos_kv_client::GetOutcome::Found { value, .. } => {
            let operation: crate::deployment::PreparedBootstrap =
                serde_json::from_slice(&value).map_err(|error| Error::Config(error.to_string()))?;
            Ok(Some(operation.identity))
        }
        crowdb_paxos_kv_client::GetOutcome::NotFound => Ok(None),
    }
}

async fn group(client: &ServerClient, sid: u64, gid: u64) -> Result<GroupStatus> {
    client
        .topology()
        .await?
        .into_iter()
        .find(|store| store.store_id == sid)
        .and_then(|store| store.groups.into_iter().find(|group| group.group_id == gid))
        .ok_or_else(|| Error::Config(format!("group {sid}/{gid} absent on {}", client.base_url())))
}

pub(super) async fn source(peers: &[(ServerClient, String)], sid: u64, gid: u64) -> Result<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        for (client, endpoint) in peers {
            let observed = group(client, sid, gid).await?;
            if observed.leader_id != 0 && observed.leader_id == observed.local_replica_id {
                return Ok(endpoint.clone());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Config("snapshot source has no confirmed leader".into()));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) async fn catch_up(
    target: &ServerClient,
    peers: &[(ServerClient, String)],
    sid: u64,
    gid: u64,
    boundary: Option<u64>,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let endpoint = source(peers, sid, gid).await?;
        let leader = peers
            .iter()
            .find(|(_, address)| *address == endpoint)
            .ok_or_else(|| Error::Config("snapshot source changed".into()))?;
        let required = group(&leader.0, sid, gid)
            .await?
            .read_state
            .ok_or_else(|| Error::Config("source applied frontier unavailable".into()))?
            .contiguous_applied;
        let joining = group(target, sid, gid).await?;
        let applied = joining
            .read_state
            .ok_or_else(|| Error::Config("joining replica applied frontier unavailable".into()))?
            .contiguous_applied;
        // A voter holds, durably, every slot an earlier configuration may
        // have decided: it will not decide them with this one.
        if applied >= required && joining.durable_slot >= boundary.unwrap_or(0) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Config(
                "joining replica WAL catch-up exceeded 10 seconds".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

pub(super) async fn promote(
    peers: &[(ServerClient, String)],
    sid: u64,
    gid: u64,
    remote: &RemoteReplicaInfo,
    epoch: u64,
    boundary: Option<u64>,
) -> Result<()> {
    let voting = RemoteReplicaInfo {
        voting: true,
        ..remote.clone()
    };
    for (peer, _) in peers {
        peer.add_remote_replicas_at_epoch(sid, gid, std::slice::from_ref(&voting), epoch, boundary)
            .await?;
    }
    Ok(())
}

/// The next change may begin: every member of the next configuration holds
/// the slots up to the boundary the last change fixed, and a leader lease
/// granted before that boundary was fixed has run out.
pub(super) async fn ready_for_next_change(
    ctx: &crate::ops::OpContext,
    current: &GroupMembership,
    next: &[GroupMember],
) -> Result<()> {
    let Some(boundary) = current.boundary_slot else {
        return Ok(());
    };
    let (sid, gid) = (current.store_id, current.group_id);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut wait_ms = 0;
    for member in next {
        let client = super::server_client(ctx, member.node_id).await?;
        loop {
            let status = group(&client, sid, gid).await?;
            if status.durable_slot >= boundary {
                wait_ms = wait_ms.max(status.membership_change_wait_ms);
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Config(format!(
                    "replica {} is durable up to slot {}, below the membership boundary {boundary}",
                    member.replica_id, status.durable_slot
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    // This coordinator does not know when the boundary was fixed: it waits
    // the whole time a lease can outlive its last renewal.
    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
    Ok(())
}

/// Finish an installed change: fix its boundary from what the installed
/// members report, record it with `Ready`, and ask the leader to decide
/// every slot up to it.
pub(super) async fn finish_change(
    ctx: &crate::ops::OpContext,
    installing: &GroupMembershipSnapshot,
) -> Result<()> {
    let record = installing.record();
    let GroupMembershipState::Installing { previous_members } = &record.installation else {
        return Ok(());
    };
    let (sid, gid) = (record.store_id, record.group_id);
    let mut boundary = record.boundary_slot.unwrap_or(0);
    let mut installed = Vec::new();
    for member in &record.members {
        let Ok(client) = super::server_client(ctx, member.node_id).await else {
            continue;
        };
        let Ok(status) = group(&client, sid, gid).await else {
            continue;
        };
        if status.membership_epoch == record.epoch {
            boundary = boundary.max(status.membership_boundary_report);
            installed.push((member.replica_id, client));
        }
    }
    // The members of the configuration before that did not install must
    // not be able to form one of its majorities.
    let previous: Vec<u64> = previous_members
        .iter()
        .filter(|member| member.voting)
        .map(|member| member.replica_id)
        .collect();
    let behind = previous
        .iter()
        .filter(|id| !installed.iter().any(|(installed, _)| installed == *id))
        .count();
    if !previous.is_empty() && behind > (previous.len() - 1) / 2 {
        return Err(Error::Config(format!(
            "membership epoch {} is installed on too few members to fix its boundary",
            record.epoch
        )));
    }
    ctx.membership()
        .complete(installing, Some(boundary))
        .await
        .map_err(Error::from)?;
    // The next change waits for these slots on its members; a leader that
    // is not elected yet is asked again then.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        for (_, client) in &installed {
            if let Ok(result) = client.decide_through(sid, gid, boundary).await {
                if result.leader && result.done {
                    return Ok(());
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
