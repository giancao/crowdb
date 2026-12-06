// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Finish a Group 0 promotion after its coordinator stopped between epochs.

use super::{
    change_of, no_progress, replica, replica_join, ChangeStep, MembershipContext, NodeDirectory, Reporter,
};
use crate::mgmt::{Error, Result, ServerClient};
use crate::{ClientConfig, PaxosKvClient};
use crowdb_protocol::kv_membership::{validate_single_voter_change, GroupMembership, GroupMembershipState};
use crowdb_protocol::mgmt::{RemoteReplicaInfo, SystemInstallEvidence};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

type Participants = BTreeMap<u64, (ServerClient, SystemInstallEvidence)>;

fn conflict(message: &str) -> Error {
    Error::Config(format!("cannot resume Group 0: {message}"))
}

fn applied_authority<'a>(
    nodes: &'a Participants,
    cluster_id: &str,
    epoch: u64,
) -> Result<(&'a GroupMembership, bool)> {
    let mut expected = None;
    let mut completed = None;
    let first = nodes.values().next().ok_or_else(|| conflict("no participants"))?;
    for (_, evidence) in nodes.values() {
        if evidence.bootstrap.cluster_id != cluster_id || evidence.bootstrap != first.1.bootstrap {
            return Err(conflict("bootstrap identity differs"));
        }
        if let Some(record) = &evidence.applied_membership {
            record.validate().map_err(Error::Config)?;
            if (record.store_id, record.group_id) != (0, 0) || record.epoch > epoch {
                return Err(conflict("different group or newer applied epoch"));
            }
            if record.epoch == epoch {
                let slot = match record.installation {
                    GroupMembershipState::Installing { .. } => &mut expected,
                    GroupMembershipState::Ready => &mut completed,
                };
                if slot.replace(record).is_some_and(|other| other != record) {
                    return Err(conflict("conflicting applied records for the requested epoch"));
                }
            }
        }
    }
    let record = expected
        .or(completed)
        .ok_or_else(|| conflict("no applied authority for the requested epoch"))?;
    if completed.is_some_and(|ready| {
        ready.members != record.members
            || ready.boundary_slot.unwrap_or(0) < record.boundary_slot.unwrap_or(0)
    }) {
        return Err(conflict(
            "Ready contradicts the installed members or their boundary",
        ));
    }
    Ok((record, completed.is_some()))
}

fn authorize<'a>(nodes: &'a Participants, cluster_id: &str, epoch: u64) -> Result<&'a GroupMembership> {
    let (record, ready_seen) = applied_authority(nodes, cluster_id, epoch)?;
    let target: BTreeSet<_> = record.members.iter().map(|m| m.replica_id).collect();
    if nodes.keys().copied().collect::<BTreeSet<_>>() != target {
        return Err(conflict("the complete set of participants must answer"));
    }
    let previous = if let GroupMembershipState::Installing { previous_members } = &record.installation {
        validate_single_voter_change(previous_members, &record.members).map_err(Error::Config)?;
        if !change_of(record).is_some_and(|change| change.adds)
            || previous_members.iter().any(|m| !record.members.contains(m))
        {
            return Err(conflict(
                "only a recorded one-voter addition has a split-epoch install to resume",
            ));
        }
        Some(previous_members)
    } else {
        None
    };
    for (_, evidence) in nodes.values() {
        if previous.is_some() && evidence.durable_slot < record.boundary_slot.unwrap_or(0) {
            return Err(conflict(
                "participant durable coverage is below the recorded boundary",
            ));
        }
        let old = evidence.epoch.checked_add(1) == Some(epoch) && previous.is_some() && !ready_seen;
        if evidence.epoch != epoch && !old {
            return Err(conflict("participant has an incompatible installed epoch"));
        }
        if previous.is_some()
            && (if old {
                evidence.boundary > record.boundary_slot.unwrap_or(0)
            } else {
                evidence.boundary != record.boundary_slot.unwrap_or(0)
            })
        {
            return Err(conflict("participant boundary differs from the recorded install"));
        }
        if let (Some(previous), Some(applied)) = (previous, &evidence.applied_membership) {
            if applied.epoch.checked_add(1) == Some(epoch)
                && (applied.members != *previous
                    || (applied.installation == GroupMembershipState::Ready
                        && applied.boundary_slot.unwrap_or(0) != record.boundary_slot.unwrap_or(0)))
            {
                return Err(conflict(
                    "previous applied members or completed boundary conflict",
                ));
            }
        }
        let actual_ids: BTreeSet<_> = evidence.members.iter().map(|m| m.replica_id).collect();
        if actual_ids != target || evidence.members.len() != target.len() {
            return Err(conflict("participant has different wired replicas"));
        }
        for wanted in &record.members {
            let member = evidence
                .members
                .iter()
                .find(|m| m.replica_id == wanted.replica_id)
                .ok_or_else(|| conflict("missing wired member"))?;
            let voting = if old {
                previous
                    .and_then(|members| members.iter().find(|m| m.replica_id == wanted.replica_id))
                    .is_some_and(|m| m.voting)
            } else {
                wanted.voting
            };
            // Bootstrap records can contain a wildcard listen address. Its host
            // is supplied by the named replica's management origin on both sides.
            let host = &nodes
                .get(&wanted.replica_id)
                .ok_or_else(|| conflict("missing endpoint owner"))?
                .0;
            let endpoint = host.resolve_rpc_endpoint(&member.endpoint)?;
            let wanted_endpoint = host.resolve_rpc_endpoint(&wanted.endpoint)?;
            if member.voting != voting || endpoint != wanted_endpoint {
                return Err(conflict(&format!(
                    "participant {} sees replica {} at {} (voting {}), expected {} (voting {})",
                    evidence.replica_id, member.replica_id, endpoint, member.voting, wanted.endpoint, voting
                )));
            }
        }
    }
    Ok(record)
}

/// Resume an already applied authorization. A missing participant or conflicting
/// evidence stops the operation before the first install request.
///
/// # Errors
/// Reports the evidence or conditional install that failed. Rerun with the
/// same participants after an interruption to continue the same epoch.
pub async fn resume(cluster_id: &str, epoch: u64, origins: &[String]) -> Result<()> {
    let mut nodes = Participants::new();
    for origin in origins {
        let client = ServerClient::new(origin)?;
        let evidence: SystemInstallEvidence = client.get_json("/system/install-evidence").await?;
        if nodes.insert(evidence.replica_id, (client, evidence)).is_some() {
            return Err(conflict("duplicate replica"));
        }
    }
    let record = authorize(&nodes, cluster_id, epoch)?;
    let bootstrap = &nodes
        .values()
        .next()
        .ok_or_else(|| conflict("no participants"))?
        .1
        .bootstrap;
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(origins.to_vec())));
    let ctx = MembershipContext::new(kv, NodeDirectory::Registered);
    let change = change_of(record);
    if let Some(change) = change {
        let added = record
            .members
            .iter()
            .find(|member| member.replica_id == change.replica_id && member.voting)
            .ok_or_else(|| conflict("added voter is missing"))?;
        let remote = RemoteReplicaInfo {
            replica_id: added.replica_id,
            endpoint: added.endpoint.clone(),
            voting: true,
        };
        // The joining node votes only after the existing members install.
        for (client, evidence) in nodes
            .values()
            .filter(|(_, e)| e.replica_id != added.replica_id)
            .chain(nodes.get(&added.replica_id))
        {
            if evidence.epoch != epoch {
                let condition = evidence.fingerprint().map_err(|e| Error::Config(e.to_string()))?;
                client
                    .post_install(
                        "/stores/0/groups/0/remotes",
                        std::slice::from_ref(&remote),
                        Some((epoch, record.boundary_slot)),
                        Some(&condition),
                    )
                    .await?;
            }
        }
    }
    let clients: Vec<_> = nodes
        .iter()
        .map(|(id, (client, _))| (*id, client.clone()))
        .collect();
    let report = Reporter::new(ChangeStep::Promoting, &no_progress);
    let snapshot = tokio::time::timeout(
        Duration::from_secs(30),
        replica_join::group_zero_write("verify the restored Group 0", &clients, 0, 0, report, || async {
            if replica_join::bootstrap(&ctx).await?.as_ref() != Some(bootstrap) {
                return Err(conflict("the restored quorum reports another bootstrap identity"));
            }
            Ok(ctx.membership().read(0, 0).await?)
        }),
    )
    .await
    .map_err(|_| conflict("the restored quorum did not confirm its membership within 30 seconds"))??
    .ok_or_else(|| conflict("Group 0 membership absent"))?;
    if snapshot.record().epoch == epoch
        && snapshot.record().members == record.members
        && snapshot.record().installation == GroupMembershipState::Ready
    {
        return Ok(());
    }
    if snapshot.record() != record {
        return Err(conflict("the restored quorum reports another configuration"));
    }
    let change = change.ok_or_else(|| conflict("no installed addition to publish"))?;
    replica_join::group_zero_write("record the added Group 0 replica", &clients, 0, 0, report, || {
        replica::record_replica(&ctx, &snapshot, change.replica_id, change.node_id)
    })
    .await?;
    replica_join::finish_change(&ctx, &snapshot, &clients, report).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crowdb_protocol::{kv_membership::GroupMember, mgmt::SystemBootstrapIdentity};

    // Every physical voter already installed the very same configuration.
    // That observation alone cannot authorize completing an epoch.
    fn installed() -> (Participants, GroupMembership) {
        let members: Vec<_> = (1..=3)
            .map(|id| GroupMember {
                replica_id: id,
                node_id: id,
                endpoint: format!("127.0.0.1:{}", 2000 + id),
                voting: true,
            })
            .collect();
        let record = GroupMembership {
            store_id: 0,
            group_id: 0,
            epoch: 3,
            installation: GroupMembershipState::Installing {
                previous_members: members[..2].to_vec(),
            },
            members: members.clone(),
            boundary_slot: Some(20),
        };
        let nodes = members
            .iter()
            .map(|member| {
                let evidence = SystemInstallEvidence {
                    bootstrap: SystemBootstrapIdentity {
                        cluster_id: "cluster".into(),
                        operation_id: "bootstrap".into(),
                        configuration_digest: "manifest".into(),
                    },
                    replica_id: member.replica_id,
                    epoch: 3,
                    boundary: 20,
                    members: members
                        .iter()
                        .map(|m| RemoteReplicaInfo {
                            replica_id: m.replica_id,
                            endpoint: m.endpoint.clone(),
                            voting: m.voting,
                        })
                        .collect(),
                    applied_membership: None,
                    durable_slot: 25,
                };
                (
                    member.replica_id,
                    (ServerClient::new("http://127.0.0.1").unwrap(), evidence),
                )
            })
            .collect();
        (nodes, record)
    }

    #[test]
    fn matching_installed_configs_still_require_an_applied_authorization() {
        let (mut nodes, record) = installed();
        assert!(authorize(&nodes, "cluster", 3).is_err());
        nodes.get_mut(&1).unwrap().1.applied_membership = Some(record);
        assert!(authorize(&nodes, "cluster", 3).is_ok());
        nodes.get_mut(&2).unwrap().1.durable_slot = 19;
        assert!(authorize(&nodes, "cluster", 3).is_err());
    }

    #[test]
    fn previous_ready_boundary_must_match_the_install_it_authorized() {
        let (mut nodes, record) = installed();
        let GroupMembershipState::Installing { previous_members } = &record.installation else {
            unreachable!()
        };
        let previous = GroupMembership {
            epoch: record.epoch - 1,
            members: previous_members.clone(),
            installation: GroupMembershipState::Ready,
            boundary_slot: Some(19),
            ..record.clone()
        };
        nodes.get_mut(&1).unwrap().1.applied_membership = Some(record);
        nodes.get_mut(&2).unwrap().1.applied_membership = Some(previous);
        assert!(authorize(&nodes, "cluster", 3).is_err());
    }

    #[test]
    fn conflicting_applied_or_wired_configuration_blocks_resume() {
        let (mut nodes, mut record) = installed();
        nodes.get_mut(&1).unwrap().1.applied_membership = Some(record.clone());
        record.members[2].endpoint = "127.0.0.1:4003".into();
        nodes.get_mut(&2).unwrap().1.applied_membership = Some(record);
        assert!(authorize(&nodes, "cluster", 3).is_err());
        nodes.get_mut(&2).unwrap().1.applied_membership = None;
        nodes.get_mut(&2).unwrap().1.members[0].voting = false;
        assert!(authorize(&nodes, "cluster", 3).is_err());
    }
}
