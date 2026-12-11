// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Undo local replica creation without hiding incomplete cleanup.

use super::MembershipContext;
use crate::mgmt::{Error, Result};

use super::{already_absent, server_client};

pub(super) struct ReplicaRollback<'a> {
    pub ctx: &'a MembershipContext,
    pub store_id: u64,
    pub group_id: u64,
    pub replica_id: u64,
    pub target_node: u64,
    /// The operation created the store on the target node.
    pub remove_store: bool,
    pub wired_peers: Vec<u64>,
}

impl ReplicaRollback<'_> {
    pub async fn fail(&self, original: Error) -> Error {
        let mut failures = Vec::new();
        for node_id in &self.wired_peers {
            collect_failure(&mut failures, self.remove_remote(*node_id).await);
        }
        collect_failure(&mut failures, self.remove_target().await);
        if failures.is_empty() {
            original
        } else {
            Error::UpstreamRpc {
                node_id: self.target_node.to_string(),
                status: format!("{original}; rollback incomplete: {}", failures.join("; ")),
            }
        }
    }

    async fn remove_remote(&self, node_id: u64) -> Result<()> {
        let client = server_client(self.ctx, node_id).await?;
        remove_non_voting_remote(&client, self.store_id, self.group_id, self.replica_id)
            .await
            .map(|_| ())
    }

    /// Delete the replica by its id, then the store this operation created
    /// when nothing else is in it: another group may have put a replica in
    /// that store meanwhile, which is not this operation's to delete.
    async fn remove_target(&self) -> Result<()> {
        let client = server_client(self.ctx, self.target_node).await?;
        match client
            .remove_replica(self.store_id, self.group_id, self.replica_id)
            .await
        {
            Err(error) if !already_absent(&error) => return Err(error),
            _ => {}
        }
        if !self.remove_store {
            return Ok(());
        }
        match client.remove_empty_store(self.store_id).await {
            Err(error) if !still_used(&error) => Err(error),
            _ => Ok(()),
        }
    }
}

/// The node keeps the store: a group is in it.
fn still_used(error: &Error) -> bool {
    matches!(error, Error::UpstreamRpc { status, .. } if status.contains("HTTP 409"))
}

/// Remove `replica_id` from a member's remotes when the member holds it as
/// a non-voting remote. A voting remote is a member of the configuration:
/// only a membership change removes it. Returns whether the member holds
/// the replica as a voting remote.
pub(super) async fn remove_non_voting_remote(
    client: &crate::mgmt::ServerClient,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<bool> {
    let remotes = client.list_remote_replicas(store_id, group_id).await?;
    match remotes.iter().find(|remote| remote.replica_id == replica_id) {
        Some(remote) if remote.voting => Ok(true),
        Some(_) => client
            .remove_remote_replica(store_id, group_id, replica_id)
            .await
            .map(|()| false),
        None => Ok(false),
    }
}

fn collect_failure(failures: &mut Vec<String>, result: Result<()>) {
    if let Err(error) = result {
        if !already_absent(&error) {
            failures.push(error.to_string());
        }
    }
}
