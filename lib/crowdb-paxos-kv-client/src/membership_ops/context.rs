// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! What the membership operations work with: Group 0 and the management
//! addresses of the nodes.

use std::sync::Arc;

use crate::mgmt::{Error, Result};
use crate::{CrowdbSysmdClient, GroupMembershipClient, GroupOperationClient, PaxosKvClient};

pub(super) const LIVE_KV_SERVER: &str = "live kv-server for node";

/// Where the management address of a node's kv-server is found.
#[derive(Clone, Debug)]
pub enum NodeDirectory {
    /// The live registrations of the kv-servers in Group 0.
    Registered,
    /// A fixed list of `(node_id, management URL)`, for a caller that runs
    /// without registrations.
    Fixed(Vec<(u64, String)>),
}

/// Timing used while the coordinator owns a recorded operation.
#[derive(Clone, Copy)]
pub struct MembershipTiming {
    pub watch: std::time::Duration,
    pub report: std::time::Duration,
    pub step_down_election: std::time::Duration,
}

impl Default for MembershipTiming {
    fn default() -> Self {
        Self {
            watch: std::time::Duration::from_millis(200),
            report: std::time::Duration::from_secs(2),
            step_down_election: std::time::Duration::from_secs(15),
        }
    }
}

/// Group 0 and the nodes, as the membership operations use them.
#[derive(Clone)]
pub struct MembershipContext {
    kv: Arc<PaxosKvClient>,
    sysmd: CrowdbSysmdClient,
    nodes: NodeDirectory,
    pub(super) timing: MembershipTiming,
}

impl MembershipContext {
    #[must_use]
    pub fn new(kv: Arc<PaxosKvClient>, nodes: NodeDirectory) -> Self {
        Self {
            sysmd: CrowdbSysmdClient::from_shared(Arc::clone(&kv)),
            kv,
            nodes,
            timing: MembershipTiming::default(),
        }
    }

    #[must_use]
    pub fn with_timing(mut self, timing: MembershipTiming) -> Self {
        self.timing = timing;
        self
    }

    /// The system metadata in Group 0.
    #[must_use]
    pub fn sysmd(&self) -> &CrowdbSysmdClient {
        &self.sysmd
    }

    #[must_use]
    pub fn kv(&self) -> &PaxosKvClient {
        &self.kv
    }

    /// The membership records in Group 0.
    #[must_use]
    pub fn membership(&self) -> GroupMembershipClient {
        GroupMembershipClient::from_shared(Arc::clone(&self.kv))
    }

    /// The membership operations recorded in Group 0.
    #[must_use]
    pub fn operations(&self) -> GroupOperationClient {
        GroupOperationClient::from_shared(Arc::clone(&self.kv))
    }

    /// The management address of the kv-server on `node_id`.
    ///
    /// # Errors
    /// Rejects a node that has no kv-server, or more than one registered.
    pub async fn node_mgmt_url(&self, node_id: u64) -> Result<String> {
        let not_found = || Error::NotFound {
            kind: LIVE_KV_SERVER.into(),
            id: node_id.to_string(),
        };
        match &self.nodes {
            NodeDirectory::Fixed(nodes) => nodes
                .iter()
                .find(|(node, _)| *node == node_id)
                .map(|(_, url)| url.clone())
                .ok_or_else(|| Error::NotFound {
                    kind: "server".into(),
                    id: node_id.to_string(),
                }),
            NodeDirectory::Registered => {
                let instances = self.sysmd.read_all_kv_server_instances().await?;
                let mut endpoints = instances.into_iter().filter_map(|(_, instance)| {
                    instance
                        .extra
                        .as_ref()
                        .and_then(|extra| extra.kv_server.as_ref())
                        .filter(|extra| extra.node_id == Some(node_id))
                        .map(|_| instance.rpc_endpoint)
                });
                let endpoint = endpoints.next().ok_or_else(not_found)?;
                if endpoints.next().is_some() {
                    return Err(Error::Conflict {
                        kind: LIVE_KV_SERVER.into(),
                        id: node_id.to_string(),
                    });
                }
                Ok(endpoint)
            }
        }
    }

    /// The nodes that run a kv-server.
    ///
    /// # Errors
    /// Returns the Group 0 read error.
    pub async fn kv_server_nodes(&self) -> Result<Vec<u64>> {
        let mut nodes: Vec<u64> = match &self.nodes {
            NodeDirectory::Fixed(nodes) => nodes.iter().map(|(node, _)| *node).collect(),
            NodeDirectory::Registered => self
                .sysmd
                .read_all_kv_server_instances()
                .await?
                .into_iter()
                .filter_map(|(_, instance)| instance.extra?.kv_server?.node_id)
                .collect(),
        };
        nodes.sort_unstable();
        nodes.dedup();
        Ok(nodes)
    }
}
