// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The topology a bootstrap starts from, before Group 0 exists: the racks, nodes and KV servers of its
//! members, without anything private to the console that captured it.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::config::{ConsoleConfig, NodeEntry, RackEntry, ServerEntry, ServiceType};
use crate::error::{Error, Result};

const VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapIntent {
    version: u32,
    members: Vec<u64>,
    racks: Vec<IntentRack>,
    nodes: Vec<IntentNode>,
    servers: Vec<IntentServer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentRack {
    id: u64,
    name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentNode {
    id: u64,
    rack_id: u64,
    host: String,
    ssh_port: u16,
    ssh_user: String,
    ssh_credential_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentServer {
    id: String,
    node_id: u64,
    management_url: String,
    rpc_url: Option<String>,
}

impl BootstrapIntent {
    /// Capture immutable hardware and KV endpoint identities before bootstrap.
    ///
    /// # Errors
    /// Rejects missing members, missing management endpoints and inline SSH secrets.
    pub fn capture(config: &ConsoleConfig, members: &[u64]) -> Result<Self> {
        if members.is_empty()
            || members
                .iter()
                .enumerate()
                .any(|(index, node)| members[..index].contains(node))
        {
            return Err(Error::Config(
                "bootstrap members must be nonempty and distinct".into(),
            ));
        }
        let nodes: Vec<_> = config
            .nodes
            .iter()
            .map(|node| {
                if node.ssh_key.is_some() || node.ssh_password.is_some() {
                    return Err(Error::Config(
                        "bootstrap intent cannot store inline SSH secrets".into(),
                    ));
                }
                Ok(IntentNode {
                    id: node.id,
                    rack_id: node.rack_id,
                    host: node.host.clone(),
                    ssh_port: node.ssh_port,
                    ssh_user: node.ssh_user.clone(),
                    ssh_credential_ref: node.ssh_credential_ref.clone(),
                })
            })
            .collect::<Result<_>>()?;
        let servers: Vec<_> = config
            .servers
            .iter()
            .filter(|server| server.service_type == ServiceType::PaxosKv)
            .map(|server| {
                let node_id = server
                    .node_id
                    .ok_or_else(|| Error::Config("bootstrap KV server has no node id".into()))?;
                Ok(IntentServer {
                    id: server.id.clone(),
                    node_id,
                    management_url: server.url.clone(),
                    rpc_url: server.rpc_url.clone(),
                })
            })
            .collect::<Result<_>>()?;
        let mut rack_ids = HashSet::new();
        if config.racks.iter().any(|rack| !rack_ids.insert(rack.id)) {
            return Err(Error::Config("duplicate bootstrap rack id".into()));
        }
        let mut node_ids = HashSet::new();
        if nodes
            .iter()
            .any(|node| !node_ids.insert(node.id) || !rack_ids.contains(&node.rack_id))
        {
            return Err(Error::Config("duplicate or orphan bootstrap node".into()));
        }
        let mut endpoint_nodes = HashSet::new();
        if servers.iter().any(|server| {
            !endpoint_nodes.insert(server.node_id)
                || !node_ids.contains(&server.node_id)
                || server.management_url.is_empty()
        }) {
            return Err(Error::Config("duplicate or invalid bootstrap KV endpoint".into()));
        }
        for member in members {
            if !nodes.iter().any(|node| node.id == *member)
                || !servers.iter().any(|server| server.node_id == *member)
            {
                return Err(Error::Config(format!(
                    "bootstrap member {member} lacks node or KV endpoint"
                )));
            }
        }
        Ok(Self {
            version: VERSION,
            members: members.to_vec(),
            racks: config
                .racks
                .iter()
                .map(|rack| IntentRack {
                    id: rack.id,
                    name: rack.name.clone(),
                })
                .collect(),
            nodes,
            servers,
        })
    }

    #[must_use]
    pub fn members(&self) -> &[u64] {
        &self.members
    }

    /// Restore only the bootstrap inputs into a fresh in-memory console context.
    #[must_use]
    pub fn to_config(&self) -> ConsoleConfig {
        ConsoleConfig {
            racks: self
                .racks
                .iter()
                .map(|rack| RackEntry {
                    id: rack.id,
                    name: rack.name.clone(),
                })
                .collect(),
            nodes: self
                .nodes
                .iter()
                .map(|node| NodeEntry {
                    id: node.id,
                    rack_id: node.rack_id,
                    host: node.host.clone(),
                    ssh_port: node.ssh_port,
                    ssh_user: node.ssh_user.clone(),
                    ssh_key: None,
                    ssh_password: None,
                    ssh_credential_ref: node.ssh_credential_ref.clone(),
                })
                .collect(),
            servers: self
                .servers
                .iter()
                .map(|server| ServerEntry {
                    access_origins: std::collections::BTreeMap::new(),
                    id: server.id.clone(),
                    url: server.management_url.clone(),
                    node_id: Some(server.node_id),
                    rpc_url: server.rpc_url.clone(),
                    rest_port: None,
                    rpc_port: None,
                    auto_start: false,
                    binary: None,
                    election_profile: None,
                    pid: None,
                    service_type: ServiceType::PaxosKv,
                    rpc_workers: None,
                    no_fsync: false,
                })
                .collect(),
            ..Default::default()
        }
    }
}
