// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Authenticated member endpoints; discovery advertisements carry no authority.

use super::NodeBinding;
use crate::mgmt::SystemBootstrapIdentity;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberEndpoint {
    pub discovery_id: String,
    pub node_id: u64,
    pub boot_id: String,
    pub addresses: Vec<IpAddr>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecoveryIdentity {
    pub version: u32,
    pub binding: NodeBinding,
    pub endpoint: MemberEndpoint,
}

/// A route and the instant its pinned identity was actually verified.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifiedMemberEndpoint {
    pub endpoint: MemberEndpoint,
    pub verified_at_unix_ms: u64,
}

impl VerifiedMemberEndpoint {
    #[must_use]
    pub fn is_fresh(&self, now_ms: u64) -> bool {
        self.verified_at_unix_ms <= now_ms.saturating_add(1000)
            && now_ms.saturating_sub(self.verified_at_unix_ms) <= 15_000
    }
}

/// Local monitor-owned snapshot, scoped to one live observer incarnation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberEndpoints {
    pub version: u32,
    pub bootstrap: SystemBootstrapIdentity,
    /// Local identity checked at publication, independent of SSH address proofs.
    pub observer: VerifiedMemberEndpoint,
    pub members: Vec<VerifiedMemberEndpoint>,
    pub conflicts: Vec<String>,
}

impl MemberEndpoints {
    #[must_use]
    pub fn member(&self, node_id: u64) -> Option<&VerifiedMemberEndpoint> {
        self.members
            .iter()
            .find(|proof| proof.endpoint.node_id == node_id)
    }
}

/// Physical owners captured from accepted bootstrap or committed topology.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryGroup {
    pub store_id: u64,
    pub group_id: u64,
    pub deployment: Option<crate::mgmt::GroupDeploymentIdentity>,
    pub members: Vec<RecoveryReplica>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryReplica {
    pub replica_id: u64,
    pub node_id: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryGroups {
    pub bootstrap: SystemBootstrapIdentity,
    pub groups: Vec<RecoveryGroup>,
}
