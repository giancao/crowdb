// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Persisted group membership configuration.
//!
//! `PxGroupConfig` is the durable, consensus-independent snapshot of a group's
//! intended membership. It is persisted as the group's entry in
//! `node-config.json` ([`crate::cluster::node_config::NodeConfigStore`])
//! whenever a membership mutation completes. On restart the entry seeds the
//! rebuilt group so that a node cannot accidentally start as a `quorum=1`
//! singleton in the restore window.

use crate::paxos::{PxGroupId, PxTerm};

use serde::{Deserialize, Serialize};

/// A single member of a persisted group configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PxGroupMember {
    pub replica_id: u64,
    pub endpoint: String,
    pub voting: bool,
}

/// Durable snapshot of a group's intended membership.
///
/// This is **not** the live consensus config (which for P3/P4 may be joint
/// consensus). It is the operator-visible, last-known committed membership.
/// A restarted node uses this to know which peers it should expect to contact.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PxGroupConfig {
    pub group_id: PxGroupId,
    pub term: PxTerm,
    pub members: Vec<PxGroupMember>,
    /// Membership-epoch fence counter (`PxGroup::membership_epoch`),
    /// persisted so a restarted node resumes at the same epoch it left
    /// off at rather than falling back to `0` and rejecting every
    /// `Prepare`/`Accept` from peers who are already past `0`. Absent in
    /// config files written before this field existed; defaults to `0`
    /// via `#[serde(default)]`, matching a group that has never had a
    /// voting-set change.
    #[serde(default)]
    pub membership_epoch: u64,
    /// Highest slot an earlier configuration may have decided, fixed when
    /// the change before this membership epoch was installed. This
    /// configuration decides nothing at or below it: its majorities need
    /// not meet those of the configuration two changes back.
    #[serde(default)]
    pub membership_boundary_slot: u64,
}

impl PxGroupConfig {
    /// Serialize to a pretty-printed JSON string.
    ///
    /// # Panics
    /// Panics if `serde_json` fails to serialize the config (should never
    /// happen for this simple struct).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("group config is serializable")
    }

    /// Decode from a JSON payload.
    ///
    /// # Errors
    /// Returns an error string if the payload is not valid JSON or has
    /// missing/invalid fields.
    pub fn decode(payload: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(payload).map_err(|e| format!("invalid config JSON: {e}"))
    }

    /// Total number of voting members, including the local replica if it is part
    /// of this config.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn voting_count(&self) -> usize {
        self.members.iter().filter(|m| m.voting).count()
    }

    /// Compute quorum size for the persisted config.
    ///
    /// Returns `0` if there are no voting members.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn quorum(&self) -> usize {
        let n = self.voting_count();
        if n == 0 {
            return 0;
        }
        n / 2 + 1
    }
}
