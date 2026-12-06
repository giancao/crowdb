// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Console-side cluster model — the two-tree data types.
//!
//! Key work: rack/node entities, deployed server process, per-node
//! store/group/replica (physical "debugging" view), and the cluster-wide
//! store/group/replica logical view. These are the in-memory shapes the
//! monitor cache (`crate::monitor`) maintains and that the two-tree HTTP
//! API surfaces.
//!
//! Persisted vs live state:
//! - `Rack`, `Node`, `SshCreds`, `ServerProcess` (the *intended*
//!   deployment record) are persisted in `ConsoleConfig`.
//! - `ProcState`, `NodeHealth`, every `NodeStore` / `NodeGroup`, and
//!   every `StoreView` / `GroupView` / `ReplicaView` are rebuilt at
//!   runtime by the monitor task.

use serde::{Deserialize, Serialize};

use crowdb_protocol::kv_membership::{ChangeStep, GroupOperation, GroupOperationKind, GroupOperationState};
pub use crowdb_protocol::{common_type::DiskGroupId, GroupId, NodeId, RackId, ReplicaId, StoreId};

use crate::snapshot::CrowdbTreeStatsSnapshot;

// ── Physical view ───────────────────────────────────────────────────

/// Rack: a logical grouping of nodes. Console-side identity is a string
/// so simulated and real racks can share the same namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(dead_code)]
pub(crate) struct Rack {
    pub id: RackId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Child node ids. Populated by the aggregator; not serialized into
    /// the persisted config (`ConsoleConfig` derives the relation from
    /// each `NodeEntry`'s `rack_id`).
    #[serde(default)]
    pub nodes: Vec<NodeId>,
}

/// SSH authentication for a node. Plaintext is acceptable in v1; v2
/// pulls from OS keychain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SshCreds {
    /// Default `~/.ssh/*` keys (agent + standard key paths).
    KeyDefault { user: String },
    /// Explicit private-key path.
    KeyPath { user: String, key_path: String },
    /// Plaintext password auth.
    Password { user: String, pass: String },
}

/// One host, one OS user. Mirrors the physical-tree root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub id: NodeId,
    pub rack_id: RackId,
    /// `127.0.0.1` by default for simulated clusters.
    pub host: String,
    pub ssh: SshCreds,
    /// 0 or 1 `crowdb-paxos-kv-server` per node, enforced console-side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<ServerProcess>,
}

/// Console's view of one deployed `crowdb-paxos-kv-server` process.
///
/// `mgmt_url` / `rpc_url` are the *intended* endpoints (persisted);
/// `pid` / `state` / `health` / `last_seen_ms` are live cache filled by
/// the monitor task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerProcess {
    pub mgmt_url: String,
    pub rpc_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default)]
    pub state: ProcState,
    #[serde(default)]
    pub health: NodeHealth,
    /// Unix-ms timestamp of the last successful observation. `0` when
    /// the monitor has never seen this process yet.
    #[serde(default)]
    pub last_seen_ms: u64,
}

/// Lifecycle state of the `crowdb-paxos-kv-server` process (console's view).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcState {
    /// Console has never observed this process.
    #[default]
    Unknown,
    Stopped,
    Starting,
    Running,
    Failed,
}

/// Health hint for a node, derived from the most recent `/health` probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeHealth {
    /// Reachable and the server reported a healthy status.
    Up,
    /// Probed and either unreachable or unhealthy.
    Down,
    /// No probe has happened yet (just registered / monitor starting).
    #[default]
    Unknown,
}

// ── Per-node store / group / replica (physical "debugging" view) ────

/// What `crowdb-paxos-kv-server` reports for one local `PxStore` on one node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStore {
    pub node_id: NodeId,
    pub store_id: StoreId,
    /// crowdb-rpc listen address (`host:port`) of this `PxKvStore`. Each store
    /// binds its own port, so the bootstrap rpc port reported in
    /// `ServerEntry::rpc_url` is only correct for the bootstrap store
    /// (id 1). Operator-created stores get a random port and must wire
    /// Paxos remotes to *this* address. `None` until the next monitor
    /// poll fills it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_addr: Option<String>,
    pub groups: Vec<NodeGroup>,
}

/// Per-node group entry, including the `LocalReplica` plus the full
/// remote-proxy list as the server-side data structure holds them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeGroup {
    pub node_id: NodeId,
    pub store_id: StoreId,
    pub group_id: GroupId,
    pub local: LocalReplicaInfo,
    pub remotes: Vec<RemoteReplicaInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader_hint: Option<ReplicaId>,
    /// Read-path state gauges from the server's `/topology`; `None` until
    /// the group's read-registry handles are wired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_state: Option<crate::snapshot::ReadStateSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalReplicaInfo {
    pub replica_id: ReplicaId,
    pub role: ReplicaRole,
    pub state: ReplicaState,
    /// Mirrors `crowdb_paxos_kv`'s `KvStoreStatus::engine_healthy`, threaded through
    /// from `crate::snapshot::KvStoreView` by
    /// `crate::monitor::legacy_topology_to_node_stores`.
    #[serde(default = "default_engine_healthy")]
    pub engine_healthy: bool,
    /// Mirrors `KvStoreStatus::crowtree_stats`; `None` for `InMemKV`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crowtree_stats: Option<CrowdbTreeStatsSnapshot>,
    /// Mirrors `ReplicaStatus::election`; `None` for replicas without
    /// election state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub election: Option<crate::snapshot::ElectionStateSnapshot>,
}

fn default_engine_healthy() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteReplicaInfo {
    pub replica_id: ReplicaId,
    pub node_id: NodeId,
    #[serde(default)]
    pub reachable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaRole {
    Leader,
    Follower,
    Unknown,
}

/// Operational status of a replica (mirrors `crowdb-paxos-kv-server`'s reporting).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaState {
    #[default]
    Unknown,
    Initializing,
    Running,
    Draining,
    Failed,
    /// The node found the replica's journal damaged and does not run it.
    /// The replica answers no request until it is replaced.
    Damaged,
    /// The replica is joining the group: it does not vote yet and catches
    /// up with the members. No membership record names it.
    CatchingUp,
}

/// What kind of membership change a group undergoes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupChangeKind {
    AddReplica,
    ReplaceReplica,
    RemoveReplica,
}

/// Where a membership change stands: one of its steps, or how it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupChangeStep {
    Preparing,
    Removing,
    Joining,
    CatchingUp,
    Promoting,
    Done,
    Failed,
}

impl GroupChangeStep {
    /// Whether the change is still running.
    #[must_use]
    pub const fn in_progress(self) -> bool {
        !matches!(self, Self::Done | Self::Failed)
    }
}

impl From<ChangeStep> for GroupChangeStep {
    fn from(step: ChangeStep) -> Self {
        match step {
            ChangeStep::Preparing => Self::Preparing,
            ChangeStep::Removing => Self::Removing,
            ChangeStep::Joining => Self::Joining,
            ChangeStep::CatchingUp => Self::CatchingUp,
            ChangeStep::Promoting => Self::Promoting,
        }
    }
}

/// The membership change of a group that is in progress, or the last one
/// that ended. It is the operation Group 0 records for the group, which
/// every console reads alike. Group 0 records none for its own members:
/// that change is kept in the memory of the console that runs it, and a
/// restart of the console forgets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupChange {
    /// The number of the operation among those of its group. Absent for a
    /// change of Group 0 itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    pub state: GroupOperationState,
    pub kind: GroupChangeKind,
    /// The replica the change adds or, for a removal, removes. Absent
    /// until the id of a replica that is added has been taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_id: Option<ReplicaId>,
    /// `0` when the node is not known.
    pub node_id: NodeId,
    /// The damaged replica a replacement removes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_replica_id: Option<ReplicaId>,
    pub step: GroupChangeStep,
    /// What the step waits for, with the values last read.
    #[serde(default)]
    pub waiting: String,
    /// Why the change failed or stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub started_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_unix_ms: Option<u64>,
}

impl GroupChange {
    /// The change as the operation record of its group tells it. `node_of`
    /// tells the node of a member: a removal and a replacement that has
    /// not begun name their replica, not its node.
    ///
    /// `step` is the step the operation is in, `preparing` before its
    /// executor has reported one; an operation that succeeded is `done`,
    /// one that failed or was cancelled is `failed`.
    #[must_use]
    pub fn of_operation(operation: &GroupOperation, node_of: impl Fn(ReplicaId) -> Option<NodeId>) -> Self {
        // The member the operation takes out, and whether another replaces it.
        let (kind, leaves, replaced) = match operation.kind {
            GroupOperationKind::AddReplica { .. } => (GroupChangeKind::AddReplica, None, None),
            GroupOperationKind::RemoveReplica { replica_id, .. } => {
                (GroupChangeKind::RemoveReplica, Some(replica_id), None)
            }
            GroupOperationKind::ReplaceReplica { replica_id } => (
                GroupChangeKind::ReplaceReplica,
                Some(replica_id),
                Some(replica_id),
            ),
        };
        let step = match operation.state {
            GroupOperationState::Succeeded => GroupChangeStep::Done,
            GroupOperationState::Failed | GroupOperationState::Cancelled => GroupChangeStep::Failed,
            GroupOperationState::Submitted | GroupOperationState::Running | GroupOperationState::Stopped => {
                operation
                    .step
                    .map_or(GroupChangeStep::Preparing, GroupChangeStep::from)
            }
        };
        Self {
            id: Some(operation.id),
            state: operation.state,
            kind,
            replica_id: operation.replica_id,
            node_id: operation
                .node_id
                .or_else(|| leaves.and_then(node_of))
                .unwrap_or(0),
            replaced_replica_id: replaced,
            step,
            waiting: operation.waiting.clone(),
            error: operation.error.clone(),
            started_unix_ms: operation.submitted_unix_ms,
            finished_unix_ms: operation.finished_unix_ms,
        }
    }
}

/// Why a replica is [`ReplicaState::Damaged`], as its node reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaDamage {
    /// The damaged journal segments and what is wrong with each.
    pub reason: String,
    pub detected_unix_ms: u64,
}

// ── Logical (usage) view ────────────────────────────────────────────

/// Cluster-wide store. Aggregated by the monitor from every node that
/// hosts a `NodeStore` with this `store_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreView {
    pub store_id: StoreId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Every node observed hosting the store.
    pub nodes: Vec<NodeId>,
    pub groups: Vec<GroupSummary>,
}

/// Lightweight summary used by `StoreView::groups`. The full view is
/// `GroupView`, returned from `GET /api/stores/:s/groups/:g`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupSummary {
    pub group_id: GroupId,
    pub replica_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader: Option<ReplicaId>,
}

/// Cluster-wide Paxos group. Replicas are unified — no local / remote
/// split; each entry tagged with the hosting `node_id`.
///
/// The current leader is not a top-level field: each `ReplicaView`
/// already carries the hosting node's `role`, so consumers identify the
/// leader as `replicas.iter().find(|r| r.role == ReplicaRole::Leader)`.
/// This avoids the previous redundancy where `leader` and per-replica
/// roles could disagree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupView {
    pub store_id: StoreId,
    pub group_id: GroupId,
    pub replicas: Vec<ReplicaView>,
    /// Voting members named by Group 0, including members whose nodes are offline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voting_replica_ids: Option<Vec<ReplicaId>>,
    #[serde(default)]
    pub state: GroupHealth,
    /// Read-path state gauges from the leader node; `None` until the
    /// leader's read-registry handles are wired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_state: Option<crate::snapshot::ReadStateSnapshot>,
    /// Group-0 membership authority state, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership_state: Option<String>,
    /// The membership change of the group that is in progress, or the
    /// last one that ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<GroupChange>,
}

impl GroupView {
    /// Convenience accessor: the replica self-reporting `Leader` role,
    /// if any. Returns `None` when no replica reports as leader (the
    /// group is in the middle of an election or the monitor has not
    /// finished probing).
    #[must_use]
    pub fn leader(&self) -> Option<&ReplicaView> {
        self.replicas.iter().find(|r| r.role == ReplicaRole::Leader)
    }

    /// Convenience accessor: the leader's replica id, if any.
    #[must_use]
    pub fn leader_id(&self) -> Option<ReplicaId> {
        self.leader().map(|r| r.replica_id)
    }

    /// How many members would be out if `replica_id` left the group, when
    /// that is more than the group tolerates: `(out, members, tolerated)`.
    ///
    /// A group of `n` members tolerates `(n - 1) / 2` of them out. The
    /// replica that leaves counts as one, and so does every other member
    /// that is not observed running on a healthy engine. A replica that is
    /// joining is no member.
    #[must_use]
    pub fn loss_beyond_tolerance(&self, replica_id: ReplicaId) -> Option<(usize, usize, usize)> {
        let members: Vec<&ReplicaView> = self
            .replicas
            .iter()
            .filter(|replica| replica.state != ReplicaState::CatchingUp)
            .collect();
        let tolerated = members.len().saturating_sub(1) / 2;
        let out = 1 + members
            .iter()
            .filter(|replica| {
                replica.replica_id != replica_id
                    && !(replica.state == ReplicaState::Running && replica.engine_healthy)
            })
            .count();
        (out > tolerated).then_some((out, members.len(), tolerated))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupHealth {
    /// All replicas observed `Up`.
    Healthy,
    /// At least one replica unreachable but quorum is intact.
    Degraded,
    /// Quorum cannot be formed from currently-reachable replicas.
    Unavailable,
    /// Monitor has not finished probing.
    #[default]
    Unknown,
}

/// One replica as seen from the logical tree. The `node_id` makes the
/// physical projection explicit without forcing the caller to round-trip
/// through `/api/nodes/:n/stores/...`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaView {
    pub replica_id: ReplicaId,
    pub node_id: NodeId,
    pub role: ReplicaRole,
    pub state: ReplicaState,
    /// See [`LocalReplicaInfo::engine_healthy`]; forwarded verbatim by
    /// [`crate::monitor::Monitor::resolve_group`].
    #[serde(default = "default_engine_healthy")]
    pub engine_healthy: bool,
    /// See [`LocalReplicaInfo::crowtree_stats`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crowtree_stats: Option<CrowdbTreeStatsSnapshot>,
    /// See [`LocalReplicaInfo::election`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub election: Option<crate::snapshot::ElectionStateSnapshot>,
    /// Present when `state` is [`ReplicaState::Damaged`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub damage: Option<ReplicaDamage>,
    /// For a replica that is [`ReplicaState::CatchingUp`]: the slot it has
    /// applied and the slot the leader has applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catch_up_target: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssh_creds_serde_roundtrip() {
        let c = SshCreds::KeyDefault { user: "alice".into() };
        let s = serde_json::to_string(&c).unwrap();
        assert!(s.contains("\"kind\":\"key_default\""));
        let back: SshCreds = serde_json::from_str(&s).unwrap();
        assert_eq!(back, c);
    }

    #[test]
    fn proc_state_default_is_unknown() {
        assert_eq!(ProcState::default(), ProcState::Unknown);
    }

    #[test]
    fn node_health_default_is_unknown() {
        assert_eq!(NodeHealth::default(), NodeHealth::Unknown);
    }

    #[test]
    fn group_view_serializes_logical_fields() {
        let v = GroupView {
            store_id: 1,
            group_id: 2,
            replicas: vec![ReplicaView {
                replica_id: 10,
                node_id: 1,
                role: ReplicaRole::Leader,
                state: ReplicaState::Running,
                engine_healthy: true,
                crowtree_stats: None,
                election: None,
                damage: None,
                applied: None,
                catch_up_target: None,
            }],
            state: GroupHealth::Healthy,
            read_state: None,
            voting_replica_ids: None,
            membership_epoch: None,
            membership_state: None,
            change: None,
        };
        let s = serde_json::to_string(&v).unwrap();
        assert!(s.contains("\"node_id\":1"));
        assert!(s.contains("\"role\":\"leader\""));
        assert_eq!(v.leader_id(), Some(10));
    }
}
