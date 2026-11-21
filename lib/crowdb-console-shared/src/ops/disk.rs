// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Disk admission and lifecycle, as the Web console and the CLI call them.
//!
//! A disk becomes a member of Group 0 only by admission: the monitor of
//! its node verifies the medium and writes the records. The functions
//! here check the input, read Group 0, assemble the request and ask that
//! monitor; Offline, Remove, Re-add and Online write Group 0 through
//! [`HardwareClient`]. A caller parses its input, brings its SSH
//! credentials and presents the result: the same input gives the same
//! request and the same refusal from either caller.

pub mod candidates;
pub mod device;
pub mod file;
pub mod lifecycle;

use crowdb_paxos_kv_client::{Error as AuthorityError, HardwareClient};
use crowdb_protocol::common::DiskId;
use crowdb_protocol::key::DiskKey;
use crowdb_protocol::mgmt::node::NodeControl;
use crowdb_protocol::DiskIdExt;
use serde::de::DeserializeOwned;

use crate::config::NodeEntry;
use crate::deployment::admission::{remote_control_classified, ControlFailure};
use crate::deployment::registry::{self, NodeRecord};

/// The allocation unit of every disk admitted here.
pub const UNIT_SIZE_BYTES: u32 = 1024 * 1024;

/// Why a disk operation did not complete. A caller tells the kinds apart:
/// what it may retry, and with what, differs between them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DiskError {
    /// The input is not valid. Nothing was asked of the cluster.
    #[error("{0}")]
    Invalid(String),
    /// Group 0 names no such node or disk.
    #[error("{0}")]
    NotFound(String),
    /// The authority refused for the reason given: the state or the input
    /// changed, the medium does not qualify, the node has no confirmed
    /// admission, or its monitor refused the command.
    #[error("{0}")]
    Refused(String),
    /// Group 0 or the binding of the node is not available yet.
    #[error("{0}")]
    NotReady(String),
    /// The outcome is not known: the node or Group 0 was not reached, or
    /// its reply was lost. The caller reads the authority again before it
    /// retries with the same operation or the same revision.
    #[error("{0}")]
    Unconfirmed(String),
}

pub type DiskResult<T> = std::result::Result<T, DiskError>;

fn invalid(reason: impl Into<String>) -> DiskError {
    DiskError::Invalid(reason.into())
}

fn refused(reason: impl Into<String>) -> DiskError {
    DiskError::Refused(reason.into())
}

fn unconfirmed(reason: impl std::fmt::Display) -> DiskError {
    DiskError::Unconfirmed(reason.to_string())
}

/// What Group 0 answered to a read or a conditional write: a reason it
/// gave is a refusal, anything else leaves the outcome open.
fn authority(error: AuthorityError) -> DiskError {
    match error {
        AuthorityError::Server(reason) => DiskError::Refused(reason),
        other => DiskError::Unconfirmed(format!(
            "Storage outcome is unconfirmed: {other}; refresh authority before retrying the same disk revision"
        )),
    }
}

/// The SSH credentials of the caller. They are used for the one operation
/// and are neither written to Group 0 nor logged.
#[derive(Clone, Default)]
pub struct Credentials {
    /// Path of a private key.
    pub key: Option<String>,
    pub password: Option<String>,
}

/// What a caller brings to an operation that asks the monitor of a node.
#[derive(Clone)]
pub struct DiskAccess {
    pub hardware: HardwareClient,
    /// The cluster the caller has confirmed. A node of another cluster is
    /// not asked.
    pub cluster_id: String,
    pub credentials: Credentials,
}

/// The node an operation acts on: where Group 0 places it, its confirmed
/// admission, and how its monitor is reached.
pub struct Target {
    node: NodeEntry,
    owner: NodeRecord,
    cluster_id: String,
}

impl Target {
    #[must_use]
    pub fn node_id(&self) -> u64 {
        self.node.id
    }

    #[must_use]
    pub fn rack_id(&self) -> u64 {
        self.node.rack_id
    }

    /// Send `command` to the monitor of the node and read its answer.
    async fn ask<T: DeserializeOwned>(&self, command: &NodeControl) -> DiskResult<T> {
        let value =
            remote_control_classified(&self.node, command)
                .await
                .map_err(|failure| match failure {
                    ControlFailure::Rejected(message) => {
                        let message = message.trim();
                        refused(message.strip_prefix("Error: ").unwrap_or(message))
                    }
                    ControlFailure::Waiting(reason) => DiskError::NotReady(reason),
                    // Also credentials that do not open a session: the node
                    // was not asked.
                    ControlFailure::Unreached(error) => unconfirmed(error),
                })?;
        serde_json::from_value(value).map_err(unconfirmed)
    }
}

/// The rack Group 0 places `node_id` in, with the node's record. A node
/// has one location.
///
/// # Errors
/// [`DiskError::NotFound`] for a node Group 0 does not name,
/// [`DiskError::Refused`] for one it names twice.
pub async fn node_location(
    hardware: &HardwareClient,
    node_id: u64,
) -> DiskResult<(u64, crowdb_protocol::common::NodeValue)> {
    let nodes = hardware.list_nodes().await.map_err(unconfirmed)?;
    let mut locations = nodes.into_iter().filter(|(_, id, _)| *id == node_id);
    let (rack_id, _, value) = locations
        .next()
        .ok_or_else(|| DiskError::NotFound("Node not found".into()))?;
    if locations.next().is_some() {
        return Err(refused("Node identity has multiple hardware locations"));
    }
    Ok((rack_id, value))
}

/// Resolve the node an operation asks: its one location and its SSH
/// address from the node record of Group 0, and its confirmed admission
/// in the cluster the caller named.
///
/// # Errors
/// [`DiskError::Refused`] when the node has no confirmed admission in
/// that cluster, [`DiskError::NotReady`] when Group 0 holds no registry.
pub async fn target(access: &DiskAccess, node_id: u64) -> DiskResult<Target> {
    let (rack_id, value) = node_location(&access.hardware, node_id).await?;
    let kv = access.hardware.shared_kv();
    let registry = registry::read(kv.as_ref())
        .await
        .map_err(unconfirmed)?
        .ok_or_else(|| DiskError::NotReady("Confirmed node registry unavailable".into()))?
        .0;
    if registry.cluster_id != access.cluster_id {
        return Err(refused("Confirmed node registry belongs to another cluster"));
    }
    let owner = registry
        .nodes
        .into_iter()
        .find(|node| node.node_id == node_id && node.rack_id == rack_id && node.confirmed && !node.cancelled)
        .ok_or_else(|| refused("Confirmed target node identity unavailable"))?;
    Ok(Target {
        node: NodeEntry {
            id: node_id,
            rack_id,
            host: value.management_host,
            ssh_port: value.ssh_port,
            ssh_user: value.ssh_user,
            ssh_credential_ref: None,
            ssh_key: access.credentials.key.clone(),
            ssh_password: access.credentials.password.clone(),
        },
        owner,
        cluster_id: access.cluster_id.clone(),
    })
}

/// The identity of an operation: a canonical UUID that is not nil.
///
/// # Errors
/// [`DiskError::Invalid`] for anything else.
pub fn operation_id(id: &str) -> DiskResult<uuid::Uuid> {
    let parsed = uuid::Uuid::parse_str(id).map_err(|_| invalid("Operation ID must be a canonical UUID"))?;
    if parsed.is_nil() || parsed.to_string() != id {
        return Err(invalid("Operation ID must be a canonical non-nil UUID"));
    }
    Ok(parsed)
}

/// A disk id in its canonical display form.
///
/// # Errors
/// [`DiskError::Invalid`] for anything else.
pub fn disk_id(disk: &str) -> DiskResult<DiskId> {
    let parsed = DiskId::from_display_string(disk).map_err(invalid)?;
    if parsed.to_display_string() != disk {
        return Err(invalid("Disk identity must use canonical display format"));
    }
    Ok(parsed)
}

/// The key of `disk` in `group` on `node_id`, at the node's one location.
///
/// # Errors
/// As [`disk_id`] and [`node_location`].
pub async fn disk_key(
    hardware: &HardwareClient,
    node_id: u64,
    group: u64,
    disk: &str,
) -> DiskResult<DiskKey> {
    let disk_id = disk_id(disk)?;
    let (rack_id, _) = node_location(hardware, node_id).await?;
    Ok(DiskKey {
        rack_id,
        node_id,
        disk_group_id: group,
        disk_id,
    })
}

/// The key of `disk` as Group 0 reserved its id: the node and the disk
/// group it was admitted to, also after it was removed.
///
/// # Errors
/// [`DiskError::NotFound`] for an id no admission reserved.
pub async fn disk_key_of(hardware: &HardwareClient, disk: &str) -> DiskResult<DiskKey> {
    let disk_id = disk_id(disk)?;
    hardware
        .disk_location(&disk_id)
        .await
        .map_err(authority)?
        .ok_or_else(|| DiskError::NotFound(format!("Disk {disk} not found")))
}

/// A disk revision as a caller gives it: a positive canonical decimal.
///
/// # Errors
/// [`DiskError::Invalid`] for anything else.
pub fn revision(expected: &str) -> DiskResult<u64> {
    let revision = expected
        .parse::<u64>()
        .map_err(|_| invalid("Disk revision must be a decimal string"))?;
    if revision == 0 || revision.to_string() != expected {
        return Err(invalid(
            "Disk revision must be a positive canonical decimal string",
        ));
    }
    Ok(revision)
}
