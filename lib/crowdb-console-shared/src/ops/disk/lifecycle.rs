// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Offline, Remove, Re-add and Online of a disk at the revision the
//! caller saw. Remove moves no data and deletes no medium: the backing
//! record and the allocation metadata stay.

use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::{
    common::HwStatus,
    disk_storage::{DiskOnlineRecord, DiskOnlineState, DiskRemovalRecord, DiskStorageRecord},
    key::DiskKey,
    mgmt::node::{
        storage::{CheckRetainedDisk, RetainedDiskCondition, RetainedMedium},
        NodeControl,
    },
    DiskIdExt,
};
use serde::Serialize;

use super::{authority, invalid, refused, target, unconfirmed, DiskAccess, DiskError, DiskResult};

/// The state of a disk under one revision of its record.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DiskLifecycle {
    pub version: u32,
    pub disk_id: String,
    pub removed: bool,
    pub offline: bool,
    /// The revision the next operation names. A removed disk has none.
    pub disk_revision: Option<String>,
    /// What still keeps the disk from being removed.
    pub remove_conditions: Vec<String>,
    /// The operation that took the disk Offline or removed it.
    pub operation_id: Option<String>,
    pub removed_from_revision: Option<String>,
    pub rejoin_operation_id: Option<String>,
    pub rejoin_source_removal_operation_id: Option<String>,
    pub online: Option<OnlineOperation>,
}

/// A removal that is committed.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Removal {
    /// Names the removal when the disk is added again.
    pub operation_id: String,
    pub disk_id: String,
    pub removed: bool,
    pub offline_revision: String,
}

impl From<DiskRemovalRecord> for Removal {
    fn from(record: DiskRemovalRecord) -> Self {
        Self {
            operation_id: record.operation_id,
            disk_id: record.disk.disk_id.to_display_string(),
            removed: true,
            offline_revision: record.offline_revision.to_string(),
        }
    }
}

/// A request to bring a disk Online, which the owner of its disk group
/// carries out.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OnlineOperation {
    pub operation_id: String,
    pub offline_revision: String,
    pub state: DiskOnlineState,
    pub error: Option<String>,
}

impl From<DiskOnlineRecord> for OnlineOperation {
    fn from(record: DiskOnlineRecord) -> Self {
        Self {
            operation_id: record.operation_id,
            offline_revision: record.offline_revision.to_string(),
            state: record.state,
            error: record.error,
        }
    }
}

/// A removed disk that is a member again, Offline.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Readded {
    pub operation_id: String,
    pub source_removal_operation_id: String,
    pub state: DiskLifecycle,
}

/// The state of the disk under one revision. A revision that changes
/// while it is read is read again, three times at most.
///
/// # Errors
/// [`DiskError::Refused`] when the revision keeps changing, the disk has
/// no backing record, or its records do not agree.
pub async fn observe(hardware: &HardwareClient, key: &DiskKey) -> DiskResult<DiskLifecycle> {
    for _ in 0..3 {
        if let Some(observed) = observe_once(hardware, key).await? {
            return Ok(observed);
        }
    }
    Err(refused(
        "Disk revision changed during lifecycle observation; refresh",
    ))
}

async fn observe_once(hardware: &HardwareClient, key: &DiskKey) -> DiskResult<Option<DiskLifecycle>> {
    let backing = hardware
        .disk_storage(key)
        .await
        .map_err(authority)?
        .ok_or_else(|| {
            refused("Legacy disk backing is unknown; retained identity is required for this lifecycle")
        })?;
    if backing.removed {
        let receipt = hardware
            .disk_removal_receipt(key)
            .await
            .map_err(authority)?
            .ok_or_else(|| refused("Removed disk has no committed operation receipt"))?;
        if receipt.disk != backing {
            return Err(refused("Removed backing differs from the operation receipt"));
        }
        return Ok(Some(DiskLifecycle {
            version: 1,
            disk_id: key.disk_id.to_display_string(),
            removed: true,
            offline: true,
            disk_revision: None,
            remove_conditions: Vec::new(),
            operation_id: Some(receipt.operation_id),
            removed_from_revision: Some(receipt.offline_revision.to_string()),
            rejoin_operation_id: None,
            rejoin_source_removal_operation_id: None,
            online: None,
        }));
    }
    let readiness = hardware.disk_removal_readiness(key).await.map_err(authority)?;
    let current = hardware
        .get_disk_with_revision(key)
        .await
        .map_err(authority)?
        .ok_or_else(|| refused("Disk membership changed during observation"))?;
    if current.1 != readiness.disk_revision {
        return Ok(None);
    }
    let rejoin = hardware
        .disk_rejoin_receipt(key)
        .await
        .map_err(authority)?
        .filter(|receipt| receipt.restored() == backing);
    let online = hardware
        .disk_online_operation(key)
        .await
        .map_err(authority)?
        .filter(|operation| {
            operation.disk == backing
                && (operation.offline_revision == current.1
                    || (current.0.status == HwStatus::Up as i32
                        && operation.state == DiskOnlineState::Complete))
        });
    if hardware
        .get_disk_with_revision(key)
        .await
        .map_err(authority)?
        .map(|(_, revision)| revision)
        != Some(current.1)
    {
        return Ok(None);
    }
    let offline = current.0.status == HwStatus::Offline as i32;
    Ok(Some(DiskLifecycle {
        version: 1,
        disk_id: key.disk_id.to_display_string(),
        removed: false,
        offline,
        disk_revision: Some(current.1.to_string()),
        remove_conditions: readiness.conditions,
        operation_id: offline.then(|| offline_operation(key, current.1)),
        removed_from_revision: None,
        rejoin_operation_id: rejoin.as_ref().map(|receipt| receipt.operation_id.clone()),
        rejoin_source_removal_operation_id: rejoin.map(|receipt| receipt.source.operation_id),
        online: online.map(Into::into),
    }))
}

fn offline_operation(key: &DiskKey, revision: u64) -> String {
    format!("offline/{}/{revision}", key.disk_id.to_display_string())
}

/// Take the disk Offline at the revision `expected`. What returns names
/// the committed revision and what still keeps the disk from removal.
///
/// # Errors
/// [`DiskError::Refused`] when Group 0 holds another revision; nothing
/// changed then.
pub async fn offline(hardware: &HardwareClient, key: &DiskKey, expected: u64) -> DiskResult<DiskLifecycle> {
    let committed = hardware
        .offline_disk_storage(key, expected)
        .await
        .map_err(authority)?;
    let conditions = match hardware.disk_removal_readiness(key).await {
        Ok(readiness) if readiness.disk_revision == committed => readiness.conditions,
        Ok(_) => vec!["Offline committed; membership changed afterwards. Refresh authority.".into()],
        Err(error) => vec![format!(
            "Offline committed; exclusion observations unavailable: {error}"
        )],
    };
    Ok(DiskLifecycle {
        version: 1,
        disk_id: key.disk_id.to_display_string(),
        removed: false,
        offline: true,
        disk_revision: Some(committed.to_string()),
        remove_conditions: conditions,
        operation_id: Some(offline_operation(key, committed)),
        removed_from_revision: None,
        rejoin_operation_id: None,
        rejoin_source_removal_operation_id: None,
        online: None,
    })
}

/// Remove the Offline disk at the revision `expected`. The medium, the
/// backing record and the allocation metadata stay.
///
/// # Errors
/// [`DiskError::Refused`] when Group 0 holds another revision or the disk
/// may not be removed yet; nothing changed then.
pub async fn remove(hardware: &HardwareClient, key: &DiskKey, expected: u64) -> DiskResult<Removal> {
    hardware
        .remove_disk_storage(key, expected)
        .await
        .map(Into::into)
        .map_err(authority)
}

/// Ask for the Offline disk at the revision `expected` to come Online. A
/// request for that revision that has not failed is returned as it is;
/// otherwise the monitor of the node checks the original medium first.
/// What returns is the accepted request: the owner of the disk group
/// verifies the disk, which stays Offline when that fails.
///
/// # Errors
/// What Group 0 or the monitor refuses, and a medium that is not the one
/// the disk was admitted with; the membership is unchanged then.
pub async fn online(access: &DiskAccess, key: &DiskKey, expected: u64) -> DiskResult<OnlineOperation> {
    let hardware = &access.hardware;
    if let Some(operation) = hardware.disk_online_operation(key).await.map_err(unconfirmed)? {
        if operation.offline_revision == expected && operation.state != DiskOnlineState::Failed {
            return hardware
                .request_disk_online(key, expected)
                .await
                .map(Into::into)
                .map_err(|error| refused(error.to_string()));
        }
    }
    let backing = hardware
        .disk_storage(key)
        .await
        .map_err(unconfirmed)?
        .filter(|record| !record.removed)
        .ok_or_else(|| refused("Online requires registered retained backing"))?;
    let condition = RetainedDiskCondition::Offline {
        revision: expected.to_string(),
    };
    verify_medium(access, key, &backing, condition).await?;
    hardware
        .request_disk_online(key, expected)
        .await
        .map(Into::into)
        .map_err(|error| match error {
            crowdb_paxos_kv_client::Error::Server(reason) => refused(reason),
            other => unconfirmed(format!(
                "Online request outcome is unconfirmed: {other}; inspect the same disk revision before retrying"
            )),
        })
}

/// Add the removed disk again, as the removal `removal_operation_id`
/// left it: the monitor of the node checks the original medium, and the
/// disk returns Offline with its node, disk group, id and allocation
/// metadata.
///
/// # Errors
/// [`DiskError::Refused`] when the removal is not that operation or the
/// medium is not the original one; the membership is unchanged then.
pub async fn readd(access: &DiskAccess, key: &DiskKey, removal_operation_id: &str) -> DiskResult<Readded> {
    removal_operation(removal_operation_id)?;
    let hardware = &access.hardware;
    let backing = hardware
        .disk_storage(key)
        .await
        .map_err(unconfirmed)?
        .ok_or_else(|| refused("Retained backing is unavailable"))?;
    let receipt = hardware
        .disk_removal_receipt(key)
        .await
        .map_err(unconfirmed)?
        .filter(|receipt| receipt.operation_id == removal_operation_id)
        .ok_or_else(|| refused("The removal operation changed; inspect the current candidate"))?;
    let condition = RetainedDiskCondition::Removed {
        operation_id: removal_operation_id.to_owned(),
    };
    verify_medium(access, key, &backing, condition).await?;
    let outcome = hardware
        .rejoin_disk_storage(key, &receipt.operation_id)
        .await
        .map_err(|error| match error {
            crowdb_paxos_kv_client::Error::Server(reason) => refused(reason),
            other => unconfirmed(format!(
                "Rejoin outcome is unconfirmed: {other}; refresh the same candidate before retrying"
            )),
        })?;
    let state = observe(hardware, key).await?;
    Ok(Readded {
        operation_id: outcome.operation_id,
        source_removal_operation_id: receipt.operation_id,
        state,
    })
}

/// The identity of a removal as a caller names it.
///
/// # Errors
/// [`DiskError::Invalid`] for an empty or overlong identity.
pub fn removal_operation(id: &str) -> DiskResult<()> {
    if id.is_empty() || id.len() > 128 {
        return Err(invalid("A retained removal operation identity is required"));
    }
    Ok(())
}

/// Have the monitor of the disk's node check that the medium there is the
/// one the disk was admitted with: its backend, identity and capacity.
async fn verify_medium(
    access: &DiskAccess,
    key: &DiskKey,
    backing: &DiskStorageRecord,
    condition: RetainedDiskCondition,
) -> DiskResult<()> {
    let target = target(access, key.node_id).await?;
    let request = CheckRetainedDisk {
        version: 1,
        cluster_id: access.cluster_id.clone(),
        rack_id: key.rack_id,
        node_id: key.node_id,
        disk_group_id: key.disk_group_id,
        disk_id: key.disk_id.to_display_string(),
        condition,
    };
    let failed =
        |reason: String| format!("Original medium check failed: {reason}; disk membership was not changed");
    let medium: RetainedMedium = target
        .ask(&NodeControl::CheckRetainedDisk { request })
        .await
        .map_err(|error| match error {
            DiskError::Refused(reason) => DiskError::Refused(failed(reason)),
            DiskError::NotReady(reason) => DiskError::NotReady(failed(reason)),
            DiskError::Invalid(reason) | DiskError::NotFound(reason) | DiskError::Unconfirmed(reason) => {
                DiskError::Unconfirmed(failed(reason))
            }
        })?;
    if medium.version != 1
        || medium.disk_id != key.disk_id.to_display_string()
        || medium.backend != backing.backend
        || medium.backing_identity != backing.backing_identity
        || Some(medium.capacity_bytes) != backing.physical_capacity_bytes()
    {
        return Err(refused(
            "Original medium could not be verified; disk membership was not changed",
        ));
    }
    Ok(())
}
