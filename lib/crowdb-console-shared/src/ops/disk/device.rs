// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Add a disk from a device the monitor of the node has discovered: a
//! block device, or a file the host supplies.

use crowdb_protocol::{
    common::{DiskId, HwStatus},
    disk_storage::{DiskStorageRecord, PhysicalBacking},
    diskdb::rpc::DiskValue,
    mgmt::node::{
        setup::SetupMedium,
        storage::{
            DiskBackend, DiskInventory, DiskObservation, PrepareSuppliedDisk, SuppliedPreparation,
            SuppliedPreparationPage, SuppliedPreparationPhase,
        },
        NodeControl,
    },
    DiskIdExt,
};
use serde::{Deserialize, Serialize};

use super::{
    authority, invalid, operation_id, refused, target, unconfirmed, DiskAccess, DiskResult, Target,
    UNIT_SIZE_BYTES,
};
use crate::deployment::registry::NodeRecord;

/// The most operations of one page.
pub const PAGE_LIMIT: u32 = 16;

const ZONE_UNIT_BYTES: u64 = 64 * 1024 * 1024;
const LARGEST_ZONE_BYTES: u64 = 32 * 1024 * 1024 * 1024;

/// A discovered device to add, as the caller reviewed it.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuppliedDevice {
    /// The identity of the operation, a UUID the caller made. The id of
    /// the disk is taken from it.
    pub operation_id: String,
    pub disk_group_id: u64,
    pub medium: SetupMedium,
}

impl SuppliedDevice {
    /// Check what needs no authority: the identity of the operation, the
    /// consent to initialize the medium, and its reviewed resource.
    ///
    /// # Errors
    /// [`super::DiskError::Invalid`] when one of them is missing.
    pub fn reviewed(&self) -> DiskResult<uuid::Uuid> {
        let operation = operation_id(&self.operation_id)?;
        if !self.medium.initialize || self.medium.resource_identity.is_none() {
            return Err(invalid(
                "Join requires explicit initialization consent and reviewed resource identity",
            ));
        }
        Ok(operation)
    }

    /// The request of an operation of this identity that the monitor
    /// accepted before. It is submitted again as it was accepted: its
    /// cluster, node, disk group and medium are those of this input.
    ///
    /// # Errors
    /// [`super::DiskError::Refused`] when one of them differs: an accepted
    /// operation keeps its placement and its medium.
    pub fn accepted_before(
        &self,
        previous: &SuppliedPreparation,
        cluster_id: &str,
        node_id: u64,
    ) -> DiskResult<PrepareSuppliedDisk> {
        let accepted = DeviceOperation::of(previous)?;
        if previous.request.cluster_id != cluster_id
            || accepted.node_id != node_id
            || accepted.disk_group_id != self.disk_group_id
            || accepted.medium != self.medium
        {
            return Err(refused(
                "Accepted candidate operation inputs changed; retain its original placement and medium",
            ));
        }
        Ok(previous.request.clone())
    }

    /// The request the monitor gets for the device as `observed`, with
    /// the record of the disk it becomes. No I/O. The zone is the capacity
    /// or 32 GiB, the smaller, rounded down to 64 MiB; what the zones do
    /// not cover stays unused.
    ///
    /// # Errors
    /// [`super::DiskError::Invalid`] for a capacity that holds no zone or
    /// a record that does not validate.
    pub fn request(
        &self,
        cluster_id: &str,
        owner: &NodeRecord,
        observed: &DiskObservation,
    ) -> DiskResult<PrepareSuppliedDisk> {
        let operation = self.reviewed()?;
        let medium = &self.medium;
        let unit = u64::from(UNIT_SIZE_BYTES);
        let zone = (medium.capacity_bytes.min(LARGEST_ZONE_BYTES) / ZONE_UNIT_BYTES) * ZONE_UNIT_BYTES;
        if zone == 0 || medium.capacity_bytes > (1_u64 << 53) - 1 {
            return Err(invalid("Unsupported supplied capacity"));
        }
        let zones = medium.capacity_bytes / zone;
        let (high, low) = operation.as_u64_pair();
        let request = PrepareSuppliedDisk {
            cluster_id: cluster_id.to_owned(),
            initialize: medium.initialize,
            record: DiskStorageRecord {
                version: 2,
                operation_id: self.operation_id.clone(),
                rack_id: owner.rack_id,
                node_id: owner.node_id,
                disk_group_id: self.disk_group_id,
                disk_id: DiskId { high, low },
                backend: medium.backend,
                backing_identity: medium.backing_identity.clone(),
                media_type: medium.media_type,
                sparse: medium.backend == DiskBackend::File
                    && observed
                        .allocated_bytes
                        .is_some_and(|bytes| bytes < medium.capacity_bytes),
                removed: false,
                physical_backing: Some(PhysicalBacking {
                    physical_host_id: owner.physical_host_id.clone(),
                    resource_identity: medium
                        .resource_identity
                        .clone()
                        .ok_or_else(|| invalid("Missing resource identity"))?,
                    capacity_bytes: medium.capacity_bytes,
                }),
                geometry: DiskValue {
                    disk_type: medium.media_type.unwrap_or_default(),
                    capacity_units: (zone / unit) * zones,
                    zone_size_units: zone / unit,
                    unit_size_bytes: UNIT_SIZE_BYTES,
                    zone_count: u32::try_from(zones).map_err(|error| invalid(error.to_string()))?,
                    status: HwStatus::Init as i32,
                    device_path: medium.path.clone(),
                },
            },
        };
        request.validate().map_err(invalid)?;
        Ok(request)
    }
}

/// The observation of `inventory` that is the medium the caller reviewed:
/// supplied, without an error, and equal in path, backend, identities and
/// capacity.
#[must_use]
pub fn observed<'a>(inventory: &'a DiskInventory, medium: &SetupMedium) -> Option<&'a DiskObservation> {
    inventory.disks.iter().find(|disk| {
        disk.path == medium.path
            && disk.supplied
            && disk.error.is_none()
            && disk.backend == Some(medium.backend)
            && disk.backing_identity.as_ref() == Some(&medium.backing_identity)
            && disk.resource_identity == medium.resource_identity
            && disk.capacity_bytes == Some(medium.capacity_bytes)
    })
}

/// The medium at `path` on `node_id` as its monitor observes it now, for a
/// caller that reviewed it by its path and its `resource` identity. The
/// caller consents to its initialization.
///
/// # Errors
/// [`super::DiskError::Refused`] when the monitor observes no such
/// supplied device, one that does not qualify, or another resource.
pub async fn reviewed_medium(
    access: &DiskAccess,
    node_id: u64,
    path: &str,
    resource: &str,
    media_type: Option<i32>,
) -> DiskResult<SetupMedium> {
    let target = target(access, node_id).await?;
    let inventory: DiskInventory = target.ask(&NodeControl::DiskInventory).await?;
    let observed = inventory
        .disks
        .iter()
        .find(|disk| disk.path == path)
        .ok_or_else(|| {
            refused(format!(
                "The monitor of node {node_id} observes no device at {path}"
            ))
        })?;
    if let Some(error) = &observed.error {
        return Err(refused(format!("Device {path} does not qualify: {error}")));
    }
    let (Some(backend), Some(backing_identity), Some(capacity_bytes), true) = (
        observed.backend,
        observed.backing_identity.clone(),
        observed.capacity_bytes,
        observed.supplied,
    ) else {
        return Err(refused(format!(
            "Device {path} is no supplied medium with a known identity and capacity"
        )));
    };
    if observed.resource_identity.as_deref() != Some(resource) {
        return Err(refused(format!(
            "Resource identity of {path} differs from the monitor's observation; list the candidates again"
        )));
    }
    Ok(SetupMedium {
        path: path.to_owned(),
        backend,
        backing_identity,
        resource_identity: Some(resource.to_owned()),
        capacity_bytes,
        media_type,
        initialize: true,
    })
}

/// An operation that adds a discovered device, as its monitor holds it.
/// The words of the disk id are text: a JSON number does not hold them.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DeviceOperation {
    pub operation_id: String,
    pub node_id: u64,
    pub disk_group_id: u64,
    pub disk_id: String,
    pub medium: SetupMedium,
    pub phase: SuppliedPreparationPhase,
    pub verified_bytes: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DeviceOperationPage {
    pub items: Vec<DeviceOperation>,
    pub next: Option<String>,
}

impl DeviceOperation {
    fn of(state: &SuppliedPreparation) -> DiskResult<Self> {
        state.request.validate().map_err(unconfirmed)?;
        let record = &state.request.record;
        let physical = record
            .physical_backing
            .as_ref()
            .ok_or_else(|| unconfirmed("Supplied backing receipt missing"))?;
        Ok(Self {
            operation_id: record.operation_id.clone(),
            node_id: record.node_id,
            disk_group_id: record.disk_group_id,
            disk_id: record.disk_id.to_display_string(),
            medium: SetupMedium {
                path: record.geometry.device_path.clone(),
                backend: record.backend,
                backing_identity: record.backing_identity.clone(),
                resource_identity: Some(physical.resource_identity.clone()),
                capacity_bytes: physical.capacity_bytes,
                media_type: record.media_type,
                initialize: state.request.initialize,
            },
            phase: state.phase,
            verified_bytes: state.verified_bytes,
            error: state.error.clone(),
        })
    }
}

/// Submit `device` to the monitor of `node_id`. An operation the monitor
/// accepted before is submitted as it was accepted, when the input is the
/// same; a new one is checked against Group 0 and against what the
/// monitor observes now. What returns is the operation as the monitor
/// durably accepted it.
///
/// # Errors
/// What the input, the target, Group 0 or the monitor refuses, and a
/// medium that changed since the caller reviewed it.
pub async fn add(access: &DiskAccess, node_id: u64, device: &SuppliedDevice) -> DiskResult<DeviceOperation> {
    device.reviewed()?;
    let target = target(access, node_id).await?;
    let previous: Option<SuppliedPreparation> = target
        .ask(&NodeControl::SuppliedDiskPreparation {
            operation_id: device.operation_id.clone(),
        })
        .await?;
    let request = match previous {
        Some(previous) => device.accepted_before(&previous, &access.cluster_id, node_id)?,
        None => prepare(access, &target, device).await?,
    };
    let accepted: SuppliedPreparation = target
        .ask(&NodeControl::PrepareSuppliedDisk {
            request: request.clone(),
        })
        .await?;
    if accepted.request != request {
        return Err(unconfirmed(
            "Target returned a different accepted candidate intent",
        ));
    }
    DeviceOperation::of(&accepted)
}

/// Check a device that is new to the monitor and assemble its request.
async fn prepare(
    access: &DiskAccess,
    target: &Target,
    device: &SuppliedDevice,
) -> DiskResult<PrepareSuppliedDisk> {
    let (rack, node) = (target.rack_id(), target.node_id());
    access
        .hardware
        .validate_disk_group_storage(
            rack,
            node,
            device.disk_group_id,
            device.medium.media_type,
            UNIT_SIZE_BYTES,
        )
        .await
        .map_err(authority)?;
    let placement = access
        .hardware
        .get_bind(rack, node, device.disk_group_id)
        .await
        .map_err(unconfirmed)?;
    if !placement.is_some_and(|binding| binding.group_id != 0) {
        return Err(refused("Select a DiskGroup bound to an ordinary metadata group"));
    }
    let inventory: DiskInventory = target.ask(&NodeControl::DiskInventory).await?;
    let observed = observed(&inventory, &device.medium).ok_or_else(|| {
        refused("Reviewed supplied medium changed or is ineligible; refresh and review again")
    })?;
    device.request(&target.cluster_id, &target.owner, observed)
}

/// The operation `id` on `node_id`, or `None` when its monitor holds none.
///
/// # Errors
/// What the input, the target or the monitor refuses.
pub async fn status(access: &DiskAccess, node_id: u64, id: &str) -> DiskResult<Option<DeviceOperation>> {
    operation_id(id)?;
    let target = target(access, node_id).await?;
    let current: Option<SuppliedPreparation> = target
        .ask(&NodeControl::SuppliedDiskPreparation {
            operation_id: id.to_owned(),
        })
        .await?;
    if current
        .as_ref()
        .is_some_and(|item| item.request.record.node_id != node_id || item.request.record.operation_id != id)
    {
        return Err(unconfirmed("Target returned another candidate operation"));
    }
    current.as_ref().map(DeviceOperation::of).transpose()
}

/// Check the cursor and the size of a page of operations.
///
/// # Errors
/// [`super::DiskError::Invalid`] for a limit outside `1..=16` or a cursor
/// that is no operation identity.
pub fn page_request(after: Option<&str>, limit: u32) -> DiskResult<()> {
    if limit == 0 || limit > PAGE_LIMIT {
        return Err(invalid("Candidate operation page limit must be 1..16"));
    }
    if let Some(after) = after {
        operation_id(after)?;
    }
    Ok(())
}

/// A page of the device operations of `node_id`, after the operation `after`.
///
/// # Errors
/// What the input, the target or the monitor refuses.
pub async fn page(
    access: &DiskAccess,
    node_id: u64,
    after: Option<String>,
    limit: u32,
) -> DiskResult<DeviceOperationPage> {
    page_request(after.as_deref(), limit)?;
    let target = target(access, node_id).await?;
    let page: SuppliedPreparationPage = target
        .ask(&NodeControl::SuppliedDiskPreparations { after, limit })
        .await?;
    if page.items.len() > limit as usize
        || page
            .items
            .iter()
            .any(|item| item.request.record.node_id != node_id)
    {
        return Err(unconfirmed(
            "Target returned invalid candidate operation coverage",
        ));
    }
    Ok(DeviceOperationPage {
        items: page
            .items
            .iter()
            .map(DeviceOperation::of)
            .collect::<DiskResult<_>>()?,
        next: page.next,
    })
}
