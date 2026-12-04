// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Activation fenced by exact durable catalog transition evidence.

use super::{ChunkKvError, ChunkKvService};
use crowdb_protocol::chunk_kv::{
    ChunkKvRangeCatalogPartitionState, Id128, SplitPhase, SplitTransition, TransferPhase, TransferTransition,
};

impl ChunkKvService {
    pub(crate) fn split_child_is_independent(&self, transition: &SplitTransition) -> bool {
        self.catalog
            .load()
            .entry_for_partition(transition.child.partition_id)
            .is_some_and(|entry| {
                entry.owner_epoch >= transition.child.owner_epoch
                    && entry.transition_id != Some(transition.transition_id)
                    && entry.artifact.tail_overlay.as_ref().map_or(true, |overlay| {
                        overlay.source_stream_name != transition.parent_artifact.stream_name
                    })
            })
    }

    /// Returns whether cold parent recovery still needs durable handoff dispatch.
    #[must_use]
    pub fn needs_split_handoff_recovery(&self, partition_id: Id128) -> bool {
        self.hosted_partition(partition_id).is_some_and(|parent| {
            parent.lifecycle() == crowdb_chunk_kv::PartitionLifecycle::Prepared
                && parent.split_ingress().is_none()
        })
    }

    /// Activates a recovered split writer only with exact committed catalog evidence.
    ///
    /// # Errors
    ///
    /// Rejects uncommitted, stale or mismatched transition and assignment fields.
    pub fn activate_recovered_split_partition(
        &self,
        partition_id: Id128,
        owner_epoch: u64,
        transition: &SplitTransition,
    ) -> Result<(), ChunkKvError> {
        transition
            .validate()
            .map_err(|error| ChunkKvError::InvalidRequest(error.to_string()))?;
        let catalog = self.catalog.load();
        let entry = catalog
            .entry_for_partition(partition_id)
            .ok_or(ChunkKvError::OutOfRange)?;
        let parent = catalog
            .entry_for_partition(transition.parent_id)
            .ok_or(ChunkKvError::OutOfRange)?;
        let child = catalog
            .entry_for_partition(transition.child.partition_id)
            .ok_or(ChunkKvError::OutOfRange)?;
        if transition.phase != SplitPhase::CatalogCommitted
            || (partition_id != parent.partition_id && partition_id != child.partition_id)
            || entry.owner.instance_id != self.instance_id
            || entry.owner_epoch != owner_epoch
            || !transition.matches_marked_pair(parent, child)
        {
            return Err(ChunkKvError::NotServing(
                "committed split does not prove this serving assignment".into(),
            ));
        }
        let partitions = self.partitions.load();
        let partition = partitions.get(&partition_id).ok_or(ChunkKvError::OutOfRange)?;
        // A writer recovered from a root that already contains the overlay
        // carries no overlay artifact; it is an ordinary recovered assignment.
        if entry.artifact.tail_overlay.is_none() || !partition.is_prepared_split_child() {
            partition.activate_recovered(owner_epoch)
        } else {
            partition.activate_recovered_overlay(owner_epoch)
        }
    }

    /// Activates one replayed assignment after a matching catalog and serving
    /// grant have been installed by the process lifecycle.
    ///
    /// # Errors
    ///
    /// Returns `OutOfRange` when the partition is not hosted, or the precise
    /// partition epoch/lifecycle error when activation is unsafe.
    pub fn activate_recovered_partition(
        &self,
        partition_id: Id128,
        owner_epoch: u64,
    ) -> Result<(), ChunkKvError> {
        let catalog = self.catalog.load();
        let entry = catalog
            .entry_for_partition(partition_id)
            .ok_or(ChunkKvError::OutOfRange)?;
        if entry.owner.instance_id != self.instance_id
            || entry.owner_epoch != owner_epoch
            || entry.state != ChunkKvRangeCatalogPartitionState::Serving
        {
            return Err(ChunkKvError::NotServing(
                "catalog does not publish this serving assignment".into(),
            ));
        }
        // A local split dispatcher retains the parent and routes to its child.  Its old
        // parent identity remains a compatibility route for g1 requests, not
        // a partition that a later grant may reactivate at its obsolete epoch.
        if self.local_split_sessions.load().contains_key(&partition_id) {
            return Ok(());
        }
        self.partitions
            .load()
            .get(&partition_id)
            .ok_or(ChunkKvError::OutOfRange)?
            .activate_recovered(owner_epoch)
    }

    /// Returns the transition proving an overlay writer or its retained split parent.
    #[must_use]
    pub fn catalog_overlay_transition_id(&self, partition_id: Id128) -> Option<Id128> {
        let catalog = self.catalog.load();
        let index = catalog
            .entries
            .iter()
            .position(|entry| entry.partition_id == partition_id)?;
        let entry = &catalog.entries[index];
        let marker = entry.transition_id?;
        if entry.artifact.tail_overlay.is_some() {
            return Some(marker);
        }
        let child = catalog.entries.get(index + 1)?;
        (child.transition_id == Some(marker)
            && child
                .artifact
                .tail_overlay
                .as_ref()
                .is_some_and(|overlay| overlay.source_partition_id == partition_id))
        .then_some(marker)
    }

    /// Activates a recovered overlay only when a committed transfer exactly
    /// proves the current catalog assignment.
    ///
    /// # Errors
    ///
    /// Returns an authority, identity, epoch, or lifecycle error without
    /// activating the target when any durable proof differs.
    pub fn activate_recovered_transfer_partition(
        &self,
        partition_id: Id128,
        owner_epoch: u64,
        transition: &TransferTransition,
    ) -> Result<(), ChunkKvError> {
        transition
            .validate()
            .map_err(|error| ChunkKvError::InvalidRequest(error.to_string()))?;
        let catalog = self.catalog.load();
        let entry = catalog
            .entry_for_partition(partition_id)
            .ok_or(ChunkKvError::OutOfRange)?;
        let exact = transition.phase == TransferPhase::CatalogCommitted
            && entry.transition_id == Some(transition.transition_id)
            && transition.partition_id == partition_id
            && transition.range == entry.range
            && transition.target.instance_id == entry.owner.instance_id
            && transition.target.instance_id == self.instance_id
            && transition.target_epoch == owner_epoch
            && transition.target_epoch == entry.owner_epoch
            && transition.target_artifact == entry.artifact
            && entry.state == ChunkKvRangeCatalogPartitionState::Serving;
        if !exact {
            return Err(ChunkKvError::NotServing(
                "committed transfer does not prove this serving assignment".into(),
            ));
        }
        let partitions = self.partitions.load();
        let partition = partitions.get(&partition_id).ok_or(ChunkKvError::OutOfRange)?;
        // See the split case: a target recovered from a root that already
        // contains the overlay carries no overlay artifact.
        if partition.is_prepared_split_child() {
            partition.activate_recovered_overlay(owner_epoch)
        } else {
            partition.activate_recovered(owner_epoch)
        }
    }
}
