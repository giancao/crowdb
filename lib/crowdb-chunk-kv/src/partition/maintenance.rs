// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Reclamation of retired chunk records for independently serving WALs.

use std::sync::{atomic::Ordering, Arc};

use super::{Partition, PartitionLifecycle, Result};

pub(super) struct MetadataReclaim {
    generation: u64,
    pending: bool,
}

impl Partition {
    /// Reclaims one bounded batch of retired WAL chunk records.
    ///
    /// The current records still map the complete retained WAL, so the tree
    /// roots the catalog retains and retry history remain recoverable. This
    /// does not trim WAL bytes. The tree's storage pass asks the root catalog
    /// to retire old roots before it collects; the catalog's retention policy
    /// and pins decide how many leave. Transition pins retain their exact
    /// record generations and suppress maintenance.
    ///
    /// Returns true when another batch may remain. Callers revisit other
    /// hosted partitions before continuing backlog work.
    ///
    /// # Errors
    /// Returns a stale epoch or metadata-store error. Failed deletion retains
    /// its watermark for the next pass.
    pub async fn maintain_serving_metadata(&self, ownership_epoch: u64) -> Result<bool> {
        let _maintenance = self.split_transition.lock().await;
        self.validate_epoch(ownership_epoch)?;
        if self.lifecycle() != PartitionLifecycle::Serving
            || self.checkpoint_pin_generation.load(Ordering::Acquire) != 0
        {
            self.metadata_reclaim.store(None);
            return Ok(false);
        }
        let current = self.journal.record_generation();
        let generation = match self.metadata_reclaim.load_full() {
            Some(retained) if retained.pending => retained.generation,
            _ => current,
        };
        self.metadata_reclaim.store(Some(Arc::new(MetadataReclaim {
            generation,
            pending: true,
        })));
        let reclaimed = self
            .journal
            .reclaim_metadata_before(generation, self.config.metadata_reclaim_records_per_pass)
            .await?;
        self.metrics.reclaim(0, reclaimed, 0);
        let pending = reclaimed > 0;
        self.metadata_reclaim
            .store(Some(Arc::new(MetadataReclaim { generation, pending })));
        // Keep the two finite cursors independent. A tree error leaves the
        // completed WAL metadata watermark intact and does not authorize trim.
        let tree = self.tree.collect_storage().await?;
        self.metrics
            .collect_tree_storage(tree.roots_retired, tree.stages_removed);
        let relocate = self.tree.page_relocation_due();
        if relocate {
            self.create_checkpoint().await?;
        }
        Ok(pending || tree.more || relocate)
    }
}
