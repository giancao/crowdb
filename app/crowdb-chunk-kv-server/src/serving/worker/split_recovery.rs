// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Private recovery before the monitor can publish the split pair.

use super::{
    plan_error, ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, MonitorError, Partition,
    SplitReadinessProof, SplitTransition, TransitionExecutor,
};
use crowdb_protocol::chunk_kv::KeyRange;

impl TransitionExecutor {
    pub(in super::super) async fn release_excluded_split_writers(
        &self,
        split: &SplitTransition,
    ) -> Result<(), MonitorError> {
        for (id, epoch) in [
            (split.parent_id, split.retained_writer_epoch()),
            (split.child.partition_id, split.child_writer_epoch()),
        ] {
            if let Some(partition) = self.service.hosted_partition(id) {
                let old = partition.snapshot().ownership_epoch;
                if old < epoch {
                    partition
                        .suspend_for_shutdown(old)
                        .await
                        .map_err(|e| plan_error(&e.to_string()))?;
                    self.service.discard_prepared_transfer_target(id, old);
                }
            }
        }
        Ok(())
    }

    async fn stage_split_writer(&self, partition: Partition) -> Result<Partition, MonitorError> {
        if let Err(error) = self.service.install_prepared_transfer_target(&partition) {
            partition
                .suspend_for_shutdown(partition.snapshot().ownership_epoch)
                .await
                .map_err(|e| plan_error(&e.to_string()))?;
            return Err(plan_error(&error.to_string()));
        }
        Ok(partition)
    }

    pub(super) async fn prepare_reassigned_split(
        &self,
        split: &SplitTransition,
    ) -> Result<SplitReadinessProof, MonitorError> {
        let parent_epoch = split.retained_writer_epoch();
        let parent = if let Some(parent) = self.service.staged_split_writer(split.parent_id, parent_epoch) {
            parent
        } else {
            let entry = ChunkKvRangeCatalogEntry {
                partition_id: split.parent_id,
                range: KeyRange {
                    start: split.parent_range.start.clone(),
                    end: Some(split.split_key.clone()),
                },
                owner: split.preparing_owner().clone(),
                owner_epoch: parent_epoch,
                state: ChunkKvRangeCatalogPartitionState::Serving,
                artifact: split.retained_parent_artifact.clone(),
                transition_id: Some(split.transition_id),
            };
            self.stage_split_writer(
                self.storage
                    .recover_split_parent(&entry, split.transition_id)
                    .await?,
            )
            .await?
        };
        let child = if let Some(child) = self
            .service
            .staged_split_writer(split.child.partition_id, split.child_writer_epoch())
        {
            child
        } else {
            self.stage_split_writer(self.storage.recover_handoff_child(split).await?)
                .await?
        };
        let artifact = child
            .prepared_transfer_artifact()
            .ok_or_else(|| plan_error("recovered child has no handoff artifact"))?;
        let mut overlay = split
            .handoff_proof
            .clone()
            .ok_or_else(|| plan_error("split handoff is absent"))?;
        let (manifest, generation) = parent
            .recovered_root_identity()
            .map_err(|e| plan_error(&e.to_string()))?;
        if parent.snapshot().applied_seq < artifact.applied_seq
            || child.snapshot().applied_seq < artifact.applied_seq
        {
            return Err(plan_error("recovered split writers do not cover cutover"));
        }
        overlay.cutover_offset = artifact.parent_cutover_offset;
        overlay.cutover_seq = artifact.applied_seq;
        overlay.target_stream_start_seq = artifact.child_stream_start_seq;
        Ok(SplitReadinessProof {
            cutover_seq: artifact.applied_seq,
            parent_next_epoch: parent_epoch,
            retained_parent_artifact: split.retained_parent_artifact.clone(),
            retained_parent_tree_manifest: manifest,
            retained_parent_root_manifest_generation: generation,
            retained_parent_applied_seq: artifact.applied_seq,
            child_applied_seq: artifact.applied_seq,
            child_tree_manifest: artifact.tree_manifest,
            child_root_manifest_generation: artifact.root_manifest_generation,
            child_tail_overlay: overlay,
        })
    }
}
