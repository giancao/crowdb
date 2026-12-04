// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Recovery of the exact child base recorded before local dispatch.

use super::{prepared_overlay_artifact, split_plan, storage_plan_error, ChunkKvStorage};
use crate::MonitorError;
use crowdb_chunk_kv::{Partition, PreparedSplit};
use crowdb_chunk_stream::StreamRegistry;
use crowdb_protocol::chunk_kv::{
    ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, SplitTransition,
};
use crowdb_tree_ffi::ChunkRuntimeOptions;

impl ChunkKvStorage {
    pub(crate) async fn release_aborted_child_pin(
        &self,
        split: &SplitTransition,
    ) -> Result<(), MonitorError> {
        if split.phase != crowdb_protocol::chunk_kv::SplitPhase::Aborted
            || split.handoff_proof.is_some()
            || split.readiness_proof.is_some()
        {
            return Err(storage_plan_error(
                "child pin release requires an unpublished split abort",
            ));
        }
        // Registration precedes child tree creation and binds its metadata group.
        let Some(binding) = self
            .streams
            .registry()
            .load(split.child.artifact.stream_name)
            .await
            .map_err(|e| storage_plan_error(&e.to_string()))?
        else {
            return Ok(());
        };
        validate_child_binding(split, &binding)?;
        let child = &split.child;
        let entry = ChunkKvRangeCatalogEntry {
            partition_id: child.partition_id,
            range: child.range.clone(),
            owner: child.owner.clone(),
            owner_epoch: child.owner_epoch,
            state: ChunkKvRangeCatalogPartitionState::Prepared,
            artifact: child.artifact.clone(),
            transition_id: Some(split.transition_id),
        };
        let catalog = super::KvRootCatalogStore::prepare(
            self.kv.clone(),
            self.metadata_store_id,
            binding.metadata_group_id,
            &entry,
        )
        .map_err(|e| storage_plan_error(&e.to_string()))?;
        catalog
            .release_generation(
                child.artifact.tree_id,
                split.transition_id.high,
                split.transition_id.low,
            )
            .await
            .map_err(|e| storage_plan_error(&e.to_string()))
    }

    pub(super) async fn resume_split_handoff(
        &self,
        parent: &Partition,
        transition: &SplitTransition,
    ) -> Result<PreparedSplit, MonitorError> {
        if parent.split_ingress().is_some() {
            return parent
                .finalize_installed_split_child_session(split_plan(transition))
                .await
                .map_err(|error| storage_plan_error(&error.to_string()));
        }
        let proof = transition
            .handoff_proof
            .as_ref()
            .ok_or_else(|| storage_plan_error("split handoff proof is absent"))?;
        // A live retry may still have a synchronized but unpublished parent
        // suffix. Publish it before opening the independent recovery reader.
        parent
            .publish_split_journal_prefix(proof.cutover_offset)
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))?;
        let (child, artifact, group_id) = self.recover_handoff_child(transition).await?;
        let plan = split_plan(transition);
        let parent_pin = super::root_catalog::pinned_generation(
            &self.kv,
            self.metadata_store_id,
            group_id,
            transition.parent_artifact.tree_id,
            plan.transition_id,
        )
        .await
        .map_err(|e| storage_plan_error(&e.to_string()))?;
        parent
            .resume_split_child_session(plan, child, artifact, parent_pin)
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))
    }

    pub(crate) async fn recover_handoff_child(
        &self,
        transition: &SplitTransition,
    ) -> Result<(Partition, crowdb_chunk_kv::PreparedSplitWriterArtifact, u64), MonitorError> {
        let proof = transition
            .handoff_proof
            .as_ref()
            .ok_or_else(|| storage_plan_error("split handoff proof is absent"))?;
        let binding = self
            .streams
            .registry()
            .load(transition.child.artifact.stream_name)
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))?
            .ok_or_else(|| storage_plan_error("handoff child stream is absent"))?;
        validate_child_binding(transition, &binding)?;
        let generation = super::root_catalog::pinned_generation(
            &self.kv,
            self.metadata_store_id,
            binding.metadata_group_id,
            transition.child.artifact.tree_id,
            split_plan(transition).transition_id,
        )
        .await
        .map_err(|error| storage_plan_error(&error.to_string()))?;
        if generation != proof.base_root_manifest_generation {
            return Err(storage_plan_error("split child pin differs from handoff base"));
        }
        let source_stream = self
            .streams
            .open_read_only_current(proof.source_stream_name, self.metadata_store_id)
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))?;
        let (page_store, catalog) = self
            .open_durable_tree(
                ChunkRuntimeOptions {
                    tree_id: transition.child.artifact.tree_id,
                    owner_epoch: transition.child_writer_epoch(),
                    open_generation: proof.base_root_manifest_generation,
                    iu_size: 0,
                    mirror_copies: 0,
                    max_chunk_bytes: 0,
                },
                binding.metadata_group_id,
            )
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))?;
        let entry = ChunkKvRangeCatalogEntry {
            partition_id: transition.child.partition_id,
            range: transition.child.range.clone(),
            owner: transition.child_writer_owner().clone(),
            owner_epoch: transition.child_writer_epoch(),
            state: ChunkKvRangeCatalogPartitionState::Prepared,
            artifact: transition.child.artifact.clone(),
            transition_id: Some(transition.transition_id),
        };
        let child_stream = self
            .open_stream(
                transition.child.artifact.stream_name,
                transition.child_writer_epoch(),
            )
            .await
            .map_err(|error| storage_plan_error(&error.to_string()))?;
        let recovered = Partition::recover_native_split_handoff(
            prepared_overlay_artifact(&entry, proof),
            self.partition_config.clone(),
            self.tree_config(),
            page_store.clone(),
            child_stream.clone(),
            source_stream,
        )
        .await;
        let (child, artifact) = match recovered {
            Ok(pair) => pair,
            Err(error) => {
                child_stream
                    .release_writer()
                    .await
                    .map_err(|e| storage_plan_error(&e.to_string()))?;
                return Err(storage_plan_error(&error.to_string()));
            }
        };
        if let Err(error) = Self::complete_tree_recovery(&child, &page_store, &catalog).await {
            child
                .suspend_for_shutdown(transition.child_writer_epoch())
                .await
                .map_err(|e| storage_plan_error(&e.to_string()))?;
            return Err(storage_plan_error(&error.to_string()));
        }
        Ok((child, artifact, binding.metadata_group_id))
    }
}

fn validate_child_binding(
    split: &SplitTransition,
    binding: &crowdb_chunk_stream::StreamRecord,
) -> Result<(), MonitorError> {
    let child = &split.child;
    if binding.stream_name != child.artifact.stream_name
        || binding.purpose != crowdb_protocol::chunk_stream::StreamPurpose::Wal
        || binding.consumer_kind.as_deref() != Some("chunk-kv-partition")
        || binding.consumer_id
            != Some(format!(
                "{:016x}{:016x}",
                child.partition_id.high, child.partition_id.low
            ))
    {
        return Err(storage_plan_error("split child stream identity changed"));
    }
    Ok(())
}
