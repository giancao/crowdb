// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Catalog-fenced extent metadata and split-overlay maintenance.

use super::{
    local_partition_for_entry, Arc, ChunkKvError, ChunkKvRangeCatalogPartitionState, ChunkKvService, Id128,
};

impl ChunkKvService {
    /// Runs one bounded ownership-materialization pass for every local split child.
    ///
    /// Returns child identities whose own checkpoint no longer depends on the
    /// split-parent suffix.
    ///
    /// # Errors
    ///
    /// Returns the first materialization or checkpoint error.
    pub async fn materialize_split_overlays(&self) -> Result<Vec<Id128>, ChunkKvError> {
        let catalog = self.catalog.load_full();
        let partitions = self.partitions.load_full();
        let mut completed = Vec::new();
        let mut first_error = None;
        for entry in &catalog.entries {
            if entry.owner.instance_id != self.instance_id
                || entry.state != ChunkKvRangeCatalogPartitionState::Serving
            {
                continue;
            }
            let Some(partition) = partitions
                .get(&entry.partition_id)
                .and_then(|partition| local_partition_for_entry(partition, entry))
            else {
                continue;
            };
            if partition.lifecycle() != crowdb_chunk_kv::PartitionLifecycle::Serving {
                continue;
            }
            let Some(overlay) = entry.artifact.tail_overlay.as_ref() else {
                continue;
            };
            let parent = if overlay.source_partition_id == entry.partition_id {
                None
            } else {
                let Some(parent) = catalog.entry_for_partition(overlay.source_partition_id) else {
                    continue;
                };
                if entry.transition_id.is_none()
                    || entry.transition_id != parent.transition_id
                    || parent.owner.instance_id != self.instance_id
                    || parent.state != ChunkKvRangeCatalogPartitionState::Serving
                    || parent.range.end.as_ref() != Some(&entry.range.start)
                    || [entry, parent].into_iter().any(|member| {
                        self.authority
                            .authorize(
                                catalog.generation,
                                member.partition_id,
                                member.owner_epoch,
                                self.monotonic_ms(),
                            )
                            .is_err()
                    })
                {
                    continue;
                }
                let Some(writer) = partitions
                    .get(&parent.partition_id)
                    .and_then(|writer| local_partition_for_entry(writer, parent))
                else {
                    continue;
                };
                Some((parent, writer))
            };
            let done = self.independently_recoverable.load();
            if done.contains(&(entry.partition_id, entry.owner_epoch))
                && parent.as_ref().map_or(true, |(parent, _)| {
                    done.contains(&(parent.partition_id, parent.owner_epoch))
                })
            {
                continue;
            }
            drop(done);
            match self.materialize_split_overlay(entry, &partition, parent).await {
                Ok(true) => completed.push(entry.partition_id),
                Ok(false) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(completed), Err)
    }

    /// One pass for one overlay entry; true once its checkpoint no longer
    /// depends on the source's suffix.
    async fn materialize_split_overlay(
        &self,
        entry: &crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry,
        partition: &crowdb_chunk_kv::Partition,
        parent: Option<(
            &crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry,
            crowdb_chunk_kv::Partition,
        )>,
    ) -> Result<bool, ChunkKvError> {
        let overlay = entry
            .artifact
            .tail_overlay
            .as_ref()
            .expect("overlay selected by caller");
        if !self
            .independently_recoverable
            .load()
            .contains(&(entry.partition_id, entry.owner_epoch))
        {
            if !partition
                .materialize_split_ownership(entry.owner_epoch)
                .await?
                .complete
            {
                return Ok(false);
            }
            let checkpoint = partition.checkpoint(entry.owner_epoch).await?;
            if checkpoint.applied_seq < overlay.cutover_seq {
                return Err(ChunkKvError::ApplyStateUnknown);
            }
            self.record_materialization(entry);
        }
        if let Some((parent, writer)) = parent {
            let catalog = self.catalog.load_full();
            if catalog.entry_for_partition(parent.partition_id) != Some(parent)
                || catalog.entry_for_partition(entry.partition_id) != Some(entry)
                || [entry, parent].into_iter().any(|member| {
                    self.authority
                        .authorize(
                            catalog.generation,
                            member.partition_id,
                            member.owner_epoch,
                            self.monotonic_ms(),
                        )
                        .is_err()
                })
            {
                return Ok(false);
            }
            let transition = parent.transition_id.expect("matched split marker");
            if !writer
                .prune_split_parent(
                    parent.owner_epoch,
                    crowdb_chunk_kv::TransitionId {
                        high: transition.high,
                        low: transition.low,
                    },
                    &entry.range.start,
                    overlay.cutover_seq,
                )
                .await?
            {
                return Ok(false);
            }
            self.record_materialization(parent);
        }
        Ok(true)
    }

    fn record_materialization(&self, entry: &crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry) {
        self.independently_recoverable.rcu(|current| {
            let mut next = (**current).clone();
            next.insert((entry.partition_id, entry.owner_epoch));
            Arc::new(next)
        });
    }

    /// Reclaims a bounded extent metadata batch for each independently recoverable owner.
    ///
    /// Returns true while any owner has a metadata backlog. Catalog transitions,
    /// overlays, expired grants and mismatched local handles cannot authorize GC.
    ///
    /// # Errors
    /// Returns a storage maintenance failure.
    pub async fn maintain_serving_metadata(&self) -> Result<bool, ChunkKvError> {
        let catalog = self.catalog.load_full();
        let partitions = self.partitions.load_full();
        let mut pending = false;
        let mut first_error = None;
        for entry in &catalog.entries {
            if entry.owner.instance_id != self.instance_id
                || entry.state != ChunkKvRangeCatalogPartitionState::Serving
                || entry.artifact.tail_overlay.is_some()
                || entry.transition_id.is_some()
                || self
                    .authority
                    .authorize(
                        catalog.generation,
                        entry.partition_id,
                        entry.owner_epoch,
                        self.monotonic_ms(),
                    )
                    .is_err()
            {
                continue;
            }
            let Some(partition) = partitions
                .get(&entry.partition_id)
                .and_then(|partition| local_partition_for_entry(partition, entry))
            else {
                continue;
            };
            match partition.maintain_serving_metadata(entry.owner_epoch).await {
                Ok(backlog) => pending |= backlog,
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(pending), Err)
    }
}
