// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! One fixed process lease covers tree writers and independent read windows.
use super::{ChunkKvStorage, KvRootCatalogStore, StorageRuntimeError};
use crowdb_chunk_kv::Partition;
use crowdb_paxos_kv_client::StreamProcessAuthority;
use crowdb_tree_ffi::{ChunkRootCatalog, ChunkRuntimeOptions, CtError, PageStore};
use std::sync::Arc;

impl ChunkKvStorage {
    pub(super) fn tree_config(&self) -> crowdb_tree_ffi::Config {
        crowdb_tree_ffi::Config {
            runtime: Some(self.tree_runtime.clone()),
            ..self.tree_options.clone()
        }
    }

    /// Bind the same fixed process authority used by serving grants and WAL.
    /// Must run before opening any hosted tree.
    /// # Errors
    /// Rejects a conflicting process binding or invalid WAL authority.
    pub fn bind_owner_process(
        &self,
        process: Arc<StreamProcessAuthority>,
    ) -> Result<(), StorageRuntimeError> {
        self.streams
            .registry()
            .bind_owner_process(process.clone())
            .map_err(|error| StorageRuntimeError::Stream(error.to_string()))?;
        let expected = process.clone();
        let previous = self
            .owner_process
            .compare_and_swap(&None::<Arc<StreamProcessAuthority>>, Some(process));
        if previous.as_ref().is_some_and(|old| !Arc::ptr_eq(old, &expected)) {
            return Err(StorageRuntimeError::Tree(
                "tree process authority is already bound".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn bind_catalog(
        &self,
        catalog: KvRootCatalogStore,
    ) -> Result<Arc<KvRootCatalogStore>, StorageRuntimeError> {
        let process = Some(
            self.owner_process
                .load_full()
                .ok_or_else(|| StorageRuntimeError::Tree("tree process authority is not bound".into()))?,
        );
        let tuning = &self.tree_options.tuning;
        catalog
            .with_retention(super::root_catalog::RootRetention {
                min_retained_roots: u64::from(tuning.min_retained_roots),
                duration_ms: tuning.root_retention_duration_ms,
            })
            .with_process(process)
            .map(Arc::new)
            .map_err(|error| StorageRuntimeError::Tree(error.to_string()))
    }

    pub(super) async fn open_durable_tree(
        &self,
        options: ChunkRuntimeOptions,
        metadata_group_id: u64,
    ) -> Result<(Arc<PageStore>, Arc<KvRootCatalogStore>), StorageRuntimeError> {
        let catalog = KvRootCatalogStore::claim(
            self.kv.clone(),
            self.metadata_store_id,
            metadata_group_id,
            options.tree_id,
            options.owner_epoch,
        )
        .await?;
        let catalog = self.bind_catalog(catalog)?;
        let store = self.open_tree_page_store(
            options,
            Arc::new(
                ChunkRootCatalog::open_callback(catalog.clone())
                    .map_err(|error| StorageRuntimeError::Tree(error.to_string()))?,
            ),
        )?;
        catalog
            .register_writer()
            .await
            .map_err(|error| StorageRuntimeError::Tree(error.to_string()))?;
        Ok((store, catalog))
    }

    /// Opens the tree of a catalog assignment. The flag tells whether an
    /// overlay the entry carries was already materialized: then the newest
    /// root was opened, and the overlay must not be replayed.
    pub(super) async fn open_assignment_tree(
        &self,
        entry: &crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry,
        metadata_group_id: u64,
    ) -> Result<(Arc<PageStore>, Arc<KvRootCatalogStore>, bool), StorageRuntimeError> {
        let catalog = KvRootCatalogStore::for_assignment(
            self.kv.clone(),
            self.metadata_store_id,
            metadata_group_id,
            entry,
        )
        .await
        .map_err(|error| {
            tracing::warn!(tree_id = entry.artifact.tree_id, error = %error, "assignment root claim failed");
            error
        })?;
        let catalog = self.bind_catalog(catalog)?;
        let materialized = Self::overlay_materialized(entry, &catalog).await?;
        let open_generation = entry
            .artifact
            .tail_overlay
            .as_ref()
            .filter(|_| !materialized)
            .map_or(0, |overlay| overlay.base_root_manifest_generation);
        let options = ChunkRuntimeOptions {
            tree_id: entry.artifact.tree_id,
            owner_epoch: entry.owner_epoch,
            open_generation,
            iu_size: 0,
            mirror_copies: 0,
            max_chunk_bytes: 0,
        };
        let page_store = self.open_tree_page_store(
            options,
            Arc::new(
                ChunkRootCatalog::open_callback(catalog.clone())
                    .map_err(|error| StorageRuntimeError::Tree(error.to_string()))?,
            ),
        ).map_err(|error| {
            tracing::warn!(tree_id = entry.artifact.tree_id, error = %error, "assignment PageStore open failed");
            error
        })?;
        catalog
            .register_writer()
            .await
            .map_err(|error| {
                tracing::warn!(tree_id = entry.artifact.tree_id, error = %error, "assignment writer registration failed");
                StorageRuntimeError::Tree(error.to_string())
            })?;
        Ok((page_store, catalog, materialized))
    }

    /// Whether a serving entry's overlay is already contained in the newest
    /// root of its tree. The owner checkpoints the materialized tree before
    /// the catalog drops the overlay; an owner that restarts in between finds
    /// that root in the catalog. A tree opened at the older base could not
    /// persist another root, so recovery starts from the newest one.
    ///
    /// A transfer keeps the tree, so its source may have left roots there
    /// too; those replay from the source's WAL and do not count. A split
    /// child's tree has only ever had the child's writers.
    async fn overlay_materialized(
        entry: &crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry,
        catalog: &KvRootCatalogStore,
    ) -> Result<bool, StorageRuntimeError> {
        let Some(overlay) = entry.artifact.tail_overlay.as_ref() else {
            return Ok(false);
        };
        if entry.state != crowdb_protocol::chunk_kv::ChunkKvRangeCatalogPartitionState::Serving {
            return Ok(false);
        }
        let newest = catalog
            .newest_root()
            .await
            .map_err(|error| StorageRuntimeError::Tree(error.to_string()))?;
        let same_tree = overlay.source_partition_id == entry.partition_id;
        Ok(newest.is_some_and(|(generation, owner_epoch, coverage)| {
            generation > overlay.base_root_manifest_generation
                && coverage >= overlay.cutover_seq
                && (!same_tree || owner_epoch > overlay.source_epoch)
        }))
    }

    pub(super) async fn complete_tree_recovery(
        partition: &Partition,
        store: &PageStore,
        catalog: &KvRootCatalogStore,
    ) -> Result<(), StorageRuntimeError> {
        // Each caller has already awaited root and WAL recovery. A prepared
        // split retains an overlay artifact but has no live transfer catch-up
        // request to complete its separate initialization future.
        let generation = match store.chunk_manifest_generation() {
            Ok(value) => value,
            Err(CtError::NotFound) => 0,
            Err(error) => return Err(StorageRuntimeError::Tree(error.to_string())),
        };
        catalog
            .complete_recovery(partition, generation)
            .await
            .map_err(|error| StorageRuntimeError::Tree(error.to_string()))
    }
}

#[cfg(feature = "test-util")]
impl ChunkKvStorage {
    /// Assemble the production runtime backend with already connected test services.
    /// Root history is kept only as far as the caller's reclamation watermark
    /// and pins require, without a retention count or duration.
    /// # Errors
    /// Returns native route, shared host budget, or storage initialization errors.
    pub async fn from_parts_parallel_for_tests(
        kv: Arc<crowdb_paxos_kv_client::PaxosKvClient>,
        chunk_io: crowdb_chunk_client::ChunkIoClient,
        metadata_store_id: u64,
        writer_lease_ms: u64,
        mirrors: u32,
    ) -> Result<Self, StorageRuntimeError> {
        Self::from_parts_with_tuning_for_tests(
            kv,
            chunk_io,
            metadata_store_id,
            writer_lease_ms,
            mirrors,
            0,
            crowdb_tree_ffi::TreeTuningOptions {
                min_retained_roots: 1,
                root_retention_duration_ms: 0,
                ..Default::default()
            },
        )
        .await
    }

    /// Like `from_parts_parallel_for_tests`, with explicit Tree tuning.
    /// # Errors
    /// Returns native route, shared host budget, or storage initialization errors.
    pub async fn from_parts_with_tuning_for_tests(
        kv: Arc<crowdb_paxos_kv_client::PaxosKvClient>,
        chunk_io: crowdb_chunk_client::ChunkIoClient,
        metadata_store_id: u64,
        writer_lease_ms: u64,
        mirrors: u32,
        strip_capacity_bytes: u32,
        tuning: crowdb_tree_ffi::TreeTuningOptions,
    ) -> Result<Self, StorageRuntimeError> {
        let native = crowdb_tree_ffi::Config {
            tuning,
            ..Default::default()
        };
        Self::from_parts_with_options(
            kv,
            chunk_io,
            metadata_store_id,
            writer_lease_ms,
            super::TreeStorageOptions {
                mirror_copies: mirrors,
                chunk_capacity_bytes: 256 * 1024 * 1024,
                strip_capacity_bytes,
                native,
                ..super::TreeStorageOptions::default()
            },
            crowdb_chunk_stream::StreamConfig::default(),
            crowdb_chunk_client::ChunkReadPolicy::default(),
        )
        .await
    }
}
