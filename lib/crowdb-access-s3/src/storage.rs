// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Production client wiring for stateless S3 handlers.

use std::sync::Arc;

use crate::metadata::ChunkKvMetadataStore;
use crowdb_chunk_client::{
    ChunkClientConfig, ChunkIoClient, ChunkIoClientConfig, ChunkReadPolicy, LargeWritePolicy,
    SmallWritePolicy,
};
use crowdb_chunk_kv_client::{
    ChunkKvClient, ChunkKvRpcTransport, ChunkKvRpcTransportConfig, ClientConfig as ChunkKvConfig,
    Group0ChunkKvRangeCatalogSource,
};
use crowdb_common::ec::EcScheme;
use crowdb_paxos_kv_client::{ClientConfig as KvConfig, PaxosKvClient};
use crowdb_protocol::chunkdb::rpc::ChunkType;

#[derive(Clone)]
pub struct S3StorageClients {
    pub control: Arc<PaxosKvClient>,
    pub metadata: Arc<ChunkKvMetadataStore>,
    pub chunks: Arc<ChunkIoClient>,
}

#[derive(Debug, thiserror::Error)]
pub enum StorageConnectError {
    #[error("Chunk-KV client configuration failed: {0}")]
    ChunkKv(String),
    #[error("chunk I/O discovery failed: {0}")]
    ChunkIo(String),
}

pub fn own_large_write(policy: &mut LargeWritePolicy) {
    Arc::make_mut(&mut policy.client).chunk_type = ChunkType::S3Dedicated;
}

pub struct S3WriteSettings {
    pub small: SmallWritePolicy,
    pub threshold_ratio: f64,
    pub disk_block_bytes: usize,
    pub ec_data: usize,
    pub ec_code: usize,
    pub large: S3LargeWriteSettings,
}

#[derive(Default)]
pub struct S3LargeWriteSettings {
    pub mirror_copies: Option<u32>,
    pub max_chunk_size: Option<u64>,
    pub memory_budget_bytes: Option<usize>,
    pub prefetch_strips_per_chunk: Option<usize>,
    pub known_member_bytes: Option<usize>,
    pub prefetch_max_strips_per_batch: Option<usize>,
    pub parallel_strip_writes: Option<usize>,
    pub held_buffers: Option<usize>,
    pub chunk_preparation_depth: Option<usize>,
}

pub struct S3WritePolicies {
    pub small: SmallWritePolicy,
    pub large: LargeWritePolicy,
    pub threshold_ratio: f64,
}

impl S3WriteSettings {
    /// # Errors
    /// Rejects invalid S3 admission or large-write geometry before connecting storage.
    pub fn policies(self) -> Result<S3WritePolicies, String> {
        if self.ec_data == 0 || self.ec_data > 32 || self.ec_code == 0 {
            return Err("S3 EC data and code counts are invalid".into());
        }
        if !self.threshold_ratio.is_finite()
            || !(0.0..=1.0).contains(&self.threshold_ratio)
            || self.threshold_ratio == 0.0
        {
            return Err("S3 small-object threshold ratio is invalid".into());
        }
        let mut small = self.small;
        small.chunk_type = ChunkType::S3Shared;
        small.conversion_data_num = self.ec_data;
        small.conversion_code_num = self.ec_code;
        small.validate().map_err(|error| error.to_string())?;
        let mut client = ChunkClientConfig {
            chunk_type: ChunkType::S3Dedicated,
            large_known_member_bytes: self.large.known_member_bytes,
            large_mirror_copies: self.large.mirror_copies,
            read_buffer_size: self.disk_block_bytes,
            ..ChunkClientConfig::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Dedicated)
        };
        if let Some(value) = self.large.max_chunk_size {
            client.max_chunk_size = value;
        }
        if let Some(value) = self.large.memory_budget_bytes {
            client.memory_budget = value;
        }
        if let Some(value) = self.large.prefetch_strips_per_chunk {
            client.prefetch_strips_per_chunk = value;
        }
        if let Some(value) = self.large.prefetch_max_strips_per_batch {
            client.large_prefetch_max_strips_per_batch = value;
        }
        if let Some(value) = self.large.parallel_strip_writes {
            client.large_parallel_strip_writes = value;
        }
        if let Some(value) = self.large.held_buffers {
            client.large_held_buffers = value;
        }
        if let Some(value) = self.large.chunk_preparation_depth {
            client.chunk_preparation_depth = value;
        }
        client.validate().map_err(|error| error.to_string())?;
        let large = LargeWritePolicy {
            ec_scheme: EcScheme::new(self.ec_data, self.ec_code),
            client: Arc::new(client),
        };
        let small_threshold = large.object_write_threshold(self.threshold_ratio);
        if small_threshold == 0 || small_threshold - 1 > small.object_limit {
            return Err("S3 small-object threshold exceeds the shared writer limit".into());
        }
        Ok(S3WritePolicies {
            small,
            large,
            threshold_ratio: self.threshold_ratio,
        })
    }
}

impl S3StorageClients {
    /// Connects metadata and chunk clients through one discovery client.
    ///
    /// # Errors
    ///
    /// Returns before readiness on configuration or discovery failure.
    pub async fn connect(
        management_seeds: Vec<String>,
        diskio_connections_per_endpoint: usize,
        diskio_rpc_workers: u32,
        small_write: SmallWritePolicy,
    ) -> Result<Self, StorageConnectError> {
        Self::connect_with_read_policy(
            management_seeds,
            diskio_connections_per_endpoint,
            diskio_rpc_workers,
            small_write,
            ChunkReadPolicy::default(),
        )
        .await
    }

    /// # Errors
    /// Returns an error when the management or `DiskIO` connection cannot be established.
    pub async fn connect_with_read_policy(
        management_seeds: Vec<String>,
        diskio_connections_per_endpoint: usize,
        diskio_rpc_workers: u32,
        small_write: SmallWritePolicy,
        read_policy: ChunkReadPolicy,
    ) -> Result<Self, StorageConnectError> {
        Self::connect_with_chunk_kv_config(
            management_seeds,
            diskio_connections_per_endpoint,
            diskio_rpc_workers,
            small_write,
            read_policy,
            &ChunkKvRpcTransportConfig::default(),
        )
        .await
    }

    /// # Errors
    /// Returns before readiness on invalid transport settings or discovery failure.
    pub async fn connect_with_chunk_kv_config(
        management_seeds: Vec<String>,
        diskio_connections_per_endpoint: usize,
        diskio_rpc_workers: u32,
        small_write: SmallWritePolicy,
        read_policy: ChunkReadPolicy,
        chunk_kv_rpc: &ChunkKvRpcTransportConfig,
    ) -> Result<Self, StorageConnectError> {
        Self::connect_configured(
            ChunkIoClientConfig {
                management_seeds,
                diskio_connections_per_endpoint,
                diskio_rpc_workers,
                small_write,
            },
            read_policy,
            chunk_kv_rpc,
            std::num::NonZeroU64::new(5_000).unwrap_or(std::num::NonZeroU64::MIN),
        )
        .await
    }

    /// Connect with the host process's route refresh interval.
    /// # Errors
    /// Returns a transport, discovery or storage configuration failure.
    pub async fn connect_configured(
        mut io: ChunkIoClientConfig,
        read_policy: ChunkReadPolicy,
        chunk_kv_rpc: &ChunkKvRpcTransportConfig,
        refresh_ms: std::num::NonZeroU64,
    ) -> Result<Self, StorageConnectError> {
        io.small_write.chunk_type = ChunkType::S3Shared;
        let kv = Arc::new(PaxosKvClient::new(KvConfig::new(io.management_seeds.clone())));
        let config = ChunkKvConfig {
            catalog_refresh_interval_ms: refresh_ms,
            ..Default::default()
        };
        let catalog = Arc::new(Group0ChunkKvRangeCatalogSource::from_shared(Arc::clone(&kv)));
        let transport = Arc::new(
            ChunkKvRpcTransport::with_config(config.max_owner_connections, 1, 2, chunk_kv_rpc)
                .map_err(|error| StorageConnectError::ChunkKv(error.to_string()))?,
        );
        let metadata = ChunkKvClient::new(config, catalog, transport)
            .map_err(|error| StorageConnectError::ChunkKv(error.to_string()))?;
        metadata
            .refresh_catalog()
            .await
            .map_err(|error| StorageConnectError::ChunkKv(error.to_string()))?;
        let chunks =
            ChunkIoClient::connect_with_route_refresh(io, Arc::clone(&kv), read_policy, None, refresh_ms)
                .await
                .map_err(|error| StorageConnectError::ChunkIo(error.to_string()))?;
        Ok(Self {
            control: kv,
            metadata: Arc::new(ChunkKvMetadataStore::new(Arc::new(metadata))),
            chunks: Arc::new(chunks),
        })
    }
}
