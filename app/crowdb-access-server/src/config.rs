// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Startup configuration shared by the S3 and Iceberg access processes.

use std::path::{Path, PathBuf};

mod secrets;
pub use secrets::AccessSecrets;

use crowdb_access_iceberg::file::{FILE_GRANT_TTL_MS, MIN_FILE_GRANT_TTL_MS};
use crowdb_chunk_client::{ChunkReadPolicy, SmallWritePolicy};
use crowdb_common::config::{load_from_file, BaseConfig};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct AccessConfig {
    pub deployment: DeploymentConfig,
    pub common: CommonConfig,
    pub read: ReadConfig,
    pub small_write: SmallWriteConfig,
    pub s3: S3Config,
    pub iceberg: IcebergConfig,
    pub dataset: DatasetConfig,
    pub health: HealthConfig,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct HealthConfig {
    pub listen: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentMode {
    #[default]
    Production,
    Local,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct DeploymentConfig {
    pub mode: DeploymentMode,
    pub max_node_failures: u32,
}

impl Default for DeploymentConfig {
    fn default() -> Self {
        Self {
            mode: DeploymentMode::Production,
            max_node_failures: 1,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct CommonConfig {
    pub route_refresh_interval_ms: std::num::NonZeroU64,
    /// Private file containing listener credentials.
    pub credentials_file: Option<PathBuf>,
    /// Access RPC log directory. Unset sends diagnostics to stderr.
    pub log_dir: Option<String>,
    pub management_seeds: Vec<String>,
    pub diskio_connections_per_endpoint: usize,
    pub diskio_rpc_workers: u32,
    pub chunk_kv_rpc: crowdb_chunk_kv_client::ChunkKvRpcTransportConfig,
}

impl Default for CommonConfig {
    fn default() -> Self {
        Self {
            route_refresh_interval_ms: crowdb_common::config::default_route_refresh_interval_ms(),
            credentials_file: None,
            log_dir: None,
            management_seeds: Vec::new(),
            diskio_connections_per_endpoint: 2,
            diskio_rpc_workers: 2,
            chunk_kv_rpc: crowdb_chunk_kv_client::ChunkKvRpcTransportConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct ReadConfig {
    pub stream_window_bytes: usize,
    pub stream_slots: usize,
    pub global_stream_bytes: usize,
    pub recovery_memory_bytes: usize,
}

impl Default for ReadConfig {
    fn default() -> Self {
        Self {
            stream_window_bytes: 1024 * 1024,
            stream_slots: 3,
            global_stream_bytes: 256 * 1024 * 1024,
            recovery_memory_bytes: 256 * 1024 * 1024,
        }
    }
}

impl ReadConfig {
    #[must_use]
    pub fn policy(&self) -> ChunkReadPolicy {
        ChunkReadPolicy {
            stream_window_bytes: self.stream_window_bytes,
            stream_slots: self.stream_slots,
            global_stream_bytes: self.global_stream_bytes,
            recovery_memory_bytes: self.recovery_memory_bytes,
            ..ChunkReadPolicy::default()
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct SmallWriteConfig {
    pub threshold_ratio: f64,
    /// Data bytes per strip block used for the small-object routing boundary.
    pub disk_block_bytes: usize,
    pub conversion_enabled: bool,
    pub mirror_copies: Option<u32>,
    pub ec_data: usize,
    pub ec_code: usize,
    pub memory_budget_bytes: usize,
    pub queue_capacity: usize,
    pub min_pipelines: usize,
    pub max_pipelines: usize,
    pub max_batch_bytes: usize,
    pub chunk_capacity_bytes: u64,
    pub small_strip_prefetch_count: u32,
}

impl Default for SmallWriteConfig {
    fn default() -> Self {
        let policy = SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Shared);
        Self {
            threshold_ratio: crowdb_chunk_client::config::DEFAULT_OBJECT_THRESHOLD_RATIO,
            disk_block_bytes: 1024 * 1024,
            conversion_enabled: policy.conversion_enabled,
            mirror_copies: None,
            ec_data: policy.conversion_data_num,
            ec_code: policy.conversion_code_num,
            memory_budget_bytes: policy.memory_budget,
            queue_capacity: policy.queue_capacity,
            min_pipelines: policy.min_pipelines,
            max_pipelines: policy.max_pipelines,
            max_batch_bytes: policy.max_batch_bytes,
            chunk_capacity_bytes: policy.chunk_capacity,
            small_strip_prefetch_count: policy.small_strip_prefetch_count,
        }
    }
}

impl SmallWriteConfig {
    #[must_use]
    pub fn policy(&self) -> SmallWritePolicy {
        SmallWritePolicy {
            conversion_enabled: self.conversion_enabled,
            mirror_copies: self.mirror_copies.unwrap_or(
                SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Shared).mirror_copies,
            ),
            conversion_data_num: self.ec_data,
            conversion_code_num: self.ec_code,
            memory_budget: self.memory_budget_bytes,
            queue_capacity: self.queue_capacity,
            min_pipelines: self.min_pipelines,
            max_pipelines: self.max_pipelines,
            max_batch_bytes: self.max_batch_bytes,
            chunk_capacity: self.chunk_capacity_bytes,
            small_strip_prefetch_count: self.small_strip_prefetch_count,
            ..SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::S3Shared)
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct S3Config {
    /// Overrides the legacy shared small-write policy for S3 only.
    pub small_write: Option<SmallWriteConfig>,
    pub listen: Option<String>,
    pub tenant: Option<String>,
    pub region: Option<String>,
    pub trusted_network: Option<bool>,
    pub list_scan_items: Option<usize>,
    pub list_scan_bytes: Option<usize>,
    pub continuation_ttl_seconds: Option<u64>,
    pub native_budget_bytes: Option<usize>,
    pub cleanup_backlog_limit: Option<u64>,
    pub cleanup_grace_ms: Option<u64>,
    pub cleanup_max_items_per_step: Option<usize>,
    pub ec_data: Option<usize>,
    pub ec_code: Option<usize>,
    pub max_chunk_size: Option<u64>,
    pub large_memory_budget_bytes: Option<usize>,
    pub large_prefetch_strips_per_chunk: Option<usize>,
    pub large_known_member_bytes: Option<usize>,
    pub large_prefetch_max_strips_per_batch: Option<usize>,
    pub large_parallel_strip_writes: Option<usize>,
    pub large_held_buffers: Option<usize>,
    pub large_chunk_preparation_depth: Option<usize>,
    pub large_mirror_copies: Option<u32>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct IcebergConfig {
    /// Caller credential for authenticated local management commands.
    pub command_token_file: Option<PathBuf>,
    /// Overrides the legacy shared small-write policy for Iceberg only.
    pub small_write: Option<SmallWriteConfig>,
    pub listen: Option<String>,
    pub native_budget_bytes: Option<usize>,
    pub ec_data: Option<usize>,
    pub ec_code: Option<usize>,
    pub max_chunk_size: Option<u64>,
    pub large_memory_budget_bytes: Option<usize>,
    pub large_prefetch_strips_per_chunk: Option<usize>,
    pub large_known_member_bytes: Option<usize>,
    pub large_prefetch_max_strips_per_batch: Option<usize>,
    pub large_parallel_strip_writes: Option<usize>,
    pub large_held_buffers: Option<usize>,
    pub large_chunk_preparation_depth: Option<usize>,
    pub large_mirror_copies: Option<u32>,
    /// Lifetime of a delegated table file grant; thirty minutes when absent.
    pub file_grant_ttl_ms: Option<u64>,
    pub gc: IcebergGcConfig,
}

/// Dataset's listener and read-admission limits. Dataset is optional so an
/// existing S3/Iceberg deployment keeps its current startup behavior.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct DatasetConfig {
    pub large_mirror_copies: Option<u32>,
    pub max_chunk_size: Option<u64>,
    /// Delay before reclaiming marked Datasets and Snapshots.
    pub reclaim_grace_seconds: u64,
    pub listen: Option<String>,
    pub max_in_flight: usize,
    pub max_batch_size: usize,
    pub request_timeout_seconds: u64,
}

impl Default for DatasetConfig {
    fn default() -> Self {
        Self {
            large_mirror_copies: None,
            max_chunk_size: None,
            reclaim_grace_seconds: 20 * 60,
            listen: None,
            max_in_flight: 8,
            max_batch_size: 10_000,
            request_timeout_seconds: 60,
        }
    }
}

impl AccessConfig {
    #[must_use]
    pub fn chunk_io_config(
        &self,
        seeds: Vec<String>,
        small_write: crowdb_chunk_client::SmallWritePolicy,
    ) -> crowdb_chunk_client::ChunkIoClientConfig {
        crowdb_chunk_client::ChunkIoClientConfig {
            management_seeds: seeds,
            diskio_connections_per_endpoint: self.common.diskio_connections_per_endpoint,
            diskio_rpc_workers: self.common.diskio_rpc_workers,
            small_write,
        }
    }

    #[must_use]
    pub fn dataset_large_write(&self) -> crowdb_chunk_client::LargeWritePolicy {
        let mut large = crowdb_access_dataset::ChunkPayloadStorage::large_policy(
            self.small_write.ec_data,
            self.small_write.ec_code,
            self.small_write.disk_block_bytes,
        );
        let layout = std::sync::Arc::make_mut(&mut large.client);
        layout.large_mirror_copies = self
            .dataset
            .large_mirror_copies
            .or_else(|| matches!(self.deployment.mode, DeploymentMode::Local).then_some(2));
        if let Some(limit) = self.dataset.max_chunk_size {
            layout.max_chunk_size = limit;
        }
        large
    }

    #[must_use]
    pub fn dataset_small_write(&self) -> SmallWritePolicy {
        let accepted = self.small_write.policy();
        let mut policy = SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::DatasetShared);
        policy.object_limit = self
            .dataset_large_write()
            .object_write_threshold(self.small_write.threshold_ratio)
            .saturating_sub(1)
            .max(1);
        policy.max_batch_bytes = policy.max_batch_bytes.max(policy.object_limit);
        policy.mirror_copies = accepted.mirror_copies;
        policy.conversion_enabled = accepted.conversion_enabled;
        policy.conversion_data_num = accepted.conversion_data_num;
        policy.conversion_code_num = accepted.conversion_code_num;
        policy
    }

    #[must_use]
    pub fn s3_small_write(&self) -> &SmallWriteConfig {
        self.s3.small_write.as_ref().unwrap_or(&self.small_write)
    }

    #[must_use]
    pub fn iceberg_small_write(&self) -> &SmallWriteConfig {
        self.iceberg.small_write.as_ref().unwrap_or(&self.small_write)
    }

    /// Resolves the active `FileIO` allocation layout including protocol-specific overrides.
    /// # Errors
    /// Returns invalid allocation geometry or limits from the chunk writer.
    pub fn iceberg_large_write(&self) -> Result<crowdb_chunk_client::LargeWritePolicy, String> {
        let small = self.iceberg_small_write();
        crowdb_access_iceberg::storage::IcebergLargeWriteSettings {
            ec_data: self.iceberg.ec_data.unwrap_or(small.ec_data),
            ec_code: self.iceberg.ec_code.unwrap_or(small.ec_code),
            disk_block_bytes: small.disk_block_bytes,
            mirror_copies: self.iceberg.large_mirror_copies,
            max_chunk_size: self.iceberg.max_chunk_size,
            memory_budget_bytes: self.iceberg.large_memory_budget_bytes,
            prefetch_strips_per_chunk: self.iceberg.large_prefetch_strips_per_chunk,
            known_member_bytes: self.iceberg.large_known_member_bytes,
            prefetch_max_strips_per_batch: self.iceberg.large_prefetch_max_strips_per_batch,
            parallel_strip_writes: self.iceberg.large_parallel_strip_writes,
            held_buffers: self.iceberg.large_held_buffers,
            chunk_preparation_depth: self.iceberg.large_chunk_preparation_depth,
        }
        .policy()
    }

    #[must_use]
    pub fn iceberg_file_grant_ttl_ms(&self) -> u64 {
        self.iceberg.file_grant_ttl_ms.unwrap_or(FILE_GRANT_TTL_MS)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct IcebergGcConfig {
    pub enabled: Option<bool>,
    pub interval_ms: Option<u64>,
    pub catalogs: Option<Vec<String>>,
    pub step_bytes: Option<u32>,
    pub step_ms: Option<u32>,
    pub page_items: Option<u16>,
    pub page_bytes: Option<u32>,
    pub concurrency: Option<u16>,
    pub retry_base_ms: Option<u32>,
    pub retry_max_ms: Option<u32>,
    pub corruption_attempts: Option<u16>,
    pub minimum_retention_ms: Option<u64>,
    pub kv_bytes: Option<u64>,
    pub kv_requests: Option<u32>,
    pub chunk_bytes: Option<u64>,
    pub chunk_requests: Option<u32>,
}

impl BaseConfig for AccessConfig {
    #[allow(clippy::too_many_lines)]
    fn validate(&self) -> Result<(), String> {
        self.common
            .chunk_kv_rpc
            .validate()
            .map_err(|error| error.to_string())?;
        if self.common.diskio_connections_per_endpoint == 0 || self.common.diskio_rpc_workers == 0 {
            return Err("common DiskIO connections and RPC workers must be nonzero".into());
        }
        if self.read.stream_slots == 0 || self.read.stream_slots > 64 {
            return Err("read.stream_slots must be between 1 and 64".into());
        }
        if self.read.stream_window_bytes < 64 * 1024 || self.read.stream_window_bytes > 1024 * 1024 {
            return Err("read.stream_window_bytes must be between 64 KiB and 1 MiB".into());
        }
        if self.read.global_stream_bytes < 1024 * 1024 || self.read.global_stream_bytes > u32::MAX as usize {
            return Err("read.global_stream_bytes must be at least 1 MiB and below 4 GiB".into());
        }
        if self.read.recovery_memory_bytes < 1024 * 1024
            || self.read.recovery_memory_bytes > u32::MAX as usize
        {
            return Err("read.recovery_memory_bytes must be between 1 MiB and 4 GiB".into());
        }
        self.validate_small_writes()?;
        if self.s3.ec_data == Some(0) || self.s3.ec_code == Some(0) {
            return Err("S3 EC data and code counts must be nonzero".into());
        }
        if self.s3.max_chunk_size == Some(0) || self.s3.native_budget_bytes == Some(0) {
            return Err("S3 chunk and native budgets must be nonzero".into());
        }
        if self.iceberg.native_budget_bytes == Some(0) {
            return Err("Iceberg native budget must be nonzero".into());
        }
        if self
            .iceberg
            .file_grant_ttl_ms
            .is_some_and(|ttl| !(MIN_FILE_GRANT_TTL_MS..=FILE_GRANT_TTL_MS).contains(&ttl))
        {
            return Err(format!(
                "iceberg.file_grant_ttl_ms must be between {MIN_FILE_GRANT_TTL_MS} and {FILE_GRANT_TTL_MS}"
            ));
        }
        self.validate_dataset()?;
        self.dataset_large_write()
            .client
            .validate()
            .map_err(|error| error.to_string())?;
        if self.iceberg.ec_data == Some(0)
            || self.iceberg.ec_code == Some(0)
            || self.iceberg.max_chunk_size == Some(0)
            || self.s3.large_memory_budget_bytes == Some(0)
            || self.s3.large_prefetch_strips_per_chunk == Some(0)
            || self.s3.large_prefetch_max_strips_per_batch == Some(0)
            || self.s3.large_parallel_strip_writes == Some(0)
            || self.s3.large_held_buffers == Some(0)
            || self.s3.large_chunk_preparation_depth == Some(0)
            || self.iceberg.large_memory_budget_bytes == Some(0)
            || self.iceberg.large_prefetch_strips_per_chunk == Some(0)
            || self.iceberg.large_prefetch_max_strips_per_batch == Some(0)
            || self.iceberg.large_parallel_strip_writes == Some(0)
            || self.iceberg.large_held_buffers == Some(0)
            || self.iceberg.large_chunk_preparation_depth == Some(0)
            || self.s3.large_mirror_copies == Some(0)
            || self.iceberg.large_mirror_copies == Some(0)
        {
            return Err("protocol large-write settings must be nonzero".into());
        }
        match self.deployment.mode {
            DeploymentMode::Production => {
                if self.deployment.max_node_failures != 1 {
                    return Err("production requires max_node_failures = 1".into());
                }
                if self.s3_small_write().policy().mirror_copies < 2
                    || self.iceberg_small_write().policy().mirror_copies < 2
                    || self.dataset_small_write().mirror_copies < 2
                    || self.dataset.large_mirror_copies == Some(1)
                    || self.s3.large_mirror_copies == Some(1)
                    || self.iceberg.large_mirror_copies == Some(1)
                {
                    return Err("production access writes require protected strips".into());
                }
            }
            DeploymentMode::Local => {
                if self.deployment.max_node_failures != 0 {
                    return Err("local requires max_node_failures = 0".into());
                }
                for config in [self.s3_small_write(), self.iceberg_small_write()] {
                    if config.conversion_enabled
                        || !matches!(config.policy().mirror_copies, 1 | 2)
                        || config.disk_block_bytes != 1024 * 1024
                    {
                        return Err(
                            "local requires one or two-copy 1 MiB mirror writes without conversion".into(),
                        );
                    }
                }
                if !matches!(self.dataset.large_mirror_copies, None | Some(1 | 2))
                    || !matches!(self.s3.large_mirror_copies, Some(1 | 2))
                    || !matches!(self.iceberg.large_mirror_copies, Some(1 | 2))
                {
                    return Err("local requires one or two-copy large mirror strips".into());
                }
            }
        }
        if self.s3.list_scan_items == Some(0)
            || self.s3.list_scan_bytes == Some(0)
            || self.s3.continuation_ttl_seconds == Some(0)
            || self.s3.cleanup_max_items_per_step == Some(0)
        {
            return Err("S3 object, listing, and cleanup limits must be nonzero".into());
        }
        let listeners = [
            self.s3.listen.as_deref(),
            self.iceberg.listen.as_deref(),
            self.health.listen.as_deref(),
            self.dataset.listen.as_deref(),
        ];
        let mut ports = std::collections::HashSet::new();
        for listen in listeners.into_iter().flatten() {
            let address = listen
                .parse::<std::net::SocketAddr>()
                .map_err(|error| error.to_string())?;
            if address.port() == 0 || !ports.insert(address.port()) {
                return Err("Access listeners require distinct, nonzero ports".into());
            }
        }
        Ok(())
    }
}

impl AccessConfig {
    fn validate_dataset(&self) -> Result<(), String> {
        if self.dataset.reclaim_grace_seconds == 0 {
            return Err("dataset.reclaim_grace_seconds must be positive".into());
        }
        if self.dataset.max_in_flight == 0 || self.dataset.max_in_flight > 64 {
            return Err("dataset.max_in_flight must be between 1 and 64".into());
        }
        if self.dataset.max_batch_size == 0
            || self.dataset.max_batch_size > crowdb_access_dataset::MAX_BATCH_SIZE
        {
            return Err("dataset.max_batch_size is outside Dataset bounds".into());
        }
        if self.dataset.request_timeout_seconds == 0 || self.dataset.request_timeout_seconds > 300 {
            return Err("dataset.request_timeout_seconds must be between 1 and 300".into());
        }
        Ok(())
    }

    fn validate_small_writes(&self) -> Result<(), String> {
        for config in [
            &self.small_write,
            self.s3_small_write(),
            self.iceberg_small_write(),
        ] {
            config
                .policy()
                .validate()
                .map_err(|error| format!("invalid small_write config: {error}"))?;
            if !config.threshold_ratio.is_finite()
                || config.threshold_ratio <= 0.0
                || config.threshold_ratio > 1.0
                || config.disk_block_bytes < 128 * 1024
                || config.disk_block_bytes > 1024 * 1024
                || !config.disk_block_bytes.is_power_of_two()
                || config.ec_data == 0
                || config.ec_data > 32
            {
                return Err("small_write strip capacity or threshold is invalid".into());
            }
        }
        Ok(())
    }
}

/// Remove a single `--config <path>` pair and load the named TOML file.
///
/// # Errors
/// Rejects duplicate or missing paths and invalid configuration files.
pub fn load_args(mut args: Vec<String>) -> Result<(AccessConfig, Vec<String>), String> {
    let positions: Vec<_> = args
        .iter()
        .enumerate()
        .filter(|(_, value)| *value == "--config")
        .map(|(index, _)| index)
        .collect();
    if positions.len() > 1 {
        return Err("--config may be specified only once".into());
    }
    let Some(index) = positions.first().copied() else {
        return Ok((AccessConfig::default(), args));
    };
    if index + 1 >= args.len() {
        return Err("--config requires a path".into());
    }
    let path = args.remove(index + 1);
    args.remove(index);
    let config =
        load_from_file(Path::new(&path)).map_err(|error| format!("failed to load {path}: {error}"))?;
    Ok((config, args))
}
