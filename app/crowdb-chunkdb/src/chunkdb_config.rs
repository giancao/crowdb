// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Configuration for the chunkdb server.

use std::net::SocketAddr;

use crowdb_common::config::BaseConfig;
use crowdb_protocol::{CHUNKDB_HTTP_BASE, CHUNKDB_RPC_BASE, PAXOS_KV_SERVER_MGMT_BASE};
use serde::{Deserialize, Serialize};

use crate::selector::FailureDomainPriority;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementMode {
    #[default]
    Protected,
    UnsafeColocated,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentMode {
    #[default]
    Production,
    Local,
    /// Legacy colocated EC fixtures; rejected by release builds.
    TestUnsafePlacement,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

/// Top-level configuration for a chunkdb instance.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChunkdbConfig {
    /// Optional explicit initialization; omitted on restart of an initialized cluster.
    #[serde(default)]
    pub hash_slot_bootstrap: Option<crowdb_protocol::chunk_hash_slot::ChunkHashSlotBootstrap>,
    #[serde(default)]
    pub deployment: DeploymentConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub topology: TopologyConfig,
    #[serde(default)]
    pub lifecycle: LifecycleConfig,
    #[serde(default)]
    pub placement: PlacementConfig,
    #[serde(default)]
    pub maintenance_scan: MaintenanceScanConfig,
    #[serde(default)]
    pub conversion: ConversionConfig,
    #[serde(default)]
    pub compaction: CompactionConfig,
    #[serde(default)]
    pub repair: RepairConfig,
    #[serde(default)]
    pub placement_repair: PlacementRepairConfig,
    #[serde(default)]
    pub placement_rebalance: PlacementRebalanceConfig,
    #[serde(default)]
    pub reservation: ReservationConfig,
    #[serde(default)]
    pub conversion_io: ConversionIoConfig,
    #[serde(default)]
    pub metrics: crowdb_common::config::MetricsConfig,
}

/// DiskIO transport used by background conversion and repair.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ConversionIoConfig {
    pub route_refresh_interval_ms: std::num::NonZeroU64,
    pub normal_connections_per_endpoint: usize,
    pub priority_connections_per_endpoint: usize,
    pub rpc_workers: u32,
}

impl Default for ConversionIoConfig {
    fn default() -> Self {
        Self {
            route_refresh_interval_ms: crowdb_common::config::default_route_refresh_interval_ms(),
            normal_connections_per_endpoint: 1,
            priority_connections_per_endpoint: 1,
            rpc_workers: 2,
        }
    }
}

/// Placement safety policy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlacementConfig {
    /// Select the protected or single-node colocated placement implementation.
    pub mode: PlacementMode,
    /// Permit EC layouts that exceed the safe per-node failure bound.
    pub allow_unsafe_ec: bool,
    /// Permit placement when one or more requested failure domains are not protected.
    pub allow_degraded_failure_domains: bool,
    /// Failure-domain ordering for new strips and policy-less replacements.
    pub failure_domain_priority: FailureDomainPriority,
}

impl ChunkdbConfig {
    /// The domain monitor this instance asks Group 0 to run for `ChunkDB`
    /// hash slot ownership. Every instance of a cluster must describe the same
    /// monitor.
    #[must_use]
    pub fn ownership_monitor_descriptor(&self) -> crowdb_protocol::chunk_kv::DomainMonitorDescriptor {
        use crowdb_protocol::chunk_kv::{DomainFailurePolicy, DomainMonitorDescriptor};
        let dead_after_ms = u64::from(self.server.ownership_dead_after_secs) * 1_000;
        DomainMonitorDescriptor {
            domain: "chunkdb".into(),
            service_registry_name: "chunkdb".into(),
            driver_version: 3,
            capability_version: 1,
            heartbeat_interval_ms: self.server.ownership_monitor_tick_ms,
            suspect_after_ms: u64::from(self.server.ownership_suspect_after_secs) * 1_000,
            dead_after_ms,
            lease_duration_ms: dead_after_ms + 5_000,
            max_clock_skew_ms: 1_000,
            self_fence_margin_ms: 1_000,
            failure_policy: DomainFailurePolicy::AutomaticSharedStorage,
            balance_policy: "dynamic-service-hash-slots-v1".into(),
            chunk_kv_range_balance: None,
        }
    }
}

impl BaseConfig for ChunkdbConfig {
    fn validate(&self) -> Result<(), String> {
        match self.deployment.mode {
            DeploymentMode::Production => {
                if self.deployment.max_node_failures != 1 {
                    return Err("production requires max_node_failures = 1".into());
                }
                if self.placement.mode != PlacementMode::Protected
                    || self.placement.allow_unsafe_ec
                    || self.placement.allow_degraded_failure_domains
                {
                    return Err("production deployment requires protected placement".into());
                }
            }
            DeploymentMode::Local => {
                if self.deployment.max_node_failures != 0 {
                    return Err("local requires max_node_failures = 0".into());
                }
                if self.placement.mode != PlacementMode::UnsafeColocated {
                    return Err("local requires explicit unsafe_colocated placement".into());
                }
                if self.conversion.enabled {
                    return Err("local must disable mirror-to-EC conversion".into());
                }
            }
            DeploymentMode::TestUnsafePlacement => {
                if !cfg!(debug_assertions) {
                    return Err("test_unsafe_placement is unavailable in release builds".into());
                }
            }
        }
        if self.server.rpc_workers == 0 {
            return Err("server.rpc_workers must be > 0".into());
        }
        if self.server.kv_server_mgmt_seeds.is_empty() {
            return Err("server.kv_server_mgmt_seeds must not be empty".into());
        }
        if self.server.http_listen_addr.parse::<SocketAddr>().is_err() {
            return Err(format!(
                "server.http_listen_addr {:?} is not a valid SocketAddr",
                self.server.http_listen_addr,
            ));
        }
        if self.server.rpc_listen_addr.parse::<SocketAddr>().is_err() {
            return Err(format!(
                "server.rpc_listen_addr {:?} is not a valid SocketAddr",
                self.server.rpc_listen_addr,
            ));
        }
        if self.topology.refresh_interval_secs == 0 {
            return Err("topology.refresh_interval_secs must be > 0".into());
        }
        self.server.validate_timing()?;
        if self.server.kv_pool_size == 0
            || self.server.kv_rpc_workers == 0
            || self.server.diskdb_pool_size == 0
            || self.server.diskdb_rpc_workers == 0
        {
            return Err("server client pool sizes and RPC workers must be > 0".into());
        }
        self.lifecycle.validate()?;
        self.maintenance_scan.validate()?;
        self.conversion.validate()?;
        self.compaction.validate()?;
        self.repair.validate()?;
        self.placement_repair.validate()?;
        self.placement_rebalance.validate()?;
        self.reservation.validate()?;
        if self.conversion_io.normal_connections_per_endpoint == 0
            || self.conversion_io.priority_connections_per_endpoint == 0
            || self.conversion_io.rpc_workers == 0
        {
            return Err("conversion_io connections and RPC workers must be > 0".into());
        }
        Ok(())
    }
}

/// Unified periodic slow scan configuration shared across repair,
/// placement-repair, conversion, compaction, and placement-rebalance checkers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MaintenanceScanConfig {
    /// Sleep duration between consecutive `list_chunks` batches.
    pub interval_secs: u64,
    /// Number of chunks fetched per scan batch.
    pub batch_size: u32,
}

impl Default for MaintenanceScanConfig {
    fn default() -> Self {
        Self {
            interval_secs: 20,
            batch_size: 256,
        }
    }
}

impl MaintenanceScanConfig {
    fn validate(&self) -> Result<(), String> {
        if self.interval_secs == 0 {
            return Err("maintenance_scan.interval_secs must be > 0".into());
        }
        if self.batch_size == 0 {
            return Err("maintenance_scan.batch_size must be > 0".into());
        }
        Ok(())
    }
}

/// Low-rate cross-disk-group placement rebalance policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PlacementRebalanceConfig {
    pub enabled: bool,
    /// Minimum cooldown seconds between initiated cross-disk-group moves.
    pub scan_interval_secs: u64,
    pub imbalance_threshold_pct: u32,
    pub hysteresis_secs: u64,
    pub min_target_free_bytes: u64,
    pub max_moves_per_cycle: u32,
}

impl Default for PlacementRebalanceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            scan_interval_secs: 300,
            imbalance_threshold_pct: 20,
            hysteresis_secs: 900,
            min_target_free_bytes: 1 << 30,
            max_moves_per_cycle: 1,
        }
    }
}

impl PlacementRebalanceConfig {
    fn validate(&self) -> Result<(), String> {
        if self.scan_interval_secs == 0 {
            return Err("placement_rebalance.scan_interval_secs must be > 0".into());
        }
        if self.max_moves_per_cycle != 1 {
            return Err("placement_rebalance.max_moves_per_cycle must be 1".into());
        }
        if self.imbalance_threshold_pct > 100 {
            return Err("placement_rebalance.imbalance_threshold_pct must be <= 100".into());
        }
        Ok(())
    }
}

/// Bounded background convergence for temporarily degraded EC placement.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PlacementRepairConfig {
    pub enabled: bool,
    pub max_concurrency: usize,
}

impl Default for PlacementRepairConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_concurrency: 2,
        }
    }
}

impl PlacementRepairConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_concurrency == 0 {
            return Err("placement_repair.max_concurrency must be > 0".into());
        }
        Ok(())
    }
}

/// Cluster-wide reservation capacity divided deterministically among live
/// ChunkDB instances. The sum of instance shares never exceeds either limit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ReservationConfig {
    pub max_blocks: u64,
    pub max_bytes: u64,
    pub scan_interval_secs: u64,
}

impl Default for ReservationConfig {
    fn default() -> Self {
        Self {
            max_blocks: 1_048_576,
            max_bytes: 1_u64 << 40,
            scan_interval_secs: 1,
        }
    }
}

impl ReservationConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_blocks == 0 || self.max_bytes == 0 {
            return Err("reservation max_blocks and max_bytes must be > 0".into());
        }
        if self.scan_interval_secs == 0 {
            return Err("reservation.scan_interval_secs must be > 0".into());
        }
        Ok(())
    }
}

/// Background repair policy for strips marked unavailable by readers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RepairConfig {
    pub enabled: bool,
    /// Test/development escape hatch for clusters without a spare failure domain.
    pub allow_unsafe_placement: bool,
    pub max_concurrency: usize,
    pub memory_bytes: usize,
    #[serde(default = "default_ad_hoc_jobs")]
    pub ad_hoc_max_concurrency: usize,
}

const fn default_ad_hoc_jobs() -> usize {
    32
}

impl Default for RepairConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            allow_unsafe_placement: false,
            max_concurrency: 32,
            memory_bytes: 512 * 1024 * 1024,
            ad_hoc_max_concurrency: default_ad_hoc_jobs(),
        }
    }
}

impl RepairConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_concurrency == 0 {
            return Err("repair.max_concurrency must be > 0".into());
        }
        if self.memory_bytes == 0 || self.memory_bytes > u32::MAX as usize {
            return Err("repair.memory_bytes must be in 1..=u32::MAX".into());
        }
        if self.ad_hoc_max_concurrency == 0 {
            return Err("repair.ad_hoc_max_concurrency must be positive".into());
        }
        Ok(())
    }
}

/// Background mirror-to-EC conversion policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ConversionConfig {
    /// Run automatic conversion scans. Manual triggers remain available.
    pub enabled: bool,
    pub data_num: u32,
    pub code_num: u32,
    pub min_seal_age_secs: u64,
    pub min_mirror_strips: u32,
    pub max_concurrency: usize,
    pub max_bandwidth_mbps: u64,
    #[serde(default = "default_conversion_task_lease_secs")]
    pub task_lease_secs: u64,
}

const fn default_conversion_task_lease_secs() -> u64 {
    30
}

impl Default for ConversionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            data_num: 8,
            code_num: 4,
            min_seal_age_secs: 3_600,
            min_mirror_strips: 8,
            max_concurrency: 4,
            max_bandwidth_mbps: 50,
            task_lease_secs: 30,
        }
    }
}

impl ConversionConfig {
    fn validate(&self) -> Result<(), String> {
        if self.data_num == 0 || self.code_num == 0 {
            return Err("conversion data_num and code_num must be > 0".into());
        }
        if self.min_mirror_strips < self.data_num {
            return Err("conversion.min_mirror_strips must be >= data_num".into());
        }
        if self.max_concurrency == 0 {
            return Err("conversion.max_concurrency must be > 0".into());
        }
        if self.max_bandwidth_mbps == 0 {
            return Err("conversion.max_bandwidth_mbps must be > 0".into());
        }
        if self.task_lease_secs == 0 {
            return Err("conversion.task_lease_secs must be > 0".into());
        }
        Ok(())
    }
}

/// Background sealed shared-chunk compaction policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CompactionConfig {
    pub enabled: bool,
    /// Maximum strip live ratio (1..=99) eligible for compaction.
    pub max_live_ratio_percent: u32,
    /// Minimum net 1-unit blocks reclaimed to trigger EC strip collapse or merge.
    pub min_ec_reclaim_blocks: u32,
    /// Minimum net 1-unit blocks reclaimed to trigger mirror strip merge.
    pub min_mirror_reclaim_blocks: u32,
    pub max_concurrency: usize,
    pub max_bandwidth_mbps: u64,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_live_ratio_percent: 50,
            min_ec_reclaim_blocks: 3,
            min_mirror_reclaim_blocks: 1,
            max_concurrency: 2,
            max_bandwidth_mbps: 100,
        }
    }
}

impl CompactionConfig {
    fn validate(&self) -> Result<(), String> {
        if self.max_live_ratio_percent == 0 || self.max_live_ratio_percent >= 100 {
            return Err("compaction.max_live_ratio_percent must be in 1..=99".into());
        }
        if self.min_ec_reclaim_blocks == 0 || self.min_mirror_reclaim_blocks == 0 {
            return Err("compaction reclaim thresholds must be > 0".into());
        }
        if self.max_concurrency == 0 {
            return Err("compaction.max_concurrency must be > 0".into());
        }
        if self.max_bandwidth_mbps == 0 {
            return Err("compaction.max_bandwidth_mbps must be > 0".into());
        }
        Ok(())
    }
}

/// Server listeners, identity and client transport configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    #[serde(default = "crowdb_common::config::default_route_refresh_interval_ms")]
    pub route_refresh_interval_ms: std::num::NonZeroU64,
    /// crowdb-rpc I/O workers serving this process.
    #[serde(default = "default_rpc_workers")]
    pub rpc_workers: u32,
    pub http_listen_addr: String,
    /// crowdb-rpc listen address, separate from the HTTP listener.
    #[serde(default = "default_rpc_listen_addr")]
    pub rpc_listen_addr: String,
    pub instance_id: Option<String>,
    pub kv_server_mgmt_seeds: Vec<String>,
    /// KV client connections kept per endpoint.
    #[serde(default = "default_client_pool_size")]
    pub kv_pool_size: usize,
    /// crowdb-rpc I/O workers used by the KV client.
    #[serde(default = "default_client_rpc_workers")]
    pub kv_rpc_workers: u32,
    /// DiskDB client connections kept per endpoint.
    #[serde(default = "default_client_pool_size")]
    pub diskdb_pool_size: usize,
    /// crowdb-rpc I/O workers used by the DiskDB client.
    #[serde(default = "default_client_rpc_workers")]
    pub diskdb_rpc_workers: u32,
    /// Service-registry keep-alive interval in seconds. 0 disables
    /// registration (the binding monitor will not see this instance).
    /// Default: 10.
    #[serde(default = "default_keepalive_interval_secs")]
    pub keepalive_interval_secs: u32,
    /// Seconds until the next attempt after a heartbeat that was not
    /// written. Default: 1.
    #[serde(default = "default_keepalive_retry_interval_secs")]
    pub keepalive_retry_interval_secs: u32,
    /// Seconds readers count this instance as live after a heartbeat;
    /// written into its registration. Must exceed `keepalive_interval_secs +
    /// keepalive_retry_interval_secs`, so that one heartbeat that was not
    /// written is retried before the registration expires. To stay live
    /// across a Group 0 election it must also cover the election time of
    /// Group 0, five seconds with the default lease and election timeout;
    /// that part depends on the KV servers and is not checked here.
    /// Default: 20.
    #[serde(default = "default_keepalive_ttl_secs")]
    pub keepalive_ttl_secs: u32,
    /// Tick of the `ChunkDB` domain monitor under dynamic service ownership,
    /// in milliseconds. The monitor moves at most 64 hash slots a tick: the hash slots
    /// of an owner that stopped move after its dead threshold plus one tick
    /// for every 64 of them. Must not exceed `ownership_suspect_after_secs`.
    /// Default: 1000.
    #[serde(default = "default_ownership_monitor_tick_ms")]
    pub ownership_monitor_tick_ms: u64,
    /// Seconds without a heartbeat after which the domain monitor gives this
    /// instance no further hash slots. Must exceed `keepalive_interval_secs +
    /// keepalive_retry_interval_secs`. To keep a live instance from becoming
    /// suspect across a Group 0 election it must also cover the election
    /// time of Group 0, five seconds with the default lease and election
    /// timeout; that part depends on the KV servers and is not checked here.
    /// Every instance of a cluster uses the same value. Default: 20.
    #[serde(default = "default_ownership_suspect_after_secs")]
    pub ownership_suspect_after_secs: u32,
    /// Seconds without a heartbeat after which the domain monitor moves the
    /// hash slots of this instance to other instances. Must not be below
    /// `ownership_suspect_after_secs`. Every instance of a cluster uses the
    /// same value. Default: 30.
    #[serde(default = "default_ownership_dead_after_secs")]
    pub ownership_dead_after_secs: u32,
}

impl ServerConfig {
    fn validate_timing(&self) -> Result<(), String> {
        if self.keepalive_interval_secs != 0
            && (self.keepalive_retry_interval_secs == 0
                || u64::from(self.keepalive_ttl_secs)
                    <= u64::from(self.keepalive_interval_secs)
                        + u64::from(self.keepalive_retry_interval_secs))
        {
            return Err(
                "server.keepalive_ttl_secs must exceed keepalive_interval_secs + a positive keepalive_retry_interval_secs"
                    .into(),
            );
        }
        if self.keepalive_interval_secs != 0
            && u64::from(self.ownership_suspect_after_secs)
                <= u64::from(self.keepalive_interval_secs) + u64::from(self.keepalive_retry_interval_secs)
        {
            return Err(
                "server.ownership_suspect_after_secs must exceed keepalive_interval_secs + keepalive_retry_interval_secs"
                    .into(),
            );
        }
        if self.ownership_dead_after_secs < self.ownership_suspect_after_secs {
            return Err(
                "server.ownership_dead_after_secs must not be below ownership_suspect_after_secs".into(),
            );
        }
        if self.ownership_monitor_tick_ms == 0
            || self.ownership_monitor_tick_ms > u64::from(self.ownership_suspect_after_secs) * 1_000
        {
            return Err(
                "server.ownership_monitor_tick_ms must be positive and within ownership_suspect_after_secs"
                    .into(),
            );
        }
        Ok(())
    }
}

const fn default_client_pool_size() -> usize {
    1
}

const fn default_rpc_workers() -> u32 {
    2
}

const fn default_client_rpc_workers() -> u32 {
    2
}

fn default_keepalive_interval_secs() -> u32 {
    10
}

fn default_keepalive_retry_interval_secs() -> u32 {
    1
}

fn default_keepalive_ttl_secs() -> u32 {
    20
}

fn default_ownership_monitor_tick_ms() -> u64 {
    1_000
}

fn default_ownership_suspect_after_secs() -> u32 {
    20
}

fn default_ownership_dead_after_secs() -> u32 {
    30
}

fn default_rpc_listen_addr() -> String {
    format!("0.0.0.0:{CHUNKDB_RPC_BASE}")
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            route_refresh_interval_ms: crowdb_common::config::default_route_refresh_interval_ms(),
            rpc_workers: default_rpc_workers(),
            http_listen_addr: format!("0.0.0.0:{CHUNKDB_HTTP_BASE}"),
            rpc_listen_addr: default_rpc_listen_addr(),
            instance_id: None,
            kv_server_mgmt_seeds: vec![format!("http://127.0.0.1:{PAXOS_KV_SERVER_MGMT_BASE}")],
            kv_pool_size: default_client_pool_size(),
            kv_rpc_workers: default_client_rpc_workers(),
            diskdb_pool_size: default_client_pool_size(),
            diskdb_rpc_workers: default_client_rpc_workers(),
            keepalive_interval_secs: default_keepalive_interval_secs(),
            keepalive_retry_interval_secs: default_keepalive_retry_interval_secs(),
            keepalive_ttl_secs: default_keepalive_ttl_secs(),
            ownership_monitor_tick_ms: default_ownership_monitor_tick_ms(),
            ownership_suspect_after_secs: default_ownership_suspect_after_secs(),
            ownership_dead_after_secs: default_ownership_dead_after_secs(),
        }
    }
}

/// Topology cache refresh configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TopologyConfig {
    /// Seconds between two refreshes of the topology snapshot. A refresh is
    /// also when the liveness of every `DiskIO` registration is sampled, so
    /// the interval stays well inside the registration TTL of `DiskIO`.
    /// Default: 1.
    pub refresh_interval_secs: u32,
}

impl Default for TopologyConfig {
    fn default() -> Self {
        Self {
            refresh_interval_secs: 1,
        }
    }
}

/// Lifecycle lock + cache configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LifecycleConfig {
    /// Max entries in the chunk payload cache.
    pub cache_capacity: usize,
    /// Reap idle chunk locks every N seconds.
    pub sweep_chunk_lock_interval_secs: u32,
    /// Warn if a chunk lock is held longer than N milliseconds.
    pub lock_hold_warn_threshold_ms: u64,
    /// Minimum lifetime of a retired strip layout before block reuse.
    #[serde(default = "default_layout_validity_ms")]
    pub layout_validity_ms: u64,
    /// How long an Active chunk stays with a writer that has stopped
    /// confirming. The finalizer takes the chunk this long after the last
    /// renewal; a writer's mutation renews from four fifths of it and is
    /// refused one clock skew and one fence margin before it runs out.
    #[serde(default = "default_writer_liveness_ms")]
    pub writer_liveness_ms: u64,
    /// The oldest write this `ChunkDB` takes a `DiskIO` to still admit. The
    /// finalizer waits it out after a writer's deadline, and blocks of a
    /// retired layout stay allocated for it after the layout's validity. It
    /// must not be less than the `max_write_request_age_ms` of any `DiskIO`
    /// of the cluster; a larger value only seals and frees later.
    #[serde(default = "default_max_write_request_age_ms")]
    pub max_write_request_age_ms: u64,
}

const fn default_layout_validity_ms() -> u64 {
    30_000
}

const fn default_writer_liveness_ms() -> u64 {
    crate::lifecycle::DEFAULT_WRITER_LIVENESS_MS
}

const fn default_max_write_request_age_ms() -> u64 {
    crate::lifecycle::DEFAULT_WRITE_REQUEST_AGE_MS
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            cache_capacity: 10_000,
            sweep_chunk_lock_interval_secs: 60,
            lock_hold_warn_threshold_ms: 1000,
            layout_validity_ms: default_layout_validity_ms(),
            writer_liveness_ms: default_writer_liveness_ms(),
            max_write_request_age_ms: default_max_write_request_age_ms(),
        }
    }
}

impl LifecycleConfig {
    fn validate(&self) -> Result<(), String> {
        if self.cache_capacity == 0 {
            return Err("lifecycle.cache_capacity must be > 0".into());
        }
        if self.sweep_chunk_lock_interval_secs == 0 {
            return Err("lifecycle.sweep_chunk_lock_interval_secs must be > 0".into());
        }
        if self.layout_validity_ms == 0 {
            return Err("lifecycle.layout_validity_ms must be > 0".into());
        }
        if self.writer_liveness_ms < crate::lifecycle::MIN_WRITER_LIVENESS_MS {
            return Err(format!(
                "lifecycle.writer_liveness_ms must be at least {}",
                crate::lifecycle::MIN_WRITER_LIVENESS_MS
            ));
        }
        if self.max_write_request_age_ms == 0 {
            return Err("lifecycle.max_write_request_age_ms must be > 0".into());
        }
        Ok(())
    }
}
