// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Static configuration profiles for the Paxos retry budget, server
//! lifecycle, and per-group leader-election / heartbeat / lease tunables.
//!
//! All values here are compile-time `const`s exposed via `DEFAULT`
//! constants and `for_tests` constructors; runtime overrides happen at
//! the call sites (`crowdb-paxos-kv-server` CLI, testkit harness) before the
//! group is wrapped in an `Arc`.

pub use crowdb_tree_ffi::{
    TreeBindingConfig, TreeEngineConfig, TreeHostConfig, TreeResourceConfig, TreeRuntimeConfig,
};

use std::path::{Path, PathBuf};

use crowdb_common::config::BaseConfig;

use crate::wal::pipeline_backend::WalBlockAlignment;

/// Paxos retry configuration (all fields static — bind at group
/// creation).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct PaxosConfig {
    /// static: max paxos retries.
    pub max_paxos_retries: usize,
    /// static: max slot retries.
    pub max_slot_retries: usize,
    /// static: retry base backoff in milliseconds.
    pub retry_base_backoff_ms: u64,
    /// static: maximum concurrent proposals, including admitted native apply
    /// after an asynchronous Chosen reply. A full window queues or rejects
    /// according to `reject_on_inflight_window_full`, before slot allocation.
    pub max_inflight_proposals: usize,
    /// static: when `true`, a full inflight window fails fast with
    /// `ProposeResult::Busy` (test-only). When `false` (default), the
    /// caller blocks on `acquire().await` until a permit is freed.
    pub reject_on_inflight_window_full: bool,
    /// static: max ops per coalesced batch. `0` disables coalescing
    /// (one proposal per key). Default 32.
    pub coalesce_max_keys: usize,
    /// static: R45b drain threshold — skip draining the pending batch in
    /// `coalesce_drain_after_round` when the number of other coalesced rounds
    /// is at or above this value. Default `1`.
    pub coalesce_drain_threshold: usize,
}

impl PaxosConfig {
    pub const DEFAULT: Self = Self {
        max_paxos_retries: 3,
        max_slot_retries: 3,
        retry_base_backoff_ms: 5,
        max_inflight_proposals: 32,
        reject_on_inflight_window_full: false,
        coalesce_max_keys: 32,
        coalesce_drain_threshold: 1,
    };
}

impl Default for PaxosConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Server-level configuration (all fields static — bind at startup).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ServerConfig {
    /// static: number of socket I/O workers per client or peer transport.
    #[serde(default = "default_rpc_workers")]
    pub rpc_workers: u32,
    /// static: per-layer graceful-shutdown timeout in milliseconds.
    /// Shutdowns that take longer almost always indicate a stuck task and are
    /// better force-cleaned than waited on.
    pub shutdown_timeout_ms: u64,
    /// static: byte budget for scan responses: caps the total key+value
    /// bytes in one unary `KvScanResponse` so every page is provably
    /// bounded regardless of value sizes. The engine always returns at
    /// least one entry even if it alone exceeds the budget (so the
    /// client makes progress). Default 3.5 MiB leaves ~0.5 MiB for
    /// proto framing under the default 4 MiB limit
    /// `max_decoding_message_size`; tune down for low-latency
    /// interactive scans or up for bulk-export workloads (stay below
    /// the RPC frame ceiling). With the custom Rust RPC the ceiling
    /// may change — only this default's constraint value needs
    /// revisiting, not the knob itself.
    pub scan_byte_budget: usize,
    /// static: number of crowdb-rpc connections per peer endpoint for
    /// inter-server consensus RPCs (Prepare/Accept/Heartbeat etc).
    /// Round-robined to distribute send-queue pressure. Default 2;
    /// raise to 4 for high-concurrency benchmarks.
    pub peer_pool_size: usize,
    /// static: enable Nagle's algorithm (disable `TCP_NODELAY`) on RPC
    /// connections. Default false (Nagle off). Nagle degrades Paxos
    /// latency — leave off unless coalescing tiny frames on a WAN.
    pub enable_nagle: bool,
    /// static: enable `TCP_QUICKACK` on RPC connections (Linux only).
    /// Default false. Set true to break the Nagle + delayed-ACK deadlock
    /// when Nagle is enabled. Adds a setsockopt per read.
    pub quickack: bool,
    /// static: event-write mode — `submit()` enqueues to the I/O worker
    /// instead of calling `writev()` directly. Coalesces multiple frames
    /// into one writev at the cost of ~20-40us epoll wake latency.
    /// Default false. Enable for high-concurrency write workloads.
    pub event_write: bool,
    /// static: per-connection send queue capacity (backpressure bound).
    /// Default 4096. Raise if `enqueue_send` failures appear under load.
    pub send_queue_capacity: u32,
    /// Maximum snapshot payload bytes returned by one Read RPC.
    pub snapshot_chunk_bytes: usize,
    /// Maximum number of pinned snapshot exports owned by this store.
    pub snapshot_source_sessions: usize,
    /// Idle lifetime of a source snapshot session.
    pub snapshot_session_lease_ms: u64,
    /// Maximum number of fresh Begin attempts during a new-member join.
    pub snapshot_restart_attempts: usize,
    /// static: seconds between two heartbeats of this server's registration
    /// in Group 0. 0 writes no registration.
    pub keepalive_interval_secs: u64,
    /// static: seconds between attempts while a heartbeat is not written.
    pub keepalive_retry_interval_secs: u64,
    /// static: seconds readers count this server as live after a heartbeat;
    /// written into its registration. Must exceed the heartbeat interval
    /// plus the retry interval plus the election time of Group 0 (lease
    /// duration plus upper election timeout), so that a heartbeat missed
    /// while Group 0 elects a leader is retried before the registration
    /// expires.
    pub keepalive_ttl_secs: u64,
    /// static: seconds between two discoveries of the persisted domain
    /// monitor descriptors. 0 runs no domain monitor. Drivers tick at the
    /// interval of their own descriptor.
    pub binding_monitor_interval_secs: u64,
    /// Time between Group 0 scans for submitted membership operations.
    pub membership_scan_interval_ms: u64,
    /// Minimum time between scans for replicas left behind by removals.
    pub membership_cleanup_interval_ms: u64,
    /// Interval for checking leadership and current operation progress.
    pub membership_watch_interval_ms: u64,
    /// Minimum time between same-step progress reports and cancellation checks.
    pub membership_report_interval_ms: u64,
    /// Time to elect a replacement leader after stepping down during removal.
    pub membership_step_down_election_ms: u64,
}

impl ServerConfig {
    pub const DEFAULT: Self = Self {
        rpc_workers: 2,
        shutdown_timeout_ms: 10_000,
        scan_byte_budget: 3 * 1024 * 1024 + 512 * 1024, // 3.5 MiB
        peer_pool_size: 2,
        enable_nagle: false,
        quickack: false,
        event_write: false,
        send_queue_capacity: 4096,
        snapshot_chunk_bytes: 1024 * 1024,
        snapshot_source_sessions: 4,
        snapshot_session_lease_ms: 30_000,
        snapshot_restart_attempts: 3,
        keepalive_interval_secs: 10,
        keepalive_retry_interval_secs: 1,
        keepalive_ttl_secs: 20,
        binding_monitor_interval_secs: 1,
        membership_scan_interval_ms: 250,
        membership_cleanup_interval_ms: 30_000,
        membership_watch_interval_ms: 200,
        membership_report_interval_ms: 2_000,
        membership_step_down_election_ms: 15_000,
    };
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const fn default_true() -> bool {
    true
}

const fn default_rpc_workers() -> u32 {
    ServerConfig::DEFAULT.rpc_workers
}

/// WAL configuration for a single consensus group.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct WalConfig {
    /// static: directories to distribute WAL segments across.
    pub wal_disks: Vec<PathBuf>,
    /// static: target segment size before rotation (bytes). Default 64 MiB.
    pub wal_segment_size: u64,
    /// static: durable flush batch size trigger (bytes). Default 64 KiB.
    pub wal_flush_batch_bytes: usize,
    /// dynamic: safety-net timer that wakes the idle writer every
    /// `watchdog` ms to drain any queued records in case of a missed
    /// wake ("just in case for bugs"). Default 100 ms.
    pub wal_flush_watchdog_ms: u64,
    /// dynamic: disk-pressure watermark for eager GC. Default 80%.
    pub wal_disk_high_watermark_pct: u8,
    /// dynamic: forensics retention grace period (seconds). Default 3600
    /// (1 hour).
    pub wal_min_retention_secs: u64,
    /// dynamic: GC scan cadence (seconds). Default 30.
    pub gc_tick_secs: u64,
    /// static: whether the WAL backend uses block-aligned I/O (SSD/NVMe
    /// under `O_DIRECT`). When `false` (default), the file backend is
    /// used with byte-addressable media (RAM/SCM/PMEM). When `true`, a
    /// block pipeline is selected and `wal_io_unit_bytes` controls the
    /// alignment unit.
    pub wal_aligned: bool,
    /// static: SSD/NVMe I/O unit size in bytes. Only used when
    /// `wal_aligned` is `true`. Common values: 512 (logical sector),
    /// 4096 (default 4 KiB), 8192, 16384, 65536. Must be a power of
    /// two.
    pub wal_io_unit_bytes: usize,
    /// static: skip the durable `fdatasync` on every write batch.
    /// Records are still written to the segment file, but the flush is
    /// not durable. Unsafe for production — only for benchmark
    /// path-overhead isolation. Default `false`.
    pub wal_skip_fsync: bool,
}

impl WalConfig {
    #[must_use]
    pub fn with_root(wal_root: impl Into<PathBuf>) -> Self {
        Self {
            wal_disks: vec![wal_root.into()],
            ..Self::default()
        }
    }

    pub fn set_root(&mut self, wal_root: impl Into<PathBuf>) {
        self.wal_disks = vec![wal_root.into()];
    }

    /// Construct the `WalBlockAlignment` implied by this config.
    /// Returns `Unaligned` when `wal_aligned` is false, otherwise
    /// `Aligned { io_unit_bytes: wal_io_unit_bytes }`.
    #[must_use]
    pub(crate) fn alignment(&self) -> WalBlockAlignment {
        if self.wal_aligned {
            WalBlockAlignment::Aligned {
                io_unit_bytes: self.wal_io_unit_bytes,
            }
        } else {
            WalBlockAlignment::Unaligned
        }
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            wal_disks: vec![PathBuf::from("waldata")],
            wal_segment_size: 64 * 1024 * 1024,
            wal_flush_batch_bytes: 64 * 1024,
            wal_flush_watchdog_ms: 100,
            wal_disk_high_watermark_pct: 80,
            wal_min_retention_secs: 3600,
            gc_tick_secs: 30,
            wal_aligned: false,
            wal_io_unit_bytes: WalBlockAlignment::DEFAULT_IO_UNIT_BYTES,
            wal_skip_fsync: false,
        }
    }
}

/// Leader-election / heartbeat / lease tunables (all fields static —
/// bind at group creation; per group).
///
/// All time values are milliseconds, stored as `u64`. The election driver
/// converts to `Duration` at the consumption site.
///
/// Defaults target a single-datacenter deployment with NTP-disciplined
/// clocks. Rationale and cross-DC / WAN override profile documented
/// in the leader-election sub-design.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct PxElectionConfig {
    /// Whether `PreVote` rounds protect against partition-rejoin disruption.
    pub prevote_enabled: bool,
    /// Leader's heartbeat tick interval.
    pub heartbeat_interval_ms: u64,
    /// Lower bound of the follower's randomized election deadline.
    pub election_min_ms: u64,
    /// Upper bound of the follower's randomized election deadline.
    pub election_max_ms: u64,
    /// Election-side lease duration; also the follower's `vote_lockout_until`
    /// extension on every heartbeat.
    pub lease_duration_ms: u64,
    /// Maximum admissible clock skew across the cluster. Subtracted from the
    /// leader's `lease_read_until` to remain safe under skew.
    pub max_clock_skew_ms: u64,
    /// Maximum concurrent slots in new-leader open-prefix recovery.
    pub bulk_prepare_window: u64,
    /// Test-only override: when `true`, the election driver task is not
    /// spawned. Used by `testkit::cluster::start_cluster` to keep legacy M1/M2
    /// tests deterministic (pinned leader via `set_leader_id`).
    pub election_driver_disabled: bool,
    /// Tick interval for the per-group engine-durability + WAL-GC
    /// maintenance loop (follow-up; see
    /// `cluster::group_maintenance`). Previously hardcoded as
    /// `group_maintenance::DEFAULT_MAINTENANCE_TICK`; now a normal
    /// per-group tunable like the other fields here.
    pub maintenance_tick_ms: u64,
    /// Minimum slot advance since the last durable snapshot before
    /// `persist_snapshot()` is called again. `flush()` still runs every
    /// tick; this only gates the expensive disk-write path.
    pub snapshot_slot_threshold: u64,
    /// Maximum wall-clock time since the last durable snapshot before
    /// `persist_snapshot()` is called again, in milliseconds. Ensures a
    /// low-write-rate replica still checkpoints periodically.
    pub snapshot_time_threshold_ms: u64,
    /// Gap 5 step 4: number of flushes since the last durable snapshot
    /// before `persist_snapshot()` is called, regardless of the slot/time
    /// thresholds. Proxy for "enough new data has landed in L1 to be
    /// worth persisting". At 16 MiB/flush × 10 = 160 MiB of new L1 data
    /// before a snapshot. `0` disables the flush-count trigger.
    pub snapshot_flush_count_threshold: u64,
    /// Maximum wall-clock interval between WAL durable flushes, in
    /// milliseconds. The maintenance loop forces `wal.flush_all()`
    /// (real `fsync`) when this interval elapses, so WAL data is
    /// persisted even with `node.wal_skip_fsync`. `0` disables periodic WAL
    /// flush (WAL is still flushed on shutdown).
    pub wal_flush_interval_ms: u64,
    /// Per-RPC deadline for peer consensus calls, in milliseconds. A hung
    /// peer cannot stall proposal, election, or recovery indefinitely.
    #[serde(alias = "learner_stream_rpc_timeout_ms")]
    pub peer_rpc_timeout_ms: u64,
    /// Cadence for block-level merge GC: wall-clock interval
    /// between `compact_sparse_blocks` passes in the maintenance loop.
    /// `0` disables the cadence (snapshot folding still runs). The
    /// per-pass byte budget and sparse-block threshold are wired into
    /// the crowdb-tree engine options at startup.
    pub merge_gc_interval_ms: u64,
}

impl PxElectionConfig {
    /// Production / single-DC default.
    ///
    /// Heartbeat 150 ms / election 1–2 s / lease 3 s. Follows etcd's
    /// production defaults (100 ms heartbeat, 1 s election) with a slightly
    /// conservative heartbeat for disk-fsync jitter. Lease ≥ `election_max`
    /// + `clock_skew` (2000 + 500 = 2500) ensures leader-lease safety.
    pub const DEFAULT: Self = Self {
        prevote_enabled: true,
        heartbeat_interval_ms: 150,
        election_min_ms: 1000,
        election_max_ms: 2000,
        lease_duration_ms: 3000,
        max_clock_skew_ms: 500,
        bulk_prepare_window: 1024,
        election_driver_disabled: false,
        // Maintenance loop tick: pure watchdog now that flush and snapshot
        // are event-driven (auto-trigger on freeze / dirty-page count). Only
        // catches idle/low-write tails — sub-threshold memtables and dirty
        // pages that didn't trigger an auto-snapshot. 30s is a safe watchdog
        // interval; throughput is not gated by this.
        maintenance_tick_ms: 30_000,
        snapshot_slot_threshold: 100_000,
        snapshot_time_threshold_ms: 600_000,
        snapshot_flush_count_threshold: 10,
        wal_flush_interval_ms: 60_000,
        peer_rpc_timeout_ms: 2000,
        merge_gc_interval_ms: 0,
    };

    /// Aggressive timings for `#[tokio::test(start_paused = true)]` suites.
    ///
    /// Heartbeat 5 ms / election 30–60 ms / lease 25 ms. Not exposed on the
    /// `crowdb-paxos-kv-server` CLI.
    #[must_use]
    pub const fn for_tests() -> Self {
        Self {
            prevote_enabled: true,
            heartbeat_interval_ms: 5,
            election_min_ms: 30,
            election_max_ms: 60,
            lease_duration_ms: 25,
            max_clock_skew_ms: 1,
            bulk_prepare_window: 1024,
            election_driver_disabled: false,
            maintenance_tick_ms: 500,
            snapshot_slot_threshold: 1000,
            snapshot_time_threshold_ms: 1_000,
            snapshot_flush_count_threshold: 2,
            wal_flush_interval_ms: 0,
            peer_rpc_timeout_ms: 500,
            merge_gc_interval_ms: 0,
        }
    }

    /// E2E / Playwright + benchmark profile: fast election but stable
    /// under real scheduling jitter.
    ///
    /// Election 300–600 ms / heartbeat 100 ms / lease 800 ms. Matches the
    /// Raft paper's 150–300 ms suggestion with a 2× margin for localhost
    /// parallel-test load. Lease ≥ `election_max` + `clock_skew` (600 + 100
    /// = 700) ensures leader-lease safety. Maintenance tick 3 s, snapshot time threshold 9 s
    /// so a 15 s bench triggers exactly one time-threshold snapshot
    /// (at the third tick, t≈9 s) while exercising more flush/GC passes.
    /// Slot threshold 1,000,000 avoids slot-triggered snapshots firing
    /// on every tick at high throughput.
    #[must_use]
    pub const fn for_e2e() -> Self {
        Self {
            prevote_enabled: true,
            heartbeat_interval_ms: 100,
            election_min_ms: 300,
            election_max_ms: 600,
            lease_duration_ms: 800,
            max_clock_skew_ms: 100,
            bulk_prepare_window: 1024,
            election_driver_disabled: false,
            maintenance_tick_ms: 3_000,
            snapshot_slot_threshold: 1_000_000,
            snapshot_time_threshold_ms: 9_000,
            snapshot_flush_count_threshold: 0, // disabled for bench (slot threshold is high)
            wal_flush_interval_ms: 0,
            peer_rpc_timeout_ms: 1000,
            merge_gc_interval_ms: 0,
        }
    }
}

impl Default for PxElectionConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// A deployment-owned interval on a pre-sized file image or Linux block device.
/// Each UUID names one format generation. Array order selects WAL pipelines.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalIntervalConfig {
    pub path: PathBuf,
    pub start: u64,
    pub end: u64,
    pub uuid: [u8; 16],
    pub alignment: u32,
    pub block_bytes: u64,
}

/// What the party that starts a server decides for it: identity, listeners,
/// paths and storage backends. None of these is a tunable. On a node the
/// monitor writes them into the generated configuration file.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct NodeConfig {
    /// Accepted cluster identity used on every consensus RPC. Standalone test clusters may omit it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    /// Stable node identity published with the service-registry record.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<u64>,
    /// Instance ID of the service-registry keep-alive. Generated at the
    /// first start when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<u64>,
    /// Node root directory. The WAL (`waldata`), group configuration
    /// (`conf`), Tree data (`ctdata`) and default log directory (`log`) live
    /// under it. A server does not start without it.
    pub root: PathBuf,
    /// Root of the owning monitor, for authenticated member address recovery.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_root: Option<PathBuf>,
    /// HTTP management API bind address.
    pub management_addr: String,
    /// HTTP management API listen port.
    pub management_port: u16,
    /// Reachable address advertised in the Group 0 service registry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub management_advertise_addr: Option<std::net::IpAddr>,
    /// RPC listen ports, one for each store in the order stores are created.
    pub rpc_ports: Vec<u16>,
    /// HTTP management seeds for discovering Group 0 when this node does not
    /// host it.
    pub group0_management_seeds: Vec<String>,
    /// Tree page store: `block` or `mem-block`.
    pub kv_backend: String,
    /// WAL I/O backend: `local-volume`, `block-device`, `file`, `uring` or `mem-block`.
    pub wal_backend: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub local_intervals: Vec<LocalIntervalConfig>,
    /// Skip the durable fdatasync of the WAL.
    pub wal_skip_fsync: bool,
    /// Stores created on the first start over an empty root, with `groups`
    /// in each and `replica` as the local replica. Test and measurement
    /// environments use these; a node's stores come from Group 0.
    pub stores: Vec<u64>,
    pub groups: Vec<u64>,
    pub replica: u64,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            cluster_id: None,
            node_id: None,
            instance_id: None,
            root: PathBuf::new(),
            recovery_root: None,
            management_addr: "0.0.0.0".to_owned(),
            management_port: crowdb_protocol::PAXOS_KV_SERVER_MGMT_BASE,
            management_advertise_addr: None,
            rpc_ports: Vec::new(),
            group0_management_seeds: Vec::new(),
            kv_backend: "block".to_owned(),
            wal_backend: "block-device".to_owned(),
            local_intervals: Vec::new(),
            wal_skip_fsync: false,
            stores: Vec::new(),
            groups: Vec::new(),
            replica: 1,
        }
    }
}

impl NodeConfig {
    fn validate(&self) -> Result<(), String> {
        if self
            .cluster_id
            .as_ref()
            .is_some_and(|id| id.is_empty() || id.len() > 256 || id.trim() != id || id.contains('\0'))
        {
            return Err("node.cluster_id must be a nonempty cluster identity of at most 256 bytes".into());
        }
        if !["block", "mem-block"].contains(&self.kv_backend.as_str()) {
            return Err(format!(
                "node.kv_backend {:?} is not block or mem-block",
                self.kv_backend
            ));
        }
        if !["block-device", "file", "uring", "mem-block", "local-volume"]
            .contains(&self.wal_backend.as_str())
        {
            return Err(format!(
                "node.wal_backend {:?} is not block-device, file, uring, mem-block or local-volume",
                self.wal_backend
            ));
        }
        if self.wal_backend == "local-volume" {
            if self.local_intervals.is_empty() || self.kv_backend != "block" || self.wal_skip_fsync {
                return Err(
                    "node.local_intervals, durable WAL and block Tree are required for local-volume".into(),
                );
            }
        } else if !self.local_intervals.is_empty() {
            return Err("node.local_intervals requires local-volume".into());
        }
        if self.management_port == 0 {
            return Err("node.management_port must be > 0".to_owned());
        }
        if self.rpc_ports.contains(&0) {
            return Err("node.rpc_ports must not contain 0".to_owned());
        }
        if !(1..=128).contains(&self.replica) {
            return Err(format!("node.replica must be in 1..=128, got {}", self.replica));
        }
        if !self.rpc_ports.is_empty() && self.rpc_ports.len() < self.stores.len() {
            return Err(format!(
                "node.rpc_ports has {} ports but node.stores needs {}",
                self.rpc_ports.len(),
                self.stores.len()
            ));
        }
        Ok(())
    }
}

/// Unified configuration for a `CrowDB` cluster node.
///
/// Merges all sub-configs (`ServerConfig`, `PaxosConfig`,
/// `PxElectionConfig`, `WalConfig`) and the former `PxGroup` internal
/// flags (`force_classic`, `async_engine_apply`) into
/// one struct with `serde` derives for TOML file loading. Runtime
/// paths and backends are `#[serde(skip)]` and derived from `[node]` after
/// loading.
///
/// Usage: `crowdb_common::config::load_from_file::<PaxosKvConfig>(path)`
/// or `PaxosKvConfig::default()`, then pass `&PaxosKvConfig` to
/// `create_group_with_wal`.
///
/// All top-level fields are static (bind at startup / group creation).
/// Dynamic fields are inside `WalConfig` (GC tunables).
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct PaxosKvConfig {
    /// One explicitly configured CPU/resource host shared by every local group.
    #[serde(default)]
    pub tree_runtime: TreeRuntimeConfig,
    #[serde(default)]
    pub tree: TreeEngineConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub paxos: PaxosConfig,
    #[serde(default)]
    pub election: PxElectionConfig,
    /// static: named election preset, `default`, `test` or `e2e`. When set
    /// it replaces the whole `[election]` table.
    #[serde(default)]
    pub election_profile: Option<String>,
    #[serde(default)]
    pub wal: WalConfig,
    #[serde(default)]
    pub metrics: crowdb_common::config::MetricsConfig,
    /// static: identity, listeners, paths and backends of this server.
    #[serde(default)]
    pub node: NodeConfig,
    /// static: force classic paxos path (no pipelining).
    #[serde(default)]
    pub force_classic: bool,
    /// static: async engine apply.
    #[serde(default = "default_true")]
    pub async_engine_apply: bool,
    /// static: WAL root directory. `#[serde(skip)]`, `node.root`/waldata.
    #[serde(skip)]
    pub wal_root: PathBuf,
    /// static: group config root directory. `#[serde(skip)]`,
    /// `node.root`/conf.
    #[serde(skip)]
    pub config_root: PathBuf,
    /// static: crowtree data root directory. `#[serde(skip)]`,
    /// `node.root`/ctdata.
    #[serde(skip)]
    pub data_root: PathBuf,
    /// static: WAL I/O backend label. `#[serde(skip)]`, from
    /// `node.wal_backend`.
    #[serde(skip)]
    pub wal_backend: String,
    /// static: crowtree page store label. `#[serde(skip)]`, from
    /// `node.kv_backend`.
    #[serde(skip)]
    pub crowtree_store_kind: String,
    /// static: skip durable fdatasync. `#[serde(skip)]`, from
    /// `node.wal_skip_fsync`.
    #[serde(skip)]
    pub wal_skip_fsync: bool,
    /// static: log directory. `#[serde(skip)]`, `node.root`/log unless the
    /// launcher names another with `--log-dir`.
    #[serde(skip)]
    pub log_dir: String,
    /// static: node root directory, `node.root`. The four path fields
    /// above are derived from it via `apply_root`. `#[serde(skip)]`. Used
    /// to populate the kv-server keep-alive's `data_root` field in group 0.
    #[serde(skip)]
    pub node_root: Option<PathBuf>,
}

impl BaseConfig for PaxosKvConfig {
    fn validate(&self) -> Result<(), String> {
        self.validate_tree_config()?;
        self.node.validate()?;
        if let Some(profile) = &self.election_profile {
            if !["default", "test", "e2e"].contains(&profile.as_str()) {
                return Err(format!(
                    "election_profile {profile:?} is not default, test or e2e"
                ));
            }
        }
        if self.server.rpc_workers == 0 {
            return Err("server.rpc_workers must be > 0".to_string());
        }
        if self.server.membership_scan_interval_ms == 0 || self.server.membership_cleanup_interval_ms == 0 {
            return Err("server membership scan and cleanup intervals must be > 0".to_owned());
        }
        if self.server.shutdown_timeout_ms == 0 {
            return Err("server.shutdown_timeout_ms must be > 0".to_string());
        }
        if self.server.scan_byte_budget == 0 {
            return Err("server.scan_byte_budget must be > 0".to_string());
        }
        if self.server.membership_watch_interval_ms == 0 || self.server.membership_report_interval_ms == 0 {
            return Err("server membership watch and report intervals must be positive".into());
        }
        if self.server.membership_step_down_election_ms
            <= self
                .election
                .lease_duration_ms
                .saturating_add(self.election.election_max_ms)
        {
            return Err("server.membership_step_down_election_ms must exceed the leader lease plus the maximum election timeout".into());
        }
        if self.server.peer_pool_size == 0 {
            return Err("server.peer_pool_size must be > 0".to_string());
        }
        if self.server.send_queue_capacity == 0 {
            return Err("server.send_queue_capacity must be > 0".to_string());
        }
        if self.server.snapshot_chunk_bytes == 0 || self.server.snapshot_chunk_bytes > 1024 * 1024 {
            return Err("server.snapshot_chunk_bytes must be in 1..=1048576".to_string());
        }
        if self.server.snapshot_source_sessions == 0 {
            return Err("server.snapshot_source_sessions must be > 0".to_string());
        }
        if self.server.snapshot_session_lease_ms == 0 {
            return Err("server.snapshot_session_lease_ms must be > 0".to_string());
        }
        if self.server.snapshot_restart_attempts == 0 {
            return Err("server.snapshot_restart_attempts must be > 0".to_string());
        }
        if self.paxos.max_inflight_proposals == 0 {
            return Err("paxos.max_inflight_proposals must be > 0".to_string());
        }
        if self.election.election_min_ms >= self.election.election_max_ms {
            return Err(format!(
                "election.election_min_ms ({}) must be < election_max_ms ({})",
                self.election.election_min_ms, self.election.election_max_ms,
            ));
        }
        Ok(())
    }

    fn fill_skip_defaults(&mut self) {
        match self.election_profile.as_deref() {
            Some("default") => self.election = PxElectionConfig::DEFAULT,
            Some("test") => self.election = PxElectionConfig::for_tests(),
            Some("e2e") => self.election = PxElectionConfig::for_e2e(),
            _ => {}
        }
        if self.node.root.as_os_str().is_empty() {
            self.wal_root = PathBuf::from("waldata");
            self.config_root = PathBuf::from("conf");
            self.data_root = PathBuf::from("ctdata");
            self.log_dir = "log".to_string();
        } else {
            let root = self.node.root.clone();
            self.apply_root(&root);
        }
        self.wal_backend.clone_from(&self.node.wal_backend);
        self.crowtree_store_kind.clone_from(&self.node.kv_backend);
        self.wal_skip_fsync = self.node.wal_skip_fsync;
    }
}

impl Default for PaxosKvConfig {
    fn default() -> Self {
        Self {
            tree_runtime: TreeRuntimeConfig::default(),
            tree: TreeEngineConfig::default(),
            server: ServerConfig::DEFAULT,
            paxos: PaxosConfig::DEFAULT,
            election: PxElectionConfig::DEFAULT,
            election_profile: None,
            wal: WalConfig::default(),
            metrics: crowdb_common::config::MetricsConfig::default(),
            node: NodeConfig::default(),
            force_classic: false,
            // Async engine apply on by default — the Linearizable
            // read path's apply fence (`PxLearner::await_applied`) preserves
            // read-your-writes, so moving `learn_chosen` off the write
            // critical path is safe. Test profiles (`for_tests`) and the
            // `PxGroup::new` test path opt back out for determinism.
            async_engine_apply: true,
            wal_root: PathBuf::from("waldata"),
            config_root: PathBuf::from("conf"),
            data_root: PathBuf::from("ctdata"),
            wal_backend: "block-device".to_string(),
            crowtree_store_kind: "block".to_string(),
            wal_skip_fsync: false,
            log_dir: "log".to_string(),
            node_root: None,
        }
    }
}

impl PaxosKvConfig {
    /// Validate Tree capacity and Paxos proposal/replay batch compatibility.
    /// # Errors
    /// Returns the incompatible configuration field before storage is opened.
    pub fn validate_tree_config(&self) -> Result<(), String> {
        self.tree_runtime.validate()?;
        self.tree.validate(&self.tree_runtime)?;
        if self.paxos.max_inflight_proposals > self.tree_runtime.binding_options().cpu_queue_limit {
            return Err("paxos.max_inflight_proposals exceeds tree_runtime.tree.cpu_queue_limit".to_owned());
        }
        if self.paxos.coalesce_max_keys > 64 {
            return Err("paxos.coalesce_max_keys exceeds the runtime gap descriptor bound (64)".to_owned());
        }
        if self.paxos.coalesce_max_keys > self.tree.tuning.source_max_gap_entries {
            return Err("paxos.coalesce_max_keys exceeds tree.tuning.source_max_gap_entries".to_owned());
        }
        Ok(())
    }

    /// Load from a TOML file. Delegates to
    /// `crowdb_common::config::load_from_file` (fills skip defaults +
    /// validates). Kept for backward compatibility with existing
    /// call sites.
    ///
    /// # Errors
    /// Returns `Err(message)` if the file cannot be read, parsed, or
    /// fails validation.
    pub fn load_from_file(path: &std::path::Path) -> Result<Self, String> {
        crowdb_common::config::load_from_file::<Self>(path)
    }

    /// Test profile — fast election timings.
    #[must_use]
    pub fn for_tests() -> Self {
        Self {
            election: PxElectionConfig::for_tests(),
            // Keep tests synchronous/deterministic — the spawned apply
            // introduces timing nondeterminism. Tests that exercise it opt
            // in via `set_async_engine_apply(true)`.
            async_engine_apply: false,
            ..Self::default()
        }
    }

    /// E2E / benchmark profile — stable under real scheduling jitter.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn for_e2e() -> Self {
        Self {
            election: PxElectionConfig::for_e2e(),
            ..Self::default()
        }
    }

    /// Max in-flight proposals (convenience accessor for
    /// `paxos.max_inflight_proposals`).
    #[must_use]
    pub fn max_inflight(&self) -> usize {
        self.paxos.max_inflight_proposals
    }

    /// Convenience accessor for `paxos.reject_on_inflight_window_full`.
    #[must_use]
    pub fn reject_on_inflight_window_full(&self) -> bool {
        self.paxos.reject_on_inflight_window_full
    }

    /// Derive the four runtime paths from a node root directory using
    /// the fixed on-disk layout: `wal_root = root/waldata`,
    /// `config_root = root/conf`, `data_root = root/ctdata`,
    /// `log_dir = root/log`. Also records `root` in `node_root` so the
    /// keep-alive loop can publish it to group 0.
    pub fn apply_root(&mut self, root: &Path) {
        self.wal_root = root.join("waldata");
        self.config_root = root.join("conf");
        self.data_root = root.join("ctdata");
        self.log_dir = root.join("log").to_string_lossy().into_owned();
        self.node_root = Some(root.to_path_buf());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crowdb_paxos_kv_config_default_round_trip() {
        let config = PaxosKvConfig::default();
        let toml_str = toml::to_string(&config).unwrap();
        let restored: PaxosKvConfig = toml::from_str(&toml_str).unwrap();
        assert_eq!(restored.max_inflight(), config.max_inflight());
        assert_eq!(restored.async_engine_apply, config.async_engine_apply);
        assert_eq!(restored.election.election_min_ms, config.election.election_min_ms);
    }

    #[test]
    fn crowdb_paxos_kv_config_partial_toml_uses_defaults() {
        let toml_str = "async_engine_apply = false";
        let config: PaxosKvConfig = toml::from_str(toml_str).unwrap();
        assert!(!config.async_engine_apply);
        assert_eq!(
            config.paxos.max_inflight_proposals,
            PaxosConfig::DEFAULT.max_inflight_proposals
        );
        assert_eq!(config.server.rpc_workers, 2);
    }

    #[test]
    fn crowdb_paxos_kv_config_rejects_zero_rpc_workers() {
        let mut config = PaxosKvConfig::default();
        config.server.rpc_workers = 0;
        assert_eq!(
            config.validate(),
            Err("server.rpc_workers must be > 0".to_string())
        );
    }

    #[test]
    fn crowdb_paxos_kv_config_rejects_zero_transport_capacity() {
        let mut config = PaxosKvConfig::default();
        config.server.peer_pool_size = 0;
        assert_eq!(
            config.validate(),
            Err("server.peer_pool_size must be > 0".to_string())
        );

        config.server.peer_pool_size = 1;
        config.server.send_queue_capacity = 0;
        assert_eq!(
            config.validate(),
            Err("server.send_queue_capacity must be > 0".to_string())
        );
    }

    #[test]
    fn snapshot_transfer_defaults_are_bounded_and_validate() {
        let config = PaxosKvConfig::default();
        assert_eq!(config.server.snapshot_chunk_bytes, 1024 * 1024);
        assert_eq!(config.server.snapshot_source_sessions, 4);
        assert_eq!(config.server.snapshot_session_lease_ms, 30_000);
        assert_eq!(config.server.snapshot_restart_attempts, 3);
        assert_eq!(config.validate(), Ok(()));

        let mut invalid = config;
        invalid.server.snapshot_chunk_bytes = 1024 * 1024 + 1;
        assert_eq!(
            invalid.validate(),
            Err("server.snapshot_chunk_bytes must be in 1..=1048576".to_string())
        );
    }

    /// The tracked `app/crowdb-paxos-kv-server/conf/crowdb_paxos_kv_server_config.toml`
    /// must parse without error — guards against stale/mismatched
    /// template edits.
    #[test]
    fn tracked_kv_server_config_file_loads() {
        let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let config_path = manifest_dir
            .join("..")
            .join("..")
            .join("app")
            .join("crowdb-paxos-kv-server")
            .join("conf")
            .join("crowdb_paxos_kv_server_config.toml");
        if !config_path.exists() {
            // Running from a published crate (no workspace layout).
            return;
        }
        let config = PaxosKvConfig::load_from_file(&config_path).expect("load tracked config");
        assert_eq!(config.server.shutdown_timeout_ms, 10_000);
        assert_eq!(config.server.rpc_workers, 2);
        assert!(config.async_engine_apply);
    }
}
